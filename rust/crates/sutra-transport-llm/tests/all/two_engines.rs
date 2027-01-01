//! Two engines in one process: each keeps its own `llm` channels, inline caller, channel
//! registry, callback routes, object stores and job store. Each engine is wired through the
//! factories the transport registers, as an engine wires it.

use std::rc::Rc;
use std::sync::Arc;
use std::time::Duration;

use axum::body::Body;
use axum::http::{Request, StatusCode};
use serde_json::{json, Value};
use sqlx::PgPool;
use sutra_channels::http::{spawn_engine, EngineHandle};
use sutra_channels::{
    ChannelDefinition, ChannelEngine, CodecRegistry, DrainingSink, EngineScope, FormatRegistry,
    InboundChain, InlineCaller, MessageSink, SendOutcome, ValidatorRegistry,
};
use sutra_executor::{TaskRegistry, TokenExecutor};
use sutra_llm_spi::{codes, LlmChannelRegistry, LlmMessage, LlmRequest};
use sutra_objectstore::{
    MemoryObjectStore, NamedStore, ObjectStore, ObjectStores, StoreLocation, StoredObject,
};
use sutra_transport_llm::{MODEL_HEADER, TRANSPORT};
use sutra_transport_spi::{
    InlineCallerFactory, ReplySinkFactory, TransportChannels, TransportFactory,
};
use tower::ServiceExt;

use crate::jobs::job_yaml;
use crate::support::{
    channel_yaml, definitions, last_request, outbound, resolver, wav_24k, FAKE, MODULE_KEY,
};

/// A handle of a newly started engine, over a channel engine that serves no channel.
fn engine() -> EngineHandle {
    spawn_engine(tokio::runtime::Handle::current(), || {
        let sink = Rc::new(DrainingSink::new());
        let executor = TokenExecutor::builder(TaskRegistry::new()).build();
        ChannelEngine::builder(
            executor,
            sink,
            InboundChain::new(
                CodecRegistry::with_builtins(),
                FormatRegistry::with_builtins(),
                ValidatorRegistry::new(),
            ),
        )
        .build()
    })
    .with_scope(EngineScope::start())
}

fn spawn(
    engine: &EngineHandle,
    channels: &[ChannelDefinition],
    pool: Option<PgPool>,
) -> Arc<dyn TransportChannels> {
    let factory = inventory::iter::<TransportFactory>
        .into_iter()
        .find(|f| f.transport == TRANSPORT)
        .expect("the llm transport registers a factory");
    (factory.spawn)(
        channels,
        engine.clone(),
        pool,
        resolver,
        tokio::runtime::Handle::current(),
    )
    .expect("the channels wire")
}

fn reply_sink(engine: &EngineHandle) -> Arc<dyn MessageSink> {
    let factory = inventory::iter::<ReplySinkFactory>
        .into_iter()
        .find(|f| f.transport == TRANSPORT)
        .expect("the llm transport registers a reply sink");
    (factory.build)(engine.clone())
}

/// The inline caller the engine would use: the registered one, asked for the engine's.
fn inline_caller(engine: &EngineHandle) -> Arc<dyn InlineCaller> {
    let factory = inventory::iter::<InlineCallerFactory>
        .into_iter()
        .find(|f| f.transport == TRANSPORT)
        .expect("the llm transport registers an inline caller");
    let caller = (factory.build)();
    caller.for_engine(engine.scope()).unwrap_or(caller)
}

fn ask(model: &str) -> Vec<ChannelDefinition> {
    definitions(&channel_yaml(&[model], ""))
}

async fn inline_model(caller: &Arc<dyn InlineCaller>) -> String {
    let response = caller
        .call(&outbound(json!({"prompt": "hi"})))
        .await
        .expect("answered");
    response.headers[MODEL_HEADER].clone()
}

/// The model that answers a call through the `ask` channel in the engine's registry.
async fn registry_model(engine: &EngineHandle) -> String {
    let channel = engine
        .scope()
        .part::<LlmChannelRegistry>()
        .get(MODULE_KEY, "ask")
        .expect("the engine's registry holds its channel");
    let request = LlmRequest {
        model: "ignored".into(),
        system: None,
        messages: vec![LlmMessage::user("hi")],
        tools: Vec::new(),
        json_output: false,
        max_output_tokens: None,
        temperature: None,
        deadline: Duration::ZERO,
        audio_output: None,
        output_voice: None,
    };
    channel.complete(&request).await.expect("answered").model
}

#[tokio::test(flavor = "multi_thread")]
async fn each_engine_keeps_its_own_llm_channels() {
    let (a, b) = (engine(), engine());
    let _a = spawn(&a, &ask("ok-keeps-a"), None);
    let sink_a = reply_sink(&a);
    let other = channel_yaml(&["ok-keeps-b"], "")
        .replace("- name: ask", "- name: other")
        .replace("llm://ask", "llm://other");
    let _b = spawn(&b, &definitions(&other), None);
    let _sink_b = reply_sink(&b);

    let outcome = sink_a.send(&outbound(json!({"prompt": "hi"}))).await;
    // The engines serve no reply channel, so the delivery of the answer may be refused; the
    // call itself must have found the channel.
    if let SendOutcome::RetryableFailure(d) | SendOutcome::PermanentFailure(d) = &outcome {
        assert_ne!(d.code, codes::CONFIG_INVALID, "{d:?}");
    }
    assert!(
        last_request("ok-keeps-a").is_some(),
        "A's provider was not called: {outcome:?}"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn each_engine_has_its_own_inline_caller_and_registry() {
    let (a, b) = (engine(), engine());
    // A caller is taken before the channels are wired, as the engine's lanes take it.
    let (caller_a, caller_b) = (inline_caller(&a), inline_caller(&b));
    let _a = spawn(&a, &ask("ok-own-a"), None);
    let transport_b = spawn(&b, &ask("ok-own-b"), None);

    assert_eq!(inline_model(&caller_a).await, "ok-own-a");
    assert_eq!(inline_model(&caller_b).await, "ok-own-b");
    assert_eq!(registry_model(&a).await, "ok-own-a");
    assert_eq!(registry_model(&b).await, "ok-own-b");

    transport_b.rewire(&ask("ok-own-b2")).await;
    assert_eq!(inline_model(&caller_a).await, "ok-own-a");
    assert_eq!(registry_model(&a).await, "ok-own-a");
    assert_eq!(inline_model(&caller_b).await, "ok-own-b2");
    assert_eq!(registry_model(&b).await, "ok-own-b2");
}

fn callback_channel(path: &str) -> Vec<ChannelDefinition> {
    definitions(&format!(
        "channels:\n  - name: hooks\n    transport: llm\n    bind: \"POST {path}\"\n    llm:\n      \
         callback-for: {FAKE}\n      callback-secret: env:hook\n"
    ))
}

async fn post(transport: &Arc<dyn TransportChannels>, path: &str) -> StatusCode {
    let router = transport.inbound_router().expect("callbacks are served");
    let request = Request::post(path).body(Body::empty()).expect("request");
    router.oneshot(request).await.expect("response").status()
}

#[tokio::test(flavor = "multi_thread")]
async fn a_callback_reaches_only_its_engine() {
    let (a, b) = (engine(), engine());
    let transport_a = spawn(&a, &callback_channel("/llm/hooks/a"), None);
    let transport_b = spawn(&b, &callback_channel("/llm/hooks/b"), None);

    // Without a database a callback that is served answers 503.
    let served = StatusCode::SERVICE_UNAVAILABLE;
    assert_eq!(post(&transport_a, "/llm/hooks/a").await, served);
    assert_eq!(
        post(&transport_a, "/llm/hooks/b").await,
        StatusCode::NOT_FOUND
    );
    assert_eq!(post(&transport_b, "/llm/hooks/b").await, served);
    assert_eq!(
        post(&transport_b, "/llm/hooks/a").await,
        StatusCode::NOT_FOUND
    );
}

/// Give the engine a store named `media-own` that holds `content` under one key.
async fn own_store(engine: &EngineHandle, content: &[u8]) -> StoredObject {
    let location = StoreLocation::parse("memory://two-engines/media").expect("location");
    let raw = MemoryObjectStore::new(location.clone());
    let stored = raw
        .put("c.wav", content.to_vec(), "audio/wav")
        .await
        .expect("stored");
    engine
        .scope()
        .set_part(ObjectStores::new(vec![NamedStore::new(
            "media-own",
            Arc::new(raw),
            location,
            None,
            "media",
        )]));
    stored
}

fn audio_ref(stored: &StoredObject) -> Value {
    json!({"messages": [{"role": "user", "content": "what did they say?",
        "audio": {"ref": stored.uri, "sha256": stored.sha256, "format": "audio/wav"}}]})
}

fn sent_audio(model: &str) -> Vec<u8> {
    let request = last_request(model).expect("the provider was called");
    request.messages[0].audio.clone().expect("audio").data
}

#[tokio::test(flavor = "multi_thread")]
async fn a_media_reference_is_read_from_the_engines_own_store() {
    let (a, b) = (engine(), engine());
    let (wav_a, wav_b) = (wav_24k(20), wav_24k(40));
    let stored_a = own_store(&a, &wav_a).await;
    let stored_b = own_store(&b, &wav_b).await;
    assert_eq!(stored_a.uri, stored_b.uri, "one name for both");
    let channels = |model: &str| definitions(&channel_yaml(&[model], "media-store: media-own"));
    let _a = spawn(&a, &channels("audio-store-a"), None);
    let _b = spawn(&b, &channels("audio-store-b"), None);

    for (engine, stored, wav, model) in [
        (&a, &stored_a, &wav_a, "audio-store-a"),
        (&b, &stored_b, &wav_b, "audio-store-b"),
    ] {
        inline_caller(engine)
            .call(&outbound(audio_ref(stored)))
            .await
            .expect("answered inline");
        assert_eq!(&sent_audio(model), wav, "inline, {model}");
    }

    let outcome = reply_sink(&a).send(&outbound(audio_ref(&stored_a))).await;
    if let SendOutcome::RetryableFailure(d) | SendOutcome::PermanentFailure(d) = &outcome {
        assert_ne!(d.code, codes::MEDIA_REFUSED, "{d:?}");
        assert_ne!(d.code, codes::CONFIG_INVALID, "{d:?}");
    }
    assert_eq!(sent_audio("audio-store-a"), wav_a, "through the sink");
}

#[ignore = "docker"]
#[tokio::test(flavor = "multi_thread")]
async fn a_job_is_recorded_in_its_own_engines_database() {
    let (pool_a, pool_b) = (
        crate::jobs_db::fresh_pool().await,
        crate::jobs_db::fresh_pool().await,
    );
    let (a, b) = (engine(), engine());
    let channels = definitions(&job_yaml(&[("job-poll", "")], "", ""));
    let transport_a = spawn(&a, &channels, Some(pool_a.clone()));
    let transport_b = spawn(&b, &channels, Some(pool_b.clone()));

    assert_eq!(
        reply_sink(&a)
            .send(&outbound(json!({"prompt": "hi"})))
            .await,
        SendOutcome::Delivered
    );
    let rows = |pool: PgPool| async move {
        sqlx::query_scalar::<_, i64>("SELECT COUNT(*) FROM llm_job")
            .fetch_one(&pool)
            .await
            .expect("count")
    };
    assert_eq!((rows(pool_a).await, rows(pool_b).await), (1, 0));
    transport_a.drain().await;
    transport_b.drain().await;
}
