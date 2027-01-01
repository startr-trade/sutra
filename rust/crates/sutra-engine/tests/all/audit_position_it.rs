//! `GET /admin/audit/position` of an engine started through `serve()`, for each audit store: a
//! settled answer means the store holds every point of the steps before it, and `last`.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use opentelemetry_proto::tonic::collector::logs::v1::logs_service_server::{
    LogsService, LogsServiceServer,
};
use opentelemetry_proto::tonic::collector::logs::v1::{
    ExportLogsServiceRequest, ExportLogsServiceResponse,
};
use opentelemetry_proto::tonic::common::v1::any_value::Value as AnyValue;
use serde_json::Value;

use crate::audit_admin_support::{database, package, temp_dir, Engine, Fixture, Options, Stores};

/// A record's `spool_ref` and, when it is one, its audit point.
type Accepted = (String, Option<String>);

/// An OTLP logs receiver: the `spool_ref` of every record it accepted, and the audit point it is.
#[derive(Clone, Default)]
struct Receiver {
    stored: Arc<Mutex<Vec<Accepted>>>,
    refuse: Arc<AtomicBool>,
}

#[tonic::async_trait]
impl LogsService for Receiver {
    async fn export(
        &self,
        request: tonic::Request<ExportLogsServiceRequest>,
    ) -> Result<tonic::Response<ExportLogsServiceResponse>, tonic::Status> {
        if self.refuse.load(Ordering::SeqCst) {
            return Err(tonic::Status::unavailable("refused by the test"));
        }
        let records = request
            .into_inner()
            .resource_logs
            .into_iter()
            .flat_map(|r| r.scope_logs)
            .flat_map(|s| s.log_records)
            .filter_map(|record| {
                let text = |key: &str| {
                    let attribute = record.attributes.iter().find(|a| a.key == key)?;
                    match attribute.value.as_ref()?.value.as_ref()? {
                        AnyValue::StringValue(text) => Some(text.clone()),
                        _ => None,
                    }
                };
                Some((text("sutra.audit.spool_ref")?, text("sutra.audit.point")))
            });
        self.stored.lock().expect("stored").extend(records);
        Ok(tonic::Response::new(ExportLogsServiceResponse::default()))
    }
}

impl Receiver {
    /// The `spool_ref`s accepted.
    fn references(&self) -> Vec<String> {
        let stored = self.stored.lock().expect("stored");
        stored
            .iter()
            .map(|(reference, _)| reference.clone())
            .collect()
    }
}

/// Start the receiver on a free port: its endpoint.
async fn listen(receiver: Receiver) -> String {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind");
    let address = listener.local_addr().expect("address");
    tokio::spawn(
        tonic::transport::Server::builder()
            .add_service(LogsServiceServer::new(receiver))
            .serve_with_incoming(tokio_stream::wrappers::TcpListenerStream::new(listener)),
    );
    format!("http://{address}")
}

/// A process whose start event is the audit point `in.start`, parked on a far timer.
fn pointed() -> Vec<u8> {
    package(&Fixture {
        extension: "<q:audit/>",
        start: r#"<q:source channel="go"/><q:audit point="in.start"/>"#,
        first: "Wait",
        body: r#"<bpmn:intermediateCatchEvent id="Wait">
          <bpmn:timerEventDefinition><bpmn:timeDuration>PT600S</bpmn:timeDuration></bpmn:timerEventDefinition>
          <bpmn:incoming>f1</bpmn:incoming><bpmn:outgoing>f2</bpmn:outgoing>
        </bpmn:intermediateCatchEvent>
        <bpmn:sequenceFlow id="f2" sourceRef="Wait" targetRef="End"/>
        <bpmn:endEvent id="End"><bpmn:incoming>f2</bpmn:incoming></bpmn:endEvent>"#,
        channels: &[],
        files: &[],
        pool: None,
    })
}

/// The position after a wait of at most `settle`.
async fn position(engine: &Engine, settle: &str) -> Value {
    let (status, answer) = engine
        .call("GET", &format!("/admin/audit/position?settle={settle}"), "")
        .await;
    assert_eq!(status, 200, "{answer}");
    answer
}

/// The one store of a settled answer, which must hold a record: its `lastRefs`.
fn last_refs(answer: &Value, store: &str) -> Vec<String> {
    assert_eq!(answer["settled"], true, "{answer}");
    let stores = answer["stores"].as_array().expect("stores");
    assert_eq!(stores.len(), 1, "{answer}");
    assert_eq!(stores[0]["store"], store, "{answer}");
    let refs: Vec<String> = stores[0]["lastRefs"]
        .as_array()
        .expect("lastRefs")
        .iter()
        .map(|reference| reference.as_str().expect("a reference").to_owned())
        .collect();
    assert!(!refs.is_empty(), "{answer}");
    refs
}

/// `<spoolId>:<last>` of the one store of an answer whose spool has shipped a record to it.
fn spool_ref(answer: &Value) -> String {
    let last = answer["stores"][0]["last"].as_u64().expect("last");
    assert!(
        last <= answer["durable"].as_u64().expect("durable"),
        "{answer}"
    );
    format!("{}:{last}", answer["spoolId"].as_str().expect("spool id"))
}

/// Park one instance, and with the hand-over on go on, one at a time, until a position shows that
/// records have come by the table: the switch opens a moment after the start. How many parked.
async fn parked(engine: &Engine, hand_over: bool) -> usize {
    engine.park("{}").await;
    let mut parked = 1;
    if !hand_over {
        return parked;
    }
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        let (status, answer) = engine.call("GET", "/admin/audit/position", "").await;
        assert_eq!(status, 200, "{answer}");
        let handed = &answer["handOver"][0];
        if !handed["last"].is_null() || handed["waiting"].as_i64() > Some(0) {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "nothing was handed over: {answer}"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
        engine.park("{}").await;
        parked += 1;
    }
    parked
}

/// Every line of the file store's directory.
fn file_text(dir: &std::path::Path) -> String {
    std::fs::read_dir(dir)
        .expect("audit directory")
        .filter_map(|entry| std::fs::read_to_string(entry.ok()?.path()).ok())
        .collect()
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "docker"]
async fn position_settles_for_every_store() {
    let archive = pointed();
    for stores in [Stores::Sql, Stores::Files, Stores::Telemetry] {
        let store = match stores {
            Stores::Sql => "sql",
            Stores::Files => "jsonl",
            Stores::Telemetry => "otel",
        };
        for hand_over in [true, false] {
            let receiver = Receiver::default();
            let endpoint = listen(receiver.clone()).await;
            let engine = Engine::boot(
                &archive,
                Options {
                    stores,
                    telemetry_endpoint: Some(endpoint),
                    hand_over,
                    ..Options::default()
                },
            )
            .await;
            let instances = parked(&engine, hand_over).await;
            let answer = position(&engine, "PT20S").await;
            let refs = last_refs(&answer, store);
            let handed_last = &answer["handOver"][0]["last"];
            if hand_over {
                assert!(refs.iter().any(|r| handed_last == r.as_str()), "{answer}");
            } else {
                assert_eq!(refs, [spool_ref(&answer)], "{answer}");
                assert_eq!(*handed_last, Value::Null, "{answer}");
            }
            // Read at once: the settled answer says the records are there.
            match stores {
                Stores::Sql => {
                    let audit = engine.audit.as_ref().expect("audit database");
                    let points: i64 = sqlx::query_scalar(
                        "SELECT count(*) FROM audit_event WHERE point = 'in.start'",
                    )
                    .fetch_one(audit)
                    .await
                    .expect("audit rows");
                    assert_eq!(points, instances as i64, "{answer}");
                    for reference in &refs {
                        let held: i64 = sqlx::query_scalar(
                            "SELECT count(*) FROM audit_event WHERE spool_ref = $1",
                        )
                        .bind(reference)
                        .fetch_one(audit)
                        .await
                        .expect("audit rows");
                        assert_eq!(held, 1, "{reference}: {answer}");
                    }
                }
                Stores::Files => {
                    let text = file_text(engine.files.as_ref().expect("files"));
                    let points = text.matches(r#""point":"in.start""#).count();
                    assert_eq!(points, instances, "{text}");
                    for reference in &refs {
                        assert!(
                            text.contains(&format!(r#""spoolRef":"{reference}""#)),
                            "{reference}: {text}"
                        );
                    }
                }
                Stores::Telemetry => {
                    let stored = receiver.stored.lock().expect("stored").clone();
                    let points = stored
                        .iter()
                        .filter(|(_, point)| point.as_deref() == Some("in.start"))
                        .count();
                    assert_eq!(points, instances, "{stored:?}");
                    let references = receiver.references();
                    for reference in &refs {
                        assert!(
                            references.contains(reference),
                            "{reference}: {references:?}"
                        );
                    }
                }
            }
            engine.running.shutdown().await;
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "docker"]
async fn position_times_out_and_says_so() {
    for hand_over in [true, false] {
        let receiver = Receiver::default();
        receiver.refuse.store(true, Ordering::SeqCst);
        let engine = Engine::boot(
            &pointed(),
            Options {
                stores: Stores::Telemetry,
                telemetry_endpoint: Some(listen(receiver.clone()).await),
                hand_over,
                ..Options::default()
            },
        )
        .await;
        parked(&engine, hand_over).await;
        let answer = position(&engine, "PT1S").await;
        assert_eq!(answer["settled"], false, "{answer}");
        assert_eq!(answer["stores"][0]["last"], Value::Null, "{answer}");
        assert_eq!(
            answer["stores"][0]["lastRefs"],
            serde_json::json!([]),
            "{answer}"
        );
        if hand_over {
            assert!(
                answer["handOver"][0]["waiting"].as_i64() > Some(0),
                "{answer}"
            );
        } else {
            assert!(
                answer["stores"][0]["shipped"].as_u64() < answer["durable"].as_u64(),
                "{answer}"
            );
        }
        // Without `settle` nothing is waited for, and nothing is said about it.
        let (status, plain) = engine.call("GET", "/admin/audit/position", "").await;
        assert_eq!(status, 200, "{plain}");
        assert!(plain.get("settled").is_none(), "{plain}");
        // The store takes the records again, so the shutdown does not wait for it in vain.
        receiver.refuse.store(false, Ordering::SeqCst);
        engine.running.shutdown().await;
    }
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "docker"]
async fn position_survives_a_restart() {
    for hand_over in [true, false] {
        let (pool, url) = database(&["shipped/core", "shipped/deploy", "native"]).await;
        let spool = temp_dir("position-spool");
        let files = temp_dir("position-files");
        let options = || Options {
            stores: Stores::Files,
            spool_dir: Some(spool.clone()),
            files_dir: Some(files.clone()),
            hand_over,
            ..Options::default()
        };
        let engine = Engine::boot_over(&pointed(), options(), pool.clone(), url.clone()).await;
        parked(&engine, hand_over).await;
        let before = position(&engine, "PT20S").await;
        last_refs(&before, "jsonl");
        engine.running.shutdown().await;

        let engine = Engine::boot_over(&[], options(), pool, url).await;
        let after = position(&engine, "PT20S").await;
        assert_eq!(after["spoolId"], before["spoolId"], "{after}");
        let text = file_text(&files);
        for reference in last_refs(&after, "jsonl") {
            assert!(
                text.contains(&format!(r#""spoolRef":"{reference}""#)),
                "{reference}: {text}"
            );
        }
        if hand_over {
            for member in ["source", "last"] {
                assert_eq!(
                    after["handOver"][0][member], before["handOver"][0][member],
                    "{before} {after}"
                );
            }
        } else {
            assert!(
                after["stores"][0]["last"].as_u64() >= before["stores"][0]["last"].as_u64(),
                "{before} {after}"
            );
        }
        engine.running.shutdown().await;
    }
}

/// An observer written without the hand-over in mind reads `settled` and `lastRefs` and waits for
/// every reference: it has then seen the records of both ways.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "docker"]
async fn an_observer_without_the_hand_over_in_mind_misses_nothing() {
    let archive = pointed();
    let (pool, url) = database(&["shipped/core", "shipped/deploy", "native"]).await;
    let spool = temp_dir("position-spool");
    let receiver = Receiver::default();
    let endpoint = listen(receiver.clone()).await;
    let options = |hand_over| Options {
        stores: Stores::Telemetry,
        spool_dir: Some(spool.clone()),
        telemetry_endpoint: Some(endpoint.clone()),
        hand_over,
        ..Options::default()
    };

    let engine = Engine::boot_over(&archive, options(false), pool.clone(), url.clone()).await;
    parked(&engine, false).await;
    let spooled = position(&engine, "PT20S").await;
    assert_eq!(spooled["settled"], true, "{spooled}");
    engine.running.shutdown().await;

    let engine = Engine::boot_over(&archive, options(true), pool, url).await;
    parked(&engine, true).await;
    let answer = position(&engine, "PT20S").await;
    let refs = last_refs(&answer, "otel");
    assert_eq!(refs.len(), 2, "{answer}");
    let references = receiver.references();
    for reference in &refs {
        assert!(
            references.contains(reference),
            "{reference}: {references:?}"
        );
    }
    // One is the spool's, the other the table's.
    let from_spool = spool_ref(&answer);
    assert!(refs.contains(&from_spool), "{answer}");
    let other = refs.iter().find(|r| **r != from_spool).expect("a second");
    assert_eq!(answer["handOver"][0]["last"], other.as_str(), "{answer}");
    engine.running.shutdown().await;
}
