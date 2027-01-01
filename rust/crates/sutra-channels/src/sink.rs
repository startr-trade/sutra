//! The outbound delivery seam — `MessageSink` (scheme-keyed transport send) and the
//! `SinkRegistry` the outbox dispatcher resolves against. This file defines the trait
//! surface ONLY; the HTTP sink and the broker sinks implement it, and the dispatcher
//! loop drives it.
//!
//! Shape: the message-sink SPI + its sink-registry pair.
//! Like [`crate::bridge`], this seam is persistence-agnostic — the dispatcher owns the
//! outbox rows (`sutra-persistence`); a sink sees only the transport-neutral
//! [`OutboundMessage`] and answers with a tri-state [`SendOutcome`] the dispatcher maps
//! to its row action: `Delivered` → delete, `RetryableFailure` → defer with backoff,
//! `PermanentFailure` → poison isolation (delivery is at-least-once, with consumer
//! idempotency via `outbox_key` / `Idempotency-Key`).
//!
//! Unlike the `Rc`-based intake engine, sinks run on the tokio side (the dispatcher is a
//! spawned interval task), so everything here is `Send + Sync` and the send is async via
//! the dependency-free boxed-future seam ([`BoxFuture`]).

use std::collections::{BTreeMap, HashMap};
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::task::Poll;

use crate::diag::Diagnostic;
#[cfg(feature = "transport")]
use crate::dispatch::InboundMessage;
#[cfg(feature = "transport")]
use crate::http::EngineHandle;

/// Dependency-free boxed future — the dyn-compatible async seam every transport
/// trait uses (implementations write `Box::pin(async move { … })`).
pub type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

/// One transport-neutral outbound delivery — what the outbox dispatcher builds from a
/// claimed outbox row and hands to the scheme-resolved sink. Auth material (resolved
/// from the emission's auth-ref by the dispatcher, never by the sink) rides `headers`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OutboundMessage {
    /// Scheme-bearing destination URI (`https://host/cb`, `rabbitmq://user:pass@host:5672/queue`).
    pub destination: String,
    /// Transport headers / broker properties (stringly, deterministic order).
    pub headers: BTreeMap<String, String>,
    pub body: Vec<u8>,
    pub content_type: Option<String>,
    /// The row's `outbox_key` — the sink MUST put it on the wire as the consumer-side
    /// idempotency key (`Idempotency-Key` header / broker `messageId`).
    pub outbox_key: String,
    /// W3C `traceparent` persisted at enqueue; restores trace context on the
    /// `sutra.outbox.send` delivery span (trace-context bridge) and rides the wire when present.
    pub traceparent: Option<String>,
}

/// Tri-state delivery outcome — the dispatcher's row action is a pure function of this
/// (delete / defer-with-backoff / poison). A sink NEVER panics a delivery: any failure
/// becomes one of the failure arms with a diagnostic.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SendOutcome {
    /// The transport accepted the message — the dispatcher deletes the row.
    Delivered,
    /// Transient failure (connect refused, 5xx, broker down) — the dispatcher defers the
    /// row with exponential backoff and a later tick retries (at-least-once).
    RetryableFailure(Diagnostic),
    /// Non-transient failure (malformed destination, 4xx contract reject) — retrying can
    /// never succeed; the dispatcher isolates the row as poison instead of blocking the
    /// batch.
    PermanentFailure(Diagnostic),
}

/// One outbound transport, keyed by the URI scheme(s) it serves — async send of an
/// [`OutboundMessage`], answering [`SendOutcome`]. Implementations own their connection
/// lifecycle (pooling, reconnect) behind this seam.
pub trait MessageSink: Send + Sync {
    /// The lowercase URI schemes this sink claims (e.g. `["http", "https"]`,
    /// `["rabbitmq"]`).
    fn schemes(&self) -> Vec<String>;

    /// Deliver one message to `message.destination`. Must be infallible in the panic
    /// sense — failures are [`SendOutcome`] arms, so per-entry poison isolation stays a
    /// dispatcher-side policy.
    fn send<'a>(&'a self, message: &'a OutboundMessage) -> BoxFuture<'a, SendOutcome>;

    /// Whether this sink acts on the session media-capture marker
    /// ([`crate::audit::AUDIT_CAPTURE_HEADER`]). Only a sink that opens a media session it can
    /// record answers `true`; for every other sink the dispatcher strips the marker, so an
    /// engine-internal header never reaches a counterpart's wire.
    fn records_media(&self) -> bool {
        false
    }

    /// Whether this transport writes audit events for the instances whose requests it serves
    /// ([`crate::transport_audit`]). Only then does the engine leave the instance's audit
    /// routing and identity on the message (the reserved
    /// [`crate::transport_audit::AUDIT_JOURNAL_HEADERS`]), for the transport to read with
    /// [`crate::transport_audit::TransportAuditContext::from_headers`]; for every other one they
    /// are stripped, so they never reach a counterpart's wire.
    fn writes_audit_events(&self) -> bool {
        false
    }

    /// The engine that holds this sink stops: close what the sink keeps pooled. A send that runs
    /// at the time, or comes later, still works. A sink that pools nothing keeps the default,
    /// which does nothing.
    fn drain<'a>(&'a self) -> BoxFuture<'a, ()> {
        Box::pin(async {})
    }
}

/// Scheme → sink resolution for the outbox dispatcher (the sink registry).
/// Registration is by the sink's own claimed [`MessageSink::schemes`]; last registration
/// of a scheme wins (mirrors [`crate::registry::CodecRegistry`]).
#[derive(Default, Clone)]
pub struct SinkRegistry {
    sinks: HashMap<String, Arc<dyn MessageSink>>,
}

impl SinkRegistry {
    pub fn new() -> SinkRegistry {
        SinkRegistry::default()
    }

    /// Register `sink` under every scheme it claims (lowercased).
    pub fn register(&mut self, sink: Arc<dyn MessageSink>) -> &mut SinkRegistry {
        for scheme in sink.schemes() {
            self.sinks
                .insert(scheme.to_ascii_lowercase(), Arc::clone(&sink));
        }
        self
    }

    /// The sink registered for `scheme` (case-insensitive), if any.
    pub fn find(&self, scheme: &str) -> Option<Arc<dyn MessageSink>> {
        self.sinks.get(&scheme.to_ascii_lowercase()).cloned()
    }

    /// Resolve a destination URI to its sink by scheme. `None` when the destination has
    /// no parsable scheme or no sink claims it — the dispatcher maps that to its poison
    /// posture (a retry can never grow a sink).
    pub fn resolve(&self, destination: &str) -> Option<Arc<dyn MessageSink>> {
        scheme_of(destination).and_then(|scheme| self.find(scheme))
    }

    /// [`MessageSink::drain`] on every registered sink, once each (also a sink registered under
    /// several schemes), all at the same time.
    pub async fn drain(&self) {
        let mut sinks: Vec<&Arc<dyn MessageSink>> = Vec::new();
        for sink in self.sinks.values() {
            if !sinks.iter().any(|seen| Arc::ptr_eq(seen, sink)) {
                sinks.push(sink);
            }
        }
        let mut pending: Vec<BoxFuture<'_, ()>> = sinks.iter().map(|sink| sink.drain()).collect();
        std::future::poll_fn(move |cx| {
            pending.retain_mut(|drain| drain.as_mut().poll(cx).is_pending());
            if pending.is_empty() {
                Poll::Ready(())
            } else {
                Poll::Pending
            }
        })
        .await;
    }

    /// Every registered scheme, sorted (diagnostics).
    pub fn schemes(&self) -> Vec<String> {
        let mut schemes: Vec<String> = self.sinks.keys().cloned().collect();
        schemes.sort_unstable();
        schemes
    }
}

/// The URI scheme of a PULL-parked delivery, and the channel `transport:` value that declares
/// one (see [`crate::external_task`]). Model-level rather than transport-gated because the
/// deploy-time lint — which compiles without the transport spine — must recognise a
/// `pull://<channel>` bind and check its target the same way it checks `local://`.
pub const PULL_SCHEME: &str = "pull";

/// The RFC 3986 scheme of a destination URI (`ALPHA *( ALPHA / DIGIT / "+" / "-" / "." )`
/// before `"://"`), or `None` when the destination carries none.
pub fn scheme_of(destination: &str) -> Option<&str> {
    let (scheme, _) = destination.split_once("://")?;
    let mut bytes = scheme.bytes();
    let first = bytes.next()?;
    if !first.is_ascii_alphabetic() {
        return None;
    }
    if bytes.all(|b| b.is_ascii_alphanumeric() || b == b'+' || b == b'-' || b == b'.') {
        Some(scheme)
    } else {
        None
    }
}

/// The authority a destination's sends share a concurrency bound under: lower-case
/// `scheme://host[:port]`, with the scheme's default port left out and any credentials and path
/// dropped. A scheme that dials nothing (`local`, `pull`) or carries no authority keys on
/// `scheme:` alone; an unparseable destination keys on itself up to the first `/` after its
/// scheme separator. Never used as a metric attribute (cardinality, secrecy).
pub fn destination_authority(destination: &str) -> String {
    let Some(scheme) = scheme_of(destination) else {
        let cut = match destination.find("://") {
            Some(i) => destination[i + 3..]
                .find('/')
                .map_or(destination.len(), |j| i + 3 + j),
            None => destination.find('/').unwrap_or(destination.len()),
        };
        return destination[..cut].to_ascii_lowercase();
    };
    let scheme = scheme.to_ascii_lowercase();
    if scheme == "local" || scheme == PULL_SCHEME {
        return format!("{scheme}:");
    }
    let rest = &destination[scheme.len() + 3..];
    let authority = rest.split(['/', '?', '#']).next().unwrap_or_default();
    let host_port = authority.rsplit_once('@').map_or(authority, |(_, h)| h);
    if host_port.is_empty() {
        return format!("{scheme}:");
    }
    let host_port = host_port.to_ascii_lowercase();
    // The port follows the last ':' outside an IPv6 literal's brackets.
    let (host, port) = match host_port.rfind(':') {
        Some(i) if !host_port[i..].contains(']') => (&host_port[..i], Some(&host_port[i + 1..])),
        _ => (host_port.as_str(), None),
    };
    let default_port = match scheme.as_str() {
        "http" | "ws" => Some("80"),
        "https" | "wss" => Some("443"),
        "amqp" => Some("5672"),
        "amqps" => Some("5671"),
        _ => None,
    };
    match port {
        Some(p) if !p.is_empty() && Some(p) != default_port => format!("{scheme}://{host}:{p}"),
        _ => format!("{scheme}://{host}"),
    }
}

// ---- the in-process delivery sink (scheme `local`) -----------------------------------------

/// The in-process delivery sink — the `local` scheme among the transports. Delivers a
/// co-deployed inter-process hop WITHOUT leaving the engine: instead of dialing a transport,
/// it reconstructs the [`InboundMessage`] the destination encodes and re-enters the engine
/// through the SAME [`EngineHandle::dispatch`] seam every transport uses. Registered directly
/// in `build_engine_runtime` (it captures the engine handle, so it cannot ride the bare
/// `TransportFactory::register_sink` fn-ptr).
///
/// Actor-safe: like every sink it runs on the tokio side (the outbox tick loop), OFF the
/// `Rc`-based actor thread; `dispatch` enqueues an `EngineRequest::Dispatch` on the engine
/// mpsc — a fresh serialized turn, never a nested call (identical to the timer poller).
///
/// Auth-free: delivery is BELOW the transport auth layer — no credential is presented or
/// required. Header propagation is load-bearing: the reconstructed message carries the row's
/// `headers` (so `x-uetr` correlates the hop via `<q:alias expression="header.x-uetr">`) PLUS
/// a `traceparent` header restored from the persisted trace context (so C6 coverage gets its
/// `trace_id`).
#[cfg(feature = "transport")]
pub struct LocalDeliverySink {
    engine: EngineHandle,
}

#[cfg(feature = "transport")]
impl LocalDeliverySink {
    pub fn new(engine: EngineHandle) -> LocalDeliverySink {
        LocalDeliverySink { engine }
    }

    /// Reconstruct the [`InboundMessage`] a `local://<module_key>/<channel>` delivery encodes:
    /// `channel` + `module_key`/`tenant` parsed from the destination; `headers` = the row's
    /// headers PLUS the restored `traceparent`; `idempotency_key` = the `outbox_key` (drives
    /// inbox dedup, so `explicit_event_id` is true). A malformed destination is a permanent
    /// failure (a retry can never re-shape it).
    fn reconstruct(message: &OutboundMessage) -> Result<InboundMessage, Diagnostic> {
        let (tenant, module_key, channel) = parse_local_destination(&message.destination)
            .ok_or_else(|| {
                Diagnostic::error(
                    crate::codes::OUTBOUND_SEND_FAILED,
                    format!(
                        "local delivery destination '{}' is not a \
                         'local://<module_key>/<channel>' URI",
                        message.destination
                    ),
                )
            })?;
        let mut headers = message.headers.clone();
        if let Some(traceparent) = message
            .traceparent
            .as_deref()
            .map(str::trim)
            .filter(|t| !t.is_empty())
        {
            headers.insert(
                crate::telemetry::TRACEPARENT_HEADER.to_string(),
                traceparent.to_string(),
            );
        }
        Ok(InboundMessage {
            tenant,
            module_key,
            channel,
            headers,
            body: message.body.clone().into(),
            content_type: message.content_type.clone(),
            idempotency_key: message.outbox_key.clone(),
            explicit_event_id: true,
            received_at: now_rfc3339(),
            cloud_event: None,
        })
    }
}

#[cfg(feature = "transport")]
impl MessageSink for LocalDeliverySink {
    fn schemes(&self) -> Vec<String> {
        vec!["local".to_string()]
    }

    fn send<'a>(&'a self, message: &'a OutboundMessage) -> BoxFuture<'a, SendOutcome> {
        Box::pin(async move {
            let inbound = match LocalDeliverySink::reconstruct(message) {
                Ok(inbound) => inbound,
                Err(diagnostic) => return SendOutcome::PermanentFailure(diagnostic),
            };
            // Mirror `EngineIntake::deliver`: Ok ⇒ delivered (first-observer owns it); an
            // unavailable engine actor ⇒ retryable (a later tick redelivers, inbox dedup
            // absorbs it); every reject diagnostic ⇒ permanent (poison isolation) — except a
            // target that is not parked at its wait yet, which is held and retried.
            match self.dispatch_until_parked(inbound).await {
                Ok(_) => SendOutcome::Delivered,
                Err(diagnostic) if is_engine_unavailable(&diagnostic) => {
                    SendOutcome::RetryableFailure(diagnostic)
                }
                // The database was unreachable while the delivery ran (nothing committed, or it
                // committed with its dedup record): retried with the outbox backoff, like an
                // unavailable engine — never poisoned for a database restart.
                Err(diagnostic)
                    if diagnostic
                        .attributes
                        .get(crate::dispatch::TRANSIENT_ATTR)
                        .is_some_and(|v| v == "true") =>
                {
                    SendOutcome::RetryableFailure(diagnostic)
                }
                // Another delivery of the same event committed first: it was processed exactly
                // once, so this delivery is done.
                Err(diagnostic)
                    if diagnostic.code == crate::codes::INBOUND_DUPLICATE_CONCURRENT =>
                {
                    SendOutcome::Delivered
                }
                // A reject the engine marks retry-safe (nothing was executed — e.g. the target
                // instance is claimed by another lane or replica right now) is retried with the
                // outbox's backoff, not poisoned.
                Err(diagnostic)
                    if diagnostic
                        .attributes
                        .get(crate::dispatch::ACK_DISPOSITION_ATTR)
                        .map(String::as_str)
                        == Some(crate::dispatch::ACK_DISPOSITION_REQUEUE) =>
                {
                    SendOutcome::RetryableFailure(diagnostic)
                }
                // The target has not parked at the wait yet (the sender's step committed before
                // the receiver's did). Retried with the outbox's backoff, for a bounded number of
                // attempts; after that the row takes the ordinary poison posture (kept, visible,
                // redriven at the horizon), so nothing is lost either way.
                Err(diagnostic) if is_wait_pending(&diagnostic) => {
                    SendOutcome::RetryableFailure(diagnostic.with_attribute(
                        crate::outbox_dispatch::BOUNDED_RETRY_ATTR,
                        WAIT_PENDING_MAX_ATTEMPTS.to_string(),
                    ))
                }
                Err(diagnostic) => SendOutcome::PermanentFailure(diagnostic),
            }
        })
    }
}

/// How long the `local` sink holds a delivery whose target is not parked at its wait yet before
/// handing it back to the outbox: one re-dispatch after each of these pauses (155 ms in all). The
/// race this covers is one step of the receiving instance — milliseconds — so most deliveries go
/// through on the first or second pause without ever touching the outbox's backoff.
#[cfg(feature = "transport")]
const WAIT_PENDING_PAUSES_MS: [u64; 5] = [5, 10, 20, 40, 80];

/// Outbox attempts a wait-pending delivery is retried for before it takes the poison posture.
/// With the default backoff (base 1 s, doubling, full jitter) the eight attempts span up to about
/// four minutes.
#[cfg(feature = "transport")]
const WAIT_PENDING_MAX_ATTEMPTS: i32 = 8;

#[cfg(feature = "transport")]
fn is_wait_pending(diagnostic: &Diagnostic) -> bool {
    diagnostic
        .attributes
        .get(crate::dispatch::WAIT_PENDING_ATTR)
        .is_some_and(|v| v == "true")
}

#[cfg(feature = "transport")]
impl LocalDeliverySink {
    /// Dispatch, and while the engine answers that the target is not parked at its wait yet,
    /// pause and dispatch the same message again ([`WAIT_PENDING_PAUSES_MS`]). Safe to repeat: a
    /// wait-pending refusal executed nothing and wrote no inbox record. Returns the last answer.
    async fn dispatch_until_parked(
        &self,
        inbound: InboundMessage,
    ) -> Result<crate::DispatchOutcome, Diagnostic> {
        for pause in WAIT_PENDING_PAUSES_MS {
            match self.engine.dispatch_continuation(inbound.clone()).await {
                Err(diagnostic) if is_wait_pending(&diagnostic) => {
                    tokio::time::sleep(std::time::Duration::from_millis(pause)).await;
                }
                answer => return answer,
            }
        }
        self.engine.dispatch_continuation(inbound).await
    }
}

/// Split a `local://<module_key>/<channel>` destination into `(tenant, module_key, channel)`.
/// `module_key` is the version-bearing `"<tenant>/<module>/<version>"` triple, so the channel
/// is the LAST path segment and the tenant is the FIRST.
#[cfg(feature = "transport")]
fn parse_local_destination(destination: &str) -> Option<(String, String, String)> {
    let rest = destination.strip_prefix("local://")?;
    let (module_key, channel) = rest.rsplit_once('/')?;
    if module_key.is_empty() || channel.is_empty() {
        return None;
    }
    let tenant = module_key.split('/').next().filter(|t| !t.is_empty())?;
    Some((
        tenant.to_string(),
        module_key.to_string(),
        channel.to_string(),
    ))
}

/// The one transient failure the dispatch surface reports (mirrors
/// `sutra_transport_spi::EngineIntake`): the engine actor being gone. Everything else under
/// `SUTRA.RUNTIME.UNEXPECTED` is a dispatch crash and stays a permanent reject.
#[cfg(feature = "transport")]
pub(crate) fn is_engine_unavailable(diagnostic: &Diagnostic) -> bool {
    diagnostic.code == crate::codes::RUNTIME_UNEXPECTED
        && diagnostic.message == "engine actor is not running"
}

#[cfg(feature = "transport")]
fn now_rfc3339() -> String {
    time::OffsetDateTime::now_utc()
        .format(&time::format_description::well_known::Rfc3339)
        .unwrap_or_default()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn authority_ignores_path_and_credentials() {
        assert_eq!(
            destination_authority("HTTPS://user:pw@Api.Example.test:443/a/b?q=1"),
            "https://api.example.test"
        );
        assert_eq!(
            destination_authority("http://example.test:8081/x"),
            "http://example.test:8081"
        );
        assert_eq!(
            destination_authority("amqp://broker.test:5672/queue-a"),
            destination_authority("amqp://broker.test/queue-b")
        );
        assert_eq!(
            destination_authority("http://[::1]:9000/p"),
            "http://[::1]:9000"
        );
    }

    #[test]
    fn authority_of_a_schemeless_destination() {
        assert_eq!(
            destination_authority("local://acme/demoflow/1.0.0/in"),
            "local:"
        );
        assert_eq!(destination_authority("pull://acme/flow/1.0.0/c"), "pull:");
        assert_eq!(destination_authority("test:///only-path"), "test:");
        assert_eq!(destination_authority("1bad://host/path"), "1bad://host");
        assert_eq!(destination_authority("no-scheme/path"), "no-scheme");
    }

    struct FixedSink {
        schemes: Vec<String>,
        outcome: SendOutcome,
    }

    impl MessageSink for FixedSink {
        fn schemes(&self) -> Vec<String> {
            self.schemes.clone()
        }

        fn send<'a>(&'a self, _message: &'a OutboundMessage) -> BoxFuture<'a, SendOutcome> {
            Box::pin(async move { self.outcome.clone() })
        }
    }

    /// Counts its drains.
    struct DrainCountingSink {
        schemes: Vec<String>,
        drains: std::sync::atomic::AtomicUsize,
    }

    impl MessageSink for DrainCountingSink {
        fn schemes(&self) -> Vec<String> {
            self.schemes.clone()
        }

        fn send<'a>(&'a self, _message: &'a OutboundMessage) -> BoxFuture<'a, SendOutcome> {
            Box::pin(async { SendOutcome::Delivered })
        }

        fn drain<'a>(&'a self) -> BoxFuture<'a, ()> {
            Box::pin(async move {
                // Still pending at the first poll, so the registry has to come back to it.
                tokio::task::yield_now().await;
                self.drains
                    .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            })
        }
    }

    #[tokio::test]
    async fn a_stop_drains_each_sink_once() {
        let counting = |schemes: &[&str]| {
            Arc::new(DrainCountingSink {
                schemes: schemes.iter().map(|s| s.to_string()).collect(),
                drains: Default::default(),
            })
        };
        let two_schemes = counting(&["one", "ones"]);
        let one_scheme = counting(&["two"]);
        let mut registry = SinkRegistry::new();
        registry.register(Arc::clone(&two_schemes) as Arc<dyn MessageSink>);
        registry.register(Arc::clone(&one_scheme) as Arc<dyn MessageSink>);
        // A sink without a `drain` of its own.
        registry.register(Arc::new(FixedSink {
            schemes: vec!["plain".to_string()],
            outcome: SendOutcome::Delivered,
        }));

        registry.drain().await;

        let drains =
            |sink: &DrainCountingSink| sink.drains.load(std::sync::atomic::Ordering::SeqCst);
        assert_eq!(drains(&two_schemes), 1, "once, not once per scheme");
        assert_eq!(drains(&one_scheme), 1);
    }

    fn message(destination: &str) -> OutboundMessage {
        OutboundMessage {
            destination: destination.to_string(),
            headers: BTreeMap::new(),
            body: b"{}".to_vec(),
            content_type: Some("application/json".to_string()),
            outbox_key: "ob-1".to_string(),
            traceparent: None,
        }
    }

    #[test]
    fn scheme_of_parses_rfc3986_schemes() {
        assert_eq!(scheme_of("https://host/cb"), Some("https"));
        assert_eq!(scheme_of("rabbitmq://u:p@host:5672/q"), Some("rabbitmq"));
        assert_eq!(scheme_of("amqp+tls://host/q"), Some("amqp+tls"));
        assert_eq!(scheme_of("no-scheme-here"), None);
        assert_eq!(scheme_of("://empty"), None);
        assert_eq!(scheme_of("1nvalid://x"), None);
        assert_eq!(scheme_of("ht tp://x"), None);
    }

    #[test]
    fn registry_resolves_by_destination_scheme_case_insensitively() {
        let mut registry = SinkRegistry::new();
        registry.register(Arc::new(FixedSink {
            schemes: vec!["http".to_string(), "https".to_string()],
            outcome: SendOutcome::Delivered,
        }));
        registry.register(Arc::new(FixedSink {
            schemes: vec!["rabbitmq".to_string()],
            outcome: SendOutcome::Delivered,
        }));

        assert!(registry.resolve("https://host/cb").is_some());
        assert!(registry.resolve("HTTP://host/cb").is_some());
        assert!(registry.resolve("rabbitmq://u:p@host:5672/q").is_some());
        assert!(registry.resolve("kafka://host/topic").is_none());
        assert!(registry.resolve("not-a-uri").is_none());
        assert_eq!(registry.schemes(), vec!["http", "https", "rabbitmq"]);
    }

    #[tokio::test]
    async fn send_answers_the_tri_state_the_dispatcher_maps() {
        let delivered = FixedSink {
            schemes: vec!["http".to_string()],
            outcome: SendOutcome::Delivered,
        };
        let retryable = FixedSink {
            schemes: vec!["http".to_string()],
            outcome: SendOutcome::RetryableFailure(Diagnostic::error(
                "SUTRA.RUNTIME.UNEXPECTED",
                "connect refused",
            )),
        };
        let msg = message("http://host/cb");
        assert_eq!(delivered.send(&msg).await, SendOutcome::Delivered);
        assert!(matches!(
            retryable.send(&msg).await,
            SendOutcome::RetryableFailure(_)
        ));
    }

    #[cfg(feature = "transport")]
    #[test]
    fn parse_local_destination_splits_module_key_and_channel() {
        assert_eq!(
            parse_local_destination("local://acme/demoflow/1.0.0/demoflow-in"),
            Some((
                "acme".to_string(),
                "acme/demoflow/1.0.0".to_string(),
                "demoflow-in".to_string()
            ))
        );
        // Not a local:// URI / no channel segment / empty parts → None.
        assert_eq!(parse_local_destination("https://host/cb"), None);
        assert_eq!(parse_local_destination("local://demoflow-in"), None);
        assert_eq!(parse_local_destination("local:///demoflow-in"), None);
    }

    #[cfg(feature = "transport")]
    #[test]
    fn reconstruct_preserves_x_uetr_and_restores_traceparent() {
        let mut headers = BTreeMap::new();
        headers.insert("x-uetr".to_string(), "UETR-123".to_string());
        headers.insert("content-type".to_string(), "application/json".to_string());
        let msg = OutboundMessage {
            destination: "local://acme/demoflow/1.0.0/demoflow-in".to_string(),
            headers,
            body: b"{\"amount\":10}".to_vec(),
            content_type: Some("application/json".to_string()),
            outbox_key: "ob-42".to_string(),
            traceparent: Some("00-abc-def-01".to_string()),
        };

        let inbound = LocalDeliverySink::reconstruct(&msg).expect("well-formed local destination");
        assert_eq!(inbound.tenant, "acme");
        assert_eq!(inbound.module_key, "acme/demoflow/1.0.0");
        assert_eq!(inbound.channel, "demoflow-in");
        // Correlation header rides through verbatim (load-bearing for C6 union-find).
        assert_eq!(
            inbound.headers.get("x-uetr").map(String::as_str),
            Some("UETR-123")
        );
        // traceparent restored from the persisted trace context (load-bearing for trace_id).
        assert_eq!(
            inbound
                .headers
                .get(crate::telemetry::TRACEPARENT_HEADER)
                .map(String::as_str),
            Some("00-abc-def-01")
        );
        // outbox_key becomes the explicit idempotency key (inbox dedup).
        assert_eq!(inbound.idempotency_key, "ob-42");
        assert!(inbound.explicit_event_id);
        assert_eq!(inbound.body.into_inner(), b"{\"amount\":10}");
    }

    #[cfg(feature = "transport")]
    #[test]
    fn reconstruct_rejects_a_malformed_local_destination() {
        // A destination with no channel segment can never be re-shaped by a retry — `send`
        // maps this `Err` to `SendOutcome::PermanentFailure` (poison isolation).
        let msg = message("local://no-channel-segment");
        let err = LocalDeliverySink::reconstruct(&msg).expect_err("malformed destination");
        assert_eq!(err.code, crate::codes::OUTBOUND_SEND_FAILED);
    }
}
