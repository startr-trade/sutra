//! Channels + the intake pipeline — the engine's inbound surface
//! (the engine dispatcher, the inbound chain, and the channel registry, the
//! channel-config loader, and the HTTP trigger transport). The intake ordering, the frozen
//! `validation.*` summary names, the validator payload-shape, and the emission kinds are
//! all contract-frozen — a change here is a wire-contract change.
//!
//! The NORMATIVE pipeline, per transport delivery:
//! 1. inbox dedup (first-observer-wins — [`stores::InboxStore`] hook; sutra-persistence
//!    provides the durable impl),
//! 2. decode (channel codec; FATAL short-circuits to the reject posture),
//! 3. tier-1 structural (intrinsic to the codec's [`sutra_codec_spi::DecodeResult`]),
//! 4. tier-2 content validators (`<q:validators>` chain; a validator crash becomes a
//!    synthetic `SUTRA.RUNTIME.VALIDATOR.UNCAUGHT` ERROR issue — never a dropped message),
//! 5. the FROZEN `validation.*` summary variables,
//! 6. alias materialisation ([`stores::AliasStore`] hook; `onConflict` reject/correlate),
//! 7. `<q:onValidation mode=…>` route / reject,
//! 8. dispatch (start-event routing — multi-start `<q:source>` message-type match),
//! 9. ack per ack-mode (`on-persist` → 202 + any respond-and-continue receipt; `on-complete` → the sync reply
//!    rides the connection; broker-style deferred acks via [`ack::DeferredAckRegistry`]).
//!
//! Under the sync executor the scope is activation dispatch only: channel-delivered RELAYS
//! to waiting instances, durable outbox delivery, and broker transports belong to the
//! stateful path — `<q:send>` emissions land in an [`stores::OutboxSink`] (collected +
//! persist hook, not delivered).
//!
//! Stateful-path seams: [`sink`] (scheme-keyed [`MessageSink`] + [`SinkRegistry`] the
//! outbox dispatcher delivers through), [`source`] ([`TriggerSource`] broker-consumer
//! lifecycle, [`LeaderGate`] singleton token, [`InboundIntake`] delivery hook), and the
//! re-exported [`telemetry`] name facade.
#![forbid(unsafe_code)]

// --- pure channel MODEL (always compiled; wasm-clean — the deploy-time lint's surface) ---
/// Media-type matching, shared with the codec layer: it lives in the SPI so a schema codec can
/// negotiate its own format by content-type exactly as a channel does. Re-exported here because
/// every existing `crate::content_type::accepts` call site reads better unqualified.
pub use sutra_codec_spi::content_type;

pub mod ack;
pub mod auth;
pub mod bridge;
pub mod capacity;
pub mod cloudevents;

/// The header a transport hands over its broker's own id for a message in. Reserved: a transport
/// overwrites whatever a sender put there. What `<q:source dedupKey="<scheme>.message-id">` reads.
pub const NATIVE_MESSAGE_ID_HEADER: &str = "sutra-native-message-id";
pub mod codes;
pub mod config;
pub mod diag;
pub mod endpoint_claims;
pub mod held_claims;
pub mod inline;
pub mod intake;
pub mod owner_scopes;
pub mod policy;
pub mod receipt;
pub mod redaction;
pub mod redaction_window;
pub mod registry;
pub mod reply_head;
pub mod shard_metrics;
pub mod sink;
pub mod stores;
pub mod transport_audit;
pub mod validators;

// --- async TRANSPORT spine (feature `transport`, on by default; tokio/axum/hyper) ---
#[cfg(feature = "transport")]
pub mod audit;
#[cfg(feature = "transport")]
pub mod audit_attempts;
#[cfg(feature = "transport")]
mod audit_chain;
#[cfg(feature = "transport")]
pub mod audit_files;
#[cfg(feature = "transport")]
pub mod audit_shipper;
#[cfg(feature = "transport")]
pub mod audit_spool;
#[cfg(feature = "transport")]
pub mod connectivity;
#[cfg(feature = "transport")]
pub mod dispatch;
#[cfg(feature = "transport")]
pub mod engine_scope;
#[cfg(feature = "transport")]
pub mod external_task;
#[cfg(feature = "transport")]
pub mod http;
#[cfg(feature = "transport")]
pub mod http_sink;
#[cfg(feature = "transport")]
pub mod inline_chain;
#[cfg(feature = "transport")]
pub mod outbox_dispatch;
#[cfg(feature = "transport")]
mod outbox_scheduler;
#[cfg(feature = "transport")]
pub mod source;
#[cfg(feature = "transport")]
pub mod uncorrelated;

/// Contract-frozen telemetry names (spans / metrics / attribute keys) — defined once in
/// `sutra_executor::telemetry`, re-exported here so channel-side call sites and the OTLP
/// exporter share the same constants.
pub use sutra_executor::telemetry;
// `ChannelBinding::new` takes a `DeploymentId` in its public signature; re-export it so
// downstream crates (the vendor transports) that only depend on `sutra-channels` can name it.
pub use sutra_executor::DeploymentId;

pub use ack::DeferredAckRegistry;
#[cfg(feature = "transport")]
pub use audit::{
    AuditAttempt, AuditEvent, AuditListener, AuditPoint, AuditSink, SpoolRecord, AUDIT_BATCH_MAX,
    AUDIT_BATCH_MAX_BYTES, AUDIT_CAPTURE_HEADER, AUDIT_CAPTURE_MEDIA, AUDIT_SINK_WRITE_FAILED,
};
#[cfg(feature = "transport")]
pub use audit_attempts::{
    AttemptRecords, AuditAttemptTracker, HandOverSwitch, HeldRecords, OpenAttempt,
    HAND_OVER_MAX_ATTEMPT_BYTES,
};
#[cfg(feature = "transport")]
pub use audit_files::{AuditFilesConfig, ClearErased, ClearFilter, JsonlFileStore};
#[cfg(feature = "transport")]
pub use audit_shipper::{
    spawn_audit_shipper, spawn_audit_shipper_held, ShipperConfig, ShipperHandle, ShipperProgress,
};
#[cfg(feature = "transport")]
pub use audit_spool::{
    AuditSpool, AuditSpoolConfig, AuditSpoolMetrics, AuditSpoolSender, SpoolDropped, SpoolErased,
    SpoolError, SpoolReader,
};
#[cfg(feature = "transport")]
pub use bridge::replica_id;
pub use bridge::{
    AliasRecord, InstanceBridge, InstanceClaimOutcome, OutboxEmission, SuspendedInstance,
    TimerWaitRecord,
};
pub use capacity::{
    CallSelector, CapacityPool, CapacityPoolStore, InMemoryCapacityPools, SlotAcquisition,
    SlotDirection, SlotRequest, CAPACITY_CALL_HEADER, CAPACITY_CALL_KEY_HEADER,
    CAPACITY_POOL_HEADER,
};
pub use config::{
    load_channel_definitions, ChannelBinding, ChannelDefinition, Namespace, SessionEnd,
    UncorrelatedRoute, UNLABELED_LABEL,
};
pub use diag::Diagnostic;
#[cfg(feature = "transport")]
pub use dispatch::{
    ChannelCallPoisonFire, ChannelCallPoisonOutcome, ChannelEngine, DeferredDispatch,
    DispatchOutcome, InboundMessage, InlineChain, RelayReplyContext, ResolvedResume,
    ScheduledStartFire, ScheduledStartOutcome, SyncReply, TimerFireOutcome, ACK_DISPOSITION_ATTR,
    ACK_DISPOSITION_REQUEUE, SCHEDULE_CHANNEL, TRANSIENT_ATTR, WAIT_PENDING_ATTR,
};
pub use endpoint_claims::{
    deployment_owner, describe_endpoint_refusal, find_endpoint_collisions, DeclaredEndpoint,
    EndpointClaim, EndpointCollision, EndpointSharing, UNLABELED_PACKAGE_LABEL,
};
#[cfg(feature = "transport")]
pub use engine_scope::EngineScope;
#[cfg(feature = "transport")]
pub use external_task::{
    parse_pull_destination, CompletedTask, ExternalTask, ExternalTaskLimits, ExternalTaskNotifier,
    ExternalTaskRows, ExternalTaskService, FailedTask, FetchRequest, ParkRequest, PullDeliverySink,
    TaskLockView,
};
pub use held_claims::{ClaimHold, ClaimKey, DueClaims, HeldClaim, HeldClaims, HoldState};
#[cfg(feature = "transport")]
pub use http::{
    channel_router, channel_router_dynamic, clamp_http_max_body_bytes, http_max_body_bytes,
    http_routes_of, http_routes_of_resolved, install_http_max_body_bytes, shard_index_of,
    spawn_engine, spawn_engine_sharded, ChannelRouteTable, EngineHandle, EngineShard, HttpRouteSet,
    IntakeGauge, IntakeGuard, IntakeKey, CHANNEL_MAX_BODY_BYTES_KEY, DEFAULT_HTTP_MAX_BODY_BYTES,
    MAX_HTTP_MAX_BODY_BYTES, MIN_HTTP_MAX_BODY_BYTES,
};
#[cfg(feature = "transport")]
pub use http_sink::{shared_client_tls_config, HttpSink};
pub use inline::{
    InlineCaller, InlineCallerRegistry, InlineChunk, InlineChunkSink, InlineFailure, InlineResponse,
};
#[cfg(feature = "transport")]
pub use inline_chain::{InlineHandoff, StreamFrame};
pub use intake::{InboundChain, IntakeOutcome};
#[cfg(feature = "transport")]
pub use outbox_dispatch::{
    encode_wire_message, spawn_concurrent_dispatch_loop, spawn_dispatch_loop, ClaimedOutboxRow,
    DeliveryObservation, DispatchStats, LiveDeploymentSet, OutboxConcurrency, OutboxDispatcher,
    OutboxDispatcherHandle, OutboxRowStore, OutboxSignal, OutboxWorkCounters, OutboxWorkSnapshot,
    PoisonedDelivery, RetryPolicy, BOUNDED_RETRY_ATTR,
};
pub use owner_scopes::{OwnerScope, OwnerScopes};
pub use policy::{
    ActiveInstanceCount, AllowAllFeatureProvider, Clock, ConcurrencyStore,
    DefaultTenantQuotaEnforcer, FeatureProvider, InMemoryActiveInstanceCount,
    InMemoryConcurrencyStore, PayloadCapPolicy, QuotaCheckResult, StaticTenantConfigSource,
    SystemClock, TenantConfig, TenantConfigSource, TenantQuotaEnforcer, TenantQuotas,
};
#[cfg(feature = "transport")]
pub use redaction_window::{RedactionWindow, REDACTION_WINDOW_MAX};
pub use registry::{message_types_can_overlap, wait_subscriptions};
pub use registry::{
    ChannelRegistry, CodecRegistry, DrainingSink, FormatRegistry, HandlerMatch, HandlerResolution,
    PredicateFault, ProcessModuleRegistry, RelayTarget, SelectorFault, WaitSubscription,
    CODEC_BUILTIN_URN_PREFIX,
};
pub use shard_metrics::{ShardLaneMetrics, ShardRouterMetrics};
pub use sink::{
    destination_authority, scheme_of, BoxFuture, MessageSink, OutboundMessage, SendOutcome,
    SinkRegistry, PULL_SCHEME,
};
#[cfg(feature = "transport")]
pub use source::{
    AckDecision, AlwaysLeading, DeferredSettle, DeliveryDisposition, DeliveryDropRecord,
    InboundIntake, IntakeWindow, LeaderGate, TriggerSource,
};
pub use stores::{
    AliasStore, CollectingOutbox, DedupCheckOutcome, InMemoryAliasStore, InMemoryInboxStore,
    InMemoryIncidentSink, InboundIncident, InboxStore, IncidentSink, OutboxSink, PendingDedup,
};
pub use transport_audit::{
    is_transport_event_type, transport_audit, transport_audit_masked, transport_audit_payload,
    transport_audit_payload_clear, transport_event_type, CapturingTransportAuditJournal,
    NoopTransportAuditJournal, TransportAuditContext, TransportAuditEvent, TransportAuditJournal,
    TransportAuditOutcome, TransportAuditRegistry, TransportAuditScope,
    AUDIT_JOURNAL_DEPLOYMENT_HEADER, AUDIT_JOURNAL_HEADER, AUDIT_JOURNAL_HEADERS,
    AUDIT_JOURNAL_INSTANCE_HEADER,
};
pub use validators::{
    ContentValidator, DmnContentValidator, SrlContentValidator, ValidatorRegistry, ValidatorTier,
};
// The redactor SPI lives in its own thin crate (`sutra-redactor-spi`) — the per-standard
// `sutra-redactor-<std>` crates depend only on it, not on all of `sutra-channels`. Re-exported
// here so the intake call site can name the types without a direct dependency line everywhere.
pub use redaction::{
    mask_projection, mask_projection_listed, MaskedSpan, RedactorRun, REDACTED_MARKER,
};
pub use sutra_redactor_spi::{
    run_redactor, ContentRedactor, RedactionLocator, RedactionOutcome, RedactorRegistry,
};
