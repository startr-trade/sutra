//! Stable diagnostic-code strings — the exact `SUTRA.*` diagnostic codes
//! this crate raises.

/// A redactor that declares the classes it targets located a span under a code that is not among
/// them. The span is masked. Logged at WARN once for each deployment, redactor and code.
pub const REDACT_UNDECLARED_CODE: &str = "SUTRA.REDACT.UNDECLARED_CODE";

pub const RESOLVE_CHANNEL_UNKNOWN: &str = "SUTRA.RESOLVE.CHANNEL.UNKNOWN";
pub const RESOLVE_MODULE_NOT_FOUND: &str = "SUTRA.RESOLVE.MODULE.NOT_FOUND";

/// A configuration property held an invalid value (e.g. a negative payload cap) — raised at
/// construction/validation time (the `SUTRA.CONFIG.PROPERTY.INVALID` code).
pub const CONFIG_PROPERTY_INVALID: &str = "SUTRA.CONFIG.PROPERTY.INVALID";

/// A connection property written as a reference resolved to blank — a set-but-empty variable, an
/// empty secret file — so the transport treats it as unset and its built-in default applies (or a
/// required property is refused). Logged at WARN, naming the channel, the property and the
/// reference; not a refusal. The explicit-empty form `${NAME:}` says blank is intended and is not
/// warned about.
pub const CONFIG_PROPERTY_BLANK_REFERENCE: &str = "SUTRA.CONFIG.PROPERTY.BLANK_REFERENCE";

pub const CHANNEL_AUTH_MISSING_SCHEME: &str = "SUTRA.CHANNEL.AUTH.MISSING_SCHEME";
pub const CHANNEL_AUTH_SCHEME_INVALID: &str = "SUTRA.CHANNEL.AUTH.SCHEME_INVALID";
pub const CHANNEL_NAME_COLLISION: &str = "SUTRA.CHANNEL.NAME.COLLISION";
/// A deployment claims an exclusive inbound endpoint (an HTTP route, a queue, a subscription, a
/// consumer group) another active deployment holds. The deploy is refused; the old state serves.
pub const DEPLOY_ENDPOINT_COLLISION: &str = "SUTRA.DEPLOY.ENDPOINT.COLLISION";
/// A deployment takes an endpoint from another version of the same tenant and module.
/// Not a refusal: the older version drains. Its running instances finish on it, and the channels
/// only it declares stay served by it until it retires; this names them, and the timer starts that
/// stop with the drain.
pub const DEPLOY_ENDPOINT_SUPERSEDED: &str = "SUTRA.DEPLOY.ENDPOINT.SUPERSEDED";
/// A deployment changes an inbound channel an older version of its owner has instances parked on:
/// its inbound auth, codec, schema, address or transport, or it serves that channel's endpoint
/// under another name. A warning: the parked instances resume through what the new version serves.
pub const DEPLOY_ENDPOINT_CHANNEL_CHANGED: &str = "SUTRA.DEPLOY.ENDPOINT.CHANNEL_CHANGED";
/// A deployment adds a start event on a channel an older version of its owner waits on, with a
/// message type that can overlap. A reply that correlates to a parked instance still resumes it;
/// one that does not now starts an instance of the new version. A warning.
pub const DEPLOY_ENDPOINT_START_ON_WAIT: &str = "SUTRA.DEPLOY.ENDPOINT.START_ON_WAIT";
/// A deployment in a folder is an older version than one its owner already has there on a shared
/// endpoint, so it does not serve: in a folder the highest version wins, at every scan and restart.
pub const DEPLOY_ENDPOINT_OUTRANKED: &str = "SUTRA.DEPLOY.ENDPOINT.OUTRANKED";
/// `sutra lint`: the active set holds this same version under another file name. Replacing that file
/// replaces it; under any other name a folder keeps the old content and refuses the new.
pub const DEPLOY_ENDPOINT_SAME_VERSION_ELSEWHERE: &str =
    "SUTRA.DEPLOY.ENDPOINT.SAME_VERSION_ELSEWHERE";
/// Deployments running when the engine came up share an endpoint that now belongs to one owner. They
/// keep running; a new deployment claiming it is refused.
pub const DEPLOY_ENDPOINT_ALREADY_SHARED: &str = "SUTRA.DEPLOY.ENDPOINT.ALREADY_SHARED";
/// A folder archive's label or endpoint identity cannot be stored in the holder record: too long, or
/// it holds a NUL. Only that archive fails.
pub const DEPLOY_ENDPOINT_UNRECORDABLE: &str = "SUTRA.DEPLOY.ENDPOINT.UNRECORDABLE";
/// A channel binds a path another transport serves on the engine's shared listener, so that
/// transport's route answers first and the channel never receives anything.
pub const DEPLOY_ENDPOINT_SHADOWED: &str = "SUTRA.DEPLOY.ENDPOINT.SHADOWED";
/// A deploy or undeploy was stored durably, but the flip that should have followed failed. The
/// stored state is what a restart serves; this replica still serves its previous state.
pub const DEPLOY_ACTIVATE_FLIP_FAILED: &str = "SUTRA.DEPLOY.ACTIVATE.FLIP_FAILED";
/// A check ran where a channel's transport declares no endpoint claims, so that channel could not
/// be checked. A warning: the engine that links the transport still runs the check at deploy.
pub const DEPLOY_ENDPOINT_UNCHECKED: &str = "SUTRA.DEPLOY.ENDPOINT.UNCHECKED";
/// A deployment's data stores would share rows with another deployment's. Sharing a connection is
/// a legitimate deployment choice, so this only ever warns.
pub const DEPLOY_DATASTORE_SHARED_CONNECTION: &str = "SUTRA.DEPLOY.DATASTORE.SHARED_CONNECTION";
pub const CHANNEL_TRANSPORT_UNKNOWN: &str = "SUTRA.CHANNEL.TRANSPORT.UNKNOWN";
/// A call on a synchronous outbound channel (`ack-mode: on-complete`) was reached by a pass that
/// cannot carry an in-memory chain — a broadcast fan-out, or a resume driven by an outbox poison
/// wake — so it takes the async path instead: outbox delivery, durable park, correlated
/// response. Warned at load for a process that starts from a broadcast channel, and logged again
/// each time it happens.
pub const CHANNEL_SYNC_CALL_DEGRADED: &str = "SUTRA.CHANNEL.SYNC_CALL_DEGRADED";
/// A synchronous outbound channel's destination scheme has no inline caller in this engine build
/// — a load-time error, never a silent fallback to the async path.
pub const CHANNEL_SYNC_CALLER_MISSING: &str = "SUTRA.CHANNEL.SYNC_CALLER_MISSING";

pub const INBOUND_REJECTED_AUTH: &str = "SUTRA.INBOUND.REJECTED.AUTH";
pub const INBOUND_REJECTED_TENANT_CHANNEL_NOT_ALLOWED: &str =
    "SUTRA.INBOUND.REJECTED.TENANT_CHANNEL_NOT_ALLOWED";
/// An inbound HTTP request failed CloudEvents extraction (missing required
/// attribute, malformed envelope, bad `time`, bad `data_base64`) → 400.
pub const INBOUND_REJECTED_CLOUDEVENT: &str = "SUTRA.INBOUND.REJECTED.CLOUDEVENT";
pub const INBOUND_PAYLOAD_TOO_LARGE: &str = "SUTRA.INBOUND.PAYLOAD_TOO_LARGE";
/// An inbound HTTP request body exceeded the transport's body ceiling
/// (`sutra.http.max-body-bytes`, or the channel's `max-body-bytes` override) → 413. Raised
/// while the body is read, before any decode; distinct from [`INBOUND_PAYLOAD_TOO_LARGE`],
/// which is the codec-side payload cap every transport shares.
pub const INBOUND_BODY_TOO_LARGE: &str = "SUTRA.INBOUND.BODY_TOO_LARGE";
/// An inbound HTTP request body broke off before it was fully read (the caller went away,
/// or the stream failed) → 400.
pub const INBOUND_BODY_UNREADABLE: &str = "SUTRA.INBOUND.BODY_UNREADABLE";
/// A channel's feature-gate expression resolved to false — the dispatcher rejects the
/// inbound before any executor work (the `SUTRA.INBOUND.FEATURE_DISABLED` code).
pub const INBOUND_FEATURE_DISABLED: &str = "SUTRA.INBOUND.FEATURE_DISABLED";
/// Tenant rate-quota (sliding 60 s window) exceeded (the `SUTRA.INBOUND.QUOTA_EXCEEDED_RATE` code).
pub const INBOUND_QUOTA_EXCEEDED_RATE: &str = "SUTRA.INBOUND.QUOTA_EXCEEDED_RATE";
/// Tenant concurrent-instance quota exceeded (the `SUTRA.INBOUND.QUOTA_EXCEEDED_CONCURRENT` code).
pub const INBOUND_QUOTA_EXCEEDED_CONCURRENT: &str = "SUTRA.INBOUND.QUOTA_EXCEEDED_CONCURRENT";
/// A per-channel `max-concurrent-instances` cap is full — the inbound is a busy-signal
/// reject (the `SUTRA.INBOUND.CHANNEL_AT_CAPACITY` code).
pub const INBOUND_CHANNEL_AT_CAPACITY: &str = "SUTRA.INBOUND.CHANNEL_AT_CAPACITY";
/// The capacity pool a channel draws from (`pool:`) has no free slot for a new inbound
/// instance — the delivery is a busy-signal reject, like a full channel cap.
pub const INBOUND_POOL_EXHAUSTED: &str = "SUTRA.INBOUND.POOL.EXHAUSTED";
/// A channel names a capacity pool (`pool:`) the engine configuration does not declare
/// (`sutra.capacity-pools.<name>.*`) — the deployment fails to load.
pub const CONFIG_CHANNEL_POOL_UNDECLARED: &str = "SUTRA.CONFIG.CHANNEL.POOL_UNDECLARED";
/// A channel names a capacity pool whose `tenants` allow-list does not contain the channel's
/// tenant — the deployment fails to load.
pub const CONFIG_CHANNEL_POOL_TENANT_NOT_ALLOWED: &str =
    "SUTRA.CONFIG.CHANNEL.POOL_TENANT_NOT_ALLOWED";
/// A channel's `session-end:` block is malformed: declared on an outbound channel, an unknown
/// key, a non-boolean `on-reply`, or an `on-message` that does not name another inbound channel
/// of the same file.
pub const CONFIG_CHANNEL_SESSION_END_INVALID: &str = "SUTRA.CONFIG.CHANNEL.SESSION_END_INVALID";
/// A channel's `uncorrelated:` block is malformed (not a mapping, an unknown key, a `start` that
/// names no process id, nothing declared) or is declared on an outbound channel. At package lint
/// the same code also reports a `start` that names no process of the deployment, or a process
/// with no start event on the channel.
pub const CONFIG_CHANNEL_UNCORRELATED_INVALID: &str = "SUTRA.CONFIG.CHANNEL.UNCORRELATED_INVALID";
/// A message a wait subscribes to correlated to no live instance. Logged at WARN, and recorded in
/// the deployment's audit journal as `inbound.RELAY_UNCORRELATED`, on every transport, whether the
/// message is refused or starts the channel's `uncorrelated: start` process.
pub const INBOUND_RELAY_UNCORRELATED: &str = "SUTRA.INBOUND.RELAY_UNCORRELATED";
/// A channel's `pool-call-key:` is malformed (not `header.<name>`) or is declared on a channel
/// that draws from no capacity pool (`pool:`).
pub const CONFIG_CHANNEL_POOL_CALL_KEY_INVALID: &str = "SUTRA.CONFIG.CHANNEL.POOL_CALL_KEY_INVALID";
/// An inbound broker delivery was refused for good and the transport's settle removes it: SQS
/// deletes it, Kafka commits past it, Pub/Sub acks it, RabbitMQ and AMQP reject it to whatever
/// dead-letter route the broker has, the file transport moves it to `.failed/`. Logged at WARN
/// with the refusal's own code as `cause_code`, and recorded in the deployment's audit journal as
/// `inbound.DELIVERY_DROPPED`.
pub const INBOUND_DELIVERY_DROPPED: &str = "SUTRA.INBOUND.DELIVERY_DROPPED";
/// An inbound broker delivery carried an event id already seen on its channel, so it was settled
/// without running: the first delivery owns the event.
pub const INBOUND_DUPLICATE_DELIVERY: &str = "SUTRA.INBOUND.DUPLICATE_DELIVERY";
pub const INBOUND_CODEC_NOT_FOUND: &str = "SUTRA.INBOUND.CODEC_NOT_FOUND";
pub const INBOUND_CAPABILITY_MISMATCH: &str = "SUTRA.INBOUND.CAPABILITY_MISMATCH";
pub const INBOUND_NO_START_EVENT_FOR_MESSAGE_TYPE: &str =
    "SUTRA.INBOUND.NO_START_EVENT_FOR_MESSAGE_TYPE";
pub const INBOUND_AMBIGUOUS_HANDLER: &str = "SUTRA.INBOUND.AMBIGUOUS_HANDLER";
/// A start event's `<q:source filterExpression>` could not be decided for one message: the
/// predicate errored, or returned a non-boolean. The start event is treated as NOT eligible
/// (fail closed) and the dispatch continues, because another subscriber may legitimately match
/// and one broken process must not deny a shared channel. Parse and determinism failures cannot
/// surface here — activation refuses a deployment whose selectors do not compile.
pub const INBOUND_SELECT_PREDICATE_FAILED: &str = "SUTRA.INBOUND.SELECT_PREDICATE_FAILED";
/// A start event's selector could not be COMPILED at activation: a malformed
/// `messageTypePattern`, or a `filterExpression` that does not parse or is not deterministic.
/// Activation refuses the deployment, so such a selector never reaches the inbound path — where
/// a malformed pattern used to be skipped in silence and match nothing at all.
pub const SELECTOR_COMPILE_FAILED: &str = "SUTRA.RESOLVE.SELECTOR_COMPILE_FAILED";
pub const INBOUND_VALIDATION_REJECT: &str = "SUTRA.INBOUND.VALIDATION_REJECT";
pub const INBOUND_VALIDATION_ERROR: &str = "SUTRA.INBOUND.VALIDATION_ERROR";
pub const INBOUND_PERSISTENCE_REQUIRED: &str = "SUTRA.INBOUND.PERSISTENCE_REQUIRED";
/// Two deliveries of the same event (the same idempotency key on the same channel) ran at the
/// same time and the other one's step committed first; this delivery's step rolled back. The event
/// was processed exactly once. An in-process delivery treats it as delivered; a transport caller
/// gets it as a conflict.
pub const INBOUND_DUPLICATE_CONCURRENT: &str = "SUTRA.INBOUND.DUPLICATE_CONCURRENT";
/// A delivery with an explicit event id or a declared body-path dedup key could not be checked for
/// a duplicate, because the dedup store did not answer. It is refused, not processed: nothing ran and nothing was recorded, so a
/// retry is safe. HTTP answers 503; a broker delivery goes back for redelivery.
pub const INBOUND_DEDUP_CHECK_UNAVAILABLE: &str = "SUTRA.INBOUND.DEDUP_CHECK_UNAVAILABLE";
/// An earlier delivery of this event has a dedup record, but a synchronous-call chain still holds
/// it: that delivery is running, or it failed and could not release the record. Whether it was
/// processed is not known yet, so this delivery is refused and retried, never swallowed as a
/// duplicate. HTTP answers 503; a broker delivery goes back for redelivery.
pub const INBOUND_DEDUP_IN_DOUBT: &str = "SUTRA.INBOUND.DEDUP_IN_DOUBT";
pub const INBOUND_ALIAS_CONFLICT_REJECT: &str = "SUTRA.INBOUND.ALIAS_CONFLICT_REJECT";
/// A NON-IDEMPOTENT process (`<q:process idempotent="false">`, the default) failed during
/// execution. Blind redelivery-and-reprocess would duplicate side effects, so the inbound is
/// CONSUMED (ack, no requeue — at-most-once) and the failure is recorded as a durable incident.
/// An idempotent process (`idempotent="true"`) is retried (NackRequeue) instead.
pub const INBOUND_NON_IDEMPOTENT_FAILURE: &str = "SUTRA.INBOUND.NON_IDEMPOTENT_FAILURE";
pub const INBOUND_ALIAS_FEEL_EVAL_FAILED: &str = "SUTRA.INBOUND.ALIAS_FEEL_EVAL_FAILED";
pub const INBOUND_ALIAS_MULTI_NOT_LIST: &str = "SUTRA.INBOUND.ALIAS_MULTI_NOT_LIST";

// ---- deferred acking (`ack-mode: on-complete`, broker transports) ---------------------------

/// A broker delivery's settle callbacks were registered on the [`crate::DeferredAckRegistry`]
/// — the transport ack is held until the instance's terminal event.
pub const ACK_DEFERRED_REGISTERED: &str = "SUTRA.ACK.DEFERRED_REGISTERED";
/// A deferred ack fired — the registered instance reached `INSTANCE_COMPLETED`.
pub const ACK_DEFERRED_ACKED: &str = "SUTRA.ACK.DEFERRED_ACKED";
/// A deferred nack fired — the registered instance reached `INSTANCE_FAILED` (permanent
/// reject; the broker source executes its `NackDrop`/DLQ posture).
pub const ACK_DEFERRED_NACKED: &str = "SUTRA.ACK.DEFERRED_NACKED";
/// The deferred-ack registry hit its bounded capacity — the OLDEST entry was evicted with
/// a nack (operator-visible failure mode, never a memory leak).
pub const ACK_DEFERRED_OVERFLOW: &str = "SUTRA.ACK.DEFERRED_OVERFLOW";
/// A deferred-ack entry outlived the configured timeout — the sweep nacked it (the broker
/// slot frees; the instance keeps running and inbox dedup absorbs any redelivery).
pub const ACK_DEFERRED_TIMEOUT: &str = "SUTRA.ACK.DEFERRED_TIMEOUT";
/// A broker channel declared `ack-mode: on-complete` on a transport that has no deferred
/// settle path yet — the channel runs `on-persist` and this startup diagnostic says so
/// (loud degrade, never silent).
pub const ACK_ON_COMPLETE_UNSUPPORTED: &str = "SUTRA.ACK.ON_COMPLETE_UNSUPPORTED";

pub const VALIDATE_VALIDATOR_NOT_FOUND: &str = "SUTRA.VALIDATE.VALIDATOR_NOT_FOUND";
pub const RUNTIME_VALIDATOR_UNCAUGHT: &str = "SUTRA.RUNTIME.VALIDATOR.UNCAUGHT";

/// A `<q:redactor ref=…>` names a redactor not present in the RedactorRegistry — fail closed.
pub const VALIDATE_REDACTOR_NOT_FOUND: &str = "SUTRA.VALIDATE.REDACTOR_NOT_FOUND";
/// A redactor threw (`Err` or panic) while locating spans — the engine over-masks the whole
/// payload on every observability surface (fail-closed): never leaking, never crashing intake.
pub const RUNTIME_REDACTOR_UNCAUGHT: &str = "SUTRA.RUNTIME.REDACTOR.UNCAUGHT";
pub const RUNTIME_UNEXPECTED: &str = "SUTRA.RUNTIME.UNEXPECTED";
pub const RUNTIME_RELAY_CORRELATION_NOT_FOUND: &str = "SUTRA.RUNTIME.RELAY.CORRELATION_NOT_FOUND";
pub const RUNTIME_RESUME_INSTANCE_NOT_FOUND: &str = "SUTRA.RUNTIME.RESUME.INSTANCE_NOT_FOUND";
pub const RUNTIME_RESUME_NOT_SUSPENDED: &str = "SUTRA.RUNTIME.RESUME.NOT_SUSPENDED";
/// A relay correlated to a parked instance names a wait node the instance is NOT parked at —
/// a late answer for a loop iteration the token already left, or a duplicate of a relay that
/// already resumed it. Refused before anything executes; the parked instance is untouched.
pub const RUNTIME_RESUME_NOT_WAITING: &str = "SUTRA.RUNTIME.RESUME.NOT_WAITING";
/// A parked instance's PINNED deployment id cannot be read back as a deployment id (a
/// corrupt/legacy snapshot column). Both resume paths — relay and timer — refuse the
/// resume rather than fall back to the deployment the delivery arrived under: an instance
/// pinned to one deployment must never silently run on another. The parked instance is
/// untouched, so the delivery is safe to redeliver once the pin is repairable.
/// (The sibling condition — a READABLE pin whose definition is no longer registered — keeps
/// the long-standing `SUTRA.RESOLVE.MODULE.NOT_FOUND` the timer path already raised.)
pub const RUNTIME_RESUME_PIN_UNRESOLVABLE: &str = "SUTRA.RUNTIME.RESUME.PIN_UNRESOLVABLE";
/// Another replica holds this instance's ownership claim (two replicas advancing one instance is
/// the failure this prevents). It is answered in two cases. A resume that finds the claim taken
/// refuses to rehydrate: nothing was loaded, executed or committed. A pass that lost its claim
/// while it ran (its step found another owner, or an instance that had moved on) has run, and its
/// result is discarded: nothing of it was written, though what its tasks did outside the engine
/// stands. Both are RETRY-SAFE and stamped as such. The relay path tags the diagnostic
/// [`crate::ACK_DISPOSITION_REQUEUE`] so the broker redelivers under its own backoff; the timer
/// path defers the due row and re-fires later. A running pass keeps its claim for at most
/// `sutra.instance.max-pass-duration`; a crashed owner's claim is cleared by the
/// `StuckInstanceScanner` after `sutra.instance.claim-timeout`, never held forever.
pub const RUNTIME_RESUME_CLAIM_HELD: &str = "SUTRA.RUNTIME.RESUME.CLAIM_HELD";
/// A park has values to encrypt, or subject keys to index, and no key anchor: neither the
/// snapshot nor the deployment carries a tenant label to derive the key from. Nothing is written,
/// rather than the values stored in the clear.
pub const RUNTIME_SNAPSHOT_KEY_ANCHOR_MISSING: &str = "SUTRA.RUNTIME.SNAPSHOT.KEY_ANCHOR_MISSING";
pub const OUTBOUND_ENCODE_FAILED: &str = "SUTRA.OUTBOUND.ENCODE_FAILED";
/// A message the flow produced failed the validation of the very codec that was about to put it
/// on the wire, so it was not sent.
///
/// Validation is a property of the contract, not of a direction. A channel that binds a
/// schema-backed codec asserts that what crosses it conforms — and a flow that renders its own
/// payload (a template) bypasses the encode path entirely, so without this check the engine
/// would validate every byte it accepts and none of the bytes it emits. The same codec answers
/// both directions: its decode step IS its validator, so asking it to read back what the flow
/// just produced is the symmetric question, with no second contract to keep in step.
///
/// Fail-closed by default and for the inbound reason: a flow that declared no posture toward a
/// validation failure has said nothing about handling one, so the invalid message must not leave.
/// Schema-less egress is untouched — a bare format never rejects, so there is no contract to
/// fail.
pub const OUTBOUND_VALIDATION_REJECT: &str = "SUTRA.OUTBOUND.VALIDATION_REJECT";
/// The codec governing an outbound message refused to seal it (its `PayloadCodec::seal`
/// returned an error), so it was not sent. Sealing runs after the read-back passed: the message
/// was valid, and the codec could not apply its last transform (a signature, for example, when
/// its key is unusable). Fail-closed for the same reason as a validation reject.
pub const OUTBOUND_SEAL_FAILED: &str = "SUTRA.OUTBOUND.SEAL_FAILED";
/// A `<q:reply status>` cannot answer: outside 200–599, a redirect with no `Location` header, or
/// an expression whose value is not a whole number. Refused by the deploy-time lint when the
/// status is a literal, and at the answer (a 500) when an expression gives a bad value.
pub const OUTBOUND_REPLY_STATUS_INVALID: &str = "SUTRA.OUTBOUND.REPLY_STATUS_INVALID";
/// A `<q:header>` on a synchronous `<q:reply>` cannot be a response header: its name is not an
/// HTTP token or is one the HTTP layer or the engine sets itself, or its value holds a control
/// character. Refused by the lint for the name, and at the answer (a 500) for the value. The
/// diagnostic names the header, never its value.
pub const OUTBOUND_REPLY_HEADER_INVALID: &str = "SUTRA.OUTBOUND.REPLY_HEADER_INVALID";
/// A deployment's codec could not resolve the references its own configuration names (its
/// `PayloadCodec::bind_refs` returned an error), so the deployment is refused rather than
/// started with a codec that would fail every message. The diagnostic names the codec and the
/// reference, never a resolved value.
pub const CODEC_BIND_REFS_FAILED: &str = "SUTRA.CODEC.BIND_REFS_FAILED";
pub const OUTBOUND_SEND_FAILED: &str = "SUTRA.OUTBOUND.SEND.FAILED";
pub const OUTBOUND_HTTP_AUTH_REF_UNRESOLVED: &str = "SUTRA.OUTBOUND.HTTP.AUTH_REF_UNRESOLVED";
pub const OUTBOUND_HTTP_MTLS_UNSUPPORTED: &str = "SUTRA.OUTBOUND.HTTP.MTLS_UNSUPPORTED";
/// An outbox entry for a pooled outbound channel is waiting for a free slot: it was put back
/// without counting a delivery attempt and is re-checked on the next dispatch tick. Recorded as
/// the entry's last diagnostic so the wait is visible.
pub const OUTBOUND_POOL_WAITING: &str = "SUTRA.OUTBOUND.POOL.WAITING";
/// A channel-call request was still waiting for a pool slot when its instance finished, so the
/// request was never sent (the entry is kept, marked terminal, and stays redrivable).
pub const OUTBOUND_POOL_ABANDONED: &str = "SUTRA.OUTBOUND.POOL.ABANDONED";
pub const PARSE_YAML_PARSE_ERROR: &str = "SUTRA.PARSE.YAML.PARSE_ERROR";

// ---- channel-call / timer codes -------------------------------------------------------------

/// A channel-call task parked but NONE of its declared `<q:alias>` expressions resolved to
/// a value — the park would be unresumable, so the step is refused (fail closed).
pub const DISPATCH_CHANNEL_CALL_ALIAS_UNRESOLVED: &str =
    "SUTRA.DISPATCH.CHANNEL_CALL.ALIAS_UNRESOLVED";
/// A channel-call task's output-mapping expression failed to evaluate against the
/// correlated response payload.
pub const DISPATCH_CHANNEL_CALL_OUTPUT_MAPPING_FAILED: &str =
    "SUTRA.DISPATCH.CHANNEL_CALL.OUTPUT_MAPPING_FAILED";
/// A relay correlated to a channel-call node sitting in a `<q:retry>` BACKOFF window: the
/// response belongs to a DEAD attempt (its timeout fired, or its delivery was terminally
/// poisoned, and that failure already consumed one slot of the task's budget). Fail-closed
/// reject — the parked instance is untouched; the backoff re-drive will re-issue the request,
/// and the counterpart's answer to THAT attempt resumes the instance normally. Mirrors the
/// durable-FAILED posture: the alias stays live so the caller gets this honest verdict instead
/// of a "no live instance" miss.
pub const DISPATCH_CHANNEL_CALL_RETRY_PENDING: &str = "SUTRA.DISPATCH.CHANNEL_CALL.RETRY_PENDING";

// ---- durable failure state -------------------------------------------------------------------

/// The addressed instance is durably FAILED (`sutra.status=FAILED`): a fatal step killed it and
/// the failure commit recorded that verdict. Every resume path fails CLOSED on this — a relay
/// correlating to it, and a timer fire claiming one of its rows, both raise this code instead of
/// re-driving a dead instance. Distinct from `SUTRA.RUNTIME.RESUME.NOT_SUSPENDED` (which means
/// "not parked", e.g. mid-flight) precisely so an operator can tell "needs a human" from "try
/// later"; the timer poller also keys on it to resolve the row rather than hot-loop the fire.
/// Recovery is an operator action (inspect + cancel); admin retry/undo of a FAILED instance is not
/// part of this surface.
pub const DISPATCH_INSTANCE_FAILED: &str = "SUTRA.DISPATCH.INSTANCE_FAILED";

/// A `<q:send required>` (or `<q:reply required>`) outbound entry was POISONED by the outbox
/// dispatcher — a permanent delivery failure on a delivery the author declared must not fail
/// silently. Recorded ONCE per entry as a durable incident (the row then sits at the poison
/// horizon, still visible and still redrivable — at-least-once is never traded for silence).
pub const OUTBOUND_REQUIRED_DELIVERY_FAILED: &str = "SUTRA.OUTBOUND.REQUIRED_DELIVERY_FAILED";

/// An outbox entry exhausted `sutra.outbox.retry.max-attempts` and was marked TERMINAL: the
/// dispatcher will not schedule it again.
///
/// This exists because the outbox otherwise retries FOREVER — the historical (and still DEFAULT,
/// when the key is unset) posture, chosen so at-least-once is never traded for silence. The cost
/// of retrying forever is that an undeliverable entry is indistinguishable from a slow one, and it
/// pins its deployment out of quiescence. With a ceiling configured, exhaustion becomes a
/// first-class, observable event instead: the row is flagged `poisoned` (V604) rather than
/// deleted, so it stays visible and redrivable, and ONE durable incident is recorded — composing
/// with the [`OUTBOUND_REQUIRED_DELIVERY_FAILED`] latch so a `required` entry that already alerted
/// does not alert twice, while a non-required entry (which never alerts on poison) finally does.
pub const OUTBOUND_DELIVERY_ATTEMPTS_EXHAUSTED: &str = "SUTRA.OUTBOUND.DELIVERY_ATTEMPTS_EXHAUSTED";

// ---- the external-task (pull) surface ------------------------------------------------------

/// A worker's fetch-and-lock / complete / failure request was malformed or out of the operator's
/// configured bounds (`sutra.external-task.*`) — a missing `workerId`, an unparsable ISO-8601
/// duration, or a `lockDuration`/`asyncResponseTimeout`/`maxTasks` above its ceiling. Rejected
/// LOUDLY rather than clamped: a worker that thinks it holds a two-hour lock and actually holds a
/// one-minute one is a duplicate-execution bug waiting to happen.
pub const EXTERNAL_TASK_REQUEST_INVALID: &str = "SUTRA.EXTERNAL_TASK.REQUEST_INVALID";

/// No external task with that id is parked on any live deployment.
pub const EXTERNAL_TASK_NOT_FOUND: &str = "SUTRA.EXTERNAL_TASK.NOT_FOUND";

/// The task exists but ANOTHER worker holds an unexpired lock on it. Fail-closed: the caller is
/// not the owner, so its completion/failure is refused rather than allowed to race the owner's.
pub const EXTERNAL_TASK_LOCK_HELD: &str = "SUTRA.EXTERNAL_TASK.LOCK_HELD";

/// The task exists and the caller no longer holds its lock — it expired (so the task is
/// fetchable again, possibly already re-fetched) or was released by a failure. This is the stale
/// worker's answer, and it must fail closed: a lapsed lock is exactly the window in which a
/// second worker may already be executing the same task.
pub const EXTERNAL_TASK_LOCK_LOST: &str = "SUTRA.EXTERNAL_TASK.LOCK_LOST";

/// The task exhausted its retry budget and is TERMINAL — retained with its last error for
/// inspection (the pull-side twin of the outbox's poison horizon), but never fetched, completed
/// or failed again.
pub const EXTERNAL_TASK_TERMINAL: &str = "SUTRA.EXTERNAL_TASK.TERMINAL";

/// The worker held a valid lock, but the engine refused the completion when it re-entered the
/// ordinary inbound path (no correlating instance, a validation reject, or the actor being
/// unavailable). The task row is NOT deleted — it stays locked for the grace window and becomes
/// fetchable again after it, so the work is never silently dropped.
pub const EXTERNAL_TASK_COMPLETION_REJECTED: &str = "SUTRA.EXTERNAL_TASK.COMPLETION_REJECTED";
