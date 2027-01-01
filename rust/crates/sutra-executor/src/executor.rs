//! The synchronous token-graph executor (SYNC subset). Single
//! -threaded; each `execute_sync` call constructs its own internal state.
//!
//! serviceTask task-kind routing follows the contract precedence: reserved ops (`coverage:`) →
//! template suffix → decision suffix → `channel:` (a channel-call task PARKS; Rust-only) →
//! the registered task-function fallback (there is no serviceTask bean SPI).
//!
//! Behaviours worth calling out:
//! - Wait states (userTask / message catch) inside a driven graph raise
//!   `SUTRA.RUNTIME.UNEXPECTED` — the stateful path is `executeStateful`/`resume`.
//! - Template renders bind `responseBody` as a UTF-8 string (`FeelValue` has no bytes
//!   variant), which is byte-identical to the rendered payload on the reply path.
//! - Listener panics are swallowed via `catch_unwind` (listener failures never propagate).

use std::cell::RefCell;
use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::rc::Rc;
use std::sync::Arc;
use std::time::Instant;

use async_recursion::async_recursion;

use sutra_bpmn::model::{
    BoundaryKind, DataMapping, EndThrow, Node, ParamBinding, ProcessDefinition, SequenceFlow,
    StoreWrite, ThrowKind,
};
use sutra_bpmn::qbindings::{NodeBindings, OnNoMatch, ReplyBinding, ReplyMode, SendBinding};
use sutra_bpmn::SutraError;
use sutra_feel::FeelValue;

use crate::audit_point::{audit_point_record, AuditPointRecord, MessageTextPolicy};
use crate::codes;
use crate::coverage::{
    encode_coverage_cycle, CoverageCorrelation, CoverageCycle, CoverageFragment,
    CoverageMetricStore, COVERAGE_CYCLE_HEADER,
};
use crate::datastore::{DataStore, DataStoreRegistry, DataStoreTx, StoreError};
use crate::deployment::{ArtifactType, DeploymentId};
use crate::emission::{CloudEventLite, Emission, EmissionKind, EmissionSink};
use crate::error::ExecError;
use crate::failure_text::{decode_reads_protected, mask_failure_text};
use crate::gateway_state::{CarriedState, GatewayState};
use crate::listener::{
    bounded_masked_list, masked_items_of_list, named_item, redaction_list, ClearAudit,
    DispatchEvent, ExecutionListener, InstanceEvent, MaskedItem, MaskedPart, MaskedSpan,
    ReplyEvent, TaskEvent, TimerEvent, TokenEvent, REDACT_SENSITIVE_VARIABLE, REDACT_SENT_MESSAGE,
};
use crate::registry::{
    AuthRef, AuthRefResolverRegistry, DecisionEngineRegistry, DecisionRegistry, ScriptRegistry,
    TaskContextView, TaskError, TaskRegistry, TemplateEngineRegistry, TemplateRegistry,
};
use crate::variables::{feel_to_json, feel_to_json_without_nulls, json_to_feel, Variables};

/// Path coverage — the conventional store name a coverage-tracking module declares.
const COVERAGE_OP_PREFIX: &str = "coverage:";
/// The channel-call task prefix.
const CHANNEL_CALL_PREFIX: &str = "channel:";

type CondEval = dyn Fn(&str, &Variables) -> Result<bool, ExecError>;
type ValEval = dyn Fn(&str, &Variables) -> Result<FeelValue, ExecError>;
type ProcessResolver = dyn Fn(&str) -> Result<Option<Arc<ProcessDefinition>>, ExecError>;
type ModuleResolver = dyn Fn(&DeploymentId, &str) -> Option<Arc<ProcessDefinition>>;
/// The resolved deployment configuration (`package.yaml` `properties:`) of one deployment — what
/// a timer expression reads as `config.<key>`.
type DeploymentConfigResolver = dyn Fn(&DeploymentId) -> Option<Arc<BTreeMap<String, String>>>;

/// A FEEL condition evaluator backed by `sutra-feel`'s boolean evaluation.
pub fn feel_condition_evaluator() -> impl Fn(&str, &Variables) -> Result<bool, ExecError> {
    |expr: &str, vars: &Variables| {
        sutra_feel::expressions::eval_boolean(expr, vars.as_feel_context())
            .map_err(|e| ExecError::Diagnostic(SutraError::new(&e.code, e.message)))
    }
}

/// A FEEL value evaluator backed by `sutra-feel`'s value evaluation.
pub fn feel_value_evaluator() -> impl Fn(&str, &Variables) -> Result<FeelValue, ExecError> {
    |expr: &str, vars: &Variables| {
        sutra_feel::expressions::eval(expr, vars.as_feel_context())
            .map_err(|e| ExecError::Diagnostic(SutraError::new(&e.code, e.message)))
    }
}

/// Outcome of a synchronous execution.
#[derive(Debug, Clone)]
pub struct ExecResult {
    /// UUID assigned by the executor.
    pub instance_id: String,
    /// Variable map captured at the end event.
    pub outputs: Variables,
    /// Node ids the token traversed.
    pub visited_nodes: HashSet<String>,
}

impl ExecResult {
    pub fn output(&self, name: &str) -> Option<&FeelValue> {
        self.outputs.get(name)
    }
}

/// A timer wait state scheduled by THIS execution pass (Rust-only):
/// an intermediate timer catch the token parked at, or a timer boundary armed on a parked
/// host task. The park step records it as a TIMER `waiting_event` row due at `due_at`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TimerWait {
    /// The timer node — a `TimerCatchEvent`, a BPMN timer boundary, or a synthesized
    /// `<taskId>#timeout` boundary.
    pub node_id: String,
    /// RFC 3339 due timestamp (computed from the ISO-8601 duration at park time).
    pub due_at: String,
}

/// Outcome of a stateful execution pass ([`TokenExecutor::execute_stateful_from`] /
/// [`TokenExecutor::resume`]). `Completed`
/// carries the end-event outputs exactly like [`ExecResult`]; `Suspended` carries the
/// snapshot the persistence layer encodes so a later relay can resume.
#[derive(Debug, Clone)]
// One value for each pass, moved once to whoever commits it: the difference in size does not pay
// for an indirection in the public shape.
#[allow(clippy::large_enum_variant)]
pub enum StatefulExecResult {
    Completed {
        instance_id: String,
        outputs: Variables,
        visited_nodes: HashSet<String>,
    },
    Suspended {
        instance_id: String,
        /// Wait-state nodes the token parked at — the suspend frontier. Timer BOUNDARY
        /// nodes are NOT part of this frontier (they are not token positions); they ride
        /// `timer_waits` only. An intermediate timer catch appears in BOTH (it is the
        /// token position AND a timer row).
        waiting_nodes: Vec<String>,
        /// Union of nodes done before this pass and during it (insertion-ordered,
        /// deduplicated) — what a later resume's reconstruction walk may follow.
        completed_nodes: Vec<String>,
        /// The full variable context at the quiescent point.
        variables: Variables,
        /// The routed start event of the ORIGINAL pass (multi-start replay).
        start_node: Option<String>,
        /// Timer wait rows scheduled FRESH by this pass — the park step commits
        /// them atomically with the snapshot. Timers armed in an earlier pass and still
        /// pending are NOT re-listed (their due-at must not reset on a re-park).
        timer_waits: Vec<TimerWait>,
        /// Respond-and-continue: true when this park is a `<q:reply continue>` detach —
        /// the dispatcher builds + flushes the produced reply (`responseBody`) to the caller now,
        /// and a due-now timer wait self-resumes the remaining nodes.
        detached_reply: bool,
        /// Per declared `<q:coverage>` path, the contiguous-prefix cursor at this quiescent
        /// point. The park step persists it under `sutra.coverage.<pathId>`; a later resume seeds
        /// its cursors from it so coverage marking survives suspend/resume (BTreeMap<pathId,count>).
        coverage_progress: BTreeMap<String, u64>,
        /// Per `<q:retry>` node id, the FAILED-attempt count at this quiescent point
        /// (BTreeMap<nodeId,attempts>). The park step persists it under `sutra.retry.<nodeId>` and
        /// a later resume seeds the executor back from it, so the attempt budget is durable rather
        /// than restarting on every re-drive. AUTHORITATIVE, not additive: a node absent here has
        /// no outstanding failed attempts (its task finally succeeded), so the persisted key is
        /// dropped rather than left to accumulate.
        retry_attempts: BTreeMap<String, u32>,
        /// Per CHANNEL-CALL `<q:retry>` node id sitting in a backoff window at this quiescent
        /// point, the classification code of the failure that parked it
        /// (BTreeMap<nodeId,code>). Persisted under `sutra.retryWait.<nodeId>` — the durable
        /// fact that distinguishes "this call's attempt is DEAD, a backoff timer will re-drive
        /// it" from "this call's attempt is IN FLIGHT, waiting on its response" (both park the
        /// node in `waiting_nodes` with an outstanding `retry_attempts` count, so without this
        /// marker the two states are snapshot-indistinguishable). The dispatcher keys on it: a
        /// relay for a marked node is refused (the response belongs to a dead attempt), and a
        /// due timer on a marked node is the backoff re-drive. AUTHORITATIVE like
        /// `retry_attempts`: a node absent here is not in a backoff window. Registered-task
        /// retries never set it (no in-flight wait exists to disambiguate from), so snapshots
        /// of processes without channel-call retries are byte-identical to pre-F1 ones.
        retry_backoff: BTreeMap<String, String>,
        /// The subset of `waiting_nodes` this pass parked as a NEW wait — the park ran its
        /// side-effects (a request emission, fresh timer rows) and the node needs a fresh wait
        /// row and fresh alias rows. The rest of `waiting_nodes` is carried over unchanged from
        /// the prior pass. A node can appear here even though it was also waiting before this
        /// pass: a loop that brings the token back to a wait node it just left parks a new
        /// iteration of that wait, never a continuation of the old one. On a first pass every
        /// waiting node is fresh.
        fresh_waits: Vec<String>,
        /// The tokens that wait at converging gateways, for the next pass. The park step
        /// persists it and a later resume gives it back.
        carried: CarriedState,
    },
}

impl StatefulExecResult {
    pub fn instance_id(&self) -> &str {
        match self {
            StatefulExecResult::Completed { instance_id, .. }
            | StatefulExecResult::Suspended { instance_id, .. } => instance_id,
        }
    }

    pub fn is_completed(&self) -> bool {
        matches!(self, StatefulExecResult::Completed { .. })
    }
}

/// Builder-assembled synchronous executor.
pub struct TokenExecutor {
    tasks: TaskRegistry,
    condition_evaluator: Box<CondEval>,
    value_evaluator: Box<ValEval>,
    data_stores: Option<Box<DataStoreRegistry>>,
    /// The TYPED coverage-metric + reconstruction-fragment store — the ONLY coverage surface
    /// since the KV covered-set was retired. `mark_coverage`
    /// flips intra-process metric flags here and writes cross-process fragments here; the
    /// `coverage:report` / `coverage:reset` ops read and clear the same flags. `None` (no engine
    /// database) means the deployment has NO coverage — the ops then fail loudly rather than
    /// report a fictitious 0%.
    coverage_metric_store: Option<Rc<dyn CoverageMetricStore>>,
    listeners: Vec<Rc<dyn ExecutionListener>>,
    process_resolver: Option<Box<ProcessResolver>>,
    module_resolver: Option<Box<ModuleResolver>>,
    /// Per-deployment configuration for timer expressions (`config.<key>`). `None` = every
    /// deployment has an empty configuration.
    deployment_config: Option<Box<DeploymentConfigResolver>>,
    /// The codec seam `<q:decode>` runs through. `None` fails a decode step closed.
    message_decode_seam: Option<Rc<dyn MessageDecodeSeam>>,
    /// The codec seam an outbound emission is sealed through. `None` leaves sealing to the commit.
    outbound_seal_seam: Option<Rc<dyn OutboundSealSeam>>,
    emissions: Option<Rc<dyn EmissionSink>>,
    auth_resolvers: Option<Box<AuthRefResolverRegistry>>,
    template_engines: TemplateEngineRegistry,
    /// The deployed artifact bytes / resolved outbound channels. `Arc` because they are
    /// immutable once an activation has built them (execution scale-out §2 row 10): one set is
    /// built per activation and every actor lane's executor points at it, instead of each lane
    /// re-copying the archives' template/script/decision bytes. (The template/decision ENGINES
    /// above stay per-lane — they carry a compiled-template cache, i.e. mutable state.)
    templates: Arc<TemplateRegistry>,
    scripts: Arc<ScriptRegistry>,
    decision_engines: DecisionEngineRegistry,
    decisions: Arc<DecisionRegistry>,
    outbound_channels: Arc<crate::registry::OutboundChannelRegistry>,
    uuid_supplier: Box<dyn Fn() -> String>,
    now_supplier: Box<dyn Fn() -> String>,
    /// The end of the redaction-off window for a deployment, while one is open for it.
    redaction_window: Option<Rc<RedactionWindowSeam>>,
    /// Whether a named audit point keeps message text, and how much of it.
    message_text: MessageTextPolicy,
}

/// Whether redaction is off for a deployment (by its id and instance labels): the window's end
/// when it is.
pub type RedactionWindowSeam = dyn Fn(&DeploymentId, &BTreeMap<String, String>) -> Option<String>;

/// `TokenExecutor` builder — the executor's wiring surface.
pub struct Builder {
    executor: TokenExecutor,
}

/// What a `<q:decode>` produced: the value bound to the target, and the masked projection stored
/// as its `.redacted` companion when the step declares `<q:redactors>`.
#[derive(Debug, Clone)]
pub struct MessageDecodeOutcome {
    pub value: FeelValue,
    pub masked: Option<MaskedProjection>,
}

/// A decoded value as every surface may show it, and the places it masks.
#[derive(Debug, Clone)]
pub struct MaskedProjection {
    pub projection: FeelValue,
    pub spans: Vec<MaskedSpan>,
}

/// Why a `<q:decode>` produced nothing.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MessageDecodeFailureKind {
    /// The codec or a redactor cannot be resolved in this deployment.
    NotFound,
    /// The text is over the engine's payload cap.
    TooLarge,
    /// The codec refused the text.
    Fatal,
}

/// A failed `<q:decode>`. `detail` holds issue codes and paths only: a parser's message or value
/// can quote the input, and the input may be what the flow masks.
#[derive(Debug, Clone)]
pub struct MessageDecodeFailure {
    pub kind: MessageDecodeFailureKind,
    pub detail: String,
    /// The codes of what refused the text, without paths or messages: all that may be quoted when
    /// the text is protected. Empty for a failure that does not come from the codec.
    pub codes: String,
}

/// The codec side of `<q:decode>`. The executor has no codec dependency, so the channel layer
/// implements this over its registries, scoped to the instance's pinned deployment.
pub trait MessageDecodeSeam {
    fn decode_message(
        &self,
        deployment: &DeploymentId,
        binding: &sutra_bpmn::qbindings::MessageDecodeBinding,
        text: &str,
        content_type: Option<&str>,
        vars: &Variables,
    ) -> Result<MessageDecodeOutcome, MessageDecodeFailure>;
}

/// What [`OutboundSealSeam::seal_outbound`] is asked to hold to its contract and seal: one
/// outbound body, the codec the author stated on the `<q:send>` / `<q:reply>` (`None` when it
/// stated none) and the one inferred from the outbound channel it goes out on (empty for a reply
/// or a bare destination).
#[derive(Debug, Clone, Copy)]
pub struct OutboundSealRequest<'a> {
    /// Names the channel (or, lacking one, the destination) in a diagnostic.
    pub label: &'a str,
    pub declared_codec: Option<&'a str>,
    pub channel_codec: &'a str,
    pub body: &'a [u8],
    pub content_type: Option<&'a str>,
    /// Names the emitting node and process in a diagnostic.
    pub site: &'a str,
}

/// The codec side of an outbound emission: validate the body against the governing codec's
/// contract and let the codec seal it, at the emitting node, so the flow can see the exact bytes
/// that will go out (`sent`). The executor has no codec dependency, so the channel layer
/// implements this over its registries.
///
/// `Ok(None)` sends the body as it is (no contract, or the codec does not transform it);
/// `Ok(Some(bytes))` sends `bytes`. An `Err` leaves the emission unsealed: the commit then holds it
/// to the contract again and fails the step with its usual code, so a refusal behaves exactly as
/// it did before this seam existed.
pub trait OutboundSealSeam {
    fn seal_outbound(
        &self,
        deployment: &DeploymentId,
        request: OutboundSealRequest<'_>,
    ) -> Result<Option<Vec<u8>>, String>;
}

/// The span attribute that names the end of a redaction-off window.
const SPAN_REDACTION_OFF: &str = "sutra.redaction_off";

/// The variable every outbound emission binds: a read-only view of what was sent.
pub const SENT_VARIABLE: &str = "sent";

/// The mask `sent.redacted` carries in place of what the message held.
const SENT_REDACTED_MARKER: &str = "[REDACTED]";

impl TokenExecutor {
    /// The declared outbound channels a channel-call resolves against — read by the dispatcher
    /// to tell a synchronous call ([`crate::ResolvedOutboundChannel::sync`]) from an async one.
    pub fn outbound_channels(&self) -> &crate::registry::OutboundChannelRegistry {
        &self.outbound_channels
    }

    pub fn builder(tasks: TaskRegistry) -> Builder {
        Builder {
            executor: TokenExecutor {
                tasks,
                // Walking-skeleton default: a present condition is treated as "always true".
                condition_evaluator: Box::new(|_, _| Ok(true)),
                value_evaluator: Box::new(|_, _| {
                    Err(ExecError::diag(
                        codes::RUNTIME_UNEXPECTED,
                        "No FEEL value evaluator is wired; a data-store key/assignment \
                         expression cannot be evaluated (call \
                         TokenExecutor.Builder#withValueEvaluator).",
                    ))
                }),
                data_stores: None,
                coverage_metric_store: None,
                listeners: Vec::new(),
                process_resolver: None,
                module_resolver: None,
                deployment_config: None,
                emissions: None,
                auth_resolvers: None,
                template_engines: TemplateEngineRegistry::new(),
                templates: Arc::new(TemplateRegistry::new()),
                scripts: Arc::new(ScriptRegistry::new()),
                decision_engines: DecisionEngineRegistry::new(),
                decisions: Arc::new(DecisionRegistry::new()),
                outbound_channels: Arc::new(crate::registry::OutboundChannelRegistry::new()),
                message_decode_seam: None,
                outbound_seal_seam: None,
                uuid_supplier: Box::new(new_uuid),
                redaction_window: None,
                message_text: MessageTextPolicy::default(),
                now_supplier: Box::new(now_utc),
            },
        }
    }

    /// Execute a process to completion (the SYNC subset) with default deployment/labels. The
    /// method is `async` — its store ops await the async SPI; the caller drives it on
    /// the channel-engine actor's current-thread runtime.
    pub async fn execute_sync(
        &self,
        process: &ProcessDefinition,
        initial_variables: Variables,
    ) -> Result<ExecResult, ExecError> {
        self.execute_sync_from(
            process,
            initial_variables,
            DeploymentId::unresolved(),
            BTreeMap::new(),
            None,
        )
        .await
    }

    /// Execute with an explicit deployment identity + labels.
    pub async fn execute_sync_with(
        &self,
        process: &ProcessDefinition,
        initial_variables: Variables,
        deployment: DeploymentId,
        labels: BTreeMap<String, String>,
    ) -> Result<ExecResult, ExecError> {
        self.execute_sync_from(process, initial_variables, deployment, labels, None)
            .await
    }

    /// Execute starting from an explicit Start Event (multi-start routing); `None` uses the
    /// sole start event.
    pub async fn execute_sync_from(
        &self,
        process: &ProcessDefinition,
        initial_variables: Variables,
        deployment: DeploymentId,
        labels: BTreeMap<String, String>,
        start_node_id: Option<&str>,
    ) -> Result<ExecResult, ExecError> {
        self.execute_sync_from_correlated(
            process,
            initial_variables,
            deployment,
            labels,
            start_node_id,
            CoverageCorrelation::default(),
        )
        .await
    }

    /// Like [`Self::execute_sync_from`] but threads the spawn's cross-process
    /// [`CoverageCorrelation`] (business key + trace id) onto the instance, so a
    /// desugar-injected cross-process coverage segment completed on the SYNC path writes a
    /// `coverage_fragment` the union-find can join — parity with
    /// [`Self::execute_stateful_from_correlated`] (without which a sync-eligible participant's
    /// segment fragment carries a NULL business key and never joins the cascade component).
    pub async fn execute_sync_from_correlated(
        &self,
        process: &ProcessDefinition,
        initial_variables: Variables,
        deployment: DeploymentId,
        labels: BTreeMap<String, String>,
        start_node_id: Option<&str>,
        correlation: CoverageCorrelation,
    ) -> Result<ExecResult, ExecError> {
        if !process.is_sync_eligible() {
            return Err(ExecError::diag(
                codes::RUNTIME_UNEXPECTED,
                format!(
                    "Process {} has wait states and cannot run executeSync()",
                    process.id
                ),
            ));
        }

        let instance_id = (self.uuid_supplier)();
        // The `sutra.execute` waterfall span (an OTLP exporter subscribes to these spans
        // without touching this call site).
        let _span = tracing::info_span!(
            crate::telemetry::SPAN_EXECUTE,
            deployment.id = %deployment.value(),
            process.id = %process.id,
            instance.id = %instance_id,
            sutra.redaction_off = tracing::field::Empty,
        );
        self.mark_span(&_span, &deployment, &labels);
        let _span = _span.entered();
        let ctx = Rc::new(RefCell::new(InnerCtx {
            deployment: deployment.clone(),
            labels: labels.clone(),
            instance_id: instance_id.clone(),
            module_id: process.id.clone(),
            module_version: String::new(),
            simulation: false,
            variables: initial_variables,
            failure_masked: Vec::new(),
        }));

        let audit_sink = self.effective_audit_sink(process);
        let (audit_keys, masked_keys) =
            self.audit_correlation_of(process, audit_sink.is_some(), &ctx.borrow().variables);
        let clear = self.clear_audit(
            process,
            audit_sink.is_some(),
            &ctx.borrow().variables,
            &deployment,
            &labels,
        );
        let instance_event = InstanceEvent {
            deployment: deployment.clone(),
            labels: labels.clone(),
            instance_id: instance_id.clone(),
            process_id: process.id.clone(),
            module_version: process.module_version.clone(),
            audit_sink,
            correlation: audit_keys,
            masked: bounded_masked_list(masked_keys),
            clear,
        };
        self.notify(|l| l.on_instance_started(&instance_event));

        let mut state = ExecutionState::new(process, deployment, labels, instance_id, ctx);
        state.cycle = self
            .cycle_at_start(&state.deployment, correlation.cycle.as_deref())
            .await;
        state.correlation = correlation;
        let start = match start_node_id {
            Some(s) if !s.trim().is_empty() => s.to_string(),
            _ => process.start_event()?.id().to_string(),
        };
        state.work.push_back(start);

        let outcome = self.run_to_quiescence(&mut state).await.and_then(|()| {
            if !state.reached_end {
                Err(Signal::Fatal(ExecError::diag(
                    codes::RUNTIME_UNEXPECTED,
                    format!("Process {} did not reach an end event", process.id),
                )))
            } else {
                Ok(())
            }
        });
        if let Err(signal) = outcome {
            let window = self.clear_window(&state.deployment, &state.labels);
            let (e, masked) = masked_error(
                signal_to_error(signal, &state),
                state.process,
                &state.ctx.borrow().variables,
                window.as_deref(),
            );
            let d = e.to_diagnostic();
            let failed = self.failed_event(&instance_event, &state, masked, &d);
            self.notify(|l| l.on_instance_failed(&failed, &d));
            return Err(e);
        }

        self.mark_coverage(process, &state, &instance_event).await;
        let completed = self.instance_event_now(&instance_event, &state);
        self.notify(|l| l.on_instance_completed(&completed));
        Ok(ExecResult {
            instance_id: state.instance_id.clone(),
            outputs: state.end_outputs.clone(),
            visited_nodes: state.visited.clone(),
        })
    }

    // ---- stateful execution (S-X1 wait states) ----------------------------------------

    /// Run a STATEFUL process — one that may park at a wait state — to its next quiescent
    /// point: either `Completed` (an end event with no branch waiting) or `Suspended` (one
    /// or more branches parked; the result carries the snapshot needed to [`Self::resume`]).
    /// Unlike [`Self::execute_sync_from`] this does not require `is_sync_eligible()`.
    pub async fn execute_stateful_from(
        &self,
        process: &ProcessDefinition,
        initial_variables: Variables,
        deployment: DeploymentId,
        labels: BTreeMap<String, String>,
        start_node_id: Option<&str>,
    ) -> Result<StatefulExecResult, ExecError> {
        self.execute_stateful_from_correlated(
            process,
            initial_variables,
            deployment,
            labels,
            start_node_id,
            CoverageCorrelation::default(),
        )
        .await
    }

    /// [`Self::execute_stateful_from`] carrying the inbound pass's coverage correlation dims
    /// — the spawn's trace-id + `<q:alias>` value, stamped onto any cross-process
    /// reconstruction fragment `mark_coverage` writes for this instance.
    #[allow(clippy::too_many_arguments)]
    pub async fn execute_stateful_from_correlated(
        &self,
        process: &ProcessDefinition,
        initial_variables: Variables,
        deployment: DeploymentId,
        labels: BTreeMap<String, String>,
        start_node_id: Option<&str>,
        correlation: CoverageCorrelation,
    ) -> Result<StatefulExecResult, ExecError> {
        let instance_id = (self.uuid_supplier)();
        // `sutra.execute` (stateful activation pass).
        let _span = tracing::info_span!(
            crate::telemetry::SPAN_EXECUTE,
            deployment.id = %deployment.value(),
            process.id = %process.id,
            instance.id = %instance_id,
            sutra.redaction_off = tracing::field::Empty,
        );
        self.mark_span(&_span, &deployment, &labels);
        let _span = _span.entered();
        let ctx = Rc::new(RefCell::new(InnerCtx {
            deployment: deployment.clone(),
            labels: labels.clone(),
            instance_id: instance_id.clone(),
            module_id: process.id.clone(),
            module_version: String::new(),
            simulation: false,
            variables: initial_variables,
            failure_masked: Vec::new(),
        }));

        let audit_sink = self.effective_audit_sink(process);
        let (audit_keys, masked_keys) =
            self.audit_correlation_of(process, audit_sink.is_some(), &ctx.borrow().variables);
        let clear = self.clear_audit(
            process,
            audit_sink.is_some(),
            &ctx.borrow().variables,
            &deployment,
            &labels,
        );
        let instance_event = InstanceEvent {
            deployment: deployment.clone(),
            labels: labels.clone(),
            instance_id: instance_id.clone(),
            process_id: process.id.clone(),
            module_version: process.module_version.clone(),
            audit_sink,
            correlation: audit_keys,
            masked: bounded_masked_list(masked_keys),
            clear,
        };
        self.notify(|l| l.on_instance_started(&instance_event));

        let mut state = ExecutionState::new(process, deployment, labels, instance_id, ctx);
        state.cycle = self
            .cycle_at_start(&state.deployment, correlation.cycle.as_deref())
            .await;
        state.correlation = correlation;
        let start = match start_node_id {
            Some(s) if !s.trim().is_empty() => s.to_string(),
            _ => process.start_event()?.id().to_string(),
        };
        state.work.push_back(start);
        self.drive_stateful(state, &instance_event, start_node_id)
            .await
    }

    /// Re-enter a suspended instance once a relay satisfied one of its parked wait nodes,
    /// restoring `prior_variables` merged with `relay_variables` (relay wins on collision).
    ///
    /// The resume is FRONTIER-BASED: the token continues from `satisfied_wait_node` itself,
    /// and every other node of `prior_waiting` (the snapshot's wait frontier) stays parked
    /// exactly as it was — no request re-sent, no timer re-armed. Nothing upstream of the
    /// satisfied node runs again, so a loop that brings the token back to a wait node it
    /// already passed parks a NEW wait there, any number of times.
    ///
    /// The one piece of state the snapshot does not carry — how many tokens already sit at a
    /// converging gateway — is rebuilt first by a side-effect-free reconstruction walk from the
    /// start event over `completed_nodes` (see [`ExecutionState::ghost`]). That walk executes
    /// nothing, parks nothing and emits nothing; it only counts join arrivals.
    #[allow(clippy::too_many_arguments)]
    pub async fn resume(
        &self,
        process: &ProcessDefinition,
        instance_id: &str,
        completed_nodes: &[String],
        prior_variables: Variables,
        satisfied_wait_node: &str,
        relay_variables: &Variables,
        deployment: DeploymentId,
        labels: BTreeMap<String, String>,
        start_node_id: Option<&str>,
        prior_waiting: &[String],
        prior_coverage: &BTreeMap<String, u64>,
        prior_retry_attempts: &BTreeMap<String, u32>,
        prior_retry_backoff: &BTreeMap<String, String>,
    ) -> Result<StatefulExecResult, ExecError> {
        self.resume_inner(
            process,
            instance_id,
            completed_nodes,
            prior_variables,
            satisfied_wait_node,
            relay_variables,
            deployment,
            labels,
            start_node_id,
            prior_waiting,
            prior_coverage,
            prior_retry_attempts,
            prior_retry_backoff,
            None,
            None,
            false,
            CoverageCorrelation::default(),
            &CarriedState::default(),
        )
        .await
    }

    /// Re-drive a channel-call `<q:retry>` node whose BACKOFF TIMER came due: the node re-runs
    /// its park side-effects — a FRESH request emission, fresh timer boundaries, a fresh
    /// response wait — where an ordinary resume would carry the still-waiting node over
    /// untouched.
    ///
    /// A dedicated entry point rather than an inference inside [`Self::resume`], deliberately:
    /// for a channel-call node the snapshot facts alone cannot distinguish "the backoff came
    /// due" from "a relay arrived for the node mid-retry" (both see the node waiting with an
    /// outstanding attempt count), so the CALLER must derive the verdict from the durable
    /// `retry_backoff` marker it loaded under the instance claim, and say so explicitly here.
    /// (Registered-task re-drives keep riding [`Self::resume`]'s inference — no relay can ever
    /// target a registered task, so the inference is sound there and its contract is pinned.)
    #[allow(clippy::too_many_arguments)]
    pub async fn resume_retry_redrive(
        &self,
        process: &ProcessDefinition,
        instance_id: &str,
        completed_nodes: &[String],
        prior_variables: Variables,
        redrive_node: &str,
        deployment: DeploymentId,
        labels: BTreeMap<String, String>,
        start_node_id: Option<&str>,
        prior_waiting: &[String],
        prior_coverage: &BTreeMap<String, u64>,
        prior_retry_attempts: &BTreeMap<String, u32>,
        prior_retry_backoff: &BTreeMap<String, String>,
        carried: &CarriedState,
    ) -> Result<StatefulExecResult, ExecError> {
        self.resume_inner(
            process,
            instance_id,
            completed_nodes,
            prior_variables,
            redrive_node,
            &Variables::new(),
            deployment,
            labels,
            start_node_id,
            prior_waiting,
            prior_coverage,
            prior_retry_attempts,
            prior_retry_backoff,
            None,
            None,
            true,
            CoverageCorrelation::default(),
            carried,
        )
        .await
    }

    /// Tell every listener that an instance FAILED after its pass returned successfully.
    ///
    /// The caller is the dispatcher, when it refuses to commit a resumed pass (an emission that
    /// breaks its contract, for one). The pass itself ended without error, so the executor never
    /// sent `on_instance_failed`; without this the audit journal would show no `INSTANCE_FAILED`
    /// for an instance that is now durably FAILED, and an `on-complete` acknowledgement waiting on
    /// the instance's terminal event would never settle. The event is built exactly as a pass
    /// builds its own, so it routes to the same audit sink.
    pub fn notify_instance_failed(
        &self,
        process: &ProcessDefinition,
        instance_id: &str,
        deployment: &DeploymentId,
        labels: &BTreeMap<String, String>,
        code: &str,
        message: &str,
    ) {
        // No pass state here, so a process that protects anything shows none of the text.
        let window = self.clear_window(deployment, labels);
        let failure = mask_failure_text(process, None, message, window.as_deref());
        let audit_sink = self.effective_audit_sink(process);
        let clear = (audit_sink.is_some() && window.is_some()).then(|| {
            Box::new(ClearAudit {
                failure: failure.clear.clone(),
                ..Default::default()
            })
        });
        let instance_event = InstanceEvent {
            deployment: deployment.clone(),
            labels: labels.clone(),
            instance_id: instance_id.to_string(),
            process_id: process.id.clone(),
            module_version: process.module_version.clone(),
            audit_sink,
            // The dispatcher holds no pass variables here; the event carries no keys.
            correlation: BTreeMap::new(),
            masked: failure.masked,
            clear,
        };
        let mut d = ExecError::diag(code, failure.text).to_diagnostic();
        d.clear = failure.clear.map(Box::new);
        self.notify(|l| l.on_instance_failed(&instance_event, &d));
    }

    /// Deliver a TASK FAILURE to a parked channel-call node from OUTSIDE the graph — today's
    /// one caller: the outbox terminally POISONED the node's request delivery
    /// (`sutra.outbox.retry.max-attempts` exhausted), so the in-flight attempt can never be
    /// answered. The resume re-enters the parked node and offers the failure to its `<q:retry>`
    /// policy: budget left ⇒ a backoff park (the re-drive later RE-EMITS the request). Budget
    /// spent, `code` non-retryable or no policy ⇒ a BPMN error `failure_code` on the task when a
    /// boundary or error event sub-process catches it, with `failure_reason` readable under
    /// [`CALL_FAILURE_VARIABLE`]; uncaught, the pass fails fatally and the dispatcher stamps the
    /// durable FAILED snapshot. `failure_reason` is what a flow may read, so it never carries a
    /// request or an answer.
    #[allow(clippy::too_many_arguments)]
    pub async fn resume_channel_call_failure(
        &self,
        process: &ProcessDefinition,
        instance_id: &str,
        failed_node: &str,
        failure_code: &str,
        failure_message: &str,
        failure_reason: &str,
        completed_nodes: &[String],
        prior_variables: Variables,
        deployment: DeploymentId,
        labels: BTreeMap<String, String>,
        start_node_id: Option<&str>,
        prior_waiting: &[String],
        prior_coverage: &BTreeMap<String, u64>,
        prior_retry_attempts: &BTreeMap<String, u32>,
        prior_retry_backoff: &BTreeMap<String, String>,
        carried: &CarriedState,
    ) -> Result<StatefulExecResult, ExecError> {
        self.resume_inner(
            process,
            instance_id,
            completed_nodes,
            prior_variables,
            failed_node,
            &Variables::new(),
            deployment,
            labels,
            start_node_id,
            prior_waiting,
            prior_coverage,
            prior_retry_attempts,
            prior_retry_backoff,
            None,
            Some(ChannelCallFailure {
                node_id: failed_node.to_string(),
                code: failure_code.to_string(),
                message: failure_message.to_string(),
                reason: failure_reason.to_string(),
            }),
            false,
            CoverageCorrelation::default(),
            carried,
        )
        .await
    }

    /// [`Self::resume`] carrying the relay pass's coverage correlation dims — the
    /// inbound message's trace-id + the wait node's `<q:alias>` correlation value, stamped onto any
    /// cross-process reconstruction fragment `mark_coverage` writes when this resume completes an
    /// injected segment.
    #[allow(clippy::too_many_arguments)]
    pub async fn resume_correlated(
        &self,
        process: &ProcessDefinition,
        instance_id: &str,
        completed_nodes: &[String],
        prior_variables: Variables,
        satisfied_wait_node: &str,
        relay_variables: &Variables,
        deployment: DeploymentId,
        labels: BTreeMap<String, String>,
        start_node_id: Option<&str>,
        prior_waiting: &[String],
        prior_coverage: &BTreeMap<String, u64>,
        prior_retry_attempts: &BTreeMap<String, u32>,
        prior_retry_backoff: &BTreeMap<String, String>,
        correlation: CoverageCorrelation,
        carried: &CarriedState,
    ) -> Result<StatefulExecResult, ExecError> {
        self.resume_inner(
            process,
            instance_id,
            completed_nodes,
            prior_variables,
            satisfied_wait_node,
            relay_variables,
            deployment,
            labels,
            start_node_id,
            prior_waiting,
            prior_coverage,
            prior_retry_attempts,
            prior_retry_backoff,
            None,
            None,
            false,
            correlation,
            carried,
        )
        .await
    }

    /// Re-enter a suspended instance because a TIMER
    /// fired. `fire.node_id` is the due TIMER `waiting_event` row's node:
    /// - an intermediate timer catch event ⇒ the wait is satisfied and the token follows
    ///   its outgoing flow (an ordinary resume, no relay payload);
    /// - an INTERRUPTING timer boundary ⇒ the host task's wait is cancelled and the token
    ///   leaves through the boundary's outgoing flows; a route-less boundary (the
    ///   `<q:timeout>` form) raises the `SUTRA.DISPATCH.CHANNEL_CALL.TIMEOUT` BPMN error
    ///   at the host (catchable; uncaught fails the instance closed).
    #[allow(clippy::too_many_arguments)]
    pub async fn resume_timer(
        &self,
        process: &ProcessDefinition,
        fire: &crate::listener::TimerFire,
        completed_nodes: &[String],
        prior_variables: Variables,
        labels: BTreeMap<String, String>,
        start_node_id: Option<&str>,
        prior_waiting: &[String],
        prior_coverage: &BTreeMap<String, u64>,
        prior_retry_attempts: &BTreeMap<String, u32>,
        prior_retry_backoff: &BTreeMap<String, String>,
        carried: &CarriedState,
    ) -> Result<StatefulExecResult, ExecError> {
        let fired = match process.node(&fire.node_id) {
            Ok(Node::BoundaryEvent {
                id,
                kind: BoundaryKind::Timer,
                attached_to_ref,
                interrupting,
                timer,
                ..
            }) => Some(FiredTimer {
                boundary_id: id.clone(),
                host_id: attached_to_ref.clone(),
                interrupting: *interrupting,
                timer: timer.clone(),
            }),
            Ok(Node::TimerCatchEvent { .. }) => None,
            Ok(other) => {
                return Err(ExecError::diag(
                    codes::RUNTIME_UNEXPECTED,
                    format!(
                        "resume_timer() fired node '{}' is a {} — not a timer boundary or \
                         an intermediate timer catch event",
                        fire.node_id,
                        node_type(other)
                    ),
                ));
            }
            Err(e) => return Err(ExecError::Diagnostic(e)),
        };
        let fired_event = TimerEvent {
            deployment: fire.deployment.clone(),
            labels: labels.clone(),
            instance_id: fire.instance_id.clone(),
            node_id: fire.node_id.clone(),
            due_at: fire.due_at.clone(),
        };
        self.notify(|l| l.on_timer_fired(&fired_event));
        self.resume_inner(
            process,
            &fire.instance_id,
            completed_nodes,
            prior_variables,
            &fire.node_id,
            &Variables::new(),
            fire.deployment.clone(),
            labels,
            start_node_id,
            prior_waiting,
            prior_coverage,
            prior_retry_attempts,
            prior_retry_backoff,
            fired,
            None,
            false,
            // A timer fire has no inbound message → no trace-id / correlation value.
            CoverageCorrelation::default(),
            carried,
        )
        .await
    }

    #[allow(clippy::too_many_arguments)]
    async fn resume_inner(
        &self,
        process: &ProcessDefinition,
        instance_id: &str,
        completed_nodes: &[String],
        prior_variables: Variables,
        satisfied_wait_node: &str,
        relay_variables: &Variables,
        deployment: DeploymentId,
        labels: BTreeMap<String, String>,
        start_node_id: Option<&str>,
        prior_waiting: &[String],
        prior_coverage: &BTreeMap<String, u64>,
        prior_retry_attempts: &BTreeMap<String, u32>,
        prior_retry_backoff: &BTreeMap<String, String>,
        fired_timer: Option<FiredTimer>,
        channel_call_failure: Option<ChannelCallFailure>,
        explicit_redrive: bool,
        correlation: CoverageCorrelation,
        carried: &CarriedState,
    ) -> Result<StatefulExecResult, ExecError> {
        if satisfied_wait_node.trim().is_empty() {
            return Err(ExecError::diag(
                codes::RUNTIME_UNEXPECTED,
                "resume() requires the id of the wait node being satisfied",
            ));
        }
        // `sutra.execute` (resume segment of the original instance).
        let _span = tracing::info_span!(
            crate::telemetry::SPAN_EXECUTE,
            deployment.id = %deployment.value(),
            process.id = %process.id,
            instance.id = %instance_id,
            node.id = %satisfied_wait_node,
            sutra.redaction_off = tracing::field::Empty,
        );
        self.mark_span(&_span, &deployment, &labels);
        let _span = _span.entered();

        // Restored snapshot variables merged with the relay's (relay wins on key collision
        // — it is the fresher decision/payload). A replaced value takes its masked form with it.
        let mut merged = prior_variables;
        merged.merge_message(relay_variables);

        let ctx = Rc::new(RefCell::new(InnerCtx {
            deployment: deployment.clone(),
            labels: labels.clone(),
            instance_id: instance_id.to_string(),
            module_id: process.id.clone(),
            module_version: String::new(),
            simulation: false,
            variables: merged,
            failure_masked: Vec::new(),
        }));

        let audit_sink = self.effective_audit_sink(process);
        let (audit_keys, masked_keys) =
            self.audit_correlation_of(process, audit_sink.is_some(), &ctx.borrow().variables);
        let clear = self.clear_audit(
            process,
            audit_sink.is_some(),
            &ctx.borrow().variables,
            &deployment,
            &labels,
        );
        let instance_event = InstanceEvent {
            deployment: deployment.clone(),
            labels: labels.clone(),
            instance_id: instance_id.to_string(),
            process_id: process.id.clone(),
            module_version: process.module_version.clone(),
            audit_sink,
            correlation: audit_keys,
            masked: bounded_masked_list(masked_keys),
            clear,
        };
        // No on_instance_started — this is a continuation of the original pass.
        self.notify(|l| l.on_instance_resumed(&instance_event));

        let mut state =
            ExecutionState::new(process, deployment, labels, instance_id.to_string(), ctx);
        state.correlation = correlation;
        state.cycle = carried.cycle.clone();
        // Is the satisfied node a channel-call task? Its retry re-drive discrimination is
        // EXPLICIT (the caller's verdict, from the durable backoff marker) — the inference
        // below is unsound for it, because a relay CAN name a channel-call node mid-retry.
        let satisfied_is_channel_call = matches!(
            process.node(satisfied_wait_node),
            Ok(Node::ServiceTask { implementation, .. })
                if implementation.starts_with(CHANNEL_CALL_PREFIX)
        );
        // A RETRY RE-DRIVE: the timer that came due is a `<q:retry>` task's backoff, not a
        // satisfied wait. It is the one resume whose "satisfied" node is re-entered rather
        // than left — the whole point is to run that task's side-effect AGAIN.
        //
        // For a REGISTERED task the condition is fully derivable from the snapshot the caller
        // already loaded, so no separate entry point is needed: the node carries a durable
        // failed-attempt count (a success drops it) and it is parked on the frontier — or, for a
        // caller that passes no frontier, it is absent from `completed_nodes`. Being in
        // `completed_nodes` alone proves nothing: a task inside a loop completed in an earlier
        // iteration and is backing off in this one. The inference is sound because no relay can
        // ever target a registered task — the only resume naming it is the backoff poller.
        //
        // For a CHANNEL-CALL task that inference is UNSOUND: a mid-retry relay (the response
        // to a live later attempt) also sees an outstanding attempt count on an uncompleted
        // node. There the verdict is `explicit_redrive` — the caller derived it from the
        // durable `sutra.retryWait.<nodeId>` marker under the instance claim
        // ([`Self::resume_retry_redrive`]) — and a relay resume walks past the node normally.
        let retry_redrive = if satisfied_is_channel_call {
            explicit_redrive
        } else {
            fired_timer.is_none()
                && prior_retry_attempts.contains_key(satisfied_wait_node)
                && (prior_waiting.iter().any(|n| n == satisfied_wait_node)
                    || !completed_nodes.iter().any(|n| n == satisfied_wait_node))
        };
        // A channel-call failure delivery is not a satisfied wait either: the node must be
        // RE-ENTERED (not left) so its retry policy can rule on the failure.
        let failure_delivery = channel_call_failure.is_some();
        // Seed the prior-completed set: everything done before, plus the satisfied node.
        // A FIRED TIMER BOUNDARY is not a token position — the interception at the host
        // task routes it; only an in-flow satisfied node joins the completed set.
        for node in completed_nodes {
            state.push_prior_completed(node);
        }
        state.prior_history = completed_nodes.to_vec();
        if fired_timer.is_none() && !retry_redrive && !failure_delivery {
            state.push_prior_completed(satisfied_wait_node);
            state.prior_history.push(satisfied_wait_node.to_string());
        }
        // Carry the durable attempt budget forward. Every resume seeds it, not just a retry
        // re-drive: a parallel branch's relay can re-park an instance whose OTHER branch sits on a
        // retry timer, and the re-park's snapshot must not silently reset that branch's count to
        // zero (which would hand it a fresh budget on every unrelated resume).
        state.retry_attempts = prior_retry_attempts.clone();
        // Same carry-forward rule for the channel-call backoff markers, minus the one this
        // pass CONSUMES: the explicit re-drive ends its node's backoff window (the fresh
        // attempt it emits is in flight, no longer dead), and the marker is re-set only if a
        // later failure parks the node again.
        state.retry_backoff = prior_retry_backoff.clone();
        if retry_redrive {
            state.retry_backoff.remove(satisfied_wait_node);
        }
        // A correlated RELAY satisfying a channel-call node is that attempt SUCCEEDING: drop
        // its outstanding attempt count (exactly as a registered task's success does inside
        // `run_service_task`) so the `sutra.retry.<nodeId>` key does not ride every later
        // snapshot as dead weight — and, defensively, any stale backoff marker with it (the
        // dispatcher refuses relays on marked nodes, so the marker should already be absent).
        if satisfied_is_channel_call && !retry_redrive && !failure_delivery && fired_timer.is_none()
        {
            state.retry_attempts.remove(satisfied_wait_node);
            state.retry_backoff.remove(satisfied_wait_node);
        }
        state.channel_call_failure = channel_call_failure;
        // Pending timer boundaries this resume retires BEFORE they fire: on a relay
        // resume, every timer boundary armed on the satisfied host; on a timer fire, its
        // sibling boundaries. The persistence layer resolves the rows in the same step;
        // this is the listener-side signal (due_at is not re-read here — empty).
        let cancelled_host = fired_timer
            .as_ref()
            .map(|f| f.host_id.clone())
            .unwrap_or_else(|| satisfied_wait_node.to_string());
        for n in process.nodes() {
            if let Node::BoundaryEvent {
                id,
                kind: BoundaryKind::Timer,
                attached_to_ref,
                ..
            } = n
            {
                if attached_to_ref == &cancelled_host && id != satisfied_wait_node {
                    let event = TimerEvent {
                        deployment: state.deployment.clone(),
                        labels: state.labels.clone(),
                        instance_id: instance_id.to_string(),
                        node_id: id.clone(),
                        due_at: String::new(),
                    };
                    self.notify(|l| l.on_timer_cancelled(&event));
                }
            }
        }
        // Where the token re-enters the graph. A satisfied wait (a relay, a due timer catch, a
        // respond-and-continue self-resume) is DONE: the token leaves it along its outgoing
        // flows. Every other resume re-enters a node that must run: the host of a fired timer
        // boundary (its arm routes the boundary), a `<q:retry>` re-drive (the task runs again),
        // a channel-call failure delivery (the retry policy rules on it).
        let entry = match &fired_timer {
            Some(fired) => ResumeEntry::Run(fired.host_id.clone()),
            None if retry_redrive || failure_delivery => {
                ResumeEntry::Run(satisfied_wait_node.to_string())
            }
            None => ResumeEntry::Leave(satisfied_wait_node.to_string()),
        };
        state.fired_timer = fired_timer;
        for node in prior_waiting {
            state.prior_waiting.insert(node.clone());
        }
        // Seed each coverage path's cursor from the prior snapshot's persisted counters so
        // the contiguous prefix walked in earlier passes is not lost when this pass's
        // reconstruction walk diverges from the historically-taken route.
        state.seed_coverage_progress(prior_coverage);
        let start = match start_node_id {
            Some(s) if !s.trim().is_empty() => s.to_string(),
            _ => process.start_event()?.id().to_string(),
        };

        // Phase 1 — the tokens that wait at converging gateways. A snapshot that stores them
        // gives them back as they were. Without them, they are reconstructed by walking the
        // completed part of the graph from the start event. The walk is side-effect free by
        // construction (see `ghost_step`); a ghost that cannot proceed is simply dropped.
        state.resume_entry = Some(entry.node().to_string());
        if let Some(gateways) = &carried.gateways {
            state.restore_gateways(gateways);
            state.visited.extend(completed_nodes.iter().cloned());
        } else {
            state.ghost = true;
            state.work.push_back(start);
            while let Some(node_id) = self.next_node(&mut state, &[]) {
                if self.run_node(&node_id, &mut state).await.is_err() {
                    // A ghost a gateway cannot route (its condition no longer evaluates, no
                    // flow matches) carries no live token — dropping it loses nothing that
                    // exists.
                    continue;
                }
            }
            state.ghost = false;
        }

        // Phase 2 — the live frontier. Every prior wait the entry does not consume stays
        // parked as it is (no re-send, no re-armed timer). The entry consumes its own wait
        // and, when it is an arm of an event-based gateway, every sibling arm: the race is won.
        let mut consumed: Vec<String> = vec![entry.node().to_string()];
        if let ResumeEntry::Leave(node) = &entry {
            consumed.extend(race_siblings(process, node));
        }
        for node in prior_waiting {
            if !consumed.contains(node) && !state.waiting.contains(node) {
                state.waiting.push(node.clone());
            }
        }
        match entry {
            ResumeEntry::Leave(node) => {
                // The satisfied wait is where the token leaves: report it (its park reported
                // only the entry), so the journal records the wait the resume came through.
                let audit_sink = self.resolve_token_audit(&node, &state).left;
                let (correlation, masked) = self.audit_correlation_of(
                    process,
                    audit_sink.is_some(),
                    &state.ctx.borrow().variables,
                );
                let clear = self.clear_audit(
                    process,
                    audit_sink.is_some(),
                    &state.ctx.borrow().variables,
                    &state.deployment,
                    &state.labels,
                );
                let left = TokenEvent {
                    deployment: state.deployment.clone(),
                    labels: state.labels.clone(),
                    instance_id: state.instance_id.clone(),
                    node_id: node.clone(),
                    node_type: process
                        .node(&node)
                        .map(|n| node_type(n).to_string())
                        .unwrap_or_default(),
                    correlation,
                    masked: bounded_masked_list(masked),
                    audit_sink,
                    payload_json: None,
                    clear,
                    point: None,
                    trace_id: None,
                };
                self.notify_left(&left, &state);
                state.visited.insert(node.clone());
                self.enqueue_outgoing(&node, &mut state);
            }
            ResumeEntry::Run(node) => state.work.push_back(node),
        }
        self.drive_stateful(state, &instance_event, start_node_id)
            .await
    }

    /// Shared worklist driver for the stateful path: run to quiescence, then classify the
    /// terminal state — suspend takes precedence over a sibling branch's end event.
    async fn drive_stateful(
        &self,
        mut state: ExecutionState<'_>,
        instance_event: &InstanceEvent,
        start_node_id: Option<&str>,
    ) -> Result<StatefulExecResult, ExecError> {
        if let Err(signal) = self.run_to_quiescence(&mut state).await {
            let window = self.clear_window(&state.deployment, &state.labels);
            let (e, masked) = masked_error(
                signal_to_error(signal, &state),
                state.process,
                &state.ctx.borrow().variables,
                window.as_deref(),
            );
            let d = e.to_diagnostic();
            let failed = self.failed_event(instance_event, &state, masked, &d);
            self.notify(|l| l.on_instance_failed(&failed, &d));
            return Err(e);
        }

        if !state.waiting.is_empty() {
            let suspended = self.instance_event_now(instance_event, &state);
            self.notify(|l| l.on_instance_suspended(&suspended));
            let completed = merge_completed(
                state.process,
                &state.prior_history,
                &state.completed_activities,
            );
            return Ok(StatefulExecResult::Suspended {
                instance_id: state.instance_id.clone(),
                waiting_nodes: state.waiting.clone(),
                completed_nodes: completed,
                variables: state.ctx.borrow().variables.clone(),
                start_node: start_node_id
                    .filter(|s| !s.trim().is_empty())
                    .map(|s| s.to_string()),
                timer_waits: state.timer_waits.clone(),
                detached_reply: state.detached_reply,
                coverage_progress: state.coverage_progress(),
                retry_attempts: state.retry_attempts.clone(),
                retry_backoff: state.retry_backoff.clone(),
                fresh_waits: state.fresh_waits.clone(),
                carried: CarriedState {
                    gateways: has_converging_join(state.process).then(|| state.gateway_state()),
                    cycle: state.cycle.clone(),
                },
            });
        }
        if !state.reached_end {
            let e = ExecError::diag(
                codes::RUNTIME_UNEXPECTED,
                format!(
                    "Process {} neither reached an end event nor suspended at a wait state",
                    state.process.id
                ),
            );
            let d = e.to_diagnostic();
            let failed = self.instance_event_now(instance_event, &state);
            self.notify(|l| l.on_instance_failed(&failed, &d));
            return Err(e);
        }
        self.mark_coverage(state.process, &state, instance_event)
            .await;
        let completed = self.instance_event_now(instance_event, &state);
        self.notify(|l| l.on_instance_completed(&completed));
        Ok(StatefulExecResult::Completed {
            instance_id: state.instance_id.clone(),
            outputs: state.end_outputs.clone(),
            visited_nodes: state.visited.clone(),
        })
    }

    // ---- worklist driver ------------------------------------------------------

    /// Drain the worklist, routing BPMN error signals to their boundary handlers.
    async fn run_to_quiescence(&self, state: &mut ExecutionState<'_>) -> Result<(), Signal> {
        while let Some(node_id) = self.next_node(state, &[]) {
            let stepped = match self.run_node(&node_id, state).await {
                Err(Signal::BpmnError { source, code }) => {
                    self.route_error(&source, &code, state).await
                }
                other => other,
            };
            self.catch_escalation(stepped, state)?;
        }
        Ok(())
    }

    /// The node that runs next. When the list is empty, opens one inclusive join that is free
    /// ([`free_join`]) and goes on with what is behind it. `coming`: nodes this scope will still
    /// put a token on by itself (the later start nodes of an ad-hoc sub-process).
    fn next_node(&self, state: &mut ExecutionState<'_>, coming: &[String]) -> Option<String> {
        loop {
            if let Some(node) = state.work.pop_front() {
                return Some(node);
            }
            let join = free_join(state, coming).or_else(|| {
                // A join that something behind was reached from had opened in an earlier pass.
                if !state.ghost {
                    return None;
                }
                state
                    .process
                    .nodes()
                    .iter()
                    .map(Node::id)
                    .find(|id| state.work.held.contains_key(*id) && went_on(state, id))
                    .map(str::to_string)
            })?;
            // Each arrival was reported as entering and leaving, so opening reports no token.
            state.work.escalated = state.work.held.remove(&join).unwrap_or(false);
            self.enqueue_outgoing(&join, state);
            state.visited.insert(join);
        }
    }

    // ---- nested scopes --------------------------------------------------------

    /// Run one node of a nested scope. An error is offered to the scope's own boundary events and
    /// event sub-processes; one that leaves the scope is raised by `scope_id`.
    #[async_recursion(?Send)]
    async fn step_in_scope(
        &self,
        scope_id: &str,
        node_id: &str,
        state: &mut ExecutionState<'_>,
    ) -> Result<(), Signal> {
        let stepped = match self.run_node(node_id, state).await {
            Err(Signal::BpmnError { source, code }) => {
                let process = state.process;
                if find_error_boundary(process, &source, &code).is_none()
                    && find_error_event_sub_process(process, &code).is_none()
                {
                    Err(leaving(scope_id, source, code))
                } else {
                    match self.route_error(&source, &code, state).await {
                        Err(Signal::BpmnError { source, code }) => {
                            Err(leaving(scope_id, source, code))
                        }
                        other => other,
                    }
                }
            }
            other => other,
        };
        let stepped = self.catch_escalation(stepped, state);
        // The scope is left: what was already told about it is finished first. A cancelled
        // transaction is undone as a whole.
        if matches!(
            stepped,
            Err(Signal::BpmnError { .. } | Signal::Escalation { .. })
        ) {
            self.finish_escalations(state).await?;
        }
        stepped
    }

    /// Before a scope ends early by an error: run the paths of the escalation boundaries that
    /// did not interrupt, to their end or first wait, and nothing else of the scope. An error on
    /// such a path goes to an error boundary in the scope, never to an event sub-process. What
    /// nothing catches ends that token, because the scope is already ending by another error.
    #[async_recursion(?Send)]
    async fn finish_escalations(&self, state: &mut ExecutionState<'_>) -> Result<(), Signal> {
        state.work.retain_escalated();
        let outer = std::mem::replace(&mut state.finishing_escalations, true);
        let mut result = Ok(());
        while let Some(node_id) = self.next_node(state, &[]) {
            let stepped = match self.run_node(&node_id, state).await {
                Err(Signal::BpmnError { source, code }) => {
                    match find_error_boundary(state.process, &source, &code) {
                        Some(boundary_id) => {
                            self.fire_error_boundary(boundary_id, state);
                            Ok(())
                        }
                        None => Err(Signal::BpmnError { source, code }),
                    }
                }
                other => other,
            };
            match self.catch_escalation(stepped, state) {
                Ok(()) => {}
                Err(Signal::Fatal(e)) => {
                    result = Err(Signal::Fatal(e));
                    break;
                }
                Err(Signal::BpmnError { source, code }) => tracing::warn!(
                    node = %source,
                    error = %code,
                    "an error on an escalation path is not caught; its scope is already ending \
                     by another error"
                ),
                Err(Signal::Escalation { boundary, .. }) => tracing::warn!(
                    boundary = %boundary,
                    "an escalation path escalates out of a scope that is already ending by an \
                     error"
                ),
                Err(Signal::TxCancel) => tracing::warn!(
                    node = %node_id,
                    "an escalation path cancels in a scope that is already ending by an error"
                ),
            }
        }
        state.finishing_escalations = outer;
        result
    }

    /// End every wait of this scope: the frontier, the fresh waits and the timers this pass
    /// armed.
    fn end_waits(&self, state: &mut ExecutionState<'_>) {
        state.waiting.clear();
        state.fresh_waits.clear();
        for timer in std::mem::take(&mut state.timer_waits) {
            let event = TimerEvent {
                deployment: state.deployment.clone(),
                labels: state.labels.clone(),
                instance_id: state.instance_id.clone(),
                node_id: timer.node_id,
                due_at: timer.due_at,
            };
            self.notify(|l| l.on_timer_cancelled(&event));
        }
    }

    /// An interrupting escalation on its way out: fire its boundary when it belongs to this
    /// scope, else pass it one scope further.
    fn catch_escalation(
        &self,
        stepped: Result<(), Signal>,
        state: &mut ExecutionState<'_>,
    ) -> Result<(), Signal> {
        match stepped {
            Err(Signal::Escalation { up: 0, boundary }) => {
                self.fire_escalation_boundary(&boundary, state);
                Ok(())
            }
            Err(Signal::Escalation { up, boundary }) => Err(Signal::Escalation {
                up: up - 1,
                boundary,
            }),
            other => other,
        }
    }

    /// [`Self::step_in_scope`] until the scope has no token left.
    #[async_recursion(?Send)]
    async fn drain_scope(
        &self,
        scope_id: &str,
        state: &mut ExecutionState<'_>,
    ) -> Result<(), Signal> {
        while let Some(node_id) = self.next_node(state, &[]) {
            self.step_in_scope(scope_id, &node_id, state).await?;
        }
        Ok(())
    }

    /// Take back what [`ExecutionState::nested`] lent, on success and on error, and fire the
    /// escalation boundaries of `parent` that caught something inside.
    fn rejoin(&self, parent: &mut ExecutionState<'_>, nested: &mut ExecutionState<'_>) {
        parent.store_tx = nested.store_tx.take();
        parent.store_revs = std::mem::take(&mut nested.store_revs);
        for (up, boundary) in std::mem::take(&mut nested.raised) {
            if up == 0 {
                self.fire_escalation_boundary(&boundary, parent);
            } else {
                parent.raised.push((up - 1, boundary));
            }
        }
    }

    // ---- node dispatch ---------------------------------------------------------

    #[async_recursion(?Send)]
    async fn run_node(&self, node_id: &str, state: &mut ExecutionState<'_>) -> Result<(), Signal> {
        let process = state.process;
        let node = process.node(node_id).map_err(fatal)?;

        // A resume pass's reconstruction ghost never does real work — it only walks the
        // completed part of the graph so converging gateways regain their arrivals. A LIVE
        // token runs every node it reaches, including one completed in an earlier pass: that
        // is a loop coming round again, and the node runs again.
        if state.ghost && self.ghost_step(node_id, node, state)? {
            return Ok(());
        }

        // This node's audit routing, from the process's audit plan: the sink of its entry event,
        // of its leave event (each `None` when the plan records no such event) and the redacted
        // payload the entry carries when the process captures at payload level.
        let audit = self.resolve_token_audit(node_id, state);
        let (correlation, masked_keys) = self.audit_correlation_of(
            state.process,
            audit.left.is_some(),
            &state.ctx.borrow().variables,
        );
        let mut entered_masked = audit.payload_masked;
        entered_masked.extend(masked_keys.iter().cloned());
        // The unmasked values of the entry event, and then of the leave event.
        let entered_audited = audit.entered.is_some();
        let left_audited = audit.left.is_some();
        let mut entered_clear = self.clear_audit(
            state.process,
            entered_audited || left_audited,
            &state.ctx.borrow().variables,
            &state.deployment,
            &state.labels,
        );
        if let Some(clear) = &mut entered_clear {
            clear.payload_json = audit.clear_payload;
        }
        let mut token_event = TokenEvent {
            deployment: state.deployment.clone(),
            labels: state.labels.clone(),
            instance_id: state.instance_id.clone(),
            node_id: node_id.to_string(),
            node_type: node_type(node).to_string(),
            correlation,
            masked: bounded_masked_list(entered_masked),
            audit_sink: audit.entered,
            payload_json: audit.payload,
            clear: entered_clear,
            point: None,
            trace_id: None,
        };
        // A reconstruction ghost reaches here only for a gateway, to rebuild its arrival counts.
        // It is not a token passing through, so it is not reported: the audit journal and every
        // other listener see the live pass only — never a gateway the ghost re-evaluated.
        let quiet = state.ghost;
        if !quiet {
            self.notify(|l| l.on_token_entered(&token_event));
        }
        // Every later use of the event is the node being left.
        token_event.audit_sink = audit.left;
        token_event.payload_json = None;
        token_event.masked = bounded_masked_list(masked_keys);
        if let Some(clear) = &mut token_event.clear {
            clear.payload_json = None;
        }

        let mut left_handled = false;

        match node {
            Node::StartEvent { .. } => self.enqueue_outgoing(node_id, state),
            // Channel-call task: input mapping → collect the outbound
            // request → PARK keyed by the declared alias. The token does not leave.
            Node::ServiceTask {
                id,
                implementation,
                data_mapping,
                params,
                ..
            } if implementation.starts_with(CHANNEL_CALL_PREFIX) => {
                let parked =
                    self.run_channel_call(id, implementation, data_mapping, params, state)?;
                // Parked ⇒ the token did not leave (on_token_left suppressed, not
                // visited). A fired timer boundary routes the token OUT instead.
                left_handled = parked;
            }
            Node::ServiceTask {
                id,
                implementation,
                data_mapping,
                params,
                ..
            } => {
                let retry_parked = self
                    .run_service_task(
                        id,
                        implementation,
                        data_mapping,
                        params,
                        state.retry_parkable,
                        state,
                    )
                    .await?;
                if retry_parked {
                    // A `<q:retry>` attempt FAILED with retries remaining: the token is parked on
                    // a backoff timer, so the node is neither completed nor visited and nothing
                    // downstream of it may fire. It is deliberately kept OUT of
                    // `completed_activities` — that omission is what makes the timer re-drive
                    // re-enter it instead of leaving it. No reply/send is emitted
                    // either: the task produced no output to emit. Returning here (rather than
                    // setting `left_handled`) is the same "token did not leave" exit the
                    // channel-call park takes, minus the `on_token_left` notify and the `visited`
                    // mark that only a departing token earns.
                    return Ok(());
                }
                state.completed_activities.push(id.clone());
                self.emit_reply_if_bound(id, state)?;
                // A service task may also carry a <q:send channel="…"> — optional here.
                self.emit_send_if_bound(id, state, false)?;
                if state.process.has_continue_reply(id) {
                    // Respond-and-continue: the reply (`responseBody`) is produced and any
                    // out-of-band reply emitted; the dispatcher flushes it to the caller NOW. Park
                    // here — the token stops, and a due-now timer wait self-resumes the remaining
                    // nodes at once (the resume leaves this node along its outgoing flow).
                    // `is_sync_eligible` already forced this process onto the stateful path.
                    state.park_fresh(id);
                    // Due-now: the poller claims it on its next tick and self-resumes at once.
                    self.record_timer_wait(id, (self.now_supplier)(), state);
                    state.detached_reply = true;
                    left_handled = true;
                } else {
                    self.enqueue_outgoing(node_id, state);
                }
            }
            // Every other activity runs within the step, and then the token leaves it.
            Node::DataTask { .. }
            | Node::ScriptTask { .. }
            | Node::BusinessRuleTask { .. }
            | Node::ManualTask { .. }
            | Node::SendTask { .. }
            | Node::CallActivity { .. }
            | Node::SubProcess { .. }
            | Node::AdHocSubProcess { .. }
            | Node::MultiInstance { .. }
            | Node::StandardLoop { .. } => {
                self.run_activity_inline(node, state).await?;
                state.completed_activities.push(node_id.to_string());
                self.enqueue_outgoing(node_id, state);
            }
            Node::UserTask { id, .. }
            | Node::MessageCatchEvent { id, .. }
            | Node::ReceiveTask { id, .. } => {
                // Wait state (S-X1/S-X2): the token PARKS. A satisfied wait is never re-entered
                // (the resume continues from its outgoing flows), so reaching this arm means a
                // NEW wait — a first arrival or a loop coming round — until a relay resumes the
                // instance. The
                // outgoing flow is NOT enqueued; on_token_left is suppressed (the token did
                // not leave) and the node is not marked visited (waiting, not done).
                // `execute_sync` rejects wait-state processes up-front, so on the sync path
                // this arm is unreachable.
                // A fired timer boundary on this host is handled per its own kind.
                //
                // INTERRUPTING (BPMN's default): the fire cancels the wait and the token leaves
                // through the boundary instead.
                //
                // NON-interrupting (`@cancelActivity="false"`): the host KEEPS waiting and a
                // second token goes down the boundary's path — BPMN's escalate-while-waiting
                // shape. The instance then holds two live tokens, which is not new ground: a
                // parallel gateway produces exactly that, and `waiting` is a Vec because of it.
                match state.take_fired_timer_for(id) {
                    Some(fired) if fired.interrupting => {
                        self.route_timer_boundary(&fired.boundary_id, id, state)?;
                    }
                    Some(fired) => {
                        self.route_non_interrupting_boundary(&fired.boundary_id, state);
                        // The host keeps the wait it already had — the same wait, not a new
                        // one, so its other boundaries keep their pending rows untouched.
                        state.park_again(id);
                        // Re-arm before marking the park, so a recurring boundary gets its next
                        // occurrence from the SAME pass that consumed this one.
                        self.rearm_fired_boundary(&fired, state)?;
                        left_handled = true;
                    }
                    None => {
                        state.park_fresh(id);
                        self.schedule_timer_boundaries(id, state)?;
                        left_handled = true;
                    }
                }
            }
            // Intermediate timer catch: the token parks on a durable TIMER
            // wait row; the poller resumes it at due-at (satisfied node = this node).
            Node::TimerCatchEvent { id, timer, .. } => {
                // A live token reaching a timer catch always arms it afresh — reaching it again
                // (a loop) is a new wait with its own due-at, never the spent one.
                state.park_fresh(id);
                let due_at = self.compute_due_at(timer, id, state)?;
                self.record_timer_wait(id, due_at, state);
                left_handled = true;
            }
            Node::ExclusiveGateway {
                id,
                default_flow_id,
                ..
            } => self.handle_exclusive(id, default_flow_id.as_deref(), state)?,
            Node::InclusiveGateway {
                id,
                default_flow_id,
                ..
            } => {
                if self.handle_inclusive(id, default_flow_id.as_deref(), state, &token_event)? {
                    left_handled = true;
                }
            }
            Node::ParallelGateway { id, .. } => {
                if self.handle_parallel(id, state, &token_event)? {
                    left_handled = true;
                }
            }
            Node::ComplexGateway {
                id,
                default_flow_id,
                activation_condition,
                ..
            } => {
                if self.handle_complex(
                    id,
                    default_flow_id.as_deref(),
                    activation_condition.as_deref(),
                    state,
                    &token_event,
                )? {
                    left_handled = true;
                }
            }
            Node::TransactionSubProcess { id, inner, .. } => {
                if self.run_transaction_sub_process(id, inner, state).await? {
                    // A cancelled transaction has completed nothing: its boundary is recorded.
                    self.route_cancel_boundary(id, state)?;
                } else {
                    state.completed_activities.push(id.clone());
                    self.emit_reply_if_bound(id, state)?;
                    self.enqueue_outgoing(node_id, state);
                }
            }
            Node::EventSubProcess { .. } => {
                // Reached only via route_error; a token landing here directly is a no-op.
                left_handled = true;
            }
            Node::IntermediateThrowEvent {
                id,
                kind,
                activity_ref,
                reference,
                ..
            } => match kind {
                ThrowKind::Link => self.jump_to_link_catch(id, reference.as_deref(), state)?,
                ThrowKind::None => self.enqueue_outgoing(node_id, state),
                _ => {
                    let throw = EndThrow {
                        kind: *kind,
                        activity_ref: activity_ref.clone(),
                        reference: reference.clone(),
                    };
                    match self.run_throw(id, &throw, state, true).await {
                        Ok(true) => {}
                        Ok(false) => self.enqueue_outgoing(node_id, state),
                        Err(signal) => {
                            // An interrupting boundary further out: the throw ran all the same.
                            if throw.kind == ThrowKind::Escalation {
                                self.notify_left(&token_event, state);
                                state.visited.insert(node_id.to_string());
                            }
                            return Err(signal);
                        }
                    }
                }
            },
            // An event-based gateway parks its ARMS, not itself: each outgoing target becomes a
            // wait position and the gateway is done. One token entered; one token will leave,
            // through whichever arm fires first. The losing arms are retired at the resume
            // boundary (`resolved_waits_for`), in the SAME transaction that advances the winner —
            // which is what keeps this a race rather than a fork into N independent tokens.
            Node::EventBasedGateway { id, .. } => {
                // A live token always arms a fresh race: reaching the gateway again (a loop)
                // races again, whatever an earlier race decided.
                for flow in state.process.outgoing(id) {
                    let target = flow.target_ref.clone();
                    state.park_fresh(&target);
                    // A timer arm needs its durable row; a message arm is satisfied by a relay
                    // and needs none.
                    if let Ok(Node::TimerCatchEvent { timer, .. }) = state.process.node(&target) {
                        let due_at = self.compute_due_at(timer, &target, state)?;
                        self.record_timer_wait(&target, due_at, state);
                    }
                }
                left_handled = true;
            }
            Node::LinkCatchEvent { .. } => self.enqueue_outgoing(node_id, state),
            Node::ErrorEvent { id, error_code, .. } => {
                // Throwing an error end-event — propagate up to a matching boundary event.
                return Err(Signal::BpmnError {
                    source: id.clone(),
                    code: error_code.clone().unwrap_or_default(),
                });
            }
            Node::BoundaryEvent { .. } => self.enqueue_outgoing(node_id, state),
            Node::EndEvent { id, throws, .. } => {
                let taken = match throws {
                    None => false,
                    Some(throw) => match self.run_throw(id, throw, state, false).await {
                        Ok(taken) => taken,
                        Err(signal) => {
                            if throw.kind == ThrowKind::Escalation {
                                self.notify_left(&token_event, state);
                                state.visited.insert(node_id.to_string());
                            }
                            return Err(signal);
                        }
                    },
                };
                // A token an escalation boundary took never reaches the end.
                if !taken {
                    self.emit_reply_if_bound(id, state)?;
                    state.reached_end = true;
                    state.end_outputs = state.ctx.borrow().variables.clone();
                }
            }
            Node::TerminateEndEvent { id, .. } => {
                // A terminate end event ends the whole instance immediately: emit any bound
                // reply, then drop
                // every other live token so no other branch advances.
                self.emit_reply_if_bound(id, state)?;
                state.work.clear();
                // On an escalation path that runs before an error ends the scope, it ends the
                // rest of those paths and nothing else.
                if !state.finishing_escalations {
                    self.end_waits(state);
                    state.scope_over = true;
                    state.reached_end = true;
                    state.end_outputs = state.ctx.borrow().variables.clone();
                }
            }
            Node::CancelEndEvent { .. } => return Err(Signal::TxCancel),
        }

        if !left_handled {
            self.notify_left(&token_event, state);
            state.visited.insert(node_id.to_string());
        }
        Ok(())
    }

    /// One step of a resume pass's RECONSTRUCTION walk ([`ExecutionState::ghost`]). Returns
    /// `true` when the ghost was handled here (moved on or dropped), `false` for the nodes
    /// whose ordinary handling is already side-effect free and must run as it would for a live
    /// token — the converging/diverging gateways, so their arrival counts are rebuilt exactly.
    ///
    /// The rules, in order:
    /// - the boundaries of the node that fired are followed; on the resume entry and on a node
    ///   still on the prior frontier only those that do not interrupt;
    /// - the resume entry and every node still on the prior frontier: its own exit is not
    ///   followed — the live pass re-enters the one and carries the others over as they are;
    /// - a gateway: ordinary handling (its conditions read the restored variables; nothing it
    ///   does has a side-effect);
    /// - an event-based gateway whose race was decided in an earlier pass: the ghost follows
    ///   the arm(s) that completed;
    /// - a pass-through event (start, link catch/throw, plain throw, boundary): followed,
    ///   minus any emission or escalation a live token would have raised;
    /// - an escalation throw: the matching boundaries beside it that fired are followed, and
    ///   its own flow only when none of them interrupts;
    /// - a node completed in an earlier pass: followed;
    /// - anything else (an end event, a node that never completed): dropped — no live token
    ///   is behind it.
    fn ghost_step(
        &self,
        node_id: &str,
        node: &Node,
        state: &mut ExecutionState<'_>,
    ) -> Result<bool, Signal> {
        let stops =
            state.resume_entry.as_deref() == Some(node_id) || state.prior_waiting.contains(node_id);
        // The boundaries that fired. On a host that waits, one that interrupts fired in an
        // earlier lap, and its token is the one that came back to the host.
        let fired: Vec<String> = state
            .process
            .nodes()
            .iter()
            .filter(|n| {
                matches!(n, Node::BoundaryEvent {
                    kind: BoundaryKind::Error
                        | BoundaryKind::Escalation
                        | BoundaryKind::Timer
                        | BoundaryKind::Cancel,
                    attached_to_ref,
                    interrupting,
                    ..
                } if attached_to_ref == node_id && !(stops && *interrupting))
                    && state.prior_completed.contains(n.id())
            })
            .map(|n| n.id().to_string())
            .collect();
        for boundary in &fired {
            self.enqueue_outgoing(boundary, state);
        }
        if stops {
            return Ok(true);
        }
        match node {
            Node::ExclusiveGateway { .. }
            | Node::InclusiveGateway { .. }
            | Node::ParallelGateway { .. }
            | Node::ComplexGateway { .. } => return Ok(false),
            Node::EventBasedGateway { id, .. } => {
                for flow in state.process.outgoing(id) {
                    let arm = flow.target_ref.as_str();
                    if state.prior_completed.contains(arm)
                        && !state.prior_waiting.contains(arm)
                        && state.resume_entry.as_deref() != Some(arm)
                    {
                        state.fire(flow);
                    }
                }
            }
            Node::IntermediateThrowEvent {
                id,
                kind: ThrowKind::Link,
                reference,
                ..
            } => self.jump_to_link_catch(id, reference.as_deref(), state)?,
            Node::IntermediateThrowEvent {
                kind: ThrowKind::Escalation,
                reference,
                ..
            } => {
                let caught = fired_beside(state, reference.as_deref());
                for catch in &caught {
                    self.enqueue_outgoing(&catch.boundary, state);
                }
                // An interrupting boundary took the throwing token.
                if !caught.iter().any(|c| c.interrupting) {
                    self.enqueue_outgoing(node_id, state);
                }
            }
            // The boundaries beside it that fired; the event itself has no flow to follow.
            Node::EndEvent {
                throws:
                    Some(EndThrow {
                        kind: ThrowKind::Escalation,
                        reference,
                        ..
                    }),
                ..
            } => {
                for catch in fired_beside(state, reference.as_deref()) {
                    self.enqueue_outgoing(&catch.boundary, state);
                }
                return Ok(true);
            }
            Node::StartEvent { .. }
            | Node::LinkCatchEvent { .. }
            | Node::BoundaryEvent { .. }
            | Node::IntermediateThrowEvent { .. } => self.enqueue_outgoing(node_id, state),
            _ => {
                // A token left this node normally, through a boundary, or both (a loop). A token
                // that did neither is still out, or never came.
                if state.prior_completed.contains(node_id) {
                    self.enqueue_outgoing(node_id, state);
                } else if fired.is_empty() {
                    return Ok(true);
                }
            }
        }
        state.visited.insert(node_id.to_string());
        Ok(true)
    }

    // ---- service task (task-kind routing) ----------------------------------------

    /// Run a `<serviceTask>` through the task-kind routing (template → decision → registered
    /// task function). Returns `true` when a `<q:retry>` policy PARKED the token on a backoff
    /// timer instead of completing or failing — the caller must then suppress the node's
    /// completion bookkeeping exactly as it does for a channel-call park.
    ///
    /// `parkable` is the caller's assertion that THIS state owns a wait frontier the dispatcher
    /// will persist. Only a token of the top-level stateful walk passes `true`; a nested scope,
    /// a loop iteration and a compensation handler pass `false`, and a retry there fails closed with
    /// [`codes::DISPATCH_RETRY_UNSUPPORTED_CONTEXT`].
    async fn run_service_task(
        &self,
        id: &str,
        implementation: &str,
        data_mapping: &DataMapping,
        params: &[ParamBinding],
        parkable: bool,
        state: &mut ExecutionState<'_>,
    ) -> Result<bool, Signal> {
        let (event_deployment, event_labels, event_instance) = (
            state.deployment.clone(),
            state.labels.clone(),
            state.instance_id.clone(),
        );
        let task_event = move |duration: u128| TaskEvent {
            deployment: event_deployment.clone(),
            labels: event_labels.clone(),
            instance_id: event_instance.clone(),
            task_name: implementation.to_string(),
            duration_nanos: duration,
        };
        let invoked = task_event(0);
        self.notify(|l| l.on_task_invoked(&invoked));

        // Reserved ops: the coverage: family. Engine operation, handled before
        // template/decision/task resolution; failures propagate without on_task_failed
        // (it runs before the failure-notify guard is armed).
        if implementation.starts_with(COVERAGE_OP_PREFIX) {
            self.run_coverage_op(id, implementation, state)
                .await
                .map_err(Signal::Fatal)?;
            let done = task_event(0);
            self.notify(|l| l.on_task_completed(&done));
            return Ok(false);
        }

        let template_engine = self.template_engines.for_implementation(implementation);
        // Scoped <q:param> inputs: evaluated once per invocation, overlaid on the render
        // model / task view for that call only, never persisted.
        let param_values = self.evaluate_params(params, state).map_err(Signal::Fatal)?;

        let started = Instant::now();
        let outcome: Result<(), TaskFailure> = (|| {
            if let Some(engine) = template_engine {
                // Universal task I/O scoping: declared inputs are the
                // COMPLETE context the render sees (plus `<q:param>` values); declared
                // outputs are the only variables written back. Store-op associations stay
                // data-task-only.
                if data_mapping.has_store_ops() {
                    return Err(TaskFailure::Diag(SutraError::new(
                        sutra_bpmn::codes::PARSE_DATA_ASSOCIATION_UNSUPPORTED,
                        format!(
                            "<serviceTask> '{id}' is a template service task with data-store \
                             associations; store reads/writes belong on a declarative data \
                             task (no @implementation)."
                        ),
                    )));
                }
                let render_vars = self.task_input_view(data_mapping, state);
                let rendered = self.render_template(
                    implementation,
                    &engine,
                    &param_values,
                    &render_vars,
                    state,
                )?;
                let mut produced = Variables::new();
                // `FeelValue` has no bytes variant — a UTF-8 String is byte-identical to the
                // rendered payload on the reply path.
                produced.insert("responseBody", FeelValue::String(rendered.clone()));
                // <q:output variable>: the render is ADDITIONALLY bound to
                // the named variable, independent of any <q:reply>/<q:send> of the bytes.
                if let Some(output) = &state.process.bindings_for(id).output {
                    produced.insert(output.variable.clone(), FeelValue::String(rendered));
                }
                apply_task_outputs(produced, &data_mapping.outputs, state);
                return Ok(());
            }
            // Decision tasks: a decision-file suffix on a serviceTask routes to
            // the decision-engine registry (`businessRuleTask` is the primary carrier;
            // the suffix route is an addition). Task I/O scoping applies.
            if let Some(engine) = self.decision_engines.for_implementation(implementation) {
                if data_mapping.has_store_ops() {
                    return Err(TaskFailure::Diag(SutraError::new(
                        sutra_bpmn::codes::PARSE_DATA_ASSOCIATION_UNSUPPORTED,
                        format!(
                            "<serviceTask> '{id}' is a decision service task with data-store \
                             associations; store reads/writes belong on a declarative data \
                             task (no @implementation)."
                        ),
                    )));
                }
                let mut input = self.task_input_view(data_mapping, state);
                input.merge(&param_values);
                let out = self.evaluate_decision(id, implementation, &engine, &input, state)?;
                apply_task_outputs(out, &data_mapping.outputs, state);
                return Ok(());
            }
            // A channel-call task reached OUTSIDE the top-level stateful walk
            // (multi-instance / ad-hoc / compensation inline runners): these contexts
            // cannot park a durable wait state — fail closed.
            if implementation.starts_with(CHANNEL_CALL_PREFIX) {
                return Err(TaskFailure::Diag(SutraError::new(
                    codes::DISPATCH_CHANNEL_CALL_UNSUPPORTED_CONTEXT,
                    format!(
                        "<serviceTask> '{id}' (implementation=\"{implementation}\") is a \
                         channel-call task running inside a multi-instance / ad-hoc / \
                         compensation scope, which cannot park a durable wait state."
                    ),
                )));
            }
            // Fallback — the registered task function (there is no serviceTask bean SPI).
            let task = self.tasks.resolve(implementation).map_err(|e| match e {
                ExecError::Diagnostic(d) => TaskFailure::Diag(d),
                other => TaskFailure::Diag(other.to_diagnostic()),
            })?;
            // A task with data associations runs under SCOPED I/O.
            let scoped = !data_mapping.is_empty();
            let view = if scoped {
                self.scoped_view(data_mapping, &param_values, state)
            } else {
                self.shared_view(&param_values, state)
            };
            let input = view
                .variable("payload")
                .cloned()
                .unwrap_or_else(|| FeelValue::Map(view.variables().to_feel_context()));
            let output = task(&input, &view).map_err(|e| match e {
                TaskError::BpmnError(code) => TaskFailure::Bpmn(code),
                TaskError::Failed(msg) => TaskFailure::Uncaught(msg),
            })?;
            if scoped {
                // Merge the task output into an isolated map, then propagate ONLY the
                // mapped-out variables back to the shared process scope.
                let mut task_vars = view.variables().clone();
                merge_task_output(output, &mut task_vars);
                let mut ctx = state.ctx.borrow_mut();
                for v in &data_mapping.outputs {
                    if let Some(value) = task_vars.get(v) {
                        ctx.variables.insert(v.clone(), value.clone());
                    }
                }
            } else {
                let mut ctx = state.ctx.borrow_mut();
                merge_task_output(output, &mut ctx.variables);
            }
            Ok(())
        })();

        let duration = started.elapsed().as_nanos().max(1);
        match outcome {
            Ok(()) => {
                // The task SUCCEEDED. If it had been retrying, drop its durable attempt counter:
                // the map the park persists is authoritative, so clearing it here is what stops a
                // `sutra.retry.<nodeId>` key surviving as dead weight on every later snapshot.
                state.retry_attempts.remove(id);
                let done = task_event(duration);
                self.notify(|l| l.on_task_completed(&done));
                Ok(false)
            }
            Err(TaskFailure::Bpmn(code)) => {
                // A BPMN error is a MODELLED outcome, never a retryable fault: it routes to its
                // boundary event / error event sub-process. `<q:retry>` deliberately never sees
                // it — retrying a modelled branch would re-run the flow the author drew.
                let failed = task_event(duration);
                let d = SutraError::new(
                    codes::RUNTIME_ERROR_UNCAUGHT,
                    format!("Service task @Task(\"{implementation}\") threw BPMN error {code}"),
                );
                self.notify(|l| l.on_task_failed(&failed, &d));
                Err(Signal::BpmnError {
                    source: id.to_string(),
                    code,
                })
            }
            Err(TaskFailure::Uncaught(msg)) => {
                let failed = task_event(duration);
                let d = SutraError::new(
                    codes::RUNTIME_TASK_UNCAUGHT,
                    format!("Task @Task(\"{implementation}\") threw {msg}"),
                );
                self.notify(|l| l.on_task_failed(&failed, &d));
                // The ONLY retryable failure: a registered task function that threw. Template
                // renders and decision evaluations arrive as `Diag` below and are deterministic
                // configuration faults — repeating them would only delay the same error behind N
                // backoffs while hiding the config bug that caused it.
                match self.plan_retry(id, parkable, &msg, state)? {
                    RetryDisposition::Park { due_at, attempt } => {
                        state.retry_attempts.insert(id.to_string(), attempt);
                        state.park_fresh(id);
                        self.record_timer_wait(id, due_at, state);
                        Ok(true)
                    }
                    RetryDisposition::Fail(fatal) => Err(Signal::Fatal(fatal)),
                    RetryDisposition::NoPolicy => Err(Signal::Fatal(ExecError::Diagnostic(d))),
                }
            }
            Err(TaskFailure::Diag(d)) => {
                let failed = task_event(duration);
                self.notify(|l| l.on_task_failed(&failed, &d));
                Err(Signal::Fatal(ExecError::Diagnostic(d)))
            }
        }
    }

    /// Decide what a failed `<q:retry>` attempt does next: park on a backoff timer, fail
    /// terminally, or (no policy declared) fall through to the engine's ordinary fatal path.
    ///
    /// The terminal outcomes are deliberately distinguishable in the persisted `FAILED` snapshot:
    /// a policy-less task keeps its historical `SUTRA.RUNTIME.TASK.UNCAUGHT`, while an exhausted
    /// budget and a non-retryable classification both surface [`codes::RUNTIME_RETRY_EXHAUSTED`]
    /// with the reason spelled out — an operator reading the failure needs to know whether adding
    /// attempts would have helped.
    fn plan_retry(
        &self,
        id: &str,
        parkable: bool,
        failure_message: &str,
        state: &ExecutionState<'_>,
    ) -> Result<RetryDisposition, Signal> {
        let Some(policy) = state.process.retry_policy(id) else {
            return Ok(RetryDisposition::NoPolicy);
        };
        if !parkable {
            return Ok(RetryDisposition::Fail(ExecError::Diagnostic(
                SutraError::new(
                    codes::DISPATCH_RETRY_UNSUPPORTED_CONTEXT,
                    format!(
                        "<serviceTask> '{id}' declares <q:retry> but failed inside a \
                         multi-instance / ad-hoc / compensation / embedded sub-process / called process scope, \
                         which cannot park the durable backoff timer a retry needs. Model the \
                         retried task at the top level of the process. Underlying failure: \
                         {failure_message}"
                    ),
                ),
            )));
        }
        // Attempts that had already failed, plus this one.
        let attempt = state.retry_attempts.get(id).copied().unwrap_or(0) + 1;
        let classification = failure_classification_code(failure_message);
        if policy
            .non_retryable_codes
            .iter()
            .any(|c| c == classification)
        {
            return Ok(RetryDisposition::Fail(ExecError::Diagnostic(
                SutraError::new(
                    codes::RUNTIME_RETRY_EXHAUSTED,
                    format!(
                        "<serviceTask> '{id}' failed on attempt {attempt} of {} with \
                         classification '{classification}', which its <q:retry \
                         nonRetryableCodes> declares NON-RETRYABLE; the remaining attempts are \
                         skipped and the instance fails now. Underlying failure: \
                         {failure_message}",
                        policy.max_attempts
                    ),
                ),
            )));
        }
        if attempt >= policy.max_attempts {
            return Ok(RetryDisposition::Fail(ExecError::Diagnostic(
                SutraError::new(
                    codes::RUNTIME_RETRY_EXHAUSTED,
                    format!(
                        "<serviceTask> '{id}' exhausted its <q:retry maxAttempts=\"{}\"> budget \
                         (attempt {attempt} failed). Underlying failure: {failure_message}",
                        policy.max_attempts
                    ),
                ),
            )));
        }
        let due_at = self.compute_retry_due_at(id, policy, attempt, state)?;
        Ok(RetryDisposition::Park { due_at, attempt })
    }

    /// The RFC 3339 instant the next attempt becomes due:
    /// `now + min(initialDelay x backoffCoefficient^(attempt-1), maxDelay)`.
    ///
    /// `attempt` is the count of attempts that have now failed, so the FIRST failure (attempt 1)
    /// waits exactly `initialDelay`. Arithmetic runs in f64 milliseconds and saturates at the
    /// declared ceiling before it can overflow, so a large coefficient or a long-lived instance
    /// can never produce a negative or absurd due-at. Deliberately unjittered: unlike the outbox
    /// curve — where every replica re-attempts the same shared rows and would synchronise — each
    /// instance owns its own timer row, so there is no wave to spread.
    fn compute_retry_due_at(
        &self,
        id: &str,
        policy: &sutra_bpmn::qbindings::RetryBinding,
        attempt: u32,
        state: &ExecutionState<'_>,
    ) -> Result<String, Signal> {
        // A FEEL delay is evaluated now, at the arming of this backoff, against the instance
        // variables plus `config`; the due-at below is what persists.
        let vars = if policy.initial_delay_expression || policy.max_delay_expression {
            let ctx = state.ctx.borrow();
            self.timer_variables(&state.deployment, &ctx.variables)
        } else {
            Variables::new()
        };
        let parse = |raw: &str, is_expression: bool, which: &str| -> Result<f64, Signal> {
            self.retry_delay(raw, is_expression, &vars)
                .map(|d| d.as_millis() as f64)
                .map_err(|reason| {
                    if is_expression {
                        fatal_diag(
                            sutra_bpmn::codes::RUNTIME_TIMER_EXPRESSION_INVALID,
                            format!(
                                "<q:retry> on node '{id}' @{which} expression '{raw}' could not \
                                 be armed: {reason}"
                            ),
                        )
                    } else {
                        fatal_diag(
                            codes::RUNTIME_UNEXPECTED,
                            format!(
                                "<q:retry> on node '{id}' has an unparseable @{which} '{raw}' at \
                                 runtime ({reason}); the loader validates it, so this is an \
                                 engine-internal inconsistency."
                            ),
                        )
                    }
                })
        };
        let initial_ms = parse(
            &policy.initial_delay,
            policy.initial_delay_expression,
            "initialDelay",
        )?;
        let ceiling_ms = parse(&policy.max_delay, policy.max_delay_expression, "maxDelay")?;
        if ceiling_ms < initial_ms {
            return Err(fatal_diag(
                sutra_bpmn::codes::RUNTIME_TIMER_EXPRESSION_INVALID,
                format!(
                    "<q:retry> on node '{id}' resolved @maxDelay ({ceiling_ms} ms) below \
                     @initialDelay ({initial_ms} ms); the ceiling clamps the growing delay, so it \
                     can never be the smaller of the two"
                ),
            ));
        }
        let grown = initial_ms
            * policy
                .backoff_coefficient
                .powi(attempt.saturating_sub(1) as i32);
        let delay_ms = if grown.is_finite() && grown > 0.0 {
            grown.min(ceiling_ms)
        } else {
            ceiling_ms
        };
        let now = time::OffsetDateTime::parse(
            &(self.now_supplier)(),
            &time::format_description::well_known::Rfc3339,
        )
        .unwrap_or_else(|_| time::OffsetDateTime::now_utc());
        (now + time::Duration::milliseconds(delay_ms as i64))
            .format(&time::format_description::well_known::Rfc3339)
            .map_err(|e| {
                fatal_diag(
                    codes::RUNTIME_UNEXPECTED,
                    format!("retry due-at for node '{id}' could not be formatted: {e}"),
                )
            })
    }

    // ---- channel-call task (Rust-only) --------------------------------------------------

    /// Run a `implementation="channel:<name>"` service task: evaluate the input mapping
    /// → COLLECT the outbound request emission (destination = the named outbound
    /// channel binding; the emission commits atomically with the park step —
    /// delivery is the outbox dispatcher's job) → PARK keyed by the task's declared
    /// `<q:alias>` (the dispatcher evaluates + records the alias rows in the same step) →
    /// arm every attached timer boundary. Returns `true` when the token parked; `false`
    /// when a FIRED timer boundary routed the token out instead.
    fn run_channel_call(
        &self,
        id: &str,
        implementation: &str,
        data_mapping: &DataMapping,
        params: &[ParamBinding],
        state: &mut ExecutionState<'_>,
    ) -> Result<bool, Signal> {
        // A TASK FAILURE delivered from outside the graph (the outbox terminally poisoned
        // this node's request delivery): offer it to the `<q:retry>` policy — park a backoff
        // (budget left) or fail the pass (exhausted / non-retryable). Checked FIRST: a
        // failure delivery must neither re-park silently nor re-send.
        if let Some(failure) = state.take_channel_call_failure_for(id) {
            return self.park_or_fail_channel_call_retry(
                id,
                implementation,
                &failure.code,
                &failure.message,
                &failure.reason,
                state,
            );
        }
        // A fired INTERRUPTING timer boundary on this host cancels the wait: the token
        // leaves through the boundary route (or the timeout error) — nothing re-sends.
        //
        // With a `<q:retry>` policy and the ROUTE-LESS (`<q:timeout>`) boundary form, the
        // timeout is a RETRYABLE TASK FAILURE first: the policy rules on it exactly like a
        // registered task's uncaught error. A boundary WITH outgoing flows is a MODELLED
        // outcome and always wins — but the loader refuses that combination with a retry
        // policy, so reaching `route_timer_boundary` below with a policy present implies the
        // route-less form only when no policy exists (policy-less behaviour is byte-for-byte
        // the pre-F1 one: the catchable `SUTRA.DISPATCH.CHANNEL_CALL.TIMEOUT` BPMN error).
        if let Some(fired) = state.take_fired_timer_for(id) {
            let route_less = state.process.outgoing(&fired.boundary_id).is_empty();
            if route_less && state.process.has_retry_policy(id) {
                let detail = format!(
                    "channel-call task '{id}' timed out waiting for its correlated response \
                     (timer boundary '{}' fired)",
                    fired.boundary_id
                );
                return self.park_or_fail_channel_call_retry(
                    id,
                    implementation,
                    codes::DISPATCH_CHANNEL_CALL_TIMEOUT,
                    &detail,
                    &detail,
                    state,
                );
            }
            self.route_timer_boundary(&fired.boundary_id, id, state)?;
            return Ok(false);
        }
        // Every other way a live token reaches a call is a NEW attempt: a first arrival, a
        // loop coming round again, or a `<q:retry>` re-drive. A call still waiting from a
        // prior pass is never re-entered — the resume carries its wait over untouched — so
        // there is no silent re-park here: the request goes out.
        let channel_name = implementation
            .strip_prefix(CHANNEL_CALL_PREFIX)
            .expect("caller matched the channel: prefix")
            .trim();
        let resolved = self
            .outbound_channels
            .find(&state.deployment, channel_name)
            .cloned()
            .ok_or_else(|| {
                fatal_diag(
                    codes::CONFIG_CHANNEL_OUTBOUND_UNKNOWN,
                    format!(
                        "Channel-call task '{id}' on instance '{}' names outbound channel \
                         '{channel_name}' but no channel with that name is registered with \
                         direction: outbound for deployment {}.",
                        state.instance_id,
                        state.deployment.value()
                    ),
                )
            })?;

        // The request-build context: declared inputs (or the full shared scope) plus
        // the scoped <q:param> overlay.
        let param_values = self.evaluate_params(params, state).map_err(Signal::Fatal)?;
        let mut view = self.task_input_view(data_mapping, state);
        view.merge(&param_values);
        let body = channel_call_body(&view);

        // The request emission — COLLECTED (EmissionSink); the dispatcher hands it to the
        // park step (enqueue atomic with the snapshot, or nothing).
        let adapter = ReplyBinding {
            mode: resolved.mode,
            destination: Some(resolved.destination.clone()),
            codec: None,
            content_type: None,
            required: true,
            ce_type: None,
            ce_source: None,
            ce_subject: None,
            ce_data_content_type: None,
            auth: None,
            auth_secret_ref: None,
            auth_header: None,
            message_type: None,
            continue_after: false,
            status: None,
            headers: Vec::new(),
        };
        let cloud_event = if resolved.mode == ReplyMode::Native {
            None
        } else {
            Some(self.build_cloud_event(&adapter, state))
        };
        let emission = Emission {
            kind: EmissionKind::Send,
            node_id: id.to_string(),
            instance_id: state.instance_id.clone(),
            mode: resolved.mode,
            destination: resolved.destination.clone(),
            content_type: None,
            required: true,
            body: body.into(),
            cloud_event,
            auth_ref: resolved.auth_ref.clone(),
            headers: BTreeMap::new(),
            outbox_key: new_uuid(),
            sealed: false,
        };
        let mut emission = self.seal_and_record(emission, None, "", id, "call", state);
        stamp_coverage_cycle(&mut emission, &state.cycle);
        if let Some(sink) = self.emissions.as_ref() {
            sink.emit(emission);
        }
        let reply_event = ReplyEvent {
            deployment: state.deployment.clone(),
            labels: state.labels.clone(),
            instance_id: state.instance_id.clone(),
            node_id: id.to_string(),
            mode: resolved.mode,
            destination: resolved.destination.clone(),
        };
        self.notify(|l| l.on_reply_emitted(&reply_event));

        // PARK: the host task is the wait frontier; its timer boundaries become TIMER rows.
        state.park_fresh(id);
        self.schedule_timer_boundaries(id, state)?;
        Ok(true)
    }

    /// Rule on a channel-call TASK FAILURE (`code`: the timeout, or a poisoned delivery)
    /// through the node's `<q:retry>` policy — the channel-call counterpart of the
    /// registered-task `TaskFailure::Uncaught` arm in [`Self::run_service_task`].
    ///
    /// Budget left ⇒ BACKOFF PARK: the node stays the wait frontier with the backoff timer as
    /// its only fresh row, the durable attempt count advances, and the `retry_backoff` marker
    /// records the dead attempt (the dispatcher resolves the attempt's response wait /
    /// timeout rows and refuses its late relays on that marker; the re-drive at due-time
    /// RE-EMITS the request). Returns `Ok(true)` — the token did not leave.
    ///
    /// Budget spent, `code` declared non-retryable, or no policy at all ⇒ the failure is
    /// permanent: see [`Self::raise_channel_call_failure`]. Uncaught with a policy it is
    /// `SUTRA.RUNTIME.RETRY.EXHAUSTED`, and the dispatcher stamps the durable FAILED snapshot
    /// exactly as it does for an exhausted registered-task retry.
    fn park_or_fail_channel_call_retry(
        &self,
        id: &str,
        implementation: &str,
        code: &str,
        detail: &str,
        reason: &str,
        state: &mut ExecutionState<'_>,
    ) -> Result<bool, Signal> {
        // The classification convention `plan_retry` already speaks: a leading "CODE:" token.
        // Both failure codes here are stable SUTRA.* codes, so `<q:retry nonRetryableCodes>`
        // matches them directly.
        let failure_message = format!("{code}: {detail}");
        let failed = TaskEvent {
            deployment: state.deployment.clone(),
            labels: state.labels.clone(),
            instance_id: state.instance_id.clone(),
            task_name: implementation.to_string(),
            // No in-process invocation ran — the attempt failed out in the world.
            duration_nanos: 0,
        };
        let d = SutraError::new(code, failure_message.clone());
        self.notify(|l| l.on_task_failed(&failed, &d));
        match self.plan_retry(id, state.retry_parkable, &failure_message, state)? {
            RetryDisposition::Park { due_at, attempt } => {
                state.retry_attempts.insert(id.to_string(), attempt);
                state.retry_backoff.insert(id.to_string(), code.to_string());
                state.park_fresh(id);
                self.record_timer_wait(id, due_at, state);
                Ok(true)
            }
            RetryDisposition::Fail(fatal) => {
                self.raise_channel_call_failure(id, code, reason, Signal::Fatal(fatal), state)
            }
            RetryDisposition::NoPolicy => {
                self.raise_channel_call_failure(id, code, reason, fatal_diag(code, detail), state)
            }
        }
    }

    /// A channel call failed for good: raise `code` as a BPMN error on the task, exactly as a
    /// registered task's BPMN error, when a boundary or error event sub-process catches it. The
    /// flow then reads `reason` under [`CALL_FAILURE_VARIABLE`], and the attempt count goes with
    /// the attempt, so a loop back to the call starts on a fresh budget.
    ///
    /// Uncaught, `uncaught` is returned as it stands: the instance fails with the failure's own
    /// diagnostic rather than a generic "uncaught BPMN error", which would hide the reason.
    fn raise_channel_call_failure(
        &self,
        id: &str,
        code: &str,
        reason: &str,
        uncaught: Signal,
        state: &mut ExecutionState<'_>,
    ) -> Result<bool, Signal> {
        if !channel_call_failure_is_caught(state.process, id, code) {
            return Err(uncaught);
        }
        state.retry_attempts.remove(id);
        state.retry_backoff.remove(id);
        record_call_failure(id, code, reason, state);
        Err(Signal::BpmnError {
            source: id.to_string(),
            code: code.to_string(),
        })
    }

    /// Arm every timer boundary attached to `host_id` — the host is parking a NEW wait, so its
    /// boundaries start new timers (not already armed in this pass): compute due-at from the ISO-8601 duration and record the
    /// fresh timer wait (`on_timer_scheduled` fires).
    fn schedule_timer_boundaries(
        &self,
        host_id: &str,
        state: &mut ExecutionState<'_>,
    ) -> Result<(), Signal> {
        let mut fresh: Vec<(String, String)> = Vec::new();
        for n in state.process.nodes() {
            if let Node::BoundaryEvent {
                id: boundary_id,
                kind: BoundaryKind::Timer,
                attached_to_ref,
                timer: Some(timer),
                ..
            } = n
            {
                if attached_to_ref != host_id
                    || state.timer_waits.iter().any(|t| &t.node_id == boundary_id)
                {
                    continue;
                }
                let due_at = self.compute_due_at(timer, boundary_id, state)?;
                fresh.push((boundary_id.clone(), due_at));
            }
        }
        for (node_id, due_at) in fresh {
            self.record_timer_wait(&node_id, due_at, state);
        }
        Ok(())
    }

    /// Record one fresh timer wait + emit `on_timer_scheduled`.
    fn record_timer_wait(&self, node_id: &str, due_at: String, state: &mut ExecutionState<'_>) {
        state.timer_waits.push(TimerWait {
            node_id: node_id.to_string(),
            due_at: due_at.clone(),
        });
        let event = TimerEvent {
            deployment: state.deployment.clone(),
            labels: state.labels.clone(),
            instance_id: state.instance_id.clone(),
            node_id: node_id.to_string(),
            due_at,
        };
        self.notify(|l| l.on_timer_scheduled(&event));
    }

    /// Route a FIRED interrupting timer boundary: outgoing flows when it has any (the
    /// modeled timeout path), else the `SUTRA.DISPATCH.CHANNEL_CALL.TIMEOUT` BPMN error at
    /// the host (the `<q:timeout>` form — catchable by an error boundary / event
    /// sub-process; uncaught fails the instance closed).
    fn route_timer_boundary(
        &self,
        boundary_id: &str,
        host_id: &str,
        state: &mut ExecutionState<'_>,
    ) -> Result<(), Signal> {
        self.report_boundary_fired(boundary_id, state);
        let outgoing = state.process.outgoing(boundary_id);
        if outgoing.is_empty() {
            record_call_failure(
                host_id,
                codes::DISPATCH_CHANNEL_CALL_TIMEOUT,
                &format!(
                    "channel-call task '{host_id}' timed out waiting for its response \
                     (timer boundary '{boundary_id}' fired)"
                ),
                state,
            );
            return Err(Signal::BpmnError {
                source: host_id.to_string(),
                code: codes::DISPATCH_CHANNEL_CALL_TIMEOUT.to_string(),
            });
        }
        for flow in outgoing {
            state.fire(flow);
        }
        // Durable: the host never completed, and a later pass's reconstruction walk reaches the
        // boundary's route only through this record.
        state.completed_activities.push(boundary_id.to_string());
        state.visited.insert(boundary_id.to_string());
        Ok(())
    }

    /// Route a fired NON-interrupting timer boundary: the boundary's outgoing flows fire and the
    /// host is left alone.
    ///
    /// Deliberately not `route_timer_boundary`: that one raises
    /// `SUTRA.DISPATCH.CHANNEL_CALL.TIMEOUT` when the boundary has no outgoing flow, which is
    /// right for an interrupting timeout (the wait was cancelled, so SOMETHING must happen) and
    /// wrong here. A non-interrupting boundary with nowhere to go is a modelling no-op: the host
    /// is still waiting and nothing was cancelled, so turning it into a BPMN error would fail an
    /// instance over a diagram nicety.
    fn route_non_interrupting_boundary(&self, boundary_id: &str, state: &mut ExecutionState<'_>) {
        self.report_boundary_fired(boundary_id, state);
        for flow in state.process.outgoing(boundary_id) {
            state.fire(flow);
        }
        // Durable, for a later pass's reconstruction walk.
        state.completed_activities.push(boundary_id.to_string());
        // NOT marked visited: a recurring boundary is not done, it may fire again.
        // `rearm_fired_boundary` decides whether another occurrence follows.
    }

    /// Report a boundary event that fired as the token leaving it. A boundary is never run as a
    /// node (firing routes straight to its outgoing flows), so without this the trail would show
    /// the host and then the path out, never the event that chose that path. Under every audit
    /// scope a fired boundary is an audit point.
    fn report_boundary_fired(&self, boundary_id: &str, state: &ExecutionState<'_>) {
        if state.ghost {
            return;
        }
        let audit_sink = self.resolve_token_audit(boundary_id, state).left;
        let (correlation, masked) = self.audit_correlation_of(
            state.process,
            audit_sink.is_some(),
            &state.ctx.borrow().variables,
        );
        let clear = self.clear_audit(
            state.process,
            audit_sink.is_some(),
            &state.ctx.borrow().variables,
            &state.deployment,
            &state.labels,
        );
        let event = TokenEvent {
            deployment: state.deployment.clone(),
            labels: state.labels.clone(),
            instance_id: state.instance_id.clone(),
            node_id: boundary_id.to_string(),
            node_type: state
                .process
                .node(boundary_id)
                .map(|n| node_type(n).to_string())
                .unwrap_or_default(),
            correlation,
            masked: bounded_masked_list(masked),
            audit_sink,
            payload_json: None,
            clear,
            point: None,
            trace_id: None,
        };
        self.notify_left(&event, state);
    }

    /// Re-arm a fired non-interrupting boundary for its next occurrence, when it recurs.
    ///
    /// A single-shot (`<timeDuration>` / `<timeDate>`) boundary is done once it has fired, so
    /// this is a no-op for it. A `<timeCycle>` one asks
    /// [`sutra_bpmn::timer::advance_cycle`] for the next instant — the same function the
    /// deployment schedule poller uses, so a boundary cycle and a start-event cycle share one
    /// catch-up policy rather than growing a second: each claim fires exactly once, elapsed slots
    /// are skipped rather than replayed as a burst, and each skipped slot still spends a repeat.
    ///
    /// The remaining-repeat budget is derived from how many times this boundary has already
    /// fired in this instance, which the completed-occurrence count carries — the alternative,
    /// a durable per-boundary counter, would be a second source of truth for the same fact.
    fn rearm_fired_boundary(
        &self,
        fired: &FiredTimer,
        state: &mut ExecutionState<'_>,
    ) -> Result<(), Signal> {
        let Some(sutra_bpmn::timer::TimerDefinition::Cycle(spec)) = &fired.timer else {
            return Ok(()); // single-shot: it has fired, so it is spent
        };
        // Unbounded only, enforced at load: a bounded `R<n>` on a boundary would need the
        // remaining budget to survive the host's park, which means durable per-instance state
        // (the shape `retry_attempts` has) and a snapshot format change. The loader rejects it
        // instead, so reaching here with a budget is impossible and nothing has to guess.
        debug_assert!(
            spec.repeats.is_none(),
            "a bounded cycle on a boundary is rejected at load"
        );
        let remaining = None;
        let now = time::OffsetDateTime::parse(
            &(self.now_supplier)(),
            &time::format_description::well_known::Rfc3339,
        )
        .unwrap_or_else(|_| time::OffsetDateTime::now_utc());
        // The occurrence that just fired is the one we advance past.
        let fired_due = now;
        match sutra_bpmn::timer::advance_cycle(spec, fired_due, remaining, now) {
            Ok(sutra_bpmn::timer::TimerCycleAdvance::Next { due_at, .. }) => {
                let due = sutra_bpmn::timer::format_instant(due_at);
                self.record_timer_wait(&fired.boundary_id, due, state);
                Ok(())
            }
            Ok(sutra_bpmn::timer::TimerCycleAdvance::Exhausted) => Ok(()),
            Err(rejection) => Err(fatal_diag(
                codes::RUNTIME_UNEXPECTED,
                format!(
                    "recurring boundary '{}' could not advance its cycle: {rejection}",
                    fired.boundary_id
                ),
            )),
        }
    }

    /// Compute the RFC 3339 due-at of a timer being ARMED right now.
    ///
    /// `now` is the injected supplier (deterministic under test), and the arithmetic itself lives
    /// in [`sutra_bpmn::timer`] so the executor's park path and the deployment-activation
    /// scheduler compute due-ats the SAME way: a `<timeDuration>` lands `now + duration` out, a
    /// `<timeDate>` lands on its absolute instant — which may already be in the PAST, in which
    /// case the row is written already-due and the poller fires it on its next tick.
    ///
    /// A repeating `<timeCycle>` never reaches here: the loader admits it on START events only,
    /// where deployment activation (not a parked token) owns the schedule.
    ///
    /// A FEEL-expression timer is evaluated HERE, once per arming, against the instance variables
    /// plus `config` ([`Self::resolve_timer`]); only the resulting instant is recorded, so a resume
    /// or replay never evaluates it again.
    fn compute_due_at(
        &self,
        timer: &sutra_bpmn::timer::TimerDefinition,
        node_id: &str,
        state: &ExecutionState<'_>,
    ) -> Result<String, Signal> {
        let resolved;
        let timer = if timer.is_expression() {
            resolved = self.resolve_timer(timer, node_id, state)?;
            &resolved
        } else {
            timer
        };
        let now = time::OffsetDateTime::parse(
            &(self.now_supplier)(),
            &time::format_description::well_known::Rfc3339,
        )
        .unwrap_or_else(|_| time::OffsetDateTime::now_utc());
        let due = timer.first_due_at(now).map_err(|rejection| {
            fatal_diag(
                codes::RUNTIME_UNEXPECTED,
                format!(
                    "timer node '{node_id}' spec '{}' failed to schedule: {rejection}",
                    timer.spec_text()
                ),
            )
        })?;
        // UTC-normalised: an offset-bearing `<timeDate>` renders as the instant it names, so
        // every due-at string in the system is directly comparable.
        Ok(sutra_bpmn::timer::format_instant(due))
    }

    /// The variables a timer expression evaluates against: the instance scope with `config`
    /// bound to the deployment configuration (which shadows an instance variable of that name,
    /// in timer expressions only).
    fn timer_variables(&self, deployment: &DeploymentId, variables: &Variables) -> Variables {
        let mut vars = variables.clone();
        vars.insert(
            sutra_bpmn::timer::TIMER_CONFIG_ROOT,
            self.deployment_config_value(deployment),
        );
        vars
    }

    /// The deployment configuration as the FEEL context `config` (string entries).
    pub fn deployment_config_value(&self, deployment: &DeploymentId) -> FeelValue {
        let map = self
            .deployment_config
            .as_ref()
            .and_then(|resolver| resolver(deployment))
            .map(|config| {
                config
                    .iter()
                    .map(|(k, v)| (k.clone(), FeelValue::String(v.clone())))
                    .collect()
            })
            .unwrap_or_default();
        FeelValue::Map(map)
    }

    /// Evaluate one timer expression and resolve it to a literal definition, or fail with
    /// `SUTRA.RUNTIME.TIMER.EXPRESSION_INVALID` (terminal: the instance fails once).
    fn resolve_timer(
        &self,
        timer: &sutra_bpmn::timer::TimerDefinition,
        node_id: &str,
        state: &ExecutionState<'_>,
    ) -> Result<sutra_bpmn::timer::TimerDefinition, Signal> {
        let sutra_bpmn::timer::TimerDefinition::Expression { form, expression } = timer else {
            return Ok(timer.clone());
        };
        let vars = {
            let ctx = state.ctx.borrow();
            self.timer_variables(&state.deployment, &ctx.variables)
        };
        self.evaluate_timer_expression(*form, expression, &vars)
            .map_err(|reason| {
                fatal_diag(
                    sutra_bpmn::codes::RUNTIME_TIMER_EXPRESSION_INVALID,
                    format!(
                        "timer '{node_id}' <{}> expression '{expression}' could not be armed: \
                         {reason}",
                        form.element_name()
                    ),
                )
            })
    }

    /// Evaluate `expression` against `vars` and resolve the result for `form`.
    fn evaluate_timer_expression(
        &self,
        form: sutra_bpmn::timer::TimerExpressionForm,
        expression: &str,
        vars: &Variables,
    ) -> Result<sutra_bpmn::timer::TimerDefinition, String> {
        let value = (self.value_evaluator)(expression, vars)
            .map_err(|e| format!("it did not evaluate: {e}"))?;
        sutra_bpmn::timer::resolve_timer_expression_value(form, &value)
    }

    /// Resolve one `<q:retry>` delay attribute to a duration: the literal, or its FEEL
    /// expression evaluated against `vars` (which must already carry `config`).
    fn retry_delay(
        &self,
        raw: &str,
        is_expression: bool,
        vars: &Variables,
    ) -> Result<std::time::Duration, String> {
        if is_expression {
            let value = (self.value_evaluator)(raw, vars)
                .map_err(|e| format!("it did not evaluate: {e}"))?;
            sutra_bpmn::timer::duration_from_feel_value(&value)
        } else {
            sutra_bpmn::duration::parse_iso8601_duration(raw)
        }
    }

    /// The `(initialDelay, maxDelay)` of a `<q:retry>` policy, with any FEEL expression evaluated
    /// against `variables` plus the deployment's `config` — for the channel layer's synchronous
    /// retries, which arm their policy when the call is issued. `Err` carries the reason; the
    /// caller then takes the durable path, where the executor fails the instance if a retry is
    /// ever armed.
    pub fn resolve_retry_delays(
        &self,
        deployment: &DeploymentId,
        policy: &sutra_bpmn::qbindings::RetryBinding,
        variables: &Variables,
    ) -> Result<(std::time::Duration, std::time::Duration), String> {
        let vars = self.timer_variables(deployment, variables);
        let initial = self.retry_delay(
            &policy.initial_delay,
            policy.initial_delay_expression,
            &vars,
        )?;
        let ceiling = self.retry_delay(&policy.max_delay, policy.max_delay_expression, &vars)?;
        if ceiling < initial {
            return Err(format!(
                "maxDelay ({ceiling:?}) is below initialDelay ({initial:?}); the ceiling clamps \
                 the growing delay, so it can never be the smaller of the two"
            ));
        }
        Ok((initial, ceiling))
    }

    /// The input context a task sees: declared inputs only (present ones),
    /// or the full shared scope when none are declared (backward-compatible).
    fn task_input_view(&self, dm: &DataMapping, state: &ExecutionState<'_>) -> Variables {
        let ctx = state.ctx.borrow();
        if dm.inputs.is_empty() {
            return ctx.variables.clone();
        }
        let mut vars = Variables::new();
        for name in &dm.inputs {
            if let Some(v) = ctx.variables.get(name) {
                vars.insert(name.clone(), v.clone());
            }
        }
        vars
    }

    /// Evaluate a service task's scoped `<q:param>` inputs (FEEL, in declaration order).
    fn evaluate_params(
        &self,
        params: &[ParamBinding],
        state: &ExecutionState<'_>,
    ) -> Result<Variables, ExecError> {
        let mut out = Variables::new();
        if params.is_empty() {
            return Ok(out);
        }
        let ctx = state.ctx.borrow();
        for p in params {
            out.insert(
                p.name.clone(),
                (self.value_evaluator)(&p.expression, &ctx.variables)?,
            );
        }
        Ok(out)
    }

    /// The invocation view for an association-free task: shared scope + param overlay.
    fn shared_view(&self, param_values: &Variables, state: &ExecutionState<'_>) -> TaskContextView {
        let ctx = state.ctx.borrow();
        let mut variables = ctx.variables.clone();
        variables.merge(param_values);
        TaskContextView {
            deployment: ctx.deployment.clone(),
            labels: ctx.labels.clone(),
            instance_id: ctx.instance_id.clone(),
            module_id: ctx.module_id.clone(),
            module_version: ctx.module_version.clone(),
            simulation: ctx.simulation,
            variables,
        }
    }

    /// The scoped view a data-mapped task runs against: ONLY the mapped-in variables
    /// (present ones), plus the param overlay.
    fn scoped_view(
        &self,
        dm: &DataMapping,
        param_values: &Variables,
        state: &ExecutionState<'_>,
    ) -> TaskContextView {
        let ctx = state.ctx.borrow();
        let mut variables = Variables::new();
        for v in &dm.inputs {
            if let Some(value) = ctx.variables.get(v) {
                variables.insert(v.clone(), value.clone());
            }
        }
        variables.merge(param_values);
        TaskContextView {
            deployment: ctx.deployment.clone(),
            labels: ctx.labels.clone(),
            instance_id: ctx.instance_id.clone(),
            module_id: ctx.module_id.clone(),
            module_version: ctx.module_version.clone(),
            simulation: ctx.simulation,
            variables,
        }
    }

    /// Render a template-backed service task against `vars` (the scoped input view) and
    /// return the render string (the caller binds `responseBody` / `<q:output variable>`).
    fn render_template(
        &self,
        file_name: &str,
        engine: &Rc<dyn crate::registry::TemplateEngine>,
        param_values: &Variables,
        vars: &Variables,
        state: &ExecutionState<'_>,
    ) -> Result<String, TaskFailure> {
        let key = self.artifact_key(state, ArtifactType::Template, file_name);
        let bytes = self.templates.find(&key).ok_or_else(|| {
            TaskFailure::Diag(SutraError::new(
                codes::RESOLVE_TEMPLATE_UNKNOWN,
                format!(
                    "No template '{file_name}' is registered for deployment '{}'. A \
                     <bpmn:serviceTask implementation=\"{file_name}\"> requires a matching \
                     file under the module version's templates/ folder.",
                    state.deployment.value()
                ),
            ))
        })?;
        // The `sutra.template` waterfall span (the OTLP layer subscribes without touching
        // this call site).
        let _span = tracing::info_span!(
            crate::telemetry::SPAN_TEMPLATE,
            deployment.id = %state.deployment.value(),
            instance.id = %state.instance_id,
            task.name = %file_name,
        )
        .entered();
        let model = self.render_model(vars, param_values, engine.drops_null_model_entries());
        engine
            .render(&key, bytes, &model)
            .map_err(TaskFailure::Uncaught)
    }

    fn evaluate_decision(
        &self,
        node_id: &str,
        file_name: &str,
        engine: &Rc<dyn crate::registry::DecisionEngine>,
        input: &Variables,
        state: &ExecutionState<'_>,
    ) -> Result<Variables, TaskFailure> {
        let key = self.artifact_key(state, ArtifactType::Decision, file_name);
        let bytes = self.decisions.find(&key).ok_or_else(|| {
            TaskFailure::Diag(SutraError::new(
                codes::RESOLVE_TEMPLATE_UNKNOWN,
                format!(
                    "<businessRuleTask> {node_id} names decision '{file_name}' but no such \
                     file is registered for deployment '{}'. It requires a matching file \
                     under the module version's decisions/ folder.",
                    state.deployment.value()
                ),
            ))
        })?;
        // The `sutra.decision` waterfall span.
        let _span = tracing::info_span!(
            crate::telemetry::SPAN_DECISION,
            deployment.id = %state.deployment.value(),
            instance.id = %state.instance_id,
            task.name = %file_name,
        )
        .entered();
        engine
            .evaluate(&key, bytes, input)
            .map_err(TaskFailure::Uncaught)
    }

    /// The data model a template / script renders against: `vars` (the shared scope, or a
    /// scoped input view), plus a `vars` handle for dotted-key bracket access, the
    /// caller-injected `uuid` / `now` suppliers, and `sourceXml` (raw inbound body) for
    /// XML-transform engines.
    ///
    /// With `drop_nulls` (the engine treats a null entry as absent) every null-valued object entry
    /// is left out, at any depth, while converting: the same model, key order included, as
    /// building it with its nulls and then dropping them, without the second copy.
    fn render_model(
        &self,
        vars: &Variables,
        param_values: &Variables,
        drop_nulls: bool,
    ) -> serde_json::Value {
        // The variables, converted once: they are the model's top level and, again, `vars`.
        let vars_json = if drop_nulls {
            vars.to_json_without_nulls()
        } else {
            vars.to_json()
        };
        let mut model = match &vars_json {
            serde_json::Value::Object(m) if drop_nulls => {
                // A null variable keeps its slot until the end, so a later entry of the same
                // name (a param, `vars`, `uuid`, ...) lands where it always did.
                let mut top = serde_json::Map::new();
                for (k, _) in vars.iter() {
                    let value = m.get(k).cloned().unwrap_or(serde_json::Value::Null);
                    top.insert(k.to_string(), value);
                }
                top
            }
            serde_json::Value::Object(m) => m.clone(),
            _ => serde_json::Map::new(),
        };
        for (k, v) in param_values.iter() {
            let value = if drop_nulls {
                feel_to_json_without_nulls(v)
            } else {
                feel_to_json(v)
            };
            model.insert(k.to_string(), value);
        }
        model.insert("vars".to_string(), vars_json);
        model.insert(
            "uuid".to_string(),
            serde_json::Value::String((self.uuid_supplier)()),
        );
        model.insert(
            "now".to_string(),
            serde_json::Value::String((self.now_supplier)()),
        );
        if let Some(FeelValue::Map(ev)) = vars.get("event") {
            if let Some(FeelValue::String(body)) = ev.get("body") {
                model.insert(
                    "sourceXml".to_string(),
                    serde_json::Value::String(body.clone()),
                );
            }
        }
        if drop_nulls {
            model.retain(|_, v| !v.is_null());
        }
        serde_json::Value::Object(model)
    }

    // ---- script / business-rule tasks -----------------------------------------------

    fn run_script_task(
        &self,
        id: &str,
        file: &str,
        state: &mut ExecutionState<'_>,
    ) -> Result<(), Signal> {
        let key = self.artifact_key(state, ArtifactType::Script, file);
        let bytes = self.scripts.find(&key).ok_or_else(|| {
            fatal_diag(
                codes::RESOLVE_TEMPLATE_UNKNOWN,
                format!(
                    "<scriptTask> {id} names script '{file}' but no such file is registered \
                     for deployment '{}'. A <bpmn:scriptTask><bpmn:script>{file}</bpmn:script> \
                     requires a matching file under the module version's scripts/ folder.",
                    state.deployment.value()
                ),
            )
        })?;
        if self.template_engines.is_empty() {
            return Err(fatal_diag(
                codes::RESOLVE_TEMPLATE_UNKNOWN,
                format!(
                    "<scriptTask> {id} needs a template engine to render '{file}' but no \
                     TemplateEngineRegistry is configured."
                ),
            ));
        }
        let engine = self
            .template_engines
            .for_implementation(file)
            .ok_or_else(|| {
                fatal_diag(
                    codes::RESOLVE_TEMPLATE_UNKNOWN,
                    format!(
                        "<scriptTask> {id} script '{file}' has no template engine for its \
                     extension. Registered engines: {:?}.",
                        self.template_engines.names()
                    ),
                )
            })?;
        // The `sutra.script` waterfall span (a script task IS a template render).
        let _span = tracing::info_span!(
            crate::telemetry::SPAN_SCRIPT,
            deployment.id = %state.deployment.value(),
            instance.id = %state.instance_id,
            task.name = %file,
        )
        .entered();
        let vars = state.ctx.borrow().variables.clone();
        let model = self.render_model(&vars, &Variables::new(), engine.drops_null_model_entries());
        let rendered = engine
            .render(&key, bytes, &model)
            .map_err(|e| fatal_diag(codes::RUNTIME_UNEXPECTED, e))?;
        let merged = parse_script_output(id, &rendered)?;
        state.ctx.borrow_mut().variables.merge(&merged);
        Ok(())
    }

    fn run_business_rule_task(
        &self,
        id: &str,
        file: &str,
        state: &mut ExecutionState<'_>,
    ) -> Result<(), Signal> {
        let key = self.artifact_key(state, ArtifactType::Decision, file);
        let bytes = self.decisions.find(&key).ok_or_else(|| {
            fatal_diag(
                codes::RESOLVE_TEMPLATE_UNKNOWN,
                format!(
                    "<businessRuleTask> {id} names decision '{file}' but no such file is \
                     registered for deployment '{}'. It requires a matching file under the \
                     module version's decisions/ folder.",
                    state.deployment.value()
                ),
            )
        })?;
        if self.decision_engines.is_empty() {
            return Err(fatal_diag(
                codes::RESOLVE_TEMPLATE_UNKNOWN,
                format!(
                    "<businessRuleTask> {id} needs a decision engine to evaluate '{file}' but \
                     no DecisionEngineRegistry is configured."
                ),
            ));
        }
        let engine = self
            .decision_engines
            .for_implementation(file)
            .ok_or_else(|| {
                fatal_diag(
                    codes::RESOLVE_TEMPLATE_UNKNOWN,
                    format!(
                        "<businessRuleTask> {id} decision '{file}' has no decision engine for its \
                     extension. Registered engines: {:?}.",
                        self.decision_engines.names()
                    ),
                )
            })?;
        // The `sutra.decision` waterfall span.
        let _span = tracing::info_span!(
            crate::telemetry::SPAN_DECISION,
            deployment.id = %state.deployment.value(),
            instance.id = %state.instance_id,
            task.name = %file,
        )
        .entered();
        let vars = state.ctx.borrow().variables.clone();
        let result = engine
            .evaluate(&key, bytes, &vars)
            .map_err(|e| fatal_diag(codes::RUNTIME_UNEXPECTED, e))?;
        if !result.is_empty() {
            state.ctx.borrow_mut().variables.merge(&result);
        }
        Ok(())
    }

    fn artifact_key(
        &self,
        state: &ExecutionState<'_>,
        artifact_type: ArtifactType,
        file_name: &str,
    ) -> String {
        if state.deployment.is_resolved() {
            state.deployment.artifact(artifact_type, file_name)
        } else {
            file_name.to_string()
        }
    }

    // ---- declarative data task (the BPMN data store) ------------------------------

    async fn run_data_task(
        &self,
        id: &str,
        dm: &DataMapping,
        state: &mut ExecutionState<'_>,
    ) -> Result<(), Signal> {
        let masking = state.masking(self.clear_window(&state.deployment, &state.labels));
        // Every expression below evaluates against the live variables under a short borrow that
        // ends before the next await, so each operation sees what the previous one bound.
        for read in &dm.store_reads {
            if let Some(query) = &read.query {
                let result = self.run_store_query(id, read, query, state).await?;
                state
                    .ctx
                    .borrow_mut()
                    .variables
                    .insert(read.target_var.clone(), result);
                continue;
            }
            let key_value = {
                let ctx = state.ctx.borrow();
                (self.value_evaluator)(&read.key_expression, &ctx.variables)
            }
            .map_err(Signal::Fatal)?;
            let key = as_store_key(&key_value, &read.key_expression, id)?;
            // Store ops are async + typed. A backend `Err` fails the instance CLOSED at
            // this step boundary (the old `last_error()` poison check, now `?` on Result).
            let (value, rev) = if state.store_tx.is_some() {
                let tx = self.tx_for(&read.store, id, state).await?;
                let value = if read.for_update {
                    tx.get_for_update(&key).await
                } else {
                    tx.get(&key).await
                }
                .map_err(|e| store_op_failed(&masking, &read.store, &key, id, "read", &e))?;
                let rev = tx
                    .revision(&key)
                    .await
                    .map_err(|e| store_op_failed(&masking, &read.store, &key, id, "read", &e))?;
                (value, rev)
            } else {
                let store = self.resolve_store(&read.store, id, state)?;
                store
                    .get_with_revision(&key)
                    .await
                    .map_err(|e| store_op_failed(&masking, &read.store, &key, id, "read", &e))?
            };
            state
                .store_revs
                .insert(format!("{}#{key}", read.store), rev);
            state
                .ctx
                .borrow_mut()
                .variables
                .insert(read.target_var.clone(), value.unwrap_or(FeelValue::Null));
        }
        for decode in &dm.message_decodes {
            self.run_message_decode(id, decode, state)?;
        }
        for assign in &dm.assignments {
            let value = {
                let ctx = state.ctx.borrow();
                (self.value_evaluator)(&assign.expression, &ctx.variables)
            }
            .map_err(Signal::Fatal)?;
            state
                .ctx
                .borrow_mut()
                .variables
                .insert(assign.target_var.clone(), value);
        }
        for write in &dm.store_writes {
            let (key_value, value) = {
                let ctx = state.ctx.borrow();
                let key_value = (self.value_evaluator)(&write.key_expression, &ctx.variables)
                    .map_err(Signal::Fatal)?;
                let value = ctx
                    .variables
                    .get(&write.value_var)
                    .cloned()
                    .unwrap_or(FeelValue::Null);
                (key_value, value)
            };
            let key = as_store_key(&key_value, &write.key_expression, id)?;
            if write.delete {
                self.run_store_delete(id, write, &key, state).await?;
                continue;
            }
            if state.store_tx.is_some() {
                let tx = self.tx_for(&write.store, id, state).await?;
                let current = tx
                    .get(&key)
                    .await
                    .map_err(|e| store_op_failed(&masking, &write.store, &key, id, "write", &e))?;
                let to_store = merge_field(write, value, current);
                if write.expect_unchanged || write.expect_absent {
                    let expected = expected_revision(write, &key, state);
                    let applied =
                        tx.put_if_revision(&key, to_store, expected)
                            .await
                            .map_err(|e| {
                                store_op_failed(&masking, &write.store, &key, id, "write", &e)
                            })?;
                    if !applied {
                        return Err(store_conflict(write, &key, expected, id, state.process));
                    }
                } else {
                    tx.put(&key, to_store).await.map_err(|e| {
                        store_op_failed(&masking, &write.store, &key, id, "write", &e)
                    })?;
                }
            } else {
                let store = self.resolve_store(&write.store, id, state)?;
                let current = if write.field.is_some() {
                    store.get(&key).await.map_err(|e| {
                        store_op_failed(&masking, &write.store, &key, id, "write", &e)
                    })?
                } else {
                    None
                };
                let to_store = merge_field(write, value, current);
                if write.expect_unchanged || write.expect_absent {
                    let expected = expected_revision(write, &key, state);
                    let applied = store
                        .put_if_revision(&key, to_store, expected)
                        .await
                        .map_err(|e| {
                            store_op_failed(&masking, &write.store, &key, id, "write", &e)
                        })?;
                    if !applied {
                        return Err(store_conflict(write, &key, expected, id, state.process));
                    }
                } else {
                    store.put(&key, to_store).await.map_err(|e| {
                        store_op_failed(&masking, &write.store, &key, id, "write", &e)
                    })?;
                }
            }
        }
        Ok(())
    }

    /// One `<q:store delete="true">` write: remove the key's row, inside the enclosing
    /// transaction scope's store transaction when there is one (so it commits or rolls back with
    /// the scope), else autocommit — exactly where a write of the same key would go. With
    /// `expect="unchanged"` it applies only while the row's revision is the one this instance read
    /// (expected `0`: only while the key is still absent); otherwise it is the data-store conflict.
    /// A plain delete of a missing key is a no-op.
    async fn run_store_delete(
        &self,
        id: &str,
        write: &StoreWrite,
        key: &str,
        state: &mut ExecutionState<'_>,
    ) -> Result<(), Signal> {
        let masking = state.masking(self.clear_window(&state.deployment, &state.labels));
        let failed = |e: &StoreError| store_op_failed(&masking, &write.store, key, id, "delete", e);
        let applied = if state.store_tx.is_some() {
            let tx = self.tx_for(&write.store, id, state).await?;
            if write.expect_unchanged {
                let expected = expected_revision(write, key, state);
                tx.delete_if_revision(key, expected)
                    .await
                    .map_err(|e| failed(&e))?
            } else {
                tx.delete(key).await.map_err(|e| failed(&e))?;
                true
            }
        } else {
            let store = self.resolve_store(&write.store, id, state)?;
            if write.expect_unchanged {
                let expected = expected_revision(write, key, state);
                store
                    .delete_if_revision(key, expected)
                    .await
                    .map_err(|e| failed(&e))?
            } else {
                store.delete(key).await.map_err(|e| failed(&e))?;
                true
            }
        };
        if !applied {
            let expected = expected_revision(write, key, state);
            return Err(store_conflict(write, key, expected, id, state.process));
        }
        Ok(())
    }

    /// One `<q:decode>` step: evaluate the text, hand it to the codec seam, and bind the value plus
    /// any masked projection. It reads variables only, never a delivery, so a resume or a retry
    /// decodes the same text. Diagnostics carry issue codes and paths, never the input.
    fn run_message_decode(
        &self,
        id: &str,
        decode: &sutra_bpmn::qbindings::MessageDecodeBinding,
        state: &mut ExecutionState<'_>,
    ) -> Result<(), Signal> {
        let vars = state.ctx.borrow().variables.clone();
        let input = (self.value_evaluator)(&decode.expression, &vars).map_err(Signal::Fatal)?;
        let FeelValue::String(text) = input else {
            return Err(decode_failure(
                codes::RUNTIME_DECODE_NOT_TEXT,
                id,
                decode,
                &format!("expression '{}' did not give a string", decode.expression),
                state.process,
            ));
        };
        let content_type = match &decode.content_type_expression {
            Some(expression) => {
                match (self.value_evaluator)(expression, &vars).map_err(Signal::Fatal)? {
                    FeelValue::String(s) if !s.trim().is_empty() => Some(s),
                    _ => None,
                }
            }
            None => None,
        };
        let Some(seam) = &self.message_decode_seam else {
            return Err(decode_failure(
                codes::RUNTIME_DECODE_FAILED,
                id,
                decode,
                "this engine has no codec registry wired",
                state.process,
            ));
        };
        let outcome = seam
            .decode_message(
                &state.deployment,
                decode,
                &text,
                content_type.as_deref(),
                &vars,
            )
            .map_err(|failure| {
                let code = match failure.kind {
                    MessageDecodeFailureKind::TooLarge => codes::RUNTIME_DECODE_TOO_LARGE,
                    MessageDecodeFailureKind::NotFound | MessageDecodeFailureKind::Fatal => {
                        codes::RUNTIME_DECODE_FAILED
                    }
                };
                let detail = match failure.kind {
                    MessageDecodeFailureKind::Fatal
                        if decode_reads_protected(state.process, decode, &vars) =>
                    {
                        format!(
                            "codec '{}' refused the text: {}",
                            decode.codec, failure.codes
                        )
                    }
                    _ => failure.detail,
                };
                decode_failure(code, id, decode, &detail, state.process)
            })?;
        let mut ctx = state.ctx.borrow_mut();
        ctx.variables
            .replace_from_message(&decode.name, outcome.value);
        if let Some(masked) = outcome.masked {
            ctx.variables.insert(
                format!("{}{}", decode.name, sutra_bpmn::REDACTION_COMPANION_SUFFIX),
                masked.projection,
            );
            ctx.variables.insert(
                format!("{}{}", decode.name, sutra_bpmn::REDACTION_LIST_SUFFIX),
                redaction_list(&masked.spans),
            );
        }
        Ok(())
    }

    /// Run one key query (`<q:store query=…>`) and shape its result for the target variable:
    /// `{rows: [{key, value}], aggregates: [{count, sum?} | {groups: {k: {count, sum?}}}],
    /// truncated, next}`. Always against the store itself — committed rows, outside any
    /// enclosing transaction scope and its uncommitted writes, never the read cache.
    async fn run_store_query(
        &self,
        id: &str,
        read: &sutra_bpmn::model::StoreRead,
        query: &sutra_bpmn::StoreQuery,
        state: &ExecutionState<'_>,
    ) -> Result<FeelValue, Signal> {
        let masking = state.masking(self.clear_window(&state.deployment, &state.labels));
        // The bounds evaluate against the live variables. The borrow lives only in this block,
        // so it ends before the query awaits.
        let (lower, upper, after) = {
            let ctx = state.ctx.borrow();
            let vars = &ctx.variables;
            let bound = |expr: &str, what: &str| -> Result<String, Signal> {
                match (self.value_evaluator)(expr, vars).map_err(Signal::Fatal)? {
                    FeelValue::String(s) => Ok(s),
                    other => Err(fatal_diag(
                        codes::RUNTIME_DATASTORE_QUERY_INVALID,
                        format!(
                            "Data task '{id}' key query on store '{}': {what} expression '{expr}' \
                         evaluated to {} — a key bound must be a string.",
                            read.store,
                            sutra_feel::value::canonical_string_of(&other)
                        ),
                    )),
                }
            };
            let lower = bound(&read.key_expression, "the key")?;
            let upper = match &query.mode {
                sutra_bpmn::StoreQueryMode::Prefix => {
                    if lower.is_empty() {
                        return Err(fatal_diag(
                            codes::RUNTIME_DATASTORE_QUERY_INVALID,
                            format!(
                            "Data task '{id}' key query on store '{}': the prefix evaluated to \
                             the empty string, which would read the whole store.",
                            read.store
                        ),
                        ));
                    }
                    prefix_upper_bound(&lower)
                }
                sutra_bpmn::StoreQueryMode::Range { to_expression } => {
                    Some(bound(to_expression, "the @to")?)
                }
            };
            let after = match &query.after_expression {
                None => None,
                Some(expr) => match (self.value_evaluator)(expr, vars).map_err(Signal::Fatal)? {
                    FeelValue::Null => None,
                    FeelValue::String(s) => Some(s),
                    other => {
                        return Err(fatal_diag(
                            codes::RUNTIME_DATASTORE_QUERY_INVALID,
                            format!(
                                "Data task '{id}' key query on store '{}': @after expression \
                             '{expr}' evaluated to {} — it must be a key (string) or null.",
                                read.store,
                                sutra_feel::value::canonical_string_of(&other)
                            ),
                        ))
                    }
                },
            };
            (lower, upper, after)
        };
        let split = |p: &String| p.split('.').map(str::to_string).collect::<Vec<_>>();
        let spec = crate::datastore::StoreKeyQuery {
            lower,
            upper,
            after,
            row_limit: query.rows.then_some(query.limit),
            aggregates: query
                .aggregates
                .iter()
                .map(|a| crate::datastore::StoreQueryAggregateSpec {
                    sum_field: a.field.as_ref().map(split),
                    group_by: a.group_by.as_ref().map(split),
                })
                .collect(),
        };
        let store = self.resolve_store(&read.store, id, state)?;
        let result = store.query(&spec).await.map_err(|e| {
            store_op_failed(&masking, &read.store, &spec.lower, id, "key query", &e)
        })?;
        for (agg, value) in query.aggregates.iter().zip(&result.aggregates) {
            let bad: i64 = match value {
                crate::datastore::StoreAggregateValue::Total(cell) => cell.non_numeric,
                crate::datastore::StoreAggregateValue::Grouped(groups) => {
                    groups.values().map(|c| c.non_numeric).sum()
                }
            };
            if bad > 0 {
                return Err(fatal_diag(
                    codes::RUNTIME_DATASTORE_QUERY_NOT_NUMERIC,
                    format!(
                        "Data task '{id}' key query on store '{}' sums field '{}', which holds a \
                         value that is not a number in {bad} matching row(s). A sum adds JSON \
                         numbers and decimal strings; a missing field or null is skipped.",
                        read.store,
                        agg.field.as_deref().unwrap_or("")
                    ),
                ));
            }
        }
        Ok(query_result_value(&result))
    }

    fn resolve_store(
        &self,
        store_name: &str,
        node_id: &str,
        state: &ExecutionState<'_>,
    ) -> Result<Rc<dyn DataStore>, Signal> {
        let Some(registry) = self.data_stores.as_ref() else {
            return Err(fatal_diag(
                codes::RUNTIME_UNEXPECTED,
                format!(
                    "Data task '{node_id}' references data store '{store_name}' but no \
                     DataStoreRegistry is wired (TokenExecutor.Builder#withDataStores)."
                ),
            ));
        };
        registry(&state.deployment, store_name).ok_or_else(|| {
            fatal_diag(
                codes::RUNTIME_UNEXPECTED,
                format!(
                    "Data task '{node_id}' references data store '{store_name}' which is not \
                     declared in deployment {} (datastores.yaml).",
                    state.deployment.value()
                ),
            )
        })
    }

    /// The open transaction for `store_name` in the active scope, opened lazily on first use,
    /// with a savepoint for each transaction the scope is nested in beyond the outermost.
    async fn tx_for(
        &self,
        store_name: &str,
        node_id: &str,
        state: &mut ExecutionState<'_>,
    ) -> Result<Rc<dyn DataStoreTx>, Signal> {
        let masking = state.masking(self.clear_window(&state.deployment, &state.labels));
        // A store is looked up by deployment and name, and so is its transaction.
        let key = (state.deployment.clone(), store_name.to_string());
        let open = state
            .store_tx
            .as_ref()
            .is_some_and(|scope| scope.open.contains_key(&key));
        if !open {
            let store = self.resolve_store(store_name, node_id, state)?;
            let tx = store
                .begin()
                .await
                .map_err(|e| store_op_failed(&masking, store_name, "", node_id, "begin", &e))?
                .ok_or_else(|| {
                    fatal_diag(
                        codes::RUNTIME_UNEXPECTED,
                        format!(
                            "Data store '{store_name}' does not support transactions (data task \
                             '{node_id}' runs inside a <bpmn:transaction> scope)."
                        ),
                    )
                })?;
            state
                .store_tx
                .as_mut()
                .expect("caller checked store_tx presence")
                .open
                .insert(key.clone(), OpenStoreTx { tx, savepoints: 0 });
        }
        let scope = state
            .store_tx
            .as_mut()
            .expect("caller checked store_tx presence");
        let depth = scope.depth;
        let open = scope
            .open
            .get_mut(&key)
            .expect("the transaction was just found or opened");
        // Nothing has been done to the store since the levels it is missing began, so each
        // savepoint stands where it should.
        while open.savepoints + 1 < depth {
            let level = open.savepoints + 1;
            open.tx
                .savepoint(level)
                .await
                .map_err(|e| store_op_failed(&masking, store_name, "", node_id, "savepoint", &e))?;
            open.savepoints = level;
        }
        Ok(Rc::clone(&open.tx))
    }

    fn handle_exclusive(
        &self,
        id: &str,
        default_flow_id: Option<&str>,
        state: &mut ExecutionState<'_>,
    ) -> Result<(), Signal> {
        let process = state.process;
        let outgoing = process.outgoing(id);
        let mut chosen: Option<&SequenceFlow> = None;
        {
            let ctx = state.ctx.borrow();
            for flow in &outgoing {
                if default_flow_id == Some(flow.id.as_str()) {
                    continue;
                }
                let satisfied = match &flow.condition {
                    None => true,
                    Some(cond) => {
                        (self.condition_evaluator)(cond, &ctx.variables).map_err(Signal::Fatal)?
                    }
                };
                if satisfied {
                    chosen = Some(flow);
                    break;
                }
            }
        }
        if chosen.is_none() {
            if let Some(default_id) = default_flow_id {
                chosen = outgoing.iter().find(|f| f.id == default_id).copied();
            }
        }
        let Some(flow) = chosen else {
            return Err(fatal_diag(
                codes::RUNTIME_UNEXPECTED,
                format!("ExclusiveGateway {id} has no satisfied condition and no default flow"),
            ));
        };
        state.fire(flow);
        Ok(())
    }

    /// Returns true if the token was deferred (on_token_left already emitted).
    fn handle_inclusive(
        &self,
        id: &str,
        default_flow_id: Option<&str>,
        state: &mut ExecutionState<'_>,
        token_event: &TokenEvent,
    ) -> Result<bool, Signal> {
        let process = state.process;
        let incoming = process.incoming(id);
        if incoming.len() > 1 {
            // Joining side: the token is held. The join opens once, when no other token of this
            // scope can still reach it ([`Self::next_node`]).
            state.work.hold(id);
            self.notify_left(token_event, state);
            return Ok(true);
        }
        // Forking side: take every flow whose condition holds; default if none.
        let outgoing = process.outgoing(id);
        let vars = state.ctx.borrow().variables.clone();
        let mut taken = 0;
        for flow in &outgoing {
            if default_flow_id == Some(flow.id.as_str()) {
                continue;
            }
            let satisfied = match &flow.condition {
                None => true,
                Some(cond) => (self.condition_evaluator)(cond, &vars).map_err(Signal::Fatal)?,
            };
            if satisfied {
                state.fire(flow);
                taken += 1;
            }
        }
        if taken == 0 {
            if let Some(default_id) = default_flow_id {
                if let Some(flow) = outgoing.iter().find(|f| f.id == default_id) {
                    state.fire(flow);
                    taken += 1;
                }
            }
        }
        if taken == 0 {
            return Err(fatal_diag(
                codes::RUNTIME_UNEXPECTED,
                format!("InclusiveGateway {id} has no satisfied condition and no default flow"),
            ));
        }
        Ok(false)
    }

    fn handle_parallel(
        &self,
        id: &str,
        state: &mut ExecutionState<'_>,
        token_event: &TokenEvent,
    ) -> Result<bool, Signal> {
        let process = state.process;
        let incoming = process.incoming(id);
        if incoming.len() > 1 {
            // Counted for each incoming flow: a recurring boundary brings one token per
            // occurrence over the same flow, which must not stand in for another one.
            let over = state.work.over.clone().unwrap_or_default();
            let arrived = state.parallel_arrivals.entry(id.to_string()).or_default();
            *arrived.entry(over).or_insert(0) += 1;
            if !incoming.iter().all(|f| arrived.contains_key(&f.id)) {
                self.notify_left(token_event, state);
                return Ok(true);
            }
            // The join fired and takes one token from each flow, so a loop that brings tokens
            // back to it waits for a full set again.
            for flow in &incoming {
                if let Some(tokens) = arrived.get_mut(&flow.id) {
                    *tokens -= 1;
                    if *tokens == 0 {
                        arrived.remove(&flow.id);
                    }
                }
            }
            if arrived.is_empty() {
                state.parallel_arrivals.remove(id);
            }
        }
        for flow in process.outgoing(id) {
            state.fire(flow);
        }
        Ok(false)
    }

    fn handle_complex(
        &self,
        id: &str,
        default_flow_id: Option<&str>,
        activation_condition: Option<&str>,
        state: &mut ExecutionState<'_>,
        token_event: &TokenEvent,
    ) -> Result<bool, Signal> {
        let process = state.process;
        let incoming = process.incoming(id);
        if incoming.len() > 1 {
            // Converging N-of-M join; a late token after the firing is absorbed.
            if state.complex_fired.contains(id) {
                self.notify_left(token_event, state);
                return Ok(true);
            }
            let arrived = {
                let e = state.complex_arrivals.entry(id.to_string()).or_insert(0);
                *e += 1;
                *e
            };
            let expected = incoming.len();
            let fire = match activation_condition {
                None => arrived >= expected, // no condition ⇒ wait for all (AND-join)
                Some(cond) => {
                    let mut vars = state.ctx.borrow().variables.clone();
                    vars.insert("arrivedCount", FeelValue::from(arrived as i64));
                    vars.insert("expectedCount", FeelValue::from(expected as i64));
                    (self.condition_evaluator)(cond, &vars).map_err(Signal::Fatal)?
                }
            };
            if !fire {
                self.notify_left(token_event, state);
                return Ok(true);
            }
            state.complex_fired.insert(id.to_string());
            state.complex_arrivals.remove(id);
            for flow in process.outgoing(id) {
                state.fire(flow);
            }
            return Ok(false);
        }
        // Diverging fork — inclusive semantics.
        let outgoing = process.outgoing(id);
        let vars = state.ctx.borrow().variables.clone();
        let mut taken = 0;
        for flow in &outgoing {
            if default_flow_id == Some(flow.id.as_str()) {
                continue;
            }
            let satisfied = match &flow.condition {
                None => true,
                Some(cond) => (self.condition_evaluator)(cond, &vars).map_err(Signal::Fatal)?,
            };
            if satisfied {
                state.fire(flow);
                taken += 1;
            }
        }
        if taken == 0 {
            if let Some(default_id) = default_flow_id {
                if let Some(flow) = outgoing.iter().find(|f| f.id == default_id) {
                    state.fire(flow);
                    taken += 1;
                }
            }
        }
        if taken == 0 {
            return Err(fatal_diag(
                codes::RUNTIME_UNEXPECTED,
                format!(
                    "ComplexGateway {id} (diverging) has no satisfied condition and no \
                     default flow"
                ),
            ));
        }
        Ok(false)
    }

    // ---- call activity (q:dispatch + q:case) ------------------------------------------

    #[async_recursion(?Send)]
    async fn run_call_activity(
        &self,
        id: &str,
        called_element: &str,
        state: &mut ExecutionState<'_>,
    ) -> Result<(), Signal> {
        let bindings = state.process.bindings_for(id);
        let outcome = self.choose_called_element(id, called_element, bindings, state)?;
        let Some(selected) = outcome else {
            // onNoMatch=skip — audit the skip and let the parent token advance.
            let skip = DispatchEvent {
                deployment: state.deployment.clone(),
                labels: state.labels.clone(),
                instance_id: state.instance_id.clone(),
                node_id: id.to_string(),
                default_called_element: bindings
                    .dispatch
                    .as_ref()
                    .and_then(|d| d.default_called_element.clone()),
            };
            self.notify(|l| l.on_dispatch_skipped(&skip));
            return Ok(());
        };
        let (sub, sub_deployment) = self.resolve_sub_process(id, &selected, state)?;
        self.run_sub_process_inline(id, &sub, sub_deployment, state)
            .await
    }

    /// The dispatch decision — `Ok(None)` = skipped (onNoMatch=skip, no default).
    fn choose_called_element(
        &self,
        ca_id: &str,
        static_called_element: &str,
        bindings: &NodeBindings,
        state: &ExecutionState<'_>,
    ) -> Result<Option<String>, Signal> {
        let Some(dispatch) = bindings.dispatch.as_ref() else {
            return Ok(Some(static_called_element.to_string()));
        };
        let vars = state.ctx.borrow().variables.clone();
        for case in &dispatch.cases {
            let matched = (self.condition_evaluator)(&case.when, &vars).map_err(|e| {
                fatal_diag(
                    codes::DISPATCH_FEEL_EVAL_FAILED,
                    format!(
                        "Evaluating <q:case when=\"{}\"> on call activity {ca_id} failed: {}",
                        case.when,
                        e.message()
                    ),
                )
            })?;
            if matched {
                return Ok(Some(case.called_element.clone()));
            }
        }
        if let Some(default) = &dispatch.default_called_element {
            return Ok(Some(default.clone()));
        }
        if dispatch.on_no_match == OnNoMatch::Skip {
            return Ok(None);
        }
        Err(fatal_diag(
            codes::DISPATCH_NO_MATCH,
            format!(
                "Call activity {ca_id} in process {}: no <q:case> @when matched and no \
                 <q:dispatch default=...> was set (onNoMatch=error)",
                state.process.id
            ),
        ))
    }

    /// Resolve a call activity's selected `calledElement`, version-aware (VM-7b): a bare id
    /// with a known caller deployment resolves STRICTLY within that deployment.
    fn resolve_sub_process(
        &self,
        ca_id: &str,
        called_element: &str,
        state: &ExecutionState<'_>,
    ) -> Result<(Arc<ProcessDefinition>, DeploymentId), Signal> {
        if let Some(module_resolver) = self.module_resolver.as_ref() {
            if state.deployment.is_resolved() {
                if let Some(hit) = module_resolver(&state.deployment, called_element) {
                    return Ok((hit, state.deployment.clone()));
                }
                return Err(fatal_diag(
                    codes::DISPATCH_SUB_PROCESS_NOT_FOUND,
                    format!(
                        "Call activity {ca_id} calledElement '{called_element}' resolves to \
                         no process in the caller's deployment '{}'. A bare calledElement \
                         must name a sibling process in the caller's own deployment; to call \
                         across modules, import the target and qualify it with the module's \
                         namespace.",
                        state.deployment.value()
                    ),
                ));
            }
        }
        if let Some(process_resolver) = self.process_resolver.as_ref() {
            if let Some(resolved) = process_resolver(called_element).map_err(Signal::Fatal)? {
                return Ok((resolved, DeploymentId::unresolved()));
            }
        }
        Err(fatal_diag(
            codes::DISPATCH_SUB_PROCESS_NOT_FOUND,
            format!(
                "Call activity {ca_id} selected calledElement={called_element} but no \
                 process with that id is registered"
            ),
        ))
    }

    /// Run a called process inline against the same variable map as the caller. An error nothing
    /// in it catches is raised by the call activity `call_id`.
    #[async_recursion(?Send)]
    async fn run_sub_process_inline(
        &self,
        call_id: &str,
        sub: &ProcessDefinition,
        sub_deployment: DeploymentId,
        parent: &mut ExecutionState<'_>,
    ) -> Result<(), Signal> {
        let mut sub_state = parent.nested(sub, sub_deployment, Entered::Node(call_id));
        let result: Result<(), Signal> = async {
            sub_state
                .work
                .push_back(sub.start_event().map_err(fatal)?.id().to_string());
            self.drain_scope(call_id, &mut sub_state).await?;
            ensure_no_unanswered_wait("called process", &sub.id, &sub_state)
        }
        .await;
        self.rejoin(parent, &mut sub_state);
        // The caller does not know what the called process protects, so its failure's text is
        // masked before it crosses.
        result.map_err(|signal| match signal {
            Signal::Fatal(e) => {
                // Also in a redaction-off window: the caller's records never show what only
                // the called process protects.
                let (e, masked) = masked_error(e, sub, &parent.ctx.borrow().variables, None);
                parent.ctx.borrow_mut().failure_masked.extend(masked);
                Signal::Fatal(e)
            }
            other => other,
        })
    }

    /// Run an embedded sub-process inline, sharing the parent's variable scope. An
    /// unhandled inner error re-raises against the sub-process node in the parent scope.
    #[async_recursion(?Send)]
    async fn run_embedded_sub_process(
        &self,
        sp_id: &str,
        inner: &ProcessDefinition,
        parent: &mut ExecutionState<'_>,
    ) -> Result<(), Signal> {
        // The nested state's wait frontier is DISCARDED when this runner returns (only `visited`
        // flows back to the parent), so nothing there can park.
        let mut sub_state = parent.nested(inner, parent.deployment.clone(), Entered::Node(sp_id));
        let result: Result<(), Signal> = async {
            sub_state
                .work
                .push_back(inner.start_event().map_err(fatal)?.id().to_string());
            self.drain_scope(sp_id, &mut sub_state).await?;
            ensure_no_unanswered_wait("sub-process", sp_id, &sub_state)
        }
        .await;
        self.rejoin(parent, &mut sub_state);
        parent.visited.extend(sub_state.visited.drain());
        result
    }

    /// Run a `<bpmn:transaction>` inline inside ONE store transaction; returns `true`
    /// when the scope was cancelled (roll back → route the cancel boundary).
    #[async_recursion(?Send)]
    async fn run_transaction_sub_process(
        &self,
        tsp_id: &str,
        inner: &ProcessDefinition,
        parent: &mut ExecutionState<'_>,
    ) -> Result<bool, Signal> {
        let mut sub_state = parent.nested(inner, parent.deployment.clone(), Entered::Node(tsp_id));
        // One transaction inside another keeps the outer one's store transactions and marks its
        // own part of them with savepoints.
        match sub_state.store_tx.as_mut() {
            Some(scope) => scope.depth += 1,
            None => {
                sub_state.store_tx = Some(StoreTxScope {
                    open: HashMap::new(),
                    depth: 1,
                })
            }
        }
        let revs_on_entry = sub_state.store_revs.clone();
        let mut result: Result<bool, Signal> = async {
            sub_state
                .work
                .push_back(inner.start_event().map_err(fatal)?.id().to_string());
            let cancelled = match self.drain_scope(tsp_id, &mut sub_state).await {
                Ok(()) => false,
                Err(Signal::TxCancel) => {
                    sub_state.work.clear();
                    true
                }
                Err(other) => return Err(other),
            };
            if cancelled {
                // Compensate the completed inner activities BEFORE the rollback, so a
                // compensation handler still sees the transaction's pre-rollback data.
                self.fire_compensation(&mut sub_state, None)
                    .await
                    .map_err(|signal| match signal {
                        Signal::BpmnError { source, code } => leaving(tsp_id, source, code),
                        Signal::TxCancel => fatal_diag(
                            codes::RUNTIME_COMPENSATION_FAILED,
                            format!(
                                "<bpmn:transaction> '{tsp_id}' is being cancelled, and a                                  compensation handler reached a cancel end event"
                            ),
                        ),
                        // `up: 0` is a boundary inside the transaction that is being cancelled.
                        Signal::Escalation { up: 0, boundary } => fatal_diag(
                            codes::RUNTIME_COMPENSATION_FAILED,
                            format!(
                                "<bpmn:transaction> '{tsp_id}' is being cancelled, and a \
                                 compensation handler raised an escalation that boundary \
                                 '{boundary}' inside it would interrupt for"
                            ),
                        ),
                        Signal::Escalation { up, boundary } => Signal::Escalation {
                            up: up - 1,
                            boundary,
                        },
                        other => other,
                    })?;
            } else {
                // Before the commit, so a wait that would be passed also rolls the store back.
                ensure_no_unanswered_wait("transaction", tsp_id, &sub_state)?;
                if let Some(err) = commit_store_tx(&mut sub_state).await {
                    return Err(fatal_diag(
                        codes::RUNTIME_UNEXPECTED,
                        format!("<bpmn:transaction> '{tsp_id}' data-store {err}"),
                    ));
                }
            }
            Ok(cancelled)
        }
        .await;
        if !matches!(result, Ok(false)) {
            // Cancelled or failed: undo this transaction's writes, and forget what it read.
            if let Err(failure) = rollback_store_tx(&mut sub_state).await {
                result = Err(fatal_diag(
                    codes::RUNTIME_UNEXPECTED,
                    format!("<bpmn:transaction> '{tsp_id}' data-store {failure}"),
                ));
            }
            sub_state.store_revs = revs_on_entry;
        }
        self.rejoin(parent, &mut sub_state);
        parent.visited.extend(sub_state.visited.drain());
        result
    }

    /// Run an ad-hoc sub-process: a token at each of its [`ad_hoc_start_nodes`] in turn, which
    /// follows the flows drawn inside, stopping early when the FEEL completion condition holds
    /// after an activity.
    #[async_recursion(?Send)]
    async fn run_ad_hoc_sub_process(
        &self,
        ahsp_id: &str,
        inner: &ProcessDefinition,
        completion_condition: Option<&str>,
        parent: &mut ExecutionState<'_>,
    ) -> Result<(), Signal> {
        let mut sub_state = parent.nested(inner, parent.deployment.clone(), Entered::Node(ahsp_id));
        let result: Result<(), Signal> = async {
            let starts = ad_hoc_start_nodes(inner);
            'starts: for (at, start) in starts.iter().enumerate() {
                sub_state.work.push_back(start.clone());
                // The start nodes still to come can put a token on a join too.
                while let Some(node_id) = self.next_node(&mut sub_state, &starts[at + 1..]) {
                    let before = sub_state.completed_activities.len();
                    self.step_in_scope(ahsp_id, &node_id, &mut sub_state)
                        .await?;
                    ensure_no_unanswered_wait("ad-hoc sub-process", ahsp_id, &sub_state)?;
                    // A terminate end event, or an event sub-process that caught an error.
                    if sub_state.scope_over {
                        break 'starts;
                    }
                    let Some(expr) = completion_condition else {
                        continue;
                    };
                    // A caught error or escalation and a compensation record a boundary event,
                    // which completes no activity.
                    let completed_an_activity = sub_state.completed_activities.len() > before
                        && sub_state
                            .completed_activities
                            .last()
                            .is_some_and(|id| inner.node(id).is_ok_and(is_activity));
                    if !completed_an_activity {
                        continue;
                    }
                    let vars = sub_state.ctx.borrow().variables.clone();
                    let done = (self.condition_evaluator)(expr, &vars).map_err(|e| {
                        fatal_diag(
                            codes::RUNTIME_ADHOC_COMPLETION_FAILED,
                            format!(
                                "Ad-hoc sub-process completionCondition '{expr}' failed: {}",
                                e.message()
                            ),
                        )
                    })?;
                    if done {
                        // The condition stops the activities, not a notice already given.
                        sub_state.work.retain_escalated();
                        self.drain_scope(ahsp_id, &mut sub_state).await?;
                        ensure_no_unanswered_wait("ad-hoc sub-process", ahsp_id, &sub_state)?;
                        break 'starts;
                    }
                }
            }
            Ok(())
        }
        .await;
        self.rejoin(parent, &mut sub_state);
        parent.visited.extend(sub_state.visited.drain());
        result
    }

    /// Run one activity within the current step and emit what it emits. The caller records
    /// completion and moves the token. An activity that would have to wait fails closed.
    ///
    /// Every runner reaches it: a token, a loop iteration, an ad-hoc sub-process and a
    /// compensation handler. The kinds are listed here once.
    #[async_recursion(?Send)]
    async fn run_activity_inline(
        &self,
        activity: &Node,
        state: &mut ExecutionState<'_>,
    ) -> Result<(), Signal> {
        match activity {
            Node::ServiceTask {
                id,
                implementation,
                data_mapping,
                params,
                ..
            } => {
                // `false`: there is no token position to park here, so a `<q:retry>` fails
                // closed. The return can only be `false`.
                self.run_service_task(id, implementation, data_mapping, params, false, state)
                    .await?;
                self.emit_reply_if_bound(id, state)?;
                self.emit_send_if_bound(id, state, false)
            }
            Node::DataTask {
                id, data_mapping, ..
            } => {
                self.run_data_task(id, data_mapping, state).await?;
                self.emit_reply_if_bound(id, state)
            }
            Node::ScriptTask {
                id, script_file, ..
            } => self.run_script_task(id, script_file, state),
            Node::BusinessRuleTask {
                id, decision_file, ..
            } => self.run_business_rule_task(id, decision_file, state),
            Node::CallActivity {
                id, called_element, ..
            } => self.run_call_activity(id, called_element, state).await,
            Node::SendTask { id, .. } => self.emit_send_if_bound(id, state, true),
            Node::ManualTask { .. } => Ok(()),
            Node::SubProcess { id, inner, .. } => {
                self.run_embedded_sub_process(id, inner, state).await
            }
            Node::AdHocSubProcess {
                id,
                inner,
                completion_condition,
                ..
            } => {
                self.run_ad_hoc_sub_process(id, inner, completion_condition.as_deref(), state)
                    .await
            }
            Node::MultiInstance {
                id,
                inner,
                loop_cardinality,
                loop_data_input_ref,
                input_data_item,
                completion_condition,
                ..
            } => {
                self.run_multi_instance(
                    id,
                    inner,
                    loop_cardinality.as_deref(),
                    loop_data_input_ref.as_deref(),
                    input_data_item.as_deref(),
                    completion_condition.as_deref(),
                    state,
                )
                .await
            }
            Node::StandardLoop {
                id,
                inner,
                loop_condition,
                test_before,
                loop_maximum,
                ..
            } => {
                self.run_standard_loop(
                    id,
                    inner,
                    loop_condition.as_deref(),
                    *test_before,
                    *loop_maximum,
                    state,
                )
                .await
            }
            other => Err(fatal_diag(
                codes::RUNTIME_UNEXPECTED,
                format!(
                    "Node {} of type {} cannot run as an activity within one step",
                    other.id(),
                    node_type(other)
                ),
            )),
        }
    }

    /// Track H — run an error-triggered event sub-process inline; because it is
    /// interrupting, its end IS the enclosing scope's end.
    #[async_recursion(?Send)]
    async fn run_event_sub_process(
        &self,
        esp_id: &str,
        inner: &ProcessDefinition,
        parent: &mut ExecutionState<'_>,
    ) -> Result<(), Signal> {
        let mut sub_state = parent.nested(inner, parent.deployment.clone(), Entered::Node(esp_id));
        let result: Result<(), Signal> = async {
            sub_state
                .work
                .push_back(inner.start_event().map_err(fatal)?.id().to_string());
            self.drain_scope(esp_id, &mut sub_state).await?;
            ensure_no_unanswered_wait("event sub-process", esp_id, &sub_state)
        }
        .await;
        self.rejoin(parent, &mut sub_state);
        parent.visited.extend(sub_state.visited.drain());
        result?;
        if sub_state.reached_end {
            parent.reached_end = true;
            parent.end_outputs = sub_state.end_outputs.clone();
        }
        Ok(())
    }

    // ---- multi-instance / standard loop -------------------------------------------------

    #[allow(clippy::too_many_arguments)]
    #[async_recursion(?Send)]
    async fn run_multi_instance(
        &self,
        id: &str,
        inner: &Node,
        loop_cardinality: Option<&str>,
        loop_data_input_ref: Option<&str>,
        input_data_item: Option<&str>,
        completion_condition: Option<&str>,
        state: &mut ExecutionState<'_>,
    ) -> Result<(), Signal> {
        let cardinality = self.resolve_cardinality(id, loop_cardinality, state)?;
        let collection = self.resolve_collection(id, loop_data_input_ref, state)?;
        let iterations = collection.as_ref().map(|c| c.len()).unwrap_or(cardinality);
        let item_var = input_data_item.unwrap_or(sutra_bpmn::DEFAULT_LOOP_ITEM_VARIABLE);

        for i in 0..iterations {
            {
                let mut ctx = state.ctx.borrow_mut();
                if let Some(items) = &collection {
                    // A null element binds null; skipping it would leave the previous
                    // iteration's value.
                    ctx.variables.insert(item_var, items[i].clone());
                }
                ctx.variables
                    .insert(sutra_bpmn::LOOP_COUNTER_VARIABLE, FeelValue::from(i as i64));
            }
            self.run_activity_inline(inner, state).await?;
            if let Some(expr) = completion_condition {
                let vars = state.ctx.borrow().variables.clone();
                let done = (self.condition_evaluator)(expr, &vars).map_err(|e| {
                    fatal_diag(
                        codes::RUNTIME_MULTI_INSTANCE_COMPLETION_FAILED,
                        format!(
                            "Multi-instance {id} completionCondition '{expr}' failed: {}",
                            e.message()
                        ),
                    )
                })?;
                if done {
                    break;
                }
            }
        }
        Ok(())
    }

    fn resolve_cardinality(
        &self,
        id: &str,
        loop_cardinality: Option<&str>,
        state: &ExecutionState<'_>,
    ) -> Result<usize, Signal> {
        let Some(expr) = loop_cardinality else {
            return Ok(0);
        };
        if let Ok(n) = expr.trim().parse::<usize>() {
            return Ok(n);
        }
        // Treat as a variable reference holding a number.
        if let Some(FeelValue::Number(n)) = state.ctx.borrow().variables.get(expr.trim()) {
            use bigdecimal::ToPrimitive;
            if let Some(v) = n.to_i64() {
                return Ok(v.max(0) as usize);
            }
        }
        Err(fatal_diag(
            codes::RUNTIME_UNEXPECTED,
            format!("Multi-instance {id} loopCardinality '{expr}' is not an integer"),
        ))
    }

    /// The collection a multi-instance loop iterates.
    ///
    /// `<bpmn:loopDataInputRef>` is evaluated as a FEEL EXPRESSION, not looked up as a bare
    /// variable name. A bare name is itself a valid FEEL expression, so every existing loop is
    /// unaffected — but a PATH now works too (`payload.value`), and that is what lets a batch
    /// flow iterate the decoded payload directly instead of copying the whole collection into a
    /// second variable first. That copy was not free: process variables are persisted in the
    /// instance snapshot, so a copied batch was a second CLOB of the decoded one on every park.
    ///
    /// An expression that resolves to nothing FAILS CLOSED. It used to yield an empty collection,
    /// which meant a loop over a variable that had been dropped (or misspelled) iterated zero
    /// times, the instance completed normally, and the batch vanished with no error anywhere —
    /// silent data loss wearing the shape of success. An explicitly EMPTY list is still a
    /// legitimate zero-iteration loop; it is absence that is now refused.
    fn resolve_collection(
        &self,
        id: &str,
        loop_data_input_ref: Option<&str>,
        state: &ExecutionState<'_>,
    ) -> Result<Option<Vec<FeelValue>>, Signal> {
        let Some(expression) = loop_data_input_ref else {
            return Ok(None);
        };
        let vars = state.ctx.borrow().variables.clone();
        // A BARE name resolves by direct lookup, exactly as before — no FEEL evaluator required.
        // That keeps every existing loop working in an executor that never wired one (the
        // evaluator is optional; only data-store keys and assignments needed it until now), and
        // limits the new dependency to the case that actually needs it: a path.
        let value = match vars
            .get(expression)
            .filter(|_| is_bare_identifier(expression))
        {
            Some(value) => value.clone(),
            None => (self.value_evaluator)(expression, &vars).map_err(|e| {
                fatal_diag(
                    codes::RUNTIME_UNEXPECTED,
                    format!(
                        "Multi-instance {id} loopDataInputRef '{expression}' could not be \
                         evaluated: {}",
                        e.message()
                    ),
                )
            })?,
        };
        match value {
            FeelValue::List(items) => Ok(Some(items)),
            FeelValue::Null => Err(fatal_diag(
                codes::RUNTIME_UNEXPECTED,
                format!(
                    "Multi-instance {id} loopDataInputRef '{expression}' resolved to nothing. A \
                     loop over an absent collection would silently iterate zero times and report \
                     success, so it is refused: check the name, and that nothing dropped the \
                     value (a @transient variable does not survive a park)."
                ),
            )),
            _ => Err(fatal_diag(
                codes::RUNTIME_UNEXPECTED,
                format!("Multi-instance {id} loopDataInputRef '{expression}' is not a collection"),
            )),
        }
    }

    #[async_recursion(?Send)]
    async fn run_standard_loop(
        &self,
        id: &str,
        inner: &Node,
        loop_condition: Option<&str>,
        test_before: bool,
        loop_maximum: Option<i64>,
        state: &mut ExecutionState<'_>,
    ) -> Result<(), Signal> {
        let max = loop_maximum.unwrap_or(i64::MAX);
        let mut i: i64 = 0;
        if test_before {
            while i < max && self.loop_continues(id, loop_condition, state)? {
                state
                    .ctx
                    .borrow_mut()
                    .variables
                    .insert(sutra_bpmn::LOOP_COUNTER_VARIABLE, FeelValue::from(i));
                self.run_activity_inline(inner, state).await?;
                i += 1;
            }
        } else {
            loop {
                state
                    .ctx
                    .borrow_mut()
                    .variables
                    .insert(sutra_bpmn::LOOP_COUNTER_VARIABLE, FeelValue::from(i));
                self.run_activity_inline(inner, state).await?;
                i += 1;
                if !(i < max && self.loop_continues(id, loop_condition, state)?) {
                    break;
                }
            }
        }
        Ok(())
    }

    fn loop_continues(
        &self,
        id: &str,
        loop_condition: Option<&str>,
        state: &ExecutionState<'_>,
    ) -> Result<bool, Signal> {
        let Some(expr) = loop_condition else {
            return Ok(false);
        };
        let vars = state.ctx.borrow().variables.clone();
        (self.condition_evaluator)(expr, &vars).map_err(|e| {
            fatal_diag(
                codes::RUNTIME_UNEXPECTED,
                format!(
                    "StandardLoop {id} loopCondition '{expr}' failed: {}",
                    e.message()
                ),
            )
        })
    }

    // ---- error / escalation / compensation ---------------------------------------------

    /// Routes a BPMN-error signal to a matching boundary event in scope, then to an
    /// error-triggered event sub-process; unhandled → fail closed.
    #[async_recursion(?Send)]
    async fn route_error(
        &self,
        source: &str,
        code: &str,
        state: &mut ExecutionState<'_>,
    ) -> Result<(), Signal> {
        let process = state.process;
        if let Some(boundary_id) = find_error_boundary(process, source, code) {
            self.fire_error_boundary(boundary_id, state);
            return Ok(());
        }
        if let Some(esp_id) = find_error_event_sub_process(process, code) {
            // The waits end first, so that none of them holds an inclusive join on an
            // escalation path; the second call ends a wait such a path has reached.
            self.end_waits(state);
            self.finish_escalations(state).await?;
            state.work.clear();
            self.end_waits(state);
            state.scope_over = true;
            let Node::EventSubProcess { inner, .. } = process.node(&esp_id).map_err(fatal)? else {
                unreachable!("find_error_event_sub_process returns EventSubProcess ids");
            };
            return self.run_event_sub_process(&esp_id, inner, state).await;
        }
        state.work.clear();
        Err(fatal_diag(
            codes::RUNTIME_ERROR_UNCAUGHT,
            format!(
                "Activity {source} threw BPMN error {code} but no boundary event or event \
                 sub-process in scope caught it"
            ),
        ))
    }

    /// Report an error boundary, record it as fired and take its flows.
    fn fire_error_boundary(&self, boundary_id: String, state: &mut ExecutionState<'_>) {
        self.report_boundary_fired(&boundary_id, state);
        for flow in state.process.outgoing(&boundary_id) {
            state.fire(flow);
        }
        // Durable, because the host never completed: a later pass's reconstruction walk
        // reaches the boundary's route only through this record.
        state.completed_activities.push(boundary_id.clone());
        state.visited.insert(boundary_id);
    }

    /// Offer an escalation throw to one scope after another, from the inside out; the first one
    /// with a matching boundary takes it. `true` when an interrupting boundary of this scope
    /// caught it, so the throwing token ends.
    ///
    /// 1. The scope of the throw: boundaries attached to an activity without an inner scope (a
    ///    task). Such a boundary is this engine's handler for the scope it is drawn in.
    /// 2. The enclosing scope: boundaries attached to the activity the escalation leaves, else
    ///    that scope's boundaries as in 1.
    /// 3. The same, one scope further out.
    ///
    /// A boundary further out that does not interrupt fires when the scopes in between have
    /// ended; an interrupting one is returned as [`Signal::Escalation`], which ends them.
    fn route_escalation(
        &self,
        throw_id: &str,
        code: Option<&str>,
        state: &mut ExecutionState<'_>,
    ) -> Result<bool, Signal> {
        let code = code.unwrap_or("");
        let matching = |catches: &[EscalationCatch]| -> Vec<EscalationCatch> {
            catches
                .iter()
                .filter(|c| c.code.as_deref().is_none_or(|c| c == code))
                .cloned()
                .collect()
        };
        // A compensation handler shares its process with the scope that is compensated, so what
        // it throws is that scope's: the first level.
        if !state.handler {
            let local = matching(&escalation_catches_beside(state.process));
            if !local.is_empty() {
                for catch in &local {
                    self.fire_escalation_boundary(&catch.boundary, state);
                }
                return Ok(local.iter().any(|c| c.interrupting));
            }
        }
        let levels = Rc::clone(&state.escalation_levels);
        for (up, level) in levels.iter().enumerate() {
            let mut found = matching(&level.attached);
            if found.is_empty() {
                found = matching(&level.beside);
            }
            if found.is_empty() {
                continue;
            }
            let interrupting = found.iter().position(|c| c.interrupting);
            let taken = interrupting.map(|at| found.remove(at));
            state
                .raised
                .extend(found.into_iter().map(|c| (up, c.boundary)));
            return match taken {
                Some(catch) => Err(Signal::Escalation {
                    up: up + 1,
                    boundary: catch.boundary,
                }),
                None => Ok(false),
            };
        }
        tracing::info!(
            node = %throw_id,
            escalation = %code,
            "escalation not caught; the flow goes on"
        );
        Ok(false)
    }

    /// Report an escalation boundary, record it as fired and take its flows.
    fn fire_escalation_boundary(&self, boundary_id: &str, state: &mut ExecutionState<'_>) {
        self.report_boundary_fired(boundary_id, state);
        let interrupting = !matches!(
            state.process.node(boundary_id),
            Ok(Node::BoundaryEvent {
                interrupting: false,
                ..
            })
        );
        let running = state.work.escalated;
        state.work.escalated = running || !interrupting;
        for flow in state.process.outgoing(boundary_id) {
            state.fire(flow);
        }
        state.work.escalated = running;
        // Durable, like a fired error boundary: a later pass's reconstruction walk reaches the
        // boundary's route only through this record.
        state.completed_activities.push(boundary_id.to_string());
        state.visited.insert(boundary_id.to_string());
    }

    /// The intra-process goto of a link throw.
    fn jump_to_link_catch(
        &self,
        ite_id: &str,
        link_name: Option<&str>,
        state: &mut ExecutionState<'_>,
    ) -> Result<(), Signal> {
        let link_name = link_name.unwrap_or("");
        for n in state.process.nodes() {
            if let Node::LinkCatchEvent {
                id, link_name: ln, ..
            } = n
            {
                if ln == link_name {
                    state.work.push_back(id.clone());
                    return Ok(());
                }
            }
        }
        Err(fatal_diag(
            codes::RUNTIME_UNEXPECTED,
            format!(
                "Link throw {ite_id} on instance {} found no catch for link '{link_name}' at \
                 runtime (should have been caught at load)",
                state.instance_id
            ),
        ))
    }

    /// Route control out of a cancelled transaction's attached cancel boundary event.
    fn route_cancel_boundary(
        &self,
        node_id: &str,
        state: &mut ExecutionState<'_>,
    ) -> Result<(), Signal> {
        let process = state.process;
        for n in process.nodes() {
            if let Node::BoundaryEvent {
                id,
                kind: BoundaryKind::Cancel,
                attached_to_ref,
                ..
            } = n
            {
                if attached_to_ref == node_id {
                    let boundary_id = id.clone();
                    self.report_boundary_fired(&boundary_id, state);
                    for flow in process.outgoing(&boundary_id) {
                        state.fire(flow);
                    }
                    state.completed_activities.push(boundary_id.clone());
                    state.visited.insert(boundary_id);
                    return Ok(());
                }
            }
        }
        Err(fatal_diag(
            codes::RUNTIME_UNEXPECTED,
            format!(
                "Transaction '{node_id}' was cancelled but has no attached cancel boundary \
                 event to route to. Attach a <bpmn:boundaryEvent><bpmn:cancelEventDefinition/> \
                 to the transaction."
            ),
        ))
    }

    /// Run the compensation handlers of the scope's completed activities that have not been
    /// compensated yet, the latest first, optionally narrowed to one activity (the throw's
    /// `activityRef`). A handler that ran is recorded as its boundary among the completions.
    #[async_recursion(?Send)]
    async fn fire_compensation(
        &self,
        state: &mut ExecutionState<'_>,
        only_activity: Option<&str>,
    ) -> Result<(), Signal> {
        let process = state.process;
        let history: Vec<String> = state
            .prior_history
            .iter()
            .chain(&state.completed_activities)
            .cloned()
            .collect();
        for (activity_id, boundary) in open_compensations(process, &history, only_activity) {
            if process.outgoing(&boundary).is_empty() {
                // A new deploy refuses such a boundary; a stored package goes on.
                tracing::warn!(
                    process = %process.id,
                    instance = %state.instance_id,
                    activity = %activity_id,
                    boundary = %boundary,
                    "compensation boundary has no handler; nothing is compensated for the activity"
                );
                continue;
            }
            state.completed_activities.push(boundary.clone());
            self.run_compensation_chain(&boundary, state)
                .await
                .map_err(|signal| match signal {
                    Signal::Fatal(e) if e.code() != codes::DISPATCH_WAIT_UNSUPPORTED_CONTEXT => {
                        fatal_diag(
                            codes::RUNTIME_COMPENSATION_FAILED,
                            format!(
                                "Compensation for activity {activity_id} failed: {}",
                                e.message()
                            ),
                        )
                    }
                    other => other,
                })?;
        }
        Ok(())
    }

    /// Run the handler behind the compensation boundary `handler_id`: tokens like any other
    /// path, over the same process, in a scope of its own.
    #[async_recursion(?Send)]
    async fn run_compensation_chain(
        &self,
        handler_id: &str,
        state: &mut ExecutionState<'_>,
    ) -> Result<(), Signal> {
        let mut handler = state.nested(state.process, state.deployment.clone(), Entered::Handler);
        let result: Result<(), Signal> = async {
            self.enqueue_outgoing(handler_id, &mut handler);
            while let Some(node_id) = self.next_node(&mut handler, &[]) {
                let stepped = match self.run_node(&node_id, &mut handler).await {
                    // Only a boundary of the path catches here; any other error leaves as it
                    // is, so that the enclosing scope offers it to its own catchers.
                    Err(Signal::BpmnError { source, code })
                        if find_error_boundary(handler.process, &source, &code).is_some() =>
                    {
                        self.route_error(&source, &code, &mut handler).await
                    }
                    other => other,
                };
                self.catch_escalation(stepped, &mut handler)?;
                // A handler runs within one step and cannot be stored halfway.
                if !handler.waiting.is_empty() {
                    return Err(unanswered_wait(
                        "compensation handler",
                        Some(handler_id),
                        &handler.waiting,
                    ));
                }
            }
            Ok(())
        }
        .await;
        self.rejoin(state, &mut handler);
        state.visited.extend(handler.visited.drain());
        result
    }

    // ---- emissions (q:reply / q:send → EmissionSink) -------------------------------------

    fn emit_reply_if_bound(
        &self,
        node_id: &str,
        state: &mut ExecutionState<'_>,
    ) -> Result<(), Signal> {
        let Some(rb) = state.process.bindings_for(node_id).reply.clone() else {
            return Ok(());
        };
        let destination = self.resolve_destination(&rb, state);
        let Some(destination) = destination else {
            if rb.required {
                return Err(fatal_diag(
                    codes::OUTBOUND_REPLY_DEST_REQUIRED_NOT_SET,
                    format!(
                        "Reply on instance {} node {node_id} is required=true but no \
                         destination resolved (no <q:reply destination=...> and no inbound \
                         reply-to override)",
                        state.instance_id
                    ),
                ));
            }
            // A <q:reply> with no resolved destination is a purely SYNCHRONOUS reply: its
            // body rides the inbound connection — nothing to deliver out-of-band.
            return Ok(());
        };
        let auth_ref = self.build_auth_ref(&rb, node_id)?;
        self.enqueue_outbound(
            EmissionKind::Reply,
            &rb,
            &destination,
            auth_ref,
            "",
            node_id,
            state,
        )?;
        Ok(())
    }

    /// What a throwing event does, for an intermediate throw and an end event. `true`: an
    /// interrupting boundary took the throwing token.
    async fn run_throw(
        &self,
        id: &str,
        throw: &EndThrow,
        state: &mut ExecutionState<'_>,
        message_send_required: bool,
    ) -> Result<bool, Signal> {
        match throw.kind {
            ThrowKind::Compensate => {
                self.fire_compensation(state, throw.activity_ref.as_deref())
                    .await?;
            }
            ThrowKind::Message => {
                if !message_send_required && state.process.bindings_for(id).send.is_none() {
                    tracing::warn!(
                        node = %id,
                        "message end event has no <q:send>; nothing is sent"
                    );
                }
                self.emit_send_if_bound(id, state, message_send_required)?;
            }
            ThrowKind::Signal => self.emit_send_if_bound(id, state, false)?,
            ThrowKind::Escalation => {
                return self.route_escalation(id, throw.reference.as_deref(), state);
            }
            // Not a throw that runs here: a link jumps, and a bare throw passes through.
            ThrowKind::Link | ThrowKind::None => {}
        }
        Ok(false)
    }

    fn emit_send_if_bound(
        &self,
        node_id: &str,
        state: &mut ExecutionState<'_>,
        required: bool,
    ) -> Result<(), Signal> {
        let Some(sb) = state.process.bindings_for(node_id).send.clone() else {
            if required {
                // Defensive — the parser (validate_throw_targets) already fails closed.
                return Err(fatal_diag(
                    sutra_bpmn::codes::PARSE_THROW_SEND_REQUIRED,
                    format!(
                        "Message throw {node_id} on instance {} has no <q:send> to emit",
                        state.instance_id
                    ),
                ));
            }
            return Ok(());
        };
        if let Some(channel_name) = sb.channel.as_deref() {
            return self.emit_send_via_channel(&sb, channel_name, node_id, state);
        }
        // <q:send destination="…"> — a send is a reply with a required, always-declared
        // destination and no reply-to override.
        let adapter = send_as_reply(&sb, sb.destination.clone());
        let destination = sb.destination.clone().expect("parser enforced destination");
        let auth_ref = self.build_auth_ref(&adapter, node_id)?;
        self.enqueue_outbound(
            EmissionKind::Send,
            &adapter,
            &destination,
            auth_ref,
            "",
            node_id,
            state,
        )?;
        Ok(())
    }

    fn emit_send_via_channel(
        &self,
        sb: &SendBinding,
        channel_name: &str,
        node_id: &str,
        state: &mut ExecutionState<'_>,
    ) -> Result<(), Signal> {
        let resolved = self
            .outbound_channels
            .find(&state.deployment, channel_name)
            .cloned()
            .ok_or_else(|| {
                fatal_diag(
                    codes::CONFIG_CHANNEL_OUTBOUND_UNKNOWN,
                    format!(
                        "Node '{node_id}' on instance '{}' does a <q:send channel='{channel_name}'> \
                         but no channel named '{channel_name}' is registered with direction: \
                         outbound.",
                        state.instance_id
                    ),
                )
            })?;
        // Channel mode is the default; a non-native <q:send mode> overrides it.
        let mode = if sb.mode == ReplyMode::Native {
            resolved.mode
        } else {
            sb.mode
        };
        let mut adapter = send_as_reply(sb, Some(resolved.destination.clone()));
        adapter.mode = mode;
        // Auth lives on the channel (never inline on a <q:send channel>).
        self.enqueue_outbound(
            EmissionKind::Send,
            &adapter,
            &resolved.destination,
            resolved.auth_ref.clone(),
            &resolved.codec,
            node_id,
            state,
        )?;
        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    fn enqueue_outbound(
        &self,
        kind: EmissionKind,
        rb: &ReplyBinding,
        destination: &str,
        auth_ref: Option<AuthRef>,
        channel_codec: &str,
        node_id: &str,
        state: &mut ExecutionState<'_>,
    ) -> Result<(), Signal> {
        let body = extract_reply_body(state);
        let cloud_event = if rb.mode == ReplyMode::Native {
            None
        } else {
            Some(self.build_cloud_event(rb, state))
        };
        let headers = self.evaluate_outbound_headers(rb, node_id, state)?;
        let emission = Emission {
            kind,
            node_id: node_id.to_string(),
            instance_id: state.instance_id.clone(),
            mode: rb.mode,
            destination: destination.to_string(),
            content_type: rb.content_type.clone(),
            required: rb.required,
            body: body.into(),
            cloud_event,
            auth_ref,
            headers,
            outbox_key: new_uuid(),
            sealed: false,
        };
        let kind_label = match kind {
            EmissionKind::Reply => "reply",
            EmissionKind::Send => "send",
        };
        let mut emission = self.seal_and_record(
            emission,
            rb.codec.as_deref(),
            channel_codec,
            node_id,
            kind_label,
            state,
        );
        stamp_coverage_cycle(&mut emission, &state.cycle);
        if let Some(sink) = self.emissions.as_ref() {
            sink.emit(emission);
        }
        let reply_event = ReplyEvent {
            deployment: state.deployment.clone(),
            labels: state.labels.clone(),
            instance_id: state.instance_id.clone(),
            node_id: node_id.to_string(),
            mode: rb.mode,
            destination: destination.to_string(),
        };
        self.notify(|l| l.on_reply_emitted(&reply_event));
        Ok(())
    }

    /// Seal `emission` through the [`OutboundSealSeam`] (when one is wired) and bind the `sent`
    /// view of what it will put on the wire. A seal the seam refuses leaves the emission
    /// unsealed and binds nothing: the commit re-checks it and fails the step with its usual
    /// code, exactly as before the seam existed.
    fn seal_and_record(
        &self,
        mut emission: Emission,
        declared_codec: Option<&str>,
        channel_codec: &str,
        node_id: &str,
        kind_label: &str,
        state: &mut ExecutionState<'_>,
    ) -> Emission {
        if let Some(seam) = &self.outbound_seal_seam {
            let site = format!("Node '{node_id}' of process '{}'", state.process.id);
            let request = OutboundSealRequest {
                // Only a refusal's diagnostic reads it, and a refusal is reported by the commit.
                label: &emission.destination,
                declared_codec,
                channel_codec,
                body: &emission.body,
                content_type: emission.content_type.as_deref(),
                site: &site,
            };
            match seam.seal_outbound(&state.deployment, request) {
                Ok(sealed) => {
                    if let Some(bytes) = sealed {
                        emission.body = bytes.into();
                    }
                    emission.sealed = true;
                }
                Err(detail) => {
                    tracing::debug!(
                        node = node_id,
                        "outbound seal refused at the node; the commit reports it: {detail}"
                    );
                    return emission;
                }
            }
        }
        self.bind_sent_view(&emission, kind_label, state);
        emission
    }

    /// Bind [`SENT_VARIABLE`] — and its `.redacted` companion when the instance masks anything —
    /// for `emission`.
    fn bind_sent_view(&self, emission: &Emission, kind_label: &str, state: &ExecutionState<'_>) {
        let view = sent_view(emission, kind_label);
        let mut ctx = state.ctx.borrow_mut();
        let companion = format!("{SENT_VARIABLE}{}", sutra_bpmn::REDACTION_COMPANION_SUFFIX);
        // The audit capture's rule for variables, applied to what was sent: an instance that masks
        // anything (a redactor-controlled `<v>.redacted`, or any `@sensitive` declaration) masks
        // the body and headers of what it sent, since they are built from those same values.
        let masks = state.process.declared_variables.iter().any(|d| d.sensitive)
            || ctx.variables.iter().any(|(name, _)| {
                name.ends_with(sutra_bpmn::REDACTION_COMPANION_SUFFIX) && name != companion.as_str()
            });
        let list = format!("{SENT_VARIABLE}{}", sutra_bpmn::REDACTION_LIST_SUFFIX);
        if masks {
            ctx.variables.insert(companion, masked_sent_view(&view));
            ctx.variables
                .insert(list, redaction_list(&sent_spans(&view)));
        } else {
            ctx.variables.remove(&companion);
            ctx.variables.remove(&list);
        }
        ctx.variables.insert(SENT_VARIABLE.to_string(), view);
    }

    /// Evaluate each author-declared `<q:header value="<FEEL>">` against the
    /// sending process context (the same variables destinations/content resolve against). A header
    /// whose value resolves null is omitted (producers may legitimately not set it); a FEEL failure
    /// is fatal to the emission. The resolved `name → string` pairs ride the emission onto the wire
    /// as transport headers. Domain-neutral: the name is an opaque author string.
    fn evaluate_outbound_headers(
        &self,
        rb: &ReplyBinding,
        node_id: &str,
        state: &ExecutionState<'_>,
    ) -> Result<BTreeMap<String, String>, Signal> {
        let mut out = BTreeMap::new();
        if rb.headers.is_empty() {
            return Ok(out);
        }
        let vars = state.ctx.borrow().variables.clone();
        for header in &rb.headers {
            let value = (self.value_evaluator)(&header.value, &vars).map_err(|e| {
                fatal_diag(
                    codes::OUTBOUND_HEADER_FEEL_EVAL_FAILED,
                    format!(
                        "<q:header {}> value expression '{}' on node {node_id} threw at \
                         evaluation: {}",
                        header.name,
                        header.value,
                        e.message()
                    ),
                )
            })?;
            if value.is_null() {
                continue;
            }
            out.insert(
                header.name.clone(),
                sutra_feel::value::canonical_string_of(&value),
            );
        }
        Ok(out)
    }

    fn resolve_destination(&self, rb: &ReplyBinding, state: &ExecutionState<'_>) -> Option<String> {
        if let Some(d) = &rb.destination {
            return Some(d.clone());
        }
        // Inbound override capture — the dispatcher places the reply-to URI under "replyTo".
        match state.ctx.borrow().variables.get("replyTo") {
            Some(FeelValue::String(s)) if !s.trim().is_empty() => Some(s.clone()),
            _ => None,
        }
    }

    fn build_auth_ref(&self, rb: &ReplyBinding, node_id: &str) -> Result<Option<AuthRef>, Signal> {
        let Some(scheme) = rb.auth else {
            return Ok(None);
        };
        let Some(secret_ref) = rb.auth_secret_ref.clone() else {
            return Err(fatal_diag(
                codes::OUTBOUND_REPLY_AUTH_RESOLVER_NOT_FOUND,
                format!(
                    "Reply on node {node_id} declares auth={scheme:?} but no authSecretRef was set"
                ),
            ));
        };
        let uri_scheme = secret_ref.split_once(':').map(|(s, _)| s).unwrap_or("");
        if uri_scheme.trim().is_empty() {
            return Err(fatal_diag(
                codes::OUTBOUND_REPLY_AUTH_RESOLVER_NOT_FOUND,
                format!(
                    "Reply on node {node_id} authSecretRef '{secret_ref}' has no URI scheme — \
                     cannot dispatch to an AuthRefResolver"
                ),
            ));
        }
        let Some(resolvers) = self.auth_resolvers.as_ref() else {
            return Err(fatal_diag(
                codes::OUTBOUND_REPLY_AUTH_RESOLVER_NOT_FOUND,
                format!(
                    "Reply on node {node_id} declared auth={scheme:?} secretRef={secret_ref} \
                     but no AuthRefResolverRegistry is wired"
                ),
            ));
        };
        let auth_ref = AuthRef {
            scheme: auth_scheme_name(scheme).to_string(),
            secret_ref: secret_ref.clone(),
            header: rb.auth_header.clone(),
        };
        if resolvers(&auth_ref).is_none() {
            return Err(fatal_diag(
                codes::OUTBOUND_REPLY_AUTH_RESOLVER_NOT_FOUND,
                format!(
                    "Reply on node {node_id} declared auth={scheme:?} secretRef={secret_ref} \
                     but no AuthRefResolver claims URI scheme '{uri_scheme}'"
                ),
            ));
        }
        Ok(Some(auth_ref))
    }

    fn build_cloud_event(&self, rb: &ReplyBinding, state: &ExecutionState<'_>) -> CloudEventLite {
        CloudEventLite {
            id: state.instance_id.clone(),
            source: rb
                .ce_source
                .clone()
                .unwrap_or_else(|| format!("/sutra/instance/{}", state.instance_id)),
            spec_version: "1.0".to_string(),
            ce_type: rb
                .ce_type
                .clone()
                .unwrap_or_else(|| "io.sutra.reply.v1".to_string()),
            subject: rb.ce_subject.clone(),
            time: Some((self.now_supplier)()),
            data_content_type: rb
                .ce_data_content_type
                .clone()
                .or_else(|| rb.content_type.clone()),
        }
    }

    // ---- path coverage ---------------------------------------------------------------------

    /// At instance completion, mark every declared `<q:coverage>` path whose
    /// contiguous cursor reached its full length. The cursor is seeded from the prior snapshot on
    /// resume and advanced as flows fire, so a route spanning multiple wait states is marked even
    /// when the final replay diverges from the historically-taken route (the per-pass `flow_trace`
    /// alone would miss it). Best-effort throughout: a missing/failing store skips the metric,
    /// never crashing the instance.
    ///
    /// ONE surface per completed path — the typed metric store (`coverage_metric_store`). The
    /// dual write to the module KV `coverage` store was retired (RULED 2026-08-04):
    /// one number, one place. Pre-existing KV rows are
    /// deliberately left where they are, so a rollback to a prior engine build still finds them.
    ///
    /// The path id discriminates the two marking kinds (`split_injected_sub_path`):
    /// - **intra-process** path (author mnemonic) → flip its seeded metric flag `covered=true`.
    ///   The flip's "newly covered" answer is the durable first-covers-wins signal
    ///   `on_path_covered` (the `sutra.coverage.path_covered` counter + the
    ///   `sutra.coverage.percent` gauge) fires on — exactly what the KV `get`-before-`put` used
    ///   to provide.
    /// - **cross-process** desugar-injected sub-path (`…:<route>#<process>`) → write a
    ///   reconstruction fragment (with this pass's `instance_id` + correlation dims). We do NOT
    ///   flip the ROUTE flag here — `sutra coverage check` runs the union-find over the
    ///   fragments and flips the route once its cascade is complete — and therefore do NOT fire
    ///   `on_path_covered`: a segment completion is evidence, not coverage, and notifying per
    ///   completion would turn a coverage counter into a throughput counter.
    async fn mark_coverage(
        &self,
        process: &ProcessDefinition,
        state: &ExecutionState<'_>,
        instance_event: &InstanceEvent,
    ) {
        if process.coverage_paths.is_empty() {
            return;
        }
        // Nothing to do without the metric store (a host wired without one — such a deployment
        // has no coverage at all; `run_coverage_op` says so out loud).
        let Some(metric) = self.coverage_metric_store.as_ref() else {
            return;
        };
        let deployment_id = state.deployment.value();
        for path in &process.coverage_paths {
            let progress = state.path_progress.get(&path.id).copied().unwrap_or(0);
            if progress != path.flows.len() {
                continue;
            }
            match crate::coverage::split_injected_sub_path(&path.id) {
                Some((route_urn, segment_process)) => {
                    // Cross-process injected segment completed → reconstruction fragment. The
                    // ROUTE flag is left for `sutra coverage check`'s union-find.
                    let fragment = CoverageFragment {
                        route_urn,
                        segment_process,
                        instance_id: state.instance_id.clone(),
                        business_key: state.correlation.business_key.clone(),
                        trace_id: state.correlation.trace_id.clone(),
                    };
                    // Best-effort: coverage is a metric side-effect, never a reason to fail the
                    // instance (the report op is where a broken store surfaces loudly).
                    let _ = metric
                        .write_fragment_in(deployment_id, &state.cycle, &fragment)
                        .await;
                }
                None => {
                    // Intra-process path → flip its seeded metric flag, notifying only on a
                    // genuinely new cover.
                    if let Ok(true) = metric
                        .mark_path_covered_in(deployment_id, &state.cycle, &path.id)
                        .await
                    {
                        self.notify(|l| l.on_path_covered(instance_event, &path.id));
                    }
                }
            }
        }
    }

    /// The cycle a starting instance counts for: the one the delivery names, when the deployment
    /// declares it, else the active one. One read at each start in a deployment that keeps
    /// coverage, none elsewhere.
    async fn cycle_at_start(
        &self,
        deployment: &DeploymentId,
        named: Option<&str>,
    ) -> CoverageCycle {
        let Some(store) = self.coverage_metric_store.as_ref() else {
            return CoverageCycle::Unknown;
        };
        let deployment_id = deployment.value();
        if !store.keeps_coverage(deployment_id) {
            return CoverageCycle::Unknown;
        }
        let read = async {
            if let Some(label) = named {
                if store.cycle_is_declared(deployment_id, label).await? {
                    return Ok(CoverageCycle::Label(label.to_string()));
                }
            }
            Ok::<_, crate::datastore::StoreError>(
                store
                    .active_cycle(deployment_id)
                    .await?
                    .map_or(CoverageCycle::None, CoverageCycle::Label),
            )
        };
        read.await.unwrap_or_else(|error| {
            tracing::warn!(
                deployment.id = %deployment_id,
                error = %error,
                "the compliance cycle cannot be read; this instance's marks go to the cycle \
                 that is active when it ends"
            );
            CoverageCycle::Unknown
        })
    }

    /// The reserved coverage admin ops: `coverage:report:<process>` / `coverage:reset:<process>`.
    async fn run_coverage_op(
        &self,
        node_id: &str,
        implementation: &str,
        state: &mut ExecutionState<'_>,
    ) -> Result<(), ExecError> {
        let mut parts = implementation.splitn(3, ':');
        let _prefix = parts.next();
        let op = parts.next().unwrap_or("").trim().to_string();
        let target_process_id = parts.next().unwrap_or("").trim().to_string();
        if target_process_id.is_empty() {
            return Err(ExecError::diag(
                sutra_bpmn::codes::RESOLVE_TASK_UNKNOWN,
                format!(
                    "coverage op '{implementation}' on '{node_id}' needs a target process: \
                     implementation=\"coverage:report:<process>\" or \
                     \"coverage:reset:<process>\"."
                ),
            ));
        }
        let target = self.resolve_coverage_target(&target_process_id, node_id, state)?;
        // No coverage store ⇒ no coverage, said out loud. Coverage marks are persisted in the
        // deployment's OWN declared `coverage` data store (—
        // the author picks the database via that store's data source, the engine owns the schema),
        // so a host wired without one recorded nothing. Failing the op is deliberate: a report of
        // 0% here would be indistinguishable from a real measurement of nothing covered.
        let Some(store) = self.coverage_metric_store.as_ref() else {
            return Err(ExecError::diag(
                codes::CONFIG_COVERAGE_STORE_MISSING,
                format!(
                    "coverage op on '{node_id}' has no coverage metric store: deployment {} is \
                     running with no coverage store wired. Coverage marks are persisted in the \
                     'coverage' data store the deployment declares in datastores.yaml — the \
                     engine owns that schema and applies it on first use, so no coverage SQL is \
                     yours to write — and nothing was recorded, so no percentage can be reported.",
                    state.deployment.value()
                ),
            ));
        };
        let deployment_id = state.deployment.value().to_string();
        // Every declared path of the target, mapped onto the metric-flag key space (an injected
        // `…#<process>` sub-path collapses to its ROUTE urn — the flag that actually exists).
        let urns: Vec<String> = target
            .coverage_paths
            .iter()
            .map(|p| crate::coverage::metric_flag_urn(&p.id))
            .collect();
        match op.as_str() {
            "report" => {
                let report = coverage_report(&target, &deployment_id, store.as_ref(), &urns)
                    .await
                    .map_err(|e| coverage_store_failure(node_id, "report", &deployment_id, &e))?;
                state
                    .ctx
                    .borrow_mut()
                    .variables
                    .insert("coverageReport", report);
                Ok(())
            }
            "reset" => {
                // ONE statement: clear exactly this process's declared flags and return how many
                // were actually flipped (the frozen `cleared` count). The old loop issued a
                // `get` + `delete` per declared path. `cleared` counts metric FLAGS, so several
                // injected sub-paths of one cross-process route (which share a route flag) count
                // once — `total` stays the declared-path count either way.
                let cleared = store
                    .clear_paths(&deployment_id, &urns)
                    .await
                    .map_err(|e| coverage_store_failure(node_id, "reset", &deployment_id, &e))?;
                let mut result = BTreeMap::new();
                result.insert("process".to_string(), FeelValue::String(target.id.clone()));
                result.insert("cleared".to_string(), FeelValue::from(cleared as i64));
                result.insert(
                    "total".to_string(),
                    FeelValue::from(target.coverage_paths.len() as i64),
                );
                state
                    .ctx
                    .borrow_mut()
                    .variables
                    .insert("coverageReset", FeelValue::Map(result));
                Ok(())
            }
            other => Err(ExecError::diag(
                sutra_bpmn::codes::RESOLVE_TASK_UNKNOWN,
                format!(
                    "unknown coverage op '{other}' on '{node_id}' (expected 'report' or 'reset')."
                ),
            )),
        }
    }

    /// Resolve a coverage op's target — the caller's own deployment first (VM-7b), else the
    /// bare-id search.
    fn resolve_coverage_target(
        &self,
        process_id: &str,
        node_id: &str,
        state: &ExecutionState<'_>,
    ) -> Result<Arc<ProcessDefinition>, ExecError> {
        if state.deployment.is_resolved() {
            if let Some(resolver) = self.module_resolver.as_ref() {
                if let Some(hit) = resolver(&state.deployment, process_id) {
                    return Ok(hit);
                }
            }
        }
        if let Some(resolver) = self.process_resolver.as_ref() {
            if let Some(hit) = resolver(process_id)? {
                return Ok(hit);
            }
        }
        Err(ExecError::diag(
            sutra_bpmn::codes::RESOLVE_MODULE_NOT_FOUND,
            format!(
                "coverage op on '{node_id}' targets process '{process_id}', which is not \
                 deployed in the caller's module."
            ),
        ))
    }

    // ---- plumbing --------------------------------------------------------------------------

    fn enqueue_outgoing(&self, node_id: &str, state: &mut ExecutionState<'_>) {
        for flow in state.process.outgoing(node_id) {
            state.fire(flow);
        }
    }

    /// Broadcast a callback to listeners; panics are swallowed per the SPI contract
    /// (listener side-effects must never break execution).
    fn notify(&self, callback: impl Fn(&dyn ExecutionListener)) {
        for listener in &self.listeners {
            let _ = catch_unwind(AssertUnwindSafe(|| callback(listener.as_ref())));
        }
    }

    /// Reports a token leaving. When the plan says `Explicit` and the event is audited, evaluates
    /// the point now, over the variables as the node left them, and sends a copy of the event
    /// that carries it. A reconstruction walk reports nothing, so a resume repeats no point.
    fn notify_left(&self, event: &TokenEvent, state: &ExecutionState<'_>) {
        if state.ghost {
            return;
        }
        match self.point_of(event, state) {
            Some(point) => {
                let mut carried = event.clone();
                carried.point = Some(Box::new(point));
                carried.trace_id = state.correlation.trace_id.clone();
                self.notify(|l| l.on_token_left(&carried));
            }
            None => self.notify(|l| l.on_token_left(event)),
        }
    }

    /// The record of the named audit point the node being left declares; `None` when the event
    /// is not audited or the plan records no point there.
    fn point_of(&self, event: &TokenEvent, state: &ExecutionState<'_>) -> Option<AuditPointRecord> {
        event.audit_sink.as_ref()?;
        let Some(sutra_bpmn::ElementAuditDisposition::Explicit { .. }) =
            state.process.audit_plan().disposition(&event.node_id)
        else {
            return None;
        };
        let bindings = state.process.bindings_for(&event.node_id);
        let binding = bindings.audit.as_ref()?.point.as_ref()?;
        let evaluate = |expr: &str, vars: &Variables| (self.value_evaluator)(expr, vars).ok();
        Some(audit_point_record(
            state.process,
            binding,
            &state.ctx.borrow().variables,
            &evaluate,
            self.message_text,
            // The record is clear exactly when the rest of the event is, so that a record
            // written in clear is always marked as such.
            event.clear.is_some(),
        ))
    }

    /// The audit destination of a process's instance events: `Some` when the process declares
    /// `<q:audit>` with a capture other than `none` — the resolved store name, or `""` when the
    /// deployment resolved none (the spool writer counts those as undeliverable and never
    /// re-routes them). `None` = the process is not audited: no `<q:audit>`, no events.
    fn effective_audit_sink(&self, process: &ProcessDefinition) -> Option<String> {
        process
            .audit
            .as_ref()
            .filter(|a| a.capture != sutra_bpmn::qbindings::AuditCapture::None)
            .map(|a| a.sink.clone().unwrap_or_default())
    }

    /// The correlation keys an audit event carries (see [`crate::audit_correlation`]). Empty
    /// when the event is not audited, so an unaudited process pays nothing.
    fn audit_correlation_of(
        &self,
        process: &ProcessDefinition,
        audited: bool,
        variables: &Variables,
    ) -> (BTreeMap<String, String>, Vec<MaskedItem>) {
        if !audited {
            return (BTreeMap::new(), Vec::new());
        }
        let evaluate = |expr: &str, vars: &Variables| (self.value_evaluator)(expr, vars).ok();
        crate::audit_correlation::correlation_snapshot_listed(process, variables, &evaluate)
    }

    /// The window's end when redaction is off for this deployment now.
    fn clear_window(
        &self,
        deployment: &DeploymentId,
        labels: &BTreeMap<String, String>,
    ) -> Option<String> {
        self.redaction_window
            .as_ref()
            .and_then(|window| window(deployment, labels))
    }

    /// The unmasked values of an audited event while redaction is off; `None` otherwise.
    fn clear_audit(
        &self,
        process: &ProcessDefinition,
        audited: bool,
        variables: &Variables,
        deployment: &DeploymentId,
        labels: &BTreeMap<String, String>,
    ) -> Option<Box<ClearAudit>> {
        if !audited {
            return None;
        }
        self.clear_window(deployment, labels)?;
        let evaluate = |expr: &str, vars: &Variables| (self.value_evaluator)(expr, vars).ok();
        Some(Box::new(ClearAudit {
            correlation: crate::audit_correlation::correlation_snapshot_clear(
                process, variables, &evaluate,
            ),
            ..Default::default()
        }))
    }

    /// Mark a pass's span while redaction is off for its deployment, so that the traces of a
    /// window can be found. A span holds no value.
    fn mark_span(
        &self,
        span: &tracing::Span,
        deployment: &DeploymentId,
        labels: &BTreeMap<String, String>,
    ) {
        if let Some(until) = self.clear_window(deployment, labels) {
            span.record(SPAN_REDACTION_OFF, until.as_str());
        }
    }

    /// `base` with its correlation keys refreshed from the pass's current variables — for the
    /// instance events a pass sends at its end (suspended / completed / failed), so they carry
    /// the keys known at that point rather than at the pass's start.
    fn instance_event_now(
        &self,
        base: &InstanceEvent,
        state: &ExecutionState<'_>,
    ) -> InstanceEvent {
        let mut event = base.clone();
        let (correlation, masked) = self.audit_correlation_of(
            state.process,
            event.audit_sink.is_some(),
            &state.ctx.borrow().variables,
        );
        event.correlation = correlation;
        event.masked = bounded_masked_list(masked);
        event.clear = self.clear_audit(
            state.process,
            event.audit_sink.is_some(),
            &state.ctx.borrow().variables,
            &event.deployment,
            &event.labels,
        );
        event
    }

    /// The event of a pass that failed: the keys as they stand, and what the failure's text and
    /// they mask.
    fn failed_event(
        &self,
        base: &InstanceEvent,
        state: &ExecutionState<'_>,
        of_the_text: Vec<MaskedItem>,
        diagnostic: &SutraError,
    ) -> InstanceEvent {
        let mut event = self.instance_event_now(base, state);
        if let Some(clear) = &mut event.clear {
            clear.failure = diagnostic.clear.as_deref().cloned();
        }
        let mut masked = std::mem::take(&mut event.masked);
        // A called process's failure was masked where it crossed to its caller.
        let crossed = std::mem::take(&mut state.ctx.borrow_mut().failure_masked);
        for item in of_the_text.into_iter().chain(crossed) {
            if !masked.contains(&item) {
                masked.push(item);
            }
        }
        event.masked = bounded_masked_list(masked);
        event
    }

    /// A node's audit routing, read from the process's [`sutra_bpmn::AuditPlan`]. `None` sinks
    /// mean the node emits no audit event at that edge: the process is not audited, the node opts
    /// out (`<q:audit capture="none">`), or its plan does not record that edge (`events="points"`
    /// records `NODE_ENTERED` only at a wait node, and nothing at a node that is not a point).
    /// `payload` is the redacted variable snapshot when the PROCESS captures at payload or media
    /// level; it rides `NODE_ENTERED`.
    fn resolve_token_audit(&self, node_id: &str, state: &ExecutionState<'_>) -> TokenAudit {
        use sutra_bpmn::qbindings::{AuditCapture, AuditEventScope};
        use sutra_bpmn::ElementAuditDisposition;
        let Some(sink) = self.effective_audit_sink(state.process) else {
            return TokenAudit::default();
        };
        let entered = match state.process.audit_plan().disposition(node_id) {
            Some(
                ElementAuditDisposition::Desugared { entered, .. }
                | ElementAuditDisposition::Explicit { entered, .. },
            ) => *entered,
            // A node the plan does not list (none is expected) follows the scope alone.
            None if state.process.audit.as_ref().map(|a| a.events)
                == Some(AuditEventScope::All) =>
            {
                true
            }
            _ => return TokenAudit::default(),
        };
        let entered_sink = entered.then(|| sink.clone());
        let mut payload_masked = Vec::new();
        let mut clear_payload = None;
        let payload = if entered {
            match state.process.audit.as_ref().map(|a| a.capture) {
                Some(AuditCapture::Payload) => {
                    let (payload, masked) = redacted_variable_snapshot(state);
                    payload_masked = masked;
                    if self
                        .clear_window(&state.deployment, &state.labels)
                        .is_some()
                    {
                        clear_payload = Some(clear_variable_snapshot(state));
                    }
                    Some(payload)
                }
                Some(AuditCapture::Media) => media_reference_snapshot(state),
                _ => None,
            }
        } else {
            None
        };
        TokenAudit {
            entered: entered_sink,
            left: Some(sink),
            payload,
            payload_masked,
            clear_payload,
        }
    }
}

/// Where one node's audit events go ([`TokenExecutor::resolve_token_audit`]).
#[derive(Default)]
struct TokenAudit {
    /// The sink of its `NODE_ENTERED`, or `None` when it records none.
    entered: Option<String>,
    /// The sink of its `NODE_LEFT`, or `None` when it records none.
    left: Option<String>,
    /// The payload snapshot `NODE_ENTERED` carries.
    payload: Option<String>,
    /// What that snapshot masks.
    payload_masked: Vec<MaskedItem>,
    /// The same snapshot with nothing masked, while redaction is off.
    clear_payload: Option<String>,
}

impl Builder {
    /// Wire the codec seam `<q:decode>` runs through. Without one a decode step fails with
    /// `SUTRA.RUNTIME.DECODE.FAILED`.
    pub fn with_message_decode_seam(mut self, seam: Rc<dyn MessageDecodeSeam>) -> Builder {
        self.executor.message_decode_seam = Some(seam);
        self
    }

    /// Wire the codec seam outbound emissions are sealed through, at the emitting node. Without
    /// one the commit seals them, and `sent` shows the body before sealing.
    pub fn with_outbound_seal_seam(mut self, seam: Rc<dyn OutboundSealSeam>) -> Builder {
        self.executor.outbound_seal_seam = Some(seam);
        self
    }

    pub fn with_condition_evaluator(
        mut self,
        evaluator: impl Fn(&str, &Variables) -> Result<bool, ExecError> + 'static,
    ) -> Builder {
        self.executor.condition_evaluator = Box::new(evaluator);
        self
    }

    pub fn with_value_evaluator(
        mut self,
        evaluator: impl Fn(&str, &Variables) -> Result<FeelValue, ExecError> + 'static,
    ) -> Builder {
        self.executor.value_evaluator = Box::new(evaluator);
        self
    }

    /// Wire BOTH evaluators to the sutra-feel engine (the production wiring).
    pub fn with_feel(self) -> Builder {
        self.with_condition_evaluator(feel_condition_evaluator())
            .with_value_evaluator(feel_value_evaluator())
    }

    pub fn with_data_stores(
        mut self,
        registry: impl Fn(&DeploymentId, &str) -> Option<Rc<dyn DataStore>> + 'static,
    ) -> Builder {
        self.executor.data_stores = Some(Box::new(registry));
        self
    }

    /// Wire the typed coverage-metric store — the single coverage surface: `mark_coverage` flips
    /// intra-process metric flags and writes cross-process reconstruction fragments through it,
    /// and the reserved `coverage:report` / `coverage:reset` ops read and clear the same flags.
    /// Unwired — the deployment declared no `coverage` data store, or its connection could not
    /// be opened — it records no coverage and those ops fail with
    /// `SUTRA.CONFIG.COVERAGE.STORE_MISSING` naming that cause.
    pub fn with_coverage_metric_store(mut self, store: Rc<dyn CoverageMetricStore>) -> Builder {
        self.executor.coverage_metric_store = Some(store);
        self
    }

    pub fn with_listener(mut self, listener: Rc<dyn ExecutionListener>) -> Builder {
        self.executor.listeners.push(listener);
        self
    }

    pub fn with_process_resolver(
        mut self,
        resolver: impl Fn(&str) -> Result<Option<Arc<ProcessDefinition>>, ExecError> + 'static,
    ) -> Builder {
        self.executor.process_resolver = Some(Box::new(resolver));
        self
    }

    pub fn with_module_resolver(
        mut self,
        resolver: impl Fn(&DeploymentId, &str) -> Option<Arc<ProcessDefinition>> + 'static,
    ) -> Builder {
        self.executor.module_resolver = Some(Box::new(resolver));
        self
    }

    /// Wire the per-deployment configuration a timer expression reads as `config.<key>` (the
    /// resolved `properties:` of the deployment's `package.yaml`).
    pub fn with_deployment_config(
        mut self,
        resolver: impl Fn(&DeploymentId) -> Option<Arc<BTreeMap<String, String>>> + 'static,
    ) -> Builder {
        self.executor.deployment_config = Some(Box::new(resolver));
        self
    }

    pub fn with_emission_sink(mut self, sink: Rc<dyn EmissionSink>) -> Builder {
        self.executor.emissions = Some(sink);
        self
    }

    pub fn with_auth_ref_resolver(
        mut self,
        resolver: impl Fn(&AuthRef) -> Option<crate::registry::ResolvedSecret> + 'static,
    ) -> Builder {
        self.executor.auth_resolvers = Some(Box::new(resolver));
        self
    }

    /// Each artifact registry is taken as anything convertible into its `Arc` — a plain owned
    /// registry (tests) or the activation-built one every lane shares (the engine assembly).
    pub fn with_templates(
        mut self,
        engines: TemplateEngineRegistry,
        templates: impl Into<Arc<TemplateRegistry>>,
    ) -> Builder {
        self.executor.template_engines = engines;
        self.executor.templates = templates.into();
        self
    }

    pub fn with_scripts(mut self, scripts: impl Into<Arc<ScriptRegistry>>) -> Builder {
        self.executor.scripts = scripts.into();
        self
    }

    pub fn with_decisions(
        mut self,
        engines: DecisionEngineRegistry,
        decisions: impl Into<Arc<DecisionRegistry>>,
    ) -> Builder {
        self.executor.decision_engines = engines;
        self.executor.decisions = decisions.into();
        self
    }

    pub fn with_outbound_channels(
        mut self,
        registry: impl Into<Arc<crate::registry::OutboundChannelRegistry>>,
    ) -> Builder {
        self.executor.outbound_channels = registry.into();
        self
    }

    /// Inject the `uuid` render-context supplier (deterministic tests).
    pub fn with_uuid_supplier(mut self, supplier: impl Fn() -> String + 'static) -> Builder {
        self.executor.uuid_supplier = Box::new(supplier);
        self
    }

    /// Inject the `now` render-context supplier (deterministic tests — never wall-clock in
    /// the template engine itself).
    pub fn with_now_supplier(mut self, supplier: impl Fn() -> String + 'static) -> Builder {
        self.executor.now_supplier = Box::new(supplier);
        self
    }

    /// Wire the redaction-off window. Without one redaction is always on.
    #[must_use]
    pub fn with_redaction_window(mut self, window: Rc<RedactionWindowSeam>) -> Builder {
        self.executor.redaction_window = Some(window);
        self
    }

    /// Say whether a named audit point keeps message text. Without this it keeps none.
    #[must_use]
    pub fn with_message_text(mut self, policy: MessageTextPolicy) -> Builder {
        self.executor.message_text = policy;
        self
    }

    pub fn build(self) -> TokenExecutor {
        self.executor
    }
}

// ---- per-execution state -----------------------------------------------------------------

struct InnerCtx {
    deployment: DeploymentId,
    labels: BTreeMap<String, String>,
    instance_id: String,
    module_id: String,
    module_version: String,
    simulation: bool,
    variables: Variables,
    /// What was masked in the text of a failure on its way out of a called process.
    failure_masked: Vec<MaskedItem>,
}

struct ExecutionState<'p> {
    process: &'p ProcessDefinition,
    deployment: DeploymentId,
    labels: BTreeMap<String, String>,
    instance_id: String,
    ctx: Rc<RefCell<InnerCtx>>,
    work: Work,
    /// Ordered fired-flow ids, matched against `<q:coverage>` paths at completion.
    flow_trace: Vec<String>,
    /// Per declared `<q:coverage>` path, how many of its ordered flows have been
    /// fired so far AS A CONTIGUOUS PREFIX. Unlike `flow_trace` (reset each pass), this cursor
    /// is SEEDED on resume from the prior snapshot's `sutra.coverage.<pathId>` counters and
    /// advanced in [`ExecutionState::fire`], so a route whose flows span multiple wait states
    /// is marked once its cursor reaches the route length — even when the final replay diverges
    /// from the historically-taken route (keyed by `CoveragePath::id`).
    path_progress: HashMap<String, usize>,
    visited: HashSet<String>,
    /// The tokens that wait at each converging parallel gateway, by the incoming flow they
    /// came over.
    parallel_arrivals: HashMap<String, BTreeMap<String, u32>>,
    complex_arrivals: HashMap<String, usize>,
    complex_fired: HashSet<String>,
    completed_activities: Vec<String>,
    end_outputs: Variables,
    reached_end: bool,
    /// A terminate end event ran, or an event sub-process caught an error: an ad-hoc
    /// sub-process starts nothing more.
    scope_over: bool,
    /// The paths of the escalation boundaries are being finished before an error ends the
    /// scope.
    finishing_escalations: bool,
    /// The escalation boundaries of the enclosing scopes, innermost first.
    escalation_levels: Rc<Vec<EscalationLevel>>,
    /// Boundaries further out that caught something and do not interrupt: how many scopes
    /// beyond the enclosing one, and the boundary.
    raised: Vec<(usize, String)>,
    /// This state runs a compensation handler.
    handler: bool,
    trace_coverage: bool,
    /// The open store transactions of the `<bpmn:transaction>` this scope runs in.
    store_tx: Option<StoreTxScope>,
    /// Data-store optimistic concurrency — revision captured per `"<store>#<key>"` at read time.
    store_revs: HashMap<String, i64>,
    /// Nodes completed in PRIOR passes of this instance (from a suspend snapshot; empty on
    /// a fresh start). Read only by a resume pass's reconstruction walk, which may follow a
    /// node only when it is here; a live token runs every node it reaches.
    prior_completed: HashSet<String>,
    /// The completions the resume was given, repeats included, and the satisfied node.
    prior_history: Vec<String>,
    /// Wait-state nodes the token parked at during THIS pass — the suspend frontier.
    waiting: Vec<String>,
    /// Wait nodes parked at the PRIOR quiescent point (the snapshot's frontier). The resume
    /// carries each one over unchanged unless the pass's entry consumes it; the
    /// reconstruction walk stops at them.
    prior_waiting: HashSet<String>,
    /// Timer waits scheduled FRESH by this pass.
    timer_waits: Vec<TimerWait>,
    /// The timer boundary this resume pass is firing, consumed when the resume re-enters its
    /// host activity.
    fired_timer: Option<FiredTimer>,
    /// Respond-and-continue: set when this pass parked at a `<q:reply continue>` service
    /// task — the dispatcher flushes the produced reply (`responseBody`) to the caller now, then the
    /// due-now timer wait self-resumes the remaining nodes.
    detached_reply: bool,
    /// Per `<q:retry>` node id, how many attempts of that task have FAILED so far — seeded from
    /// the resumed snapshot (`sutra.retry.<nodeId>`) and advanced by this pass. Authoritative at
    /// the quiescent point: it is what the park persists, so a node whose retried task finally
    /// SUCCEEDED has its entry removed here and therefore its key dropped from the next snapshot.
    retry_attempts: BTreeMap<String, u32>,
    /// Whether a `<q:retry>` failure in THIS state may park a durable timer. True on the
    /// top-level stateful walk (which owns the wait frontier the dispatcher persists); false
    /// inside an embedded/transaction/ad-hoc/event sub-process, whose runner discards its
    /// sub-state's frontier. The loader already refuses `<q:retry>` in those scopes, so this is
    /// the runtime belt to that braces — and the seam the compensation/multi-instance inline
    /// runners fail closed through.
    retry_parkable: bool,
    /// Per channel-call `<q:retry>` node id in a backoff window, the parking failure's
    /// classification code — seeded from the resumed snapshot (`sutra.retryWait.<nodeId>`),
    /// set by a retry park in THIS pass, cleared by the re-drive that consumes it (and by a
    /// successful relay resume of the node). AUTHORITATIVE at the quiescent point, exactly
    /// like `retry_attempts`.
    retry_backoff: BTreeMap<String, String>,
    /// The channel-call TASK FAILURE this resume pass is delivering (a terminally-poisoned
    /// request delivery), consumed when the resume re-enters the named node — the poison
    /// counterpart of `fired_timer`. Set only by
    /// [`TokenExecutor::resume_channel_call_failure`].
    channel_call_failure: Option<ChannelCallFailure>,
    /// True while a resume pass runs its RECONSTRUCTION walk: the tokens moving through the
    /// graph are ghosts of tokens that already passed, walked from the start event over the
    /// completed part of the graph only so that converging gateways get back the arrivals
    /// they had at the last quiescent point. A ghost executes nothing, parks nothing and
    /// emits nothing ([`TokenExecutor::ghost_step`]); it is dropped wherever a live token
    /// would have had to do real work. False on every live pass.
    ghost: bool,
    /// The node the resume pass re-enters at — a reconstruction ghost reaching it is dropped
    /// (the live token is injected there directly). `None` on a first pass.
    resume_entry: Option<String>,
    /// The sequence flows a reconstruction ghost has already taken this pass. Each flow is
    /// taken at most once, which is what bounds the walk on a cyclic graph: the walk
    /// reconstructs one collapsed view of the history, never one lap per loop iteration.
    ghost_flows: HashSet<String>,
    /// Wait nodes THIS pass parked as a new wait (park side-effects ran) — the
    /// `fresh_waits` of the suspend result.
    fresh_waits: Vec<String>,
    /// The correlation dims the inbound message driving THIS pass carried (trace-id +
    /// the leg's `<q:alias>` value), stamped onto any cross-process reconstruction fragment
    /// `mark_coverage` writes at completion. Defaults empty (both `None`) for internal passes; the
    /// spawn/relay drive sites populate it. Best-effort — the union-find is edge-tolerant.
    correlation: CoverageCorrelation,
    /// The compliance cycle the instance counts for; never changes while it lives.
    cycle: CoverageCycle,
}

/// One token on its way to a node.
struct Token {
    node: String,
    /// The sequence flow it came over; `None` for a start node, a link catch and a resume entry.
    over: Option<String>,
    /// It belongs to the path of an escalation boundary that did not interrupt.
    escalated: bool,
}

/// The tokens of one scope.
#[derive(Default)]
struct Work {
    tokens: VecDeque<Token>,
    /// The flow the token that runs came over.
    over: Option<String>,
    /// Whether that token is of an escalation path; the tokens put down now are of it too.
    escalated: bool,
    /// The inclusive joins that hold at least one token; `true` once one of these is of an
    /// escalation path.
    held: BTreeMap<String, bool>,
}

impl Work {
    fn push_back(&mut self, node: String) {
        self.tokens.push_back(Token {
            node,
            over: None,
            escalated: self.escalated,
        });
    }

    fn push_over(&mut self, node: String, flow: &str) {
        self.tokens.push_back(Token {
            node,
            over: Some(flow.to_string()),
            escalated: self.escalated,
        });
    }

    fn pop_front(&mut self) -> Option<String> {
        let Some(token) = self.tokens.pop_front() else {
            // No token runs.
            self.escalated = false;
            return None;
        };
        self.over = token.over;
        self.escalated = token.escalated;
        Some(token.node)
    }

    fn hold(&mut self, join: &str) {
        *self.held.entry(join.to_string()).or_insert(false) |= self.escalated;
    }

    /// Keeps only the tokens of escalation paths, in order, each with its flow, and the joins
    /// that hold one.
    fn retain_escalated(&mut self) {
        self.tokens.retain(|token| token.escalated);
        self.held.retain(|_, escalated| *escalated);
    }

    /// Drops every token, the held ones too: what ends a scope ends them.
    fn clear(&mut self) {
        self.tokens.clear();
        self.over = None;
        self.held.clear();
    }
}

/// How a nested scope was entered: as the node with this id, or as a compensation handler.
enum Entered<'a> {
    Node(&'a str),
    Handler,
}

/// The store transactions open in a transaction and in the scopes nested in it.
struct StoreTxScope {
    open: HashMap<(DeploymentId, String), OpenStoreTx>,
    /// 1 in the outermost transaction, one more in each transaction inside it.
    depth: u32,
}

struct OpenStoreTx {
    tx: Rc<dyn DataStoreTx>,
    /// Savepoints set so far: levels 1 to `savepoints`, for the transactions at depth 2 and
    /// deeper.
    savepoints: u32,
}

/// The escalation boundaries of one enclosing scope that a throw inside can reach.
#[derive(Clone)]
struct EscalationLevel {
    /// Attached to the activity the escalation leaves.
    attached: Vec<EscalationCatch>,
    /// Attached to an activity of that scope without an inner scope.
    beside: Vec<EscalationCatch>,
}

#[derive(Clone)]
struct EscalationCatch {
    boundary: String,
    code: Option<String>,
    interrupting: bool,
}

/// The escalation boundaries of `process` attached to a node `on` accepts, in document order.
fn escalation_catches(
    process: &ProcessDefinition,
    on: impl Fn(&str) -> bool,
) -> Vec<EscalationCatch> {
    process
        .nodes()
        .iter()
        .filter_map(|n| match n {
            Node::BoundaryEvent {
                id,
                kind: BoundaryKind::Escalation,
                attached_to_ref,
                escalation_code,
                interrupting,
                ..
            } if on(attached_to_ref) => Some(EscalationCatch {
                boundary: id.clone(),
                code: escalation_code.clone(),
                interrupting: *interrupting,
            }),
            _ => None,
        })
        .collect()
}

/// The escalation boundaries of `process` attached to an activity without an inner scope.
fn escalation_catches_beside(process: &ProcessDefinition) -> Vec<EscalationCatch> {
    escalation_catches(process, |on| !process.node(on).is_ok_and(has_inner_scope))
}

/// True for an activity something can be thrown inside: a sub-process of any kind or a call
/// activity, looped or not.
fn has_inner_scope(node: &Node) -> bool {
    match node {
        Node::MultiInstance { inner, .. } | Node::StandardLoop { inner, .. } => {
            has_inner_scope(inner)
        }
        Node::SubProcess { .. }
        | Node::TransactionSubProcess { .. }
        | Node::AdHocSubProcess { .. }
        | Node::CallActivity { .. } => true,
        _ => false,
    }
}

/// Where a resume pass re-enters the graph (see [`TokenExecutor::resume`]).
enum ResumeEntry {
    /// The wait node is satisfied: the token leaves it along its outgoing flows.
    Leave(String),
    /// The node must run: a fired timer boundary's host, a retry re-drive, a failure delivery.
    Run(String),
}

impl ResumeEntry {
    fn node(&self) -> &str {
        match self {
            ResumeEntry::Leave(n) | ResumeEntry::Run(n) => n,
        }
    }
}

/// The other arms of every event-based gateway `node` is an arm of — the waits a won race
/// retires along with the winner. Static model structure, so nothing about the race has to
/// survive a park.
fn race_siblings(process: &ProcessDefinition, node: &str) -> Vec<String> {
    let mut out = Vec::new();
    for gw in process.nodes() {
        if !matches!(gw, Node::EventBasedGateway { .. }) {
            continue;
        }
        let arms: Vec<&str> = process
            .outgoing(gw.id())
            .iter()
            .map(|f| f.target_ref.as_str())
            .collect();
        if arms.contains(&node) {
            out.extend(arms.into_iter().filter(|a| *a != node).map(str::to_string));
        }
    }
    out
}

/// The fired-timer-boundary marker a [`TokenExecutor::resume_timer`] pass carries.
#[derive(Debug, Clone)]
struct FiredTimer {
    boundary_id: String,
    host_id: String,
    /// BPMN `@cancelActivity`. Carried on the fired record rather than re-derived at the park
    /// arm so the decision is made once, where the boundary node is already in hand.
    interrupting: bool,
    /// The boundary's own timer spec, carried for the same reason: a recurring
    /// (`<timeCycle>`) non-interrupting boundary needs it to compute its NEXT occurrence at the
    /// moment this one is consumed.
    timer: Option<sutra_bpmn::timer::TimerDefinition>,
}

/// The channel-call task-failure marker a [`TokenExecutor::resume_channel_call_failure`] pass
/// carries: `node_id`'s in-flight request failed terminally OUTSIDE the graph (today: the
/// outbox poisoned its delivery), and the resume must offer that failure to the node's
/// `<q:retry>` policy when it re-enters it.
#[derive(Debug, Clone)]
struct ChannelCallFailure {
    /// What the flow may read when the failure is caught.
    reason: String,
    node_id: String,
    /// The stable classification code (`<q:retry nonRetryableCodes>` matches against it).
    code: String,
    /// Human detail quoted into the park/exhaustion diagnostics.
    message: String,
}

/// What a log line needs to mask a text before the pass ends.
struct Masking<'p> {
    process: &'p ProcessDefinition,
    ctx: Rc<RefCell<InnerCtx>>,
    /// The window's end when redaction is off for this pass's deployment.
    window: Option<String>,
}

impl Masking<'_> {
    /// What a log line shows of `text`, and the two fields that mark it while redaction is off.
    fn line(&self, text: &str) -> (String, Option<&str>, Option<String>) {
        let ctx = self.ctx.try_borrow().ok();
        let failure = mask_failure_text(
            self.process,
            ctx.as_ref().map(|c| &c.variables),
            text,
            self.window.as_deref(),
        );
        match failure.clear {
            Some(clear) => (
                clear.text().to_string(),
                self.window.as_deref(),
                Some(clear.codes.into_iter().collect::<Vec<_>>().join(",")),
            ),
            None => (failure.text, None, None),
        }
    }
}

impl<'p> ExecutionState<'p> {
    fn masking(&self, window: Option<String>) -> Masking<'p> {
        Masking {
            process: self.process,
            ctx: Rc::clone(&self.ctx),
            window,
        }
    }

    fn new(
        process: &'p ProcessDefinition,
        deployment: DeploymentId,
        labels: BTreeMap<String, String>,
        instance_id: String,
        ctx: Rc<RefCell<InnerCtx>>,
    ) -> ExecutionState<'p> {
        let trace_coverage = !process.coverage_paths.is_empty();
        ExecutionState {
            process,
            deployment,
            labels,
            instance_id,
            ctx,
            work: Work::default(),
            flow_trace: Vec::new(),
            path_progress: HashMap::new(),
            visited: HashSet::new(),
            parallel_arrivals: HashMap::new(),
            complex_arrivals: HashMap::new(),
            complex_fired: HashSet::new(),
            completed_activities: Vec::new(),
            end_outputs: Variables::new(),
            reached_end: false,
            scope_over: false,
            finishing_escalations: false,
            escalation_levels: Rc::new(Vec::new()),
            raised: Vec::new(),
            handler: false,
            trace_coverage,
            store_tx: None,
            store_revs: HashMap::new(),
            prior_completed: HashSet::new(),
            prior_history: Vec::new(),
            waiting: Vec::new(),
            prior_waiting: HashSet::new(),
            timer_waits: Vec::new(),
            fired_timer: None,
            detached_reply: false,
            retry_attempts: BTreeMap::new(),
            retry_parkable: true,
            retry_backoff: BTreeMap::new(),
            channel_call_failure: None,
            ghost: false,
            resume_entry: None,
            ghost_flows: HashSet::new(),
            fresh_waits: Vec::new(),
            correlation: CoverageCorrelation::default(),
            cycle: CoverageCycle::Unknown,
        }
    }

    /// The state of a scope that runs inline inside this one: same instance, variables and
    /// labels, the open store transactions and the captured revisions. It cannot park, because
    /// its runner drops its wait frontier. Give it back with [`TokenExecutor::rejoin`].
    fn nested<'q>(
        &mut self,
        process: &'q ProcessDefinition,
        deployment: DeploymentId,
        entered: Entered<'_>,
    ) -> ExecutionState<'q> {
        let mut nested = ExecutionState::new(
            process,
            deployment,
            self.labels.clone(),
            self.instance_id.clone(),
            Rc::clone(&self.ctx),
        );
        nested.cycle = self.cycle.clone();
        nested.store_tx = self.store_tx.take();
        nested.store_revs = std::mem::take(&mut self.store_revs);
        nested.retry_parkable = false;
        let attached = match entered {
            Entered::Node(id) => escalation_catches(self.process, |on| on == id),
            Entered::Handler => Vec::new(),
        };
        // On a handler's path, the boundaries beside are those of the compensated scope, which
        // the handler's own first level already holds.
        let beside = if self.handler {
            Vec::new()
        } else {
            escalation_catches_beside(self.process)
        };
        let mut levels = vec![EscalationLevel { attached, beside }];
        levels.extend(self.escalation_levels.iter().cloned());
        nested.escalation_levels = Rc::new(levels);
        nested.handler = matches!(entered, Entered::Handler);
        nested
    }

    /// Take the fired-timer marker IF it targets `host_id` (consumes it — a fire routes
    /// exactly once).
    fn take_fired_timer_for(&mut self, host_id: &str) -> Option<FiredTimer> {
        if self
            .fired_timer
            .as_ref()
            .is_some_and(|f| f.host_id == host_id)
        {
            return self.fired_timer.take();
        }
        None
    }

    /// Take the channel-call task-failure marker IF it targets `node_id` (consumes it — a
    /// failure is offered to the retry policy exactly once).
    fn take_channel_call_failure_for(&mut self, node_id: &str) -> Option<ChannelCallFailure> {
        if self
            .channel_call_failure
            .as_ref()
            .is_some_and(|f| f.node_id == node_id)
        {
            return self.channel_call_failure.take();
        }
        None
    }

    /// Park the current token at `node_id` as a NEW wait: it joins the suspend frontier and
    /// the pass's fresh waits (the caller has run, or is about to run, the park side-effects).
    fn park_fresh(&mut self, node_id: &str) {
        if !self.waiting.iter().any(|n| n == node_id) {
            self.waiting.push(node_id.to_string());
        }
        if !self.fresh_waits.iter().any(|n| n == node_id) {
            self.fresh_waits.push(node_id.to_string());
        }
    }

    /// Keep `node_id` parked as the SAME wait it already was (no side-effect re-fires): it
    /// joins the frontier but not the pass's fresh waits.
    fn park_again(&mut self, node_id: &str) {
        if !self.waiting.iter().any(|n| n == node_id) {
            self.waiting.push(node_id.to_string());
        }
    }

    /// Seed one prior-completed node (resume pass).
    fn push_prior_completed(&mut self, node_id: &str) {
        self.prior_completed.insert(node_id.to_string());
    }

    /// Fire a sequence flow: enqueue its target and (when coverage is tracked) record it in the
    /// per-pass trace AND advance every declared coverage path's contiguous-prefix cursor when
    /// this flow is the path's next expected flow (the cross-pass persisted cursor).
    fn fire(&mut self, flow: &SequenceFlow) {
        if self.ghost && !self.ghost_flows.insert(flow.id.clone()) {
            return;
        }
        self.work.push_over(flow.target_ref.clone(), &flow.id);
        // A reconstruction ghost repeats what a token did in an earlier pass, with the values of
        // now: only a live token marks a path.
        if self.trace_coverage && !self.ghost {
            self.flow_trace.push(flow.id.clone());
            // `self.process` is a `&'p` reference (Copy) — bind it out so the loop borrows the
            // process, leaving `self.path_progress` free to mutate.
            let process = self.process;
            for path in &process.coverage_paths {
                let cursor = self.path_progress.entry(path.id.clone()).or_insert(0);
                if *cursor < path.flows.len() && path.flows[*cursor] == flow.id {
                    *cursor += 1;
                }
            }
        }
    }

    /// The tokens that wait at converging gateways, in the form the snapshot stores.
    fn gateway_state(&self) -> GatewayState {
        let bounded = |count: usize| u32::try_from(count).unwrap_or(u32::MAX);
        GatewayState {
            parallel: self
                .parallel_arrivals
                .iter()
                .map(|(gateway, flows)| (gateway.clone(), flows.clone()))
                .collect(),
            inclusive: self.work.held.keys().cloned().collect(),
            complex: self
                .complex_arrivals
                .iter()
                .map(|(gateway, arrived)| (gateway.clone(), bounded(*arrived)))
                .collect(),
            complex_fired: self.complex_fired.iter().cloned().collect(),
        }
    }

    /// Put back what [`Self::gateway_state`] gave at the last quiescent point.
    fn restore_gateways(&mut self, gateways: &GatewayState) {
        self.parallel_arrivals = gateways
            .parallel
            .iter()
            .map(|(gateway, flows)| (gateway.clone(), flows.clone()))
            .collect();
        self.work.held = gateways
            .inclusive
            .iter()
            .map(|gateway| (gateway.clone(), false))
            .collect();
        self.complex_arrivals = gateways
            .complex
            .iter()
            .map(|(gateway, arrived)| (gateway.clone(), *arrived as usize))
            .collect();
        self.complex_fired = gateways.complex_fired.iter().cloned().collect();
    }

    /// The per-path contiguous-prefix cursors as bounded `u64` counters, the wire form the
    /// suspend snapshot persists under `sutra.coverage.<pathId>` and a later resume seeds back.
    fn coverage_progress(&self) -> BTreeMap<String, u64> {
        self.path_progress
            .iter()
            .map(|(id, count)| (id.clone(), *count as u64))
            .collect()
    }

    /// Seed the coverage cursors from a prior snapshot's persisted counters (resume).
    fn seed_coverage_progress(&mut self, prior: &BTreeMap<String, u64>) {
        for (id, count) in prior {
            self.path_progress.insert(id.clone(), *count as usize);
        }
    }
}

// ---- internal signals & helpers -------------------------------------------------------------

/// Control-flow signal raised by a node — the typed carrier for error/cancel/terminate control flow.
enum Signal {
    /// A BPMN error travelling up to a boundary/event-sub-process handler.
    BpmnError { source: String, code: String },
    /// A `<bpmn:cancelEventDefinition>` end event unwinding to the transaction runner.
    TxCancel,
    /// An interrupting escalation travelling to the boundary `up` scopes out.
    Escalation { up: usize, boundary: String },
    /// A terminal failure.
    Fatal(ExecError),
}

enum TaskFailure {
    Bpmn(String),
    Uncaught(String),
    Diag(SutraError),
}

/// What a failed attempt of a `<q:retry>` service task does next — the outcome of
/// [`TokenExecutor::plan_retry`].
enum RetryDisposition {
    /// Retries remain: park the token on a backoff timer due at `due_at`, having now recorded
    /// `attempt` failed attempts for this node.
    Park { due_at: String, attempt: u32 },
    /// Terminal: the budget is spent, the failure classified non-retryable, or the scope cannot
    /// park. Carries the diagnostic the fatal path (and the durable `FAILED` snapshot) reports.
    Fail(ExecError),
    /// The node declares no `<q:retry>` — the caller keeps the engine's pre-P1-1 behaviour
    /// verbatim (one attempt, then fatal under `SUTRA.RUNTIME.TASK.UNCAUGHT`).
    NoPolicy,
}

/// The classification code a task failure matches `<q:retry nonRetryableCodes>` against.
///
/// A registered task signals a PERMANENT failure by prefixing its message with a code and a
/// colon — `TaskError::Failed("ACCOUNT_CLOSED: account 42 is closed")` classifies as
/// `ACCOUNT_CLOSED`. That is the whole convention, and it is deliberately narrow: the token must
/// be a leading run of `A-Z`, `0-9`, `_` or `.` (the shape every `SUTRA.*` code and every
/// screaming-snake application code already has) followed immediately by `:`, so ordinary prose
/// — "connection refused: no route to host" — cannot be mistaken for a classification.
///
/// A message with no such prefix classifies as [`codes::RUNTIME_TASK_UNCAUGHT`], the stable code
/// the engine wraps it in. Listing that in `nonRetryableCodes` therefore reads as "never retry an
/// UNCLASSIFIED failure", which is a useful posture in its own right.
fn failure_classification_code(message: &str) -> &str {
    let trimmed = message.trim_start();
    let Some(colon) = trimmed.find(':') else {
        return codes::RUNTIME_TASK_UNCAUGHT;
    };
    let candidate = &trimmed[..colon];
    let classifiable = !candidate.is_empty()
        && candidate
            .chars()
            .all(|c| c.is_ascii_uppercase() || c.is_ascii_digit() || c == '_' || c == '.');
    if classifiable {
        candidate
    } else {
        codes::RUNTIME_TASK_UNCAUGHT
    }
}

fn fatal(e: SutraError) -> Signal {
    Signal::Fatal(ExecError::Diagnostic(e))
}

fn fatal_diag(code: &str, message: impl Into<String>) -> Signal {
    Signal::Fatal(ExecError::diag(code, message))
}

/// Fail an inline scope that ends with a wait nobody answered: its runner drops the wait, so going
/// on would pass it. `scope` is "sub-process", "transaction", "event sub-process" or "called
/// process".
fn ensure_no_unanswered_wait(
    scope: &str,
    scope_id: &str,
    sub: &ExecutionState<'_>,
) -> Result<(), Signal> {
    if sub.waiting.is_empty() {
        return Ok(());
    }
    Err(unanswered_wait(scope, Some(scope_id), &sub.waiting))
}

/// The diagnostic of [`ensure_no_unanswered_wait`]. Fatal, so no boundary event catches it.
fn unanswered_wait(scope: &str, scope_id: Option<&str>, waiting: &[String]) -> Signal {
    let scope = match scope_id {
        Some(id) => format!("{scope} '{id}'"),
        None => scope.to_string(),
    };
    fatal_diag(
        codes::DISPATCH_WAIT_UNSUPPORTED_CONTEXT,
        format!(
            "The {scope} waits at '{}', but it runs within one step and cannot wait: the token \
             would pass the wait. Model the wait at the top level of the process.",
            waiting.join("', '")
        ),
    )
}

/// The error `code` on its way out of the scope `scope_id`: the scope raises it, so that a
/// boundary event on the scope catches it. Which node raised it is logged, because the
/// diagnostic of an error nobody catches names the outermost scope.
fn leaving(scope_id: &str, source: String, code: String) -> Signal {
    if source != scope_id {
        tracing::info!(
            node = %source,
            scope = %scope_id,
            error = %code,
            "BPMN error leaves its scope"
        );
    }
    Signal::BpmnError {
        source: scope_id.to_string(),
        code,
    }
}

fn signal_to_error(signal: Signal, state: &ExecutionState<'_>) -> ExecError {
    match signal {
        Signal::Fatal(e) => e,
        Signal::BpmnError { source, code } => ExecError::diag(
            codes::RUNTIME_ERROR_UNCAUGHT,
            format!(
                "Activity {source} threw BPMN error {code} but no boundary event or event \
                 sub-process in scope caught it"
            ),
        ),
        Signal::Escalation { boundary, .. } => ExecError::diag(
            codes::RUNTIME_UNEXPECTED,
            format!(
                "Process {} lost the escalation on its way to boundary {boundary}",
                state.process.id
            ),
        ),
        Signal::TxCancel => ExecError::diag(
            codes::RUNTIME_UNEXPECTED,
            format!(
                "Process {} reached a cancel end event outside a <bpmn:transaction> scope",
                state.process.id
            ),
        ),
    }
}

/// `error` with its message as every surface may show it, and what was masked in it: the audit
/// record, the stored failure detail, a dead letter, the answer and the log all read it from here.
fn masked_error(
    error: ExecError,
    process: &ProcessDefinition,
    variables: &Variables,
    window: Option<&str>,
) -> (ExecError, Vec<MaskedItem>) {
    match error {
        ExecError::Diagnostic(mut diagnostic) => {
            let failure = mask_failure_text(process, Some(variables), &diagnostic.message, window);
            diagnostic.message = failure.text;
            diagnostic.clear = failure.clear.map(Box::new);
            (ExecError::Diagnostic(diagnostic), failure.masked)
        }
        other => (other, Vec::new()),
    }
}

/// Merge a task's return value — a Map bulk-merges, any other non-null lands as `result`.
fn merge_task_output(output: FeelValue, variables: &mut Variables) {
    match output {
        FeelValue::Map(m) => {
            for (k, v) in m {
                variables.insert(k, v);
            }
        }
        FeelValue::Null => {}
        other => variables.insert("result".to_string(), other),
    }
}

/// Parse a script render into the variables to merge — it must be a JSON object.
/// A plain FEEL identifier — no path segments, indexing or operators — which can therefore be
/// resolved by a direct variable lookup instead of an evaluation.
fn is_bare_identifier(expression: &str) -> bool {
    let expression = expression.trim();
    !expression.is_empty()
        && expression
            .chars()
            .all(|c| c.is_alphanumeric() || c == '_' || c == '-')
}

fn parse_script_output(node_id: &str, rendered: &str) -> Result<Variables, Signal> {
    let parsed: Result<serde_json::Value, _> = serde_json::from_str(rendered);
    match parsed {
        Ok(serde_json::Value::Object(map)) => {
            let mut out = Variables::new();
            for (k, v) in &map {
                out.insert(k.clone(), json_to_feel(v));
            }
            Ok(out)
        }
        Ok(_) => {
            let mut preview = rendered.trim().to_string();
            if preview.len() > 200 {
                preview.truncate(200);
                preview.push('…');
            }
            Err(fatal_diag(
                codes::RUNTIME_UNEXPECTED,
                format!(
                    "<scriptTask> {node_id} must render a JSON object whose entries merge into \
                     the process variables; rendered output was: {preview}"
                ),
            ))
        }
        Err(e) => Err(fatal_diag(
            codes::RUNTIME_UNEXPECTED,
            format!(
                "<scriptTask> {node_id} must render a JSON object, but its output did not \
                 parse as JSON: {e}"
            ),
        )),
    }
}

/// Write a task's produced variables back to the shared scope: declared
/// outputs are the ONLY variables written back; no declared outputs ⇒ full merge (today's
/// behavior, backward-compatible). Un-mapped task-local writes drop.
fn apply_task_outputs(
    produced: Variables,
    declared_outputs: &[String],
    state: &ExecutionState<'_>,
) {
    let mut ctx = state.ctx.borrow_mut();
    if declared_outputs.is_empty() {
        ctx.variables.merge(&produced);
        return;
    }
    for name in declared_outputs {
        if let Some(v) = produced.get(name) {
            ctx.variables.insert(name.clone(), v.clone());
        }
    }
}

/// The channel-call request body, extracted from the task's (scoped) input view:
/// `requestBody` → `responseBody` → `responseObject` → `payload.body`. Mirrors the reply
/// extraction precedence with `requestBody` in front (the natural channel-call name; a
/// template task upstream typically produced it via `<q:output variable>`).
/// A channel-call request body. A string is sent as written; a structured value (context, list,
/// number, …) is sent as JSON — the wire form every structured counterpart parses — rather than
/// FEEL's canonical text.
fn channel_call_body(vars: &Variables) -> Vec<u8> {
    let body = vars
        .get("requestBody")
        .or_else(|| vars.get("responseBody"))
        .or_else(|| vars.get("responseObject"))
        .or_else(|| vars.get("payload.body"))
        .cloned()
        .or_else(|| match vars.get("payload") {
            Some(FeelValue::Map(m)) => m.get("body").cloned(),
            _ => None,
        });
    match body {
        None | Some(FeelValue::Null) => Vec::new(),
        Some(FeelValue::String(s)) => s.into_bytes(),
        Some(other) => crate::variables::feel_to_json(&other)
            .to_string()
            .into_bytes(),
    }
}

/// The reply body: prefer the flow's PRODUCED reply (`responseBody`/`responseObject`) over
/// the INBOUND `payload.body`. A structured value is sent as JSON, like a channel-call body.
/// The `sent` view of one emission (see [`SENT_VARIABLE`]).
fn sent_view(emission: &Emission, kind_label: &str) -> FeelValue {
    use base64::Engine as _;
    let mut view = BTreeMap::new();
    let text = |s: &str| FeelValue::String(s.to_string());
    match std::str::from_utf8(&emission.body) {
        Ok(body) => {
            view.insert("body".to_string(), text(body));
        }
        Err(_) => {
            view.insert(
                "body".to_string(),
                FeelValue::String(String::from_utf8_lossy(&emission.body).into_owned()),
            );
            view.insert(
                "bodyBase64".to_string(),
                FeelValue::String(
                    base64::engine::general_purpose::STANDARD.encode(&*emission.body),
                ),
            );
        }
    }
    view.insert(
        "contentType".to_string(),
        emission
            .content_type
            .as_deref()
            .map(text)
            .unwrap_or(FeelValue::Null),
    );
    view.insert("destination".to_string(), text(&emission.destination));
    view.insert("outboxKey".to_string(), text(&emission.outbox_key));
    view.insert(
        "mode".to_string(),
        text(match emission.mode {
            ReplyMode::Native => "native",
            ReplyMode::CloudeventBinary => "cloudevent-binary",
            ReplyMode::CloudeventStructured => "cloudevent-structured",
            ReplyMode::MatchInbound => "match-inbound",
        }),
    );
    view.insert("node".to_string(), text(&emission.node_id));
    view.insert("kind".to_string(), text(kind_label));
    view.insert(
        "headers".to_string(),
        FeelValue::Map(
            emission
                .headers
                .iter()
                .map(|(name, value)| (name.clone(), text(value)))
                .collect(),
        ),
    );
    FeelValue::Map(view)
}

/// `sent.redacted`: the view with the body and every header value masked.
fn masked_sent_view(view: &FeelValue) -> FeelValue {
    let FeelValue::Map(fields) = view else {
        return FeelValue::String(SENT_REDACTED_MARKER.to_string());
    };
    let mask = || FeelValue::String(SENT_REDACTED_MARKER.to_string());
    let mut masked = fields.clone();
    for field in ["body", "bodyBase64"] {
        if masked.contains_key(field) {
            masked.insert(field.to_string(), mask());
        }
    }
    if let Some(FeelValue::Map(headers)) = fields.get("headers") {
        masked.insert(
            "headers".to_string(),
            FeelValue::Map(headers.keys().map(|k| (k.clone(), mask())).collect()),
        );
    }
    FeelValue::Map(masked)
}

/// The places [`masked_sent_view`] masks in `view`.
fn sent_spans(view: &FeelValue) -> Vec<MaskedSpan> {
    let FeelValue::Map(fields) = view else {
        return Vec::new();
    };
    ["body", "bodyBase64", "headers"]
        .into_iter()
        .filter(|field| match fields.get(*field) {
            Some(FeelValue::Map(headers)) => !headers.is_empty(),
            other => other.is_some(),
        })
        .map(|field| MaskedSpan {
            path: format!("/{field}"),
            code: REDACT_SENT_MESSAGE.to_string(),
            redactor: None,
            undeclared: false,
        })
        .collect()
}

fn extract_reply_body(state: &ExecutionState<'_>) -> Vec<u8> {
    let ctx = state.ctx.borrow();
    let vars = &ctx.variables;
    let body = vars
        .get("responseBody")
        .or_else(|| vars.get("responseObject"))
        .or_else(|| vars.get("payload.body"))
        .cloned()
        .or_else(|| match vars.get("payload") {
            Some(FeelValue::Map(m)) => m.get("body").cloned(),
            _ => None,
        });
    match body {
        None | Some(FeelValue::Null) => Vec::new(),
        Some(FeelValue::String(s)) => s.into_bytes(),
        Some(other) => crate::variables::feel_to_json(&other)
            .to_string()
            .into_bytes(),
    }
}

/// The value to store: for a field-scoped write, the current (map) value with one field
/// replaced; otherwise the whole value.
fn merge_field(write: &StoreWrite, value: FeelValue, current: Option<FeelValue>) -> FeelValue {
    let Some(field) = &write.field else {
        return value;
    };
    let mut map = match current {
        Some(FeelValue::Map(m)) => m,
        _ => BTreeMap::new(),
    };
    map.insert(field.clone(), value);
    FeelValue::Map(map)
}

/// The revision a compare-and-set write expects: `0` (the key must be ABSENT) for
/// `expect="absent"`, else the revision this instance read the key at (`0` when it never read it,
/// or read it absent — so an `expect="unchanged"` write of a key read as missing is also an
/// insert that only one writer can win).
fn expected_revision(write: &StoreWrite, key: &str, state: &ExecutionState<'_>) -> i64 {
    if write.expect_absent {
        return 0;
    }
    *state
        .store_revs
        .get(&format!("{}#{key}", write.store))
        .unwrap_or(&0)
}

/// A `<q:decode>` that could not produce a value: a BPMN error when an error boundary on the data
/// task or an event sub-process catches `code`, otherwise the instance fails with it.
fn decode_failure(
    code: &str,
    node_id: &str,
    decode: &sutra_bpmn::qbindings::MessageDecodeBinding,
    detail: &str,
    process: &ProcessDefinition,
) -> Signal {
    if find_error_boundary(process, node_id, code).is_some()
        || find_error_event_sub_process(process, code).is_some()
    {
        return Signal::BpmnError {
            source: node_id.to_string(),
            code: code.to_string(),
        };
    }
    fatal_diag(
        code,
        format!(
            "<q:decode name='{}'> at data task '{node_id}' with codec '{}': {detail}. Catch {code} \
             with an error boundary to route around it.",
            decode.name, decode.codec
        ),
    )
}

/// A compare-and-set write that did not apply. When an error boundary on the data task or an
/// event sub-process catches `SUTRA.RUNTIME.DATASTORE.CONFLICT`, it is raised as that BPMN error
/// (the "someone else got there first" path of a claim); otherwise the instance fails with it.
fn store_conflict(
    write: &StoreWrite,
    key: &str,
    expected_rev: i64,
    node_id: &str,
    process: &ProcessDefinition,
) -> Signal {
    let code = codes::RUNTIME_DATASTORE_CONFLICT;
    if find_error_boundary(process, node_id, code).is_some()
        || find_error_event_sub_process(process, code).is_some()
    {
        return Signal::BpmnError {
            source: node_id.to_string(),
            code: code.to_string(),
        };
    }
    let detail = if write.expect_absent {
        "the key already exists (expect=\"absent\")".to_string()
    } else if write.delete && expected_rev <= 0 {
        "the key was absent when read and exists now (delete with expect=\"unchanged\")".to_string()
    } else if write.delete {
        format!(
            "the row changed or was deleted since it was read (expected revision {expected_rev}; \
             delete with expect=\"unchanged\")"
        )
    } else {
        format!("the value changed since it was read (expected revision {expected_rev})")
    };
    fatal_diag(
        code,
        format!(
            "Optimistic-concurrency conflict {} data store '{}' key '{key}' at data task \
             '{node_id}': {detail}. Retry the operation, or catch {code} with an error boundary.",
            if write.delete {
                "deleting from"
            } else {
                "writing"
            },
            write.store
        ),
    )
}

/// The exclusive upper bound of the keys starting with `prefix` (next code point of the last
/// character); `None` when no such bound exists.
fn prefix_upper_bound(prefix: &str) -> Option<String> {
    let mut chars: Vec<char> = prefix.chars().collect();
    while let Some(last) = chars.pop() {
        let mut next = last as u32 + 1;
        if (0xD800..=0xDFFF).contains(&next) {
            next = 0xE000;
        }
        if let Some(c) = char::from_u32(next) {
            chars.push(c);
            return Some(chars.into_iter().collect());
        }
    }
    None
}

/// The FEEL value a key query hands its target variable.
fn query_result_value(result: &crate::datastore::StoreQueryResult) -> FeelValue {
    use std::collections::BTreeMap;
    let cell_value = |cell: &crate::datastore::StoreAggregateCell| {
        let mut m = BTreeMap::new();
        m.insert("count".to_string(), FeelValue::from(cell.count));
        if let Some(sum) = &cell.sum {
            m.insert("sum".to_string(), FeelValue::Number(sum.clone()));
        }
        FeelValue::Map(m)
    };
    let rows = result
        .rows
        .iter()
        .map(|(key, value)| {
            let mut m = BTreeMap::new();
            m.insert("key".to_string(), FeelValue::String(key.clone()));
            m.insert("value".to_string(), value.clone());
            FeelValue::Map(m)
        })
        .collect();
    let aggregates = result
        .aggregates
        .iter()
        .map(|a| match a {
            crate::datastore::StoreAggregateValue::Total(cell) => cell_value(cell),
            crate::datastore::StoreAggregateValue::Grouped(groups) => {
                let mut m = BTreeMap::new();
                m.insert(
                    "groups".to_string(),
                    FeelValue::Map(
                        groups
                            .iter()
                            .map(|(k, c)| (k.clone(), cell_value(c)))
                            .collect(),
                    ),
                );
                FeelValue::Map(m)
            }
        })
        .collect();
    let mut out = BTreeMap::new();
    out.insert("rows".to_string(), FeelValue::List(rows));
    out.insert("aggregates".to_string(), FeelValue::List(aggregates));
    out.insert(
        "truncated".to_string(),
        FeelValue::Boolean(result.truncated),
    );
    out.insert(
        "next".to_string(),
        result
            .next
            .clone()
            .map(FeelValue::String)
            .unwrap_or(FeelValue::Null),
    );
    FeelValue::Map(out)
}

/// Coerce a FEEL-evaluated key value to the store key string.
fn as_store_key(value: &FeelValue, expr: &str, node_id: &str) -> Result<String, Signal> {
    match value {
        FeelValue::Null => Err(fatal_diag(
            codes::RUNTIME_UNEXPECTED,
            format!("Data task '{node_id}' store key expression '{expr}' evaluated to null."),
        )),
        FeelValue::String(s) => Ok(s.clone()),
        other => Ok(sutra_feel::value::canonical_string_of(other)),
    }
}

/// A coverage store failure at a reserved op — reported, never swallowed. The old KV path
/// counted a failed read as "uncovered", which quietly turned an unreachable store into a 0%
/// measurement; the ruling that a missing database must be legible applies just as much to a
/// broken one.
/// Hand the instance's cycle on with what it sends, in place of a header of the same name. Set
/// after the `sent` view is bound, which must not differ in a cycle. The dispatcher removes it
/// from everything that does not stay inside the engine.
fn stamp_coverage_cycle(emission: &mut Emission, cycle: &CoverageCycle) {
    let CoverageCycle::Label(label) = cycle else {
        return;
    };
    emission
        .headers
        .retain(|name, _| !name.eq_ignore_ascii_case(COVERAGE_CYCLE_HEADER));
    emission.headers.insert(
        COVERAGE_CYCLE_HEADER.to_string(),
        encode_coverage_cycle(label),
    );
}

fn coverage_store_failure(
    node_id: &str,
    op: &str,
    deployment_id: &str,
    error: &StoreError,
) -> ExecError {
    ExecError::diag(
        codes::CONFIG_COVERAGE_STORE_MISSING,
        format!(
            "coverage {op} on '{node_id}' could not read the coverage metric store for \
             deployment {deployment_id}: {}",
            error.message()
        ),
    )
}

/// True when `path` is an ordered subsequence of `trace`.
/// Build the coverage report of `target`'s declared paths against the metric flags.
///
/// ONE round trip: `covered_among` asks which of this process's declared flags are set
/// (`… WHERE deployment_id = $1 AND covered AND path_urn = ANY($2)`), replacing the previous
/// one-`get`-per-declared-path loop over the KV covered-set. `urns[i]` is `coverage_paths[i]`'s
/// metric-flag urn (positional, built by the caller); a flag that does not exist reads as
/// UNCOVERED, matching the old absent-key behaviour.
///
/// The emitted shape is frozen: `{process, percentage, covered, total, coveredPaths,
/// uncoveredPaths}`, listing the process's own declared path IDs, with the percentage rounded
/// `round(covered × 10000 / total) / 100` and `0.0` when nothing is declared.
async fn coverage_report(
    target: &ProcessDefinition,
    deployment_id: &str,
    store: &dyn CoverageMetricStore,
    urns: &[String],
) -> Result<FeelValue, StoreError> {
    let covered_set = store.covered_among(deployment_id, urns).await?;
    let mut covered_paths = Vec::new();
    let mut uncovered_paths = Vec::new();
    for (p, urn) in target.coverage_paths.iter().zip(urns) {
        if covered_set.contains(urn) {
            covered_paths.push(FeelValue::String(p.id.clone()));
        } else {
            uncovered_paths.push(FeelValue::String(p.id.clone()));
        }
    }
    let total = target.coverage_paths.len() as i64;
    let covered = covered_paths.len() as i64;
    let percentage = if total == 0 {
        0.0
    } else {
        (covered as f64 * 10000.0 / total as f64).round() / 100.0
    };
    let mut report = BTreeMap::new();
    report.insert("process".to_string(), FeelValue::String(target.id.clone()));
    report.insert("percentage".to_string(), FeelValue::from(percentage));
    report.insert("covered".to_string(), FeelValue::from(covered));
    report.insert("total".to_string(), FeelValue::from(total));
    report.insert("coveredPaths".to_string(), FeelValue::List(covered_paths));
    report.insert(
        "uncoveredPaths".to_string(),
        FeelValue::List(uncovered_paths),
    );
    Ok(FeelValue::Map(report))
}

/// The matching escalation boundaries beside a throw of `code` that fired in an earlier pass.
fn fired_beside(state: &ExecutionState<'_>, code: Option<&str>) -> Vec<EscalationCatch> {
    let code = code.unwrap_or("");
    escalation_catches_beside(state.process)
        .into_iter()
        .filter(|c| c.code.as_deref().is_none_or(|c| c == code))
        .filter(|c| state.prior_completed.contains(&c.boundary))
        .collect()
}

/// The inclusive join that may open now: it holds a token, no token elsewhere can reach it, and no
/// other holding join can. When holding joins can reach only one another, the first in document
/// order.
fn free_join(state: &ExecutionState<'_>, coming: &[String]) -> Option<String> {
    if state.work.held.is_empty() {
        return None;
    }
    // The list is empty here, so every other token waits, or is still to be put down. In the
    // reconstruction walk those are the prior frontier and the resume entry.
    let elsewhere: Vec<&str> = if state.ghost {
        state
            .prior_waiting
            .iter()
            .chain(&state.resume_entry)
            .map(String::as_str)
            .collect()
    } else {
        state
            .waiting
            .iter()
            .chain(coming)
            .map(String::as_str)
            .collect()
    };
    let held: Vec<(&str, HashSet<String>)> = state
        .process
        .nodes()
        .iter()
        .map(Node::id)
        .filter(|id| state.work.held.contains_key(*id))
        .map(|id| (id, nodes_before(state.process, id)))
        .collect();
    let unreached: Vec<&(&str, HashSet<String>)> = held
        .iter()
        .filter(|(_, before)| !elsewhere.iter().any(|n| before.contains(*n)))
        .collect();
    unreached
        .iter()
        .find(|(id, before)| {
            held.iter()
                .all(|(other, _)| other == id || !before.contains(*other))
        })
        .or_else(|| {
            unreached.iter().find(|(id, before)| {
                held.iter()
                    .filter(|(other, _)| before.contains(*other))
                    .all(|(_, others)| others.contains(*id))
            })
        })
        .map(|(id, _)| id.to_string())
}

/// Every node a token can come from to `join`, found backwards from it and not beyond it.
fn nodes_before(process: &ProcessDefinition, join: &str) -> HashSet<String> {
    let mut before: HashSet<String> = HashSet::new();
    let mut queue = vec![join.to_string()];
    while let Some(id) = queue.pop() {
        let mut from: Vec<&str> = process
            .incoming(&id)
            .iter()
            .map(|f| f.source_ref.as_str())
            .collect();
        match process.node(&id) {
            Ok(Node::BoundaryEvent {
                kind,
                attached_to_ref,
                escalation_code,
                ..
            }) if *kind != BoundaryKind::Compensation => {
                from.push(attached_to_ref);
                // A boundary beside a task also catches what is thrown elsewhere in the scope,
                // and what comes out of an activity with an inner scope.
                if *kind == BoundaryKind::Escalation
                    && !process.node(attached_to_ref).is_ok_and(has_inner_scope)
                {
                    from.extend(
                        process
                            .nodes()
                            .iter()
                            .filter(|n| {
                                has_inner_scope(n)
                                    || escalation_thrown_by(n).is_some_and(|thrown| {
                                        escalation_code.as_deref().is_none_or(|c| c == thrown)
                                    })
                            })
                            .map(Node::id),
                    );
                }
            }
            Ok(Node::LinkCatchEvent { link_name, .. }) => from.extend(
                process
                    .nodes()
                    .iter()
                    .filter(|n| {
                        matches!(n, Node::IntermediateThrowEvent {
                            kind: ThrowKind::Link,
                            reference,
                            ..
                        } if reference.as_deref().unwrap_or("") == link_name)
                    })
                    .map(Node::id),
            ),
            _ => {}
        }
        for node in from {
            if node != join && before.insert(node.to_string()) {
                queue.push(node.to_string());
            }
        }
    }
    before
}

/// Whether a token can ever wait at a converging gateway of `process`.
fn has_converging_join(process: &ProcessDefinition) -> bool {
    process.nodes().iter().any(|n| {
        matches!(
            n,
            Node::ParallelGateway { .. }
                | Node::InclusiveGateway { .. }
                | Node::ComplexGateway { .. }
        ) && process.incoming(n.id()).len() > 1
    })
}

/// The nodes the sequence flows of `id` lead to.
fn targets_of<'p>(process: &'p ProcessDefinition, id: &str) -> Vec<&'p str> {
    process
        .outgoing(id)
        .iter()
        .map(|f| f.target_ref.as_str())
        .collect()
}

/// In the reconstruction walk: something behind `join` was reached in an earlier pass. Follows the
/// join's flows through the nodes that leave no record.
fn went_on(state: &ExecutionState<'_>, join: &str) -> bool {
    let process = state.process;
    let mut seen: HashSet<&str> = HashSet::new();
    let mut queue = targets_of(process, join);
    while let Some(id) = queue.pop() {
        if !seen.insert(id) {
            continue;
        }
        if state.prior_completed.contains(id)
            || state.prior_waiting.contains(id)
            || state.resume_entry.as_deref() == Some(id)
        {
            return true;
        }
        // A node that failed or escalated was reached, and only its boundary is recorded.
        let caught = process.nodes().iter().any(|n| {
            matches!(n, Node::BoundaryEvent { kind, attached_to_ref, .. }
                if attached_to_ref == id && *kind != BoundaryKind::Compensation)
                && state.prior_completed.contains(n.id())
        });
        if caught {
            return true;
        }
        match process.node(id) {
            Ok(
                Node::ExclusiveGateway { .. }
                | Node::InclusiveGateway { .. }
                | Node::ParallelGateway { .. }
                | Node::ComplexGateway { .. }
                | Node::EventBasedGateway { .. }
                | Node::LinkCatchEvent { .. },
            ) => queue.extend(targets_of(process, id)),
            Ok(Node::IntermediateThrowEvent {
                kind, reference, ..
            }) => match kind {
                ThrowKind::Link => queue.extend(process.nodes().iter().filter_map(|n| match n {
                    Node::LinkCatchEvent { id, link_name, .. }
                        if reference.as_deref().unwrap_or("") == link_name =>
                    {
                        Some(id.as_str())
                    }
                    _ => None,
                })),
                ThrowKind::Escalation => {
                    if !fired_beside(state, reference.as_deref()).is_empty() {
                        return true;
                    }
                    queue.extend(targets_of(process, id));
                }
                _ => queue.extend(targets_of(process, id)),
            },
            Ok(node) => {
                // An escalation end event a boundary beside it fired for was reached.
                if let Some(thrown) = escalation_thrown_by(node) {
                    if !fired_beside(state, Some(thrown)).is_empty() {
                        return true;
                    }
                }
            }
            _ => {}
        }
    }
    false
}

/// The escalation code `node` throws, when it is an escalation throw or end event.
fn escalation_thrown_by(node: &Node) -> Option<&str> {
    match node {
        Node::IntermediateThrowEvent {
            kind: ThrowKind::Escalation,
            reference,
            ..
        }
        | Node::EndEvent {
            throws:
                Some(EndThrow {
                    kind: ThrowKind::Escalation,
                    reference,
                    ..
                }),
            ..
        } => Some(reference.as_deref().unwrap_or("")),
        _ => None,
    }
}

/// The interrupting error boundary in `process` that catches the signal, if any.
fn find_error_boundary(process: &ProcessDefinition, source: &str, code: &str) -> Option<String> {
    for n in process.nodes() {
        if let Node::BoundaryEvent {
            id,
            kind: BoundaryKind::Error,
            attached_to_ref,
            error_code,
            ..
        } = n
        {
            if attached_to_ref == source {
                let matches = error_code.as_deref().map(|c| c == code).unwrap_or(true);
                if matches {
                    return Some(id.clone());
                }
            }
        }
    }
    None
}

/// The error-triggered event sub-process in `process` that catches the code, if any.
fn find_error_event_sub_process(process: &ProcessDefinition, code: &str) -> Option<String> {
    for n in process.nodes() {
        if let Node::EventSubProcess { id, error_code, .. } = n {
            let matches = error_code.as_deref().map(|c| c == code).unwrap_or(true);
            if matches {
                return Some(id.clone());
            }
        }
    }
    None
}

/// The process variable a channel call's caught failure is readable under: a context of `code`
/// (what the boundary matched), `message` (the reason) and `node` (the call's task id).
pub const CALL_FAILURE_VARIABLE: &str = "callFailure";

/// Whether a permanent failure `code` of the channel-call task `node_id` is caught: by a boundary
/// on the task, or by an error event sub-process of the process. Channel calls only exist at the
/// top level of a process (the loader refuses them inside a sub-process), so there is no further
/// enclosing scope to look in.
pub fn channel_call_failure_is_caught(
    process: &ProcessDefinition,
    node_id: &str,
    code: &str,
) -> bool {
    find_error_boundary(process, node_id, code).is_some()
        || find_error_event_sub_process(process, code).is_some()
}

/// Leave a channel call's failure where the flow's catching path can read it.
fn record_call_failure(node_id: &str, code: &str, reason: &str, state: &ExecutionState<'_>) {
    let text = |value: &str| FeelValue::String(value.to_string());
    let failure = BTreeMap::from([
        ("code".to_string(), text(code)),
        ("message".to_string(), text(reason)),
        ("node".to_string(), text(node_id)),
    ]);
    state
        .ctx
        .borrow_mut()
        .variables
        .insert(CALL_FAILURE_VARIABLE, FeelValue::Map(failure));
}

/// Each activity with a compensation boundary, and that boundary.
fn compensation_boundaries(process: &ProcessDefinition) -> HashMap<&str, &str> {
    process
        .nodes()
        .iter()
        .filter_map(|n| match n {
            Node::BoundaryEvent {
                id,
                kind: BoundaryKind::Compensation,
                attached_to_ref,
                ..
            } => Some((attached_to_ref.as_str(), id.as_str())),
            _ => None,
        })
        .collect()
}

/// The completions still to compensate, latest first, as (activity, compensation boundary).
/// `history` lists completions in order; a boundary in it stands for one completion of its
/// activity that was compensated, so of an activity's completions the latest ones are open.
fn open_compensations(
    process: &ProcessDefinition,
    history: &[String],
    only: Option<&str>,
) -> Vec<(String, String)> {
    let mut open: Vec<(usize, &str, &str)> = Vec::new();
    for (activity, boundary) in compensation_boundaries(process) {
        if only.is_some_and(|only| only != activity) {
            continue;
        }
        let at: Vec<usize> = (0..history.len())
            .filter(|i| history[*i] == activity)
            .collect();
        let compensated = history.iter().filter(|id| *id == boundary).count();
        let left = at.len().saturating_sub(compensated);
        open.extend(
            at[at.len() - left..]
                .iter()
                .map(|i| (*i, activity, boundary)),
        );
    }
    open.sort_by_key(|(at, _, _)| std::cmp::Reverse(*at));
    open.into_iter()
        .map(|(_, activity, boundary)| (activity.to_string(), boundary.to_string()))
        .collect()
}

/// The history to store: prior and new completions in order. An id is kept once, except
/// activities with a compensation boundary and those boundaries, which are kept each time they
/// occur.
fn merge_completed(process: &ProcessDefinition, prior: &[String], pass: &[String]) -> Vec<String> {
    let counted: HashSet<&str> = compensation_boundaries(process)
        .into_iter()
        .flat_map(|(activity, boundary)| [activity, boundary])
        .collect();
    let mut seen: HashSet<&str> = HashSet::new();
    prior
        .iter()
        .chain(pass)
        .filter(|id| counted.contains(id.as_str()) || seen.insert(id.as_str()))
        .cloned()
        .collect()
}

/// True for a node that completes an activity: a task, a call activity, a sub-process of any
/// kind, or a looped one of these.
fn is_activity(node: &Node) -> bool {
    matches!(
        node,
        Node::ServiceTask { .. }
            | Node::DataTask { .. }
            | Node::ScriptTask { .. }
            | Node::BusinessRuleTask { .. }
            | Node::SendTask { .. }
            | Node::ManualTask { .. }
            | Node::UserTask { .. }
            | Node::ReceiveTask { .. }
            | Node::CallActivity { .. }
            | Node::SubProcess { .. }
            | Node::TransactionSubProcess { .. }
            | Node::AdHocSubProcess { .. }
            | Node::MultiInstance { .. }
            | Node::StandardLoop { .. }
    )
}

/// The nodes an ad-hoc sub-process puts a token on, in the order it does: those without an
/// incoming flow. Boundary events, event sub-processes, link catch events and activities marked
/// `isForCompensation` are each reached in a way of their own. A node leads to the targets of its
/// flows, and a link throw to the link catch of the same name. What nothing leads to and yet has
/// an incoming flow lies on a closed circle: its first node in document order starts too. A link
/// catch that no throw names, and what lies behind it, never runs.
fn ad_hoc_start_nodes(inner: &ProcessDefinition) -> Vec<String> {
    let link_name = |node: &Node| match node {
        Node::IntermediateThrowEvent {
            kind: ThrowKind::Link,
            reference,
            ..
        } => reference.clone(),
        _ => None,
    };
    let catches: Vec<(&str, &str)> = inner
        .nodes()
        .iter()
        .filter_map(|n| match n {
            Node::LinkCatchEvent { id, link_name, .. } => Some((id.as_str(), link_name.as_str())),
            _ => None,
        })
        .collect();
    // Everything a token at one of `from` can get to, `from` included.
    let reach = |from: Vec<String>, seen: &mut HashSet<String>| {
        let mut queue = from;
        while let Some(id) = queue.pop() {
            if !seen.insert(id.clone()) {
                continue;
            }
            queue.extend(inner.outgoing(&id).iter().map(|f| f.target_ref.clone()));
            if let Ok(node) = inner.node(&id) {
                if let Some(name) = link_name(node) {
                    queue.extend(
                        catches
                            .iter()
                            .filter(|(_, caught)| *caught == name)
                            .map(|(id, _)| id.to_string()),
                    );
                }
            }
        }
    };
    let marked = |id: &str| inner.compensation_activities.iter().any(|m| m == id);
    let mut starts: Vec<String> = inner
        .nodes()
        .iter()
        .filter(|n| {
            !matches!(
                n,
                Node::BoundaryEvent { .. }
                    | Node::EventSubProcess { .. }
                    | Node::LinkCatchEvent { .. }
            ) && !marked(n.id())
                && inner.incoming(n.id()).is_empty()
        })
        .map(|n| n.id().to_string())
        .collect();

    let mut reached = HashSet::new();
    let boundaries = inner
        .nodes()
        .iter()
        .filter(|n| matches!(n, Node::BoundaryEvent { .. }))
        .map(|n| n.id().to_string());
    reach(
        starts.iter().cloned().chain(boundaries).collect(),
        &mut reached,
    );

    let thrown: HashSet<String> = inner.nodes().iter().filter_map(link_name).collect();
    let catches_that = |named: bool| {
        catches
            .iter()
            .filter(|(_, name)| thrown.contains(*name) == named)
            .map(|(id, _)| id.to_string())
            .collect::<Vec<_>>()
    };
    let mut never = HashSet::new();
    reach(catches_that(false), &mut never);
    let mut behind_a_throw = HashSet::new();
    reach(catches_that(true), &mut behind_a_throw);

    loop {
        let unreached: Vec<&str> = inner
            .nodes()
            .iter()
            .filter(|n| {
                (is_activity(n)
                    || matches!(
                        n,
                        Node::ExclusiveGateway { .. }
                            | Node::InclusiveGateway { .. }
                            | Node::ParallelGateway { .. }
                            | Node::ComplexGateway { .. }
                            | Node::EventBasedGateway { .. }
                            | Node::IntermediateThrowEvent { .. }
                    ))
                    && !marked(n.id())
                    && !reached.contains(n.id())
                    && !never.contains(n.id())
            })
            .map(Node::id)
            .collect();
        // What lies behind a link throw is reached through it, once its circle has started.
        let Some(next) = unreached
            .iter()
            .find(|id| !behind_a_throw.contains(**id))
            .or_else(|| unreached.first())
        else {
            return starts;
        };
        starts.push(next.to_string());
        reach(vec![next.to_string()], &mut reached);
    }
}

fn send_as_reply(sb: &SendBinding, destination: Option<String>) -> ReplyBinding {
    ReplyBinding {
        mode: sb.mode,
        destination,
        codec: sb.codec.clone(),
        content_type: sb.content_type.clone(),
        required: true,
        ce_type: sb.ce_type.clone(),
        ce_source: sb.ce_source.clone(),
        ce_subject: sb.ce_subject.clone(),
        ce_data_content_type: sb.ce_data_content_type.clone(),
        auth: sb.auth,
        auth_secret_ref: sb.auth_secret_ref.clone(),
        auth_header: sb.auth_header.clone(),
        message_type: sb.message_type.clone(),
        continue_after: false,
        status: None,
        headers: sb.headers.clone(),
    }
}

fn auth_scheme_name(scheme: sutra_bpmn::qbindings::OutboundAuthScheme) -> &'static str {
    use sutra_bpmn::qbindings::OutboundAuthScheme;
    match scheme {
        OutboundAuthScheme::Mtls => "mtls",
        OutboundAuthScheme::Bearer => "bearer",
        OutboundAuthScheme::Apikey => "apikey",
    }
}

/// The BPMN node-type string used in [`TokenEvent`]s (the canonical node-type mapping).
fn node_type(node: &Node) -> &'static str {
    match node {
        Node::StartEvent { .. } => "startEvent",
        Node::EndEvent { .. } => "endEvent",
        Node::TerminateEndEvent { .. } => "terminateEndEvent",
        Node::ErrorEvent { .. } => "errorEndEvent",
        Node::IntermediateThrowEvent { .. } => "intermediateThrowEvent",
        Node::MessageCatchEvent { .. } => "intermediateCatchEvent",
        Node::ReceiveTask { .. } => "receiveTask",
        Node::EventBasedGateway { .. } => "eventBasedGateway",
        Node::TimerCatchEvent { .. } => "intermediateCatchEvent",
        Node::LinkCatchEvent { .. } => "intermediateCatchEvent",
        Node::BoundaryEvent { .. } => "boundaryEvent",
        Node::ServiceTask { .. } => "serviceTask",
        Node::DataTask { .. } => "serviceTask",
        Node::ScriptTask { .. } => "scriptTask",
        Node::BusinessRuleTask { .. } => "businessRuleTask",
        Node::ManualTask { .. } => "manualTask",
        Node::SendTask { .. } => "sendTask",
        Node::UserTask { .. } => "userTask",
        Node::CallActivity { .. } => "callActivity",
        Node::SubProcess { .. } => "subProcess",
        Node::TransactionSubProcess { .. } => "transaction",
        Node::AdHocSubProcess { .. } => "adHocSubProcess",
        Node::EventSubProcess { .. } => "eventSubProcess",
        Node::CancelEndEvent { .. } => "cancelEndEvent",
        Node::ExclusiveGateway { .. } => "exclusiveGateway",
        Node::InclusiveGateway { .. } => "inclusiveGateway",
        Node::ParallelGateway { .. } => "parallelGateway",
        Node::ComplexGateway { .. } => "complexGateway",
        Node::MultiInstance { .. } => "multiInstance",
        Node::StandardLoop { .. } => "standardLoop",
    }
}

/// B1 — render the current variable context as a JSON object with every `@sensitive`-declared
/// variable's value masked by [`sutra_bpmn::REDACTED_PLACEHOLDER`]. Whether to capture a payload at
/// all is the PROCESS's `<q:audit capture>` level, decided by [`TokenExecutor::resolve_token_audit`];
/// this only renders. Captured at node ENTRY (input context); leave-time capture is a future
/// refinement.
fn redacted_variable_snapshot(state: &ExecutionState<'_>) -> (String, Vec<MaskedItem>) {
    let mut masked = Vec::new();
    let sensitive: HashSet<&str> = state
        .process
        .declared_variables
        .iter()
        .filter(|d| d.sensitive)
        .map(|d| d.name.as_str())
        .collect();
    let ctx = state.ctx.borrow();
    let mut obj = serde_json::Map::new();
    for (name, value) in ctx.variables.iter() {
        // `<v>.redacted` companions are the DLP projection intake stored — surfaced IN PLACE OF
        // the raw `<v>` below, never on their own line (the raw payload must not leak). Their
        // lists become the record's list.
        if sutra_bpmn::is_companion_name(name) {
            continue;
        }
        let companion = format!("{name}{}", sutra_bpmn::REDACTION_COMPANION_SUFFIX);
        let rendered = if sensitive.contains(name) {
            masked.push(named_item(
                MaskedPart::Payload,
                name,
                REDACT_SENSITIVE_VARIABLE,
            ));
            serde_json::Value::String(sutra_bpmn::REDACTED_PLACEHOLDER.to_string())
        } else if let Some(projection) = ctx.variables.get(&companion) {
            // Redaction-controlled: show the masked projection, not the raw payload.
            let list = format!("{name}{}", sutra_bpmn::REDACTION_LIST_SUFFIX);
            masked.extend(masked_items_of_list(
                MaskedPart::Payload,
                name,
                ctx.variables.get(&list).unwrap_or(&FeelValue::Null),
            ));
            feel_to_json(projection)
        } else {
            feel_to_json(value)
        };
        obj.insert(name.to_string(), rendered);
    }
    (serde_json::Value::Object(obj).to_string(), masked)
}

/// [`redacted_variable_snapshot`] with every variable as it is, for the records written while
/// redaction is off. The companions (masked projections and their lists) are left out.
fn clear_variable_snapshot(state: &ExecutionState<'_>) -> String {
    let ctx = state.ctx.borrow();
    let obj: serde_json::Map<String, serde_json::Value> = ctx
        .variables
        .iter()
        .filter(|(name, _)| !sutra_bpmn::is_companion_name(name))
        .map(|(name, value)| (name.to_string(), feel_to_json(value)))
        .collect();
    serde_json::Value::Object(obj).to_string()
}

/// How deep [`media_reference_snapshot`] looks inside a variable's value.
const MEDIA_REFERENCE_DEPTH: usize = 4;

/// The `capture="media"` audit payload: `{"media": [<reference>, …]}` — every media reference
/// among the instance's variables, or `None` when there is none (the event then carries the
/// metadata-level `{}`). A reference is an object with `kind: "media"` and string `uri` and
/// `sha256` (what a recording transport reports, e.g. on a call's hang-up); it is copied as
/// is, so it never holds the media itself. `@sensitive` variables are skipped; a reference
/// found twice is listed once.
fn media_reference_snapshot(state: &ExecutionState<'_>) -> Option<String> {
    let sensitive: HashSet<&str> = state
        .process
        .declared_variables
        .iter()
        .filter(|d| d.sensitive)
        .map(|d| d.name.as_str())
        .collect();
    let ctx = state.ctx.borrow();
    let mut found: Vec<serde_json::Value> = Vec::new();
    for (name, value) in ctx.variables.iter() {
        if sensitive.contains(name) || sutra_bpmn::is_companion_name(name) {
            continue;
        }
        collect_media_references(&feel_to_json(value), MEDIA_REFERENCE_DEPTH, &mut found);
    }
    if found.is_empty() {
        return None;
    }
    Some(serde_json::json!({ "media": found }).to_string())
}

fn is_media_reference(value: &serde_json::Value) -> bool {
    value.get("kind").and_then(|k| k.as_str()) == Some("media")
        && value.get("uri").is_some_and(|u| u.is_string())
        && value.get("sha256").is_some_and(|h| h.is_string())
}

fn collect_media_references(
    value: &serde_json::Value,
    depth: usize,
    found: &mut Vec<serde_json::Value>,
) {
    if is_media_reference(value) {
        if !found.contains(value) {
            found.push(value.clone());
        }
        return;
    }
    if depth == 0 {
        return;
    }
    match value {
        serde_json::Value::Object(map) => {
            for nested in map.values() {
                collect_media_references(nested, depth - 1, found);
            }
        }
        serde_json::Value::Array(items) => {
            for nested in items {
                collect_media_references(nested, depth - 1, found);
            }
        }
        _ => {}
    }
}

/// Leave a transaction by committing it. The outermost one commits and releases the open store
/// transaction(s); one inside it only releases its savepoints, and the outer one decides. Returns
/// the first backend failure — the caller fails the instance closed rather than replying success
/// on an uncommitted write.
async fn commit_store_tx(state: &mut ExecutionState<'_>) -> Option<String> {
    if let Some(scope) = state.store_tx.as_mut().filter(|scope| scope.depth > 1) {
        let level = scope.depth - 1;
        for ((_, store), open) in &mut scope.open {
            if open.savepoints != level {
                continue;
            }
            if let Err(err) = open.tx.release_savepoint(level).await {
                return Some(format!(
                    "release of a savepoint on store '{store}' failed: {err}"
                ));
            }
            open.savepoints -= 1;
        }
        scope.depth -= 1;
        return None;
    }
    let mut first_error = None;
    if let Some(scope) = state.store_tx.take() {
        for ((_, store), open) in &scope.open {
            // Commit is async + typed; a backend failure is the first Err (fail-closed).
            if let Err(err) = open.tx.commit().await {
                if first_error.is_none() {
                    first_error = Some(format!("commit of store '{store}' failed: {err}"));
                }
            }
        }
    }
    first_error
}

/// A durable-store backend failure surfaced as a fatal diagnostic (fail-closed — never
/// reply success on a lost read/write).
/// A store operation failed: the instance fails closed with the backend's own code when it has
/// one (an edited, already-applied migration is `SUTRA.RUNTIME.DATASTORE.MIGRATION_CHECKSUM`),
/// otherwise `SUTRA.RUNTIME.UNEXPECTED`. A coded failure is also logged, without the key, because
/// a dead-lettered message's log line carries only the code.
fn store_op_failed(
    masking: &Masking<'_>,
    store: &str,
    key: &str,
    node_id: &str,
    op: &str,
    err: &StoreError,
) -> Signal {
    let code = err.code().unwrap_or(codes::RUNTIME_UNEXPECTED);
    let (text, redaction_off, codes_off) = masking.line(err.message());
    if code == codes::RUNTIME_DATASTORE_UNAVAILABLE {
        tracing::warn!(
            code = %code,
            store = %store,
            node = %node_id,
            op = %op,
            sutra.redaction_off = redaction_off,
            sutra.redaction_off.codes = codes_off,
            "data store unreachable; the step is not committed and the delivery is refused for a \
             retry: {}",
            text
        );
    } else if err.code().is_some() {
        tracing::error!(
            code = %code,
            store = %store,
            node = %node_id,
            op = %op,
            sutra.redaction_off = redaction_off,
            sutra.redaction_off.codes = codes_off,
            "data store refused the operation: {}",
            text
        );
    }
    fatal_diag(
        code,
        format!("Data task '{node_id}' {op} on store '{store}'[{key}] failed: {err}"),
    )
}

/// Leave a transaction by undoing it. The outermost one rolls back and releases the open store
/// transaction(s); one inside it goes back to its savepoints, and the outer transaction stays
/// usable. A failure to do that is returned: the outer transaction then cannot go on. No-op
/// after a commit.
async fn rollback_store_tx(state: &mut ExecutionState<'_>) -> Result<(), String> {
    if let Some(scope) = state.store_tx.as_mut().filter(|scope| scope.depth > 1) {
        let level = scope.depth - 1;
        for ((_, store), open) in &mut scope.open {
            if open.savepoints != level {
                continue;
            }
            open.savepoints -= 1;
            open.tx.rollback_to_savepoint(level).await.map_err(|err| {
                format!("rollback to a savepoint on store '{store}' failed: {err}")
            })?;
        }
        scope.depth -= 1;
        return Ok(());
    }
    if let Some(scope) = state.store_tx.take() {
        for open in scope.open.values() {
            let _ = open.tx.rollback().await;
        }
    }
    Ok(())
}

/// Random UUID v4 (`getrandom`-seeded), formatted 8-4-4-4-12 lowercase hex.
fn new_uuid() -> String {
    let mut b = [0u8; 16];
    getrandom::getrandom(&mut b).expect("OS entropy source");
    b[6] = (b[6] & 0x0f) | 0x40;
    b[8] = (b[8] & 0x3f) | 0x80;
    let hex: String = b.iter().map(|byte| format!("{byte:02x}")).collect();
    format!(
        "{}-{}-{}-{}-{}",
        &hex[0..8],
        &hex[8..12],
        &hex[12..16],
        &hex[16..20],
        &hex[20..32]
    )
}

/// Default `now` render-context supplier — ISO-8601 UTC offset date-time.
fn now_utc() -> String {
    time::OffsetDateTime::now_utc()
        .format(&time::format_description::well_known::Rfc3339)
        .unwrap_or_default()
}

#[cfg(test)]
mod tests {
    use super::*;

    const MODEL: &str = r#"<?xml version="1.0"?>
<bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL">
  <bpmn:process id="p">
    <bpmn:startEvent id="S"/>
    <bpmn:manualTask id="A"/>
    <bpmn:boundaryEvent id="BA" attachedToRef="A"><bpmn:compensateEventDefinition/></bpmn:boundaryEvent>
    <bpmn:manualTask id="B"/>
    <bpmn:boundaryEvent id="BB" attachedToRef="B"><bpmn:compensateEventDefinition/></bpmn:boundaryEvent>
    <bpmn:manualTask id="C"/>
    <bpmn:endEvent id="E"/>
    <bpmn:sequenceFlow id="f1" sourceRef="S" targetRef="A"/>
    <bpmn:sequenceFlow id="f2" sourceRef="A" targetRef="B"/>
    <bpmn:sequenceFlow id="f3" sourceRef="B" targetRef="C"/>
    <bpmn:sequenceFlow id="f4" sourceRef="C" targetRef="E"/>
  </bpmn:process>
</bpmn:definitions>"#;

    fn process(model: &str) -> ProcessDefinition {
        sutra_bpmn::BpmnModelLoader::new()
            .load(model.as_bytes())
            .expect("loads")
            .process("p")
            .expect("process")
            .clone()
    }

    fn ids(list: &[&str]) -> Vec<String> {
        list.iter().map(|id| id.to_string()).collect()
    }

    #[test]
    fn a_history_without_compensation_is_stored_as_before() {
        let plain = process(&MODEL.replace(
            "<bpmn:compensateEventDefinition/>",
            "<bpmn:errorEventDefinition/>",
        ));
        let prior = ids(&["S", "A", "B", "A"]);
        let pass = ids(&["C", "B", "C"]);
        assert_eq!(
            merge_completed(&plain, &prior, &pass),
            ids(&["S", "A", "B", "C"])
        );
        assert_eq!(
            merge_completed(&process(MODEL), &prior, &ids(&["BA", "C", "BA", "C"])),
            ids(&["S", "A", "B", "A", "BA", "C", "BA"])
        );
    }

    #[test]
    fn open_compensations_are_the_latest_uncompensated_ones() {
        let process = process(MODEL);
        let pair = |activity: &str, boundary: &str| (activity.to_string(), boundary.to_string());
        // Two completions of A, the first of them compensated before the second.
        let history = ids(&["A", "BA", "A", "B", "C"]);
        assert_eq!(
            open_compensations(&process, &history, None),
            [pair("B", "BB"), pair("A", "BA")]
        );
        let history = ids(&["A", "B", "A", "BA", "BA", "A"]);
        assert_eq!(
            open_compensations(&process, &history, None),
            [pair("A", "BA"), pair("B", "BB")]
        );
        assert_eq!(
            open_compensations(&process, &history, Some("B")),
            [pair("B", "BB")]
        );
        assert!(open_compensations(&process, &history, Some("C")).is_empty());
    }

    #[test]
    fn a_sensitive_variable_has_one_entry() {
        let declared = process(&MODEL.replace(
            r#"<bpmn:process id="p">"#,
            r#"<bpmn:process id="p">
    <bpmn:extensionElements><q:variables xmlns:q="urn:sutra:q:1.0">
      <q:variable name="secret" sensitive="true"/>
    </q:variables></bpmn:extensionElements>"#,
        ));
        let span = MaskedSpan {
            path: "/a-key".to_string(),
            code: "ACME.REDACT.ID".to_string(),
            redactor: Some("acme-id".to_string()),
            undeclared: false,
        };
        let variables: Variables = [
            ("secret".to_string(), FeelValue::String("S-1".to_string())),
            (
                "secret.redacted".to_string(),
                FeelValue::String("[REDACTED]".to_string()),
            ),
            (
                "secret.redactions".to_string(),
                redaction_list(std::slice::from_ref(&span)),
            ),
        ]
        .into_iter()
        .collect();
        let ctx = Rc::new(RefCell::new(InnerCtx {
            deployment: DeploymentId::unresolved(),
            labels: BTreeMap::new(),
            instance_id: "i".to_string(),
            module_id: "p".to_string(),
            module_version: String::new(),
            simulation: false,
            variables,
            failure_masked: Vec::new(),
        }));
        let state = ExecutionState::new(
            &declared,
            DeploymentId::unresolved(),
            BTreeMap::new(),
            "i".to_string(),
            ctx,
        );
        let (payload, masked) = redacted_variable_snapshot(&state);
        assert_eq!(payload, r#"{"secret":"***REDACTED***"}"#);
        assert_eq!(
            masked,
            [named_item(
                MaskedPart::Payload,
                "secret",
                REDACT_SENSITIVE_VARIABLE
            )]
        );
    }
}
