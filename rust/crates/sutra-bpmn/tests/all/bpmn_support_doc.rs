//! The BPMN element-support matrix — and the golden it renders to
//! `rust/crates/sutra-bpmn/bpmn-support.md`.
//!
//! Why this lives in a test rather than a generator binary: the interesting property is not
//! "regenerate a page", it is "the page cannot silently fall behind the engine". Three
//! exhaustive `match`es give that at COMPILE time —
//!
//! * [`kind_of`] must name every [`Node`] variant, so a new node kind will not build until it
//!   is classified here;
//! * [`NodeKind::next`] chains the kinds into [`all_kinds`], so a new [`NodeKind`] will not
//!   build until it takes a place in the rendered order;
//! * [`row`] must describe every [`NodeKind`], so it cannot be listed without a description.
//!
//! — and the golden comparison below turns "someone changed a description" into a test
//! failure rather than a stale document. Re-bless after an intentional change with:
//!
//! ```text
//! SUTRA_BLESS=1 cargo test -p sutra-bpmn --test all bpmn_support_doc
//! ```
//!
//! The wait-state column is not merely asserted, it is CHECKED: [`wait_state_column_matches_engine`]
//! constructs the cheap-to-build variants and compares the column against the real
//! [`Node::is_wait_state`].

use std::path::PathBuf;

use sutra_bpmn::codes;
use sutra_bpmn::model::{BoundaryKind, DataMapping, ThrowKind};
use sutra_bpmn::{Node, TimerDefinition};

// ---------------------------------------------------------------------------
// The kind taxonomy
// ---------------------------------------------------------------------------

/// One entry per [`Node`] variant. Field-less, so it can be enumerated and rendered.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum NodeKind {
    StartEvent,
    EndEvent,
    TerminateEndEvent,
    ErrorEvent,
    CancelEndEvent,
    IntermediateThrowEvent,
    LinkCatchEvent,
    MessageCatchEvent,
    TimerCatchEvent,
    BoundaryEvent,
    ServiceTask,
    DataTask,
    ScriptTask,
    ManualTask,
    ReceiveTask,
    SendTask,
    BusinessRuleTask,
    UserTask,
    CallActivity,
    SubProcess,
    TransactionSubProcess,
    AdHocSubProcess,
    EventSubProcess,
    EventBasedGateway,
    ExclusiveGateway,
    InclusiveGateway,
    ParallelGateway,
    ComplexGateway,
    MultiInstance,
    StandardLoop,
}

/// Classify a live node. Exhaustive on purpose: a new [`Node`] variant breaks this build.
fn kind_of(node: &Node) -> NodeKind {
    match node {
        Node::StartEvent { .. } => NodeKind::StartEvent,
        Node::EndEvent { .. } => NodeKind::EndEvent,
        Node::TerminateEndEvent { .. } => NodeKind::TerminateEndEvent,
        Node::ErrorEvent { .. } => NodeKind::ErrorEvent,
        Node::CancelEndEvent { .. } => NodeKind::CancelEndEvent,
        Node::IntermediateThrowEvent { .. } => NodeKind::IntermediateThrowEvent,
        Node::LinkCatchEvent { .. } => NodeKind::LinkCatchEvent,
        Node::MessageCatchEvent { .. } => NodeKind::MessageCatchEvent,
        Node::TimerCatchEvent { .. } => NodeKind::TimerCatchEvent,
        Node::BoundaryEvent { .. } => NodeKind::BoundaryEvent,
        Node::ServiceTask { .. } => NodeKind::ServiceTask,
        Node::DataTask { .. } => NodeKind::DataTask,
        Node::ScriptTask { .. } => NodeKind::ScriptTask,
        Node::ManualTask { .. } => NodeKind::ManualTask,
        Node::ReceiveTask { .. } => NodeKind::ReceiveTask,
        Node::SendTask { .. } => NodeKind::SendTask,
        Node::BusinessRuleTask { .. } => NodeKind::BusinessRuleTask,
        Node::UserTask { .. } => NodeKind::UserTask,
        Node::CallActivity { .. } => NodeKind::CallActivity,
        Node::SubProcess { .. } => NodeKind::SubProcess,
        Node::TransactionSubProcess { .. } => NodeKind::TransactionSubProcess,
        Node::AdHocSubProcess { .. } => NodeKind::AdHocSubProcess,
        Node::EventSubProcess { .. } => NodeKind::EventSubProcess,
        Node::EventBasedGateway { .. } => NodeKind::EventBasedGateway,
        Node::ExclusiveGateway { .. } => NodeKind::ExclusiveGateway,
        Node::InclusiveGateway { .. } => NodeKind::InclusiveGateway,
        Node::ParallelGateway { .. } => NodeKind::ParallelGateway,
        Node::ComplexGateway { .. } => NodeKind::ComplexGateway,
        Node::MultiInstance { .. } => NodeKind::MultiInstance,
        Node::StandardLoop { .. } => NodeKind::StandardLoop,
    }
}

impl NodeKind {
    /// Render order, as a chain. This is what makes [`all_kinds`] provably complete: the match
    /// is exhaustive, so a new variant cannot be added without being linked into the chain.
    /// (A `const ALL: &[NodeKind]` array would compile happily while missing an entry.)
    fn next(self) -> Option<NodeKind> {
        use NodeKind::*;
        Some(match self {
            StartEvent => EndEvent,
            EndEvent => TerminateEndEvent,
            TerminateEndEvent => ErrorEvent,
            ErrorEvent => CancelEndEvent,
            CancelEndEvent => IntermediateThrowEvent,
            IntermediateThrowEvent => LinkCatchEvent,
            LinkCatchEvent => MessageCatchEvent,
            MessageCatchEvent => TimerCatchEvent,
            TimerCatchEvent => BoundaryEvent,
            BoundaryEvent => ServiceTask,
            ServiceTask => DataTask,
            DataTask => ScriptTask,
            ScriptTask => ManualTask,
            ManualTask => ReceiveTask,
            ReceiveTask => SendTask,
            SendTask => BusinessRuleTask,
            BusinessRuleTask => UserTask,
            UserTask => CallActivity,
            CallActivity => SubProcess,
            SubProcess => TransactionSubProcess,
            TransactionSubProcess => AdHocSubProcess,
            AdHocSubProcess => EventSubProcess,
            EventSubProcess => EventBasedGateway,
            EventBasedGateway => ExclusiveGateway,
            ExclusiveGateway => InclusiveGateway,
            InclusiveGateway => ParallelGateway,
            ParallelGateway => ComplexGateway,
            ComplexGateway => MultiInstance,
            MultiInstance => StandardLoop,
            StandardLoop => return None,
        })
    }
}

fn all_kinds() -> Vec<NodeKind> {
    let mut out = vec![NodeKind::StartEvent];
    while let Some(next) = out.last().expect("seeded above").next() {
        out.push(next);
    }
    out
}

// ---------------------------------------------------------------------------
// The rows
// ---------------------------------------------------------------------------

/// Whether a token parks at this node — the stateful surface that makes a process ineligible
/// for `execute_sync`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Wait {
    /// Never parks.
    No,
    /// Always parks.
    Yes,
    /// Parks only in the stated case.
    Sometimes(&'static str),
    /// Parks iff the wrapped/inner flow does.
    Inherited,
}

impl Wait {
    fn cell(self) -> String {
        match self {
            Wait::No => "no".to_string(),
            Wait::Yes => "**yes**".to_string(),
            Wait::Sometimes(when) => format!("**when** {when}"),
            Wait::Inherited => "inherited".to_string(),
        }
    }
}

struct Row {
    /// The BPMN 2.0 XML that produces this node.
    xml: &'static str,
    /// The `Node` variant it loads into.
    variant: &'static str,
    wait: Wait,
    notes: &'static str,
}

/// Describe every kind. Exhaustive: a new [`NodeKind`] breaks this build.
fn row(kind: NodeKind) -> Row {
    use NodeKind::*;
    match kind {
        StartEvent => Row {
            xml: "`<startEvent>` (± `<timerEventDefinition>`)",
            variant: "StartEvent",
            wait: Wait::No,
            notes: "The process entry point. Triggered EITHER by an inbound message on one of its \
                    `<q:source channel>` channels OR by a timer schedule — never both; a start \
                    declaring both trigger contracts is rejected at load. A timer start arms a \
                    durable schedule row at activation and fires with EMPTY variables; its \
                    timer may be a FEEL expression over `config.<key>` only, resolved then.",
        },
        EndEvent => Row {
            xml: "`<endEvent>`",
            variant: "EndEvent",
            wait: Wait::No,
            notes: "Ends this token's path; other live tokens keep running. With a compensation, \
                    message, signal or escalation definition it throws first (the rows below the \
                    table).",
        },
        TerminateEndEvent => Row {
            xml: "`<endEvent>` + `<terminateEventDefinition>`",
            variant: "TerminateEndEvent",
            wait: Wait::No,
            notes: "Ends the whole instance, not just this token.",
        },
        ErrorEvent => Row {
            xml: "`<endEvent>` + `<errorEventDefinition>`",
            variant: "ErrorEvent",
            wait: Wait::No,
            notes: "Throws a BPMN error for a boundary / event sub-process to catch. An empty \
                    code means \"any error\".",
        },
        CancelEndEvent => Row {
            xml: "`<endEvent>` + `<cancelEventDefinition>`",
            variant: "CancelEndEvent",
            wait: Wait::No,
            notes: "Valid only inside a `<transaction>` — rolls its store transaction back.",
        },
        IntermediateThrowEvent => Row {
            xml: "`<intermediateThrowEvent>` / `<implicitThrowEvent>`",
            variant: "IntermediateThrowEvent",
            wait: Wait::No,
            notes: "Emit-and-continue. `ThrowKind` selects the flavour: none, compensate, \
                    message, signal, escalation, link. A message throw requires `<q:send>`.",
        },
        LinkCatchEvent => Row {
            xml: "`<intermediateCatchEvent>` + `<linkEventDefinition>`",
            variant: "LinkCatchEvent",
            wait: Wait::No,
            notes: "The synchronous goto target of a link throw — a jump, not a park. Each link \
                    name must have exactly one catch.",
        },
        MessageCatchEvent => Row {
            xml: "`<intermediateCatchEvent>` + `<messageEventDefinition>`",
            variant: "MessageCatchEvent",
            wait: Wait::Yes,
            notes: "Parks until a correlated inbound arrives on one of its channels. \
                    Correlation is by `<q:alias>`.",
        },
        TimerCatchEvent => Row {
            xml: "`<intermediateCatchEvent>` + `<timerEventDefinition>`",
            variant: "TimerCatchEvent",
            wait: Wait::Yes,
            notes: "Parks a durable TIMER `waiting_event` row due at the resolved instant. \
                    `<timeDuration>` and `<timeDate>` only — `<timeCycle>` is rejected here (a \
                    token cannot park at a node that fires repeatedly). Either may be a FEEL \
                    expression instead of a literal, evaluated when the token arrives.",
        },
        BoundaryEvent => Row {
            xml: "`<boundaryEvent>`",
            variant: "BoundaryEvent",
            wait: Wait::No,
            notes:
                "Attached to an activity. An error boundary with no code catches any error; on a \
                    channel-call task it catches the call's permanent failure under the failure's \
                    own diagnostic code. `BoundaryKind`: Error, Compensation, Escalation, \
                    Cancel, Timer. A timer boundary needs a wait-capable host (channel-call \
                    serviceTask / userTask) — it fires when the host's park outlives the \
                    duration. `@cancelActivity=\"false\"` makes it non-interrupting. A \
                    `<timeDuration>` / `<timeDate>` may be a FEEL expression, evaluated when the \
                    host parks. An error boundary on a sub-process of any kind or on a call \
                    activity catches an error that leaves it. A compensation handler runs like \
                    any other path. A compensation throw runs the handlers of all completed \
                    activities of its scope that are not compensated yet, the latest first, once \
                    for each completion. A handler is drawn with an association or a sequence \
                    flow. It reads the variables as they are when it runs, so several runs for \
                    the laps of a loop all see the last lap's values. A loop through an activity \
                    with a compensation boundary adds an entry to the stored history for each \
                    lap; keep such loops below some thousand laps. An escalation boundary on a \
                    sub-process of any kind or on a call activity catches what is thrown inside, \
                    at any depth; the innermost match catches. One on an activity without an \
                    inner scope catches what is thrown beside it in the same scope.",
        },
        ServiceTask => Row {
            xml: "`<serviceTask implementation=\"…\">`",
            variant: "ServiceTask",
            wait: Wait::Sometimes("`@implementation` starts with `channel:`"),
            notes: "Routed on `@implementation` by task-kind precedence. A `channel:`-prefixed \
                    implementation is a channel call: it parks until the correlated response \
                    (or its `<q:timeout>` boundary). Anything else is a registered task or a \
                    template, and runs inline.",
        },
        DataTask => Row {
            xml: "`<serviceTask>` with data associations or `<q:decode>`, no `@implementation`",
            variant: "DataTask",
            wait: Wait::No,
            notes: "Declarative: its store reads, `<q:decode>` steps, FEEL assignments and store writes ARE its \
                    behaviour. No registered task is resolved.",
        },
        ScriptTask => Row {
            xml: "`<scriptTask>` + `<script>`",
            variant: "ScriptTask",
            wait: Wait::No,
            notes: "`<bpmn:script>` names a file in the module's `scripts/` folder (SRL).",
        },
        ManualTask => Row {
            xml: "`<manualTask>` / `<task>`",
            variant: "ManualTask",
            wait: Wait::No,
            notes: "A pure no-op pass-through — a modelling marker, not a wait state. BPMN's \
                    UNTYPED `<task>` loads here too: with no type there is no behaviour to run, \
                    which is what this already is. `sutra lint` warns on `<task>`, since an \
                    author who meant a concrete task type wants telling.",
        },
        ReceiveTask => Row {
            xml: "`<receiveTask>`",
            variant: "ReceiveTask",
            wait: Wait::Yes,
            notes: "Parks until a correlated inbound arrives on one of its `<q:source>` \
                    channels — the same park as a message catch event, but as an ACTIVITY it can \
                    host boundary events. That is how BPMN says \"wait for this message, or time \
                    out\": attach an interrupting timer boundary. `@instantiate=\"true\"` is \
                    rejected — an instantiating receive is a start event's job.",
        },
        SendTask => Row {
            xml: "`<sendTask>`",
            variant: "SendTask",
            wait: Wait::No,
            notes: "Emit-and-continue; its `<q:send>` is required (enforced at load). Binds \
                    `sent`, the view of what it put on the wire, for the steps after it.",
        },
        BusinessRuleTask => Row {
            xml: "`<businessRuleTask>`",
            variant: "BusinessRuleTask",
            wait: Wait::No,
            notes: "Evaluates a DMN decision file and merges the result into the variables.",
        },
        UserTask => Row {
            xml: "`<userTask>`",
            variant: "UserTask",
            wait: Wait::Yes,
            notes: "Parks until an external relay resumes the instance on one of its channels. The \
                    engine holds the wait only; assignment, forms and task lists belong to a \
                    service beside it.",
        },
        CallActivity => Row {
            xml: "`<callActivity>`",
            variant: "CallActivity",
            wait: Wait::No,
            notes: "Invokes another process by `@calledElement` (optionally cross-module via a \
                    namespace). Data associations on the call itself are rejected — pass data \
                    through the called process's declared variables. The called process runs within the \
                    caller's step, so it must not wait. Inside a transaction the called process \
                    joins it.",
        },
        SubProcess => Row {
            xml: "`<subProcess>`",
            variant: "SubProcess",
            wait: Wait::Inherited,
            notes: "Embedded: expanded inline and run synchronously by the inline runner. See \
                    \"Scope constraints\" — the inline runners cannot park mid-scope.",
        },
        TransactionSubProcess => Row {
            xml: "`<transaction>`",
            variant: "TransactionSubProcess",
            wait: Wait::Inherited,
            notes: "One store transaction around the inner flow; a `<cancelEventDefinition>` end \
                    rolls it back. Scopes and called processes inside join it; a transaction \
                    inside it can be cancelled on its own, and its commit counts only when the \
                    outer one commits. Store writes of the compensation handlers of a cancelled \
                    transaction are rolled back with it.",
        },
        AdHocSubProcess => Row {
            xml: "`<adHocSubProcess>`",
            variant: "AdHocSubProcess",
            wait: Wait::No,
            notes: "Activities without an incoming flow start one after another in document \
                    order; flows drawn inside are followed. Every kind of activity runs, a \
                    sub-process or a looped activity included. Ends early when a FEEL \
                    `<completionCondition>` holds, tested after each activity. `ordering` makes \
                    no difference: activities always run one after another. An activity that two \
                    others lead to runs once for each.",
        },
        EventSubProcess => Row {
            xml: "`<subProcess triggeredByEvent=\"true\">`",
            variant: "EventSubProcess",
            wait: Wait::No,
            notes: "ERROR-TRIGGERED ONLY. Fires when an error escapes an activity in its \
                    enclosing scope and no boundary event catches it. Message/timer/signal \
                    triggers are rejected — those are wait states, so model them on the \
                    stateful surface instead.",
        },
        EventBasedGateway => Row {
            xml: "`<eventBasedGateway>`",
            variant: "EventBasedGateway",
            wait: Wait::No,
            notes: "Races its outgoing arms: the FIRST to fire wins and the losing arms are \
                    retired in the same transaction that advances the winner. The gateway itself \
                    does not park — it arms its TARGETS, which are already wait states, so one \
                    token enters and one leaves. Every arm must be a catch event or a \
                    `<receiveTask>` (an arm that does not wait would resolve instantly and make \
                    the others unreachable), and at least two are required. `Exclusive` and \
                    non-instantiating only: `eventGatewayType=\"Parallel\"` and \
                    `@instantiate=\"true\"` are rejected.",
        },
        ExclusiveGateway => Row {
            xml: "`<exclusiveGateway>`",
            variant: "ExclusiveGateway",
            wait: Wait::No,
            notes: "XOR. At most one outgoing flow fires, chosen by FEEL condition in document \
                    order, with `@default` as the fallback.",
        },
        InclusiveGateway => Row {
            xml: "`<inclusiveGateway>`",
            variant: "InclusiveGateway",
            wait: Wait::No,
            notes: "OR-fork / OR-join.",
        },
        ParallelGateway => Row {
            xml: "`<parallelGateway>`",
            variant: "ParallelGateway",
            wait: Wait::No,
            notes: "AND-fork / AND-join.",
        },
        ComplexGateway => Row {
            xml: "`<complexGateway>`",
            variant: "ComplexGateway",
            wait: Wait::No,
            notes: "Inclusive-style fork plus a FEEL `<activationCondition>` N-of-M join.",
        },
        MultiInstance => Row {
            xml: "`<multiInstanceLoopCharacteristics>` (marker on an activity)",
            variant: "MultiInstance",
            wait: Wait::Inherited,
            notes: "Wraps the inner activity. Iterations run one after another within one \
                    durable step, also when marked parallel, driven by `<loopCardinality>` or a \
                    `loopDataInputRef` collection, with an optional FEEL `<completionCondition>`. \
                    A null element binds null. Each iteration of a service task or send task emits \
                    its own message. Wait activities, transactions and event sub-processes cannot \
                    be looped: see \"Scope constraints\".",
        },
        StandardLoop => Row {
            xml: "`<standardLoopCharacteristics>` (marker on an activity)",
            variant: "StandardLoop",
            wait: Wait::Inherited,
            notes: "Wraps the inner activity. Test-before (while) or test-after (repeat) on a \
                    FEEL `<loopCondition>`, bounded by `@loopMaximum`. Each iteration of a \
                    service task or send task emits its own message. Wait activities, \
                    transactions and event sub-processes cannot be looped: see \
                    \"Scope constraints\".",
        },
    }
}

// ---------------------------------------------------------------------------
// The non-node surface: rejected, ignored, and scope-constrained
// ---------------------------------------------------------------------------

/// The definitions an end event throws.
const END_THROWS: [(&str, &str); 4] = [
    (
        "`<endEvent>` + `<escalationEventDefinition>`",
        "Raises the escalation. A token an interrupting boundary takes sends no reply and does \
         not reach the end.",
    ),
    (
        "`<endEvent>` + `<compensateEventDefinition>`",
        "Runs the compensation handlers, all or those of `activityRef`.",
    ),
    (
        "`<endEvent>` + `<messageEventDefinition>`",
        "Sends its `<q:send>`. A new deploy requires one; a stored package without it ends here \
         with a warning.",
    ),
    (
        "`<endEvent>` + `<signalEventDefinition>`",
        "Sends its `<q:send>`, when it has one.",
    ),
];

/// Flow nodes the loader FAILS CLOSED on, verbatim from the loader's reject arm.
const REJECTED: &[(&str, &str)] = &[(
    "`<event>`",
    "The abstract base element is not a concrete flow node.",
)];

/// Elements the loader accepts and IGNORES — they carry no token flow.
const IGNORED: &[(&str, &str)] = &[
    ("`<dataObject>` / `<dataObjectReference>`", "Modelling-only; process data lives in `<q:variables>`."),
    ("`<dataStore>` / `<dataStoreReference>`", "Not a flow node, but `<dataStoreReference>` DOES carry `<q:store>`, which binds it to a durable key in a data store."),
    ("`<laneSet>` / `<lane>`, artifacts, `<documentation>`", "Inert process children. An `<association>` from a compensation boundary event to its handler is read."),
];

fn render() -> String {
    let mut s = String::new();
    s.push_str(
        "<!-- GENERATED by rust/crates/sutra-bpmn/tests/all/bpmn_support_doc.rs. Do not edit by \
         hand: re-bless with `SUTRA_BLESS=1 cargo test -p sutra-bpmn --test all bpmn_support_doc`. -->\n\n",
    );
    s.push_str("# BPMN 2.0 element support\n\n");
    s.push_str(
        "What the Sutra engine actually executes, generated from the `Node` enum in\n\
         [`src/model.rs`](src/model.rs) and the loader's reject arm in [`src/loader.rs`](src/loader.rs).\n\
         Three exhaustive `match`es make this page un-driftable: a new node kind does not compile\n\
         until it is described here.\n\n",
    );
    s.push_str(
        "This is the ONLY BPMN implementation. Nothing downstream forks it, extends it or\n\
         overrides it: a distribution adds codecs, transports, redactors and validators through\n\
         the SPI crates, never a node type, a gateway, or an execution semantic. So \"which BPMN\n\
         features does <that repo> have?\" needs no investigation — read this page. (Whether a\n\
         given checkout is at the same REVISION of the crate is a separate question, and a real\n\
         one: the trees are synced by copying, not by git.)\n\n",
    );
    s.push_str(
        "The **wait state** column is the load-bearing one: a process containing any node that\n\
         parks is stateful, and is ineligible for `execute_sync`. `inherited` means the node\n\
         parks iff its inner/wrapped flow does.\n\n",
    );

    s.push_str("## Supported flow nodes\n\n");
    s.push_str("| BPMN 2.0 XML | `Node` variant | Wait state | Notes |\n|---|---|---|---|\n");
    for kind in all_kinds() {
        let r = row(kind);
        s.push_str(&format!(
            "| {} | `{}` | {} | {} |\n",
            r.xml,
            r.variant,
            r.wait.cell(),
            r.notes.split_whitespace().collect::<Vec<_>>().join(" ")
        ));
    }

    s.push_str("\n## End events that throw\n\n");
    s.push_str(
        "These load into `Node::EndEvent`, which carries the throw: it runs, then the path ends.\n\n",
    );
    s.push_str("| BPMN 2.0 XML | What it does |\n|---|---|\n");
    for (xml, what) in END_THROWS {
        s.push_str(&format!("| {xml} | {what} |\n"));
    }

    s.push_str("\n## Rejected flow nodes\n\n");
    s.push_str(&format!(
        "The loader fails closed on these rather than ignoring them — diagnostic `{}`.\n\n",
        codes::CONFIG_BPMN_UNSUPPORTED_ELEMENT
    ));
    s.push_str("| BPMN 2.0 XML | Model it instead as |\n|---|---|\n");
    for (xml, why) in REJECTED {
        s.push_str(&format!("| {xml} | {why} |\n"));
    }

    s.push_str("\n## Accepted but inert\n\n");
    s.push_str("| BPMN 2.0 XML | Why it carries no token |\n|---|---|\n");
    for (xml, why) in IGNORED {
        s.push_str(&format!("| {xml} | {why} |\n"));
    }

    s.push_str("\n## Scope constraints\n\n");
    s.push_str(
        "A sub-process, a called process and a compensation handler run within one step, so nothing\n\
         inside one can park a durable wait. The loader refuses the first rows. The rows marked *deploy* are refused by\n\
         `sutra lint`, `sutra package` and a new deploy; a package already stored still loads, and\n\
         an instance that reaches such a wait fails with\n\
         `SUTRA.DISPATCH.WAIT.UNSUPPORTED_CONTEXT`.\n\n",
    );
    s.push_str("| Rejected combination | Diagnostic |\n|---|---|\n");
    s.push_str(&format!(
        "| A channel-call `<serviceTask>` or an `<intermediateCatchEvent>` timer inside \
         `<subProcess>`, `<transaction>`, `<adHocSubProcess>` or an event sub-process | `{}` |\n",
        codes::DISPATCH_TIMER_UNSUPPORTED
    ));
    s.push_str(&format!(
        "| `<q:retry>` on any node inside one of those sub-processes (a retry park is a durable \
         timer) | `{}` |\n",
        codes::CONFIG_BPMN_RETRY_NOT_APPLICABLE
    ));
    s.push_str(&format!(
        "| An event sub-process whose start event is not error-triggered | `{}` |\n",
        codes::PARSE_SUBPROCESS_UNSUPPORTED
    ));
    s.push_str(&format!(
        "| An `<intermediateCatchEvent>` with an event definition other than message / timer / \
         link | `{}` |\n",
        codes::PARSE_BPMN_UNSUPPORTED_CATCH_EVENT
    ));
    s.push_str(&format!(
        "| *deploy*: a `<userTask>`, `<receiveTask>`, message catch or \
         `<q:reply continue=\"true\">` inside any sub-process | `{}` |\n",
        codes::CONFIG_BPMN_WAIT_UNSUPPORTED_SCOPE
    ));
    s.push_str(&format!(
        "| *deploy*: a `<callActivity>` to a process with any parking node | `{}` |\n",
        codes::CONFIG_BPMN_WAIT_UNSUPPORTED_SCOPE
    ));
    s.push_str(&format!(
        "| *deploy*: a loop marker on a user task, a receive task, a catch event or any other \
         element that is not an activity, or on a transaction or an event sub-process | `{}` |\n",
        codes::CONFIG_BPMN_LOOP_NOT_APPLICABLE
    ));
    s.push_str(&format!(
        "| *deploy*: a wait on the path of a compensation handler | `{}` |\n",
        codes::CONFIG_BPMN_WAIT_UNSUPPORTED_SCOPE
    ));
    s.push_str(&format!(
        "| *deploy*: a compensation boundary event with no handler | `{}` |\n",
        codes::PARSE_BOUNDARY_EVENT_INVALID_REF
    ));
    s.push_str("\nModel the parking node at the top level of the process instead.\n");

    s.push_str(
        "\n## Loops through wait states\n\n\
         Every parking node can be re-entered any number of times within one instance: a loop\n\
         that brings the token back to a message catch, a receive task, a user task, a\n\
         channel-call, a timer catch or an event-based gateway parks a NEW wait there. Each\n\
         iteration gets its own wait row, its own timer and `<q:timeout>` rows, its own\n\
         `<q:retry>` budget and its own `<q:alias>` rows; the step that answers an iteration\n\
         resolves that iteration's rows and retires its correlation keys, so a late relay for\n\
         a past iteration finds no instance (or, when it still correlates through a key the\n\
         instance kept, is refused with `SUTRA.RUNTIME.RESUME.NOT_WAITING`). A resume continues\n\
         from the satisfied node itself; nothing upstream of it runs again.\n",
    );

    s.push_str(
        "\n## The `q:` extension surface\n\n\
         Node types are only half the model; the `q:` namespace (`urn:sutra:q:1.0`) carries the\n\
         message binding, correlation, retry, store and audit contracts. `xsd/q.xsd` is\n\
         authoritative for its exact shape — read it, not a design doc, when you need the\n\
         attributes an element supports.\n\n\
         Every timer text — a `<timeDuration>`, `<timeDate>` or `<timeCycle>` body, a\n\
         `<q:timeout duration>` and the `<q:retry>` delays — is a literal when it parses as one\n\
         and a FEEL expression otherwise, evaluated once when the timer is armed against the\n\
         instance variables plus `config` (the `package.yaml` `properties:`). A result that is\n\
         not a usable interval fails the instance once with\n\
         `SUTRA.RUNTIME.TIMER.EXPRESSION_INVALID`.\n\n\
         Audit is declared in the BPMN and nowhere else: a process is audited only when it\n\
         carries a process-level `<q:audit>`, and a process without one emits no audit event,\n\
         whatever the engine or the package configure. A bare `<q:audit/>` means\n\
         `events=\"points\"` (the audit points listed in `xsd/audit-point-rules.json`) and\n\
         `capture=\"metadata\"`; `events=\"all\"` records every node and `events=\"instance\"`\n\
         the lifecycle only. A node-level `<q:audit capture=\"none\"/>` opts that node out. The\n\
         element has no `sink` or `target`: where audit is stored is chosen by the package\n\
         (`audit.sink`, `audit.sinks`) and the engine, and a BPMN that still carries either\n\
         attribute fails to load with `SUTRA.BPMN.AUDIT.SINK_REMOVED`.\n\n\
         One of those contracts changes what a transport does, so it is stated here: a process's\n\
         `<q:audit capture>` is `none`, `metadata` (the default), `payload` (events carry the\n\
         redacted variable snapshot) or `media` (metadata-level events, every request the process\n\
         sends is marked `sutra-audit-capture: media` so a media transport records the session it\n\
         opens, and each event carries the media references found among the variables — `kind:\n\
         \"media\"` with a `uri` and a `sha256` — never the media).\n\n\
         Every outbound emission — a `<q:send>`, a `<q:reply>` with a destination, a \
         channel-call request — binds the variable `sent` for the steps after it: the body as the\n\
         governing codec validated and sealed it (`body`, plus `bodyBase64` when it is not UTF-8),\n\
         `contentType`, `destination`, `outboxKey`, `mode`, `node`, `kind` and the declared\n\
         `headers`. It is the pre-envelope body in the CloudEvent modes. An instance that masks\n\
         anything also gets `sent.redacted`, which audit and inspect show instead. A synchronous\n\
         `<q:reply>` is rendered after the flow ends and binds nothing.\n",
    );
    s
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

fn golden_path() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("bpmn-support.md")
}

#[test]
fn bpmn_support_doc_is_in_sync() {
    let rendered = render();
    let path = golden_path();

    if std::env::var_os("SUTRA_BLESS").is_some() {
        std::fs::write(&path, &rendered).expect("write bpmn-support.md");
        return;
    }

    let on_disk = std::fs::read_to_string(&path).unwrap_or_default();
    assert_eq!(
        on_disk,
        rendered,
        "\n{} is out of sync with the engine.\nRe-bless it with:\n  \
         SUTRA_BLESS=1 cargo test -p sutra-bpmn --test all bpmn_support_doc\n",
        path.display()
    );
}

fn audit_point_rules_path() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../../xsd/audit-point-rules.json")
}

/// `xsd/audit-point-rules.json` is the published form of the audit-point rule; it is generated
/// with this page and re-blessed the same way (`SUTRA_BLESS=1`).
#[test]
fn audit_point_rules_json_fresh() {
    let rendered = sutra_bpmn::audit_point_rules_json();
    let path = audit_point_rules_path();
    if std::env::var_os("SUTRA_BLESS").is_some() {
        std::fs::write(&path, &rendered).expect("write audit-point-rules.json");
        return;
    }
    let on_disk = std::fs::read_to_string(&path).unwrap_or_default();
    assert_eq!(
        on_disk,
        rendered,
        "\n{} is out of sync with the engine.\nRe-bless it with:\n  \
         SUTRA_BLESS=1 cargo test -p sutra-bpmn --test all bpmn_support_doc\n",
        path.display()
    );
}

#[test]
fn every_kind_is_rendered_exactly_once() {
    let kinds = all_kinds();
    for (i, a) in kinds.iter().enumerate() {
        assert!(
            !kinds[i + 1..].contains(a),
            "{a:?} appears twice in the NodeKind::next chain"
        );
    }
    // A cheap floor so a truncated chain is loud rather than quietly short.
    assert!(
        kinds.len() >= 28,
        "the kind chain lost entries: {}",
        kinds.len()
    );
}

/// The `Wait` column is a claim about `Node::is_wait_state`. Check it against the real thing
/// for every variant cheap enough to construct — a doc that merely asserts itself is worthless.
#[test]
fn wait_state_column_matches_engine() {
    let id = |s: &str| s.to_string();
    let samples: Vec<Node> = vec![
        Node::EndEvent {
            throws: None,
            id: id("n"),
            name: None,
        },
        Node::TerminateEndEvent {
            id: id("n"),
            name: None,
        },
        Node::ManualTask {
            id: id("n"),
            name: None,
            untyped: false,
        },
        Node::SendTask {
            id: id("n"),
            name: None,
        },
        Node::ScriptTask {
            id: id("n"),
            name: None,
            script_file: id("s.srl"),
        },
        Node::UserTask {
            id: id("n"),
            name: None,
            channels: vec![],
        },
        Node::MessageCatchEvent {
            id: id("n"),
            name: None,
            channels: vec![id("c")],
            message_ref: None,
        },
        Node::TimerCatchEvent {
            id: id("n"),
            name: None,
            timer: TimerDefinition::from_persisted("DURATION", "PT1S")
                .expect("PT1S is a valid duration"),
        },
        Node::ServiceTask {
            id: id("n"),
            name: None,
            implementation: id("channel:acquirer"),
            data_mapping: DataMapping::default(),
            params: vec![],
            stream: false,
        },
        Node::ServiceTask {
            id: id("n"),
            name: None,
            implementation: id("some-registered-task"),
            data_mapping: DataMapping::default(),
            params: vec![],
            stream: false,
        },
        Node::ExclusiveGateway {
            id: id("n"),
            name: None,
            default_flow_id: None,
        },
        Node::ParallelGateway {
            id: id("n"),
            name: None,
        },
        Node::LinkCatchEvent {
            id: id("n"),
            name: None,
            link_name: id("l"),
        },
        Node::IntermediateThrowEvent {
            id: id("n"),
            name: None,
            kind: ThrowKind::Signal,
            activity_ref: None,
            reference: Some(id("sig")),
        },
        Node::BoundaryEvent {
            id: id("n"),
            name: None,
            attached_to_ref: id("host"),
            kind: BoundaryKind::Error,
            error_code: None,
            escalation_code: None,
            interrupting: true,
            timer: None,
        },
    ];

    for node in &samples {
        let kind = kind_of(node);
        let claimed = row(kind).wait;
        let actual = node.is_wait_state();
        let expected = match (kind, claimed) {
            // The only Sometimes in the table: a channel-call serviceTask parks, others do not.
            (NodeKind::ServiceTask, Wait::Sometimes(_)) => {
                matches!(node, Node::ServiceTask { implementation, .. }
                    if implementation.starts_with("channel:"))
            }
            (_, Wait::Yes) => true,
            (_, Wait::No) => false,
            (_, Wait::Inherited) => continue,
            (_, Wait::Sometimes(_)) => continue,
        };
        assert_eq!(
            actual, expected,
            "bpmn-support.md claims {claimed:?} for {kind:?}, but Node::is_wait_state() says \
             {actual} for {node:?}"
        );
    }
}

// ---------------------------------------------------------------------------
// The REJECTED table, held to the loader rather than to a comment
// ---------------------------------------------------------------------------

/// A minimal process carrying `element` as its only flow node besides the start.
fn process_with(element: &str) -> String {
    format!(
        r#"<?xml version="1.0"?>
<bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL"
                  xmlns:q="urn:sutra:q:1.0">
  <bpmn:process id="p">
    <bpmn:startEvent id="S">
      <bpmn:extensionElements><q:source channel="c"/></bpmn:extensionElements>
      <bpmn:outgoing>f1</bpmn:outgoing>
    </bpmn:startEvent>
    <bpmn:{element} id="N"><bpmn:incoming>f1</bpmn:incoming><bpmn:outgoing>f2</bpmn:outgoing></bpmn:{element}>
    <bpmn:endEvent id="E"><bpmn:incoming>f2</bpmn:incoming></bpmn:endEvent>
    <bpmn:sequenceFlow id="f1" sourceRef="S" targetRef="N"/>
    <bpmn:sequenceFlow id="f2" sourceRef="N" targetRef="E"/>
  </bpmn:process>
</bpmn:definitions>"#
    )
}

/// The table said "verbatim from the loader's reject arm", and nothing checked it — so when
/// `<task>` and `<implicitThrowEvent>` began loading, the page went on calling them rejected and
/// every gate stayed green. The other three tests pin the enum against the table; this one pins
/// the LOADER against it, which is the axis that actually drifted.
#[test]
fn the_rejected_table_is_what_the_loader_rejects() {
    for (xml, _) in REJECTED {
        let element = xml
            .trim_matches('`')
            .trim_start_matches('<')
            .trim_end_matches('>');
        let result = sutra_bpmn::BpmnModelLoader::new().load(process_with(element).as_bytes());
        let err = result.err().unwrap_or_else(|| {
            panic!("bpmn-support.md lists <{element}> as rejected, but the loader accepts it")
        });
        assert_eq!(
            err.code,
            sutra_bpmn::codes::CONFIG_BPMN_UNSUPPORTED_ELEMENT,
            "<{element}> must be rejected AS an unsupported element, not incidentally: {}",
            err.message
        );
    }
}

/// The converse: an element the page presents as supported must load. Guards the pairing the
/// other direction, so a row cannot claim support the loader does not give.
#[test]
fn the_newly_accepted_spellings_load() {
    for element in ["task", "manualTask"] {
        let result = sutra_bpmn::BpmnModelLoader::new().load(process_with(element).as_bytes());
        assert!(
            result.is_ok(),
            "bpmn-support.md presents <{element}> as a supported no-op: {:?}",
            result.err().map(|e| e.message)
        );
    }
}
