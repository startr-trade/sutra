//! A resumed step the engine refuses to COMMIT fails the instance, exactly once.
//!
//! The executor can finish a resumed pass without error and the step can still be uncommittable:
//! committing first holds every emission to its contract, and a `<q:send>` whose rendered body
//! breaks its codec's contract is refused (`SUTRA.OUTBOUND.VALIDATION_REJECT`). That refusal is
//! deterministic — the same pass is refused the same way on every retry — so it must end the
//! instance the way an executor failure does: one durable FAILED step, one `on_instance_failed`.
//!
//! It used to be reported like a store error instead. The timer poller then deferred the row and
//! fired it again every backoff tick, forever: the instance stayed SUSPENDED, and the tail before
//! the refused send (here, the `work` task) re-ran on each fire. A `<q:reply continue="true">`
//! tail is the common victim, because the whole tail runs on its due-now timer.
//!
//! Covered per resume path: the continue-reply self-resume, an ordinary timer catch, a retry
//! backoff re-drive, and a relay. The last test pins the other side of the line: a store that
//! fails to commit is NOT a refusal, and the instance must survive it for the retry.

use std::cell::{Cell, RefCell};
use std::collections::BTreeMap;
use std::rc::Rc;
use std::sync::Arc;

use sutra_bpmn::{BpmnModelLoader, SutraError};
use sutra_channels::{
    AliasRecord, ChannelBinding, ChannelCallPoisonFire, ChannelEngine, CodecRegistry,
    ConcurrencyStore, DedupCheckOutcome, Diagnostic, DispatchOutcome, DrainingSink,
    InMemoryConcurrencyStore, InboundChain, InboundMessage, InboxStore, InstanceBridge,
    InstanceClaimOutcome, Namespace, OutboxEmission, SuspendedInstance, TimerFireOutcome,
    TimerWaitRecord, ValidatorRegistry, ACK_DISPOSITION_ATTR, ACK_DISPOSITION_REQUEUE,
    TRANSIENT_ATTR,
};
use sutra_executor::listener::{ExecutionListener, InstanceEvent};
use sutra_executor::{DeploymentId, TaskError, TaskRegistry, TimerFire, TokenExecutor};
use sutra_feel::FeelValue;

use crate::outbound_validation_test::ContractCodec;
use crate::support::drive;

const TENANT: &str = "acme";
const REJECT: &str = "SUTRA.OUTBOUND.VALIDATION_REJECT";
const INSTANCE_FAILED: &str = "SUTRA.DISPATCH.INSTANCE_FAILED";
const STORE_DOWN: &str = "TEST.STORE.UNAVAILABLE";
const NOT_SUSPENDED: &str = "SUTRA.RUNTIME.RESUME.NOT_SUSPENDED";
const CLAIM_HELD: &str = "SUTRA.RUNTIME.RESUME.CLAIM_HELD";
const GOOD: &str = "<Packet><Document>ok</Document></Packet>";
const BAD: &str = "<Packet></Packet>";

fn namespace() -> Namespace {
    Namespace::new(TENANT, "notify", "1.0.0")
}

/// A second registered deployment of the same process.
const OTHER_DEPLOYMENT: &str = "dep-0000000000000000000000e8";

fn deployment() -> DeploymentId {
    DeploymentId::of("dep-0000000000000000000000e7").expect("valid deployment id")
}

/// The send every fixture ends its tail with: a codec STATED on the send, so its read-back
/// holds the rendered body to `contract-codec`'s contract (it must contain `<Document>`).
const SEND: &str = r#"<bpmn:sendTask id="Send">
      <bpmn:extensionElements>
        <q:send destination="notify://ops/out" codec="contract-codec"/>
      </bpmn:extensionElements>
    </bpmn:sendTask>"#;

fn definitions(body: &str) -> String {
    format!(
        r#"<?xml version="1.0"?>
<bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL"
                  xmlns:q="urn:sutra:q:1.0">
  <bpmn:process id="p">
    {body}
  </bpmn:process>
</bpmn:definitions>"#
    )
}

/// S → Ack (`<q:reply continue="true">`) → Work → Send → Listen (receive task, PT60S boundary)
/// → E. Everything after Ack runs on Ack's due-now self-resume timer.
fn continue_reply() -> String {
    definitions(&format!(
        r#"<bpmn:startEvent id="S">
      <bpmn:extensionElements><q:source channel="start-in" name="req"/></bpmn:extensionElements>
    </bpmn:startEvent>
    <bpmn:serviceTask id="Ack" implementation="${{ack}}">
      <bpmn:extensionElements><q:reply continue="true"/></bpmn:extensionElements>
    </bpmn:serviceTask>
    <bpmn:serviceTask id="Work" implementation="${{work}}"/>
    {SEND}
    <bpmn:receiveTask id="Listen">
      <bpmn:extensionElements><q:source channel="turn-in" name="status"/></bpmn:extensionElements>
    </bpmn:receiveTask>
    <bpmn:boundaryEvent id="Timeout" attachedToRef="Listen">
      <bpmn:timerEventDefinition><bpmn:timeDuration>PT60S</bpmn:timeDuration></bpmn:timerEventDefinition>
    </bpmn:boundaryEvent>
    <bpmn:endEvent id="E"/>
    <bpmn:endEvent id="ET"/>
    <bpmn:sequenceFlow id="f1" sourceRef="S" targetRef="Ack"/>
    <bpmn:sequenceFlow id="f2" sourceRef="Ack" targetRef="Work"/>
    <bpmn:sequenceFlow id="f3" sourceRef="Work" targetRef="Send"/>
    <bpmn:sequenceFlow id="f4" sourceRef="Send" targetRef="Listen"/>
    <bpmn:sequenceFlow id="f5" sourceRef="Listen" targetRef="E"/>
    <bpmn:sequenceFlow id="t1" sourceRef="Timeout" targetRef="ET"/>"#
    ))
}

/// S → Wait (intermediate timer catch) → Work → Send → E.
fn timer_catch() -> String {
    definitions(&format!(
        r#"<bpmn:startEvent id="S">
      <bpmn:extensionElements><q:source channel="start-in" name="req"/></bpmn:extensionElements>
    </bpmn:startEvent>
    <bpmn:intermediateCatchEvent id="Wait">
      <bpmn:timerEventDefinition><bpmn:timeDuration>PT10S</bpmn:timeDuration></bpmn:timerEventDefinition>
    </bpmn:intermediateCatchEvent>
    <bpmn:serviceTask id="Work" implementation="${{work}}"/>
    {SEND}
    <bpmn:endEvent id="E"/>
    <bpmn:sequenceFlow id="f1" sourceRef="S" targetRef="Wait"/>
    <bpmn:sequenceFlow id="f2" sourceRef="Wait" targetRef="Work"/>
    <bpmn:sequenceFlow id="f3" sourceRef="Work" targetRef="Send"/>
    <bpmn:sequenceFlow id="f4" sourceRef="Send" targetRef="E"/>"#
    ))
}

/// S → Flaky (`<q:retry>`, fails its first attempt) → Work → Send → E. The second attempt runs
/// on the retry backoff's timer.
fn retry() -> String {
    definitions(&format!(
        r#"<bpmn:startEvent id="S">
      <bpmn:extensionElements><q:source channel="start-in" name="req"/></bpmn:extensionElements>
    </bpmn:startEvent>
    <bpmn:serviceTask id="Flaky" implementation="flaky">
      <bpmn:extensionElements><q:retry maxAttempts="3" initialDelay="PT10S"/></bpmn:extensionElements>
    </bpmn:serviceTask>
    <bpmn:serviceTask id="Work" implementation="${{work}}"/>
    {SEND}
    <bpmn:endEvent id="E"/>
    <bpmn:sequenceFlow id="f1" sourceRef="S" targetRef="Flaky"/>
    <bpmn:sequenceFlow id="f2" sourceRef="Flaky" targetRef="Work"/>
    <bpmn:sequenceFlow id="f3" sourceRef="Work" targetRef="Send"/>
    <bpmn:sequenceFlow id="f4" sourceRef="Send" targetRef="E"/>"#
    ))
}

/// S (correlating business key) → Listen (receive task on `turn-in`) → Work → Send → E.
fn relay() -> String {
    definitions(&format!(
        r#"<bpmn:startEvent id="S">
      <bpmn:extensionElements>
        <q:source channel="start-in" name="req"/>
        <q:alias name="conv" expression="event.body" unique="true" onConflict="correlate"/>
      </bpmn:extensionElements>
    </bpmn:startEvent>
    <bpmn:receiveTask id="Listen">
      <bpmn:extensionElements><q:source channel="turn-in" name="status"/></bpmn:extensionElements>
    </bpmn:receiveTask>
    <bpmn:serviceTask id="Work" implementation="${{work}}"/>
    {SEND}
    <bpmn:endEvent id="E"/>
    <bpmn:sequenceFlow id="f1" sourceRef="S" targetRef="Listen"/>
    <bpmn:sequenceFlow id="f2" sourceRef="Listen" targetRef="Work"/>
    <bpmn:sequenceFlow id="f3" sourceRef="Work" targetRef="Send"/>
    <bpmn:sequenceFlow id="f4" sourceRef="Send" targetRef="E"/>"#
    ))
}

// ---- an in-memory bridge that keeps one instance the way the durable one does ----------------

#[derive(Default)]
struct Store {
    instance: Option<String>,
    snapshot: Option<SuspendedInstance>,
    aliases: Vec<(String, String)>,
    /// Every outbox row a committed step enqueued.
    emissions: Vec<OutboxEmission>,
    /// The timer rows the latest park/re-park armed.
    timers: Vec<String>,
    reparks: usize,
    completed: bool,
    /// `(failure_code, detail)` per durable FAILED step.
    failed: Vec<(String, String)>,
}

#[derive(Default)]
struct Bridge {
    store: RefCell<Store>,
    /// Make every step commit fail as an unavailable store would.
    store_down: Cell<bool>,
    /// The code every park, re-park and completion is refused with, when set.
    step_refused: Cell<Option<&'static str>>,
    /// The code every FAILED step is refused with, when set.
    failure_refused: Cell<Option<&'static str>>,
    /// The audit spool is down: no pass could commit.
    not_ready: Cell<bool>,
    /// How many times an instance was claimed.
    claims: Cell<u32>,
}

/// The diagnostic the durable bridge answers a refused step with.
fn refusal(code: &'static str) -> Diagnostic {
    let d = Diagnostic::error(code, "the step was not written");
    if code == CLAIM_HELD {
        d.with_attribute(ACK_DISPOSITION_ATTR, ACK_DISPOSITION_REQUEUE)
    } else {
        d
    }
}

impl Bridge {
    fn instance(&self) -> String {
        self.store.borrow().instance.clone().expect("an instance")
    }

    fn refused(&self) -> Result<(), Diagnostic> {
        match self.step_refused.get() {
            Some(code) => Err(refusal(code)),
            None => Ok(()),
        }
    }

    fn down(&self) -> Result<(), Diagnostic> {
        if self.store_down.get() {
            return Err(Diagnostic::error(
                STORE_DOWN,
                "the instance store is unavailable",
            ));
        }
        Ok(())
    }
}

#[async_trait::async_trait(?Send)]
impl InstanceBridge for Bridge {
    fn ready_for_pass(&self) -> Result<(), Diagnostic> {
        if self.not_ready.get() {
            return Err(refusal(SPOOL_DOWN));
        }
        Ok(())
    }

    async fn claim_instance(
        &self,
        _deployment: &DeploymentId,
        _instance_id: &str,
    ) -> Result<InstanceClaimOutcome, Diagnostic> {
        self.claims.set(self.claims.get() + 1);
        Ok(InstanceClaimOutcome::Granted)
    }

    async fn commit_park(
        &self,
        _deployment: &DeploymentId,
        instance_id: &str,
        snapshot: &SuspendedInstance,
        aliases: &[AliasRecord],
        timer_waits: &[TimerWaitRecord],
        emissions: &[OutboxEmission],
    ) -> Result<(), Diagnostic> {
        self.down()?;
        self.refused()?;
        let mut store = self.store.borrow_mut();
        store.instance = Some(instance_id.to_string());
        store.snapshot = Some(snapshot.clone());
        store.timers = timer_waits.iter().map(|t| t.node_id.clone()).collect();
        store.emissions.extend(emissions.iter().cloned());
        store
            .aliases
            .extend(aliases.iter().map(|a| (a.name.clone(), a.value.clone())));
        Ok(())
    }

    async fn load(
        &self,
        _deployment: &DeploymentId,
        _instance_id: &str,
    ) -> Result<Option<SuspendedInstance>, Diagnostic> {
        Ok(self.store.borrow().snapshot.clone())
    }

    async fn find_live_alias(
        &self,
        _deployment: &DeploymentId,
        name: &str,
        value: &str,
    ) -> Result<Option<String>, Diagnostic> {
        let store = self.store.borrow();
        let live = store.aliases.iter().any(|(n, v)| n == name && v == value);
        Ok(if live { store.instance.clone() } else { None })
    }

    async fn commit_complete(
        &self,
        _deployment: &DeploymentId,
        _instance_id: &str,
        emissions: &[OutboxEmission],
    ) -> Result<(), Diagnostic> {
        self.refused()?;
        self.down()?;
        let mut store = self.store.borrow_mut();
        store.completed = true;
        store.snapshot = None;
        store.timers.clear();
        store.emissions.extend(emissions.iter().cloned());
        Ok(())
    }

    async fn commit_repark(
        &self,
        deployment: &DeploymentId,
        instance_id: &str,
        snapshot: &SuspendedInstance,
        satisfied_wait_nodes: &[String],
        aliases: &[AliasRecord],
        timer_waits: &[TimerWaitRecord],
        emissions: &[OutboxEmission],
    ) -> Result<(), Diagnostic> {
        self.commit_repark_retiring(
            deployment,
            instance_id,
            snapshot,
            satisfied_wait_nodes,
            aliases,
            timer_waits,
            emissions,
            &[],
        )
        .await
    }

    async fn commit_repark_retiring(
        &self,
        _deployment: &DeploymentId,
        _instance_id: &str,
        snapshot: &SuspendedInstance,
        _satisfied_wait_nodes: &[String],
        aliases: &[AliasRecord],
        timer_waits: &[TimerWaitRecord],
        emissions: &[OutboxEmission],
        _retired_aliases: &[AliasRecord],
    ) -> Result<(), Diagnostic> {
        self.refused()?;
        self.down()?;
        let mut store = self.store.borrow_mut();
        store.reparks += 1;
        store.snapshot = Some(snapshot.clone());
        store.timers = timer_waits.iter().map(|t| t.node_id.clone()).collect();
        store.emissions.extend(emissions.iter().cloned());
        store
            .aliases
            .extend(aliases.iter().map(|a| (a.name.clone(), a.value.clone())));
        Ok(())
    }

    async fn commit_emissions(
        &self,
        _deployment: &DeploymentId,
        emissions: &[OutboxEmission],
    ) -> Result<(), Diagnostic> {
        self.store
            .borrow_mut()
            .emissions
            .extend(emissions.iter().cloned());
        Ok(())
    }

    /// The durable failure step: the snapshot turns FAILED and every wait/timer row resolves,
    /// so nothing refires. Aliases stay live, so a relay still finds the instance and is told
    /// it is FAILED.
    async fn commit_failed(
        &self,
        _deployment: &DeploymentId,
        _instance_id: &str,
        failure_code: &str,
        detail: &str,
    ) -> Result<(), Diagnostic> {
        if let Some(code) = self.failure_refused.get() {
            return Err(refusal(code));
        }
        let mut store = self.store.borrow_mut();
        store
            .failed
            .push((failure_code.to_string(), detail.to_string()));
        store.timers.clear();
        if let Some(snapshot) = store.snapshot.as_mut() {
            snapshot.status = "FAILED".to_string();
        }
        Ok(())
    }
}

/// Counts the terminal listener events — the hooks the audit journal (`INSTANCE_FAILED`) and an
/// `on-complete` acknowledgement settle on.
#[derive(Default)]
struct Terminal {
    failed: RefCell<Vec<String>>,
}

impl ExecutionListener for Terminal {
    fn on_instance_failed(&self, _event: &InstanceEvent, diagnostic: &SutraError) {
        self.failed.borrow_mut().push(diagnostic.code.clone());
    }
}

/// An inbox as the durable one behaves: the key of a delivery that failed is not kept, so its
/// redelivery runs.
#[derive(Default)]
struct HeldBackInbox {
    seen: RefCell<Vec<(String, String)>>,
    unsettled: RefCell<Vec<(String, String)>>,
}

#[async_trait::async_trait(?Send)]
impl InboxStore for HeldBackInbox {
    async fn record_seen(
        &self,
        _deployment: &DeploymentId,
        channel: &str,
        event_id: &str,
    ) -> DedupCheckOutcome {
        let key = (channel.to_string(), event_id.to_string());
        if self.seen.borrow().contains(&key) {
            return DedupCheckOutcome::Duplicate;
        }
        self.seen.borrow_mut().push(key.clone());
        self.unsettled.borrow_mut().push(key);
        DedupCheckOutcome::First
    }

    async fn settle(&self, processed: bool, _instance_id: Option<&str>) {
        let unsettled = std::mem::take(&mut *self.unsettled.borrow_mut());
        if !processed {
            self.seen.borrow_mut().retain(|k| !unsettled.contains(k));
        }
    }
}

// ---- the rig --------------------------------------------------------------------------------

struct Rig {
    engine: ChannelEngine,
    bridge: Rc<Bridge>,
    terminal: Rc<Terminal>,
    /// How many times `work` ran — the side effect a refire would repeat.
    work: Rc<Cell<u32>>,
    /// The body `work` renders for the send.
    body: Rc<RefCell<&'static str>>,
    /// The channel cap's gauge; `start-in` is capped, so the instance holds a slot.
    slots: Rc<InMemoryConcurrencyStore>,
}

impl Rig {
    fn slots_taken(&self) -> u64 {
        drive(self.slots.count_active(&deployment(), "start-in", true))
    }
}

fn rig(bpmn: &str) -> Rig {
    let module = BpmnModelLoader::new()
        .load(bpmn.as_bytes())
        .expect("BPMN loads");
    let work = Rc::new(Cell::new(0));
    let body = Rc::new(RefCell::new(BAD));
    let (count, rendered) = (Rc::clone(&work), Rc::clone(&body));
    let flaky_calls = Rc::new(Cell::new(0));
    let tasks = TaskRegistry::new()
        .register("ack", |_, _| {
            Ok(FeelValue::Map(BTreeMap::from([(
                "responseBody".to_string(),
                FeelValue::String("accepted".to_string()),
            )])))
        })
        .register("flaky", move |_, _| {
            flaky_calls.set(flaky_calls.get() + 1);
            if flaky_calls.get() == 1 {
                Err(TaskError::Failed("gateway timeout".to_string()))
            } else {
                Ok(FeelValue::Null)
            }
        })
        .register("work", move |_, _| {
            count.set(count.get() + 1);
            Ok(FeelValue::Map(BTreeMap::from([(
                "responseBody".to_string(),
                FeelValue::String(rendered.borrow().to_string()),
            )])))
        });
    let terminal = Rc::new(Terminal::default());
    let sink = Rc::new(DrainingSink::new());
    let executor = TokenExecutor::builder(tasks)
        .with_feel()
        .with_listener(Rc::clone(&terminal) as Rc<dyn ExecutionListener>)
        .with_emission_sink(Rc::clone(&sink) as Rc<dyn sutra_executor::EmissionSink>)
        .build();
    let mut codecs = CodecRegistry::with_builtins();
    codecs.register_shared(Arc::new(ContractCodec));
    let bridge = Rc::new(Bridge::default());
    let mut builder = ChannelEngine::builder(
        executor,
        sink,
        InboundChain::new(
            codecs,
            sutra_channels::FormatRegistry::with_builtins(),
            ValidatorRegistry::new(),
        ),
    );
    for channel in ["start-in", "turn-in"] {
        let mut binding = ChannelBinding::new(channel, namespace(), deployment(), "raw-text");
        if channel == "start-in" {
            binding.max_concurrent_instances = Some(5);
        }
        builder = builder.with_binding(binding);
    }
    let slots = Rc::new(InMemoryConcurrencyStore::new());
    let engine = builder
        .with_module(&deployment(), &module)
        .with_module(
            &DeploymentId::of(OTHER_DEPLOYMENT).expect("valid deployment id"),
            &module,
        )
        .with_instance_bridge(Rc::clone(&bridge) as Rc<dyn InstanceBridge>)
        .with_concurrency_store(Rc::clone(&slots) as Rc<dyn ConcurrencyStore>)
        .with_inbox(Rc::new(HeldBackInbox::default()))
        .build();
    Rig {
        engine,
        bridge,
        terminal,
        work,
        body,
        slots,
    }
}

fn inbound(channel: &str, body: &str, key: &str) -> InboundMessage {
    InboundMessage {
        tenant: TENANT.to_string(),
        module_key: namespace().module_key(),
        channel: channel.to_string(),
        headers: BTreeMap::new(),
        body: body.as_bytes().to_vec().into(),
        content_type: Some("text/plain".to_string()),
        idempotency_key: key.to_string(),
        explicit_event_id: true,
        received_at: "2026-10-27T10:00:00Z".to_string(),
        cloud_event: None,
    }
}

fn start(rig: &Rig) {
    drive(rig.engine.dispatch(&inbound("start-in", "C-1", "s-1"))).expect("the start parks");
}

fn fire(rig: &Rig, node: &str) -> Result<TimerFireOutcome, Diagnostic> {
    drive(rig.engine.fire_timer(&TimerFire {
        deployment: deployment(),
        instance_id: rig.bridge.instance(),
        node_id: node.to_string(),
        due_at: "2026-10-27T10:00:00Z".to_string(),
        fired_at: "2026-10-27T10:00:10Z".to_string(),
    }))
}

/// The failure code a dispatch reports, whether it surfaced as an error or as the at-most-once
/// dead-letter a non-idempotent process's failure is turned into.
fn dispatch_failure(result: Result<DispatchOutcome, Diagnostic>) -> String {
    match result {
        Err(d) => d.code,
        Ok(DispatchOutcome::DeadLettered { cause_code, .. }) => cause_code,
        Ok(other) => panic!("expected the resume to fail, got {other:?}"),
    }
}

/// The verdict every refused resume must reach: one durable FAILED step carrying the refusal,
/// one `on_instance_failed`, no committed step, no outbox row and no timer left to fire.
fn assert_failed_once(rig: &Rig, emissions_before: usize) {
    let store = rig.bridge.store.borrow();
    assert_eq!(
        store.failed.len(),
        1,
        "exactly one FAILED step: {:?}",
        store.failed
    );
    assert_eq!(store.failed[0].0, REJECT);
    assert!(
        store.failed[0].1.contains("Node 'Send'"),
        "the cause names the refused node: {}",
        store.failed[0].1
    );
    assert_eq!(
        *rig.terminal.failed.borrow(),
        [REJECT],
        "one INSTANCE_FAILED event"
    );
    assert_eq!(store.reparks, 0, "the refused step was never committed");
    assert!(!store.completed);
    assert_eq!(
        store.emissions.len(),
        emissions_before,
        "the refused send never reached the outbox"
    );
    assert!(store.timers.is_empty(), "no timer row is left to refire");
    assert_eq!(
        store.snapshot.as_ref().map(|s| s.status.as_str()),
        Some("FAILED")
    );
}

// ---- the timer resume paths -----------------------------------------------------------------

#[test]
fn a_refused_send_after_an_early_reply_fails_the_instance_once() {
    let rig = rig(&continue_reply());
    start(&rig);
    assert_eq!(
        rig.bridge.store.borrow().timers,
        ["Ack"],
        "the due-now self-resume"
    );
    let before = rig.bridge.store.borrow().emissions.len();

    let err = fire(&rig, "Ack").expect_err("the tail's send is refused");
    assert_eq!(err.code, REJECT, "{err:?}");
    assert_failed_once(&rig, before);
    assert_eq!(rig.work.get(), 1);

    // The poller fires the row again (it was claimed in the same window): the instance is dead,
    // so the fire is refused before anything runs, and `work` does not run a second time.
    let again = fire(&rig, "Ack").expect_err("a FAILED instance is never resumed");
    assert_eq!(again.code, INSTANCE_FAILED, "{again:?}");
    assert_eq!(rig.work.get(), 1, "the tail's side effects do not repeat");
    assert_eq!(
        rig.bridge.store.borrow().failed.len(),
        1,
        "still one FAILED step"
    );
    assert_eq!(
        rig.terminal.failed.borrow().len(),
        1,
        "still one INSTANCE_FAILED"
    );
}

#[test]
fn a_conforming_send_after_an_early_reply_parks_at_the_receive_task() {
    // The control for the test above: the same flow with a body the contract accepts runs its
    // tail, sends, and arms the receive task's boundary.
    let rig = rig(&continue_reply());
    *rig.body.borrow_mut() = GOOD;
    start(&rig);
    let before = rig.bridge.store.borrow().emissions.len();

    let outcome = fire(&rig, "Ack").expect("the tail runs");
    assert!(
        matches!(
            outcome,
            TimerFireOutcome::Resumed {
                completed: false,
                ..
            }
        ),
        "{outcome:?}"
    );
    let store = rig.bridge.store.borrow();
    assert!(store.failed.is_empty());
    assert_eq!(store.reparks, 1);
    assert_eq!(
        store.emissions.len(),
        before + 1,
        "the send reached the outbox"
    );
    assert_eq!(store.snapshot.as_ref().unwrap().waiting_nodes, ["Listen"]);
}

#[test]
fn a_refused_send_after_a_timer_catch_fails_the_instance_once() {
    let rig = rig(&timer_catch());
    start(&rig);
    let before = rig.bridge.store.borrow().emissions.len();

    let err = fire(&rig, "Wait").expect_err("the send is refused");
    assert_eq!(err.code, REJECT, "{err:?}");
    assert_failed_once(&rig, before);

    let again = fire(&rig, "Wait").expect_err("a FAILED instance is never resumed");
    assert_eq!(again.code, INSTANCE_FAILED);
    assert_eq!(rig.work.get(), 1, "the tail's side effects do not repeat");
}

#[test]
fn a_refused_send_after_a_retry_re_drive_fails_the_instance_once() {
    let rig = rig(&retry());
    start(&rig);
    assert_eq!(
        rig.bridge.store.borrow().timers,
        ["Flaky"],
        "the retry backoff"
    );
    let before = rig.bridge.store.borrow().emissions.len();

    let err = fire(&rig, "Flaky").expect_err("the re-driven tail's send is refused");
    assert_eq!(err.code, REJECT, "{err:?}");
    assert_failed_once(&rig, before);

    let again = fire(&rig, "Flaky").expect_err("a FAILED instance is never resumed");
    assert_eq!(again.code, INSTANCE_FAILED);
    assert_eq!(rig.work.get(), 1, "the tail's side effects do not repeat");
}

// ---- the relay resume path ------------------------------------------------------------------

#[test]
fn a_refused_send_after_a_relay_fails_the_instance_once() {
    let rig = rig(&relay());
    start(&rig);
    let before = rig.bridge.store.borrow().emissions.len();

    let code = dispatch_failure(drive(
        rig.engine.dispatch(&inbound("turn-in", "C-1", "r-1")),
    ));
    assert_eq!(code, REJECT);
    assert_failed_once(&rig, before);

    // A broker's redelivery (a fresh delivery id) finds the instance FAILED and runs nothing.
    let code = dispatch_failure(drive(
        rig.engine.dispatch(&inbound("turn-in", "C-1", "r-2")),
    ));
    assert_eq!(code, INSTANCE_FAILED);
    assert_eq!(rig.work.get(), 1, "the tail's side effects do not repeat");
    assert_eq!(rig.bridge.store.borrow().failed.len(), 1);
}

// ---- a store error is not a refusal ---------------------------------------------------------

#[test]
fn a_store_error_on_a_timer_resume_leaves_the_instance_for_the_retry() {
    let rig = rig(&continue_reply());
    *rig.body.borrow_mut() = GOOD;
    start(&rig);

    rig.bridge.store_down.set(true);
    let err = fire(&rig, "Ack").expect_err("the step cannot be committed");
    assert_eq!(err.code, STORE_DOWN, "the store's error surfaces as it was");
    {
        let store = rig.bridge.store.borrow();
        assert!(
            store.failed.is_empty(),
            "a store error never fails the instance"
        );
        assert!(rig.terminal.failed.borrow().is_empty());
        assert_eq!(
            store.timers,
            ["Ack"],
            "the row stays for the poller's deferred retry"
        );
        assert_eq!(
            store.snapshot.as_ref().map(|s| s.status.as_str()),
            Some("SUSPENDED")
        );
    }

    // The store is back: the deferred fire commits the step.
    rig.bridge.store_down.set(false);
    let outcome = fire(&rig, "Ack").expect("the retried fire commits");
    assert!(
        matches!(
            outcome,
            TimerFireOutcome::Resumed {
                completed: false,
                ..
            }
        ),
        "{outcome:?}"
    );
    assert_eq!(rig.bridge.store.borrow().reparks, 1);
}

// ---- an expression timer that cannot be armed on a resume (expression-valued timers) ---------

const TIMER_EXPRESSION_INVALID: &str = "SUTRA.RUNTIME.TIMER.EXPRESSION_INVALID";

/// S → Wait (PT10S) → Work → Again (timer catch whose duration is the unset `missing`) → E.
fn null_timer_after_a_resume() -> String {
    definitions(
        r#"<bpmn:startEvent id="S">
      <bpmn:extensionElements><q:source channel="start-in" name="req"/></bpmn:extensionElements>
    </bpmn:startEvent>
    <bpmn:intermediateCatchEvent id="Wait">
      <bpmn:timerEventDefinition><bpmn:timeDuration>PT10S</bpmn:timeDuration></bpmn:timerEventDefinition>
    </bpmn:intermediateCatchEvent>
    <bpmn:serviceTask id="Work" implementation="${work}"/>
    <bpmn:intermediateCatchEvent id="Again">
      <bpmn:timerEventDefinition><bpmn:timeDuration>missing</bpmn:timeDuration></bpmn:timerEventDefinition>
    </bpmn:intermediateCatchEvent>
    <bpmn:endEvent id="E"/>
    <bpmn:sequenceFlow id="f1" sourceRef="S" targetRef="Wait"/>
    <bpmn:sequenceFlow id="f2" sourceRef="Wait" targetRef="Work"/>
    <bpmn:sequenceFlow id="f3" sourceRef="Work" targetRef="Again"/>
    <bpmn:sequenceFlow id="f4" sourceRef="Again" targetRef="E"/>"#,
    )
}

#[test]
fn a_timer_expression_that_cannot_be_armed_on_a_resume_fails_the_instance_once() {
    let rig = rig(&null_timer_after_a_resume());
    start(&rig);
    assert_eq!(rig.bridge.store.borrow().timers, ["Wait"]);

    let err = fire(&rig, "Wait").expect_err("the next timer cannot be armed");
    assert_eq!(err.code, TIMER_EXPRESSION_INVALID, "{err:?}");
    {
        let store = rig.bridge.store.borrow();
        assert_eq!(store.failed.len(), 1, "one FAILED step: {:?}", store.failed);
        assert_eq!(store.failed[0].0, TIMER_EXPRESSION_INVALID);
        assert!(
            store.failed[0].1.contains("Again") && store.failed[0].1.contains("null"),
            "the cause names the timer and the result: {}",
            store.failed[0].1
        );
        assert_eq!(store.reparks, 0, "nothing was re-parked");
        assert!(store.timers.is_empty(), "no timer row is left to refire");
        assert_eq!(
            store.snapshot.as_ref().map(|s| s.status.as_str()),
            Some("FAILED")
        );
    }
    assert_eq!(
        *rig.terminal.failed.borrow(),
        [TIMER_EXPRESSION_INVALID],
        "one INSTANCE_FAILED event"
    );
    assert_eq!(rig.work.get(), 1);

    // A second fire of the same row runs nothing and fails nothing again: no silent default,
    // no retry loop.
    let again = fire(&rig, "Wait").expect_err("a FAILED instance is never resumed");
    assert_eq!(again.code, INSTANCE_FAILED, "{again:?}");
    assert_eq!(rig.work.get(), 1);
    assert_eq!(rig.bridge.store.borrow().failed.len(), 1);
    assert_eq!(rig.terminal.failed.borrow().len(), 1);
}

// ---- a step of an instance that ended, or that lost its claim -------------------------------

/// Nothing failed the instance and nobody was told it failed.
fn assert_nothing_failed(rig: &Rig) {
    assert!(rig.bridge.store.borrow().failed.is_empty());
    assert!(rig.terminal.failed.borrow().is_empty());
}

#[test]
fn a_timer_resume_of_an_ended_instance_is_stale_and_frees_its_slots() {
    let rig = rig(&timer_catch());
    *rig.body.borrow_mut() = GOOD;
    start(&rig);
    assert_eq!(rig.slots_taken(), 1);

    rig.bridge.step_refused.set(Some(NOT_SUSPENDED));
    let outcome = fire(&rig, "Wait");
    assert!(
        matches!(outcome, Ok(TimerFireOutcome::Stale)),
        "{outcome:?}"
    );
    assert_eq!(rig.slots_taken(), 0, "an ended instance holds no slot");
    assert_nothing_failed(&rig);
}

#[test]
fn a_relay_to_an_ended_instance_frees_its_slots() {
    let rig = rig(&relay());
    *rig.body.borrow_mut() = GOOD;
    start(&rig);
    assert_eq!(rig.slots_taken(), 1);

    rig.bridge.step_refused.set(Some(NOT_SUSPENDED));
    let code = dispatch_failure(drive(
        rig.engine.dispatch(&inbound("turn-in", "C-1", "r-1")),
    ));
    assert_eq!(code, NOT_SUSPENDED);
    assert_eq!(rig.slots_taken(), 0, "an ended instance holds no slot");
    assert_nothing_failed(&rig);
}

#[test]
fn a_failure_step_that_lost_its_claim_is_requeued() {
    let rig = rig(&timer_catch());
    start(&rig);

    rig.bridge.failure_refused.set(Some(CLAIM_HELD));
    let err = fire(&rig, "Wait").expect_err("the FAILED state was not stored");
    assert_eq!(err.code, CLAIM_HELD, "{err:?}");
    assert_eq!(
        err.attributes.get(ACK_DISPOSITION_ATTR).map(String::as_str),
        Some(ACK_DISPOSITION_REQUEUE)
    );
    assert_eq!(rig.slots_taken(), 1, "the instance goes on elsewhere");
}

#[test]
fn a_step_that_lost_its_claim_is_requeued_and_fails_nothing() {
    // A re-park (the relay-less timer flow that parks again) and a completion.
    for bpmn in [continue_reply(), timer_catch()] {
        let rig = rig(&bpmn);
        *rig.body.borrow_mut() = GOOD;
        start(&rig);
        let node = rig.bridge.store.borrow().timers[0].clone();

        rig.bridge.step_refused.set(Some(CLAIM_HELD));
        let err = fire(&rig, &node).expect_err("the step was not written");
        assert_eq!(err.code, CLAIM_HELD, "{err:?}");
        assert_eq!(
            err.attributes.get(ACK_DISPOSITION_ATTR).map(String::as_str),
            Some(ACK_DISPOSITION_REQUEUE)
        );
        assert_eq!(rig.slots_taken(), 1, "the instance goes on elsewhere");
        assert_nothing_failed(&rig);
    }
}

#[test]
fn an_instance_with_another_pin_is_not_run() {
    let rig = rig(&timer_catch());
    *rig.body.borrow_mut() = GOOD;
    start(&rig);
    // A damaged row: the pin names another registered deployment than the one claimed under.
    rig.bridge
        .store
        .borrow_mut()
        .snapshot
        .as_mut()
        .expect("parked")
        .deployment_id = OTHER_DEPLOYMENT.to_string();

    let err = fire(&rig, "Wait").expect_err("a damaged row is refused");
    assert_eq!(err.code, "SUTRA.RUNTIME.UNEXPECTED", "{err:?}");
    assert_eq!(rig.work.get(), 0, "no task ran");
    let store = rig.bridge.store.borrow();
    assert_eq!(store.reparks, 0);
    assert!(!store.completed);
    assert!(store.failed.is_empty());
}

// ---- a step the audit spool refuses ---------------------------------------------------------

const SPOOL_DOWN: &str = "SUTRA.AUDIT.SPOOL.SYNC_FAILED";

fn assert_offered_again(d: &Diagnostic) {
    assert_eq!(d.code, SPOOL_DOWN, "{d:?}");
    assert_eq!(
        d.attributes.get(ACK_DISPOSITION_ATTR).map(String::as_str),
        Some(ACK_DISPOSITION_REQUEUE),
        "a broker delivery goes back: {d:?}"
    );
    assert_eq!(
        d.attributes.get(TRANSIENT_ATTR).map(String::as_str),
        Some("true"),
        "the in-process sink and the timer poller retry: {d:?}"
    );
}

#[test]
fn a_resume_refused_by_the_spool_is_offered_again() {
    for bpmn in [timer_catch(), relay()] {
        let by_timer = bpmn == timer_catch();
        let rig = rig(&bpmn);
        *rig.body.borrow_mut() = GOOD;
        start(&rig);
        rig.bridge.step_refused.set(Some(SPOOL_DOWN));
        let refused = if by_timer {
            fire(&rig, "Wait").expect_err("the step cannot be committed")
        } else {
            drive(rig.engine.dispatch(&inbound("turn-in", "C-1", "r-1")))
                .expect_err("the step cannot be committed")
        };
        assert_offered_again(&refused);
        assert_nothing_failed(&rig);
    }
}

#[test]
fn no_pass_starts_while_a_step_could_not_commit() {
    // A start: nothing runs, and the delivery runs when the spool is back.
    let rig_start = rig(&timer_catch());
    rig_start.bridge.not_ready.set(true);
    let refused = drive(
        rig_start
            .engine
            .dispatch(&inbound("start-in", "C-1", "s-1")),
    )
    .expect_err("no start");
    assert_offered_again(&refused);
    assert!(rig_start.bridge.store.borrow().instance.is_none());
    assert_eq!(rig_start.slots_taken(), 0);
    rig_start.bridge.not_ready.set(false);
    start(&rig_start);
    assert!(
        rig_start.bridge.store.borrow().instance.is_some(),
        "the refused delivery left no dedup record"
    );

    // A timer and a poison wake: nothing is claimed and nothing runs.
    let rig_timer = rig(&timer_catch());
    start(&rig_timer);
    rig_timer.bridge.not_ready.set(true);
    assert_offered_again(&fire(&rig_timer, "Wait").expect_err("no fire"));
    let wake = drive(rig_timer.engine.fail_channel_call(&ChannelCallPoisonFire {
        deployment: deployment(),
        instance_id: rig_timer.bridge.instance(),
        node_id: "Wait".to_string(),
    }))
    .expect_err("no wake");
    assert_offered_again(&wake);
    assert_eq!(rig_timer.bridge.claims.get(), 0, "nothing was claimed");
    assert_eq!(rig_timer.work.get(), 0, "no task ran");
    assert_nothing_failed(&rig_timer);

    // A relay: the same, and its delivery is taken when the spool is back.
    let rig_relay = rig(&relay());
    start(&rig_relay);
    rig_relay.bridge.not_ready.set(true);
    let turn = inbound("turn-in", "C-1", "r-1");
    assert_offered_again(&drive(rig_relay.engine.dispatch(&turn)).expect_err("no relay"));
    assert_eq!(rig_relay.bridge.claims.get(), 0, "nothing was claimed");
    assert_eq!(rig_relay.work.get(), 0, "no task ran");
    rig_relay.bridge.not_ready.set(false);
    *rig_relay.body.borrow_mut() = GOOD;
    drive(rig_relay.engine.dispatch(&turn)).expect("the redelivery resumes");
    assert_eq!(rig_relay.work.get(), 1);
}

#[test]
fn a_start_refused_at_its_commit_follows_the_process_idempotency() {
    for idempotent in [false, true] {
        let bpmn = if idempotent {
            timer_catch().replacen(
                r#"<bpmn:process id="p">"#,
                r#"<bpmn:process id="p"><bpmn:extensionElements><q:process idempotent="true"/></bpmn:extensionElements>"#,
                1,
            )
        } else {
            timer_catch()
        };
        let rig = rig(&bpmn);
        rig.bridge.step_refused.set(Some(SPOOL_DOWN));
        let answer = drive(rig.engine.dispatch(&inbound("start-in", "C-1", "s-1")));
        match (idempotent, answer) {
            (true, Err(d)) => assert_offered_again(&d),
            (false, Ok(DispatchOutcome::DeadLettered { cause_code, .. })) => {
                assert_eq!(cause_code, SPOOL_DOWN);
            }
            (_, other) => panic!("idempotent={idempotent}: {other:?}"),
        }
    }
}

// ---- what a refusal says about a masked key ------------------------------------------------------

#[test]
fn an_uncorrelated_relay_does_not_name_a_masked_key() {
    let bpmn = relay()
        .replace(
            r#"<bpmn:process id="p">"#,
            r#"<bpmn:process id="p">
    <bpmn:extensionElements><q:variables><q:variable name="status" type="string" sensitive="true"/></q:variables></bpmn:extensionElements>"#,
        )
        .replace(
            r#"<q:source channel="turn-in" name="status"/>"#,
            r#"<q:source channel="turn-in" name="status"/><q:alias name="conv" expression="status"/>"#,
        );
    let rig = rig(&bpmn);

    // Nothing was started, so no instance carries the key.
    let answer = drive(
        rig.engine
            .dispatch(&inbound("turn-in", "KEY-4471-RAW", "r-1")),
    );
    let said = format!("{answer:?}");
    assert!(
        said.contains("No live instance carries alias conv="),
        "{said}"
    );
    assert!(!said.contains("KEY-4471-RAW"), "{said}");
}
