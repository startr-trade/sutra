//! Synchronous outbound calls (`ack-mode: on-complete` outbound channels), driven through the
//! router exactly as a transport drives them: `spawn_engine` + `EngineHandle::dispatch`, with a
//! fake [`InlineCaller`] standing in for the transport. The synchronous calls declare no
//! `<q:alias>`: nothing correlates their answers.
//!
//! The properties pinned here are the ones only the dispatcher can break: a fully synchronous
//! chain writes NOTHING durable; parallel calls are in flight together while their answers are
//! applied one at a time; a chain that ends at a durable park commits everything it carried in
//! ONE step; the reply answers the ORIGINAL request; timeouts, retries and failures take the
//! task's paths without ever parking a durable backoff; a failed chain releases its inbox
//! dedup row; an in-flight chain holds its channel's admission slot; and a broadcast fan-out
//! degrades to the async path; and relay- and timer-driven resumes run their chains over the
//! stored instance under its claim.

use std::collections::BTreeMap;
use std::rc::Rc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use sutra_bpmn::BpmnModelLoader;
use sutra_channels::audit::AuditListener;
use sutra_channels::audit_attempts::unsettled_attempts;
use sutra_channels::engine_scope::EngineScope;
use sutra_channels::{
    spawn_audit_shipper, AuditAttemptTracker, AuditFilesConfig, AuditSpool, AuditSpoolSender,
    HandOverSwitch, HeldRecords, JsonlFileStore, ShipperConfig,
};
use sutra_channels::{
    spawn_engine, AliasRecord, BoxFuture, ChannelBinding, ChannelEngine, ClaimHold, ClaimKey,
    CodecRegistry, Diagnostic, DispatchOutcome, DrainingSink, EngineHandle, HeldClaims, HoldState,
    InMemoryConcurrencyStore, InMemoryInboxStore, InboundChain, InboundMessage, InlineCaller,
    InlineCallerRegistry, InlineFailure, InlineResponse, InstanceBridge, InstanceClaimOutcome,
    Namespace, OutboundMessage, OutboxEmission, ScheduledStartFire, ScheduledStartOutcome,
    SuspendedInstance, TimerWaitRecord, ValidatorRegistry,
};
use sutra_executor::listener::ExecutionListener;
use sutra_executor::{
    DeploymentId, OutboundChannelRegistry, ResolvedOutboundChannel, TaskRegistry, TokenExecutor,
};
use sutra_feel::FeelValue;

const TENANT: &str = "acme";
const TIMEOUT_CODE: &str = "SUTRA.DISPATCH.CHANNEL_CALL.TIMEOUT";
const INSTANCE: &str = "33333333-1111-4111-8111-111111111111";

fn namespace() -> Namespace {
    Namespace::new(TENANT, "calls", "1.0.0")
}

fn deployment() -> DeploymentId {
    DeploymentId::of("dep-0000000000000000000000c1").expect("valid deployment id")
}

/// start(`start-in`) → sync call `A` on `svc` → reply task → end.
const SINGLE: &str = r#"<?xml version="1.0"?>
<bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL"
                  xmlns:q="urn:sutra:q:1.0">
  <bpmn:process id="single">
    <bpmn:startEvent id="S">
      <bpmn:extensionElements><q:source channel="start-in" name="req"/></bpmn:extensionElements>
    </bpmn:startEvent>
    <bpmn:serviceTask id="A" implementation="channel:svc">
      <bpmn:extensionElements>
        <q:source channel="svc-answers" name="a"/>
        <q:timeout duration="PT0.5S"/>
      </bpmn:extensionElements>
    </bpmn:serviceTask>
    <bpmn:serviceTask id="R" implementation="reply">
      <bpmn:extensionElements><q:reply/></bpmn:extensionElements>
    </bpmn:serviceTask>
    <bpmn:endEvent id="E"/>
    <bpmn:sequenceFlow id="f1" sourceRef="S" targetRef="A"/>
    <bpmn:sequenceFlow id="f2" sourceRef="A" targetRef="R"/>
    <bpmn:sequenceFlow id="f3" sourceRef="R" targetRef="E"/>
  </bpmn:process>
</bpmn:definitions>"#;

/// start → fork → sync calls `A` and `B` in parallel → join → reply → end.
const PARALLEL: &str = r#"<?xml version="1.0"?>
<bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL"
                  xmlns:q="urn:sutra:q:1.0">
  <bpmn:process id="parallel">
    <bpmn:startEvent id="S">
      <bpmn:extensionElements><q:source channel="start-in" name="req"/></bpmn:extensionElements>
    </bpmn:startEvent>
    <bpmn:parallelGateway id="Fork"/>
    <bpmn:serviceTask id="A" implementation="channel:svc">
      <bpmn:extensionElements>
        <q:source channel="svc-answers" name="a"/>
        <q:timeout duration="PT2S"/>
      </bpmn:extensionElements>
    </bpmn:serviceTask>
    <bpmn:serviceTask id="B" implementation="channel:svc">
      <bpmn:extensionElements>
        <q:source channel="svc-answers" name="b"/>
        <q:alias name="bKey" expression="event.dedupKey"/>
        <q:timeout duration="PT2S"/>
      </bpmn:extensionElements>
    </bpmn:serviceTask>
    <bpmn:parallelGateway id="Join"/>
    <bpmn:serviceTask id="R" implementation="reply">
      <bpmn:extensionElements><q:reply/></bpmn:extensionElements>
    </bpmn:serviceTask>
    <bpmn:endEvent id="E"/>
    <bpmn:sequenceFlow id="f1" sourceRef="S" targetRef="Fork"/>
    <bpmn:sequenceFlow id="f2" sourceRef="Fork" targetRef="A"/>
    <bpmn:sequenceFlow id="f3" sourceRef="Fork" targetRef="B"/>
    <bpmn:sequenceFlow id="f4" sourceRef="A" targetRef="Join"/>
    <bpmn:sequenceFlow id="f5" sourceRef="B" targetRef="Join"/>
    <bpmn:sequenceFlow id="f6" sourceRef="Join" targetRef="R"/>
    <bpmn:sequenceFlow id="f7" sourceRef="R" targetRef="E"/>
  </bpmn:process>
</bpmn:definitions>"#;

/// start(unique alias) → send (async, carried) → sync call `A` → user task (durable wait) → end.
const THEN_PARK: &str = r#"<?xml version="1.0"?>
<bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL"
                  xmlns:q="urn:sutra:q:1.0">
  <bpmn:process id="thenpark">
    <bpmn:startEvent id="S">
      <bpmn:extensionElements>
        <q:source channel="start-in" name="req"/>
        <q:alias name="e2eId" expression="event.dedupKey" unique="true" onConflict="correlate"/>
      </bpmn:extensionElements>
    </bpmn:startEvent>
    <bpmn:sendTask id="Notify">
      <bpmn:extensionElements>
        <q:send destination="notify://ops/started"/>
      </bpmn:extensionElements>
    </bpmn:sendTask>
    <bpmn:serviceTask id="A" implementation="channel:svc">
      <bpmn:extensionElements>
        <q:source channel="svc-answers" name="a"/>
        <q:timeout duration="PT2S"/>
      </bpmn:extensionElements>
    </bpmn:serviceTask>
    <bpmn:userTask id="U">
      <bpmn:extensionElements><q:source channel="relay-in" name="decision"/></bpmn:extensionElements>
    </bpmn:userTask>
    <bpmn:endEvent id="E"/>
    <bpmn:sequenceFlow id="f1" sourceRef="S" targetRef="Notify"/>
    <bpmn:sequenceFlow id="f2" sourceRef="Notify" targetRef="A"/>
    <bpmn:sequenceFlow id="f3" sourceRef="A" targetRef="U"/>
    <bpmn:sequenceFlow id="f4" sourceRef="U" targetRef="E"/>
  </bpmn:process>
</bpmn:definitions>"#;

/// The single-call shape with an inline `<q:retry>` policy.
const RETRIED: &str = r#"<?xml version="1.0"?>
<bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL"
                  xmlns:q="urn:sutra:q:1.0">
  <bpmn:process id="retried">
    <bpmn:startEvent id="S">
      <bpmn:extensionElements><q:source channel="start-in" name="req"/></bpmn:extensionElements>
    </bpmn:startEvent>
    <bpmn:serviceTask id="A" implementation="channel:svc">
      <bpmn:extensionElements>
        <q:source channel="svc-answers" name="a"/>
        <q:timeout duration="PT2S"/>
        <q:retry maxAttempts="3" initialDelay="PT0.01S" backoffCoefficient="1.0"/>
      </bpmn:extensionElements>
    </bpmn:serviceTask>
    <bpmn:serviceTask id="R" implementation="reply">
      <bpmn:extensionElements><q:reply/></bpmn:extensionElements>
    </bpmn:serviceTask>
    <bpmn:endEvent id="E"/>
    <bpmn:sequenceFlow id="f1" sourceRef="S" targetRef="A"/>
    <bpmn:sequenceFlow id="f2" sourceRef="A" targetRef="R"/>
    <bpmn:sequenceFlow id="f3" sourceRef="R" targetRef="E"/>
  </bpmn:process>
</bpmn:definitions>"#;

/// A timer-started process whose first step is a sync call.
const SCHEDULED: &str = r#"<?xml version="1.0"?>
<bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL"
                  xmlns:q="urn:sutra:q:1.0">
  <bpmn:process id="scheduled">
    <bpmn:startEvent id="T">
      <bpmn:timerEventDefinition><bpmn:timeCycle>R/PT1H</bpmn:timeCycle></bpmn:timerEventDefinition>
    </bpmn:startEvent>
    <bpmn:serviceTask id="A" implementation="channel:svc">
      <bpmn:extensionElements>
        <q:source channel="svc-answers" name="a"/>
        <q:timeout duration="PT2S"/>
      </bpmn:extensionElements>
    </bpmn:serviceTask>
    <bpmn:endEvent id="E"/>
    <bpmn:sequenceFlow id="f1" sourceRef="T" targetRef="A"/>
    <bpmn:sequenceFlow id="f2" sourceRef="A" targetRef="E"/>
  </bpmn:process>
</bpmn:definitions>"#;

/// A conversation turn: start → wait for a turn (relay) → sync call → end.
const RELAY_THEN_CALL: &str = r#"<?xml version="1.0"?>
<bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL"
                  xmlns:q="urn:sutra:q:1.0">
  <bpmn:process id="turns">
    <bpmn:startEvent id="S">
      <bpmn:extensionElements>
        <q:source channel="start-in" name="req"/>
        <q:alias name="conv" expression="header.conv" onConflict="correlate"/>
      </bpmn:extensionElements>
    </bpmn:startEvent>
    <bpmn:userTask id="U">
      <bpmn:extensionElements><q:source channel="relay-in" name="turn"/></bpmn:extensionElements>
    </bpmn:userTask>
    <bpmn:serviceTask id="A" implementation="channel:svc">
      <bpmn:extensionElements>
        <q:source channel="svc-answers" name="a"/>
        <q:timeout duration="PT2S"/>
      </bpmn:extensionElements>
    </bpmn:serviceTask>
    <bpmn:endEvent id="E"/>
    <bpmn:sequenceFlow id="f1" sourceRef="S" targetRef="U"/>
    <bpmn:sequenceFlow id="f2" sourceRef="U" targetRef="A"/>
    <bpmn:sequenceFlow id="f3" sourceRef="A" targetRef="E"/>
  </bpmn:process>
</bpmn:definitions>"#;

/// The same turn, followed by the NEXT turn's wait: the chain ends at a durable re-park.
const RELAY_THEN_CALL_THEN_WAIT: &str = r#"<?xml version="1.0"?>
<bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL"
                  xmlns:q="urn:sutra:q:1.0">
  <bpmn:process id="turns">
    <bpmn:startEvent id="S">
      <bpmn:extensionElements>
        <q:source channel="start-in" name="req"/>
        <q:alias name="conv" expression="header.conv" onConflict="correlate"/>
      </bpmn:extensionElements>
    </bpmn:startEvent>
    <bpmn:userTask id="U">
      <bpmn:extensionElements><q:source channel="relay-in" name="turn"/></bpmn:extensionElements>
    </bpmn:userTask>
    <bpmn:serviceTask id="A" implementation="channel:svc">
      <bpmn:extensionElements>
        <q:source channel="svc-answers" name="a"/>
        <q:timeout duration="PT2S"/>
      </bpmn:extensionElements>
    </bpmn:serviceTask>
    <bpmn:userTask id="Next">
      <bpmn:extensionElements><q:source channel="relay-next" name="turn2"/></bpmn:extensionElements>
    </bpmn:userTask>
    <bpmn:endEvent id="E"/>
    <bpmn:sequenceFlow id="f1" sourceRef="S" targetRef="U"/>
    <bpmn:sequenceFlow id="f2" sourceRef="U" targetRef="A"/>
    <bpmn:sequenceFlow id="f3" sourceRef="A" targetRef="Next"/>
    <bpmn:sequenceFlow id="f4" sourceRef="Next" targetRef="E"/>
  </bpmn:process>
</bpmn:definitions>"#;

/// start → timer catch → sync call → end: the timer poller's fire drives the chain.
const TIMER_THEN_CALL: &str = r#"<?xml version="1.0"?>
<bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL"
                  xmlns:q="urn:sutra:q:1.0">
  <bpmn:process id="later">
    <bpmn:startEvent id="S">
      <bpmn:extensionElements><q:source channel="start-in" name="req"/></bpmn:extensionElements>
    </bpmn:startEvent>
    <bpmn:intermediateCatchEvent id="T">
      <bpmn:timerEventDefinition><bpmn:timeDuration>PT1H</bpmn:timeDuration></bpmn:timerEventDefinition>
    </bpmn:intermediateCatchEvent>
    <bpmn:serviceTask id="A" implementation="channel:svc">
      <bpmn:extensionElements>
        <q:source channel="svc-answers" name="a"/>
        <q:timeout duration="PT2S"/>
      </bpmn:extensionElements>
    </bpmn:serviceTask>
    <bpmn:endEvent id="E"/>
    <bpmn:sequenceFlow id="f1" sourceRef="S" targetRef="T"/>
    <bpmn:sequenceFlow id="f2" sourceRef="T" targetRef="A"/>
    <bpmn:sequenceFlow id="f3" sourceRef="A" targetRef="E"/>
  </bpmn:process>
</bpmn:definitions>"#;

/// Two processes subscribed to one broadcast channel, each starting with a sync call.
const BROADCAST: &str = r#"<?xml version="1.0"?>
<bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL"
                  xmlns:q="urn:sutra:q:1.0">
  <bpmn:process id="fan1">
    <bpmn:startEvent id="S">
      <bpmn:extensionElements><q:source channel="start-in" name="req"/></bpmn:extensionElements>
    </bpmn:startEvent>
    <bpmn:serviceTask id="A" implementation="channel:svc">
      <bpmn:extensionElements>
        <q:source channel="svc-answers" name="a"/>
        <q:alias name="aKey" expression="'one'"/>
        <q:timeout duration="PT2S"/>
      </bpmn:extensionElements>
    </bpmn:serviceTask>
    <bpmn:endEvent id="E"/>
    <bpmn:sequenceFlow id="f1" sourceRef="S" targetRef="A"/>
    <bpmn:sequenceFlow id="f2" sourceRef="A" targetRef="E"/>
  </bpmn:process>
  <bpmn:process id="fan2">
    <bpmn:startEvent id="S">
      <bpmn:extensionElements><q:source channel="start-in" name="req"/></bpmn:extensionElements>
    </bpmn:startEvent>
    <bpmn:serviceTask id="A" implementation="channel:svc">
      <bpmn:extensionElements>
        <q:source channel="svc-answers" name="a"/>
        <q:alias name="aKey" expression="'two'"/>
        <q:timeout duration="PT2S"/>
      </bpmn:extensionElements>
    </bpmn:serviceTask>
    <bpmn:endEvent id="E"/>
    <bpmn:sequenceFlow id="f1" sourceRef="S" targetRef="A"/>
    <bpmn:sequenceFlow id="f2" sourceRef="A" targetRef="E"/>
  </bpmn:process>
</bpmn:definitions>"#;

// ---- the fake caller ----------------------------------------------------------------------

type Script =
    dyn Fn(usize) -> BoxFuture<'static, Result<InlineResponse, InlineFailure>> + Send + Sync;

/// An inline caller for the `fake` scheme whose answer to the n-th call (0-based) is
/// `script(n)`; it records every request and the peak number of calls in flight at once.
struct FakeCaller {
    script: Box<Script>,
    calls: AtomicUsize,
    in_flight: Arc<AtomicUsize>,
    peak: AtomicUsize,
    requests: Mutex<Vec<OutboundMessage>>,
    /// Pieces a STREAMED call emits before answering.
    chunks: Mutex<Vec<String>>,
    /// How many calls were made through `call_streaming`.
    streamed: AtomicUsize,
}

impl FakeCaller {
    fn new(
        script: impl Fn(usize) -> BoxFuture<'static, Result<InlineResponse, InlineFailure>>
            + Send
            + Sync
            + 'static,
    ) -> Arc<FakeCaller> {
        Arc::new(FakeCaller {
            script: Box::new(script),
            calls: AtomicUsize::new(0),
            in_flight: Arc::new(AtomicUsize::new(0)),
            peak: AtomicUsize::new(0),
            requests: Mutex::new(Vec::new()),
            chunks: Mutex::new(Vec::new()),
            streamed: AtomicUsize::new(0),
        })
    }

    /// A caller that streams `chunks` before each streamed answer (`"<reset>"` streams a reset).
    fn streaming(self: Arc<Self>, chunks: &[&str]) -> Arc<FakeCaller> {
        *self.chunks.lock().unwrap() = chunks.iter().map(|c| c.to_string()).collect();
        self
    }

    fn calls(&self) -> usize {
        self.calls.load(Ordering::SeqCst)
    }
}

impl InlineCaller for FakeCaller {
    fn schemes(&self) -> Vec<String> {
        vec!["fake".to_string()]
    }

    fn call<'a>(
        &'a self,
        request: &'a OutboundMessage,
    ) -> BoxFuture<'a, Result<InlineResponse, InlineFailure>> {
        let n = self.calls.fetch_add(1, Ordering::SeqCst);
        self.requests.lock().unwrap().push(request.clone());
        let now = self.in_flight.fetch_add(1, Ordering::SeqCst) + 1;
        self.peak.fetch_max(now, Ordering::SeqCst);
        let answer = (self.script)(n);
        let in_flight = Arc::clone(&self.in_flight);
        Box::pin(async move {
            let result = answer.await;
            in_flight.fetch_sub(1, Ordering::SeqCst);
            result
        })
    }

    fn call_streaming<'a>(
        &'a self,
        request: &'a OutboundMessage,
        on_chunk: sutra_channels::InlineChunkSink,
    ) -> BoxFuture<'a, Result<InlineResponse, InlineFailure>> {
        self.streamed.fetch_add(1, Ordering::SeqCst);
        for chunk in self.chunks.lock().unwrap().iter() {
            on_chunk(if chunk == "<reset>" {
                sutra_channels::InlineChunk::Reset
            } else {
                sutra_channels::InlineChunk::Text(chunk)
            });
        }
        self.call(request)
    }
}

fn json(body: &str) -> Result<InlineResponse, InlineFailure> {
    Ok(InlineResponse {
        body: body.as_bytes().to_vec(),
        content_type: Some("application/json".to_string()),
        headers: BTreeMap::new(),
    })
}

fn retryable(code: &str) -> Result<InlineResponse, InlineFailure> {
    Err(InlineFailure::Retryable(Diagnostic::error(
        code,
        "upstream unavailable",
    )))
}

// ---- the bridge: every call is a durable write (or read) the test can see -----------------

/// One `commit_park`: snapshot, alias rows, timer rows, outbox rows.
type ObservedPark = (
    SuspendedInstance,
    Vec<AliasRecord>,
    Vec<TimerWaitRecord>,
    Vec<OutboxEmission>,
);

#[derive(Default)]
struct Observed {
    /// Every bridge call by name, in order.
    trace: Vec<String>,
    parks: Vec<ObservedPark>,
    committed_emissions: Vec<OutboxEmission>,
    /// The one stored instance (relay/timer tests); every lookup and claim answers for it.
    stored: Option<SuspendedInstance>,
    /// Each `commit_repark`: the new snapshot and the waits it resolved.
    reparks: Vec<(SuspendedInstance, Vec<String>)>,
    /// In-flight marker writes, apart from `trace`: `begin <keys>` / `end`.
    markers: Vec<String>,
    /// What every dedup check answers, in place of the in-memory store.
    scripted_check: Option<sutra_channels::DedupCheckOutcome>,
    /// `begin_inline_chain` finds this delivery's key already recorded by another.
    key_already_recorded: bool,
    /// The instance ends while the chain runs: its completion is refused.
    ended_at_completion: bool,
    /// Every instance whose channel slot was freed.
    freed: Vec<String>,
    /// The claims the engine holds through the bridge.
    claims: Arc<HeldClaims>,
    /// `begin_inline_chain` hands the chain no keys, as when it wrote none of them itself.
    chain_owns_no_keys: bool,
    /// Every `forget`, and whether the store answers it.
    forgets: Vec<String>,
    forget_fails: bool,
    /// The audit of the lane, when the rig records one: each commit settles the open attempts.
    audit: Option<TestAudit>,
    /// Every park, completion and message commit is refused.
    commit_fails: bool,
    /// The text of each FAILED step.
    failed_details: Vec<String>,
}

/// The in-memory store, observable and scriptable through [`Observed`].
struct RecordingInbox {
    seen: InMemoryInboxStore,
    observed: Arc<Mutex<Observed>>,
}

#[async_trait::async_trait(?Send)]
impl sutra_channels::InboxStore for RecordingInbox {
    async fn record_seen(
        &self,
        deployment: &DeploymentId,
        channel: &str,
        event_id: &str,
    ) -> sutra_channels::DedupCheckOutcome {
        let scripted = self.observed.lock().unwrap().scripted_check;
        match scripted {
            Some(answer) => answer,
            None => self.seen.record_seen(deployment, channel, event_id).await,
        }
    }

    async fn forget(&self, deployment: &DeploymentId, channel: &str, event_id: &str) -> bool {
        let fails = {
            let mut observed = self.observed.lock().unwrap();
            observed.forgets.push(event_id.to_string());
            observed.forget_fails
        };
        !fails && self.seen.forget(deployment, channel, event_id).await
    }
}

struct RecordingBridge(Arc<Mutex<Observed>>);

fn claim_key(deployment: &DeploymentId, instance_id: &str) -> ClaimKey {
    ClaimKey {
        owner: "test-owner".to_string(),
        deployment: deployment.clone(),
        instance_id: instance_id.to_string(),
    }
}

impl RecordingBridge {
    fn note(&self, call: &str) {
        self.0.lock().unwrap().trace.push(call.to_string());
    }

    /// What the durable bridge does around a step: the lane's open attempts are settled as the
    /// commit went.
    fn audited_commit(&self) -> Result<(), Diagnostic> {
        let observed = self.0.lock().unwrap();
        let committed = !observed.commit_fails;
        if let Some(audit) = &observed.audit {
            if committed {
                audit.rows.lock().unwrap().extend(audit.tracker.held());
                audit.tracker.handed_over();
            }
            audit.tracker.settle(&audit.sender, committed);
        }
        if committed {
            Ok(())
        } else {
            Err(Diagnostic::error(
                "TEST.STORE.UNAVAILABLE",
                "the instance store is unavailable",
            ))
        }
    }
}

#[async_trait::async_trait(?Send)]
impl InstanceBridge for RecordingBridge {
    async fn commit_park(
        &self,
        _deployment: &DeploymentId,
        _instance_id: &str,
        snapshot: &SuspendedInstance,
        aliases: &[AliasRecord],
        timer_waits: &[TimerWaitRecord],
        emissions: &[OutboxEmission],
    ) -> Result<(), Diagnostic> {
        self.note("commit_park");
        self.audited_commit()?;
        self.0.lock().unwrap().stored = Some(snapshot.clone());
        self.0.lock().unwrap().parks.push((
            snapshot.clone(),
            aliases.to_vec(),
            timer_waits.to_vec(),
            emissions.to_vec(),
        ));
        Ok(())
    }

    async fn load(
        &self,
        _deployment: &DeploymentId,
        _instance_id: &str,
    ) -> Result<Option<SuspendedInstance>, Diagnostic> {
        self.note("load");
        Ok(self.0.lock().unwrap().stored.clone())
    }

    async fn find_live_alias(
        &self,
        _deployment: &DeploymentId,
        _name: &str,
        _value: &str,
    ) -> Result<Option<String>, Diagnostic> {
        // A read, not a write — but recorded so "nothing touched the store" can be asserted.
        self.note("find_live_alias");
        Ok(self
            .0
            .lock()
            .unwrap()
            .stored
            .as_ref()
            .map(|_| INSTANCE.to_string()))
    }

    async fn claim_instance(
        &self,
        _deployment: &DeploymentId,
        _instance_id: &str,
    ) -> Result<InstanceClaimOutcome, Diagnostic> {
        self.note("claim_instance");
        Ok(InstanceClaimOutcome::Granted)
    }

    fn hold_claim(
        &self,
        deployment: &DeploymentId,
        instance_id: &str,
        node: &str,
    ) -> Option<ClaimHold> {
        let claims = Arc::clone(&self.0.lock().unwrap().claims);
        Some(claims.hold(claim_key(deployment, instance_id), node))
    }

    async fn release_instance(
        &self,
        _deployment: &DeploymentId,
        _instance_id: &str,
    ) -> Result<(), Diagnostic> {
        self.note("release_instance");
        Ok(())
    }

    async fn begin_inline_chain(
        &self,
        _deployment: &DeploymentId,
        _instance_id: &str,
        dedup_keys: &[(String, String)],
    ) -> Result<Vec<(String, String)>, Diagnostic> {
        let mut observed = self.0.lock().unwrap();
        if observed.key_already_recorded {
            return Err(Diagnostic::error(
                sutra_channels::codes::INBOUND_DUPLICATE_CONCURRENT,
                "recorded by another delivery",
            ));
        }
        observed.markers.push(format!("begin {dedup_keys:?}"));
        Ok(if observed.chain_owns_no_keys {
            Vec::new()
        } else {
            dedup_keys.to_vec()
        })
    }

    async fn end_inline_chain(&self, _deployment: &DeploymentId, _instance_id: &str) {
        self.0.lock().unwrap().markers.push("end".to_string());
    }

    async fn commit_complete(
        &self,
        _deployment: &DeploymentId,
        _instance_id: &str,
        _emissions: &[OutboxEmission],
    ) -> Result<(), Diagnostic> {
        self.note("commit_complete");
        self.audited_commit()?;
        let mut observed = self.0.lock().unwrap();
        observed.stored = None;
        if observed.ended_at_completion {
            return Err(Diagnostic::error(
                "SUTRA.RUNTIME.RESUME.NOT_SUSPENDED",
                "the instance has ended",
            ));
        }
        Ok(())
    }

    async fn commit_repark(
        &self,
        _deployment: &DeploymentId,
        _instance_id: &str,
        snapshot: &SuspendedInstance,
        satisfied_wait_nodes: &[String],
        _aliases: &[AliasRecord],
        _timer_waits: &[TimerWaitRecord],
        _emissions: &[OutboxEmission],
    ) -> Result<(), Diagnostic> {
        self.note("commit_repark");
        self.audited_commit()?;
        let mut observed = self.0.lock().unwrap();
        observed
            .reparks
            .push((snapshot.clone(), satisfied_wait_nodes.to_vec()));
        observed.stored = Some(snapshot.clone());
        Ok(())
    }

    async fn commit_emissions(
        &self,
        _deployment: &DeploymentId,
        emissions: &[OutboxEmission],
    ) -> Result<(), Diagnostic> {
        self.note("commit_emissions");
        self.audited_commit()?;
        self.0
            .lock()
            .unwrap()
            .committed_emissions
            .extend(emissions.iter().cloned());
        Ok(())
    }

    async fn commit_failed(
        &self,
        _deployment: &DeploymentId,
        _instance_id: &str,
        _failure_code: &str,
        detail: &str,
    ) -> Result<(), Diagnostic> {
        self.0
            .lock()
            .unwrap()
            .failed_details
            .push(detail.to_string());
        self.note("commit_failed");
        self.audited_commit()?;
        Ok(())
    }
}

/// A reply task's output: `responseObject = {"said": <what>}`.
fn said(what: &str) -> FeelValue {
    FeelValue::Map(BTreeMap::from([(
        "responseObject".to_string(),
        FeelValue::Map(BTreeMap::from([(
            "said".to_string(),
            FeelValue::String(what.to_string()),
        )])),
    )]))
}

// ---- the channel cap's gauge, noting every slot freed --------------------------------------

struct RecordingSlots {
    inner: InMemoryConcurrencyStore,
    observed: Arc<Mutex<Observed>>,
}

#[async_trait::async_trait(?Send)]
impl sutra_channels::ConcurrencyStore for RecordingSlots {
    async fn count_active(
        &self,
        deployment: &DeploymentId,
        channel: &str,
        include_waiting: bool,
    ) -> u64 {
        self.inner
            .count_active(deployment, channel, include_waiting)
            .await
    }

    async fn record_started(&self, deployment: &DeploymentId, instance_id: &str, channel: &str) {
        self.inner
            .record_started(deployment, instance_id, channel)
            .await;
    }

    async fn record_suspended(&self, deployment: &DeploymentId, instance_id: &str) {
        self.inner.record_suspended(deployment, instance_id).await;
    }

    async fn record_resumed(&self, deployment: &DeploymentId, instance_id: &str) {
        self.inner.record_resumed(deployment, instance_id).await;
    }

    async fn record_terminal(&self, deployment: &DeploymentId, instance_id: &str) {
        self.observed
            .lock()
            .unwrap()
            .freed
            .push(instance_id.to_string());
        self.inner.record_terminal(deployment, instance_id).await;
    }
}

// ---- the engine ---------------------------------------------------------------------------

struct Rig {
    handle: EngineHandle,
    observed: Arc<Mutex<Observed>>,
}

// ---- a dedup check that fails, and who owns a chain's dedup rows ---------------------------

fn rejecting_upstream() -> Arc<FakeCaller> {
    FakeCaller::new(|_| {
        Box::pin(async move {
            Err(InlineFailure::Permanent(Diagnostic::error(
                "UPSTREAM_REJECTED",
                "422 from the counterpart",
            )))
        })
    })
}

fn answering_upstream() -> Arc<FakeCaller> {
    FakeCaller::new(|_| Box::pin(async move { json(r#"{"v":1}"#) }))
}

fn body_keyed_flow() -> &'static str {
    Box::leak(
        SINGLE
            .replace(
                r#"<q:source channel="start-in" name="req"/>"#,
                r#"<q:source channel="start-in" name="req" dedupKey="body.order"/>"#,
            )
            .into_boxed_str(),
    )
}

fn assert_retryable_refusal(refused: &Diagnostic, code: &str) {
    assert_eq!(refused.code, code);
    assert_eq!(
        refused
            .attributes
            .get(sutra_channels::ACK_DISPOSITION_ATTR)
            .map(String::as_str),
        Some(sutra_channels::ACK_DISPOSITION_REQUEUE),
        "a broker delivery goes back for redelivery"
    );
    assert_eq!(
        refused
            .attributes
            .get(sutra_channels::TRANSIENT_ATTR)
            .map(String::as_str),
        Some("true"),
        "the in-process sink retries"
    );
}

#[tokio::test(flavor = "current_thread")]
async fn an_explicit_id_whose_check_fails_is_refused_and_never_processed() {
    let caller = answering_upstream();
    let rig = rig(SINGLE, Arc::clone(&caller), None);
    rig.observed.lock().unwrap().scripted_check =
        Some(sutra_channels::DedupCheckOutcome::Unavailable);

    let refused = rig
        .handle
        .dispatch(start("k-1"))
        .await
        .expect_err("refused");
    assert_retryable_refusal(
        &refused,
        sutra_channels::codes::INBOUND_DEDUP_CHECK_UNAVAILABLE,
    );
    assert_eq!(caller.calls(), 0, "nothing ran");
    assert!(trace(&rig).is_empty(), "nothing was persisted");

    // Once the store answers, the retry of the same id runs, once.
    rig.observed.lock().unwrap().scripted_check = None;
    let retried = rig.handle.dispatch(start("k-1")).await.expect("the retry");
    assert_eq!(reply_json(&retried), serde_json::json!({"a": {"v": 1}}));
    assert_eq!(caller.calls(), 1);
    let again = rig.handle.dispatch(start("k-1")).await.expect("dedup");
    assert!(
        matches!(again, DispatchOutcome::Duplicate { .. }),
        "{again:?}"
    );
    assert_eq!(caller.calls(), 1, "processed once");
}

#[tokio::test(flavor = "current_thread")]
async fn a_declared_key_with_no_explicit_id_is_refused_when_its_check_fails() {
    let caller = answering_upstream();
    let rig = rig(body_keyed_flow(), Arc::clone(&caller), None);
    rig.observed.lock().unwrap().scripted_check =
        Some(sutra_channels::DedupCheckOutcome::Unavailable);
    let mut message = start("sha256-fallback");
    message.explicit_event_id = false;
    let refused = rig.handle.dispatch(message).await.expect_err("refused");
    assert_retryable_refusal(
        &refused,
        sutra_channels::codes::INBOUND_DEDUP_CHECK_UNAVAILABLE,
    );
    assert_eq!(caller.calls(), 0, "nothing ran");
}

#[tokio::test(flavor = "current_thread")]
async fn a_delivery_with_no_key_to_protect_never_reaches_the_check() {
    let caller = answering_upstream();
    let rig = rig(SINGLE, Arc::clone(&caller), None);
    rig.observed.lock().unwrap().scripted_check =
        Some(sutra_channels::DedupCheckOutcome::Unavailable);
    let mut message = start("sha256-fallback");
    message.explicit_event_id = false;
    let outcome = rig.handle.dispatch(message).await.expect("it runs");
    assert_eq!(reply_json(&outcome), serde_json::json!({"a": {"v": 1}}));
}

#[tokio::test(flavor = "current_thread")]
async fn an_explicit_id_is_refused_when_its_declared_key_cannot_be_checked() {
    // Both keys of one delivery go through the same check, so the second site refuses too.
    let caller = answering_upstream();
    let rig = rig(body_keyed_flow(), Arc::clone(&caller), None);
    rig.observed.lock().unwrap().scripted_check =
        Some(sutra_channels::DedupCheckOutcome::Unavailable);
    let refused = rig
        .handle
        .dispatch(start("k-1"))
        .await
        .expect_err("refused");
    assert_retryable_refusal(
        &refused,
        sutra_channels::codes::INBOUND_DEDUP_CHECK_UNAVAILABLE,
    );
    assert_eq!(caller.calls(), 0);
}

#[tokio::test(flavor = "current_thread")]
async fn a_record_in_doubt_is_refused_whatever_the_delivery_carries() {
    let caller = answering_upstream();
    let rig = rig(body_keyed_flow(), Arc::clone(&caller), None);
    rig.observed.lock().unwrap().scripted_check = Some(sutra_channels::DedupCheckOutcome::InDoubt);
    let mut message = start("sha256-fallback");
    message.explicit_event_id = false;
    let refused = rig.handle.dispatch(message).await.expect_err("refused");
    assert_retryable_refusal(&refused, sutra_channels::codes::INBOUND_DEDUP_IN_DOUBT);
    assert_eq!(caller.calls(), 0);
}

#[tokio::test(flavor = "current_thread")]
async fn a_chain_whose_key_is_already_recorded_makes_no_call_and_releases_nothing() {
    let caller = answering_upstream();
    let rig = rig(SINGLE, Arc::clone(&caller), None);
    rig.observed.lock().unwrap().key_already_recorded = true;
    let refused = rig
        .handle
        .dispatch(start("k-1"))
        .await
        .expect_err("a duplicate");
    assert_eq!(
        refused.code,
        sutra_channels::codes::INBOUND_DUPLICATE_CONCURRENT
    );
    assert_eq!(caller.calls(), 0, "the chain was abandoned before any call");
    assert!(
        rig.observed.lock().unwrap().forgets.is_empty(),
        "the record is the earlier delivery's, so it stays"
    );
}

#[tokio::test(flavor = "current_thread")]
async fn a_failed_chain_never_releases_a_key_it_does_not_own() {
    let rig = rig(SINGLE, rejecting_upstream(), None);
    rig.observed.lock().unwrap().chain_owns_no_keys = true;
    rig.handle.dispatch(start("k-1")).await.expect("handled");
    assert!(rig.observed.lock().unwrap().forgets.is_empty());
}

#[tokio::test(flavor = "current_thread")]
async fn a_failed_chain_releases_its_own_key_and_then_its_marker() {
    let rig = rig(SINGLE, rejecting_upstream(), None);
    rig.handle.dispatch(start("k-1")).await.expect("handled");
    let observed = rig.observed.lock().unwrap();
    assert_eq!(observed.forgets, ["k-1"]);
    assert_eq!(observed.markers.last().map(String::as_str), Some("end"));
}

#[tokio::test(flavor = "current_thread")]
async fn a_forget_that_fails_keeps_the_marker_so_a_redelivery_is_not_swallowed() {
    let rig = rig(SINGLE, rejecting_upstream(), None);
    rig.observed.lock().unwrap().forget_fails = true;
    rig.handle.dispatch(start("k-1")).await.expect("handled");
    let observed = rig.observed.lock().unwrap();
    assert_eq!(observed.forgets, ["k-1"]);
    assert!(
        !observed.markers.iter().any(|m| m == "end"),
        "the marker is what makes the store answer in doubt: {:?}",
        observed.markers
    );
}

/// One engine lane serving `bpmn`, with `svc` a SYNCHRONOUS outbound channel served by
/// `caller`, a json start channel, and (when `cap` is set) a concurrency cap on it.
fn rig(bpmn: &'static str, caller: Arc<FakeCaller>, cap: Option<u32>) -> Rig {
    rig_over(bpmn, caller, cap, None)
}

/// [`rig`] over an instance already STORED (parked) — the relay and timer tests.
fn rig_over(
    bpmn: &'static str,
    caller: Arc<FakeCaller>,
    cap: Option<u32>,
    stored: Option<SuspendedInstance>,
) -> Rig {
    let observed = Arc::new(Mutex::new(Observed {
        stored,
        ..Observed::default()
    }));
    let bridge_state = Arc::clone(&observed);
    let handle = spawn_engine(tokio::runtime::Handle::current(), move || {
        build_engine(bpmn, caller, cap, bridge_state, None, None)
    });
    Rig { handle, observed }
}

/// [`rig`] with `start-in` drawing from the capacity pool `lines` held in `pools`.
fn pooled_rig(
    bpmn: &'static str,
    caller: Arc<FakeCaller>,
    pools: Arc<sutra_channels::InMemoryCapacityPools>,
) -> Rig {
    let observed = Arc::new(Mutex::new(Observed::default()));
    let bridge_state = Arc::clone(&observed);
    let handle = spawn_engine(tokio::runtime::Handle::current(), move || {
        build_engine(bpmn, caller, None, bridge_state, None, Some(pools))
    });
    Rig { handle, observed }
}

/// An HTTP front over the engine: `yaml` declares the inbound channels (bound to the test
/// deployment); the engine serves them, and `svc` stays the synchronous outbound channel.
struct HttpRig {
    app: axum::Router,
    handle: EngineHandle,
    observed: Arc<Mutex<Observed>>,
}

fn http_rig(
    bpmn: &'static str,
    caller: Arc<FakeCaller>,
    yaml: &'static str,
    stored: Option<SuspendedInstance>,
) -> HttpRig {
    let mut defs = sutra_channels::load_channel_definitions(
        yaml.as_bytes(),
        TENANT,
        "calls",
        "1.0.0",
        "channels.yaml",
    )
    .expect("channels load");
    for def in &mut defs {
        def.binding.deployment = deployment();
    }
    let observed = Arc::new(Mutex::new(Observed {
        stored,
        ..Observed::default()
    }));
    let bridge_state = Arc::clone(&observed);
    let engine_defs = defs.clone();
    let handle = spawn_engine(tokio::runtime::Handle::current(), move || {
        build_engine(bpmn, caller, None, bridge_state, Some(engine_defs), None)
    });
    let app = sutra_channels::channel_router(&defs, handle.clone()).expect("router builds");
    HttpRig {
        app,
        handle,
        observed,
    }
}

struct HttpReply {
    status: u16,
    content_type: String,
    body: String,
}

async fn post(rig: &HttpRig, path: &str, conv: &str, body: &str) -> HttpReply {
    use http_body_util::BodyExt;
    use tower::util::ServiceExt;
    let request = axum::http::Request::builder()
        .method("POST")
        .uri(path)
        .header("Content-Type", "application/json")
        .header("X-Api-Key", "k")
        .header("conv", conv)
        .body(axum::body::Body::from(body.to_string()))
        .expect("request builds");
    let response = rig.app.clone().oneshot(request).await.expect("response");
    let status = response.status().as_u16();
    let content_type = response
        .headers()
        .get("content-type")
        .and_then(|v| v.to_str().ok())
        .unwrap_or("")
        .to_string();
    let bytes = response
        .into_body()
        .collect()
        .await
        .expect("body")
        .to_bytes();
    HttpReply {
        status,
        content_type,
        body: String::from_utf8_lossy(&bytes).into_owned(),
    }
}

fn build_engine(
    bpmn: &str,
    caller: Arc<FakeCaller>,
    cap: Option<u32>,
    bridge_state: Arc<Mutex<Observed>>,
    defs: Option<Vec<sutra_channels::ChannelDefinition>>,
    pools: Option<Arc<sutra_channels::InMemoryCapacityPools>>,
) -> ChannelEngine {
    let audit = bridge_state.lock().unwrap().audit.clone();
    let mut module = BpmnModelLoader::new()
        .load(bpmn.as_bytes())
        .expect("BPMN loads");
    if audit.is_some() {
        module = module.with_audit_destinations(&sutra_bpmn::AuditDestinations {
            default: Some("jsonl".to_string()),
            per_process: Default::default(),
        });
    }
    let mut outbound = OutboundChannelRegistry::new();
    outbound.register(
        &deployment(),
        ResolvedOutboundChannel::resolve("svc", "fake", "fake://svc/op", None, None, None, "none")
            .with_sync(true),
    );
    // The reply task answers with whatever the calls brought back.
    let tasks = TaskRegistry::new()
        .register("reply", |input, _ctx| {
            let FeelValue::Map(scope) = input else {
                return Ok(FeelValue::Null);
            };
            let mut answer = BTreeMap::new();
            for key in ["a", "b", "c"] {
                if let Some(v) = scope.get(key) {
                    answer.insert(key.to_string(), v.clone());
                }
            }
            Ok(FeelValue::Map(BTreeMap::from([(
                "responseObject".to_string(),
                FeelValue::Map(answer),
            )])))
        })
        .register("say-first", |_, _| Ok(said("first")))
        .register("say-second", |_, _| Ok(said("second")));
    let sink = Rc::new(DrainingSink::new());
    let listener = audit.map(|audit| {
        Rc::new(
            AuditListener::new(audit.sender, || "2026-10-24T10:00:00Z".to_string())
                .with_attempt_tracker(audit.tracker),
        )
    });
    let mut executor = TokenExecutor::builder(tasks)
        .with_feel()
        .with_outbound_channels(outbound)
        .with_emission_sink(Rc::clone(&sink) as Rc<dyn sutra_executor::EmissionSink>);
    if let Some(listener) = &listener {
        executor = executor.with_listener(Rc::clone(listener) as Rc<dyn ExecutionListener>);
    }
    let executor = executor.build();
    let mut callers = InlineCallerRegistry::new();
    callers.register(caller as Arc<dyn InlineCaller>);
    let mut start = ChannelBinding::new("start-in", namespace(), deployment(), "json");
    start.max_concurrent_instances = cap;
    start.broadcast = bpmn == BROADCAST;
    if pools.is_some() {
        start.pool = Some("lines".to_string());
    }
    let builder = ChannelEngine::builder(
        executor,
        sink,
        InboundChain::new(
            CodecRegistry::with_builtins(),
            sutra_channels::FormatRegistry::with_builtins(),
            ValidatorRegistry::new(),
        ),
    );
    let builder = match defs {
        Some(defs) => builder.with_channel_definitions(&defs),
        None => builder
            .with_binding(start)
            .with_binding(ChannelBinding::new(
                "relay-in",
                namespace(),
                deployment(),
                "json",
            )),
    };
    let builder = match pools {
        Some(pools) => {
            builder.with_capacity_pools(pools as Arc<dyn sutra_channels::CapacityPoolStore>)
        }
        None => builder,
    };
    let builder = match listener {
        Some(listener) => builder.with_audit_listener(listener),
        None => builder,
    };
    builder
        .with_module(&deployment(), &module)
        .with_instance_bridge(
            Rc::new(RecordingBridge(Arc::clone(&bridge_state))) as Rc<dyn InstanceBridge>
        )
        .with_inbox(Rc::new(RecordingInbox {
            seen: InMemoryInboxStore::new(),
            observed: Arc::clone(&bridge_state),
        }))
        .with_alias_store(Rc::new(sutra_channels::InMemoryAliasStore::new()))
        .with_concurrency_store(Rc::new(RecordingSlots {
            inner: InMemoryConcurrencyStore::new(),
            observed: bridge_state,
        }))
        .with_inline_callers(callers)
        .build()
}

fn start(key: &str) -> InboundMessage {
    InboundMessage {
        tenant: TENANT.to_string(),
        module_key: namespace().module_key(),
        channel: "start-in".to_string(),
        headers: BTreeMap::new(),
        body: br#"{"order":"o-1"}"#.to_vec().into(),
        content_type: Some("application/json".to_string()),
        idempotency_key: key.to_string(),
        explicit_event_id: true,
        received_at: "2026-10-24T10:00:00Z".to_string(),
        cloud_event: None,
    }
}

fn reply_json(outcome: &DispatchOutcome) -> serde_json::Value {
    let DispatchOutcome::Completed {
        reply: Some(reply), ..
    } = outcome
    else {
        panic!("expected a completed dispatch with a reply, got {outcome:?}");
    };
    serde_json::from_slice(reply.body.get()).expect("the reply is json")
}

fn trace(rig: &Rig) -> Vec<String> {
    rig.observed.lock().unwrap().trace.clone()
}

// ---- the chain ---------------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread")]
async fn a_sync_call_completes_without_any_store_write_and_answers_the_original_request() {
    let caller = FakeCaller::new(|_| Box::pin(async { json(r#"{"v":7}"#) }));
    let rig = rig(SINGLE, Arc::clone(&caller), None);

    let outcome = rig
        .handle
        .dispatch(start("k-1"))
        .await
        .expect("the chain completes");

    // The flow's reply rides the ORIGINAL request, carrying what the call answered.
    assert_eq!(reply_json(&outcome), serde_json::json!({"a": {"v": 7}}));
    assert_eq!(caller.calls(), 1);
    // The request went out as the outbox would have sent it: to the channel's destination.
    assert_eq!(
        caller.requests.lock().unwrap()[0].destination,
        "fake://svc/op"
    );
    // Not one bridge call — no park, no outbox row, no completion step.
    assert!(
        trace(&rig).is_empty(),
        "the chain touched the store: {:?}",
        trace(&rig)
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn parallel_sync_calls_are_in_flight_together_and_both_answers_land() {
    // Each call waits for the other to start: serial calls would never get past the barrier
    // and would time out instead.
    let barrier = Arc::new(tokio::sync::Barrier::new(2));
    let caller = FakeCaller::new(move |n| {
        let barrier = Arc::clone(&barrier);
        Box::pin(async move {
            barrier.wait().await;
            json(&format!(r#"{{"call":{n}}}"#))
        })
    });
    let rig = rig(PARALLEL, Arc::clone(&caller), None);

    let outcome = rig
        .handle
        .dispatch(start("k-1"))
        .await
        .expect("the chain completes");

    assert_eq!(
        caller.peak.load(Ordering::SeqCst),
        2,
        "both calls were in flight at once"
    );
    let reply = reply_json(&outcome);
    let mut answers = vec![reply["a"]["call"].clone(), reply["b"]["call"].clone()];
    answers.sort_by_key(|v| v.as_u64());
    assert_eq!(answers, vec![serde_json::json!(0), serde_json::json!(1)]);
    assert!(trace(&rig).is_empty(), "{:?}", trace(&rig));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_sync_call_then_a_durable_wait_commits_everything_in_one_park() {
    let caller = FakeCaller::new(|_| Box::pin(async { json(r#"{"v":1}"#) }));
    let rig = rig(THEN_PARK, Arc::clone(&caller), None);

    let outcome = rig
        .handle
        .dispatch(start("k-1"))
        .await
        .expect("the chain parks");
    assert!(
        matches!(outcome, DispatchOutcome::Completed { reply: None, .. }),
        "{outcome:?}"
    );

    let observed = rig.observed.lock().unwrap();
    // One durable write for the whole chain (the unique-alias pre-check is a read).
    assert_eq!(observed.trace, vec!["find_live_alias", "commit_park"]);
    let (snapshot, aliases, timers, emissions) = &observed.parks[0];
    assert_eq!(snapshot.waiting_nodes, vec!["U".to_string()]);
    assert!(snapshot.completed_nodes.contains(&"A".to_string()));
    assert!(
        snapshot.variables.iter().any(|(n, _)| n == "a"),
        "the call's answer is in the parked state"
    );
    // The start's alias rides the park; the sync call needed none.
    assert_eq!(
        aliases
            .iter()
            .map(|a| (a.name.as_str(), a.value.as_str()))
            .collect::<Vec<_>>(),
        vec![("e2eId", "k-1")]
    );
    // The carried async send commits with the park; the sync request never becomes a row.
    assert_eq!(emissions.len(), 1, "{emissions:?}");
    assert_eq!(emissions[0].destination, "notify://ops/started");
    // The answered call's timeout row is gone with it.
    assert!(
        timers.iter().all(|t| !t.node_id.starts_with("A")),
        "{timers:?}"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_sync_call_that_never_answers_fires_its_timeout_boundary() {
    let caller = FakeCaller::new(|_| {
        Box::pin(async {
            tokio::time::sleep(Duration::from_secs(30)).await;
            json("{}")
        })
    });
    let rig = rig(SINGLE, Arc::clone(&caller), None);

    let outcome = rig
        .handle
        .dispatch(start("k-1"))
        .await
        .expect("handled failure");
    // The route-less `<q:timeout>` boundary raises the timeout error at the task; uncaught, a
    // non-idempotent flow is dead-lettered (nothing to stamp FAILED — nothing was persisted).
    let DispatchOutcome::DeadLettered {
        cause_code, detail, ..
    } = &outcome
    else {
        panic!("expected the timeout to fail the flow, got {outcome:?}");
    };
    assert_eq!(cause_code, "SUTRA.RUNTIME.ERROR.UNCAUGHT");
    assert!(
        detail.contains(TIMEOUT_CODE),
        "the boundary's timeout error: {detail}"
    );
    assert!(trace(&rig).is_empty(), "{:?}", trace(&rig));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_retryable_failure_is_retried_inline_and_succeeds() {
    let caller = FakeCaller::new(|n| {
        Box::pin(async move {
            if n < 2 {
                retryable("UPSTREAM_BUSY")
            } else {
                json(r#"{"v":3}"#)
            }
        })
    });
    let rig = rig(RETRIED, Arc::clone(&caller), None);

    let outcome = rig
        .handle
        .dispatch(start("k-1"))
        .await
        .expect("the third attempt answers");
    assert_eq!(caller.calls(), 3);
    assert_eq!(reply_json(&outcome), serde_json::json!({"a": {"v": 3}}));
    // Retried inside the chain: no durable backoff park.
    assert!(trace(&rig).is_empty(), "{:?}", trace(&rig));
}

#[tokio::test(flavor = "multi_thread")]
async fn an_exhausted_inline_retry_takes_the_failure_path_without_a_backoff_park() {
    let caller = FakeCaller::new(|_| Box::pin(async { retryable("UPSTREAM_BUSY") }));
    let rig = rig(RETRIED, Arc::clone(&caller), None);

    let outcome = rig
        .handle
        .dispatch(start("k-1"))
        .await
        .expect("handled failure");
    assert_eq!(caller.calls(), 3, "maxAttempts bounds the inline attempts");
    let DispatchOutcome::DeadLettered {
        cause_code, detail, ..
    } = &outcome
    else {
        panic!("expected the failure path, got {outcome:?}");
    };
    assert_eq!(cause_code, "SUTRA.RUNTIME.RETRY.EXHAUSTED");
    assert!(detail.contains("UPSTREAM_BUSY"), "{detail}");
    assert!(
        trace(&rig).is_empty(),
        "never a durable backoff: {:?}",
        trace(&rig)
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_permanent_failure_fails_the_flow_and_releases_the_dedup_row() {
    let caller = FakeCaller::new(|n| {
        Box::pin(async move {
            if n == 0 {
                Err(InlineFailure::Permanent(Diagnostic::error(
                    "UPSTREAM_REJECTED",
                    "422 from the counterpart",
                )))
            } else {
                json(r#"{"v":2}"#)
            }
        })
    });
    let rig = rig(SINGLE, Arc::clone(&caller), None);

    let outcome = rig
        .handle
        .dispatch(start("k-1"))
        .await
        .expect("handled failure");
    let DispatchOutcome::DeadLettered { cause_code, .. } = &outcome else {
        panic!("expected the failure path, got {outcome:?}");
    };
    assert_eq!(cause_code, "UPSTREAM_REJECTED");
    assert_eq!(caller.calls(), 1, "a permanent failure is never retried");

    // Nothing of the failed chain was persisted, so its dedup row was released: the client's
    // retry of the SAME event id runs again rather than being swallowed as a duplicate.
    let retry = rig
        .handle
        .dispatch(start("k-1"))
        .await
        .expect("the retry runs");
    assert_eq!(reply_json(&retry), serde_json::json!({"a": {"v": 2}}));
    // …while a completed chain keeps its row.
    let duplicate = rig
        .handle
        .dispatch(start("k-1"))
        .await
        .expect("dedup answers");
    assert!(
        matches!(duplicate, DispatchOutcome::Duplicate { .. }),
        "{duplicate:?}"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn an_in_flight_chain_holds_its_admission_slot_until_it_ends() {
    let gate = Arc::new(tokio::sync::Notify::new());
    let opened = Arc::clone(&gate);
    let caller = FakeCaller::new(move |n| {
        let gate = Arc::clone(&opened);
        Box::pin(async move {
            if n == 0 {
                gate.notified().await;
            }
            json(r#"{"v":1}"#)
        })
    });
    let rig = rig(SINGLE, Arc::clone(&caller), Some(1));

    let first = {
        let handle = rig.handle.clone();
        tokio::spawn(async move { handle.dispatch(start("k-1")).await })
    };
    // Wait until the first chain's call is in flight.
    for _ in 0..200 {
        if caller.calls() == 1 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    assert_eq!(caller.calls(), 1);

    let refused = rig
        .handle
        .dispatch(start("k-2"))
        .await
        .expect_err("the cap of 1 is held by the in-flight chain");
    assert_eq!(
        refused.code, "SUTRA.INBOUND.CHANNEL_AT_CAPACITY",
        "{refused:?}"
    );

    gate.notify_one();
    first.await.unwrap().expect("the first chain completes");
    // The completed chain freed its slot.
    let third = rig
        .handle
        .dispatch(start("k-3"))
        .await
        .expect("admitted again");
    assert_eq!(reply_json(&third), serde_json::json!({"a": {"v": 1}}));
}

#[tokio::test(flavor = "multi_thread")]
async fn an_in_flight_chain_holds_its_pool_slot_until_it_ends() {
    use sutra_channels::CapacityPoolStore;
    let gate = Arc::new(tokio::sync::Notify::new());
    let opened = Arc::clone(&gate);
    let caller = FakeCaller::new(move |n| {
        let gate = Arc::clone(&opened);
        Box::pin(async move {
            if n == 0 {
                gate.notified().await;
            }
            json(r#"{"v":1}"#)
        })
    });
    let pools = Arc::new(sutra_channels::InMemoryCapacityPools::new([
        sutra_channels::CapacityPool::new("lines", 1),
    ]));
    let rig = pooled_rig(SINGLE, Arc::clone(&caller), Arc::clone(&pools));

    let first = {
        let handle = rig.handle.clone();
        tokio::spawn(async move { handle.dispatch(start("k-1")).await })
    };
    for _ in 0..200 {
        if caller.calls() == 1 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    assert_eq!(caller.calls(), 1);
    // The chain took the slot at its start, before anything was stored.
    assert_eq!(pools.usage("lines").await, (1, 0));

    let refused = rig
        .handle
        .dispatch(start("k-2"))
        .await
        .expect_err("the pool of 1 is held by the in-flight chain");
    assert_eq!(refused.code, "SUTRA.INBOUND.POOL.EXHAUSTED", "{refused:?}");

    gate.notify_one();
    first.await.unwrap().expect("the first chain completes");
    assert_eq!(
        pools.usage("lines").await,
        (0, 0),
        "the completed chain freed it"
    );
    rig.handle
        .dispatch(start("k-3"))
        .await
        .expect("admitted again");
    assert_eq!(pools.usage("lines").await, (0, 0));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_scheduled_start_drives_its_sync_call_inline() {
    let caller = FakeCaller::new(|_| Box::pin(async { json("{}") }));
    let rig = rig(SCHEDULED, Arc::clone(&caller), None);

    let outcome = rig
        .handle
        .start_scheduled(ScheduledStartFire {
            deployment: deployment(),
            tenant: TENANT.to_string(),
            module_key: namespace().module_key(),
            process_id: "scheduled".to_string(),
            node_id: "T".to_string(),
            due_at: "2026-10-24T10:00:00Z".to_string(),
            fired_at: "2026-10-24T10:00:00Z".to_string(),
        })
        .await
        .expect("the schedule fires");
    assert!(
        matches!(outcome, ScheduledStartOutcome::Started { .. }),
        "{outcome:?}"
    );
    // The poller's task is the chain's driver, as an inbound caller is for a start.
    assert_eq!(caller.calls(), 1);
    assert!(trace(&rig).is_empty(), "{:?}", trace(&rig));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_broadcast_fan_out_degrades_its_sync_calls_to_the_async_path() {
    let caller = FakeCaller::new(|_| Box::pin(async { json("{}") }));
    let rig = rig(BROADCAST, Arc::clone(&caller), None);

    rig.handle
        .dispatch(start("k-1"))
        .await
        .expect("both handlers park");
    // A fan-out answers with its last handler's outcome, so no handler may hold a chain: each
    // call goes out through the outbox with its handler's durable park.
    assert_eq!(caller.calls(), 0);
    let observed = rig.observed.lock().unwrap();
    assert_eq!(observed.parks.len(), 2);
    for (snapshot, _, timers, emissions) in &observed.parks {
        assert_eq!(snapshot.waiting_nodes, vec!["A".to_string()]);
        assert_eq!(emissions.len(), 1);
        assert_eq!(emissions[0].destination, "fake://svc/op");
        assert!(
            timers.iter().any(|t| t.node_id == "A#timeout"),
            "{timers:?}"
        );
    }
}

// ---- chains over a STORED instance (relay and timer driven) -------------------------------

fn parked(process_id: &str, waiting: &str) -> SuspendedInstance {
    SuspendedInstance {
        process_id: process_id.to_string(),
        deployment_id: deployment().value().to_string(),
        status: "SUSPENDED".to_string(),
        suspended: true,
        completed_nodes: vec!["S".to_string()],
        waiting_nodes: vec![waiting.to_string()],
        key_id: TENANT.to_string(),
        ..Default::default()
    }
}

fn turn(key: &str) -> InboundMessage {
    InboundMessage {
        channel: "relay-in".to_string(),
        headers: BTreeMap::from([("conv".to_string(), "c-1".to_string())]),
        body: br#"{"say":"hello"}"#.to_vec().into(),
        ..start(key)
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_relay_turn_makes_its_sync_call_inline_and_completes_the_stored_instance() {
    let caller = FakeCaller::new(|_| Box::pin(async { json(r#"{"answer":"hi"}"#) }));
    let rig = rig_over(
        RELAY_THEN_CALL,
        Arc::clone(&caller),
        None,
        Some(parked("turns", "U")),
    );

    let outcome = rig
        .handle
        .dispatch(turn("t-1"))
        .await
        .expect("the turn completes");
    assert!(
        matches!(outcome, DispatchOutcome::Completed { .. }),
        "{outcome:?}"
    );
    assert_eq!(
        caller.calls(),
        1,
        "the call was made inline, not through the outbox"
    );
    // Claimed once for the whole chain; the terminal step is the only write (it releases the
    // claim in its own transaction) — no intermediate re-park for the call.
    assert_eq!(
        trace(&rig),
        vec![
            "find_live_alias",
            "claim_instance",
            "load",
            "commit_complete"
        ]
    );
    let observed = rig.observed.lock().unwrap();
    assert_eq!(
        observed.markers,
        vec![
            r#"begin [("relay-in", "t-1")]"#.to_string(),
            "end".to_string()
        ],
        "the in-flight marker brackets the chain"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_relay_turn_that_reaches_the_next_wait_re_parks_once() {
    let caller = FakeCaller::new(|_| Box::pin(async { json(r#"{"answer":"hi"}"#) }));
    let rig = rig_over(
        RELAY_THEN_CALL_THEN_WAIT,
        Arc::clone(&caller),
        None,
        Some(parked("turns", "U")),
    );

    rig.handle
        .dispatch(turn("t-1"))
        .await
        .expect("the turn re-parks");
    let observed = rig.observed.lock().unwrap();
    assert_eq!(
        observed.trace,
        vec!["find_live_alias", "claim_instance", "load", "commit_repark"]
    );
    let (snapshot, satisfied) = &observed.reparks[0];
    assert_eq!(snapshot.waiting_nodes, vec!["Next".to_string()]);
    assert!(
        snapshot.variables.iter().any(|(n, _)| n == "a"),
        "the answer is parked"
    );
    assert!(
        satisfied.contains(&"U".to_string()),
        "the relayed wait is resolved: {satisfied:?}"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_failed_call_in_a_relay_turn_persists_the_instance_failed() {
    let caller = FakeCaller::new(|_| {
        Box::pin(async {
            Err(InlineFailure::Permanent(Diagnostic::error(
                "UPSTREAM_REJECTED",
                "422",
            )))
        })
    });
    let rig = rig_over(
        RELAY_THEN_CALL,
        Arc::clone(&caller),
        None,
        Some(parked("turns", "U")),
    );

    let d = rig
        .handle
        .dispatch(turn("t-1"))
        .await
        .expect_err("the resumed flow failed");
    assert_eq!(d.code, "UPSTREAM_REJECTED");
    let trace = trace(&rig);
    assert!(trace.contains(&"commit_failed".to_string()), "{trace:?}");
    assert!(
        trace.last() == Some(&"release_instance".to_string()),
        "the claim is handed back after the failure step: {trace:?}"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_second_turn_during_a_chain_bounces_retry_safe() {
    let gate = Arc::new(tokio::sync::Notify::new());
    let opened = Arc::clone(&gate);
    let caller = FakeCaller::new(move |_| {
        let gate = Arc::clone(&opened);
        Box::pin(async move {
            gate.notified().await;
            json(r#"{"answer":"hi"}"#)
        })
    });
    let rig = rig_over(
        RELAY_THEN_CALL,
        Arc::clone(&caller),
        None,
        Some(parked("turns", "U")),
    );
    let first = {
        let handle = rig.handle.clone();
        tokio::spawn(async move { handle.dispatch(turn("t-1")).await })
    };
    for _ in 0..200 {
        if caller.calls() == 1 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    // The chain's claim is re-entrant for this lane, so the second turn would be GRANTED and
    // resume a stale frontier; the lane refuses it instead.
    let d = rig
        .handle
        .dispatch(turn("t-2"))
        .await
        .expect_err("the instance is inside a chain");
    assert_eq!(d.code, "SUTRA.RUNTIME.RESUME.CLAIM_HELD", "{d:?}");
    gate.notify_one();
    first.await.unwrap().expect("the first turn completes");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_timer_fire_drives_its_sync_call_inline() {
    let caller = FakeCaller::new(|_| Box::pin(async { json(r#"{"v":1}"#) }));
    let rig = rig_over(
        TIMER_THEN_CALL,
        Arc::clone(&caller),
        None,
        Some(parked("later", "T")),
    );

    let outcome = rig
        .handle
        .fire_timer(sutra_executor::TimerFire {
            deployment: deployment(),
            instance_id: INSTANCE.to_string(),
            node_id: "T".to_string(),
            due_at: "2026-10-24T10:00:00Z".to_string(),
            fired_at: "2026-10-24T10:00:00Z".to_string(),
        })
        .await
        .expect("the fire resumes");
    assert_eq!(
        outcome,
        sutra_channels::TimerFireOutcome::Resumed {
            instance_id: INSTANCE.to_string(),
            completed: true,
        }
    );
    assert_eq!(caller.calls(), 1);
    assert_eq!(
        trace(&rig),
        vec!["claim_instance", "load", "commit_complete"]
    );
}

// ---- over HTTP: replies on relayed turns, and streamed replies ------------------------------

const HTTP_CHANNELS: &str = "channels:
  - name: start-in
    transport: http
    bind: \"POST /channels/start-in\"
    codec: json
    auth:
      scheme: apikey
      apikey:
        value: k
  - name: relay-in
    transport: http
    bind: \"POST /channels/relay-in\"
    codec: json
    auth:
      scheme: apikey
      apikey:
        value: k
  - name: relay-2
    transport: http
    bind: \"POST /channels/relay-2\"
    codec: json
    auth:
      scheme: apikey
      apikey:
        value: k
";

const SSE_CHANNELS: &str = "channels:
  - name: start-in
    transport: http
    bind: \"POST /channels/start-in\"
    codec: json
    reply-stream: sse
    auth:
      scheme: apikey
      apikey:
        value: k
";

/// A conversation: the opening request and two relayed turns, each making a sync model call
/// and replying with it — respond-and-continue mid-conversation, a plain reply at the end.
const MULTI_TURN: &str = r#"<?xml version="1.0"?>
<bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL"
                  xmlns:q="urn:sutra:q:1.0">
  <bpmn:process id="chat">
    <bpmn:startEvent id="S">
      <bpmn:extensionElements>
        <q:source channel="start-in" name="req"/>
        <q:alias name="conv" expression="header.conv" onConflict="correlate"/>
      </bpmn:extensionElements>
    </bpmn:startEvent>
    <bpmn:serviceTask id="A" implementation="channel:svc">
      <bpmn:extensionElements>
        <q:source channel="svc-answers" name="a"/>
        <q:timeout duration="PT2S"/>
      </bpmn:extensionElements>
    </bpmn:serviceTask>
    <bpmn:serviceTask id="RA" implementation="reply">
      <bpmn:extensionElements><q:reply continue="true"/></bpmn:extensionElements>
    </bpmn:serviceTask>
    <bpmn:userTask id="U1">
      <bpmn:extensionElements><q:source channel="relay-in" name="turn1"/></bpmn:extensionElements>
    </bpmn:userTask>
    <bpmn:serviceTask id="B" implementation="channel:svc">
      <bpmn:extensionElements>
        <q:source channel="svc-answers" name="b"/>
        <q:timeout duration="PT2S"/>
      </bpmn:extensionElements>
    </bpmn:serviceTask>
    <bpmn:serviceTask id="RB" implementation="reply">
      <bpmn:extensionElements><q:reply continue="true"/></bpmn:extensionElements>
    </bpmn:serviceTask>
    <bpmn:userTask id="U2">
      <bpmn:extensionElements><q:source channel="relay-2" name="turn2"/></bpmn:extensionElements>
    </bpmn:userTask>
    <bpmn:serviceTask id="C" implementation="channel:svc">
      <bpmn:extensionElements>
        <q:source channel="svc-answers" name="c"/>
        <q:timeout duration="PT2S"/>
      </bpmn:extensionElements>
    </bpmn:serviceTask>
    <bpmn:serviceTask id="RC" implementation="reply">
      <bpmn:extensionElements><q:reply/></bpmn:extensionElements>
    </bpmn:serviceTask>
    <bpmn:endEvent id="E"/>
    <bpmn:sequenceFlow id="f1" sourceRef="S" targetRef="A"/>
    <bpmn:sequenceFlow id="f2" sourceRef="A" targetRef="RA"/>
    <bpmn:sequenceFlow id="f3" sourceRef="RA" targetRef="U1"/>
    <bpmn:sequenceFlow id="f4" sourceRef="U1" targetRef="B"/>
    <bpmn:sequenceFlow id="f5" sourceRef="B" targetRef="RB"/>
    <bpmn:sequenceFlow id="f6" sourceRef="RB" targetRef="U2"/>
    <bpmn:sequenceFlow id="f7" sourceRef="U2" targetRef="C"/>
    <bpmn:sequenceFlow id="f8" sourceRef="C" targetRef="RC"/>
    <bpmn:sequenceFlow id="f9" sourceRef="RC" targetRef="E"/>
  </bpmn:process>
</bpmn:definitions>"#;

/// One streamed model call, then the reply.
const STREAMED: &str = r#"<?xml version="1.0"?>
<bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL"
                  xmlns:q="urn:sutra:q:1.0">
  <bpmn:process id="streamed">
    <bpmn:startEvent id="S">
      <bpmn:extensionElements><q:source channel="start-in" name="req"/></bpmn:extensionElements>
    </bpmn:startEvent>
    <bpmn:serviceTask id="A" implementation="channel:svc" q:stream="true">
      <bpmn:extensionElements>
        <q:source channel="svc-answers" name="a"/>
        <q:timeout duration="PT2S"/>
      </bpmn:extensionElements>
    </bpmn:serviceTask>
    <bpmn:serviceTask id="R" implementation="reply">
      <bpmn:extensionElements><q:reply/></bpmn:extensionElements>
    </bpmn:serviceTask>
    <bpmn:endEvent id="E"/>
    <bpmn:sequenceFlow id="f1" sourceRef="S" targetRef="A"/>
    <bpmn:sequenceFlow id="f2" sourceRef="A" targetRef="R"/>
    <bpmn:sequenceFlow id="f3" sourceRef="R" targetRef="E"/>
  </bpmn:process>
</bpmn:definitions>"#;

fn numbered() -> Arc<FakeCaller> {
    FakeCaller::new(|n| Box::pin(async move { json(&format!(r#"{{"n":{n}}}"#)) }))
}

#[tokio::test(flavor = "multi_thread")]
async fn each_relayed_turn_answers_with_its_own_reply() {
    let rig = http_rig(MULTI_TURN, numbered(), HTTP_CHANNELS, None);

    let opening = post(&rig, "/channels/start-in", "c-1", r#"{"hi":1}"#).await;
    assert_eq!(opening.status, 200, "{}", opening.body);
    let opening: serde_json::Value = serde_json::from_str(&opening.body).expect("json reply");
    assert_eq!(opening, serde_json::json!({"a": {"n": 0}}));
    // Respond-and-continue: the tail after the reply runs on its self-resume timer.
    continue_after(&rig, "RA").await;

    // Turn 1: the relay resumes the instance, makes its sync call inline and answers with the
    // reply THIS turn reached (RB) — not the opening's RA, which the replay walks past.
    let turn1 = post(&rig, "/channels/relay-in", "c-1", r#"{"say":"one"}"#).await;
    assert_eq!(turn1.status, 200, "{}", turn1.body);
    let turn1: serde_json::Value = serde_json::from_str(&turn1.body).expect("json reply");
    assert_eq!(turn1["b"], serde_json::json!({"n": 1}), "{turn1}");
    continue_after(&rig, "RB").await;

    // Turn 2 completes the instance and answers with RC.
    let turn2 = post(&rig, "/channels/relay-2", "c-1", r#"{"say":"two"}"#).await;
    assert_eq!(turn2.status, 200, "{}", turn2.body);
    let turn2: serde_json::Value = serde_json::from_str(&turn2.body).expect("json reply");
    assert_eq!(turn2["c"], serde_json::json!({"n": 2}), "{turn2}");

    let observed = rig.observed.lock().unwrap();
    assert_eq!(
        observed
            .trace
            .iter()
            .filter(|c| c.starts_with("commit_"))
            .collect::<Vec<_>>(),
        vec![
            "commit_park",
            "commit_repark",
            "commit_repark",
            "commit_repark",
            "commit_complete"
        ],
        "one durable step per turn, plus each respond-and-continue tail"
    );
}

/// Fire a `<q:reply continue>` node's due-now self-resume timer, as the poller would.
async fn continue_after(rig: &HttpRig, node: &str) {
    let fired = rig
        .handle
        .fire_timer(sutra_executor::TimerFire {
            deployment: deployment(),
            instance_id: INSTANCE.to_string(),
            node_id: node.to_string(),
            due_at: "2026-10-24T10:00:00Z".to_string(),
            fired_at: "2026-10-24T10:00:00Z".to_string(),
        })
        .await
        .expect("the tail runs");
    assert!(
        matches!(
            fired,
            sutra_channels::TimerFireOutcome::Resumed {
                completed: false,
                ..
            }
        ),
        "{fired:?}"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_relayed_turn_that_reaches_no_reply_answers_200_empty() {
    let rig = http_rig(
        RELAY_THEN_CALL,
        numbered(),
        HTTP_CHANNELS,
        Some(parked("turns", "U")),
    );
    let turn = post(&rig, "/channels/relay-in", "c-1", r#"{"say":"hello"}"#).await;
    assert_eq!(turn.status, 200);
    assert!(
        turn.body.is_empty(),
        "no <q:reply> in this turn: {}",
        turn.body
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_streamed_call_answers_as_server_sent_events() {
    let caller = numbered().streaming(&["Hel", "lo\nthere"]);
    let rig = http_rig(STREAMED, Arc::clone(&caller), SSE_CHANNELS, None);

    let response = post(&rig, "/channels/start-in", "c-1", r#"{"hi":1}"#).await;
    assert_eq!(response.status, 200);
    assert_eq!(response.content_type, "text/event-stream");
    // Chunks in order, then the flow's reply, then the stream closes.
    assert_eq!(
        response.body,
        "event: chunk\ndata: Hel\n\n\
         event: chunk\ndata: lo\ndata: there\n\n\
         event: reply\ndata: {\"a\":{\"n\":0}}\n\n"
    );
    assert_eq!(caller.streamed.load(Ordering::SeqCst), 1);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_channel_without_reply_stream_ignores_q_stream() {
    let caller = numbered().streaming(&["never", "seen"]);
    let rig = http_rig(STREAMED, Arc::clone(&caller), HTTP_CHANNELS, None);

    let response = post(&rig, "/channels/start-in", "c-1", r#"{"hi":1}"#).await;
    assert_eq!(response.status, 200);
    assert_ne!(response.content_type, "text/event-stream");
    let reply: serde_json::Value = serde_json::from_str(&response.body).expect("json reply");
    assert_eq!(reply, serde_json::json!({"a": {"n": 0}}));
    assert_eq!(
        caller.streamed.load(Ordering::SeqCst),
        0,
        "the call was not streamed"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_failed_streamed_call_ends_the_stream_with_its_code() {
    let caller = FakeCaller::new(|_| {
        Box::pin(async {
            Err(InlineFailure::Permanent(Diagnostic::error(
                "UPSTREAM_REJECTED",
                "the counterpart said something private",
            )))
        })
    })
    .streaming(&["partial"]);
    let rig = http_rig(STREAMED, Arc::clone(&caller), SSE_CHANNELS, None);

    let response = post(&rig, "/channels/start-in", "c-1", r#"{"hi":1}"#).await;
    assert_eq!(response.content_type, "text/event-stream");
    // The code only — never the failure's message.
    assert_eq!(
        response.body,
        "event: chunk\ndata: partial\n\nevent: error\ndata: UPSTREAM_REJECTED\n\n"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_streamed_fallback_tells_the_client_to_reset() {
    let caller = numbered().streaming(&["part", "<reset>", "whole"]);
    let rig = http_rig(STREAMED, Arc::clone(&caller), SSE_CHANNELS, None);

    let response = post(&rig, "/channels/start-in", "c-1", r#"{"hi":1}"#).await;
    assert_eq!(response.content_type, "text/event-stream");
    assert_eq!(
        response.body,
        "event: chunk\ndata: part\n\n\
         event: reset\ndata: \n\n\
         event: chunk\ndata: whole\n\n\
         event: reply\ndata: {\"a\":{\"n\":0}}\n\n"
    );
}

// ---- a reply reached before a park answers the request ------------------------------------

/// start → two replies → a durable wait (no synchronous call at all).
const REPLY_THEN_PARK: &str = r#"<?xml version="1.0"?>
<bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL"
                  xmlns:q="urn:sutra:q:1.0">
  <bpmn:process id="greets">
    <bpmn:startEvent id="S">
      <bpmn:extensionElements><q:source channel="start-in" name="req"/></bpmn:extensionElements>
    </bpmn:startEvent>
    <bpmn:serviceTask id="R1" implementation="say-first">
      <bpmn:extensionElements><q:reply/></bpmn:extensionElements>
    </bpmn:serviceTask>
    <bpmn:serviceTask id="R2" implementation="say-second">
      <bpmn:extensionElements><q:reply/></bpmn:extensionElements>
    </bpmn:serviceTask>
    <bpmn:userTask id="U">
      <bpmn:extensionElements><q:source channel="relay-in" name="turn"/></bpmn:extensionElements>
    </bpmn:userTask>
    <bpmn:endEvent id="E"/>
    <bpmn:sequenceFlow id="f1" sourceRef="S" targetRef="R1"/>
    <bpmn:sequenceFlow id="f2" sourceRef="R1" targetRef="R2"/>
    <bpmn:sequenceFlow id="f3" sourceRef="R2" targetRef="U"/>
    <bpmn:sequenceFlow id="f4" sourceRef="U" targetRef="E"/>
  </bpmn:process>
</bpmn:definitions>"#;

/// A relayed turn: wait → sync call → reply → the next wait.
const TURN_REPLY_THEN_PARK: &str = r#"<?xml version="1.0"?>
<bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL"
                  xmlns:q="urn:sutra:q:1.0">
  <bpmn:process id="turns">
    <bpmn:startEvent id="S">
      <bpmn:extensionElements>
        <q:source channel="start-in" name="req"/>
        <q:alias name="conv" expression="header.conv" onConflict="correlate"/>
      </bpmn:extensionElements>
    </bpmn:startEvent>
    <bpmn:userTask id="U">
      <bpmn:extensionElements><q:source channel="relay-in" name="turn"/></bpmn:extensionElements>
    </bpmn:userTask>
    <bpmn:serviceTask id="A" implementation="channel:svc">
      <bpmn:extensionElements>
        <q:source channel="svc-answers" name="a"/>
        <q:timeout duration="PT2S"/>
      </bpmn:extensionElements>
    </bpmn:serviceTask>
    <bpmn:serviceTask id="R" implementation="reply">
      <bpmn:extensionElements><q:reply/></bpmn:extensionElements>
    </bpmn:serviceTask>
    <bpmn:userTask id="Next">
      <bpmn:extensionElements><q:source channel="relay-next" name="turn2"/></bpmn:extensionElements>
    </bpmn:userTask>
    <bpmn:endEvent id="E"/>
    <bpmn:sequenceFlow id="f1" sourceRef="S" targetRef="U"/>
    <bpmn:sequenceFlow id="f2" sourceRef="U" targetRef="A"/>
    <bpmn:sequenceFlow id="f3" sourceRef="A" targetRef="R"/>
    <bpmn:sequenceFlow id="f4" sourceRef="R" targetRef="Next"/>
    <bpmn:sequenceFlow id="f5" sourceRef="Next" targetRef="E"/>
  </bpmn:process>
</bpmn:definitions>"#;

#[tokio::test(flavor = "multi_thread")]
async fn a_start_that_replies_then_parks_answers_with_the_last_reply() {
    let rig = rig(REPLY_THEN_PARK, numbered(), None);

    let outcome = rig
        .handle
        .dispatch(start("k-1"))
        .await
        .expect("the start parks");
    // Two replies in one pass: the LAST one rendered answers.
    assert_eq!(reply_json(&outcome), serde_json::json!({"said": "second"}));
    assert_eq!(trace(&rig), vec!["commit_park"]);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_relayed_turn_that_replies_then_parks_answers_with_its_reply() {
    let rig = rig_over(
        TURN_REPLY_THEN_PARK,
        numbered(),
        None,
        Some(parked("turns", "U")),
    );

    let outcome = rig
        .handle
        .dispatch(turn("t-1"))
        .await
        .expect("the turn re-parks");
    assert_eq!(reply_json(&outcome), serde_json::json!({"a": {"n": 0}}));
    assert_eq!(
        trace(&rig),
        vec!["find_live_alias", "claim_instance", "load", "commit_repark"]
    );
}

// ---- a loop whose wait is a synchronous call ----------------------------------------------

/// start → sync call `A` → G: `a.n < 3` calls `A` again, else reply → end.
const SYNC_LOOP: &str = r#"<?xml version="1.0"?>
<bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL"
                  xmlns:q="urn:sutra:q:1.0">
  <bpmn:process id="syncloop">
    <bpmn:startEvent id="S">
      <bpmn:extensionElements><q:source channel="start-in" name="req"/></bpmn:extensionElements>
    </bpmn:startEvent>
    <bpmn:serviceTask id="A" implementation="channel:svc">
      <bpmn:extensionElements>
        <q:source channel="svc-answers" name="a"/>
        <q:timeout duration="PT2S"/>
      </bpmn:extensionElements>
    </bpmn:serviceTask>
    <bpmn:exclusiveGateway id="G" default="out"/>
    <bpmn:serviceTask id="R" implementation="reply">
      <bpmn:extensionElements><q:reply/></bpmn:extensionElements>
    </bpmn:serviceTask>
    <bpmn:endEvent id="E"/>
    <bpmn:sequenceFlow id="f1" sourceRef="S" targetRef="A"/>
    <bpmn:sequenceFlow id="f2" sourceRef="A" targetRef="G"/>
    <bpmn:sequenceFlow id="again" sourceRef="G" targetRef="A">
      <bpmn:conditionExpression>a.n &lt; 3</bpmn:conditionExpression>
    </bpmn:sequenceFlow>
    <bpmn:sequenceFlow id="out" sourceRef="G" targetRef="R"/>
    <bpmn:sequenceFlow id="f3" sourceRef="R" targetRef="E"/>
  </bpmn:process>
</bpmn:definitions>"#;

/// start → turn wait `U` → sync call `A` → G: `a.n < 2` waits for the next turn, else end.
const TURN_CALL_LOOP: &str = r#"<?xml version="1.0"?>
<bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL"
                  xmlns:q="urn:sutra:q:1.0">
  <bpmn:process id="turnloop">
    <bpmn:startEvent id="S">
      <bpmn:extensionElements>
        <q:source channel="start-in" name="req"/>
        <q:alias name="conv" expression="header.conv" onConflict="correlate"/>
      </bpmn:extensionElements>
    </bpmn:startEvent>
    <bpmn:userTask id="U">
      <bpmn:extensionElements><q:source channel="relay-in" name="turn"/></bpmn:extensionElements>
    </bpmn:userTask>
    <bpmn:serviceTask id="A" implementation="channel:svc">
      <bpmn:extensionElements>
        <q:source channel="svc-answers" name="a"/>
        <q:timeout duration="PT2S"/>
      </bpmn:extensionElements>
    </bpmn:serviceTask>
    <bpmn:exclusiveGateway id="G" default="done"/>
    <bpmn:endEvent id="E"/>
    <bpmn:sequenceFlow id="f1" sourceRef="S" targetRef="U"/>
    <bpmn:sequenceFlow id="f2" sourceRef="U" targetRef="A"/>
    <bpmn:sequenceFlow id="f3" sourceRef="A" targetRef="G"/>
    <bpmn:sequenceFlow id="next" sourceRef="G" targetRef="U">
      <bpmn:conditionExpression>a.n &lt; 2</bpmn:conditionExpression>
    </bpmn:sequenceFlow>
    <bpmn:sequenceFlow id="done" sourceRef="G" targetRef="E"/>
  </bpmn:process>
</bpmn:definitions>"#;

/// The n-th call (0-based) answers `{"n": n + 1}`.
fn counting() -> Arc<FakeCaller> {
    FakeCaller::new(|n| Box::pin(async move { json(&format!(r#"{{"n":{}}}"#, n + 1)) }))
}

#[tokio::test(flavor = "multi_thread")]
async fn a_sync_call_in_a_loop_is_made_again_inline_on_every_iteration() {
    let caller = counting();
    let rig = rig(SYNC_LOOP, Arc::clone(&caller), None);

    let outcome = rig
        .handle
        .dispatch(start("k-loop"))
        .await
        .expect("the chain loops and completes");

    assert_eq!(caller.calls(), 3, "each iteration makes its own call");
    assert_eq!(reply_json(&outcome), serde_json::json!({"a": {"n": 3}}));
    assert!(
        trace(&rig).is_empty(),
        "a loop of sync calls is still one in-memory chain: {:?}",
        trace(&rig)
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_turn_loop_with_a_sync_call_parks_the_next_turn_as_a_new_wait() {
    let caller = counting();
    let rig = rig_over(
        TURN_CALL_LOOP,
        Arc::clone(&caller),
        None,
        Some(parked("turnloop", "U")),
    );

    rig.handle
        .dispatch(turn("t-1"))
        .await
        .expect("the first turn loops back to the turn wait");
    {
        let observed = rig.observed.lock().unwrap();
        assert_eq!(caller.calls(), 1);
        let (snapshot, resolved) = observed.reparks.last().expect("the turn re-parked");
        assert_eq!(snapshot.waiting_nodes, vec!["U".to_string()]);
        assert!(
            resolved.contains(&"U".to_string()),
            "the answered turn's wait row is resolved and the next turn's recorded fresh: \
             {resolved:?}"
        );
    }

    rig.handle
        .dispatch(turn("t-2"))
        .await
        .expect("the second turn leaves the loop");
    assert_eq!(caller.calls(), 2, "the second turn made its own call");
    assert_eq!(
        trace(&rig).last().map(String::as_str),
        Some("commit_complete")
    );
}

// ---- expression-valued timers on a synchronous call ------------------------------------------

fn leak(text: String) -> &'static str {
    Box::leak(text.into_boxed_str())
}

#[tokio::test(flavor = "multi_thread")]
async fn a_sync_calls_timeout_expression_sets_its_budget_from_the_armed_boundary() {
    // The expression resolves to PT0.5S from the request; the call never answers, so the
    // boundary fires at that budget (not at a default), exactly as the literal does.
    let bpmn = leak(SINGLE.replace(
        r#"<q:timeout duration="PT0.5S"/>"#,
        r#"<q:timeout duration="if req.order = &quot;o-1&quot; then &quot;PT0.5S&quot; else null"/>"#,
    ));
    let caller = FakeCaller::new(|_| {
        Box::pin(async {
            tokio::time::sleep(Duration::from_secs(30)).await;
            json("{}")
        })
    });
    let rig = rig(bpmn, Arc::clone(&caller), None);
    let began = std::time::Instant::now();
    let outcome = rig
        .handle
        .dispatch(start("k-1"))
        .await
        .expect("handled failure");
    let DispatchOutcome::DeadLettered { detail, .. } = &outcome else {
        panic!("expected the timeout to fail the flow, got {outcome:?}");
    };
    assert!(detail.contains(TIMEOUT_CODE), "{detail}");
    assert!(
        began.elapsed() < Duration::from_secs(10),
        "the budget came from the expression: {:?}",
        began.elapsed()
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_sync_calls_retry_delay_expression_is_armed_inline() {
    let bpmn = leak(RETRIED.replace(
        r#"initialDelay="PT0.01S""#,
        r#"initialDelay="&quot;PT0.01S&quot;""#,
    ));
    let caller = FakeCaller::new(|n| {
        Box::pin(async move {
            if n < 2 {
                retryable("UPSTREAM_BUSY")
            } else {
                json(r#"{"v":3}"#)
            }
        })
    });
    let rig = rig(bpmn, Arc::clone(&caller), None);
    let outcome = rig
        .handle
        .dispatch(start("k-1"))
        .await
        .expect("the third attempt answers");
    assert_eq!(caller.calls(), 3);
    assert_eq!(reply_json(&outcome), serde_json::json!({"a": {"v": 3}}));
    assert!(trace(&rig).is_empty(), "{:?}", trace(&rig));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_sync_call_whose_retry_delay_cannot_be_armed_takes_the_durable_path() {
    // `missing` is null: the inline policy cannot be armed, so the call is not made inline. It
    // goes out through the outbox and the instance parks for its answer or its timeout; the
    // durable path evaluates the delay again only if a retry is ever armed.
    // The durable path correlates the answer by alias, so this variant declares one.
    let bpmn = leak(
        RETRIED
            .replace(r#"initialDelay="PT0.01S""#, r#"initialDelay="missing""#)
            .replace(
                r#"<q:source channel="svc-answers" name="a"/>"#,
                r#"<q:source channel="svc-answers" name="a"/><q:alias name="aKey" expression="event.dedupKey"/>"#,
            ),
    );
    let caller = FakeCaller::new(|_| Box::pin(async { json(r#"{"v":1}"#) }));
    let rig = rig(bpmn, Arc::clone(&caller), None);
    rig.handle
        .dispatch(start("k-1"))
        .await
        .expect("the chain parks");
    assert_eq!(caller.calls(), 0, "no inline call was made");
    let observed = rig.observed.lock().unwrap();
    assert!(
        observed.trace.contains(&"commit_park".to_string()),
        "{:?}",
        observed.trace
    );
    let (snapshot, _, timers, emissions) = &observed.parks[0];
    assert_eq!(snapshot.waiting_nodes, vec!["A".to_string()]);
    assert!(
        timers.iter().any(|t| t.node_id == "A#timeout"),
        "{timers:?}"
    );
    assert_eq!(
        emissions.len(),
        1,
        "the request is an outbox row: {emissions:?}"
    );
}

// ---- a failed call raises a BPMN error on its task ----------------------------------------

const REJECTED_CODE: &str = "UPSTREAM_REJECTED";

fn rejected() -> Result<InlineResponse, InlineFailure> {
    Err(InlineFailure::Permanent(Diagnostic::error(
        REJECTED_CODE,
        "HTTP 400 (bad_request): the counterpart refused it",
    )))
}

/// Refused on every call.
fn refusing() -> Arc<FakeCaller> {
    FakeCaller::new(|_| Box::pin(async { rejected() }))
}

/// start → call `A` → reply → end; `Caught` on `A` for `UPSTREAM_REJECTED` → `Rec` → reply.
const CAUGHT_BY_CODE: &str = r#"<?xml version="1.0"?>
<bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL"
                  xmlns:q="urn:sutra:q:1.0">
  <bpmn:error id="refused" errorCode="UPSTREAM_REJECTED"/>
  <bpmn:process id="caught">
    <bpmn:startEvent id="S">
      <bpmn:extensionElements><q:source channel="start-in" name="req"/></bpmn:extensionElements>
    </bpmn:startEvent>
    <bpmn:serviceTask id="A" implementation="channel:svc">
      <bpmn:extensionElements>
        <q:source channel="svc-answers" name="a"/>
        <q:timeout duration="PT2S"/>
      </bpmn:extensionElements>
    </bpmn:serviceTask>
    <bpmn:boundaryEvent id="Caught" attachedToRef="A">
      <bpmn:errorEventDefinition errorRef="refused"/>
    </bpmn:boundaryEvent>
    <bpmn:serviceTask id="Rec">
      <bpmn:dataInputAssociation>
        <bpmn:assignment><bpmn:from>{recovered: callFailure.code, reason: callFailure.message, at: callFailure.node}</bpmn:from><bpmn:to>a</bpmn:to></bpmn:assignment>
      </bpmn:dataInputAssociation>
    </bpmn:serviceTask>
    <bpmn:serviceTask id="R" implementation="reply">
      <bpmn:extensionElements><q:reply/></bpmn:extensionElements>
    </bpmn:serviceTask>
    <bpmn:endEvent id="E"/>
    <bpmn:sequenceFlow id="f1" sourceRef="S" targetRef="A"/>
    <bpmn:sequenceFlow id="f2" sourceRef="A" targetRef="R"/>
    <bpmn:sequenceFlow id="f3" sourceRef="R" targetRef="E"/>
    <bpmn:sequenceFlow id="f4" sourceRef="Caught" targetRef="Rec"/>
    <bpmn:sequenceFlow id="f5" sourceRef="Rec" targetRef="R"/>
  </bpmn:process>
</bpmn:definitions>"#;

/// A catch-all (no code) boundary.
const CAUGHT_BY_ANY: &str = r#"<?xml version="1.0"?>
<bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL"
                  xmlns:q="urn:sutra:q:1.0">
  <bpmn:process id="caught">
    <bpmn:startEvent id="S">
      <bpmn:extensionElements><q:source channel="start-in" name="req"/></bpmn:extensionElements>
    </bpmn:startEvent>
    <bpmn:serviceTask id="A" implementation="channel:svc">
      <bpmn:extensionElements>
        <q:source channel="svc-answers" name="a"/>
        <q:timeout duration="PT2S"/>
      </bpmn:extensionElements>
    </bpmn:serviceTask>
    <bpmn:boundaryEvent id="Caught" attachedToRef="A">
      <bpmn:errorEventDefinition/>
    </bpmn:boundaryEvent>
    <bpmn:serviceTask id="Rec">
      <bpmn:dataInputAssociation>
        <bpmn:assignment><bpmn:from>{recovered: callFailure.code, reason: callFailure.message}</bpmn:from><bpmn:to>a</bpmn:to></bpmn:assignment>
      </bpmn:dataInputAssociation>
    </bpmn:serviceTask>
    <bpmn:serviceTask id="R" implementation="reply">
      <bpmn:extensionElements><q:reply/></bpmn:extensionElements>
    </bpmn:serviceTask>
    <bpmn:endEvent id="E"/>
    <bpmn:sequenceFlow id="f1" sourceRef="S" targetRef="A"/>
    <bpmn:sequenceFlow id="f2" sourceRef="A" targetRef="R"/>
    <bpmn:sequenceFlow id="f3" sourceRef="R" targetRef="E"/>
    <bpmn:sequenceFlow id="f4" sourceRef="Caught" targetRef="Rec"/>
    <bpmn:sequenceFlow id="f5" sourceRef="Rec" targetRef="R"/>
  </bpmn:process>
</bpmn:definitions>"#;

/// A boundary for a DIFFERENT code: the failure is not caught.
const CAUGHT_OTHER_CODE: &str = r#"<?xml version="1.0"?>
<bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL"
                  xmlns:q="urn:sutra:q:1.0">
  <bpmn:error id="other" errorCode="SOMETHING_ELSE"/>
  <bpmn:process id="caught">
    <bpmn:startEvent id="S">
      <bpmn:extensionElements><q:source channel="start-in" name="req"/></bpmn:extensionElements>
    </bpmn:startEvent>
    <bpmn:serviceTask id="A" implementation="channel:svc">
      <bpmn:extensionElements>
        <q:source channel="svc-answers" name="a"/>
        <q:timeout duration="PT2S"/>
      </bpmn:extensionElements>
    </bpmn:serviceTask>
    <bpmn:boundaryEvent id="Caught" attachedToRef="A">
      <bpmn:errorEventDefinition errorRef="other"/>
    </bpmn:boundaryEvent>
    <bpmn:endEvent id="E"/>
    <bpmn:endEvent id="E2"/>
    <bpmn:sequenceFlow id="f1" sourceRef="S" targetRef="A"/>
    <bpmn:sequenceFlow id="f2" sourceRef="A" targetRef="E"/>
    <bpmn:sequenceFlow id="f3" sourceRef="Caught" targetRef="E2"/>
  </bpmn:process>
</bpmn:definitions>"#;

/// No boundary on the task; a process-level error event sub-process (the enclosing scope).
const CAUGHT_BY_EVENT_SUB_PROCESS: &str = r#"<?xml version="1.0"?>
<bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL"
                  xmlns:q="urn:sutra:q:1.0">
  <bpmn:error id="refused" errorCode="UPSTREAM_REJECTED"/>
  <bpmn:process id="caught">
    <bpmn:startEvent id="S">
      <bpmn:extensionElements><q:source channel="start-in" name="req"/></bpmn:extensionElements>
    </bpmn:startEvent>
    <bpmn:serviceTask id="A" implementation="channel:svc">
      <bpmn:extensionElements>
        <q:source channel="svc-answers" name="a"/>
        <q:timeout duration="PT2S"/>
      </bpmn:extensionElements>
    </bpmn:serviceTask>
    <bpmn:endEvent id="E"/>
    <bpmn:sequenceFlow id="f1" sourceRef="S" targetRef="A"/>
    <bpmn:sequenceFlow id="f2" sourceRef="A" targetRef="E"/>
    <bpmn:subProcess id="Esp" triggeredByEvent="true">
      <bpmn:startEvent id="EspS"><bpmn:errorEventDefinition errorRef="refused"/></bpmn:startEvent>
      <bpmn:serviceTask id="EspRec">
        <bpmn:dataInputAssociation>
          <bpmn:assignment><bpmn:from>{recovered: callFailure.code}</bpmn:from><bpmn:to>a</bpmn:to></bpmn:assignment>
        </bpmn:dataInputAssociation>
      </bpmn:serviceTask>
      <bpmn:serviceTask id="EspR" implementation="reply">
        <bpmn:extensionElements><q:reply/></bpmn:extensionElements>
      </bpmn:serviceTask>
      <bpmn:endEvent id="EspE"/>
      <bpmn:sequenceFlow id="g1" sourceRef="EspS" targetRef="EspRec"/>
      <bpmn:sequenceFlow id="g2" sourceRef="EspRec" targetRef="EspR"/>
      <bpmn:sequenceFlow id="g3" sourceRef="EspR" targetRef="EspE"/>
    </bpmn:subProcess>
  </bpmn:process>
</bpmn:definitions>"#;

/// The call retries; a boundary catches what the retries could not fix.
const RETRIED_THEN_CAUGHT: &str = r#"<?xml version="1.0"?>
<bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL"
                  xmlns:q="urn:sutra:q:1.0">
  <bpmn:error id="busy" errorCode="UPSTREAM_BUSY"/>
  <bpmn:error id="timedOut" errorCode="SUTRA.DISPATCH.CHANNEL_CALL.TIMEOUT"/>
  <bpmn:process id="caught">
    <bpmn:startEvent id="S">
      <bpmn:extensionElements><q:source channel="start-in" name="req"/></bpmn:extensionElements>
    </bpmn:startEvent>
    <bpmn:serviceTask id="A" implementation="channel:svc">
      <bpmn:extensionElements>
        <q:source channel="svc-answers" name="a"/>
        <q:timeout duration="PT0.5S"/>
        <q:retry maxAttempts="3" initialDelay="PT0.01S" backoffCoefficient="1.0"/>
      </bpmn:extensionElements>
    </bpmn:serviceTask>
    <bpmn:boundaryEvent id="Caught" attachedToRef="A">
      <bpmn:errorEventDefinition errorRef="busy"/>
    </bpmn:boundaryEvent>
    <bpmn:boundaryEvent id="TooSlow" attachedToRef="A">
      <bpmn:errorEventDefinition errorRef="timedOut"/>
    </bpmn:boundaryEvent>
    <bpmn:serviceTask id="Rec">
      <bpmn:dataInputAssociation>
        <bpmn:assignment><bpmn:from>{recovered: callFailure.code, via: "busy"}</bpmn:from><bpmn:to>a</bpmn:to></bpmn:assignment>
      </bpmn:dataInputAssociation>
    </bpmn:serviceTask>
    <bpmn:serviceTask id="Slow">
      <bpmn:dataInputAssociation>
        <bpmn:assignment><bpmn:from>{recovered: callFailure.code, via: "slow"}</bpmn:from><bpmn:to>a</bpmn:to></bpmn:assignment>
      </bpmn:dataInputAssociation>
    </bpmn:serviceTask>
    <bpmn:serviceTask id="R" implementation="reply">
      <bpmn:extensionElements><q:reply/></bpmn:extensionElements>
    </bpmn:serviceTask>
    <bpmn:endEvent id="E"/>
    <bpmn:sequenceFlow id="f1" sourceRef="S" targetRef="A"/>
    <bpmn:sequenceFlow id="f2" sourceRef="A" targetRef="R"/>
    <bpmn:sequenceFlow id="f3" sourceRef="R" targetRef="E"/>
    <bpmn:sequenceFlow id="f4" sourceRef="Caught" targetRef="Rec"/>
    <bpmn:sequenceFlow id="f5" sourceRef="Rec" targetRef="R"/>
    <bpmn:sequenceFlow id="f6" sourceRef="TooSlow" targetRef="Slow"/>
    <bpmn:sequenceFlow id="f7" sourceRef="Slow" targetRef="R"/>
  </bpmn:process>
</bpmn:definitions>"#;

/// Separate routes for a refusal and for the `<q:timeout>`'s error, on one policy-less call.
const REFUSED_OR_TIMED_OUT: &str = r#"<?xml version="1.0"?>
<bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL"
                  xmlns:q="urn:sutra:q:1.0">
  <bpmn:error id="timedOut" errorCode="SUTRA.DISPATCH.CHANNEL_CALL.TIMEOUT"/>
  <bpmn:process id="caught">
    <bpmn:startEvent id="S">
      <bpmn:extensionElements><q:source channel="start-in" name="req"/></bpmn:extensionElements>
    </bpmn:startEvent>
    <bpmn:serviceTask id="A" implementation="channel:svc">
      <bpmn:extensionElements>
        <q:source channel="svc-answers" name="a"/>
        <q:timeout duration="PT0.3S"/>
      </bpmn:extensionElements>
    </bpmn:serviceTask>
    <bpmn:boundaryEvent id="TooSlow" attachedToRef="A">
      <bpmn:errorEventDefinition errorRef="timedOut"/>
    </bpmn:boundaryEvent>
    <bpmn:boundaryEvent id="AnyOther" attachedToRef="A">
      <bpmn:errorEventDefinition/>
    </bpmn:boundaryEvent>
    <bpmn:serviceTask id="Slow">
      <bpmn:dataInputAssociation>
        <bpmn:assignment><bpmn:from>{route: "slow", code: callFailure.code}</bpmn:from><bpmn:to>a</bpmn:to></bpmn:assignment>
      </bpmn:dataInputAssociation>
    </bpmn:serviceTask>
    <bpmn:serviceTask id="Other">
      <bpmn:dataInputAssociation>
        <bpmn:assignment><bpmn:from>{route: "other", code: callFailure.code}</bpmn:from><bpmn:to>a</bpmn:to></bpmn:assignment>
      </bpmn:dataInputAssociation>
    </bpmn:serviceTask>
    <bpmn:serviceTask id="R" implementation="reply">
      <bpmn:extensionElements><q:reply/></bpmn:extensionElements>
    </bpmn:serviceTask>
    <bpmn:endEvent id="E"/>
    <bpmn:sequenceFlow id="f1" sourceRef="S" targetRef="A"/>
    <bpmn:sequenceFlow id="f2" sourceRef="A" targetRef="R"/>
    <bpmn:sequenceFlow id="f3" sourceRef="R" targetRef="E"/>
    <bpmn:sequenceFlow id="f4" sourceRef="TooSlow" targetRef="Slow"/>
    <bpmn:sequenceFlow id="f5" sourceRef="Slow" targetRef="R"/>
    <bpmn:sequenceFlow id="f6" sourceRef="AnyOther" targetRef="Other"/>
    <bpmn:sequenceFlow id="f7" sourceRef="Other" targetRef="R"/>
  </bpmn:process>
</bpmn:definitions>"#;

/// An inline chain: `A` answers, `B` is refused and caught, `C` runs on the recovery path.
const CHAIN_CAUGHT: &str = r#"<?xml version="1.0"?>
<bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL"
                  xmlns:q="urn:sutra:q:1.0">
  <bpmn:process id="caught">
    <bpmn:startEvent id="S">
      <bpmn:extensionElements><q:source channel="start-in" name="req"/></bpmn:extensionElements>
    </bpmn:startEvent>
    <bpmn:serviceTask id="A" implementation="channel:svc">
      <bpmn:extensionElements>
        <q:source channel="svc-answers" name="a"/>
        <q:timeout duration="PT2S"/>
      </bpmn:extensionElements>
    </bpmn:serviceTask>
    <bpmn:serviceTask id="B" implementation="channel:svc">
      <bpmn:extensionElements>
        <q:source channel="svc-answers" name="b"/>
        <q:timeout duration="PT2S"/>
      </bpmn:extensionElements>
    </bpmn:serviceTask>
    <bpmn:boundaryEvent id="Caught" attachedToRef="B">
      <bpmn:errorEventDefinition/>
    </bpmn:boundaryEvent>
    <bpmn:serviceTask id="C" implementation="channel:svc">
      <bpmn:extensionElements>
        <q:source channel="svc-answers" name="c"/>
        <q:timeout duration="PT2S"/>
      </bpmn:extensionElements>
    </bpmn:serviceTask>
    <bpmn:serviceTask id="R" implementation="reply">
      <bpmn:extensionElements><q:reply/></bpmn:extensionElements>
    </bpmn:serviceTask>
    <bpmn:endEvent id="E"/>
    <bpmn:sequenceFlow id="f1" sourceRef="S" targetRef="A"/>
    <bpmn:sequenceFlow id="f2" sourceRef="A" targetRef="B"/>
    <bpmn:sequenceFlow id="f3" sourceRef="B" targetRef="R"/>
    <bpmn:sequenceFlow id="f4" sourceRef="R" targetRef="E"/>
    <bpmn:sequenceFlow id="f5" sourceRef="Caught" targetRef="C"/>
    <bpmn:sequenceFlow id="f6" sourceRef="C" targetRef="R"/>
  </bpmn:process>
</bpmn:definitions>"#;

/// A relay turn's call, caught: a stored instance finishes down the recovery path.
const RELAY_CALL_CAUGHT: &str = r#"<?xml version="1.0"?>
<bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL"
                  xmlns:q="urn:sutra:q:1.0">
  <bpmn:process id="turns">
    <bpmn:startEvent id="S">
      <bpmn:extensionElements>
        <q:source channel="start-in" name="req"/>
        <q:alias name="conv" expression="header.conv" onConflict="correlate"/>
      </bpmn:extensionElements>
    </bpmn:startEvent>
    <bpmn:userTask id="U">
      <bpmn:extensionElements><q:source channel="relay-in" name="turn"/></bpmn:extensionElements>
    </bpmn:userTask>
    <bpmn:serviceTask id="A" implementation="channel:svc">
      <bpmn:extensionElements>
        <q:source channel="svc-answers" name="a"/>
        <q:timeout duration="PT2S"/>
      </bpmn:extensionElements>
    </bpmn:serviceTask>
    <bpmn:boundaryEvent id="Caught" attachedToRef="A">
      <bpmn:errorEventDefinition/>
    </bpmn:boundaryEvent>
    <bpmn:endEvent id="E"/>
    <bpmn:endEvent id="Recovered"/>
    <bpmn:sequenceFlow id="f1" sourceRef="S" targetRef="U"/>
    <bpmn:sequenceFlow id="f2" sourceRef="U" targetRef="A"/>
    <bpmn:sequenceFlow id="f3" sourceRef="A" targetRef="E"/>
    <bpmn:sequenceFlow id="f4" sourceRef="Caught" targetRef="Recovered"/>
  </bpmn:process>
</bpmn:definitions>"#;

/// The boundary loops back to the call, which carries a `<q:retry>`: every trip round has its
/// own budget.
const CAUGHT_THEN_LOOP: &str = r#"<?xml version="1.0"?>
<bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL"
                  xmlns:q="urn:sutra:q:1.0">
  <bpmn:process id="caught">
    <bpmn:startEvent id="S">
      <bpmn:extensionElements><q:source channel="start-in" name="req"/></bpmn:extensionElements>
    </bpmn:startEvent>
    <bpmn:serviceTask id="A" implementation="channel:svc">
      <bpmn:extensionElements>
        <q:source channel="svc-answers" name="a"/>
        <q:timeout duration="PT2S"/>
        <q:retry maxAttempts="2" initialDelay="PT0.01S" backoffCoefficient="1.0"/>
      </bpmn:extensionElements>
    </bpmn:serviceTask>
    <bpmn:boundaryEvent id="Caught" attachedToRef="A">
      <bpmn:errorEventDefinition/>
    </bpmn:boundaryEvent>
    <bpmn:serviceTask id="R" implementation="reply">
      <bpmn:extensionElements><q:reply/></bpmn:extensionElements>
    </bpmn:serviceTask>
    <bpmn:endEvent id="E"/>
    <bpmn:sequenceFlow id="f1" sourceRef="S" targetRef="A"/>
    <bpmn:sequenceFlow id="f2" sourceRef="A" targetRef="R"/>
    <bpmn:sequenceFlow id="f3" sourceRef="R" targetRef="E"/>
    <bpmn:sequenceFlow id="f4" sourceRef="Caught" targetRef="A"/>
  </bpmn:process>
</bpmn:definitions>"#;

/// A parallel branch's call is caught and reaches the join; the other branch parks durably and
/// reaches the join on a later pass.
const CAUGHT_THEN_JOIN: &str = r#"<?xml version="1.0"?>
<bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL"
                  xmlns:q="urn:sutra:q:1.0">
  <bpmn:process id="turns">
    <bpmn:startEvent id="S">
      <bpmn:extensionElements>
        <q:source channel="start-in" name="req"/>
        <q:alias name="conv" expression="header.conv" onConflict="correlate"/>
      </bpmn:extensionElements>
    </bpmn:startEvent>
    <bpmn:parallelGateway id="Fork"/>
    <bpmn:serviceTask id="A" implementation="channel:svc">
      <bpmn:extensionElements>
        <q:source channel="svc-answers" name="a"/>
        <q:timeout duration="PT2S"/>
      </bpmn:extensionElements>
    </bpmn:serviceTask>
    <bpmn:boundaryEvent id="Caught" attachedToRef="A">
      <bpmn:errorEventDefinition/>
    </bpmn:boundaryEvent>
    <bpmn:userTask id="U">
      <bpmn:extensionElements><q:source channel="relay-in" name="turn"/></bpmn:extensionElements>
    </bpmn:userTask>
    <bpmn:exclusiveGateway id="Merge"/>
    <bpmn:parallelGateway id="Join"/>
    <bpmn:endEvent id="E"/>
    <bpmn:sequenceFlow id="f1" sourceRef="S" targetRef="Fork"/>
    <bpmn:sequenceFlow id="f2" sourceRef="Fork" targetRef="A"/>
    <bpmn:sequenceFlow id="f3" sourceRef="Fork" targetRef="U"/>
    <bpmn:sequenceFlow id="f4" sourceRef="Caught" targetRef="Merge"/>
    <bpmn:sequenceFlow id="f5" sourceRef="A" targetRef="Merge"/>
    <bpmn:sequenceFlow id="f8" sourceRef="Merge" targetRef="Join"/>
    <bpmn:sequenceFlow id="f6" sourceRef="U" targetRef="Join"/>
    <bpmn:sequenceFlow id="f7" sourceRef="Join" targetRef="E"/>
  </bpmn:process>
</bpmn:definitions>"#;

#[tokio::test(flavor = "multi_thread")]
async fn a_refused_call_is_caught_by_a_boundary_on_its_code_and_the_flow_reads_the_reason() {
    let caller = refusing();
    let rig = rig(CAUGHT_BY_CODE, Arc::clone(&caller), None);

    let outcome = rig
        .handle
        .dispatch(start("k-1"))
        .await
        .expect("the recovery path completes");

    assert_eq!(
        reply_json(&outcome),
        serde_json::json!({"a": {
            "recovered": REJECTED_CODE,
            "reason": "HTTP 400 (bad_request): the counterpart refused it",
            "at": "A",
        }})
    );
    assert_eq!(caller.calls(), 1, "a permanent failure is never retried");
    assert!(
        trace(&rig).is_empty(),
        "a fully inline chain stays out of the store: {:?}",
        trace(&rig)
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_refused_call_is_caught_by_a_catch_all_boundary() {
    let rig = rig(CAUGHT_BY_ANY, refusing(), None);
    let outcome = rig
        .handle
        .dispatch(start("k-1"))
        .await
        .expect("the recovery path completes");
    assert_eq!(
        reply_json(&outcome)["a"]["recovered"],
        serde_json::json!(REJECTED_CODE)
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_boundary_on_another_code_leaves_the_failure_uncaught() {
    let rig = rig(CAUGHT_OTHER_CODE, refusing(), None);
    let outcome = rig
        .handle
        .dispatch(start("k-1"))
        .await
        .expect("handled failure");
    let DispatchOutcome::DeadLettered {
        cause_code, detail, ..
    } = &outcome
    else {
        panic!("expected the failure path, got {outcome:?}");
    };
    assert_eq!(cause_code, REJECTED_CODE);
    assert_eq!(
        detail, "HTTP 400 (bad_request): the counterpart refused it",
        "an uncaught failure surfaces exactly as it did"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_refused_call_with_no_boundary_is_caught_by_the_process_event_sub_process() {
    let rig = rig(CAUGHT_BY_EVENT_SUB_PROCESS, refusing(), None);
    let outcome = rig
        .handle
        .dispatch(start("k-1"))
        .await
        .expect("the event sub-process completes");
    let DispatchOutcome::Completed { outputs, .. } = &outcome else {
        panic!("expected the flow to complete, got {outcome:?}");
    };
    assert_eq!(
        outputs["a"],
        serde_json::json!({"recovered": REJECTED_CODE})
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn an_exhausted_retry_raises_the_underlying_code_on_the_task() {
    let caller = FakeCaller::new(|_| Box::pin(async { retryable("UPSTREAM_BUSY") }));
    let rig = rig(RETRIED_THEN_CAUGHT, Arc::clone(&caller), None);
    let outcome = rig
        .handle
        .dispatch(start("k-1"))
        .await
        .expect("the recovery path completes");
    assert_eq!(caller.calls(), 3, "the budget is spent before the catch");
    assert_eq!(
        reply_json(&outcome),
        serde_json::json!({"a": {"recovered": "UPSTREAM_BUSY", "via": "busy"}})
    );
    assert!(trace(&rig).is_empty(), "{:?}", trace(&rig));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_timeout_under_a_retry_policy_is_caught_on_the_timeout_code() {
    let caller = FakeCaller::new(|_| {
        Box::pin(async {
            tokio::time::sleep(Duration::from_secs(5)).await;
            json("{}")
        })
    });
    let rig = rig(RETRIED_THEN_CAUGHT, caller, None);
    let outcome = rig
        .handle
        .dispatch(start("k-1"))
        .await
        .expect("the recovery path completes");
    assert_eq!(
        reply_json(&outcome),
        serde_json::json!({"a": {"recovered": TIMEOUT_CODE, "via": "slow"}})
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_timeout_still_takes_the_timeout_boundary_and_a_refusal_the_other() {
    let slow = FakeCaller::new(|_| {
        Box::pin(async {
            tokio::time::sleep(Duration::from_secs(5)).await;
            json("{}")
        })
    });
    let rig_slow = rig(REFUSED_OR_TIMED_OUT, slow, None);
    let outcome = rig_slow
        .handle
        .dispatch(start("k-1"))
        .await
        .expect("the timeout route completes");
    assert_eq!(
        reply_json(&outcome),
        serde_json::json!({"a": {"route": "slow", "code": TIMEOUT_CODE}})
    );

    let rig_refused = rig(REFUSED_OR_TIMED_OUT, refusing(), None);
    let outcome = rig_refused
        .handle
        .dispatch(start("k-2"))
        .await
        .expect("the catch-all route completes");
    assert_eq!(
        reply_json(&outcome),
        serde_json::json!({"a": {"route": "other", "code": REJECTED_CODE}})
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_caught_failure_keeps_an_inline_chain_going() {
    let caller = FakeCaller::new(|n| {
        Box::pin(async move {
            match n {
                1 => rejected(),
                _ => json(&format!(r#"{{"n":{n}}}"#)),
            }
        })
    });
    let rig = rig(CHAIN_CAUGHT, Arc::clone(&caller), None);
    let outcome = rig
        .handle
        .dispatch(start("k-1"))
        .await
        .expect("the chain completes");
    assert_eq!(caller.calls(), 3, "A, then B refused, then C");
    assert_eq!(
        reply_json(&outcome),
        serde_json::json!({"a": {"n": 0}, "c": {"n": 2}})
    );
    assert!(trace(&rig).is_empty(), "{:?}", trace(&rig));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_caught_failure_in_a_relay_turn_completes_the_stored_instance_once() {
    let caller = refusing();
    let rig = rig_over(
        RELAY_CALL_CAUGHT,
        Arc::clone(&caller),
        None,
        Some(parked("turns", "U")),
    );
    let outcome = rig
        .handle
        .dispatch(turn("t-1"))
        .await
        .expect("the turn completes");
    assert!(
        matches!(outcome, DispatchOutcome::Completed { .. }),
        "{outcome:?}"
    );
    let steps = trace(&rig);
    assert!(!steps.contains(&"commit_failed".to_string()), "{steps:?}");
    assert_eq!(
        steps.iter().filter(|s| *s == "commit_complete").count(),
        1,
        "{steps:?}"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_replayed_delivery_of_a_caught_failure_does_not_run_again() {
    let caller = refusing();
    let rig = rig(CAUGHT_BY_ANY, Arc::clone(&caller), None);
    rig.handle
        .dispatch(start("k-1"))
        .await
        .expect("the recovery path completes");
    let replay = rig.handle.dispatch(start("k-1")).await.expect("dedup");
    assert!(
        matches!(replay, DispatchOutcome::Duplicate { .. }),
        "{replay:?}"
    );
    assert_eq!(caller.calls(), 1, "no second call, no second completion");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_loop_after_the_catch_runs_the_call_again_with_a_fresh_budget() {
    // Trip 1 spends its two attempts and is caught; trip 2 has two attempts of its own.
    let caller = FakeCaller::new(|n| {
        Box::pin(async move {
            match n {
                0..=2 => retryable("UPSTREAM_BUSY"),
                _ => json(r#"{"v":1}"#),
            }
        })
    });
    let rig = rig(CAUGHT_THEN_LOOP, Arc::clone(&caller), None);
    let outcome = rig
        .handle
        .dispatch(start("k-1"))
        .await
        .expect("the loop completes");
    assert_eq!(caller.calls(), 4);
    assert_eq!(reply_json(&outcome), serde_json::json!({"a": {"v": 1}}));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_caught_branch_still_counts_at_a_join_reached_on_a_later_pass() {
    // The first pass: `A` is refused and caught, reaching the join; `U` parks.
    let rig_first = rig(CAUGHT_THEN_JOIN, refusing(), None);
    rig_first
        .handle
        .dispatch(start("k-1"))
        .await
        .expect("the instance parks at U");
    let snapshot = rig_first.observed.lock().unwrap().parks[0].0.clone();
    assert_eq!(snapshot.waiting_nodes, vec!["U".to_string()]);

    // The later pass, over what that park stored: `U` completes the join.
    let rig_later = rig_over(CAUGHT_THEN_JOIN, refusing(), None, Some(snapshot));
    let outcome = rig_later
        .handle
        .dispatch(turn("t-1"))
        .await
        .expect("the join completes");
    assert!(
        matches!(outcome, DispatchOutcome::Completed { .. }),
        "{outcome:?}"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_caller_waiting_on_http_gets_the_recovery_reply_when_caught() {
    let rig = http_rig(CAUGHT_BY_ANY, refusing(), HTTP_CHANNELS, None);
    let reply = post(&rig, "/channels/start-in", "c-1", r#"{"hi":1}"#).await;
    assert_eq!(reply.status, 200, "{}", reply.body);
    let reply: serde_json::Value = serde_json::from_str(&reply.body).expect("json");
    assert_eq!(reply["a"]["recovered"], serde_json::json!(REJECTED_CODE));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_caller_waiting_on_http_gets_the_failure_when_uncaught() {
    let rig = http_rig(SINGLE, refusing(), HTTP_CHANNELS, None);
    let reply = post(&rig, "/channels/start-in", "c-1", r#"{"hi":1}"#).await;
    assert_eq!(reply.status, 500, "{}", reply.body);
    let problem: serde_json::Value = serde_json::from_str(&reply.body).expect("json");
    assert_eq!(problem["code"], serde_json::json!(REJECTED_CODE));
    assert_eq!(
        problem["detail"],
        serde_json::json!("HTTP 400 (bad_request): the counterpart refused it")
    );
}

#[test]
fn a_call_inside_a_sub_process_is_refused_at_load_so_no_catch_is_needed_there() {
    let bpmn = r#"<?xml version="1.0"?>
<bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL"
                  xmlns:q="urn:sutra:q:1.0">
  <bpmn:process id="nested">
    <bpmn:startEvent id="S"/>
    <bpmn:subProcess id="Sub">
      <bpmn:startEvent id="SubS"/>
      <bpmn:serviceTask id="A" implementation="channel:svc">
        <bpmn:extensionElements><q:timeout duration="PT2S"/></bpmn:extensionElements>
      </bpmn:serviceTask>
      <bpmn:endEvent id="SubE"/>
      <bpmn:sequenceFlow id="g1" sourceRef="SubS" targetRef="A"/>
      <bpmn:sequenceFlow id="g2" sourceRef="A" targetRef="SubE"/>
    </bpmn:subProcess>
    <bpmn:endEvent id="E"/>
    <bpmn:sequenceFlow id="f1" sourceRef="S" targetRef="Sub"/>
    <bpmn:sequenceFlow id="f2" sourceRef="Sub" targetRef="E"/>
  </bpmn:process>
</bpmn:definitions>"#;
    let refused = BpmnModelLoader::new().load(bpmn.as_bytes()).err();
    let refused = refused.expect("the loader refuses a channel call inside a sub-process");
    assert!(
        format!("{refused:?}").contains("SUTRA.DISPATCH.TIMER.UNSUPPORTED"),
        "{refused:?}"
    );
}

/// The call's output mapping cannot be evaluated: its answer is refused.
const ANSWER_REFUSED: &str = r#"<?xml version="1.0"?>
<bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL"
                  xmlns:q="urn:sutra:q:1.0">
  <bpmn:process id="caught">
    <bpmn:startEvent id="S">
      <bpmn:extensionElements><q:source channel="start-in" name="req"/></bpmn:extensionElements>
    </bpmn:startEvent>
    <bpmn:serviceTask id="A" implementation="channel:svc">
      <bpmn:extensionElements>
        <q:source channel="svc-answers" name="a"/>
        <q:timeout duration="PT2S"/>
      </bpmn:extensionElements>
      <bpmn:dataOutputAssociation>
        <bpmn:assignment><bpmn:from>noSuchFunction(a)</bpmn:from><bpmn:to>b</bpmn:to></bpmn:assignment>
      </bpmn:dataOutputAssociation>
    </bpmn:serviceTask>
    <bpmn:boundaryEvent id="Caught" attachedToRef="A">
      <bpmn:errorEventDefinition/>
    </bpmn:boundaryEvent>
    <bpmn:serviceTask id="Rec">
      <bpmn:dataInputAssociation>
        <bpmn:assignment><bpmn:from>{recovered: callFailure.code, reason: callFailure.message}</bpmn:from><bpmn:to>a</bpmn:to></bpmn:assignment>
      </bpmn:dataInputAssociation>
    </bpmn:serviceTask>
    <bpmn:serviceTask id="R" implementation="reply">
      <bpmn:extensionElements><q:reply/></bpmn:extensionElements>
    </bpmn:serviceTask>
    <bpmn:endEvent id="E"/>
    <bpmn:sequenceFlow id="f1" sourceRef="S" targetRef="A"/>
    <bpmn:sequenceFlow id="f2" sourceRef="A" targetRef="R"/>
    <bpmn:sequenceFlow id="f3" sourceRef="R" targetRef="E"/>
    <bpmn:sequenceFlow id="f4" sourceRef="Caught" targetRef="Rec"/>
    <bpmn:sequenceFlow id="f5" sourceRef="Rec" targetRef="R"/>
  </bpmn:process>
</bpmn:definitions>"#;

#[tokio::test(flavor = "multi_thread")]
async fn a_refused_answer_is_caught_and_the_flow_never_reads_the_answer() {
    let caller = FakeCaller::new(|_| {
        Box::pin(async {
            Ok(InlineResponse {
                body: br#"{"text":"ANSWER-TEXT"}"#.to_vec(),
                content_type: Some("application/json".to_string()),
                headers: BTreeMap::new(),
            })
        })
    });
    let rig = rig(ANSWER_REFUSED, caller, None);
    let outcome = rig
        .handle
        .dispatch(start("k-1"))
        .await
        .expect("the recovery path completes");
    let reply = reply_json(&outcome);
    let reason = reply["a"]["reason"].as_str().expect("the reason is text");
    assert!(reason.contains("refused"), "{reason}");
    assert!(!reason.contains("ANSWER-TEXT"), "{reason}");
}

#[tokio::test(flavor = "multi_thread")]
async fn the_request_never_reaches_the_reason_a_flow_reads() {
    let rig = rig(CAUGHT_BY_ANY, refusing(), None);
    let outcome = rig
        .handle
        .dispatch(start("k-1"))
        .await
        .expect("the recovery path completes");
    let reply = reply_json(&outcome).to_string();
    assert!(!reply.contains("o-1"), "the order in the request: {reply}");
}

// ---- a chain whose instance ends under it --------------------------------------------------

#[tokio::test(flavor = "multi_thread")]
async fn a_chain_of_an_ended_instance_releases_what_it_held() {
    let caller = FakeCaller::new(|_| Box::pin(async { json(r#"{"answer":"hi"}"#) }));
    let rig = rig_over(
        RELAY_THEN_CALL,
        Arc::clone(&caller),
        None,
        Some(parked("turns", "U")),
    );
    rig.observed.lock().unwrap().ended_at_completion = true;

    let refused = rig
        .handle
        .dispatch(turn("t-1"))
        .await
        .expect_err("the instance has ended");
    assert_eq!(refused.code, "SUTRA.RUNTIME.RESUME.NOT_SUSPENDED");
    let observed = rig.observed.lock().unwrap();
    assert_eq!(observed.freed, [INSTANCE], "the slot is free");
    assert_eq!(observed.forgets, ["t-1"], "the delivery's key is forgotten");
    assert!(!observed.trace.iter().any(|c| c == "commit_failed"));
}

/// A conversation turn with two calls, one after the other.
const RELAY_THEN_TWO_CALLS: &str = r#"<?xml version="1.0"?>
<bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL"
                  xmlns:q="urn:sutra:q:1.0">
  <bpmn:process id="turns">
    <bpmn:startEvent id="S">
      <bpmn:extensionElements>
        <q:source channel="start-in" name="req"/>
        <q:alias name="conv" expression="header.conv" onConflict="correlate"/>
      </bpmn:extensionElements>
    </bpmn:startEvent>
    <bpmn:userTask id="U">
      <bpmn:extensionElements><q:source channel="relay-in" name="turn"/></bpmn:extensionElements>
    </bpmn:userTask>
    <bpmn:serviceTask id="A" implementation="channel:svc">
      <bpmn:extensionElements>
        <q:source channel="svc-answers" name="a"/>
        <q:timeout duration="PT5S"/>
      </bpmn:extensionElements>
    </bpmn:serviceTask>
    <bpmn:serviceTask id="B" implementation="channel:svc">
      <bpmn:extensionElements>
        <q:source channel="svc-answers" name="b"/>
        <q:timeout duration="PT5S"/>
      </bpmn:extensionElements>
    </bpmn:serviceTask>
    <bpmn:endEvent id="E"/>
    <bpmn:sequenceFlow id="f1" sourceRef="S" targetRef="U"/>
    <bpmn:sequenceFlow id="f2" sourceRef="U" targetRef="A"/>
    <bpmn:sequenceFlow id="f3" sourceRef="A" targetRef="B"/>
    <bpmn:sequenceFlow id="f4" sourceRef="B" targetRef="E"/>
  </bpmn:process>
</bpmn:definitions>"#;

#[tokio::test(flavor = "multi_thread")]
async fn a_chain_that_lost_its_instance_makes_no_more_calls() {
    for (state, code) in [
        (HoldState::Lost, "SUTRA.RUNTIME.RESUME.CLAIM_HELD"),
        (HoldState::Ended, "SUTRA.RUNTIME.RESUME.NOT_SUSPENDED"),
    ] {
        let gate = Arc::new(tokio::sync::Notify::new());
        let opened = Arc::clone(&gate);
        let caller = FakeCaller::new(move |_| {
            let gate = Arc::clone(&opened);
            Box::pin(async move {
                gate.notified().await;
                json(r#"{"v":1}"#)
            })
        });
        let rig = rig_over(
            RELAY_THEN_TWO_CALLS,
            Arc::clone(&caller),
            None,
            Some(parked("turns", "U")),
        );
        let turn = {
            let handle = rig.handle.clone();
            tokio::spawn(async move { handle.dispatch(turn("t-1")).await })
        };
        for _ in 0..200 {
            if caller.calls() == 1 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        assert_eq!(caller.calls(), 1, "{state:?}");
        let claims = Arc::clone(&rig.observed.lock().unwrap().claims);
        claims.set_state(&claim_key(&deployment(), INSTANCE), state);
        gate.notify_one();

        let refused = turn.await.unwrap().expect_err("the chain stops");
        assert_eq!(refused.code, code, "{state:?}");
        assert_eq!(caller.calls(), 1, "{state:?}: no call after the loss");
        assert!(
            !trace(&rig).iter().any(|c| c.starts_with("commit")),
            "{state:?}: {:?}",
            trace(&rig)
        );
    }
}

// ---- the audit trail of a chain -----------------------------------------------------------

const INTERRUPTED: &str = "SUTRA.INSTANCE_INTERRUPTED";

/// What a rig records its audit with: the lane's spool sender and attempt tracker.
#[derive(Clone)]
struct TestAudit {
    sender: AuditSpoolSender,
    tracker: AuditAttemptTracker,
    /// The rows the lane's commits handed over; none without a hand-over switch.
    rows: Arc<Mutex<Vec<HeldRecords>>>,
}

/// `bpmn` with every process audited.
fn audited(bpmn: &str) -> &'static str {
    let start = bpmn.find("<bpmn:process id=").expect("a process");
    let end = start + bpmn[start..].find('>').expect("the tag ends") + 1;
    let mut out = bpmn.to_string();
    out.insert_str(
        end,
        r#"<bpmn:extensionElements><q:audit events="all"/></bpmn:extensionElements>"#,
    );
    Box::leak(out.into_boxed_str())
}

/// start \u{2192} sync call `A` \u{2192} sync call `B` \u{2192} end.
fn two_calls() -> String {
    let call = |id: &str| {
        format!(
            r#"<bpmn:serviceTask id="{id}" implementation="channel:svc">
      <bpmn:extensionElements>
        <q:source channel="svc-answers" name="{id}"/>
        <q:timeout duration="PT30S"/>
      </bpmn:extensionElements>
    </bpmn:serviceTask>"#
        )
    };
    format!(
        r#"<?xml version="1.0"?>
<bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL"
                  xmlns:q="urn:sutra:q:1.0">
  <bpmn:process id="two">
    <bpmn:startEvent id="S">
      <bpmn:extensionElements><q:source channel="start-in" name="req"/></bpmn:extensionElements>
    </bpmn:startEvent>
    {}
    {}
    <bpmn:endEvent id="E"/>
    <bpmn:sequenceFlow id="f1" sourceRef="S" targetRef="A"/>
    <bpmn:sequenceFlow id="f2" sourceRef="A" targetRef="B"/>
    <bpmn:sequenceFlow id="f3" sourceRef="B" targetRef="E"/>
  </bpmn:process>
</bpmn:definitions>"#,
        call("A"),
        call("B")
    )
}

/// Answers the first `n` calls and no later one.
fn answers_first(n: usize) -> Arc<FakeCaller> {
    FakeCaller::new(move |call| {
        Box::pin(async move {
            if call >= n {
                std::future::pending::<()>().await;
            }
            json(r#"{"v":1}"#)
        })
    })
}

struct AuditedRig {
    spool: AuditSpool,
    dir: std::path::PathBuf,
    observed: Arc<Mutex<Observed>>,
}

fn audit_state(stored: Option<SuspendedInstance>) -> AuditedRig {
    let dir = crate::audit_spool::temp_dir("chain-audit");
    let spool = AuditSpool::open(crate::audit_spool::config(&dir)).expect("the spool opens");
    let observed = Arc::new(Mutex::new(Observed {
        stored,
        audit: Some(TestAudit {
            sender: spool.sender(),
            tracker: AuditAttemptTracker::new(),
            rows: Arc::default(),
        }),
        ..Observed::default()
    }));
    AuditedRig {
        spool,
        dir,
        observed,
    }
}

impl AuditedRig {
    fn engine(&self, bpmn: &'static str, caller: Arc<FakeCaller>) -> EngineHandle {
        let state = Arc::clone(&self.observed);
        spawn_engine(tokio::runtime::Handle::current(), move || {
            build_engine(bpmn, caller, None, state, None, None)
        })
    }

    /// Wait until the lane has settled its last request, then until the spool is on disk.
    async fn synced(&self) {
        tokio::time::sleep(Duration::from_millis(100)).await;
        self.spool
            .sender()
            .barrier()
            .await
            .expect("the spool syncs");
    }

    /// Kill the spool as a crash would, open it again and decide what was left open, as
    /// recovery does: an interruption record is prepared under no transaction and is kept,
    /// an attempt that was never prepared did not commit.
    async fn crash_and_recover(self) -> Vec<String> {
        self.synced().await;
        let AuditedRig { spool, dir, .. } = self;
        spool.crash();
        let spool = AuditSpool::open(crate::audit_spool::config(&dir)).expect("reopens");
        let sender = spool.sender();
        for attempt in unsettled_attempts(&spool).expect("reads") {
            let committed = attempt.prepared.iter().any(|s| s.xid == "none");
            sender.append(attempt.marker(committed));
        }
        sender.barrier().await.expect("syncs");
        shipped(&spool).await
    }

    async fn shipped(&self) -> Vec<String> {
        self.synced().await;
        shipped(&self.spool).await
    }
}

/// The event types the file store gets from `spool`, in order.
async fn shipped(spool: &AuditSpool) -> Vec<String> {
    shipped_records(spool)
        .await
        .iter()
        .map(|r| r["eventType"].as_str().expect("a type").to_string())
        .collect()
}

/// The records the file store gets from `spool`, in order.
async fn shipped_records(spool: &AuditSpool) -> Vec<serde_json::Value> {
    let files = crate::audit_spool::temp_dir("chain-audit-files");
    let store = Arc::new(
        JsonlFileStore::open(AuditFilesConfig::new(&files), spool.spool_id()).expect("opens"),
    );
    let shipper = spawn_audit_shipper(
        &tokio::runtime::Handle::current(),
        spool,
        store,
        ShipperConfig::default(),
    );
    shipper
        .ship_through(spool.durable_through(), Duration::from_secs(5))
        .await
        .expect("every record is settled");
    shipper.shutdown(Duration::from_secs(1)).await;
    let mut names: Vec<_> = std::fs::read_dir(&files)
        .expect("the store folder")
        .filter_map(|e| Some(e.ok()?.path()))
        .filter(|p| p.extension().is_some_and(|x| x == "jsonl"))
        .collect();
    names.sort();
    names
        .iter()
        .flat_map(|p| {
            std::fs::read_to_string(p)
                .expect("reads")
                .lines()
                .map(|l| serde_json::from_str::<serde_json::Value>(l).expect("json"))
                .collect::<Vec<_>>()
        })
        .collect()
}

async fn until_calls(caller: &FakeCaller, n: usize) {
    for _ in 0..400 {
        if caller.calls() >= n {
            return;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    panic!("the chain made {} of {n} calls", caller.calls());
}

fn count(events: &[String], wanted: &str) -> usize {
    events.iter().filter(|e| *e == wanted).count()
}

#[tokio::test(flavor = "multi_thread")]
async fn a_crashed_chain_of_a_start_has_an_end() {
    let rig = audit_state(None);
    let caller = answers_first(1);
    let handle = rig.engine(audited(&two_calls()), Arc::clone(&caller));
    let running = tokio::spawn(async move { handle.dispatch(start("k-1")).await });
    until_calls(&caller, 2).await;

    let events = rig.crash_and_recover().await;
    running.abort();
    assert_eq!(count(&events, "INSTANCE_STARTED"), 1, "{events:?}");
    assert_eq!(
        count(&events, "INSTANCE_RESUMED"),
        1,
        "the second turn shipped: {events:?}"
    );
    assert_eq!(
        events.last().map(String::as_str),
        Some(INTERRUPTED),
        "the trail has an end: {events:?}"
    );
    assert_eq!(count(&events, INTERRUPTED), 1, "one end: {events:?}");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_crashed_chain_of_a_stored_instance_leaves_only_the_rerun() {
    let rig = audit_state(Some(parked("turns", "U")));
    let caller = answers_first(0);
    let handle = rig.engine(audited(RELAY_THEN_CALL), Arc::clone(&caller));
    let running = tokio::spawn(async move { handle.dispatch(turn("t-1")).await });
    until_calls(&caller, 1).await;

    let events = rig.crash_and_recover().await;
    running.abort();
    assert!(
        events.is_empty(),
        "no record of the run that did not commit is shipped: {events:?}"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_chain_that_ends_has_no_interruption_record() {
    // A call with a retry policy fails through the flow, which records the failure.
    let retried_later: &'static str = Box::leak(
        audited(RETRIED)
            .replace(
                r#"<q:audit events="all"/>"#,
                r#"<q:audit events="all"/><q:process idempotent="true"/>"#,
            )
            .into_boxed_str(),
    );
    for (bpmn, caller, ends_with, offered_again) in [
        (
            audited(SINGLE),
            answering_upstream(),
            "INSTANCE_COMPLETED",
            false,
        ),
        (
            audited(THEN_PARK),
            answering_upstream(),
            "INSTANCE_SUSPENDED",
            false,
        ),
        (
            audited(RETRIED),
            rejecting_upstream(),
            "INSTANCE_FAILED",
            false,
        ),
        (retried_later, rejecting_upstream(), "INSTANCE_FAILED", true),
    ] {
        let rig = audit_state(None);
        let handle = rig.engine(bpmn, caller);
        let answer = handle.dispatch(start("k-1")).await;
        assert_eq!(answer.is_err(), offered_again, "{ends_with}: {answer:?}");
        let events = rig.shipped().await;
        assert_eq!(count(&events, INTERRUPTED), 0, "{ends_with}: {events:?}");
        // A turn that waits for a call records a suspension of its own.
        assert!(count(&events, ends_with) >= 1, "{ends_with}: {events:?}");
        assert_eq!(count(&events, "INSTANCE_STARTED"), 1, "{events:?}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_chain_over_a_stored_instance_ships_its_turns_with_its_last_commit() {
    let rig = audit_state(Some(parked("turns", "U")));
    let handle = rig.engine(audited(RELAY_THEN_CALL), answering_upstream());
    handle.dispatch(turn("t-1")).await.expect("completes");
    let events = rig.shipped().await;
    assert_eq!(count(&events, INTERRUPTED), 0, "{events:?}");
    assert_eq!(count(&events, "INSTANCE_RESUMED"), 2, "{events:?}");
    assert_eq!(count(&events, "INSTANCE_COMPLETED"), 1, "{events:?}");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_chain_whose_last_commit_fails_is_interrupted() {
    let rig = audit_state(None);
    rig.observed.lock().unwrap().commit_fails = true;
    let handle = rig.engine(audited(THEN_PARK), answering_upstream());
    handle
        .dispatch(start("k-1"))
        .await
        .expect_err("the park is refused");
    let events = rig.shipped().await;
    assert_eq!(count(&events, "INSTANCE_STARTED"), 1, "{events:?}");
    assert_eq!(
        events.last().map(String::as_str),
        Some(INTERRUPTED),
        "{events:?}"
    );
}

#[tokio::test(flavor = "current_thread")]
async fn a_chain_dropped_between_turns_settles_its_audit() {
    for (stored, message, bpmn) in [
        (None, start("k-1"), SINGLE),
        (Some(parked("turns", "U")), turn("t-1"), RELAY_THEN_CALL),
    ] {
        let resumed = stored.is_some();
        let rig = audit_state(stored);
        let engine = build_engine(
            audited(bpmn),
            answering_upstream(),
            None,
            Arc::clone(&rig.observed),
            None,
            None,
        );
        let outcome = engine.dispatch(&message).await.expect("the chain begins");
        assert!(
            matches!(outcome, DispatchOutcome::InlineCalls(_)),
            "{outcome:?}"
        );
        engine.settle_unfinished_audit_attempts(true);
        drop(outcome);
        let events = rig.shipped().await;
        if resumed {
            assert!(events.is_empty(), "the rerun writes the trail: {events:?}");
        } else {
            assert_eq!(count(&events, "INSTANCE_STARTED"), 1, "{events:?}");
            assert_eq!(
                events.last().map(String::as_str),
                Some(INTERRUPTED),
                "{events:?}"
            );
        }
    }
}

// ---- a call failure nothing catches ------------------------------------------------------------

/// [`SINGLE`] with an error boundary on the call that leads to an end of its own.
fn caught_call() -> &'static str {
    Box::leak(
        SINGLE
            .replace(
                r#"<bpmn:endEvent id="E"/>"#,
                r#"<bpmn:endEvent id="E"/>
    <bpmn:boundaryEvent id="Refused" attachedToRef="A"><bpmn:errorEventDefinition/></bpmn:boundaryEvent>
    <bpmn:endEvent id="Dropped"/>
    <bpmn:sequenceFlow id="f4" sourceRef="Refused" targetRef="Dropped"/>"#,
            )
            .into_boxed_str(),
    )
}

#[tokio::test(flavor = "multi_thread")]
async fn an_uncaught_call_failure_of_a_start_ends_its_trail() {
    let rig = audit_state(None);
    let handle = rig.engine(audited(SINGLE), rejecting_upstream());
    handle.dispatch(start("k-1")).await.expect("handled");
    rig.synced().await;
    // Only the records of a committed attempt reach the store.
    let records = shipped_records(&rig.spool).await;
    let events: Vec<&str> = records
        .iter()
        .map(|r| r["eventType"].as_str().expect("a type"))
        .collect();
    assert_eq!(events.last(), Some(&"INSTANCE_FAILED"), "{events:?}");
    assert!(!events.contains(&INTERRUPTED), "{events:?}");
    let seq: Vec<u64> = records
        .iter()
        .map(|r| r["seq"].as_u64().expect("a seq"))
        .collect();
    let (failed, before) = seq.split_last().expect("records");
    assert!(before.iter().all(|s| s < failed), "{seq:?}");
    assert!(records.iter().all(|r| r.get("undecided").is_none()));
}

#[tokio::test(flavor = "multi_thread")]
async fn an_uncaught_call_failure_of_a_stored_instance_is_recorded() {
    // The record goes with the FAILED step: shipped when it commits, dropped when it does not.
    for refused in [false, true] {
        let rig = audit_state(Some(parked("turns", "U")));
        rig.observed.lock().unwrap().commit_fails = refused;
        let handle = rig.engine(audited(RELAY_THEN_CALL), rejecting_upstream());
        handle.dispatch(turn("t-1")).await.expect_err("it failed");
        let events = rig.shipped().await;
        assert_eq!(
            count(&events, "INSTANCE_FAILED"),
            usize::from(!refused),
            "refused {refused}: {events:?}"
        );
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn the_text_of_an_uncaught_call_failure_is_masked() {
    const HELD: &str = "held-value-4711";
    // The call's output mapping cannot be evaluated: its answer is refused.
    let protecting: &'static str = Box::leak(
        audited(RELAY_THEN_CALL)
            .replace(
                r#"<q:timeout duration="PT2S"/>
      </bpmn:extensionElements>"#,
                r#"<q:timeout duration="PT2S"/>
      </bpmn:extensionElements>
      <bpmn:dataOutputAssociation>
        <bpmn:assignment><bpmn:from>noSuchFunction(a)</bpmn:from><bpmn:to>b</bpmn:to></bpmn:assignment>
      </bpmn:dataOutputAssociation>"#,
            )
            .replace(
                r#"<q:audit events="all"/>"#,
                r#"<q:audit events="all"/><q:variables><q:variable name="secret" type="string" sensitive="true"/></q:variables>"#,
            )
            .into_boxed_str(),
    );
    let caller = FakeCaller::new(|_| Box::pin(async { json(&format!(r#"{{"text":"{HELD}"}}"#)) }));
    let rig = audit_state(Some(parked("turns", "U")));
    let handle = rig.engine(protecting, caller);
    let failed = handle.dispatch(turn("t-1")).await.expect_err("it failed");
    assert_eq!(failed.message, sutra_bpmn::REDACTED_PLACEHOLDER);
    rig.synced().await;
    let records = shipped_records(&rig.spool).await;
    assert!(
        records.iter().any(|r| r["eventType"] == "INSTANCE_FAILED"),
        "{records:?}"
    );
    assert!(records.iter().all(|r| !r.to_string().contains(HELD)));
    let observed = rig.observed.lock().unwrap();
    assert_eq!(
        observed.failed_details,
        [sutra_bpmn::REDACTED_PLACEHOLDER.to_string()]
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_caught_call_failure_is_reported_once() {
    // Through the retry policy the pass reports the failure; through a boundary nothing failed.
    for (bpmn, failures) in [(audited(RETRIED), 1), (audited(caught_call()), 0)] {
        let rig = audit_state(None);
        let handle = rig.engine(bpmn, rejecting_upstream());
        handle.dispatch(start("k-1")).await.expect("handled");
        let events = rig.shipped().await;
        assert_eq!(count(&events, "INSTANCE_FAILED"), failures, "{events:?}");
    }
}

// ---- a lane that hands over --------------------------------------------------------------------

/// An audited rig whose lane hands over to the file store, and the rows its commits wrote.
fn hand_over_rig(stored: Option<SuspendedInstance>) -> (AuditedRig, Arc<Mutex<Vec<HeldRecords>>>) {
    let rig = audit_state(stored);
    let switch = HandOverSwitch::new(["jsonl".to_string()]);
    switch.set("jsonl", true);
    let rows = {
        let mut observed = rig.observed.lock().unwrap();
        let audit = observed.audit.as_mut().expect("audited");
        audit.tracker = AuditAttemptTracker::with_hand_over(switch);
        Arc::clone(&audit.rows)
    };
    (rig, rows)
}

/// A caller whose call number `held` is answered once the returned sender says so.
fn answers_when_told(held: usize) -> (Arc<FakeCaller>, Arc<tokio::sync::watch::Sender<bool>>) {
    let (release, released) = tokio::sync::watch::channel(false);
    let caller = FakeCaller::new(move |call| {
        let mut released = released.clone();
        Box::pin(async move {
            if call == held {
                let _ = released.wait_for(|go| *go).await;
            }
            json(r#"{"v":1}"#)
        })
    });
    (caller, Arc::new(release))
}

/// Every record in the spool, once it is synced.
async fn in_spool(rig: &AuditedRig) -> Vec<sutra_channels::AuditEvent> {
    rig.synced().await;
    rig.spool
        .reader(0)
        .next_batch(10_000, rig.spool.durable_through(), usize::MAX)
        .expect("reads")
        .into_iter()
        .map(|r| r.event)
        .collect()
}

#[tokio::test(flavor = "multi_thread")]
async fn a_stored_chain_holds_its_turns_until_the_last_commit() {
    let (rig, rows) = hand_over_rig(Some(parked("turns", "U")));
    let (caller, release) = answers_when_told(0);
    let handle = rig.engine(audited(RELAY_THEN_CALL), Arc::clone(&caller));
    let running = tokio::spawn(async move { handle.dispatch(turn("t-1")).await });
    until_calls(&caller, 1).await;
    assert!(
        in_spool(&rig).await.is_empty(),
        "the first turn is in memory"
    );
    assert!(rows.lock().unwrap().is_empty(), "and not handed over yet");

    release.send(true).expect("the call waits");
    running.await.expect("joins").expect("completes");
    assert!(in_spool(&rig).await.is_empty(), "nothing took the spool");
    let rows = rows.lock().unwrap();
    assert_eq!(rows.len(), 2, "a row a turn: {rows:?}");
    let lines: String = rows.iter().map(|r| r.lines.as_str()).collect();
    assert_eq!(lines.matches("INSTANCE_RESUMED").count(), 2, "{lines}");
    assert_eq!(lines.matches("INSTANCE_COMPLETED").count(), 1, "{lines}");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_start_chain_spools_each_turn() {
    let (rig, rows) = hand_over_rig(None);
    let (caller, release) = answers_when_told(1);
    let handle = rig.engine(audited(&two_calls()), Arc::clone(&caller));
    let running = tokio::spawn(async move { handle.dispatch(start("k-1")).await });
    until_calls(&caller, 2).await;
    let types = |events: &[sutra_channels::AuditEvent]| -> Vec<String> {
        events.iter().map(|e| e.event_type.clone()).collect()
    };
    let so_far = types(&in_spool(&rig).await);
    assert_eq!(count(&so_far, "INSTANCE_STARTED"), 1, "{so_far:?}");
    assert_eq!(count(&so_far, "INSTANCE_RESUMED"), 1, "{so_far:?}");
    assert!(count(&so_far, INTERRUPTED) >= 1, "{so_far:?}");

    release.send(true).expect("the call waits");
    running.await.expect("joins").expect("completes");
    let all = types(&in_spool(&rig).await);
    assert_eq!(count(&all, "INSTANCE_RESUMED"), 2, "{all:?}");
    assert_eq!(count(&all, "INSTANCE_COMPLETED"), 1, "{all:?}");
    assert!(rows.lock().unwrap().is_empty(), "no pass was held");
}

/// A caller that keeps state of an engine, and so gives each engine its own.
struct EngineBoundCaller(u32);

impl InlineCaller for EngineBoundCaller {
    fn schemes(&self) -> Vec<String> {
        vec!["bound".to_string()]
    }

    fn call<'a>(
        &'a self,
        _request: &'a OutboundMessage,
    ) -> BoxFuture<'a, Result<InlineResponse, InlineFailure>> {
        let engine = self.0;
        Box::pin(async move { json(&engine.to_string()) })
    }

    fn for_engine(&self, scope: &EngineScope) -> Option<Arc<dyn InlineCaller>> {
        Some(Arc::new(EngineBoundCaller(scope.number() + 1)))
    }
}

#[tokio::test]
async fn a_caller_is_asked_for_its_engines() {
    let scope = EngineScope::start();
    let shared = answering_upstream();
    let callers: [Arc<dyn InlineCaller>; 2] = [
        Arc::new(EngineBoundCaller(0)),
        Arc::clone(&shared) as Arc<dyn InlineCaller>,
    ];
    let mut registry = InlineCallerRegistry::new();
    for caller in callers {
        let own = caller.for_engine(&scope);
        registry.register(own.unwrap_or(caller));
    }
    let request = OutboundMessage {
        destination: "bound://any".to_string(),
        headers: BTreeMap::new(),
        body: Vec::new(),
        content_type: None,
        outbox_key: "k".to_string(),
        traceparent: None,
    };

    let bound = registry.resolve("bound://any").expect("bound caller");
    let answer = bound.call(&request).await.expect("answer");
    assert_eq!(answer.body, (scope.number() + 1).to_string().into_bytes());
    // A caller that does not answer is used as it is.
    let kept = registry.resolve("fake://any").expect("shared caller");
    assert!(std::ptr::addr_eq(Arc::as_ptr(&kept), Arc::as_ptr(&shared)));
}
