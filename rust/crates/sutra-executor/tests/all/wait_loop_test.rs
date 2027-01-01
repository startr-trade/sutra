//! Re-entering a wait state: a loop that brings the token back to a node it already waited at
//! parks a NEW wait there, any number of times within one instance — an intermediate message
//! catch, a userTask sent back for rework, a timer catch, a channel-call, an event-based
//! gateway's race. Also pins the resume contract those loops rest on: the token continues from
//! the satisfied node (nothing upstream runs again), the other parked waits carry over
//! untouched, and a converging gateway regains the arrivals of tokens that already reached it.

use std::cell::Cell;
use std::collections::BTreeMap;
use std::rc::Rc;

use crate::common::start as start_event;
use crate::common::*;
use sutra_executor::{
    CarriedState, CollectingSink, CoverageCorrelation, DeploymentId, EmissionSink, ExecError,
    GatewayState, OutboundChannelRegistry, ResolvedOutboundChannel, StatefulExecResult,
    TaskRegistry, TimerFire, TokenExecutor, Variables,
};

const INSTANCE: &str = "11111111-2222-4333-8444-555555555555";

fn dep() -> DeploymentId {
    DeploymentId::of("dep-000000000000000000000072").expect("valid deployment id")
}

/// A suspended pass, flattened for the next resume.
#[derive(Debug, Clone)]
struct Parked {
    waiting: Vec<String>,
    completed: Vec<String>,
    variables: Variables,
    fresh: Vec<String>,
    timers: Vec<String>,
    carried: CarriedState,
}

fn parked(result: StatefulExecResult) -> Parked {
    match result {
        StatefulExecResult::Suspended {
            waiting_nodes,
            completed_nodes,
            variables,
            fresh_waits,
            timer_waits,
            carried,
            ..
        } => Parked {
            waiting: waiting_nodes,
            completed: completed_nodes,
            variables,
            fresh: fresh_waits,
            timers: timer_waits.into_iter().map(|t| t.node_id).collect(),
            carried,
        },
        StatefulExecResult::Completed { .. } => panic!("expected a park, got completion"),
    }
}

fn counter_task(
    count: &Rc<Cell<i64>>,
    var: &'static str,
) -> impl Fn(
    &sutra_feel::FeelValue,
    &sutra_executor::TaskContextView,
) -> Result<sutra_feel::FeelValue, sutra_executor::TaskError> {
    let count = Rc::clone(count);
    move |_, _| {
        count.set(count.get() + 1);
        ok_map(&[(var, num(count.get()))])
    }
}

async fn start(executor: &TokenExecutor, bpmn: &str) -> StatefulExecResult {
    executor
        .execute_stateful_from(&proc(bpmn, "p1"), vars(&[]), dep(), BTreeMap::new(), None)
        .await
        .expect("first pass runs")
}

async fn relay(
    executor: &TokenExecutor,
    bpmn: &str,
    at: &Parked,
    node: &str,
    payload: Variables,
) -> StatefulExecResult {
    executor
        .resume(
            &proc(bpmn, "p1"),
            INSTANCE,
            &at.completed,
            at.variables.clone(),
            node,
            &payload,
            dep(),
            BTreeMap::new(),
            None,
            &at.waiting,
            &BTreeMap::new(),
            &BTreeMap::new(),
            &BTreeMap::new(),
        )
        .await
        .expect("resume runs")
}

/// A relay that hands the pass what `carried` says of the earlier ones.
async fn answer_with(
    executor: &TokenExecutor,
    bpmn: &str,
    at: &Parked,
    node: &str,
    payload: Variables,
    carried: &CarriedState,
) -> Result<StatefulExecResult, ExecError> {
    executor
        .resume_correlated(
            &proc(bpmn, "p1"),
            INSTANCE,
            &at.completed,
            at.variables.clone(),
            node,
            &payload,
            dep(),
            BTreeMap::new(),
            None,
            &at.waiting,
            &BTreeMap::new(),
            &BTreeMap::new(),
            &BTreeMap::new(),
            CoverageCorrelation::default(),
            carried,
        )
        .await
}

async fn fire(executor: &TokenExecutor, bpmn: &str, at: &Parked, node: &str) -> StatefulExecResult {
    fire_with(executor, bpmn, at, node, &CarriedState::default()).await
}

async fn fire_with(
    executor: &TokenExecutor,
    bpmn: &str,
    at: &Parked,
    node: &str,
    carried: &CarriedState,
) -> StatefulExecResult {
    let fire = TimerFire {
        deployment: dep(),
        instance_id: INSTANCE.to_string(),
        node_id: node.to_string(),
        due_at: "2026-01-01T00:00:10Z".to_string(),
        fired_at: "2026-01-01T00:00:10Z".to_string(),
    };
    executor
        .resume_timer(
            &proc(bpmn, "p1"),
            &fire,
            &at.completed,
            at.variables.clone(),
            BTreeMap::new(),
            None,
            &at.waiting,
            &BTreeMap::new(),
            &BTreeMap::new(),
            &BTreeMap::new(),
            carried,
        )
        .await
        .expect("timer resume runs")
}

fn feel_executor(registry: TaskRegistry) -> TokenExecutor {
    TokenExecutor::builder(registry)
        .with_feel()
        .with_now_supplier(|| "2026-01-01T00:00:00Z".to_string())
        .build()
}

// ---- an intermediate message catch in a loop -------------------------------------------------

/// S → Prompt → W (message catch) → G: `turn < 3` loops back to Prompt, else E.
const TURN_LOOP: &str = r#"<?xml version="1.0"?>
<bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL"
                  xmlns:q="urn:sutra:q:1.0">
  <bpmn:process id="p1">
    <bpmn:startEvent id="S"/>
    <bpmn:serviceTask id="Prompt" implementation="${prompt}"/>
    <bpmn:intermediateCatchEvent id="W">
      <bpmn:extensionElements><q:source channel="turn-in" name="turn"/></bpmn:extensionElements>
      <bpmn:messageEventDefinition/>
    </bpmn:intermediateCatchEvent>
    <bpmn:exclusiveGateway id="G" default="toEnd"/>
    <bpmn:endEvent id="E"/>
    <bpmn:sequenceFlow id="f1" sourceRef="S" targetRef="Prompt"/>
    <bpmn:sequenceFlow id="f2" sourceRef="Prompt" targetRef="W"/>
    <bpmn:sequenceFlow id="f3" sourceRef="W" targetRef="G"/>
    <bpmn:sequenceFlow id="again" sourceRef="G" targetRef="Prompt">
      <bpmn:conditionExpression>turn &lt; 3</bpmn:conditionExpression>
    </bpmn:sequenceFlow>
    <bpmn:sequenceFlow id="toEnd" sourceRef="G" targetRef="E"/>
  </bpmn:process>
</bpmn:definitions>"#;

#[tokio::test]
async fn a_message_catch_in_a_loop_parks_a_new_wait_on_every_iteration() {
    let prompts = Rc::new(Cell::new(0));
    let executor =
        feel_executor(TaskRegistry::new().register("prompt", counter_task(&prompts, "turn")));

    let mut at = parked(start(&executor, TURN_LOOP).await);
    assert_eq!(at.waiting, ["W"]);
    assert_eq!(at.fresh, ["W"], "a first park is a fresh wait");
    assert_eq!(prompts.get(), 1);

    for turn in 2..=3 {
        at = parked(relay(&executor, TURN_LOOP, &at, "W", vars(&[])).await);
        assert_eq!(at.waiting, ["W"], "turn {turn}: the loop parks at W again");
        assert_eq!(
            at.fresh,
            ["W"],
            "turn {turn}: and it is a NEW wait, not the old one"
        );
        assert_eq!(
            prompts.get(),
            turn,
            "the loop body runs once per turn — never replayed"
        );
    }

    let done = relay(&executor, TURN_LOOP, &at, "W", vars(&[])).await;
    let StatefulExecResult::Completed { outputs, .. } = done else {
        panic!("the third turn leaves the loop");
    };
    assert_eq!(outputs.get("turn"), Some(&num(3)));
    assert_eq!(prompts.get(), 3, "nothing ran again on the way out");
}

/// A snapshot written before waits were re-enterable has exactly the shape a first park writes
/// now (the completed set and the frontier, nothing else) — so an instance an earlier engine
/// parked, even with the start event listed as completed, resumes into the loop correctly.
#[tokio::test]
async fn an_instance_parked_by_an_earlier_engine_resumes_into_the_loop() {
    let prompts = Rc::new(Cell::new(1));
    let executor =
        feel_executor(TaskRegistry::new().register("prompt", counter_task(&prompts, "turn")));
    let legacy = Parked {
        waiting: vec!["W".to_string()],
        completed: vec!["S".to_string(), "Prompt".to_string()],
        variables: vars(&[("turn", num(1))]),
        fresh: Vec::new(),
        timers: Vec::new(),
        carried: CarriedState::default(),
    };

    let at = parked(relay(&executor, TURN_LOOP, &legacy, "W", vars(&[])).await);
    assert_eq!(at.waiting, ["W"]);
    assert_eq!(at.fresh, ["W"]);
    assert_eq!(prompts.get(), 2, "the second turn's prompt ran");
    let at = parked(relay(&executor, TURN_LOOP, &at, "W", vars(&[])).await);
    assert_eq!(prompts.get(), 3);
    assert!(relay(&executor, TURN_LOOP, &at, "W", vars(&[]))
        .await
        .is_completed());
}

// ---- a userTask sent back for rework ---------------------------------------------------------

/// S → Draft → Review (userTask) → G: `approved` ends, anything else goes back to Draft.
const REWORK: &str = r#"<?xml version="1.0"?>
<bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL"
                  xmlns:q="urn:sutra:q:1.0">
  <bpmn:process id="p1">
    <bpmn:startEvent id="S"/>
    <bpmn:serviceTask id="Draft" implementation="${draft}"/>
    <bpmn:userTask id="Review">
      <bpmn:extensionElements><q:source channel="review-in" name="review"/></bpmn:extensionElements>
    </bpmn:userTask>
    <bpmn:exclusiveGateway id="G" default="rework"/>
    <bpmn:endEvent id="E"/>
    <bpmn:sequenceFlow id="f1" sourceRef="S" targetRef="Draft"/>
    <bpmn:sequenceFlow id="f2" sourceRef="Draft" targetRef="Review"/>
    <bpmn:sequenceFlow id="f3" sourceRef="Review" targetRef="G"/>
    <bpmn:sequenceFlow id="accept" sourceRef="G" targetRef="E">
      <bpmn:conditionExpression>approved = true</bpmn:conditionExpression>
    </bpmn:sequenceFlow>
    <bpmn:sequenceFlow id="rework" sourceRef="G" targetRef="Draft"/>
  </bpmn:process>
</bpmn:definitions>"#;

#[tokio::test]
async fn a_user_task_sent_back_for_rework_waits_again_after_each_redraft() {
    let drafts = Rc::new(Cell::new(0));
    let executor =
        feel_executor(TaskRegistry::new().register("draft", counter_task(&drafts, "version")));

    let mut at = parked(start(&executor, REWORK).await);
    for round in 2..=3 {
        at = parked(
            relay(
                &executor,
                REWORK,
                &at,
                "Review",
                vars(&[("approved", boolean(false))]),
            )
            .await,
        );
        assert_eq!(at.waiting, ["Review"]);
        assert_eq!(at.fresh, ["Review"]);
        assert_eq!(drafts.get(), round, "a rejected review re-runs the draft");
        assert_eq!(at.variables.get("version"), Some(&num(round)));
    }
    let done = relay(
        &executor,
        REWORK,
        &at,
        "Review",
        vars(&[("approved", boolean(true))]),
    )
    .await;
    assert!(done.is_completed(), "an approval leaves the loop");
    assert_eq!(drafts.get(), 3);
}

// ---- a timer catch in a loop -----------------------------------------------------------------

/// S → Tick → T (timer catch, PT10S) → G: `ticks < 3` loops back to Tick, else E.
const POLL: &str = r#"<?xml version="1.0"?>
<bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL"
                  xmlns:q="urn:sutra:q:1.0">
  <bpmn:process id="p1">
    <bpmn:startEvent id="S"/>
    <bpmn:serviceTask id="Tick" implementation="${tick}"/>
    <bpmn:intermediateCatchEvent id="T">
      <bpmn:timerEventDefinition><bpmn:timeDuration>PT10S</bpmn:timeDuration></bpmn:timerEventDefinition>
    </bpmn:intermediateCatchEvent>
    <bpmn:exclusiveGateway id="G" default="done"/>
    <bpmn:endEvent id="E"/>
    <bpmn:sequenceFlow id="f1" sourceRef="S" targetRef="Tick"/>
    <bpmn:sequenceFlow id="f2" sourceRef="Tick" targetRef="T"/>
    <bpmn:sequenceFlow id="f3" sourceRef="T" targetRef="G"/>
    <bpmn:sequenceFlow id="again" sourceRef="G" targetRef="Tick">
      <bpmn:conditionExpression>ticks &lt; 3</bpmn:conditionExpression>
    </bpmn:sequenceFlow>
    <bpmn:sequenceFlow id="done" sourceRef="G" targetRef="E"/>
  </bpmn:process>
</bpmn:definitions>"#;

#[tokio::test]
async fn a_timer_catch_in_a_loop_arms_a_fresh_timer_on_every_iteration() {
    let ticks = Rc::new(Cell::new(0));
    let executor =
        feel_executor(TaskRegistry::new().register("tick", counter_task(&ticks, "ticks")));

    let mut at = parked(start(&executor, POLL).await);
    assert_eq!(at.timers, ["T"]);
    for tick in 2..=3 {
        at = parked(fire(&executor, POLL, &at, "T").await);
        assert_eq!(at.waiting, ["T"]);
        assert_eq!(at.fresh, ["T"]);
        assert_eq!(
            at.timers,
            ["T"],
            "tick {tick}: the spent timer is re-armed, never reused"
        );
        assert_eq!(ticks.get(), tick);
    }
    assert!(fire(&executor, POLL, &at, "T").await.is_completed());
    assert_eq!(ticks.get(), 3);
}

// ---- a channel-call in a loop ----------------------------------------------------------------

/// S → Call (channel-call, 30s timeout) → G: `done = true` ends, else Call again.
const CALL_LOOP: &str = r#"<?xml version="1.0"?>
<bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL"
                  xmlns:q="urn:sutra:q:1.0">
  <bpmn:process id="p1">
    <bpmn:startEvent id="S"/>
    <bpmn:serviceTask id="Call" implementation="channel:out">
      <bpmn:extensionElements>
        <q:timeout duration="PT30S"/>
        <q:alias name="callKey" expression="e2eId"/>
      </bpmn:extensionElements>
    </bpmn:serviceTask>
    <bpmn:exclusiveGateway id="G" default="poll"/>
    <bpmn:endEvent id="E"/>
    <bpmn:sequenceFlow id="f1" sourceRef="S" targetRef="Call"/>
    <bpmn:sequenceFlow id="f2" sourceRef="Call" targetRef="G"/>
    <bpmn:sequenceFlow id="finish" sourceRef="G" targetRef="E">
      <bpmn:conditionExpression>done = true</bpmn:conditionExpression>
    </bpmn:sequenceFlow>
    <bpmn:sequenceFlow id="poll" sourceRef="G" targetRef="Call"/>
  </bpmn:process>
</bpmn:definitions>"#;

#[tokio::test]
async fn a_channel_call_in_a_loop_sends_a_new_request_and_timeout_each_iteration() {
    let sink = Rc::new(CollectingSink::new());
    let mut outbound = OutboundChannelRegistry::new();
    outbound.register(
        &dep(),
        ResolvedOutboundChannel::resolve(
            "out",
            "http",
            "http://sink.example/req",
            None,
            None,
            None,
            "none",
        ),
    );
    let executor = TokenExecutor::builder(TaskRegistry::new())
        .with_feel()
        .with_outbound_channels(outbound)
        .with_emission_sink(Rc::clone(&sink) as Rc<dyn EmissionSink>)
        .with_now_supplier(|| "2026-01-01T00:00:00Z".to_string())
        .build();
    let process = proc(CALL_LOOP, "p1");

    let first = executor
        .execute_stateful_from(
            &process,
            vars(&[("e2eId", string("A-1"))]),
            dep(),
            BTreeMap::new(),
            None,
        )
        .await
        .unwrap();
    let mut at = parked(first);
    assert_eq!(sink.len(), 1);
    assert_eq!(at.timers, ["Call#timeout"]);

    for iteration in 2..=3 {
        at = parked(
            relay(
                &executor,
                CALL_LOOP,
                &at,
                "Call",
                vars(&[("done", boolean(false))]),
            )
            .await,
        );
        assert_eq!(at.waiting, ["Call"]);
        assert_eq!(at.fresh, ["Call"], "iteration {iteration} is a new call");
        assert_eq!(
            sink.len(),
            iteration as usize,
            "each iteration sends its own request"
        );
        assert_eq!(at.timers, ["Call#timeout"], "and arms its own timeout");
    }
    let done = relay(
        &executor,
        CALL_LOOP,
        &at,
        "Call",
        vars(&[("done", boolean(true))]),
    )
    .await;
    assert!(done.is_completed());
    assert_eq!(sink.len(), 3, "the final answer sends nothing more");
}

// ---- an event-based gateway in a loop --------------------------------------------------------

/// S → EBG; arm M (message) → Count → back to EBG; arm T (timer, PT1H) → E.
const RACE_LOOP: &str = r#"<?xml version="1.0"?>
<bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL"
                  xmlns:q="urn:sutra:q:1.0">
  <bpmn:process id="p1">
    <bpmn:startEvent id="S"/>
    <bpmn:eventBasedGateway id="EBG"/>
    <bpmn:intermediateCatchEvent id="M">
      <bpmn:extensionElements><q:source channel="ping-in" name="ping"/></bpmn:extensionElements>
      <bpmn:messageEventDefinition/>
    </bpmn:intermediateCatchEvent>
    <bpmn:intermediateCatchEvent id="T">
      <bpmn:timerEventDefinition><bpmn:timeDuration>PT1H</bpmn:timeDuration></bpmn:timerEventDefinition>
    </bpmn:intermediateCatchEvent>
    <bpmn:serviceTask id="Count" implementation="${count}"/>
    <bpmn:endEvent id="E"/>
    <bpmn:sequenceFlow id="f1" sourceRef="S" targetRef="EBG"/>
    <bpmn:sequenceFlow id="toM" sourceRef="EBG" targetRef="M"/>
    <bpmn:sequenceFlow id="toT" sourceRef="EBG" targetRef="T"/>
    <bpmn:sequenceFlow id="f2" sourceRef="M" targetRef="Count"/>
    <bpmn:sequenceFlow id="f3" sourceRef="Count" targetRef="EBG"/>
    <bpmn:sequenceFlow id="f4" sourceRef="T" targetRef="E"/>
  </bpmn:process>
</bpmn:definitions>"#;

#[tokio::test]
async fn an_event_based_gateway_in_a_loop_races_again_after_each_message() {
    let pings = Rc::new(Cell::new(0));
    let executor =
        feel_executor(TaskRegistry::new().register("count", counter_task(&pings, "pings")));

    let mut at = parked(start(&executor, RACE_LOOP).await);
    assert_eq!(at.waiting, ["M", "T"]);
    assert_eq!(at.timers, ["T"]);
    for ping in 1..=2 {
        at = parked(relay(&executor, RACE_LOOP, &at, "M", vars(&[])).await);
        assert_eq!(pings.get(), ping);
        let mut waiting = at.waiting.clone();
        waiting.sort();
        assert_eq!(waiting, ["M", "T"], "the race is armed again");
        let mut fresh = at.fresh.clone();
        fresh.sort();
        assert_eq!(fresh, ["M", "T"], "both arms are new waits");
        assert_eq!(at.timers, ["T"], "the timer arm restarts its clock");
    }
    let done = fire(&executor, RACE_LOOP, &at, "T").await;
    let StatefulExecResult::Completed { outputs, .. } = done else {
        panic!("the timer arm wins and ends the instance");
    };
    assert_eq!(outputs.get("pings"), Some(&num(2)));
}

/// The message arm winning an UN-looped race retires the timer arm — the race is decided, the
/// token leaves along the winner, and nothing re-arms the loser.
#[tokio::test]
async fn a_won_race_drops_the_losing_arm_from_the_frontier() {
    const RACE_ONCE: &str = r#"<?xml version="1.0"?>
<bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL"
                  xmlns:q="urn:sutra:q:1.0">
  <bpmn:process id="p1">
    <bpmn:startEvent id="S"/>
    <bpmn:eventBasedGateway id="EBG"/>
    <bpmn:intermediateCatchEvent id="M">
      <bpmn:extensionElements><q:source channel="ping-in" name="ping"/></bpmn:extensionElements>
      <bpmn:messageEventDefinition/>
    </bpmn:intermediateCatchEvent>
    <bpmn:intermediateCatchEvent id="T">
      <bpmn:timerEventDefinition><bpmn:timeDuration>PT1H</bpmn:timeDuration></bpmn:timerEventDefinition>
    </bpmn:intermediateCatchEvent>
    <bpmn:userTask id="Next">
      <bpmn:extensionElements><q:source channel="next-in" name="next"/></bpmn:extensionElements>
    </bpmn:userTask>
    <bpmn:endEvent id="E"/>
    <bpmn:endEvent id="E2"/>
    <bpmn:sequenceFlow id="f1" sourceRef="S" targetRef="EBG"/>
    <bpmn:sequenceFlow id="toM" sourceRef="EBG" targetRef="M"/>
    <bpmn:sequenceFlow id="toT" sourceRef="EBG" targetRef="T"/>
    <bpmn:sequenceFlow id="f2" sourceRef="M" targetRef="Next"/>
    <bpmn:sequenceFlow id="f3" sourceRef="Next" targetRef="E"/>
    <bpmn:sequenceFlow id="f4" sourceRef="T" targetRef="E2"/>
  </bpmn:process>
</bpmn:definitions>"#;
    let executor = feel_executor(TaskRegistry::new());
    let at = parked(start(&executor, RACE_ONCE).await);
    let at = parked(relay(&executor, RACE_ONCE, &at, "M", vars(&[])).await);
    assert_eq!(at.waiting, ["Next"], "the timer arm lost the race");
    assert!(at.timers.is_empty());
    let done = relay(&executor, RACE_ONCE, &at, "Next", vars(&[])).await;
    let StatefulExecResult::Completed { visited_nodes, .. } = done else {
        panic!("the winner's path completes");
    };
    assert!(visited_nodes.contains("E") && !visited_nodes.contains("E2"));
}

/// With the carried state the pass does not replay, so the nodes of earlier passes are visited
/// only because they are taken from the completed nodes. The reply rule reads that set.
#[tokio::test]
async fn a_carried_resume_counts_the_completed_nodes_as_visited() {
    const ONE_WAIT: &str = r#"<?xml version="1.0"?>
<bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL">
  <bpmn:process id="p1">
    <bpmn:startEvent id="S"/>
    <bpmn:manualTask id="A"/>
    <bpmn:userTask id="U"/>
    <bpmn:endEvent id="E"/>
    <bpmn:sequenceFlow id="f0" sourceRef="S" targetRef="A"/>
    <bpmn:sequenceFlow id="f1" sourceRef="A" targetRef="U"/>
    <bpmn:sequenceFlow id="f2" sourceRef="U" targetRef="E"/>
  </bpmn:process>
</bpmn:definitions>"#;
    let executor = feel_executor(TaskRegistry::new());
    let at = parked(start(&executor, ONE_WAIT).await);
    let carried = CarriedState {
        gateways: Some(Default::default()),
        ..Default::default()
    };
    let done = answer_with(&executor, ONE_WAIT, &at, "U", vars(&[]), &carried)
        .await
        .expect("resume runs");
    let StatefulExecResult::Completed { visited_nodes, .. } = done else {
        panic!("the path completes");
    };
    assert!(visited_nodes.contains("A"), "{visited_nodes:?}");
}

// ---- a parallel join inside a loop -----------------------------------------------------------

/// S → M (merge) → F (fork) → {A → J, W (message) → J}; J → G: `rounds < 2` back to M, else E.
const JOIN_LOOP: &str = r#"<?xml version="1.0"?>
<bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL"
                  xmlns:q="urn:sutra:q:1.0">
  <bpmn:process id="p1">
    <bpmn:startEvent id="S"/>
    <bpmn:exclusiveGateway id="M"/>
    <bpmn:parallelGateway id="F"/>
    <bpmn:serviceTask id="A" implementation="${work}"/>
    <bpmn:intermediateCatchEvent id="W">
      <bpmn:extensionElements><q:source channel="w-in" name="w"/></bpmn:extensionElements>
      <bpmn:messageEventDefinition/>
    </bpmn:intermediateCatchEvent>
    <bpmn:parallelGateway id="J"/>
    <bpmn:exclusiveGateway id="G" default="out"/>
    <bpmn:endEvent id="E"/>
    <bpmn:sequenceFlow id="f1" sourceRef="S" targetRef="M"/>
    <bpmn:sequenceFlow id="fm" sourceRef="M" targetRef="F"/>
    <bpmn:sequenceFlow id="fa" sourceRef="F" targetRef="A"/>
    <bpmn:sequenceFlow id="fw" sourceRef="F" targetRef="W"/>
    <bpmn:sequenceFlow id="ja" sourceRef="A" targetRef="J"/>
    <bpmn:sequenceFlow id="jw" sourceRef="W" targetRef="J"/>
    <bpmn:sequenceFlow id="fg" sourceRef="J" targetRef="G"/>
    <bpmn:sequenceFlow id="again" sourceRef="G" targetRef="M">
      <bpmn:conditionExpression>rounds &lt; 2</bpmn:conditionExpression>
    </bpmn:sequenceFlow>
    <bpmn:sequenceFlow id="out" sourceRef="G" targetRef="E"/>
  </bpmn:process>
</bpmn:definitions>"#;

#[tokio::test]
async fn a_parallel_join_inside_a_loop_waits_for_a_full_set_each_round() {
    let rounds = Rc::new(Cell::new(0));
    let executor =
        feel_executor(TaskRegistry::new().register("work", counter_task(&rounds, "rounds")));

    let at = parked(start(&executor, JOIN_LOOP).await);
    assert_eq!(at.waiting, ["W"]);
    // The relay completes the join (A's arrival is rebuilt from the completed set), the loop
    // forks again: A runs a second time and W parks a new wait.
    let at = parked(relay(&executor, JOIN_LOOP, &at, "W", vars(&[])).await);
    assert_eq!(rounds.get(), 2);
    assert_eq!(at.waiting, ["W"]);
    assert_eq!(at.fresh, ["W"]);
    let done = relay(&executor, JOIN_LOOP, &at, "W", vars(&[])).await;
    assert!(
        done.is_completed(),
        "the second round's join fires and the loop exits"
    );
    assert_eq!(rounds.get(), 2, "A ran once per round, never replayed");
}

/// A parked instance whose OTHER branch is still waiting keeps that wait exactly as it was when a
/// relay resumes this one: carried over, not re-parked fresh, its pending timer not re-armed.
#[tokio::test]
async fn a_relay_carries_the_other_branches_waits_over_untouched() {
    let sink = Rc::new(CollectingSink::new());
    let mut outbound = OutboundChannelRegistry::new();
    outbound.register(
        &dep(),
        ResolvedOutboundChannel::resolve(
            "out",
            "http",
            "http://sink.example/req",
            None,
            None,
            None,
            "none",
        ),
    );
    const SPLIT: &str = r#"<?xml version="1.0"?>
<bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL"
                  xmlns:q="urn:sutra:q:1.0">
  <bpmn:process id="p1">
    <bpmn:startEvent id="S"/>
    <bpmn:parallelGateway id="F"/>
    <bpmn:userTask id="U">
      <bpmn:extensionElements><q:source channel="u-in" name="u"/></bpmn:extensionElements>
    </bpmn:userTask>
    <bpmn:serviceTask id="Call" implementation="channel:out">
      <bpmn:extensionElements>
        <q:timeout duration="PT30S"/>
        <q:alias name="callKey" expression="e2eId"/>
      </bpmn:extensionElements>
    </bpmn:serviceTask>
    <bpmn:parallelGateway id="J"/>
    <bpmn:endEvent id="E"/>
    <bpmn:sequenceFlow id="f1" sourceRef="S" targetRef="F"/>
    <bpmn:sequenceFlow id="fu" sourceRef="F" targetRef="U"/>
    <bpmn:sequenceFlow id="fc" sourceRef="F" targetRef="Call"/>
    <bpmn:sequenceFlow id="ju" sourceRef="U" targetRef="J"/>
    <bpmn:sequenceFlow id="jc" sourceRef="Call" targetRef="J"/>
    <bpmn:sequenceFlow id="fe" sourceRef="J" targetRef="E"/>
  </bpmn:process>
</bpmn:definitions>"#;
    let executor = TokenExecutor::builder(TaskRegistry::new())
        .with_feel()
        .with_outbound_channels(outbound)
        .with_emission_sink(Rc::clone(&sink) as Rc<dyn EmissionSink>)
        .with_now_supplier(|| "2026-01-01T00:00:00Z".to_string())
        .build();
    let first = executor
        .execute_stateful_from(
            &proc(SPLIT, "p1"),
            vars(&[("e2eId", string("A-1"))]),
            dep(),
            BTreeMap::new(),
            None,
        )
        .await
        .unwrap();
    let at = parked(first);
    assert_eq!(sink.len(), 1);

    let at = parked(relay(&executor, SPLIT, &at, "U", vars(&[])).await);
    assert_eq!(at.waiting, ["Call"], "the call is still the frontier");
    assert!(at.fresh.is_empty(), "…carried over, not a new wait");
    assert!(
        at.timers.is_empty(),
        "its timeout keeps its original due-at"
    );
    assert_eq!(sink.len(), 1, "no request re-sent");

    let done = relay(&executor, SPLIT, &at, "Call", vars(&[])).await;
    assert!(
        done.is_completed(),
        "the join fires on the call's answer (U's arrival rebuilt)"
    );
}

// ---- a `<q:retry>` task inside a loop ----------------------------------------------------------

/// S → Work (`<q:retry>`) → W (message catch) → G: `n < 2` back to Work, else E.
const RETRY_LOOP: &str = r#"<?xml version="1.0"?>
<bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL"
                  xmlns:q="urn:sutra:q:1.0">
  <bpmn:process id="p1">
    <bpmn:startEvent id="S"/>
    <bpmn:serviceTask id="Work" implementation="work">
      <bpmn:extensionElements><q:retry maxAttempts="3"/></bpmn:extensionElements>
    </bpmn:serviceTask>
    <bpmn:intermediateCatchEvent id="W">
      <bpmn:extensionElements><q:source channel="w-in" name="w"/></bpmn:extensionElements>
      <bpmn:messageEventDefinition/>
    </bpmn:intermediateCatchEvent>
    <bpmn:exclusiveGateway id="G" default="out"/>
    <bpmn:endEvent id="E"/>
    <bpmn:sequenceFlow id="f1" sourceRef="S" targetRef="Work"/>
    <bpmn:sequenceFlow id="f2" sourceRef="Work" targetRef="W"/>
    <bpmn:sequenceFlow id="f3" sourceRef="W" targetRef="G"/>
    <bpmn:sequenceFlow id="again" sourceRef="G" targetRef="Work">
      <bpmn:conditionExpression>n &lt; 2</bpmn:conditionExpression>
    </bpmn:sequenceFlow>
    <bpmn:sequenceFlow id="out" sourceRef="G" targetRef="E"/>
  </bpmn:process>
</bpmn:definitions>"#;

/// A retry park in a LATER iteration of a loop re-drives the task, even though the task is in
/// the completed set from an earlier iteration — and the attempt budget is the iteration's own.
#[tokio::test]
async fn a_retry_backoff_in_a_later_iteration_re_drives_the_task() {
    let calls = Rc::new(Cell::new(0));
    let counter = Rc::clone(&calls);
    // Succeeds on call 1 (iteration 1), fails on call 2 (iteration 2), succeeds on call 3.
    let registry = TaskRegistry::new().register("work", move |_, _| {
        counter.set(counter.get() + 1);
        if counter.get() == 2 {
            Err(sutra_executor::TaskError::Failed(
                "upstream unavailable".to_string(),
            ))
        } else {
            ok_map(&[("n", num(counter.get()))])
        }
    });
    let executor = feel_executor(registry);
    let process = proc(RETRY_LOOP, "p1");

    let at = parked(start(&executor, RETRY_LOOP).await);
    let looped = relay(&executor, RETRY_LOOP, &at, "W", vars(&[])).await;
    let StatefulExecResult::Suspended {
        waiting_nodes,
        completed_nodes,
        variables,
        retry_attempts,
        ..
    } = looped
    else {
        panic!("iteration 2's failure parks on a backoff");
    };
    assert_eq!(waiting_nodes, ["Work"]);
    assert!(
        completed_nodes.contains(&"Work".to_string()),
        "iteration 1 completed it"
    );
    assert_eq!(
        retry_attempts.get("Work"),
        Some(&1),
        "iteration 2's own first failure"
    );

    // The backoff timer comes due: the poller resumes the task node itself.
    let redriven = executor
        .resume(
            &process,
            INSTANCE,
            &completed_nodes,
            variables,
            "Work",
            &Variables::new(),
            dep(),
            BTreeMap::new(),
            None,
            &waiting_nodes,
            &BTreeMap::new(),
            &retry_attempts,
            &BTreeMap::new(),
        )
        .await
        .unwrap();
    assert_eq!(
        calls.get(),
        3,
        "the re-drive ran the task again — it did not skip it"
    );
    let StatefulExecResult::Suspended {
        waiting_nodes,
        retry_attempts,
        ..
    } = redriven
    else {
        panic!("the re-driven task succeeds and the loop parks at W");
    };
    assert_eq!(waiting_nodes, ["W"]);
    assert!(
        retry_attempts.is_empty(),
        "the success cleared the iteration's budget"
    );
}

// ---- what a resume reports to the listeners (the audit journal's source) ---------------------

/// Records the token events, in order.
#[derive(Default)]
struct TokenRecorder {
    events: std::cell::RefCell<Vec<String>>,
}

impl sutra_executor::listener::ExecutionListener for TokenRecorder {
    fn on_token_entered(&self, e: &sutra_executor::listener::TokenEvent) {
        self.events
            .borrow_mut()
            .push(format!("entered:{}", e.node_id));
    }
    fn on_token_left(&self, e: &sutra_executor::listener::TokenEvent) {
        self.events.borrow_mut().push(format!("left:{}", e.node_id));
    }
}

/// S → Count → G: `turn < 3` → W (message catch) → T (timer catch) → back to Count, else E.
/// The gateway sits in FRONT of the waits, as in a review loop, so a resume's reconstruction
/// walk passes it on the way to the satisfied wait.
const GATE_BEFORE_WAIT: &str = r#"<?xml version="1.0"?>
<bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL"
                  xmlns:q="urn:sutra:q:1.0">
  <bpmn:process id="p1">
    <bpmn:startEvent id="S"/>
    <bpmn:serviceTask id="Count" implementation="${count}"/>
    <bpmn:exclusiveGateway id="G" default="toEnd"/>
    <bpmn:intermediateCatchEvent id="W">
      <bpmn:extensionElements><q:source channel="turn-in" name="revision"/></bpmn:extensionElements>
      <bpmn:messageEventDefinition/>
    </bpmn:intermediateCatchEvent>
    <bpmn:intermediateCatchEvent id="T">
      <bpmn:timerEventDefinition><bpmn:timeDuration>PT2S</bpmn:timeDuration></bpmn:timerEventDefinition>
    </bpmn:intermediateCatchEvent>
    <bpmn:endEvent id="E"/>
    <bpmn:sequenceFlow id="f1" sourceRef="S" targetRef="Count"/>
    <bpmn:sequenceFlow id="f2" sourceRef="Count" targetRef="G"/>
    <bpmn:sequenceFlow id="again" sourceRef="G" targetRef="W">
      <bpmn:conditionExpression>turn &lt; 3</bpmn:conditionExpression>
    </bpmn:sequenceFlow>
    <bpmn:sequenceFlow id="f4" sourceRef="W" targetRef="T"/>
    <bpmn:sequenceFlow id="f5" sourceRef="T" targetRef="Count"/>
    <bpmn:sequenceFlow id="toEnd" sourceRef="G" targetRef="E"/>
  </bpmn:process>
</bpmn:definitions>"#;

/// A resume reports the wait it came through — `left:<wait>` — and never the gateway the
/// reconstruction walk re-evaluated on the way there.
#[tokio::test]
async fn a_resume_reports_the_satisfied_wait_not_the_gateway_in_front_of_it() {
    let counts = Rc::new(Cell::new(0));
    let recorder = Rc::new(TokenRecorder::default());
    let executor = TokenExecutor::builder(
        TaskRegistry::new().register("count", counter_task(&counts, "turn")),
    )
    .with_feel()
    .with_now_supplier(|| "2026-01-01T00:00:00Z".to_string())
    .with_listener(Rc::clone(&recorder) as Rc<dyn sutra_executor::listener::ExecutionListener>)
    .build();

    let at = parked(start(&executor, GATE_BEFORE_WAIT).await);
    assert_eq!(at.waiting, ["W"]);
    recorder.events.borrow_mut().clear();

    let at = parked(relay(&executor, GATE_BEFORE_WAIT, &at, "W", vars(&[])).await);
    assert_eq!(at.waiting, ["T"]);
    assert_eq!(
        *recorder.events.borrow(),
        ["left:W", "entered:T"],
        "the relay resume leaves W and parks at T"
    );
    recorder.events.borrow_mut().clear();

    let at = parked(fire(&executor, GATE_BEFORE_WAIT, &at, "T").await);
    assert_eq!(at.waiting, ["W"]);
    assert_eq!(
        *recorder.events.borrow(),
        [
            "left:T",
            "entered:Count",
            "left:Count",
            "entered:G",
            "left:G",
            "entered:W"
        ],
        "the timer resume leaves T and runs the loop body once"
    );
    assert_eq!(counts.get(), 2);
}

// ---- what a later pass knows of an earlier one ------------------------------------------------

/// The task names `bpmn` ran since `from`.
fn since(log: &std::cell::RefCell<Vec<String>>, from: usize) -> Vec<String> {
    log.borrow()[from..].to_vec()
}

#[tokio::test]
async fn a_join_behind_an_escalation_boundary_survives_a_wait() {
    let bpmn = definitions(&process_xml(
        "p1",
        &format!(
            r#"{}{}<bpmn:boundaryEvent id="B" attachedToRef="t" cancelActivity="false">{}</bpmn:boundaryEvent>
               {}{}<bpmn:userTask id="W"/><bpmn:parallelGateway id="Join"/>{}{}{}{}"#,
            crate::common::start("S"),
            task("t"),
            escalation_def("esc"),
            throw("Escalate", &escalation_def("esc")),
            task("h"),
            end("E"),
            seq(&["S", "t", "Escalate", "W", "Join", "E"]),
            seq(&["B", "h", "Join"]),
            ""
        ),
    ));
    let harness = harness(&bpmn);
    let at = parked(start(&harness.executor, &bpmn).await);
    assert_eq!(at.waiting, ["W"]);
    let done = relay(&harness.executor, &bpmn, &at, "W", vars(&[])).await;
    assert!(
        matches!(done, StatefulExecResult::Completed { .. }),
        "{done:?}"
    );
}

/// The elements of a task `id` compensated by the task `u<id>`.
fn compensated(id: &str) -> String {
    let undo = format!("u{id}");
    format!(
        "{}{}{}{}",
        task(id),
        boundary(&format!("B{id}"), id, COMPENSATE),
        task(&undo),
        flow(&format!("B{id}"), &undo)
    )
}

#[tokio::test]
async fn a_throw_after_a_wait_compensates_what_ran_before_it() {
    let bpmn = definitions(&process_xml(
        "p1",
        &format!(
            r#"{}{}{}<bpmn:userTask id="W"/>{}{}{}"#,
            crate::common::start("S"),
            compensated("A"),
            compensated("C"),
            throw("Throw", COMPENSATE),
            end("E"),
            seq(&["S", "A", "C", "W", "Throw", "E"])
        ),
    ));
    let harness = harness(&bpmn);
    let at = parked(start(&harness.executor, &bpmn).await);
    let before = harness.ran().len();
    relay(&harness.executor, &bpmn, &at, "W", vars(&[])).await;
    assert_eq!(since(&harness.log, before), ["uC", "uA"]);
}

#[tokio::test]
async fn each_completion_is_compensated_once() {
    // Two throws in one pass, and one on each side of a wait.
    for path in [
        &["S", "A", "T1", "T2", "E"][..],
        &["S", "A", "T1", "W", "T2", "E"][..],
    ] {
        let wait = if path.contains(&"W") {
            r#"<bpmn:userTask id="W"/>"#
        } else {
            ""
        };
        let bpmn = definitions(&process_xml(
            "p1",
            &format!(
                "{}{}{wait}{}{}{}{}",
                crate::common::start("S"),
                compensated("A"),
                throw("T1", COMPENSATE),
                throw("T2", COMPENSATE),
                end("E"),
                seq(path)
            ),
        ));
        let harness = harness(&bpmn);
        let first = start(&harness.executor, &bpmn).await;
        if path.contains(&"W") {
            relay(&harness.executor, &bpmn, &parked(first), "W", vars(&[])).await;
        }
        assert_eq!(harness.ran(), ["A", "uA"], "{path:?}");
    }

    // Three laps with a wait in each, then a throw: three runs. One more completion after that,
    // and another throw: one more run.
    let bpmn = definitions(&process_xml(
        "p1",
        &format!(
            r#"{}{}<bpmn:userTask id="W"/>
               <bpmn:exclusiveGateway id="G" default="f_G_T1"/>
               {}<bpmn:exclusiveGateway id="G2" default="f_G2_E"/>{}{}{}{}{}"#,
            crate::common::start("S"),
            compensated("A"),
            throw("T1", COMPENSATE),
            end("E"),
            seq(&["S", "A", "W", "G", "T1", "G2", "E"]),
            r#"<bpmn:sequenceFlow id="lap" sourceRef="G" targetRef="A">
                 <bpmn:conditionExpression>more</bpmn:conditionExpression>
               </bpmn:sequenceFlow>"#,
            r#"<bpmn:sequenceFlow id="again" sourceRef="G2" targetRef="A">
                 <bpmn:conditionExpression>redo</bpmn:conditionExpression>
               </bpmn:sequenceFlow>"#,
            ""
        ),
    ));
    let harness = harness(&bpmn);
    let mut at = parked(start(&harness.executor, &bpmn).await);
    for more in [true, true] {
        let payload = vars(&[("more", boolean(more)), ("redo", boolean(false))]);
        at = parked(relay(&harness.executor, &bpmn, &at, "W", payload).await);
    }
    // The third completion leaves the lap loop, is compensated with the two before it, and
    // `redo` sends the token round once more.
    let payload = vars(&[("more", boolean(false)), ("redo", boolean(true))]);
    at = parked(relay(&harness.executor, &bpmn, &at, "W", payload).await);
    assert_eq!(harness.ran(), ["A", "A", "A", "uA", "uA", "uA", "A"]);
    let before = harness.ran().len();
    let payload = vars(&[("more", boolean(false)), ("redo", boolean(false))]);
    relay(&harness.executor, &bpmn, &at, "W", payload).await;
    assert_eq!(since(&harness.log, before), ["uA"]);
}

#[tokio::test]
async fn every_run_of_a_handler_reads_the_current_variables() {
    // Three laps overwrite `item` with the lap's number and add it to `items`; the handler sees
    // only the last `item`, and can take each lap's off the list.
    for wait in [false, true] {
        let seen = Rc::new(std::cell::RefCell::new(Vec::new()));
        let taken = Rc::new(std::cell::RefCell::new(Vec::new()));
        let laps = Rc::new(Cell::new(0));
        let (in_lap, in_seen, in_taken) = (Rc::clone(&laps), Rc::clone(&seen), Rc::clone(&taken));
        let registry = TaskRegistry::new()
            .register("lap", move |_, ctx| {
                in_lap.set(in_lap.get() + 1);
                let n = in_lap.get();
                let mut items = match ctx.variable("items") {
                    Some(sutra_feel::FeelValue::List(items)) => items.clone(),
                    _ => Vec::new(),
                };
                items.push(num(n));
                ok_map(&[
                    ("item", num(n)),
                    ("items", sutra_feel::FeelValue::List(items)),
                    ("more", boolean(n < 3)),
                ])
            })
            .register("undo", move |_, ctx| {
                in_seen
                    .borrow_mut()
                    .push(ctx.variable("item").cloned().expect("item"));
                let Some(sutra_feel::FeelValue::List(items)) = ctx.variable("items") else {
                    panic!("items");
                };
                let mut items = items.clone();
                in_taken.borrow_mut().push(items.pop().expect("an item"));
                ok_map(&[("items", sutra_feel::FeelValue::List(items))])
            });
        let (path_in, catch) = if wait {
            (r#"<bpmn:userTask id="W"/>"#, "W")
        } else {
            (r#"<bpmn:manualTask id="W"/>"#, "")
        };
        let bpmn = definitions(&process_xml(
            "p1",
            &format!(
                r#"{}{}{}{}{}{path_in}<bpmn:exclusiveGateway id="G" default="f_G_Throw"/>{}{}{}
                   <bpmn:sequenceFlow id="again" sourceRef="G" targetRef="A">
                     <bpmn:conditionExpression>more</bpmn:conditionExpression>
                   </bpmn:sequenceFlow>"#,
                crate::common::start("S"),
                r#"<bpmn:serviceTask id="A" implementation="${lap}"/>"#,
                boundary("BA", "A", COMPENSATE),
                r#"<bpmn:serviceTask id="U" implementation="${undo}"/>"#,
                flow("BA", "U"),
                throw("Throw", COMPENSATE),
                end("E"),
                seq(&["S", "A", "W", "G", "Throw", "E"]),
            ),
        ));
        let executor = feel_executor(registry);
        let mut result = start(&executor, &bpmn).await;
        while !catch.is_empty() {
            match result {
                StatefulExecResult::Completed { .. } => break,
                suspended => {
                    result = relay(&executor, &bpmn, &parked(suspended), catch, vars(&[])).await;
                }
            }
        }
        assert_eq!(*seen.borrow(), [num(3), num(3), num(3)], "wait {wait}");
        assert_eq!(*taken.borrow(), [num(3), num(2), num(1)], "wait {wait}");
    }
}

// ---- what the walk follows, and when an inclusive join opens ----------------------------------

/// A process `p1` of `body`.
fn p1(body: &[String]) -> String {
    definitions(&process_xml("p1", &body.concat()))
}

fn user(id: &str) -> String {
    format!(r#"<bpmn:userTask id="{id}"/>"#)
}

fn gateway(tag: &str, id: &str) -> String {
    format!(r#"<bpmn:{tag} id="{id}"/>"#)
}

/// A timer boundary `id` on `on`; a recurring one when `every` is set.
fn timer(id: &str, on: &str, interrupting: bool, recurring: bool) -> String {
    let due = if recurring {
        "<bpmn:timeCycle>R/PT1H</bpmn:timeCycle>"
    } else {
        "<bpmn:timeDuration>PT1H</bpmn:timeDuration>"
    };
    format!(
        r#"<bpmn:boundaryEvent id="{id}" attachedToRef="{on}" cancelActivity="{interrupting}"><bpmn:timerEventDefinition>{due}</bpmn:timerEventDefinition></bpmn:boundaryEvent>"#
    )
}

/// How often the task `name` ran.
fn times(harness: &Harness, name: &str) -> usize {
    harness.ran().iter().filter(|n| *n == name).count()
}

fn completed(result: &StatefulExecResult) {
    assert!(
        matches!(result, StatefulExecResult::Completed { .. }),
        "{result:?}"
    );
}

/// One step of an instance: a relay to a wait, or a timer that comes due.
#[derive(Debug, Clone, Copy)]
enum Step {
    Answer(&'static str),
    Fire(&'static str),
}

/// Starts `bpmn` and takes `steps`. The task `behind` must not have run before the last step and
/// must have run once after it, and the instance is complete.
async fn assert_runs_once_after_the_last(bpmn: &str, steps: &[Step], behind: &str) {
    assert_runs_once_with(bpmn, steps, behind, false).await;
}

/// [`assert_runs_once_after_the_last`]; with `stored`, each resume is given what the park before
/// it carried, else the default, which walks.
async fn assert_runs_once_with(bpmn: &str, steps: &[Step], behind: &str, stored: bool) {
    let harness = harness(bpmn);
    let mut result = start(&harness.executor, bpmn).await;
    for step in steps {
        assert_eq!(times(&harness, behind), 0, "{steps:?}: before {step:?}");
        let at = parked(result);
        let carried = if stored {
            at.carried.clone()
        } else {
            CarriedState::default()
        };
        result = match step {
            Step::Answer(node) => {
                answer_with(&harness.executor, bpmn, &at, node, vars(&[]), &carried)
                    .await
                    .expect("resume runs")
            }
            Step::Fire(node) => fire_with(&harness.executor, bpmn, &at, node, &carried).await,
        };
    }
    completed(&result);
    assert_eq!(times(&harness, behind), 1, "{steps:?}: {:?}", harness.ran());
}

/// A reminder on a waiting host whose path and the host's meet at the join `tag`, behind which
/// `after` runs.
fn reminder_and_host(tag: &str, recurring: bool) -> String {
    p1(&[
        start_event("S"),
        user("U"),
        timer("B", "U", false, recurring),
        task("r"),
        task("h"),
        gateway(tag, "J"),
        task("after"),
        end("E"),
        seq(&["S", "U", "h", "J", "after", "E"]),
        seq(&["B", "r", "J"]),
    ])
}

/// An inclusive fork of two waits with a reminder on one, and one inclusive join.
fn reminder_in_an_inclusive_pair() -> String {
    p1(&[
        start_event("S"),
        gateway("inclusiveGateway", "F"),
        user("A"),
        user("Bee"),
        timer("R", "A", false, false),
        task("r"),
        gateway("inclusiveGateway", "J"),
        task("after"),
        end("E"),
        seq(&["S", "F", "A", "J", "after", "E"]),
        seq(&["F", "Bee", "J"]),
        seq(&["R", "r", "J"]),
    ])
}

/// Every reminder process with the steps that complete it.
fn reminder_cases() -> Vec<(String, Vec<Step>)> {
    let (b, u) = (Step::Fire("B"), Step::Answer("U"));
    let (r, a, bee) = (Step::Fire("R"), Step::Answer("A"), Step::Answer("Bee"));
    let pair = reminder_in_an_inclusive_pair();
    vec![
        (reminder_and_host("parallelGateway", false), vec![b, u]),
        (reminder_and_host("parallelGateway", true), vec![b, b, u]),
        (reminder_and_host("inclusiveGateway", false), vec![b, u]),
        (
            reminder_and_host("inclusiveGateway", true),
            vec![b, b, b, u],
        ),
        (reminder_and_host("complexGateway", false), vec![b, u]),
        (pair.clone(), vec![r, a, bee]),
        (pair.clone(), vec![r, bee, a]),
        (pair, vec![bee, r, a]),
    ]
}

#[tokio::test]
async fn a_join_behind_a_timer_boundary_survives_a_later_wait() {
    let bpmn = p1(&[
        start_event("S"),
        user("U"),
        timer("B", "U", true, false),
        gateway("parallelGateway", "F"),
        task("a"),
        user("W"),
        gateway("parallelGateway", "J"),
        task("after"),
        end("E"),
        end("Answered"),
        seq(&["S", "U", "Answered"]),
        seq(&["B", "F", "a", "J", "after", "E"]),
        seq(&["F", "W", "J"]),
    ]);
    assert_runs_once_after_the_last(&bpmn, &[Step::Fire("B"), Step::Answer("W")], "after").await;
}

#[tokio::test]
async fn a_join_behind_a_reminder_survives_while_its_host_waits() {
    let bpmn = p1(&[
        start_event("S"),
        user("U"),
        timer("B", "U", false, false),
        task("r"),
        task("h"),
        gateway("parallelGateway", "J"),
        task("after"),
        end("E"),
        seq(&["S", "U", "h", "J", "after", "E"]),
        seq(&["B", "r", "J"]),
    ]);
    assert_runs_once_after_the_last(&bpmn, &[Step::Fire("B"), Step::Answer("U")], "after").await;
}

#[tokio::test]
async fn a_join_behind_a_cancelled_transaction_survives_a_later_wait() {
    let cancelling = format!(
        "{}{}{}",
        start_event("TxS"),
        element("endEvent", "Cancel", CANCEL),
        seq(&["TxS", "Cancel"])
    );
    let bpmn = p1(&[
        start_event("S"),
        gateway("parallelGateway", "F"),
        element("transaction", "Tx", &cancelling),
        boundary("BX", "Tx", CANCEL),
        user("W"),
        task("z"),
        task("h"),
        gateway("parallelGateway", "J"),
        gateway("parallelGateway", "N"),
        task("after"),
        task("normal"),
        end("E"),
        end("E2"),
        seq(&["S", "F", "Tx", "N", "normal", "E2"]),
        seq(&["F", "W", "J", "after", "E"]),
        seq(&["F", "z", "N"]),
        seq(&["BX", "h", "J"]),
    ]);
    let harness = harness(&bpmn);
    let at = parked(start(&harness.executor, &bpmn).await);
    completed(&relay(&harness.executor, &bpmn, &at, "W", vars(&[])).await);
    assert_eq!(times(&harness, "after"), 1, "{:?}", harness.ran());
    assert_eq!(times(&harness, "normal"), 0, "{:?}", harness.ran());
}

#[tokio::test]
async fn a_recurring_reminder_does_not_open_the_join_for_its_host() {
    let bpmn = p1(&[
        start_event("S"),
        user("U"),
        timer("B", "U", false, true),
        task("r"),
        task("h"),
        gateway("parallelGateway", "J"),
        task("after"),
        end("E"),
        seq(&["S", "U", "h", "J", "after", "E"]),
        seq(&["B", "r", "J"]),
    ]);
    let steps = [Step::Fire("B"), Step::Fire("B"), Step::Answer("U")];
    assert_runs_once_after_the_last(&bpmn, &steps, "after").await;
}

#[tokio::test]
async fn an_interrupting_escalation_does_not_leave_a_token_on_the_throws_path() {
    // The join needs the throw's own flow and the flow behind the boundary's wait; the
    // interrupting boundary took the token, so only the second one ever arrives.
    let bpmn = p1(&[
        start_event("S"),
        task("t"),
        format!(
            r#"<bpmn:boundaryEvent id="B" attachedToRef="t" cancelActivity="true">{}</bpmn:boundaryEvent>"#,
            escalation_def("esc")
        ),
        throw("Escalate", &escalation_def("esc")),
        user("W"),
        gateway("parallelGateway", "F"),
        task("z"),
        task("side"),
        gateway("parallelGateway", "J"),
        task("after"),
        end("E"),
        end("E2"),
        seq(&["S", "t", "Escalate", "J", "after", "E"]),
        seq(&["B", "W", "F", "z", "J"]),
        seq(&["F", "side", "E2"]),
    ]);
    let harness = harness(&bpmn);
    let at = parked(start(&harness.executor, &bpmn).await);
    assert_eq!(at.waiting, ["W"]);
    completed(&relay(&harness.executor, &bpmn, &at, "W", vars(&[])).await);
    assert_eq!(times(&harness, "after"), 0, "{:?}", harness.ran());
}

#[tokio::test]
async fn a_timed_out_host_that_waits_again_does_not_bring_its_old_path() {
    let bpmn = p1(&[
        start_event("S"),
        gateway("parallelGateway", "F"),
        user("U"),
        timer("B", "U", true, false),
        task("z"),
        gateway("exclusiveGateway", "X"),
        task("count"),
        r#"<bpmn:exclusiveGateway id="G" default="f_G_J"/>"#.to_string(),
        gateway("parallelGateway", "J"),
        task("after"),
        end("E"),
        seq(&["S", "F", "U", "X", "count", "G", "J", "after", "E"]),
        seq(&["F", "z", "J"]),
        flow("B", "X"),
        r#"<bpmn:sequenceFlow id="again" sourceRef="G" targetRef="U"><bpmn:conditionExpression>laps &lt; 2</bpmn:conditionExpression></bpmn:sequenceFlow>"#
            .to_string(),
    ]);
    let laps = Rc::new(Cell::new(0));
    let after = Rc::new(Cell::new(0));
    let executor = feel_executor(
        TaskRegistry::new()
            .register("z", |_, _| ok_map(&[]))
            .register("count", counter_task(&laps, "laps"))
            .register("after", counter_task(&after, "afters")),
    );
    let at = parked(start(&executor, &bpmn).await);
    let at = parked(fire(&executor, &bpmn, &at, "B").await);
    assert_eq!(at.waiting, ["U"]);
    completed(&relay(&executor, &bpmn, &at, "U", vars(&[])).await);
    assert_eq!((laps.get(), after.get()), (2, 1));
}

#[tokio::test]
async fn a_reminder_does_not_open_an_inclusive_join_twice() {
    let bpmn = p1(&[
        start_event("S"),
        gateway("inclusiveGateway", "F"),
        user("A"),
        user("Bee"),
        timer("R", "A", false, false),
        task("r"),
        gateway("inclusiveGateway", "J"),
        task("after"),
        end("E"),
        seq(&["S", "F", "A", "J", "after", "E"]),
        seq(&["F", "Bee", "J"]),
        seq(&["R", "r", "J"]),
    ]);
    let (r, a, b) = (Step::Fire("R"), Step::Answer("A"), Step::Answer("Bee"));
    for steps in [[r, a, b], [r, b, a], [b, r, a]] {
        assert_runs_once_after_the_last(&bpmn, &steps, "after").await;
    }
}

#[tokio::test]
async fn a_reminder_and_its_host_open_an_inclusive_join_once() {
    for (recurring, fires) in [(false, 1), (true, 3)] {
        let bpmn = p1(&[
            start_event("S"),
            user("A"),
            timer("R", "A", false, recurring),
            task("r"),
            gateway("inclusiveGateway", "J"),
            task("after"),
            end("E"),
            seq(&["S", "A", "J", "after", "E"]),
            seq(&["R", "r", "J"]),
        ]);
        let mut steps = vec![Step::Fire("R"); fires];
        steps.push(Step::Answer("A"));
        assert_runs_once_after_the_last(&bpmn, &steps, "after").await;
    }
}

#[tokio::test]
async fn an_inclusive_join_waits_for_a_host_whose_boundary_leads_to_it() {
    let bpmn = p1(&[
        start_event("S"),
        gateway("parallelGateway", "F"),
        task("a"),
        user("U"),
        timer("B", "U", true, false),
        task("t"),
        task("o"),
        gateway("inclusiveGateway", "J"),
        task("c"),
        end("E"),
        end("E2"),
        seq(&["S", "F", "a", "J", "c", "E"]),
        seq(&["F", "U", "o", "E2"]),
        seq(&["B", "t", "J"]),
    ]);
    for (step, ran) in [
        (Step::Fire("B"), ["a", "t", "c"]),
        (Step::Answer("U"), ["a", "o", "c"]),
    ] {
        assert_runs_once_after_the_last(&bpmn, &[step], "c").await;
        let harness = harness(&bpmn);
        let at = parked(start(&harness.executor, &bpmn).await);
        completed(&match step {
            Step::Answer(node) => relay(&harness.executor, &bpmn, &at, node, vars(&[])).await,
            Step::Fire(node) => fire(&harness.executor, &bpmn, &at, node).await,
        });
        assert_eq!(harness.ran(), ran);
    }
}

#[tokio::test]
async fn an_inclusive_join_in_a_loop_opens_once_in_each_lap() {
    // The second lap waits in one of the two branches.
    let bpmn = p1(&[
        start_event("S"),
        gateway("exclusiveGateway", "M"),
        gateway("parallelGateway", "F"),
        task("a"),
        r#"<bpmn:exclusiveGateway id="X" default="f_X_b"/>"#.to_string(),
        task("b"),
        user("W"),
        gateway("inclusiveGateway", "J"),
        task("count"),
        r#"<bpmn:exclusiveGateway id="G" default="f_G_E"/>"#.to_string(),
        end("E"),
        seq(&["S", "M", "F", "a", "J", "count", "G", "E"]),
        seq(&["F", "X", "b", "J"]),
        r#"<bpmn:sequenceFlow id="second" sourceRef="X" targetRef="W"><bpmn:conditionExpression>laps = 1</bpmn:conditionExpression></bpmn:sequenceFlow>"#
            .to_string(),
        flow("W", "J"),
        r#"<bpmn:sequenceFlow id="again" sourceRef="G" targetRef="M"><bpmn:conditionExpression>laps &lt; 2</bpmn:conditionExpression></bpmn:sequenceFlow>"#
            .to_string(),
    ]);
    let laps = Rc::new(Cell::new(0));
    let executor = feel_executor(
        TaskRegistry::new()
            .register("a", |_, _| ok_map(&[]))
            .register("b", |_, _| ok_map(&[]))
            .register("count", counter_task(&laps, "laps")),
    );
    let at = parked(start(&executor, &bpmn).await);
    assert_eq!(
        (at.waiting.as_slice(), laps.get()),
        (&["W".to_string()][..], 1)
    );
    completed(&relay(&executor, &bpmn, &at, "W", vars(&[])).await);
    assert_eq!(laps.get(), 2);

    // A wait behind the join loops back to it: nothing is left held by the resume.
    let bpmn = p1(&[
        start_event("S"),
        gateway("inclusiveGateway", "J"),
        user("W"),
        task("count"),
        r#"<bpmn:exclusiveGateway id="G" default="f_G_E"/>"#.to_string(),
        end("E"),
        seq(&["S", "J", "W", "count", "G", "E"]),
        r#"<bpmn:sequenceFlow id="again" sourceRef="G" targetRef="J"><bpmn:conditionExpression>laps &lt; 2</bpmn:conditionExpression></bpmn:sequenceFlow>"#
            .to_string(),
    ]);
    let laps = Rc::new(Cell::new(0));
    let executor =
        feel_executor(TaskRegistry::new().register("count", counter_task(&laps, "laps")));
    let at = parked(start(&executor, &bpmn).await);
    let at = parked(relay(&executor, &bpmn, &at, "W", vars(&[])).await);
    assert_eq!(at.waiting, ["W"]);
    completed(&relay(&executor, &bpmn, &at, "W", vars(&[])).await);
    assert_eq!(laps.get(), 2);
}

#[tokio::test]
async fn a_join_that_went_on_through_a_boundary_is_not_opened_again() {
    // The task behind the join failed and was caught, so only its boundary is recorded. The
    // wait on the handler's path loops back to the join.
    let bpmn = p1(&[
        start_event("S"),
        gateway("inclusiveGateway", "J"),
        task("raise"),
        boundary("B", "raise", &error_def("boom")),
        user("W"),
        r#"<bpmn:exclusiveGateway id="G" default="f_G_E"/>"#.to_string(),
        end("E"),
        end("E2"),
        seq(&["S", "J", "raise", "E2"]),
        seq(&["B", "W", "G", "E"]),
        never_flow("G", "J"),
    ]);
    let harness = harness(&bpmn);
    let at = parked(start(&harness.executor, &bpmn).await);
    completed(&relay(&harness.executor, &bpmn, &at, "W", vars(&[])).await);
    assert_eq!(times(&harness, "raise"), 1, "{:?}", harness.ran());
}

#[tokio::test]
async fn a_complex_join_takes_a_reminder_as_one_token_and_opens_once() {
    let bpmn = p1(&[
        start_event("S"),
        user("A"),
        timer("R", "A", false, false),
        task("r"),
        gateway("complexGateway", "J"),
        task("after"),
        end("E"),
        seq(&["S", "A", "J", "after", "E"]),
        seq(&["R", "r", "J"]),
    ]);
    let steps = [Step::Fire("R"), Step::Answer("A")];
    assert_runs_once_after_the_last(&bpmn, &steps, "after").await;
}

#[tokio::test]
async fn a_race_before_a_join_brings_one_token() {
    let race = |join: &[String]| {
        let mut body = vec![
            start_event("S"),
            gateway("parallelGateway", "F"),
            gateway("eventBasedGateway", "EBG"),
            r#"<bpmn:intermediateCatchEvent id="M"><bpmn:extensionElements><q:source channel="ping-in" name="ping"/></bpmn:extensionElements><bpmn:messageEventDefinition/></bpmn:intermediateCatchEvent>"#
                .to_string(),
            r#"<bpmn:intermediateCatchEvent id="T"><bpmn:timerEventDefinition><bpmn:timeDuration>PT1H</bpmn:timeDuration></bpmn:timerEventDefinition></bpmn:intermediateCatchEvent>"#
                .to_string(),
            task("z"),
            task("after"),
            end("E"),
            seq(&["S", "F", "EBG", "M"]),
            flow("EBG", "T"),
            seq(&["F", "z", "J"]),
            seq(&["J", "after", "E"]),
        ];
        body.extend_from_slice(join);
        p1(&body)
    };
    let inclusive = race(&[
        gateway("inclusiveGateway", "J"),
        flow("M", "J"),
        flow("T", "J"),
    ]);
    let parallel = race(&[
        gateway("parallelGateway", "J"),
        gateway("exclusiveGateway", "X"),
        flow("M", "X"),
        flow("T", "X"),
        flow("X", "J"),
    ]);
    for bpmn in [inclusive, parallel] {
        for step in [Step::Answer("M"), Step::Fire("T")] {
            assert_runs_once_after_the_last(&bpmn, &[step], "after").await;
        }
    }
}

// ---- stored counts ----------------------------------------------------------------------------

#[tokio::test]
async fn a_join_survives_a_value_that_changed_at_the_wait() {
    let bpmn = p1(&[
        start_event("S"),
        gateway("parallelGateway", "F"),
        r#"<bpmn:exclusiveGateway id="X" default="f_X_E2"/>"#.to_string(),
        user("W"),
        gateway("parallelGateway", "J"),
        task("after"),
        end("E"),
        end("E2"),
        seq(&["S", "F", "X", "E2"]),
        r#"<bpmn:sequenceFlow id="taken" sourceRef="X" targetRef="J"><bpmn:conditionExpression>x = "a"</bpmn:conditionExpression></bpmn:sequenceFlow>"#
            .to_string(),
        seq(&["F", "W", "J", "after", "E"]),
    ]);
    let ran = Rc::new(Cell::new(0));
    let executor =
        feel_executor(TaskRegistry::new().register("after", counter_task(&ran, "afters")));
    let at = parked(
        executor
            .execute_stateful_from(
                &proc(&bpmn, "p1"),
                vars(&[("x", string("a"))]),
                dep(),
                BTreeMap::new(),
                None,
            )
            .await
            .expect("first pass runs"),
    );
    let changed = || vars(&[("x", string("b"))]);
    let result = answer_with(&executor, &bpmn, &at, "W", changed(), &at.carried)
        .await
        .expect("resume runs");
    completed(&result);
    assert_eq!(ran.get(), 1);
    // Without the stored counts the gateway is asked again, with the value of now.
    answer_with(
        &executor,
        &bpmn,
        &at,
        "W",
        changed(),
        &CarriedState::default(),
    )
    .await
    .expect_err("the walk takes the path that was not taken");
}

#[tokio::test]
async fn the_counts_of_every_kind_of_join_are_carried() {
    // `a` reaches the join in the first pass; `W` waits.
    let shape = |fork: &str, join: &str| {
        p1(&[
            start_event("S"),
            gateway(fork, "F"),
            task("a"),
            user("W"),
            join.to_string(),
            task("after"),
            gateway("parallelGateway", "G"),
            end("E"),
            end("E2"),
            seq(&["S", "F", "a", "J", "after", "E"]),
            seq(&["F", "W", "G", "J"]),
            seq(&["G", "E2"]),
        ])
    };
    let parallel = shape("parallelGateway", &gateway("parallelGateway", "J"));
    let inclusive = shape("inclusiveGateway", &gateway("inclusiveGateway", "J"));
    let complex = shape("parallelGateway", &gateway("complexGateway", "J"));
    let opened = shape(
        "parallelGateway",
        r#"<bpmn:complexGateway id="J"><bpmn:activationCondition>arrivedCount >= 1</bpmn:activationCondition></bpmn:complexGateway>"#,
    );
    let j = || "J".to_string();
    for (bpmn, expected, before) in [
        (
            parallel,
            GatewayState {
                parallel: BTreeMap::from([(j(), BTreeMap::from([("f_a_J".to_string(), 1)]))]),
                ..Default::default()
            },
            0,
        ),
        (
            inclusive,
            GatewayState {
                inclusive: [j()].into(),
                ..Default::default()
            },
            0,
        ),
        (
            complex,
            GatewayState {
                complex: BTreeMap::from([(j(), 1)]),
                ..Default::default()
            },
            0,
        ),
        (
            opened,
            GatewayState {
                complex_fired: [j()].into(),
                ..Default::default()
            },
            1,
        ),
    ] {
        let harness = harness(&bpmn);
        let at = parked(start(&harness.executor, &bpmn).await);
        assert_eq!(at.carried.gateways, Some(expected));
        assert_eq!(times(&harness, "after"), before);
        let result = answer_with(&harness.executor, &bpmn, &at, "W", vars(&[]), &at.carried)
            .await
            .expect("resume runs");
        completed(&result);
        assert_eq!(times(&harness, "after"), 1, "{:?}", harness.ran());
    }
}

#[tokio::test]
async fn a_reminders_token_is_carried_to_the_inclusive_join() {
    for (bpmn, steps) in reminder_cases() {
        assert_runs_once_with(&bpmn, &steps, "after", true).await;
    }
}

#[tokio::test]
async fn a_resume_without_stored_counts_walks() {
    for (bpmn, steps) in reminder_cases() {
        assert_runs_once_with(&bpmn, &steps, "after", false).await;
    }
}
