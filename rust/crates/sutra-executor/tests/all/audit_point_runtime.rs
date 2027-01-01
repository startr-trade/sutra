//! A named audit point is evaluated when its node is left, once, by the live pass only.

use std::cell::RefCell;
use std::collections::BTreeMap;
use std::rc::Rc;

use crate::common::*;
use serde_json::json;
use sutra_bpmn::ProcessDefinition;
use sutra_executor::listener::{ExecutionListener, TokenEvent};
use sutra_executor::{
    DeploymentId, StatefulExecResult, TaskError, TaskRegistry, TokenExecutor, Variables,
};

const INSTANCE: &str = "11111111-1111-1111-1111-111111111111";

#[derive(Default)]
struct Left(RefCell<Vec<TokenEvent>>);

impl ExecutionListener for Left {
    fn on_token_left(&self, e: &TokenEvent) {
        self.0.borrow_mut().push(e.clone());
    }
}

impl Left {
    /// `(node, its point's fields)` of every point recorded since the last call.
    fn points(&self) -> Vec<(String, serde_json::Value)> {
        self.0
            .borrow_mut()
            .drain(..)
            .filter_map(|e| {
                let point = e.point?;
                Some((e.node_id, json!(point.fields)))
            })
            .collect()
    }
}

fn audited(body: &str) -> ProcessDefinition {
    let xml = definitions(&process_xml(
        "p1",
        &format!(
            r#"<bpmn:extensionElements><q:audit events="points"/></bpmn:extensionElements>{body}"#
        ),
    ));
    let mut process = proc(&xml, "p1");
    process.set_audit_sink(Some("sql".to_string()));
    process
}

fn point(name: &str, field: &str, expression: &str) -> String {
    format!(
        r#"<bpmn:extensionElements><q:audit point="{name}"><q:field name="{field}" expression="{expression}"/></q:audit></bpmn:extensionElements>"#
    )
}

fn executor(left: &Rc<Left>) -> TokenExecutor {
    let registry = TaskRegistry::new()
        .register("answer", |_, _| ok_map(&[("status", string("done"))]))
        .register("count", |_, _| ok_map(&[]))
        .register("boom", |_, _| Err(TaskError::BpmnError("BOOM".into())));
    TokenExecutor::builder(registry)
        .with_feel()
        .with_now_supplier(|| "2026-01-01T00:00:00Z".to_string())
        .with_listener(Rc::clone(left) as Rc<dyn ExecutionListener>)
        .build()
}

async fn start_pass(executor: &TokenExecutor, process: &ProcessDefinition) -> StatefulExecResult {
    executor
        .execute_stateful_from(
            process,
            vars(&[]),
            DeploymentId::unresolved(),
            BTreeMap::new(),
            None,
        )
        .await
        .expect("first pass runs")
}

async fn answer(
    executor: &TokenExecutor,
    process: &ProcessDefinition,
    parked: StatefulExecResult,
    node: &str,
    relay: Variables,
) -> StatefulExecResult {
    let StatefulExecResult::Suspended {
        waiting_nodes,
        completed_nodes,
        variables,
        ..
    } = parked
    else {
        panic!("expected a park");
    };
    executor
        .resume(
            process,
            INSTANCE,
            &completed_nodes,
            variables,
            node,
            &relay,
            DeploymentId::unresolved(),
            BTreeMap::new(),
            None,
            &waiting_nodes,
            &BTreeMap::new(),
            &BTreeMap::new(),
            &BTreeMap::new(),
        )
        .await
        .expect("resume runs")
}

#[tokio::test]
async fn point_sees_the_nodes_own_outputs() {
    let process = audited(&format!(
        r#"{}<bpmn:serviceTask id="T" implementation="${{answer}}">{}</bpmn:serviceTask>{}{}"#,
        start("S"),
        point("t", "status", "status"),
        end("E"),
        seq(&["S", "T", "E"])
    ));
    let left = Rc::new(Left::default());
    start_pass(&executor(&left), &process).await;
    let events = left.0.borrow().clone();
    assert_eq!(events.len(), 3);
    for event in &events {
        assert_eq!(event.point.is_some(), event.node_id == "T", "{event:?}");
        assert_eq!(event.trace_id, None);
    }
    assert_eq!(left.points(), [("T".into(), json!({"status": "done"}))]);
}

#[tokio::test]
async fn point_of_a_wait_reads_the_arrived_message() {
    let process = audited(&format!(
        r#"{}<bpmn:userTask id="W">{}</bpmn:userTask>{}{}"#,
        start("S"),
        point("w", "status", "reply.status"),
        end("E"),
        seq(&["S", "W", "E"])
    ));
    let left = Rc::new(Left::default());
    let executor = executor(&left);
    let parked = start_pass(&executor, &process).await;
    assert_eq!(left.points(), [], "nothing until the node is left");
    let relay = vars(&[("reply", fmap(&[("status", string("ok"))]))]);
    answer(&executor, &process, parked, "W", relay).await;
    assert_eq!(left.points(), [("W".into(), json!({"status": "ok"}))]);
}

#[tokio::test]
async fn boundary_records_its_own_point() {
    let process = audited(&format!(
        r#"{}<bpmn:serviceTask id="T" implementation="${{boom}}">{}</bpmn:serviceTask>
        <bpmn:boundaryEvent id="B" attachedToRef="T">{}{}</bpmn:boundaryEvent>{}{}{}{}"#,
        start("S"),
        point("host", "n", "1"),
        point("caught", "n", "2"),
        error_def("boom"),
        end("E"),
        end("X"),
        seq(&["S", "T", "E"]),
        seq(&["B", "X"])
    ));
    let left = Rc::new(Left::default());
    start_pass(&executor(&left), &process).await;
    assert_eq!(left.points(), [("B".into(), json!({"n": 2}))]);
}

#[tokio::test]
async fn loop_records_one_point() {
    let process = audited(&format!(
        r#"{}<bpmn:serviceTask id="T" implementation="${{count}}">{}
          <bpmn:multiInstanceLoopCharacteristics isSequential="true"><bpmn:loopCardinality>3</bpmn:loopCardinality></bpmn:multiInstanceLoopCharacteristics>
        </bpmn:serviceTask>{}{}"#,
        start("S"),
        point("loop", "n", "1"),
        end("E"),
        seq(&["S", "T", "E"])
    ));
    let left = Rc::new(Left::default());
    start_pass(&executor(&left), &process).await;
    assert_eq!(left.points(), [("T".into(), json!({"n": 1}))]);
}

/// The resume walks the completed part of the graph again to rebuild the join.
#[tokio::test]
async fn a_resume_repeats_no_point() {
    let process = audited(&format!(
        r#"{}<bpmn:parallelGateway id="F"/><bpmn:manualTask id="A"/><bpmn:manualTask id="C"/>
        <bpmn:parallelGateway id="J">{}</bpmn:parallelGateway>
        <bpmn:userTask id="W">{}</bpmn:userTask>{}{}{}{}"#,
        start("S"),
        point("join", "n", "1"),
        point("wait", "n", "2"),
        end("E"),
        seq(&["S", "F", "A", "J", "W", "E"]),
        flow("F", "C"),
        flow("C", "J")
    ));
    let left = Rc::new(Left::default());
    let executor = executor(&left);
    let parked = start_pass(&executor, &process).await;
    let join = ("J".to_string(), json!({"n": 1}));
    assert_eq!(
        left.points(),
        [join.clone(), join],
        "one per arriving token"
    );
    answer(&executor, &process, parked, "W", vars(&[])).await;
    assert_eq!(left.points(), [("W".into(), json!({"n": 2}))]);
}

#[tokio::test]
async fn failed_node_records_no_point() {
    let process = audited(&format!(
        r#"{}<bpmn:serviceTask id="T" implementation="${{boom}}">{}</bpmn:serviceTask>{}{}"#,
        start("S"),
        point("t", "n", "1"),
        end("E"),
        seq(&["S", "T", "E"])
    ));
    let left = Rc::new(Left::default());
    let result = executor(&left)
        .execute_stateful_from(
            &process,
            vars(&[]),
            DeploymentId::unresolved(),
            BTreeMap::new(),
            None,
        )
        .await;
    assert!(result.is_err(), "{result:?}");
    assert_eq!(left.points(), []);
}
