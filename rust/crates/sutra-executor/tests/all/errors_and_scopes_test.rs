//! Error handling and scoping: error boundary events and compensation, embedded / nested /
//! transaction sub-processes, event sub-processes, ad-hoc sub-processes, and throw events.

use std::cell::RefCell;
use std::collections::BTreeMap;
use std::rc::Rc;

use crate::common::*;
use sutra_bpmn::model::{BoundaryKind, ThrowKind};
use sutra_bpmn::Node;
use sutra_executor::executor::feel_condition_evaluator;
use sutra_executor::listener::ExecutionListener;
use sutra_executor::{
    CollectingSink, CoverageCorrelation, DataStore, DeploymentId, EmissionSink, StatefulExecResult,
    TaskError, TaskRegistry, TimerEvent, TokenExecutor, Variables,
};

// ---- ErrorBoundaryEventTest --------------------------------------------------------

#[tokio::test]
async fn boundary_event_catches_matching_error_code() {
    let bpmn = r#"<?xml version="1.0"?>
        <bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL">
          <bpmn:error id="errBoom" name="Boom" errorCode="E_BOOM"/>
          <bpmn:process id="p1">
            <bpmn:startEvent id="S"/>
            <bpmn:serviceTask id="T" implementation="${raiser}"/>
            <bpmn:boundaryEvent id="B" attachedToRef="T">
              <bpmn:errorEventDefinition errorRef="errBoom"/>
            </bpmn:boundaryEvent>
            <bpmn:serviceTask id="Recover" implementation="${recover}"/>
            <bpmn:endEvent id="ENormal"/>
            <bpmn:endEvent id="EErr"/>
            <bpmn:sequenceFlow id="f1" sourceRef="S" targetRef="T"/>
            <bpmn:sequenceFlow id="f2" sourceRef="T" targetRef="ENormal"/>
            <bpmn:sequenceFlow id="f3" sourceRef="B" targetRef="Recover"/>
            <bpmn:sequenceFlow id="f4" sourceRef="Recover" targetRef="EErr"/>
          </bpmn:process>
        </bpmn:definitions>"#;
    let process = proc(bpmn, "p1");

    let registry = TaskRegistry::new()
        .register("raiser", |_, _| Err(TaskError::BpmnError("E_BOOM".into())))
        .register("recover", |_, _| ok_map(&[("recovered", boolean(true))]));
    let result = TokenExecutor::builder(registry)
        .build()
        .execute_sync(&process, vars(&[]))
        .await
        .unwrap();

    assert_eq!(result.output("recovered"), Some(&boolean(true)));
    assert!(result.visited_nodes.contains("Recover"));
    assert!(result.visited_nodes.contains("EErr"));
    assert!(!result.visited_nodes.contains("ENormal"));
}

#[tokio::test]
async fn boundary_event_without_error_ref_catches_any_error() {
    let bpmn = r#"<?xml version="1.0"?>
        <bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL">
          <bpmn:process id="p1">
            <bpmn:startEvent id="S"/>
            <bpmn:serviceTask id="T" implementation="${raiser}"/>
            <bpmn:boundaryEvent id="B" attachedToRef="T">
              <bpmn:errorEventDefinition/>
            </bpmn:boundaryEvent>
            <bpmn:endEvent id="ENormal"/>
            <bpmn:endEvent id="EErr"/>
            <bpmn:sequenceFlow id="f1" sourceRef="S" targetRef="T"/>
            <bpmn:sequenceFlow id="f2" sourceRef="T" targetRef="ENormal"/>
            <bpmn:sequenceFlow id="f3" sourceRef="B" targetRef="EErr"/>
          </bpmn:process>
        </bpmn:definitions>"#;
    let process = proc(bpmn, "p1");

    let registry = TaskRegistry::new().register("raiser", |_, _| {
        Err(TaskError::BpmnError("ANY_CODE".into()))
    });
    let result = TokenExecutor::builder(registry)
        .build()
        .execute_sync(&process, vars(&[]))
        .await
        .unwrap();

    assert!(result.visited_nodes.contains("EErr"));
    assert!(!result.visited_nodes.contains("ENormal"));
}

#[tokio::test]
async fn boundary_event_does_not_catch_non_matching_error_code() {
    let bpmn = r#"<?xml version="1.0"?>
        <bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL">
          <bpmn:error id="errA" name="A" errorCode="E_A"/>
          <bpmn:process id="p1">
            <bpmn:startEvent id="S"/>
            <bpmn:serviceTask id="T" implementation="${raiser}"/>
            <bpmn:boundaryEvent id="B" attachedToRef="T">
              <bpmn:errorEventDefinition errorRef="errA"/>
            </bpmn:boundaryEvent>
            <bpmn:endEvent id="ENormal"/>
            <bpmn:endEvent id="EErr"/>
            <bpmn:sequenceFlow id="f1" sourceRef="S" targetRef="T"/>
            <bpmn:sequenceFlow id="f2" sourceRef="T" targetRef="ENormal"/>
            <bpmn:sequenceFlow id="f3" sourceRef="B" targetRef="EErr"/>
          </bpmn:process>
        </bpmn:definitions>"#;
    let process = proc(bpmn, "p1");

    let registry =
        TaskRegistry::new().register("raiser", |_, _| Err(TaskError::BpmnError("E_B".into())));
    let e = TokenExecutor::builder(registry)
        .build()
        .execute_sync(&process, vars(&[]))
        .await
        .unwrap_err();
    assert!(e.message().contains("E_B"), "{e}");
    assert!(
        e.message()
            .contains("no boundary event or event sub-process in scope caught"),
        "{e}"
    );
}

#[tokio::test]
async fn error_end_event_uncaught_when_no_host_boundary_exists() {
    let bpmn = r#"<?xml version="1.0"?>
        <bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL">
          <bpmn:process id="p1">
            <bpmn:startEvent id="S"/>
            <bpmn:endEvent id="ErrEnd">
              <bpmn:errorEventDefinition/>
            </bpmn:endEvent>
            <bpmn:sequenceFlow id="f1" sourceRef="S" targetRef="ErrEnd"/>
          </bpmn:process>
        </bpmn:definitions>"#;
    let process = proc(bpmn, "p1");

    let e = TokenExecutor::builder(TaskRegistry::new())
        .build()
        .execute_sync(&process, vars(&[]))
        .await
        .unwrap_err();
    assert!(
        e.message()
            .contains("no boundary event or event sub-process in scope caught"),
        "{e}"
    );
}

#[tokio::test]
async fn compensation_handler_runs_lifo_for_completed_activities() {
    let bpmn = r#"<?xml version="1.0"?>
        <bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL">
          <bpmn:process id="p1">
            <bpmn:startEvent id="S"/>
            <bpmn:serviceTask id="A" implementation="${a}"/>
            <bpmn:boundaryEvent id="BA" attachedToRef="A">
              <bpmn:compensateEventDefinition/>
            </bpmn:boundaryEvent>
            <bpmn:serviceTask id="UndoA" implementation="${undoA}"/>
            <bpmn:serviceTask id="B" implementation="${b}"/>
            <bpmn:boundaryEvent id="BB" attachedToRef="B">
              <bpmn:compensateEventDefinition/>
            </bpmn:boundaryEvent>
            <bpmn:serviceTask id="UndoB" implementation="${undoB}"/>
            <bpmn:intermediateThrowEvent id="Throw">
              <bpmn:compensateEventDefinition/>
            </bpmn:intermediateThrowEvent>
            <bpmn:endEvent id="E"/>
            <bpmn:sequenceFlow id="f1" sourceRef="S" targetRef="A"/>
            <bpmn:sequenceFlow id="f2" sourceRef="A" targetRef="B"/>
            <bpmn:sequenceFlow id="f3" sourceRef="B" targetRef="Throw"/>
            <bpmn:sequenceFlow id="f4" sourceRef="Throw" targetRef="E"/>
            <bpmn:sequenceFlow id="f5" sourceRef="BA" targetRef="UndoA"/>
            <bpmn:sequenceFlow id="f6" sourceRef="BB" targetRef="UndoB"/>
          </bpmn:process>
        </bpmn:definitions>"#;
    let process = proc(bpmn, "p1");

    let order: Rc<RefCell<Vec<&'static str>>> = Rc::new(RefCell::new(Vec::new()));
    let (oa, ob) = (Rc::clone(&order), Rc::clone(&order));
    let registry = TaskRegistry::new()
        .register("a", |_, _| ok_map(&[("aDone", boolean(true))]))
        .register("b", |_, _| ok_map(&[("bDone", boolean(true))]))
        .register("undoA", move |_, _| {
            oa.borrow_mut().push("undoA");
            ok_map(&[])
        })
        .register("undoB", move |_, _| {
            ob.borrow_mut().push("undoB");
            ok_map(&[])
        });
    let result = TokenExecutor::builder(registry)
        .build()
        .execute_sync(&process, vars(&[]))
        .await
        .unwrap();

    // LIFO: B compensated before A.
    assert_eq!(order.borrow().as_slice(), &["undoB", "undoA"]);
    assert!(result.visited_nodes.contains("E"));
}

#[tokio::test]
async fn compensation_without_matching_handler_is_noop() {
    let bpmn = r#"<?xml version="1.0"?>
        <bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL">
          <bpmn:process id="p1">
            <bpmn:startEvent id="S"/>
            <bpmn:serviceTask id="A" implementation="${a}"/>
            <bpmn:intermediateThrowEvent id="Throw">
              <bpmn:compensateEventDefinition/>
            </bpmn:intermediateThrowEvent>
            <bpmn:endEvent id="E"/>
            <bpmn:sequenceFlow id="f1" sourceRef="S" targetRef="A"/>
            <bpmn:sequenceFlow id="f2" sourceRef="A" targetRef="Throw"/>
            <bpmn:sequenceFlow id="f3" sourceRef="Throw" targetRef="E"/>
          </bpmn:process>
        </bpmn:definitions>"#;
    let process = proc(bpmn, "p1");

    let registry = TaskRegistry::new().register("a", |_, _| ok_map(&[("aDone", boolean(true))]));
    let result = TokenExecutor::builder(registry)
        .build()
        .execute_sync(&process, vars(&[]))
        .await
        .unwrap();
    assert_eq!(result.output("aDone"), Some(&boolean(true)));
    assert!(result.visited_nodes.contains("E"));
}

#[test]
fn parser_rejects_boundary_event_with_unknown_attached_to_ref() {
    let bpmn = r#"<?xml version="1.0"?>
        <bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL">
          <bpmn:process id="p1">
            <bpmn:startEvent id="S"/>
            <bpmn:serviceTask id="T" implementation="${noop}"/>
            <bpmn:boundaryEvent id="B" attachedToRef="nosuch">
              <bpmn:errorEventDefinition/>
            </bpmn:boundaryEvent>
            <bpmn:endEvent id="E"/>
            <bpmn:sequenceFlow id="f1" sourceRef="S" targetRef="T"/>
            <bpmn:sequenceFlow id="f2" sourceRef="T" targetRef="E"/>
          </bpmn:process>
        </bpmn:definitions>"#;
    let e = sutra_bpmn::BpmnModelLoader::new()
        .load(bpmn.as_bytes())
        .unwrap_err();
    assert!(e.message.contains("no matching activity"), "{e}");
}

// ---- SubProcessTest -----------------------------------------------------------------

#[tokio::test]
async fn embedded_sub_process_expands_inline_and_shares_variable_scope() {
    let bpmn = r#"<?xml version="1.0"?>
        <bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL">
          <bpmn:process id="p1">
            <bpmn:startEvent id="S"/>
            <bpmn:subProcess id="Sub" name="review">
              <bpmn:startEvent id="SubStart"/>
              <bpmn:serviceTask id="Inner" implementation="${inner}"/>
              <bpmn:endEvent id="SubEnd"/>
              <bpmn:sequenceFlow id="s1" sourceRef="SubStart" targetRef="Inner"/>
              <bpmn:sequenceFlow id="s2" sourceRef="Inner" targetRef="SubEnd"/>
            </bpmn:subProcess>
            <bpmn:serviceTask id="After" implementation="${after}"/>
            <bpmn:endEvent id="E"/>
            <bpmn:sequenceFlow id="f1" sourceRef="S" targetRef="Sub"/>
            <bpmn:sequenceFlow id="f2" sourceRef="Sub" targetRef="After"/>
            <bpmn:sequenceFlow id="f3" sourceRef="After" targetRef="E"/>
          </bpmn:process>
        </bpmn:definitions>"#;
    let process = proc(bpmn, "p1");
    assert!(matches!(
        process.node("Sub").unwrap(),
        Node::SubProcess { .. }
    ));

    let registry = TaskRegistry::new()
        .register("inner", |_, _| ok_map(&[("fromInner", string("set"))]))
        .register("after", |_, ctx| {
            let saw = ctx
                .variable("fromInner")
                .map(sutra_feel::value::canonical_string_of)
                .unwrap_or_else(|| "MISSING".to_string());
            ok_map(&[("sawInner", string(&saw))])
        });
    let result = TokenExecutor::builder(registry)
        .build()
        .execute_sync(&process, vars(&[]))
        .await
        .unwrap();

    assert_eq!(result.output("sawInner"), Some(&string("set")));
    for node in ["Sub", "Inner", "After", "E"] {
        assert!(result.visited_nodes.contains(node), "visited {node}");
    }
}

#[tokio::test]
async fn nested_sub_processes_expand_to_any_depth() {
    let bpmn = r#"<?xml version="1.0"?>
        <bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL">
          <bpmn:process id="p1">
            <bpmn:startEvent id="S"/>
            <bpmn:subProcess id="Outer">
              <bpmn:startEvent id="OStart"/>
              <bpmn:subProcess id="InnerSub">
                <bpmn:startEvent id="IStart"/>
                <bpmn:serviceTask id="Deep" implementation="${deep}"/>
                <bpmn:endEvent id="IEnd"/>
                <bpmn:sequenceFlow id="i1" sourceRef="IStart" targetRef="Deep"/>
                <bpmn:sequenceFlow id="i2" sourceRef="Deep" targetRef="IEnd"/>
              </bpmn:subProcess>
              <bpmn:endEvent id="OEnd"/>
              <bpmn:sequenceFlow id="o1" sourceRef="OStart" targetRef="InnerSub"/>
              <bpmn:sequenceFlow id="o2" sourceRef="InnerSub" targetRef="OEnd"/>
            </bpmn:subProcess>
            <bpmn:endEvent id="E"/>
            <bpmn:sequenceFlow id="f1" sourceRef="S" targetRef="Outer"/>
            <bpmn:sequenceFlow id="f2" sourceRef="Outer" targetRef="E"/>
          </bpmn:process>
        </bpmn:definitions>"#;
    let process = proc(bpmn, "p1");
    let deep_runs = Rc::new(RefCell::new(0));
    let dr = Rc::clone(&deep_runs);
    let registry = TaskRegistry::new().register("deep", move |_, _| {
        *dr.borrow_mut() += 1;
        ok_map(&[])
    });
    let result = TokenExecutor::builder(registry)
        .build()
        .execute_sync(&process, vars(&[]))
        .await
        .unwrap();

    assert_eq!(*deep_runs.borrow(), 1);
    for node in ["Outer", "InnerSub", "Deep", "E"] {
        assert!(result.visited_nodes.contains(node), "visited {node}");
    }
}

#[tokio::test]
async fn error_inside_sub_process_propagates_to_boundary_on_sub_process() {
    let bpmn = r#"<?xml version="1.0"?>
        <bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL">
          <bpmn:error id="err" errorCode="BOOM"/>
          <bpmn:process id="p1">
            <bpmn:startEvent id="S"/>
            <bpmn:subProcess id="Sub">
              <bpmn:startEvent id="SubStart"/>
              <bpmn:serviceTask id="Fail" implementation="${fail}"/>
              <bpmn:endEvent id="SubEnd"/>
              <bpmn:sequenceFlow id="s1" sourceRef="SubStart" targetRef="Fail"/>
              <bpmn:sequenceFlow id="s2" sourceRef="Fail" targetRef="SubEnd"/>
            </bpmn:subProcess>
            <bpmn:boundaryEvent id="B" attachedToRef="Sub">
              <bpmn:errorEventDefinition errorRef="err"/>
            </bpmn:boundaryEvent>
            <bpmn:serviceTask id="Handler" implementation="${handler}"/>
            <bpmn:endEvent id="HandlerEnd"/>
            <bpmn:serviceTask id="After" implementation="${after}"/>
            <bpmn:endEvent id="MainEnd"/>
            <bpmn:sequenceFlow id="f1" sourceRef="S" targetRef="Sub"/>
            <bpmn:sequenceFlow id="f2" sourceRef="Sub" targetRef="After"/>
            <bpmn:sequenceFlow id="f3" sourceRef="After" targetRef="MainEnd"/>
            <bpmn:sequenceFlow id="fB" sourceRef="B" targetRef="Handler"/>
            <bpmn:sequenceFlow id="fH" sourceRef="Handler" targetRef="HandlerEnd"/>
          </bpmn:process>
        </bpmn:definitions>"#;
    let process = proc(bpmn, "p1");

    let after_runs = Rc::new(RefCell::new(0));
    let handler_runs = Rc::new(RefCell::new(0));
    let (ar, hr) = (Rc::clone(&after_runs), Rc::clone(&handler_runs));
    let registry = TaskRegistry::new()
        .register("fail", |_, _| Err(TaskError::BpmnError("BOOM".into())))
        .register("handler", move |_, _| {
            *hr.borrow_mut() += 1;
            ok_map(&[])
        })
        .register("after", move |_, _| {
            *ar.borrow_mut() += 1;
            ok_map(&[])
        });
    let result = TokenExecutor::builder(registry)
        .build()
        .execute_sync(&process, vars(&[]))
        .await
        .unwrap();

    assert_eq!(*handler_runs.borrow(), 1);
    assert_eq!(*after_runs.borrow(), 0);
    assert!(result.visited_nodes.contains("Handler"));
    assert!(result.visited_nodes.contains("HandlerEnd"));
    assert!(!result.visited_nodes.contains("After"));
    assert!(!result.visited_nodes.contains("MainEnd"));
}

#[tokio::test]
async fn error_inside_sub_process_caught_by_inner_boundary_stays_in_scope() {
    let bpmn = r#"<?xml version="1.0"?>
        <bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL">
          <bpmn:error id="err" errorCode="BOOM"/>
          <bpmn:process id="p1">
            <bpmn:startEvent id="S"/>
            <bpmn:subProcess id="Sub">
              <bpmn:startEvent id="SubStart"/>
              <bpmn:serviceTask id="Fail" implementation="${fail}"/>
              <bpmn:boundaryEvent id="InnerB" attachedToRef="Fail">
                <bpmn:errorEventDefinition errorRef="err"/>
              </bpmn:boundaryEvent>
              <bpmn:serviceTask id="InnerHandler" implementation="${innerHandler}"/>
              <bpmn:endEvent id="SubEnd"/>
              <bpmn:endEvent id="SubHandlerEnd"/>
              <bpmn:sequenceFlow id="s1" sourceRef="SubStart" targetRef="Fail"/>
              <bpmn:sequenceFlow id="s2" sourceRef="Fail" targetRef="SubEnd"/>
              <bpmn:sequenceFlow id="s3" sourceRef="InnerB" targetRef="InnerHandler"/>
              <bpmn:sequenceFlow id="s4" sourceRef="InnerHandler" targetRef="SubHandlerEnd"/>
            </bpmn:subProcess>
            <bpmn:serviceTask id="After" implementation="${after}"/>
            <bpmn:endEvent id="MainEnd"/>
            <bpmn:sequenceFlow id="f1" sourceRef="S" targetRef="Sub"/>
            <bpmn:sequenceFlow id="f2" sourceRef="Sub" targetRef="After"/>
            <bpmn:sequenceFlow id="f3" sourceRef="After" targetRef="MainEnd"/>
          </bpmn:process>
        </bpmn:definitions>"#;
    let process = proc(bpmn, "p1");

    let after_runs = Rc::new(RefCell::new(0));
    let inner_handler_runs = Rc::new(RefCell::new(0));
    let (ar, ihr) = (Rc::clone(&after_runs), Rc::clone(&inner_handler_runs));
    let registry = TaskRegistry::new()
        .register("fail", |_, _| Err(TaskError::BpmnError("BOOM".into())))
        .register("innerHandler", move |_, _| {
            *ihr.borrow_mut() += 1;
            ok_map(&[])
        })
        .register("after", move |_, _| {
            *ar.borrow_mut() += 1;
            ok_map(&[])
        });
    let result = TokenExecutor::builder(registry)
        .build()
        .execute_sync(&process, vars(&[]))
        .await
        .unwrap();

    assert_eq!(*inner_handler_runs.borrow(), 1);
    assert_eq!(*after_runs.borrow(), 1);
    for node in ["InnerHandler", "After", "MainEnd"] {
        assert!(result.visited_nodes.contains(node), "visited {node}");
    }
}

#[test]
fn sub_process_with_a_wait_state_is_not_sync_eligible() {
    let bpmn = r#"<?xml version="1.0"?>
        <bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL">
          <bpmn:process id="p1">
            <bpmn:startEvent id="S"/>
            <bpmn:subProcess id="Sub">
              <bpmn:startEvent id="SubStart"/>
              <bpmn:userTask id="Wait"/>
              <bpmn:endEvent id="SubEnd"/>
              <bpmn:sequenceFlow id="s1" sourceRef="SubStart" targetRef="Wait"/>
              <bpmn:sequenceFlow id="s2" sourceRef="Wait" targetRef="SubEnd"/>
            </bpmn:subProcess>
            <bpmn:endEvent id="E"/>
            <bpmn:sequenceFlow id="f1" sourceRef="S" targetRef="Sub"/>
            <bpmn:sequenceFlow id="f2" sourceRef="Sub" targetRef="E"/>
          </bpmn:process>
        </bpmn:definitions>"#;
    let process = proc(bpmn, "p1");
    assert!(!process.is_sync_eligible());
}

#[tokio::test]
async fn transaction_sub_process_parses_and_runs() {
    let bpmn = r#"<?xml version="1.0"?>
        <bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL">
          <bpmn:process id="p1">
            <bpmn:startEvent id="S"/>
            <bpmn:transaction id="Tx">
              <bpmn:startEvent id="TxStart"/>
              <bpmn:endEvent id="TxEnd"/>
              <bpmn:sequenceFlow id="t1" sourceRef="TxStart" targetRef="TxEnd"/>
            </bpmn:transaction>
            <bpmn:endEvent id="E"/>
            <bpmn:sequenceFlow id="f1" sourceRef="S" targetRef="Tx"/>
            <bpmn:sequenceFlow id="f2" sourceRef="Tx" targetRef="E"/>
          </bpmn:process>
        </bpmn:definitions>"#;
    let process = proc(bpmn, "p1");
    match process.node("Tx").unwrap() {
        Node::TransactionSubProcess { inner, .. } => {
            assert_eq!(inner.start_event().unwrap().id(), "TxStart");
        }
        other => panic!("expected TransactionSubProcess, got {other:?}"),
    }

    let result = TokenExecutor::builder(TaskRegistry::new())
        .build()
        .execute_sync(&process, vars(&[]))
        .await
        .unwrap();
    assert!(result.visited_nodes.contains("E"));
}

#[test]
fn event_sub_process_fails_closed_at_load() {
    let bpmn = r#"<?xml version="1.0"?>
        <bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL">
          <bpmn:process id="p1">
            <bpmn:startEvent id="S"/>
            <bpmn:subProcess id="Ev" triggeredByEvent="true">
              <bpmn:startEvent id="EvStart"/>
              <bpmn:endEvent id="EvEnd"/>
              <bpmn:sequenceFlow id="e1" sourceRef="EvStart" targetRef="EvEnd"/>
            </bpmn:subProcess>
            <bpmn:endEvent id="E"/>
            <bpmn:sequenceFlow id="f1" sourceRef="S" targetRef="E"/>
          </bpmn:process>
        </bpmn:definitions>"#;
    let e = sutra_bpmn::BpmnModelLoader::new()
        .load(bpmn.as_bytes())
        .unwrap_err();
    assert_eq!(e.code, sutra_bpmn::codes::PARSE_SUBPROCESS_UNSUPPORTED);
}

// ---- EventSubProcessTest --------------------------------------------------------------

fn esp_bpmn(error_def: &str) -> String {
    format!(
        r#"<?xml version="1.0"?>
        <bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL">
          <bpmn:error id="errBoom" errorCode="E_BOOM"/>
          <bpmn:process id="p">
            <bpmn:startEvent id="S"/>
            <bpmn:serviceTask id="Risky" implementation="${{risky}}"/>
            <bpmn:endEvent id="Done"/>
            <bpmn:sequenceFlow id="f1" sourceRef="S" targetRef="Risky"/>
            <bpmn:sequenceFlow id="f2" sourceRef="Risky" targetRef="Done"/>
            <bpmn:subProcess id="Handler" triggeredByEvent="true">
              <bpmn:startEvent id="HStart">{error_def}</bpmn:startEvent>
              <bpmn:serviceTask id="Recover" implementation="${{recover}}"/>
              <bpmn:endEvent id="HEnd"/>
              <bpmn:sequenceFlow id="hf1" sourceRef="HStart" targetRef="Recover"/>
              <bpmn:sequenceFlow id="hf2" sourceRef="Recover" targetRef="HEnd"/>
            </bpmn:subProcess>
          </bpmn:process>
        </bpmn:definitions>"#
    )
}

async fn run_raising(error_def: &str, thrown_code: &str) -> sutra_executor::ExecResult {
    let process = proc(&esp_bpmn(error_def), "p");
    let code = thrown_code.to_string();
    let registry = TaskRegistry::new()
        .register("risky", move |_, _| Err(TaskError::BpmnError(code.clone())))
        .register("recover", |_, _| ok_map(&[("recovered", boolean(true))]));
    TokenExecutor::builder(registry)
        .build()
        .execute_sync(&process, vars(&[]))
        .await
        .unwrap()
}

#[tokio::test]
async fn matching_error_triggers_the_event_sub_process() {
    let result = run_raising(
        r#"<bpmn:errorEventDefinition errorRef="errBoom"/>"#,
        "E_BOOM",
    )
    .await;
    assert_eq!(result.output("recovered"), Some(&boolean(true)));
    assert!(result.visited_nodes.contains("Recover"));
    assert!(result.visited_nodes.contains("HEnd"));
    assert!(!result.visited_nodes.contains("Done"));
}

#[tokio::test]
async fn catch_all_event_sub_process_catches_any_error() {
    let result = run_raising("<bpmn:errorEventDefinition/>", "SOME_OTHER_CODE").await;
    assert_eq!(result.output("recovered"), Some(&boolean(true)));
    assert!(result.visited_nodes.contains("Recover"));
    assert!(!result.visited_nodes.contains("Done"));
}

#[test]
fn non_error_event_sub_process_is_rejected_at_load() {
    let e = sutra_bpmn::BpmnModelLoader::new()
        .load(esp_bpmn("<bpmn:messageEventDefinition/>").as_bytes())
        .unwrap_err();
    assert_eq!(e.code, sutra_bpmn::codes::PARSE_SUBPROCESS_UNSUPPORTED);
}

// ---- AdHocSubProcessTest --------------------------------------------------------------

const ADHOC_BPMN: &str = r#"<?xml version="1.0"?>
    <bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL">
      <bpmn:process id="adhoc">
        <bpmn:startEvent id="S"/>
        <bpmn:adHocSubProcess id="Ah" ordering="Sequential">
          <bpmn:completionCondition>done</bpmn:completionCondition>
          <bpmn:serviceTask id="A" implementation="${a}"/>
          <bpmn:serviceTask id="B" implementation="${b}"/>
          <bpmn:serviceTask id="C" implementation="${c}"/>
        </bpmn:adHocSubProcess>
        <bpmn:endEvent id="E"/>
        <bpmn:sequenceFlow id="f1" sourceRef="S" targetRef="Ah"/>
        <bpmn:sequenceFlow id="f2" sourceRef="Ah" targetRef="E"/>
      </bpmn:process>
    </bpmn:definitions>"#;

async fn run_adhoc(
    effects: Rc<RefCell<Vec<&'static str>>>,
    b_signals_done: bool,
) -> sutra_executor::ExecResult {
    let process = proc(ADHOC_BPMN, "adhoc");
    let (ea, eb, ec) = (
        Rc::clone(&effects),
        Rc::clone(&effects),
        Rc::clone(&effects),
    );
    let registry = TaskRegistry::new()
        .register("a", move |_, _| {
            ea.borrow_mut().push("a");
            ok_map(&[])
        })
        .register("b", move |_, _| {
            eb.borrow_mut().push("b");
            ok_map(&[("done", boolean(b_signals_done))])
        })
        .register("c", move |_, _| {
            ec.borrow_mut().push("c");
            ok_map(&[])
        });
    TokenExecutor::builder(registry)
        .with_condition_evaluator(feel_condition_evaluator())
        .build()
        .execute_sync(&process, vars(&[]))
        .await
        .unwrap()
}

#[tokio::test]
async fn stops_early_when_completion_condition_holds() {
    let effects = Rc::new(RefCell::new(Vec::new()));
    let result = run_adhoc(Rc::clone(&effects), true).await; // B sets done=true → C skipped

    assert_eq!(effects.borrow().as_slice(), &["a", "b"]);
    assert!(result.visited_nodes.contains("E"));
}

#[tokio::test]
async fn runs_every_activity_when_condition_stays_false() {
    let effects = Rc::new(RefCell::new(Vec::new()));
    let result = run_adhoc(Rc::clone(&effects), false).await;

    assert_eq!(effects.borrow().as_slice(), &["a", "b", "c"]);
    assert!(result.visited_nodes.contains("E"));
}

// ---- ThrowEventTest ----------------------------------------------------------------------

#[tokio::test]
async fn message_throw_emits_send_then_continues() {
    let bpmn = r#"<?xml version="1.0"?>
        <bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL"
                          xmlns:q="urn:sutra:q:1.0">
          <bpmn:process id="p1">
            <bpmn:startEvent id="S"/>
            <bpmn:intermediateThrowEvent id="Notify">
              <bpmn:extensionElements>
                <q:send destination="https://ops.example/notify" contentType="text/plain"/>
              </bpmn:extensionElements>
              <bpmn:messageEventDefinition/>
            </bpmn:intermediateThrowEvent>
            <bpmn:endEvent id="E"/>
            <bpmn:sequenceFlow id="f1" sourceRef="S" targetRef="Notify"/>
            <bpmn:sequenceFlow id="f2" sourceRef="Notify" targetRef="E"/>
          </bpmn:process>
        </bpmn:definitions>"#;
    let process = proc(bpmn, "p1");
    match process.node("Notify").unwrap() {
        Node::IntermediateThrowEvent { kind, .. } => assert_eq!(*kind, ThrowKind::Message),
        other => panic!("expected IntermediateThrowEvent, got {other:?}"),
    }

    let sink = Rc::new(CollectingSink::new());
    let executor = TokenExecutor::builder(TaskRegistry::new())
        .with_emission_sink(Rc::clone(&sink) as Rc<dyn EmissionSink>)
        .build();
    let result = executor
        .execute_sync(&process, vars(&[("payload.body", string("flagged"))]))
        .await
        .unwrap();

    assert!(result.visited_nodes.contains("Notify"));
    assert!(result.visited_nodes.contains("E"));
    let emissions = sink.emissions();
    assert_eq!(emissions.len(), 1);
    assert_eq!(emissions[0].destination, "https://ops.example/notify");
    assert_eq!(emissions[0].body_utf8(), "flagged");
}

#[test]
fn message_throw_without_send_fails_closed_at_load() {
    let bpmn = r#"<?xml version="1.0"?>
        <bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL">
          <bpmn:process id="p1">
            <bpmn:startEvent id="S"/>
            <bpmn:intermediateThrowEvent id="Notify"><bpmn:messageEventDefinition/></bpmn:intermediateThrowEvent>
            <bpmn:endEvent id="E"/>
            <bpmn:sequenceFlow id="f1" sourceRef="S" targetRef="Notify"/>
            <bpmn:sequenceFlow id="f2" sourceRef="Notify" targetRef="E"/>
          </bpmn:process>
        </bpmn:definitions>"#;
    let e = sutra_bpmn::BpmnModelLoader::new()
        .load(bpmn.as_bytes())
        .unwrap_err();
    assert_eq!(e.code, sutra_bpmn::codes::PARSE_THROW_SEND_REQUIRED);
}

#[tokio::test]
async fn signal_throw_without_send_is_pure_continue() {
    let bpmn = r#"<?xml version="1.0"?>
        <bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL">
          <bpmn:signal id="sig1" name="PaymentFlagged"/>
          <bpmn:process id="p1">
            <bpmn:startEvent id="S"/>
            <bpmn:intermediateThrowEvent id="Raise">
              <bpmn:signalEventDefinition signalRef="sig1"/>
            </bpmn:intermediateThrowEvent>
            <bpmn:endEvent id="E"/>
            <bpmn:sequenceFlow id="f1" sourceRef="S" targetRef="Raise"/>
            <bpmn:sequenceFlow id="f2" sourceRef="Raise" targetRef="E"/>
          </bpmn:process>
        </bpmn:definitions>"#;
    let process = proc(bpmn, "p1");
    match process.node("Raise").unwrap() {
        Node::IntermediateThrowEvent {
            kind, reference, ..
        } => {
            assert_eq!(*kind, ThrowKind::Signal);
            assert_eq!(reference.as_deref(), Some("PaymentFlagged"));
        }
        other => panic!("expected IntermediateThrowEvent, got {other:?}"),
    }

    let sink = Rc::new(CollectingSink::new());
    let executor = TokenExecutor::builder(TaskRegistry::new())
        .with_emission_sink(Rc::clone(&sink) as Rc<dyn EmissionSink>)
        .build();
    let result = executor.execute_sync(&process, vars(&[])).await.unwrap();

    assert!(result.visited_nodes.contains("Raise"));
    assert!(result.visited_nodes.contains("E"));
    assert!(sink.is_empty());
}

#[tokio::test]
async fn escalation_throw_routes_to_boundary_handler_and_main_flow_continues() {
    let bpmn = r#"<?xml version="1.0"?>
        <bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL">
          <bpmn:escalation id="esc1" escalationCode="LATE"/>
          <bpmn:process id="p1">
            <bpmn:startEvent id="S"/>
            <bpmn:serviceTask id="Guarded" implementation="${guard}"/>
            <bpmn:boundaryEvent id="B" attachedToRef="Guarded">
              <bpmn:escalationEventDefinition escalationRef="esc1"/>
            </bpmn:boundaryEvent>
            <bpmn:intermediateThrowEvent id="Esc">
              <bpmn:escalationEventDefinition escalationRef="esc1"/>
            </bpmn:intermediateThrowEvent>
            <bpmn:serviceTask id="Handler" implementation="${handler}"/>
            <bpmn:endEvent id="HandlerEnd"/>
            <bpmn:endEvent id="MainEnd"/>
            <bpmn:sequenceFlow id="f1" sourceRef="S" targetRef="Guarded"/>
            <bpmn:sequenceFlow id="f2" sourceRef="Guarded" targetRef="Esc"/>
            <bpmn:sequenceFlow id="f3" sourceRef="Esc" targetRef="MainEnd"/>
            <bpmn:sequenceFlow id="fB" sourceRef="B" targetRef="Handler"/>
            <bpmn:sequenceFlow id="fH" sourceRef="Handler" targetRef="HandlerEnd"/>
          </bpmn:process>
        </bpmn:definitions>"#;
    let process = proc(bpmn, "p1");
    match process.node("B").unwrap() {
        Node::BoundaryEvent {
            kind,
            escalation_code,
            interrupting,
            ..
        } => {
            assert_eq!(*kind, BoundaryKind::Escalation);
            assert_eq!(escalation_code.as_deref(), Some("LATE"));
            assert!(
                !interrupting,
                "escalation boundary defaults non-interrupting"
            );
        }
        other => panic!("expected BoundaryEvent, got {other:?}"),
    }

    let handler_runs = Rc::new(RefCell::new(0));
    let hr = Rc::clone(&handler_runs);
    let registry = TaskRegistry::new()
        .register("guard", |_, _| ok_map(&[]))
        .register("handler", move |_, _| {
            *hr.borrow_mut() += 1;
            ok_map(&[("handled", boolean(true))])
        });
    let result = TokenExecutor::builder(registry)
        .build()
        .execute_sync(&process, vars(&[]))
        .await
        .unwrap();

    assert_eq!(*handler_runs.borrow(), 1);
    for node in ["Handler", "HandlerEnd", "MainEnd"] {
        assert!(result.visited_nodes.contains(node), "visited {node}");
    }
}

#[tokio::test]
async fn interrupting_escalation_cancels_the_raising_flow() {
    let bpmn = r#"<?xml version="1.0"?>
        <bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL">
          <bpmn:escalation id="esc1" escalationCode="FATAL"/>
          <bpmn:process id="p1">
            <bpmn:startEvent id="S"/>
            <bpmn:serviceTask id="Guarded" implementation="${guard}"/>
            <bpmn:boundaryEvent id="B" attachedToRef="Guarded" cancelActivity="true">
              <bpmn:escalationEventDefinition escalationRef="esc1"/>
            </bpmn:boundaryEvent>
            <bpmn:intermediateThrowEvent id="Esc">
              <bpmn:escalationEventDefinition escalationRef="esc1"/>
            </bpmn:intermediateThrowEvent>
            <bpmn:serviceTask id="AfterEsc" implementation="${after}"/>
            <bpmn:endEvent id="MainEnd"/>
            <bpmn:endEvent id="HandlerEnd"/>
            <bpmn:sequenceFlow id="f1" sourceRef="S" targetRef="Guarded"/>
            <bpmn:sequenceFlow id="f2" sourceRef="Guarded" targetRef="Esc"/>
            <bpmn:sequenceFlow id="f3" sourceRef="Esc" targetRef="AfterEsc"/>
            <bpmn:sequenceFlow id="f4" sourceRef="AfterEsc" targetRef="MainEnd"/>
            <bpmn:sequenceFlow id="fB" sourceRef="B" targetRef="HandlerEnd"/>
          </bpmn:process>
        </bpmn:definitions>"#;
    let process = proc(bpmn, "p1");
    match process.node("B").unwrap() {
        Node::BoundaryEvent { interrupting, .. } => assert!(interrupting),
        other => panic!("expected BoundaryEvent, got {other:?}"),
    }

    let after_runs = Rc::new(RefCell::new(0));
    let ar = Rc::clone(&after_runs);
    let registry = TaskRegistry::new()
        .register("guard", |_, _| ok_map(&[]))
        .register("after", move |_, _| {
            *ar.borrow_mut() += 1;
            ok_map(&[])
        });
    let result = TokenExecutor::builder(registry)
        .build()
        .execute_sync(&process, vars(&[]))
        .await
        .unwrap();

    assert_eq!(
        *after_runs.borrow(),
        0,
        "interrupting escalation cancels the raising continuation"
    );
    assert!(result.visited_nodes.contains("HandlerEnd"));
    assert!(!result.visited_nodes.contains("AfterEsc"));
    assert!(!result.visited_nodes.contains("MainEnd"));
}

#[tokio::test]
async fn link_throw_jumps_to_matching_link_catch() {
    let bpmn = r#"<?xml version="1.0"?>
        <bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL">
          <bpmn:process id="p1">
            <bpmn:startEvent id="S"/>
            <bpmn:intermediateThrowEvent id="Goto">
              <bpmn:linkEventDefinition name="Resume"/>
            </bpmn:intermediateThrowEvent>
            <bpmn:intermediateCatchEvent id="Here">
              <bpmn:linkEventDefinition name="Resume"/>
            </bpmn:intermediateCatchEvent>
            <bpmn:serviceTask id="After" implementation="${after}"/>
            <bpmn:endEvent id="E"/>
            <bpmn:sequenceFlow id="f1" sourceRef="S" targetRef="Goto"/>
            <bpmn:sequenceFlow id="fC" sourceRef="Here" targetRef="After"/>
            <bpmn:sequenceFlow id="fA" sourceRef="After" targetRef="E"/>
          </bpmn:process>
        </bpmn:definitions>"#;
    let process = proc(bpmn, "p1");
    assert!(matches!(
        process.node("Here").unwrap(),
        Node::LinkCatchEvent { .. }
    ));
    match process.node("Goto").unwrap() {
        Node::IntermediateThrowEvent { kind, .. } => assert_eq!(*kind, ThrowKind::Link),
        other => panic!("expected IntermediateThrowEvent, got {other:?}"),
    }

    let after_runs = Rc::new(RefCell::new(0));
    let ar = Rc::clone(&after_runs);
    let registry = TaskRegistry::new().register("after", move |_, _| {
        *ar.borrow_mut() += 1;
        ok_map(&[("resumed", boolean(true))])
    });
    let result = TokenExecutor::builder(registry)
        .build()
        .execute_sync(&process, vars(&[]))
        .await
        .unwrap();

    assert_eq!(*after_runs.borrow(), 1);
    for node in ["Goto", "Here", "After", "E"] {
        assert!(result.visited_nodes.contains(node), "visited {node}");
    }
}

#[test]
fn link_throw_with_no_catch_fails_closed_at_load() {
    let bpmn = r#"<?xml version="1.0"?>
        <bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL">
          <bpmn:process id="p1">
            <bpmn:startEvent id="S"/>
            <bpmn:intermediateThrowEvent id="Goto">
              <bpmn:linkEventDefinition name="Nowhere"/>
            </bpmn:intermediateThrowEvent>
            <bpmn:sequenceFlow id="f1" sourceRef="S" targetRef="Goto"/>
          </bpmn:process>
        </bpmn:definitions>"#;
    let e = sutra_bpmn::BpmnModelLoader::new()
        .load(bpmn.as_bytes())
        .unwrap_err();
    assert_eq!(e.code, sutra_bpmn::codes::PARSE_LINK_CATCH_NOT_FOUND);
}

#[test]
fn duplicate_link_catch_fails_closed_at_load() {
    let bpmn = r#"<?xml version="1.0"?>
        <bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL">
          <bpmn:process id="p1">
            <bpmn:startEvent id="S"/>
            <bpmn:intermediateCatchEvent id="C1"><bpmn:linkEventDefinition name="Dup"/></bpmn:intermediateCatchEvent>
            <bpmn:intermediateCatchEvent id="C2"><bpmn:linkEventDefinition name="Dup"/></bpmn:intermediateCatchEvent>
            <bpmn:endEvent id="E"/>
            <bpmn:sequenceFlow id="f1" sourceRef="S" targetRef="E"/>
          </bpmn:process>
        </bpmn:definitions>"#;
    let e = sutra_bpmn::BpmnModelLoader::new()
        .load(bpmn.as_bytes())
        .unwrap_err();
    assert_eq!(e.code, sutra_bpmn::codes::PARSE_LINK_CATCH_DUPLICATE);
}

// ---- nested scopes ---------------------------------------------------------------------------

/// A process `p1`: `S -> <path> -> E`, with `body` holding the elements of `path`.
fn main_path(body: &str, path: &[&str]) -> String {
    let mut ids = vec!["S"];
    ids.extend_from_slice(path);
    ids.push("E");
    process_xml(
        "p1",
        &format!("{}{body}{}{}", start("S"), end("E"), seq(&ids)),
    )
}

/// The body of a scope: `InS -> <path> -> InE`.
fn inner(body: &str, path: &[&str]) -> String {
    let mut ids = vec!["InS"];
    ids.extend_from_slice(path);
    ids.push("InE");
    format!("{}{body}{}{}", start("InS"), end("InE"), seq(&ids))
}

fn ad_hoc(id: &str, body: &str) -> String {
    element("adHocSubProcess", id, body)
}

fn call(id: &str, called: &str) -> String {
    format!(r#"<bpmn:callActivity id="{id}" calledElement="{called}"/>"#)
}

/// A boundary on `on` leading to the end event `Caught`.
fn caught(on: &str, definition: &str) -> String {
    format!(
        "{}{}{}",
        boundary("B", on, definition),
        end("Caught"),
        flow("B", "Caught")
    )
}

async fn assert_runs(bpmn: &str, expected: &[&str], case: &str) {
    let harness = harness(bpmn);
    if let Err(e) = harness.run().await {
        panic!("{case}: {e}");
    }
    assert_eq!(harness.ran(), expected, "{case}");
}

#[tokio::test]
async fn a_sub_process_inside_an_ad_hoc_sub_process_runs() {
    let body = format!(
        "{}{}{}",
        task("a"),
        element("subProcess", "Sub", &inner(&task("b"), &["b"])),
        task("c")
    );
    let bpmn = definitions(&main_path(&ad_hoc("Ah", &body), &["Ah"]));
    assert_runs(&bpmn, &["a", "b", "c"], "sub-process").await;
}

#[tokio::test]
async fn every_activity_inside_an_ad_hoc_sub_process_runs() {
    let looped = |marker: &str| {
        format!(r#"<bpmn:serviceTask id="b" implementation="${{b}}">{marker}</bpmn:serviceTask>"#)
    };
    let cases: [(&str, String, &[&str]); 4] = [
        (
            "transaction",
            element("transaction", "Tx", &inner(&task("b"), &["b"])),
            &["a", "b", "c"],
        ),
        (
            "nested ad-hoc",
            ad_hoc("Nested", &task("b")),
            &["a", "b", "c"],
        ),
        (
            "multi-instance",
            looped(
                "<bpmn:multiInstanceLoopCharacteristics><bpmn:loopCardinality>2</bpmn:loopCardinality></bpmn:multiInstanceLoopCharacteristics>",
            ),
            &["a", "b", "b", "c"],
        ),
        (
            "standard loop",
            looped(
                r#"<bpmn:standardLoopCharacteristics loopMaximum="2"><bpmn:loopCondition>true</bpmn:loopCondition></bpmn:standardLoopCharacteristics>"#,
            ),
            &["a", "b", "b", "c"],
        ),
    ];
    let mut failed = Vec::new();
    for (case, activity, expected) in cases {
        let body = format!("{}{activity}{}", task("a"), task("c"));
        let harness = harness(&definitions(&main_path(&ad_hoc("Ah", &body), &["Ah"])));
        let outcome = harness.run().await;
        if outcome.is_err() || harness.ran() != expected {
            failed.push(format!(
                "{case}: ran {:?} {:?}",
                harness.ran(),
                outcome.err()
            ));
        }
    }
    assert!(failed.is_empty(), "{failed:#?}");
}

#[tokio::test]
async fn an_ad_hoc_sub_process_follows_its_flows() {
    let gateway = format!(
        r#"<bpmn:exclusiveGateway id="G" default="f_G_c"/>{}{}{}{}"#,
        task("b"),
        task("c"),
        never_flow("G", "b"),
        flow("G", "c")
    );
    let ordered = format!("{}{}{}", task("b"), task("a"), flow("a", "b"));
    let circle = format!(
        r#"{}<bpmn:exclusiveGateway id="G" default="f_G_End"/>{}{}{}{}"#,
        task("a"),
        end("End"),
        flow("a", "G"),
        never_flow("G", "a"),
        flow("G", "End")
    );
    let cases: [(&str, String, &[&str]); 3] = [
        ("gateway", gateway, &["c"]),
        ("flow against document order", ordered, &["a", "b"]),
        ("closed circle", circle, &["a"]),
    ];
    let mut failed = Vec::new();
    for (case, body, expected) in cases {
        let harness = harness(&definitions(&main_path(&ad_hoc("Ah", &body), &["Ah"])));
        let outcome = harness.run().await;
        if outcome.is_err() || harness.ran() != expected {
            failed.push(format!(
                "{case}: ran {:?} {:?}",
                harness.ran(),
                outcome.err()
            ));
        }
    }
    assert!(failed.is_empty(), "{failed:#?}");
}

#[tokio::test]
async fn an_ad_hoc_sub_process_starts_only_what_has_no_way_in() {
    let link = |name: &str| format!(r#"<bpmn:linkEventDefinition name="{name}"/>"#);
    let catch = |id: &str, name: &str| element("intermediateCatchEvent", id, &link(name));
    let body = format!(
        r#"{}{}{}{}{}{}{}{}{}<bpmn:serviceTask id="undo" implementation="${{undo}}" isForCompensation="true"/>"#,
        task("a"),
        throw("Throw", &link("go")),
        flow("a", "Throw"),
        catch("Catch", "go"),
        task("b"),
        flow("Catch", "b"),
        catch("Unthrown", "never"),
        task("c"),
        flow("Unthrown", "c"),
    );
    let bpmn = definitions(&main_path(&ad_hoc("Ah", &body), &["Ah"]));
    assert_runs(&bpmn, &["a", "b"], "links and compensation activities").await;
}

#[tokio::test]
async fn a_coverage_task_is_completed_once() {
    let body = format!(
        r#"<bpmn:extensionElements><q:coverage path="p" flows="f_S_Report"/></bpmn:extensionElements>
        {}<bpmn:serviceTask id="Report" implementation="coverage:report:p1"/>{}{}{}{}{}{}"#,
        start("S"),
        boundary("BC", "Report", COMPENSATE),
        task("undo"),
        flow("BC", "undo"),
        throw("Throw", COMPENSATE),
        end("E"),
        seq(&["S", "Report", "Throw", "E"])
    );
    let bpmn = definitions(&process_xml("p1", &body));
    // The coverage operation resolves its target by process id.
    assert_runs(&bpmn, &["undo"], "coverage").await;
}

#[tokio::test]
async fn an_error_boundary_on_an_ad_hoc_sub_process_catches() {
    let direct = task("raise");
    let end_event = format!(
        "{}{}{}",
        task("a"),
        element("endEvent", "Failed", &error_def("boom")),
        flow("a", "Failed")
    );
    for (case, body) in [("direct activity", direct), ("error end event", end_event)] {
        let bpmn = definitions(&main_path(
            &format!(
                "{}{}",
                ad_hoc("Ah", &body),
                caught("Ah", &error_def("boom"))
            ),
            &["Ah"],
        ));
        let harness = harness(&bpmn);
        let outcome = harness.run().await;
        assert!(
            matches!(&outcome, Ok(StatefulExecResult::Completed { visited_nodes, .. }) if visited_nodes.contains("Caught")),
            "{case}: {outcome:?}"
        );
    }
}

#[tokio::test]
async fn an_error_boundary_on_a_call_activity_catches() {
    let callees = [
        (
            "error end event",
            format!(
                "{}{}{}",
                start("InS"),
                element("endEvent", "Failed", &error_def("boom")),
                flow("InS", "Failed")
            ),
        ),
        ("error of a task", inner(&task("raise"), &["raise"])),
    ];
    for (case, callee) in callees {
        let callee = process_xml("callee", &callee);
        let bpmn = definitions(&format!(
            "{}{callee}",
            main_path(
                &format!(
                    "{}{}",
                    call("Call", "callee"),
                    caught("Call", &error_def("boom"))
                ),
                &["Call"]
            )
        ));
        let outcome = harness(&bpmn).run().await;
        assert!(
            matches!(&outcome, Ok(StatefulExecResult::Completed { visited_nodes, .. }) if visited_nodes.contains("Caught")),
            "{case}: {outcome:?}"
        );
        let uncaught = definitions(&format!(
            "{}{callee}",
            main_path(&call("Call", "callee"), &["Call"])
        ));
        harness(&uncaught)
            .fails_with("SUTRA.RUNTIME.ERROR.UNCAUGHT")
            .await;
    }
}

#[tokio::test]
async fn a_boundary_inside_an_ad_hoc_sub_process_catches() {
    for (first, expected) in [("raise", vec!["raise", "h"]), ("x", vec!["x"])] {
        let body = format!(
            "{}{}{}{}",
            task(first),
            boundary("B", first, &error_def("boom")),
            task("h"),
            flow("B", "h")
        );
        let bpmn = definitions(&main_path(&ad_hoc("Ah", &body), &["Ah"]));
        let harness = harness(&bpmn);
        let outcome = harness.run().await;
        assert!(outcome.is_ok(), "{first}: {outcome:?}");
        assert_eq!(harness.ran(), expected, "{first}");
    }
}

/// An error event sub-process catching `BOOM` that ends with the error `OTHER`.
fn rethrowing_handler() -> String {
    format!(
        r#"<bpmn:subProcess id="Handler" triggeredByEvent="true">
             <bpmn:startEvent id="HS"><bpmn:errorEventDefinition errorRef="boom"/></bpmn:startEvent>
             <bpmn:endEvent id="HE"><bpmn:errorEventDefinition errorRef="other"/></bpmn:endEvent>
             {}
           </bpmn:subProcess>"#,
        flow("HS", "HE")
    )
}

#[tokio::test]
async fn an_error_raised_by_an_error_handler_leaves_its_scope() {
    let scope = format!(
        "{}{}",
        inner(&task("raise"), &["raise"]),
        rethrowing_handler()
    );
    let catcher = |on: &str| caught(on, &error_def("other"));
    let cases = [
        (
            "sub-process",
            main_path(
                &format!("{}{}", element("subProcess", "Sub", &scope), catcher("Sub")),
                &["Sub"],
            ),
        ),
        (
            "transaction",
            main_path(
                &format!("{}{}", element("transaction", "Tx", &scope), catcher("Tx")),
                &["Tx"],
            ),
        ),
        (
            "called process",
            format!(
                "{}{}",
                main_path(
                    &format!("{}{}", call("Call", "callee"), catcher("Call")),
                    &["Call"]
                ),
                process_xml("callee", &scope)
            ),
        ),
    ];
    let mut failed = Vec::new();
    for (case, processes) in cases {
        let outcome = harness(&definitions(&processes)).run().await;
        if !matches!(&outcome, Ok(StatefulExecResult::Completed { visited_nodes, .. }) if visited_nodes.contains("Caught"))
        {
            failed.push(format!("{case}: {outcome:?}"));
        }
    }
    assert!(failed.is_empty(), "{failed:#?}");
}

#[tokio::test]
async fn an_error_of_a_cancel_handler_reaches_the_boundary_on_the_transaction() {
    let transaction = format!(
        "{}{}{}{}{}{}{}{}",
        start("TxS"),
        write_task("Write", "1", ""),
        task("a"),
        boundary("BC", "a", COMPENSATE),
        task("raise"),
        flow("BC", "raise"),
        element("endEvent", "Cancel", CANCEL),
        seq(&["TxS", "Write", "a", "Cancel"])
    );
    let body = format!(
        "{}{}{}{}{}",
        element("transaction", "Tx", &transaction),
        boundary("BX", "Tx", CANCEL),
        end("Cancelled"),
        flow("BX", "Cancelled"),
        caught("Tx", &error_def("boom"))
    );
    let harness = harness(&definitions(&main_path(&body, &["Tx"])));
    let (_, visited) = harness.complete().await;
    assert!(visited.contains("Caught"), "{visited:?}");
    assert_eq!(harness.store.get("k").await.unwrap(), None);
}

/// `InS -> Escalate -> after -> InE`, with the escalation `ESC`.
fn escalating_scope() -> String {
    inner(
        &format!(
            "{}{}",
            throw("Escalate", &escalation_def("esc")),
            task("after")
        ),
        &["Escalate", "after"],
    )
}

/// A boundary `B` for the escalation `ESC` on `on`, leading to the task `h`.
fn escalation_boundary(on: &str, interrupting: bool) -> String {
    format!(
        r#"<bpmn:boundaryEvent id="B" attachedToRef="{on}" cancelActivity="{interrupting}">{}</bpmn:boundaryEvent>{}{}{}{}"#,
        escalation_def("esc"),
        task("h"),
        end("Handled"),
        flow("B", "h"),
        flow("h", "Handled")
    )
}

#[tokio::test]
async fn an_escalation_reaches_the_boundary_on_its_scope() {
    let looped = format!(
        "<bpmn:multiInstanceLoopCharacteristics><bpmn:loopCardinality>3</bpmn:loopCardinality></bpmn:multiInstanceLoopCharacteristics>{}",
        escalating_scope()
    );
    let ad_hoc_body = format!(
        "{}{}{}",
        throw("Escalate", &escalation_def("esc")),
        task("after"),
        flow("Escalate", "after")
    );
    let two_up = inner(
        &element(
            "subProcess",
            "Deep",
            &escalating_scope()
                .replace("InS", "DeepS")
                .replace("InE", "DeepE"),
        ),
        &["Deep"],
    );
    let cases = [
        (
            "sub-process",
            element("subProcess", "Step", &escalating_scope()),
            "",
            1,
        ),
        ("call activity", call("Step", "callee"), "callee", 1),
        ("ad-hoc", ad_hoc("Step", &ad_hoc_body), "", 1),
        ("looped", element("subProcess", "Step", &looped), "", 3),
        (
            "two levels up",
            element("subProcess", "Step", &two_up),
            "",
            1,
        ),
    ];
    let mut failed = Vec::new();
    for (case, step, callee, laps) in cases {
        let mut processes = main_path(
            &format!(
                "{step}{}{}",
                task("next"),
                escalation_boundary("Step", false)
            ),
            &["Step", "next"],
        );
        if !callee.is_empty() {
            processes.push_str(&process_xml(callee, &escalating_scope()));
        }
        let harness = harness(&definitions(&processes));
        let outcome = harness.run().await;
        let ran = harness.ran();
        let count = |name: &str| ran.iter().filter(|n| *n == name).count();
        // The boundary's path starts when the scope has ended.
        let scope_first = ran.iter().take(laps).all(|n| n == "after");
        if outcome.is_err()
            || !scope_first
            || (count("after"), count("h"), count("next")) != (laps, laps, 1)
        {
            failed.push(format!("{case}: ran {ran:?} {:?}", outcome.err()));
        }
    }
    assert!(failed.is_empty(), "{failed:#?}");
}

#[tokio::test]
async fn an_interrupting_escalation_stops_the_scope() {
    let sub = element("subProcess", "Step", &escalating_scope());
    let bpmn = definitions(&main_path(
        &format!("{sub}{}{}", task("next"), escalation_boundary("Step", true)),
        &["Step", "next"],
    ));
    assert_runs(&bpmn, &["h"], "sub-process").await;

    let transaction = inner(
        &format!(
            "{}{}{}",
            write_task("Write", "1", ""),
            throw("Escalate", &escalation_def("esc")),
            task("after")
        ),
        &["Write", "Escalate", "after"],
    );
    let bpmn = definitions(&main_path(
        &format!(
            "{}{}{}",
            element("transaction", "Step", &transaction),
            task("next"),
            escalation_boundary("Step", true)
        ),
        &["Step", "next"],
    ));
    let harness = harness(&bpmn);
    let outcome = harness.run().await;
    assert!(outcome.is_ok(), "{outcome:?}");
    assert_eq!(harness.ran(), ["h"]);
    assert_eq!(harness.store.get("k").await.unwrap(), None);
}

#[tokio::test]
async fn an_escalation_beside_a_sub_process_is_not_its_own() {
    let sub = element("subProcess", "Sub", &inner(&task("a"), &["a"]));
    let beside = throw("Escalate", &escalation_def("esc"));
    for path in [["Escalate", "Sub"], ["Sub", "Escalate"]] {
        let bpmn = definitions(&main_path(
            &format!("{sub}{beside}{}", escalation_boundary("Sub", false)),
            &path,
        ));
        assert_runs(&bpmn, &["a"], &format!("{path:?}")).await;
    }
}

/// `S -> <path> -> Throw -> E` with the compensation boundary `BC` on the task `a`; `handler`
/// holds the elements and flows behind the boundary.
fn compensating(path: &[&str], body: &str, handler: &str) -> String {
    let mut full = path.to_vec();
    full.push("Throw");
    main_path(
        &format!(
            "{}{body}{}{handler}{}",
            task("a"),
            boundary("BC", "a", COMPENSATE),
            throw("Throw", COMPENSATE)
        ),
        &full,
    )
}

#[tokio::test]
async fn a_compensation_handler_sends_its_messages() {
    let send = r#"<bpmn:extensionElements><q:send channel="out"/></bpmn:extensionElements>"#;
    let handler = format!(
        r#"<bpmn:serviceTask id="h1" implementation="${{h1}}">{send}</bpmn:serviceTask>
        <bpmn:sendTask id="h2">{send}</bpmn:sendTask>
        <bpmn:intermediateThrowEvent id="h3">{send}<bpmn:messageEventDefinition/></bpmn:intermediateThrowEvent>
        {}{}"#,
        end("HE"),
        seq(&["BC", "h1", "h2", "h3", "HE"])
    );
    let harness = harness(&definitions(&compensating(&["a"], "", &handler)));
    harness.complete().await;
    let sent: Vec<String> = harness
        .sink
        .emissions()
        .iter()
        .map(|e| e.node_id.clone())
        .collect();
    assert_eq!(sent, ["h1", "h2", "h3"]);
}

#[tokio::test]
async fn a_compensation_handler_runs_every_activity_on_its_path() {
    let handler = format!(
        r#"<bpmn:dataObject id="doSeen" name="seen"/>
        <bpmn:serviceTask id="d">
          <bpmn:dataInputAssociation>
            <bpmn:assignment><bpmn:from>1</bpmn:from><bpmn:to>seen</bpmn:to></bpmn:assignment>
          </bpmn:dataInputAssociation>
        </bpmn:serviceTask>
        {}{}{}{}"#,
        element("subProcess", "Sub", &inner(&task("b"), &["b"])),
        call("Call", "callee"),
        end("HE"),
        seq(&["BC", "d", "Sub", "Call", "HE"])
    );
    let processes = format!(
        "{}{}",
        compensating(&["a"], "", &handler),
        process_xml("callee", &inner(&task("c"), &["c"]))
    );
    let harness = harness(&definitions(&processes));
    let (outputs, _) = harness.complete().await;
    assert_eq!(harness.ran(), ["a", "b", "c"]);
    assert_eq!(outputs.get("seen"), Some(&num(1)));
}

#[tokio::test]
async fn a_gateway_in_a_compensation_handler_chooses_its_path() {
    let exclusive = format!(
        r#"<bpmn:exclusiveGateway id="G" default="f_G_y"/>{}{}{}{}{}"#,
        task("x"),
        task("y"),
        flow("BC", "G"),
        never_flow("G", "x"),
        flow("G", "y")
    );
    let harness_exclusive = harness(&definitions(&compensating(&["a"], "", &exclusive)));
    harness_exclusive.complete().await;
    assert_eq!(harness_exclusive.ran(), ["a", "y"]);

    let parallel = format!(
        r#"<bpmn:parallelGateway id="Fork"/>{}{}<bpmn:parallelGateway id="Join"/>{}{}{}{}{}{}"#,
        task("x"),
        task("y"),
        task("z"),
        flow("BC", "Fork"),
        seq(&["Fork", "x", "Join"]),
        seq(&["Fork", "y", "Join"]),
        flow("Join", "z"),
        ""
    );
    let harness = harness(&definitions(&compensating(&["a"], "", &parallel)));
    harness.complete().await;
    assert_eq!(harness.ran(), ["a", "x", "y", "z"]);
}

#[tokio::test]
async fn compensation_drawn_with_an_association_runs() {
    let undo = r#"<bpmn:serviceTask id="undo" implementation="${undo}" isForCompensation="true"/>"#;
    let association = |from: &str, to: &str| {
        format!(r#"<bpmn:association id="as_{from}" sourceRef="{from}" targetRef="{to}"/>"#)
    };
    let mut failed = Vec::new();
    for (case, handler) in [
        (
            "from the boundary",
            format!("{undo}{}", association("BC", "undo")),
        ),
        (
            "to the boundary",
            format!("{undo}{}", association("undo", "BC")),
        ),
        (
            "with a sequence flow too",
            format!("{undo}{}{}", association("BC", "undo"), flow("BC", "undo")),
        ),
    ] {
        let top = harness(&definitions(&compensating(&["a"], "", &handler)));
        let outcome = top.run().await;
        if outcome.is_err() || top.ran() != ["a", "undo"] {
            failed.push(format!("{case}: ran {:?} {:?}", top.ran(), outcome.err()));
        }
        let transaction = format!(
            "{}{}{}{}{}{}",
            start("TxS"),
            task("a"),
            boundary("BC", "a", COMPENSATE),
            handler,
            element("endEvent", "Cancel", CANCEL),
            seq(&["TxS", "a", "Cancel"])
        );
        let body = format!(
            "{}{}{}{}",
            element("transaction", "Tx", &transaction),
            boundary("BX", "Tx", CANCEL),
            end("Cancelled"),
            flow("BX", "Cancelled")
        );
        let cancelled = harness(&definitions(&main_path(&body, &["Tx"])));
        let outcome = cancelled.run().await;
        if outcome.is_err() || cancelled.ran() != ["a", "undo"] {
            failed.push(format!(
                "{case}, cancelled transaction: ran {:?} {:?}",
                cancelled.ran(),
                outcome.err()
            ));
        }
    }
    assert!(failed.is_empty(), "{failed:#?}");
}

#[tokio::test]
async fn an_ad_hoc_completion_condition_is_tested_after_a_sub_process() {
    let sub = element(
        "subProcess",
        "Sub",
        &inner(&task("done_in_sub"), &["done_in_sub"]),
    );
    let body = format!(
        "<bpmn:completionCondition>done</bpmn:completionCondition>{sub}{}",
        task("next")
    );
    let bpmn = definitions(&main_path(&ad_hoc("Ah", &body), &["Ah"]));
    let harness = harness(&bpmn);
    let outcome = harness.run_with(vars(&[("done", boolean(false))])).await;
    assert!(outcome.is_ok(), "{outcome:?}");
    assert_eq!(harness.ran(), ["done_in_sub"]);
}

#[tokio::test]
async fn a_terminate_end_event_ends_an_ad_hoc_sub_process() {
    let body = format!(
        "{}{}{}{}",
        task("a"),
        element("endEvent", "Stop", "<bpmn:terminateEventDefinition/>"),
        flow("a", "Stop"),
        task("never_started")
    );
    let bpmn = definitions(&main_path(
        &format!("{}{}", ad_hoc("Ah", &body), task("after")),
        &["Ah", "after"],
    ));
    assert_runs(&bpmn, &["a", "after"], "terminate").await;
}

#[tokio::test]
async fn two_start_activities_run_a_shared_successor_twice() {
    let shared = format!(
        "{}{}{}{}{}",
        task("a"),
        task("b"),
        task("c"),
        flow("a", "c"),
        flow("b", "c")
    );
    let joined = |gateway: &str| {
        format!(
            r#"{}{}<bpmn:{gateway} id="Join"/>{}{}{}{}"#,
            task("a"),
            task("b"),
            task("c"),
            flow("a", "Join"),
            flow("b", "Join"),
            flow("Join", "c")
        )
    };
    let cases: [(&str, String, &[&str]); 3] = [
        ("no join", shared, &["a", "c", "b", "c"]),
        ("parallel join", joined("parallelGateway"), &["a", "b", "c"]),
        (
            "inclusive join",
            joined("inclusiveGateway"),
            &["a", "b", "c"],
        ),
    ];
    for (case, body, expected) in cases {
        let bpmn = definitions(&main_path(&ad_hoc("Ah", &body), &["Ah"]));
        assert_runs(&bpmn, expected, case).await;
    }
}

#[tokio::test]
async fn the_innermost_match_catches_an_escalation() {
    for (inner_code, expected) in [("esc", vec!["inner_h"]), ("esc2", vec!["h"])] {
        let deep = element(
            "subProcess",
            "Deep",
            &escalating_scope()
                .replace("InS", "DeepS")
                .replace("InE", "DeepE"),
        );
        let middle = inner(
            &format!(
                "{deep}{}{}{}{}",
                boundary("BI", "Deep", &escalation_def(inner_code)),
                task("inner_h"),
                end("InnerHandled"),
                seq(&["BI", "inner_h", "InnerHandled"])
            ),
            &["Deep"],
        );
        let bpmn = definitions(&main_path(
            &format!(
                "{}{}",
                element("subProcess", "Step", &middle),
                escalation_boundary("Step", false)
            ),
            &["Step"],
        ));
        let harness = harness(&bpmn);
        harness.complete().await;
        let ran: Vec<String> = harness.ran().into_iter().filter(|n| n != "after").collect();
        assert_eq!(ran, expected, "inner boundary for {inner_code}");
    }
}

#[tokio::test]
async fn an_escalation_in_a_compensation_handler_runs_the_scopes_boundary() {
    for interrupting in [false, true] {
        // Two compensated tasks: `b` last, so its handler, which escalates, runs first.
        let body = format!(
            r#"{}{}{}{}{}{}{}{}<bpmn:boundaryEvent id="BS" attachedToRef="beside" cancelActivity="{interrupting}">{}</bpmn:boundaryEvent>{}{}{}{}"#,
            task("a"),
            boundary("BA", "a", COMPENSATE),
            task("undo_a"),
            flow("BA", "undo_a"),
            task("b"),
            boundary("BB", "b", COMPENSATE),
            throw("Escalate", &escalation_def("esc")),
            task("undo_b"),
            escalation_def("esc"),
            task("h"),
            end("Handled"),
            flow("BS", "h"),
            flow("h", "Handled")
        );
        let processes = main_path(
            &format!(
                "{body}{}{}{}{}",
                task("beside"),
                throw("Throw", COMPENSATE),
                flow("BB", "Escalate"),
                flow("Escalate", "undo_b")
            ),
            &["a", "b", "beside", "Throw"],
        );
        let harness = harness(&definitions(&processes));
        harness.complete().await;
        let ran = harness.ran();
        let expected: &[&str] = if interrupting {
            &["a", "b", "beside", "h"]
        } else {
            &["a", "b", "beside", "undo_b", "undo_a"]
        };
        assert_eq!(
            ran[..expected.len()],
            *expected,
            "interrupting {interrupting}"
        );
        assert_eq!(
            ran.iter().filter(|n| *n == "h").count(),
            1,
            "interrupting {interrupting}: {ran:?}"
        );
        assert_eq!(
            ran.contains(&"undo_a".to_string()),
            !interrupting,
            "interrupting {interrupting}: {ran:?}"
        );
    }
}

#[tokio::test]
async fn an_error_in_a_compensation_handler_is_caught_on_its_path() {
    let caught_on_path = format!(
        "{}{}{}{}{}",
        task("raise"),
        boundary("BR", "raise", &error_def("boom")),
        task("recover"),
        flow("BC", "raise"),
        flow("BR", "recover")
    );
    let harness_caught = harness(&definitions(&compensating(&["a"], "", &caught_on_path)));
    harness_caught.complete().await;
    assert_eq!(harness_caught.ran(), ["a", "raise", "recover"]);

    let event = format!(
        r#"<bpmn:subProcess id="Handler" triggeredByEvent="true">
             <bpmn:startEvent id="HS"><bpmn:errorEventDefinition errorRef="boom"/></bpmn:startEvent>
             {}{}{}
           </bpmn:subProcess>"#,
        task("scoped"),
        end("HE"),
        seq(&["HS", "scoped", "HE"])
    );
    let uncaught_on_path = format!("{}{}{event}", task("raise"), flow("BC", "raise"));
    let harness = harness(&definitions(&compensating(&["a"], "", &uncaught_on_path)));
    let outcome = harness.run().await;
    assert!(outcome.is_ok(), "{outcome:?}");
    assert_eq!(harness.ran(), ["a", "raise", "scoped"]);
}

/// A subscriber that keeps the fields of every warning, so that a test can read what was logged.
struct Warnings(std::sync::Arc<std::sync::Mutex<Vec<String>>>);

impl tracing::field::Visit for Warnings {
    fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
        self.0
            .lock()
            .unwrap()
            .push(format!("{}={value:?}", field.name()));
    }
}

impl tracing::Subscriber for Warnings {
    fn enabled(&self, metadata: &tracing::Metadata<'_>) -> bool {
        *metadata.level() <= tracing::Level::WARN
    }
    fn new_span(&self, _: &tracing::span::Attributes<'_>) -> tracing::span::Id {
        tracing::span::Id::from_u64(1)
    }
    fn record(&self, _: &tracing::span::Id, _: &tracing::span::Record<'_>) {}
    fn record_follows_from(&self, _: &tracing::span::Id, _: &tracing::span::Id) {}
    fn event(&self, event: &tracing::Event<'_>) {
        event.record(&mut Warnings(std::sync::Arc::clone(&self.0)));
    }
    fn enter(&self, _: &tracing::span::Id) {}
    fn exit(&self, _: &tracing::span::Id) {}
}

#[tokio::test]
async fn a_compensation_boundary_without_a_handler_is_logged() {
    let lines = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
    let _guard = tracing::subscriber::set_default(Warnings(std::sync::Arc::clone(&lines)));
    let body = format!(
        "{}{}{}{}",
        task("b"),
        boundary("Bare", "b", COMPENSATE),
        task("undo"),
        flow("BC", "undo")
    );
    let harness = harness(&definitions(&compensating(&["a", "b"], &body, "")));
    harness.complete().await;
    assert_eq!(harness.ran(), ["a", "b", "undo"]);
    let lines = lines.lock().unwrap();
    assert!(
        lines.iter().any(|line| line == "boundary=Bare"),
        "{lines:?}"
    );
}

#[tokio::test]
async fn several_escalations_of_a_loop_open_an_inclusive_join_once() {
    let looped = format!(
        "<bpmn:multiInstanceLoopCharacteristics><bpmn:loopCardinality>3</bpmn:loopCardinality></bpmn:multiInstanceLoopCharacteristics>{}",
        escalating_scope()
    );
    let bpmn = definitions(&process_xml(
        "p1",
        &[
            start("S"),
            element("subProcess", "Step", &looped),
            format!(
                r#"<bpmn:boundaryEvent id="B" attachedToRef="Step" cancelActivity="false">{}</bpmn:boundaryEvent>"#,
                escalation_def("esc")
            ),
            task("h"),
            r#"<bpmn:inclusiveGateway id="J"/>"#.to_string(),
            task("c"),
            end("E"),
            seq(&["S", "Step", "J", "c", "E"]),
            seq(&["B", "h", "J"]),
        ]
        .concat(),
    ));
    let harness = harness(&bpmn);
    harness.complete().await;
    let ran = harness.ran();
    let times = |name: &str| ran.iter().filter(|n| *n == name).count();
    assert_eq!((times("h"), times("c")), (3, 1), "{ran:?}");
}

#[tokio::test]
async fn a_cancelled_transaction_is_not_compensated() {
    let cancelling = format!(
        "{}{}{}",
        start("TxS"),
        element("endEvent", "Cancel", CANCEL),
        seq(&["TxS", "Cancel"])
    );
    let bpmn = definitions(&process_xml(
        "p1",
        &[
            start("S"),
            element("transaction", "Tx", &cancelling),
            boundary("BX", "Tx", CANCEL),
            boundary("BC", "Tx", COMPENSATE),
            task("undo"),
            task("h"),
            throw("Throw", COMPENSATE),
            end("E"),
            end("Normal"),
            seq(&["S", "Tx", "Normal"]),
            seq(&["BX", "h", "Throw", "E"]),
            flow("BC", "undo"),
        ]
        .concat(),
    ));
    let harness = harness(&bpmn);
    harness.complete().await;
    assert_eq!(harness.ran(), ["h"]);
}

// ---- scopes that end early -------------------------------------------------------------------

/// A boundary `B` for the escalation `ESC` on `on`, not interrupting, leading to `path`.
fn noticing(on: &str, path: &str) -> String {
    format!(
        r#"<bpmn:boundaryEvent id="B" attachedToRef="{on}" cancelActivity="false">{}</bpmn:boundaryEvent>{}"#,
        escalation_def("esc"),
        flow("B", path)
    )
}

/// The elements of a scope that throws `ESC` and then runs the task `raise`; its start and end
/// are named after `id`.
fn throwing_then_raising(id: &str) -> String {
    let (start_id, end_id) = (format!("{id}S"), format!("{id}E"));
    format!(
        "{}{}{}{}{}",
        start(&start_id),
        throw("Escalate", &escalation_def("esc")),
        task("raise"),
        end(&end_id),
        seq(&[&start_id, "Escalate", "raise", &end_id])
    )
}

/// An event sub-process that catches `BOOM` and runs the task `scoped`.
fn catching_boom() -> String {
    format!(
        r#"<bpmn:subProcess id="Handler" triggeredByEvent="true">
             <bpmn:startEvent id="HS"><bpmn:errorEventDefinition errorRef="boom"/></bpmn:startEvent>
             {}{}{}
           </bpmn:subProcess>"#,
        task("scoped"),
        end("HE"),
        seq(&["HS", "scoped", "HE"])
    )
}

/// `S -> Sub -> E`: `Sub` escalates and then raises `BOOM`, which the event sub-process of the
/// process catches. `path` holds what the escalation boundary `B` leads to, from `first`.
fn escalating_then_caught_by_the_process(first: &str, path: &str) -> String {
    let body = format!(
        "{}{}{path}{}",
        element("subProcess", "Sub", &throwing_then_raising("In")),
        noticing("Sub", first),
        catching_boom()
    );
    definitions(&main_path(&body, &["Sub"]))
}

#[tokio::test]
async fn an_escalation_path_runs_before_the_error_ends_its_scope() {
    let bpmn = escalating_then_caught_by_the_process("h", &task("h"));
    assert_runs(&bpmn, &["raise", "h", "scoped"], "event sub-process").await;
}

#[tokio::test]
async fn an_escalation_path_runs_when_the_error_leaves_the_scope() {
    let outer = format!(
        "{}{}{}{}{}{}",
        start("OutS"),
        element("subProcess", "Sub", &throwing_then_raising("In")),
        noticing("Sub", "h"),
        task("h"),
        end("OutE"),
        seq(&["OutS", "Sub", "OutE"])
    );
    let body = format!(
        "{}{}",
        element("subProcess", "Outer", &outer),
        caught("Outer", &error_def("boom"))
            .replace(r#"id="B""#, r#"id="BO""#)
            .replace(r#""B""#, r#""BO""#)
            .replace("f_B_", "f_BO_")
    );
    let harness = harness(&definitions(&main_path(&body, &["Outer"])));
    let (_, visited) = harness.complete().await;
    assert_eq!(harness.ran(), ["raise", "h"]);
    assert!(visited.contains("Caught"), "{visited:?}");
}

/// An ad-hoc sub-process with the completion condition `done`: `Sub` escalates, then sets
/// `done`; `path` is what its boundary leads to, from `h`. The activity `never` comes after.
fn condition_after_an_escalation(path: &str, outside: &str) -> String {
    let sub = inner(
        &format!(
            "{}{}",
            throw("Escalate", &escalation_def("esc")),
            task("done1")
        ),
        &["Escalate", "done1"],
    );
    let body = format!(
        r#"<bpmn:adHocSubProcess id="Ah" ordering="Sequential"><bpmn:completionCondition>done</bpmn:completionCondition>{}{}{path}{}</bpmn:adHocSubProcess>{outside}"#,
        element("subProcess", "Sub", &sub),
        noticing("Sub", "h"),
        task("never")
    );
    definitions(&main_path(&body, &["Ah"]))
}

#[tokio::test]
async fn an_escalation_path_runs_when_the_condition_ends_an_ad_hoc_sub_process() {
    let bpmn = condition_after_an_escalation(&task("h"), "");
    assert_runs(&bpmn, &["done1", "h"], "condition").await;
}

#[tokio::test]
async fn an_error_on_that_path_leaves_the_ad_hoc_sub_process() {
    let inside = format!(
        "{}{}{}{}",
        task("h").replace("${h}", "${raise}"),
        boundary("BR", "h", &error_def("boom")),
        task("rec"),
        flow("BR", "rec")
    );
    let bpmn = condition_after_an_escalation(&inside, "");
    assert_runs(&bpmn, &["done1", "raise", "rec"], "caught inside").await;

    let raising = task("h").replace("${h}", "${raise}");
    let outside = caught("Ah", &error_def("boom"))
        .replace(r#"id="B""#, r#"id="BO""#)
        .replace(r#""B""#, r#""BO""#)
        .replace("f_B_", "f_BO_");
    let bpmn = condition_after_an_escalation(&raising, &outside);
    let caught_outside = harness(&bpmn);
    let (_, visited) = caught_outside.complete().await;
    assert_eq!(caught_outside.ran(), ["done1", "raise"]);
    assert!(visited.contains("Caught"), "{visited:?}");

    harness(&condition_after_an_escalation(&raising, ""))
        .fails_with("SUTRA.RUNTIME.ERROR.UNCAUGHT")
        .await;
}

#[tokio::test]
async fn an_escalation_path_passes_an_inclusive_join_when_its_scope_ends() {
    // In the first order the ordinary token is held at the join; in the second it is still on
    // its way there.
    for branches in [["X", "Sub"], ["Sub", "X"]] {
        let outer = format!(
            r#"{}<bpmn:parallelGateway id="F"/>{}{}{}{}<bpmn:inclusiveGateway id="J"/>{}{}{}{}{}{}"#,
            start("OutS"),
            task("X"),
            element("subProcess", "Sub", &throwing_then_raising("In")),
            noticing("Sub", "h"),
            task("h"),
            task("c"),
            end("OutE"),
            seq(&["OutS", "F", branches[0]]),
            flow("F", branches[1]),
            seq(&["X", "J", "c", "OutE"]),
            seq(&["Sub", "J"]) + &flow("h", "J"),
        );
        let body = format!(
            "{}{}",
            element("subProcess", "Outer", &outer),
            caught("Outer", &error_def("boom"))
                .replace(r#"id="B""#, r#"id="BO""#)
                .replace(r#""B""#, r#""BO""#)
                .replace("f_B_", "f_BO_")
        );
        let harness = harness(&definitions(&main_path(&body, &["Outer"])));
        harness.complete().await;
        let ran = harness.ran();
        let times = |name: &str| ran.iter().filter(|n| *n == name).count();
        assert_eq!((times("h"), times("c")), (1, 1), "{branches:?}: {ran:?}");
    }
}

#[tokio::test]
async fn a_wait_on_the_escalation_path_ends_with_the_scope() {
    let path = format!(
        r#"{}<bpmn:userTask id="Wait"/>{}"#,
        task("h"),
        flow("h", "Wait")
    );
    let bpmn = escalating_then_caught_by_the_process("h", &path);
    let harness = harness(&bpmn);
    harness.complete().await;
    assert_eq!(harness.ran(), ["raise", "h", "scoped"]);
}

#[tokio::test]
async fn an_error_on_the_escalation_path_does_not_replace_the_first() {
    let bpmn = escalating_then_caught_by_the_process("other", &task("other"));
    assert_runs(&bpmn, &["raise", "other", "scoped"], "second error").await;
}

#[tokio::test]
async fn an_ordinary_token_beside_the_error_is_dropped() {
    let beside = |joined: bool| {
        let onward = if joined {
            format!(
                r#"<bpmn:inclusiveGateway id="J"/>{}{}{}"#,
                task("c"),
                seq(&["Sub", "J", "c", "E"]),
                flow("z", "J") + &flow("h", "J")
            )
        } else {
            flow("Sub", "E") + &flow("z", "E")
        };
        let body = format!(
            r#"<bpmn:parallelGateway id="F"/>{}{}{}{}{onward}{}"#,
            element("subProcess", "Sub", &throwing_then_raising("In")),
            noticing("Sub", "h"),
            task("h"),
            task("z"),
            catching_boom()
        );
        definitions(&process_xml(
            "p1",
            &format!(
                "{}{body}{}{}{}",
                start("S"),
                end("E"),
                seq(&["S", "F", "Sub"]),
                flow("F", "z")
            ),
        ))
    };
    assert_runs(&beside(false), &["raise", "h", "scoped"], "apart").await;
    assert_runs(&beside(true), &["raise", "h", "c", "scoped"], "one join").await;
}

#[tokio::test]
async fn a_terminate_on_the_escalation_path_does_not_hide_the_error() {
    let stop = element("endEvent", "Stop", "<bpmn:terminateEventDefinition/>");
    let bpmn = escalating_then_caught_by_the_process("Stop", &stop);
    assert_runs(&bpmn, &["raise", "scoped"], "terminate").await;
}

/// A process that forks into `branches`, with `body` holding the elements.
fn forked(body: &str, branches: &[&str]) -> String {
    let flows: String = branches.iter().map(|to| flow("F", to)).collect();
    definitions(&process_xml(
        "p1",
        &format!(
            r#"{}<bpmn:parallelGateway id="F"/>{body}{}{flows}"#,
            start("S"),
            flow("S", "F")
        ),
    ))
}

#[tokio::test]
async fn a_terminate_end_event_ends_an_instance_with_a_waiting_branch() {
    let stop = element("endEvent", "Stop", "<bpmn:terminateEventDefinition/>");
    let first_pass = forked(
        &format!(
            r#"<bpmn:userTask id="W"/>{}{}{stop}{}{}"#,
            task("a"),
            end("E"),
            seq(&["W", "E"]),
            seq(&["a", "Stop"])
        ),
        &["W", "a"],
    );
    harness(&first_pass).complete().await;

    let resumed = forked(
        &format!(
            r#"<bpmn:userTask id="W1"/><bpmn:userTask id="W2"/>{}{stop}{}{}"#,
            end("E"),
            seq(&["W1", "E"]),
            seq(&["W2", "Stop"])
        ),
        &["W1", "W2"],
    );
    let harness = harness(&resumed);
    let Ok(StatefulExecResult::Suspended {
        instance_id,
        completed_nodes,
        variables,
        waiting_nodes,
        carried,
        ..
    }) = harness.run().await
    else {
        panic!("both branches wait");
    };
    let result = harness
        .executor
        .resume_correlated(
            &harness.process,
            &instance_id,
            &completed_nodes,
            variables,
            "W2",
            &Variables::new(),
            DeploymentId::unresolved(),
            BTreeMap::new(),
            None,
            &waiting_nodes,
            &BTreeMap::new(),
            &BTreeMap::new(),
            &BTreeMap::new(),
            CoverageCorrelation::default(),
            &carried,
        )
        .await;
    assert!(
        matches!(result, Ok(StatefulExecResult::Completed { .. })),
        "{result:?}"
    );
}

/// The nodes of the timers that were cancelled.
#[derive(Default)]
struct CancelledTimers(RefCell<Vec<String>>);

impl ExecutionListener for CancelledTimers {
    fn on_timer_cancelled(&self, event: &TimerEvent) {
        self.0.borrow_mut().push(event.node_id.clone());
    }
}

#[tokio::test]
async fn an_event_sub_process_ends_the_waits_of_its_scope() {
    let bpmn = forked(
        &format!(
            r#"<bpmn:userTask id="W"/><bpmn:boundaryEvent id="T" attachedToRef="W"><bpmn:timerEventDefinition><bpmn:timeDuration>PT1H</bpmn:timeDuration></bpmn:timerEventDefinition></bpmn:boundaryEvent>{}{}{}{}{}"#,
            task("raise"),
            end("E"),
            flow("W", "E") + &flow("T", "E"),
            flow("raise", "E"),
            catching_boom()
        ),
        &["W", "raise"],
    );
    let cancelled = Rc::new(CancelledTimers::default());
    let executor = TokenExecutor::builder(
        TaskRegistry::new()
            .register("raise", |_, _| Err(TaskError::BpmnError("BOOM".into())))
            .register("scoped", |_, _| ok_map(&[])),
    )
    .with_feel()
    .with_now_supplier(|| "2026-01-01T00:00:00Z".to_string())
    .with_listener(Rc::clone(&cancelled) as Rc<dyn ExecutionListener>)
    .build();
    let result = executor
        .execute_stateful_from(
            &proc(&bpmn, "p1"),
            Variables::new(),
            DeploymentId::unresolved(),
            BTreeMap::new(),
            None,
        )
        .await;
    assert!(
        matches!(result, Ok(StatefulExecResult::Completed { .. })),
        "{result:?}"
    );
    assert_eq!(*cancelled.0.borrow(), ["T"]);
}

// ---- end events that throw -----------------------------------------------------------------

fn escalating_end(id: &str) -> String {
    element("endEvent", id, &escalation_def("esc"))
}

/// A boundary on `on` for the escalation, leading through `handle` to the end `Caught`.
fn escalation_caught(on: &str, interrupting: bool) -> String {
    format!(
        r#"<bpmn:boundaryEvent id="B" attachedToRef="{on}" cancelActivity="{interrupting}">{}</bpmn:boundaryEvent>{}{}{}"#,
        escalation_def("esc"),
        task("handle"),
        end("Caught"),
        seq(&["B", "handle", "Caught"]),
    )
}

#[tokio::test]
async fn an_escalation_end_event_reaches_the_boundary() {
    for interrupting in [false, true] {
        let top = definitions(&process_xml(
            "p1",
            &format!(
                "{}{}{}{}{}",
                start("S"),
                task("work"),
                escalating_end("Raise"),
                seq(&["S", "work", "Raise"]),
                escalation_caught("work", interrupting),
            ),
        ));
        let harness = harness(&top);
        let (_, visited) = harness.complete().await;
        assert_eq!(harness.ran(), ["work", "handle"], "top, {interrupting}");
        assert!(visited.contains("Caught"), "top, {interrupting}");

        let scope = format!(
            "{}{}{}{}",
            start("InS"),
            task("work"),
            escalating_end("Raise"),
            seq(&["InS", "work", "Raise"]),
        );
        let nested = definitions(&process_xml(
            "p1",
            &format!(
                "{}{}{}{}{}{}",
                start("S"),
                element("subProcess", "Sub", &scope),
                task("after"),
                end("E"),
                seq(&["S", "Sub", "after", "E"]),
                escalation_caught("Sub", interrupting),
            ),
        ));
        let harness = self::harness(&nested);
        let (_, visited) = harness.complete().await;
        let mut ran = harness.ran();
        ran.sort();
        let expected: &[&str] = if interrupting {
            &["handle", "work"]
        } else {
            &["after", "handle", "work"]
        };
        assert_eq!(ran, expected, "sub-process, {interrupting}");
        assert_eq!(visited.contains("E"), !interrupting);
    }
}

#[tokio::test]
async fn a_compensation_end_event_runs_the_handlers() {
    let compensated = |id: &str| {
        let undo = format!("u{id}");
        let at = format!("B{id}");
        format!(
            "{}{}{}{}",
            task(id),
            boundary(&at, id, COMPENSATE),
            task(&undo),
            flow(&at, &undo)
        )
    };
    let cases: [(&str, &str, &[&str]); 2] = [
        ("all", COMPENSATE, &["a", "b", "ub", "ua"]),
        (
            "one activity",
            r#"<bpmn:compensateEventDefinition activityRef="a"/>"#,
            &["a", "b", "ua"],
        ),
    ];
    for (case, definition, expected) in cases {
        let bpmn = definitions(&process_xml(
            "p1",
            &format!(
                "{}{}{}{}{}",
                start("S"),
                compensated("a"),
                compensated("b"),
                element("endEvent", "Undo", definition),
                seq(&["S", "a", "b", "Undo"]),
            ),
        ));
        let harness = harness(&bpmn);
        harness.complete().await;
        assert_eq!(harness.ran(), expected, "{case}");
    }
}
