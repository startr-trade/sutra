//! Gateway and loop semantics: complex-gateway n-of-m joins and diverging behaviour, inclusive
//! gateways, multi-instance (sequential / parallel / collection) and standard loops.

use std::cell::RefCell;
use std::collections::HashSet;
use std::rc::Rc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

use crate::common::*;
use sutra_bpmn::Node;
use sutra_executor::executor::feel_condition_evaluator;
use sutra_executor::{
    CollectingSink, DecisionEngine, DecisionEngineRegistry, DecisionRegistry, DeploymentId,
    EmissionSink, StatefulExecResult, TaskRegistry, TokenExecutor, Variables,
};
use sutra_feel::FeelValue;

// ---- ComplexGatewayTest ---------------------------------------------------------

const THREE_INTO_JOIN: &str = r#"<?xml version="1.0"?>
    <bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL">
      <bpmn:process id="p1">
        <bpmn:startEvent id="S"/>
        <bpmn:parallelGateway id="Fork"/>
        <bpmn:serviceTask id="TA" implementation="${a}"/>
        <bpmn:serviceTask id="TB" implementation="${b}"/>
        <bpmn:serviceTask id="TC" implementation="${c}"/>
        <bpmn:complexGateway id="Join">%ACTIVATION%</bpmn:complexGateway>
        <bpmn:serviceTask id="After" implementation="${after}"/>
        <bpmn:endEvent id="E"/>
        <bpmn:sequenceFlow id="f1" sourceRef="S" targetRef="Fork"/>
        <bpmn:sequenceFlow id="fA" sourceRef="Fork" targetRef="TA"/>
        <bpmn:sequenceFlow id="fB" sourceRef="Fork" targetRef="TB"/>
        <bpmn:sequenceFlow id="fC" sourceRef="Fork" targetRef="TC"/>
        <bpmn:sequenceFlow id="fAJ" sourceRef="TA" targetRef="Join"/>
        <bpmn:sequenceFlow id="fBJ" sourceRef="TB" targetRef="Join"/>
        <bpmn:sequenceFlow id="fCJ" sourceRef="TC" targetRef="Join"/>
        <bpmn:sequenceFlow id="fJA" sourceRef="Join" targetRef="After"/>
        <bpmn:sequenceFlow id="fAE" sourceRef="After" targetRef="E"/>
      </bpmn:process>
    </bpmn:definitions>"#;

fn abc_after(after_runs: Rc<RefCell<i32>>) -> TaskRegistry {
    TaskRegistry::new()
        .register("a", |_, _| ok_map(&[("ranA", boolean(true))]))
        .register("b", |_, _| ok_map(&[("ranB", boolean(true))]))
        .register("c", |_, _| ok_map(&[("ranC", boolean(true))]))
        .register("after", move |_, _| {
            *after_runs.borrow_mut() += 1;
            ok_map(&[("ranAfter", boolean(true))])
        })
}

fn feel_executor(registry: TaskRegistry) -> TokenExecutor {
    TokenExecutor::builder(registry)
        .with_condition_evaluator(feel_condition_evaluator())
        .build()
}

#[tokio::test]
async fn n_of_m_join_fires_once_when_activation_condition_met() {
    let bpmn = THREE_INTO_JOIN.replace(
        "%ACTIVATION%",
        "<bpmn:activationCondition>arrivedCount >= 2</bpmn:activationCondition>",
    );
    let process = proc(&bpmn, "p1");
    match process.node("Join").unwrap() {
        Node::ComplexGateway {
            activation_condition,
            ..
        } => assert_eq!(activation_condition.as_deref(), Some("arrivedCount >= 2")),
        other => panic!("expected ComplexGateway, got {other:?}"),
    }

    let after_runs = Rc::new(RefCell::new(0));
    let result = feel_executor(abc_after(Rc::clone(&after_runs)))
        .execute_sync(&process, vars(&[]))
        .await
        .unwrap();

    // Fires at the 2nd of 3 arrivals and absorbs the 3rd — After runs exactly once.
    assert_eq!(*after_runs.borrow(), 1);
    assert_eq!(result.output("ranAfter"), Some(&boolean(true)));
    assert!(result.visited_nodes.contains("E"));
}

#[tokio::test]
async fn join_without_activation_condition_waits_for_all_arrivals() {
    let bpmn = THREE_INTO_JOIN.replace("%ACTIVATION%", "");
    let process = proc(&bpmn, "p1");
    match process.node("Join").unwrap() {
        Node::ComplexGateway {
            activation_condition,
            ..
        } => assert!(activation_condition.is_none()),
        other => panic!("expected ComplexGateway, got {other:?}"),
    }

    let after_runs = Rc::new(RefCell::new(0));
    let result = feel_executor(abc_after(Rc::clone(&after_runs)))
        .execute_sync(&process, vars(&[]))
        .await
        .unwrap();

    assert_eq!(*after_runs.borrow(), 1);
    assert_eq!(result.output("ranAfter"), Some(&boolean(true)));
}

#[tokio::test]
async fn diverging_complex_gateway_takes_every_satisfied_flow_like_inclusive() {
    let bpmn = r#"<?xml version="1.0"?>
        <bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL">
          <bpmn:process id="p1">
            <bpmn:startEvent id="S"/>
            <bpmn:complexGateway id="Fork" default="fD"/>
            <bpmn:serviceTask id="TA" implementation="${a}"/>
            <bpmn:serviceTask id="TB" implementation="${b}"/>
            <bpmn:serviceTask id="TDef" implementation="${def}"/>
            <bpmn:endEvent id="E"/>
            <bpmn:sequenceFlow id="f1" sourceRef="S" targetRef="Fork"/>
            <bpmn:sequenceFlow id="fA" sourceRef="Fork" targetRef="TA">
              <bpmn:conditionExpression>doA</bpmn:conditionExpression>
            </bpmn:sequenceFlow>
            <bpmn:sequenceFlow id="fB" sourceRef="Fork" targetRef="TB">
              <bpmn:conditionExpression>doB</bpmn:conditionExpression>
            </bpmn:sequenceFlow>
            <bpmn:sequenceFlow id="fD" sourceRef="Fork" targetRef="TDef"/>
            <bpmn:sequenceFlow id="fAE" sourceRef="TA" targetRef="E"/>
            <bpmn:sequenceFlow id="fBE" sourceRef="TB" targetRef="E"/>
            <bpmn:sequenceFlow id="fDE" sourceRef="TDef" targetRef="E"/>
          </bpmn:process>
        </bpmn:definitions>"#;
    let process = proc(bpmn, "p1");

    let registry = TaskRegistry::new()
        .register("a", |_, _| ok_map(&[("ranA", boolean(true))]))
        .register("b", |_, _| ok_map(&[("ranB", boolean(true))]))
        .register("def", |_, _| ok_map(&[("ranDef", boolean(true))]));
    let result = feel_executor(registry)
        .execute_sync(
            &process,
            vars(&[("doA", boolean(true)), ("doB", boolean(true))]),
        )
        .await
        .unwrap();

    assert_eq!(result.output("ranA"), Some(&boolean(true)));
    assert_eq!(result.output("ranB"), Some(&boolean(true)));
    assert_eq!(result.output("ranDef"), None);
}

#[tokio::test]
async fn diverging_complex_gateway_falls_back_to_default_when_no_condition_matches() {
    let bpmn = r#"<?xml version="1.0"?>
        <bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL">
          <bpmn:process id="p1">
            <bpmn:startEvent id="S"/>
            <bpmn:complexGateway id="Fork" default="fD"/>
            <bpmn:serviceTask id="TA" implementation="${a}"/>
            <bpmn:serviceTask id="TDef" implementation="${def}"/>
            <bpmn:endEvent id="E"/>
            <bpmn:sequenceFlow id="f1" sourceRef="S" targetRef="Fork"/>
            <bpmn:sequenceFlow id="fA" sourceRef="Fork" targetRef="TA">
              <bpmn:conditionExpression>doA</bpmn:conditionExpression>
            </bpmn:sequenceFlow>
            <bpmn:sequenceFlow id="fD" sourceRef="Fork" targetRef="TDef"/>
            <bpmn:sequenceFlow id="fAE" sourceRef="TA" targetRef="E"/>
            <bpmn:sequenceFlow id="fDE" sourceRef="TDef" targetRef="E"/>
          </bpmn:process>
        </bpmn:definitions>"#;
    let process = proc(bpmn, "p1");

    let registry = TaskRegistry::new()
        .register("a", |_, _| ok_map(&[("ranA", boolean(true))]))
        .register("def", |_, _| ok_map(&[("ranDef", boolean(true))]));
    let result = feel_executor(registry)
        .execute_sync(&process, vars(&[("doA", boolean(false))]))
        .await
        .unwrap();

    assert_eq!(result.output("ranDef"), Some(&boolean(true)));
    assert_eq!(result.output("ranA"), None);
}

// ---- InclusiveGatewayTest --------------------------------------------------------

#[tokio::test]
async fn fork_takes_all_satisfied_flows() {
    let bpmn = r#"<?xml version="1.0"?>
        <bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL">
          <bpmn:process id="p1">
            <bpmn:startEvent id="S"/>
            <bpmn:inclusiveGateway id="Fork" default="fDefault"/>
            <bpmn:serviceTask id="TA" implementation="${a}"/>
            <bpmn:serviceTask id="TB" implementation="${b}"/>
            <bpmn:serviceTask id="TC" implementation="${c}"/>
            <bpmn:inclusiveGateway id="Join"/>
            <bpmn:endEvent id="E"/>
            <bpmn:sequenceFlow id="f1" sourceRef="S" targetRef="Fork"/>
            <bpmn:sequenceFlow id="fA" sourceRef="Fork" targetRef="TA">
              <bpmn:conditionExpression>doA</bpmn:conditionExpression>
            </bpmn:sequenceFlow>
            <bpmn:sequenceFlow id="fB" sourceRef="Fork" targetRef="TB">
              <bpmn:conditionExpression>doB</bpmn:conditionExpression>
            </bpmn:sequenceFlow>
            <bpmn:sequenceFlow id="fC" sourceRef="Fork" targetRef="TC">
              <bpmn:conditionExpression>doC</bpmn:conditionExpression>
            </bpmn:sequenceFlow>
            <bpmn:sequenceFlow id="fDefault" sourceRef="Fork" targetRef="Join"/>
            <bpmn:sequenceFlow id="fAJ" sourceRef="TA" targetRef="Join"/>
            <bpmn:sequenceFlow id="fBJ" sourceRef="TB" targetRef="Join"/>
            <bpmn:sequenceFlow id="fCJ" sourceRef="TC" targetRef="Join"/>
            <bpmn:sequenceFlow id="fJE" sourceRef="Join" targetRef="E"/>
          </bpmn:process>
        </bpmn:definitions>"#;
    let process = proc(bpmn, "p1");

    let calls = Rc::new(RefCell::new(0));
    let (c1, c2, c3) = (Rc::clone(&calls), Rc::clone(&calls), Rc::clone(&calls));
    let registry = TaskRegistry::new()
        .register("a", move |_, _| {
            *c1.borrow_mut() += 1;
            ok_map(&[("ranA", boolean(true))])
        })
        .register("b", move |_, _| {
            *c2.borrow_mut() += 1;
            ok_map(&[("ranB", boolean(true))])
        })
        .register("c", move |_, _| {
            *c3.borrow_mut() += 1;
            ok_map(&[("ranC", boolean(true))])
        });
    let executor = TokenExecutor::builder(registry)
        .with_condition_evaluator(var_truthy_evaluator())
        .build();
    let result = executor
        .execute_sync(
            &process,
            vars(&[
                ("doA", boolean(true)),
                ("doB", boolean(false)),
                ("doC", boolean(true)),
            ]),
        )
        .await
        .unwrap();

    // A and C run; B skipped.
    assert_eq!(*calls.borrow(), 2);
    assert_eq!(result.output("ranA"), Some(&boolean(true)));
    assert_eq!(result.output("ranC"), Some(&boolean(true)));
    assert_eq!(result.output("ranB"), None);
    assert!(result.visited_nodes.contains("E"));
}

#[tokio::test]
async fn fork_falls_back_to_default_when_no_condition_matches() {
    let bpmn = r#"<?xml version="1.0"?>
        <bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL">
          <bpmn:process id="p1">
            <bpmn:startEvent id="S"/>
            <bpmn:inclusiveGateway id="Fork" default="fDefault"/>
            <bpmn:serviceTask id="TA" implementation="${a}"/>
            <bpmn:serviceTask id="TDef" implementation="${def}"/>
            <bpmn:endEvent id="E"/>
            <bpmn:sequenceFlow id="f1" sourceRef="S" targetRef="Fork"/>
            <bpmn:sequenceFlow id="fA" sourceRef="Fork" targetRef="TA">
              <bpmn:conditionExpression>never</bpmn:conditionExpression>
            </bpmn:sequenceFlow>
            <bpmn:sequenceFlow id="fDefault" sourceRef="Fork" targetRef="TDef"/>
            <bpmn:sequenceFlow id="fEnd" sourceRef="TDef" targetRef="E"/>
            <bpmn:sequenceFlow id="fEnd2" sourceRef="TA" targetRef="E"/>
          </bpmn:process>
        </bpmn:definitions>"#;
    let process = proc(bpmn, "p1");

    let registry = TaskRegistry::new()
        .register("a", |_, _| ok_map(&[("ranA", boolean(true))]))
        .register("def", |_, _| ok_map(&[("ranDef", boolean(true))]));
    let executor = TokenExecutor::builder(registry)
        .with_condition_evaluator(var_truthy_evaluator())
        .build();
    let result = executor
        .execute_sync(&process, vars(&[("never", boolean(false))]))
        .await
        .unwrap();

    assert_eq!(result.output("ranDef"), Some(&boolean(true)));
    assert_eq!(result.output("ranA"), None);
}

#[tokio::test]
async fn join_waits_for_all_expected_tokens() {
    let bpmn = r#"<?xml version="1.0"?>
        <bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL">
          <bpmn:process id="p1">
            <bpmn:startEvent id="S"/>
            <bpmn:inclusiveGateway id="Fork"/>
            <bpmn:serviceTask id="TA" implementation="${a}"/>
            <bpmn:serviceTask id="TB" implementation="${b}"/>
            <bpmn:inclusiveGateway id="Join"/>
            <bpmn:serviceTask id="After" implementation="${after}"/>
            <bpmn:endEvent id="E"/>
            <bpmn:sequenceFlow id="f1" sourceRef="S" targetRef="Fork"/>
            <bpmn:sequenceFlow id="fA" sourceRef="Fork" targetRef="TA">
              <bpmn:conditionExpression>doA</bpmn:conditionExpression>
            </bpmn:sequenceFlow>
            <bpmn:sequenceFlow id="fB" sourceRef="Fork" targetRef="TB">
              <bpmn:conditionExpression>doB</bpmn:conditionExpression>
            </bpmn:sequenceFlow>
            <bpmn:sequenceFlow id="fAJ" sourceRef="TA" targetRef="Join"/>
            <bpmn:sequenceFlow id="fBJ" sourceRef="TB" targetRef="Join"/>
            <bpmn:sequenceFlow id="fJAfter" sourceRef="Join" targetRef="After"/>
            <bpmn:sequenceFlow id="fAfterEnd" sourceRef="After" targetRef="E"/>
          </bpmn:process>
        </bpmn:definitions>"#;
    let process = proc(bpmn, "p1");

    let after_runs = Rc::new(RefCell::new(0));
    let ar = Rc::clone(&after_runs);
    let registry = TaskRegistry::new()
        .register("a", |_, _| ok_map(&[("ranA", boolean(true))]))
        .register("b", |_, _| ok_map(&[("ranB", boolean(true))]))
        .register("after", move |_, _| {
            *ar.borrow_mut() += 1;
            ok_map(&[("ranAfter", boolean(true))])
        });
    let executor = TokenExecutor::builder(registry)
        .with_condition_evaluator(var_truthy_evaluator())
        .build();
    let result = executor
        .execute_sync(
            &process,
            vars(&[("doA", boolean(true)), ("doB", boolean(true))]),
        )
        .await
        .unwrap();

    // After runs exactly once even though two tokens arrive at Join.
    assert_eq!(*after_runs.borrow(), 1);
    assert_eq!(result.output("ranAfter"), Some(&boolean(true)));
}

#[tokio::test]
async fn single_branch_inclusive_join_fires_immediately() {
    let bpmn = r#"<?xml version="1.0"?>
        <bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL">
          <bpmn:process id="p1">
            <bpmn:startEvent id="S"/>
            <bpmn:inclusiveGateway id="Fork"/>
            <bpmn:serviceTask id="TA" implementation="${a}"/>
            <bpmn:inclusiveGateway id="Join"/>
            <bpmn:endEvent id="E"/>
            <bpmn:sequenceFlow id="f1" sourceRef="S" targetRef="Fork"/>
            <bpmn:sequenceFlow id="fA" sourceRef="Fork" targetRef="TA">
              <bpmn:conditionExpression>doA</bpmn:conditionExpression>
            </bpmn:sequenceFlow>
            <bpmn:sequenceFlow id="fAJ" sourceRef="TA" targetRef="Join"/>
            <bpmn:sequenceFlow id="fJE" sourceRef="Join" targetRef="E"/>
          </bpmn:process>
        </bpmn:definitions>"#;
    let process = proc(bpmn, "p1");

    let registry = TaskRegistry::new().register("a", |_, _| ok_map(&[("ranA", boolean(true))]));
    let executor = TokenExecutor::builder(registry)
        .with_condition_evaluator(var_truthy_evaluator())
        .build();
    let result = executor
        .execute_sync(&process, vars(&[("doA", boolean(true))]))
        .await
        .unwrap();
    assert_eq!(result.output("ranA"), Some(&boolean(true)));
    assert!(result.visited_nodes.contains("E"));
}

#[tokio::test]
async fn inclusive_gateway_uses_feel_evaluator_for_conditions() {
    let bpmn = r#"<?xml version="1.0"?>
        <bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL">
          <bpmn:process id="p1">
            <bpmn:startEvent id="S"/>
            <bpmn:inclusiveGateway id="Fork" default="fD"/>
            <bpmn:serviceTask id="TBig" implementation="${big}"/>
            <bpmn:serviceTask id="TDef" implementation="${def}"/>
            <bpmn:inclusiveGateway id="Join"/>
            <bpmn:endEvent id="E"/>
            <bpmn:sequenceFlow id="f1" sourceRef="S" targetRef="Fork"/>
            <bpmn:sequenceFlow id="fBig" sourceRef="Fork" targetRef="TBig">
              <bpmn:conditionExpression>amount &gt; 100</bpmn:conditionExpression>
            </bpmn:sequenceFlow>
            <bpmn:sequenceFlow id="fD" sourceRef="Fork" targetRef="TDef"/>
            <bpmn:sequenceFlow id="fBJ" sourceRef="TBig" targetRef="Join"/>
            <bpmn:sequenceFlow id="fDJ" sourceRef="TDef" targetRef="Join"/>
            <bpmn:sequenceFlow id="fJE" sourceRef="Join" targetRef="E"/>
          </bpmn:process>
        </bpmn:definitions>"#;
    let process = proc(bpmn, "p1");

    let registry = TaskRegistry::new()
        .register("big", |_, _| ok_map(&[("ranBig", boolean(true))]))
        .register("def", |_, _| ok_map(&[("ranDef", boolean(true))]));
    let result = feel_executor(registry)
        .execute_sync(&process, vars(&[("amount", num(250))]))
        .await
        .unwrap();
    assert_eq!(result.output("ranBig"), Some(&boolean(true)));
    assert_eq!(result.output("ranDef"), None);
}

// ---- MultiInstanceTest -----------------------------------------------------------

fn mi_process(characteristics: &str) -> String {
    format!(
        r#"<?xml version="1.0"?>
        <bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL">
          <bpmn:process id="p1">
            <bpmn:startEvent id="S"/>
            <bpmn:serviceTask id="T" implementation="${{tick}}">
              {characteristics}
            </bpmn:serviceTask>
            <bpmn:endEvent id="E"/>
            <bpmn:sequenceFlow id="f1" sourceRef="S" targetRef="T"/>
            <bpmn:sequenceFlow id="f2" sourceRef="T" targetRef="E"/>
          </bpmn:process>
        </bpmn:definitions>"#
    )
}

#[tokio::test]
async fn sequential_cardinality_runs_inner_task_n_times() {
    let process = proc(
        &mi_process(
            r#"<bpmn:multiInstanceLoopCharacteristics isSequential="true">
                 <bpmn:loopCardinality>3</bpmn:loopCardinality>
               </bpmn:multiInstanceLoopCharacteristics>"#,
        ),
        "p1",
    );
    let counter = Rc::new(RefCell::new(0));
    let c = Rc::clone(&counter);
    let registry = TaskRegistry::new().register("tick", move |_, _| {
        *c.borrow_mut() += 1;
        ok_map(&[])
    });
    let result = TokenExecutor::builder(registry)
        .build()
        .execute_sync(&process, vars(&[]))
        .await
        .unwrap();
    assert_eq!(*counter.borrow(), 3);
    assert!(result.visited_nodes.contains("E"));
}

#[tokio::test]
async fn parallel_cardinality_runs_inner_task_n_times() {
    let process = proc(
        &mi_process(
            r#"<bpmn:multiInstanceLoopCharacteristics isSequential="false">
                 <bpmn:loopCardinality>3</bpmn:loopCardinality>
               </bpmn:multiInstanceLoopCharacteristics>"#,
        ),
        "p1",
    );
    let counter = Rc::new(RefCell::new(0));
    let c = Rc::clone(&counter);
    let registry = TaskRegistry::new().register("tick", move |_, _| {
        *c.borrow_mut() += 1;
        ok_map(&[])
    });
    TokenExecutor::builder(registry)
        .build()
        .execute_sync(&process, vars(&[]))
        .await
        .unwrap();
    assert_eq!(*counter.borrow(), 3);
}

#[tokio::test]
async fn collection_iteration_binds_input_data_item() {
    // This case needs a recording task, so swap "capture" into the shared template.
    let bpmn = mi_process(
        r#"<bpmn:multiInstanceLoopCharacteristics isSequential="true">
             <bpmn:loopDataInputRef>items</bpmn:loopDataInputRef>
             <bpmn:inputDataItem name="entry"/>
           </bpmn:multiInstanceLoopCharacteristics>"#,
    )
    .replace("${tick}", "${capture}");
    let process = proc(&bpmn, "p1");

    let seen: Rc<RefCell<Vec<FeelValue>>> = Rc::new(RefCell::new(Vec::new()));
    let s = Rc::clone(&seen);
    let registry = TaskRegistry::new().register("capture", move |_, ctx| {
        s.borrow_mut()
            .push(ctx.variable("entry").cloned().unwrap_or(FeelValue::Null));
        ok_map(&[])
    });
    TokenExecutor::builder(registry)
        .build()
        .execute_sync(
            &process,
            vars(&[(
                "items",
                FeelValue::List(vec![string("alpha"), string("beta"), string("gamma")]),
            )]),
        )
        .await
        .unwrap();
    assert_eq!(
        seen.borrow().as_slice(),
        &[string("alpha"), string("beta"), string("gamma")]
    );
}

#[tokio::test]
async fn completion_condition_stops_iteration_early() {
    let process = proc(
        &mi_process(
            r#"<bpmn:multiInstanceLoopCharacteristics isSequential="true">
                 <bpmn:loopCardinality>10</bpmn:loopCardinality>
                 <bpmn:completionCondition>loopCounter &gt;= 2</bpmn:completionCondition>
               </bpmn:multiInstanceLoopCharacteristics>"#,
        ),
        "p1",
    );
    let counter = Rc::new(RefCell::new(0));
    let c = Rc::clone(&counter);
    let registry = TaskRegistry::new().register("tick", move |_, _| {
        *c.borrow_mut() += 1;
        ok_map(&[])
    });
    TokenExecutor::builder(registry)
        .with_condition_evaluator(feel_condition_evaluator())
        .build()
        .execute_sync(&process, vars(&[]))
        .await
        .unwrap();
    // After the third iteration (loopCounter=2), the completion condition fires.
    assert_eq!(*counter.borrow(), 3);
}

#[tokio::test]
async fn empty_collection_runs_zero_iterations() {
    let process = proc(
        &mi_process(
            r#"<bpmn:multiInstanceLoopCharacteristics isSequential="true">
                 <bpmn:loopDataInputRef>items</bpmn:loopDataInputRef>
               </bpmn:multiInstanceLoopCharacteristics>"#,
        ),
        "p1",
    );
    let counter = Rc::new(RefCell::new(0));
    let c = Rc::clone(&counter);
    let registry = TaskRegistry::new().register("tick", move |_, _| {
        *c.borrow_mut() += 1;
        ok_map(&[])
    });
    let result = TokenExecutor::builder(registry)
        .build()
        .execute_sync(&process, vars(&[("items", FeelValue::List(vec![]))]))
        .await
        .unwrap();
    assert_eq!(*counter.borrow(), 0);
    assert!(result.visited_nodes.contains("E"));
}

/// `loopDataInputRef` is a FEEL EXPRESSION, so a loop can iterate a collection IN PLACE —
/// `payload.value` — instead of copying it into a variable first. That copy is not free: process
/// variables are persisted in the instance snapshot, so copying a decoded batch put a second copy
/// of it on every park.
#[tokio::test]
async fn a_loop_data_input_ref_may_be_a_path_into_a_variable() {
    let process = proc(
        &mi_process(
            r#"<bpmn:multiInstanceLoopCharacteristics isSequential="true">
                 <bpmn:loopDataInputRef>payload.value</bpmn:loopDataInputRef>
                 <bpmn:inputDataItem name="row"/>
               </bpmn:multiInstanceLoopCharacteristics>"#,
        ),
        "p1",
    );
    let seen: Rc<RefCell<Vec<String>>> = Rc::default();
    let s = Rc::clone(&seen);
    let registry = TaskRegistry::new().register("tick", move |_, ctx| {
        s.borrow_mut().push(sutra_feel::value::canonical_string_of(
            ctx.variable("row").unwrap_or(&FeelValue::Null),
        ));
        ok_map(&[])
    });
    let batch = FeelValue::Map(
        [(
            "value".to_string(),
            FeelValue::List(vec![
                FeelValue::String("a".to_string()),
                FeelValue::String("b".to_string()),
            ]),
        )]
        .into_iter()
        .collect(),
    );

    TokenExecutor::builder(registry)
        .with_feel()
        .build()
        .execute_sync(&process, vars(&[("payload", batch)]))
        .await
        .unwrap();

    assert_eq!(*seen.borrow(), vec!["a".to_string(), "b".to_string()]);
}

/// A `loopDataInputRef` that resolves to NOTHING fails the instance. It used to yield an empty
/// collection, so a loop over a dropped or misspelled variable iterated zero times, the instance
/// completed normally, and the batch vanished with no error anywhere — silent data loss wearing
/// the shape of success. An explicitly empty list is still a legitimate zero-iteration loop
/// (`empty_collection_runs_zero_iterations` above); it is ABSENCE that is refused.
#[tokio::test]
async fn a_loop_over_an_absent_collection_fails_rather_than_silently_doing_nothing() {
    let process = proc(
        &mi_process(
            r#"<bpmn:multiInstanceLoopCharacteristics isSequential="true">
                 <bpmn:loopDataInputRef>missing</bpmn:loopDataInputRef>
               </bpmn:multiInstanceLoopCharacteristics>"#,
        ),
        "p1",
    );
    let counter = Rc::new(RefCell::new(0));
    let c = Rc::clone(&counter);
    let registry = TaskRegistry::new().register("tick", move |_, _| {
        *c.borrow_mut() += 1;
        ok_map(&[])
    });

    let outcome = TokenExecutor::builder(registry)
        .with_feel()
        .build()
        .execute_sync(&process, vars(&[]))
        .await;

    let err = outcome.expect_err("an absent collection must fail the instance");
    assert!(
        format!("{err:?}").contains("resolved to nothing"),
        "the diagnostic must say what happened: {err:?}"
    );
    assert_eq!(*counter.borrow(), 0, "and nothing ran");
}

// ---- StandardLoopTest --------------------------------------------------------------

fn looped_task(characteristics: &str) -> String {
    mi_process(characteristics)
}

fn tick_registry(counter: Rc<RefCell<i64>>) -> TaskRegistry {
    TaskRegistry::new().register("tick", move |_, _| {
        *counter.borrow_mut() += 1;
        let n = *counter.borrow();
        ok_map(&[("count", num(n))])
    })
}

#[test]
fn standard_loop_characteristics_parse_to_standard_loop_node() {
    let bpmn = looped_task(
        r#"<bpmn:standardLoopCharacteristics testBefore="true" loopMaximum="5">
             <bpmn:loopCondition>count &lt; 3</bpmn:loopCondition>
           </bpmn:standardLoopCharacteristics>"#,
    );
    let process = proc(&bpmn, "p1");
    match process.node("T").unwrap() {
        Node::StandardLoop {
            test_before,
            loop_maximum,
            loop_condition,
            inner,
            ..
        } => {
            assert!(test_before);
            assert_eq!(*loop_maximum, Some(5));
            assert_eq!(loop_condition.as_deref(), Some("count < 3"));
            assert!(matches!(**inner, Node::ServiceTask { .. }));
        }
        other => panic!("expected StandardLoop, got {other:?}"),
    }
}

#[tokio::test]
async fn do_while_runs_until_condition_fails() {
    // testBefore=false ⇒ run once, then check. count reaches 3, then 3 < 3 is false.
    let bpmn = looped_task(
        r#"<bpmn:standardLoopCharacteristics testBefore="false">
             <bpmn:loopCondition>count &lt; 3</bpmn:loopCondition>
           </bpmn:standardLoopCharacteristics>"#,
    );
    let process = proc(&bpmn, "p1");
    let counter = Rc::new(RefCell::new(0i64));
    let result = TokenExecutor::builder(tick_registry(Rc::clone(&counter)))
        .with_condition_evaluator(feel_condition_evaluator())
        .build()
        .execute_sync(&process, vars(&[]))
        .await
        .unwrap();
    assert_eq!(*counter.borrow(), 3);
    assert_eq!(result.output("count"), Some(&num(3)));
    assert!(result.visited_nodes.contains("E"));
}

#[tokio::test]
async fn while_test_before_runs_zero_times_when_condition_starts_false() {
    let bpmn = looped_task(
        r#"<bpmn:standardLoopCharacteristics testBefore="true">
             <bpmn:loopCondition>count &lt; 3</bpmn:loopCondition>
           </bpmn:standardLoopCharacteristics>"#,
    );
    let process = proc(&bpmn, "p1");
    let counter = Rc::new(RefCell::new(0i64));
    let result = TokenExecutor::builder(tick_registry(Rc::clone(&counter)))
        .with_condition_evaluator(feel_condition_evaluator())
        .build()
        .execute_sync(&process, vars(&[("count", num(5))]))
        .await
        .unwrap();
    assert_eq!(*counter.borrow(), 0);
    assert!(result.visited_nodes.contains("E"));
}

#[tokio::test]
async fn loop_maximum_caps_iterations() {
    let bpmn = looped_task(
        r#"<bpmn:standardLoopCharacteristics testBefore="false" loopMaximum="2">
             <bpmn:loopCondition>count &lt; 100</bpmn:loopCondition>
           </bpmn:standardLoopCharacteristics>"#,
    );
    let process = proc(&bpmn, "p1");
    let counter = Rc::new(RefCell::new(0i64));
    let result = TokenExecutor::builder(tick_registry(Rc::clone(&counter)))
        .with_condition_evaluator(feel_condition_evaluator())
        .build()
        .execute_sync(&process, vars(&[]))
        .await
        .unwrap();
    assert_eq!(*counter.borrow(), 2);
    assert_eq!(result.output("count"), Some(&num(2)));
}

// ---- loop markers on activities that finish within one step ------------------------------

const THREE_TIMES: &str = "<bpmn:multiInstanceLoopCharacteristics isSequential=\"true\">\
    <bpmn:loopCardinality>3</bpmn:loopCardinality></bpmn:multiInstanceLoopCharacteristics>";

/// `S -> Step -> E`; `step` is the element with id `Step`.
fn one_step(step: &str) -> String {
    format!(
        r#"<?xml version="1.0"?>
        <bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL"
                          xmlns:q="urn:sutra:q:1.0">
          <bpmn:process id="p1">
            <bpmn:startEvent id="S"/>
            <bpmn:dataObject id="doTotal" name="total"/>
            {step}
            <bpmn:endEvent id="E"/>
            <bpmn:sequenceFlow id="f1" sourceRef="S" targetRef="Step"/>
            <bpmn:sequenceFlow id="f2" sourceRef="Step" targetRef="E"/>
          </bpmn:process>
        </bpmn:definitions>"#
    )
}

/// Counts its evaluations.
struct CountingDecision(Arc<AtomicUsize>);

impl DecisionEngine for CountingDecision {
    fn name(&self) -> &str {
        "count"
    }
    fn extensions(&self) -> Vec<String> {
        vec![".count".to_string()]
    }
    fn evaluate(&self, _id: &str, _d: &[u8], _input: &Variables) -> Result<Variables, String> {
        self.0.fetch_add(1, Ordering::SeqCst);
        Ok(Variables::new())
    }
}

#[tokio::test]
async fn a_looped_send_rule_data_or_ad_hoc_activity_runs_each_iteration() {
    let mut failures = Vec::new();

    let send = one_step(&format!(
        r#"<bpmn:sendTask id="Step">
             <bpmn:extensionElements><q:send destination="https://ops.example/notify"/></bpmn:extensionElements>
             {THREE_TIMES}
           </bpmn:sendTask>"#
    ));
    let sink = Rc::new(CollectingSink::new());
    let outcome = TokenExecutor::builder(TaskRegistry::new())
        .with_emission_sink(Rc::clone(&sink) as Rc<dyn EmissionSink>)
        .build()
        .execute_sync(&proc(&send, "p1"), vars(&[("payload.body", string("x"))]))
        .await;
    let keys: HashSet<String> = sink
        .emissions()
        .iter()
        .map(|e| e.outbox_key.clone())
        .collect();
    if outcome.is_err() || keys.len() != 3 {
        failures.push(format!("send: {outcome:?}, {} distinct keys", keys.len()));
    }

    let rule = one_step(&format!(
        r#"<bpmn:businessRuleTask id="Step" implementation="r.count">{THREE_TIMES}</bpmn:businessRuleTask>"#
    ));
    let runs = Arc::new(AtomicUsize::new(0));
    let mut decisions = DecisionRegistry::new();
    decisions.register("r.count", b"x".to_vec());
    let outcome = TokenExecutor::builder(TaskRegistry::new())
        .with_decisions(
            DecisionEngineRegistry::new().register(CountingDecision(Arc::clone(&runs))),
            decisions,
        )
        .build()
        .execute_sync(&proc(&rule, "p1"), vars(&[]))
        .await;
    if outcome.is_err() || runs.load(Ordering::SeqCst) != 3 {
        failures.push(format!("business rule: {outcome:?}"));
    }

    let data = one_step(&format!(
        r#"<bpmn:serviceTask id="Step">
             {THREE_TIMES}
             <bpmn:dataInputAssociation>
               <bpmn:assignment><bpmn:from>total + 1</bpmn:from><bpmn:to>total</bpmn:to></bpmn:assignment>
             </bpmn:dataInputAssociation>
           </bpmn:serviceTask>"#
    ));
    let outcome = TokenExecutor::builder(TaskRegistry::new())
        .with_feel()
        .build()
        .execute_sync(&proc(&data, "p1"), vars(&[("total", num(0))]))
        .await;
    match outcome {
        Ok(result) if result.output("total") == Some(&num(3)) => {}
        other => failures.push(format!("data task: {other:?}")),
    }

    let ad_hoc = one_step(&format!(
        r#"<bpmn:adHocSubProcess id="Step">
             {THREE_TIMES}
             <bpmn:serviceTask id="A" implementation="${{tick}}"/>
           </bpmn:adHocSubProcess>"#
    ));
    let counter = Rc::new(RefCell::new(0));
    let c = Rc::clone(&counter);
    let outcome = TokenExecutor::builder(TaskRegistry::new().register("tick", move |_, _| {
        *c.borrow_mut() += 1;
        ok_map(&[])
    }))
    .build()
    .execute_sync(&proc(&ad_hoc, "p1"), vars(&[]))
    .await;
    if outcome.is_err() || *counter.borrow() != 3 {
        failures.push(format!("ad-hoc: {outcome:?}"));
    }

    assert!(failures.is_empty(), "{failures:#?}");
}

// ---- null elements -----------------------------------------------------------------------

/// Run the collection loop over `items` and return what each iteration saw as `entry`, with the
/// final outputs. `before` sets variables of the process ahead of the loop.
async fn entries_seen(
    items: Vec<FeelValue>,
    before: &[(&str, FeelValue)],
) -> (Vec<FeelValue>, sutra_executor::ExecResult) {
    let bpmn = mi_process(
        r#"<bpmn:multiInstanceLoopCharacteristics isSequential="true">
             <bpmn:loopDataInputRef>items</bpmn:loopDataInputRef>
             <bpmn:inputDataItem name="entry"/>
           </bpmn:multiInstanceLoopCharacteristics>"#,
    )
    .replace("${tick}", "${capture}");
    let seen: Rc<RefCell<Vec<FeelValue>>> = Rc::new(RefCell::new(Vec::new()));
    let s = Rc::clone(&seen);
    let registry = TaskRegistry::new().register("capture", move |_, ctx| {
        s.borrow_mut()
            .push(ctx.variable("entry").cloned().unwrap_or(FeelValue::Null));
        ok_map(&[])
    });
    let mut variables = vars(before);
    variables.insert("items", FeelValue::List(items));
    let result = TokenExecutor::builder(registry)
        .build()
        .execute_sync(&proc(&bpmn, "p1"), variables)
        .await
        .unwrap();
    let seen = seen.borrow().clone();
    (seen, result)
}

#[tokio::test]
async fn a_null_element_binds_null() {
    let (seen, _) =
        entries_seen(vec![string("alpha"), FeelValue::Null, string("gamma")], &[]).await;
    assert_eq!(seen, [string("alpha"), FeelValue::Null, string("gamma")]);
    // A variable of the item's name set before the loop is replaced too.
    let (seen, _) = entries_seen(vec![FeelValue::Null], &[("entry", string("before"))]).await;
    assert_eq!(seen, [FeelValue::Null]);
}

#[tokio::test]
async fn the_item_and_loop_counter_stay_after_the_loop() {
    let (_, result) = entries_seen(vec![string("alpha"), string("gamma")], &[]).await;
    assert_eq!(result.output("entry"), Some(&string("gamma")));
    assert_eq!(result.output("loopCounter"), Some(&num(1)));
}

// ---- a looped activity emits once per iteration ----------------------------------------------

const MULTI_INSTANCE_OVER_ITEMS: &str = r#"<bpmn:multiInstanceLoopCharacteristics>
  <bpmn:loopDataInputRef>items</bpmn:loopDataInputRef><bpmn:inputDataItem name="item"/>
</bpmn:multiInstanceLoopCharacteristics>"#;

const THREE_LAPS: &str = r#"<bpmn:standardLoopCharacteristics loopMaximum="3">
  <bpmn:loopCondition>true</bpmn:loopCondition>
</bpmn:standardLoopCharacteristics>"#;

/// `S -> L -> E`, where `L` is a looped service task with `extension`.
fn looped_emitter(extension: &str, marker: &str) -> String {
    definitions(&process_xml(
        "p1",
        &format!(
            r#"{}<bpmn:serviceTask id="L" implementation="${{emit}}">
                 <bpmn:extensionElements>{extension}</bpmn:extensionElements>{marker}
               </bpmn:serviceTask>{}{}"#,
            start("S"),
            end("E"),
            seq(&["S", "L", "E"])
        ),
    ))
}

#[tokio::test]
async fn a_looped_service_task_sends_and_replies_each_iteration() {
    for (binding, kind) in [
        (r#"<q:send destination="https://example.com/s"/>"#, "Send"),
        (r#"<q:reply destination="https://example.com/r"/>"#, "Reply"),
    ] {
        for (marker, bodies) in [
            (MULTI_INSTANCE_OVER_ITEMS, ["a", "b", "c"]),
            (THREE_LAPS, ["0", "1", "2"]),
        ] {
            let harness = harness(&looped_emitter(binding, marker));
            harness
                .run_with(vars(&[(
                    "items",
                    sutra_feel::FeelValue::List(vec![string("a"), string("b"), string("c")]),
                )]))
                .await
                .unwrap();
            let emissions = harness.sink.emissions();
            let sent: Vec<(String, String)> = emissions
                .iter()
                .map(|e| (format!("{:?}", e.kind), e.body_utf8()))
                .collect();
            let expected: Vec<(String, String)> = bodies
                .iter()
                .map(|b| (kind.to_string(), b.to_string()))
                .collect();
            assert_eq!(sent, expected, "{binding} {marker}");
            let keys: std::collections::HashSet<&str> =
                emissions.iter().map(|e| e.outbox_key.as_str()).collect();
            assert_eq!(keys.len(), 3, "one key per emission");
        }
    }
}

#[tokio::test]
async fn a_looped_service_task_with_an_unsendable_reply_fails() {
    let harness = harness(&looped_emitter(r#"<q:reply required="true"/>"#, THREE_LAPS));
    harness
        .fails_with("SUTRA.OUTBOUND.REPLY_DEST_REQUIRED_NOT_SET")
        .await;
}

#[tokio::test]
async fn a_looped_reply_without_a_destination_emits_nothing() {
    let harness = harness(&looped_emitter("<q:reply/>", THREE_LAPS));
    let (outputs, _) = harness.complete().await;
    assert!(harness.sink.emissions().is_empty());
    assert_eq!(outputs.get("responseBody"), Some(&string("2")));
}

// ---- when an inclusive join opens ---------------------------------------------------------

/// A process `p1` of `body`.
fn p1(body: &[String]) -> String {
    definitions(&process_xml("p1", &body.concat()))
}

fn gateway(tag: &str, id: &str) -> String {
    format!(r#"<bpmn:{tag} id="{id}"/>"#)
}

/// Runs `bpmn` to its end and returns the tasks that ran.
async fn ran(bpmn: &str) -> Vec<String> {
    let harness = harness(bpmn);
    harness.complete().await;
    harness.ran()
}

#[tokio::test]
async fn a_parallel_fork_opens_an_inclusive_join_once() {
    let bpmn = p1(&[
        start("S"),
        gateway("parallelGateway", "F"),
        task("a"),
        task("b"),
        gateway("inclusiveGateway", "J"),
        task("c"),
        end("E"),
        seq(&["S", "F", "a", "J", "c", "E"]),
        seq(&["F", "b", "J"]),
    ]);
    assert_eq!(ran(&bpmn).await, ["a", "b", "c"]);
}

#[tokio::test]
async fn an_inclusive_join_opens_when_a_branch_turns_away() {
    let turning = |before: String, id: &str| {
        p1(&[
            start("S"),
            gateway("inclusiveGateway", "F"),
            task("a"),
            before,
            r#"<bpmn:exclusiveGateway id="X" default="f_X_Away"/>"#.to_string(),
            gateway("inclusiveGateway", "J"),
            task("c"),
            end("E"),
            end("Away"),
            seq(&["S", "F", "a", "J", "c", "E"]),
            seq(&["F", id, "X", "Away"]),
            never_flow("X", "J"),
        ])
    };
    assert_eq!(ran(&turning(task("b"), "b")).await, ["a", "b", "c"]);

    let bpmn = turning(r#"<bpmn:userTask id="W"/>"#.to_string(), "W");
    let harness = harness(&bpmn);
    let Ok(StatefulExecResult::Suspended {
        completed_nodes,
        waiting_nodes,
        variables,
        ..
    }) = harness.run().await
    else {
        panic!("expected a park");
    };
    assert_eq!(harness.ran(), ["a"]);
    let done = harness
        .executor
        .resume(
            &harness.process,
            "11111111-2222-4333-8444-555555555555",
            &completed_nodes,
            variables,
            "W",
            &Variables::new(),
            DeploymentId::unresolved(),
            Default::default(),
            None,
            &waiting_nodes,
            &Default::default(),
            &Default::default(),
            &Default::default(),
        )
        .await
        .expect("resume runs");
    assert!(done.is_completed(), "{done:?}");
    assert_eq!(harness.ran(), ["a", "c"]);
}

#[tokio::test]
async fn two_inclusive_joins_open_in_their_order() {
    // One behind the other.
    let bpmn = p1(&[
        start("S"),
        gateway("parallelGateway", "F"),
        task("a"),
        task("b"),
        task("d"),
        gateway("inclusiveGateway", "J2"),
        gateway("inclusiveGateway", "J1"),
        task("c"),
        task("e"),
        end("E"),
        seq(&["S", "F", "a", "J1", "c", "J2", "e", "E"]),
        seq(&["F", "b", "J1"]),
        seq(&["F", "d", "J2"]),
    ]);
    assert_eq!(ran(&bpmn).await, ["a", "b", "d", "c", "e"]);

    // Each reachable from the other: the first in the document opens first.
    let bpmn = p1(&[
        start("S"),
        gateway("parallelGateway", "F"),
        task("a"),
        task("b"),
        gateway("inclusiveGateway", "J1"),
        gateway("inclusiveGateway", "J2"),
        task("p"),
        task("q"),
        r#"<bpmn:exclusiveGateway id="X1" default="f_X1_E1"/>"#.to_string(),
        r#"<bpmn:exclusiveGateway id="X2" default="f_X2_E2"/>"#.to_string(),
        end("E1"),
        end("E2"),
        seq(&["S", "F", "a", "J1", "p", "X1", "E1"]),
        seq(&["F", "b", "J2", "q", "X2", "E2"]),
        never_flow("X1", "J2"),
        never_flow("X2", "J1"),
    ]);
    assert_eq!(ran(&bpmn).await, ["a", "b", "p", "q"]);
}

#[tokio::test]
async fn a_terminate_end_event_drops_what_a_join_holds() {
    let bpmn = p1(&[
        start("S"),
        gateway("parallelGateway", "F"),
        task("a"),
        task("d"),
        task("b"),
        gateway("inclusiveGateway", "J"),
        task("c"),
        end("E"),
        element("endEvent", "Stop", "<bpmn:terminateEventDefinition/>"),
        seq(&["S", "F", "a", "J", "c", "E"]),
        seq(&["F", "d", "J"]),
        seq(&["F", "b", "Stop"]),
    ]);
    assert_eq!(ran(&bpmn).await, ["a", "d", "b"]);
}

#[tokio::test]
async fn two_tokens_over_one_flow_do_not_open_a_parallel_join() {
    let bpmn = p1(&[
        start("S"),
        gateway("parallelGateway", "F"),
        task("a"),
        task("b"),
        task("d"),
        gateway("exclusiveGateway", "M"),
        r#"<bpmn:exclusiveGateway id="X" default="f_X_Away"/>"#.to_string(),
        gateway("parallelGateway", "J"),
        task("c"),
        end("E"),
        end("Away"),
        seq(&["S", "F", "a", "M", "J", "c", "E"]),
        seq(&["F", "b", "M"]),
        seq(&["F", "d", "X", "Away"]),
        never_flow("X", "J"),
    ]);
    assert_eq!(ran(&bpmn).await, ["a", "b", "d"]);
}
