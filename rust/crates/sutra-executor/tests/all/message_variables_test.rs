//! What a message brings to a parked instance: a value replaces its predecessor together with the
//! masked form and the list of it kept beside it, and leaves every other variable's alone.

use std::collections::BTreeMap;

use crate::common::*;
use sutra_executor::{
    CarriedState, CoverageCorrelation, DeploymentId, StatefulExecResult, TaskRegistry,
    TokenExecutor, Variables,
};
use sutra_feel::FeelValue;

/// A step that leaves `payload` alone.
const UNRELATED: &str = r#"<bpmn:dataInputAssociation>
    <bpmn:assignment><bpmn:from>1</bpmn:from><bpmn:to>seen</bpmn:to></bpmn:assignment>
  </bpmn:dataInputAssociation>"#;

/// Parks at `W`, then runs `after` and ends.
fn flow(after: &str) -> String {
    format!(
        r#"<?xml version="1.0"?>
        <bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL"
                          xmlns:q="urn:sutra:q:1.0">
          <bpmn:process id="p">
            <bpmn:startEvent id="S"/>
            <bpmn:intermediateCatchEvent id="W">
              <bpmn:extensionElements><q:source channel="answers"/></bpmn:extensionElements>
              <bpmn:messageEventDefinition/>
            </bpmn:intermediateCatchEvent>
            <bpmn:serviceTask id="T">{after}</bpmn:serviceTask>
            <bpmn:endEvent id="E"/>
            <bpmn:sequenceFlow id="f1" sourceRef="S" targetRef="W"/>
            <bpmn:sequenceFlow id="f2" sourceRef="W" targetRef="T"/>
            <bpmn:sequenceFlow id="f3" sourceRef="T" targetRef="E"/>
          </bpmn:process>
        </bpmn:definitions>"#
    )
}

/// The variables of an instance that parked with a masked `payload` and was resumed by a message
/// that brought `relay`.
async fn resumed(after: &str, relay: Variables) -> Variables {
    let process = proc(&flow(after), "p");
    let executor = TokenExecutor::builder(TaskRegistry::new())
        .with_feel()
        .build();
    let dep = DeploymentId::unresolved();
    let parked = executor
        .execute_stateful_from(
            &process,
            vars(&[
                ("payload", string("old")),
                ("payload.redacted", string("old masked")),
                ("payload.redactions", string("old list")),
            ]),
            dep.clone(),
            BTreeMap::new(),
            None,
        )
        .await
        .unwrap();
    let StatefulExecResult::Suspended {
        waiting_nodes,
        completed_nodes,
        variables,
        ..
    } = parked
    else {
        panic!("the instance parks at W");
    };
    let result = executor
        .resume_correlated(
            &process,
            "inst-1",
            &completed_nodes,
            variables,
            "W",
            &relay,
            dep,
            BTreeMap::new(),
            None,
            &waiting_nodes,
            &BTreeMap::new(),
            &BTreeMap::new(),
            &BTreeMap::new(),
            CoverageCorrelation::default(),
            &CarriedState::default(),
        )
        .await
        .unwrap();
    let StatefulExecResult::Completed { outputs, .. } = result else {
        panic!("the instance completes");
    };
    outputs
}

fn masked_form(variables: &Variables) -> (Option<&FeelValue>, Option<&FeelValue>) {
    (
        variables.get("payload.redacted"),
        variables.get("payload.redactions"),
    )
}

#[tokio::test]
async fn a_message_from_an_unmasked_source_drops_the_old_masked_form() {
    let after = resumed(UNRELATED, vars(&[("payload", string("new"))])).await;
    assert_eq!(after.get("payload"), Some(&string("new")));
    assert_eq!(masked_form(&after), (None, None));
}

#[tokio::test]
async fn a_message_keeps_the_masked_forms_of_other_variables() {
    let after = resumed(UNRELATED, vars(&[("reply", string("yes"))])).await;
    assert_eq!(after.get("reply"), Some(&string("yes")));
    assert_eq!(
        masked_form(&after),
        (Some(&string("old masked")), Some(&string("old list")))
    );
}

#[tokio::test]
async fn a_masked_message_replaces_both_companions() {
    let after = resumed(
        UNRELATED,
        vars(&[
            ("payload", string("new")),
            ("payload.redacted", string("new masked")),
            ("payload.redactions", string("new list")),
        ]),
    )
    .await;
    assert_eq!(after.get("payload"), Some(&string("new")));
    assert_eq!(
        masked_form(&after),
        (Some(&string("new masked")), Some(&string("new list")))
    );
}

#[tokio::test]
async fn a_script_over_a_masked_value_keeps_its_masked_form() {
    let after = resumed(
        r#"<bpmn:dataInputAssociation>
             <bpmn:assignment><bpmn:from>"derived"</bpmn:from><bpmn:to>payload</bpmn:to></bpmn:assignment>
           </bpmn:dataInputAssociation>"#,
        Variables::new(),
    )
    .await;
    assert_eq!(after.get("payload"), Some(&string("derived")));
    assert_eq!(
        masked_form(&after),
        (Some(&string("old masked")), Some(&string("old list")))
    );
}
