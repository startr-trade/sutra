//! A scope that runs inline (sub-process, transaction, event sub-process, ad-hoc sub-process,
//! called process) finishes within one step. A wait it cannot answer fails the instance, so the
//! flow never goes past the wait.

use std::collections::{BTreeMap, HashMap};
use std::rc::Rc;
use std::sync::Arc;

use crate::common::*;
use sutra_bpmn::ProcessDefinition;
use sutra_executor::{
    CollectingSink, DataStore, DeploymentId, EmissionSink, ExecError, InMemoryDataStore,
    OutboundChannelRegistry, ResolvedOutboundChannel, StatefulExecResult, TaskError, TaskRegistry,
    TokenExecutor, Variables,
};

const UNSUPPORTED_WAIT: &str = "SUTRA.DISPATCH.WAIT.UNSUPPORTED_CONTEXT";
const UNSUPPORTED_RETRY: &str = "SUTRA.DISPATCH.RETRY.UNSUPPORTED_CONTEXT";

/// A definitions document around `body`.
fn definitions(body: &str) -> String {
    format!(
        r#"<?xml version="1.0"?>
        <bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL"
                          xmlns:q="urn:sutra:q:1.0">
          <bpmn:error id="boom" errorCode="BOOM"/>
          {body}
        </bpmn:definitions>"#
    )
}

/// `S -> inner -> E`, where `inner` is the element with id `Step`.
fn around(process_id: &str, step: &str) -> String {
    definitions(&format!(
        r#"<bpmn:process id="{process_id}">
             <bpmn:startEvent id="S"/>
             {step}
             <bpmn:endEvent id="E"/>
             <bpmn:sequenceFlow id="f1" sourceRef="S" targetRef="Step"/>
             <bpmn:sequenceFlow id="f2" sourceRef="Step" targetRef="E"/>
           </bpmn:process>"#
    ))
}

/// The contents of a scope: `InS -> wait -> InE`, where `wait` is the element with id `W`.
fn scope_body(wait: &str) -> String {
    format!(
        r#"<bpmn:startEvent id="InS"/>
           {wait}
           <bpmn:endEvent id="InE"/>
           <bpmn:sequenceFlow id="i1" sourceRef="InS" targetRef="W"/>
           <bpmn:sequenceFlow id="i2" sourceRef="W" targetRef="InE"/>"#
    )
}

fn registry() -> TaskRegistry {
    TaskRegistry::new()
        .register("work", |_, _| ok_map(&[("responseBody", string("OK"))]))
        .register("fail", |_, _| Err(TaskError::Failed("down".into())))
        .register("raise", |_, _| Err(TaskError::BpmnError("BOOM".into())))
}

fn executor(callees: Vec<ProcessDefinition>) -> TokenExecutor {
    let callees: HashMap<String, Arc<ProcessDefinition>> = callees
        .into_iter()
        .map(|p| (p.id.clone(), Arc::new(p)))
        .collect();
    let mut outbound = OutboundChannelRegistry::new();
    outbound.register(
        &DeploymentId::unresolved(),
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
    TokenExecutor::builder(registry())
        .with_feel()
        .with_outbound_channels(outbound)
        .with_emission_sink(Rc::new(CollectingSink::new()) as Rc<dyn EmissionSink>)
        .with_now_supplier(|| "2026-01-01T00:00:00Z".to_string())
        .with_process_resolver(move |id: &str| Ok(callees.get(id).cloned()))
        .build()
}

async fn run(
    executor: &TokenExecutor,
    bpmn: &str,
    process_id: &str,
) -> Result<StatefulExecResult, ExecError> {
    executor
        .execute_stateful_from(
            &proc(bpmn, process_id),
            vars(&[("e2eId", string("k-1"))]),
            DeploymentId::unresolved(),
            BTreeMap::new(),
            None,
        )
        .await
}

fn expect_failure(outcome: Result<StatefulExecResult, ExecError>, code: &str, case: &str) {
    match outcome {
        Ok(other) => panic!("{case}: expected {code}, got {other:?}"),
        Err(e) => assert_eq!(e.code(), code, "{case}: {e}"),
    }
}

/// Call `callee`, whose only step between its start and end is `wait`.
async fn call_process_with(wait: &str) -> Result<StatefulExecResult, ExecError> {
    let callee = proc(
        &definitions(&format!(
            r#"<bpmn:process id="callee">{}</bpmn:process>"#,
            scope_body(wait)
        )),
        "callee",
    );
    let caller = around(
        "caller",
        r#"<bpmn:callActivity id="Step" calledElement="callee"/>"#,
    );
    run(&executor(vec![callee]), &caller, "caller").await
}

const USER_TASK: &str = r#"<bpmn:userTask id="W"/>"#;
const CONTINUE_REPLY: &str = r#"<bpmn:serviceTask id="W" implementation="${work}">
  <bpmn:extensionElements><q:reply continue="true"/></bpmn:extensionElements>
</bpmn:serviceTask>"#;

#[tokio::test]
async fn a_user_task_inside_a_sub_process_fails_the_instance() {
    let bpmn = around(
        "p1",
        &format!(
            r#"<bpmn:subProcess id="Step">{}</bpmn:subProcess>"#,
            scope_body(USER_TASK)
        ),
    );
    expect_failure(
        run(&executor(vec![]), &bpmn, "p1").await,
        UNSUPPORTED_WAIT,
        "user task in a sub-process",
    );
}

#[tokio::test]
async fn a_wait_in_a_called_process_fails_the_instance() {
    let cases = [
        ("user task", USER_TASK),
        (
            "receive task",
            r#"<bpmn:receiveTask id="W">
                 <bpmn:extensionElements><q:source channel="in" name="m"/></bpmn:extensionElements>
               </bpmn:receiveTask>"#,
        ),
        (
            "message catch",
            r#"<bpmn:intermediateCatchEvent id="W">
                 <bpmn:extensionElements><q:source channel="in" name="m"/></bpmn:extensionElements>
                 <bpmn:messageEventDefinition/>
               </bpmn:intermediateCatchEvent>"#,
        ),
        (
            "timer catch",
            r#"<bpmn:intermediateCatchEvent id="W">
                 <bpmn:timerEventDefinition><bpmn:timeDuration>PT1H</bpmn:timeDuration></bpmn:timerEventDefinition>
               </bpmn:intermediateCatchEvent>"#,
        ),
        (
            "channel call",
            r#"<bpmn:serviceTask id="W" implementation="channel:out">
                 <bpmn:extensionElements><q:alias name="callKey" expression="e2eId"/><q:timeout duration="PT1M"/></bpmn:extensionElements>
               </bpmn:serviceTask>"#,
        ),
        ("continue reply", CONTINUE_REPLY),
    ];
    let mut passed = Vec::new();
    for (case, wait) in cases {
        match call_process_with(wait).await {
            Ok(_) => passed.push(case),
            Err(e) => assert_eq!(e.code(), UNSUPPORTED_WAIT, "{case}: {e}"),
        }
    }
    assert!(passed.is_empty(), "the flow went past the wait: {passed:?}");
}

#[tokio::test]
async fn a_failed_retry_task_in_a_called_process_fails_the_instance() {
    let outcome = call_process_with(
        r#"<bpmn:serviceTask id="W" implementation="${fail}">
             <bpmn:extensionElements><q:retry maxAttempts="3"/></bpmn:extensionElements>
           </bpmn:serviceTask>"#,
    )
    .await;
    expect_failure(outcome, UNSUPPORTED_RETRY, "retry in a called process");
}

#[tokio::test]
async fn a_wait_in_a_transaction_or_event_sub_process_fails_the_instance() {
    let transaction = around(
        "p1",
        &format!(
            r#"<bpmn:transaction id="Step">{}</bpmn:transaction>"#,
            scope_body(USER_TASK)
        ),
    );
    expect_failure(
        run(&executor(vec![]), &transaction, "p1").await,
        UNSUPPORTED_WAIT,
        "transaction",
    );
    let event = around(
        "p1",
        r#"<bpmn:serviceTask id="Step" implementation="${raise}"/>
           <bpmn:subProcess id="Handler" triggeredByEvent="true">
             <bpmn:startEvent id="HS"><bpmn:errorEventDefinition errorRef="boom"/></bpmn:startEvent>
             <bpmn:userTask id="HW"/>
             <bpmn:endEvent id="HE"/>
             <bpmn:sequenceFlow id="h1" sourceRef="HS" targetRef="HW"/>
             <bpmn:sequenceFlow id="h2" sourceRef="HW" targetRef="HE"/>
           </bpmn:subProcess>"#,
    );
    expect_failure(
        run(&executor(vec![]), &event, "p1").await,
        UNSUPPORTED_WAIT,
        "event sub-process",
    );
}

#[tokio::test]
async fn a_transaction_with_an_unanswered_wait_does_not_commit_its_store() {
    let bpmn = definitions(
        r#"<bpmn:process id="p1">
             <bpmn:dataStore id="accounts" name="accounts"/>
             <bpmn:startEvent id="S"/>
             <bpmn:transaction id="Tx">
               <bpmn:dataObject id="doNew" name="updated"/>
               <bpmn:dataStoreReference id="refWrite" dataStoreRef="accounts">
                 <bpmn:extensionElements><q:store key="key" field="balance"/></bpmn:extensionElements>
               </bpmn:dataStoreReference>
               <bpmn:startEvent id="TxS"/>
               <bpmn:serviceTask id="Compute">
                 <bpmn:dataInputAssociation>
                   <bpmn:assignment><bpmn:from>1</bpmn:from><bpmn:to>updated</bpmn:to></bpmn:assignment>
                 </bpmn:dataInputAssociation>
               </bpmn:serviceTask>
               <bpmn:serviceTask id="Persist">
                 <bpmn:dataOutputAssociation>
                   <bpmn:sourceRef>doNew</bpmn:sourceRef>
                   <bpmn:targetRef>refWrite</bpmn:targetRef>
                 </bpmn:dataOutputAssociation>
               </bpmn:serviceTask>
               <bpmn:userTask id="Approve"/>
               <bpmn:endEvent id="TxE"/>
               <bpmn:sequenceFlow id="t0" sourceRef="TxS" targetRef="Compute"/>
               <bpmn:sequenceFlow id="t1" sourceRef="Compute" targetRef="Persist"/>
               <bpmn:sequenceFlow id="t2" sourceRef="Persist" targetRef="Approve"/>
               <bpmn:sequenceFlow id="t3" sourceRef="Approve" targetRef="TxE"/>
             </bpmn:transaction>
             <bpmn:endEvent id="E"/>
             <bpmn:sequenceFlow id="f1" sourceRef="S" targetRef="Tx"/>
             <bpmn:sequenceFlow id="f2" sourceRef="Tx" targetRef="E"/>
           </bpmn:process>"#,
    );
    let store = Rc::new(InMemoryDataStore::new("accounts"));
    let before = fmap(&[("balance", num(100))]);
    store.put("alice", before.clone()).await.unwrap();
    let lookup = Rc::clone(&store);
    let outcome = TokenExecutor::builder(TaskRegistry::new())
        .with_feel()
        .with_data_stores(move |_, name| {
            (name == "accounts").then(|| Rc::clone(&lookup) as Rc<dyn DataStore>)
        })
        .build()
        .execute_stateful_from(
            &proc(&bpmn, "p1"),
            vars(&[("key", string("alice"))]),
            DeploymentId::unresolved(),
            BTreeMap::new(),
            None,
        )
        .await;
    assert_eq!(store.get("alice").await.unwrap(), Some(before));
    expect_failure(outcome, UNSUPPORTED_WAIT, "transaction");
}

#[tokio::test]
async fn an_ad_hoc_sub_process_with_a_user_task_fails_the_instance() {
    let bpmn = around(
        "p1",
        r#"<bpmn:adHocSubProcess id="Step" ordering="Sequential">
             <bpmn:userTask id="W"/>
             <bpmn:serviceTask id="A" implementation="${work}"/>
           </bpmn:adHocSubProcess>"#,
    );
    expect_failure(
        run(&executor(vec![]), &bpmn, "p1").await,
        UNSUPPORTED_WAIT,
        "ad-hoc sub-process",
    );
}

#[tokio::test]
async fn a_continue_reply_inside_a_sub_process_fails_the_instance() {
    let bpmn = around(
        "p1",
        &format!(
            r#"<bpmn:subProcess id="Step">{}</bpmn:subProcess>"#,
            scope_body(CONTINUE_REPLY)
        ),
    );
    expect_failure(
        run(&executor(vec![]), &bpmn, "p1").await,
        UNSUPPORTED_WAIT,
        "continue reply in a sub-process",
    );
}

#[tokio::test]
async fn an_error_that_leaves_the_scope_still_reaches_its_boundary() {
    let bpmn = definitions(
        r#"<bpmn:process id="p1">
             <bpmn:startEvent id="S"/>
             <bpmn:subProcess id="Sub">
               <bpmn:startEvent id="InS"/>
               <bpmn:parallelGateway id="Fork"/>
               <bpmn:userTask id="W"/>
               <bpmn:serviceTask id="Raise" implementation="${raise}"/>
               <bpmn:endEvent id="InE"/>
               <bpmn:endEvent id="InE2"/>
               <bpmn:sequenceFlow id="i1" sourceRef="InS" targetRef="Fork"/>
               <bpmn:sequenceFlow id="i2" sourceRef="Fork" targetRef="W"/>
               <bpmn:sequenceFlow id="i3" sourceRef="Fork" targetRef="Raise"/>
               <bpmn:sequenceFlow id="i4" sourceRef="W" targetRef="InE"/>
               <bpmn:sequenceFlow id="i5" sourceRef="Raise" targetRef="InE2"/>
             </bpmn:subProcess>
             <bpmn:boundaryEvent id="B" attachedToRef="Sub">
               <bpmn:errorEventDefinition errorRef="boom"/>
             </bpmn:boundaryEvent>
             <bpmn:endEvent id="E"/>
             <bpmn:endEvent id="Caught"/>
             <bpmn:sequenceFlow id="f1" sourceRef="S" targetRef="Sub"/>
             <bpmn:sequenceFlow id="f2" sourceRef="Sub" targetRef="E"/>
             <bpmn:sequenceFlow id="f3" sourceRef="B" targetRef="Caught"/>
           </bpmn:process>"#,
    );
    match run(&executor(vec![]), &bpmn, "p1").await.unwrap() {
        StatefulExecResult::Completed { visited_nodes, .. } => {
            assert!(visited_nodes.contains("Caught"));
            assert!(!visited_nodes.contains("E"));
        }
        other => panic!("expected the boundary route, got {other:?}"),
    }
}

#[tokio::test]
async fn a_called_process_without_waits_still_runs() {
    let outcome = call_process_with(r#"<bpmn:serviceTask id="W" implementation="${work}"/>"#).await;
    match outcome.unwrap() {
        StatefulExecResult::Completed { outputs, .. } => {
            let outputs: Variables = outputs;
            assert_eq!(outputs.get("responseBody"), Some(&string("OK")));
        }
        other => panic!("expected completion, got {other:?}"),
    }
}

// ---- waits inside an ad-hoc sub-process and a compensation handler ---------------------------

#[tokio::test]
async fn a_wait_the_flow_does_not_reach_inside_an_ad_hoc_does_not_fail() {
    let choice = format!(
        r#"<bpmn:exclusiveGateway id="G" default="f_G_a"/>
           <bpmn:userTask id="W"/>{}{}{}"#,
        task("a"),
        never_flow("G", "W"),
        flow("G", "a")
    );
    let in_sub = format!(
        r#"<bpmn:subProcess id="Sub">{}{choice}{}</bpmn:subProcess>"#,
        start("InS"),
        flow("InS", "G")
    );
    for (case, body) in [("directly", choice.clone()), ("in a sub-process", in_sub)] {
        let bpmn = definitions(&process_xml(
            "p1",
            &format!(
                "{}{}{}{}",
                start("S"),
                element("adHocSubProcess", "Ah", &body),
                end("E"),
                seq(&["S", "Ah", "E"])
            ),
        ));
        let harness = harness(&bpmn);
        let outcome = harness.run().await;
        assert!(
            matches!(outcome, Ok(StatefulExecResult::Completed { .. })),
            "{case}: {outcome:?}"
        );
        assert_eq!(harness.ran(), ["a"], "{case}");
    }
}

#[tokio::test]
async fn a_wait_in_a_compensation_handler_fails_the_instance() {
    let timer = "<bpmn:timerEventDefinition><bpmn:timeDuration>PT1H</bpmn:timeDuration></bpmn:timerEventDefinition>";
    let message = r#"<bpmn:extensionElements><q:source channel="in" name="m"/></bpmn:extensionElements><bpmn:messageEventDefinition/>"#;
    let cases = [
        ("user task", r#"<bpmn:userTask id="W"/>"#.to_string()),
        (
            "message catch",
            element("intermediateCatchEvent", "W", message),
        ),
        ("timer", element("intermediateCatchEvent", "W", timer)),
        (
            "event gateway",
            format!(
                r#"<bpmn:eventBasedGateway id="W"/>{}{}{}{}"#,
                element("intermediateCatchEvent", "M", message),
                element("intermediateCatchEvent", "T", timer),
                flow("W", "M"),
                flow("W", "T")
            ),
        ),
    ];
    let mut passed = Vec::new();
    for (case, wait) in cases {
        let bpmn = definitions(&process_xml(
            "p1",
            &format!(
                "{}{}{}{wait}{}{}{}{}",
                start("S"),
                task("a"),
                boundary("BC", "a", COMPENSATE),
                flow("BC", "W"),
                throw("Throw", COMPENSATE),
                end("E"),
                seq(&["S", "a", "Throw", "E"])
            ),
        ));
        match harness(&bpmn).run().await {
            Ok(_) => passed.push(case),
            Err(e) => assert_eq!(e.code(), UNSUPPORTED_WAIT, "{case}: {e}"),
        }
    }
    assert!(passed.is_empty(), "the flow went past the wait: {passed:?}");
}

#[tokio::test]
async fn a_continue_reply_in_an_ad_hoc_sub_process_fails_the_instance() {
    let directly = around(
        "p1",
        &format!(r#"<bpmn:adHocSubProcess id="Step">{CONTINUE_REPLY}</bpmn:adHocSubProcess>"#),
    );
    expect_failure(
        run(&executor(vec![]), &directly, "p1").await,
        UNSUPPORTED_WAIT,
        "directly in an ad-hoc sub-process",
    );
    let handler = definitions(&format!(
        r#"<bpmn:process id="p1">
             <bpmn:startEvent id="S"/>
             <bpmn:manualTask id="A"/>
             <bpmn:boundaryEvent id="BC" attachedToRef="A"><bpmn:compensateEventDefinition/></bpmn:boundaryEvent>
             {CONTINUE_REPLY}
             <bpmn:intermediateThrowEvent id="Throw"><bpmn:compensateEventDefinition/></bpmn:intermediateThrowEvent>
             <bpmn:endEvent id="E"/>
             <bpmn:sequenceFlow id="h1" sourceRef="BC" targetRef="W"/>
             <bpmn:sequenceFlow id="f1" sourceRef="S" targetRef="A"/>
             <bpmn:sequenceFlow id="f2" sourceRef="A" targetRef="Throw"/>
             <bpmn:sequenceFlow id="f3" sourceRef="Throw" targetRef="E"/>
           </bpmn:process>"#
    ));
    expect_failure(
        run(&executor(vec![]), &handler, "p1").await,
        UNSUPPORTED_WAIT,
        "on a compensation handler's path",
    );
}

#[tokio::test]
async fn a_wait_reached_in_a_sub_process_of_an_ad_hoc_fails_the_instance() {
    let bpmn = around(
        "p1",
        &format!(
            r#"<bpmn:adHocSubProcess id="Step"><bpmn:subProcess id="Sub">{}</bpmn:subProcess></bpmn:adHocSubProcess>"#,
            scope_body(USER_TASK)
        ),
    );
    expect_failure(
        run(&executor(vec![]), &bpmn, "p1").await,
        UNSUPPORTED_WAIT,
        "a sub-process of an ad-hoc sub-process",
    );
}
