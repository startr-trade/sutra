//! Shared executor-test helpers (each test binary compiles its own copy).
#![allow(dead_code)]

use std::cell::RefCell;
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::rc::Rc;
use std::sync::Arc;

use sutra_bpmn::{BpmnModelLoader, ProcessDefinition, ProcessModule};
use sutra_executor::{
    CollectingSink, CoverageMetricStore, DataStore, DeploymentId, EmissionSink, ExecError,
    InMemoryCoverageStore, InMemoryDataStore, OutboundChannelRegistry, ResolvedOutboundChannel,
    StatefulExecResult, TaskError, TaskRegistry, TokenExecutor, Variables,
};
use sutra_feel::FeelValue;

pub fn load(bpmn: &str) -> ProcessModule {
    BpmnModelLoader::new()
        .load(bpmn.as_bytes())
        .expect("BPMN loads")
}

pub fn proc(bpmn: &str, id: &str) -> ProcessDefinition {
    load(bpmn).process(id).expect("process present").clone()
}

pub fn vars(pairs: &[(&str, FeelValue)]) -> Variables {
    pairs
        .iter()
        .map(|(k, v)| (k.to_string(), v.clone()))
        .collect()
}

pub fn fmap(pairs: &[(&str, FeelValue)]) -> FeelValue {
    FeelValue::Map(
        pairs
            .iter()
            .map(|(k, v)| (k.to_string(), v.clone()))
            .collect::<BTreeMap<String, FeelValue>>(),
    )
}

/// Task output convenience — `Ok(Map.of(...))`.
pub fn ok_map(pairs: &[(&str, FeelValue)]) -> Result<FeelValue, TaskError> {
    Ok(fmap(pairs))
}

pub fn num(n: i64) -> FeelValue {
    FeelValue::from(n)
}

pub fn string(s: &str) -> FeelValue {
    FeelValue::from(s)
}

pub fn boolean(b: bool) -> FeelValue {
    FeelValue::Boolean(b)
}

/// A boolean-variable condition evaluator: `expr` names a variable; true when it is
/// `Boolean(true)`.
pub fn var_truthy_evaluator() -> impl Fn(&str, &Variables) -> Result<bool, sutra_executor::ExecError>
{
    |expr: &str, vars: &Variables| {
        Ok(matches!(
            vars.get(expr.trim()),
            Some(FeelValue::Boolean(true))
        ))
    }
}

// ---- models with nested scopes --------------------------------------------------------------

/// A definitions document around `processes`, with the errors `boom` / `other` (codes `BOOM` /
/// `OTHER`) and the escalations `esc` / `esc2` (codes `ESC` / `ESC2`).
pub fn definitions(processes: &str) -> String {
    format!(
        r#"<?xml version="1.0"?>
        <bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL"
                          xmlns:q="urn:sutra:q:1.0">
          <bpmn:error id="boom" errorCode="BOOM"/>
          <bpmn:error id="other" errorCode="OTHER"/>
          <bpmn:escalation id="esc" escalationCode="ESC"/>
          <bpmn:escalation id="esc2" escalationCode="ESC2"/>
          {processes}
        </bpmn:definitions>"#
    )
}

pub fn process_xml(id: &str, body: &str) -> String {
    format!(r#"<bpmn:process id="{id}">{body}</bpmn:process>"#)
}

/// Sequence flows along `ids`, each named after its two ends.
pub fn seq(ids: &[&str]) -> String {
    ids.windows(2)
        .map(|w| flow(w[0], w[1]))
        .collect::<Vec<_>>()
        .join("")
}

pub fn flow(from: &str, to: &str) -> String {
    format!(r#"<bpmn:sequenceFlow id="f_{from}_{to}" sourceRef="{from}" targetRef="{to}"/>"#)
}

/// A sequence flow taken only when the variable `never` is true; no test sets it.
pub fn never_flow(from: &str, to: &str) -> String {
    format!(
        r#"<bpmn:sequenceFlow id="f_{from}_{to}" sourceRef="{from}" targetRef="{to}"><bpmn:conditionExpression>never</bpmn:conditionExpression></bpmn:sequenceFlow>"#
    )
}

/// A service task whose registered task has its id as name.
pub fn task(id: &str) -> String {
    format!(r#"<bpmn:serviceTask id="{id}" implementation="${{{id}}}"/>"#)
}

pub fn start(id: &str) -> String {
    format!(r#"<bpmn:startEvent id="{id}"/>"#)
}

pub fn end(id: &str) -> String {
    format!(r#"<bpmn:endEvent id="{id}"/>"#)
}

pub fn boundary(id: &str, on: &str, definition: &str) -> String {
    format!(
        r#"<bpmn:boundaryEvent id="{id}" attachedToRef="{on}">{definition}</bpmn:boundaryEvent>"#
    )
}

pub fn error_def(error: &str) -> String {
    format!(r#"<bpmn:errorEventDefinition errorRef="{error}"/>"#)
}

pub fn escalation_def(escalation: &str) -> String {
    format!(r#"<bpmn:escalationEventDefinition escalationRef="{escalation}"/>"#)
}

pub const COMPENSATE: &str = "<bpmn:compensateEventDefinition/>";
pub const CANCEL: &str = "<bpmn:cancelEventDefinition/>";

pub fn throw(id: &str, definition: &str) -> String {
    format!(r#"<bpmn:intermediateThrowEvent id="{id}">{definition}</bpmn:intermediateThrowEvent>"#)
}

pub fn element(tag: &str, id: &str, body: &str) -> String {
    format!(r#"<bpmn:{tag} id="{id}">{body}</bpmn:{tag}>"#)
}

/// A data task writing the FEEL `value` to the key `k` of the store `accounts`. `extra` is added
/// to the `<q:store>`.
pub fn write_task(id: &str, value: &str, extra: &str) -> String {
    format!(
        r#"<bpmn:dataObject id="do_{id}" name="v_{id}"/>
        <bpmn:dataStoreReference id="ref_{id}" dataStoreRef="accounts">
          <bpmn:extensionElements><q:store key="'k'" {extra}/></bpmn:extensionElements>
        </bpmn:dataStoreReference>
        <bpmn:serviceTask id="{id}">
          <bpmn:dataInputAssociation>
            <bpmn:assignment><bpmn:from>{value}</bpmn:from><bpmn:to>v_{id}</bpmn:to></bpmn:assignment>
          </bpmn:dataInputAssociation>
          <bpmn:dataOutputAssociation>
            <bpmn:sourceRef>do_{id}</bpmn:sourceRef><bpmn:targetRef>ref_{id}</bpmn:targetRef>
          </bpmn:dataOutputAssociation>
        </bpmn:serviceTask>"#
    )
}

/// A data task reading the key `k` of the store `accounts` into the variable `var`.
pub fn read_task(id: &str, var: &str) -> String {
    format!(
        r#"<bpmn:dataObject id="do_{id}" name="{var}"/>
        <bpmn:dataStoreReference id="ref_{id}" dataStoreRef="accounts">
          <bpmn:extensionElements><q:store key="'k'"/></bpmn:extensionElements>
        </bpmn:dataStoreReference>
        <bpmn:serviceTask id="{id}">
          <bpmn:dataInputAssociation>
            <bpmn:sourceRef>ref_{id}</bpmn:sourceRef><bpmn:targetRef>do_{id}</bpmn:targetRef>
          </bpmn:dataInputAssociation>
        </bpmn:serviceTask>"#
    )
}

/// An executor for `bpmn` that records what runs.
pub struct Harness {
    pub executor: TokenExecutor,
    pub process: ProcessDefinition,
    /// The names of the registered tasks, in the order they ran.
    pub log: Rc<RefCell<Vec<String>>>,
    pub sink: Rc<CollectingSink>,
    pub store: Rc<InMemoryDataStore>,
}

/// Build a [`Harness`] for the process `p1` of `bpmn`; the other processes can be called. Every
/// `${name}` task is registered and logs its name. Its prefix says what else it does: `raise` and
/// `other` throw the errors `BOOM` and `OTHER`, `done` sets `done`, `emit` answers with the
/// loop's `item` or `loopCounter`.
pub fn harness(bpmn: &str) -> Harness {
    let module = load(bpmn);
    let log: Rc<RefCell<Vec<String>>> = Rc::new(RefCell::new(Vec::new()));
    let mut registry = TaskRegistry::new();
    let names: std::collections::BTreeSet<&str> = bpmn
        .split("implementation=\"${")
        .skip(1)
        .filter_map(|rest| rest.split('}').next())
        .collect();
    for name in names {
        let log = Rc::clone(&log);
        let name = name.to_string();
        registry = registry.register(&name.clone(), move |_, ctx| {
            log.borrow_mut().push(name.clone());
            if name.starts_with("raise") {
                Err(TaskError::BpmnError("BOOM".into()))
            } else if name.starts_with("other") {
                Err(TaskError::BpmnError("OTHER".into()))
            } else if name.starts_with("done") {
                ok_map(&[("done", boolean(true))])
            } else if name.starts_with("emit") {
                let value = ctx
                    .variable("item")
                    .or_else(|| ctx.variable("loopCounter"))
                    .map(sutra_feel::value::canonical_string_of)
                    .unwrap_or_default();
                ok_map(&[("responseBody", string(&value))])
            } else {
                ok_map(&[])
            }
        });
    }
    let callees: HashMap<String, Arc<ProcessDefinition>> = module
        .processes()
        .iter()
        .map(|p| (p.id.clone(), Arc::new(p.clone())))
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
    let sink = Rc::new(CollectingSink::new());
    let store = Rc::new(InMemoryDataStore::new("accounts"));
    let lookup = Rc::clone(&store);
    let executor = TokenExecutor::builder(registry)
        .with_feel()
        .with_outbound_channels(outbound)
        .with_emission_sink(Rc::clone(&sink) as Rc<dyn EmissionSink>)
        .with_now_supplier(|| "2026-01-01T00:00:00Z".to_string())
        .with_process_resolver(move |id: &str| Ok(callees.get(id).cloned()))
        .with_coverage_metric_store(
            Rc::new(InMemoryCoverageStore::new()) as Rc<dyn CoverageMetricStore>
        )
        .with_data_stores(move |_, name| {
            (name == "accounts").then(|| Rc::clone(&lookup) as Rc<dyn DataStore>)
        })
        .build();
    Harness {
        executor,
        process: module.process("p1").expect("process p1").clone(),
        log,
        sink,
        store,
    }
}

impl Harness {
    pub async fn run_with(&self, variables: Variables) -> Result<StatefulExecResult, ExecError> {
        self.executor
            .execute_stateful_from(
                &self.process,
                variables,
                DeploymentId::unresolved(),
                BTreeMap::new(),
                None,
            )
            .await
    }

    pub async fn run(&self) -> Result<StatefulExecResult, ExecError> {
        self.run_with(vars(&[("never", boolean(false))])).await
    }

    /// Run to the end; the variables and the visited nodes.
    pub async fn complete(&self) -> (Variables, BTreeSet<String>) {
        match self.run().await {
            Ok(StatefulExecResult::Completed {
                outputs,
                visited_nodes,
                ..
            }) => (outputs, visited_nodes.into_iter().collect()),
            other => panic!("expected completion, got {other:?} after {:?}", self.ran()),
        }
    }

    pub async fn fails_with(&self, code: &str) {
        match self.run().await {
            Ok(other) => panic!("expected {code}, got {other:?}"),
            Err(e) => assert_eq!(e.code(), code, "{e}"),
        }
    }

    pub fn ran(&self) -> Vec<String> {
        self.log.borrow().clone()
    }
}
