//! The BPMN data store and transaction sub-processes: data-task read/assign/write, task I/O
//! scoping, fail-closed data associations, optimistic-concurrency revision conflicts, and
//! transaction commit/rollback with compensation.

use std::cell::RefCell;
use std::collections::HashMap;
use std::rc::Rc;

use crate::common::*;
use async_trait::async_trait;
use bigdecimal::BigDecimal;
use sutra_bpmn::model::{Assignment, StoreRead, StoreWrite};
use sutra_bpmn::Node;
use sutra_executor::executor::{feel_condition_evaluator, feel_value_evaluator};
use sutra_executor::{
    DataStore, DataStoreTx, InMemoryDataStore, StoreError, TaskRegistry, TokenExecutor,
};
use sutra_feel::FeelValue;

fn account(balance: i64, frozen: bool) -> FeelValue {
    fmap(&[
        ("balance", FeelValue::Number(BigDecimal::from(balance))),
        ("frozen", boolean(frozen)),
    ])
}

// ---- DataTaskTest ------------------------------------------------------------------

const DATA_TASK_BPMN: &str = r#"<?xml version="1.0"?>
    <bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL"
                      xmlns:q="urn:sutra:q:1.0">
      <bpmn:process id="transfer">
        <bpmn:dataObject id="doFromAccount" name="fromAccount"/>
        <bpmn:dataObject id="doNewBal" name="newBal"/>
        <bpmn:dataStore id="accounts" name="accounts"/>
        <bpmn:dataStoreReference id="refFromRead" dataStoreRef="accounts">
          <bpmn:extensionElements><q:store key="fromId" forUpdate="true"/></bpmn:extensionElements>
        </bpmn:dataStoreReference>
        <bpmn:dataStoreReference id="refFromWrite" dataStoreRef="accounts">
          <bpmn:extensionElements><q:store key="fromId" field="balance"/></bpmn:extensionElements>
        </bpmn:dataStoreReference>
        <bpmn:startEvent id="S"/>
        <bpmn:serviceTask id="LoadFrom" name="Load payer">
          <bpmn:dataInputAssociation>
            <bpmn:sourceRef>refFromRead</bpmn:sourceRef>
            <bpmn:targetRef>doFromAccount</bpmn:targetRef>
          </bpmn:dataInputAssociation>
        </bpmn:serviceTask>
        <bpmn:serviceTask id="Compute" name="Compute new balance">
          <bpmn:dataInputAssociation>
            <bpmn:assignment><bpmn:from>fromAccount.balance - amount</bpmn:from><bpmn:to>newBal</bpmn:to></bpmn:assignment>
          </bpmn:dataInputAssociation>
        </bpmn:serviceTask>
        <bpmn:serviceTask id="Persist" name="Persist">
          <bpmn:dataOutputAssociation>
            <bpmn:sourceRef>doNewBal</bpmn:sourceRef>
            <bpmn:targetRef>refFromWrite</bpmn:targetRef>
          </bpmn:dataOutputAssociation>
        </bpmn:serviceTask>
        <bpmn:endEvent id="E"/>
        <bpmn:sequenceFlow id="f1" sourceRef="S" targetRef="LoadFrom"/>
        <bpmn:sequenceFlow id="f2" sourceRef="LoadFrom" targetRef="Compute"/>
        <bpmn:sequenceFlow id="f3" sourceRef="Compute" targetRef="Persist"/>
        <bpmn:sequenceFlow id="f4" sourceRef="Persist" targetRef="E"/>
      </bpmn:process>
    </bpmn:definitions>"#;

#[test]
fn no_impl_service_tasks_with_data_ops_parse_to_data_tasks() {
    let process = proc(DATA_TASK_BPMN, "transfer");

    match process.node("LoadFrom").unwrap() {
        Node::DataTask { data_mapping, .. } => {
            assert_eq!(
                data_mapping.store_reads,
                vec![StoreRead {
                    store: "accounts".to_string(),
                    key_expression: "fromId".to_string(),
                    for_update: true,
                    target_var: "fromAccount".to_string(),
                    query: None,
                }]
            );
            assert!(data_mapping.assignments.is_empty());
        }
        other => panic!("expected DataTask, got {other:?}"),
    }
    match process.node("Compute").unwrap() {
        Node::DataTask { data_mapping, .. } => assert_eq!(
            data_mapping.assignments,
            vec![Assignment {
                expression: "fromAccount.balance - amount".to_string(),
                target_var: "newBal".to_string(),
            }]
        ),
        other => panic!("expected DataTask, got {other:?}"),
    }
    match process.node("Persist").unwrap() {
        Node::DataTask { data_mapping, .. } => assert_eq!(
            data_mapping.store_writes,
            vec![StoreWrite {
                store: "accounts".to_string(),
                key_expression: "fromId".to_string(),
                field: Some("balance".to_string()),
                value_var: "newBal".to_string(),
                expect_unchanged: false,
                expect_absent: false,
                delete: false,
            }]
        ),
        other => panic!("expected DataTask, got {other:?}"),
    }
}

#[tokio::test]
async fn data_task_reads_assigns_and_writes_the_store() {
    let process = proc(DATA_TASK_BPMN, "transfer");

    let accounts = Rc::new(InMemoryDataStore::new("accounts"));
    accounts.put("alice", account(100, false)).await.unwrap();
    let lookup = Rc::clone(&accounts);

    let result = TokenExecutor::builder(TaskRegistry::new())
        .with_value_evaluator(feel_value_evaluator())
        .with_data_stores(move |_, name| {
            (name == "accounts").then(|| Rc::clone(&lookup) as Rc<dyn DataStore>)
        })
        .build()
        .execute_sync(
            &process,
            vars(&[("fromId", string("alice")), ("amount", num(30))]),
        )
        .await
        .unwrap();

    // Compute wrote newBal = 100 - 30 into the process scope.
    assert_eq!(
        result.output("newBal"),
        Some(&FeelValue::Number(BigDecimal::from(70)))
    );

    // Persist wrote it back into ONLY the balance field; frozen is preserved.
    let alice = accounts.get("alice").await.unwrap().expect("alice present");
    let FeelValue::Map(alice) = alice else {
        panic!("expected map, got {alice:?}")
    };
    assert_eq!(alice.get("balance"), Some(&FeelValue::Number(70.into())));
    assert_eq!(alice.get("frozen"), Some(&boolean(false)));
}

/// One data task that reads, assigns twice and writes: each operation evaluates against the
/// variables as the previous operation left them (the read feeds the first assignment, the first
/// assignment feeds the second, and both the write's key and its value come from assignments
/// made in the same task).
const ONE_TASK_CHAIN_BPMN: &str = r#"<?xml version="1.0"?>
    <bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL"
                      xmlns:q="urn:sutra:q:1.0">
      <bpmn:process id="chain">
        <bpmn:dataObject id="doFrom" name="fromAccount"/>
        <bpmn:dataObject id="doDoubled" name="doubled"/>
        <bpmn:dataStore id="accounts" name="accounts"/>
        <bpmn:dataStoreReference id="refRead" dataStoreRef="accounts">
          <bpmn:extensionElements><q:store key="fromId"/></bpmn:extensionElements>
        </bpmn:dataStoreReference>
        <bpmn:dataStoreReference id="refWrite" dataStoreRef="accounts">
          <bpmn:extensionElements><q:store key="dest"/></bpmn:extensionElements>
        </bpmn:dataStoreReference>
        <bpmn:startEvent id="S"/>
        <bpmn:serviceTask id="Chain">
          <bpmn:dataInputAssociation>
            <bpmn:sourceRef>refRead</bpmn:sourceRef>
            <bpmn:targetRef>doFrom</bpmn:targetRef>
          </bpmn:dataInputAssociation>
          <bpmn:dataInputAssociation>
            <bpmn:assignment><bpmn:from>fromAccount.balance + 1</bpmn:from><bpmn:to>bumped</bpmn:to></bpmn:assignment>
            <bpmn:assignment><bpmn:from>bumped * 2</bpmn:from><bpmn:to>doubled</bpmn:to></bpmn:assignment>
            <bpmn:assignment><bpmn:from>fromId + "-copy"</bpmn:from><bpmn:to>dest</bpmn:to></bpmn:assignment>
          </bpmn:dataInputAssociation>
          <bpmn:dataOutputAssociation>
            <bpmn:sourceRef>doDoubled</bpmn:sourceRef>
            <bpmn:targetRef>refWrite</bpmn:targetRef>
          </bpmn:dataOutputAssociation>
        </bpmn:serviceTask>
        <bpmn:endEvent id="E"/>
        <bpmn:sequenceFlow id="f1" sourceRef="S" targetRef="Chain"/>
        <bpmn:sequenceFlow id="f2" sourceRef="Chain" targetRef="E"/>
      </bpmn:process>
    </bpmn:definitions>"#;

#[tokio::test]
async fn each_data_task_operation_sees_what_the_previous_one_bound() {
    let process = proc(ONE_TASK_CHAIN_BPMN, "chain");
    match process.node("Chain").unwrap() {
        Node::DataTask { data_mapping, .. } => {
            assert_eq!(data_mapping.store_reads.len(), 1);
            assert_eq!(data_mapping.assignments.len(), 3);
            assert_eq!(data_mapping.store_writes.len(), 1);
        }
        other => panic!("expected one DataTask carrying every operation, got {other:?}"),
    }

    let accounts = Rc::new(InMemoryDataStore::new("accounts"));
    accounts.put("alice", account(100, false)).await.unwrap();
    let lookup = Rc::clone(&accounts);
    let result = TokenExecutor::builder(TaskRegistry::new())
        .with_value_evaluator(feel_value_evaluator())
        .with_data_stores(move |_, name| {
            (name == "accounts").then(|| Rc::clone(&lookup) as Rc<dyn DataStore>)
        })
        .build()
        .execute_sync(&process, vars(&[("fromId", string("alice"))]))
        .await
        .unwrap();

    assert_eq!(result.output("bumped"), Some(&num(101)));
    assert_eq!(result.output("doubled"), Some(&num(202)));
    assert_eq!(result.output("dest"), Some(&string("alice-copy")));
    // The write's key and value were both bound earlier in the same task.
    assert_eq!(
        accounts.get("alice-copy").await.unwrap(),
        Some(num(202)),
        "the write saw the assignments made before it in the same task"
    );
}

// ---- DataMappingTest ------------------------------------------------------------------

#[tokio::test]
async fn scoped_task_sees_only_mapped_input_and_writes_only_mapped_output() {
    let bpmn = r#"<?xml version="1.0"?>
        <bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL">
          <bpmn:process id="p1">
            <bpmn:dataObject id="doA" name="a"/>
            <bpmn:dataObject id="doReport" name="report"/>
            <bpmn:startEvent id="S"/>
            <bpmn:serviceTask id="Seed" implementation="${seed}"/>
            <bpmn:serviceTask id="Scoped" implementation="${scoped}">
              <bpmn:dataInputAssociation><bpmn:sourceRef>doA</bpmn:sourceRef></bpmn:dataInputAssociation>
              <bpmn:dataOutputAssociation><bpmn:targetRef>doReport</bpmn:targetRef></bpmn:dataOutputAssociation>
            </bpmn:serviceTask>
            <bpmn:endEvent id="E"/>
            <bpmn:sequenceFlow id="f1" sourceRef="S" targetRef="Seed"/>
            <bpmn:sequenceFlow id="f2" sourceRef="Seed" targetRef="Scoped"/>
            <bpmn:sequenceFlow id="f3" sourceRef="Scoped" targetRef="E"/>
          </bpmn:process>
        </bpmn:definitions>"#;
    let process = proc(bpmn, "p1");
    match process.node("Scoped").unwrap() {
        Node::ServiceTask { data_mapping, .. } => {
            assert_eq!(data_mapping.inputs, vec!["a"]);
            assert_eq!(data_mapping.outputs, vec!["report"]);
        }
        other => panic!("expected ServiceTask, got {other:?}"),
    }

    let registry = TaskRegistry::new()
        .register("seed", |_, _| {
            ok_map(&[("a", string("visible")), ("b", string("hidden"))])
        })
        .register("scoped", |_, ctx| {
            let a = ctx
                .variable("a")
                .map(sutra_feel::value::canonical_string_of)
                .unwrap_or_else(|| "MISSING".to_string());
            let b = ctx
                .variable("b")
                .map(sutra_feel::value::canonical_string_of)
                .unwrap_or_else(|| "MISSING".to_string());
            ok_map(&[
                ("report", string(&format!("a={a};b={b}"))),
                ("extra", string("should-be-dropped")),
            ])
        });
    let result = TokenExecutor::builder(registry)
        .build()
        .execute_sync(&process, vars(&[]))
        .await
        .unwrap();

    // The scoped task saw 'a' but NOT 'b'.
    assert_eq!(
        result.output("report"),
        Some(&string("a=visible;b=MISSING"))
    );
    // Its un-mapped output key was dropped.
    assert_eq!(result.output("extra"), None);
    // The shared 'a'/'b' set by Seed are untouched.
    assert_eq!(result.output("a"), Some(&string("visible")));
    assert_eq!(result.output("b"), Some(&string("hidden")));
}

#[tokio::test]
async fn association_free_task_keeps_shared_scope() {
    let bpmn = r#"<?xml version="1.0"?>
        <bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL">
          <bpmn:process id="p1">
            <bpmn:startEvent id="S"/>
            <bpmn:serviceTask id="Seed" implementation="${seed}"/>
            <bpmn:serviceTask id="Plain" implementation="${plain}"/>
            <bpmn:endEvent id="E"/>
            <bpmn:sequenceFlow id="f1" sourceRef="S" targetRef="Seed"/>
            <bpmn:sequenceFlow id="f2" sourceRef="Seed" targetRef="Plain"/>
            <bpmn:sequenceFlow id="f3" sourceRef="Plain" targetRef="E"/>
          </bpmn:process>
        </bpmn:definitions>"#;
    let process = proc(bpmn, "p1");
    match process.node("Plain").unwrap() {
        Node::ServiceTask { data_mapping, .. } => assert!(data_mapping.is_empty()),
        other => panic!("expected ServiceTask, got {other:?}"),
    }

    let registry = TaskRegistry::new()
        .register("seed", |_, _| ok_map(&[("shared", string("yes"))]))
        .register("plain", |_, ctx| {
            let saw = ctx
                .variable("shared")
                .map(sutra_feel::value::canonical_string_of)
                .unwrap_or_else(|| "MISSING".to_string());
            ok_map(&[("sawShared", string(&saw)), ("anyKey", string("kept"))])
        });
    let result = TokenExecutor::builder(registry)
        .build()
        .execute_sync(&process, vars(&[]))
        .await
        .unwrap();

    assert_eq!(result.output("sawShared"), Some(&string("yes")));
    assert_eq!(result.output("anyKey"), Some(&string("kept")));
}

#[test]
fn data_association_on_script_task_fails_closed() {
    let bpmn = r#"<?xml version="1.0"?>
        <bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL">
          <bpmn:process id="p1">
            <bpmn:dataObject id="doA" name="a"/>
            <bpmn:startEvent id="S"/>
            <bpmn:scriptTask id="Sc">
              <bpmn:script>derive.hbs</bpmn:script>
              <bpmn:dataInputAssociation><bpmn:sourceRef>doA</bpmn:sourceRef></bpmn:dataInputAssociation>
            </bpmn:scriptTask>
            <bpmn:endEvent id="E"/>
            <bpmn:sequenceFlow id="f1" sourceRef="S" targetRef="Sc"/>
            <bpmn:sequenceFlow id="f2" sourceRef="Sc" targetRef="E"/>
          </bpmn:process>
        </bpmn:definitions>"#;
    let e = sutra_bpmn::BpmnModelLoader::new()
        .load(bpmn.as_bytes())
        .unwrap_err();
    assert_eq!(
        e.code,
        sutra_bpmn::codes::PARSE_DATA_ASSOCIATION_UNSUPPORTED
    );
}

#[test]
fn transformation_in_data_association_fails_closed() {
    let bpmn = r#"<?xml version="1.0"?>
        <bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL">
          <bpmn:process id="p1">
            <bpmn:dataObject id="doA" name="a"/>
            <bpmn:startEvent id="S"/>
            <bpmn:serviceTask id="Scoped" implementation="${scoped}">
              <bpmn:dataInputAssociation>
                <bpmn:sourceRef>doA</bpmn:sourceRef>
                <bpmn:transformation>y</bpmn:transformation>
              </bpmn:dataInputAssociation>
            </bpmn:serviceTask>
            <bpmn:endEvent id="E"/>
            <bpmn:sequenceFlow id="f1" sourceRef="S" targetRef="Scoped"/>
            <bpmn:sequenceFlow id="f2" sourceRef="Scoped" targetRef="E"/>
          </bpmn:process>
        </bpmn:definitions>"#;
    let e = sutra_bpmn::BpmnModelLoader::new()
        .load(bpmn.as_bytes())
        .unwrap_err();
    assert_eq!(
        e.code,
        sutra_bpmn::codes::PARSE_DATA_ASSOCIATION_UNSUPPORTED
    );
}

// ---- DataTaskOptimisticConcurrencyTest -----------------------------------------------

const CAS_BPMN: &str = r#"<?xml version="1.0"?>
    <bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL"
                      xmlns:q="urn:sutra:q:1.0">
      <bpmn:process id="cas">
        <bpmn:dataStore id="accounts" name="accounts"/>
        <bpmn:startEvent id="S"/>
        <bpmn:dataObject id="doVal" name="val"/>
        <bpmn:dataStoreReference id="refRead" dataStoreRef="accounts">
          <bpmn:extensionElements><q:store key="'k'"/></bpmn:extensionElements>
        </bpmn:dataStoreReference>
        <bpmn:dataStoreReference id="refWrite" dataStoreRef="accounts">
          <bpmn:extensionElements><q:store key="'k'" expect="unchanged"/></bpmn:extensionElements>
        </bpmn:dataStoreReference>
        <bpmn:serviceTask id="Rw">
          <bpmn:dataInputAssociation>
            <bpmn:sourceRef>refRead</bpmn:sourceRef><bpmn:targetRef>doVal</bpmn:targetRef>
          </bpmn:dataInputAssociation>
          <bpmn:dataOutputAssociation>
            <bpmn:sourceRef>doVal</bpmn:sourceRef><bpmn:targetRef>refWrite</bpmn:targetRef>
          </bpmn:dataOutputAssociation>
        </bpmn:serviceTask>
        <bpmn:endEvent id="E"/>
        <bpmn:sequenceFlow id="f1" sourceRef="S" targetRef="Rw"/>
        <bpmn:sequenceFlow id="f2" sourceRef="Rw" targetRef="E"/>
      </bpmn:process>
    </bpmn:definitions>"#;

/// A rev-tracking store double; `bump_after_read` simulates a concurrent writer bumping the
/// revision between this instance's read and its compare-and-set write.
struct RevStore {
    data: RefCell<HashMap<String, FeelValue>>,
    rev: RefCell<i64>,
    bump_after_read: RefCell<bool>,
}

impl RevStore {
    fn new(rev: i64, bump_after_read: bool) -> RevStore {
        RevStore {
            data: RefCell::new(HashMap::new()),
            rev: RefCell::new(rev),
            bump_after_read: RefCell::new(bump_after_read),
        }
    }
}

#[async_trait(?Send)]
impl DataStore for RevStore {
    fn name(&self) -> &str {
        "accounts"
    }
    async fn get(&self, key: &str) -> Result<Option<FeelValue>, StoreError> {
        Ok(self.data.borrow().get(key).cloned())
    }
    async fn put(&self, key: &str, value: FeelValue) -> Result<(), StoreError> {
        self.data.borrow_mut().insert(key.to_string(), value);
        *self.rev.borrow_mut() += 1;
        Ok(())
    }
    async fn delete(&self, key: &str) -> Result<(), StoreError> {
        self.data.borrow_mut().remove(key);
        Ok(())
    }
    async fn revision(&self, _key: &str) -> Result<i64, StoreError> {
        let r = *self.rev.borrow();
        if *self.bump_after_read.borrow() {
            *self.rev.borrow_mut() += 1; // concurrent writer wins the race
            *self.bump_after_read.borrow_mut() = false;
        }
        Ok(r)
    }
    async fn put_if_revision(
        &self,
        key: &str,
        value: FeelValue,
        expected_rev: i64,
    ) -> Result<bool, StoreError> {
        if expected_rev != *self.rev.borrow() {
            return Ok(false); // stale — a concurrent write bumped the revision
        }
        self.data.borrow_mut().insert(key.to_string(), value);
        *self.rev.borrow_mut() += 1;
        Ok(true)
    }
    async fn begin(&self) -> Result<Option<Rc<dyn DataStoreTx>>, StoreError> {
        Ok(None) // autocommit test double
    }
}

async fn run_cas(
    store: Rc<RevStore>,
) -> Result<sutra_executor::ExecResult, sutra_executor::ExecError> {
    let process = proc(CAS_BPMN, "cas");
    let lookup = Rc::clone(&store);
    TokenExecutor::builder(TaskRegistry::new())
        .with_feel()
        .with_data_stores(move |_, name| {
            (name == "accounts").then(|| Rc::clone(&lookup) as Rc<dyn DataStore>)
        })
        .build()
        .execute_sync(&process, vars(&[]))
        .await
}

#[tokio::test]
async fn stale_revision_conflicts() {
    let store = Rc::new(RevStore::new(1, true));
    store
        .data
        .borrow_mut()
        .insert("k".to_string(), string("v0"));

    let e = run_cas(Rc::clone(&store)).await.unwrap_err();
    assert_eq!(e.code(), "SUTRA.RUNTIME.DATASTORE.CONFLICT");
    assert_eq!(
        store.data.borrow().get("k"),
        Some(&string("v0")),
        "the conflicting write never landed"
    );
}

#[tokio::test]
async fn unchanged_revision_writes_normally() {
    let store = Rc::new(RevStore::new(1, false));
    store
        .data
        .borrow_mut()
        .insert("k".to_string(), string("v0"));

    let result = run_cas(Rc::clone(&store)).await.unwrap();
    assert!(result.visited_nodes.contains("E"));
    assert_eq!(store.data.borrow().get("k"), Some(&string("v0")));
}

// ---- TransactionSubProcessTest ----------------------------------------------------------

const TX_BPMN: &str = r#"<?xml version="1.0"?>
    <bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL"
                      xmlns:q="urn:sutra:q:1.0">
      <bpmn:process id="transfer">
        <bpmn:dataStore id="accounts" name="accounts"/>
        <bpmn:startEvent id="S"/>
        <bpmn:transaction id="Tx" name="Transfer">
          <bpmn:dataObject id="doFromAccount" name="fromAccount"/>
          <bpmn:dataObject id="doNewFrom" name="newFrom"/>
          <bpmn:dataStoreReference id="refRead" dataStoreRef="accounts">
            <bpmn:extensionElements><q:store key="fromId" forUpdate="true"/></bpmn:extensionElements>
          </bpmn:dataStoreReference>
          <bpmn:dataStoreReference id="refWrite" dataStoreRef="accounts">
            <bpmn:extensionElements><q:store key="fromId" field="balance"/></bpmn:extensionElements>
          </bpmn:dataStoreReference>
          <bpmn:startEvent id="TxS"/>
          <bpmn:serviceTask id="LoadFrom" name="Load payer">
            <bpmn:dataInputAssociation>
              <bpmn:sourceRef>refRead</bpmn:sourceRef>
              <bpmn:targetRef>doFromAccount</bpmn:targetRef>
            </bpmn:dataInputAssociation>
          </bpmn:serviceTask>
          <bpmn:exclusiveGateway id="Valid" default="tf2"/>
          <bpmn:serviceTask id="Compute" name="Compute new balance">
            <bpmn:dataInputAssociation>
              <bpmn:assignment><bpmn:from>fromAccount.balance - amount</bpmn:from><bpmn:to>newFrom</bpmn:to></bpmn:assignment>
            </bpmn:dataInputAssociation>
          </bpmn:serviceTask>
          <bpmn:serviceTask id="Persist" name="Persist">
            <bpmn:dataOutputAssociation>
              <bpmn:sourceRef>doNewFrom</bpmn:sourceRef>
              <bpmn:targetRef>refWrite</bpmn:targetRef>
            </bpmn:dataOutputAssociation>
          </bpmn:serviceTask>
          <bpmn:endEvent id="TxEnd"/>
          <bpmn:endEvent id="TxCancel"><bpmn:cancelEventDefinition/></bpmn:endEvent>
          <bpmn:sequenceFlow id="tf0" sourceRef="TxS" targetRef="LoadFrom"/>
          <bpmn:sequenceFlow id="tf1" sourceRef="LoadFrom" targetRef="Valid"/>
          <bpmn:sequenceFlow id="tf2" sourceRef="Valid" targetRef="Compute"/>
          <bpmn:sequenceFlow id="tf3" sourceRef="Valid" targetRef="TxCancel">
            <bpmn:conditionExpression>fromAccount.balance &lt; amount</bpmn:conditionExpression>
          </bpmn:sequenceFlow>
          <bpmn:sequenceFlow id="tf4" sourceRef="Compute" targetRef="Persist"/>
          <bpmn:sequenceFlow id="tf5" sourceRef="Persist" targetRef="TxEnd"/>
        </bpmn:transaction>
        <bpmn:boundaryEvent id="TxCancelBoundary" attachedToRef="Tx"><bpmn:cancelEventDefinition/></bpmn:boundaryEvent>
        <bpmn:endEvent id="Done"/>
        <bpmn:endEvent id="Rejected"/>
        <bpmn:sequenceFlow id="f1" sourceRef="S" targetRef="Tx"/>
        <bpmn:sequenceFlow id="f2" sourceRef="Tx" targetRef="Done"/>
        <bpmn:sequenceFlow id="f3" sourceRef="TxCancelBoundary" targetRef="Rejected"/>
      </bpmn:process>
    </bpmn:definitions>"#;

async fn seeded_store() -> Rc<InMemoryDataStore> {
    let store = Rc::new(InMemoryDataStore::new("accounts"));
    store.put("alice", account(100, false)).await.unwrap();
    store
}

async fn balance_of(store: &InMemoryDataStore, key: &str) -> BigDecimal {
    match store.get(key).await.unwrap() {
        Some(FeelValue::Map(m)) => match m.get("balance") {
            Some(FeelValue::Number(n)) => n.clone(),
            other => panic!("expected number balance, got {other:?}"),
        },
        other => panic!("expected map account, got {other:?}"),
    }
}

async fn run_tx(store: Rc<InMemoryDataStore>, amount: i64) -> sutra_executor::ExecResult {
    let process = proc(TX_BPMN, "transfer");
    let lookup = Rc::clone(&store);
    TokenExecutor::builder(TaskRegistry::new())
        .with_feel()
        .with_data_stores(move |_, name| {
            (name == "accounts").then(|| Rc::clone(&lookup) as Rc<dyn DataStore>)
        })
        .build()
        .execute_sync(
            &process,
            vars(&[("fromId", string("alice")), ("amount", num(amount))]),
        )
        .await
        .unwrap()
}

#[tokio::test]
async fn valid_transfer_commits_the_debit() {
    let store = seeded_store().await;
    let result = run_tx(Rc::clone(&store), 30).await;

    assert!(result.visited_nodes.contains("Done"));
    assert!(!result.visited_nodes.contains("Rejected"));
    assert_eq!(balance_of(&store, "alice").await, BigDecimal::from(70)); // committed
}

#[tokio::test]
async fn insufficient_funds_rolls_back_and_routes_cancel_boundary() {
    let store = seeded_store().await;
    let result = run_tx(Rc::clone(&store), 1000).await;

    assert!(result.visited_nodes.contains("Rejected"));
    assert!(!result.visited_nodes.contains("Done"));
    assert_eq!(balance_of(&store, "alice").await, BigDecimal::from(100)); // rolled back
}

// ---- TransactionCompensationTest --------------------------------------------------------

const TX_COMP_BPMN: &str = r#"<?xml version="1.0"?>
    <bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL">
      <bpmn:process id="txcomp">
        <bpmn:startEvent id="S"/>
        <bpmn:transaction id="Tx" name="Reserve">
          <bpmn:startEvent id="TxS"/>
          <bpmn:serviceTask id="Book" implementation="${book}"/>
          <bpmn:boundaryEvent id="BookComp" attachedToRef="Book">
            <bpmn:compensateEventDefinition/>
          </bpmn:boundaryEvent>
          <bpmn:serviceTask id="UndoBook" implementation="${undoBook}"/>
          <bpmn:exclusiveGateway id="Check" default="tf-ok"/>
          <bpmn:endEvent id="TxEnd"/>
          <bpmn:endEvent id="TxCancel"><bpmn:cancelEventDefinition/></bpmn:endEvent>
          <bpmn:sequenceFlow id="tf0" sourceRef="TxS" targetRef="Book"/>
          <bpmn:sequenceFlow id="tf1" sourceRef="Book" targetRef="Check"/>
          <bpmn:sequenceFlow id="tf-ok" sourceRef="Check" targetRef="TxEnd"/>
          <bpmn:sequenceFlow id="tf-cancel" sourceRef="Check" targetRef="TxCancel">
            <bpmn:conditionExpression>overLimit</bpmn:conditionExpression>
          </bpmn:sequenceFlow>
          <bpmn:sequenceFlow id="tf-comp" sourceRef="BookComp" targetRef="UndoBook"/>
        </bpmn:transaction>
        <bpmn:boundaryEvent id="TxCancelBoundary" attachedToRef="Tx"><bpmn:cancelEventDefinition/></bpmn:boundaryEvent>
        <bpmn:endEvent id="Done"/>
        <bpmn:endEvent id="Rejected"/>
        <bpmn:sequenceFlow id="f1" sourceRef="S" targetRef="Tx"/>
        <bpmn:sequenceFlow id="f2" sourceRef="Tx" targetRef="Done"/>
        <bpmn:sequenceFlow id="f3" sourceRef="TxCancelBoundary" targetRef="Rejected"/>
      </bpmn:process>
    </bpmn:definitions>"#;

async fn run_comp(
    effects: Rc<RefCell<Vec<&'static str>>>,
    over_limit: bool,
) -> sutra_executor::ExecResult {
    let process = proc(TX_COMP_BPMN, "txcomp");
    let (eb, eu) = (Rc::clone(&effects), Rc::clone(&effects));
    let registry = TaskRegistry::new()
        .register("book", move |_, _| {
            eb.borrow_mut().push("book");
            ok_map(&[("booked", boolean(true))])
        })
        .register("undoBook", move |_, _| {
            eu.borrow_mut().push("undoBook");
            ok_map(&[])
        });
    TokenExecutor::builder(registry)
        .with_condition_evaluator(feel_condition_evaluator())
        .build()
        .execute_sync(&process, vars(&[("overLimit", boolean(over_limit))]))
        .await
        .unwrap()
}

#[tokio::test]
async fn cancel_compensates_the_completed_booking() {
    let effects = Rc::new(RefCell::new(Vec::new()));
    let result = run_comp(Rc::clone(&effects), true).await;

    assert!(result.visited_nodes.contains("Rejected"));
    assert!(!result.visited_nodes.contains("Done"));
    assert_eq!(effects.borrow().as_slice(), &["book", "undoBook"]);
}

#[tokio::test]
async fn commit_does_not_compensate() {
    let effects = Rc::new(RefCell::new(Vec::new()));
    let result = run_comp(Rc::clone(&effects), false).await;

    assert!(result.visited_nodes.contains("Done"));
    assert!(!result.visited_nodes.contains("Rejected"));
    assert_eq!(effects.borrow().as_slice(), &["book"]);
}

// ---- a coded store refusal keeps its code ----------------------------------------------

/// A store whose every operation is refused with a stable code, the way a dialect store refuses
/// first use after an applied migration script was edited.
struct RefusedStore;

const CHECKSUM_CODE: &str = "SUTRA.RUNTIME.DATASTORE.MIGRATION_CHECKSUM";

fn refused() -> StoreError {
    StoreError::with_code(
        CHECKSUM_CODE,
        "data store 'accounts': migration 'V1__init.sql' (version 1) was applied with checksum \
         aa but now has checksum bb",
    )
}

#[async_trait(?Send)]
impl DataStore for RefusedStore {
    fn name(&self) -> &str {
        "accounts"
    }
    async fn get(&self, _key: &str) -> Result<Option<FeelValue>, StoreError> {
        Err(refused())
    }
    async fn put(&self, _key: &str, _value: FeelValue) -> Result<(), StoreError> {
        Err(refused())
    }
    async fn delete(&self, _key: &str) -> Result<(), StoreError> {
        Err(refused())
    }
    async fn revision(&self, _key: &str) -> Result<i64, StoreError> {
        Err(refused())
    }
    async fn put_if_revision(
        &self,
        _key: &str,
        _value: FeelValue,
        _expected_rev: i64,
    ) -> Result<bool, StoreError> {
        Err(refused())
    }
    async fn begin(&self) -> Result<Option<Rc<dyn DataStoreTx>>, StoreError> {
        Err(refused())
    }
}

#[tokio::test]
async fn a_coded_store_refusal_fails_the_task_with_that_code_naming_store_and_script() {
    let process = proc(CAS_BPMN, "cas");
    let store: Rc<dyn DataStore> = Rc::new(RefusedStore);
    let e = TokenExecutor::builder(TaskRegistry::new())
        .with_feel()
        .with_data_stores(move |_, name| (name == "accounts").then(|| Rc::clone(&store)))
        .build()
        .execute_sync(&process, vars(&[]))
        .await
        .unwrap_err();
    assert_eq!(e.code(), CHECKSUM_CODE);
    assert!(e.message().contains("'accounts'"), "{}", e.message());
    assert!(e.message().contains("V1__init.sql"), "{}", e.message());
}

#[test]
fn an_uncoded_store_error_has_no_code() {
    assert_eq!(StoreError::new("connection reset").code(), None);
    assert_eq!(refused().code(), Some(CHECKSUM_CODE));
}

// ---- scopes inside a transaction join its store transaction ----------------------------------

/// `InS -> <path> -> InE` with the ids of the two ends prefixed by `p`.
fn scope(p: &str, body: &str, path: &[&str]) -> String {
    let (from, to) = (format!("{p}S"), format!("{p}E"));
    let mut ids = vec![from.as_str()];
    ids.extend_from_slice(path);
    ids.push(&to);
    format!("{}{body}{}{}", start(&from), end(&to), seq(&ids))
}

/// Every shape that puts a write to `k` into a scope nested in a transaction: the element with
/// id `Step`, and the further processes it needs.
fn nested_writes() -> Vec<(&'static str, String, String)> {
    let write = || write_task("Write", "1", "");
    let sub = |id: &str, p: &str, body: &str, path: &[&str]| {
        element("subProcess", id, &scope(p, body, path))
    };
    let looped = format!(
        "<bpmn:multiInstanceLoopCharacteristics><bpmn:loopCardinality>2</bpmn:loopCardinality></bpmn:multiInstanceLoopCharacteristics>{}",
        scope("In", &write(), &["Write"])
    );
    vec![
        (
            "sub-process",
            sub("Step", "In", &write(), &["Write"]),
            String::new(),
        ),
        (
            "sub-process of a sub-process",
            sub(
                "Step",
                "In",
                &sub("Deep", "Deep", &write(), &["Write"]),
                &["Deep"],
            ),
            String::new(),
        ),
        (
            "called process",
            r#"<bpmn:callActivity id="Step" calledElement="callee"/>"#.to_string(),
            process_xml(
                "callee",
                &format!(
                    r#"<bpmn:dataStore id="accounts" name="accounts"/>{}"#,
                    scope("In", &write(), &["Write"])
                ),
            ),
        ),
        (
            "looped sub-process",
            element("subProcess", "Step", &looped),
            String::new(),
        ),
        (
            "nested transaction",
            element("transaction", "Step", &scope("In", &write(), &["Write"])),
            String::new(),
        ),
        (
            "ad-hoc",
            element("adHocSubProcess", "Step", &write()),
            String::new(),
        ),
    ]
}

/// A process whose transaction `Tx` is `TxS -> <body path> -> <last>`, with `boundaries` on it.
fn in_transaction(body: &str, path: &[&str], boundaries: &str, others: &str) -> String {
    let mut ids = vec!["TxS"];
    ids.extend_from_slice(path);
    definitions(&format!(
        r#"<bpmn:process id="p1">
             <bpmn:dataStore id="accounts" name="accounts"/>
             {}<bpmn:transaction id="Tx">{}{body}{}</bpmn:transaction>
             {boundaries}{}{}
           </bpmn:process>{others}"#,
        start("S"),
        start("TxS"),
        seq(&ids),
        end("E"),
        seq(&["S", "Tx", "E"])
    ))
}

fn on_transaction(definition: &str) -> String {
    format!(
        "{}{}{}",
        boundary("BX", "Tx", definition),
        end("Left"),
        flow("BX", "Left")
    )
}

async fn assert_left_with_an_untouched_store(cases: Vec<(&str, String)>) {
    let mut failed = Vec::new();
    for (case, bpmn) in cases {
        let harness = harness(&bpmn);
        let outcome = harness.run().await;
        let left = matches!(
            &outcome,
            Ok(sutra_executor::StatefulExecResult::Completed { visited_nodes, .. })
                if visited_nodes.contains("Left")
        );
        let stored = harness.store.get("k").await.unwrap();
        if !left || stored.is_some() {
            failed.push(format!("{case}: stored {stored:?}, {:?}", outcome.err()));
        }
    }
    assert!(failed.is_empty(), "{failed:#?}");
}

#[tokio::test]
async fn a_cancelled_transaction_rolls_back_every_nested_scope() {
    let cancel = element("endEvent", "Cancel", CANCEL);
    let mut cases: Vec<(&str, String)> = nested_writes()
        .into_iter()
        .map(|(case, step, others)| {
            let bpmn = in_transaction(
                &format!("{step}{cancel}"),
                &["Step", "Cancel"],
                &on_transaction(CANCEL),
                &others,
            );
            (case, bpmn)
        })
        .collect();
    let handler = format!(
        r#"{}<bpmn:subProcess id="Handler" triggeredByEvent="true">
             <bpmn:startEvent id="HS"><bpmn:errorEventDefinition errorRef="boom"/></bpmn:startEvent>
             {}{cancel}{}
           </bpmn:subProcess>{}"#,
        task("raise"),
        write_task("Write", "1", ""),
        seq(&["HS", "Write", "Cancel"]),
        end("TxE")
    );
    cases.push((
        "event sub-process",
        in_transaction(
            &format!("{handler}{}", flow("raise", "TxE")),
            &["raise"],
            &on_transaction(CANCEL),
            "",
        ),
    ));
    assert_left_with_an_untouched_store(cases).await;
}

#[tokio::test]
async fn an_error_that_leaves_a_transaction_rolls_back_its_sub_process() {
    let cases = nested_writes()
        .into_iter()
        .map(|(case, step, others)| {
            let bpmn = in_transaction(
                &format!(
                    "{step}{}{}{}",
                    task("raise"),
                    end("TxE"),
                    flow("raise", "TxE")
                ),
                &["Step", "raise"],
                &on_transaction(&error_def("boom")),
                &others,
            );
            (case, bpmn)
        })
        .collect();
    assert_left_with_an_untouched_store(cases).await;
}

#[tokio::test]
async fn a_nested_scope_reads_what_its_transaction_wrote() {
    let sub = element(
        "subProcess",
        "Sub",
        &scope(
            "In",
            &format!(
                "{}{}",
                read_task("Read", "seen"),
                write_task("Field", "2", r#"field="b""#)
            ),
            &["Read", "Field"],
        ),
    );
    let bpmn = in_transaction(
        &format!(
            "{}{sub}{}",
            write_task("Write", "{a: 1, b: 0}", ""),
            end("TxE")
        ),
        &["Write", "Sub", "TxE"],
        "",
        "",
    );
    let harness = harness(&bpmn);
    let (outputs, _) = harness.complete().await;
    assert_eq!(
        outputs.get("seen"),
        Some(&fmap(&[("a", num(1)), ("b", num(0))]))
    );
    assert_eq!(
        harness.store.get("k").await.unwrap(),
        Some(fmap(&[("a", num(1)), ("b", num(2))]))
    );
}

#[tokio::test]
async fn an_unchanged_expectation_holds_across_scopes() {
    let in_sub = |body: &str, id: &str| element("subProcess", "Sub", &scope("In", body, &[id]));
    let write = write_task("Write", "2", r#"expect="unchanged""#);
    let read = read_task("Read", "seen");
    let cases = [
        (
            "read outside, write inside",
            format!("{read}{}", in_sub(&write, "Write")),
            ["Read", "Sub"],
        ),
        (
            "read inside, write outside",
            format!("{}{write}", in_sub(&read, "Read")),
            ["Sub", "Write"],
        ),
    ];
    let mut failed = Vec::new();
    for (case, body, path) in cases {
        let bpmn = in_transaction(
            &format!("{body}{}", end("TxE")),
            &[path[0], path[1], "TxE"],
            "",
            "",
        );
        let harness = harness(&bpmn);
        harness.store.put("k", num(1)).await.unwrap();
        let outcome = harness.run().await;
        let stored = harness.store.get("k").await.unwrap();
        if outcome.is_err() || stored != Some(num(2)) {
            failed.push(format!("{case}: stored {stored:?}, {:?}", outcome.err()));
        }
    }
    assert!(failed.is_empty(), "{failed:#?}");
}

#[tokio::test]
async fn a_transaction_cancelled_inside_an_ad_hoc_follows_its_cancel_boundary() {
    let transaction = format!(
        "{}{}{}{}{}{}{}{}",
        start("TxS"),
        write_task("Write", "1", ""),
        task("book"),
        boundary("BC", "book", COMPENSATE),
        task("undo"),
        flow("BC", "undo"),
        element("endEvent", "Cancel", CANCEL),
        seq(&["TxS", "Write", "book", "Cancel"])
    );
    let ad_hoc = format!(
        "{}{}{}{}{}",
        element("transaction", "Tx", &transaction),
        boundary("BX", "Tx", CANCEL),
        task("cancelled"),
        flow("BX", "cancelled"),
        task("next")
    );
    let bpmn = definitions(&process_xml(
        "p1",
        &format!(
            r#"<bpmn:dataStore id="accounts" name="accounts"/>{}{}{}{}"#,
            start("S"),
            element("adHocSubProcess", "Ah", &ad_hoc),
            end("E"),
            seq(&["S", "Ah", "E"])
        ),
    ));
    let harness = harness(&bpmn);
    harness.complete().await;
    assert_eq!(harness.ran(), ["book", "undo", "cancelled", "next"]);
    assert_eq!(harness.store.get("k").await.unwrap(), None);
}

/// A transaction that runs `inner` and is cancelled, leaving through its cancel boundary to
/// `after`.
fn cancelled_inside(id: &str, inner: &str, path: &[&str], after: &str) -> String {
    let cancel = format!("{id}Cancel");
    let mut ids = path.to_vec();
    ids.push(&cancel);
    format!(
        r#"<bpmn:transaction id="{id}">{}{inner}{}{}</bpmn:transaction>{}{}"#,
        start(&format!("{id}S")),
        element("endEvent", &cancel, CANCEL),
        seq(&[&[format!("{id}S").as_str()], ids.as_slice()].concat()),
        boundary(&format!("B{id}"), id, CANCEL),
        flow(&format!("B{id}"), after)
    )
}

#[tokio::test]
async fn a_cancelled_nested_transaction_keeps_the_outer_writes() {
    let outer = |key: &str, id: &str, value: &str| {
        write_task(id, value, "").replace("'k'", &format!("'{key}'"))
    };
    let nested = cancelled_inside(
        "Nested",
        &format!(
            "{}{}",
            outer("first", "Over", "9"),
            outer("inner", "Inner", "2")
        ),
        &["Over", "Inner"],
        "Last",
    );
    let body = format!(
        "{}{nested}{}{}",
        outer("first", "First", "1"),
        outer("last", "Last", "3"),
        end("TxE")
    );
    let bpmn = in_transaction(
        &format!("{body}{}", flow("Last", "TxE")),
        &["First", "Nested"],
        "",
        "",
    );
    let harness = harness(&bpmn);
    harness.complete().await;
    assert_eq!(harness.store.get("first").await.unwrap(), Some(num(1)));
    assert_eq!(harness.store.get("inner").await.unwrap(), None);
    assert_eq!(harness.store.get("last").await.unwrap(), Some(num(3)));
}

#[tokio::test]
async fn a_revision_read_in_a_rolled_back_transaction_is_forgotten() {
    // The outer transaction reads `k`; the inner one writes it, reads its own write and is
    // cancelled. The later `expect="unchanged"` write must expect the revision read before.
    let inner = format!(
        "{}{}",
        write_task("Change", "5", ""),
        read_task("Again", "again")
    );
    let nested = cancelled_inside("Nested", &inner, &["Change", "Again"], "Keep");
    let body = format!(
        "{}{nested}{}{}",
        read_task("Read", "seen"),
        write_task("Keep", "7", r#"expect="unchanged""#),
        end("TxE")
    );
    let bpmn = in_transaction(
        &format!("{body}{}", flow("Keep", "TxE")),
        &["Read", "Nested"],
        "",
        "",
    );
    let harness = harness(&bpmn);
    harness.store.put("k", num(1)).await.unwrap();
    let outcome = harness.run().await;
    assert!(outcome.is_ok(), "{outcome:?}");
    assert_eq!(harness.store.get("k").await.unwrap(), Some(num(7)));
}

// ---- what a failure says about protected values ------------------------------------------------

/// A read keyed on a member of a variable declared sensitive.
const SENSITIVE_KEY_BPMN: &str = r#"<?xml version="1.0"?>
    <bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL"
                      xmlns:q="urn:sutra:q:1.0">
      <bpmn:process id="lookup">
        <bpmn:extensionElements>
          <q:variables><q:variable name="customer" type="object" sensitive="true"/></q:variables>
        </bpmn:extensionElements>
        <bpmn:dataStore id="accounts" name="accounts"/>
        <bpmn:dataObject id="doRow" name="row"/>
        <bpmn:dataStoreReference id="read" dataStoreRef="accounts">
          <bpmn:extensionElements><q:store key="customer.nationalId"/></bpmn:extensionElements>
        </bpmn:dataStoreReference>
        <bpmn:startEvent id="S"/>
        <bpmn:serviceTask id="Load">
          <bpmn:dataInputAssociation>
            <bpmn:sourceRef>read</bpmn:sourceRef>
            <bpmn:targetRef>doRow</bpmn:targetRef>
          </bpmn:dataInputAssociation>
        </bpmn:serviceTask>
        <bpmn:endEvent id="E"/>
        <bpmn:sequenceFlow id="f1" sourceRef="S" targetRef="Load"/>
        <bpmn:sequenceFlow id="f2" sourceRef="Load" targetRef="E"/>
      </bpmn:process>
    </bpmn:definitions>"#;

#[derive(Default)]
struct FailureTexts(RefCell<Vec<String>>);

impl sutra_executor::listener::ExecutionListener for FailureTexts {
    fn on_instance_failed(
        &self,
        _event: &sutra_executor::listener::InstanceEvent,
        diagnostic: &sutra_bpmn::SutraError,
    ) {
        self.0.borrow_mut().push(diagnostic.to_string());
    }
}

#[tokio::test]
async fn a_failure_text_does_not_show_a_sensitive_key() {
    let process = proc(SENSITIVE_KEY_BPMN, "lookup");
    let store: Rc<dyn DataStore> = Rc::new(RefusedStore);
    let heard = Rc::new(FailureTexts::default());
    let e = TokenExecutor::builder(TaskRegistry::new())
        .with_feel()
        .with_data_stores(move |_, name| (name == "accounts").then(|| Rc::clone(&store)))
        .with_listener(Rc::clone(&heard) as Rc<dyn sutra_executor::listener::ExecutionListener>)
        .build()
        .execute_sync(
            &process,
            vars(&[("customer", fmap(&[("nationalId", string("NID-4471-RAW"))]))]),
        )
        .await
        .unwrap_err();
    assert_eq!(e.code(), CHECKSUM_CODE);
    assert!(e.message().contains("'accounts'"), "{}", e.message());
    assert!(!e.message().contains("NID-4471-RAW"), "{}", e.message());
    assert!(e.message().contains("***REDACTED***"), "{}", e.message());
    let heard = heard.0.borrow();
    assert_eq!(heard.len(), 1);
    assert!(!heard[0].contains("NID-4471-RAW"), "{heard:?}");
}

/// Calls the lookup above; declares nothing itself.
const CALLING_BPMN: &str = r#"<?xml version="1.0"?>
    <bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL">
      <bpmn:process id="caller">
        <bpmn:startEvent id="S"/>
        <bpmn:callActivity id="Call" calledElement="lookup"/>
        <bpmn:endEvent id="E"/>
        <bpmn:sequenceFlow id="f1" sourceRef="S" targetRef="Call"/>
        <bpmn:sequenceFlow id="f2" sourceRef="Call" targetRef="E"/>
      </bpmn:process>
    </bpmn:definitions>"#;

#[tokio::test]
async fn a_called_processs_failure_is_masked_with_its_own_variables() {
    let caller = proc(CALLING_BPMN, "caller");
    let callee = std::sync::Arc::new(proc(SENSITIVE_KEY_BPMN, "lookup"));
    let store: Rc<dyn DataStore> = Rc::new(RefusedStore);
    let e = TokenExecutor::builder(TaskRegistry::new())
        .with_feel()
        .with_data_stores(move |_, name| (name == "accounts").then(|| Rc::clone(&store)))
        .with_process_resolver(move |id| Ok((id == "lookup").then(|| callee.clone())))
        .build()
        .execute_sync(
            &caller,
            vars(&[("customer", fmap(&[("nationalId", string("NID-4471-RAW"))]))]),
        )
        .await
        .unwrap_err();
    assert_eq!(e.code(), CHECKSUM_CODE);
    assert!(!e.message().contains("NID-4471-RAW"), "{}", e.message());
}

// ---- what a redaction-off window shows -----------------------------------------------------------

/// The lookup above, audited with its payload, its key declared as a correlation alias.
fn audited_lookup() -> sutra_bpmn::model::ProcessDefinition {
    let bpmn = SENSITIVE_KEY_BPMN
        .replace(
            "<bpmn:extensionElements>\n          <q:variables>",
            "<bpmn:extensionElements>\n          <q:audit capture=\"payload\" events=\"all\"/>\n          <q:variables>",
        )
        .replace(
            r#"<bpmn:startEvent id="S"/>"#,
            r#"<bpmn:startEvent id="S"><bpmn:extensionElements><q:alias name="holder" expression="customer.nationalId"/></bpmn:extensionElements></bpmn:startEvent>"#,
        );
    proc(&bpmn, "lookup")
}

#[derive(Default)]
struct Recorded {
    instances: RefCell<Vec<sutra_executor::listener::InstanceEvent>>,
    tokens: RefCell<Vec<sutra_executor::listener::TokenEvent>>,
}

impl sutra_executor::listener::ExecutionListener for Recorded {
    fn on_instance_started(&self, event: &sutra_executor::listener::InstanceEvent) {
        self.instances.borrow_mut().push(event.clone());
    }
    fn on_instance_failed(
        &self,
        event: &sutra_executor::listener::InstanceEvent,
        _diagnostic: &sutra_bpmn::SutraError,
    ) {
        self.instances.borrow_mut().push(event.clone());
    }
    fn on_token_entered(&self, event: &sutra_executor::listener::TokenEvent) {
        self.tokens.borrow_mut().push(event.clone());
    }
}

async fn run_audited_lookup(open_for: &'static str) -> (Recorded, sutra_executor::ExecError) {
    let process = audited_lookup();
    let store: Rc<dyn DataStore> = Rc::new(RefusedStore);
    let heard = Rc::new(Recorded::default());
    let e = TokenExecutor::builder(TaskRegistry::new())
        .with_feel()
        .with_data_stores(move |_, name| (name == "accounts").then(|| Rc::clone(&store)))
        .with_listener(Rc::clone(&heard) as Rc<dyn sutra_executor::listener::ExecutionListener>)
        .with_redaction_window(Rc::new(move |deployment, _| {
            (deployment.value() == open_for).then(|| "2030-01-01T00:00:00Z".to_string())
        }))
        .build()
        .execute_sync(
            &process,
            vars(&[("customer", fmap(&[("nationalId", string("NID-4471-RAW"))]))]),
        )
        .await
        .unwrap_err();
    let heard = Rc::try_unwrap(heard).ok().expect("the executor is gone");
    (heard, e)
}

#[tokio::test]
async fn only_the_clear_member_holds_clear_values() {
    // `execute_sync` runs under the unresolved deployment id.
    let (closed, closed_error) = run_audited_lookup("dep-out-of-scope").await;
    let (open, open_error) = run_audited_lookup("dep-ffffffffffffffffffffffff").await;

    // What every other listener, the answer and the log read does not change.
    assert_eq!(closed_error.message(), open_error.message());
    assert!(!format!("{open_error:?}").contains("NID-4471-RAW"));
    let closed_instances = closed.instances.borrow();
    let open_instances = open.instances.borrow();
    let closed_tokens = closed.tokens.borrow();
    let open_tokens = open.tokens.borrow();
    assert_eq!(closed_instances.len(), open_instances.len());
    assert_eq!(closed_tokens.len(), open_tokens.len());
    for (closed, open) in closed_instances.iter().zip(open_instances.iter()) {
        assert!(closed.clear.is_none());
        assert_eq!(closed.correlation, open.correlation);
        assert_eq!(closed.masked, open.masked);
        assert!(!format!("{open:?}").contains("NID-4471-RAW"), "{open:?}");
    }
    for (closed, open) in closed_tokens.iter().zip(open_tokens.iter()) {
        assert!(closed.clear.is_none());
        assert_eq!(closed.correlation, open.correlation);
        assert_eq!(closed.payload_json, open.payload_json);
        assert_eq!(closed.masked, open.masked);
    }

    let entered = open_tokens[0].clear.as_ref().expect("a clear entry");
    assert_eq!(entered.correlation["holder"], "NID-4471-RAW");
    assert!(entered
        .payload_json
        .as_ref()
        .is_some_and(|p| p.contains("NID-4471-RAW")));
    assert!(open_tokens[0]
        .payload_json
        .as_ref()
        .is_some_and(|p| !p.contains("NID-4471-RAW")));
    let failed = open_instances.last().expect("the failed event");
    let failure = failed
        .clear
        .as_ref()
        .and_then(|clear| clear.failure.as_ref())
        .expect("a clear failure");
    assert!(
        failure.text().contains("NID-4471-RAW"),
        "{}",
        failure.text()
    );
    assert!(!failure.codes.is_empty());
}
