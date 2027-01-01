//! The scopes nested in a `<bpmn:transaction>` write inside its store transaction, on real
//! databases.

use std::collections::BTreeMap;
use std::rc::Rc;
use std::time::Duration;

use sutra_bpmn::BpmnModelLoader;
use sutra_datastore::{MssqlDataStore, MysqlDataStore, PostgresDataStore, StoreDefinition};
use sutra_engine::stores::{MssqlStore, MysqlStore, PgStore};
use sutra_executor::{DataStore, TaskRegistry, TokenExecutor, Variables};
use sutra_feel::FeelValue;
use testcontainers::runners::SyncRunner;
use testcontainers::ImageExt;

/// The longest a run may take: a nested scope that writes outside the transaction waits for a
/// lock its own step holds.
const LIMIT: Duration = Duration::from_secs(10);

const PG_DDL: &str = "CREATE TABLE IF NOT EXISTS data_store (\
  store_name  VARCHAR(128) NOT NULL, \
  store_key   VARCHAR(512) NOT NULL, \
  store_value TEXT         NOT NULL, \
  rev         BIGINT       NOT NULL DEFAULT 1, \
  updated_at  TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT CURRENT_TIMESTAMP, \
  PRIMARY KEY (store_name, store_key))";

const MYSQL_DDL: &str = "CREATE TABLE IF NOT EXISTS data_store (\
  store_name  VARCHAR(128) NOT NULL, \
  store_key   VARCHAR(512) NOT NULL, \
  store_value LONGTEXT     NOT NULL, \
  rev         BIGINT       NOT NULL DEFAULT 1, \
  updated_at  DATETIME     NOT NULL DEFAULT CURRENT_TIMESTAMP, \
  PRIMARY KEY (store_name, store_key)) CHARACTER SET ascii";

const MSSQL_DDL: &str = "IF OBJECT_ID('data_store', 'U') IS NULL \
  CREATE TABLE data_store ( \
    store_name  VARCHAR(128) NOT NULL, \
    store_key   VARCHAR(512) NOT NULL, \
    store_value VARCHAR(MAX) NOT NULL, \
    rev         BIGINT       NOT NULL DEFAULT 1, \
    updated_at  DATETIME2    NOT NULL DEFAULT SYSUTCDATETIME(), \
    CONSTRAINT pk_data_store PRIMARY KEY NONCLUSTERED (store_name, store_key))";

/// A running database server's published port; its container is removed when the test binary
/// exits.
struct Server {
    port: u16,
}

/// A server and the store on it.
type Started = (Server, Rc<dyn DataStore>);
type Start = fn() -> Started;

/// Start a container on its own thread: the blocking runner drives a runtime of its own.
fn start<C: Send + 'static>(boot: impl FnOnce() -> (C, String, u16) + Send + 'static) -> Server {
    let (container, id, port) = std::thread::spawn(boot)
        .join()
        .expect("container bootstrap thread");
    sutra_testkit::reap_on_exit(&id);
    // Not dropped here: the blocking runner's `Drop` cannot run inside the test's runtime.
    std::mem::forget(container);
    Server { port }
}

fn definition(url: String, username: &str, password: &str) -> StoreDefinition {
    let mut properties = BTreeMap::new();
    properties.insert("sql.url".to_string(), url);
    properties.insert("sql.username".to_string(), username.to_string());
    properties.insert("sql.password".to_string(), password.to_string());
    StoreDefinition {
        name: "accounts".to_string(),
        store_type: "sql".to_string(),
        properties,
        structure: None,
    }
}

fn postgres() -> (Server, Rc<dyn DataStore>) {
    let server = start(|| {
        let container = testcontainers_modules::postgres::Postgres::default()
            .with_tag("16-alpine")
            .start()
            .expect("start postgres:16-alpine (docker required)");
        sutra_testkit::reap_on_exit(container.id());
        let port = container.get_host_port_ipv4(5432).expect("mapped 5432");
        let id = container.id().to_string();
        (container, id, port)
    });
    let url = format!("postgres://127.0.0.1:{}/postgres", server.port);
    let store = PostgresDataStore::from_definition(
        &definition(url, "postgres", "postgres"),
        vec![PG_DDL.to_string()],
    )
    .expect("store builds");
    (server, Rc::new(PgStore::new(store)))
}

/// The images run `root` without a password, which the URL alone says.
fn mysql_store(server: Server) -> (Server, Rc<dyn DataStore>) {
    let url = format!("mysql://root@127.0.0.1:{}/mysql", server.port);
    let definition = StoreDefinition {
        name: "accounts".to_string(),
        store_type: "sql".to_string(),
        properties: BTreeMap::from([("sql.url".to_string(), url)]),
        structure: None,
    };
    let store = MysqlDataStore::from_definition(&definition, vec![MYSQL_DDL.to_string()])
        .expect("store builds");
    (server, Rc::new(MysqlStore::new(store)))
}

fn mysql() -> (Server, Rc<dyn DataStore>) {
    mysql_store(start(|| {
        let container = testcontainers_modules::mysql::Mysql::default()
            .with_tag("8.0")
            .start()
            .expect("start mysql:8.0 (docker required)");
        sutra_testkit::reap_on_exit(container.id());
        let port = container.get_host_port_ipv4(3306).expect("mapped 3306");
        let id = container.id().to_string();
        (container, id, port)
    }))
}

fn mariadb() -> (Server, Rc<dyn DataStore>) {
    mysql_store(start(|| {
        let container = testcontainers_modules::mariadb::Mariadb::default()
            .with_tag("11")
            .start()
            .expect("start mariadb:11 (docker required)");
        sutra_testkit::reap_on_exit(container.id());
        let port = container.get_host_port_ipv4(3306).expect("mapped 3306");
        let id = container.id().to_string();
        (container, id, port)
    }))
}

fn mssql() -> (Server, Rc<dyn DataStore>) {
    use testcontainers_modules::mssql_server::MssqlServer;
    let server = start(|| {
        let container = MssqlServer::default()
            .with_accept_eula()
            .with_tag("2022-latest")
            .start()
            .expect("start mssql/server:2022-latest (docker required)");
        sutra_testkit::reap_on_exit(container.id());
        let port = container.get_host_port_ipv4(1433).expect("mapped 1433");
        let id = container.id().to_string();
        (container, id, port)
    });
    let url = format!(
        "sqlserver://127.0.0.1:{};databaseName=master;trustServerCertificate=true",
        server.port
    );
    let store = MssqlDataStore::from_definition(
        &definition(url, "sa", MssqlServer::DEFAULT_SA_PASSWORD),
        vec![MSSQL_DDL.to_string()],
    )
    .expect("store builds");
    (server, Rc::new(MssqlStore::new(store)))
}

// ---- the models ------------------------------------------------------------------------------

/// A data task writing the number `value` under `key`.
fn write(id: &str, key: &str, value: i64) -> String {
    format!(
        r#"<bpmn:dataObject id="do_{id}" name="v_{id}"/>
        <bpmn:dataStoreReference id="ref_{id}" dataStoreRef="accounts">
          <bpmn:extensionElements><q:store key="'{key}'"/></bpmn:extensionElements>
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

fn flows(ids: &[&str]) -> String {
    ids.windows(2)
        .map(|w| {
            format!(
                r#"<bpmn:sequenceFlow id="f_{0}_{1}" sourceRef="{0}" targetRef="{1}"/>"#,
                w[0], w[1]
            )
        })
        .collect()
}

/// `<start> -> <path> -> <end>`, the ends named after `scope`.
fn scope(scope: &str, body: &str, path: &[&str], end: &str) -> String {
    let start = format!("{scope}S");
    let mut ids = vec![start.as_str()];
    ids.extend_from_slice(path);
    format!(
        r#"<bpmn:startEvent id="{start}"/>{body}{end}{}"#,
        flows(&ids)
    )
}

fn end(id: &str) -> String {
    format!(r#"<bpmn:endEvent id="{id}"/>"#)
}

fn cancel_end(id: &str) -> String {
    format!(r#"<bpmn:endEvent id="{id}"><bpmn:cancelEventDefinition/></bpmn:endEvent>"#)
}

/// `S -> Tx -> E`, with the cancel boundary of `Tx` leading to `E2`; `transaction` is the body
/// of `Tx`.
fn model(transaction: &str) -> String {
    format!(
        r#"<?xml version="1.0"?>
        <bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL"
                          xmlns:q="urn:sutra:q:1.0">
          <bpmn:process id="p1">
            <bpmn:dataStore id="accounts" name="accounts"/>
            <bpmn:startEvent id="S"/>
            <bpmn:transaction id="Tx">{transaction}</bpmn:transaction>
            <bpmn:boundaryEvent id="BX" attachedToRef="Tx"><bpmn:cancelEventDefinition/></bpmn:boundaryEvent>
            {}{}{}{}
          </bpmn:process>
        </bpmn:definitions>"#,
        end("E"),
        end("E2"),
        flows(&["S", "Tx", "E"]),
        flows(&["BX", "E2"])
    )
}

async fn run(bpmn: &str, store: &Rc<dyn DataStore>) {
    let module = BpmnModelLoader::new()
        .load(bpmn.as_bytes())
        .expect("model loads");
    let process = module.process("p1").expect("process p1");
    let lookup = Rc::clone(store);
    let executor = TokenExecutor::builder(TaskRegistry::new())
        .with_feel()
        .with_data_stores(move |_, name| (name == "accounts").then(|| Rc::clone(&lookup)))
        .build();
    tokio::time::timeout(LIMIT, executor.execute_sync(process, Variables::new()))
        .await
        .expect("the run does not wait for its own lock")
        .expect("run");
}

#[tokio::test]
#[ignore = "docker"]
async fn a_cancelled_transaction_rolls_back_its_sub_process_in_the_database() {
    let (_, store) = postgres();
    store.put("row", FeelValue::from(0i64)).await.expect("seed");

    let sub = format!(
        r#"<bpmn:subProcess id="Sub">{}</bpmn:subProcess>"#,
        scope(
            "In",
            &write("Inner", "row", 2),
            &["Inner", "InE"],
            &end("InE")
        )
    );
    let transaction = scope(
        "Tx",
        &format!("{}{sub}", write("Outer", "row", 1)),
        &["Outer", "Sub", "Cancel"],
        &cancel_end("Cancel"),
    );
    run(&model(&transaction), &store).await;

    assert_eq!(
        store.get("row").await.expect("read"),
        Some(FeelValue::from(0i64))
    );
}

/// An outer write, a transaction of its own that writes and is cancelled, an outer write, commit.
fn nested_transaction_model() -> String {
    let inner = format!(
        r#"<bpmn:transaction id="Nested">{}</bpmn:transaction>
        <bpmn:boundaryEvent id="BN" attachedToRef="Nested"><bpmn:cancelEventDefinition/></bpmn:boundaryEvent>
        {}"#,
        scope(
            "In",
            &write("Inner", "inner", 2),
            &["Inner", "InCancel"],
            &cancel_end("InCancel")
        ),
        flows(&["BN", "Last"])
    );
    let transaction = scope(
        "Tx",
        &format!(
            "{}{inner}{}",
            write("First", "first", 1),
            write("Last", "last", 3)
        ),
        &["First", "Nested"],
        &format!("{}{}", end("TxE"), flows(&["Last", "TxE"])),
    );
    model(&transaction)
}

#[tokio::test]
#[ignore = "docker"]
async fn a_cancelled_nested_transaction_is_undone_in_the_database() {
    let servers: [(&str, Start); 4] = [
        ("PostgreSQL", postgres),
        ("MySQL", mysql),
        ("MariaDB", mariadb),
        ("SQL Server", mssql),
    ];
    for (name, start_server) in servers {
        let (_, store) = start_server();
        store
            .get("first")
            .await
            .expect("first use applies the table");
        run(&nested_transaction_model(), &store).await;
        for (key, expected) in [("first", Some(1i64)), ("inner", None), ("last", Some(3))] {
            assert_eq!(
                store.get(key).await.expect("read"),
                expected.map(FeelValue::from),
                "{name}: {key}"
            );
        }
    }
}
