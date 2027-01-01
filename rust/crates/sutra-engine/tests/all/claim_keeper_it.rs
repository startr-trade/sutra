//! A pass that runs longer than `sutra.instance.claim-timeout`, on the real boot path (`serve`)
//! against a real PostgreSQL: the instance stays with the lane that works on it. A data task is
//! held up by a lock the test holds, which a trigger on the store table makes its write take; a
//! synchronous call by a stub that answers late.
//!
//! A second replica is a process of its own (this test binary, running
//! `second_replica_process`): a claim owner names a process and a lane, so two servers in one
//! process would claim as one.

use std::io::{Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::{Duration, Instant};

use axum::routing::post;
use axum::Router;
use sqlx::postgres::PgPoolOptions;
use sqlx::PgPool;
use sutra_engine::{serve, DeploymentSourceKind, EngineConfig, RunningEngine};
use sutra_persistence::migrate::{apply_migrations, collect_migrations};
use testcontainers::runners::SyncRunner;
use testcontainers::{Container, ImageExt};
use testcontainers_modules::postgres::Postgres;

const API_KEY: &str = "keeper-key";
const CLAIM_HELD: &str = "SUTRA.RUNTIME.RESUME.CLAIM_HELD";
/// The default `max-pass-duration`.
const HOUR: Duration = Duration::from_secs(3600);
/// How long the stub keeps the synchronous call waiting.
const CALL_TIME: Duration = Duration::from_secs(6);

static CONTAINER: OnceLock<(Container<Postgres>, u16)> = OnceLock::new();
static SEQ: AtomicU32 = AtomicU32::new(0);

fn container_port() -> u16 {
    let (_, port) = CONTAINER.get_or_init(|| {
        std::thread::spawn(|| {
            let container = Postgres::default()
                .with_tag("16-alpine")
                .start()
                .expect("start postgres:16-alpine (docker required)");
            sutra_testkit::reap_on_exit(container.id());
            let port = container.get_host_port_ipv4(5432).expect("mapped 5432");
            (container, port)
        })
        .join()
        .expect("container bootstrap thread")
    });
    *port
}

/// `long-task`: note-in → W (go-in) → Keep (writes the store) → Notify → E.
const LONG_TASK: &str = r#"<?xml version="1.0"?>
<bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL"
                  xmlns:q="urn:sutra:q:1.0"
                  targetNamespace="urn:sutra:module:keeper:1.0.0">
  <bpmn:process id="long-task">
    <bpmn:dataStore id="notes" name="notes"/>
    <bpmn:startEvent id="S">
      <bpmn:extensionElements>
        <q:source channel="note-in" name="payload"/>
        <q:alias name="ccKey" expression="payload.key" unique="true"/>
      </bpmn:extensionElements>
    </bpmn:startEvent>
    <bpmn:dataObject id="doPayload" name="payload"/>
    <bpmn:dataStoreReference id="refWrite" dataStoreRef="notes">
      <bpmn:extensionElements><q:store key="payload.key"/></bpmn:extensionElements>
    </bpmn:dataStoreReference>
    <bpmn:intermediateCatchEvent id="W">
      <bpmn:extensionElements>
        <q:source channel="go-in" name="payload"/>
        <q:alias name="ccKey" expression="payload.key" unique="true"/>
      </bpmn:extensionElements>
      <bpmn:messageEventDefinition/>
    </bpmn:intermediateCatchEvent>
    <bpmn:serviceTask id="Keep">
      <bpmn:dataOutputAssociation>
        <bpmn:sourceRef>doPayload</bpmn:sourceRef><bpmn:targetRef>refWrite</bpmn:targetRef>
      </bpmn:dataOutputAssociation>
    </bpmn:serviceTask>
    <bpmn:serviceTask id="Notify" implementation="notify.hbs">
      <bpmn:extensionElements>
        <q:send channel="note-out" mode="native" contentType="application/json"/>
      </bpmn:extensionElements>
    </bpmn:serviceTask>
    <bpmn:endEvent id="E"/>
    <bpmn:sequenceFlow id="f1" sourceRef="S" targetRef="W"/>
    <bpmn:sequenceFlow id="f2" sourceRef="W" targetRef="Keep"/>
    <bpmn:sequenceFlow id="f3" sourceRef="Keep" targetRef="Notify"/>
    <bpmn:sequenceFlow id="f4" sourceRef="Notify" targetRef="E"/>
  </bpmn:process>
</bpmn:definitions>
"#;

/// `park-again`: again-in → W (again-go-in) → Keep → W2 (again-more-in) → E.
const PARK_AGAIN: &str = r#"<?xml version="1.0"?>
<bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL"
                  xmlns:q="urn:sutra:q:1.0"
                  targetNamespace="urn:sutra:module:keeper:1.0.0">
  <bpmn:process id="park-again">
    <bpmn:dataStore id="notes" name="notes"/>
    <bpmn:startEvent id="S">
      <bpmn:extensionElements>
        <q:source channel="again-in" name="payload"/>
        <q:alias name="againKey" expression="payload.key" unique="true"/>
      </bpmn:extensionElements>
    </bpmn:startEvent>
    <bpmn:dataObject id="doPayload" name="payload"/>
    <bpmn:dataStoreReference id="refWrite" dataStoreRef="notes">
      <bpmn:extensionElements><q:store key="payload.key"/></bpmn:extensionElements>
    </bpmn:dataStoreReference>
    <bpmn:intermediateCatchEvent id="W">
      <bpmn:extensionElements>
        <q:source channel="again-go-in" name="payload"/>
        <q:alias name="againKey" expression="payload.key" unique="true"/>
      </bpmn:extensionElements>
      <bpmn:messageEventDefinition/>
    </bpmn:intermediateCatchEvent>
    <bpmn:serviceTask id="Keep">
      <bpmn:dataOutputAssociation>
        <bpmn:sourceRef>doPayload</bpmn:sourceRef><bpmn:targetRef>refWrite</bpmn:targetRef>
      </bpmn:dataOutputAssociation>
    </bpmn:serviceTask>
    <bpmn:intermediateCatchEvent id="W2">
      <bpmn:extensionElements>
        <q:source channel="again-more-in" name="payload"/>
        <q:alias name="againKey" expression="payload.key" unique="true"/>
      </bpmn:extensionElements>
      <bpmn:messageEventDefinition/>
    </bpmn:intermediateCatchEvent>
    <bpmn:endEvent id="E"/>
    <bpmn:sequenceFlow id="f1" sourceRef="S" targetRef="W"/>
    <bpmn:sequenceFlow id="f2" sourceRef="W" targetRef="Keep"/>
    <bpmn:sequenceFlow id="f3" sourceRef="Keep" targetRef="W2"/>
    <bpmn:sequenceFlow id="f4" sourceRef="W2" targetRef="E"/>
  </bpmn:process>
</bpmn:definitions>
"#;

/// `sync-call`: call-in → W (call-go-in) → A (synchronous call) → E.
const SYNC_CALL: &str = r#"<?xml version="1.0"?>
<bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL"
                  xmlns:q="urn:sutra:q:1.0"
                  targetNamespace="urn:sutra:module:keeper:1.0.0">
  <bpmn:process id="sync-call">
    <bpmn:startEvent id="S">
      <bpmn:extensionElements>
        <q:source channel="call-in" name="payload"/>
        <q:alias name="syncKey" expression="payload.key" unique="true"/>
      </bpmn:extensionElements>
    </bpmn:startEvent>
    <bpmn:intermediateCatchEvent id="W">
      <bpmn:extensionElements>
        <q:source channel="call-go-in" name="payload"/>
        <q:alias name="syncKey" expression="payload.key" unique="true"/>
      </bpmn:extensionElements>
      <bpmn:messageEventDefinition/>
    </bpmn:intermediateCatchEvent>
    <bpmn:serviceTask id="A" implementation="channel:svc">
      <bpmn:extensionElements>
        <q:source channel="svc-answers" name="a"/>
        <q:timeout duration="PT30S"/>
      </bpmn:extensionElements>
    </bpmn:serviceTask>
    <bpmn:endEvent id="E"/>
    <bpmn:sequenceFlow id="f1" sourceRef="S" targetRef="W"/>
    <bpmn:sequenceFlow id="f2" sourceRef="W" targetRef="A"/>
    <bpmn:sequenceFlow id="f3" sourceRef="A" targetRef="E"/>
  </bpmn:process>
</bpmn:definitions>
"#;

/// The store's table. The package migrates it on first use; the test creates it beforehand, to
/// put its trigger on it.
const STORE_TABLE: &str = "CREATE TABLE IF NOT EXISTS data_store (\n\
   tenant_id VARCHAR(64) NOT NULL, module_id VARCHAR(256) NOT NULL,\n\
   module_version VARCHAR(64) NOT NULL, store_name VARCHAR(128) NOT NULL,\n\
   store_key VARCHAR(512) NOT NULL, store_value TEXT NOT NULL,\n\
   rev BIGINT NOT NULL DEFAULT 1,\n\
   updated_at TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT CURRENT_TIMESTAMP,\n\
   PRIMARY KEY (tenant_id, module_id, module_version, store_name, store_key));\n";

/// A write whose value names the slot `held` waits for [`HOLD_KEY`].
const STORE_GATE: &str = "CREATE FUNCTION keeper_gate() RETURNS trigger AS $$ BEGIN \
   IF position('held' in NEW.store_value) > 0 THEN PERFORM pg_advisory_xact_lock(4242); END IF; \
   RETURN NEW; END $$ LANGUAGE plpgsql";
const STORE_TRIGGER: &str = "CREATE TRIGGER keeper_gate BEFORE INSERT ON data_store \
   FOR EACH ROW EXECUTE FUNCTION keeper_gate()";
const HOLD_KEY: &str = "SELECT pg_advisory_xact_lock(4242)";

/// Hold up every write of the slot `held` until the returned transaction ends.
async fn hold_writes(pool: &PgPool) -> sqlx::Transaction<'static, sqlx::Postgres> {
    let mut lock = pool.begin().await.expect("lock transaction");
    sqlx::query(HOLD_KEY)
        .execute(&mut *lock)
        .await
        .expect("hold the writes");
    lock
}

fn channels_yaml(stub_var: &str) -> String {
    let mut yaml = String::from("channels:\n");
    for name in [
        "note-in",
        "go-in",
        "again-in",
        "again-go-in",
        "again-more-in",
        "call-in",
        "call-go-in",
        "svc-answers",
    ] {
        yaml.push_str(&format!(
            "  - name: {name}\n    transport: http\n    bind: \"POST /channels/{name}\"\n    \
             codec: json\n    cloudevents-mode: none\n    auth:\n      scheme: apikey\n      \
             apikey:\n        value: {API_KEY}\n        header: X-Api-Key\n"
        ));
    }
    yaml.push_str(&format!(
        "  - name: note-out\n    direction: outbound\n    transport: http\n    \
         bind: \"http://${{{stub_var}}}/done\"\n  - name: svc\n    direction: outbound\n    \
         transport: http\n    bind: \"http://${{{stub_var}}}/svc\"\n    ack-mode: on-complete\n"
    ));
    yaml
}

fn write(path: PathBuf, content: &str) {
    std::fs::create_dir_all(path.parent().unwrap()).unwrap();
    std::fs::write(path, content).unwrap();
}

/// Seal the package; each call gives the same deployment in a directory of its own.
fn archives(tag: &str, stub_var: &str, db_var: &str) -> PathBuf {
    let base = std::env::temp_dir().join(format!(
        "claim-keeper-{tag}-{}-{}",
        std::process::id(),
        SEQ.fetch_add(1, Ordering::SeqCst)
    ));
    let _ = std::fs::remove_dir_all(&base);
    let package = base.join("default--keeper--1.0.0");
    write(package.join("bpmn/long-task.bpmn"), LONG_TASK);
    write(package.join("bpmn/park-again.bpmn"), PARK_AGAIN);
    write(package.join("bpmn/sync-call.bpmn"), SYNC_CALL);
    write(
        package.join("templates/notify.hbs"),
        "{\"key\":\"{{payload.key}}\"}",
    );
    write(package.join("channels.yaml"), &channels_yaml(stub_var));
    write(
        package.join("datastores.yaml"),
        &format!(
            "datastores:\n  - name: notes\n    type: sql\n    sql:\n      url-ref: env:{db_var}\n      migrations: migrations/notes\n"
        ),
    );
    write(
        package.join("migrations/notes/V001__notes.sql"),
        STORE_TABLE,
    );
    write(
        package.join("package.yaml"),
        "labels:\n  \"tenant\": \"default\"\n  \"module\": \"keeper\"\n  \"version\": \"1.0.0\"\nengine:\n  minContract: 1\n",
    );
    let out = base.join("archives");
    std::fs::create_dir_all(&out).expect("archives dir");
    sutra_loader::assemble_dir(&package, &out, &sutra_loader::PackageOptions::default())
        .expect("the package seals into one .sutra archive");
    out
}

/// The outbound stub: `/done` counts, `/svc` answers after [`CALL_TIME`].
async fn stub() -> (SocketAddr, Arc<AtomicU32>) {
    let done: Arc<AtomicU32> = Arc::default();
    let count = Arc::clone(&done);
    let app = Router::new()
        .route(
            "/done",
            post(move || {
                let count = Arc::clone(&count);
                async move {
                    count.fetch_add(1, Ordering::SeqCst);
                    axum::http::StatusCode::ACCEPTED
                }
            }),
        )
        .route(
            "/svc",
            post(|| async {
                tokio::time::sleep(CALL_TIME).await;
                (
                    [(axum::http::header::CONTENT_TYPE, "application/json")],
                    r#"{"v":1}"#,
                )
            }),
        );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });
    (addr, done)
}

/// The engine's tables: the shipped set and the engine's own additions to it.
async fn migrate(pool: &PgPool) {
    let persistence = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .expect("crates dir")
        .join("sutra-persistence/migrations");
    let roots = [
        persistence.join("shipped/core"),
        persistence.join("shipped/audit"),
        persistence.join("native"),
    ];
    let roots: Vec<&Path> = roots.iter().map(PathBuf::as_path).collect();
    let scripts = collect_migrations(&roots).expect("collect migrations");
    let mut conn = pool.acquire().await.expect("migration connection");
    apply_migrations(&mut conn, &scripts)
        .await
        .expect("apply migrations");
}

async fn fresh_db(db: &str) -> (PgPool, String) {
    let port = container_port();
    let admin = PgPoolOptions::new()
        .max_connections(1)
        .connect(&format!(
            "postgres://postgres:postgres@127.0.0.1:{port}/postgres"
        ))
        .await
        .expect("admin pool");
    sqlx::query(&format!("CREATE DATABASE {db}"))
        .execute(&admin)
        .await
        .expect("create database");
    admin.close().await;
    let url = format!("postgres://postgres:postgres@127.0.0.1:{port}/{db}");
    let pool = PgPoolOptions::new()
        .max_connections(5)
        .connect(&url)
        .await
        .expect("pool");
    migrate(&pool).await;
    for statement in [STORE_TABLE, STORE_GATE, STORE_TRIGGER] {
        sqlx::query(statement)
            .execute(&pool)
            .await
            .expect("store table");
    }
    (pool, url)
}

/// What [`second_replica_process`] is started with: the archives directory and the database.
const SECOND_ARCHIVES: &str = "SUTRA_KEEPER_ARCHIVES";
const SECOND_DATABASE: &str = "SUTRA_KEEPER_DATABASE";
const SECOND_ADDRESS: &str = "KEEPER_ADDRESS ";
/// Its `max-pass-duration`, in seconds.
const SECOND_MAX_PASS: &str = "SUTRA_KEEPER_MAX_PASS";

/// A second engine in a process of its own. It serves until this handle is dropped.
struct SecondReplica {
    addr: SocketAddr,
    process: std::process::Child,
}

impl SecondReplica {
    fn start(
        archives: &std::path::Path,
        datasource_url: &str,
        max_pass: Duration,
    ) -> SecondReplica {
        use std::io::BufRead;
        let mut process = std::process::Command::new(std::env::current_exe().expect("test binary"))
            .args([
                "claim_keeper_it::second_replica_process",
                "--exact",
                "--ignored",
                "--nocapture",
            ])
            .env(SECOND_ARCHIVES, archives)
            .env(SECOND_DATABASE, datasource_url)
            .env(SECOND_MAX_PASS, max_pass.as_secs().to_string())
            .stdin(std::process::Stdio::piped())
            .stdout(std::process::Stdio::piped())
            .spawn()
            .expect("start the second replica");
        let mut lines = std::io::BufReader::new(process.stdout.take().expect("stdout")).lines();
        let addr = loop {
            let line = lines
                .next()
                .expect("the second replica reports its address")
                .expect("stdout line");
            if let Some((_, addr)) = line.split_once(SECOND_ADDRESS) {
                break addr.trim().parse().expect("socket address");
            }
        };
        // Keep reading, so that the process never blocks on a full pipe.
        std::thread::spawn(move || lines.for_each(drop));
        SecondReplica { addr, process }
    }
}

impl Drop for SecondReplica {
    fn drop(&mut self) {
        // Closing its standard input ends it.
        drop(self.process.stdin.take());
        let _ = self.process.wait();
    }
}

/// The second replica of [`SecondReplica`]; on its own it does nothing.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "docker"]
async fn second_replica_process() {
    let (Ok(archives), Ok(url)) = (
        std::env::var(SECOND_ARCHIVES),
        std::env::var(SECOND_DATABASE),
    ) else {
        return;
    };
    let max_pass = std::env::var(SECOND_MAX_PASS)
        .ok()
        .and_then(|secs| secs.parse().ok())
        .map(Duration::from_secs);
    let engine = boot(PathBuf::from(archives), &url, max_pass).await;
    println!("{SECOND_ADDRESS}{}", engine.local_addr);
    tokio::task::spawn_blocking(|| std::io::stdin().read_to_end(&mut Vec::new()))
        .await
        .expect("wait for the parent")
        .expect("read stdin");
    engine.shutdown().await;
}

/// One lane, a claim that lapses after 2 s and a sweep every second. `max_pass` is
/// `sutra.instance.max-pass-duration`.
async fn boot(
    deployments_dir: PathBuf,
    datasource_url: &str,
    max_pass: Option<Duration>,
) -> RunningEngine {
    serve(EngineConfig {
        deployment_source: DeploymentSourceKind::Dir,
        crypto_master_key: None,
        crypto_envelope: Default::default(),
        incident_sql: false,
        deployments_dir: Some(deployments_dir),
        deployments_poll_interval: Duration::from_secs(2),
        http_port: 0,
        http_max_body_bytes: 2 * 1024 * 1024,
        datasource_url: Some(datasource_url.to_string()),
        datasource_username: None,
        datasource_password: None,
        outbox_tick_interval: Duration::from_millis(200),
        outbox_tuning: Default::default(),
        datasource_pools: Default::default(),
        outbox_retry: Default::default(),
        deferred_ack: Default::default(),
        external_task: Default::default(),
        instance_sweep: sutra_engine::StuckInstanceScannerConfig {
            interval: Duration::from_secs(1),
            claim_timeout: Duration::from_secs(2),
            max_pass_duration: max_pass,
            ..Default::default()
        },
        engine_shards: sutra_engine::EngineShardConfig {
            shards: 1,
            queue_capacity: Some(16),
        },
        instance_retention: Default::default(),
        audit: Default::default(),
        payload_cap_bytes: 10 * 1024 * 1024,
        rls_bypass_check_enabled: false,
        telemetry: sutra_engine::TelemetryConfig::default(),
        admin_auth: Default::default(),
        capacity_pools: Vec::new(),
        object_stores: Vec::new(),
        now_override: None,
        connectivity_events_channel: None,
        boot: Default::default(),
    })
    .await
    .expect("the engine boots")
}

fn http_post(addr: SocketAddr, channel: &str, body: &str) -> (u16, String) {
    let mut stream = TcpStream::connect(addr).expect("connect");
    write!(
        stream,
        "POST /channels/{channel} HTTP/1.1\r\nHost: localhost\r\nX-Api-Key: {API_KEY}\r\n\
         Content-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    )
    .expect("request");
    let mut response = String::new();
    stream.read_to_string(&mut response).expect("response");
    let status = response
        .split_whitespace()
        .nth(1)
        .and_then(|s| s.parse().ok())
        .expect("status code");
    (status, response)
}

fn send(
    addr: SocketAddr,
    channel: &'static str,
    body: &'static str,
) -> tokio::task::JoinHandle<(u16, String)> {
    tokio::task::spawn_blocking(move || http_post(addr, channel, body))
}

async fn count(pool: &PgPool, sql: &str) -> i64 {
    sqlx::query_scalar(sql).fetch_one(pool).await.expect(sql)
}

async fn wait_for(pool: &PgPool, sql: &str, expected: i64) {
    let deadline = Instant::now() + Duration::from_secs(20);
    while count(pool, sql).await != expected {
        assert!(Instant::now() < deadline, "timed out waiting for {sql}");
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

/// The claim owner of `instance` and whether the instance has ended.
async fn claim_of(pool: &PgPool, instance: uuid::Uuid) -> (Option<String>, bool) {
    sqlx::query_as(
        "SELECT claim_owner, terminal_at IS NOT NULL FROM instance_state WHERE instance_id = $1",
    )
    .bind(instance)
    .fetch_one(pool)
    .await
    .expect("the instance's row")
}

const PARKED: &str = "SELECT COUNT(*) FROM waiting_event WHERE status = 'WAITING'";
const LIVE: &str = "SELECT COUNT(*) FROM instance_state WHERE terminal_at IS NULL";

#[tokio::test(flavor = "multi_thread")]
#[ignore = "docker"]
async fn a_task_longer_than_the_claim_timeout_runs_once() {
    let (pool, url) = fresh_db("keeper_once").await;
    let (stub_addr, done) = stub().await;
    std::env::set_var("KEEPER_ONCE_STUB", stub_addr.to_string());
    std::env::set_var("KEEPER_ONCE_DB_URL", &url);
    let first = boot(
        archives("once-a", "KEEPER_ONCE_STUB", "KEEPER_ONCE_DB_URL"),
        &url,
        Some(HOUR),
    )
    .await;
    let second = SecondReplica::start(
        &archives("once-b", "KEEPER_ONCE_STUB", "KEEPER_ONCE_DB_URL"),
        &url,
        HOUR,
    );

    let (status, body) = send(first.local_addr, "note-in", r#"{"key":"k1","slot":"held"}"#)
        .await
        .unwrap();
    assert!(status < 300, "the start parks: {body}");
    wait_for(&pool, PARKED, 1).await;

    let lock = hold_writes(&pool).await;
    let held_up = send(first.local_addr, "go-in", r#"{"key":"k1","slot":"held"}"#);
    tokio::time::sleep(Duration::from_secs(4)).await;
    let other = send(second.addr, "go-in", r#"{"key":"k1","slot":"held","n":2}"#);
    tokio::time::sleep(Duration::from_secs(2)).await;
    lock.rollback().await.expect("unlock");

    let (status, body) = held_up.await.unwrap();
    let (other_status, other_body) = other.await.unwrap();
    assert!(
        other_body.contains(CLAIM_HELD),
        "the second server is refused: {other_status} {other_body}"
    );
    assert!(status < 300, "the first pass commits: {body}");
    wait_for(&pool, LIVE, 0).await;
    tokio::time::sleep(Duration::from_secs(2)).await;
    assert_eq!(done.load(Ordering::SeqCst), 1, "the tail ran once");

    first.shutdown().await;
    drop(second);
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "docker"]
async fn a_chain_keeps_its_claim_while_its_lane_is_busy() {
    let (pool, url) = fresh_db("keeper_chain").await;
    let (stub_addr, _done) = stub().await;
    std::env::set_var("KEEPER_CHAIN_STUB", stub_addr.to_string());
    std::env::set_var("KEEPER_CHAIN_DB_URL", &url);
    let engine = boot(
        archives("chain", "KEEPER_CHAIN_STUB", "KEEPER_CHAIN_DB_URL"),
        &url,
        Some(HOUR),
    )
    .await;
    let addr = engine.local_addr;

    let (status, body) = send(addr, "call-in", r#"{"key":"s1"}"#).await.unwrap();
    assert!(status < 300, "{body}");
    wait_for(&pool, PARKED, 1).await;
    let chain_instance: uuid::Uuid = sqlx::query_scalar("SELECT instance_id FROM instance_state")
        .fetch_one(&pool)
        .await
        .expect("the chain's instance");
    let (status, body) = send(addr, "note-in", r#"{"key":"k2","slot":"held"}"#)
        .await
        .unwrap();
    assert!(status < 300, "{body}");
    wait_for(&pool, PARKED, 2).await;

    let lock = hold_writes(&pool).await;
    let chain = send(addr, "call-go-in", r#"{"key":"s1"}"#);
    let deadline = Instant::now() + Duration::from_secs(5);
    while claim_of(&pool, chain_instance).await.0.is_none() {
        assert!(Instant::now() < deadline, "the chain claims its instance");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    tokio::time::sleep(Duration::from_secs(1)).await;
    let busy = send(addr, "go-in", r#"{"key":"k2","slot":"held"}"#);
    let unlock_at = Instant::now() + Duration::from_secs(5);
    let deadline = Instant::now() + Duration::from_secs(20);
    let mut lock = Some(lock);
    let mut unowned = 0;
    loop {
        let (owner, ended) = claim_of(&pool, chain_instance).await;
        if ended {
            break;
        }
        unowned += u32::from(owner.is_none());
        if Instant::now() >= unlock_at {
            if let Some(lock) = lock.take() {
                lock.rollback().await.expect("unlock");
            }
        }
        assert!(Instant::now() < deadline, "the chain completes");
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert_eq!(unowned, 0, "the claim stood until the last step committed");
    let (status, body) = chain.await.unwrap();
    assert!(status < 300, "{body}");
    let (status, body) = busy.await.unwrap();
    assert!(status < 300, "{body}");

    engine.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "docker"]
async fn a_pass_past_its_limit_gives_the_instance_up() {
    let limit = Duration::from_secs(2);
    let (pool, url) = fresh_db("keeper_limit").await;
    let (stub_addr, _done) = stub().await;
    std::env::set_var("KEEPER_LIMIT_STUB", stub_addr.to_string());
    std::env::set_var("KEEPER_LIMIT_DB_URL", &url);
    let first = boot(
        archives("limit-a", "KEEPER_LIMIT_STUB", "KEEPER_LIMIT_DB_URL"),
        &url,
        Some(limit),
    )
    .await;
    let second = SecondReplica::start(
        &archives("limit-b", "KEEPER_LIMIT_STUB", "KEEPER_LIMIT_DB_URL"),
        &url,
        limit,
    );

    let (status, body) = send(
        first.local_addr,
        "again-in",
        r#"{"key":"k1","slot":"held"}"#,
    )
    .await
    .unwrap();
    assert!(status < 300, "the start parks: {body}");
    wait_for(&pool, PARKED, 1).await;

    let lock = hold_writes(&pool).await;
    let held_up = send(
        first.local_addr,
        "again-go-in",
        r#"{"key":"k1","slot":"held"}"#,
    );
    tokio::time::sleep(Duration::from_secs(8)).await;
    // The claim has lapsed: the second replica runs its own pass, which the lock does not hold,
    // and parks the instance again.
    let (status, body) = send(second.addr, "again-go-in", r#"{"key":"k1","slot":"free"}"#)
        .await
        .unwrap();
    assert!(
        status < 300,
        "the second replica advances the instance: {body}"
    );
    let advanced: Vec<u8> = sqlx::query_scalar("SELECT serialised FROM instance_state")
        .fetch_one(&pool)
        .await
        .expect("the instance");
    tokio::time::sleep(Duration::from_secs(2)).await;
    lock.rollback().await.expect("unlock");

    let (status, body) = held_up.await.unwrap();
    assert!(
        body.contains(CLAIM_HELD),
        "the late step is refused: {status} {body}"
    );
    let after: Vec<u8> = sqlx::query_scalar("SELECT serialised FROM instance_state")
        .fetch_one(&pool)
        .await
        .expect("the instance");
    assert_eq!(after, advanced, "the late step changes nothing");
    assert_eq!(count(&pool, PARKED).await, 1);

    first.shutdown().await;
    drop(second);
}
