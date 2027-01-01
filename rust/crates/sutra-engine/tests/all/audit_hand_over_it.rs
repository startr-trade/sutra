//! The hand-over of audit records through the engine database, for engines started through
//! `serve()`: a step writes its records in its own transaction and waits for no spool, the shippers
//! load every store from the table, and nothing is lost or repeated when an engine stops.

use std::collections::HashMap;
use std::io::{Read, Write};
use std::net::{Shutdown, TcpStream};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicBool, AtomicU16, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, Instant};

use opentelemetry_proto::tonic::collector::logs::v1::logs_service_server::{
    LogsService, LogsServiceServer,
};
use opentelemetry_proto::tonic::collector::logs::v1::{
    ExportLogsServiceRequest, ExportLogsServiceResponse,
};
use opentelemetry_proto::tonic::common::v1::any_value::Value as AnyValue;
use serde_json::{json, Value};
use sqlx::postgres::PgPoolOptions;
use sqlx::PgPool;
use sutra_engine::config::{AuditConfig, AuditRedactionConfig, AuditRedactionOff};
use sutra_engine::{serve, DeploymentSourceKind, EngineConfig, StuckInstanceScannerConfig};
use sutra_persistence::stores::PgAuditHandOverStore;

use crate::audit_admin_support::{
    audit_config, database, database_on as database_of_server, key_gate, own_server, package,
    place, temp_dir, waiting, Engine, Fixture, KEY,
};

/// An audit record as the telemetry receiver got it.
#[derive(Debug, Clone, Default)]
struct Received {
    reference: String,
    instance: String,
    seq: i64,
    event_type: String,
}

/// An OTLP logs receiver that can refuse.
#[derive(Clone, Default)]
struct Receiver {
    stored: Arc<Mutex<Vec<Received>>>,
    refuse: Arc<AtomicBool>,
}

#[tonic::async_trait]
impl LogsService for Receiver {
    async fn export(
        &self,
        request: tonic::Request<ExportLogsServiceRequest>,
    ) -> Result<tonic::Response<ExportLogsServiceResponse>, tonic::Status> {
        if self.refuse.load(Ordering::SeqCst) {
            return Err(tonic::Status::unavailable("refused by the test"));
        }
        let records = request
            .into_inner()
            .resource_logs
            .into_iter()
            .flat_map(|r| r.scope_logs)
            .flat_map(|s| s.log_records)
            .map(|record| {
                let mut received = Received::default();
                for attribute in record.attributes {
                    match attribute.value.and_then(|v| v.value) {
                        Some(AnyValue::StringValue(text)) => match attribute.key.as_str() {
                            "sutra.audit.spool_ref" => received.reference = text,
                            "instance_id" => received.instance = text,
                            "event_type" => received.event_type = text,
                            _ => {}
                        },
                        Some(AnyValue::IntValue(n)) if attribute.key == "seq" => received.seq = n,
                        _ => {}
                    }
                }
                received
            });
        self.stored.lock().expect("stored").extend(records);
        Ok(tonic::Response::new(ExportLogsServiceResponse::default()))
    }
}

/// Start the receiver on a free port: its endpoint.
async fn listen(receiver: Receiver) -> String {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind");
    let address = listener.local_addr().expect("address");
    tokio::spawn(
        tonic::transport::Server::builder()
            .add_service(LogsServiceServer::new(receiver))
            .serve_with_incoming(tokio_stream::wrappers::TcpListenerStream::new(listener)),
    );
    format!("http://{address}")
}

/// Start an engine over the engine database `url` with the audit configuration `audit`.
async fn boot(
    archive: &[u8],
    pool: PgPool,
    url: String,
    audit: AuditConfig,
    audit_pool: Option<PgPool>,
) -> Engine {
    boot_keyed(archive, pool, url, audit, audit_pool, None).await
}

/// The sweep of an engine whose killed predecessor's claims are to end soon: every 5 s, a claim
/// 20 s after its last sign of life. The defaults are a minute and five.
fn quick_sweep() -> StuckInstanceScannerConfig {
    StuckInstanceScannerConfig {
        interval: Duration::from_secs(5),
        claim_timeout: Duration::from_secs(20),
        ..Default::default()
    }
}

/// [`boot`] of an engine that has the master key `master_key`.
async fn boot_keyed(
    archive: &[u8],
    pool: PgPool,
    url: String,
    audit: AuditConfig,
    audit_pool: Option<PgPool>,
    master_key: Option<&str>,
) -> Engine {
    let sweep = Default::default();
    boot_swept(
        archive, pool, url, audit, audit_pool, master_key, sweep, false,
    )
    .await
}

/// [`boot_keyed`] of an engine that frees the claims of a dead one as `instance_sweep` says.
#[allow(clippy::too_many_arguments)]
async fn boot_swept(
    archive: &[u8],
    pool: PgPool,
    url: String,
    audit: AuditConfig,
    audit_pool: Option<PgPool>,
    master_key: Option<&str>,
    instance_sweep: StuckInstanceScannerConfig,
    rls_bypass_check_enabled: bool,
) -> Engine {
    let files = audit.spool.files.as_ref().map(|files| files.dir.clone());
    let deployments = temp_dir("deployments");
    if !archive.is_empty() {
        place(&deployments, archive);
    }
    let running = serve(EngineConfig {
        deployment_source: DeploymentSourceKind::Dir,
        crypto_master_key: master_key.map(str::to_owned),
        crypto_envelope: Default::default(),
        incident_sql: false,
        deployments_dir: Some(deployments.clone()),
        deployments_poll_interval: Duration::from_millis(200),
        http_port: 0,
        http_max_body_bytes: 2 * 1024 * 1024,
        datasource_url: Some(url),
        datasource_username: None,
        datasource_password: None,
        outbox_tick_interval: Duration::from_millis(200),
        outbox_tuning: Default::default(),
        datasource_pools: Default::default(),
        outbox_retry: Default::default(),
        deferred_ack: Default::default(),
        instance_sweep,
        engine_shards: crate::shard_support::engine_shards_from_env(),
        instance_retention: Default::default(),
        external_task: Default::default(),
        audit,
        payload_cap_bytes: 10 * 1024 * 1024,
        rls_bypass_check_enabled,
        telemetry: sutra_engine::TelemetryConfig::default(),
        admin_auth: key_gate(),
        capacity_pools: Vec::new(),
        object_stores: Vec::new(),
        now_override: None,
        connectivity_events_channel: None,
        boot: Default::default(),
    })
    .await
    .expect("engine boots");
    Engine {
        running,
        pool,
        audit: audit_pool,
        files,
        deployments,
    }
}

async fn engine_database() -> (PgPool, String) {
    database(&["shipped/core", "shipped/deploy", "native"]).await
}

/// The audit configuration of a telemetry store at `endpoint` with its spool in `spool`.
fn telemetry_audit(endpoint: &str, spool: &std::path::Path) -> AuditConfig {
    let mut audit = audit_config();
    audit.otel_endpoint = Some(endpoint.to_string());
    audit.spool.spool.dir = spool.to_path_buf();
    audit.spool.shutdown_timeout = Duration::from_secs(2);
    audit
}

/// Make the spool refuse every step: one byte may wait, and a redaction-off window of a
/// deployment nobody has puts a record in it that the store, which refuses, does not take.
fn fill_the_spool(audit: &mut AuditConfig) {
    audit.spool.spool.max_bytes = 1;
    audit.redaction = AuditRedactionConfig {
        off: Some(AuditRedactionOff {
            until: time::OffsetDateTime::now_utc() + Duration::from_secs(3600),
            reason: "a full spool".to_string(),
            deployments: ["no-such-module".to_string()].into_iter().collect(),
        }),
        ..Default::default()
    };
}

/// Wait until `done` answers true.
async fn until<F, Fut>(what: &str, limit: Duration, mut done: F)
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = bool>,
{
    let deadline = Instant::now() + limit;
    while !done().await {
        assert!(Instant::now() < deadline, "{what}");
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

/// The rows that wait in the engine database.
async fn waiting_rows(pool: &PgPool) -> i64 {
    sqlx::query_scalar("SELECT count(*) FROM audit_hand_over")
        .fetch_one(pool)
        .await
        .expect("rows")
}

async fn drained(pool: &PgPool) {
    until("the table empties", Duration::from_secs(60), || async {
        waiting_rows(pool).await == 0
    })
    .await;
}

/// A step waits for no spool: with a spool that refuses every barrier an instance still parks, and
/// its records reach the store once it takes them.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "docker"]
async fn a_handed_over_step_does_not_wait_for_the_spool() {
    let receiver = Receiver::default();
    receiver.refuse.store(true, Ordering::SeqCst);
    let endpoint = listen(receiver.clone()).await;
    let (pool, url) = engine_database().await;
    let mut audit = telemetry_audit(&endpoint, &temp_dir("spool"));
    fill_the_spool(&mut audit);
    let engine = boot(&waiting("v1"), pool.clone(), url, audit, None).await;
    // The switch opens just after the start.
    tokio::time::sleep(Duration::from_secs(2)).await;

    for _ in 0..3 {
        let started = Instant::now();
        engine.park("{}").await;
        assert!(started.elapsed() < Duration::from_secs(10));
    }
    assert!(waiting_rows(&pool).await >= 3);
    assert!(receiver.stored.lock().expect("stored").is_empty());

    receiver.refuse.store(false, Ordering::SeqCst);
    drained(&pool).await;
    let stored = receiver.stored.lock().expect("stored").clone();
    let parked = engine.instances("SUSPENDED").await;
    for instance in parked {
        assert!(
            stored
                .iter()
                .any(|r| r.instance == instance && r.event_type == "INSTANCE_SUSPENDED"),
            "{instance}: {stored:?}"
        );
    }
    engine.running.shutdown().await;
}

/// A cancel needs no spool: its record is handed over in its own transaction.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "docker"]
async fn a_cancel_works_while_the_spool_is_sick() {
    let receiver = Receiver::default();
    let endpoint = listen(receiver.clone()).await;
    let (pool, url) = engine_database().await;
    let spool = temp_dir("spool");
    let engine = boot(
        &waiting("v1"),
        pool.clone(),
        url.clone(),
        telemetry_audit(&endpoint, &spool),
        None,
    )
    .await;
    let instance = engine.park("{}").await;
    until("the park is shipped", Duration::from_secs(30), || async {
        receiver
            .stored
            .lock()
            .expect("stored")
            .iter()
            .any(|r| r.event_type == "INSTANCE_SUSPENDED")
    })
    .await;
    engine.running.shutdown().await;

    receiver.refuse.store(true, Ordering::SeqCst);
    let mut audit = telemetry_audit(&endpoint, &spool);
    fill_the_spool(&mut audit);
    let engine = boot(&waiting("v1"), pool.clone(), url, audit, None).await;
    tokio::time::sleep(Duration::from_secs(2)).await;

    let (status, answer) = engine
        .call("POST", &format!("/admin/instances/{instance}/cancel"), "")
        .await;
    assert_eq!(status, 200, "{answer}");
    receiver.refuse.store(false, Ordering::SeqCst);
    until("the cancel is shipped", Duration::from_secs(60), || async {
        receiver
            .stored
            .lock()
            .expect("stored")
            .iter()
            .any(|r| r.instance == instance && r.event_type == "SUTRA.INSTANCE_CANCELLED")
    })
    .await;
    engine.running.shutdown().await;
}

// -------------------------------------------------------------------------------------------
// The SQL store, the engine in a process of its own, and what the tests read back
// -------------------------------------------------------------------------------------------

fn sql_audit(url: &str, spool: &Path) -> AuditConfig {
    let mut audit = audit_config();
    audit.sql.url = Some(url.to_string());
    audit.spool.spool.dir = spool.to_path_buf();
    audit.spool.shutdown_timeout = Duration::from_secs(2);
    audit
}

fn files_audit(dir: &Path, spool: &Path) -> AuditConfig {
    let mut audit = audit_config();
    audit.spool.files = Some(sutra_channels::AuditFilesConfig::new(dir));
    audit.spool.spool.dir = spool.to_path_buf();
    audit.spool.shutdown_timeout = Duration::from_secs(2);
    audit
}

/// Two timer waits of `wait` each.
fn two_waits(wait: &str) -> Vec<u8> {
    let catch = |id: &str, from: &str, to: &str| {
        format!(
            r#"<bpmn:intermediateCatchEvent id="{id}">
              <bpmn:timerEventDefinition><bpmn:timeDuration>{wait}</bpmn:timeDuration></bpmn:timerEventDefinition>
              <bpmn:incoming>{from}</bpmn:incoming><bpmn:outgoing>{to}</bpmn:outgoing>
            </bpmn:intermediateCatchEvent>"#
        )
    };
    let body = format!(
        r#"{}<bpmn:sequenceFlow id="f2" sourceRef="Wait" targetRef="Again"/>{}
        <bpmn:sequenceFlow id="f3" sourceRef="Again" targetRef="End"/>
        <bpmn:endEvent id="End"><bpmn:incoming>f3</bpmn:incoming></bpmn:endEvent>"#,
        catch("Wait", "f1", "f2"),
        catch("Again", "f2", "f3"),
    );
    package(&Fixture {
        extension: "<q:audit/>",
        start: r#"<q:source channel="go"/>"#,
        first: "Wait",
        body: &body,
        channels: &[],
        files: &[],
        pool: None,
    })
}

/// A start that calls `sink` while its caller waits, and ends.
fn calling(sink: &str) -> Vec<u8> {
    let root = temp_dir("call-src");
    std::fs::create_dir_all(root.join("bpmn")).expect("bpmn");
    let bpmn = r#"<?xml version="1.0" encoding="UTF-8"?>
<bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL"
                  xmlns:q="urn:sutra:q:1.0" id="Definitions_call"
                  targetNamespace="urn:sutra:module:kept:1.0.0">
  <bpmn:process id="kept" isExecutable="true">
    <bpmn:extensionElements><q:audit/></bpmn:extensionElements>
    <bpmn:startEvent id="Start">
      <bpmn:extensionElements><q:source channel="go" name="msg"/><q:alias name="conv" expression="msg.ref"/></bpmn:extensionElements>
      <bpmn:outgoing>f1</bpmn:outgoing>
    </bpmn:startEvent>
    <bpmn:sequenceFlow id="f1" sourceRef="Start" targetRef="Call"/>
    <bpmn:serviceTask id="Call" implementation="channel:svc">
      <bpmn:extensionElements><q:source channel="svc-answers" name="a"/><q:timeout duration="PT10S"/></bpmn:extensionElements>
      <bpmn:incoming>f1</bpmn:incoming><bpmn:outgoing>f2</bpmn:outgoing>
    </bpmn:serviceTask>
    <bpmn:sequenceFlow id="f2" sourceRef="Call" targetRef="End"/>
    <bpmn:endEvent id="End"><bpmn:incoming>f2</bpmn:incoming></bpmn:endEvent>
  </bpmn:process>
</bpmn:definitions>
"#;
    let inbound = |name: &str| {
        format!(
            "  - name: {name}\n    transport: http\n    bind: \"POST /channels/{name}\"\n    codec: json\n    \
             auth:\n      scheme: apikey\n      apikey:\n        value: {KEY}\n        header: X-Api-Key\n"
        )
    };
    let channels = format!(
        "channels:\n{}{}  - name: svc\n    direction: outbound\n    transport: http\n    \
         bind: \"{sink}\"\n    ack-mode: on-complete\n",
        inbound("go"),
        inbound("svc-answers"),
    );
    std::fs::write(root.join("bpmn/kept.bpmn"), bpmn).expect("bpmn");
    std::fs::write(root.join("channels.yaml"), channels).expect("channels");
    std::fs::write(
        root.join("package.yaml"),
        "labels:\n  \"tenant\": \"default\"\n  \"module\": \"kept\"\n  \"version\": \"1.0.0\"\n\
         engine:\n  minContract: 1\n",
    )
    .expect("package.yaml");
    let out = temp_dir("call-pkg");
    let outcome = sutra_loader::assemble_dir(&root, &out, &sutra_loader::PackageOptions::default())
        .expect("fixture package seals");
    std::fs::read(&outcome.archives[0].file_path).expect("archive bytes")
}

/// What tells [`engine_child`] to run, as JSON.
const CHILD: &str = "SUTRA_TEST_HAND_OVER_ENGINE";

/// Not a test: the engine of the kill tests, in its own process. Without the variable it does
/// nothing.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "docker"]
async fn engine_child() {
    let Ok(spec) = std::env::var(CHILD) else {
        return;
    };
    let spec: Value = serde_json::from_str(&spec).expect("the child's settings");
    let text = |name: &str| spec[name].as_str().map(str::to_owned);
    let archive = std::fs::read(text("archive").expect("archive")).expect("archive");
    let url = text("engineUrl").expect("engine url");
    let pool = PgPoolOptions::new().connect_lazy(&url).expect("engine url");
    let spool = PathBuf::from(text("spoolDir").expect("spool"));
    let audit = match text("filesDir") {
        Some(files) => files_audit(Path::new(&files), &spool),
        None => sql_audit(&text("auditUrl").expect("audit url"), &spool),
    };
    let sweep = if spec["quickSweep"] == true {
        quick_sweep()
    } else {
        Default::default()
    };
    let engine = boot_swept(&archive, pool, url, audit, None, None, sweep, false).await;
    let port_file = PathBuf::from(text("portFile").expect("port file"));
    let staged = port_file.with_extension("tmp");
    std::fs::write(&staged, engine.running.local_addr.port().to_string()).expect("port file");
    std::fs::rename(&staged, &port_file).expect("port file");
    std::future::pending::<()>().await;
}

/// A child engine, ended with `SIGKILL` when killed or dropped.
struct Killed {
    child: Child,
    port: u16,
}

impl Killed {
    fn kill(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

impl Drop for Killed {
    fn drop(&mut self) {
        self.kill();
    }
}

/// The databases, the directories and the package engines run over.
struct Site {
    engine: PgPool,
    audit: PgPool,
    engine_url: String,
    audit_url: String,
    dir: PathBuf,
    archive: Vec<u8>,
}

impl Site {
    async fn new(archive: Vec<u8>) -> Site {
        let (engine, engine_url) = engine_database().await;
        let (audit, audit_url) = database(&["shipped/audit"]).await;
        Site {
            engine,
            audit,
            engine_url,
            audit_url,
            dir: temp_dir("hand-over-site"),
            archive,
        }
    }

    /// [`Self::new`] on the server at `port`.
    async fn on(port: u16, archive: Vec<u8>) -> Site {
        let (engine, engine_url) =
            database_of_server(port, &["shipped/core", "shipped/deploy", "native"]).await;
        let (audit, audit_url) = database_of_server(port, &["shipped/audit"]).await;
        Site {
            engine,
            audit,
            engine_url,
            audit_url,
            dir: temp_dir("hand-over-site"),
            archive,
        }
    }

    /// An engine of the SQL store in this process, with its spool in `spool`.
    async fn engine(&self, spool: &str, change: impl FnOnce(&mut AuditConfig)) -> Engine {
        let mut audit = sql_audit(&self.audit_url, &self.dir.join(spool));
        change(&mut audit);
        let engine = boot(
            &self.archive,
            self.engine.clone(),
            self.engine_url.clone(),
            audit,
            Some(self.audit.clone()),
        )
        .await;
        opened().await;
        engine
    }

    /// [`Self::engine`] with a master key, which an erasure of a subject needs.
    async fn keyed_engine(&self, spool: &str) -> Engine {
        let engine = boot_keyed(
            &self.archive,
            self.engine.clone(),
            self.engine_url.clone(),
            sql_audit(&self.audit_url, &self.dir.join(spool)),
            Some(self.audit.clone()),
            Some(MASTER),
        )
        .await;
        opened().await;
        engine
    }

    /// An engine in a process of its own, with a file store when `files` names one.
    async fn child(&self, files: Option<&Path>) -> Killed {
        self.child_swept(files, false).await
    }

    /// [`Self::child`], with [`quick_sweep`] when `quick`.
    async fn child_swept(&self, files: Option<&Path>, quick: bool) -> Killed {
        let archive = self.dir.join("child.sutra");
        std::fs::write(&archive, &self.archive).expect("archive");
        let port_file = temp_dir("hand-over-port").join("port");
        let spec = json!({
            "archive": archive,
            "engineUrl": self.engine_url,
            "auditUrl": self.audit_url,
            "filesDir": files,
            "spoolDir": self.dir.join("child-spool"),
            "portFile": port_file,
            "quickSweep": quick,
        });
        let child = Command::new(std::env::current_exe().expect("this test binary"))
            .args([
                "audit_hand_over_it::engine_child",
                "--exact",
                "--ignored",
                "--nocapture",
            ])
            .env(CHILD, spec.to_string())
            .stdin(Stdio::null())
            .spawn()
            .expect("the child starts");
        let mut process = Killed { child, port: 0 };
        let deadline = Instant::now() + Duration::from_secs(60);
        process.port = loop {
            if let Ok(text) = std::fs::read_to_string(&port_file) {
                break text.parse().expect("a port");
            }
            assert!(
                process.child.try_wait().expect("child state").is_none(),
                "the engine ended while starting"
            );
            assert!(Instant::now() < deadline, "the engine did not start");
            tokio::time::sleep(Duration::from_millis(50)).await;
        };
        loop {
            let (_, status) = call(process.port, "/sutra/deployments", None).await;
            if status["active"][0]["deploymentId"].is_string() {
                break;
            }
            assert!(Instant::now() < deadline, "the package did not deploy");
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        opened().await;
        process
    }
}

/// The switches open just after a start.
async fn opened() {
    tokio::time::sleep(Duration::from_secs(2)).await;
}

/// A `GET`, or a `POST` of `body`, with the key; status 0 when the engine did not answer.
async fn call(port: u16, path: &str, body: Option<&str>) -> (u16, Value) {
    let url = format!("http://127.0.0.1:{port}{path}");
    let client = reqwest::Client::new();
    let request = match body {
        Some(body) => client
            .post(url)
            .header("Content-Type", "application/json")
            .body(body.to_string()),
        None => client.get(url),
    };
    let sent = request
        .header("X-Api-Key", KEY)
        .timeout(Duration::from_secs(30))
        .send()
        .await;
    match sent {
        Ok(response) => {
            let status = response.status().as_u16();
            let text = response.text().await.unwrap_or_default();
            (status, serde_json::from_str(&text).unwrap_or(Value::Null))
        }
        Err(_) => (0, Value::Null),
    }
}

async fn start_one(port: u16) {
    let (status, answer) = call(port, "/channels/go", Some(r#"{"ref":"A"}"#)).await;
    assert!((200..300).contains(&status), "{status} {answer}");
}

async fn execute(pool: &PgPool, sql: &str) {
    sqlx::raw_sql(sql).execute(pool).await.expect(sql);
}

/// The backend of the database of `pool` that matches `condition`, once there is one.
async fn backend(pool: &PgPool, condition: &str) -> i32 {
    let sql = format!(
        "SELECT pid FROM pg_stat_activity \
          WHERE datname = current_database() AND pid <> pg_backend_pid() AND {condition} LIMIT 1"
    );
    for _ in 0..600 {
        let found: Option<i32> = sqlx::query_scalar(&sql)
            .fetch_optional(pool)
            .await
            .expect("pg_stat_activity");
        if let Some(pid) = found {
            return pid;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    panic!("no backend with {condition}");
}

async fn terminate(pool: &PgPool, pid: i32) {
    sqlx::query("SELECT pg_terminate_backend($1, 10000)")
        .bind(pid)
        .execute(pool)
        .await
        .expect("terminate");
}

/// Keep the SQL store from taking anything until the transaction ends.
async fn hold_the_store(audit: &PgPool) -> sqlx::Transaction<'static, sqlx::Postgres> {
    let mut held = audit.begin().await.expect("transaction");
    sqlx::query("LOCK TABLE audit_event IN EXCLUSIVE MODE")
        .execute(&mut *held)
        .await
        .expect("lock");
    held
}

/// How many stored records of `event_type` there are.
async fn count(audit: &PgPool, event_type: &str) -> i64 {
    sqlx::query_scalar("SELECT count(*) FROM audit_event WHERE event_type = $1")
        .bind(event_type)
        .fetch_one(audit)
        .await
        .expect("count")
}

async fn arrives(audit: &PgPool, event_type: &str, at_least: i64) {
    until(event_type, Duration::from_secs(60), || async {
        count(audit, event_type).await >= at_least
    })
    .await;
}

/// No record is stored twice.
async fn each_once(audit: &PgPool) {
    let (rows, references, records): (i64, i64, i64) = sqlx::query_as(
        "SELECT count(*), count(DISTINCT spool_ref), \
                count(DISTINCT (instance_id, seq, event_type, attempt_id)) \
           FROM audit_event WHERE attempt_id IS NOT NULL",
    )
    .fetch_one(audit)
    .await
    .expect("counts");
    assert_eq!((rows, rows), (references, records));
}

/// The records of `instance` by way: `(handed over, spooled)`. A handed-over record is named by
/// its attempt and number.
async fn ways(audit: &PgPool, instance: &str) -> (i64, i64) {
    sqlx::query_as(
        "SELECT count(*) FILTER (WHERE spool_ref = attempt_id || ':' || seq), \
                count(*) FILTER (WHERE spool_ref IS DISTINCT FROM attempt_id || ':' || seq) \
           FROM audit_event WHERE instance_id = $1::uuid AND attempt_id IS NOT NULL",
    )
    .bind(instance)
    .fetch_one(audit)
    .await
    .expect("ways")
}

// -------------------------------------------------------------------------------------------
// Crash points
// -------------------------------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread")]
#[ignore = "docker"]
async fn a_step_killed_before_its_commit_leaves_no_row() {
    let site = Site::new(waiting("v1")).await;
    let mut engine = site.child(None).await;
    execute(
        &site.engine,
        "CREATE FUNCTION hold() RETURNS trigger LANGUAGE plpgsql AS \
           $$ BEGIN PERFORM pg_sleep(60); RETURN NULL; END $$; \
         CREATE CONSTRAINT TRIGGER hold AFTER INSERT ON instance_state \
           DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION hold();",
    )
    .await;
    let port = engine.port;
    let sent = tokio::spawn(async move { call(port, "/channels/go", Some("{}")).await });
    let pid = backend(&site.engine, "wait_event = 'PgSleep'").await;
    engine.kill();
    terminate(&site.engine, pid).await;
    let _ = sent.await;
    execute(&site.engine, "DROP TRIGGER hold ON instance_state").await;
    assert_eq!(waiting_rows(&site.engine).await, 0);

    let engine = site.child(None).await;
    assert_eq!(count(&site.audit, "INSTANCE_SUSPENDED").await, 0);
    start_one(engine.port).await;
    arrives(&site.audit, "INSTANCE_SUSPENDED", 1).await;
    drained(&site.engine).await;
    assert_eq!(count(&site.audit, "INSTANCE_SUSPENDED").await, 1);
    each_once(&site.audit).await;
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "docker"]
async fn a_step_killed_after_its_commit_is_shipped_after_the_restart() {
    let site = Site::new(waiting("v1")).await;
    let mut engine = site.child(None).await;
    let held = hold_the_store(&site.audit).await;
    start_one(engine.port).await;
    let pid = backend(&site.audit, "wait_event_type = 'Lock'").await;
    assert!(waiting_rows(&site.engine).await > 0, "handed over");
    engine.kill();
    terminate(&site.audit, pid).await;
    held.rollback().await.expect("release");

    let _engine = site.child(None).await;
    arrives(&site.audit, "INSTANCE_SUSPENDED", 1).await;
    drained(&site.engine).await;
    assert_eq!(count(&site.audit, "INSTANCE_SUSPENDED").await, 1);
    each_once(&site.audit).await;
}

/// A proxy to PostgreSQL that drops the answer to one `COMMIT`: that of a transaction which
/// inserted hand-over rows.
struct LostAnswer {
    port: u16,
    armed: Arc<AtomicBool>,
}

fn read_message(stream: &mut TcpStream, header: usize) -> std::io::Result<Vec<u8>> {
    let mut message = vec![0u8; header];
    stream.read_exact(&mut message)?;
    let length = u32::from_be_bytes(message[header - 4..].try_into().expect("four")) as usize;
    message.resize(header + length - 4, 0);
    stream.read_exact(&mut message[header..])?;
    Ok(message)
}

fn pump(mut client: TcpStream, mut server: TcpStream, armed: Arc<AtomicBool>) {
    let lose = Arc::new(AtomicBool::new(false));
    let (mut from_client, mut to_server) = (
        client.try_clone().expect("clone"),
        server.try_clone().expect("clone"),
    );
    let losing = Arc::clone(&lose);
    std::thread::spawn(move || {
        let mut forward = || -> std::io::Result<()> {
            let startup = read_message(&mut from_client, 4)?;
            to_server.write_all(&startup)?;
            let mut inserts: Vec<Vec<u8>> = Vec::new();
            let mut inserted = false;
            loop {
                let message = read_message(&mut from_client, 5)?;
                let mut texts = message[5..].split(|b| *b == 0);
                let first = texts.next().unwrap_or_default().to_vec();
                let second = texts.next().unwrap_or_default().to_vec();
                match message[0] {
                    b'P' if second.starts_with(b"INSERT INTO audit_hand_over ") => {
                        inserts.push(first);
                    }
                    b'B' if inserts.contains(&second) => inserted = true,
                    b'Q' => {
                        if first == b"COMMIT" && inserted && armed.swap(false, Ordering::SeqCst) {
                            losing.store(true, Ordering::SeqCst);
                        }
                        inserted = false;
                    }
                    _ => {}
                }
                to_server.write_all(&message)?;
            }
        };
        let _ = forward();
        let _ = to_server.shutdown(Shutdown::Both);
    });
    std::thread::spawn(move || {
        while let Ok(message) = read_message(&mut server, 5) {
            if lose.load(Ordering::SeqCst) {
                // The server has answered: the commit has landed.
                if message[0] == b'Z' {
                    break;
                }
                continue;
            }
            if client.write_all(&message).is_err() {
                break;
            }
        }
        let _ = client.shutdown(Shutdown::Both);
        let _ = server.shutdown(Shutdown::Both);
    });
}

impl LostAnswer {
    fn start(server_port: u16) -> LostAnswer {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("proxy listener");
        let port = listener.local_addr().expect("proxy address").port();
        let armed = Arc::new(AtomicBool::new(false));
        let shared = Arc::clone(&armed);
        std::thread::spawn(move || {
            for client in listener.incoming() {
                let Ok(client) = client else { return };
                let server = TcpStream::connect(("127.0.0.1", server_port)).expect("server");
                pump(client, server, Arc::clone(&shared));
            }
        });
        LostAnswer { port, armed }
    }

    /// `url` through the proxy, without TLS.
    fn through(&self, url: &str) -> String {
        let (head, tail) = url.rsplit_once('@').expect("a url with a user");
        let (host, database) = tail.split_once('/').expect("a url with a database");
        let (host, _) = host.rsplit_once(':').expect("a port");
        format!("{head}@{host}:{}/{database}?sslmode=disable", self.port)
    }
}

fn port_of(url: &str) -> u16 {
    let tail = url.rsplit_once('@').expect("a url with a user").1;
    let host = tail.split_once('/').expect("a url with a database").0;
    host.rsplit_once(':')
        .expect("a port")
        .1
        .parse()
        .expect("a port")
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "docker"]
async fn a_lost_commit_answer_needs_no_resolver() {
    let site = Site::new(waiting("v1")).await;
    let proxy = LostAnswer::start(port_of(&site.engine_url));
    let engine = boot(
        &site.archive,
        site.engine.clone(),
        proxy.through(&site.engine_url),
        sql_audit(&site.audit_url, &site.dir.join("spool")),
        Some(site.audit.clone()),
    )
    .await;
    opened().await;
    proxy.armed.store(true, Ordering::SeqCst);
    let instance = engine.park("{}").await;
    assert!(
        !proxy.armed.load(Ordering::SeqCst),
        "the step's commit was cut"
    );
    let events = engine.events_with(&instance, "INSTANCE_SUSPENDED").await;
    drained(&site.engine).await;
    assert!(events.iter().all(|e| e.undecided.is_none()), "{events:?}");
    assert_eq!(count(&site.audit, "INSTANCE_SUSPENDED").await, 1);
    let (handed, spooled) = ways(&site.audit, &instance).await;
    assert!(handed > 0 && spooled == 0, "{handed} {spooled}");
    each_once(&site.audit).await;
    engine.running.shutdown().await;
}

/// Every line of the file store.
fn file_lines(dir: &Path) -> Vec<Value> {
    std::fs::read_dir(dir)
        .into_iter()
        .flatten()
        .filter_map(|entry| std::fs::read_to_string(entry.ok()?.path()).ok())
        .flat_map(|text| {
            text.lines()
                .filter_map(|line| serde_json::from_str::<Value>(line).ok())
                .collect::<Vec<_>>()
        })
        .collect()
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "docker"]
async fn a_kill_between_store_and_delete_repeats_nothing() {
    for with_files in [false, true] {
        let site = Site::new(waiting("v1")).await;
        let files = temp_dir("hand-over-files");
        let dir = with_files.then_some(files.as_path());
        let mut engine = site.child(dir).await;
        execute(
            &site.engine,
            "CREATE FUNCTION hold() RETURNS trigger LANGUAGE plpgsql AS \
               $$ BEGIN PERFORM pg_sleep(60); RETURN OLD; END $$; \
             CREATE TRIGGER hold BEFORE DELETE ON audit_hand_over \
               FOR EACH ROW EXECUTE FUNCTION hold();",
        )
        .await;
        start_one(engine.port).await;
        let pid = backend(&site.engine, "wait_event = 'PgSleep'").await;
        let suspended = |files: &Path| {
            file_lines(files)
                .iter()
                .filter(|line| line.to_string().contains("INSTANCE_SUSPENDED"))
                .count()
        };
        if with_files {
            assert_eq!(suspended(&files), 1, "the store has the batch");
        } else {
            assert_eq!(count(&site.audit, "INSTANCE_SUSPENDED").await, 1);
        }
        engine.kill();
        terminate(&site.engine, pid).await;
        execute(&site.engine, "DROP TRIGGER hold ON audit_hand_over").await;
        assert!(waiting_rows(&site.engine).await > 0, "not deleted");

        let _engine = site.child(dir).await;
        drained(&site.engine).await;
        if with_files {
            assert_eq!(suspended(&files), 1);
        } else {
            assert_eq!(count(&site.audit, "INSTANCE_SUSPENDED").await, 1);
            each_once(&site.audit).await;
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "docker"]
async fn a_store_that_answers_late_repeats_nothing() {
    let site = Site::new(waiting("v1")).await;
    execute(
        &site.audit,
        "CREATE SEQUENCE late; \
         CREATE FUNCTION hold() RETURNS trigger LANGUAGE plpgsql AS \
           $$ BEGIN IF nextval('late') = 1 THEN PERFORM pg_sleep(35); END IF; RETURN NULL; END $$; \
         CREATE CONSTRAINT TRIGGER hold AFTER INSERT ON audit_event \
           DEFERRABLE INITIALLY DEFERRED FOR EACH ROW \
           WHEN (NEW.event_type = 'INSTANCE_SUSPENDED') EXECUTE FUNCTION hold();",
    )
    .await;
    let engine = site.engine("spool", |_| {}).await;
    engine.park("{}").await;
    arrives(&site.audit, "INSTANCE_SUSPENDED", 1).await;
    drained(&site.engine).await;
    assert_eq!(count(&site.audit, "INSTANCE_SUSPENDED").await, 1);
    each_once(&site.audit).await;
    engine.running.shutdown().await;
}

/// A call chain begun by a start takes the spool, so that a kill after its last step finds the
/// commit marker and reports nothing as interrupted.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "docker"]
async fn a_chain_that_ended_before_a_kill_is_not_interrupted() {
    let app = axum::Router::new().fallback(axum::routing::post(|| async {
        ([("content-type", "application/json")], "{}")
    }));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("sink");
    let sink = format!("http://{}/svc", listener.local_addr().expect("address"));
    tokio::spawn(async move { axum::serve(listener, app).await.expect("sink serves") });

    let site = Site::new(calling(&sink)).await;
    let mut engine = site.child(None).await;
    let held = hold_the_store(&site.audit).await;
    start_one(engine.port).await;
    let pid = backend(&site.audit, "wait_event_type = 'Lock'").await;
    engine.kill();
    terminate(&site.audit, pid).await;
    held.rollback().await.expect("release");

    let _engine = site.child(None).await;
    arrives(&site.audit, "INSTANCE_COMPLETED", 1).await;
    drained(&site.engine).await;
    tokio::time::sleep(Duration::from_secs(3)).await;
    assert_eq!(count(&site.audit, "INSTANCE_COMPLETED").await, 1);
    assert_eq!(count(&site.audit, "SUTRA.INSTANCE_INTERRUPTED").await, 0);
}

// -------------------------------------------------------------------------------------------
// A refused insert, a cancel, an unreadable row
// -------------------------------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread")]
#[ignore = "docker"]
async fn a_step_whose_hand_over_is_refused_takes_the_spool() {
    let site = Site::new(waiting("v1")).await;
    let engine = site.engine("spool", |_| {}).await;
    let before = engine.park("{}").await;
    engine.events_with(&before, "INSTANCE_SUSPENDED").await;
    assert_eq!(ways(&site.audit, &before).await.1, 0);

    // As a right taken away: the insert is refused for good.
    execute(
        &site.engine,
        "CREATE FUNCTION refuse() RETURNS trigger LANGUAGE plpgsql AS \
           $$ BEGIN RAISE insufficient_privilege; END $$; \
         CREATE TRIGGER refuse BEFORE INSERT ON audit_hand_over \
           FOR EACH ROW EXECUTE FUNCTION refuse();",
    )
    .await;
    let started = Instant::now();
    let instance = engine.park("{}").await;
    assert!(started.elapsed() < Duration::from_secs(10));
    engine.events_with(&instance, "INSTANCE_SUSPENDED").await;
    let (handed, spooled) = ways(&site.audit, &instance).await;
    assert!(handed == 0 && spooled > 0, "{handed} {spooled}");
    assert_eq!(waiting_rows(&site.engine).await, 0);
    each_once(&site.audit).await;
    engine.running.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "docker"]
async fn a_cancel_is_handed_over() {
    let site = Site::new(waiting("v1")).await;
    let engine = site.engine("spool", |_| {}).await;
    let instance = engine.park("{}").await;
    let (status, answer) = engine
        .call("POST", &format!("/admin/instances/{instance}/cancel"), "")
        .await;
    assert_eq!(status, 200, "{answer}");
    let events = engine
        .events_with(&instance, "SUTRA.INSTANCE_CANCELLED")
        .await;
    let cancel = events.last().expect("the cancel");
    assert_eq!(cancel.event_type, "SUTRA.INSTANCE_CANCELLED", "{events:?}");
    let (handed, spooled) = ways(&site.audit, &instance).await;
    assert!(handed > 0 && spooled == 0, "{handed} {spooled}");
    engine.running.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "docker"]
async fn an_unreadable_row_holds_back_neither_the_spool_nor_the_switch() {
    let site = Site::new(waiting("v1")).await;
    execute(
        &site.engine,
        "INSERT INTO audit_hand_over \
           (sink, deployment_id, instance_id, record_count, byte_count, records) \
         VALUES ('sql', 'dep-0000000000000000000000a1', \
                 '00000000-0000-0000-0000-000000000001', 1, 8, 'garbage' || chr(10))",
    )
    .await;
    let engine = site.engine("spool", |_| {}).await;
    // The row stood there at the start, so the switch opens only after a poll has found that it
    // cannot be read and the next look at the switch has seen that. A pass that is handed over
    // whole is the proof that it is open; the ones before it are that the spool ships.
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        let instance = engine.park("{}").await;
        engine.events_with(&instance, "INSTANCE_SUSPENDED").await;
        let (handed, spooled) = ways(&site.audit, &instance).await;
        if handed > 0 && spooled == 0 {
            break;
        }
        assert!(Instant::now() < deadline, "{handed} {spooled}");
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    until(
        "only the unreadable row",
        Duration::from_secs(30),
        || async { waiting_rows(&site.engine).await == 1 },
    )
    .await;
    // The spool's shipper is not held: what the spool holds reaches the store. A settled position
    // does wait for the row, because its records are not in the store.
    let (status, position) = engine
        .call("GET", "/admin/audit/position?settle=PT2S", "")
        .await;
    assert_eq!(status, 200, "{position}");
    assert!(
        position["stores"][0]["shipped"].as_u64() >= position["durable"].as_u64(),
        "{position}"
    );
    assert_eq!(position["handOver"][0]["waiting"], 1, "{position}");
    assert_eq!(position["settled"], false, "{position}");
    engine.running.shutdown().await;
}

// -------------------------------------------------------------------------------------------
// The three stores, replicas, the bound, upgrade and back
// -------------------------------------------------------------------------------------------

/// `(number, event)` of one parked instance's records, as `store` holds them.
async fn records_in(store: &str, hand_over: bool) -> Vec<(i64, String)> {
    let site = Site::new(waiting("v1")).await;
    let receiver = Receiver::default();
    let files = temp_dir("hand-over-files");
    let spool = site.dir.join("spool");
    let mut audit = match store {
        "sql" => sql_audit(&site.audit_url, &spool),
        "jsonl" => files_audit(&files, &spool),
        _ => telemetry_audit(&listen(receiver.clone()).await, &spool),
    };
    audit.hand_over.enabled = hand_over;
    let engine = boot(
        &site.archive,
        site.engine.clone(),
        site.engine_url.clone(),
        audit,
        Some(site.audit.clone()),
    )
    .await;
    opened().await;
    let instance = engine.park("{}").await;
    let mut found: Vec<(i64, String)> = Vec::new();
    for _ in 0..300 {
        found = match store {
            "sql" => engine
                .events(&instance)
                .await
                .into_iter()
                .map(|e| (i64::from(e.seq), e.event_type))
                .collect(),
            "jsonl" => file_lines(&files)
                .iter()
                .filter(|line| line["instanceId"] == instance.as_str())
                .map(|line| {
                    let seq = line["seq"].as_i64().expect("seq");
                    (seq, line["eventType"].as_str().expect("type").to_owned())
                })
                .collect(),
            _ => receiver
                .stored
                .lock()
                .expect("stored")
                .iter()
                .filter(|r| r.instance == instance)
                .map(|r| (r.seq, r.event_type.clone()))
                .collect(),
        };
        if found.iter().any(|(_, e)| e == "INSTANCE_SUSPENDED") {
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    drained(&site.engine).await;
    let handed: Option<String> =
        sqlx::query_scalar("SELECT max(last_reference) FROM audit_hand_over_state WHERE sink = $1")
            .bind(store)
            .fetch_one(&site.engine)
            .await
            .expect("state");
    assert_eq!(handed.is_some(), hand_over, "{store}: which way");
    engine.running.shutdown().await;
    found.sort();
    found
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "docker"]
async fn each_store_gets_the_same_records() {
    let reference = records_in("sql", false).await;
    assert!(
        reference.iter().any(|(_, e)| e == "INSTANCE_SUSPENDED"),
        "{reference:?}"
    );
    for store in ["sql", "jsonl", "otel"] {
        assert_eq!(records_in(store, true).await, reference, "{store}");
    }
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "docker"]
async fn another_replica_ships_the_rows_of_one_that_is_gone() {
    let site = Site::new(waiting("v1")).await;
    let mut gone = site.child(None).await;
    let held = hold_the_store(&site.audit).await;
    start_one(gone.port).await;
    let pid = backend(&site.audit, "wait_event_type = 'Lock'").await;
    assert!(waiting_rows(&site.engine).await > 0);
    gone.kill();
    terminate(&site.audit, pid).await;
    held.rollback().await.expect("release");

    let other = site.engine("other-spool", |_| {}).await;
    arrives(&site.audit, "INSTANCE_SUSPENDED", 1).await;
    drained(&site.engine).await;
    assert_eq!(count(&site.audit, "INSTANCE_SUSPENDED").await, 1);
    each_once(&site.audit).await;
    other.running.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "docker"]
async fn two_replicas_keep_the_order_of_an_instance() {
    let site = Site::new(two_waits("PT1S")).await;
    let first = site.engine("first-spool", |_| {}).await;
    let second = site.engine("second-spool", |_| {}).await;
    for _ in 0..10 {
        start_one(first.running.local_addr.port()).await;
        start_one(second.running.local_addr.port()).await;
    }
    arrives(&site.audit, "INSTANCE_COMPLETED", 20).await;
    drained(&site.engine).await;
    let stored: Vec<(String, i32)> = sqlx::query_as(
        "SELECT instance_id::text, seq FROM audit_event \
                         WHERE instance_id IS NOT NULL AND attempt_id IS NOT NULL ORDER BY ordinal",
    )
    .fetch_all(&site.audit)
    .await
    .expect("rows");
    let mut last: HashMap<String, i32> = HashMap::new();
    for (instance, seq) in stored {
        let previous = last.insert(instance.clone(), seq);
        assert!(
            previous.is_none_or(|p| p < seq),
            "{instance}: {previous:?} {seq}"
        );
    }
    assert_eq!(last.len(), 20);
    each_once(&site.audit).await;
    first.running.shutdown().await;
    second.running.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "docker"]
async fn a_store_that_is_away_sends_passes_to_the_spool_and_back() {
    let receiver = Receiver::default();
    let endpoint = listen(receiver.clone()).await;
    let (pool, url) = engine_database().await;
    let mut audit = telemetry_audit(&endpoint, &temp_dir("spool"));
    audit.hand_over.max_bytes = 16 * 1024 * 1024;
    let engine = boot(&two_waits("PT30S"), pool.clone(), url, audit, None).await;
    opened().await;

    receiver.refuse.store(true, Ordering::SeqCst);
    let instance = engine.park("{}").await;
    let rows = waiting_rows(&pool).await;
    assert!(rows > 0, "handed over");
    // Count the waiting records as over the bound.
    execute(&pool, "UPDATE audit_hand_over SET byte_count = 20000000").await;
    tokio::time::sleep(Duration::from_secs(12)).await;
    // Past the bound a pass takes the spool: the resumed instance adds no row.
    let second = engine.park("{}").await;
    assert_eq!(waiting_rows(&pool).await, rows);
    tokio::time::sleep(Duration::from_secs(20)).await;
    assert_eq!(waiting_rows(&pool).await, rows);

    receiver.refuse.store(false, Ordering::SeqCst);
    drained(&pool).await;
    for _ in 0..6 {
        let (status, answer) = engine
            .call("GET", "/admin/audit/position?settle=PT20S", "")
            .await;
        assert_eq!(status, 200, "{answer}");
        if answer["settled"] == true {
            break;
        }
    }
    until(
        "both instances are complete",
        Duration::from_secs(60),
        || async {
            let stored = receiver.stored.lock().expect("stored");
            [&instance, &second].iter().all(|id| {
                stored
                    .iter()
                    .any(|r| &&r.instance == id && r.event_type == "INSTANCE_COMPLETED")
            })
        },
    )
    .await;
    let stored = receiver.stored.lock().expect("stored").clone();
    for id in [&instance, &second] {
        let numbers: Vec<i64> = stored
            .iter()
            .filter(|r| &r.instance == id)
            .map(|r| r.seq)
            .collect();
        assert!(numbers.windows(2).all(|w| w[0] <= w[1]), "{numbers:?}");
    }

    // Passes hand over again.
    opened().await;
    receiver.refuse.store(true, Ordering::SeqCst);
    engine.park("{}").await;
    assert!(waiting_rows(&pool).await > 0, "handed over again");
    receiver.refuse.store(false, Ordering::SeqCst);
    engine.running.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "docker"]
async fn a_spool_of_0_9_3_ships_first() {
    let site = Site::new(waiting("v1")).await;
    // Without the hand-over an engine uses its spool as 0.9.3 does.
    let old = site
        .engine("spool", |audit| audit.hand_over.enabled = false)
        .await;
    let held = hold_the_store(&site.audit).await;
    let before = old.park("{}").await;
    old.running.shutdown().await;
    held.rollback().await.expect("release");
    assert_eq!(waiting_rows(&site.engine).await, 0);

    let engine = site.engine("spool", |_| {}).await;
    let after = engine.park("{}").await;
    engine.events_with(&before, "INSTANCE_SUSPENDED").await;
    engine.events_with(&after, "INSTANCE_SUSPENDED").await;
    let (handed, spooled) = ways(&site.audit, &before).await;
    assert!(handed == 0 && spooled > 0, "{handed} {spooled}");
    let (handed, spooled) = ways(&site.audit, &after).await;
    assert!(handed > 0 && spooled == 0, "{handed} {spooled}");
    each_once(&site.audit).await;
    engine.running.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "docker"]
async fn switched_off_it_drains_the_table() {
    let site = Site::new(waiting("v1")).await;
    let engine = site.engine("spool", |_| {}).await;
    let held = hold_the_store(&site.audit).await;
    let before = engine.park("{}").await;
    assert!(waiting_rows(&site.engine).await > 0);
    engine.running.shutdown().await;
    held.rollback().await.expect("release");

    let engine = site
        .engine("spool", |audit| audit.hand_over.enabled = false)
        .await;
    drained(&site.engine).await;
    engine.events_with(&before, "INSTANCE_SUSPENDED").await;
    let after = engine.park("{}").await;
    engine.events_with(&after, "INSTANCE_SUSPENDED").await;
    let (handed, spooled) = ways(&site.audit, &after).await;
    assert!(handed == 0 && spooled > 0, "{handed} {spooled}");
    each_once(&site.audit).await;
    engine.running.shutdown().await;
}

// -------------------------------------------------------------------------------------------
// Round trips
// -------------------------------------------------------------------------------------------

/// A server that counts its statements: its port.
fn counting_server() -> u16 {
    static SERVER: OnceLock<u16> = OnceLock::new();
    *SERVER.get_or_init(|| {
        std::thread::spawn(|| {
            use testcontainers::runners::SyncRunner;
            use testcontainers::ImageExt;
            let container = testcontainers_modules::postgres::Postgres::default()
                .with_tag("16-alpine")
                .with_cmd([
                    "postgres",
                    "-c",
                    "shared_preload_libraries=pg_stat_statements",
                ])
                .start()
                .expect("start postgres:16-alpine (docker required)");
            sutra_testkit::reap_on_exit(container.id());
            let port = container.get_host_port_ipv4(5432).expect("mapped 5432");
            std::mem::forget(container);
            port
        })
        .join()
        .expect("container bootstrap thread")
    })
}

/// A new database on `port` with the migration families `families`.
async fn database_on(port: u16, name: &str, families: &[&str]) -> (PgPool, String) {
    let url = |database: &str| format!("postgres://postgres:postgres@127.0.0.1:{port}/{database}");
    let admin = PgPoolOptions::new()
        .max_connections(1)
        .connect(&url("postgres"))
        .await
        .expect("admin");
    execute(&admin, &format!("CREATE DATABASE {name}")).await;
    let migrations = Path::new(env!("CARGO_MANIFEST_DIR")).join("../sutra-persistence/migrations");
    let roots: Vec<PathBuf> = families.iter().map(|f| migrations.join(f)).collect();
    let refs: Vec<&Path> = roots.iter().map(PathBuf::as_path).collect();
    let scripts = sutra_persistence::migrate::collect_migrations(&refs).expect("scripts");
    let pool = PgPoolOptions::new()
        .max_connections(2)
        .connect(&url(name))
        .await
        .expect("pool");
    let mut conn = pool.acquire().await.expect("connection");
    sutra_persistence::migrate::apply_migrations(&mut conn, &scripts)
        .await
        .expect("apply migrations");
    drop(conn);
    (pool, url(name))
}

/// What 1,000 parks cost an engine database: statements run once a step, and commits. The
/// shippers stand still, so that only the steps are counted.
async fn cost_of_a_thousand_steps(name: &str, hand_over: Option<bool>) -> (i64, i64) {
    const STEPS: i64 = 1_000;
    const SENDERS: i64 = 8;
    let port = counting_server();
    let (pool, url) = database_on(
        port,
        &format!("steps_{name}"),
        &["shipped/core", "shipped/deploy", "native"],
    )
    .await;
    let (audit_pool, audit_url) =
        database_on(port, &format!("audit_{name}"), &["shipped/audit"]).await;
    execute(&pool, "CREATE EXTENSION pg_stat_statements").await;
    let audit = match hand_over {
        Some(enabled) => {
            let mut audit = sql_audit(&audit_url, &temp_dir("spool"));
            audit.hand_over.enabled = enabled;
            audit
        }
        None => audit_config(),
    };
    let engine = boot(&waiting("v1"), pool.clone(), url, audit, None).await;
    opened().await;
    let held = hold_the_store(&audit_pool).await;
    // The first steps prepare the statements and wake the shippers.
    for _ in 0..20 {
        start_one(engine.running.local_addr.port()).await;
    }
    tokio::time::sleep(Duration::from_secs(2)).await;
    let commits = "SELECT xact_commit FROM pg_stat_database WHERE datname = current_database()";
    execute(&pool, "SELECT pg_stat_statements_reset()").await;
    let before: i64 = sqlx::query_scalar(commits)
        .fetch_one(&pool)
        .await
        .expect("commits");
    let senders: Vec<_> = (0..SENDERS)
        .map(|_| {
            let port = engine.running.local_addr.port();
            tokio::spawn(async move {
                for _ in 0..STEPS / SENDERS {
                    start_one(port).await;
                }
            })
        })
        .collect();
    for sender in senders {
        sender.await.expect("sender");
    }
    // The statistics of a backend are flushed a moment after its work.
    tokio::time::sleep(Duration::from_secs(2)).await;
    let calls: i64 = sqlx::query_scalar(
        "SELECT coalesce(sum(calls), 0)::int8 FROM pg_stat_statements \
          WHERE dbid = (SELECT oid FROM pg_database WHERE datname = current_database()) \
            AND calls >= $1",
    )
    .bind(STEPS / 2)
    .fetch_one(&pool)
    .await
    .expect("calls");
    let after: i64 = sqlx::query_scalar(commits)
        .fetch_one(&pool)
        .await
        .expect("commits");
    held.rollback().await.expect("release");
    engine.running.shutdown().await;
    (calls, after - before)
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "docker"]
async fn a_handed_over_step_makes_no_more_round_trips() {
    let handed = cost_of_a_thousand_steps("handed", Some(true)).await;
    let spooled = cost_of_a_thousand_steps("spooled", Some(false)).await;
    let without = cost_of_a_thousand_steps("without", None).await;
    println!("(statements, commits) of 1000 steps: handed {handed:?}, spooled {spooled:?}, without audit {without:?}");
    // One insert takes the place of one select; without audit there is neither.
    assert!(handed.0 <= spooled.0 + 50, "{handed:?} {spooled:?}");
    assert!(handed.0 <= without.0 + 1_050, "{handed:?} {without:?}");
    assert!(handed.1 <= spooled.1 + 100, "{handed:?} {spooled:?}");
    assert!(handed.1 <= without.1 + 100, "{handed:?} {without:?}");
}

/// Steps that follow one another are shipped together: a batch that was not full is followed by a
/// pause, because each batch is a commit of the store that waits for a sync. 50 ms is the pause.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "docker"]
async fn a_batch_that_was_not_full_is_followed_by_a_pause() {
    let site = Site::new(waiting("v1")).await;
    let engine = site.engine("spool", |_| {}).await;
    let port = engine.running.local_addr.port();
    // A batch is one update of the store's state row.
    let batches = || async {
        sqlx::query_scalar::<_, i64>(
            "SELECT n_tup_upd FROM pg_stat_user_tables WHERE relname = 'audit_hand_over_state'",
        )
        .fetch_one(&site.engine)
        .await
        .expect("batches")
    };
    let before = batches().await;
    let started = Instant::now();
    let senders: Vec<_> = (0..8)
        .map(|_| {
            tokio::spawn(async move {
                while started.elapsed() < Duration::from_secs(5) {
                    start_one(port).await;
                }
            })
        })
        .collect();
    for sender in senders {
        sender.await.expect("sender");
    }
    drained(&site.engine).await;
    let span = started.elapsed();
    // The statistics of a backend are flushed a moment after its work.
    tokio::time::sleep(Duration::from_secs(3)).await;
    let taken = batches().await - before;
    let (steps, records): (i64, i64) =
        sqlx::query_as("SELECT count(DISTINCT instance_id), count(*) FROM audit_event")
            .fetch_one(&site.audit)
            .await
            .expect("records");
    let most = span.as_millis() as i64 / 50 + records / 256 + 5;
    println!("{steps} steps with {records} records in {span:?}: {taken} batches, at most {most}");
    assert!(steps >= 200, "{steps} steps");
    assert!(taken <= most, "{taken} batches, more than {most}");
    engine.running.shutdown().await;
}

// -------------------------------------------------------------------------------------------
// Erasure, migration, the position and a redaction-off window
// -------------------------------------------------------------------------------------------

const MASTER: &str = "erasure-master";
const ERASE: &str = r#"{"keyId":"t1","subjectName":"caller","value":"caller-7"}"#;

/// Make the SQL store refuse every record until [`take_again`]. Reads and changes of what it
/// has still work.
async fn refuse_records(audit: &PgPool) {
    execute(
        audit,
        "CREATE FUNCTION refuse_records() RETURNS trigger LANGUAGE plpgsql AS \
           $$ BEGIN RAISE EXCEPTION 'refused by the test'; END $$; \
         CREATE TRIGGER refuse_records BEFORE INSERT ON audit_event \
           FOR EACH ROW EXECUTE FUNCTION refuse_records();",
    )
    .await;
}

async fn take_again(audit: &PgPool) {
    execute(audit, "DROP TRIGGER refuse_records ON audit_event").await;
}

/// The rows that wait for the instance.
async fn waiting_of(pool: &PgPool, instance: &str) -> i64 {
    sqlx::query_scalar("SELECT count(*) FROM audit_hand_over WHERE instance_id = $1::uuid")
        .bind(instance)
        .fetch_one(pool)
        .await
        .expect("rows of the instance")
}

/// Record `instance` under the subject [`ERASE`] names.
async fn record_subject(engine: &Engine, instance: &str) {
    use sutra_crypto::KeyProvider;
    use sutra_persistence::stores::{PgSubjectIndexStore, SubjectIndexStore};

    let deployment = engine.active_deployment().await;
    let blind = sutra_crypto::HkdfKeyProvider::new(MASTER.as_bytes())
        .blind_index_key("t1")
        .expect("index key")
        .blind("caller-7");
    PgSubjectIndexStore::new(engine.pool.clone())
        .record(
            &sutra_persistence::DeploymentId::new(&deployment).expect("deployment id"),
            instance.parse().expect("uuid"),
            "caller",
            &blind,
        )
        .await
        .expect("subject row");
}

/// `POST path body` to `engine`, running beside the test.
fn send(engine: &Engine, path: String, body: String) -> tokio::task::JoinHandle<(u16, Value)> {
    let port = engine.running.local_addr.port();
    tokio::spawn(async move { call(port, &path, Some(&body)).await })
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "docker"]
async fn an_erasure_waits_for_waiting_rows_of_every_replica() {
    let site = Site::new(waiting("v1")).await;
    let erasing = site.keyed_engine("spool-a").await;
    let stepping = site.keyed_engine("spool-b").await;
    refuse_records(&site.audit).await;
    let instance = stepping.park("{}").await;
    record_subject(&stepping, &instance).await;
    assert!(waiting_of(&site.engine, &instance).await > 0, "handed over");

    let erasure = send(&erasing, "/admin/subjects/erase".into(), ERASE.into());
    tokio::time::sleep(Duration::from_secs(2)).await;
    assert!(!erasure.is_finished(), "the erasure waits for the rows");
    take_again(&site.audit).await;
    let (status, answer) = erasure.await.expect("the request");
    assert_eq!(status, 200, "{answer}");
    assert_eq!(answer["erasedCount"], 1, "{answer}");
    assert_eq!(waiting_of(&site.engine, &instance).await, 0);
    arrives(&site.audit, "INSTANCE_SUSPENDED", 1).await;
    erasing.running.shutdown().await;
    stepping.running.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "docker"]
async fn an_erasure_with_the_store_away_can_be_repeated() {
    let site = Site::new(waiting("v1")).await;
    let engine = site.keyed_engine("spool").await;
    refuse_records(&site.audit).await;
    let instance = engine.park("{}").await;
    record_subject(&engine, &instance).await;

    let (status, answer) = engine.call("POST", "/admin/subjects/erase", ERASE).await;
    assert_eq!(status, 503, "{answer}");
    assert_eq!(engine.instances("SUSPENDED").await, vec![instance.clone()]);
    assert!(waiting_of(&site.engine, &instance).await > 0);

    take_again(&site.audit).await;
    drained(&site.engine).await;
    let (status, answer) = engine.call("POST", "/admin/subjects/erase", ERASE).await;
    assert_eq!(status, 200, "{answer}");
    assert_eq!(answer["erasedCount"], 1, "{answer}");
    assert!(engine.instances("SUSPENDED").await.is_empty());
    engine.running.shutdown().await;
}

/// A role without rights on the hand-over tables writes none of its records there. An empty table
/// stops neither the position nor an erasure; rows that may be there, and that it cannot see, stop
/// both, and the answer names the grant.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "docker"]
async fn a_role_without_rights_on_the_table_is_stopped_only_by_rows_it_cannot_see() {
    let mut site = Site::new(waiting("v1")).await;
    let role = format!("blind_{}", std::process::id());
    execute(
        &site.engine,
        &format!(
            "CREATE ROLE {role} LOGIN PASSWORD 'app' BYPASSRLS; \
             GRANT USAGE, CREATE ON SCHEMA public TO {role}; \
             GRANT ALL ON ALL TABLES IN SCHEMA public TO {role}; \
             GRANT ALL ON ALL SEQUENCES IN SCHEMA public TO {role}; \
             REVOKE ALL ON audit_hand_over, audit_hand_over_state FROM {role}"
        ),
    )
    .await;
    site.engine_url = site
        .engine_url
        .replace("postgres:postgres@", &format!("{role}:app@"));
    let engine = site.keyed_engine("spool").await;
    let settled = "/admin/audit/position?settle=PT20S";

    let instance = engine.park("{}").await;
    record_subject(&engine, &instance).await;
    let (status, answer) = engine.call("GET", settled, "").await;
    assert_eq!(status, 200, "{answer}");
    assert_eq!(answer["settled"], true, "{answer}");
    assert!(answer.get("handOver").is_none(), "{answer}");
    let (status, answer) = engine.call("POST", "/admin/subjects/erase", ERASE).await;
    assert_eq!(status, 200, "{answer}");
    assert_eq!(answer["erasedCount"], 1, "{answer}");

    let second = engine.park("{}").await;
    record_subject(&engine, &second).await;
    execute(
        &site.engine,
        "INSERT INTO audit_hand_over \
           (sink, deployment_id, instance_id, record_count, byte_count, records) \
         VALUES ('sql', 'dep-0000000000000000000000a1', gen_random_uuid(), 1, 8, \
                 'garbage' || chr(10))",
    )
    .await;
    for (method, path, body) in [
        ("GET", settled, ""),
        ("POST", "/admin/subjects/erase", ERASE),
    ] {
        let (status, answer) = engine.call(method, path, body).await;
        assert_eq!(status, 503, "{path}: {answer}");
        assert!(
            answer.to_string().contains("SELECT on audit_hand_over"),
            "{path}: {answer}"
        );
    }

    execute(&site.engine, "DELETE FROM audit_hand_over").await;
    execute(&site.engine, "VACUUM audit_hand_over").await;
    let (status, answer) = engine.call("GET", settled, "").await;
    assert_eq!(status, 200, "{answer}");
    assert_eq!(answer["settled"], true, "{answer}");
    engine.running.shutdown().await;
}

/// A role that owns nothing and is bound by row security, on an engine database and its audit
/// database: the rights the engine needs on the tables their owner made, and on the hand-over
/// tables no more than a hand-over needs.
async fn hardened(site: &mut Site) {
    let role = format!("hardened_{}", std::process::id());
    execute(
        &site.engine,
        &format!("CREATE ROLE {role} LOGIN PASSWORD 'app' NOBYPASSRLS"),
    )
    .await;
    for database in [&site.engine, &site.audit] {
        execute(
            database,
            &format!(
                "GRANT USAGE, CREATE ON SCHEMA public TO {role}; \
                 GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA public TO {role}; \
                 GRANT USAGE, SELECT ON ALL SEQUENCES IN SCHEMA public TO {role}"
            ),
        )
        .await;
    }
    execute(
        &site.engine,
        &format!(
            "REVOKE ALL ON audit_hand_over, audit_hand_over_state FROM {role}; \
             GRANT SELECT, INSERT, DELETE ON audit_hand_over TO {role}; \
             GRANT SELECT, INSERT, UPDATE ON audit_hand_over_state TO {role}"
        ),
    )
    .await;
    for url in [&mut site.engine_url, &mut site.audit_url] {
        *url = url.replace("postgres:postgres@", &format!("{role}:app@"));
    }
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "docker"]
async fn a_hardened_role_hands_over() {
    let mut site = Site::new(two_waits("PT3S")).await;
    hardened(&mut site).await;
    let engine = boot_swept(
        &site.archive,
        site.engine.clone(),
        site.engine_url.clone(),
        sql_audit(&site.audit_url, &site.dir.join("spool")),
        Some(site.audit.clone()),
        Some(MASTER),
        Default::default(),
        true,
    )
    .await;
    opened().await;

    let instance = engine.park("{}").await;
    record_subject(&engine, &instance).await;
    arrives(&site.audit, "INSTANCE_COMPLETED", 1).await;
    let (handed, spooled) = ways(&site.audit, &instance).await;
    assert!(handed > 0 && spooled == 0, "{handed} {spooled}");
    each_once(&site.audit).await;

    let (answer, handed) = position(&engine, "PT30S").await;
    assert_eq!(answer["settled"], true, "{answer}");
    assert_eq!(handed["waiting"], 0, "{answer}");
    assert!(handed["last"].is_string(), "{answer}");

    let (status, answer) = engine.call("POST", "/admin/subjects/erase", ERASE).await;
    assert_eq!(status, 200, "{answer}");
    engine.running.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "docker"]
async fn a_migration_carries_waiting_rows() {
    let site = Site::new(waiting("v1")).await;
    let engine = site.engine("spool", |_| {}).await;
    refuse_records(&site.audit).await;
    let instance = engine.park("{}").await;
    let target = engine.redeploy(&waiting("v2")).await;
    assert!(waiting_of(&site.engine, &instance).await > 0, "handed over");

    let migration = send(
        &engine,
        format!("/admin/instances/{instance}/migrate"),
        format!(r#"{{"targetDeploymentId":"{target}"}}"#),
    );
    tokio::time::sleep(Duration::from_secs(2)).await;
    assert!(!migration.is_finished(), "the carry waits for the rows");
    take_again(&site.audit).await;
    let (status, report) = migration.await.expect("the request");
    assert_eq!(status, 200, "{report}");
    assert_eq!(report["migrated"], true, "{report}");
    drained(&site.engine).await;
    arrives(&site.audit, "INSTANCE_SUSPENDED", 1).await;
    let (under_target, elsewhere): (i64, i64) = sqlx::query_as(
        "SELECT count(*) FILTER (WHERE deployment_id = $2 AND event_type = 'INSTANCE_SUSPENDED'), \
                count(*) FILTER (WHERE deployment_id <> $2) \
           FROM audit_event WHERE instance_id = $1::uuid",
    )
    .bind(&instance)
    .bind(&target)
    .fetch_one(&site.audit)
    .await
    .expect("journal");
    assert_eq!((under_target, elsewhere), (1, 0), "{report}");
    engine.running.shutdown().await;
}

/// The position after a wait of at most `settle`, and its one handed-over store.
async fn position(engine: &Engine, settle: &str) -> (Value, Value) {
    let (status, answer) = engine
        .call("GET", &format!("/admin/audit/position?settle={settle}"), "")
        .await;
    assert_eq!(status, 200, "{answer}");
    let handed = answer["handOver"].as_array().expect("handOver").clone();
    assert_eq!(handed.len(), 1, "{answer}");
    assert_eq!(handed[0]["store"], "sql", "{answer}");
    // What the table's way took last is one of the references an observer waits for.
    if !handed[0]["last"].is_null() {
        let last_refs = answer["stores"][0]["lastRefs"]
            .as_array()
            .expect("lastRefs");
        assert!(last_refs.contains(&handed[0]["last"]), "{answer}");
    }
    (answer, handed[0].clone())
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "docker"]
async fn position_covers_waiting_rows() {
    let site = Site::new(waiting("v1")).await;
    let engine = site.engine("spool", |_| {}).await;
    refuse_records(&site.audit).await;
    engine.park("{}").await;

    let (answer, handed) = position(&engine, "PT1S").await;
    assert_eq!(answer["settled"], false, "{answer}");
    assert!(handed["waiting"].as_i64() > Some(0), "{answer}");
    assert_eq!(handed["last"], Value::Null, "{answer}");
    let source = handed["source"].as_str().expect("source").to_owned();

    // The rows of one replica are waited for by every other.
    let second = site.engine("spool-b", |_| {}).await;
    let (answer, handed) = position(&second, "PT1S").await;
    assert_eq!(answer["settled"], false, "{answer}");
    assert_eq!(handed["source"], source.as_str(), "{answer}");

    take_again(&site.audit).await;
    let (answer, handed) = position(&second, "PT30S").await;
    assert_eq!(answer["settled"], true, "{answer}");
    assert_eq!(handed["waiting"], 0, "{answer}");
    let last = handed["last"].as_str().expect("last").to_owned();
    let held: i64 = sqlx::query_scalar("SELECT count(*) FROM audit_event WHERE spool_ref = $1")
        .bind(&last)
        .fetch_one(&site.audit)
        .await
        .expect("the last record");
    assert_eq!(held, 1, "{answer}");
    let (_, first) = position(&engine, "PT30S").await;
    assert_eq!(first["last"], last.as_str(), "{first}");
    second.running.shutdown().await;
    engine.running.shutdown().await;

    let engine = site.engine("spool", |_| {}).await;
    let (_, handed) = position(&engine, "PT20S").await;
    assert_eq!(handed["source"], source.as_str(), "{handed}");
    assert_eq!(handed["last"], last.as_str(), "{handed}");
    engine.running.shutdown().await;
}

const CARD: &str = "4111111111111111";

/// A process audited with its payload that masks `/card` of its start message, and waits for
/// `more`.
fn masking() -> Vec<u8> {
    let body = r#"<bpmn:receiveTask id="Wait">
      <bpmn:extensionElements>
        <q:source channel="more" name="answer"/>
        <q:alias name="key" expression="answer.ref" unique="true"/>
      </bpmn:extensionElements>
      <bpmn:incoming>f1</bpmn:incoming><bpmn:outgoing>f2</bpmn:outgoing>
    </bpmn:receiveTask>
    <bpmn:sequenceFlow id="f2" sourceRef="Wait" targetRef="End"/>
    <bpmn:endEvent id="End"><bpmn:incoming>f2</bpmn:incoming></bpmn:endEvent>"#;
    package(&Fixture {
        extension: r#"<q:audit events="all" capture="payload"/>"#,
        start: r#"<q:source channel="go" name="payload">
          <q:redactors><q:redactor ref="ids"/></q:redactors>
        </q:source>
        <q:alias name="key" expression="payload.ref" unique="true"/>"#,
        first: "Wait",
        body,
        channels: &["more"],
        files: &[("redactors/ids.hbs", "/card\n")],
        pool: None,
    })
}

/// The tables of the engine database that hold `value` in a row.
async fn tables_holding(pool: &PgPool, value: &str) -> Vec<String> {
    let tables: Vec<String> = sqlx::query_scalar(
        "SELECT format('%I.%I', table_schema, table_name) FROM information_schema.tables \
          WHERE table_type = 'BASE TABLE' \
            AND table_schema NOT IN ('pg_catalog', 'information_schema')",
    )
    .fetch_all(pool)
    .await
    .expect("tables");
    assert!(tables.len() > 5, "{tables:?}");
    let mut holding = Vec::new();
    for table in tables {
        let found: bool = sqlx::query_scalar(&format!(
            "SELECT EXISTS (SELECT 1 FROM {table} t WHERE strpos(t::text, $1) > 0)"
        ))
        .bind(value)
        .fetch_one(pool)
        .await
        .expect("search");
        if found {
            holding.push(table);
        }
    }
    holding
}

/// A step's records are in the engine database only while they wait for a store, in the table of
/// the hand-over; with the hand-over off they are never there.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "docker"]
async fn nothing_of_a_step_stays_in_the_engine_database() {
    let site = Site::new(waiting("v1")).await;
    let engine = site.engine("spool", |_| {}).await;
    refuse_records(&site.audit).await;
    engine.park("{}").await;
    // That the record is found shows that the search finds one.
    assert_eq!(
        tables_holding(&site.engine, "INSTANCE_SUSPENDED").await,
        vec!["public.audit_hand_over".to_string()]
    );
    take_again(&site.audit).await;
    let (status, answer) = engine
        .call("GET", "/admin/audit/position?settle=PT30S", "")
        .await;
    assert_eq!(status, 200, "{answer}");
    assert_eq!(answer["settled"], true, "{answer}");
    assert_eq!(waiting_rows(&site.engine).await, 0);
    assert_eq!(
        tables_holding(&site.engine, "INSTANCE_SUSPENDED").await,
        Vec::<String>::new()
    );
    engine.running.shutdown().await;

    let site = Site::new(waiting("v1")).await;
    let engine = site
        .engine("spool", |audit| audit.hand_over.enabled = false)
        .await;
    for _ in 0..5 {
        engine.park("{}").await;
    }
    let (status, answer) = engine
        .call("GET", "/admin/audit/position?settle=PT30S", "")
        .await;
    assert_eq!(status, 200, "{answer}");
    assert_eq!(answer["settled"], true, "{answer}");
    let inserted = |table: &'static str| {
        let pool = site.engine.clone();
        async move {
            sqlx::query_scalar::<_, i64>(
                "SELECT coalesce(sum(n_tup_ins), 0)::bigint FROM pg_stat_user_tables \
                 WHERE relname = $1",
            )
            .bind(table)
            .fetch_one(&pool)
            .await
            .expect("table statistics")
        }
    };
    until("the parks are counted", Duration::from_secs(30), || async {
        inserted("instance_state").await >= 5
    })
    .await;
    assert_eq!(inserted("audit_hand_over").await, 0);
    engine.running.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "docker"]
async fn a_window_puts_nothing_clear_in_the_engine_database() {
    let site = Site::new(masking()).await;
    let engine = site
        .engine("spool", |audit| {
            audit.redaction = AuditRedactionConfig {
                off: Some(AuditRedactionOff {
                    until: time::OffsetDateTime::now_utc() + Duration::from_secs(3600),
                    reason: "tracing a fault".to_string(),
                    deployments: Default::default(),
                }),
                ..Default::default()
            };
        })
        .await;
    // Whatever would be handed over stays in the table.
    refuse_records(&site.audit).await;
    engine
        .park(&format!(r#"{{"ref":"K-1","card":"{CARD}"}}"#))
        .await;
    assert_eq!(waiting_rows(&site.engine).await, 0);
    assert_eq!(
        tables_holding(&site.engine, CARD).await,
        Vec::<String>::new()
    );

    take_again(&site.audit).await;
    until(
        "the clear record arrives",
        Duration::from_secs(60),
        || async {
            sqlx::query_scalar::<_, bool>(
                "SELECT EXISTS (SELECT 1 FROM audit_event \
              WHERE redaction_off AND strpos(payload_json, $1) > 0)",
            )
            .bind(CARD)
            .fetch_one(&site.audit)
            .await
            .expect("clear records")
        },
    )
    .await;
    engine.running.shutdown().await;
}

// -------------------------------------------------------------------------------------------
// Kill during load
// -------------------------------------------------------------------------------------------

/// `(event type, node)` of the records of one instance.
type History = Vec<(String, Option<String>)>;

/// The history of each instance in the SQL store, in the order of the records' numbers.
async fn histories(audit: &PgPool) -> HashMap<String, History> {
    let rows: Vec<(String, String, Option<String>)> = sqlx::query_as(
        "SELECT instance_id::text, event_type, node_id FROM audit_event \
          WHERE instance_id IS NOT NULL ORDER BY instance_id, seq",
    )
    .fetch_all(audit)
    .await
    .expect("histories");
    let mut histories: HashMap<String, History> = HashMap::new();
    for (instance, event_type, node) in rows {
        histories
            .entry(instance)
            .or_default()
            .push((event_type, node));
    }
    histories
}

/// The instances of the engine's database that have not ended.
async fn running_instances(engine: &PgPool) -> i64 {
    sqlx::query_scalar("SELECT count(*) FROM instance_state WHERE terminal_at IS NULL")
        .fetch_one(engine)
        .await
        .expect("running instances")
}

/// Print what the engine's database and the store hold of each instance that did not end, then
/// watch for six more minutes when they do: a late instance is another fault than a lost one.
async fn describe_running(site: &Site) {
    let running: Vec<String> = sqlx::query_scalar(
        "SELECT instance_id::text FROM instance_state WHERE terminal_at IS NULL",
    )
    .fetch_all(&site.engine)
    .await
    .expect("running");
    let tables: Vec<String> = sqlx::query_scalar(
        "SELECT table_name::text FROM information_schema.columns \
          WHERE table_schema = 'public' AND column_name = 'instance_id' ORDER BY table_name",
    )
    .fetch_all(&site.engine)
    .await
    .expect("tables");
    let stored = histories(&site.audit).await;
    for id in running.iter().take(5) {
        for table in &tables {
            let rows: Vec<String> = sqlx::query_scalar(&format!(
                "SELECT (to_jsonb(t) - 'serialised' - 'records')::text FROM {table} t \
                  WHERE instance_id::text = $1"
            ))
            .bind(id)
            .fetch_all(&site.engine)
            .await
            .expect("rows");
            for row in rows {
                println!("not ended: {id}: {table}: {row}");
            }
        }
        println!("not ended: {id}: store: {:?}", stored.get(id));
    }
    let watched = Instant::now();
    while watched.elapsed() < Duration::from_secs(360) {
        if running_instances(&site.engine).await == 0 {
            break;
        }
        tokio::time::sleep(Duration::from_secs(1)).await;
    }
    println!(
        "not ended: {} still running {:?} after the deadline",
        running_instances(&site.engine).await,
        watched.elapsed()
    );
}

/// The process id of the server's checkpointer, when the server answers.
async fn checkpointer(server: &PgPool) -> Option<i32> {
    sqlx::query_scalar("SELECT pid FROM pg_stat_activity WHERE backend_type = 'checkpointer'")
        .fetch_optional(server)
        .await
        .ok()
        .flatten()
}

/// Kill a process of the server with `SIGKILL`: the server ends every session, recovers and
/// keeps its port. Returns once it takes connections again.
async fn kill_database(url: &str) {
    let server = PgPoolOptions::new()
        .max_connections(1)
        .acquire_timeout(Duration::from_secs(2))
        .connect_lazy(url)
        .expect("server url");
    let before = checkpointer(&server).await.expect("a checkpointer");
    // The statement's own session ends with the others, so an error is the expected answer.
    let answer = sqlx::raw_sql(&format!("COPY (SELECT 1) TO PROGRAM 'kill -9 {before}'"))
        .execute(&server)
        .await;
    println!("killed PostgreSQL's process {before}: {:?}", answer.err());
    let deadline = Instant::now() + Duration::from_secs(60);
    loop {
        if checkpointer(&server).await.is_some_and(|pid| pid != before) {
            break;
        }
        assert!(Instant::now() < deadline, "the server did not come back");
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    server.close().await;
}

/// Eight senders keep instances coming for a minute while the engine is killed five times and
/// PostgreSQL twice: every committed step has its records once, no other step has any.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "docker"]
async fn no_record_is_lost_or_repeated_over_kills() {
    let (_server, server_port) = own_server();
    let site = Site::on(server_port, two_waits("PT1S")).await;
    let mut engine = site.child_swept(None, true).await;

    // One instance that nothing disturbs: what the records of an instance are.
    start_one(engine.port).await;
    arrives(&site.audit, "INSTANCE_COMPLETED", 1).await;
    drained(&site.engine).await;
    let undisturbed = histories(&site.audit).await;
    assert_eq!(undisturbed.len(), 1, "{undisturbed:?}");
    let reference = undisturbed.into_values().next().expect("one instance");
    println!("reference: {reference:?}");

    let port = Arc::new(AtomicU16::new(engine.port));
    let stop = Arc::new(AtomicBool::new(false));
    let senders: Vec<_> = (0..8)
        .map(|_| {
            let (port, stop) = (port.clone(), stop.clone());
            tokio::spawn(async move {
                let (mut taken, mut unanswered, mut refused) = (0u32, 0u32, 0u32);
                while !stop.load(Ordering::SeqCst) {
                    // A message without an answer is not sent again.
                    let (status, _) =
                        call(port.load(Ordering::SeqCst), "/channels/go", Some("{}")).await;
                    match status {
                        0 => unanswered += 1,
                        200..=299 => taken += 1,
                        _ => refused += 1,
                    }
                    tokio::time::sleep(Duration::from_millis(100)).await;
                }
                (taken, unanswered, refused)
            })
        })
        .collect();

    let started = tokio::time::Instant::now();
    for (second, of_database) in [
        (8, false),
        (18, false),
        (23, true),
        (28, false),
        (38, false),
        (43, true),
        (48, false),
    ] {
        tokio::time::sleep_until(started + Duration::from_secs(second)).await;
        println!(
            "at {second} s, after {:?}: kill of {}",
            started.elapsed(),
            if of_database {
                "PostgreSQL"
            } else {
                "the engine"
            }
        );
        if of_database {
            kill_database(&site.engine_url).await;
        } else {
            engine.kill();
            // What the killed engine left is shipped by the next one at once: no row waits for a
            // claim or a lease to end.
            let left = PgAuditHandOverStore::new(site.engine.clone());
            let newest = left.newest("sql").await.expect("newest");
            engine = site.child_swept(None, true).await;
            port.store(engine.port, Ordering::SeqCst);
            let started = Instant::now();
            while let Some(id) = newest {
                if !left.waits_through("sql", id, &[]).await.expect("waits") {
                    println!(
                        "its rows were shipped {:?} after the start",
                        started.elapsed()
                    );
                    break;
                }
                assert!(
                    started.elapsed() < Duration::from_secs(4),
                    "rows of the killed engine wait"
                );
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        }
    }
    tokio::time::sleep_until(started + Duration::from_secs(60)).await;
    stop.store(true, Ordering::SeqCst);
    let (mut taken, mut unanswered, mut refused) = (0, 0, 0);
    for sender in senders {
        let counts = sender.await.expect("sender");
        taken += counts.0;
        unanswered += counts.1;
        refused += counts.2;
    }
    println!("messages: {taken} taken, {unanswered} without an answer, {refused} refused");

    // Instances that did not end in time are described and waited for, so that the records are
    // judged either way; they fail the test at its end.
    let deadline = Instant::now() + Duration::from_secs(120);
    let mut late = 0;
    while running_instances(&site.engine).await > 0 {
        if Instant::now() >= deadline {
            late = running_instances(&site.engine).await;
            describe_running(&site).await;
            break;
        }
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
    let mut position = (0, Value::Null);
    for _ in 0..6 {
        position = call(engine.port, "/admin/audit/position?settle=PT30S", None).await;
        if position.1["settled"] == true {
            break;
        }
    }
    assert_eq!(position.1["settled"], true, "{position:?}");

    let (handed, spooled): (i64, i64) = sqlx::query_as(
        "SELECT count(*) FILTER (WHERE spool_ref = attempt_id || ':' || seq), \
                count(*) FILTER (WHERE spool_ref IS DISTINCT FROM attempt_id || ':' || seq) \
           FROM audit_event WHERE attempt_id IS NOT NULL",
    )
    .fetch_one(&site.audit)
    .await
    .expect("ways");
    let instances: Vec<String> = sqlx::query_scalar("SELECT instance_id::text FROM instance_state")
        .fetch_all(&site.engine)
        .await
        .expect("instances");
    let stored = histories(&site.audit).await;
    let wrong: Vec<(&String, Option<&History>)> = instances
        .iter()
        .filter(|id| stored.get(*id) != Some(&reference))
        .map(|id| (id, stored.get(id)))
        .collect();
    let committed: std::collections::HashSet<&String> = instances.iter().collect();
    let unknown: Vec<(&String, &History)> = stored
        .iter()
        .filter(|(id, _)| !committed.contains(id))
        .collect();
    let left = waiting_rows(&site.engine).await;
    println!(
        "instances: {} in the engine's database, {} in the store, {} with other records than the \
         reference, {} in the store only; records with an attempt: {handed} handed over, \
         {spooled} spooled; rows waiting: {left}",
        instances.len(),
        stored.len(),
        wrong.len(),
        unknown.len(),
    );
    for (id, records) in wrong.iter().take(5) {
        println!("other records: {id}: {records:?}");
    }
    for (id, records) in unknown.iter().take(5) {
        println!("in the store only: {id}: {records:?}");
    }

    each_once(&site.audit).await;
    assert_eq!(wrong.len(), 0, "every instance has exactly the reference");
    assert_eq!(unknown.len(), 0, "no instance is in the store only");
    assert_eq!(left, 0, "the table is empty");
    assert!(instances.len() >= 200, "{} instances ran", instances.len());
    assert!(handed > spooled, "{handed} handed over, {spooled} spooled");
    assert_eq!(late, 0, "instances did not end within 120 s of the load");
}
