//! Named audit points of an engine started through `serve()`: every audit store holds the same
//! points, a point adds no commit, a step that rolls back ships none, and an engine killed at any
//! moment of a step loses none and stores none twice.
//!
//! The kills are real: the engine runs in a child process (this test binary again, running
//! [`engine_child`]) and is ended with `SIGKILL` while the database holds its step or its shipper
//! at the moment under test.

use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use opentelemetry_proto::tonic::collector::logs::v1::logs_service_server::{
    LogsService, LogsServiceServer,
};
use opentelemetry_proto::tonic::collector::logs::v1::{
    ExportLogsServiceRequest, ExportLogsServiceResponse,
};
use opentelemetry_proto::tonic::common::v1::any_value::Value as AnyValue;
use serde_json::{json, Value};
use sqlx::postgres::{PgConnection, PgPoolOptions};
use sqlx::{Connection, PgPool};

use crate::audit_admin_support::{
    database, database_on, own_server, package, temp_dir, Engine, Fixture, Options, Stores, KEY,
};

/// The names of the five points, in the order of the flow.
const POINTS: [&str; 5] = [
    "job.received",
    "job.sized",
    "job.checked",
    "job.priced",
    "job.queued",
];

/// A start event and four data tasks, then a wait on a far timer. With `pointed`, each of the
/// five nodes is a named audit point.
fn job(pointed: bool) -> Vec<u8> {
    let point = |name: &str, fields: &str| {
        if !pointed {
            return String::new();
        }
        format!(
            r#"<q:audit point="{name}" key="order.ref + &quot;|{name}&quot;">
              <q:field name="ref" expression="order.ref"/>{fields}</q:audit>"#
        )
    };
    let field = |name: &str, expression: &str| {
        format!(r#"<q:field name="{name}" expression="{expression}"/>"#)
    };
    let task = |id: &str, from: &str, to: &str, point: String, i: u32| {
        format!(
            r#"<bpmn:serviceTask id="{id}">
              <bpmn:extensionElements>{point}</bpmn:extensionElements>
              <bpmn:incoming>f{i}</bpmn:incoming><bpmn:outgoing>f{next}</bpmn:outgoing>
              <bpmn:dataInputAssociation>
                <bpmn:assignment><bpmn:from>{from}</bpmn:from><bpmn:to>{to}</bpmn:to></bpmn:assignment>
              </bpmn:dataInputAssociation>
            </bpmn:serviceTask>"#,
            next = i + 1
        )
    };
    let flow = |i: u32, from: &str, to: &str| {
        format!(r#"<bpmn:sequenceFlow id="f{i}" sourceRef="{from}" targetRef="{to}"/>"#)
    };
    let body = [
        task(
            "Size",
            "order.pages * 2",
            "sheets",
            point("job.sized", &field("sheets", "sheets")),
            1,
        ),
        flow(2, "Size", "Check"),
        task(
            "Check",
            "sheets > 4",
            "large",
            point("job.checked", &field("large", "large")),
            2,
        ),
        flow(3, "Check", "Price"),
        task(
            "Price",
            "sheets * 0.25",
            "price",
            point("job.priced", &field("price", "price")),
            3,
        ),
        flow(4, "Price", "Queue"),
        task(
            "Queue",
            "if large then &quot;slow&quot; else &quot;fast&quot;",
            "lane",
            point("job.queued", &field("lane", "lane")),
            4,
        ),
        flow(5, "Queue", "Wait"),
        r#"<bpmn:intermediateCatchEvent id="Wait">
          <bpmn:timerEventDefinition><bpmn:timeDuration>PT600S</bpmn:timeDuration></bpmn:timerEventDefinition>
          <bpmn:incoming>f5</bpmn:incoming><bpmn:outgoing>f6</bpmn:outgoing>
        </bpmn:intermediateCatchEvent>"#
            .to_string(),
        flow(6, "Wait", "End"),
        r#"<bpmn:endEvent id="End"><bpmn:incoming>f6</bpmn:incoming></bpmn:endEvent>"#.to_string(),
    ]
    .concat();
    let start = format!(
        r#"<q:source channel="go" name="order"/><q:alias name="ref" expression="order.ref"/>{}"#,
        point("job.received", &field("pages", "order.pages"))
    );
    package(&Fixture {
        extension: "<q:audit/>",
        start: &start,
        first: "Size",
        body: &body,
        channels: &[],
        files: &[],
        pool: None,
    })
}

fn message(reference: &str) -> String {
    json!({ "ref": reference, "pages": 3 }).to_string()
}

/// One stored point, as far as every store must say the same.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
struct Point {
    name: String,
    key: String,
    node: String,
    fields: String,
    correlation: String,
}

/// A stored record: its point, its reference and its instance.
#[derive(Debug, Clone)]
struct StoredPoint {
    point: Point,
    spool_ref: String,
    instance: String,
}

/// The JSON text of `value`, objects in the order of their names.
fn canonical(value: &Value) -> String {
    match value {
        Value::Object(map) => {
            let sorted: BTreeMap<&String, String> =
                map.iter().map(|(k, v)| (k, canonical(v))).collect();
            format!("{sorted:?}")
        }
        other => other.to_string(),
    }
}

/// The point of one audit line; `None` for a line that holds none.
fn of_line(line: &str) -> Option<StoredPoint> {
    let line: Value = serde_json::from_str(line).expect("an audit line");
    let text = |name: &str| line[name].as_str().unwrap_or_default().to_owned();
    line["point"].as_str()?;
    Some(StoredPoint {
        point: Point {
            name: text("point"),
            key: text("key"),
            node: text("nodeId"),
            fields: canonical(&line["fields"]),
            correlation: canonical(&line["correlation"]),
        },
        spool_ref: text("spoolRef"),
        instance: text("instanceId"),
    })
}

fn file_points(dir: &Path) -> Vec<StoredPoint> {
    std::fs::read_dir(dir)
        .expect("the audit directory")
        .filter_map(|entry| std::fs::read_to_string(entry.ok()?.path()).ok())
        .flat_map(|text| text.lines().filter_map(of_line).collect::<Vec<_>>())
        .collect()
}

type PointColumns = (
    String,
    Option<String>,
    Option<String>,
    Option<String>,
    Option<String>,
    String,
    String,
);

/// The points of the SQL store, read through the view.
async fn sql_points(audit: &PgPool) -> Vec<StoredPoint> {
    let rows: Vec<PointColumns> = sqlx::query_as(
        "SELECT name, key, node_id, fields::text, correlation::text, spool_ref, instance_id::text \
           FROM audit_point ORDER BY id",
    )
    .fetch_all(audit)
    .await
    .expect("points");
    let parsed = |text: Option<String>| {
        canonical(
            &text
                .and_then(|t| serde_json::from_str(&t).ok())
                .unwrap_or(Value::Null),
        )
    };
    rows.into_iter()
        .map(
            |(name, key, node, fields, correlation, spool_ref, instance)| StoredPoint {
                point: Point {
                    name,
                    key: key.unwrap_or_default(),
                    node: node.unwrap_or_default(),
                    fields: parsed(fields),
                    correlation: parsed(correlation),
                },
                spool_ref,
                instance,
            },
        )
        .collect()
}

/// `points` are those of exactly the instances `committed`, the five of each once.
fn assert_each_once(points: &[StoredPoint], committed: &BTreeSet<String>) {
    let refs: BTreeSet<&str> = points.iter().map(|p| p.spool_ref.as_str()).collect();
    assert_eq!(refs.len(), points.len(), "a record is stored twice");
    let mut of_instance: BTreeMap<&str, Vec<&str>> = BTreeMap::new();
    for stored in points {
        of_instance
            .entry(&stored.instance)
            .or_default()
            .push(&stored.point.name);
    }
    let stored: BTreeSet<String> = of_instance.keys().map(|i| (*i).to_owned()).collect();
    assert_eq!(
        &stored, committed,
        "the instances with points are the committed ones"
    );
    let mut expected = POINTS.to_vec();
    expected.sort_unstable();
    for (instance, mut names) in of_instance {
        names.sort_unstable();
        assert_eq!(names, expected, "instance {instance}");
    }
}

/// The instances the engine database holds.
async fn committed(engine: &PgPool) -> BTreeSet<String> {
    sqlx::query_scalar("SELECT instance_id::text FROM instance_state")
        .fetch_all(engine)
        .await
        .expect("instances")
        .into_iter()
        .collect()
}

/// One request with the key; status 0 when the engine did not answer.
async fn call(port: u16, method: &str, path: &str, body: &str) -> (u16, Value) {
    let method = reqwest::Method::from_bytes(method.as_bytes()).expect("method");
    let sent = reqwest::Client::new()
        .request(method, format!("http://127.0.0.1:{port}{path}"))
        .header("X-Api-Key", KEY)
        .header("Content-Type", "application/json")
        .body(body.to_string())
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

/// Wait until every store has all that the spool held.
async fn settle(port: u16) {
    for _ in 0..6 {
        let (status, answer) = call(port, "GET", "/admin/audit/position?settle=PT20S", "").await;
        assert_eq!(status, 200, "{answer}");
        if answer["settled"] == true {
            return;
        }
    }
    panic!("the audit stores did not settle");
}

// -------------------------------------------------------------------------------------------
// The engine in a process of its own
// -------------------------------------------------------------------------------------------

/// What tells [`engine_child`] to run, as JSON.
const CHILD: &str = "SUTRA_TEST_AUDIT_POINTS_ENGINE";

/// Not a test: the engine of the kill tests, in its own process. Without the variable it does
/// nothing.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "docker"]
async fn engine_child() {
    let Ok(spec) = std::env::var(CHILD) else {
        return;
    };
    let spec: Value = serde_json::from_str(&spec).expect("the child's settings");
    let text = |name: &str| spec[name].as_str().expect("a setting").to_owned();
    let archive = std::fs::read(text("archive")).expect("archive");
    let pool = PgPoolOptions::new()
        .connect_lazy(&text("engineUrl"))
        .expect("engine url");
    let engine = Engine::boot_over(
        &archive,
        Options {
            stores: Stores::Sql,
            audit_url: Some(text("auditUrl")),
            spool_dir: Some(PathBuf::from(text("spoolDir"))),
            ..Options::default()
        },
        pool,
        text("engineUrl"),
    )
    .await;
    let port_file = PathBuf::from(text("portFile"));
    let staged = port_file.with_extension("tmp");
    std::fs::write(&staged, engine.running.local_addr.port().to_string()).expect("port file");
    std::fs::rename(&staged, &port_file).expect("port file");
    std::future::pending::<()>().await;
}

/// A child engine, ended with `SIGKILL` when killed or dropped.
struct Process {
    child: Mutex<Child>,
    port: u16,
}

impl Process {
    fn kill(&self) {
        let mut child = self.child.lock().expect("child");
        let _ = child.kill();
        let _ = child.wait();
    }
}

struct Killed(Process);

impl Drop for Killed {
    fn drop(&mut self) {
        self.0.kill();
    }
}

/// The databases, the spool and the package an engine is started, killed and started again over.
struct Site {
    engine: PgPool,
    audit: PgPool,
    engine_url: String,
    audit_url: String,
    spool: PathBuf,
    archive: PathBuf,
}

impl Site {
    async fn new() -> Site {
        let (engine, engine_url) = database(&["shipped/core", "shipped/deploy", "native"]).await;
        let (audit, audit_url) = database(&["shipped/audit"]).await;
        let dir = temp_dir("points-site");
        let archive = dir.join("job.sutra");
        std::fs::write(&archive, job(true)).expect("archive");
        Site {
            engine,
            audit,
            engine_url,
            audit_url,
            spool: dir.join("spool"),
            archive,
        }
    }

    /// Start an engine over these databases, in a process of its own.
    async fn start(&self) -> Killed {
        let port_file = temp_dir("points-port").join("port");
        let spec = json!({
            "archive": self.archive,
            "engineUrl": self.engine_url,
            "auditUrl": self.audit_url,
            "spoolDir": self.spool,
            "portFile": port_file,
        });
        let mut child = Command::new(std::env::current_exe().expect("this test binary"))
            .args([
                "audit_points_it::engine_child",
                "--exact",
                "--ignored",
                "--nocapture",
            ])
            .env(CHILD, spec.to_string())
            .stdin(Stdio::null())
            .spawn()
            .expect("the child starts");
        let deadline = Instant::now() + Duration::from_secs(60);
        let port: u16 = loop {
            if let Ok(text) = std::fs::read_to_string(&port_file) {
                break text.parse().expect("a port");
            }
            assert!(
                child.try_wait().expect("child state").is_none(),
                "the engine ended while starting"
            );
            assert!(Instant::now() < deadline, "the engine did not start");
            tokio::time::sleep(Duration::from_millis(50)).await;
        };
        let process = Killed(Process {
            child: Mutex::new(child),
            port,
        });
        loop {
            let (_, status) = call(port, "GET", "/sutra/deployments", "").await;
            if status["active"][0]["deploymentId"].is_string() {
                return process;
            }
            assert!(Instant::now() < deadline, "the package did not deploy");
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }

    /// Start the engine again, let it ship what it holds, and expect the points of every
    /// committed instance, each once.
    async fn restart_and_check(&self, instances: usize) {
        let engine = self.start().await;
        settle(engine.0.port).await;
        let committed = committed(&self.engine).await;
        assert_eq!(committed.len(), instances);
        assert_each_once(&sql_points(&self.audit).await, &committed);
    }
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

async fn execute(pool: &PgPool, sql: &str) {
    sqlx::raw_sql(sql).execute(pool).await.expect(sql);
}

async fn terminate(pool: &PgPool, pid: i32) {
    sqlx::query("SELECT pg_terminate_backend($1, 10000)")
        .bind(pid)
        .execute(pool)
        .await
        .expect("terminate");
}

/// Send one message without waiting for its answer.
fn send(port: u16, reference: &str) -> tokio::task::JoinHandle<(u16, Value)> {
    let body = message(reference);
    tokio::spawn(async move { call(port, "POST", "/channels/go", &body).await })
}

/// Killed before the step's commit was prepared, while its transaction was still writing:
/// nothing of the pass is stored, and the message sent again records its points once.
async fn killed_while_the_step_writes() {
    let site = Site::new().await;
    let engine = site.start().await;
    let mut held = site.engine.begin().await.expect("transaction");
    sqlx::query("LOCK TABLE instance_state IN ACCESS EXCLUSIVE MODE")
        .execute(&mut *held)
        .await
        .expect("lock");
    let sent = send(engine.0.port, "A-1");
    let pid = backend(
        &site.engine,
        "wait_event_type = 'Lock' AND query LIKE 'INSERT INTO instance_state%'",
    )
    .await;
    engine.0.kill();
    terminate(&site.engine, pid).await;
    held.rollback().await.expect("release");
    let _ = sent.await;
    assert!(committed(&site.engine).await.is_empty());

    let engine = site.start().await;
    let (status, answer) = call(engine.0.port, "POST", "/channels/go", &message("A-1")).await;
    assert!((200..300).contains(&status), "{status} {answer}");
    drop(engine);
    site.restart_and_check(1).await;
}

/// Killed after the spool's sync, before `COMMIT` had finished: the attempt is aborted and not
/// shipped; the new pass's points are.
async fn killed_before_the_commit() {
    let site = Site::new().await;
    let engine = site.start().await;
    // A deferred trigger runs inside `COMMIT`, which the engine sends once the spool has synced.
    execute(
        &site.engine,
        "CREATE FUNCTION hold() RETURNS trigger LANGUAGE plpgsql AS \
           $$ BEGIN PERFORM pg_sleep(60); RETURN NULL; END $$; \
         CREATE CONSTRAINT TRIGGER hold AFTER INSERT ON instance_state \
           DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION hold();",
    )
    .await;
    let sent = send(engine.0.port, "A-1");
    let pid = backend(&site.engine, "wait_event = 'PgSleep'").await;
    engine.0.kill();
    terminate(&site.engine, pid).await;
    let _ = sent.await;
    execute(&site.engine, "DROP TRIGGER hold ON instance_state").await;
    assert!(committed(&site.engine).await.is_empty());

    let engine = site.start().await;
    settle(engine.0.port).await;
    assert!(
        sql_points(&site.audit).await.is_empty(),
        "a step that did not commit is in no store"
    );
    let (status, answer) = call(engine.0.port, "POST", "/channels/go", &message("A-1")).await;
    assert!((200..300).contains(&status), "{status} {answer}");
    drop(engine);
    site.restart_and_check(1).await;
}

/// Killed after `COMMIT`, before anything was shipped: the points are shipped after the restart.
async fn killed_before_shipping() {
    let site = Site::new().await;
    let engine = site.start().await;
    let mut held = site.audit.begin().await.expect("transaction");
    sqlx::query("LOCK TABLE audit_event IN EXCLUSIVE MODE")
        .execute(&mut *held)
        .await
        .expect("lock");
    let (status, answer) = call(engine.0.port, "POST", "/channels/go", &message("A-1")).await;
    assert!((200..300).contains(&status), "{status} {answer}");
    let pid = backend(&site.audit, "wait_event_type = 'Lock'").await;
    assert!(sql_points(&site.audit).await.is_empty());
    engine.0.kill();
    terminate(&site.audit, pid).await;
    held.rollback().await.expect("release");
    site.restart_and_check(1).await;
}

/// Killed after the store had written a batch and before the engine's checkpoint: the batch is
/// shipped again and the store keeps one of each record.
async fn killed_before_the_checkpoint() {
    let site = Site::new().await;
    let engine = site.start().await;
    // A deferred trigger holds the store's `COMMIT`: the engine is killed while it waits for the
    // answer, and the commit then finishes without it.
    execute(
        &site.audit,
        "CREATE FUNCTION hold() RETURNS trigger LANGUAGE plpgsql AS \
           $$ BEGIN PERFORM pg_sleep(5); RETURN NULL; END $$; \
         CREATE CONSTRAINT TRIGGER hold AFTER INSERT ON audit_event \
           DEFERRABLE INITIALLY DEFERRED FOR EACH ROW WHEN (NEW.point IS NOT NULL) \
           EXECUTE FUNCTION hold();",
    )
    .await;
    let (status, answer) = call(engine.0.port, "POST", "/channels/go", &message("A-1")).await;
    assert!((200..300).contains(&status), "{status} {answer}");
    backend(&site.audit, "wait_event = 'PgSleep'").await;
    engine.0.kill();
    for _ in 0..600 {
        if sql_points(&site.audit).await.len() == POINTS.len() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert_eq!(
        sql_points(&site.audit).await.len(),
        POINTS.len(),
        "the batch was written after the kill"
    );
    execute(&site.audit, "DROP TRIGGER hold ON audit_event").await;
    site.restart_and_check(1).await;
}

/// Killed with many messages in flight: every committed instance has its five points, each once,
/// and no other instance has any.
async fn killed_under_load() {
    const MESSAGES: u32 = 400;
    const SENDERS: u32 = 8;
    let site = Site::new().await;
    let engine = site.start().await;
    let answered = Arc::new(Mutex::new(BTreeSet::new()));
    let senders: Vec<_> = (0..SENDERS)
        .map(|sender| {
            let port = engine.0.port;
            let answered = Arc::clone(&answered);
            tokio::spawn(async move {
                for n in (sender..MESSAGES).step_by(SENDERS as usize) {
                    let reference = format!("L-{n}");
                    let (status, _) =
                        call(port, "POST", "/channels/go", &message(&reference)).await;
                    if status == 0 {
                        break;
                    }
                    if (200..300).contains(&status) {
                        answered.lock().expect("answered").insert(reference);
                    }
                }
            })
        })
        .collect();
    while answered.lock().expect("answered").len() < (MESSAGES / 3) as usize {
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    engine.0.kill();
    for sender in senders {
        sender.await.expect("sender");
    }

    let engine = site.start().await;
    settle(engine.0.port).await;
    let committed = committed(&site.engine).await;
    let points = sql_points(&site.audit).await;
    assert_each_once(&points, &committed);
    let keys: BTreeSet<&str> = points.iter().map(|p| p.point.key.as_str()).collect();
    for reference in answered.lock().expect("answered").iter() {
        let key = format!("{reference}|job.queued");
        assert!(
            keys.contains(key.as_str()),
            "{key} was answered and is lost"
        );
    }
    println!(
        "killed under load: {} answered, {} committed, {} points",
        answered.lock().expect("answered").len(),
        committed.len(),
        points.len()
    );
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "docker"]
async fn point_is_shipped_once_over_a_kill() {
    killed_while_the_step_writes().await;
    killed_before_the_commit().await;
    killed_before_shipping().await;
    killed_before_the_checkpoint().await;
    killed_under_load().await;
}

/// A step that fails to commit leaves its attempt aborted in the spool: none of its points is
/// shipped. The same message, taken again, records them once.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "docker"]
async fn point_of_a_rolled_back_step_is_not_shipped() {
    let engine = Engine::boot(&job(true), Options::default()).await;
    // The first insert of an instance fails; a sequence keeps count over the rollback.
    execute(
        &engine.pool,
        "CREATE SEQUENCE tries; \
         CREATE FUNCTION fail_once() RETURNS trigger LANGUAGE plpgsql AS \
           $$ BEGIN IF nextval('tries') = 1 THEN \
                RAISE EXCEPTION 'refused by the test' USING ERRCODE = 'serialization_failure'; \
              END IF; RETURN NEW; END $$; \
         CREATE TRIGGER fail_once BEFORE INSERT ON instance_state \
           FOR EACH ROW EXECUTE FUNCTION fail_once();",
    )
    .await;
    let port = engine.running.local_addr.port();
    call(port, "POST", "/channels/go", &message("A-1")).await;
    if committed(&engine.pool).await.is_empty() {
        let (status, answer) = call(port, "POST", "/channels/go", &message("A-1")).await;
        assert!((200..300).contains(&status), "{status} {answer}");
    }
    let tries: i64 = sqlx::query_scalar("SELECT last_value FROM tries")
        .fetch_one(&engine.pool)
        .await
        .expect("tries");
    assert!(tries >= 2, "the step rolled back once");
    settle(port).await;
    let committed = committed(&engine.pool).await;
    assert_eq!(committed.len(), 1);
    assert_each_once(
        &sql_points(engine.audit.as_ref().expect("a SQL store")).await,
        &committed,
    );
    engine.running.shutdown().await;
}

// -------------------------------------------------------------------------------------------
// Every store holds the same
// -------------------------------------------------------------------------------------------

/// An OTLP logs receiver: the body of every record it accepted.
#[derive(Clone, Default)]
struct Receiver {
    bodies: Arc<Mutex<Vec<String>>>,
}

#[tonic::async_trait]
impl LogsService for Receiver {
    async fn export(
        &self,
        request: tonic::Request<ExportLogsServiceRequest>,
    ) -> Result<tonic::Response<ExportLogsServiceResponse>, tonic::Status> {
        let bodies = request
            .into_inner()
            .resource_logs
            .into_iter()
            .flat_map(|r| r.scope_logs)
            .flat_map(|s| s.log_records)
            .filter_map(|record| match record.body?.value? {
                AnyValue::StringValue(text) => Some(text),
                _ => None,
            });
        self.bodies.lock().expect("bodies").extend(bodies);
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

/// Run three messages through an engine with one audit store, and wait until it has them all.
async fn run_three(archive: &[u8], options: Options) -> Engine {
    let engine = Engine::boot(archive, options).await;
    for reference in ["A-1", "A-2", "A-3"] {
        engine.park(&message(reference)).await;
    }
    settle(engine.running.local_addr.port()).await;
    engine
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "docker"]
async fn the_same_run_gives_the_same_points_in_every_store() {
    let archive = job(true);
    let files = run_three(
        &archive,
        Options {
            stores: Stores::Files,
            ..Options::default()
        },
    )
    .await;
    let sql = run_three(&archive, Options::default()).await;
    let receiver = Receiver::default();
    let exported = run_three(
        &archive,
        Options {
            stores: Stores::Telemetry,
            telemetry_endpoint: Some(listen(receiver.clone()).await),
            ..Options::default()
        },
    )
    .await;

    let sorted = |stored: Vec<StoredPoint>| {
        let mut points: Vec<Point> = stored.into_iter().map(|s| s.point).collect();
        points.sort();
        points
    };
    let from_files = sorted(file_points(files.files.as_ref().expect("a file store")));
    let from_sql = sorted(sql_points(sql.audit.as_ref().expect("a SQL store")).await);
    let from_export = sorted(
        receiver
            .bodies
            .lock()
            .expect("bodies")
            .iter()
            // Only a point's body is the audit line.
            .filter(|body| body.starts_with('{'))
            .filter_map(|body| of_line(body))
            .collect(),
    );
    assert_eq!(from_files.len(), 3 * POINTS.len(), "{from_files:#?}");
    assert_eq!(from_files, from_sql);
    assert_eq!(from_files, from_export);
    let sized = from_files
        .iter()
        .find(|p| p.name == "job.priced" && p.key == "A-1|job.priced")
        .expect("the point of A-1");
    assert_eq!(
        sized.fields,
        canonical(&json!({"ref": "A-1", "price": "1.50"}))
    );
    assert_eq!(sized.correlation, canonical(&json!({"ref": "A-1"})));

    for engine in [files, sql, exported] {
        engine.running.shutdown().await;
    }
}

// -------------------------------------------------------------------------------------------
// No commit of its own
// -------------------------------------------------------------------------------------------

/// The transaction ids the database server has given out: one for each transaction that wrote,
/// so one for each commit that has to be made durable. The engine's polls, which only read, take
/// none, so they do not blur the count as they blur `pg_stat_database.xact_commit`.
async fn writing_commits(pool: &PgPool) -> i64 {
    sqlx::query_scalar("SELECT pg_snapshot_xmax(pg_current_snapshot())::text::bigint")
        .fetch_one(pool)
        .await
        .expect("transaction ids")
}

/// The writing commits of the steps of `INSTANCES` instances of the flow, with its points when
/// `pointed`, on the server at `server`. The transaction ids counted are the whole server's, so no
/// other test may write to it.
///
/// A point costs a step no commit: no transaction of its own, and none that a step waits for. The
/// shippers' own commits run beside the steps, so the shipper of the store is held back while the
/// count runs.
async fn commits_of(server: u16, pointed: bool) -> i64 {
    const INSTANCES: u32 = 1000;
    const SENDERS: u32 = 16;
    let (pool, url) = database_on(server, &["shipped/core", "shipped/deploy", "native"]).await;
    let engine = Engine::boot_over(
        &job(pointed),
        Options {
            stores: Stores::Files,
            ..Options::default()
        },
        pool,
        url.clone(),
    )
    .await;
    let port = engine.running.local_addr.port();

    // The switch is open once the shipper has taken a row from the table.
    let deadline = Instant::now() + Duration::from_secs(30);
    let mut warm_ups = 0usize;
    loop {
        let (status, answer) = call(
            port,
            "POST",
            "/channels/go",
            &message(&format!("W-{warm_ups}")),
        )
        .await;
        assert!((200..300).contains(&status), "{status} {answer}");
        warm_ups += 1;
        let taken: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM audit_hand_over_state WHERE last_reference IS NOT NULL",
        )
        .fetch_one(&engine.pool)
        .await
        .expect("the state of the hand-over");
        if taken > 0 {
            break;
        }
        assert!(Instant::now() < deadline, "nothing was handed over");
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    settle(port).await;
    // To the shipper this is another replica that ships the store: it reads nothing, and its
    // tries take no transaction id.
    let mut held = PgConnection::connect(&url).await.expect("a connection");
    sqlx::query("SELECT pg_advisory_lock(hashtextextended('audit_hand_over:jsonl', 0))")
        .execute(&mut held)
        .await
        .expect("the store's lock");

    let before = writing_commits(&engine.pool).await;
    let senders: Vec<_> = (0..SENDERS)
        .map(|sender| {
            tokio::spawn(async move {
                for n in (sender..INSTANCES).step_by(SENDERS as usize) {
                    let (status, answer) =
                        call(port, "POST", "/channels/go", &message(&format!("N-{n}"))).await;
                    assert!((200..300).contains(&status), "{status} {answer}");
                }
            })
        })
        .collect();
    for sender in senders {
        sender.await.expect("sender");
    }
    // Every sender has its answer, and an answer follows its commit.
    let made = writing_commits(&engine.pool).await - before;
    let rows: i64 = sqlx::query_scalar("SELECT count(*) FROM audit_hand_over")
        .fetch_one(&engine.pool)
        .await
        .expect("rows");
    assert_eq!(rows, i64::from(INSTANCES), "one row for each pass");
    held.close().await.expect("the lock is released");
    settle(port).await;

    let instances = committed(&engine.pool).await;
    assert_eq!(instances.len(), INSTANCES as usize + warm_ups);
    if pointed {
        let files = engine.files.as_ref().expect("the audit files");
        assert_each_once(&file_points(files), &instances);
    }
    engine.running.shutdown().await;
    made
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "docker"]
async fn a_point_adds_no_commit() {
    let (_server, server_port) = own_server();
    let without = commits_of(server_port, false).await;
    let with = commits_of(server_port, true).await;
    let difference = (with - without).abs() as f64 / without as f64;
    println!("commits of 1,000 instances: {without} without points, {with} with five each");
    assert!(
        difference < 0.01,
        "{without} commits without points, {with} with them"
    );
    assert!(without <= 1_020 && with <= 1_020, "{without} {with}");
}
