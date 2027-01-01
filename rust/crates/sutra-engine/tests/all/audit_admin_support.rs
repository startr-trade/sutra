//! An engine started through `serve()` over its own databases, for the tests of the administrative
//! acts and their audit events: fixture packages, the HTTP client, and what the audit database
//! holds afterwards.

use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::OnceLock;
use std::time::Duration;

use serde_json::Value;
use sqlx::postgres::{PgConnectOptions, PgPoolOptions};
use sqlx::{ConnectOptions, PgPool};
use sutra_engine::config::{AdminAuthConfig, ObjectStoreConfig};
use sutra_engine::{serve, DeploymentSourceKind, EngineConfig, RunningEngine};
use sutra_persistence::migrate::{apply_migrations, collect_migrations};
use testcontainers::{runners::SyncRunner, Container, ImageExt};
use testcontainers_modules::postgres::Postgres;
use uuid::Uuid;

/// The key of the channels and of the admin gate.
pub(crate) const KEY: &str = "audit-admin-test-key";

static SEQ: AtomicU32 = AtomicU32::new(0);
static CONTAINER: OnceLock<(Container<Postgres>, u16)> = OnceLock::new();

/// A new PostgreSQL container and its port. Not for a runtime's thread.
fn start_server() -> (Container<Postgres>, u16) {
    // Without syncs the suites are quick; a measurement asks for a database that keeps its
    // promise.
    let synced = std::env::var("STEP_RATE_FSYNC").as_deref() == Ok("on");
    let server = if synced {
        Postgres::default().with_fsync_enabled()
    } else {
        Postgres::default()
    };
    let container = server
        .with_tag("16-alpine")
        .start()
        .expect("start postgres:16-alpine (docker required)");
    sutra_testkit::reap_on_exit(container.id());
    let port = container.get_host_port_ipv4(5432).expect("mapped 5432");
    (container, port)
}

fn port() -> u16 {
    let (_, port) = CONTAINER.get_or_init(|| {
        std::thread::spawn(start_server)
            .join()
            .expect("container bootstrap thread")
    });
    *port
}

/// A server of one test's own, removed when dropped.
pub(crate) struct OwnServer(Option<Container<Postgres>>);

impl Drop for OwnServer {
    fn drop(&mut self) {
        let container = self.0.take();
        // The removal blocks, which a runtime's thread may not.
        let _ = std::thread::spawn(move || drop(container)).join();
    }
}

/// One more server beside the shared one, and its port: for a test that counts what a whole
/// server does.
pub(crate) fn own_server() -> (OwnServer, u16) {
    let (container, port) = std::thread::spawn(start_server)
        .join()
        .expect("container bootstrap thread");
    (OwnServer(Some(container)), port)
}

pub(crate) fn temp_dir(name: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!("sutra-admin-{name}-{}", Uuid::new_v4()));
    std::fs::create_dir_all(&dir).expect("temp dir");
    dir
}

/// A new database with the migration families `families`: its pool and URL.
pub(crate) async fn database(families: &[&str]) -> (PgPool, String) {
    database_on(port(), families).await
}

/// [`database`] on the server at `port`.
pub(crate) async fn database_on(port: u16, families: &[&str]) -> (PgPool, String) {
    let base = format!("postgres://postgres:postgres@127.0.0.1:{port}");
    let admin = PgPoolOptions::new()
        .max_connections(1)
        .connect(&format!("{base}/postgres"))
        .await
        .expect("admin pool");
    let name = format!("audit_admin_{}", SEQ.fetch_add(1, Ordering::SeqCst));
    sqlx::query(&format!("CREATE DATABASE {name}"))
        .execute(&admin)
        .await
        .expect("create database");
    // With no family the database stays empty, for a package that brings its own migrations.
    if !families.is_empty() {
        let migrations =
            PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../sutra-persistence/migrations");
        let roots: Vec<PathBuf> = families.iter().map(|f| migrations.join(f)).collect();
        let roots: Vec<&Path> = roots.iter().map(PathBuf::as_path).collect();
        let scripts = collect_migrations(&roots).expect("collect migrations");
        let mut conn = PgConnectOptions::new()
            .host("127.0.0.1")
            .port(port)
            .username("postgres")
            .password("postgres")
            .database(&name)
            .connect()
            .await
            .expect("migration connection");
        apply_migrations(&mut conn, &scripts)
            .await
            .expect("apply migrations");
    }
    let url = format!("{base}/{name}");
    let pool = PgPoolOptions::new()
        .max_connections(4)
        .connect(&url)
        .await
        .expect("pool");
    (pool, url)
}

fn write(root: &Path, rel: &str, content: &str) {
    let path = root.join(rel);
    std::fs::create_dir_all(path.parent().expect("parent")).expect("dirs");
    std::fs::write(path, content).expect("write");
}

/// What a fixture package of one process `kept` holds. The process is reached by
/// `POST /channels/go`, and its start event's flow `f1` leads to the node `first`.
pub(crate) struct Fixture<'a> {
    /// The process's own `extensionElements` content.
    pub(crate) extension: &'a str,
    /// The start event's `extensionElements` content.
    pub(crate) start: &'a str,
    pub(crate) first: &'a str,
    /// Everything after `f1`.
    pub(crate) body: &'a str,
    /// Inbound channels beside `go`.
    pub(crate) channels: &'a [&'a str],
    /// Other files of the package: path and content.
    pub(crate) files: &'a [(&'a str, &'a str)],
    /// The capacity pool the channel `go` draws from.
    pub(crate) pool: Option<&'a str>,
}

pub(crate) fn package(fixture: &Fixture<'_>) -> Vec<u8> {
    package_for("t1", "", fixture)
}

/// [`package`] for the tenant `tenant`, its channels bound under `prefix` (`""` or `"name/"`).
pub(crate) fn package_for(tenant: &str, prefix: &str, fixture: &Fixture<'_>) -> Vec<u8> {
    let Fixture {
        extension,
        start,
        first,
        body,
        channels: more,
        files,
        pool,
    } = fixture;
    let root = temp_dir("pkg-src");
    let bpmn = format!(
        r#"<?xml version="1.0" encoding="UTF-8"?>
<bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL"
                  xmlns:q="urn:sutra:q:1.0"
                  id="Definitions_admin"
                  targetNamespace="urn:sutra:module:kept:1.0.0">
  <bpmn:process id="kept" isExecutable="true">
    <bpmn:extensionElements>{extension}</bpmn:extensionElements>
    <bpmn:startEvent id="Start">
      <bpmn:extensionElements>{start}</bpmn:extensionElements>
      <bpmn:outgoing>f1</bpmn:outgoing>
    </bpmn:startEvent>
    <bpmn:sequenceFlow id="f1" sourceRef="Start" targetRef="{first}"/>
    {body}
  </bpmn:process>
</bpmn:definitions>
"#
    );
    let channels: String = std::iter::once(&"go")
        .chain(more.iter())
        .map(|name| {
            let pool = match pool {
                Some(pool) if *name == "go" => format!("    pool: {pool}\n"),
                _ => String::new(),
            };
            format!(
                "  - name: {name}\n    transport: http\n    bind: \"POST /{prefix}channels/{name}\"\n    \
                 codec: json\n    auth:\n      scheme: apikey\n      apikey:\n        \
                 value: {KEY}\n        header: X-Api-Key\n{pool}"
            )
        })
        .collect();
    let channels = format!("channels:\n{channels}");
    for (path, content) in files.iter() {
        write(&root, path, content);
    }
    write(&root, "bpmn/kept.bpmn", &bpmn);
    write(&root, "channels.yaml", &channels);
    write(
        &root,
        "package.yaml",
        &format!(
            "labels:\n  \"tenant\": \"{tenant}\"\n  \"module\": \"kept\"\n  \"version\": \"1.0.0\"\n\
             engine:\n  minContract: 1\n"
        ),
    );
    let out = temp_dir("pkg");
    let outcome = sutra_loader::assemble_dir(&root, &out, &sutra_loader::PackageOptions::default())
        .expect("fixture package seals");
    std::fs::read(&outcome.archives[0].file_path).expect("archive bytes")
}

/// A start event that only receives.
const PLAIN_START: &str = r#"<q:source channel="go"/>"#;

/// A process audited at its defaults, with no channel or file of its own.
fn audited(body: &str) -> Vec<u8> {
    package(&Fixture {
        extension: "<q:audit/>",
        start: PLAIN_START,
        first: "Wait",
        body,
        channels: &[],
        files: &[],
        pool: None,
    })
}

/// Parks on a timer far in the future. `version` only tells two packages apart.
pub(crate) fn waiting(version: &str) -> Vec<u8> {
    let body = r#"<bpmn:intermediateCatchEvent id="Wait" name="VERSION">
      <bpmn:timerEventDefinition><bpmn:timeDuration>PT600S</bpmn:timeDuration></bpmn:timerEventDefinition>
      <bpmn:incoming>f1</bpmn:incoming>
      <bpmn:outgoing>f2</bpmn:outgoing>
    </bpmn:intermediateCatchEvent>
    <bpmn:sequenceFlow id="f2" sourceRef="Wait" targetRef="End"/>
    <bpmn:endEvent id="End"><bpmn:incoming>f2</bpmn:incoming></bpmn:endEvent>"#
        .replace("VERSION", version);
    audited(&body)
}

/// Parks on a timer, then fails at a gateway with no flow to take; `fixed` gives it one. The node
/// ids are the same, so a migration between the two maps every node to itself.
pub(crate) fn repairable(fixed: bool) -> Vec<u8> {
    let gateway = if fixed {
        r#"<bpmn:exclusiveGateway id="Decide" default="f3">
      <bpmn:incoming>f2</bpmn:incoming><bpmn:outgoing>f3</bpmn:outgoing>
    </bpmn:exclusiveGateway>
    <bpmn:sequenceFlow id="f3" sourceRef="Decide" targetRef="End"/>"#
    } else {
        r#"<bpmn:exclusiveGateway id="Decide">
      <bpmn:incoming>f2</bpmn:incoming><bpmn:outgoing>f3</bpmn:outgoing>
    </bpmn:exclusiveGateway>
    <bpmn:sequenceFlow id="f3" sourceRef="Decide" targetRef="End">
      <bpmn:conditionExpression>1 = 2</bpmn:conditionExpression>
    </bpmn:sequenceFlow>"#
    };
    let body = format!(
        r#"<bpmn:intermediateCatchEvent id="Wait">
      <bpmn:timerEventDefinition><bpmn:timeDuration>PT2S</bpmn:timeDuration></bpmn:timerEventDefinition>
      <bpmn:incoming>f1</bpmn:incoming>
      <bpmn:outgoing>f2</bpmn:outgoing>
    </bpmn:intermediateCatchEvent>
    <bpmn:sequenceFlow id="f2" sourceRef="Wait" targetRef="Decide"/>
    {gateway}
    <bpmn:endEvent id="End"><bpmn:incoming>f3</bpmn:incoming></bpmn:endEvent>"#
    );
    audited(&body)
}

/// Write an archive into the watched directory atomically.
pub(crate) fn place(dir: &Path, bytes: &[u8]) {
    let tmp = dir.join("kept.sutra.tmp");
    std::fs::write(&tmp, bytes).expect("write archive");
    std::fs::rename(&tmp, dir.join("kept.sutra")).expect("rename into place");
}

/// The admin gate on the static key.
pub(crate) fn key_gate() -> AdminAuthConfig {
    AdminAuthConfig {
        auth_scheme: Some("apikey".to_string()),
        auth_key_ref: Some(KEY.to_string()),
        ..AdminAuthConfig::default()
    }
}

/// An audit configuration with its spool in a new directory.
pub(crate) fn audit_config() -> sutra_engine::config::AuditConfig {
    let mut audit = sutra_engine::config::AuditConfig::default();
    audit.spool.spool.dir = temp_dir("spool");
    audit.spool.spool.sync_linger = Duration::ZERO;
    audit
}

/// An engine over a new engine database, deploying from a watched directory.
pub(crate) struct Engine {
    pub(crate) running: RunningEngine,
    pub(crate) pool: PgPool,
    /// The SQL audit store's database, when the engine has one.
    pub(crate) audit: Option<PgPool>,
    /// The audit file store's directory, when the engine has one.
    pub(crate) files: Option<PathBuf>,
    pub(crate) deployments: PathBuf,
}

/// The audit stores an engine is started with.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum Stores {
    Sql,
    Files,
    /// The telemetry store, at the endpoint in the options.
    Telemetry,
}

pub(crate) struct Options {
    pub(crate) stores: Stores,
    pub(crate) admin_auth: AdminAuthConfig,
    pub(crate) retention: Option<Duration>,
    pub(crate) master_key: Option<String>,
    pub(crate) redaction: sutra_engine::config::AuditRedactionConfig,
    /// The SQL audit store's database and the spool directory of an engine started again.
    pub(crate) audit_url: Option<String>,
    pub(crate) spool_dir: Option<PathBuf>,
    /// The file store's directory of an engine started again.
    pub(crate) files_dir: Option<PathBuf>,
    /// Whether dead letters are recorded.
    pub(crate) incidents: bool,
    /// The OTLP endpoint of the telemetry store.
    pub(crate) telemetry_endpoint: Option<String>,
    /// Whether steps hand their records over in the engine database.
    pub(crate) hand_over: bool,
    /// The object stores the engine declares.
    pub(crate) object_stores: Vec<ObjectStoreConfig>,
    /// The capacity pools the engine declares.
    pub(crate) capacity_pools: Vec<sutra_channels::CapacityPool>,
}

impl Default for Options {
    fn default() -> Options {
        Options {
            stores: Stores::Sql,
            admin_auth: key_gate(),
            retention: None,
            master_key: None,
            redaction: Default::default(),
            telemetry_endpoint: None,
            incidents: false,
            audit_url: None,
            spool_dir: None,
            files_dir: None,
            hand_over: true,
            object_stores: Vec::new(),
            capacity_pools: Vec::new(),
        }
    }
}

impl Engine {
    pub(crate) async fn boot(archive: &[u8], options: Options) -> Engine {
        let (pool, url) = database(&["shipped/core", "shipped/deploy", "native"]).await;
        Engine::boot_over(archive, options, pool, url).await
    }

    /// [`Self::boot`] over an engine database that exists.
    pub(crate) async fn boot_over(
        archive: &[u8],
        options: Options,
        pool: PgPool,
        url: String,
    ) -> Engine {
        let mut audit = audit_config();
        let mut audit_pool = None;
        let mut files = None;
        if let Some(dir) = options.spool_dir {
            audit.spool.spool.dir = dir;
        }
        match options.stores {
            Stores::Sql => match options.audit_url {
                Some(url) => audit.sql.url = Some(url),
                None => {
                    let (pool, url) = database(&["shipped/audit"]).await;
                    audit.sql.url = Some(url);
                    audit_pool = Some(pool);
                }
            },
            Stores::Files => {
                let dir = options.files_dir.unwrap_or_else(|| temp_dir("files"));
                audit.spool.files = Some(sutra_channels::AuditFilesConfig::new(&dir));
                files = Some(dir);
            }
            Stores::Telemetry => audit.otel_endpoint = options.telemetry_endpoint,
        }
        audit.redaction = options.redaction;
        audit.hand_over.enabled = options.hand_over;
        let deployments = temp_dir("deployments");
        if !archive.is_empty() {
            place(&deployments, archive);
        }
        let mut retention: sutra_engine::sweeper::TerminalRetentionConfig = Default::default();
        if let Some(period) = options.retention {
            retention.retention = period;
        }
        let running = serve(EngineConfig {
            deployment_source: DeploymentSourceKind::Dir,
            crypto_master_key: options.master_key,
            crypto_envelope: Default::default(),
            incident_sql: options.incidents,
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
            instance_sweep: Default::default(),
            engine_shards: crate::shard_support::engine_shards_from_env(),
            instance_retention: retention,
            external_task: Default::default(),
            audit,
            payload_cap_bytes: 10 * 1024 * 1024,
            // The container's superuser has BYPASSRLS; row-level security is proven elsewhere.
            rls_bypass_check_enabled: false,
            telemetry: sutra_engine::TelemetryConfig::default(),
            admin_auth: options.admin_auth,
            capacity_pools: options.capacity_pools,
            object_stores: options.object_stores,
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

    /// One request with the key; the status and the JSON answer (`Null` when it is none).
    pub(crate) async fn call(&self, method: &str, path: &str, body: &str) -> (u16, Value) {
        let url = format!("http://127.0.0.1:{}{path}", self.running.local_addr.port());
        let method = reqwest::Method::from_bytes(method.as_bytes()).expect("method");
        let response = reqwest::Client::new()
            .request(method, url)
            .header("X-Api-Key", KEY)
            .header("Content-Type", "application/json")
            .body(body.to_string())
            .send()
            .await
            .expect("request");
        let status = response.status().as_u16();
        let text = response.text().await.expect("answer");
        (status, serde_json::from_str(&text).unwrap_or(Value::Null))
    }

    /// The ids of the instances with `status`.
    pub(crate) async fn instances(&self, status: &str) -> Vec<String> {
        let (_, list) = self
            .call("GET", &format!("/sutra/instances?status={status}"), "")
            .await;
        list["instances"]
            .as_array()
            .cloned()
            .unwrap_or_default()
            .iter()
            .filter_map(|row| row["instanceId"].as_str().map(str::to_owned))
            .collect()
    }

    /// Start one instance by a message and wait until it is parked: its id.
    pub(crate) async fn park(&self, body: &str) -> String {
        let before = self.instances("SUSPENDED").await;
        let (status, answer) = self.call("POST", "/channels/go", body).await;
        assert!(status == 200 || status == 202, "{status} {answer}");
        for _ in 0..200 {
            let now = self.instances("SUSPENDED").await;
            if let Some(id) = now.iter().find(|id| !before.contains(id)) {
                return id.clone();
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        panic!("the instance did not park");
    }

    pub(crate) async fn active_deployment(&self) -> String {
        let (_, status) = self.call("GET", "/sutra/deployments", "").await;
        status["active"][0]["deploymentId"]
            .as_str()
            .expect("an active deployment")
            .to_owned()
    }

    /// Replace the archive and wait until the earlier deployment drains: the new one's id.
    pub(crate) async fn redeploy(&self, archive: &[u8]) -> String {
        let earlier = self.active_deployment().await;
        place(&self.deployments, archive);
        for _ in 0..200 {
            let (_, status) = self.call("GET", "/sutra/deployments", "").await;
            if status["draining"].as_array().is_some_and(|d| !d.is_empty()) {
                let active = self.active_deployment().await;
                assert_ne!(active, earlier);
                return active;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        panic!("the earlier deployment did not drain");
    }

    /// The instance's events in the SQL audit store, in the order stored.
    pub(crate) async fn events(&self, instance: &str) -> Vec<Stored> {
        let audit = self.audit.as_ref().expect("a SQL audit store");
        let rows: Vec<Columns> = sqlx::query_as(
            "SELECT event_type, seq, diagnostic_json, attempt_id, undecided \
             FROM audit_event WHERE instance_id = $1::uuid ORDER BY ordinal",
        )
        .bind(instance)
        .fetch_all(audit)
        .await
        .expect("audit rows");
        rows.into_iter()
            .map(|(event_type, seq, diagnostic, attempt, undecided)| Stored {
                event_type,
                seq,
                diagnostic: diagnostic
                    .and_then(|d| serde_json::from_str(&d).ok())
                    .unwrap_or(Value::Null),
                attempt,
                undecided,
            })
            .collect()
    }

    /// Wait until the instance has an event of `event_type`: all its events.
    pub(crate) async fn events_with(&self, instance: &str, event_type: &str) -> Vec<Stored> {
        for _ in 0..200 {
            let events = self.events(instance).await;
            if events.iter().any(|e| e.event_type == event_type) {
                return events;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        panic!(
            "no {event_type} for {instance}: {:?}",
            self.events(instance).await
        );
    }

    /// The lines of the file store that name `event_type`, once there is one; empty after 10 s.
    pub(crate) async fn file_events(&self, event_type: &str) -> Vec<Value> {
        let files = self.files.as_ref().expect("a file store");
        for _ in 0..100 {
            let found: Vec<Value> = std::fs::read_dir(files)
                .into_iter()
                .flatten()
                .filter_map(|entry| std::fs::read_to_string(entry.ok()?.path()).ok())
                .flat_map(|text| {
                    text.lines()
                        .filter_map(|line| serde_json::from_str::<Value>(line).ok())
                        .collect::<Vec<_>>()
                })
                .filter(|line| line.to_string().contains(event_type))
                .collect();
            if !found.is_empty() {
                return found;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        Vec::new()
    }
}

/// The columns of a row, as selected.
type Columns = (String, i32, Option<String>, Option<String>, Option<String>);

/// One row of the SQL audit store.
#[derive(Debug, Clone)]
pub(crate) struct Stored {
    pub(crate) event_type: String,
    pub(crate) seq: i32,
    pub(crate) diagnostic: Value,
    pub(crate) attempt: Option<String>,
    pub(crate) undecided: Option<String>,
}
