//! Faults of the audit path, against real PostgreSQL: an engine database and an audit database of
//! its own in one container. The sweeps run on **plain roles** (no `BYPASSRLS`, only the grants an
//! operator gives), as in production, so row-level security applies to every statement they run;
//! the fixtures are written and read back by the owner of the tables.

use std::cell::Cell;
use std::path::{Path, PathBuf};
use std::rc::Rc;
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::Duration;

use sqlx::postgres::{PgConnectOptions, PgPoolOptions};
use sqlx::{ConnectOptions, PgPool};

use sutra_channels::audit_attempts::PreparedStep;
use sutra_channels::audit_spool::{SpoolFaultInjector, AUDIT_SPOOL_SYNC_FAILED};
use sutra_channels::bridge::{InstanceBridge, SuspendedInstance, TimerWaitRecord};
use sutra_channels::{
    AlwaysLeading, AuditAttemptTracker, AuditEvent, AuditSpool, AuditSpoolConfig, ChannelEngine,
    LiveDeploymentSet,
};
use sutra_engine::audit_owner::AuditIdentity;
use sutra_engine::bridge::PersistenceBridge;
use sutra_engine::config::AuditRetentionConfig;
use sutra_engine::sweeper::{
    AuditRetentionSweeper, TerminalRetentionConfig, TerminalRetentionSweeper,
};
use sutra_engine::{serve, DeploymentSourceKind, EngineConfig};
use sutra_executor::TimerFire;
use sutra_objectstore::ObjectStore;
use sutra_persistence::migrate::{apply_migrations, collect_migrations};
use sutra_persistence::scope::AuditOwner;
use sutra_persistence::stores::{
    AdoptionStep, AuditEventRow, PgAuditAcrossStore, PgAuditEventStore, PgDeploymentOwnerStore,
};
use uuid::Uuid;

use crate::audit_admin_support::{self as admin, Engine, Options, Stores};
use crate::cancel_and_resume_it;

/// Served and live.
pub(crate) const LIVE: &str = "dep-0000000000000000000000a1";
/// Served, no longer live.
pub(crate) const RETIRED: &str = "dep-0000000000000000000000a2";

pub(crate) const HOUR: Duration = Duration::from_secs(3600);

static CONTAINER: OnceLock<(
    testcontainers::Container<testcontainers_modules::postgres::Postgres>,
    u16,
)> = OnceLock::new();
static SEQ: AtomicU32 = AtomicU32::new(0);

pub(crate) fn container_port() -> u16 {
    let (_, port) = CONTAINER.get_or_init(|| {
        std::thread::spawn(|| {
            use testcontainers::runners::SyncRunner;
            use testcontainers::ImageExt;
            let container = testcontainers_modules::postgres::Postgres::default()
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

async fn pool_as(user: &str, password: &str, database: &str) -> PgPool {
    let port = container_port();
    PgPoolOptions::new()
        .max_connections(2)
        .connect(&format!(
            "postgres://{user}:{password}@127.0.0.1:{port}/{database}"
        ))
        .await
        .expect("pool")
}

/// A new database with the shipped migration families `families`, and its owner's pool.
pub(crate) async fn fresh_database(families: &[&str]) -> (PgPool, String) {
    let admin = pool_as("postgres", "postgres", "postgres").await;
    let database = format!("audit_faults_{}", SEQ.fetch_add(1, Ordering::SeqCst));
    sqlx::query(&format!("CREATE DATABASE {database}"))
        .execute(&admin)
        .await
        .expect("create database");

    let shipped =
        PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../sutra-persistence/migrations/shipped");
    let roots: Vec<PathBuf> = families.iter().map(|f| shipped.join(f)).collect();
    let root_refs: Vec<&Path> = roots.iter().map(PathBuf::as_path).collect();
    let scripts = collect_migrations(&root_refs).expect("collect migrations");
    let mut conn = PgConnectOptions::new()
        .host("127.0.0.1")
        .port(container_port())
        .username("postgres")
        .password("postgres")
        .database(&database)
        .connect()
        .await
        .expect("migration connection");
    apply_migrations(&mut conn, &scripts)
        .await
        .expect("apply migrations");
    let owner = pool_as("postgres", "postgres", &database).await;
    (owner, database)
}

/// A pool of a new role without `BYPASSRLS` that holds `grants` (each `"<rights> ON <objects>"`).
pub(crate) async fn plain_pool(owner: &PgPool, database: &str, grants: &[&str]) -> PgPool {
    let role = format!(
        "sweeping_{}_{}",
        SEQ.fetch_add(1, Ordering::SeqCst),
        std::process::id()
    );
    sqlx::query(&format!(
        "CREATE ROLE {role} LOGIN PASSWORD 'app' NOBYPASSRLS"
    ))
    .execute(owner)
    .await
    .expect("create role");
    for grant in grants {
        sqlx::query(&format!("GRANT {grant} TO {role}"))
            .execute(owner)
            .await
            .expect("grant");
    }
    pool_as(&role, "app", database).await
}

/// An engine database and its audit database.
pub(crate) struct Databases {
    /// Owners of the tables, for fixtures and assertions.
    pub(crate) engine: PgPool,
    pub(crate) audit: PgPool,
    /// The roles the sweeps run under.
    pub(crate) engine_role: PgPool,
    pub(crate) audit_role: PgPool,
    /// `<system identifier>:<oid>` of the engine database.
    pub(crate) identity: String,
}

const AUDIT_GRANTS: [&str; 2] = [
    "SELECT, INSERT, UPDATE, DELETE ON audit_event, audit_deployment",
    "USAGE ON SEQUENCE audit_event_id_seq",
];

/// A new engine database: its owner's pool, the sweeping role's and its identity.
pub(crate) async fn engine_database() -> (PgPool, PgPool, String) {
    let (engine, engine_db) = fresh_database(&["core", "deploy"]).await;
    let engine_role = plain_pool(
        &engine,
        &engine_db,
        &["SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA public"],
    )
    .await;
    let identity: String = sqlx::query_scalar(
        "SELECT system_identifier::text || ':' || \
         (SELECT oid::text FROM pg_database WHERE datname = current_database()) \
         FROM pg_control_system()",
    )
    .fetch_one(&engine)
    .await
    .expect("identity");
    (engine, engine_role, identity)
}

async fn databases_with(audit_grants: &[&str]) -> Databases {
    let (engine, engine_role, identity) = engine_database().await;
    let (audit, audit_db) = fresh_database(&["audit"]).await;
    let audit_role = plain_pool(&audit, &audit_db, audit_grants).await;
    Databases {
        engine,
        audit,
        engine_role,
        audit_role,
        identity,
    }
}

pub(crate) async fn databases() -> Databases {
    databases_with(&AUDIT_GRANTS).await
}

impl Databases {
    /// Record that the engine database has served `deployments`.
    pub(crate) async fn served(&self, deployments: &[&str]) {
        let rows: Vec<(String, String)> = deployments
            .iter()
            .map(|d| (d.to_string(), format!("owner-of-{d}")))
            .collect();
        PgDeploymentOwnerStore::new(self.engine.clone())
            .upsert_many(&rows)
            .await
            .expect("deployment owners");
    }

    /// The key of this engine on its audit rows.
    pub(crate) fn owner(&self) -> AuditOwner {
        AuditOwner::of(&self.identity)
    }

    pub(crate) fn audit_identity(&self) -> AuditIdentity {
        AuditIdentity::new(self.engine_role.clone(), self.audit_role.clone())
    }

    /// One audit event of `instance`, `age` old.
    pub(crate) async fn event(
        &self,
        deployment: &str,
        instance: Uuid,
        event_type: &str,
        payload: String,
        age: Duration,
    ) {
        PgAuditEventStore::new(self.audit.clone(), self.owner())
            .insert(&AuditEventRow {
                deployment: dep(deployment),
                instance_id: Some(instance),
                seq: i32::try_from(SEQ.fetch_add(1, Ordering::SeqCst)).expect("seq"),
                at: time::OffsetDateTime::now_utc() - age,
                event_type: event_type.to_owned(),
                node_id: None,
                diagnostic_code: None,
                diagnostic_json: None,
                payload_json: payload,
                spool_ref: None,
                attempt: None,
                undecided: None,
                masked_json: None,
                redaction_off: false,
                point: None,
                point_key: None,
                fields_json: None,
                correlation_json: None,
                trace_id: None,
            })
            .await
            .expect("audit insert");
    }

    pub(crate) async fn rows(&self, deployment: &str) -> i64 {
        sqlx::query_scalar("SELECT COUNT(*) FROM audit_event WHERE deployment_id = $1")
            .bind(deployment)
            .fetch_one(&self.audit)
            .await
            .expect("count")
    }

    /// Whether this engine's deployment list holds `deployment`.
    pub(crate) async fn listed(&self, deployment: &str) -> bool {
        sqlx::query_scalar(
            "SELECT EXISTS (SELECT 1 FROM audit_deployment \
              WHERE deployment_id = $1 AND engine = $2)",
        )
        .bind(deployment)
        .bind(self.owner().key())
        .fetch_one(&self.audit)
        .await
        .expect("list")
    }

    /// Make every list entry look unwritten for `days` days.
    pub(crate) async fn unwritten_for(&self, days: i32) {
        sqlx::query(
            "UPDATE audit_deployment SET last_written_at = now() - make_interval(days => $1)",
        )
        .bind(days)
        .execute(&self.audit)
        .await
        .expect("age the list");
    }

    /// Park an instance under `deployment`: it has a row in the engine database.
    pub(crate) async fn park(&self, deployment: &str) -> Uuid {
        let id = Uuid::new_v4();
        let suspended = SuspendedInstance {
            process_id: "pay".to_string(),
            deployment_id: deployment.to_string(),
            status: "SUSPENDED".to_string(),
            suspended: true,
            completed_nodes: vec!["S".to_string()],
            variables: Vec::new(),
            sensitive: Vec::new(),
            waiting_nodes: vec!["W".to_string()],
            start_node: "S".to_string(),
            coverage: Default::default(),
            audit_seq: 1,
            key_id: String::new(),
            encrypt_names: Vec::new(),
            subjects: Vec::new(),
            retry_attempts: Default::default(),
            retry_backoff: Default::default(),
            carried: Default::default(),
        };
        PersistenceBridge::new(self.engine.clone())
            .commit_park(
                &live(deployment),
                &id.to_string(),
                &suspended,
                &[],
                &[] as &[TimerWaitRecord],
                &[],
            )
            .await
            .expect("park");
        id
    }

    pub(crate) fn audit_sweeper(&self) -> AuditRetentionSweeper {
        AuditRetentionSweeper::new(
            self.audit_identity(),
            LiveDeploymentSet::new(vec![live(LIVE)]),
            Arc::new(AlwaysLeading),
            AuditRetentionConfig {
                retention: Some(HOUR),
                sweep_interval: HOUR,
                batch: 2,
            },
        )
        .expect("a retention builds a sweeper")
    }

    pub(crate) fn terminal_sweeper(&self) -> TerminalRetentionSweeper {
        TerminalRetentionSweeper::new(
            self.engine_role.clone(),
            Some(self.audit_identity()),
            LiveDeploymentSet::new(vec![live(LIVE)]),
            Arc::new(AlwaysLeading),
            TerminalRetentionConfig {
                retention: HOUR,
                interval: HOUR,
            },
        )
    }
}

pub(crate) fn dep(deployment: &str) -> sutra_persistence::DeploymentId {
    sutra_persistence::DeploymentId::new(deployment).expect("persistence deployment id")
}

pub(crate) fn live(deployment: &str) -> sutra_executor::DeploymentId {
    sutra_executor::DeploymentId::of(deployment).expect("deployment id")
}

/// An object store in memory under `name`, and the recordings put into it.
pub(crate) struct Recordings {
    store: sutra_objectstore::MemoryObjectStore,
    /// The set that declares the store.
    stores: sutra_objectstore::ObjectStores,
}

impl Recordings {
    pub(crate) fn new(name: &str) -> Recordings {
        let location =
            sutra_objectstore::StoreLocation::parse(&format!("memory://{name}/calls")).unwrap();
        let store = sutra_objectstore::MemoryObjectStore::new(location.clone());
        let stores = sutra_objectstore::ObjectStores::default();
        stores.register(sutra_objectstore::NamedStore::new(
            name,
            Arc::new(store.clone()),
            location,
            None,
            "recordings",
        ));
        Recordings { store, stores }
    }

    /// The object stores a sweeper deletes these recordings from.
    pub(crate) fn stores(&self) -> sutra_objectstore::ObjectStores {
        self.stores.clone()
    }

    /// Put one recording and hand back its key and the payload of a media event referencing it.
    pub(crate) async fn record(&self, key: &str) -> (String, String) {
        let stored = self
            .store
            .put(key, b"RIFF-recording".to_vec(), "audio/wav")
            .await
            .expect("put");
        let payload = serde_json::json!({"media": [{"kind": "media", "uri": stored.uri,
            "sha256": stored.sha256, "bytes": stored.bytes}]});
        (key.to_string(), payload.to_string())
    }

    pub(crate) fn holds(&self, key: &str) -> bool {
        self.store.keys().iter().any(|k| k.ends_with(key))
    }
}

/// Audit rows of a deployment the engine no longer serves are deleted past the retention, its
/// newer rows are kept, and once no row is left and nothing has written it for the retention plus a
/// day it leaves the deployment list.
#[ignore = "docker"]
#[tokio::test]
async fn retention_reaches_a_retired_deployment() {
    let db = databases().await;
    db.served(&[LIVE, RETIRED]).await;
    let (old, recent) = (Uuid::new_v4(), Uuid::new_v4());
    for _ in 0..3 {
        db.event(LIVE, old, "NODE_LEFT", "{}".into(), 2 * HOUR)
            .await;
        db.event(RETIRED, old, "NODE_LEFT", "{}".into(), 2 * HOUR)
            .await;
    }
    db.event(RETIRED, recent, "NODE_LEFT", "{}".into(), Duration::ZERO)
        .await;
    db.unwritten_for(3).await;

    let sweeper = db.audit_sweeper();
    assert_eq!(sweeper.sweep_once().await, 6);
    assert_eq!(db.rows(LIVE).await, 0);
    assert_eq!(db.rows(RETIRED).await, 1, "the recent row stays");
    assert!(
        db.listed(RETIRED).await,
        "a deployment with rows stays on the list"
    );
    assert!(
        db.listed(LIVE).await,
        "a live deployment is never taken off the list"
    );

    sqlx::query("UPDATE audit_event SET at = now() - interval '2 hours'")
        .execute(&db.audit)
        .await
        .expect("age the last row");
    assert_eq!(sweeper.sweep_once().await, 1);
    assert_eq!(db.rows(RETIRED).await, 0);
    assert!(!db.listed(RETIRED).await, "emptied and forgotten");
}

/// Retention by age covers every deployment on the engine's list. Recorded media is not deleted by
/// age: an event whose object is still there stays.
#[ignore = "docker"]
#[tokio::test]
async fn retention_by_age_covers_every_listed_deployment_and_keeps_pending_media() {
    let db = databases().await;
    let instance = Uuid::new_v4();
    let media = serde_json::json!({"media": [{"kind": "media", "uri": "memory://none/c.wav"}]});
    db.event(RETIRED, instance, "NODE_LEFT", "{}".into(), 2 * HOUR)
        .await;
    db.event(RETIRED, instance, "NODE_LEFT", media.to_string(), 2 * HOUR)
        .await;

    assert_eq!(db.audit_sweeper().sweep_once().await, 1);
    assert_eq!(db.rows(RETIRED).await, 1, "the pending media event stays");
    assert!(db.listed(RETIRED).await);
}

/// Without the grant on the deployment list, both sweeps do what they can: the deployments the
/// engine serves.
#[ignore = "docker"]
#[tokio::test]
async fn without_the_grant_on_the_list_the_live_deployments_are_swept() {
    let db = databases_with(&[
        "SELECT, INSERT, UPDATE, DELETE ON audit_event",
        "USAGE ON SEQUENCE audit_event_id_seq",
    ])
    .await;
    let recordings = Recordings::new("faults-no-grant");
    let instance = Uuid::new_v4();
    let (key, payload) = recordings.record("live.wav").await;
    db.event(LIVE, instance, "NODE_LEFT", payload, 2 * HOUR)
        .await;
    db.event(LIVE, instance, "INSTANCE_COMPLETED", "{}".into(), 2 * HOUR)
        .await;
    db.event(RETIRED, instance, "NODE_LEFT", "{}".into(), 2 * HOUR)
        .await;

    db.terminal_sweeper()
        .with_object_stores(recordings.stores())
        .purge_once()
        .await;
    assert!(!recordings.holds(&key));
    assert_eq!(db.audit_sweeper().sweep_once().await, 2);
    assert_eq!(db.rows(RETIRED).await, 1);
}

/// The recordings of a finished instance are deleted although its deployment is no longer served.
#[ignore = "docker"]
#[tokio::test]
async fn media_of_a_retired_deployment_is_erased() {
    let db = databases().await;
    db.served(&[RETIRED]).await;
    let recordings = Recordings::new("faults-retired");
    let instance = Uuid::new_v4();
    let (key, payload) = recordings.record("retired.wav").await;
    db.event(RETIRED, instance, "NODE_LEFT", payload, 2 * HOUR)
        .await;
    db.event(
        RETIRED,
        instance,
        "INSTANCE_COMPLETED",
        "{}".into(),
        2 * HOUR,
    )
    .await;

    db.terminal_sweeper()
        .with_object_stores(recordings.stores())
        .purge_once()
        .await;
    assert!(!recordings.holds(&key));
    assert_eq!(db.audit_sweeper().sweep_once().await, 2, "both rows can go");
}

/// An instance an older engine cancelled has no row and no terminal event. Once its rows are
/// adopted, its recordings are due; those of instances that are still there, or not yet quiet,
/// are kept.
#[ignore = "docker"]
#[tokio::test]
async fn media_of_an_instance_an_older_engine_cancelled_is_erased() {
    let db = databases().await;
    let recordings = Recordings::new("faults-cancelled");

    let cancelled = Uuid::new_v4();
    let parked = db.park(RETIRED).await;
    let moved = db.park(LIVE).await;
    let recent = Uuid::new_v4();
    let mut kept = Vec::new();
    let (due, payload) = recordings.record("cancelled.wav").await;
    db.event(RETIRED, cancelled, "NODE_LEFT", payload, 2 * HOUR)
        .await;
    for (instance, key) in [
        (parked, "parked.wav"),
        (moved, "moved.wav"),
        (recent, "recent.wav"),
    ] {
        let (key, payload) = recordings.record(key).await;
        db.event(RETIRED, instance, "NODE_LEFT", payload, 2 * HOUR)
            .await;
        kept.push(key);
    }
    db.event(RETIRED, recent, "NODE_LEFT", "{}".into(), Duration::ZERO)
        .await;
    without_engine(&db).await;

    // The engine enters its name, then takes the rows without an engine.
    let owner = db.audit_identity().owner().await.expect("engine");
    let across = PgAuditAcrossStore::new(db.audit_role.clone(), owner, Vec::new());
    loop {
        match across.adopt_unowned_batch(100).await.expect("adopt") {
            AdoptionStep::Adopted(_) => {}
            AdoptionStep::NothingLeft => break,
            AdoptionStep::Refused(why) => panic!("refused: {}", why.len()),
        }
    }

    db.terminal_sweeper()
        .with_object_stores(recordings.stores())
        .purge_once()
        .await;
    assert!(!recordings.holds(&due), "erased");
    for key in &kept {
        assert!(recordings.holds(key), "{key} must be kept");
    }

    // The age sweep deletes the erased event and none of the others' recordings.
    db.audit_sweeper().sweep_once().await;
    assert_eq!(
        db.rows(RETIRED).await,
        4,
        "three recordings and a recent event"
    );
}

/// Make every stored row one an older version wrote, and forget that it was seen writing.
pub(crate) async fn without_engine(db: &Databases) {
    for statement in [
        "UPDATE audit_event SET engine = 0",
        "INSERT INTO audit_deployment (deployment_id, engine) \
         SELECT DISTINCT deployment_id, 0 FROM audit_deployment ON CONFLICT DO NOTHING",
        "DELETE FROM audit_deployment WHERE engine <> 0",
        "DELETE FROM audit_older_writer",
    ] {
        sqlx::query(statement)
            .execute(&db.audit)
            .await
            .expect(statement);
    }
}

/// A recording that another replica ships after its instance was erased is deleted by the next
/// sweep, however recent it is.
#[ignore = "docker"]
#[tokio::test]
async fn a_recording_that_arrives_after_an_erasure_is_deleted_by_the_next_sweep() {
    let db = databases().await;
    let recordings = Recordings::new("faults-after-erasure");
    let instance = Uuid::new_v4();
    PgAuditAcrossStore::new(db.audit_role.clone(), db.owner(), Vec::new())
        .redact_instance(&dep(LIVE), instance, &[])
        .await
        .expect("erasure");
    let (key, payload) = recordings.record("late.wav").await;
    db.event(LIVE, instance, "NODE_LEFT", payload, Duration::ZERO)
        .await;

    db.terminal_sweeper()
        .with_object_stores(recordings.stores())
        .purge_once()
        .await;
    assert!(!recordings.holds(&key));
}

/// The audit retention forgets the erasures older than itself and keeps the others.
#[ignore = "docker"]
#[tokio::test]
async fn old_erasures_are_forgotten_with_the_audit_retention() {
    let db = databases().await;
    let (old, recent) = (Uuid::new_v4(), Uuid::new_v4());
    let store = PgAuditAcrossStore::new(db.audit_role.clone(), db.owner(), Vec::new());
    for instance in [old, recent] {
        store
            .redact_instance(&dep(LIVE), instance, &[])
            .await
            .expect("erasure");
    }
    sqlx::query(
        "UPDATE audit_erasure SET erased_at = now() - interval '2 hours' WHERE instance_id = $1",
    )
    .bind(old)
    .execute(&db.audit)
    .await
    .expect("age the mark");

    db.audit_sweeper().sweep_once().await;
    let kept: Vec<Uuid> = sqlx::query_scalar("SELECT DISTINCT instance_id FROM audit_erasure")
        .fetch_all(&db.audit)
        .await
        .expect("marks");
    assert_eq!(kept, vec![recent]);
}

/// Park an instance under `deployment` and finish it `age` ago.
pub(crate) async fn finished(db: &Databases, deployment: &str, age: Duration) -> Uuid {
    let id = db.park(deployment).await;
    sqlx::query(
        "UPDATE instance_state SET terminal_at = now() - make_interval(secs => $2) \
         WHERE instance_id = $1",
    )
    .bind(id)
    .bind(age.as_secs_f64())
    .execute(&db.engine)
    .await
    .expect("finish");
    id
}

/// The instances with a row under `deployment`.
async fn stored_instances(db: &Databases, deployment: &str) -> Vec<Uuid> {
    sqlx::query_scalar("SELECT instance_id FROM instance_state WHERE deployment_id = $1")
        .bind(deployment)
        .fetch_all(&db.engine)
        .await
        .expect("instances")
}

/// The retention of finished instances applies to a deployment the engine no longer serves, with
/// and without a SQL audit store.
#[ignore = "docker"]
#[tokio::test]
async fn finished_instances_of_a_retired_deployment_are_purged() {
    let db = databases().await;
    db.served(&[RETIRED]).await;
    let recent = finished(&db, RETIRED, Duration::ZERO).await;

    finished(&db, RETIRED, 2 * HOUR).await;
    assert_eq!(db.terminal_sweeper().purge_once().await, 1);
    assert_eq!(stored_instances(&db, RETIRED).await, vec![recent]);

    finished(&db, RETIRED, 2 * HOUR).await;
    let without_audit = TerminalRetentionSweeper::new(
        db.engine_role.clone(),
        None,
        LiveDeploymentSet::new(vec![live(LIVE)]),
        Arc::new(AlwaysLeading),
        TerminalRetentionConfig {
            retention: HOUR,
            interval: HOUR,
        },
    );
    assert_eq!(without_audit.purge_once().await, 1);
    assert_eq!(stored_instances(&db, RETIRED).await, vec![recent]);
}

/// A finished instance of a retired deployment keeps its row while its recording cannot be
/// deleted.
#[ignore = "docker"]
#[tokio::test]
async fn a_recording_that_cannot_be_deleted_keeps_its_row_there_too() {
    let db = databases().await;
    db.served(&[RETIRED]).await;
    let held = finished(&db, RETIRED, 2 * HOUR).await;
    finished(&db, RETIRED, 2 * HOUR).await;
    let media = serde_json::json!({"media": [{"kind": "media", "uri": "memory://none/c.wav"}]});
    db.event(RETIRED, held, "NODE_LEFT", media.to_string(), 2 * HOUR)
        .await;

    assert_eq!(db.terminal_sweeper().purge_once().await, 1);
    assert_eq!(stored_instances(&db, RETIRED).await, vec![held]);
}

// ---- the step commit and the spool ----------------------------------------------------------

const STEP_INSTANCE: &str = "00000000-0000-0000-0000-000000000901";

fn spool_dir(name: &str) -> PathBuf {
    std::env::temp_dir().join(format!("sutra-faults-{name}-{}", Uuid::new_v4()))
}

fn spool_config(dir: &Path) -> AuditSpoolConfig {
    AuditSpoolConfig {
        dir: dir.to_path_buf(),
        sync_linger: Duration::ZERO,
        sync_timeout: Duration::from_secs(10),
        sinks: ["jsonl".to_string()].into_iter().collect(),
        ..AuditSpoolConfig::default()
    }
}

fn spooled_event(event_type: &str) -> AuditEvent {
    AuditEvent {
        sink: "jsonl".into(),
        deployment_id: LIVE.into(),
        instance_id: STEP_INSTANCE.into(),
        seq: 1,
        at: "2026-07-19T12:00:00Z".into(),
        event_type: event_type.into(),
        payload_json: "{}".into(),
        ..Default::default()
    }
}

/// A parked instance, a bridge whose commits wait for a spool, and that spool failing.
struct SickSpool {
    /// For what the test reads; the bridge has a pool of its own.
    observer: PgPool,
    bridge: PersistenceBridge,
    faults: Arc<SpoolFaultInjector>,
    spool: AuditSpool,
    dir: PathBuf,
}

async fn sick_spool() -> SickSpool {
    let (observer, database) = fresh_database(&["core", "deploy"]).await;
    let pool = pool_as("postgres", "postgres", &database).await;
    let dir = spool_dir("sick");
    let faults = Arc::new(SpoolFaultInjector::default());
    let spool = AuditSpool::open_with_faults(spool_config(&dir), Some(Arc::clone(&faults)))
        .expect("spool opens");
    let bridge = PersistenceBridge::new(pool).with_audit_spool(spool.sender());
    let snapshot = SuspendedInstance {
        process_id: "audited".to_string(),
        deployment_id: LIVE.to_string(),
        status: "SUSPENDED".to_string(),
        suspended: true,
        waiting_nodes: vec!["W".to_string()],
        ..Default::default()
    };
    bridge
        .commit_park(&live(LIVE), STEP_INSTANCE, &snapshot, &[], &[], &[])
        .await
        .expect("park");
    bridge
        .claim_instance(&live(LIVE), STEP_INSTANCE)
        .await
        .expect("claim");
    bridge
        .load(&live(LIVE), STEP_INSTANCE)
        .await
        .expect("load")
        .expect("parked");
    faults.fail_next_syncs(u64::MAX);
    spool.sender().append(spooled_event("NODE_ENTERED"));
    spool
        .sender()
        .barrier_once(Duration::from_secs(5))
        .await
        .expect_err("the sync fails");
    SickSpool {
        observer,
        bridge,
        faults,
        spool,
        dir,
    }
}

/// While the spool is down a step waits without holding its instance row or a transaction.
#[tokio::test]
#[ignore = "docker"]
async fn a_sick_spool_does_not_hold_the_row() {
    let sick = sick_spool().await;
    let deployment = live(LIVE);
    let commit = sick.bridge.commit_complete(&deployment, STEP_INSTANCE, &[]);
    let look = async {
        tokio::time::sleep(Duration::from_millis(500)).await;
        let mut tx = sick.observer.begin().await.expect("tx");
        let locked: Result<Option<i32>, sqlx::Error> = sqlx::query_scalar(
            "SELECT 1 FROM instance_state WHERE instance_id = $1::uuid FOR UPDATE NOWAIT",
        )
        .bind(STEP_INSTANCE)
        .fetch_optional(&mut *tx)
        .await;
        tx.rollback().await.expect("rollback");
        let open: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM pg_stat_activity WHERE datname = current_database() \
             AND state LIKE 'idle in transaction%'",
        )
        .fetch_one(&sick.observer)
        .await
        .expect("activity");
        sick.faults.fail_next_syncs(0);
        (locked, open)
    };
    let (committed, (locked, open)) = tokio::join!(commit, look);
    assert!(
        matches!(locked, Ok(Some(1))),
        "the instance row is free: {locked:?}"
    );
    assert_eq!(open, 0, "no transaction is open while the step waits");
    committed.expect("the step commits once the spool is back");
    let _ = std::fs::remove_dir_all(&sick.dir);
}

/// A spool failure shorter than the sync timeout costs a step nothing but the wait.
#[tokio::test]
#[ignore = "docker"]
async fn a_step_waits_out_a_short_spool_failure() {
    let sick = sick_spool().await;
    let deployment = live(LIVE);
    let commit = sick.bridge.commit_complete(&deployment, STEP_INSTANCE, &[]);
    let repair = async {
        tokio::time::sleep(Duration::from_secs(1)).await;
        sick.faults.fail_next_syncs(0);
    };
    let (committed, ()) = tokio::join!(commit, repair);
    committed.expect("the step commits");
    let ended: bool = sqlx::query_scalar(
        "SELECT terminal_at IS NOT NULL FROM instance_state WHERE instance_id = $1::uuid",
    )
    .bind(STEP_INSTANCE)
    .fetch_one(&sick.observer)
    .await
    .expect("row");
    assert!(ended);
    sick.spool.sender().barrier().await.expect("sync");
    let records = sick
        .spool
        .reader(0)
        .next_batch(10, sick.spool.durable_through(), usize::MAX)
        .expect("spool");
    assert_eq!(records.len(), 1, "the audit is there once");
    let _ = std::fs::remove_dir_all(&sick.dir);
}

/// An engine over the durable bridge and a spool, with one instance parked at `W`, and how often
/// the task behind `W` ran.
struct Parked {
    pool: PgPool,
    engine: ChannelEngine,
    ran: Rc<Cell<u32>>,
}

async fn parked(timer: bool, spool: &AuditSpool) -> Parked {
    let pool = cancel_and_resume_it::fresh_pool().await;
    let ran = Rc::new(Cell::new(0));
    let count = Rc::clone(&ran);
    let bridge = PersistenceBridge::new(pool.clone())
        .with_shard_owner(0)
        .with_audit_spool(spool.sender());
    let engine = cancel_and_resume_it::engine_over(
        &cancel_and_resume_it::flow(timer, false),
        bridge,
        move || {
            count.set(count.get() + 1);
            Ok(())
        },
    );
    engine
        .dispatch(&cancel_and_resume_it::inbound("start-in", "s-1"))
        .await
        .expect("the instance parks");
    Parked { pool, engine, ran }
}

fn refused_for_the_spool<T: std::fmt::Debug>(result: Result<T, sutra_channels::Diagnostic>) {
    let refusal = result.expect_err("refused while the spool is down");
    assert_eq!(refusal.code, AUDIT_SPOOL_SYNC_FAILED);
}

/// While the spool is down nothing runs and no row changes: a due timer, a relay and a start are
/// all refused before their pass, and all three go through afterwards.
#[tokio::test]
#[ignore = "docker"]
async fn an_instance_stands_still_while_the_spool_is_down() {
    let dir = spool_dir("still");
    let faults = Arc::new(SpoolFaultInjector::default());
    let spool = AuditSpool::open_with_faults(spool_config(&dir), Some(Arc::clone(&faults)))
        .expect("spool opens");
    let message = parked(false, &spool).await;
    let timer = parked(true, &spool).await;
    let instance: Uuid = sqlx::query_scalar("SELECT instance_id FROM instance_state")
        .fetch_one(&timer.pool)
        .await
        .expect("one instance");
    let due = TimerFire {
        deployment: cancel_and_resume_it::deployment(),
        instance_id: instance.to_string(),
        node_id: "W".to_string(),
        due_at: cancel_and_resume_it::timer_due_at(&timer.pool).await,
        fired_at: "2026-10-27T10:00:10Z".to_string(),
    };
    let before = (
        cancel_and_resume_it::stored(&message.pool).await,
        cancel_and_resume_it::stored(&timer.pool).await,
    );

    faults.fail_next_syncs(u64::MAX);
    spool.sender().append(spooled_event("NODE_ENTERED"));
    spool
        .sender()
        .barrier_once(Duration::from_secs(5))
        .await
        .expect_err("the sync fails");
    let relay = cancel_and_resume_it::inbound("go-in", "r-1");
    let mut start = cancel_and_resume_it::inbound("start-in", "s-2");
    start.body = b"C-2".to_vec().into();
    for _ in 0..2 {
        refused_for_the_spool(timer.engine.fire_timer(&due).await);
        refused_for_the_spool(message.engine.dispatch(&relay).await);
        refused_for_the_spool(message.engine.dispatch(&start).await);
        tokio::time::sleep(Duration::from_secs(2)).await;
    }
    assert_eq!((message.ran.get(), timer.ran.get()), (0, 0), "no task ran");
    assert_eq!(
        (
            cancel_and_resume_it::stored(&message.pool).await,
            cancel_and_resume_it::stored(&timer.pool).await,
        ),
        before,
        "no row changed"
    );

    faults.fail_next_syncs(0);
    spool.sender().barrier().await.expect("the spool is back");
    timer
        .engine
        .fire_timer(&due)
        .await
        .expect("the timer fires");
    message
        .engine
        .dispatch(&relay)
        .await
        .expect("the relay runs");
    assert_eq!((message.ran.get(), timer.ran.get()), (1, 1));
    message
        .engine
        .dispatch(&start)
        .await
        .expect("the start parks");
    let instances: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM instance_state")
        .fetch_one(&message.pool)
        .await
        .expect("rows");
    assert_eq!(instances, 2);
    let _ = std::fs::remove_dir_all(&dir);
}

/// An engine started as in production gives its resolver the database it watches: an attempt
/// whose transaction id the server has not given out yet is found to be of a history the server
/// no longer holds by what the engine's own connections saw, not only by asking for its status.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "docker"]
async fn the_engine_gives_its_resolver_the_observed_database() {
    let (_owner, database) = fresh_database(&["core", "deploy"]).await;
    let spool_dir = spool_dir("observed");
    let files = spool_dir.with_extension("files");
    let deployments = spool_dir.with_extension("deployments");
    std::fs::create_dir_all(&deployments).expect("deployments dir");

    // What a process killed between its spool sync and its step's commit left behind.
    let spool = AuditSpool::open(spool_config(&spool_dir)).expect("spool opens");
    let attempt = sutra_channels::AuditAttempt {
        id: "left-1".into(),
        base: 0,
        at: "2026-07-19T12:00:00Z".into(),
    };
    let tracker = AuditAttemptTracker::new();
    tracker.register(LIVE, STEP_INSTANCE, &attempt);
    spool.sender().append(AuditEvent {
        attempt: Some(attempt),
        ..spooled_event("NODE_ENTERED")
    });
    tracker.prepare_step(
        &spool.sender(),
        &PreparedStep {
            xid: "999999999999".into(),
            mark: Default::default(),
            since: None,
        },
    );
    spool.sender().barrier().await.expect("sync");
    spool.shutdown().expect("shutdown");

    let mut audit = sutra_engine::config::AuditConfig::default();
    audit.spool.spool.dir = spool_dir.clone();
    audit.spool.files = Some(sutra_channels::AuditFilesConfig::new(&files));
    let engine = serve(engine_config(
        &deployments,
        format!(
            "postgres://postgres:postgres@127.0.0.1:{}/{database}",
            container_port()
        ),
        audit,
    ))
    .await
    .expect("engine boots");

    let deadline = std::time::Instant::now() + Duration::from_secs(20);
    let shipped = loop {
        let text: String = std::fs::read_dir(&files)
            .into_iter()
            .flatten()
            .filter_map(|entry| std::fs::read_to_string(entry.ok()?.path()).ok())
            .collect();
        if text.contains("NODE_ENTERED") {
            break text;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "the record is shipped"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    };
    assert!(shipped.contains(r#""undecided":"behind""#), "{shipped}");
    engine.shutdown().await;
    for dir in [&spool_dir, &files, &deployments] {
        let _ = std::fs::remove_dir_all(dir);
    }
}

fn engine_config(
    deployments: &Path,
    datasource_url: String,
    audit: sutra_engine::config::AuditConfig,
) -> EngineConfig {
    EngineConfig {
        deployment_source: DeploymentSourceKind::Dir,
        crypto_master_key: None,
        crypto_envelope: Default::default(),
        incident_sql: false,
        deployments_dir: Some(deployments.to_path_buf()),
        deployments_poll_interval: Duration::from_millis(200),
        http_port: 0,
        http_max_body_bytes: 2 * 1024 * 1024,
        datasource_url: Some(datasource_url),
        datasource_username: None,
        datasource_password: None,
        outbox_tick_interval: Duration::from_millis(200),
        outbox_tuning: Default::default(),
        datasource_pools: Default::default(),
        outbox_retry: Default::default(),
        deferred_ack: Default::default(),
        instance_sweep: Default::default(),
        engine_shards: crate::shard_support::engine_shards_from_env(),
        instance_retention: Default::default(),
        external_task: Default::default(),
        audit,
        payload_cap_bytes: 10 * 1024 * 1024,
        // The container's superuser has BYPASSRLS; row-level security is proven elsewhere.
        rls_bypass_check_enabled: false,
        telemetry: sutra_engine::TelemetryConfig::default(),
        admin_auth: Default::default(),
        capacity_pools: Vec::new(),
        object_stores: Vec::new(),
        now_override: None,
        connectivity_events_channel: None,
        boot: Default::default(),
    }
}

/// A shipped record's SQL row holds what the record says about itself, and belongs to the engine
/// that shipped it.
#[tokio::test]
#[ignore = "docker"]
async fn the_sql_store_writes_the_marks_and_the_engine_identity() {
    use sutra_channels::AuditSink;
    use sutra_engine::audit_sinks::SqlAuditStore;

    let dbs = databases().await;
    let record = sutra_channels::SpoolRecord {
        n: 1,
        reference: None,
        event: sutra_channels::AuditEvent {
            sink: "sql".into(),
            deployment_id: LIVE.into(),
            instance_id: Uuid::new_v4().to_string(),
            seq: 1,
            at: "2026-07-19T12:00:00Z".into(),
            event_type: "NODE_ENTERED".into(),
            payload_json: "{}".into(),
            undecided: Some("behind".into()),
            masked: vec![sutra_executor::listener::MaskedItem::new(
                sutra_executor::listener::MaskedPart::Payload,
                "SUTRA.TEST.MASKED",
            )],
            redaction_off: true,
            ..Default::default()
        },
    };
    SqlAuditStore::new(dbs.audit_identity())
        .ship("spool-marks", std::slice::from_ref(&record))
        .await
        .expect("shipped");

    let (undecided, masked, redaction_off): (Option<String>, Option<String>, bool) =
        sqlx::query_as(
            "SELECT undecided, masked_json, redaction_off FROM audit_event \
             WHERE deployment_id = $1",
        )
        .bind(LIVE)
        .fetch_one(&dbs.audit)
        .await
        .expect("row");
    assert_eq!(undecided.as_deref(), Some("behind"));
    assert!(masked.expect("masked list").contains("SUTRA.TEST.MASKED"));
    assert!(redaction_off);
    let engine: i64 = sqlx::query_scalar("SELECT engine FROM audit_event WHERE deployment_id = $1")
        .bind(LIVE)
        .fetch_one(&dbs.audit)
        .await
        .expect("row");
    assert_eq!(engine, dbs.owner().key());
    assert!(dbs.listed(LIVE).await);
}

// ---- administrative acts --------------------------------------------------------------------

/// A cancel leaves an event that says who asked, what the instance was and whether it is kept, on
/// the platform's route and on the admin one, with both retentions.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "docker"]
async fn a_cancel_is_audited() {
    for (retention, retained) in [(None, true), (Some(Duration::ZERO), false)] {
        let engine = Engine::boot(
            &admin::waiting("v1"),
            Options {
                retention,
                ..Options::default()
            },
        )
        .await;
        for (body, path, route) in [
            (r#"{"ref":"A"}"#, "/admin/instances", "admin"),
            (r#"{"ref":"B"}"#, "/sutra/instances", "platform"),
        ] {
            let instance = engine.park(body).await;
            let before = engine.events_with(&instance, "INSTANCE_SUSPENDED").await;
            let last = before.iter().map(|e| e.seq).max().expect("events");

            let (status, answer) = engine
                .call("POST", &format!("{path}/{instance}/cancel"), "")
                .await;
            assert_eq!(status, 200, "{answer}");

            let events = engine
                .events_with(&instance, "SUTRA.INSTANCE_CANCELLED")
                .await;
            let cancel = events.last().expect("the cancel");
            assert_eq!(cancel.event_type, "SUTRA.INSTANCE_CANCELLED", "{events:?}");
            assert_eq!(
                cancel.diagnostic,
                serde_json::json!({"by": "api-key", "previousStatus": "SUSPENDED",
                    "retained": retained, "route": route})
            );
            assert_eq!(cancel.seq, last, "the number of the last event before it");
            assert!(cancel.attempt.is_some());
            assert_eq!(cancel.undecided, None);
        }
        engine.running.shutdown().await;
    }
}

/// With no SQL audit store a migration is recorded in the store the process's events go to.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "docker"]
async fn a_migration_is_recorded_without_a_sql_store() {
    let engine = Engine::boot(
        &admin::waiting("v1"),
        Options {
            stores: Stores::Files,
            ..Options::default()
        },
    )
    .await;
    let instance = engine.park(r#"{"ref":"M"}"#).await;
    let target = engine.redeploy(&admin::waiting("v2")).await;
    let (status, report) = engine
        .call(
            "POST",
            &format!("/admin/instances/{instance}/migrate"),
            &format!(r#"{{"targetDeploymentId":"{target}"}}"#),
        )
        .await;
    assert_eq!(status, 200, "{report}");
    assert_eq!(report["migrated"], true, "{report}");
    let lines = engine.file_events("SUTRA.INSTANCE_MIGRATED").await;
    assert_eq!(lines.len(), 1, "{lines:?}");
    let line = lines[0].to_string();
    assert!(line.contains("api-key") && line.contains(&target), "{line}");
    engine.running.shutdown().await;
}

/// With no SQL audit store an erasure is recorded too.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "docker"]
async fn an_erasure_is_recorded_without_a_sql_store() {
    use sutra_crypto::KeyProvider;
    use sutra_persistence::stores::{PgSubjectIndexStore, SubjectIndexStore};

    let engine = Engine::boot(
        &admin::waiting("v1"),
        Options {
            stores: Stores::Files,
            master_key: Some("erasure-master".to_string()),
            ..Options::default()
        },
    )
    .await;
    let instance = engine.park(r#"{"ref":"E"}"#).await;
    let deployment = engine.active_deployment().await;
    let blind = sutra_crypto::HkdfKeyProvider::new(b"erasure-master")
        .blind_index_key("t1")
        .expect("index key")
        .blind("caller-7");
    PgSubjectIndexStore::new(engine.pool.clone())
        .record(
            &dep(&deployment),
            Uuid::parse_str(&instance).expect("uuid"),
            "caller",
            &blind,
        )
        .await
        .expect("subject row");
    let (status, answer) = engine
        .call(
            "POST",
            "/admin/subjects/erase",
            r#"{"keyId":"t1","subjectName":"caller","value":"caller-7"}"#,
        )
        .await;
    assert_eq!(status, 200, "{answer}");
    assert_eq!(answer["erasedCount"], 1, "{answer}");
    let lines = engine.file_events("SUTRA.SUBJECT_ERASED").await;
    assert_eq!(lines.len(), 1, "{lines:?}");
    assert!(lines[0].to_string().contains("api-key"), "{lines:?}");
    engine.running.shutdown().await;
}

/// Park, fail, migrate with `resume`: the history keeps every event of the failed pass and of the
/// resumed one.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "docker"]
async fn a_resumed_failed_instance_keeps_both_trails() {
    let engine = Engine::boot(&admin::repairable(false), Options::default()).await;
    let instance = engine.park(r#"{"ref":"F"}"#).await;
    fail_and_resume(&engine, &instance, || async {}).await;
    let events = engine.events_with(&instance, "INSTANCE_COMPLETED").await;
    both_trails(&events);
    engine.running.shutdown().await;
}

/// Wait until the instance has failed, run `before_resume`, then move it onto the repaired model
/// with `resume`.
async fn fail_and_resume<F, Fut>(engine: &Engine, instance: &str, before_resume: F)
where
    F: FnOnce() -> Fut,
    Fut: std::future::Future<Output = ()>,
{
    for _ in 0..300 {
        if !engine.instances("FAILED").await.is_empty() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert_eq!(engine.instances("FAILED").await, vec![instance.to_string()]);
    engine.events_with(instance, "INSTANCE_FAILED").await;
    before_resume().await;
    let target = engine.redeploy(&admin::repairable(true)).await;
    let (status, report) = engine
        .call(
            "POST",
            &format!("/admin/instances/{instance}/migrate"),
            &format!(r#"{{"targetDeploymentId":"{target}","resume":true}}"#),
        )
        .await;
    assert_eq!(status, 200, "{report}");
    assert_eq!(report["resumed"], true, "{report}");
}

/// The failed pass and the resumed one are both there, each from its first event.
fn both_trails(events: &[admin::Stored]) {
    let resumes = events
        .iter()
        .filter(|e| e.event_type == "INSTANCE_RESUMED")
        .count();
    assert_eq!(resumes, 2, "{events:?}");
    let mut passes: std::collections::BTreeMap<&str, Vec<&str>> = Default::default();
    for event in events {
        if let Some(attempt) = &event.attempt {
            passes.entry(attempt).or_default().push(&event.event_type);
        }
    }
    let of = |last: &str| -> Vec<&str> {
        passes
            .values()
            .find(|types| types.contains(&last))
            .unwrap_or_else(|| panic!("no pass with {last}: {events:?}"))
            .clone()
    };
    let failed = of("INSTANCE_FAILED");
    let resumed = of("INSTANCE_COMPLETED");
    assert_eq!(failed.first(), Some(&"INSTANCE_RESUMED"), "{events:?}");
    assert_eq!(resumed.first(), Some(&"INSTANCE_RESUMED"), "{events:?}");
}

/// A cancel whose commit fails after its event was made durable leaves no event.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "docker"]
async fn a_cancel_that_does_not_commit_leaves_no_event() {
    let engine = Engine::boot(&admin::waiting("v1"), Options::default()).await;
    let instance = engine.park(r#"{"ref":"C"}"#).await;
    engine.events_with(&instance, "INSTANCE_SUSPENDED").await;
    // Raised at COMMIT, so after everything the cancel does inside its transaction.
    for sql in [
        "CREATE FUNCTION refuse_end() RETURNS trigger LANGUAGE plpgsql AS \
         'BEGIN IF NEW.terminal_at IS NOT NULL THEN RAISE EXCEPTION ''refused''; END IF; \
         RETURN NEW; END'",
        "CREATE CONSTRAINT TRIGGER refuse_end AFTER UPDATE ON instance_state \
         DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION refuse_end()",
    ] {
        sqlx::query(sql)
            .execute(&engine.pool)
            .await
            .expect("trigger");
    }
    let cancel = format!("/admin/instances/{instance}/cancel");
    let (status, answer) = engine.call("POST", &cancel, "").await;
    assert_eq!(status, 500, "{answer}");
    assert_eq!(engine.instances("SUSPENDED").await, vec![instance.clone()]);

    sqlx::query("DROP TRIGGER refuse_end ON instance_state")
        .execute(&engine.pool)
        .await
        .expect("drop trigger");
    let (status, answer) = engine.call("POST", &cancel, "").await;
    assert_eq!(status, 200, "{answer}");
    engine
        .events_with(&instance, "SUTRA.INSTANCE_CANCELLED")
        .await;
    // Long enough for the refused one to have followed, had it been kept.
    tokio::time::sleep(Duration::from_secs(2)).await;
    let events = engine.events(&instance).await;
    let cancels: Vec<&admin::Stored> = events
        .iter()
        .filter(|e| e.event_type == "SUTRA.INSTANCE_CANCELLED")
        .collect();
    assert_eq!(cancels.len(), 1, "{events:?}");
    engine.running.shutdown().await;
}

/// An instance an older engine failed still holds the number of its last park: the resumed pass
/// repeats the failed pass's numbers, and both are kept.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "docker"]
async fn an_instance_failed_by_an_older_engine_keeps_both_trails() {
    let engine = Engine::boot(&admin::repairable(false), Options::default()).await;
    let instance = engine.park(r#"{"ref":"O"}"#).await;
    let parked: Vec<u8> =
        sqlx::query_scalar("SELECT serialised FROM instance_state WHERE instance_id = $1::uuid")
            .bind(&instance)
            .fetch_one(&engine.pool)
            .await
            .expect("parked snapshot");
    let pool = engine.pool.clone();
    let id = instance.clone();
    fail_and_resume(&engine, &instance, || async move {
        let older = sutra_persistence::snapshot::InstanceSnapshot::mark_failed(
            &parked,
            "SUTRA.TEST.OLDER",
            "",
        )
        .expect("failed snapshot");
        sqlx::query("UPDATE instance_state SET serialised = $2 WHERE instance_id = $1::uuid")
            .bind(&id)
            .bind(older)
            .execute(&pool)
            .await
            .expect("the older engine's snapshot");
    })
    .await;
    let events = engine.events_with(&instance, "INSTANCE_COMPLETED").await;
    both_trails(&events);
    engine.running.shutdown().await;
}

/// A process that waits for a message, takes one gateway more when it says `long`, waits on a
/// timer and ends.
fn two_path_package() -> Vec<u8> {
    let body = r#"<bpmn:serviceTask id="Arm">
      <bpmn:incoming>f1</bpmn:incoming><bpmn:outgoing>f2</bpmn:outgoing>
      <bpmn:dataInputAssociation><bpmn:assignment>
        <bpmn:from>{ref: payload.ref}</bpmn:from><bpmn:to>answer</bpmn:to>
      </bpmn:assignment></bpmn:dataInputAssociation>
    </bpmn:serviceTask>
    <bpmn:sequenceFlow id="f2" sourceRef="Arm" targetRef="Wait"/>
    <bpmn:receiveTask id="Wait">
      <bpmn:extensionElements>
        <q:source channel="more" name="answer"/>
        <q:alias name="key" expression="answer.ref" unique="true"/>
      </bpmn:extensionElements>
      <bpmn:incoming>f2</bpmn:incoming><bpmn:outgoing>f3</bpmn:outgoing>
    </bpmn:receiveTask>
    <bpmn:sequenceFlow id="f3" sourceRef="Wait" targetRef="Path"/>
    <bpmn:exclusiveGateway id="Path" default="short"/>
    <bpmn:sequenceFlow id="long" sourceRef="Path" targetRef="Extra">
      <bpmn:conditionExpression>answer.path = "long"</bpmn:conditionExpression>
    </bpmn:sequenceFlow>
    <bpmn:exclusiveGateway id="Extra"/>
    <bpmn:sequenceFlow id="f4" sourceRef="Extra" targetRef="Settle"/>
    <bpmn:sequenceFlow id="short" sourceRef="Path" targetRef="Settle"/>
    <bpmn:intermediateCatchEvent id="Settle">
      <bpmn:timerEventDefinition><bpmn:timeDuration>PT2S</bpmn:timeDuration></bpmn:timerEventDefinition>
    </bpmn:intermediateCatchEvent>
    <bpmn:sequenceFlow id="f5" sourceRef="Settle" targetRef="End"/>
    <bpmn:endEvent id="End"/>"#;
    admin::package(&admin::Fixture {
        extension: r#"<q:audit events="all"/>
      <q:variables><q:variable name="answer" type="object"/></q:variables>"#,
        start: r#"<q:source channel="go" name="payload"/>"#,
        first: "Arm",
        body,
        channels: &["more"],
        files: &[],
        pool: None,
    })
}

/// The instance's rows are put back to an earlier moment, as a restore does, and it goes another
/// way from there. The pass that takes the message begins from the number the lost one began from,
/// and the last pass repeats numbers the lost history holds: the trail holds all of it, told apart
/// by the attempts.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "docker"]
async fn a_rerun_after_a_restore_keeps_both_histories() {
    const TABLES: [&str; 3] = ["instance_state", "waiting_event", "alias_index"];
    let engine = Engine::boot(&two_path_package(), Options::default()).await;
    let instance = engine.park(r#"{"ref":"R"}"#).await;
    for table in TABLES {
        sqlx::query(&format!(
            "CREATE TABLE saved_{table} AS SELECT * FROM {table}"
        ))
        .execute(&engine.pool)
        .await
        .expect("save");
    }
    let completions = |events: &[admin::Stored]| -> Vec<(i32, Option<String>)> {
        events
            .iter()
            .filter(|e| e.event_type == "INSTANCE_COMPLETED")
            .map(|e| (e.seq, e.attempt.clone()))
            .collect()
    };
    let (status, answer) = engine
        .call("POST", "/channels/more", r#"{"ref":"R","path":"long"}"#)
        .await;
    assert!(status == 200 || status == 202, "{status} {answer}");
    engine.events_with(&instance, "INSTANCE_COMPLETED").await;

    for table in TABLES {
        for sql in [
            format!("DELETE FROM {table}"),
            format!("INSERT INTO {table} SELECT * FROM saved_{table}"),
        ] {
            sqlx::query(&sql)
                .execute(&engine.pool)
                .await
                .expect("restore");
        }
    }
    let (status, answer) = engine
        .call("POST", "/channels/more", r#"{"ref":"R","path":"short"}"#)
        .await;
    assert!(status == 200 || status == 202, "{status} {answer}");

    let mut both = Vec::new();
    for _ in 0..300 {
        both = completions(&engine.events(&instance).await);
        if both.len() == 2 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    let events = engine.events(&instance).await;
    assert_eq!(both.len(), 2, "{events:?}");
    let (lost, rerun) = (&both[0], &both[1]);
    assert!(rerun.0 < lost.0, "the shorter way ends lower: {both:?}");
    assert_ne!(lost.1, rerun.1);
    assert!(
        events.iter().any(|a| {
            a.attempt == rerun.1 && events.iter().any(|b| b.attempt == lost.1 && b.seq == a.seq)
        }),
        "the two passes repeat numbers: {events:?}"
    );
    // Both committed passes from the number the instance waited at are stored.
    let repeated: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM (SELECT attempt_base FROM audit_event \
          WHERE instance_id = $1::uuid AND attempt_base IS NOT NULL \
          GROUP BY attempt_base HAVING count(DISTINCT attempt_id) > 1) AS twice",
    )
    .bind(&instance)
    .fetch_one(engine.audit.as_ref().expect("a SQL audit store"))
    .await
    .expect("attempts");
    assert_eq!(repeated, 1, "{events:?}");
    engine.running.shutdown().await;
}

// ---- what was masked ------------------------------------------------------------------------

const CARD: &str = "4111-RAW";

/// A process that masks `/card` of its start message by a redactor and refuses nothing: its
/// validation quotes the card. It parks at a message wait and ends when `more` arrives.
fn masking_package() -> Vec<u8> {
    let body = r#"<bpmn:serviceTask id="Arm">
      <bpmn:incoming>f1</bpmn:incoming><bpmn:outgoing>f2</bpmn:outgoing>
      <bpmn:dataInputAssociation><bpmn:assignment>
        <bpmn:from>{ref: payload.ref}</bpmn:from><bpmn:to>answer</bpmn:to>
      </bpmn:assignment></bpmn:dataInputAssociation>
    </bpmn:serviceTask>
    <bpmn:sequenceFlow id="f2" sourceRef="Arm" targetRef="Wait"/>
    <bpmn:receiveTask id="Wait">
      <bpmn:extensionElements>
        <q:source channel="more" name="answer"/>
        <q:alias name="key" expression="answer.ref" unique="true"/>
      </bpmn:extensionElements>
      <bpmn:incoming>f2</bpmn:incoming><bpmn:outgoing>f3</bpmn:outgoing>
    </bpmn:receiveTask>
    <bpmn:sequenceFlow id="f3" sourceRef="Wait" targetRef="End"/>
    <bpmn:endEvent id="End"><bpmn:incoming>f3</bpmn:incoming></bpmn:endEvent>"#;
    admin::package(&admin::Fixture {
        extension: r#"<q:audit events="all" capture="payload"/>
      <q:variables><q:variable name="answer" type="object"/></q:variables>"#,
        start: r#"<q:source channel="go" name="payload">
          <q:redactors><q:redactor ref="ids"/></q:redactors>
          <q:validators><q:complexValidator source="card.srl"/></q:validators>
        </q:source><q:onValidation mode="route"/>"#,
        first: "Arm",
        body,
        channels: &["more"],
        files: &[
            ("redactors/ids.hbs", "/card\n"),
            (
                "rules/card.srl",
                "rule \"card\"\nwhen\n  exists(card)\nthen\n  \
                 report(\"TEST.CARD\", \"card\", card);\nend\n",
            ),
        ],
        pool: None,
    })
}

/// The masked entries of the start variable in a record's list.
fn of_the_payload(masked: &serde_json::Value) -> Vec<serde_json::Value> {
    masked
        .as_array()
        .map(|list| {
            list.iter()
                .filter(|item| item["name"] == "payload")
                .cloned()
                .collect()
        })
        .unwrap_or_default()
}

async fn park_and_answer(engine: &Engine) -> String {
    let instance = engine
        .park(&format!(r#"{{"ref":"K-1","card":"{CARD}"}}"#))
        .await;
    let (status, answer) = engine
        .call("POST", "/channels/more", r#"{"ref":"K-1"}"#)
        .await;
    assert!(status == 200 || status == 202, "{status} {answer}");
    instance
}

/// An instance that takes two messages under one source name, the first masked by a redactor and
/// the second not, and then stays parked on a timer.
fn two_message_package() -> Vec<u8> {
    let body = r#"<bpmn:receiveTask id="First">
      <bpmn:extensionElements>
        <q:source channel="first" name="payload">
          <q:redactors><q:redactor ref="ids"/></q:redactors>
        </q:source>
        <q:alias name="one" expression="payload.ref" unique="true"/>
      </bpmn:extensionElements>
      <bpmn:incoming>f1</bpmn:incoming><bpmn:outgoing>f2</bpmn:outgoing>
    </bpmn:receiveTask>
    <bpmn:sequenceFlow id="f2" sourceRef="First" targetRef="Second"/>
    <bpmn:receiveTask id="Second">
      <bpmn:extensionElements>
        <q:source channel="second" name="payload"/>
        <q:alias name="two" expression="payload.ref" unique="true"/>
      </bpmn:extensionElements>
      <bpmn:incoming>f2</bpmn:incoming><bpmn:outgoing>f3</bpmn:outgoing>
    </bpmn:receiveTask>
    <bpmn:sequenceFlow id="f3" sourceRef="Second" targetRef="Hold"/>
    <bpmn:intermediateCatchEvent id="Hold">
      <bpmn:timerEventDefinition><bpmn:timeDuration>PT600S</bpmn:timeDuration></bpmn:timerEventDefinition>
      <bpmn:incoming>f3</bpmn:incoming><bpmn:outgoing>f4</bpmn:outgoing>
    </bpmn:intermediateCatchEvent>
    <bpmn:sequenceFlow id="f4" sourceRef="Hold" targetRef="End"/>
    <bpmn:endEvent id="End"><bpmn:incoming>f4</bpmn:incoming></bpmn:endEvent>"#;
    admin::package(&admin::Fixture {
        extension: r#"<q:audit events="all" capture="payload"/>"#,
        start: r#"<q:source channel="go" name="payload"/>"#,
        first: "First",
        body,
        channels: &["first", "second"],
        files: &[("redactors/ids.hbs", "/card\n")],
        pool: None,
    })
}

/// The masked form of a message goes with the message: once a later one from a source without
/// redactors has replaced it, audit and the instance view show the later one.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "docker"]
async fn the_masked_form_follows_the_message() {
    const SECOND: &str = "5222-SECOND";
    let engine = Engine::boot(&two_message_package(), Options::default()).await;
    let instance = engine.park(r#"{"ref":"K-1"}"#).await;
    for (channel, card) in [("first", CARD), ("second", SECOND)] {
        let (status, answer) = engine
            .call(
                "POST",
                &format!("/channels/{channel}"),
                &format!(r#"{{"ref":"K-1","card":"{card}"}}"#),
            )
            .await;
        assert!(status == 200 || status == 202, "{status} {answer}");
    }

    let mut held = None;
    for _ in 0..200 {
        let (status, history) = engine
            .call("GET", &format!("/admin/instances/{instance}/history"), "")
            .await;
        assert_eq!(status, 200, "{history}");
        held = history["events"]
            .as_array()
            .expect("events")
            .iter()
            .find(|e| e["eventType"] == "NODE_ENTERED" && e["nodeId"] == "Hold")
            .cloned();
        if held.is_some() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    let held = held.expect("the instance reached the timer");
    assert!(held.to_string().contains(SECOND), "{held}");
    assert!(of_the_payload(&held["masked"]).is_empty(), "{held}");

    let (status, answer) = engine
        .call("GET", &format!("/sutra/instances/{instance}"), "")
        .await;
    assert_eq!(status, 200, "{answer}");
    let shown = answer["variables"]["payload"].as_str().expect("payload");
    assert!(shown.contains(SECOND), "{answer}");
    engine.running.shutdown().await;
}

/// The list of what a redactor masked at intake is on the records made after a wait, in the SQL
/// store, in the files and in the history.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "docker"]
async fn the_masked_list_survives_a_wait_and_reaches_every_store() {
    let engine = Engine::boot(&masking_package(), Options::default()).await;
    let instance = park_and_answer(&engine).await;
    engine.events_with(&instance, "INSTANCE_COMPLETED").await;
    let entered: Vec<(String, Option<String>)> = sqlx::query_as(
        "SELECT node_id, masked_json FROM audit_event \
         WHERE instance_id = $1::uuid AND event_type = 'NODE_ENTERED' ORDER BY ordinal",
    )
    .bind(&instance)
    .fetch_all(engine.audit.as_ref().expect("audit database"))
    .await
    .expect("rows");
    let list_at = |node: &str| -> Vec<serde_json::Value> {
        let (_, masked) = entered
            .iter()
            .find(|(id, _)| id == node)
            .unwrap_or_else(|| panic!("no NODE_ENTERED of {node}: {entered:?}"));
        of_the_payload(
            &serde_json::from_str(masked.as_deref().unwrap_or("null")).expect("masked list"),
        )
    };
    let before = list_at("Arm");
    assert_eq!(before.len(), 1, "{entered:?}");
    assert_eq!(before[0]["path"], "/card");
    assert_eq!(before[0]["code"], "SUTRA.REDACT.TEMPLATE");
    assert_eq!(list_at("End"), before, "the same list after the wait");

    let (status, history) = engine
        .call("GET", &format!("/admin/instances/{instance}/history"), "")
        .await;
    assert_eq!(status, 200, "{history}");
    let end = history["events"]
        .as_array()
        .expect("events")
        .iter()
        .find(|e| e["eventType"] == "NODE_ENTERED" && e["nodeId"] == "End")
        .unwrap_or_else(|| panic!("{history}"));
    assert_eq!(of_the_payload(&end["masked"]), before);
    assert!(!history.to_string().contains(CARD), "{history}");
    engine.running.shutdown().await;

    let engine = Engine::boot(
        &masking_package(),
        Options {
            stores: Stores::Files,
            ..Options::default()
        },
    )
    .await;
    park_and_answer(&engine).await;
    assert!(!engine.file_events("INSTANCE_COMPLETED").await.is_empty());
    let lines = engine.file_events("NODE_ENTERED").await;
    let end = lines
        .iter()
        .find(|line| line.to_string().contains(r#""End""#))
        .unwrap_or_else(|| panic!("{lines:?}"));
    assert_eq!(of_the_payload(&end["masked"]), before);
    engine.running.shutdown().await;
}

/// A validation result that quotes a masked field is encrypted at rest, and the inspect answer
/// shows neither the value nor the variables that carry the masking.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "docker"]
async fn a_masked_validation_value_is_encrypted_and_hidden() {
    let engine = Engine::boot(
        &masking_package(),
        Options {
            master_key: Some("masking-master".to_string()),
            ..Options::default()
        },
    )
    .await;
    let instance = engine
        .park(&format!(r#"{{"ref":"K-2","card":"{CARD}"}}"#))
        .await;
    let stored: Vec<u8> =
        sqlx::query_scalar("SELECT serialised FROM instance_state WHERE instance_id = $1::uuid")
            .bind(&instance)
            .fetch_one(&engine.pool)
            .await
            .expect("stored row");
    assert!(
        !stored.windows(CARD.len()).any(|w| w == CARD.as_bytes()),
        "the raw value is in the row"
    );
    let (status, answer) = engine
        .call("GET", &format!("/sutra/instances/{instance}"), "")
        .await;
    assert_eq!(status, 200, "{answer}");
    assert!(!answer.to_string().contains(CARD), "{answer}");
    let variables = answer["variables"].as_object().expect("variables");
    assert!(
        variables.contains_key("validation"),
        "the result is there: {answer}"
    );
    let carriers: Vec<&String> = variables
        .keys()
        .filter(|name| name.ends_with(".redacted") || name.ends_with(".redactions"))
        .collect();
    assert!(carriers.is_empty(), "{carriers:?}");
    engine.running.shutdown().await;
}
