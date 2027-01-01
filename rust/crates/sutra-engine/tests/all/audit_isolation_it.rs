//! Engines that share an audit database: whose rows the sweeps and the shipping act on, against
//! real PostgreSQL. The sweeps run on the plain roles of [`crate::audit_faults_it`].

use std::sync::{Arc, Mutex};
use std::time::Duration;

use sqlx::PgPool;
use sutra_channels::audit_spool::{AuditSpool, AuditSpoolConfig};
use sutra_channels::AuditSink;
use sutra_crypto::KeyProvider;
use sutra_engine::audit_owner::AuditIdentity;
use sutra_engine::audit_sinks::SqlAuditStore;
use sutra_engine::config::ObjectStoreConfig;
use sutra_engine::sweeper::TerminalRetentionSweeper;
use sutra_engine::{serve, DeploymentSourceKind, EngineConfig};
use sutra_persistence::scope::AuditOwner;
use sutra_persistence::stores::{
    AdoptionStep, AuditEventRow, EngineRange, PgAuditAcrossStore, PgAuditEventStore,
    PgSubjectIndexStore, RouteStep, SubjectIndexStore,
};
use uuid::Uuid;

use crate::audit_admin_support::{package, place, waiting, Engine, Fixture, Options};
use crate::audit_faults_it::{
    container_port, databases, engine_database, finished, fresh_database, without_engine,
    Databases, Recordings, HOUR, LIVE, RETIRED,
};

const TWO_HOURS: Duration = Duration::from_secs(2 * 3600);

/// A second engine, with a database of its own, over the audit database of `first`.
async fn second_engine(first: &Databases) -> Databases {
    let (engine, engine_role, identity) = engine_database().await;
    Databases {
        engine,
        engine_role,
        identity,
        audit: first.audit.clone(),
        audit_role: first.audit_role.clone(),
    }
}

/// The engines on the rows of `LIVE`, one for each row.
async fn engines_of_rows(db: &Databases) -> Vec<i64> {
    sqlx::query_scalar("SELECT engine FROM audit_event WHERE deployment_id = $1 ORDER BY id")
        .bind(LIVE)
        .fetch_all(&db.audit)
        .await
        .expect("engines")
}

async fn stored(db: &Databases, instance: Uuid) -> bool {
    sqlx::query_scalar("SELECT EXISTS (SELECT 1 FROM instance_state WHERE instance_id = $1)")
        .bind(instance)
        .fetch_one(&db.engine)
        .await
        .expect("instance")
}

async fn settled(db: &Databases) -> bool {
    let settled: Option<bool> =
        sqlx::query_scalar("SELECT settled_at IS NOT NULL FROM audit_engine WHERE engine = $1")
            .bind(db.owner().key())
            .fetch_optional(&db.audit)
            .await
            .expect("engine");
    settled.unwrap_or(false)
}

async fn run(pool: &PgPool, statement: &str) {
    sqlx::raw_sql(statement)
        .execute(pool)
        .await
        .expect(statement);
}

/// Make every change of a stored audit row fail, and with it the adoption.
async fn refuse_updates(db: &Databases) {
    run(
        &db.audit,
        "CREATE FUNCTION refuse_update() RETURNS trigger LANGUAGE plpgsql AS \
         $$ BEGIN RAISE EXCEPTION 'refused by the test'; END $$; \
         CREATE TRIGGER refuse_update BEFORE UPDATE ON audit_event FOR EACH ROW \
         EXECUTE FUNCTION refuse_update()",
    )
    .await;
}

async fn allow_updates(db: &Databases) {
    run(&db.audit, "DROP TRIGGER refuse_update ON audit_event").await;
}

#[ignore = "docker"]
#[tokio::test]
async fn age_retention_leaves_another_engines_rows() {
    let a = databases().await;
    let b = second_engine(&a).await;
    a.event(LIVE, Uuid::new_v4(), "NODE_LEFT", "{}".into(), TWO_HOURS)
        .await;
    b.event(LIVE, Uuid::new_v4(), "NODE_LEFT", "{}".into(), TWO_HOURS)
        .await;

    assert_eq!(a.audit_sweeper().sweep_once().await, 1);
    assert_eq!(engines_of_rows(&a).await, vec![b.owner().key()]);
}

#[ignore = "docker"]
#[tokio::test]
async fn a_recording_of_an_instance_another_engine_resumed_is_kept() {
    let a = databases().await;
    let b = second_engine(&a).await;
    let recordings = Recordings::new("isolation-resumed");
    let instance = b.park(LIVE).await;
    let (key, payload) = recordings.record("resumed.wav").await;
    b.event(LIVE, instance, "NODE_LEFT", payload.clone(), TWO_HOURS)
        .await;
    b.event(LIVE, instance, "INSTANCE_FAILED", "{}".into(), TWO_HOURS)
        .await;

    a.terminal_sweeper()
        .with_object_stores(recordings.stores())
        .purge_once()
        .await;
    assert!(recordings.holds(&key));
    let amended: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM audit_event WHERE payload_json = $1 AND instance_id = $2",
    )
    .bind(&payload)
    .bind(instance)
    .fetch_one(&a.audit)
    .await
    .expect("event");
    assert_eq!(amended, 1, "the event is as it was");

    sqlx::query(
        "UPDATE instance_state SET terminal_at = now() - interval '2 hours' \
         WHERE instance_id = $1",
    )
    .bind(instance)
    .execute(&b.engine)
    .await
    .expect("finish");
    b.terminal_sweeper()
        .with_object_stores(recordings.stores())
        .purge_once()
        .await;
    assert!(!recordings.holds(&key));
}

#[ignore = "docker"]
#[tokio::test]
async fn the_engines_own_recordings_still_go() {
    let db = databases().await;
    let recordings = Recordings::new("isolation-own");
    let (ended, quiet) = (Uuid::new_v4(), Uuid::new_v4());
    let (ended_key, payload) = recordings.record("ended.wav").await;
    db.event(LIVE, ended, "NODE_LEFT", payload, TWO_HOURS).await;
    db.event(LIVE, ended, "INSTANCE_COMPLETED", "{}".into(), TWO_HOURS)
        .await;
    let (quiet_key, payload) = recordings.record("quiet.wav").await;
    db.event(LIVE, quiet, "NODE_LEFT", payload, TWO_HOURS).await;

    db.terminal_sweeper()
        .with_object_stores(recordings.stores())
        .purge_once()
        .await;
    assert!(!recordings.holds(&ended_key));
    assert!(!recordings.holds(&quiet_key));
}

/// The requests a receiver got: method and path.
type Requests = Arc<Mutex<Vec<String>>>;

/// An object store endpoint that notes every request and answers 204: its URL and its notes.
async fn receiver() -> (String, Requests) {
    let requests = Requests::default();
    let notes = requests.clone();
    let router =
        axum::Router::new().fallback(move |method: axum::http::Method, uri: axum::http::Uri| {
            let notes = notes.clone();
            async move {
                notes
                    .lock()
                    .expect("requests")
                    .push(format!("{method} {}", uri.path()));
                axum::http::StatusCode::NO_CONTENT
            }
        });
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind the receiver");
    let url = format!("http://{}", listener.local_addr().expect("address"));
    tokio::spawn(async move { axum::serve(listener, router).await });
    (url, requests)
}

/// An engine that declares the store `recordings` at `endpoint`, with one parked instance of the
/// subject `caller-7` whose oldest audit event references the recording `file`.
async fn engine_with_a_recording(endpoint: String, file: &str) -> Engine {
    let engine = Engine::boot(
        &waiting("v1"),
        Options {
            master_key: Some("erasure-master".to_string()),
            object_stores: vec![ObjectStoreConfig {
                name: "recordings".to_string(),
                uri: "s3://recordings/calls".to_string(),
                endpoint: Some(endpoint),
                region: "us-east-1".to_string(),
                access_key_ref: Some("receiver-access".to_string()),
                secret_key_ref: Some("receiver-secret".to_string()),
                sealed: false,
                kek_ref: None,
                key_id: "recordings".to_string(),
            }],
            ..Options::default()
        },
    )
    .await;
    let instance = engine.park(r#"{"ref":"R"}"#).await;
    engine.events_with(&instance, "INSTANCE_SUSPENDED").await;
    let payload = serde_json::json!({"media": [{"kind": "media",
        "uri": format!("s3://recordings/calls/{file}"), "sha256": "00"}]});
    let audit = engine.audit.as_ref().expect("a SQL audit store");
    let updated = sqlx::query(
        "UPDATE audit_event SET payload_json = $1 \
          WHERE id = (SELECT min(id) FROM audit_event WHERE instance_id = $2::uuid)",
    )
    .bind(payload.to_string())
    .bind(&instance)
    .execute(audit)
    .await
    .expect("media event");
    assert_eq!(updated.rows_affected(), 1);
    let deployment = engine.active_deployment().await;
    let blind = sutra_crypto::HkdfKeyProvider::new(b"erasure-master")
        .blind_index_key("t1")
        .expect("index key")
        .blind("caller-7");
    PgSubjectIndexStore::new(engine.pool.clone())
        .record(
            &crate::audit_faults_it::dep(&deployment),
            Uuid::parse_str(&instance).expect("uuid"),
            "caller",
            &blind,
        )
        .await
        .expect("subject row");
    engine
}

async fn erase_caller(engine: &Engine) {
    let (status, answer) = engine
        .call(
            "POST",
            "/admin/subjects/erase",
            r#"{"keyId":"t1","subjectName":"caller","value":"caller-7"}"#,
        )
        .await;
    assert_eq!(status, 200, "{answer}");
}

/// Each engine of a process deletes a recording in the store of its own configuration.
#[ignore = "docker"]
#[tokio::test(flavor = "multi_thread")]
async fn two_engines_in_one_process_delete_their_own_recordings() {
    let (endpoint_a, requests_a) = receiver().await;
    let (endpoint_b, requests_b) = receiver().await;
    let a = engine_with_a_recording(endpoint_a, "a.wav").await;
    let b = engine_with_a_recording(endpoint_b, "b.wav").await;
    let seen = |requests: &Requests| requests.lock().expect("requests").clone();

    erase_caller(&a).await;
    assert_eq!(seen(&requests_a), ["DELETE /recordings/calls/a.wav"]);
    assert_eq!(seen(&requests_b), Vec::<String>::new());

    erase_caller(&b).await;
    assert_eq!(seen(&requests_b), ["DELETE /recordings/calls/b.wav"]);
    assert_eq!(seen(&requests_a), ["DELETE /recordings/calls/a.wav"]);

    a.running.shutdown().await;
    b.running.shutdown().await;
}

#[ignore = "docker"]
#[tokio::test]
async fn old_rows_of_an_instance_the_engine_still_has_are_adopted_before_the_purge() {
    let db = databases().await;
    let instance = finished(&db, LIVE, TWO_HOURS).await;
    db.event(LIVE, instance, "NODE_LEFT", "{}".into(), TWO_HOURS)
        .await;
    without_engine(&db).await;

    refuse_updates(&db).await;
    assert_eq!(db.terminal_sweeper().purge_once().await, 0);
    assert!(stored(&db, instance).await, "the proof stays");
    assert_eq!(engines_of_rows(&db).await, vec![0]);

    allow_updates(&db).await;
    assert_eq!(db.terminal_sweeper().purge_once().await, 1);
    assert!(!stored(&db, instance).await);
    assert_eq!(engines_of_rows(&db).await, vec![db.owner().key()]);
}

#[ignore = "docker"]
#[tokio::test]
async fn rows_without_an_engine_are_never_swept() {
    let db = databases().await;
    let recordings = Recordings::new("isolation-unowned");
    let purged = Uuid::new_v4();
    let (key, payload) = recordings.record("unowned.wav").await;
    db.event(LIVE, purged, "NODE_LEFT", payload, TWO_HOURS)
        .await;
    db.event(LIVE, purged, "INSTANCE_COMPLETED", "{}".into(), TWO_HOURS)
        .await;
    without_engine(&db).await;

    db.terminal_sweeper()
        .with_object_stores(recordings.stores())
        .purge_once()
        .await;
    assert!(recordings.holds(&key));
    assert_eq!(db.audit_sweeper().sweep_once().await, 0);
    assert_eq!(engines_of_rows(&db).await, vec![0, 0]);
}

#[ignore = "docker"]
#[tokio::test]
async fn old_rows_of_a_purged_instance_with_a_subject_are_adopted() {
    let db = databases().await;
    let purged = Uuid::new_v4();
    sqlx::query(
        "INSERT INTO subject_index (deployment_id, instance_id, subject_name, blind_value, live) \
         VALUES ($1, $2, 'holder', 'blind', FALSE)",
    )
    .bind(LIVE)
    .bind(purged)
    .execute(&db.engine)
    .await
    .expect("subject row");
    db.event(LIVE, purged, "NODE_LEFT", "{}".into(), Duration::ZERO)
        .await;
    without_engine(&db).await;

    db.terminal_sweeper().purge_once().await;
    assert_eq!(engines_of_rows(&db).await, vec![db.owner().key()]);
}

#[ignore = "docker"]
#[tokio::test]
async fn a_settled_engine_pages_its_instances_no_more() {
    let db = databases().await;
    let instance = db.park(LIVE).await;
    db.event(LIVE, instance, "NODE_LEFT", "{}".into(), Duration::ZERO)
        .await;
    without_engine(&db).await;

    refuse_updates(&db).await;
    db.terminal_sweeper().purge_once().await;
    assert!(!settled(&db).await, "a failed pass");

    allow_updates(&db).await;
    db.terminal_sweeper().purge_once().await;
    assert!(settled(&db).await);
    assert_eq!(engines_of_rows(&db).await, vec![db.owner().key()]);

    without_engine(&db).await;
    db.terminal_sweeper().purge_once().await;
    assert_eq!(engines_of_rows(&db).await, vec![0], "not paged again");

    run(
        &db.audit,
        "INSERT INTO audit_older_writer (login, client) VALUES ('older', 'elsewhere')",
    )
    .await;
    db.terminal_sweeper().purge_once().await;
    assert_eq!(engines_of_rows(&db).await, vec![db.owner().key()]);
}

/// One record of `instance`, as the shipper hands it over.
fn record(instance: Uuid) -> sutra_channels::SpoolRecord {
    sutra_channels::SpoolRecord {
        n: 1,
        reference: None,
        event: sutra_channels::AuditEvent {
            sink: "sql".into(),
            deployment_id: LIVE.into(),
            instance_id: instance.to_string(),
            seq: 1,
            at: "2026-07-19T12:00:00Z".into(),
            event_type: "NODE_ENTERED".into(),
            payload_json: "{}".into(),
            ..Default::default()
        },
    }
}

#[ignore = "docker"]
#[tokio::test]
async fn a_batch_waits_while_the_engine_is_not_known() {
    let db = databases().await;
    let role: String = sqlx::query_scalar("SELECT current_user::text")
        .fetch_one(&db.engine_role)
        .await
        .expect("role");
    run(
        &db.engine,
        &format!(
            "REVOKE ALL ON engine_identity FROM {role}; \
             REVOKE EXECUTE ON FUNCTION pg_control_system() FROM PUBLIC"
        ),
    )
    .await;
    let store = SqlAuditStore::new(db.audit_identity());
    let records = [record(Uuid::new_v4())];

    store
        .ship("spool-waits", &records)
        .await
        .expect_err("the engine is not known");
    assert_eq!(db.rows(LIVE).await, 0);

    run(
        &db.engine,
        &format!(
            "GRANT SELECT, INSERT, UPDATE ON engine_identity TO {role}; \
             GRANT EXECUTE ON FUNCTION pg_control_system() TO PUBLIC"
        ),
    )
    .await;
    store.ship("spool-waits", &records).await.expect("shipped");
    assert_eq!(engines_of_rows(&db).await, vec![db.owner().key()]);
}

#[ignore = "docker"]
#[tokio::test]
async fn another_replica_of_the_engine_sweeps_the_same_rows() {
    let db = databases().await;
    let first = db.audit_identity();
    let second = db.audit_identity();
    assert_eq!(
        first.owner().await.expect("first").key(),
        second.owner().await.expect("second").key()
    );
    SqlAuditStore::new(first)
        .ship("spool-replica", &[record(Uuid::new_v4())])
        .await
        .expect("shipped");
    sqlx::query("UPDATE audit_event SET at = now() - interval '2 hours'")
        .execute(&db.audit)
        .await
        .expect("age the row");

    // The sweeper has an identity of its own, as another replica has.
    assert_eq!(db.audit_sweeper().sweep_once().await, 1);
    assert_eq!(db.rows(LIVE).await, 0);
}

/// What a subscriber wrote.
#[derive(Clone, Default)]
struct Captured(Arc<Mutex<Vec<u8>>>);

impl std::io::Write for Captured {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        self.0.lock().expect("log").extend_from_slice(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

#[ignore = "docker"]
#[tokio::test]
async fn an_engine_without_rights_on_the_table_uses_the_server_identity() {
    let db = databases().await;
    // Every script is applied here, the native ones too. Other tests of this binary name the
    // migration folders in the environment of the whole process, so the engine started below may
    // run its migrations as the role: it then finds nothing left to apply.
    let (engine, engine_db) = fresh_database(&["core", "deploy", "../native"]).await;
    let role = format!("unnamed_{}", std::process::id());
    run(
        &engine,
        &format!(
            "CREATE ROLE {role} LOGIN PASSWORD 'app' NOBYPASSRLS; \
             GRANT USAGE, CREATE ON SCHEMA public TO {role}; \
             GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA public TO {role}; \
             REVOKE ALL ON engine_identity FROM {role}"
        ),
    )
    .await;
    let url = format!(
        "postgres://{role}:app@127.0.0.1:{}/{engine_db}",
        container_port()
    );
    let pool = PgPool::connect(&url).await.expect("pool");
    let server: String = sqlx::query_scalar(
        "SELECT system_identifier::text || ':' || \
         (SELECT oid::text FROM pg_database WHERE datname = current_database()) \
         FROM pg_control_system()",
    )
    .fetch_one(&engine)
    .await
    .expect("identity");

    let log = Captured::default();
    let writer = log.clone();
    let subscriber = tracing_subscriber::fmt()
        .with_ansi(false)
        .with_writer(move || writer.clone())
        .finish();
    let guard = tracing::subscriber::set_default(subscriber);
    let identity = AuditIdentity::new(pool.clone(), db.audit_role.clone());
    for _ in 0..2 {
        let owner = identity.owner().await.expect("owner");
        assert_eq!(owner.key(), AuditOwner::of(&server).key());
    }
    drop(guard);
    let log = String::from_utf8(log.0.lock().expect("log").clone()).expect("utf-8");
    assert_eq!(
        log.matches("grant SELECT, INSERT and UPDATE").count(),
        1,
        "{log}"
    );

    run(
        &engine,
        "REVOKE EXECUTE ON FUNCTION pg_control_system() FROM PUBLIC",
    )
    .await;
    // A new audit database, reached by its owner: the start fails before anything uses it.
    let (_audit, audit_db) = fresh_database(&["audit"]).await;
    let mut audit = crate::audit_admin_support::audit_config();
    audit.sql.url = Some(format!(
        "postgres://postgres:postgres@127.0.0.1:{}/{audit_db}",
        container_port()
    ));
    let started = serve(EngineConfig {
        deployment_source: DeploymentSourceKind::Dir,
        crypto_master_key: None,
        crypto_envelope: Default::default(),
        incident_sql: false,
        deployments_dir: Some(
            std::env::temp_dir().join(format!("sutra-isolation-{}", Uuid::new_v4())),
        ),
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
        instance_retention: sutra_engine::sweeper::TerminalRetentionConfig {
            retention: HOUR,
            interval: HOUR,
        },
        external_task: Default::default(),
        audit,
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
    .await;
    let error = match started {
        Ok(_) => panic!("the engine started"),
        Err(e) => e.to_string(),
    };
    assert!(error.contains("SUTRA.AUDIT.ENGINE_UNKNOWN"), "{error}");
}

// ---- rows without an engine: the setting, the warnings and the routes ------------------------

/// What the test's runtime logs from here to the drop of the guard.
fn capture() -> (Captured, tracing::subscriber::DefaultGuard) {
    let log = Captured::default();
    let writer = log.clone();
    let subscriber = tracing_subscriber::fmt()
        .with_ansi(false)
        .with_writer(move || writer.clone())
        .finish();
    (log, tracing::subscriber::set_default(subscriber))
}

impl Captured {
    fn text(&self) -> String {
        String::from_utf8(self.0.lock().expect("log").clone()).expect("utf-8")
    }

    fn count(&self, code: &str) -> usize {
        self.text().matches(code).count()
    }
}

/// A terminal sweeper that attends to the rows without an engine, with a spool that ships into the
/// SQL store.
struct Adopting {
    sweeper: TerminalRetentionSweeper,
    _spool: AuditSpool,
    _shipper: sutra_channels::ShipperHandle,
}

fn adopting(db: &Databases, setting: bool) -> Adopting {
    let spool = AuditSpool::open(AuditSpoolConfig {
        dir: std::env::temp_dir().join(format!("sutra-isolation-spool-{}", Uuid::new_v4())),
        sync_linger: Duration::ZERO,
        sinks: ["sql".to_string()].into_iter().collect(),
        ..AuditSpoolConfig::default()
    })
    .expect("spool");
    let shipper = sutra_channels::spawn_audit_shipper(
        &tokio::runtime::Handle::current(),
        &spool,
        Arc::new(SqlAuditStore::new(db.audit_identity())),
        crate::audit_admin_support::audit_config().spool.shipper,
    );
    let sweeper = db.terminal_sweeper().with_unowned_adoption(
        spool.sender(),
        vec!["sql".to_string()],
        setting,
        Some(HOUR),
    );
    Adopting {
        sweeper,
        _spool: spool,
        _shipper: shipper,
    }
}

/// `count` rows without an engine in `deployment`, two hours old, as an older version wrote them.
async fn older_rows(audit: &PgPool, deployment: &str, instance: Uuid, count: i32) {
    sqlx::query(
        "INSERT INTO audit_event (deployment_id, instance_id, seq, at, event_type, payload_json) \
         SELECT $1, $2, i, now() - interval '2 hours', 'NODE_LEFT', '{}' \
           FROM generate_series(1, $3) AS i",
    )
    .bind(deployment)
    .bind(instance)
    .bind(count)
    .execute(audit)
    .await
    .expect("older rows");
}

/// The note of an older writer, made `hours` older.
async fn age_older_writer(audit: &PgPool, hours: i32) {
    sqlx::query(
        "UPDATE audit_older_writer SET last_written_at = now() - make_interval(hours => $1)",
    )
    .bind(hours)
    .execute(audit)
    .await
    .expect("age the note");
}

async fn rows_of(audit: &PgPool, engine: i64) -> i64 {
    sqlx::query_scalar(
        "SELECT COUNT(*) FROM audit_event \
          WHERE engine = $1 AND event_type NOT LIKE 'SUTRA.AUDIT.%'",
    )
    .bind(engine)
    .fetch_one(audit)
    .await
    .expect("rows")
}

/// The details of the events of `event_type`, once `count` of them have been shipped.
async fn events_of(audit: &PgPool, event_type: &str, count: usize) -> Vec<serde_json::Value> {
    let mut found: Vec<String> = Vec::new();
    for _ in 0..200 {
        found = sqlx::query_scalar(
            "SELECT diagnostic_json FROM audit_event WHERE event_type = $1 ORDER BY id",
        )
        .bind(event_type)
        .fetch_all(audit)
        .await
        .expect("events");
        if found.len() >= count {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert_eq!(found.len(), count, "{event_type}");
    found
        .iter()
        .map(|detail| serde_json::from_str(detail).expect("detail"))
        .collect()
}

/// An engine database that had another server identity before: the name `former` is a former one.
async fn moved(engine: &PgPool, former: &str) {
    sqlx::query(
        "INSERT INTO engine_identity (engine_database, server_identity, left_at) \
         VALUES ($1, $1, now())",
    )
    .bind(former)
    .execute(engine)
    .await
    .expect("former identity");
}

/// One row of the engine named `engine` in `LIVE`.
async fn row_of(audit: &PgPool, engine: &str, instance: Uuid, payload: &str) {
    PgAuditEventStore::new(audit.clone(), AuditOwner::of(engine))
        .insert(&AuditEventRow {
            deployment: crate::audit_faults_it::dep(LIVE),
            instance_id: Some(instance),
            seq: 1,
            at: time::OffsetDateTime::now_utc() - TWO_HOURS,
            event_type: "NODE_LEFT".to_owned(),
            node_id: None,
            diagnostic_code: None,
            diagnostic_json: None,
            payload_json: payload.to_owned(),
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
        .expect("row");
}

/// Enter `name` as an engine that was last seen `days` ago.
async fn entered(audit: &PgPool, name: &str, days: i32) {
    sqlx::query_scalar::<_, bool>("SELECT audit_engine_seen($1, $2, NULL)")
        .bind(AuditOwner::of(name).key())
        .bind(name)
        .fetch_one(audit)
        .await
        .expect("enter");
    sqlx::query(
        "UPDATE audit_engine SET last_seen_at = now() - make_interval(days => $2) \
         WHERE engine = $1",
    )
    .bind(AuditOwner::of(name).key())
    .bind(days)
    .execute(audit)
    .await
    .expect("last seen");
}

/// A running engine over an engine database that had the name `former`, and its audit database.
struct Routed {
    engine: Engine,
    audit: PgPool,
}

const FORMER: &str = "1:1";

async fn routed() -> Routed {
    let (engine_pool, engine_url) =
        crate::audit_admin_support::database(&["shipped/core", "shipped/deploy", "native"]).await;
    moved(&engine_pool, FORMER).await;
    let (audit, audit_url) = crate::audit_admin_support::database(&["shipped/audit"]).await;
    let engine = Engine::boot_over(
        &[],
        Options {
            audit_url: Some(audit_url),
            ..Options::default()
        },
        engine_pool,
        engine_url,
    )
    .await;
    Routed { engine, audit }
}

impl Routed {
    async fn post(&self, route: &str, body: serde_json::Value) -> (u16, serde_json::Value) {
        self.engine
            .call(
                "POST",
                &format!("/admin/audit/engines/{route}"),
                &body.to_string(),
            )
            .await
    }

    async fn own_name(&self) -> String {
        sqlx::query_scalar("SELECT engine_database FROM engine_identity WHERE left_at IS NULL")
            .fetch_one(&self.engine.pool)
            .await
            .expect("name")
    }
}

#[ignore = "docker"]
#[tokio::test]
async fn an_engine_starts_with_rows_without_an_engine() {
    let (audit, audit_url) = crate::audit_admin_support::database(&["shipped/audit"]).await;
    let instance = Uuid::new_v4();
    older_rows(&audit, LIVE, instance, 3).await;
    let (log, guard) = capture();
    let (engine_pool, engine_url) =
        crate::audit_admin_support::database(&["shipped/core", "shipped/deploy", "native"]).await;
    let engine = Engine::boot_over(
        &[],
        Options {
            audit_url: Some(audit_url),
            ..Options::default()
        },
        engine_pool,
        engine_url,
    )
    .await;

    let (status, _) = engine.call("GET", "/sutra/health/ready", "").await;
    assert_eq!(status, 200);
    for _ in 0..200 {
        if log.count("SUTRA.AUDIT.ROWS_WITHOUT_ENGINE") > 0 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    drop(guard);
    let text = log.text();
    assert_eq!(log.count("SUTRA.AUDIT.ROWS_WITHOUT_ENGINE"), 1, "{text}");
    assert!(text.contains("records=3 deployments=1"), "{text}");
    assert!(text.contains("sutra.audit.sql.adopt-unowned"), "{text}");
    let (_, history) = engine
        .call("GET", &format!("/admin/instances/{instance}/history"), "")
        .await;
    assert!(
        history["events"].as_array().is_none_or(Vec::is_empty),
        "{history}"
    );

    let db = databases().await;
    db.event(LIVE, Uuid::new_v4(), "NODE_LEFT", "{}".into(), TWO_HOURS)
        .await;
    without_engine(&db).await;
    assert_eq!(db.audit_sweeper().sweep_once().await, 0);

    moved(&db.engine, FORMER).await;
    row_of(&db.audit, FORMER, Uuid::new_v4(), "{}").await;
    let (log, _guard) = capture();
    adopting(&db, false).sweeper.warn_unattended_once().await;
    assert_eq!(log.count("SUTRA.AUDIT.ENGINE_MOVED"), 1, "{}", log.text());
}

#[ignore = "docker"]
#[tokio::test]
async fn the_setting_adopts_once_and_says_so() {
    let db = databases().await;
    let own = db.owner().key();
    let instance = Uuid::new_v4();
    older_rows(&db.audit, LIVE, instance, 5000).await;
    age_older_writer(&db.audit, 2).await;
    let (log, _guard) = capture();
    let (on, off) = (adopting(&db, true), adopting(&db, false));

    assert!(!on.sweeper.adopt_unowned_once().await);
    assert_eq!(rows_of(&db.audit, own).await, 5000);
    let events = events_of(&db.audit, "SUTRA.AUDIT.ROWS_ADOPTED", 1).await;
    assert_eq!(events[0]["records"], 5000, "{}", events[0]);
    assert_eq!(events[0]["deployments"], serde_json::json!([LIVE]));
    assert_eq!(events[0]["pastRetention"], 5000);
    assert_eq!(events[0]["origin"], "sutra.audit.sql.adopt-unowned");
    assert_eq!(log.count("SUTRA.AUDIT.ADOPTION_SETTING_UNUSED"), 0);

    assert!(!on.sweeper.adopt_unowned_once().await);
    assert_eq!(log.count("SUTRA.AUDIT.ADOPTION_SETTING_UNUSED"), 1);

    older_rows(&db.audit, LIVE, Uuid::new_v4(), 3).await;
    age_older_writer(&db.audit, 3).await;
    assert!(!on.sweeper.adopt_unowned_once().await);
    assert_eq!(rows_of(&db.audit, 0).await, 3, "rows that came later stay");

    assert!(!off.sweeper.adopt_unowned_once().await);
    assert!(!on.sweeper.adopt_unowned_once().await);
    assert_eq!(rows_of(&db.audit, own).await, 5003);
    let events = events_of(&db.audit, "SUTRA.AUDIT.ROWS_ADOPTED", 2).await;
    assert_eq!(events[1]["records"], 3, "{}", events[1]);

    assert_eq!(db.audit_sweeper().sweep_once().await, 5003);
}

/// Two engines that both lead: one is still reporting an adoption when the other one looks.
#[ignore = "docker"]
#[tokio::test]
async fn two_leaders_report_an_adoption_once() {
    const HELD: &str = "hashtextextended('held_report', 0)";
    let mut db = databases().await;
    // The held report and a shipper that enters the engine each keep a connection of the audit
    // pool; without more of them the second sweeper would only get one after the release.
    db.audit_role = sqlx::postgres::PgPoolOptions::new()
        .max_connections(8)
        .connect_with((*db.audit_role.connect_options()).clone())
        .await
        .expect("a wider audit pool");
    older_rows(&db.audit, LIVE, Uuid::new_v4(), 10).await;
    age_older_writer(&db.audit, 2).await;
    let (one, two) = (adopting(&db, true), adopting(&db, true));
    // Both have entered the engine before one of them holds its entry.
    one.sweeper.warn_unattended_once().await;
    two.sweeper.warn_unattended_once().await;
    run(
        &db.audit,
        &format!(
            "CREATE FUNCTION hold_report() RETURNS trigger LANGUAGE plpgsql AS \
             $$ BEGIN PERFORM pg_advisory_xact_lock({HELD}); RETURN NEW; END $$; \
             CREATE TRIGGER hold_report BEFORE UPDATE OF adopted_rows_reported ON audit_engine \
             FOR EACH ROW EXECUTE FUNCTION hold_report()"
        ),
    )
    .await;
    let mut holder = db.audit.acquire().await.expect("holder");
    sqlx::query(&format!("SELECT pg_advisory_lock({HELD})"))
        .execute(&mut *holder)
        .await
        .expect("hold");

    let first = one.sweeper.adopt_unowned_once();
    tokio::pin!(first);
    let waits = async {
        loop {
            let waiting: bool = sqlx::query_scalar(
                "SELECT EXISTS (SELECT 1 FROM pg_locks WHERE locktype = 'advisory' \
                   AND NOT granted AND database = (SELECT oid FROM pg_database \
                                                    WHERE datname = current_database()))",
            )
            .fetch_one(&db.audit)
            .await
            .expect("locks");
            if waiting {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    };
    tokio::select! {
        _ = &mut first => panic!("the first report did not wait"),
        waited = tokio::time::timeout(Duration::from_secs(30), waits) => {
            waited.expect("the first report waits");
        }
    }
    // The second runs to its end, or as far as the held entry lets it.
    let second = two.sweeper.adopt_unowned_once();
    tokio::pin!(second);
    let ended = tokio::time::timeout(Duration::from_secs(5), &mut second).await;
    sqlx::query(&format!("SELECT pg_advisory_unlock({HELD})"))
        .execute(&mut *holder)
        .await
        .expect("free");
    first.await;
    if ended.is_err() {
        second.await;
    }

    // What the second appended, if anything, has been shipped by now.
    tokio::time::sleep(Duration::from_secs(2)).await;
    let events = events_of(&db.audit, "SUTRA.AUDIT.ROWS_ADOPTED", 1).await;
    assert_eq!(events[0]["records"], 10, "{}", events[0]);
}

#[ignore = "docker"]
#[tokio::test]
async fn an_empty_installation_needs_no_setting() {
    let db = databases().await;
    let (log, _guard) = capture();
    let engine = adopting(&db, false);
    assert!(!engine.sweeper.adopt_unowned_once().await);
    engine.sweeper.warn_unattended_once().await;
    assert_eq!(log.count("SUTRA.AUDIT."), 0, "{}", log.text());
}

#[ignore = "docker"]
#[tokio::test]
async fn no_adoption_while_an_older_engine_writes() {
    let db = databases().await;
    let own = db.owner().key();
    older_rows(&db.audit, LIVE, Uuid::new_v4(), 4).await;
    let engine = adopting(&db, true);
    let (log, _guard) = capture();

    assert!(engine.sweeper.adopt_unowned_once().await);
    assert!(engine.sweeper.adopt_unowned_once().await);
    let text = log.text();
    assert_eq!(log.count("SUTRA.AUDIT.ADOPTION_REFUSED"), 1, "{text}");
    assert!(text.contains("login postgres, from "), "{text}");
    assert!(text.contains("without a restart"), "{text}");
    assert_eq!(rows_of(&db.audit, 0).await, 4);

    age_older_writer(&db.audit, 3).await;
    assert!(!engine.sweeper.adopt_unowned_once().await);
    assert_eq!(rows_of(&db.audit, own).await, 4);

    // A write between two batches stops the adoption.
    older_rows(&db.audit, RETIRED, Uuid::new_v4(), 4).await;
    age_older_writer(&db.audit, 3).await;
    let across = PgAuditAcrossStore::new(db.audit_role.clone(), db.owner(), Vec::new());
    assert_eq!(
        across.adopt_unowned_batch(1).await.expect("batch"),
        AdoptionStep::Adopted(1)
    );
    older_rows(&db.audit, RETIRED, Uuid::new_v4(), 1).await;
    assert!(matches!(
        across.adopt_unowned_batch(1).await.expect("batch"),
        AdoptionStep::Refused(_)
    ));
    assert_eq!(rows_of(&db.audit, 0).await, 4);
}

#[ignore = "docker"]
#[tokio::test]
async fn no_adoption_before_the_other_engine_has_settled() {
    let a = databases().await;
    let b = second_engine(&a).await;
    a.audit_identity().owner().await.expect("a");
    b.audit_identity().owner().await.expect("b");
    a.event(
        LIVE,
        Uuid::new_v4(),
        "NODE_LEFT",
        "{}".into(),
        Duration::ZERO,
    )
    .await;
    let of_b = b.park(LIVE).await;
    older_rows(&a.audit, LIVE, of_b, 2).await;
    older_rows(&a.audit, LIVE, Uuid::new_v4(), 3).await;
    older_rows(&a.audit, RETIRED, Uuid::new_v4(), 4).await;
    for statement in [
        "DELETE FROM audit_deployment WHERE deployment_id = $1 AND engine = 0",
        "INSERT INTO audit_deployment (deployment_id, engine) VALUES ($1, $2)",
    ] {
        let mut query = sqlx::query(statement).bind(RETIRED);
        if statement.starts_with("INSERT") {
            query = query.bind(b.owner().key());
        }
        query.execute(&a.audit).await.expect(statement);
    }
    age_older_writer(&a.audit, 3).await;
    let engine = adopting(&a, true);
    let (log, _guard) = capture();

    assert!(engine.sweeper.adopt_unowned_once().await);
    let refusal = format!("The engine {} has not finished", b.identity);
    assert!(log.text().contains(&refusal), "{}", log.text());

    b.terminal_sweeper().purge_once().await;
    assert_eq!(rows_of(&a.audit, b.owner().key()).await, 2);
    assert!(!engine.sweeper.adopt_unowned_once().await);
    assert_eq!(rows_of(&a.audit, a.owner().key()).await, 4);
    assert_eq!(rows_of(&a.audit, 0).await, 4, "left to the other engine");
}

#[ignore = "docker"]
#[tokio::test]
async fn an_adoption_stopped_half_way_goes_on() {
    let db = databases().await;
    older_rows(&db.audit, LIVE, Uuid::new_v4(), 30).await;
    age_older_writer(&db.audit, 3).await;
    let owner = db.audit_identity().owner().await.expect("owner");
    let across = PgAuditAcrossStore::new(db.audit_role.clone(), owner, Vec::new());
    assert_eq!(
        across.adopt_unowned_batch(10).await.expect("batch"),
        AdoptionStep::Adopted(10)
    );

    let engine = adopting(&db, true);
    assert!(!engine.sweeper.adopt_unowned_once().await);
    let events = events_of(&db.audit, "SUTRA.AUDIT.ROWS_ADOPTED", 1).await;
    assert_eq!(events[0]["records"], 30, "{}", events[0]);
}

#[ignore = "docker"]
#[tokio::test]
async fn a_former_name_is_adopted_by_the_route() {
    let routed = routed().await;
    let instance = Uuid::new_v4();
    row_of(&routed.audit, FORMER, instance, "{}").await;
    sqlx::query("SELECT audit_mark_erased($1, ARRAY[$2::bigint])")
        .bind(instance)
        .bind(AuditOwner::of(FORMER).key())
        .execute(&routed.audit)
        .await
        .expect("mark");
    entered(&routed.audit, "another", 40).await;
    let adopt = |dry_run: bool| serde_json::json!({ "from": FORMER, "dryRun": dry_run });

    let (status, _) = routed
        .post(
            "adopt",
            serde_json::json!({ "from": "another", "dryRun": true }),
        )
        .await;
    assert_eq!(status, 400);
    entered(&routed.audit, FORMER, 0).await;
    let (status, answer) = routed.post("adopt", adopt(false)).await;
    assert_eq!(status, 409, "{answer}");
    assert_eq!(answer["code"], "SUTRA.ADMIN.AUDIT.ENGINE_IN_USE");

    entered(&routed.audit, FORMER, 2).await;
    let (status, answer) = routed.post("adopt", adopt(true)).await;
    assert_eq!((status, &answer["records"]), (200, &1.into()), "{answer}");
    assert_eq!(answer["complete"], false);
    let (status, answer) = routed.post("adopt", adopt(false)).await;
    assert_eq!((status, &answer["records"]), (200, &1.into()), "{answer}");
    assert_eq!(answer["complete"], true);

    let own = AuditOwner::of(&routed.own_name().await).key();
    assert_eq!(rows_of(&routed.audit, own).await, 1);
    let marked: bool = sqlx::query_scalar("SELECT audit_is_erased($1, $2)")
        .bind(instance)
        .bind(own)
        .fetch_one(&routed.audit)
        .await
        .expect("mark");
    assert!(marked);
    let (status, list) = routed.engine.call("GET", "/admin/audit/engines", "").await;
    assert_eq!(status, 200, "{list}");
    assert!(
        list["engines"]
            .as_array()
            .expect("engines")
            .iter()
            .any(|e| e["self"] == true),
        "{list}"
    );
    assert_eq!(list["adoption"]["setting"], false, "{list}");
}

#[ignore = "docker"]
#[tokio::test]
async fn a_removal_keeps_the_events_of_recordings() {
    let routed = routed().await;
    entered(&routed.audit, "gone", 40).await;
    row_of(&routed.audit, "gone", Uuid::new_v4(), "{}").await;
    row_of(
        &routed.audit,
        "gone",
        Uuid::new_v4(),
        r#"{"media":[{"store":"s","key":"k"}]}"#,
    )
    .await;
    let remove = |dry_run: bool| serde_json::json!({ "from": "gone", "dryRun": dry_run });

    for dry_run in [true, false] {
        let (status, answer) = routed.post("remove", remove(dry_run)).await;
        assert_eq!(status, 200, "{answer}");
        assert_eq!(answer["records"], 1, "{answer}");
        assert_eq!(answer["mediaKept"], 1, "{answer}");
        assert_eq!(answer["complete"], false, "{answer}");
    }
    assert_eq!(
        rows_of(&routed.audit, AuditOwner::of("gone").key()).await,
        1
    );
    let events = events_of(&routed.audit, "SUTRA.AUDIT.ROWS_REMOVED", 1).await;
    assert_eq!(events[0]["by"], "api-key", "{}", events[0]);
}

#[ignore = "docker"]
#[tokio::test]
async fn the_rows_of_a_running_engine_cannot_be_removed() {
    let routed = routed().await;
    let remove = |from: serde_json::Value| serde_json::json!({ "from": from, "dryRun": false });
    let own = routed.own_name().await;
    let (status, answer) = routed.post("remove", remove(own.into())).await;
    assert_eq!(status, 409, "{answer}");
    assert_eq!(answer["code"], "SUTRA.ADMIN.AUDIT.ENGINE_IN_USE");

    entered(&routed.audit, "lately", 2).await;
    row_of(&routed.audit, "lately", Uuid::new_v4(), "{}").await;
    let (status, answer) = routed.post("remove", remove("lately".into())).await;
    assert_eq!(status, 409, "{answer}");

    older_rows(&routed.audit, LIVE, Uuid::new_v4(), 1).await;
    let (status, answer) = routed.post("remove", remove(serde_json::Value::Null)).await;
    assert_eq!(status, 409, "{answer}");

    // It comes back between two batches.
    entered(&routed.audit, "back", 40).await;
    for _ in 0..2 {
        row_of(&routed.audit, "back", Uuid::new_v4(), "{}").await;
    }
    let across = PgAuditAcrossStore::new(routed.audit.clone(), AuditOwner::of("x"), Vec::new());
    let range = EngineRange {
        engine: AuditOwner::of("back").key(),
        deployment: None,
        before: None,
    };
    assert!(matches!(
        across.remove_batch(&range, 1).await.expect("batch"),
        RouteStep::Changed { rows: 1, .. }
    ));
    entered(&routed.audit, "back", 0).await;
    assert!(matches!(
        across.remove_batch(&range, 1).await.expect("batch"),
        RouteStep::InUse(_)
    ));
    assert_eq!(
        rows_of(&routed.audit, AuditOwner::of("back").key()).await,
        1
    );
}

/// [`waiting`], its channel drawing from the capacity pool `lines`.
fn pooled(version: &str) -> Vec<u8> {
    let body = r#"<bpmn:intermediateCatchEvent id="Wait" name="VERSION">
      <bpmn:timerEventDefinition><bpmn:timeDuration>PT600S</bpmn:timeDuration></bpmn:timerEventDefinition>
      <bpmn:incoming>f1</bpmn:incoming>
      <bpmn:outgoing>f2</bpmn:outgoing>
    </bpmn:intermediateCatchEvent>
    <bpmn:sequenceFlow id="f2" sourceRef="Wait" targetRef="End"/>
    <bpmn:endEvent id="End"><bpmn:incoming>f2</bpmn:incoming></bpmn:endEvent>"#
        .replace("VERSION", version);
    package(&Fixture {
        extension: "<q:audit/>",
        start: r#"<q:source channel="go"/>"#,
        first: "Wait",
        body: &body,
        channels: &[],
        files: &[],
        pool: Some("lines"),
    })
}

/// Replace the archive and wait until the new one is active. Nothing is parked on the earlier one,
/// so it may be retired before it is ever seen draining.
async fn replaced(engine: &Engine, archive: &[u8]) {
    let earlier = engine.active_deployment().await;
    place(&engine.deployments, archive);
    for _ in 0..200 {
        if engine.active_deployment().await != earlier {
            return;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    panic!("the new package did not become active");
}

async fn pool_rows(engine: &Engine) -> i64 {
    sqlx::query_scalar("SELECT count(*) FROM capacity_pool")
        .fetch_one(&engine.pool)
        .await
        .expect("pools")
}

/// Each engine of a process plans against its own declared pools and counts their slots in its
/// own database, whichever started last.
#[ignore = "docker"]
#[tokio::test]
async fn two_engines_in_one_process_keep_their_own_capacity_pools() {
    let first = Engine::boot(
        &pooled("v1"),
        Options {
            capacity_pools: vec![sutra_channels::CapacityPool::new("lines", 1)],
            ..Options::default()
        },
    )
    .await;
    let second = Engine::boot(&waiting("v1"), Options::default()).await;

    replaced(&first, &pooled("v2")).await;
    first.park(r#"{"ref":"A"}"#).await;
    let (status, answer) = first.call("POST", "/channels/go", r#"{"ref":"B"}"#).await;
    assert_eq!(status, 503, "{answer}");
    assert!(
        answer.to_string().contains("SUTRA.INBOUND.POOL.EXHAUSTED"),
        "{answer}"
    );
    assert_eq!(pool_rows(&first).await, 1);
    assert_eq!(pool_rows(&second).await, 0);
}
