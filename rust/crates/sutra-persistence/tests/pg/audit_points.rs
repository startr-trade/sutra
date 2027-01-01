//! Named audit points in the SQL audit store: the scripts, the five members of a point's row, what
//! an erasure and a removal of clear values do to them, how points are read, and what a login that
//! reads the view may do.

use sqlx::postgres::PgRow;
use sqlx::{PgPool, Row};
use sutra_persistence::scope::{begin_audit_tx, begin_audit_write_tx, AuditOwner};
use sutra_persistence::step::carry_instance_journal;
use sutra_persistence::stores::{
    AuditEventRow, ClearRecordRange, PgAuditAcrossStore, PgAuditEventStore,
};
use sutra_persistence::DeploymentId;
use uuid::Uuid;

use crate::fixture::{
    apply_audit_migrations, create_app_role, dep_a, dep_b, fresh_audit_pool,
    fresh_audit_pool_below, now_micros, role_pool,
};

fn me() -> AuditOwner {
    AuditOwner::of("db-1")
}

fn plain(dep: &DeploymentId, instance: Uuid, seq: i32) -> AuditEventRow {
    AuditEventRow {
        deployment: dep.clone(),
        instance_id: Some(instance),
        seq,
        at: now_micros(),
        event_type: "NODE_LEFT".to_string(),
        node_id: Some("Reply".to_string()),
        diagnostic_code: None,
        diagnostic_json: None,
        payload_json: "{}".to_string(),
        spool_ref: Some(format!("{}:{seq}", Uuid::new_v4())),
        attempt: None,
        undecided: None,
        masked_json: None,
        redaction_off: false,
        point: None,
        point_key: None,
        fields_json: None,
        correlation_json: None,
        trace_id: None,
    }
}

fn point(dep: &DeploymentId, instance: Uuid, seq: i32, name: &str, key: &str) -> AuditEventRow {
    AuditEventRow {
        event_type: "POINT".to_string(),
        point: Some(name.to_string()),
        point_key: Some(key.to_string()),
        fields_json: Some(r#"{"status":"accepted"}"#.to_string()),
        correlation_json: Some(r#"{"OrderRef":"A-17"}"#.to_string()),
        trace_id: Some("4bf92f3577b34da6a3ce929d0e0e4736".to_string()),
        ..plain(dep, instance, seq)
    }
}

fn store(pool: &PgPool) -> PgAuditEventStore {
    PgAuditEventStore::new(pool.clone(), me())
}

fn across(pool: &PgPool) -> PgAuditAcrossStore {
    PgAuditAcrossStore::new(pool.clone(), me(), Vec::new())
}

/// The points of an instance as the view gives them, by id.
async fn viewed(pool: &PgPool, instance: Uuid) -> Vec<PgRow> {
    sqlx::query(
        "SELECT deployment_id, instance_id, seq, node_id, name, key, fields::text AS fields, \
                correlation::text AS correlation, trace_id, redaction_off, spool_ref \
           FROM audit_point WHERE instance_id = $1 ORDER BY id",
    )
    .bind(instance)
    .fetch_all(pool)
    .await
    .expect("the view")
}

fn text(row: &PgRow, column: &str) -> Option<String> {
    row.try_get(column).expect("a text column")
}

/// `(key, fields, correlation, name, trace)` of an instance's rows as the table holds them.
type Members = (
    Option<String>,
    Option<String>,
    Option<String>,
    Option<String>,
    Option<String>,
);

async fn members(pool: &PgPool, instance: Uuid) -> Vec<Members> {
    sqlx::query_as(
        "SELECT point_key, fields_json::text, correlation_json::text, point, trace_id \
           FROM audit_event WHERE instance_id = $1 ORDER BY seq",
    )
    .bind(instance)
    .fetch_all(pool)
    .await
    .expect("members")
}

/// A point's row after its values were taken: the name and the trace stay.
fn emptied() -> Members {
    (
        None,
        None,
        None,
        Some("in.reply".to_string()),
        Some("4bf92f3577b34da6a3ce929d0e0e4736".to_string()),
    )
}

async fn shipped(pool: &PgPool, rows: &[AuditEventRow]) {
    let done = store(pool).insert_shipped(rows).await.expect("ship");
    assert_eq!(done.inserted, rows.len() as u64);
}

/// A new database, one as 0.9.3 left it and one below the point view take the scripts; rows stored
/// before are kept and are no points.
#[ignore = "docker"]
#[tokio::test]
async fn audit_scripts_apply_on_new_and_on_0_9_3() {
    for below in [0, 207, 215] {
        let pool = fresh_audit_pool_below(below).await;
        if below > 0 {
            sqlx::query(
                "INSERT INTO audit_event (deployment_id, instance_id, seq, at, event_type) \
                 VALUES ($1, gen_random_uuid(), 1, now(), 'INSTANCE_STARTED')",
            )
            .bind(dep_a().as_str())
            .execute(&pool)
            .await
            .expect("an earlier row");
        }
        apply_audit_migrations(&pool, i64::MAX).await;

        let versions: Vec<i64> = sqlx::query_scalar(
            "SELECT version FROM sutra_schema_history WHERE version IN (207, 215, 216) ORDER BY 1",
        )
        .fetch_all(&pool)
        .await
        .expect("ledger");
        assert_eq!(versions, [207, 215, 216], "from {below}");
        for index in ["audit_event_point_key", "audit_event_point_correlation"] {
            let valid: bool = sqlx::query_scalar(
                "SELECT i.indisvalid FROM pg_index i JOIN pg_class c ON c.oid = i.indexrelid \
                  WHERE c.relname = $1",
            )
            .bind(index)
            .fetch_one(&pool)
            .await
            .expect(index);
            assert!(valid, "{index} from {below}");
        }
        let by_time: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM pg_class WHERE relname = $1")
            .bind("audit_event_point_at")
            .fetch_one(&pool)
            .await
            .expect("catalog");
        assert_eq!(by_time, 0, "from {below}");
        let kept: (i64, i64) = sqlx::query_as("SELECT COUNT(*), COUNT(point) FROM audit_event")
            .fetch_one(&pool)
            .await
            .expect("rows");
        assert_eq!(kept, (i64::from(below > 0), 0), "from {below}");
        let columns: Vec<String> = sqlx::query_scalar(
            "SELECT column_name::text FROM information_schema.columns \
              WHERE table_name = 'audit_point' ORDER BY ordinal_position",
        )
        .fetch_all(&pool)
        .await
        .expect("view columns");
        assert_eq!(
            columns,
            [
                "id",
                "engine",
                "deployment_id",
                "instance_id",
                "seq",
                "at",
                "node_id",
                "name",
                "key",
                "fields",
                "correlation",
                "trace_id",
                "diagnostic",
                "undecided",
                "redaction_off",
                "spool_ref"
            ]
        );
    }
}

/// The five members come back as written, from a single insert and from a shipped batch, in the
/// history and in the view.
#[ignore = "docker"]
#[tokio::test]
async fn point_row_round_trip() {
    let pool = fresh_audit_pool().await;
    let instance = Uuid::new_v4();
    let single = point(&dep_a(), instance, 1, "in.reply", "k1");
    assert!(store(&pool).insert(&single).await.expect("insert"));
    shipped(
        &pool,
        &[
            point(&dep_a(), instance, 2, "in.reply", "k2"),
            plain(&dep_a(), instance, 3),
        ],
    )
    .await;

    let history = store(&pool)
        .list_for_instance(&dep_a(), instance, 0, 100)
        .await
        .expect("history");
    let by_ordinal = store(&pool)
        .list_for_instance_after_ordinal(&dep_a(), instance, 0, 100)
        .await
        .expect("history by ordinal");
    assert_eq!(history, by_ordinal);
    for (row, key) in history.iter().zip(["k1", "k2"]) {
        assert_eq!(row.point.as_deref(), Some("in.reply"));
        assert_eq!(row.point_key.as_deref(), Some(key));
        assert_eq!(
            row.fields_json.as_deref(),
            Some(r#"{"status": "accepted"}"#)
        );
        assert_eq!(
            row.correlation_json.as_deref(),
            Some(r#"{"OrderRef": "A-17"}"#)
        );
        assert_eq!(
            row.trace_id.as_deref(),
            Some("4bf92f3577b34da6a3ce929d0e0e4736")
        );
    }
    assert_eq!(history[2].point, None);

    let points = viewed(&pool, instance).await;
    let keys: Vec<Option<String>> = points.iter().map(|r| text(r, "key")).collect();
    assert_eq!(keys, [Some("k1".to_string()), Some("k2".to_string())]);
    let first = &points[0];
    assert_eq!(
        text(first, "deployment_id").as_deref(),
        Some(dep_a().as_str())
    );
    assert_eq!(first.get::<Option<Uuid>, _>("instance_id"), Some(instance));
    assert_eq!(first.get::<i32, _>("seq"), 1);
    assert_eq!(text(first, "name").as_deref(), Some("in.reply"));
    assert_eq!(text(first, "node_id").as_deref(), Some("Reply"));
    assert_eq!(text(first, "fields"), history[0].fields_json);
    assert_eq!(text(first, "correlation"), history[0].correlation_json);
    assert_eq!(text(first, "trace_id"), history[0].trace_id);
    assert_eq!(text(first, "spool_ref"), single.spool_ref);
    assert!(!first.get::<bool, _>("redaction_off"));
}

#[ignore = "docker"]
#[tokio::test]
async fn carry_keeps_points() {
    let pool = fresh_audit_pool().await;
    let instance = Uuid::new_v4();
    shipped(&pool, &[point(&dep_a(), instance, 1, "in.reply", "k1")]).await;
    let before = members(&pool, instance).await;

    let moved = carry_instance_journal(&pool, me(), &dep_a(), &dep_b(), instance)
        .await
        .expect("carry");
    assert_eq!(moved, 1);
    assert_eq!(members(&pool, instance).await, before);
    let points = viewed(&pool, instance).await;
    assert_eq!(
        text(&points[0], "deployment_id").as_deref(),
        Some(dep_b().as_str())
    );
}

/// Correlation keys given with a row that is no point are not stored.
#[ignore = "docker"]
#[tokio::test]
async fn correlation_is_stored_on_point_rows_only() {
    let pool = fresh_audit_pool().await;
    let instance = Uuid::new_v4();
    let with_keys = |seq| AuditEventRow {
        correlation_json: Some(r#"{"OrderRef":"A-17"}"#.to_string()),
        ..plain(&dep_a(), instance, seq)
    };
    let mut transport = with_keys(3);
    transport.event_type = "http.SENT".to_string();
    store(&pool).insert(&with_keys(1)).await.expect("insert");
    shipped(
        &pool,
        &[
            with_keys(2),
            transport,
            point(&dep_a(), instance, 4, "in.reply", "k4"),
        ],
    )
    .await;

    let stored: Vec<bool> =
        sqlx::query_scalar("SELECT correlation_json IS NOT NULL FROM audit_event ORDER BY ordinal")
            .fetch_all(&pool)
            .await
            .expect("rows");
    assert_eq!(stored, [false, false, false, true]);
}

#[ignore = "docker"]
#[tokio::test]
async fn erasure_empties_points() {
    let pool = fresh_audit_pool().await;
    let instance = Uuid::new_v4();
    // Nothing but the point's own members is there to erase.
    shipped(&pool, &[point(&dep_a(), instance, 1, "in.reply", "k1")]).await;

    let done = across(&pool)
        .redact_instance(&dep_a(), instance, &[])
        .await
        .expect("erase");
    assert_eq!(done.own, 1);
    assert_eq!(members(&pool, instance).await, [emptied()]);
}

#[ignore = "docker"]
#[tokio::test]
async fn a_late_point_of_an_erased_instance_is_empty() {
    let pool = fresh_audit_pool().await;
    let instance = Uuid::new_v4();
    across(&pool)
        .redact_instance(&dep_a(), instance, &[])
        .await
        .expect("erase");

    store(&pool)
        .insert(&point(&dep_a(), instance, 1, "in.reply", "k1"))
        .await
        .expect("insert");
    shipped(&pool, &[point(&dep_a(), instance, 2, "in.reply", "k2")]).await;
    assert_eq!(members(&pool, instance).await, [emptied(), emptied()]);
}

#[ignore = "docker"]
#[tokio::test]
async fn clear_removal_empties_points() {
    let pool = fresh_audit_pool().await;
    let instance = Uuid::new_v4();
    let clear = AuditEventRow {
        redaction_off: true,
        ..point(&dep_a(), instance, 1, "in.reply", "k1")
    };
    let masked = point(&dep_a(), instance, 2, "in.reply", "k2");
    shipped(&pool, &[clear, masked]).await;

    let erased = store(&pool)
        .erase_clear_batch(&dep_a(), &ClearRecordRange::default(), None, 100)
        .await
        .expect("remove");
    assert_eq!(erased, 1);
    let rows = members(&pool, instance).await;
    assert_eq!(rows[0], emptied());
    assert_eq!(rows[1].0.as_deref(), Some("k2"), "a masked point stays");
}

#[ignore = "docker"]
#[tokio::test]
async fn point_queries_use_their_index() {
    let pool = fresh_audit_pool().await;
    let mut conn = pool.acquire().await.expect("acquire");
    for statement in [
        "ALTER TABLE audit_event DISABLE TRIGGER USER".to_string(),
        // 1 000 000 rows of 100 000 instances; every 25th is a point.
        format!(
            "INSERT INTO audit_event \
             (deployment_id, instance_id, seq, ordinal, at, event_type, payload_json, engine, \
              point, point_key, correlation_json) \
             SELECT '{dep}', md5((g / 10)::text)::uuid, g % 10, g % 10 + 1, now(), \
                    CASE WHEN g % 25 = 0 THEN 'POINT' ELSE 'NODE_LEFT' END, '{{}}', {engine}, \
                    CASE WHEN g % 25 = 0 THEN 'in.reply' END, \
                    CASE WHEN g % 25 = 0 THEN 'k' || lpad(g::text, 8, '0') END, \
                    CASE WHEN g % 25 = 0 \
                         THEN jsonb_build_object('OrderRef', 'o' || (g / 10)::text) END \
               FROM generate_series(0, 999999) AS g",
            dep = dep_a().as_str(),
            engine = me().key(),
        ),
        "ALTER TABLE audit_event ENABLE TRIGGER USER".to_string(),
        format!(
            "INSERT INTO audit_deployment (deployment_id, engine) VALUES ('{}', {})",
            dep_a().as_str(),
            me().key()
        ),
        "VACUUM ANALYZE audit_event".to_string(),
        "SET plan_cache_mode = force_generic_plan".to_string(),
    ] {
        sqlx::raw_sql(&statement)
            .execute(&mut *conn)
            .await
            .expect(&statement);
    }

    for (query, index) in [
        (
            "SELECT * FROM audit_point WHERE key = 'k00000025'",
            "audit_event_point_key",
        ),
        (
            r#"SELECT * FROM audit_point WHERE correlation @> '{"OrderRef":"o5"}'"#,
            "audit_event_point_correlation",
        ),
    ] {
        let plan: Vec<String> = sqlx::raw_sql(&format!("EXPLAIN {query}"))
            .fetch_all(&mut *conn)
            .await
            .expect("explain")
            .iter()
            .filter_map(|row| row.try_get::<String, _>(0).ok())
            .collect();
        let plan = plan.join("\n");
        assert!(plan.contains(index), "{query}:\n{plan}");
        assert!(
            !plan.contains("Seq Scan on audit_event"),
            "{query}:\n{plan}"
        );
    }
}

/// The highest id a reader of the view sees, and one past the highest transaction id that has
/// ended.
async fn highest_id_and_xmax(pool: &PgPool) -> (i64, String) {
    sqlx::query_as("SELECT MAX(id), pg_snapshot_xmax(pg_current_snapshot())::text FROM audit_point")
        .fetch_one(pool)
        .await
        .expect("highest id")
}

/// Whether every transaction below `xmax` has ended.
async fn all_ended_below(pool: &PgPool, xmax: &str) -> bool {
    sqlx::query_scalar("SELECT pg_snapshot_xmin(pg_current_snapshot()) >= $1::xid8")
        .bind(xmax)
        .fetch_one(pool)
        .await
        .expect("snapshot")
}

/// The writer with the lower ids commits last: a reader by id that waits for every transaction
/// that was running when it saw the highest id passes over none. A writing transaction has its
/// transaction id before its first row id, without which the wait would not cover it.
///
/// A snapshot counts the transactions of the whole server, so the reader may also wait for writers
/// of other databases: the test waits as a reader does, beside such a writer of its own.
#[ignore = "docker"]
#[tokio::test]
async fn a_reader_by_id_misses_no_late_commit() {
    let pool = fresh_audit_pool().await;
    const ASSIGNED: &str = "SELECT pg_current_xact_id_if_assigned() IS NOT NULL";
    let mut reading = begin_audit_tx(&pool, me(), &dep_a()).await.expect("begin");
    let assigned: bool = sqlx::query_scalar(ASSIGNED)
        .fetch_one(&mut *reading)
        .await
        .expect("a reading transaction");
    assert!(!assigned, "a reading transaction takes no id");
    reading.rollback().await.expect("rollback");

    // The deployment is on the store's list already, so neither writer waits for the other.
    shipped(
        &pool,
        &[point(&dep_a(), Uuid::new_v4(), 1, "in.reply", "before")],
    )
    .await;

    // A writer in another database of the same server.
    let neighbour_pool = fresh_audit_pool().await;
    let mut neighbour = neighbour_pool.begin().await.expect("begin");
    sqlx::query("SELECT pg_current_xact_id()")
        .execute(&mut *neighbour)
        .await
        .expect("a transaction id");

    let mut slow = begin_audit_write_tx(&pool, me(), &dep_a())
        .await
        .expect("begin");
    let assigned: bool = sqlx::query_scalar(ASSIGNED)
        .fetch_one(&mut *slow)
        .await
        .expect("a writing transaction");
    assert!(assigned, "a writing transaction has its id at once");
    let slow_id: String = sqlx::query_scalar("SELECT pg_current_xact_id()::text")
        .fetch_one(&mut *slow)
        .await
        .expect("its id");
    let early = point(&dep_a(), Uuid::new_v4(), 1, "in.reply", "early");
    PgAuditEventStore::insert_in(&mut slow, me(), &early)
        .await
        .expect("insert");
    shipped(
        &pool,
        &[point(&dep_a(), Uuid::new_v4(), 1, "in.reply", "late")],
    )
    .await;

    let (highest, xmax) = highest_id_and_xmax(&pool).await;
    let running: bool = sqlx::query_scalar(
        "SELECT $1::xid8 < $2::xid8 AND $1::xid8 IN (SELECT pg_snapshot_xip(pg_current_snapshot()))",
    )
    .bind(&slow_id)
    .bind(&xmax)
    .fetch_one(&pool)
    .await
    .expect("snapshot");
    assert!(
        running,
        "the slow writer {slow_id} runs, and the reader waits for it: {xmax}"
    );
    slow.commit().await.expect("commit");
    assert!(
        !all_ended_below(&pool, &xmax).await,
        "the neighbour still runs"
    );
    neighbour.rollback().await.expect("rollback");

    // The reader's wait. `xmax` fixes the transactions it waits for: a later one does not prolong it.
    let since = std::time::Instant::now();
    while !all_ended_below(&pool, &xmax).await {
        assert!(
            since.elapsed() < std::time::Duration::from_secs(120),
            "a transaction below {xmax} still runs"
        );
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }
    let read: Vec<String> =
        sqlx::query_scalar("SELECT key FROM audit_point WHERE id <= $1 ORDER BY id")
            .bind(highest)
            .fetch_all(&pool)
            .await
            .expect("rows");
    assert_eq!(read, ["before", "early", "late"]);
}

/// A database whose owner is a role without superuser rights, with one point and one other row, and
/// a login that may read the view. `setting`: whether the login has said that it reads over
/// engines.
async fn reader(setting: bool) -> (PgPool, PgPool) {
    let superuser = fresh_audit_pool_below(0).await;
    let db: String = sqlx::query_scalar("SELECT current_database()")
        .fetch_one(&superuser)
        .await
        .expect("database");
    // The role that runs the migrations owns the ledger too.
    sqlx::query("DROP TABLE sutra_schema_history")
        .execute(&superuser)
        .await
        .expect("ledger");
    let owner = create_app_role(&superuser, &[]).await;
    sqlx::query(&format!("GRANT ALL ON SCHEMA public TO {owner}"))
        .execute(&superuser)
        .await
        .expect("grant");
    let owned = role_pool(&db, &owner).await;
    apply_audit_migrations(&owned, i64::MAX).await;
    let instance = Uuid::new_v4();
    shipped(
        &owned,
        &[
            point(&dep_a(), instance, 1, "in.reply", "k1"),
            plain(&dep_a(), instance, 2),
        ],
    )
    .await;

    let login = create_app_role(&superuser, &[]).await;
    let mut grants = vec![
        format!("GRANT USAGE ON SCHEMA public TO {login}"),
        format!("GRANT SELECT ON audit_point TO {login}"),
    ];
    if setting {
        grants.push(format!("ALTER ROLE {login} SET sutra.audit_across = 'on'"));
    }
    for grant in grants {
        sqlx::query(&grant)
            .execute(&superuser)
            .await
            .expect("grant");
    }
    let pool = role_pool(&db, &login).await;
    (superuser, pool)
}

#[ignore = "docker"]
#[tokio::test]
async fn point_reader_reads_the_view_only() {
    let (_superuser, reader) = reader(true).await;
    let read: Vec<(String, String)> = sqlx::query_as("SELECT name, key FROM audit_point")
        .fetch_all(&reader)
        .await
        .expect("the view");
    assert_eq!(read, [("in.reply".to_string(), "k1".to_string())]);

    for statement in [
        "SELECT id FROM audit_event",
        "UPDATE audit_point SET key = 'x'",
        "DELETE FROM audit_point",
        "INSERT INTO audit_point (name) VALUES ('x')",
    ] {
        let error = sqlx::query(statement)
            .execute(&reader)
            .await
            .expect_err(statement);
        let code = error.as_database_error().and_then(|e| e.code());
        assert_eq!(code.as_deref(), Some("42501"), "{statement}: {error}");
    }
}

#[ignore = "docker"]
#[tokio::test]
async fn a_reader_without_the_setting_gets_the_policys_error() {
    let (_superuser, reader) = reader(false).await;
    let error = sqlx::query("SELECT name FROM audit_point")
        .fetch_all(&reader)
        .await
        .expect_err("a session that has not said what it reads");
    assert!(
        error.to_string().contains("has not said which engine"),
        "{error}"
    );
}
