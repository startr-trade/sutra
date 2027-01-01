//! Audit-event store (`audit_event`, V201) — idempotent per-instance persistence + RLS
//! deployment isolation. The engine guarantees a monotonic per-instance seq (persisted in the
//! snapshot, seeded on resume); this suite pins that a re-emit of an already-persisted
//! `(deployment_id, instance_id, seq)` is a NO-OP, and that the same `(instance, seq)` is FRESH
//! under a different deployment.

use sutra_persistence::scope::AuditOwner;
use sutra_persistence::stores::{
    AuditEventRow, DroppedAuditRow, PgAuditAcrossStore, PgAuditEventStore,
};
use sutra_persistence::DeploymentId;
use uuid::Uuid;

use crate::fixture::{
    apply_audit_migrations, create_app_role, dep_a, dep_b, fresh_audit_pool,
    fresh_audit_pool_below, fresh_pool, fresh_pool_named, now_micros, role_pool,
};

fn row(dep: &DeploymentId, instance: Uuid, seq: i32, event_type: &str) -> AuditEventRow {
    AuditEventRow {
        deployment: dep.clone(),
        instance_id: Some(instance),
        seq,
        at: now_micros(),
        event_type: event_type.to_string(),
        node_id: Some("Start".to_string()),
        diagnostic_code: None,
        diagnostic_json: None,
        payload_json: "{}".to_string(),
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
    }
}

/// The engine these tests write and read as.
fn me() -> AuditOwner {
    AuditOwner::of("db-1")
}

/// A subject erasure by that engine; the rows it emptied.
async fn redact(
    pool: &sqlx::PgPool,
    dep: &DeploymentId,
    instance: Uuid,
) -> sutra_persistence::Result<u64> {
    let done = PgAuditAcrossStore::new(pool.clone(), me(), Vec::new())
        .redact_instance(dep, instance, &[])
        .await?;
    Ok(done.own + done.without_engine + done.former)
}

async fn count(pool: &sqlx::PgPool, dep: &DeploymentId, instance: Uuid) -> i64 {
    // Cross-deployment read (no GUC) — the test asserts raw row counts; requires the owner role
    // the test pool connects as (RLS bypass for the owner), exactly like the maintenance path.
    sqlx::query_scalar::<_, i64>(
        "SELECT count(*) FROM audit_event WHERE deployment_id = $1 AND instance_id = $2",
    )
    .bind(dep.as_str())
    .bind(instance)
    .fetch_one(pool)
    .await
    .unwrap()
}

#[ignore = "docker"]
#[tokio::test]
async fn first_write_vs_idempotent_replay() {
    let pool = fresh_pool().await;
    let store = PgAuditEventStore::new(pool.clone(), me());
    let instance = Uuid::new_v4();

    // First observer inserts; the identical (deployment, instance, seq) is a no-op replay.
    assert!(store
        .insert(&row(&dep_a(), instance, 1, "INSTANCE_STARTED"))
        .await
        .unwrap());
    assert!(!store
        .insert(&row(&dep_a(), instance, 1, "INSTANCE_STARTED"))
        .await
        .unwrap());
    // A DIFFERENT seq for the same instance is a fresh write (the post-resume continuation case).
    assert!(store
        .insert(&row(&dep_a(), instance, 2, "NODE_ENTERED"))
        .await
        .unwrap());

    assert_eq!(
        count(&pool, &dep_a(), instance).await,
        2,
        "the duplicate seq did not add a row"
    );
}

#[ignore = "docker"]
#[tokio::test]
async fn same_instance_seq_is_fresh_under_a_different_deployment() {
    let pool = fresh_pool().await;
    let store = PgAuditEventStore::new(pool.clone(), me());
    let instance = Uuid::new_v4();

    assert!(store
        .insert(&row(&dep_a(), instance, 1, "INSTANCE_STARTED"))
        .await
        .unwrap());
    // The uniqueness key is (deployment_id, instance_id, seq): deployment B is a distinct scope.
    assert!(store
        .insert(&row(&dep_b(), instance, 1, "INSTANCE_STARTED"))
        .await
        .unwrap());

    assert_eq!(count(&pool, &dep_a(), instance).await, 1);
    assert_eq!(count(&pool, &dep_b(), instance).await, 1);
}

async fn payload(pool: &sqlx::PgPool, dep: &DeploymentId, instance: Uuid, seq: i32) -> String {
    sqlx::query_scalar::<_, String>(
        "SELECT payload_json FROM audit_event \
         WHERE deployment_id = $1 AND instance_id = $2 AND seq = $3",
    )
    .bind(dep.as_str())
    .bind(instance)
    .bind(seq)
    .fetch_one(pool)
    .await
    .unwrap()
}

#[ignore = "docker"]
#[tokio::test]
async fn redact_instance_payloads_nulls_payload_retains_row() {
    let pool = fresh_pool().await;
    let store = PgAuditEventStore::new(pool.clone(), me());
    let instance = Uuid::new_v4();

    let mut captured = row(&dep_a(), instance, 1, "NODE_ENTERED");
    captured.payload_json = "{\"ssn\":\"123-45-6789\"}".to_string();
    assert!(store.insert(&captured).await.unwrap());

    let redacted = redact(&pool, &dep_a(), instance).await.unwrap();
    assert_eq!(redacted, 1);

    // The row still exists (metadata retained — the erasure itself stays auditable); only the
    // captured PII payload is nulled.
    assert_eq!(
        count(&pool, &dep_a(), instance).await,
        1,
        "the row is retained, not deleted"
    );
    assert_eq!(payload(&pool, &dep_a(), instance, 1).await, "{}");

    // Idempotent: nothing left to redact.
    let redacted_again = redact(&pool, &dep_a(), instance).await.unwrap();
    assert_eq!(redacted_again, 0);
}

#[ignore = "docker"]
#[tokio::test]
async fn redact_instance_payloads_leaves_other_instances_untouched() {
    let pool = fresh_pool().await;
    let store = PgAuditEventStore::new(pool.clone(), me());
    let erased = Uuid::new_v4();
    let other = Uuid::new_v4();

    let mut erased_row = row(&dep_a(), erased, 1, "NODE_ENTERED");
    erased_row.payload_json = "{\"ssn\":\"111-11-1111\"}".to_string();
    assert!(store.insert(&erased_row).await.unwrap());

    let mut other_row = row(&dep_a(), other, 1, "NODE_ENTERED");
    other_row.payload_json = "{\"ssn\":\"222-22-2222\"}".to_string();
    assert!(store.insert(&other_row).await.unwrap());

    let redacted = redact(&pool, &dep_a(), erased).await.unwrap();
    assert_eq!(redacted, 1);

    assert_eq!(payload(&pool, &dep_a(), erased, 1).await, "{}");
    assert_eq!(
        payload(&pool, &dep_a(), other, 1).await,
        "{\"ssn\":\"222-22-2222\"}",
        "a different instance's payload must be untouched"
    );
}

/// The metadata-only `SUTRA.SUBJECT_ERASED` marker uses `instance_id = NULL` + `seq = 0`.
/// Because NULLs are DISTINCT in the `(deployment_id, instance_id, seq)` unique index, two markers
/// coexist (each erasure records its own) — they never collide via the `ON CONFLICT DO NOTHING`
/// dedup that per-instance events rely on. This pins that assumption behind the erasure endpoint.
#[ignore = "docker"]
#[tokio::test]
async fn null_instance_subject_erased_markers_do_not_collide() {
    let pool = fresh_pool().await;
    let store = PgAuditEventStore::new(pool.clone(), me());
    let marker = |dep: &DeploymentId| AuditEventRow {
        deployment: dep.clone(),
        instance_id: None,
        seq: 0,
        at: now_micros(),
        event_type: "SUTRA.SUBJECT_ERASED".to_string(),
        node_id: None,
        diagnostic_code: None,
        diagnostic_json: Some("{\"subjectName\":\"customerId\",\"erasedCount\":2}".to_string()),
        payload_json: "{}".to_string(),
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
    };

    // Two erasure markers for the same deployment, both `(dep, NULL, 0)` — both must INSERT.
    assert!(store.insert(&marker(&dep_a())).await.unwrap());
    assert!(store.insert(&marker(&dep_a())).await.unwrap());

    let n: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM audit_event WHERE deployment_id = $1 AND instance_id IS NULL \
         AND event_type = 'SUTRA.SUBJECT_ERASED'",
    )
    .bind(dep_a().as_str())
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(
        n, 2,
        "both NULL-instance erasure markers must persist (NULLs are distinct in the unique)"
    );
}

// ---- erasure marks ----------------------------------------------------------------------------

/// What an erasure leaves of a row, the time of the removal aside.
type ErasedRow = (
    i32,
    String,
    Option<String>,
    Option<String>,
    bool,
    Option<String>,
    bool,
);

async fn erased_rows(pool: &sqlx::PgPool, instance: Uuid) -> Vec<ErasedRow> {
    sqlx::query_as(
        "SELECT seq, payload_json, diagnostic_code, diagnostic_json, redaction_off, masked_json, \
         clear_erased_at IS NULL FROM audit_event WHERE instance_id = $1 ORDER BY seq",
    )
    .bind(instance)
    .fetch_all(pool)
    .await
    .unwrap()
}

/// One row of each kind an erasure changes: a captured payload, a failure with a code, one whose
/// code is only in its text, and a row written in clear.
fn rows_of_each_kind(instance: Uuid) -> Vec<AuditEventRow> {
    let mut payload = row(&dep_a(), instance, 1, "NODE_ENTERED");
    payload.payload_json = r#"{"name":"value"}"#.to_string();
    payload.masked_json = Some(r#"[{"part":"payload"}]"#.to_string());

    let mut coded = row(&dep_a(), instance, 2, "INSTANCE_FAILED");
    coded.diagnostic_code = Some("SUTRA.TEST.CODE".to_string());
    coded.diagnostic_json = Some(r#"{"error":"[SUTRA.TEST.CODE] value"}"#.to_string());

    let mut in_text = row(&dep_a(), instance, 3, "INSTANCE_FAILED");
    in_text.diagnostic_json = Some(r#"{"error":"[SUTRA.TEST.TEXT] value"}"#.to_string());

    let mut clear = row(&dep_a(), instance, 4, "NODE_LEFT");
    clear.payload_json = r#"{"name":"value"}"#.to_string();
    clear.redaction_off = true;

    vec![payload, coded, in_text, clear]
}

/// Wait until `sessions` of this database wait for a lock.
async fn wait_for_lock_waiters(pool: &sqlx::PgPool, sessions: i64) {
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(20);
    loop {
        let waiting: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM pg_stat_activity \
             WHERE datname = current_database() AND wait_event_type = 'Lock'",
        )
        .fetch_one(pool)
        .await
        .unwrap();
        if waiting >= sessions {
            return;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "{waiting} of {sessions} sessions wait for a lock"
        );
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
}

/// A record that another replica still held when the instance was erased is stored empty, whoever
/// writes it: the shipper, or a plain insert by a role that has no right on the marks.
#[ignore = "docker"]
#[tokio::test]
async fn a_record_shipped_after_an_erasure_is_emptied() {
    let (pool, db) = fresh_pool_named().await;
    let store = PgAuditEventStore::new(pool.clone(), me());
    let instance = Uuid::new_v4();
    redact(&pool, &dep_a(), instance).await.unwrap();

    let mut late = row(&dep_a(), instance, 1, "NODE_ENTERED");
    late.payload_json = r#"{"name":"value"}"#.to_string();
    late.spool_ref = Some(format!("{instance}:1"));
    let mut failed = row(&dep_a(), instance, 2, "INSTANCE_FAILED");
    failed.diagnostic_code = Some("SUTRA.TEST.CODE".to_string());
    failed.diagnostic_json = Some(r#"{"error":"[SUTRA.TEST.CODE] value"}"#.to_string());
    failed.spool_ref = Some(format!("{instance}:2"));
    store.insert_shipped(&[late, failed]).await.unwrap();

    let role = create_app_role(&pool, &["audit_event"]).await;
    let app = role_pool(&db, &role).await;
    let mut tx = app.begin().await.unwrap();
    sutra_persistence::scope::set_deployment_guc(&mut tx, &dep_a())
        .await
        .unwrap();
    sqlx::query(
        "INSERT INTO audit_event (deployment_id, instance_id, seq, at, event_type, payload_json) \
         VALUES ($1, $2, 3, now(), 'NODE_LEFT', '{\"name\":\"value\"}')",
    )
    .bind(dep_a().as_str())
    .bind(instance)
    .execute(&mut *tx)
    .await
    .unwrap();
    tx.commit().await.unwrap();

    let rows = erased_rows(&pool, instance).await;
    assert_eq!(rows.len(), 3);
    assert!(rows.iter().all(|r| r.1 == "{}"), "{rows:?}");
    assert_eq!(
        rows[1].3.as_deref(),
        Some(r#"{"error":"[SUTRA.TEST.CODE]"}"#)
    );
}

/// A row written after the erasure ends up as the same row erased afterwards does.
#[ignore = "docker"]
#[tokio::test]
async fn the_trigger_and_the_erasure_leave_the_same_row() {
    let pool = fresh_pool().await;
    let store = PgAuditEventStore::new(pool.clone(), me());
    let (erased_after, written_after) = (Uuid::new_v4(), Uuid::new_v4());

    for r in rows_of_each_kind(erased_after) {
        store.insert(&r).await.unwrap();
    }
    redact(&pool, &dep_a(), erased_after).await.unwrap();
    redact(&pool, &dep_a(), written_after).await.unwrap();
    for r in rows_of_each_kind(written_after) {
        store.insert(&r).await.unwrap();
    }

    let by_erasure = erased_rows(&pool, erased_after).await;
    assert_eq!(by_erasure.len(), 4);
    assert_eq!(erased_rows(&pool, written_after).await, by_erasure);
}

/// An insert and an erasure of one instance at the same time run one after the other, whichever
/// comes first.
#[ignore = "docker"]
#[tokio::test]
async fn an_erasure_and_an_insert_at_the_same_time_leave_nothing_in_clear() {
    let pool = fresh_pool().await;
    let store = PgAuditEventStore::new(pool.clone(), me());
    let captured = |instance, seq| {
        let mut r = row(&dep_a(), instance, seq, "NODE_ENTERED");
        r.payload_json = r#"{"name":"value"}"#.to_string();
        r
    };

    // The insert holds the instance's lock: the erasure waits and then sees the row.
    let first = Uuid::new_v4();
    let mut insert = sutra_persistence::scope::begin_deployment_tx(&pool, &dep_a())
        .await
        .unwrap();
    PgAuditEventStore::insert_in(&mut insert, me(), &captured(first, 1))
        .await
        .unwrap();
    let erasure = tokio::spawn({
        let pool = pool.clone();
        async move { redact(&pool, &dep_a(), first).await }
    });
    wait_for_lock_waiters(&pool, 1).await;
    insert.commit().await.unwrap();
    assert_eq!(erasure.await.unwrap().unwrap(), 1);
    assert_eq!(payload(&pool, &dep_a(), first, 1).await, "{}");

    // The erasure holds it, stopped at a row someone else has locked: the insert waits and then
    // sees the mark.
    let second = Uuid::new_v4();
    store.insert(&captured(second, 1)).await.unwrap();
    let mut row_lock = pool.begin().await.unwrap();
    sqlx::query("SELECT 1 FROM audit_event WHERE instance_id = $1 FOR UPDATE")
        .bind(second)
        .execute(&mut *row_lock)
        .await
        .unwrap();
    let erasure = tokio::spawn({
        let pool = pool.clone();
        async move { redact(&pool, &dep_a(), second).await }
    });
    wait_for_lock_waiters(&pool, 1).await;
    let insert = tokio::spawn({
        let store = store.clone();
        let late = captured(second, 2);
        async move { store.insert(&late).await }
    });
    wait_for_lock_waiters(&pool, 2).await;
    row_lock.commit().await.unwrap();
    assert_eq!(erasure.await.unwrap().unwrap(), 1);
    assert!(insert.await.unwrap().unwrap());
    assert_eq!(payload(&pool, &dep_a(), second, 1).await, "{}");
    assert_eq!(payload(&pool, &dep_a(), second, 2).await, "{}");
}

/// A role that may not empty a payload may not mark an instance: the erasure answers with the
/// error and changes nothing.
#[ignore = "docker"]
#[tokio::test]
async fn a_refused_mark_erases_nothing_and_says_so() {
    let (pool, db) = fresh_pool_named().await;
    let instance = Uuid::new_v4();
    let mut captured = row(&dep_a(), instance, 1, "INSTANCE_FAILED");
    captured.payload_json = r#"{"name":"value"}"#.to_string();
    captured.diagnostic_json = Some(r#"{"error":"[SUTRA.TEST.CODE] value"}"#.to_string());
    PgAuditEventStore::new(pool.clone(), me())
        .insert(&captured)
        .await
        .unwrap();
    let before = erased_rows(&pool, instance).await;

    let role = create_app_role(&pool, &[]).await;
    sqlx::query(&format!(
        "GRANT SELECT, UPDATE (diagnostic_json, clear_erased_at) ON audit_event TO {role}"
    ))
    .execute(&pool)
    .await
    .unwrap();
    let refused = redact(&role_pool(&db, &role).await, &dep_a(), instance)
        .await
        .expect_err("the mark is refused");
    assert!(refused.to_string().contains("may not mark"), "{refused}");
    assert_eq!(erased_rows(&pool, instance).await, before);
}

/// An audit database of the release before takes the script and then keeps an erasure.
#[ignore = "docker"]
#[tokio::test]
async fn an_audit_database_with_rows_takes_the_erasure_marks() {
    let pool = fresh_audit_pool_below(212).await;
    let instance = Uuid::new_v4();
    sqlx::query(
        "INSERT INTO audit_event (deployment_id, instance_id, seq, at, event_type, payload_json) \
         VALUES ($1, $2, 1, now(), 'NODE_ENTERED', '{\"name\":\"value\"}')",
    )
    .bind(dep_a().as_str())
    .bind(instance)
    .execute(&pool)
    .await
    .unwrap();
    apply_audit_migrations(&pool, i64::MAX).await;

    let store = PgAuditEventStore::new(pool.clone(), me());
    assert_eq!(redact(&pool, &dep_a(), instance).await.unwrap(), 1);
    store
        .insert(&row(&dep_a(), instance, 2, "NODE_LEFT"))
        .await
        .unwrap();
    assert_eq!(payload(&pool, &dep_a(), instance, 1).await, "{}");
}

/// The marks are applied to a whole insert statement: with rows of several instances in one, only
/// the erased instance's rows are emptied.
#[ignore = "docker"]
#[tokio::test]
async fn a_statement_with_rows_of_several_instances_empties_the_erased_one_only() {
    let pool = fresh_pool().await;
    let store = PgAuditEventStore::new(pool.clone(), me());
    let instances = [Uuid::new_v4(), Uuid::new_v4(), Uuid::new_v4()];
    redact(&pool, &dep_a(), instances[1]).await.unwrap();

    let rows: Vec<AuditEventRow> = instances
        .iter()
        .flat_map(|&instance| {
            (1..=2).map(move |seq| {
                let mut r = row(&dep_a(), instance, seq, "NODE_ENTERED");
                r.payload_json = r#"{"name":"value"}"#.to_string();
                r
            })
        })
        .collect();
    assert_eq!(store.insert_batch(&rows).await.unwrap(), 6);

    for (at, &instance) in instances.iter().enumerate() {
        let expected = if at == 1 { "{}" } else { r#"{"name":"value"}"# };
        for seq in 1..=2 {
            assert_eq!(payload(&pool, &dep_a(), instance, seq).await, expected);
        }
    }
}

/// A writer whose transaction began, and had read, before the erasure committed still sees the mark.
#[ignore = "docker"]
#[tokio::test]
async fn an_erasure_that_commits_inside_a_batchs_transaction_is_seen() {
    let pool = fresh_pool().await;
    let instance = Uuid::new_v4();

    let mut batch = sutra_persistence::scope::begin_deployment_tx(&pool, &dep_a())
        .await
        .unwrap();
    let marked: bool = sqlx::query_scalar("SELECT audit_is_erased($1, $2)")
        .bind(instance)
        .bind(me().key())
        .fetch_one(&mut *batch)
        .await
        .unwrap();
    assert!(!marked);
    redact(&pool, &dep_a(), instance).await.unwrap();
    let mut late = row(&dep_a(), instance, 1, "NODE_ENTERED");
    late.payload_json = r#"{"name":"value"}"#.to_string();
    PgAuditEventStore::insert_in(&mut batch, me(), &late)
        .await
        .unwrap();
    batch.commit().await.unwrap();

    assert_eq!(payload(&pool, &dep_a(), instance, 1).await, "{}");
}

// ---- the READ side: instance execution history (P1-2) -----------------------------------------

/// The journal reads back in seq order and pages by CURSOR, not offset — the property that makes
/// a page stable while a still-running instance keeps appending events.
#[ignore = "docker"]
#[tokio::test]
async fn list_for_instance_pages_by_seq_cursor_in_order() {
    let pool = fresh_pool().await;
    let store = PgAuditEventStore::new(pool, me());
    let instance = Uuid::new_v4();
    // Insert OUT of seq order to prove the ordering comes from the query, not from insertion.
    for seq in [3, 1, 5, 2, 4] {
        store
            .insert(&row(&dep_a(), instance, seq, "NODE_ENTERED"))
            .await
            .unwrap();
    }

    let first = store
        .list_for_instance(&dep_a(), instance, 0, 2)
        .await
        .unwrap();
    assert_eq!(
        first.iter().map(|r| r.seq).collect::<Vec<_>>(),
        vec![1, 2],
        "seq-ascending from the start of the journal"
    );

    let second = store
        .list_for_instance(&dep_a(), instance, first.last().unwrap().seq, 2)
        .await
        .unwrap();
    assert_eq!(second.iter().map(|r| r.seq).collect::<Vec<_>>(), vec![3, 4]);

    // A short page is the end of the journal.
    let last = store
        .list_for_instance(&dep_a(), instance, 4, 2)
        .await
        .unwrap();
    assert_eq!(last.iter().map(|r| r.seq).collect::<Vec<_>>(), vec![5]);
    assert!(store
        .list_for_instance(&dep_a(), instance, 5, 2)
        .await
        .unwrap()
        .is_empty());
}

/// Every column an operator needs comes back, the captured payload included — which is exactly why
/// the endpoint serving this is admin-only.
#[ignore = "docker"]
#[tokio::test]
async fn list_for_instance_returns_the_full_row_including_the_captured_payload() {
    let pool = fresh_pool().await;
    let store = PgAuditEventStore::new(pool, me());
    let instance = Uuid::new_v4();
    let mut event = row(&dep_a(), instance, 1, "NODE_LEFT");
    event.node_id = Some("Approve".to_string());
    event.diagnostic_code = Some("SUTRA.RUNTIME.TASK.UNCAUGHT".to_string());
    event.diagnostic_json = Some("{\"message\":\"boom\"}".to_string());
    event.payload_json = "{\"amount\":42}".to_string();
    store.insert(&event).await.unwrap();

    let rows = store
        .list_for_instance(&dep_a(), instance, 0, 10)
        .await
        .unwrap();
    assert_eq!(rows.len(), 1);
    let read = &rows[0];
    assert_eq!(read.seq, 1);
    assert_eq!(read.event_type, "NODE_LEFT");
    assert_eq!(read.node_id.as_deref(), Some("Approve"));
    assert_eq!(
        read.diagnostic_code.as_deref(),
        Some("SUTRA.RUNTIME.TASK.UNCAUGHT")
    );
    assert_eq!(
        read.diagnostic_json.as_deref(),
        Some("{\"message\":\"boom\"}")
    );
    assert_eq!(read.payload_json, "{\"amount\":42}");
    assert!(
        read.id > 0,
        "the surrogate key comes back for stable ordering"
    );
}

/// Deployment isolation holds on the read path too: dep-B never sees dep-A's journal.
#[ignore = "docker"]
#[tokio::test]
async fn list_for_instance_is_deployment_scoped() {
    let pool = fresh_pool().await;
    let store = PgAuditEventStore::new(pool, me());
    let instance = Uuid::new_v4();
    store
        .insert(&row(&dep_a(), instance, 1, "INSTANCE_STARTED"))
        .await
        .unwrap();

    assert_eq!(
        store
            .list_for_instance(&dep_a(), instance, 0, 10)
            .await
            .unwrap()
            .len(),
        1
    );
    assert!(store
        .list_for_instance(&dep_b(), instance, 0, 10)
        .await
        .unwrap()
        .is_empty());
}

/// The journal SURVIVES a GDPR erasure as a redacted trail — the fact an instance ran stays
/// auditable while the captured PII does not. This is the same reason the retention purge leaves
/// `audit_event` alone.
#[ignore = "docker"]
#[tokio::test]
async fn list_for_instance_shows_redacted_payloads_after_an_erasure() {
    let pool = fresh_pool().await;
    let store = PgAuditEventStore::new(pool.clone(), me());
    let instance = Uuid::new_v4();
    let mut event = row(&dep_a(), instance, 1, "NODE_ENTERED");
    event.payload_json = "{\"ssn\":\"000-00-0000\"}".to_string();
    store.insert(&event).await.unwrap();

    redact(&pool, &dep_a(), instance).await.unwrap();

    let rows = store
        .list_for_instance(&dep_a(), instance, 0, 10)
        .await
        .unwrap();
    assert_eq!(rows.len(), 1, "the trail row itself is retained");
    assert_eq!(rows[0].event_type, "NODE_ENTERED");
    assert_eq!(rows[0].payload_json, "{}", "the captured PII is gone");
}

/// A transport event (`<transport>.<EVENT>`) in an instance's journal takes the instance's
/// current high-water seq over the engine's events and sits outside the replay-dedup index: it
/// never blocks the engine event that comes next under that seq, the engine's replay dedup still
/// holds, and a deployment-level transport event (no instance) lands with seq 0.
#[ignore = "docker"]
#[tokio::test]
async fn a_transport_event_never_takes_a_number_the_engine_writes() {
    let pool = fresh_pool().await;
    let store = PgAuditEventStore::new(pool.clone(), me());
    let instance = Uuid::new_v4();

    // Before any engine event the transport event is numbered 1 (seqs start there).
    assert!(store
        .insert(&row(&dep_a(), instance, 99, "media.SESSION_RECOVERED"))
        .await
        .unwrap());
    assert!(store
        .insert(&row(&dep_a(), instance, 1, "INSTANCE_STARTED"))
        .await
        .unwrap());
    // Two transport events after seq 1 both land, numbered 1 (the caller's seq is ignored).
    for _ in 0..2 {
        assert!(store
            .insert(&row(&dep_a(), instance, 1, "media.REQUEST_REFUSED"))
            .await
            .unwrap());
    }
    // The engine's next event, seq 2, is not blocked; its replay is still a no-op.
    assert!(store
        .insert(&row(&dep_a(), instance, 2, "NODE_ENTERED"))
        .await
        .unwrap());
    assert!(!store
        .insert(&row(&dep_a(), instance, 2, "NODE_ENTERED"))
        .await
        .unwrap());

    let journal = store
        .list_for_instance(&dep_a(), instance, 0, 100)
        .await
        .unwrap();
    let order: Vec<(i32, &str)> = journal
        .iter()
        .map(|r| (r.seq, r.event_type.as_str()))
        .collect();
    assert_eq!(
        order,
        vec![
            (1, "media.SESSION_RECOVERED"),
            (1, "INSTANCE_STARTED"),
            (1, "media.REQUEST_REFUSED"),
            (1, "media.REQUEST_REFUSED"),
            (2, "NODE_ENTERED"),
        ]
    );

    // The deployment-level journal: no instance, seq 0, any number of rows.
    let mut deployment_row = row(&dep_a(), instance, 7, "media.REQUEST_REFUSED");
    deployment_row.instance_id = None;
    assert!(store.insert(&deployment_row).await.unwrap());
    assert!(store.insert(&deployment_row).await.unwrap());
    let deployment_rows: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM audit_event WHERE deployment_id = $1 AND instance_id IS NULL \
         AND seq = 0 AND event_type = 'media.REQUEST_REFUSED'",
    )
    .bind(dep_a().as_str())
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(deployment_rows, 2);
}

/// A transport event written AFTER a reader passed the seq it lands on is missed by a `seq`
/// cursor but returned by the ordinal cursor: the ordinal is assigned in commit order, so paging
/// by it is lossless while the instance is still writing.
#[ignore = "docker"]
#[tokio::test]
async fn ordinal_paging_returns_a_transport_event_written_behind_the_seq_cursor() {
    let pool = fresh_pool().await;
    let store = PgAuditEventStore::new(pool, me());
    let instance = Uuid::new_v4();
    store
        .insert(&row(&dep_a(), instance, 1, "NODE_ENTERED"))
        .await
        .unwrap();

    let first = store
        .list_for_instance_after_ordinal(&dep_a(), instance, 0, 10)
        .await
        .unwrap();
    assert_eq!(first.len(), 1);
    assert_eq!(first[0].ordinal, Some(1));
    let (seq_cursor, ordinal_cursor) = (first[0].seq, first[0].ordinal.unwrap());

    // The transport writes now, at the engine's high-water seq — the one the reader already passed.
    store
        .insert(&row(&dep_a(), instance, 0, "http.REQUEST_SENT"))
        .await
        .unwrap();
    store
        .insert(&row(&dep_a(), instance, 2, "NODE_LEFT"))
        .await
        .unwrap();

    let by_seq = store
        .list_for_instance(&dep_a(), instance, seq_cursor, 10)
        .await
        .unwrap();
    assert_eq!(
        by_seq
            .iter()
            .map(|r| r.event_type.as_str())
            .collect::<Vec<_>>(),
        ["NODE_LEFT"],
        "the legacy seq cursor skips the transport row (the defect the ordinal fixes)"
    );
    let by_ordinal = store
        .list_for_instance_after_ordinal(&dep_a(), instance, ordinal_cursor, 10)
        .await
        .unwrap();
    assert_eq!(
        by_ordinal
            .iter()
            .map(|r| (r.event_type.as_str(), r.ordinal))
            .collect::<Vec<_>>(),
        [("http.REQUEST_SENT", Some(2)), ("NODE_LEFT", Some(3))]
    );

    // A replayed engine event is still dropped by the seq dedup, and takes no ordinal.
    assert!(!store
        .insert(&row(&dep_a(), instance, 2, "NODE_LEFT"))
        .await
        .unwrap());
    let all = store
        .list_for_instance_after_ordinal(&dep_a(), instance, 0, 10)
        .await
        .unwrap();
    assert_eq!(
        all.iter().map(|r| r.ordinal.unwrap()).collect::<Vec<_>>(),
        [1, 2, 3]
    );
}

/// Concurrent writers of one instance never leave a gap a reader can pass: the ordinals form
/// exactly 1..=N, whatever order the transactions commit in.
#[ignore = "docker"]
#[tokio::test]
async fn concurrent_writers_of_one_instance_get_dense_ordinals() {
    let pool = fresh_pool().await;
    let store = PgAuditEventStore::new(pool, me());
    let instance = Uuid::new_v4();
    let writers: Vec<_> = (1..=20)
        .map(|n| {
            let store = store.clone();
            tokio::spawn(async move {
                let event = if n % 2 == 0 {
                    "NODE_ENTERED"
                } else {
                    "http.SENT"
                };
                store
                    .insert(&row(&dep_a(), instance, n, event))
                    .await
                    .unwrap();
            })
        })
        .collect();
    for writer in writers {
        writer.await.unwrap();
    }
    let all = store
        .list_for_instance_after_ordinal(&dep_a(), instance, 0, 100)
        .await
        .unwrap();
    assert_eq!(
        all.iter().map(|r| r.ordinal.unwrap()).collect::<Vec<_>>(),
        (1..=20).collect::<Vec<i64>>()
    );
}

/// A batch of several instances' events, interleaved as the engine emits them, lands in ONE
/// transaction with each instance's journal in emission order: dense ordinals 1..=N per instance
/// in the order given, a transport event numbered from the engine events before it, a replayed
/// row skipped (also inside the same batch), and the whole batch counted as first-writes only.
#[ignore = "docker"]
#[tokio::test]
async fn insert_batch_keeps_each_instance_journal_in_order_with_dense_ordinals() {
    let pool = fresh_pool().await;
    let store = PgAuditEventStore::new(pool.clone(), me());
    let (a, b) = (Uuid::new_v4(), Uuid::new_v4());
    // Already written one by one: a's seq 1. The batch's copy of it must be a no-op.
    assert!(store
        .insert(&row(&dep_a(), a, 1, "INSTANCE_STARTED"))
        .await
        .unwrap());

    let batch = vec![
        row(&dep_a(), a, 1, "INSTANCE_STARTED"), // replay
        row(&dep_a(), b, 1, "INSTANCE_STARTED"),
        row(&dep_a(), a, 2, "NODE_ENTERED"),
        row(&dep_a(), b, 2, "NODE_ENTERED"),
        row(&dep_a(), a, 0, "http.REQUEST_SENT"), // transport: numbered from a's seq 2
        row(&dep_a(), a, 3, "NODE_LEFT"),
        row(&dep_a(), b, 3, "NODE_LEFT"),
        row(&dep_a(), b, 3, "NODE_LEFT"), // the same key twice in one batch
        row(&dep_a(), a, 4, "INSTANCE_COMPLETED"),
    ];
    assert_eq!(store.insert_batch(&batch).await.unwrap(), 7);

    let journal = |instance| {
        let store = store.clone();
        async move {
            store
                .list_for_instance_after_ordinal(&dep_a(), instance, 0, 100)
                .await
                .unwrap()
                .into_iter()
                .map(|r| (r.ordinal.unwrap(), r.seq, r.event_type))
                .collect::<Vec<_>>()
        }
    };
    let s = |v: &str| v.to_string();
    assert_eq!(
        journal(a).await,
        vec![
            // The replayed row's number stays unused; a reader pages by `ordinal > n`.
            (1, 1, s("INSTANCE_STARTED")),
            (3, 2, s("NODE_ENTERED")),
            (4, 2, s("http.REQUEST_SENT")),
            (5, 3, s("NODE_LEFT")),
            (6, 4, s("INSTANCE_COMPLETED")),
        ]
    );
    assert_eq!(
        journal(b).await,
        vec![
            (1, 1, s("INSTANCE_STARTED")),
            (2, 2, s("NODE_ENTERED")),
            (3, 3, s("NODE_LEFT")),
        ]
    );
    // Replaying the whole batch writes nothing but the transport row (never deduplicated).
    assert_eq!(store.insert_batch(&batch).await.unwrap(), 1);
    assert_eq!(store.insert_batch(&[]).await.unwrap(), 0);
}

/// A batch is one deployment's: a row of another deployment is refused before anything is
/// written, and nothing of the batch is committed.
#[ignore = "docker"]
#[tokio::test]
async fn insert_batch_refuses_mixed_deployments_and_writes_nothing() {
    let pool = fresh_pool().await;
    let store = PgAuditEventStore::new(pool.clone(), me());
    let instance = Uuid::new_v4();
    let batch = vec![
        row(&dep_a(), instance, 1, "INSTANCE_STARTED"),
        row(&dep_b(), instance, 2, "NODE_ENTERED"),
    ];
    assert!(store.insert_batch(&batch).await.is_err());
    assert_eq!(count(&pool, &dep_a(), instance).await, 0);
    assert_eq!(count(&pool, &dep_b(), instance).await, 0);
}

/// Two batches of the same instances, written concurrently with their instances in opposite
/// orders, never deadlock (the batch takes the per-instance ordinal locks in one global order)
/// and leave each journal dense.
#[ignore = "docker"]
#[tokio::test]
async fn concurrent_batches_over_the_same_instances_neither_deadlock_nor_gap() {
    let pool = fresh_pool().await;
    let store = PgAuditEventStore::new(pool, me());
    let instances: Vec<Uuid> = (0..8).map(|_| Uuid::new_v4()).collect();
    let writers: Vec<_> = (0..8)
        .map(|w| {
            let store = store.clone();
            let mut order = instances.clone();
            if w % 2 == 1 {
                order.reverse();
            }
            tokio::spawn(async move {
                let batch: Vec<AuditEventRow> = order
                    .iter()
                    .map(|i| row(&dep_a(), *i, w + 1, "NODE_ENTERED"))
                    .collect();
                store.insert_batch(&batch).await.unwrap()
            })
        })
        .collect();
    for writer in writers {
        assert_eq!(writer.await.unwrap(), 8);
    }
    for instance in instances {
        let all = store
            .list_for_instance_after_ordinal(&dep_a(), instance, 0, 100)
            .await
            .unwrap();
        assert_eq!(
            all.iter().map(|r| r.ordinal.unwrap()).collect::<Vec<_>>(),
            (1..=8).collect::<Vec<i64>>()
        );
    }
}

/// A row with a spool reference, as the shipper writes it.
fn shipped(row: AuditEventRow, spool_ref: &str) -> AuditEventRow {
    AuditEventRow {
        spool_ref: Some(spool_ref.to_string()),
        attempt: None,
        ..row
    }
}

/// A re-shipped spool record is dropped by its `spool_ref`, including the rows the
/// `(deployment, instance, seq)` index cannot dedup: a deployment-level row and a transport row.
#[ignore = "docker"]
#[tokio::test]
async fn spool_ref_dedups_reshipped_rows() {
    let pool = fresh_audit_pool().await;
    let store = PgAuditEventStore::new(pool.clone(), me());
    let spool = Uuid::new_v4().to_string();
    let instance = Uuid::new_v4();
    let deployment_level = AuditEventRow {
        instance_id: None,
        seq: 0,
        ..row(&dep_a(), instance, 0, "http.RECEIVED")
    };
    let transport = row(&dep_a(), instance, 0, "http.SENT");
    let batch = vec![
        shipped(
            row(&dep_a(), instance, 1, "INSTANCE_STARTED"),
            &format!("{spool}:1"),
        ),
        shipped(transport, &format!("{spool}:2")),
        shipped(deployment_level, &format!("{spool}:3")),
    ];
    assert_eq!(store.insert_batch(&batch).await.unwrap(), 3);
    // The shipper crashed before its checkpoint: the same records arrive again.
    assert_eq!(
        store.insert_batch(&batch).await.unwrap(),
        0,
        "a re-ship writes nothing"
    );
    for record in &batch {
        assert!(
            !store.insert(record).await.unwrap(),
            "nor does a single re-ship"
        );
    }
    let total: i64 = sqlx::query_scalar("SELECT count(*) FROM audit_event")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(total, 3);
}

/// The 0.8 replay dedup on `(deployment, instance, seq)` is unchanged, whether or not the
/// re-emit carries a (new) spool reference: the step re-run after a crash re-emits the same
/// numbers under the next spool records.
#[ignore = "docker"]
#[tokio::test]
async fn instance_row_dedup_unchanged() {
    let pool = fresh_audit_pool().await;
    let store = PgAuditEventStore::new(pool.clone(), me());
    let spool = Uuid::new_v4().to_string();
    let instance = Uuid::new_v4();
    assert!(store
        .insert(&shipped(
            row(&dep_a(), instance, 1, "INSTANCE_STARTED"),
            &format!("{spool}:7")
        ))
        .await
        .unwrap());
    assert!(
        !store
            .insert(&shipped(
                row(&dep_a(), instance, 1, "INSTANCE_STARTED"),
                &format!("{spool}:9")
            ))
            .await
            .unwrap(),
        "a re-emit under a new spool record is still the same (instance, seq)"
    );
    assert!(
        !store
            .insert(&row(&dep_a(), instance, 1, "INSTANCE_STARTED"))
            .await
            .unwrap(),
        "and so is one without a reference"
    );
    assert_eq!(count(&pool, &dep_a(), instance).await, 1);
}

/// A fresh audit database gets the audit family and nothing else, with its own
/// ledger.
#[ignore = "docker"]
#[tokio::test]
async fn audit_family_applies_to_fresh_db() {
    let pool = fresh_audit_pool().await;
    let history: Vec<i64> =
        sqlx::query_scalar("SELECT version FROM sutra_schema_history ORDER BY version")
            .fetch_all(&pool)
            .await
            .unwrap();
    assert_eq!(
        history,
        vec![201, 202, 203, 204, 205, 206, 207, 208, 209, 210, 212, 213, 214, 215, 216]
    );
    let tables: Vec<String> = sqlx::query_scalar(
        "SELECT table_name::text FROM information_schema.tables \
         WHERE table_schema = 'public' ORDER BY table_name",
    )
    .fetch_all(&pool)
    .await
    .unwrap();
    assert_eq!(
        tables,
        vec![
            "audit_deployment",
            "audit_engine",
            "audit_erasure",
            "audit_event",
            "audit_older_writer",
            "audit_point",
            "sutra_schema_history"
        ]
    );
    let spool_ref: Option<String> = sqlx::query_scalar(
        "SELECT indexdef FROM pg_indexes WHERE indexname = 'audit_event_spool_ref'",
    )
    .fetch_optional(&pool)
    .await
    .unwrap();
    assert!(
        spool_ref.is_some_and(|def| def.contains("UNIQUE")),
        "the V205 unique index exists"
    );
}

/// A shipped batch spans deployments in one transaction, under each row's own
/// RLS scope, and a re-ship of it writes nothing.
#[ignore = "docker"]
#[tokio::test]
async fn shipped_batch_spans_deployments_once() {
    let pool = fresh_audit_pool().await;
    let store = PgAuditEventStore::new(pool.clone(), me());
    let spool = Uuid::new_v4().to_string();
    let (a, b) = (Uuid::new_v4(), Uuid::new_v4());
    let batch = vec![
        shipped(
            row(&dep_a(), a, 1, "INSTANCE_STARTED"),
            &format!("{spool}:1"),
        ),
        shipped(
            row(&dep_b(), b, 1, "INSTANCE_STARTED"),
            &format!("{spool}:2"),
        ),
        shipped(row(&dep_a(), a, 2, "NODE_ENTERED"), &format!("{spool}:3")),
    ];
    assert_eq!(store.insert_shipped(&batch).await.unwrap().inserted, 3);
    assert_eq!(
        store.insert_shipped(&batch).await.unwrap().inserted,
        0,
        "a re-ship writes nothing"
    );
    let journal = store.list_for_instance(&dep_a(), a, 0, 10).await.unwrap();
    assert_eq!(
        journal.iter().map(|r| r.seq).collect::<Vec<_>>(),
        vec![1, 2],
        "each instance keeps its order"
    );
    assert_eq!(count(&pool, &dep_b(), b).await, 1);
}

/// The retention sweep's media lookup reads the V204 partial index, never the whole journal: on a
/// journal dominated by non-media events it is one probe of a small index, where a sequential scan
/// would read every row on every tick.
#[ignore = "docker"]
#[tokio::test]
async fn the_expired_media_lookup_uses_the_media_index_not_a_journal_scan() {
    let pool = fresh_audit_pool().await;
    // 200 000 ordinary events over 200 instances (the journal-ordinal trigger takes one advisory
    // lock per instance, so a statement must not touch too many), plus a handful of media events
    // (one already erased).
    sqlx::query(
        "INSERT INTO audit_event (deployment_id, instance_id, seq, at, event_type, payload_json, engine) \
         SELECT $1, md5((g / 1000)::text)::uuid, g, now(), 'NODE_COMPLETED', '{\"x\":1}', $2 \
         FROM generate_series(1, 200000) g",
    )
    .bind(dep_a().as_str())
    .bind(me().key())
    .execute(&pool)
    .await
    .unwrap();
    sqlx::query(
        "INSERT INTO audit_event (deployment_id, instance_id, seq, at, event_type, payload_json, engine) \
         SELECT $1, gen_random_uuid(), 2, now(), 'NODE_COMPLETED', \
                CASE WHEN g = 1 THEN '{\"media\":[],\"mediaErasure\":{}}' ELSE '{\"media\":[]}' END, $2 \
         FROM generate_series(1, 5) g",
    )
    .bind(dep_a().as_str())
    .bind(me().key())
    .execute(&pool)
    .await
    .unwrap();
    sqlx::query("ANALYZE audit_event")
        .execute(&pool)
        .await
        .unwrap();

    let mut conn = pool.acquire().await.unwrap();
    sqlx::query(&format!(
        "PREPARE expired_media(text, bigint, float8, bigint, bigint) AS {}",
        sutra_persistence::stores::list_media_page_sql()
    ))
    .execute(&mut *conn)
    .await
    .unwrap();
    // A generic plan, as the engine's prepared statement gets once it is reused.
    sqlx::query("SET plan_cache_mode = force_generic_plan")
        .execute(&mut *conn)
        .await
        .unwrap();
    let plan: Vec<String> = sqlx::query_scalar(&format!(
        "EXPLAIN EXECUTE expired_media('{}', 0, 604800, 1000, {})",
        dep_a().as_str(),
        me().key()
    ))
    .fetch_all(&mut *conn)
    .await
    .unwrap();
    let plan = plan.join("\n");
    assert!(plan.contains("audit_event_media_pending"), "{plan}");
    assert!(!plan.contains("Seq Scan on audit_event"), "{plan}");
}

/// A row of attempt `id` from `base`, begun `secs` seconds into the test.
fn attempt_row(
    instance: Uuid,
    seq: i32,
    node: &str,
    id: &str,
    base: i32,
    secs: i64,
    spool_ref: &str,
) -> AuditEventRow {
    AuditEventRow {
        node_id: Some(node.to_string()),
        spool_ref: Some(spool_ref.to_string()),
        attempt: Some(sutra_persistence::stores::AuditRowAttempt {
            id: id.to_string(),
            base,
            at: time::OffsetDateTime::UNIX_EPOCH + time::Duration::seconds(1_800_000_000 + secs),
        }),
        ..row(&dep_a(), instance, seq, "NODE_LEFT")
    }
}

fn doubtful(row: AuditEventRow, reason: &str) -> AuditEventRow {
    AuditEventRow {
        undecided: Some(reason.to_string()),
        ..row
    }
}

async fn journal(pool: &sqlx::PgPool, instance: Uuid) -> Vec<(i32, String)> {
    sqlx::query_as(
        "SELECT seq, node_id FROM audit_event WHERE deployment_id = $1 AND instance_id = $2 \
         ORDER BY seq",
    )
    .bind(dep_a().as_str())
    .bind(instance)
    .fetch_all(pool)
    .await
    .unwrap()
}

/// A step re-run from the same base after a lost commit took another path, and nobody could ask
/// the database how the first attempt ended. The re-run replaces the doubtful attempt entirely
/// (its extra seq too), a re-ship changes nothing, and the next pass numbers on without colliding
/// with the lost attempt's seqs.
#[ignore = "docker"]
#[tokio::test]
async fn replayed_step_with_different_path_keeps_committed_audit() {
    let pool = fresh_audit_pool().await;
    let store = PgAuditEventStore::new(pool.clone(), me());
    let i = Uuid::new_v4();
    store
        .insert_shipped(&[
            attempt_row(i, 1, "Start", "a0", 0, 0, "s:1"),
            attempt_row(i, 2, "Park", "a0", 0, 0, "s:2"),
            doubtful(
                attempt_row(i, 3, "TimerPath", "a1", 2, 10, "s:3"),
                "query-failed",
            ),
            doubtful(
                attempt_row(i, 4, "TimerPath2", "a1", 2, 10, "s:4"),
                "query-failed",
            ),
        ])
        .await
        .unwrap();
    let rerun = [attempt_row(i, 3, "ReplyPath", "a2", 2, 20, "s:5")];
    store.insert_shipped(&rerun).await.unwrap();
    store.insert_shipped(&rerun).await.unwrap();
    assert_eq!(
        journal(&pool, i).await,
        vec![
            (1, "Start".into()),
            (2, "Park".into()),
            (3, "ReplyPath".into())
        ]
    );
    // The next pass, from the committed high-water 3: seq 4 is free again.
    store
        .insert_shipped(&[attempt_row(i, 4, "End", "a3", 3, 30, "s:6")])
        .await
        .unwrap();
    assert_eq!(journal(&pool, i).await.last(), Some(&(4, "End".into())));
}

/// Both attempts in one shipped batch: only the later one is written.
#[ignore = "docker"]
#[tokio::test]
async fn crash_before_commit_keeps_only_the_rerun() {
    let pool = fresh_audit_pool().await;
    let store = PgAuditEventStore::new(pool.clone(), me());
    let i = Uuid::new_v4();
    store
        .insert_shipped(&[
            doubtful(attempt_row(i, 1, "Lost", "a1", 0, 0, "s:1"), "status-gone"),
            doubtful(attempt_row(i, 2, "Lost2", "a1", 0, 0, "s:2"), "status-gone"),
            attempt_row(i, 1, "Kept", "a2", 0, 5, "s:3"),
        ])
        .await
        .unwrap();
    assert_eq!(journal(&pool, i).await, vec![(1, "Kept".into())]);
}

/// A dead replica's spool, shipped after the re-run on another replica committed,
/// brings the earlier attempt late, undecided because no database could be asked: it is removed.
#[ignore = "docker"]
#[tokio::test]
async fn late_superseded_attempt_from_another_spool_is_dropped() {
    let pool = fresh_audit_pool().await;
    let store = PgAuditEventStore::new(pool.clone(), me());
    let i = Uuid::new_v4();
    store
        .insert_shipped(&[attempt_row(i, 1, "Kept", "b-later", 0, 50, "spool-b:1")])
        .await
        .unwrap();
    store
        .insert_shipped(&[
            doubtful(
                attempt_row(i, 1, "Lost", "a-earlier", 0, 10, "spool-a:1"),
                "no-database",
            ),
            doubtful(
                attempt_row(i, 2, "Lost2", "a-earlier", 0, 10, "spool-a:2"),
                "no-database",
            ),
        ])
        .await
        .unwrap();
    assert_eq!(journal(&pool, i).await, vec![(1, "Kept".into())]);
}

/// A cancel is the end of an instance: recorded media of a cancelled instance is due for erasure
/// once that event is past the retention.
#[ignore = "docker"]
#[tokio::test]
async fn a_cancelled_instances_media_is_listed_for_erasure() {
    let pool = fresh_audit_pool().await;
    let store = PgAuditEventStore::new(pool, me());
    let instance = Uuid::new_v4();
    let old = now_micros() - time::Duration::days(10);
    let mut media = row(&dep_a(), instance, 1, "NODE_LEFT");
    media.at = old;
    media.payload_json = "{\"media\":[]}".to_string();
    store.insert(&media).await.unwrap();
    let mut cancel = row(&dep_a(), instance, 1, "SUTRA.INSTANCE_CANCELLED");
    cancel.at = old;
    store.insert(&cancel).await.unwrap();

    let week = std::time::Duration::from_secs(7 * 24 * 3600);
    let page = store.list_media_page(&dep_a(), 0, week, 10).await.unwrap();
    assert_eq!(page.len(), 1);
    assert!(page[0].terminal_event_expired);
}

/// An engine database restored to an earlier moment runs an instance again from an older number:
/// the numbers it writes are already stored, by a pass from another base. Both are kept.
#[ignore = "docker"]
#[tokio::test]
async fn two_attempts_with_one_number_are_both_kept() {
    let pool = fresh_audit_pool().await;
    let store = PgAuditEventStore::new(pool.clone(), me());
    let i = Uuid::new_v4();
    let pass = |id: &str, base: i32, secs: i64, seqs: std::ops::RangeInclusive<i32>| {
        seqs.map(|seq| attempt_row(i, seq, "N", id, base, secs, &format!("{id}:{seq}")))
            .collect::<Vec<_>>()
    };
    store
        .insert_shipped(&pass("a0", 0, 0, 1..=3))
        .await
        .unwrap();
    store
        .insert_shipped(&pass("a1", 3, 10, 4..=8))
        .await
        .unwrap();
    store
        .insert_shipped(&pass("a2", 2, 20, 3..=7))
        .await
        .unwrap();

    let rerun: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM audit_event WHERE instance_id = $1 AND attempt_id = 'a2'",
    )
    .bind(i)
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(rerun, 5, "every row of the rerun is stored");
}

const HOUR: std::time::Duration = std::time::Duration::from_secs(3600);

/// The deployments on this engine's list.
async fn listed(store: &PgAuditEventStore) -> Vec<DeploymentId> {
    store
        .list_deployments()
        .await
        .unwrap()
        .into_iter()
        .map(|d| d.id)
        .collect()
}

/// Make `dep`'s entry on the deployment list as old as `age`.
async fn age_deployment(pool: &sqlx::PgPool, dep: &DeploymentId, age: std::time::Duration) {
    sqlx::query(
        "UPDATE audit_deployment SET last_written_at = now() - make_interval(secs => $2) \
         WHERE deployment_id = $1",
    )
    .bind(dep.as_str())
    .bind(age.as_secs_f64())
    .execute(pool)
    .await
    .unwrap();
}

/// The retention sweep runs under a role bound by row-level security, which cannot find a
/// deployment it has not been told of from the journal: the list names it.
#[ignore = "docker"]
#[tokio::test]
async fn audit_rows_of_an_unknown_deployment_can_be_listed() {
    let (pool, db) = fresh_pool_named().await;
    let writer = create_app_role(&pool, &["audit_event"]).await;
    // The writing role has no right on the list: a shipped batch needs none.
    let written = PgAuditEventStore::new(role_pool(&db, &writer).await, me());
    written
        .insert_shipped(&[shipped(
            row(&dep_b(), Uuid::new_v4(), 1, "INSTANCE_STARTED"),
            "s:1",
        )])
        .await
        .unwrap();

    let sweeper = create_app_role(&pool, &["audit_event", "audit_deployment"]).await;
    let store = PgAuditEventStore::new(role_pool(&db, &sweeper).await, me());
    assert_eq!(listed(&store).await, vec![dep_b()]);
}

/// The first fill: rows written before the list existed.
#[ignore = "docker"]
#[tokio::test]
async fn the_deployment_list_is_filled_from_existing_rows() {
    let pool = fresh_audit_pool_below(208).await;
    let store = PgAuditEventStore::new(pool.clone(), me());
    for (dep, seq) in [(dep_b(), 1), (dep_a(), 1), (dep_a(), 2)] {
        sqlx::query(
            "INSERT INTO audit_event (deployment_id, instance_id, seq, at, event_type) \
             VALUES ($1, gen_random_uuid(), $2, now(), 'INSTANCE_STARTED')",
        )
        .bind(dep.as_str())
        .bind(seq)
        .execute(&pool)
        .await
        .unwrap();
    }
    apply_audit_migrations(&pool, i64::MAX).await;
    let entries: Vec<(String, i64)> =
        sqlx::query_as("SELECT deployment_id::text, engine FROM audit_deployment ORDER BY 1")
            .fetch_all(&pool)
            .await
            .unwrap();
    assert_eq!(
        entries,
        vec![
            (dep_a().as_str().to_owned(), 0),
            (dep_b().as_str().to_owned(), 0)
        ]
    );
    assert!(listed(&store).await.is_empty(), "none is this engine's");
}

/// A batch writes the deployment's entry at most once an hour, and the batch's own transaction
/// holds no lock on it.
#[ignore = "docker"]
#[tokio::test]
async fn a_second_batch_within_the_hour_does_not_touch_the_list() {
    let pool = fresh_audit_pool().await;
    let store = PgAuditEventStore::new(pool.clone(), me());
    let instance = Uuid::new_v4();
    let version = || async {
        sqlx::query_scalar::<_, String>(
            "SELECT xmin::text FROM audit_deployment WHERE deployment_id = $1",
        )
        .bind(dep_a().as_str())
        .fetch_one(&pool)
        .await
        .unwrap()
    };
    store
        .insert_shipped(&[shipped(
            row(&dep_a(), instance, 1, "INSTANCE_STARTED"),
            "s:1",
        )])
        .await
        .unwrap();
    let first = version().await;
    store
        .insert_shipped(&[shipped(row(&dep_a(), instance, 2, "NODE_ENTERED"), "s:2")])
        .await
        .unwrap();
    assert_eq!(version().await, first);

    let mut batch = pool.begin().await.unwrap();
    PgAuditEventStore::insert_in(&mut batch, me(), &row(&dep_a(), instance, 3, "NODE_LEFT"))
        .await
        .unwrap();
    sqlx::query("SELECT 1 FROM audit_deployment WHERE deployment_id = $1 FOR UPDATE NOWAIT")
        .bind(dep_a().as_str())
        .execute(&pool)
        .await
        .expect("the open batch holds no lock on the entry");
    batch.commit().await.unwrap();
}

/// Batch A holds instance 1 and goes on to instance 2, which batch B holds, while the entry is due
/// for its refresh: neither waits for the other on the list, so there is no deadlock.
#[ignore = "docker"]
#[tokio::test]
async fn two_overlapping_batches_of_one_deployment_both_finish() {
    let pool = fresh_audit_pool().await;
    let store = PgAuditEventStore::new(pool.clone(), me());
    let (mut first, mut second) = (Uuid::new_v4(), Uuid::new_v4());
    if first > second {
        std::mem::swap(&mut first, &mut second);
    }
    store
        .insert_shipped(&[shipped(row(&dep_a(), first, 1, "INSTANCE_STARTED"), "s:1")])
        .await
        .unwrap();
    age_deployment(&pool, &dep_a(), 2 * HOUR).await;

    let mut b = pool.begin().await.unwrap();
    sqlx::query("SELECT pg_advisory_xact_lock(hashtextextended($1, 0))")
        .bind(format!("audit_event:{}:{second}", dep_a().as_str()))
        .execute(&mut *b)
        .await
        .unwrap();
    let a = tokio::spawn({
        let store = store.clone();
        async move {
            store
                .insert_shipped(&[
                    shipped(row(&dep_a(), first, 2, "NODE_ENTERED"), "s:2"),
                    shipped(row(&dep_a(), second, 1, "INSTANCE_STARTED"), "s:3"),
                ])
                .await
        }
    });
    tokio::time::sleep(std::time::Duration::from_millis(500)).await;
    assert!(!a.is_finished(), "A waits for B's instance");
    // Due again while A waits: B's trigger refreshes it, which it can only do if A holds no lock.
    age_deployment(&pool, &dep_a(), 2 * HOUR).await;
    PgAuditEventStore::insert_in(&mut b, me(), &row(&dep_a(), second, 2, "NODE_ENTERED"))
        .await
        .expect("B writes while A waits for it");
    b.commit().await.unwrap();
    let written = tokio::time::timeout(std::time::Duration::from_secs(10), a)
        .await
        .expect("A finishes")
        .unwrap()
        .unwrap();
    assert_eq!(written.inserted, 2);
}

/// A deployment with no row left is taken off the list, unless it was written meanwhile.
#[ignore = "docker"]
#[tokio::test]
async fn an_emptied_deployment_is_forgotten_unless_written_meanwhile() {
    let pool = fresh_audit_pool().await;
    let store = PgAuditEventStore::new(pool.clone(), me());
    let instance = Uuid::new_v4();
    let batch = [shipped(
        row(&dep_a(), instance, 1, "INSTANCE_STARTED"),
        "s:1",
    )];
    store.insert_shipped(&batch).await.unwrap();
    age_deployment(&pool, &dep_a(), 48 * HOUR).await;
    assert!(
        !store
            .forget_empty_deployment(&dep_a(), 24 * HOUR)
            .await
            .unwrap(),
        "it still has a row"
    );
    sqlx::query("DELETE FROM audit_event")
        .execute(&pool)
        .await
        .unwrap();

    // The writer comes first: the delete waits for its entry and then finds it changed.
    let mut writer = pool.begin().await.unwrap();
    sqlx::query("SELECT audit_touch_deployments(ARRAY[$1], $2)")
        .bind(dep_a().as_str())
        .bind(me().key())
        .execute(&mut *writer)
        .await
        .unwrap();
    let forget = tokio::spawn({
        let store = store.clone();
        async move { store.forget_empty_deployment(&dep_a(), 24 * HOUR).await }
    });
    tokio::time::sleep(std::time::Duration::from_millis(500)).await;
    writer.commit().await.unwrap();
    assert!(!forget.await.unwrap().unwrap());
    assert_eq!(listed(&store).await.len(), 1);

    // The delete comes first: the writer puts the entry back.
    age_deployment(&pool, &dep_a(), 48 * HOUR).await;
    assert!(store
        .forget_empty_deployment(&dep_a(), 24 * HOUR)
        .await
        .unwrap());
    assert!(listed(&store).await.is_empty());
    store.insert_shipped(&batch).await.unwrap();
    assert_eq!(listed(&store).await.len(), 1);
}

/// The second flag of the media page: nothing at all has happened to the instance for the whole
/// window.
#[ignore = "docker"]
#[tokio::test]
async fn an_instance_quiet_past_the_retention_is_flagged() {
    let pool = fresh_audit_pool().await;
    let store = PgAuditEventStore::new(pool, me());
    let (quiet, busy) = (Uuid::new_v4(), Uuid::new_v4());
    let old = now_micros() - time::Duration::days(10);
    for instance in [quiet, busy] {
        let mut media = row(&dep_a(), instance, 1, "NODE_LEFT");
        media.at = old;
        media.payload_json = "{\"media\":[]}".to_string();
        store.insert(&media).await.unwrap();
    }
    store
        .insert(&row(&dep_a(), busy, 2, "NODE_ENTERED"))
        .await
        .unwrap();

    let page = store
        .list_media_page(&dep_a(), 0, 7 * 24 * HOUR, 10)
        .await
        .unwrap();
    let flags: Vec<(Uuid, bool, bool)> = page
        .iter()
        .map(|r| {
            (
                r.instance_id,
                r.terminal_event_expired,
                r.quiet_since_retention,
            )
        })
        .collect();
    assert_eq!(flags, vec![(quiet, false, true), (busy, false, false)]);
}

/// The base of the engine's administration events: a number no pass begins from.
const ADMIN_BASE: i32 = i32::MAX - 1;

/// The events of one instance as `(node, seq)`, in the order [`PgAuditEventStore::list_for_instance`]
/// gives them.
async fn by_seq(store: &PgAuditEventStore, instance: Uuid, after: i32) -> Vec<(String, i32)> {
    store
        .list_for_instance(&dep_a(), instance, after, 100)
        .await
        .unwrap()
        .into_iter()
        .map(|r| (r.node_id.unwrap_or_default(), r.seq))
        .collect()
}

/// A cancel of attempt `id`, begun `secs` seconds into the test, after number `seq`.
fn cancel_row(instance: Uuid, seq: i32, id: &str, secs: i64) -> AuditEventRow {
    AuditEventRow {
        event_type: "SUTRA.INSTANCE_CANCELLED".to_string(),
        ..attempt_row(instance, seq, id, id, ADMIN_BASE, secs, &format!("{id}:1"))
    }
}

fn undecided(row: AuditEventRow) -> AuditEventRow {
    AuditEventRow {
        undecided: Some("not-reached".to_string()),
        ..row
    }
}

fn named(pairs: &[(&str, i32)]) -> Vec<(String, i32)> {
    pairs.iter().map(|(n, s)| (n.to_string(), *s)).collect()
}

/// Two histories that share numbers: by ordinal in the order they reached the store, by number
/// with rows of one number in the order their attempts began, those without one first.
#[ignore = "docker"]
#[tokio::test]
async fn a_history_with_repeated_numbers_reads_in_the_stated_order() {
    let pool = fresh_audit_pool().await;
    let store = PgAuditEventStore::new(pool, me());
    let i = Uuid::new_v4();
    store
        .insert_shipped(&[
            attempt_row(i, 3, "old3", "old", 2, 10, "o:3"),
            attempt_row(i, 4, "old4", "old", 2, 10, "o:4"),
        ])
        .await
        .unwrap();
    store
        .insert_shipped(&[
            attempt_row(i, 2, "new2", "new", 1, 20, "n:2"),
            attempt_row(i, 3, "new3", "new", 1, 20, "n:3"),
            attempt_row(i, 4, "new4", "new", 1, 20, "n:4"),
        ])
        .await
        .unwrap();
    let mut plain = row(&dep_a(), i, 3, "NODE_LEFT");
    plain.node_id = Some("plain3".to_string());
    store.insert(&plain).await.unwrap();

    let by_ordinal = store
        .list_for_instance_after_ordinal(&dep_a(), i, 0, 100)
        .await
        .unwrap();
    assert_eq!(
        by_ordinal
            .iter()
            .map(|r| r.node_id.as_deref().unwrap())
            .collect::<Vec<_>>(),
        ["old3", "old4", "new2", "new3", "new4", "plain3"]
    );
    assert_eq!(
        by_ordinal[0].attempt,
        Some(sutra_persistence::stores::AuditRowAttempt {
            id: "old".to_string(),
            base: 2,
            at: attempt_row(i, 3, "", "old", 2, 10, "").attempt.unwrap().at,
        })
    );
    assert_eq!(by_ordinal[5].attempt, None);
    assert_eq!(
        by_seq(&store, i, 0).await,
        named(&[
            ("new2", 2),
            ("plain3", 3),
            ("old3", 3),
            ("new3", 3),
            ("old4", 4),
            ("new4", 4),
        ])
    );
    assert_eq!(
        by_seq(&store, i, 3).await,
        named(&[("old4", 4), ("new4", 4)])
    );
}

/// A cancel can ship before an older attempt is decided: it keeps the number it brings and so
/// still sorts after that attempt's events.
#[ignore = "docker"]
#[tokio::test]
async fn an_event_with_a_dot_and_an_attempt_keeps_its_number() {
    let pool = fresh_audit_pool().await;
    let store = PgAuditEventStore::new(pool, me());
    let i = Uuid::new_v4();
    store
        .insert_shipped(&[cancel_row(i, 3, "cancel", 20)])
        .await
        .unwrap();
    store
        .insert_shipped(&[
            attempt_row(i, 1, "a", "pass", 0, 10, "p:1"),
            attempt_row(i, 2, "b", "pass", 0, 10, "p:2"),
            attempt_row(i, 3, "c", "pass", 0, 10, "p:3"),
        ])
        .await
        .unwrap();
    assert_eq!(
        by_seq(&store, i, 0).await,
        named(&[("a", 1), ("b", 2), ("c", 3), ("cancel", 3)])
    );
}

#[ignore = "docker"]
#[tokio::test]
async fn a_later_cancel_leaves_an_undecided_one() {
    let pool = fresh_audit_pool().await;
    let store = PgAuditEventStore::new(pool, me());
    let i = Uuid::new_v4();
    store
        .insert_shipped(&[undecided(cancel_row(i, 2, "first", 10))])
        .await
        .unwrap();
    assert_eq!(
        store.list_for_instance(&dep_a(), i, 0, 10).await.unwrap()[0]
            .undecided
            .as_deref(),
        Some("not-reached")
    );
    store
        .insert_shipped(&[cancel_row(i, 2, "second", 20)])
        .await
        .unwrap();
    // Neither is a pass: one cancel does not replace another by its number.
    assert_eq!(
        by_seq(&store, i, 0).await,
        named(&[("first", 2), ("second", 2)])
    );
}

/// An instance that ran on after an undecided cancel was not cancelled. A decided cancel, an
/// undecided pass and a pass from before the cancel change nothing.
#[ignore = "docker"]
#[tokio::test]
async fn a_later_pass_removes_an_undecided_cancel() {
    let pool = fresh_audit_pool().await;
    let store = PgAuditEventStore::new(pool, me());
    let (stored, decided, batched) = (Uuid::new_v4(), Uuid::new_v4(), Uuid::new_v4());
    store
        .insert_shipped(&[
            undecided(cancel_row(stored, 2, "guess", 10)),
            cancel_row(decided, 2, "sure", 10),
        ])
        .await
        .unwrap();
    store
        .insert_shipped(&[
            attempt_row(stored, 1, "before", "p0", 0, 5, "p0:1"),
            undecided(attempt_row(stored, 2, "doubtful", "p1", 1, 15, "p1:2")),
        ])
        .await
        .unwrap();
    assert_eq!(
        by_seq(&store, stored, 0).await,
        named(&[("before", 1), ("guess", 2), ("doubtful", 2)])
    );
    store
        .insert_shipped(&[
            attempt_row(stored, 3, "after", "p2", 2, 20, "p2:3"),
            attempt_row(decided, 3, "after", "p3", 2, 20, "p3:3"),
            undecided(cancel_row(batched, 2, "batched", 10)),
            attempt_row(batched, 3, "after", "p4", 2, 20, "p4:3"),
        ])
        .await
        .unwrap();
    assert_eq!(
        by_seq(&store, stored, 0).await,
        named(&[("before", 1), ("doubtful", 2), ("after", 3)])
    );
    assert_eq!(
        by_seq(&store, decided, 0).await,
        named(&[("sure", 2), ("after", 3)])
    );
    assert_eq!(by_seq(&store, batched, 0).await, named(&[("after", 3)]));
}

/// A row written in clear, with a payload and a masked list.
fn clear_row(instance: Uuid, seq: i32, event_type: &str) -> AuditEventRow {
    AuditEventRow {
        payload_json: "{\"name\":\"Ada\"}".to_string(),
        masked_json: Some("[{\"in\":\"payload\"}]".to_string()),
        redaction_off: true,
        ..row(&dep_a(), instance, seq, event_type)
    }
}

async fn stored_record(
    store: &PgAuditEventStore,
    instance: Uuid,
    seq: i32,
) -> sutra_persistence::stores::AuditEventRecord {
    store
        .list_for_instance(&dep_a(), instance, seq - 1, 1)
        .await
        .unwrap()
        .remove(0)
}

#[ignore = "docker"]
#[tokio::test]
async fn erasure_cuts_the_failure_text_and_keeps_the_masked_list() {
    let pool = fresh_audit_pool().await;
    let store = PgAuditEventStore::new(pool.clone(), me());
    let i = Uuid::new_v4();
    // A code only the text holds, as earlier releases stored it.
    let mut old = row(&dep_a(), i, 1, "INSTANCE_FAILED");
    old.diagnostic_json = Some("{\"error\":\"[SUTRA.RUNTIME.X] no such Ada\"}".to_string());
    store.insert(&old).await.unwrap();
    let mut failed = clear_row(i, 2, "INSTANCE_FAILED");
    failed.diagnostic_code = Some("SUTRA.RUNTIME.Y".to_string());
    failed.diagnostic_json = Some("{\"error\":\"[SUTRA.RUNTIME.Y] Ada refused\"}".to_string());
    store.insert(&failed).await.unwrap();
    let mut other = row(&dep_a(), i, 3, "NODE_LEFT");
    other.diagnostic_json = Some("{\"note\":\"kept\"}".to_string());
    store.insert(&other).await.unwrap();

    assert_eq!(redact(&pool, &dep_a(), i).await.unwrap(), 2);
    let old = stored_record(&store, i, 1).await;
    assert_eq!(
        old.diagnostic_json.as_deref(),
        Some("{\"error\":\"[SUTRA.RUNTIME.X]\"}")
    );
    assert_eq!(old.clear_erased_at, None);
    let failed = stored_record(&store, i, 2).await;
    assert_eq!(
        failed.diagnostic_json.as_deref(),
        Some("{\"error\":\"[SUTRA.RUNTIME.Y]\"}")
    );
    assert_eq!(failed.payload_json, "{}");
    assert_eq!(
        failed.masked_json.as_deref(),
        Some("[{\"in\":\"payload\"}]")
    );
    assert!(failed.redaction_off);
    assert!(failed.clear_erased_at.is_some());
    assert_eq!(
        stored_record(&store, i, 3).await.diagnostic_json.as_deref(),
        Some("{\"note\":\"kept\"}")
    );
    assert_eq!(redact(&pool, &dep_a(), i).await.unwrap(), 0);
}

#[ignore = "docker"]
#[tokio::test]
async fn clear_rows_are_emptied_once_and_media_references_stay() {
    let pool = fresh_audit_pool().await;
    let store = PgAuditEventStore::new(pool, me());
    let (i, other) = (Uuid::new_v4(), Uuid::new_v4());
    let now = now_micros();
    let range = sutra_persistence::stores::ClearRecordRange {
        from: Some(now - time::Duration::hours(1)),
        to: None,
    };
    let mut media = clear_row(i, 2, "NODE_LEFT");
    media.payload_json = "{\"media\":[\"ref\"]}".to_string();
    let mut failed = clear_row(i, 3, "INSTANCE_FAILED");
    failed.diagnostic_json = Some("{\"error\":\"[SUTRA.RUNTIME.Y] Ada refused\"}".to_string());
    let mut early = clear_row(i, 4, "NODE_LEFT");
    early.at = now - time::Duration::days(1);
    let mut unmarked = clear_row(i, 5, "NODE_LEFT");
    unmarked.redaction_off = false;
    for row in [
        &clear_row(i, 1, "NODE_ENTERED"),
        &media,
        &failed,
        &early,
        &unmarked,
        &clear_row(other, 1, "NODE_ENTERED"),
    ] {
        store.insert(row).await.unwrap();
    }

    let (only, dep) = ([i], dep_a());
    let erase = || store.erase_clear_batch(&dep, &range, Some(&only), 2);
    assert_eq!(erase().await.unwrap(), 2);
    assert_eq!(erase().await.unwrap(), 1);
    assert_eq!(erase().await.unwrap(), 0);

    assert_eq!(stored_record(&store, i, 1).await.payload_json, "{}");
    let media = stored_record(&store, i, 2).await;
    assert_eq!(media.payload_json, "{\"media\":[\"ref\"]}");
    assert!(media.clear_erased_at.is_some());
    let failed = stored_record(&store, i, 3).await;
    assert_eq!(
        failed.diagnostic_json.as_deref(),
        Some("{\"error\":\"[SUTRA.RUNTIME.Y]\"}")
    );
    assert!(failed.masked_json.is_some());
    for seq in [4, 5] {
        let kept = stored_record(&store, i, seq).await;
        assert_eq!(kept.payload_json, "{\"name\":\"Ada\"}", "seq {seq}");
        assert_eq!(kept.clear_erased_at, None);
    }
    assert_eq!(
        stored_record(&store, other, 1).await.clear_erased_at,
        None,
        "another instance"
    );

    let all = sutra_persistence::stores::ClearRecordRange::default();
    assert_eq!(
        store
            .erase_clear_batch(&dep_a(), &all, None, 100)
            .await
            .unwrap(),
        2,
        "the early row and the other instance's"
    );
}

/// The insert statements of the release before the marks, word for word: they still write, the
/// new columns take their defaults and a repeat is still dropped.
#[ignore = "docker"]
#[tokio::test]
async fn the_statements_of_the_last_release_run_on_the_migrated_table() {
    let pool = fresh_audit_pool().await;
    let i = Uuid::new_v4();
    let at = now_micros();
    let single = "INSERT INTO audit_event \
         (deployment_id, instance_id, seq, at, event_type, node_id, diagnostic_code, \
          diagnostic_json, payload_json, spool_ref, attempt_id, attempt_base, attempt_at) \
         VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13) \
         ON CONFLICT DO NOTHING";
    let batch = "INSERT INTO audit_event \
         (deployment_id, instance_id, seq, at, event_type, node_id, diagnostic_code, \
          diagnostic_json, payload_json, spool_ref, attempt_id, attempt_base, attempt_at) \
         SELECT $1, u.instance_id, u.seq, u.at, u.event_type, u.node_id, u.diagnostic_code, \
                u.diagnostic_json, u.payload_json, u.spool_ref, u.attempt_id, u.attempt_base, \
                u.attempt_at \
         FROM UNNEST($2::uuid[], $3::int4[], $4::timestamptz[], $5::text[], $6::text[], \
                     $7::text[], $8::text[], $9::text[], $10::text[], $11::text[], $12::int4[], \
                     $13::timestamptz[]) \
              WITH ORDINALITY AS u(instance_id, seq, at, event_type, node_id, diagnostic_code, \
                                   diagnostic_json, payload_json, spool_ref, attempt_id, \
                                   attempt_base, attempt_at, ord) \
         ORDER BY u.ord \
         ON CONFLICT DO NOTHING";
    let transport = "INSERT INTO audit_event \
         (deployment_id, instance_id, seq, at, event_type, node_id, diagnostic_code, \
          diagnostic_json, payload_json, spool_ref) \
         SELECT $1, $2, COALESCE((SELECT MAX(seq) FROM audit_event \
                                  WHERE deployment_id = $1 AND instance_id = $2 \
                                    AND event_type NOT LIKE '%.%'), 1), \
                $3, $4, $5, $6, $7, $8, $9 \
         ON CONFLICT DO NOTHING";
    let none: Option<String> = None;

    for expected in [1, 0] {
        let written = sqlx::query(single)
            .bind(dep_a().as_str())
            .bind(i)
            .bind(1)
            .bind(at)
            .bind("INSTANCE_STARTED")
            .bind(&none)
            .bind(&none)
            .bind(&none)
            .bind("{}")
            .bind("old:1")
            .bind("attempt")
            .bind(0)
            .bind(at)
            .execute(&pool)
            .await
            .unwrap()
            .rows_affected();
        assert_eq!(written, expected, "single");

        let written = sqlx::query(batch)
            .bind(dep_a().as_str())
            .bind(vec![i])
            .bind(vec![2])
            .bind(vec![at])
            .bind(vec!["NODE_ENTERED"])
            .bind(vec![none.clone()])
            .bind(vec![none.clone()])
            .bind(vec![none.clone()])
            .bind(vec!["{}"])
            .bind(vec!["old:2"])
            .bind(vec!["attempt"])
            .bind(vec![0])
            .bind(vec![at])
            .execute(&pool)
            .await
            .unwrap()
            .rows_affected();
        assert_eq!(written, expected, "batch");

        let written = sqlx::query(transport)
            .bind(dep_a().as_str())
            .bind(i)
            .bind(at)
            .bind("http.SENT")
            .bind(&none)
            .bind(&none)
            .bind(&none)
            .bind("{}")
            .bind("old:3")
            .execute(&pool)
            .await
            .unwrap()
            .rows_affected();
        assert_eq!(written, expected, "transport");
    }

    let marks: Vec<(Option<String>, Option<String>, bool, bool)> = sqlx::query_as(
        "SELECT undecided, masked_json, redaction_off, clear_erased_at IS NULL FROM audit_event",
    )
    .fetch_all(&pool)
    .await
    .unwrap();
    assert_eq!(marks, vec![(None, None, false, true); 3]);
}

/// A migration stopped part-way through the index script runs the whole script again.
#[ignore = "docker"]
#[tokio::test]
async fn the_mark_indexes_can_be_built_twice() {
    let pool = fresh_audit_pool_below(210).await;
    let script = include_str!("../../migrations/shipped/audit/V210__audit_event_mark_indexes.sql");
    let sql: String = script
        .lines()
        .filter(|line| !line.starts_with("--"))
        .collect::<Vec<_>>()
        .join("\n");
    for statement in sql.split(';').take(3) {
        sqlx::raw_sql(statement).execute(&pool).await.unwrap();
    }
    apply_audit_migrations(&pool, i64::MAX).await;
    // And once more over the finished result.
    sqlx::query("DELETE FROM sutra_schema_history WHERE version = 210")
        .execute(&pool)
        .await
        .unwrap();
    apply_audit_migrations(&pool, i64::MAX).await;

    let indexes: Vec<String> = sqlx::query_scalar(
        "SELECT c.relname::text FROM pg_index i JOIN pg_class c ON c.oid = i.indexrelid \
         WHERE i.indrelid = 'audit_event'::regclass AND i.indisvalid \
           AND c.relname IN ('audit_event_seq_unique', 'audit_event_seq_attempt_unique', \
                             'audit_event_undecided', 'audit_event_clear') \
         ORDER BY 1",
    )
    .fetch_all(&pool)
    .await
    .unwrap();
    assert_eq!(
        indexes,
        [
            "audit_event_clear",
            "audit_event_seq_attempt_unique",
            "audit_event_undecided"
        ]
    );
}

/// A deployment the engine database holds an archive of and no recorded owner.
/// A cancel held while its outcome was asked can ship after the pass that shows the instance ran
/// on: it is then not stored. Only a decided pass that began later says so.
#[ignore = "docker"]
#[tokio::test]
async fn an_undecided_cancel_after_a_stored_later_pass_is_left_out() {
    let pool = fresh_audit_pool().await;
    let store = PgAuditEventStore::new(pool, me());
    let (ran_on, earlier, doubtful) = (Uuid::new_v4(), Uuid::new_v4(), Uuid::new_v4());
    store
        .insert_shipped(&[
            attempt_row(ran_on, 3, "after", "p1", 2, 20, "p1:3"),
            attempt_row(earlier, 1, "before", "p2", 0, 5, "p2:1"),
            undecided(attempt_row(doubtful, 3, "maybe", "p3", 2, 20, "p3:3")),
            // A later event with a dot is no pass.
            AuditEventRow {
                event_type: "SUTRA.SUBJECT_ERASED".to_string(),
                ..attempt_row(doubtful, 4, "other", "p4", 3, 30, "p4:4")
            },
        ])
        .await
        .unwrap();
    let written = store
        .insert_shipped(&[
            undecided(cancel_row(ran_on, 2, "guess1", 10)),
            undecided(cancel_row(earlier, 2, "guess2", 10)),
        ])
        .await
        .unwrap();
    // Both cancels are written; the one of the instance that ran on is removed again.
    assert_eq!(written.inserted, 2);
    assert_eq!(by_seq(&store, ran_on, 0).await, named(&[("after", 3)]));
    assert_eq!(
        by_seq(&store, earlier, 0).await,
        named(&[("before", 1), ("guess2", 2)])
    );

    // Neither an undecided pass nor a later event with a dot leaves it out.
    store
        .insert_shipped(&[undecided(cancel_row(doubtful, 2, "guess3", 10))])
        .await
        .unwrap();
    assert_eq!(
        by_seq(&store, doubtful, 0).await,
        named(&[("guess3", 2), ("maybe", 3), ("other", 4)])
    );
}

/// A row without an attempt whose number is taken is lost, and reported; a repeat of a record
/// already stored is not.
#[ignore = "docker"]
#[tokio::test]
async fn a_dropped_engine_row_is_reported_and_a_repeat_is_not() {
    let pool = fresh_audit_pool().await;
    let store = PgAuditEventStore::new(pool.clone(), me());
    let i = Uuid::new_v4();
    let at = |seq: i32, spool_ref: &str| shipped(row(&dep_a(), i, seq, "NODE_LEFT"), spool_ref);

    let first = store.insert_shipped(&[at(1, "s:1")]).await.unwrap();
    assert_eq!((first.inserted, first.dropped), (1, vec![]));

    let taken = store
        .insert_shipped(&[at(1, "s:2"), at(2, "s:3")])
        .await
        .unwrap();
    assert_eq!(taken.inserted, 1);
    assert_eq!(
        taken.dropped,
        vec![DroppedAuditRow {
            deployment: dep_a(),
            instance_id: Some(i),
            seq: 1,
            event_type: "NODE_LEFT".to_string(),
            spool_ref: "s:2".to_string(),
        }]
    );

    let repeat = store
        .insert_shipped(&[at(1, "s:1"), at(2, "s:3")])
        .await
        .unwrap();
    assert_eq!((repeat.inserted, repeat.dropped), (0, vec![]));

    let twice = store
        .insert_shipped(&[at(3, "s:4"), at(3, "s:4")])
        .await
        .unwrap();
    assert_eq!((twice.inserted, twice.dropped), (1, vec![]));

    // An undecided cancel of an instance that ran on is written and removed again, not lost.
    store
        .insert_shipped(&[attempt_row(i, 4, "End", "a1", 3, 30, "s:5")])
        .await
        .unwrap();
    let left_out = store
        .insert_shipped(&[undecided(cancel_row(i, 3, "cancel", 20))])
        .await
        .unwrap();
    assert_eq!((left_out.inserted, left_out.dropped), (1, vec![]));
    assert!(!nodes(&pool, i).await.contains(&"cancel".to_string()));
}

/// The nodes stored for one instance, sorted.
async fn nodes(pool: &sqlx::PgPool, instance: Uuid) -> Vec<String> {
    let mut nodes: Vec<String> = journal(pool, instance)
        .await
        .into_iter()
        .map(|(_, node)| node)
        .collect();
    nodes.sort();
    nodes
}

/// An engine database restored to an earlier moment runs a step again from the number it stood
/// at. Both passes committed, so both stay, whether they ship in two batches or in one.
#[ignore = "docker"]
#[tokio::test]
async fn a_rerun_from_the_same_number_keeps_the_committed_pass() {
    let pool = fresh_audit_pool().await;
    let store = PgAuditEventStore::new(pool.clone(), me());
    let (two, one) = (Uuid::new_v4(), Uuid::new_v4());
    let lost = |i: Uuid| attempt_row(i, 3, "lost", "a1", 2, 10, &format!("{i}:1"));
    let rerun = |i: Uuid| attempt_row(i, 3, "rerun", "a2", 2, 20, &format!("{i}:2"));
    store.insert_shipped(&[lost(two)]).await.unwrap();
    store.insert_shipped(&[rerun(two)]).await.unwrap();
    store
        .insert_shipped(&[lost(one), rerun(one)])
        .await
        .unwrap();
    assert_eq!(nodes(&pool, two).await, ["lost", "rerun"]);
    assert_eq!(nodes(&pool, one).await, ["lost", "rerun"]);
}

/// A later attempt from the same base replaces a doubtful one only where the reason shows that the
/// step did not commit, in either order of shipping.
#[ignore = "docker"]
#[tokio::test]
async fn a_later_attempt_replaces_one_nobody_could_decide() {
    let pool = fresh_audit_pool().await;
    let store = PgAuditEventStore::new(pool.clone(), me());
    let replaceable = sutra_persistence::stores::REPLACEABLE_UNDECIDED;
    let kept = ["other-database", "other-timeline", "behind", "not-reached"];
    for (reason, goes) in replaceable
        .iter()
        .map(|r| (*r, true))
        .chain(kept.iter().map(|r| (*r, false)))
    {
        for doubtful_first in [true, false] {
            let i = Uuid::new_v4();
            let earlier = doubtful(
                attempt_row(i, 1, "doubtful", "a1", 0, 10, &format!("{i}:1")),
                reason,
            );
            let later = attempt_row(i, 1, "later", "a2", 0, 20, &format!("{i}:2"));
            let order = if doubtful_first {
                [earlier, later]
            } else {
                [later, earlier]
            };
            for row in order {
                store.insert_shipped(&[row]).await.unwrap();
            }
            let expected: &[&str] = if goes {
                &["later"]
            } else {
                &["doubtful", "later"]
            };
            assert_eq!(
                nodes(&pool, i).await,
                expected,
                "{reason}, doubtful first: {doubtful_first}"
            );
        }
    }
}

/// Two batches of one instance overlap: the first has written and not committed when the second
/// writes. The undecided cancel is gone at the end, whichever of the two brought it.
#[ignore = "docker"]
#[tokio::test]
async fn a_cancel_and_a_later_pass_in_overlapping_batches_leave_the_pass() {
    let pool = fresh_audit_pool().await;
    let store = PgAuditEventStore::new(pool.clone(), me());
    for cancel_first in [true, false] {
        // The batch writes its instances in id order: the shared one first, then `held`.
        let (mut shared, mut held) = (Uuid::new_v4(), Uuid::new_v4());
        if shared > held {
            std::mem::swap(&mut shared, &mut held);
        }
        let cancel = undecided(cancel_row(shared, 1, &format!("{shared}-c"), 10));
        let pass = attempt_row(shared, 2, "pass", "b", 1, 20, &format!("{shared}:2"));
        let (first, second) = if cancel_first {
            (cancel, pass)
        } else {
            (pass, cancel)
        };
        let other = shipped(
            row(&dep_a(), held, 1, "INSTANCE_STARTED"),
            &format!("{held}:1"),
        );

        let mut pause = pool.begin().await.unwrap();
        sqlx::query("SELECT pg_advisory_xact_lock(hashtextextended($1, 0))")
            .bind(format!("audit_event:{}:{held}", dep_a().as_str()))
            .execute(&mut *pause)
            .await
            .unwrap();
        let spawn = |batch: Vec<AuditEventRow>| {
            let store = store.clone();
            tokio::spawn(async move { store.insert_shipped(&batch).await })
        };
        let a = spawn(vec![first, other]);
        tokio::time::sleep(std::time::Duration::from_millis(500)).await;
        assert!(!a.is_finished(), "the first batch waits before its commit");
        let b = spawn(vec![second]);
        tokio::time::sleep(std::time::Duration::from_millis(500)).await;
        assert!(!b.is_finished(), "the second batch waits for the instance");
        pause.commit().await.unwrap();
        a.await.unwrap().unwrap();
        b.await.unwrap().unwrap();

        let types: Vec<String> =
            sqlx::query_scalar("SELECT event_type FROM audit_event WHERE instance_id = $1")
                .bind(shared)
                .fetch_all(&pool)
                .await
                .unwrap();
        assert_eq!(types, ["NODE_LEFT"], "cancel first: {cancel_first}");
    }
}
