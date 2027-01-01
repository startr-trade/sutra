//! Engines that share an audit database (`V213`): each row names its engine, every statement binds
//! it, and the policy holds also the owner of the table to the engine of the session.

use std::process::Command;
use std::time::Duration;

use sqlx::{PgPool, Row};
use sutra_persistence::scope::{begin_audit_tx, begin_deployment_tx, AuditOwner};
use sutra_persistence::step::carry_instance_journal;
use sutra_persistence::stores::{
    audit_adoption_statements_sql, delete_expired_batch_sql, history_by_ordinal_sql,
    list_media_page_sql, AdoptionRefusal, AdoptionStep, AuditEventRow, ClearRecordRange,
    EmptiedRows, EngineEntry, EngineRange, PgAuditAcrossStore, PgAuditEventStore, RangeCount,
    RangeLeft, RouteStep, RowsElsewhere,
};
use sutra_persistence::DeploymentId;
use uuid::Uuid;

use crate::fixture::{
    apply_audit_migrations, container_id, create_app_role, dep_a, dep_b, fresh_audit_pool_below,
    now_micros, role_pool,
};

const DAY: Duration = Duration::from_secs(24 * 60 * 60);
const NO_ENGINE: &str = "audit_event: this session has not said which engine it reads for";

fn me() -> AuditOwner {
    AuditOwner::of("db-1")
}

fn them() -> AuditOwner {
    AuditOwner::of("db-2")
}

/// An audit database whose tables and functions belong to a role that is no superuser, as an
/// engine's own database does.
struct Owned {
    superuser: PgPool,
    db: String,
    role: String,
    owner: PgPool,
}

async fn owned_below(version: i64) -> Owned {
    let superuser = fresh_audit_pool_below(0).await;
    let db: String = sqlx::query_scalar("SELECT current_database()")
        .fetch_one(&superuser)
        .await
        .unwrap();
    // The role that runs the migrations owns the ledger too.
    sqlx::query("DROP TABLE sutra_schema_history")
        .execute(&superuser)
        .await
        .unwrap();
    let role = create_app_role(&superuser, &[]).await;
    sqlx::query(&format!("GRANT ALL ON SCHEMA public TO {role}"))
        .execute(&superuser)
        .await
        .unwrap();
    let owner = role_pool(&db, &role).await;
    apply_audit_migrations(&owner, version).await;
    Owned {
        superuser,
        db,
        role,
        owner,
    }
}

async fn owned() -> Owned {
    owned_below(i64::MAX).await
}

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
        payload_json: r#"{"name":"value"}"#.to_string(),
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

/// A row written straight into the table, under `engine` (0: none), by a superuser.
async fn put(pool: &PgPool, dep: &DeploymentId, instance: Uuid, seq: i32, engine: i64) -> i64 {
    sqlx::query_scalar(
        "INSERT INTO audit_event \
           (deployment_id, instance_id, seq, at, event_type, payload_json, engine) \
         VALUES ($1, $2, $3, now(), 'NODE_ENTERED', '{\"name\":\"value\"}', $4) RETURNING id",
    )
    .bind(dep.as_str())
    .bind(instance)
    .bind(seq)
    .bind(engine)
    .fetch_one(pool)
    .await
    .unwrap()
}

/// `(engine, ordinal, seq, payload)` of an instance's rows, by ordinal, read over all engines.
async fn rows(pool: &PgPool, instance: Uuid) -> Vec<(i64, i64, i32, String)> {
    sqlx::query_as(
        "SELECT engine, ordinal, seq, payload_json FROM audit_event \
         WHERE instance_id = $1 ORDER BY ordinal, id",
    )
    .bind(instance)
    .fetch_all(pool)
    .await
    .unwrap()
}

async fn count_of(pool: &PgPool, engine: i64) -> i64 {
    sqlx::query_scalar("SELECT COUNT(*) FROM audit_event WHERE engine = $1")
        .bind(engine)
        .fetch_one(pool)
        .await
        .unwrap()
}

fn refused(error: sqlx::Error) -> (String, String) {
    let db = error.as_database_error().expect("a database error");
    (
        db.code().unwrap_or_default().into_owned(),
        db.message().to_owned(),
    )
}

/// Each engine writes a media event, a record in clear and an old row of its own instance.
async fn fill(store: &PgAuditEventStore) -> Uuid {
    let instance = Uuid::new_v4();
    let mut media = row(&dep_a(), instance, 1, "NODE_ENTERED");
    media.payload_json = r#"{"media":[]}"#.to_string();
    let mut clear = row(&dep_a(), instance, 2, "NODE_ENTERED");
    clear.redaction_off = true;
    let mut old = row(&dep_a(), instance, 3, "NODE_LEFT");
    old.at = now_micros() - time::Duration::days(10);
    store.insert_shipped(&[media, clear, old]).await.unwrap();
    instance
}

/// Under the owning role, a plain one and a superuser, where the policy does not isolate and the
/// statements do.
#[ignore = "docker"]
#[tokio::test]
async fn an_engine_neither_reads_nor_deletes_another_engines_rows() {
    for kind in ["owner", "plain", "superuser"] {
        let base = owned().await;
        let pool = match kind {
            "owner" => base.owner.clone(),
            "plain" => {
                let role =
                    create_app_role(&base.superuser, &["audit_event", "audit_deployment"]).await;
                role_pool(&base.db, &role).await
            }
            _ => base.superuser.clone(),
        };
        let mine = PgAuditEventStore::new(pool.clone(), me());
        let theirs = PgAuditEventStore::new(pool.clone(), them());
        let a = fill(&mine).await;
        let b = fill(&theirs).await;
        let their_rows = rows(&base.superuser, b).await;
        let their_first: i64 =
            sqlx::query_scalar("SELECT MIN(id) FROM audit_event WHERE instance_id = $1")
                .bind(b)
                .fetch_one(&base.superuser)
                .await
                .unwrap();

        assert_eq!(
            mine.delete_expired_batch(&dep_a(), DAY, 100).await.unwrap(),
            1,
            "{kind}: age"
        );
        assert!(mine
            .list_for_instance(&dep_a(), b, 0, 100)
            .await
            .unwrap()
            .is_empty());
        assert!(mine
            .list_for_instance_after_ordinal(&dep_a(), b, 0, 100)
            .await
            .unwrap()
            .is_empty());
        let media = mine.list_media_page(&dep_a(), 0, DAY, 100).await.unwrap();
        assert_eq!(
            media.iter().map(|m| m.instance_id).collect::<Vec<_>>(),
            [a],
            "{kind}: media"
        );
        assert!(mine
            .list_media_for_instance(&dep_a(), b)
            .await
            .unwrap()
            .is_empty());
        assert_eq!(
            mine.amend_payload(&dep_a(), their_first, "{}")
                .await
                .unwrap(),
            0,
            "{kind}: amend"
        );
        let range = ClearRecordRange::default();
        assert_eq!(
            mine.count_clear_records(&dep_a(), &range).await.unwrap(),
            1,
            "{kind}: clear count"
        );
        assert_eq!(
            mine.erase_clear_batch(&dep_a(), &range, None, 100)
                .await
                .unwrap(),
            1,
            "{kind}: clear batch"
        );
        assert!(!mine
            .forget_empty_deployment(&dep_a(), Duration::ZERO)
            .await
            .unwrap());
        assert_eq!(rows(&base.superuser, b).await, their_rows, "{kind}");

        sqlx::query("DELETE FROM audit_event WHERE engine = $1")
            .bind(me().key())
            .execute(&base.superuser)
            .await
            .unwrap();
        assert!(mine
            .forget_empty_deployment(&dep_a(), Duration::ZERO)
            .await
            .unwrap());
        assert!(mine.list_deployments().await.unwrap().is_empty());
        assert_eq!(theirs.list_deployments().await.unwrap().len(), 1);
    }
}

#[ignore = "docker"]
#[tokio::test]
async fn the_policy_binds_the_owner_of_the_table() {
    let base = owned().await;
    let (a, b) = (Uuid::new_v4(), Uuid::new_v4());
    put(&base.superuser, &dep_a(), a, 1, me().key()).await;
    put(&base.superuser, &dep_a(), b, 1, them().key()).await;

    let mut tx = begin_audit_tx(&base.owner, me(), &dep_a()).await.unwrap();
    let seen: Vec<Uuid> = sqlx::query_scalar("SELECT instance_id FROM audit_event")
        .fetch_all(&mut *tx)
        .await
        .unwrap();
    assert_eq!(seen, [a]);
    let updated = sqlx::query("UPDATE audit_event SET node_id = 'x'")
        .execute(&mut *tx)
        .await
        .unwrap();
    assert_eq!(updated.rows_affected(), 1);
    let deleted = sqlx::query("DELETE FROM audit_event")
        .execute(&mut *tx)
        .await
        .unwrap();
    assert_eq!(deleted.rows_affected(), 1);
    let error = sqlx::query(
        "INSERT INTO audit_event (deployment_id, instance_id, seq, at, event_type, engine) \
         VALUES ($1, $2, 2, now(), 'NODE_ENTERED', $3)",
    )
    .bind(dep_a().as_str())
    .bind(a)
    .bind(them().key())
    .execute(&mut *tx)
    .await
    .expect_err("another engine's key");
    assert_eq!(refused(error).0, "42501");
    drop(tx);
    assert_eq!(count_of(&base.superuser, them().key()).await, 1);
}

#[ignore = "docker"]
#[tokio::test]
async fn a_default_of_the_role_does_not_open_the_store() {
    let base = owned().await;
    let b = Uuid::new_v4();
    put(&base.superuser, &dep_a(), b, 1, them().key()).await;
    sqlx::query("UPDATE audit_event SET at = now() - interval '10 days'")
        .execute(&base.superuser)
        .await
        .unwrap();
    sqlx::query(&format!(
        "ALTER ROLE {} SET sutra.audit_across = 'on'",
        base.role
    ))
    .execute(&base.superuser)
    .await
    .unwrap();
    let store = PgAuditEventStore::new(role_pool(&base.db, &base.role).await, me());

    assert!(store
        .list_for_instance(&dep_a(), b, 0, 100)
        .await
        .unwrap()
        .is_empty());
    assert_eq!(
        store
            .delete_expired_batch(&dep_a(), DAY, 100)
            .await
            .unwrap(),
        0
    );
    let a = Uuid::new_v4();
    store
        .insert_shipped(&[row(&dep_a(), a, 1, "NODE_ENTERED")])
        .await
        .unwrap();
    assert_eq!(rows(&base.superuser, a).await[0].0, me().key());
    assert_eq!(rows(&base.superuser, b).await.len(), 1);
}

#[ignore = "docker"]
#[tokio::test]
async fn a_session_with_a_deployment_only_sees_rows_without_an_engine() {
    let base = owned().await;
    let (a, b) = (Uuid::new_v4(), Uuid::new_v4());
    put(&base.superuser, &dep_a(), a, 1, 0).await;
    put(&base.superuser, &dep_a(), b, 1, me().key()).await;

    let mut tx = begin_deployment_tx(&base.owner, &dep_a()).await.unwrap();
    let seen: Vec<Uuid> = sqlx::query_scalar("SELECT instance_id FROM audit_event")
        .fetch_all(&mut *tx)
        .await
        .unwrap();
    assert_eq!(seen, [a]);
    sqlx::query(
        "INSERT INTO audit_event (deployment_id, instance_id, seq, at, event_type) \
         VALUES ($1, $2, 2, now(), 'NODE_ENTERED')",
    )
    .bind(dep_a().as_str())
    .bind(a)
    .execute(&mut *tx)
    .await
    .unwrap();
    tx.commit().await.unwrap();
    assert_eq!(rows(&base.superuser, a).await.len(), 2);
}

/// Runs `psql` or `pg_dump` in the server's container; `(exit code, stdout, stderr)`.
pub(crate) fn in_container(options: &str, args: &[&str]) -> (i32, String, String) {
    let mut command = Command::new("docker");
    command.args(["exec", "-e"]);
    command.arg(format!("PGOPTIONS={options}"));
    command.arg(container_id()).args(args);
    let output = command.output().expect("docker exec");
    (
        output.status.code().unwrap_or(-1),
        String::from_utf8_lossy(&output.stdout).into_owned(),
        String::from_utf8_lossy(&output.stderr).into_owned(),
    )
}

#[ignore = "docker"]
#[tokio::test]
async fn a_session_that_names_no_engine_gets_an_error() {
    let base = owned().await;
    let a = Uuid::new_v4();
    put(&base.superuser, &dep_a(), a, 1, me().key()).await;
    let expected = ("42501".to_owned(), NO_ENGINE.to_owned());
    let statements = [
        "SELECT COUNT(*) FROM audit_event",
        "UPDATE audit_event SET node_id = 'x'",
        "DELETE FROM audit_event",
        "INSERT INTO audit_event (deployment_id, seq, at, event_type) \
         VALUES ('dep-aaaaaaaaaaaaaaaaaaaaaaaa', 0, now(), 'NODE_ENTERED')",
    ];
    for statement in statements {
        let error = sqlx::query(statement)
            .execute(&base.owner)
            .await
            .expect_err(statement);
        assert_eq!(refused(error), expected, "{statement}");
    }
    let (code, _, stderr) = in_container(
        "",
        &[
            "psql",
            "-U",
            &base.role,
            "-d",
            &base.db,
            "-v",
            "ON_ERROR_STOP=1",
            "-c",
            "COPY audit_event TO STDOUT",
        ],
    );
    assert!(code != 0 && stderr.contains(NO_ENGINE), "{stderr}");

    // A connection whose last transaction had an engine: the setting is empty, not absent.
    let mut conn = base.owner.acquire().await.unwrap();
    sqlx::raw_sql(&format!(
        "BEGIN; SELECT set_config('sutra.audit_engine', '{}', true); COMMIT",
        me().key()
    ))
    .execute(&mut *conn)
    .await
    .unwrap();
    let error = sqlx::query("SELECT COUNT(*) FROM audit_event")
        .execute(&mut *conn)
        .await
        .expect_err("no engine any more");
    assert_eq!(refused(error), expected);

    let all: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM audit_event")
        .fetch_one(&base.superuser)
        .await
        .unwrap();
    assert_eq!(all, 1);
}

async fn hold_journal(pool: &PgPool, instance: Uuid) -> sqlx::Transaction<'static, sqlx::Postgres> {
    let mut hold = pool.begin().await.unwrap();
    sqlx::query("SELECT pg_advisory_xact_lock(hashtextextended($1, 0))")
        .bind(format!("audit_event:{}:{instance}", dep_a().as_str()))
        .execute(&mut *hold)
        .await
        .unwrap();
    hold
}

async fn lock_waiters(pool: &PgPool, sessions: i64) {
    for _ in 0..1000 {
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
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!("no {sessions} sessions wait for a lock");
}

fn seqs_in_order(found: &[(i64, i64, i32, String)]) -> Vec<i32> {
    assert!(
        found.windows(2).all(|w| w[0].1 < w[1].1),
        "numbers rise: {found:?}"
    );
    found.iter().map(|r| r.2).collect()
}

#[ignore = "docker"]
#[tokio::test]
async fn a_batch_gives_the_numbers_the_trigger_would() {
    let base = owned().await;
    let store = PgAuditEventStore::new(base.owner.clone(), me());

    // The single row first: the batch waits for it.
    let x = Uuid::new_v4();
    let mut single = begin_audit_tx(&base.owner, me(), &dep_a()).await.unwrap();
    PgAuditEventStore::insert_in(&mut single, me(), &row(&dep_a(), x, 1, "NODE_ENTERED"))
        .await
        .unwrap();
    let batch = tokio::spawn({
        let store = store.clone();
        async move {
            store
                .insert_shipped(&[
                    row(&dep_a(), x, 2, "NODE_ENTERED"),
                    row(&dep_a(), x, 3, "NODE_LEFT"),
                ])
                .await
        }
    });
    lock_waiters(&base.superuser, 1).await;
    single.commit().await.unwrap();
    batch.await.unwrap().unwrap();
    assert_eq!(seqs_in_order(&rows(&base.superuser, x).await), [1, 2, 3]);

    // The batch first: it holds the lock of its first instance while it waits for the second.
    let (mut x, mut y) = (Uuid::new_v4(), Uuid::new_v4());
    if x > y {
        std::mem::swap(&mut x, &mut y);
    }
    let hold = hold_journal(&base.superuser, y).await;
    let batch = tokio::spawn({
        let store = store.clone();
        async move {
            store
                .insert_shipped(&[
                    row(&dep_a(), x, 1, "NODE_ENTERED"),
                    row(&dep_a(), y, 1, "NODE_ENTERED"),
                ])
                .await
        }
    });
    lock_waiters(&base.superuser, 1).await;
    let single = tokio::spawn({
        let store = store.clone();
        async move { store.insert(&row(&dep_a(), x, 2, "NODE_LEFT")).await }
    });
    lock_waiters(&base.superuser, 2).await;
    hold.commit().await.unwrap();
    batch.await.unwrap().unwrap();
    assert!(single.await.unwrap().unwrap());
    assert_eq!(seqs_in_order(&rows(&base.superuser, x).await), [1, 2]);

    // A batch of which part was stored.
    let z = Uuid::new_v4();
    let all: Vec<AuditEventRow> = (1..=3)
        .map(|seq| row(&dep_a(), z, seq, "NODE_ENTERED"))
        .collect();
    store.insert_shipped(&all[..2]).await.unwrap();
    let written = store.insert_shipped(&all).await.unwrap();
    assert_eq!(written.inserted, 1);
    assert!(written.dropped.is_empty());
    assert_eq!(seqs_in_order(&rows(&base.superuser, z).await), [1, 2, 3]);
}

async fn notes(pool: &PgPool) -> Vec<(String, String)> {
    sqlx::query_as("SELECT login::text, client::text FROM audit_older_writer ORDER BY 1, 2")
        .fetch_all(pool)
        .await
        .unwrap()
}

const OLD_INSERT: &str = "INSERT INTO audit_event \
     (deployment_id, instance_id, seq, at, event_type, payload_json) \
     VALUES ($1, $2, $3, now(), 'NODE_ENTERED', '{}') ON CONFLICT DO NOTHING";
const OLD_AGE_DELETE: &str = "DELETE FROM audit_event WHERE id IN ( \
       SELECT id FROM audit_event \
        WHERE deployment_id = $1 AND at < now() - make_interval(secs => $2) \
        ORDER BY id LIMIT $3)";

#[ignore = "docker"]
#[tokio::test]
async fn an_older_writer_leaves_a_note() {
    let base = owned().await;
    let instance = Uuid::new_v4();
    let forget_notes = || async {
        sqlx::query("DELETE FROM audit_older_writer")
            .execute(&base.superuser)
            .await
            .unwrap();
    };

    let mut tx = begin_deployment_tx(&base.owner, &dep_a()).await.unwrap();
    sqlx::query(OLD_INSERT)
        .bind(dep_a().as_str())
        .bind(instance)
        .bind(1)
        .execute(&mut *tx)
        .await
        .unwrap();
    tx.commit().await.unwrap();
    assert_eq!(notes(&base.superuser).await.len(), 1);
    assert_eq!(notes(&base.superuser).await[0].0, base.role);

    forget_notes().await;
    let mut tx = begin_deployment_tx(&base.owner, &dep_a()).await.unwrap();
    let gone = sqlx::query(OLD_AGE_DELETE)
        .bind(dep_a().as_str())
        .bind(3600.0_f64)
        .bind(100_i64)
        .execute(&mut *tx)
        .await
        .unwrap();
    assert_eq!(gone.rows_affected(), 0);
    tx.commit().await.unwrap();
    assert_eq!(notes(&base.superuser).await.len(), 1, "finds nothing");

    // Two at once do not wait for each other.
    forget_notes().await;
    let mut first = begin_deployment_tx(&base.owner, &dep_a()).await.unwrap();
    let mut second = begin_deployment_tx(&base.owner, &dep_a()).await.unwrap();
    for (tx, seq) in [(&mut first, 1), (&mut second, 1)] {
        tokio::time::timeout(
            Duration::from_secs(5),
            sqlx::query(OLD_INSERT)
                .bind(dep_a().as_str())
                .bind(Uuid::new_v4())
                .bind(seq)
                .execute(&mut **tx),
        )
        .await
        .expect("no wait")
        .unwrap();
    }
    second.commit().await.unwrap();
    first.commit().await.unwrap();

    // This store, and a session that reads over engines, leave none; as a superuser too.
    forget_notes().await;
    for pool in [&base.owner, &base.superuser] {
        let store = PgAuditEventStore::new(pool.clone(), me());
        store
            .insert_shipped(&[row(&dep_a(), Uuid::new_v4(), 1, "NODE_ENTERED")])
            .await
            .unwrap();
        store.delete_expired_batch(&dep_a(), DAY, 10).await.unwrap();
        sqlx::raw_sql(
            "BEGIN; SELECT set_config('sutra.audit_across', 'on', true); \
             UPDATE audit_event SET node_id = node_id; COMMIT",
        )
        .execute(pool)
        .await
        .unwrap();
    }
    assert!(notes(&base.superuser).await.is_empty());
    sqlx::query(OLD_AGE_DELETE)
        .bind(dep_a().as_str())
        .bind(3600.0_f64)
        .bind(100_i64)
        .execute(&base.superuser)
        .await
        .unwrap();
    assert_eq!(notes(&base.superuser).await.len(), 1, "a superuser");
}

#[ignore = "docker"]
#[tokio::test]
async fn the_migration_notes_that_rows_were_there() {
    for with_rows in [true, false] {
        let pool = fresh_audit_pool_below(213).await;
        if with_rows {
            sqlx::query(OLD_INSERT)
                .bind(dep_a().as_str())
                .bind(Uuid::new_v4())
                .bind(1)
                .execute(&pool)
                .await
                .unwrap();
        }
        apply_audit_migrations(&pool, i64::MAX).await;
        let expected: Vec<(String, String)> = with_rows
            .then(|| ("any".to_owned(), "before the upgrade".to_owned()))
            .into_iter()
            .collect();
        assert_eq!(notes(&pool).await, expected);
    }
}

#[ignore = "docker"]
#[tokio::test]
async fn a_row_joins_a_journal_that_has_rows_without_an_engine() {
    let base = owned().await;
    let store = PgAuditEventStore::new(base.owner.clone(), me());
    let owners = |found: &[(i64, i64, i32, String)]| -> Vec<(i64, i64)> {
        found.iter().map(|r| (r.0, r.1)).collect()
    };

    let a = Uuid::new_v4();
    for seq in 1..=3 {
        put(&base.superuser, &dep_a(), a, seq, 0).await;
    }
    store
        .insert_shipped(&[
            row(&dep_a(), a, 4, "NODE_ENTERED"),
            row(&dep_a(), a, 5, "NODE_LEFT"),
        ])
        .await
        .unwrap();
    let m = me().key();
    assert_eq!(
        owners(&rows(&base.superuser, a).await),
        [(m, 1), (m, 2), (m, 3), (m, 4), (m, 5)]
    );

    let b = Uuid::new_v4();
    for seq in 1..=3 {
        put(&base.superuser, &dep_a(), b, seq, 0).await;
    }
    assert!(store
        .insert(&row(&dep_a(), b, 4, "NODE_ENTERED"))
        .await
        .unwrap());
    assert_eq!(
        owners(&rows(&base.superuser, b).await),
        [(0, 1), (0, 2), (0, 3), (m, 4)]
    );
}

#[ignore = "docker"]
#[tokio::test]
async fn rows_of_an_instance_are_adopted_by_the_engine_that_writes_it() {
    let base = owned().await;
    let store = PgAuditEventStore::new(base.owner.clone(), me());
    let (a, other, theirs) = (Uuid::new_v4(), Uuid::new_v4(), Uuid::new_v4());
    put(&base.superuser, &dep_a(), a, 1, 0).await;
    put(&base.superuser, &dep_a(), other, 1, 0).await;
    put(&base.superuser, &dep_a(), theirs, 1, them().key()).await;

    store
        .insert_shipped(&[row(&dep_a(), a, 2, "NODE_ENTERED")])
        .await
        .unwrap();

    assert!(rows(&base.superuser, a)
        .await
        .iter()
        .all(|r| r.0 == me().key()));
    assert_eq!(rows(&base.superuser, other).await[0].0, 0);
    assert_eq!(rows(&base.superuser, theirs).await[0].0, them().key());
    assert_eq!(store.list_deployments().await.unwrap().len(), 1);
}

#[ignore = "docker"]
#[tokio::test]
async fn two_batches_that_adopt_one_instance_both_finish() {
    let base = owned().await;
    let store = PgAuditEventStore::new(base.owner.clone(), me());
    for round in 0..5 {
        let (x, y) = (Uuid::new_v4(), Uuid::new_v4());
        put(&base.superuser, &dep_a(), x, 1, 0).await;
        put(&base.superuser, &dep_a(), y, 1, 0).await;
        let first = [
            row(&dep_a(), y, 2, "NODE_ENTERED"),
            row(&dep_a(), x, 2, "NODE_ENTERED"),
        ];
        let second = [
            row(&dep_a(), x, 3, "NODE_LEFT"),
            row(&dep_a(), y, 3, "NODE_LEFT"),
        ];
        let (one, two) = tokio::time::timeout(Duration::from_secs(20), async {
            tokio::join!(store.insert_shipped(&first), store.insert_shipped(&second))
        })
        .await
        .expect("no deadlock");
        one.unwrap();
        two.unwrap();
        for instance in [x, y] {
            let found = rows(&base.superuser, instance).await;
            assert_eq!(found.len(), 3, "round {round}");
            assert!(found.iter().all(|r| r.0 == me().key()));
        }
    }
}

#[ignore = "docker"]
#[tokio::test]
async fn a_record_stored_before_the_upgrade_is_not_reported_as_dropped() {
    let base = owned().await;
    let store = PgAuditEventStore::new(base.owner.clone(), me());
    for (spool_ref, engine) in [("old:1", 0), ("copied:1", them().key())] {
        sqlx::query(
            "INSERT INTO audit_event (deployment_id, seq, at, event_type, spool_ref, engine) \
             VALUES ($1, 0, now(), 'NODE_ENTERED', $2, $3)",
        )
        .bind(dep_a().as_str())
        .bind(spool_ref)
        .bind(engine)
        .execute(&base.superuser)
        .await
        .unwrap();
    }
    let shipped = |spool_ref: &str| {
        let mut row = row(&dep_a(), Uuid::new_v4(), 0, "NODE_ENTERED");
        row.instance_id = None;
        row.spool_ref = Some(spool_ref.to_owned());
        row
    };

    let repeat = store.insert_shipped(&[shipped("old:1")]).await.unwrap();
    assert_eq!((repeat.inserted, repeat.dropped.len()), (0, 0));
    let copied = store.insert_shipped(&[shipped("copied:1")]).await.unwrap();
    assert_eq!((copied.inserted, copied.dropped.len()), (0, 1));
}

async fn seen(pool: &PgPool, owner: AuditOwner, name: &str, place: Option<&str>) -> bool {
    sqlx::query_scalar("SELECT audit_engine_seen($1, $2, $3)")
        .bind(owner.key())
        .bind(name)
        .bind(place)
        .fetch_one(pool)
        .await
        .unwrap()
}

#[ignore = "docker"]
#[tokio::test]
async fn a_key_with_another_name_is_refused() {
    let base = owned().await;
    assert!(!seen(&base.owner, me(), "db-1", None).await);
    let error = sqlx::query("SELECT audit_engine_seen($1, 'db-2', NULL)")
        .bind(me().key())
        .execute(&base.owner)
        .await
        .expect_err("another name");
    assert!(refused(error)
        .1
        .contains("stands for the engine database db-1"));
}

#[ignore = "docker"]
#[tokio::test]
async fn an_older_writer_works_beside_this_one() {
    let base = owned().await;
    let store = PgAuditEventStore::new(base.owner.clone(), me());
    let instance = Uuid::new_v4();
    let mine = Uuid::new_v4();
    store
        .insert_shipped(&[row(&dep_a(), mine, 1, "NODE_ENTERED")])
        .await
        .unwrap();

    let mut tx = begin_deployment_tx(&base.owner, &dep_a()).await.unwrap();
    for seq in 1..=2 {
        sqlx::query(OLD_INSERT)
            .bind(dep_a().as_str())
            .bind(instance)
            .bind(seq)
            .execute(&mut *tx)
            .await
            .unwrap();
    }
    let history = sqlx::query(
        "SELECT seq, instance_id FROM audit_event WHERE deployment_id = $1 ORDER BY seq",
    )
    .bind(dep_a().as_str())
    .fetch_all(&mut *tx)
    .await
    .unwrap();
    assert!(history.iter().all(|r| r.get::<Uuid, _>(1) == instance));
    assert_eq!(history.len(), 2);
    // A retention below nothing: rows of this transaction carry its own time.
    let gone = sqlx::query(OLD_AGE_DELETE)
        .bind(dep_a().as_str())
        .bind(-1.0_f64)
        .bind(100_i64)
        .execute(&mut *tx)
        .await
        .unwrap();
    assert_eq!(gone.rows_affected(), 2);
    // The carry of an older version: read, delete, insert under the other deployment.
    sqlx::query(OLD_INSERT)
        .bind(dep_a().as_str())
        .bind(instance)
        .bind(3)
        .execute(&mut *tx)
        .await
        .unwrap();
    let carried =
        sqlx::query("DELETE FROM audit_event WHERE deployment_id = $1 AND instance_id = $2")
            .bind(dep_a().as_str())
            .bind(instance)
            .execute(&mut *tx)
            .await
            .unwrap();
    assert_eq!(carried.rows_affected(), 1);
    sqlx::query("SELECT set_config('sutra.deployment_id', $1, true)")
        .bind(dep_b().as_str())
        .execute(&mut *tx)
        .await
        .unwrap();
    sqlx::query(OLD_INSERT)
        .bind(dep_b().as_str())
        .bind(instance)
        .bind(3)
        .execute(&mut *tx)
        .await
        .unwrap();
    tx.commit().await.unwrap();
    assert_eq!(rows(&base.superuser, mine).await.len(), 1, "untouched");
    assert_eq!(rows(&base.superuser, instance).await[0].0, 0);
}

#[ignore = "docker"]
#[tokio::test]
async fn erasing_an_instance_reaches_own_unowned_and_former_rows() {
    let base = owned().await;
    let former = AuditOwner::of("db-0");
    let across = PgAuditAcrossStore::new(base.owner.clone(), me(), vec![former]);
    let instance = Uuid::new_v4();
    seen(&base.owner, them(), "db-2", None).await;
    let owners = [me().key(), 0, former.key(), them().key()];
    let mut seq = 0;
    for dep in [dep_a(), dep_b()] {
        for engine in owners {
            seq += 1;
            put(&base.superuser, &dep, instance, seq, engine).await;
        }
    }

    assert_eq!(
        across.deployments_of(instance).await.unwrap(),
        [dep_a(), dep_b()]
    );
    for dep in [dep_a(), dep_b()] {
        let emptied = across.redact_instance(&dep, instance, &[]).await.unwrap();
        assert_eq!(
            emptied,
            EmptiedRows {
                own: 1,
                without_engine: 1,
                former: 1
            }
        );
    }
    let others = across.rows_of_other_engines(instance).await.unwrap();
    assert_eq!(others.len(), 1);
    assert_eq!(
        (others[0].engine, others[0].rows, &others[0].engine_database),
        (them().key(), 2, &Some("db-2".to_owned()))
    );
    for engine in owners {
        seq += 1;
        put(&base.superuser, &dep_a(), instance, seq, engine).await;
    }
    for (engine, _, _, payload) in rows(&base.superuser, instance).await {
        let kept = payload != "{}";
        assert_eq!(kept, engine == them().key(), "engine {engine}: {payload}");
    }
}

#[ignore = "docker"]
#[tokio::test]
async fn an_erasure_and_a_carry_do_not_deadlock() {
    let base = owned().await;
    let store = PgAuditEventStore::new(base.owner.clone(), me());
    let across = PgAuditAcrossStore::new(base.owner.clone(), me(), Vec::new());
    for round in 0..10 {
        let instance = Uuid::new_v4();
        let batch: Vec<AuditEventRow> = (1..=50)
            .map(|seq| row(&dep_a(), instance, seq, "NODE_ENTERED"))
            .collect();
        store.insert_shipped(&batch).await.unwrap();
        let (from, to) = (dep_a(), dep_b());
        let carry = carry_instance_journal(&base.owner, me(), &from, &to, instance);
        let erase = async {
            let dep = if round % 2 == 0 { dep_a() } else { dep_b() };
            across.redact_instance(&dep, instance, &[]).await
        };
        let (carried, erased) = tokio::time::timeout(Duration::from_secs(20), async {
            tokio::join!(carry, erase)
        })
        .await
        .expect("no deadlock");
        carried.unwrap();
        erased.unwrap();
    }
}

#[ignore = "docker"]
#[tokio::test]
async fn an_engine_forgets_its_own_erasures_only() {
    let base = owned().await;
    let instance = Uuid::new_v4();
    for owner in [me(), them()] {
        PgAuditAcrossStore::new(base.owner.clone(), owner, Vec::new())
            .redact_instance(&dep_a(), instance, &[])
            .await
            .unwrap();
    }
    sqlx::query("UPDATE audit_erasure SET erased_at = now() - interval '40 days'")
        .execute(&base.superuser)
        .await
        .unwrap();

    let gone = PgAuditEventStore::new(base.owner.clone(), me())
        .forget_erased(DAY)
        .await
        .unwrap();

    assert_eq!(
        gone, 2,
        "the engine's own mark and the one without an engine"
    );
    let left: Vec<i64> = sqlx::query_scalar("SELECT DISTINCT marked_by FROM audit_erasure")
        .fetch_all(&base.superuser)
        .await
        .unwrap();
    assert_eq!(left, [them().key()]);
}

async fn plan(pool: &PgPool, statement: &str, arguments: &str) -> String {
    let mut tx = begin_audit_tx(pool, me(), &dep_a()).await.unwrap();
    sqlx::raw_sql(&format!(
        "PREPARE planned AS {statement}; SET LOCAL plan_cache_mode = force_generic_plan"
    ))
    .execute(&mut *tx)
    .await
    .unwrap();
    let lines: Vec<String> = sqlx::query_scalar(&format!("EXPLAIN EXECUTE planned({arguments})"))
        .fetch_all(&mut *tx)
        .await
        .unwrap();
    sqlx::raw_sql("DEALLOCATE planned")
        .execute(&mut *tx)
        .await
        .unwrap();
    lines.join("\n")
}

/// Two engines' rows under one deployment, a few old ones, and a few without an engine, analysed.
async fn two_engines_rows(base: &Owned) {
    for (engine, from, to, days) in [
        (me().key(), 1, 100_000, 0),
        (them().key(), 100_001, 200_000, 30),
        (me().key(), 200_001, 200_100, 30),
        (0, 200_101, 200_110, 30),
    ] {
        sqlx::query(
            "INSERT INTO audit_event \
               (deployment_id, instance_id, seq, at, event_type, payload_json, engine) \
             SELECT $1, md5((g / 1000)::text)::uuid, g, now() - make_interval(days => $5), \
                    'NODE_COMPLETED', '{\"x\":1}', $4 \
             FROM generate_series($2::int, $3::int) g",
        )
        .bind(dep_a().as_str())
        .bind(from)
        .bind(to)
        .bind(engine)
        .bind(days)
        .execute(&base.superuser)
        .await
        .unwrap();
    }
    analyse(&base.superuser).await;
}

async fn analyse(pool: &PgPool) {
    sqlx::query("ANALYZE audit_event")
        .execute(pool)
        .await
        .unwrap();
}

/// Makes `ANALYZE` count `engines` engines in the column, whatever its sample holds.
async fn count_engines(pool: &PgPool, engines: u32) {
    sqlx::query(&format!(
        "ALTER TABLE audit_event ALTER COLUMN engine SET (n_distinct = {engines})"
    ))
    .execute(pool)
    .await
    .unwrap();
    analyse(pool).await;
}

/// The rows a batch deletes are looked up by the primary key however many engines the statistics
/// count: otherwise a batch reads every row of the engine, or of the table.
#[ignore = "docker"]
#[tokio::test]
async fn a_retention_batch_finds_its_rows_by_id() {
    let base = owned().await;
    two_engines_rows(&base).await;
    let dep = dep_a();
    let arguments = format!("'{}', 604800, 1000, {}", dep.as_str(), me().key());
    let mut wrong = Vec::new();
    for engines in [1, 2, 3] {
        count_engines(&base.superuser, engines).await;
        let found = plan(&base.owner, &delete_expired_batch_sql(), &arguments).await;
        if !found.contains("audit_event_engine_at")
            || !found.contains("audit_event_pkey")
            || found.contains("Seq Scan")
        {
            wrong.push(format!("{engines} engines:\n{found}"));
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n\n"));
}

/// The same for the rows an adoption changes. How a batch chooses them is another matter: the
/// table it changes goes by its own name in the plan, the one it chooses from by an alias.
#[ignore = "docker"]
#[tokio::test]
async fn an_adoption_batch_finds_its_rows_by_id() {
    let base = owned().await;
    two_engines_rows(&base).await;
    let dep = dep_a();
    let arguments = [
        format!("{}, ARRAY['{}'], 1000", me().key(), dep.as_str()),
        format!("{}, {}, 1000", me().key(), them().key()),
    ];
    let mut wrong = Vec::new();
    for engines in [1, 2, 3] {
        count_engines(&base.superuser, engines).await;
        for ((name, statement), arguments) in audit_adoption_statements_sql().iter().zip(&arguments)
        {
            let mut tx = begin_audit_tx(&base.owner, me(), &dep).await.unwrap();
            sqlx::raw_sql(&format!(
                "SELECT set_config('sutra.audit_across', 'on', true); \
                 PREPARE adopted AS {statement}; SET LOCAL plan_cache_mode = force_generic_plan"
            ))
            .execute(&mut *tx)
            .await
            .unwrap();
            let lines: Vec<String> =
                sqlx::query_scalar(&format!("EXPLAIN EXECUTE adopted({arguments})"))
                    .fetch_all(&mut *tx)
                    .await
                    .unwrap();
            sqlx::raw_sql("DEALLOCATE adopted")
                .execute(&mut *tx)
                .await
                .unwrap();
            let found = lines.join("\n");
            if !found.contains("Index Scan using audit_event_pkey on audit_event ")
                || found.contains("Seq Scan on audit_event  (")
            {
                wrong.push(format!("{name}, {engines} engines:\n{found}"));
            }
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n\n"));
}

#[ignore = "docker"]
#[tokio::test]
async fn the_sweeps_and_the_history_use_their_indexes_under_the_policy() {
    let base = owned().await;
    two_engines_rows(&base).await;
    let dep = dep_a();
    let dep = dep.as_str();
    let engine = me().key();

    let age = plan(
        &base.owner,
        &delete_expired_batch_sql(),
        &format!("'{dep}', 604800, 1000, {engine}"),
    )
    .await;
    assert!(age.contains("audit_event_engine_at"), "{age}");
    let media = plan(
        &base.owner,
        &list_media_page_sql(),
        &format!("'{dep}', 0, 604800, 1000, {engine}"),
    )
    .await;
    assert!(media.contains("audit_event_media_pending"), "{media}");
    let history = plan(
        &base.owner,
        &history_by_ordinal_sql(),
        &format!("'{dep}', md5('1')::uuid, 0, 100, {engine}"),
    )
    .await;
    assert!(
        history.contains("audit_event_instance_ordinal"),
        "{history}"
    );
    // The probe each batch makes for rows without an engine of its instances.
    let unowned = sqlx::raw_sql(&format!(
        "BEGIN; SELECT set_config('sutra.audit_across', 'on', true); \
         EXPLAIN SELECT EXISTS (SELECT 1 FROM audit_event \
                                 WHERE deployment_id = '{dep}' \
                                   AND instance_id = ANY(ARRAY[md5('1')::uuid]) AND engine = 0); \
         ROLLBACK"
    ))
    .fetch_all(&base.owner)
    .await
    .unwrap();
    let unowned: Vec<String> = unowned
        .iter()
        .filter_map(|r| r.try_get::<String, _>(0).ok())
        .collect();
    let unowned = unowned.join("\n");
    assert!(unowned.contains("audit_event_without_engine"), "{unowned}");
    for found in [&age, &media, &history, &unowned] {
        assert!(!found.contains("Seq Scan on audit_event"), "{found}");
    }
}

/// The old writers' notes a row put by hand leaves behind are taken away.
async fn forget_notes(pool: &PgPool) {
    sqlx::query("DELETE FROM audit_older_writer")
        .execute(pool)
        .await
        .unwrap();
}

/// A row without an engine, `days` old.
async fn put_unowned(
    pool: &PgPool,
    dep: &DeploymentId,
    seq: i32,
    days: i64,
) -> time::OffsetDateTime {
    let id = put(pool, dep, Uuid::new_v4(), seq, 0).await;
    let at = now_micros() - time::Duration::days(days);
    sqlx::query("UPDATE audit_event SET at = $2 WHERE id = $1")
        .bind(id)
        .bind(at)
        .execute(pool)
        .await
        .unwrap();
    forget_notes(pool).await;
    at
}

/// An owned database whose engine has entered its name, and its store over engines.
async fn entered() -> (Owned, PgAuditAcrossStore) {
    let base = owned().await;
    seen(&base.owner, me(), "db-1", None).await;
    let across = PgAuditAcrossStore::new(base.owner.clone(), me(), Vec::new());
    (base, across)
}

async fn entry(across: &PgAuditAcrossStore) -> EngineEntry {
    let engines = across.engines().await.unwrap();
    engines
        .into_iter()
        .find(|e| e.engine == me().key())
        .expect("the engine's entry")
}

#[ignore = "docker"]
#[tokio::test]
async fn an_adoption_remembers_what_it_took() {
    let (base, across) = entered().await;
    let oldest = put_unowned(&base.superuser, &dep_a(), 1, 9).await;
    put_unowned(&base.superuser, &dep_a(), 2, 5).await;
    put_unowned(&base.superuser, &dep_b(), 3, 4).await;
    let newest = put_unowned(&base.superuser, &dep_b(), 4, 1).await;

    let mut held = base.superuser.begin().await.unwrap();
    sqlx::query("SELECT id FROM audit_event FOR UPDATE")
        .fetch_all(&mut *held)
        .await
        .unwrap();
    assert_eq!(
        across.adopt_unowned_batch(3).await.unwrap(),
        AdoptionStep::Adopted(0)
    );
    let none = entry(&across).await;
    assert_eq!((none.adopted_rows, none.adoption_done_at), (0, None));
    assert!(none.adopted_deployments.is_empty() && none.adopted_oldest.is_none());
    held.rollback().await.unwrap();

    for took in [3, 1] {
        assert_eq!(
            across.adopt_unowned_batch(3).await.unwrap(),
            AdoptionStep::Adopted(took)
        );
    }
    assert_eq!(
        across.adopt_unowned_batch(3).await.unwrap(),
        AdoptionStep::NothingLeft
    );
    let done = entry(&across).await;
    assert_eq!(done.adopted_rows, 4);
    assert_eq!(
        done.adopted_deployments,
        [dep_a().as_str(), dep_b().as_str()]
    );
    assert_eq!(
        (done.adopted_oldest, done.adopted_newest),
        (Some(oldest), Some(newest))
    );
    assert!(done.adoption_done_at.is_some());
    assert_eq!(
        across.adopt_unowned_batch(3).await.unwrap(),
        AdoptionStep::NothingLeft
    );
    let anew = PgAuditAcrossStore::new(base.owner.clone(), me(), Vec::new());
    let again = entry(&anew).await;
    assert_eq!(again.adoption_done_at, done.adoption_done_at);
    assert_eq!(again.adopted_rows, done.adopted_rows);
    assert_eq!(again.adopted_deployments, done.adopted_deployments);
}

#[ignore = "docker"]
#[tokio::test]
async fn an_adoption_is_reported_once() {
    let (base, across) = entered().await;
    put_unowned(&base.superuser, &dep_a(), 1, 2).await;
    put_unowned(&base.superuser, &dep_a(), 2, 2).await;
    across.adopt_unowned_batch(10).await.unwrap();
    let event = entry(&across).await.adopted_rows;
    put_unowned(&base.superuser, &dep_b(), 3, 1).await;
    across.adopt_unowned_batch(10).await.unwrap();

    for _ in 0..2 {
        across.adoption_reported(event).await.unwrap();
        let between = entry(&across).await;
        assert_eq!(
            (between.adopted_rows, between.adopted_rows_reported),
            (3, 2)
        );
        assert_eq!(
            between.adopted_deployments,
            [dep_a().as_str(), dep_b().as_str()]
        );
        assert!(between.adopted_oldest.is_some() && between.adopted_newest.is_some());
    }
    for _ in 0..2 {
        across.adoption_reported(3).await.unwrap();
        let all = entry(&across).await;
        assert_eq!(all.adopted_rows_reported, 3);
        assert!(all.adopted_deployments.is_empty());
        assert_eq!((all.adopted_oldest, all.adopted_newest), (None, None));
    }
}

#[ignore = "docker"]
#[tokio::test]
async fn an_adoption_that_is_reopened_can_be_done_again() {
    let (base, across) = entered().await;
    put_unowned(&base.superuser, &dep_a(), 1, 2).await;
    across.adopt_unowned_batch(10).await.unwrap();
    across.adopt_unowned_batch(10).await.unwrap();
    let done = entry(&across).await;
    assert!(done.adoption_done_at.is_some());

    across.reopen_adoption().await.unwrap();

    let open = entry(&across).await;
    assert_eq!(open.adoption_done_at, None);
    assert_eq!(
        (open.adopted_rows, open.adopted_rows_reported),
        (done.adopted_rows, done.adopted_rows_reported)
    );
    put_unowned(&base.superuser, &dep_a(), 2, 1).await;
    assert_eq!(
        across.adopt_unowned_batch(10).await.unwrap(),
        AdoptionStep::Adopted(1)
    );
    assert_eq!(
        across.adopt_unowned_batch(10).await.unwrap(),
        AdoptionStep::NothingLeft
    );
    assert!(entry(&across).await.adoption_done_at.is_some());
}

async fn note_older_writer(pool: &PgPool) {
    sqlx::query("INSERT INTO audit_older_writer (login, client) VALUES ('engine', 'local')")
        .execute(pool)
        .await
        .unwrap();
}

#[ignore = "docker"]
#[tokio::test]
async fn a_refused_batch_changes_nothing() {
    let (base, across) = entered().await;
    put_unowned(&base.superuser, &dep_a(), 1, 2).await;
    put_unowned(&base.superuser, &dep_a(), 2, 2).await;
    assert_eq!(
        across.adopt_unowned_batch(1).await.unwrap(),
        AdoptionStep::Adopted(1)
    );
    assert_eq!(across.older_writer_within(DAY).await.unwrap(), None);
    note_older_writer(&base.superuser).await;
    let before = entry(&across).await;

    let step = across.adopt_unowned_batch(1).await.unwrap();

    assert!(
        matches!(&step, AdoptionStep::Refused(r)
            if matches!(r.as_slice(), [AdoptionRefusal::OlderWriter { .. }])),
        "{step:?}"
    );
    assert!(across.older_writer_within(DAY).await.unwrap().is_some());
    assert_eq!(count_of(&base.superuser, 0).await, 1);
    assert_eq!(entry(&across).await, before);
}

fn range(engine: i64) -> EngineRange {
    EngineRange {
        engine,
        deployment: None,
        before: None,
    }
}

fn one_of_dep_a() -> RouteStep {
    RouteStep::Changed {
        rows: 1,
        deployments: vec![dep_a().as_str().to_owned()],
    }
}

#[ignore = "docker"]
#[tokio::test]
async fn a_route_batch_stops_when_the_engine_comes_back() {
    let (base, across) = entered().await;
    let gone = AuditOwner::of("db-9");
    for seq in 1..=2 {
        put(&base.superuser, &dep_a(), Uuid::new_v4(), seq, them().key()).await;
        put(&base.superuser, &dep_a(), Uuid::new_v4(), seq, gone.key()).await;
        put(&base.superuser, &dep_a(), Uuid::new_v4(), seq, 0).await;
    }
    forget_notes(&base.superuser).await;

    assert_eq!(
        across.adopt_former_batch(them(), 1).await.unwrap(),
        one_of_dep_a()
    );
    seen(&base.owner, them(), "db-2", None).await;
    let step = across.adopt_former_batch(them(), 1).await.unwrap();
    assert!(matches!(step, RouteStep::InUse(_)), "{step:?}");
    assert_eq!(count_of(&base.superuser, them().key()).await, 1);

    assert_eq!(
        across.remove_batch(&range(gone.key()), 1).await.unwrap(),
        one_of_dep_a()
    );
    seen(&base.owner, gone, "db-9", None).await;
    let step = across.remove_batch(&range(gone.key()), 1).await.unwrap();
    assert!(matches!(step, RouteStep::InUse(_)), "{step:?}");
    assert_eq!(count_of(&base.superuser, gone.key()).await, 1);

    assert_eq!(
        across.remove_batch(&range(0), 1).await.unwrap(),
        one_of_dep_a()
    );
    note_older_writer(&base.superuser).await;
    let step = across.remove_batch(&range(0), 1).await.unwrap();
    assert!(matches!(step, RouteStep::InUse(_)), "{step:?}");
    assert_eq!(count_of(&base.superuser, 0).await, 1);
}

#[ignore = "docker"]
#[tokio::test]
async fn a_removal_takes_the_marks_with_the_last_row() {
    let base = owned().await;
    let role = create_app_role(&base.superuser, &["audit_event"]).await;
    sqlx::query(&format!(
        "GRANT SELECT, DELETE ON audit_deployment TO {role}"
    ))
    .execute(&base.superuser)
    .await
    .unwrap();
    let across = PgAuditAcrossStore::new(role_pool(&base.db, &role).await, me(), Vec::new());
    let gone = AuditOwner::of("db-9");
    let instance = Uuid::new_v4();
    for seq in 1..=2 {
        put(&base.superuser, &dep_a(), instance, seq, gone.key()).await;
    }
    for (engine, by) in [(gone, me()), (gone, gone), (them(), me())] {
        sqlx::query(
            "INSERT INTO audit_erasure (instance_id, engine, marked_by) VALUES ($1, $2, $3)",
        )
        .bind(instance)
        .bind(engine.key())
        .bind(by.key())
        .execute(&base.superuser)
        .await
        .unwrap();
    }
    let marks = || async {
        sqlx::query_scalar::<_, i64>("SELECT engine FROM audit_erasure ORDER BY marked_by")
            .fetch_all(&base.superuser)
            .await
            .unwrap()
    };

    assert_eq!(
        across.remove_batch(&range(gone.key()), 1).await.unwrap(),
        one_of_dep_a()
    );
    assert_eq!(marks().await.len(), 3);
    assert_eq!(
        across.remove_batch(&range(gone.key()), 1).await.unwrap(),
        one_of_dep_a()
    );
    assert_eq!(marks().await, [them().key()]);
}

#[ignore = "docker"]
#[tokio::test]
async fn a_range_is_counted_and_what_is_left_is_told() {
    let (base, across) = entered().await;
    let gone = AuditOwner::of("db-9");
    let old = put(&base.superuser, &dep_a(), Uuid::new_v4(), 1, gone.key()).await;
    let media = put(&base.superuser, &dep_a(), Uuid::new_v4(), 2, gone.key()).await;
    put(&base.superuser, &dep_b(), Uuid::new_v4(), 3, gone.key()).await;
    let mine = put(&base.superuser, &dep_a(), Uuid::new_v4(), 4, me().key()).await;
    sqlx::query("UPDATE audit_event SET at = now() - interval '10 days' WHERE id IN ($1, $2)")
        .bind(old)
        .bind(mine)
        .execute(&base.superuser)
        .await
        .unwrap();
    sqlx::query("UPDATE audit_event SET payload_json = '{\"media\":[]}' WHERE id = $1")
        .bind(media)
        .execute(&base.superuser)
        .await
        .unwrap();
    let all = range(gone.key());
    let of_dep_a = EngineRange {
        deployment: Some(dep_a()),
        ..all.clone()
    };
    let older = EngineRange {
        before: Some(now_micros() - time::Duration::days(1)),
        ..all.clone()
    };

    let counted = RangeCount {
        rows: 3,
        deployments: 2,
        media_pending: 1,
        past_retention: 1,
    };
    assert_eq!(across.count_range(&all, Some(DAY)).await.unwrap(), counted);
    assert_eq!(
        across.count_range(&all, None).await.unwrap(),
        RangeCount {
            past_retention: 0,
            ..counted
        }
    );
    assert_eq!(across.count_range(&of_dep_a, None).await.unwrap().rows, 2);
    assert_eq!(across.count_range(&older, None).await.unwrap().rows, 1);
    assert_eq!(across.own_rows_past(DAY).await.unwrap(), 1);
    assert_eq!(
        across.range_left(&all).await.unwrap(),
        RangeLeft {
            rows: true,
            media_pending: 1
        }
    );

    assert_eq!(
        across.remove_batch(&all, 100).await.unwrap(),
        RouteStep::Changed {
            rows: 2,
            deployments: vec![dep_a().as_str().to_owned(), dep_b().as_str().to_owned()],
        }
    );
    assert_eq!(
        across.range_left(&all).await.unwrap(),
        RangeLeft {
            rows: false,
            media_pending: 1
        }
    );
    assert_eq!(across.forget_entries(&all).await.unwrap(), 1);
    let entries: Vec<String> =
        sqlx::query_scalar("SELECT deployment_id::text FROM audit_deployment WHERE engine = $1")
            .bind(gone.key())
            .fetch_all(&base.superuser)
            .await
            .unwrap();
    assert_eq!(entries, [dep_a().as_str()]);
    assert!(across.forget_entries(&range(me().key())).await.is_err());
}

#[ignore = "docker"]
#[tokio::test]
async fn clear_records_under_other_engines_are_counted() {
    let (base, across) = entered().await;
    let instance = Uuid::new_v4();
    // Without an engine, another engine's, one already emptied, one too old, this engine's own.
    let owners = [0, them().key(), them().key(), them().key(), me().key()];
    let mut ids = Vec::new();
    for (seq, engine) in (1..).zip(owners) {
        ids.push(put(&base.superuser, &dep_a(), instance, seq, engine).await);
    }
    sqlx::query("UPDATE audit_event SET redaction_off = true")
        .execute(&base.superuser)
        .await
        .unwrap();
    sqlx::query("UPDATE audit_event SET clear_erased_at = now() WHERE id = $1")
        .bind(ids[2])
        .execute(&base.superuser)
        .await
        .unwrap();
    sqlx::query("UPDATE audit_event SET at = now() - interval '10 days' WHERE id = $1")
        .bind(ids[3])
        .execute(&base.superuser)
        .await
        .unwrap();
    let range = ClearRecordRange {
        from: Some(now_micros() - time::Duration::days(1)),
        to: None,
    };

    let found = across.clear_records_elsewhere(None, &range).await.unwrap();

    assert_eq!(
        found,
        RowsElsewhere {
            without_engine: 1,
            other_engines: 1
        }
    );
    assert_eq!(
        across
            .clear_records_elsewhere(Some(&dep_b()), &range)
            .await
            .unwrap(),
        RowsElsewhere::default()
    );
}

#[ignore = "docker"]
#[tokio::test]
async fn every_listed_deployment_is_named_once() {
    let (base, across) = entered().await;
    for (seq, engine) in (1..).zip([0, me().key(), them().key()]) {
        put(&base.superuser, &dep_a(), Uuid::new_v4(), seq, engine).await;
    }
    put(&base.superuser, &dep_b(), Uuid::new_v4(), 4, them().key()).await;

    assert_eq!(
        across.listed_deployments().await.unwrap(),
        [dep_a(), dep_b()]
    );
}
