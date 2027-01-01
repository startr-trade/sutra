//! The hand-over of audit records: the V1601 and V1602 scripts, the rows and batches of the store, and what a
//! role needs to use the tables.

use std::collections::VecDeque;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicI64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use sqlx::postgres::PgPoolOptions;
use sqlx::PgPool;
use sutra_persistence::migrate::{
    apply_migrations, collect_family, MigrationFamily, MigrationScript,
};
use sutra_persistence::stores::{
    audit_hand_over_take_sql, HandOverAsk, HandOverBatch, HandOverRow, HandOverSight, HandOverTake,
    HandOverUse, PgAuditHandOverStore,
};
use sutra_persistence::PersistenceError;
use uuid::Uuid;

use crate::fixture::{
    all_migration_roots, create_app_role, db_url, dep_a, dep_b, fresh_pool, fresh_pool_named,
    role_pool,
};

const WIDE: HandOverBatch = HandOverBatch {
    rows: 256,
    records: 1_000,
    bytes: 1 << 22,
};

fn row(sink: &str, instance_id: Uuid, record_count: i32, records: &str) -> HandOverRow {
    HandOverRow {
        sink: sink.to_owned(),
        deployment: dep_a(),
        instance_id,
        record_count,
        records: records.to_owned(),
    }
}

async fn insert(pool: &PgPool, rows: &[HandOverRow]) {
    let mut tx = pool.begin().await.unwrap();
    PgAuditHandOverStore::insert_in(&mut tx, rows)
        .await
        .unwrap();
    tx.commit().await.unwrap();
}

/// A take of `sink`, waiting for the lock of a take that was just dropped to go.
async fn take(
    store: &PgAuditHandOverStore,
    sink: &str,
    batch: &HandOverBatch,
    ask: &HandOverAsk,
) -> HandOverTake {
    for _ in 0..100 {
        if let Some(take) = store.take(sink, batch, ask).await.unwrap() {
            return take;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    panic!("the lock of {sink} was not released");
}

fn texts(take: &HandOverTake) -> Vec<&str> {
    take.rows.iter().map(|r| r.records.as_str()).collect()
}

fn engine_scripts() -> Vec<MigrationScript> {
    let roots = all_migration_roots();
    let refs: Vec<&Path> = roots.iter().map(PathBuf::as_path).collect();
    collect_family(&refs, MigrationFamily::Engine).unwrap()
}

#[ignore = "docker"]
#[tokio::test]
async fn the_hand_over_script_applies_on_new_and_on_0_9_3() {
    // A new database has it with everything else.
    let pool = fresh_pool().await;
    let tables: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM pg_class WHERE relname IN \
         ('audit_hand_over', 'audit_hand_over_state') AND relkind = 'r'",
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(tables, 2);

    // An engine database as 0.9.3 left it, and one with everything before this script.
    let scripts = engine_scripts();
    for (missing, ran) in [
        (&[406, 407, 1501, 1601, 1602][..], 5),
        (&[1601, 1602][..], 2),
        (&[1602][..], 1),
    ] {
        let admin = fresh_pool().await;
        let db = format!("hand_over_upgrade_{ran}");
        sqlx::query(&format!("CREATE DATABASE {db}"))
            .execute(&admin)
            .await
            .unwrap();
        let old = PgPoolOptions::new()
            .max_connections(2)
            .connect(&db_url(&db))
            .await
            .unwrap();
        let earlier: Vec<MigrationScript> = scripts
            .iter()
            .filter(|s| !missing.contains(&s.version))
            .cloned()
            .collect();
        let mut conn = old.acquire().await.unwrap();
        apply_migrations(&mut conn, &earlier).await.unwrap();
        assert_eq!(apply_migrations(&mut conn, &scripts).await.unwrap(), ran);
        drop(conn);
        assert_eq!(
            PgAuditHandOverStore::new(old).usable().await.unwrap(),
            HandOverUse::Usable
        );
    }
}

#[ignore = "docker"]
#[tokio::test]
async fn rows_come_in_order_and_bounded() {
    let pool = fresh_pool().await;
    let store = PgAuditHandOverStore::new(pool.clone());
    let (a, b) = (Uuid::new_v4(), Uuid::new_v4());
    let opened = store.open(&["sql"]).await.unwrap();
    assert_eq!(opened.len(), 1);
    assert_eq!((opened[0].last_id, &opened[0].last_reference), (0, &None));
    assert_eq!(store.open(&["sql"]).await.unwrap(), opened, "made once");

    insert(
        &pool,
        &[
            row("sql", a, 2, "one\ntwo\n"),
            row("sql", b, 1, "three\n"),
            row("files", a, 1, "other\n"),
        ],
    )
    .await;
    insert(&pool, &[row("sql", a, 3, "four\nfive\nsix\n")]).await;
    let all = ["one\ntwo\n", "three\n", "four\nfive\nsix\n"];

    let ask = HandOverAsk::default();
    let bounded = |rows, records, bytes| HandOverBatch {
        rows,
        records,
        bytes,
    };
    for (batch, expected) in [
        (WIDE, 3),
        (bounded(2, 1_000, 1 << 22), 2),
        // A row is taken while what precedes it is under the bound.
        (bounded(256, 3, 1 << 22), 2),
        (bounded(256, 2, 1 << 22), 1),
        (bounded(256, 1_000, 9), 2),
        (bounded(256, 1_000, 8), 1),
        // A first row over the bounds is taken alone.
        (bounded(256, 1, 1), 1),
    ] {
        let taken = take(&store, "sql", &batch, &ask).await;
        assert_eq!(texts(&taken), all[..expected], "{batch:?}");
    }

    let taken = take(&store, "sql", &WIDE, &ask).await;
    let ids: Vec<i64> = taken.rows.iter().map(|r| r.id).collect();
    assert!(ids.is_sorted());
    let from_second = HandOverAsk {
        floor: ids[1],
        except: vec![ids[2]],
        ..Default::default()
    };
    drop(taken);
    let taken = take(&store, "sql", &WIDE, &from_second).await;
    assert_eq!(texts(&taken), all[1..2]);
    drop(taken);

    // The rows of a repeated batch, whatever the bounds say, without those that are gone.
    let only = HandOverAsk {
        only: Some(vec![ids[0], ids[2], ids[2] + 100]),
        ..Default::default()
    };
    let taken = take(&store, "sql", &bounded(1, 1, 1), &only).await;
    assert_eq!(texts(&taken), [all[0], all[2]]);
    drop(taken);

    assert!(store.waits_for(&[b], &["sql"]).await.unwrap());
    assert!(!store.waits_for(&[b], &["files"]).await.unwrap());
    assert!(!store.waits_for(&[], &["sql"]).await.unwrap());
    assert_eq!(store.newest("sql").await.unwrap(), Some(ids[2]));
    assert_eq!(store.newest("otel").await.unwrap(), None);
    assert!(store.waits_through("sql", ids[0], &[]).await.unwrap());
    assert!(!store.waits_through("sql", ids[0] - 1, &[]).await.unwrap());
    assert!(!store.waits_through("sql", ids[0], &[ids[0]]).await.unwrap());
    assert!(store.waits_through("sql", ids[1], &[ids[0]]).await.unwrap());
    let backlog = store.backlog().await.unwrap();
    assert_eq!(backlog.keys().collect::<Vec<_>>(), ["files", "sql"]);
    assert_eq!((backlog["sql"].rows, backlog["sql"].bytes), (3, 28));
    assert!(backlog["sql"].oldest.is_some());

    let reference = "4d40c0e8-0000-0000-0000-000000000000:7";
    take(&store, "sql", &bounded(2, 1_000, 1 << 22), &ask)
        .await
        .delete(reference)
        .await
        .unwrap();
    let state = store.state().await.unwrap();
    assert_eq!(state[0].source, opened[0].source);
    assert_eq!(state[0].last_reference.as_deref(), Some(reference));
    assert_eq!(state[0].last_id, ids[1]);
    let taken = take(&store, "sql", &WIDE, &ask).await;
    assert_eq!(texts(&taken), all[2..]);
    drop(taken);
    assert!(!store.waits_for(&[b], &["sql"]).await.unwrap());
    assert!(store.waits_for(&[a], &["files"]).await.unwrap());
}

#[ignore = "docker"]
#[tokio::test]
async fn one_replica_ships_at_a_time() {
    let pool = fresh_pool().await;
    let store = PgAuditHandOverStore::new(pool.clone());
    let other = PgAuditHandOverStore::new(pool.clone());
    let a = Uuid::new_v4();
    insert(
        &pool,
        &[row("sql", a, 1, "one\n"), row("files", a, 1, "f\n")],
    )
    .await;

    let ask = HandOverAsk::default();
    let held = take(&store, "sql", &WIDE, &ask).await;
    assert!(other.take("sql", &WIDE, &ask).await.unwrap().is_none());
    // Each store has its own lock, and a step never meets one.
    drop(take(&other, "files", &WIDE, &ask).await);
    insert(&pool, &[row("sql", a, 1, "two\n")]).await;

    held.delete("r:1").await.unwrap();
    let next = other.take("sql", &WIDE, &ask).await.unwrap().unwrap();
    assert_eq!(texts(&next), ["two\n"]);
}

#[ignore = "docker"]
#[tokio::test]
async fn a_dropped_take_changes_nothing() {
    let pool = fresh_pool().await;
    let store = PgAuditHandOverStore::new(pool.clone());
    store.open(&["sql"]).await.unwrap();
    insert(&pool, &[row("sql", Uuid::new_v4(), 1, "one\n")]).await;
    let before = store.state().await.unwrap();

    let ask = HandOverAsk::default();
    let first = take(&store, "sql", &WIDE, &ask).await;
    let rows = first.rows.clone();
    drop(first);
    assert_eq!(take(&store, "sql", &WIDE, &ask).await.rows, rows);
    assert_eq!(store.state().await.unwrap(), before);
}

#[ignore = "docker"]
#[tokio::test]
async fn a_read_from_the_floor_misses_no_late_row() {
    let pool = fresh_pool().await;
    let store = PgAuditHandOverStore::new(pool.clone());
    let a = Uuid::new_v4();

    // The first step takes the lower id and commits last.
    let mut slow = pool.begin().await.unwrap();
    PgAuditHandOverStore::insert_in(&mut slow, &[row("sql", a, 1, "late\n")])
        .await
        .unwrap();
    insert(&pool, &[row("sql", a, 1, "early\n")]).await;

    let taken = take(&store, "sql", &WIDE, &HandOverAsk::default()).await;
    assert_eq!(texts(&taken), ["early\n"]);
    let floor = taken.rows[0].id;
    taken.delete("r:1").await.unwrap();
    slow.commit().await.unwrap();

    let from_floor = HandOverAsk {
        floor,
        ..Default::default()
    };
    assert!(take(&store, "sql", &WIDE, &from_floor)
        .await
        .rows
        .is_empty());
    let taken = take(&store, "sql", &WIDE, &HandOverAsk::default()).await;
    assert_eq!(texts(&taken), ["late\n"]);
}

#[ignore = "docker"]
#[tokio::test]
async fn a_clear_line_is_refused() {
    let pool = fresh_pool().await;
    let clear = "{\"v\":1}\n{\"v\":1,\"redactionOff\":true}\n";
    let mut tx = pool.begin().await.unwrap();
    let refused = PgAuditHandOverStore::insert_in(
        &mut tx,
        &[
            row("sql", Uuid::new_v4(), 1, "{\"v\":1}\n"),
            row("sql", Uuid::new_v4(), 2, clear),
        ],
    )
    .await
    .unwrap_err();
    assert!(
        matches!(refused, PersistenceError::InvalidArgument(_)),
        "{refused}"
    );
    assert!(!refused.is_transient());
    // A value that only mentions the member is not the mark.
    let field = "{\"v\":1,\"fields\":{\"redactionOff\":true}}\n";
    PgAuditHandOverStore::insert_in(&mut tx, &[row("sql", Uuid::new_v4(), 1, field)])
        .await
        .unwrap();
    let rows: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM audit_hand_over")
        .fetch_one(&mut *tx)
        .await
        .unwrap();
    assert_eq!(rows, 1);
}

#[ignore = "docker"]
#[tokio::test]
async fn usable_names_what_is_missing() {
    let (pool, db) = fresh_pool_named().await;
    let owner = PgAuditHandOverStore::new(pool.clone());
    assert_eq!(owner.usable().await.unwrap(), HandOverUse::Usable);

    let role = format!("hand_over_{}", std::process::id());
    let run = |sql: String| {
        let pool = pool.clone();
        async move {
            sqlx::query(&sql).execute(&pool).await.unwrap();
        }
    };
    run(format!(
        "CREATE ROLE {role} LOGIN PASSWORD 'app' NOBYPASSRLS"
    ))
    .await;
    let grants = [
        ("audit_hand_over", ["SELECT", "INSERT", "DELETE"]),
        ("audit_hand_over_state", ["SELECT", "INSERT", "UPDATE"]),
    ];
    for (table, rights) in grants {
        run(format!("GRANT {} ON {table} TO {role}", rights.join(", "))).await;
    }
    let as_role = role_pool(&db, &role).await;
    let store = PgAuditHandOverStore::new(as_role.clone());
    for (table, rights) in grants {
        for right in rights {
            run(format!("REVOKE {right} ON {table} FROM {role}")).await;
            assert_eq!(
                store.usable().await.unwrap(),
                HandOverUse::NoRight(vec![format!("{right} on {table}")])
            );
            run(format!("GRANT {right} ON {table} TO {role}")).await;
        }
    }
    // Two at once, in the order of the tables and their rights.
    run(format!(
        "REVOKE UPDATE ON audit_hand_over_state FROM {role}"
    ))
    .await;
    run(format!("REVOKE INSERT ON audit_hand_over FROM {role}")).await;
    assert_eq!(
        store.usable().await.unwrap(),
        HandOverUse::NoRight(vec![
            "INSERT on audit_hand_over".to_owned(),
            "UPDATE on audit_hand_over_state".to_owned(),
        ])
    );
    run(format!("GRANT UPDATE ON audit_hand_over_state TO {role}")).await;
    run(format!("GRANT INSERT ON audit_hand_over TO {role}")).await;

    // The role has its rights and does not own the table: row security binds it, and the policy
    // of the shipper admits its reads.
    assert_eq!(store.usable().await.unwrap(), HandOverUse::Usable);
    // It can hand over, for the deployment of its transaction and no other.
    let mut other = row("sql", Uuid::new_v4(), 1, "b\n");
    other.deployment = dep_b();
    for (rows, accepted) in [(row("sql", Uuid::new_v4(), 1, "a\n"), true), (other, false)] {
        let mut tx = sutra_persistence::scope::begin_deployment_tx(&as_role, &dep_a())
            .await
            .unwrap();
        let inserted = PgAuditHandOverStore::insert_in(&mut tx, &[rows]).await;
        assert_eq!(inserted.is_ok(), accepted, "{inserted:?}");
    }

    // Without that policy a shipper would see no row.
    run("DROP POLICY audit_hand_over_ship ON audit_hand_over".to_owned()).await;
    assert_eq!(store.usable().await.unwrap(), HandOverUse::HiddenRows);

    run(format!("ALTER ROLE {role} BYPASSRLS")).await;
    let store = PgAuditHandOverStore::new(role_pool(&db, &role).await);
    assert_eq!(store.usable().await.unwrap(), HandOverUse::Usable);
    store.open(&["sql"]).await.unwrap();

    run("DROP TABLE audit_hand_over_state".to_owned()).await;
    assert_eq!(owner.usable().await.unwrap(), HandOverUse::NoTable);
}

/// The rights a hand-over needs, on a role that owns nothing and is bound by row security.
async fn granted_role(pool: &PgPool) -> String {
    let role = create_app_role(pool, &[]).await;
    for grant in [
        "SELECT, INSERT, DELETE ON audit_hand_over",
        "SELECT, INSERT, UPDATE ON audit_hand_over_state",
    ] {
        sqlx::query(&format!("GRANT {grant} TO {role}"))
            .execute(pool)
            .await
            .unwrap();
    }
    role
}

#[ignore = "docker"]
#[tokio::test]
async fn a_bound_role_ships_the_rows_of_every_deployment() {
    let (pool, db) = fresh_pool_named().await;
    let role = granted_role(&pool).await;
    let owner = PgAuditHandOverStore::new(pool.clone());
    let bound = PgAuditHandOverStore::new(role_pool(&db, &role).await);
    let (a, b) = (Uuid::new_v4(), Uuid::new_v4());
    let mut of_b = row("sql", b, 1, "two\n");
    of_b.deployment = dep_b();
    insert(&pool, &[row("sql", a, 1, "one\n"), of_b]).await;

    assert_eq!(bound.usable().await.unwrap(), HandOverUse::Usable);
    bound.open(&["sql"]).await.unwrap();

    // What waits answers as for the owner.
    for store in [&owner, &bound] {
        assert!(store.waits_for(&[b], &["sql"]).await.unwrap());
        let newest = store.newest("sql").await.unwrap().expect("a row");
        assert!(store.waits_through("sql", newest, &[]).await.unwrap());
        assert_eq!(store.backlog().await.unwrap()["sql"].rows, 2);
    }
    assert_eq!(
        bound.newest("sql").await.unwrap(),
        owner.newest("sql").await.unwrap()
    );
    assert_eq!(
        bound.backlog().await.unwrap(),
        owner.backlog().await.unwrap()
    );

    let taken = take(&bound, "sql", &WIDE, &HandOverAsk::default()).await;
    assert_eq!(texts(&taken), ["one\n", "two\n"]);
    let newest = taken.rows[1].id;
    taken.delete("reference").await.unwrap();

    assert!(!bound.waits_for(&[a, b], &["sql"]).await.unwrap());
    assert_eq!(bound.newest("sql").await.unwrap(), None);
    assert!(!bound.waits_through("sql", newest, &[]).await.unwrap());
    assert!(bound.backlog().await.unwrap().is_empty());
    let left: i64 = sqlx::query_scalar("SELECT count(*) FROM audit_hand_over")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(left, 0);
}

#[ignore = "docker"]
#[tokio::test]
async fn a_plain_statement_of_a_bound_role_sees_its_deployment_only() {
    let (pool, db) = fresh_pool_named().await;
    let role = granted_role(&pool).await;
    // One connection: the one that has just shipped is the one that is asked afterwards.
    let url = db_url(&db).replace("postgres:postgres@", &format!("{role}:app@"));
    let one = PgPoolOptions::new()
        .max_connections(1)
        .connect(&url)
        .await
        .unwrap();
    let store = PgAuditHandOverStore::new(one.clone());
    store.open(&["sql"]).await.unwrap();
    insert(&pool, &[row("sql", Uuid::new_v4(), 1, "shipped\n")]).await;
    let taken = take(&store, "sql", &WIDE, &HandOverAsk::default()).await;
    taken.delete("reference").await.unwrap();
    assert_eq!(store.newest("sql").await.unwrap(), None);

    let mut of_b = row("sql", Uuid::new_v4(), 1, "two\n");
    of_b.deployment = dep_b();
    insert(
        &pool,
        &[row("sql", Uuid::new_v4(), 1, "one\n"), of_b.clone()],
    )
    .await;
    assert!(store.newest("sql").await.unwrap().is_some());
    let seen: Vec<String> = sqlx::query_scalar("SELECT records FROM audit_hand_over")
        .fetch_all(&one)
        .await
        .unwrap();
    assert!(seen.is_empty(), "{seen:?}");

    let mut tx = sutra_persistence::scope::begin_deployment_tx(&one, &dep_a())
        .await
        .unwrap();
    let seen: Vec<String> = sqlx::query_scalar("SELECT records FROM audit_hand_over")
        .fetch_all(&mut *tx)
        .await
        .unwrap();
    assert_eq!(seen, ["one\n"]);
    let refused = PgAuditHandOverStore::insert_in(&mut tx, &[of_b]).await;
    assert!(refused.is_err(), "{refused:?}");
}

#[ignore = "docker"]
#[tokio::test]
async fn a_bound_role_takes_by_the_primary_key() {
    let (pool, db) = fresh_pool_named().await;
    let role = granted_role(&pool).await;
    sqlx::query(
        "INSERT INTO audit_hand_over \
           (sink, deployment_id, instance_id, record_count, byte_count, records) \
         SELECT 'sql', CASE WHEN g % 2 = 0 THEN $1 ELSE $2 END, gen_random_uuid(), 1, 2, \
                'a' || chr(10) \
         FROM generate_series(1, 20000) g",
    )
    .bind(dep_a().as_str())
    .bind(dep_b().as_str())
    .execute(&pool)
    .await
    .unwrap();
    sqlx::query("ANALYZE audit_hand_over")
        .execute(&pool)
        .await
        .unwrap();
    let bound = role_pool(&db, &role).await;
    for mode in ["force_custom_plan", "force_generic_plan"] {
        let mut tx = bound.begin().await.unwrap();
        sqlx::raw_sql(&format!(
            "SET LOCAL sutra.audit_hand_over = 'all'; SET LOCAL plan_cache_mode = {mode}; \
             PREPARE taken AS {}",
            audit_hand_over_take_sql()
        ))
        .execute(&mut *tx)
        .await
        .unwrap();
        let lines: Vec<String> = sqlx::query_scalar(
            "EXPLAIN EXECUTE taken('sql', 256, 4194304, 1000, '{}'::bigint[], 0)",
        )
        .fetch_all(&mut *tx)
        .await
        .unwrap();
        sqlx::raw_sql("DEALLOCATE taken")
            .execute(&mut *tx)
            .await
            .unwrap();
        let found = lines.join("\n");
        assert!(found.contains("audit_hand_over_pkey"), "{mode}:\n{found}");
        assert!(!found.contains("Seq Scan"), "{mode}:\n{found}");
    }
}

#[ignore = "docker"]
#[tokio::test]
async fn sight_says_what_a_role_can_conclude() {
    let (pool, db) = fresh_pool_named().await;
    let owner = PgAuditHandOverStore::new(pool.clone());
    let run = |sql: String| {
        let pool = pool.clone();
        async move {
            sqlx::query(&sql).execute(&pool).await.unwrap();
        }
    };
    let pid = std::process::id();
    let (bare, bound, reader) = (
        format!("sight_bare_{pid}"),
        format!("sight_bound_{pid}"),
        format!("sight_reader_{pid}"),
    );
    for (role, attribute) in [
        (&bare, "NOBYPASSRLS"),
        (&bound, "NOBYPASSRLS"),
        (&reader, "BYPASSRLS"),
    ] {
        run(format!(
            "CREATE ROLE {role} LOGIN PASSWORD 'app' {attribute}"
        ))
        .await;
    }
    run(format!(
        "GRANT SELECT, INSERT, DELETE ON audit_hand_over TO {bound}"
    ))
    .await;
    run(format!(
        "GRANT SELECT, INSERT, UPDATE ON audit_hand_over_state TO {bound}"
    ))
    .await;
    run(format!(
        "GRANT SELECT ON audit_hand_over, audit_hand_over_state TO {reader}"
    ))
    .await;
    let bare = PgAuditHandOverStore::new(role_pool(&db, &bare).await);
    let bound = PgAuditHandOverStore::new(role_pool(&db, &bound).await);
    let reader = PgAuditHandOverStore::new(role_pool(&db, &reader).await);

    assert_eq!(owner.sight().await.unwrap(), HandOverSight::Seen);
    // Never written: no row can be there, whoever asks.
    assert_eq!(bare.sight().await.unwrap(), HandOverSight::Empty);

    let instance = Uuid::new_v4();
    insert(&pool, &[row("sql", instance, 1, "a\n")]).await;
    assert_eq!(bare.sight().await.unwrap(), HandOverSight::Hidden);
    // Every right: the policy of the shipper admits its reads.
    assert_eq!(bound.sight().await.unwrap(), HandOverSight::Seen);
    assert!(bound.waits_for(&[instance], &["sql"]).await.unwrap());
    assert_eq!(reader.sight().await.unwrap(), HandOverSight::Seen);
    // Without that policy row security hides the row, every right or not.
    run("DROP POLICY audit_hand_over_ship ON audit_hand_over".to_owned()).await;
    assert_eq!(bound.sight().await.unwrap(), HandOverSight::Hidden);
    assert!(!bound.waits_for(&[instance], &["sql"]).await.unwrap());

    run("DELETE FROM audit_hand_over".to_owned()).await;
    run("VACUUM audit_hand_over".to_owned()).await;
    assert_eq!(bare.sight().await.unwrap(), HandOverSight::Empty);

    run("DROP TABLE audit_hand_over".to_owned()).await;
    assert_eq!(owner.sight().await.unwrap(), HandOverSight::Empty);
    assert_eq!(bare.sight().await.unwrap(), HandOverSight::Empty);
}

/// While a snapshot is held no dead row goes away, and the statistics of a table that was empty
/// when it was analysed say nothing: the take reads what lies behind its floor all the same, with
/// a plan made for its values and with a generic one.
#[ignore = "docker"]
#[tokio::test]
async fn a_take_reads_nothing_before_its_floor() {
    const DEAD: i64 = 5_000;
    let (pool, db) = fresh_pool_named().await;
    let instance = Uuid::new_v4();
    insert(&pool, &[row("sql", instance, 1, "first\n")]).await;
    let mut snapshot = pool.begin().await.unwrap();
    sqlx::query("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ")
        .execute(&mut *snapshot)
        .await
        .unwrap();
    sqlx::query("SELECT count(*) FROM audit_hand_over")
        .execute(&mut *snapshot)
        .await
        .unwrap();
    for _ in 0..DEAD / 100 {
        insert(&pool, &vec![row("sql", instance, 1, "gone\n"); 100]).await;
        sqlx::query("DELETE FROM audit_hand_over")
            .execute(&pool)
            .await
            .unwrap();
    }
    sqlx::query("ANALYZE audit_hand_over")
        .execute(&pool)
        .await
        .unwrap();
    insert(&pool, &vec![row("sql", instance, 1, "waits\n"); 4]).await;
    let first: i64 = sqlx::query_scalar("SELECT min(id) FROM audit_hand_over")
        .fetch_one(&pool)
        .await
        .unwrap();

    let mut read = Vec::new();
    for plan in ["force_custom_plan", "force_generic_plan"] {
        // One session, so that its counts can be asked for.
        let options: sqlx::postgres::PgConnectOptions = db_url(&db).parse().unwrap();
        let one = PgPoolOptions::new()
            .max_connections(1)
            .connect_with(options.options([("plan_cache_mode", plan)]))
            .await
            .unwrap();
        let entries = || async {
            sqlx::query("SELECT pg_stat_force_next_flush()")
                .execute(&one)
                .await
                .unwrap();
            sqlx::query_scalar::<_, i64>(
                "SELECT idx_tup_read FROM pg_stat_user_indexes \
                  WHERE indexrelname = 'audit_hand_over_pkey'",
            )
            .fetch_one(&one)
            .await
            .unwrap()
        };
        let before = entries().await;
        let ask = HandOverAsk {
            floor: first,
            ..HandOverAsk::default()
        };
        let taken = take(&PgAuditHandOverStore::new(one.clone()), "sql", &WIDE, &ask).await;
        assert_eq!(texts(&taken), ["waits\n"; 4]);
        drop(taken);
        read.push((plan, entries().await - before));
    }
    println!("index entries read: {read:?}");
    assert!(read.iter().all(|(_, n)| *n <= 100), "{read:?}");
}

// -------------------------------------------------------------------------------------------
// The table under load
// -------------------------------------------------------------------------------------------

const MIB: i64 = 1 << 20;

/// About 2.8 kB of records of one pass: the members repeat as those of real records do, the ids
/// and digests do not.
fn pass_records(instance: Uuid) -> String {
    let attempt = Uuid::new_v4();
    let mut records = String::new();
    for seq in 1..=3 {
        let digest = format!("{}{}", Uuid::new_v4().simple(), Uuid::new_v4().simple());
        records.push_str(&format!(
            "{{\"v\":1,\"eventType\":\"NODE_COMPLETED\",\"instanceId\":\"{instance}\",\
             \"attemptId\":\"{attempt}\",\"seq\":{seq},\"nodeId\":\"step-{seq}\",\
             \"at\":\"2027-01-01T10:00:00.000000Z\",\"digest\":\"{digest}\",\"payload\":{{"
        ));
        for field in 0..18 {
            records.push_str(&format!(
                "\"field{field}\":\"value of the field number {field}\","
            ));
        }
        records.push_str("\"end\":true}}\n");
    }
    records
}

/// One pass, as one row in a transaction of its own. Returns its bytes.
async fn insert_pass(pool: &PgPool) -> i64 {
    let instance = Uuid::new_v4();
    let records = pass_records(instance);
    let bytes = records.len() as i64;
    insert(pool, &[row("sql", instance, 3, &records)]).await;
    bytes
}

/// Rows at `rate` a second until `until`; returns how many.
async fn insert_at(pool: &PgPool, rate: u32, until: Instant) -> u64 {
    let mut pace = tokio::time::interval(Duration::from_secs_f64(1.0 / f64::from(rate)));
    let mut rows = 0;
    while Instant::now() < until {
        pace.tick().await;
        insert_pass(pool).await;
        rows += 1;
    }
    rows
}

/// Where the reads begin, as the engine's shipper decides it: the first id of a batch read 10 s
/// ago, and a read from the start once a minute.
#[derive(Default)]
struct Floor {
    read: VecDeque<(Instant, i64)>,
    full_read: Option<Instant>,
}

impl Floor {
    fn next(&mut self, now: Instant) -> i64 {
        if self
            .full_read
            .is_none_or(|at| now.duration_since(at) >= Duration::from_secs(60))
        {
            self.full_read = Some(now);
            return 0;
        }
        while self.read.len() > 1 && now.duration_since(self.read[1].0) >= Duration::from_secs(10) {
            self.read.pop_front();
        }
        match self.read.front() {
            Some((at, id)) if now.duration_since(*at) >= Duration::from_secs(10) => *id,
            _ => 0,
        }
    }

    fn note(&mut self, now: Instant, first: i64) {
        if self
            .read
            .back()
            .is_none_or(|(at, _)| now.duration_since(*at) >= Duration::from_secs(1))
        {
            self.read.push_back((now, first));
        }
    }
}

/// What the shipper did.
#[derive(Default)]
struct Shipped {
    /// When each take began and how long it took.
    takes: Mutex<Vec<(Instant, Duration)>>,
    rows: AtomicI64,
    last_id: AtomicI64,
}

/// Take and delete until `stop`.
async fn ship(store: PgAuditHandOverStore, shipped: Arc<Shipped>, stop: Arc<AtomicBool>) {
    let batch = HandOverBatch {
        rows: 256,
        records: 256,
        bytes: 8 * MIB,
    };
    let mut floor = Floor::default();
    while !stop.load(Ordering::SeqCst) {
        let ask = HandOverAsk {
            floor: floor.next(Instant::now()),
            ..HandOverAsk::default()
        };
        let begun = Instant::now();
        let take = store.take("sql", &batch, &ask).await.expect("take");
        let took = begun.elapsed();
        shipped.takes.lock().expect("takes").push((begun, took));
        let Some(take) = take else {
            tokio::time::sleep(Duration::from_millis(50)).await;
            continue;
        };
        let (rows, first, last) = (
            take.rows.len(),
            take.rows.first().map(|r| r.id),
            take.rows.last().map(|r| r.id),
        );
        let (Some(first), Some(last)) = (first, last) else {
            drop(take);
            tokio::time::sleep(Duration::from_millis(5)).await;
            continue;
        };
        floor.note(Instant::now(), first);
        take.delete("reference").await.expect("delete");
        shipped.rows.fetch_add(rows as i64, Ordering::SeqCst);
        shipped.last_id.store(last, Ordering::SeqCst);
        // A batch that was not full: the next one waits, as a woken shipper does.
        if rows * 3 < 256 {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    }
}

/// The 99th percentile of the takes that began in `from..to`, and how many they were.
fn take_p99(shipped: &Shipped, from: Instant, to: Instant) -> (Duration, usize) {
    let mut took: Vec<Duration> = shipped
        .takes
        .lock()
        .expect("takes")
        .iter()
        .filter(|(at, _)| *at >= from && *at < to)
        .map(|(_, took)| *took)
        .collect();
    took.sort();
    let at = (took.len().saturating_sub(1)) * 99 / 100;
    (took[at], took.len())
}

/// The table with its TOAST table and indexes.
async fn table_bytes(pool: &PgPool) -> i64 {
    sqlx::query_scalar("SELECT pg_total_relation_size('audit_hand_over')")
        .fetch_one(pool)
        .await
        .expect("size")
}

/// `rate` rows a second until `until`, the table's size printed every 30 s.
async fn load(pool: &PgPool, rate: u32, until: Instant) -> u64 {
    let began = Instant::now();
    let sizes = {
        let pool = pool.clone();
        tokio::spawn(async move {
            while Instant::now() + Duration::from_secs(30) < until {
                tokio::time::sleep(Duration::from_secs(30)).await;
                println!(
                    "{rate}/s, {:>4} s: {:.1} MiB",
                    began.elapsed().as_secs(),
                    table_bytes(&pool).await as f64 / MIB as f64
                );
            }
        })
    };
    let rows = insert_at(pool, rate, until).await;
    sizes.await.expect("sizes");
    rows
}

/// The table stays small at 300 and 900 steps a second with a store that takes everything, reads
/// stay quick while another transaction holds an old snapshot, and a full table drains faster
/// than 1,500 rows a second beside the load. A measurement: run it in a release build, on a
/// machine that does nothing else; it takes about half an hour.
#[ignore = "measurement"]
#[tokio::test(flavor = "multi_thread")]
async fn the_table_stays_small() {
    let pool = fresh_pool().await;
    let store = PgAuditHandOverStore::new(pool.clone());
    store.open(&["sql"]).await.expect("open");
    let shipped = Arc::new(Shipped::default());
    let stop = Arc::new(AtomicBool::new(false));
    let shipper = tokio::spawn(ship(store.clone(), shipped.clone(), stop.clone()));
    let minutes = |n: u64| Duration::from_secs(n * 60);

    // 300 a second; in the last 3 minutes another session keeps a snapshot open.
    let began = Instant::now();
    let snapshot_from = began + minutes(7);
    let end = began + minutes(10);
    let mut rows_300 = load(&pool, 300, snapshot_from).await;
    let mut snapshot = pool.begin().await.expect("snapshot");
    sqlx::raw_sql("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ")
        .execute(&mut *snapshot)
        .await
        .expect("isolation");
    sqlx::query("SELECT count(*) FROM audit_hand_over")
        .execute(&mut *snapshot)
        .await
        .expect("the snapshot");
    rows_300 += load(&pool, 300, end).await;
    let size_300 = table_bytes(&pool).await;
    snapshot.rollback().await.expect("release");
    let (p99_free, takes_free) = take_p99(&shipped, began, snapshot_from);
    let (p99_held, takes_held) = take_p99(&shipped, snapshot_from, end);
    let stored: i32 = {
        insert_pass(&pool).await;
        sqlx::query_scalar("SELECT coalesce(max(pg_column_size(records)), 0) FROM audit_hand_over")
            .fetch_one(&pool)
            .await
            .expect("stored size")
    };
    println!(
        "RESULT 300/s: {rows_300} rows ({:.0}/s, {} bytes each, about {stored} as stored), \
         {:.1} MiB at the end; take p99 {p99_free:?} over {takes_free} takes, with a snapshot \
         held {p99_held:?} over {takes_held}",
        rows_300 as f64 / 600.0,
        pass_records(Uuid::new_v4()).len(),
        size_300 as f64 / MIB as f64,
    );

    let began_900 = Instant::now();
    let rows_900 = load(&pool, 900, began_900 + minutes(10)).await;
    let size_900 = table_bytes(&pool).await;
    let (p99_900, takes_900) = take_p99(&shipped, began_900, began_900 + minutes(10));
    println!(
        "RESULT 900/s: {rows_900} rows ({:.0}/s), {:.1} MiB at the end; take p99 {p99_900:?} \
         over {takes_900} takes",
        rows_900 as f64 / 600.0,
        size_900 as f64 / MIB as f64,
    );

    // Nobody ships until 1 GiB of records waits.
    stop.store(true, Ordering::SeqCst);
    shipper.await.expect("shipper");
    let mut bytes = 0;
    let mut full_rows = 0i64;
    while bytes < 1024 * MIB {
        let mut rows = Vec::with_capacity(100);
        for _ in 0..100 {
            let instance = Uuid::new_v4();
            let records = pass_records(instance);
            bytes += records.len() as i64;
            rows.push(row("sql", instance, 3, &records));
        }
        insert(&pool, &rows).await;
        full_rows += rows.len() as i64;
    }
    let (waiting, waiting_bytes, last): (i64, i64, i64) =
        sqlx::query_as("SELECT count(*), sum(byte_count)::int8, max(id) FROM audit_hand_over")
            .fetch_one(&pool)
            .await
            .expect("backlog");
    println!(
        "full: {waiting} rows, {:.0} MiB of records, {:.0} MiB on disk ({full_rows} inserted)",
        waiting_bytes as f64 / MIB as f64,
        table_bytes(&pool).await as f64 / MIB as f64,
    );

    let shipped = Arc::new(Shipped::default());
    let stop = Arc::new(AtomicBool::new(false));
    let drain_began = Instant::now();
    let shipper = tokio::spawn(ship(store.clone(), shipped.clone(), stop.clone()));
    let beside = {
        let (pool, stop) = (pool.clone(), stop.clone());
        tokio::spawn(async move {
            let began = Instant::now();
            let mut pace = tokio::time::interval(Duration::from_secs_f64(1.0 / 300.0));
            let mut rows = 0u64;
            while !stop.load(Ordering::SeqCst) {
                pace.tick().await;
                insert_pass(&pool).await;
                rows += 1;
            }
            rows as f64 / began.elapsed().as_secs_f64()
        })
    };
    while shipped.last_id.load(Ordering::SeqCst) < last {
        assert!(
            drain_began.elapsed() < minutes(20),
            "the table did not drain"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let drained_in = drain_began.elapsed();
    stop.store(true, Ordering::SeqCst);
    shipper.await.expect("shipper");
    let beside_rate = beside.await.expect("load");
    let drain_rate = waiting as f64 / drained_in.as_secs_f64();
    println!(
        "RESULT drain: {waiting} rows of the full table in {:.1} s = {drain_rate:.0} rows/s, \
         beside a load of {beside_rate:.0}/s",
        drained_in.as_secs_f64()
    );

    assert!(
        rows_300 as f64 / 600.0 >= 285.0,
        "the load of 300/s was not reached"
    );
    assert!(
        rows_900 as f64 / 600.0 >= 855.0,
        "the load of 900/s was not reached"
    );
    assert!(size_300 < 64 * MIB, "{size_300} bytes after 300/s");
    assert!(size_900 < 64 * MIB, "{size_900} bytes after 900/s");
    assert!(
        p99_free <= Duration::from_millis(5),
        "take p99 {p99_free:?}"
    );
    assert!(
        p99_held <= Duration::from_millis(5),
        "take p99 {p99_held:?} with a snapshot"
    );
    assert!(drain_rate > 1500.0, "drained {drain_rate:.0} rows/s");
}
