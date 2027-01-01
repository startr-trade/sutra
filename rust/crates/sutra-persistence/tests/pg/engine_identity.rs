//! The name of an engine database (`V1501`), and the report of two servers under one name.

use std::sync::Arc;
use std::time::Duration;

use sqlx::postgres::PgPoolOptions;
use sutra_persistence::scope::AuditOwner;
use sutra_persistence::stores::{EngineIdentity, PgEngineIdentityStore};
use uuid::Uuid;

use crate::fixture::{db_url, fresh_audit_pool, fresh_pool_named};

async fn eight_at_once(store: &PgEngineIdentityStore, server: &str) -> Vec<EngineIdentity> {
    let tasks: Vec<_> = (0..8)
        .map(|_| {
            let (store, server) = (store.clone(), server.to_owned());
            tokio::spawn(async move { store.settle(Some(&server)).await.unwrap() })
        })
        .collect();
    let mut found = Vec::new();
    for task in tasks {
        found.push(task.await.unwrap());
    }
    found
}

#[ignore = "docker"]
#[tokio::test]
async fn two_replicas_take_one_name() {
    let (pool, _) = fresh_pool_named().await;
    let store = PgEngineIdentityStore::new(pool);
    for (server, former) in [("s:1", vec![]), ("s:2", vec!["s:1".to_owned()])] {
        let expected = EngineIdentity {
            name: server.to_owned(),
            former,
        };
        for found in eight_at_once(&store, server).await {
            assert_eq!(found, expected);
        }
    }
}

#[ignore = "docker"]
#[tokio::test]
async fn a_database_loaded_from_a_dump_takes_a_new_name_and_knows_the_former() {
    let (pool, db) = fresh_pool_named().await;
    let server = |pool: sqlx::PgPool| async move {
        sqlx::query_scalar::<_, String>(
            "SELECT system_identifier::text || ':' || \
             (SELECT oid::text FROM pg_database WHERE datname = current_database()) \
             FROM pg_control_system()",
        )
        .fetch_one(&pool)
        .await
        .unwrap()
    };
    let first = server(pool.clone()).await;
    PgEngineIdentityStore::new(pool.clone())
        .settle(Some(&first))
        .await
        .unwrap();
    pool.close().await;

    // A copy under another oid stands for a database loaded from a dump.
    let admin = sqlx::PgPool::connect(&db_url("postgres")).await.unwrap();
    let copy = format!("copy_{}", Uuid::new_v4().simple());
    sqlx::query(&format!("CREATE DATABASE {copy} TEMPLATE {db}"))
        .execute(&admin)
        .await
        .unwrap();
    let copied = sqlx::PgPool::connect(&db_url(&copy)).await.unwrap();
    let second = server(copied.clone()).await;
    assert_ne!(first, second);
    let store = PgEngineIdentityStore::new(copied);
    let moved = store.settle(Some(&second)).await.unwrap();
    assert_eq!(
        (moved.name, moved.former),
        (second.clone(), vec![first.clone()])
    );

    let back = store.settle(Some(&first)).await.unwrap();
    assert_eq!((back.name, back.former), (first, vec![second]));
}

#[ignore = "docker"]
#[tokio::test]
async fn two_servers_under_one_name_are_reported() {
    let pool = fresh_audit_pool().await;
    for (name, places, expected) in [
        ("db-1", ["a", "b", "a"], [false, false, true]),
        ("db-2", ["a", "b", "b"], [false, false, false]),
    ] {
        for (place, turn) in places.into_iter().zip(expected) {
            let found: bool = sqlx::query_scalar("SELECT audit_engine_seen($1, $2, $3)")
                .bind(AuditOwner::of(name).key())
                .bind(name)
                .bind(place)
                .fetch_one(&pool)
                .await
                .unwrap();
            assert_eq!(found, turn, "{name} at {place}");
        }
    }
}

/// The advisory lock the widened insert waits for.
const WIDEN: &str = "hashtextextended('widen', 0)";

#[ignore = "docker"]
#[tokio::test]
async fn engines_that_start_together_are_all_entered() {
    let base = fresh_audit_pool().await;
    let db: String = sqlx::query_scalar("SELECT current_database()")
        .fetch_one(&base)
        .await
        .unwrap();
    // An index made before the two unique ones is filled before them: its function then holds
    // every insert between its look for a row and its first unique index, until the test lets go.
    sqlx::raw_sql(&format!(
        "CREATE FUNCTION widen(bigint) RETURNS bigint LANGUAGE plpgsql IMMUTABLE AS \
         $$ BEGIN PERFORM pg_advisory_xact_lock_shared({WIDEN}); RETURN $1; END $$; \
         CREATE INDEX audit_engine_widen ON audit_engine (widen(engine)); \
         ALTER TABLE audit_engine DROP CONSTRAINT audit_engine_pkey, \
           DROP CONSTRAINT audit_engine_engine_database_key, \
           ADD CONSTRAINT audit_engine_pkey PRIMARY KEY (engine), \
           ADD CONSTRAINT audit_engine_engine_database_key UNIQUE (engine_database)"
    ))
    .execute(&base)
    .await
    .unwrap();
    let pool = PgPoolOptions::new()
        .min_connections(8)
        .max_connections(8)
        .connect(&db_url(&db))
        .await
        .unwrap();
    let mut holder = base.acquire().await.unwrap();

    for round in 0..500 {
        let name = format!("db-{round}");
        sqlx::query(&format!("SELECT pg_advisory_lock({WIDEN})"))
            .execute(&mut *holder)
            .await
            .unwrap();
        let barrier = Arc::new(tokio::sync::Barrier::new(8));
        let calls: Vec<_> = (0..8)
            .map(|_| {
                let (pool, name, barrier) = (pool.clone(), name.clone(), barrier.clone());
                tokio::spawn(async move {
                    barrier.wait().await;
                    sqlx::query("SELECT audit_engine_seen($1, $2, NULL)")
                        .bind(AuditOwner::of(&name).key())
                        .bind(&name)
                        .execute(&pool)
                        .await
                })
            })
            .collect();
        tokio::time::timeout(Duration::from_secs(30), async {
            loop {
                let waiting: i64 = sqlx::query_scalar(
                    "SELECT COUNT(*) FROM pg_locks WHERE locktype = 'advisory' AND NOT granted \
                       AND database = (SELECT oid FROM pg_database \
                                        WHERE datname = current_database())",
                )
                .fetch_one(&base)
                .await
                .unwrap();
                if waiting == 8 {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        })
        .await
        .expect("all calls wait");
        sqlx::query(&format!("SELECT pg_advisory_unlock({WIDEN})"))
            .execute(&mut *holder)
            .await
            .unwrap();
        for call in calls {
            call.await.unwrap().expect("entered");
        }
        let rows: i64 =
            sqlx::query_scalar("SELECT COUNT(*) FROM audit_engine WHERE engine_database = $1")
                .bind(&name)
                .fetch_one(&base)
                .await
                .unwrap();
        assert_eq!(rows, 1, "{name}");
    }
}
