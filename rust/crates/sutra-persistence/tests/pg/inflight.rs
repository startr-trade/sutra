//! `PgInflightChainStore` against a real PostgreSQL: the marker a synchronous-call chain writes
//! when it begins, its deletion inside the instance's final step, and the sweep that releases a
//! vanished holder's dedup rows and admission row — and leaves a live holder's chain alone.

use std::time::Duration;

use sutra_persistence::stores::{
    InboxSeenState, InboxStore, LeaseStore, PgInboxStore, PgInflightChainStore, PgLeaseStore,
};
use sutra_persistence::PersistenceError;
use uuid::Uuid;

use crate::fixture::{dep_a, fresh_pool};

async fn markers(pool: &sqlx::PgPool) -> i64 {
    sqlx::query_scalar("SELECT COUNT(*) FROM inflight_sync_chain")
        .fetch_one(pool)
        .await
        .unwrap()
}

#[ignore = "docker"]
#[tokio::test]
async fn the_sweep_releases_a_dead_holders_dedup_rows_and_keeps_a_live_one() {
    let pool = fresh_pool().await;
    let inbox = PgInboxStore::new(pool.clone());
    let store = PgInflightChainStore::new(pool.clone());
    let dead = Uuid::new_v4();
    let live = Uuid::new_v4();

    assert!(inbox.record_seen(&dep_a(), "in", "evt-dead").await.unwrap());
    assert!(inbox.record_seen(&dep_a(), "in", "evt-live").await.unwrap());
    let dead_keys = [("in".to_string(), "evt-dead".to_string())];
    let live_keys = [("in".to_string(), "evt-live".to_string())];
    // A previous process on this host, and the current one.
    store
        .begin(&dep_a(), dead, &dead_keys, "host-1-111-aaaa")
        .await
        .unwrap();
    store
        .begin(&dep_a(), live, &live_keys, "host-1-222-bbbb")
        .await
        .unwrap();

    let released = store
        .sweep(
            &dep_a(),
            "host-1",
            "host-1-222-bbbb",
            Duration::from_secs(900),
        )
        .await
        .unwrap();
    assert_eq!(released, 1);
    // The dead chain's delivery is a first observation again; the live one is untouched.
    assert!(inbox.record_seen(&dep_a(), "in", "evt-dead").await.unwrap());
    assert!(!inbox.record_seen(&dep_a(), "in", "evt-live").await.unwrap());
    assert_eq!(markers(&pool).await, 1);

    // Past the age bound, any holder's marker is released.
    let released = store
        .sweep(
            &dep_a(),
            "other-host",
            "other-host-1-cccc",
            Duration::from_nanos(1),
        )
        .await
        .unwrap();
    assert_eq!(released, 1);
    assert_eq!(markers(&pool).await, 0);
}

/// A holder that says in the database that it runs is not a dead process of the host, however
/// alike the two holders' names are.
#[ignore = "docker"]
#[tokio::test]
async fn the_sweep_keeps_the_marker_of_a_running_engine_of_the_same_host() {
    let pool = fresh_pool().await;
    let inbox = PgInboxStore::new(pool.clone());
    let store = PgInflightChainStore::new(pool.clone());
    let leases = PgLeaseStore::new(pool.clone());
    let (first, second) = ("host-1-111-aaaa", "host-1-222-bbbb");
    for holder in [first, second] {
        let lease = format!("engine:{holder}");
        leases
            .try_acquire(&lease, holder, Duration::from_secs(30))
            .await
            .unwrap()
            .expect("the engine's own lease");
    }
    assert!(inbox.record_seen(&dep_a(), "in", "evt-1").await.unwrap());
    let keys = [("in".to_string(), "evt-1".to_string())];
    store
        .begin(&dep_a(), Uuid::new_v4(), &keys, first)
        .await
        .unwrap();

    let dep = dep_a();
    let sweep = || store.sweep(&dep, "host-1", second, Duration::from_secs(900));
    assert_eq!(sweep().await.unwrap(), 0, "the first engine runs");
    assert!(!inbox.record_seen(&dep_a(), "in", "evt-1").await.unwrap());

    sqlx::query("UPDATE lease SET expires_at = now() - interval '1 second' WHERE holder = $1")
        .bind(first)
        .execute(&pool)
        .await
        .unwrap();
    assert_eq!(
        sweep().await.unwrap(),
        1,
        "the first engine's lease ran out"
    );
    assert_eq!(markers(&pool).await, 0);
}

#[ignore = "docker"]
#[tokio::test]
async fn clear_deletes_the_marker_and_is_idempotent() {
    let pool = fresh_pool().await;
    let store = PgInflightChainStore::new(pool.clone());
    let instance = Uuid::new_v4();
    store.begin(&dep_a(), instance, &[], "h-1-x").await.unwrap();
    assert_eq!(markers(&pool).await, 1);
    store.clear(&dep_a(), instance).await.unwrap();
    store.clear(&dep_a(), instance).await.unwrap();
    assert_eq!(markers(&pool).await, 0);
}

#[ignore = "docker"]
#[tokio::test]
async fn forget_releases_one_dedup_row() {
    let pool = fresh_pool().await;
    let inbox = PgInboxStore::new(pool);
    assert!(inbox.record_seen(&dep_a(), "in", "evt-1").await.unwrap());
    assert!(inbox.forget(&dep_a(), "in", "evt-1").await.unwrap());
    assert!(!inbox.forget(&dep_a(), "in", "evt-1").await.unwrap());
    assert!(inbox.record_seen(&dep_a(), "in", "evt-1").await.unwrap());
}

#[ignore = "docker"]
#[tokio::test]
async fn a_chain_records_its_keys_with_its_marker_and_a_recorded_key_refuses_both() {
    let pool = fresh_pool().await;
    let inbox = PgInboxStore::new(pool.clone());
    let store = PgInflightChainStore::new(pool.clone());
    let keys = [("in".to_string(), "evt-1".to_string())];

    store
        .begin_recording(&dep_a(), Uuid::new_v4(), &keys, "host-1-111-aaaa")
        .await
        .unwrap();
    assert_eq!(markers(&pool).await, 1);
    assert_eq!(
        inbox.check(&dep_a(), "in", "evt-1").await.unwrap(),
        InboxSeenState::InDoubt,
        "written, and held by the chain that wrote it"
    );

    let refused = store
        .begin_recording(&dep_a(), Uuid::new_v4(), &keys, "host-1-111-aaaa")
        .await
        .unwrap_err();
    assert!(
        matches!(refused, PersistenceError::InboxDuplicate { .. }),
        "{refused:?}"
    );
    assert_eq!(
        markers(&pool).await,
        1,
        "the loser leaves no marker naming the key"
    );
}

#[ignore = "docker"]
#[tokio::test]
async fn a_record_is_in_doubt_only_while_a_marker_names_it() {
    let pool = fresh_pool().await;
    let inbox = PgInboxStore::new(pool.clone());
    let store = PgInflightChainStore::new(pool.clone());
    let chain = Uuid::new_v4();
    let quoted = "ev\"t'2";
    let keys = [("in".to_string(), quoted.to_string())];

    assert_eq!(
        inbox.check(&dep_a(), "in", quoted).await.unwrap(),
        InboxSeenState::Absent
    );
    store
        .begin_recording(&dep_a(), chain, &keys, "host-1-111-aaaa")
        .await
        .unwrap();
    assert_eq!(
        inbox.check(&dep_a(), "in", quoted).await.unwrap(),
        InboxSeenState::InDoubt,
        "a key that needs JSON escaping still matches"
    );
    // Another channel's record under the same id is not held.
    assert!(inbox.record_seen(&dep_a(), "other", quoted).await.unwrap());
    assert_eq!(
        inbox.check(&dep_a(), "other", quoted).await.unwrap(),
        InboxSeenState::Recorded
    );

    store.clear(&dep_a(), chain).await.unwrap();
    assert_eq!(
        inbox.check(&dep_a(), "in", quoted).await.unwrap(),
        InboxSeenState::Recorded,
        "the chain finished and its record stands"
    );
}

#[ignore = "docker"]
#[tokio::test]
async fn the_sweep_resolves_a_failed_release_so_the_redelivery_runs() {
    let pool = fresh_pool().await;
    let inbox = PgInboxStore::new(pool.clone());
    let store = PgInflightChainStore::new(pool.clone());
    let keys = [("in".to_string(), "evt-3".to_string())];
    // The chain failed and could not forget: the record and the marker both stayed.
    store
        .begin_recording(&dep_a(), Uuid::new_v4(), &keys, "host-1-111-aaaa")
        .await
        .unwrap();
    store
        .sweep(&dep_a(), "elsewhere", "elsewhere-1", Duration::ZERO)
        .await
        .unwrap();
    assert_eq!(
        inbox.check(&dep_a(), "in", "evt-3").await.unwrap(),
        InboxSeenState::Absent,
        "the delivery that did nothing leaves nothing that swallows its retry"
    );
}
