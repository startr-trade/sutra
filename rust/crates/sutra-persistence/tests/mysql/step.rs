//! Mirrors `tests/pg/step.rs` — the strict transactional step,
//! commit-or-nothing proofs on the MySQL dialect (crash injection included).

use std::collections::BTreeMap;

use sutra_persistence::mysql::step::{
    commit_instance_cancel, commit_step, write_instance_cancel_in, write_step_in,
};
use sutra_persistence::mysql::stores::{
    MySqlAliasStore, MySqlChannelConcurrencyStore, MySqlInstanceStore, MySqlOutboxStore,
    MySqlWaitStateStore,
};
use sutra_persistence::snapshot::InstanceSnapshot;
use sutra_persistence::step::{
    InstanceCancelOutcome, StepAlias, StepInstanceRow, StepWait, StepWrite,
};
use sutra_persistence::stores::{
    AliasStore, ChannelConcurrencyStore, InstanceStore, OutboxEntry, OutboxStore, ReplyMode,
    WaitStateStore, WaitingFilter,
};
use sutra_persistence::PersistenceError;
use uuid::Uuid;

use crate::fixture::{dep_a, fresh_pool, now_micros};

fn snapshot_bytes(instance_suffix: &str) -> Vec<u8> {
    InstanceSnapshot::of_suspended(
        "loan",
        dep_a().as_str(),
        vec!["start".to_owned(), "score".to_owned()],
        BTreeMap::from([("applicant".to_owned(), instance_suffix.to_owned())]),
        vec!["waitApproval".to_owned()],
        "start",
        1,
    )
    .write()
}

fn outbox_entry(instance_id: Uuid, key: &str) -> OutboxEntry {
    let now = now_micros();
    OutboxEntry {
        deployment: dep_a(),
        entry_id: Uuid::new_v4(),
        instance_id,
        body: b"notify".to_vec().into(),
        content_type: Some("text/plain".to_owned()),
        destination: "https://sink.example/notify".to_owned(),
        headers: BTreeMap::new(),
        required: true,
        mode: ReplyMode::Native,
        outbox_key: key.to_owned(),
        cloud_event_json: None,
        auth_ref_json: None,
        labels: BTreeMap::new(),
        created_at: now,
        next_attempt_at: now,
        attempt_count: 0,
        last_diagnostic_json: None,
        traceparent: None,
        node_id: None,
    }
}

fn step(instance_id: Uuid) -> StepWrite {
    StepWrite {
        deployment: dep_a(),
        instance_id,
        snapshot: snapshot_bytes("alice"),
        waits: vec![StepWait {
            node_id: "waitApproval".to_owned(),
            process_id: "loan".to_owned(),
            correlation_key: None,
        }],
        resolved_waits: vec![],
        withdrawn_call_nodes: Vec::new(),
        inbox_seen: Vec::new(),
        instance_row: StepInstanceRow::New,
        aliases: vec![StepAlias {
            alias_name: "loanId".to_owned(),
            alias_value: "L-1".to_owned(),
            unique: true,
        }],
        subjects: vec![],
        outbox: vec![
            outbox_entry(instance_id, "k-1"),
            outbox_entry(instance_id, "k-2"),
        ],
    }
}

async fn table_counts(pool: &sqlx::MySqlPool) -> (i64, i64, i64, i64) {
    let instance: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM instance_state")
        .fetch_one(pool)
        .await
        .unwrap();
    let waits: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM waiting_event")
        .fetch_one(pool)
        .await
        .unwrap();
    let aliases: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM alias_index")
        .fetch_one(pool)
        .await
        .unwrap();
    let outbox: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM outbox_entry")
        .fetch_one(pool)
        .await
        .unwrap();
    (instance, waits, aliases, outbox)
}

#[ignore = "docker"]
#[tokio::test]
async fn step_commits_snapshot_waits_aliases_and_outbox_atomically() {
    let pool = fresh_pool().await;
    let instance_id = Uuid::new_v4();

    commit_step(&pool, &step(instance_id)).await.unwrap();

    let instance_store = MySqlInstanceStore::new(pool.clone());
    let loaded = instance_store
        .load(&dep_a(), instance_id)
        .await
        .unwrap()
        .unwrap();
    let snap = InstanceSnapshot::read(&loaded.serialised).unwrap();
    assert!(snap.is_suspended());
    assert_eq!(snap.waiting_nodes(), ["waitApproval".to_owned()]);

    let wait_store = MySqlWaitStateStore::new(pool.clone());
    let waiting = wait_store
        .list_waiting(&dep_a(), &WaitingFilter::default(), 10, 0)
        .await
        .unwrap();
    assert_eq!(waiting.len(), 1);
    assert_eq!(waiting[0].instance_id, instance_id);

    let alias_store = MySqlAliasStore::new(pool.clone());
    assert_eq!(
        alias_store
            .find_live(&dep_a(), "loanId", "L-1")
            .await
            .unwrap(),
        Some(instance_id)
    );

    let outbox_store = MySqlOutboxStore::new(pool.clone());
    let claimed = outbox_store
        .claim_due(&dep_a(), now_micros(), 10)
        .await
        .unwrap();
    assert_eq!(
        claimed.len(),
        2,
        "both enqueues committed with the snapshot"
    );
}

#[ignore = "docker"]
#[tokio::test]
async fn induced_failure_before_commit_leaves_zero_rows_in_all_tables() {
    let pool = fresh_pool().await;
    let instance_id = Uuid::new_v4();

    // Crash injection: perform every step write, then abandon the transaction (rollback
    // on drop) — the process dying between write and commit.
    {
        let mut tx = sutra_persistence::mysql::scope::begin_tx(&pool)
            .await
            .unwrap();
        write_step_in(&mut tx, &step(instance_id)).await.unwrap();
        // tx dropped here WITHOUT commit.
    }

    assert_eq!(
        table_counts(&pool).await,
        (0, 0, 0, 0),
        "commit-or-nothing: nothing"
    );
}

#[ignore = "docker"]
#[tokio::test]
async fn alias_collision_rolls_back_the_whole_step() {
    let pool = fresh_pool().await;

    // A different live instance already owns the unique alias.
    let owner = Uuid::new_v4();
    let alias_store = MySqlAliasStore::new(pool.clone());
    assert!(alias_store
        .record(&dep_a(), owner, "loanId", "L-1", true)
        .await
        .unwrap());

    let instance_id = Uuid::new_v4();
    let err = commit_step(&pool, &step(instance_id)).await.unwrap_err();
    assert!(
        matches!(err, PersistenceError::AliasCollision { .. }),
        "got: {err}"
    );

    // NOTHING from the failed step landed: no snapshot, no wait rows, no outbox rows, and
    // the alias table still holds only the original owner's row.
    let (instances, waits, aliases, outbox) = table_counts(&pool).await;
    assert_eq!((instances, waits, outbox), (0, 0, 0));
    assert_eq!(aliases, 1);
    assert_eq!(
        alias_store
            .find_live(&dep_a(), "loanId", "L-1")
            .await
            .unwrap(),
        Some(owner)
    );
}

#[ignore = "docker"]
#[tokio::test]
async fn wait_to_wait_step_resolves_prior_frontier_and_writes_next() {
    let pool = fresh_pool().await;
    let instance_id = Uuid::new_v4();

    // Quiescent point 1: parked at waitApproval.
    commit_step(&pool, &step(instance_id)).await.unwrap();

    // Quiescent point 2 (a relay satisfied waitApproval; execution ran to
    // waitDisbursement): one transaction resolves the old wait, rewrites the snapshot,
    // parks the new wait.
    let next = StepWrite {
        deployment: dep_a(),
        instance_id,
        snapshot: InstanceSnapshot::of_suspended(
            "loan",
            dep_a().as_str(),
            vec![
                "start".to_owned(),
                "score".to_owned(),
                "waitApproval".to_owned(),
            ],
            BTreeMap::from([("approved".to_owned(), "true".to_owned())]),
            vec!["waitDisbursement".to_owned()],
            "start",
            2,
        )
        .write(),
        waits: vec![StepWait {
            node_id: "waitDisbursement".to_owned(),
            process_id: "loan".to_owned(),
            correlation_key: None,
        }],
        resolved_waits: vec!["waitApproval".to_owned()],
        withdrawn_call_nodes: Vec::new(),
        inbox_seen: Vec::new(),
        aliases: vec![],
        subjects: vec![],
        outbox: vec![],
        instance_row: StepInstanceRow::New,
    };
    let next = claimed_step(&pool, next, "host-a").await;
    commit_step(&pool, &next).await.unwrap();

    let wait_store = MySqlWaitStateStore::new(pool.clone());
    let waiting = wait_store
        .list_waiting(&dep_a(), &WaitingFilter::default(), 10, 0)
        .await
        .unwrap();
    assert_eq!(waiting.len(), 1);
    assert_eq!(waiting[0].node_id, "waitDisbursement");

    let resolved_filter = WaitingFilter {
        status: Some(sutra_persistence::stores::STATUS_RESOLVED.to_owned()),
        ..Default::default()
    };
    let resolved = wait_store
        .list_waiting(&dep_a(), &resolved_filter, 10, 0)
        .await
        .unwrap();
    assert_eq!(resolved.len(), 1);
    assert_eq!(resolved[0].node_id, "waitApproval");

    let instance_store = MySqlInstanceStore::new(pool);
    let snap = InstanceSnapshot::read(
        &instance_store
            .load(&dep_a(), instance_id)
            .await
            .unwrap()
            .unwrap()
            .serialised,
    )
    .unwrap();
    assert_eq!(snap.waiting_nodes(), ["waitDisbursement".to_owned()]);
    assert_eq!(snap.audit_seq(), 2);
}

#[ignore = "docker"]
#[tokio::test]
async fn step_rejects_foreign_outbox_entries() {
    let pool = fresh_pool().await;
    let instance_id = Uuid::new_v4();
    let mut bad = step(instance_id);
    bad.outbox[0].instance_id = Uuid::new_v4(); // some other instance's emission

    let err = commit_step(&pool, &bad).await.unwrap_err();
    assert!(matches!(err, PersistenceError::InvalidArgument(_)));
    assert_eq!(table_counts(&pool).await, (0, 0, 0, 0));
}

/// An instance parked with a wait row, a live alias and a channel admission row.
async fn parked_and_admitted(pool: &sqlx::MySqlPool) -> Uuid {
    let instance_id = Uuid::new_v4();
    commit_step(pool, &step(instance_id)).await.unwrap();
    MySqlChannelConcurrencyStore::new(pool.clone())
        .record_started(&dep_a(), instance_id, "intake")
        .await
        .unwrap();
    instance_id
}

/// What a cancel touches: waiting rows, live aliases, admission rows and instance rows.
async fn cancel_footprint(pool: &sqlx::MySqlPool) -> (i64, i64, i64, i64) {
    let count = |sql: &'static str| sqlx::query_scalar::<_, i64>(sql).fetch_one(pool);
    (
        count("SELECT COUNT(*) FROM waiting_event WHERE status = 'WAITING'")
            .await
            .unwrap(),
        count("SELECT COUNT(*) FROM alias_index WHERE live = TRUE")
            .await
            .unwrap(),
        count("SELECT COUNT(*) FROM channel_instance")
            .await
            .unwrap(),
        count("SELECT COUNT(*) FROM instance_state").await.unwrap(),
    )
}

#[ignore = "docker"]
#[tokio::test]
async fn a_cancel_ends_waits_aliases_and_instance_together() {
    let pool = fresh_pool().await;
    let instance_id = parked_and_admitted(&pool).await;

    assert_eq!(
        commit_instance_cancel(&pool, &dep_a(), instance_id)
            .await
            .unwrap(),
        InstanceCancelOutcome::Cancelled { retained: false }
    );
    assert_eq!(cancel_footprint(&pool).await, (0, 0, 0, 0));

    // A second cancel finds no instance.
    assert_eq!(
        commit_instance_cancel(&pool, &dep_a(), instance_id)
            .await
            .unwrap(),
        InstanceCancelOutcome::NotFound
    );
}

#[ignore = "docker"]
#[tokio::test]
async fn a_dropped_cancel_leaves_every_row() {
    let pool = fresh_pool().await;
    let instance_id = parked_and_admitted(&pool).await;

    {
        let mut tx = sutra_persistence::mysql::scope::begin_tx(&pool)
            .await
            .unwrap();
        write_instance_cancel_in(&mut tx, &dep_a(), instance_id)
            .await
            .unwrap();
        // tx dropped here WITHOUT commit.
    }

    assert_eq!(cancel_footprint(&pool).await, (1, 1, 1, 1));
}

// ============================ when a step may commit =========================================

/// `step` advancing a stored instance: claimed here for `owner`, which the step then releases.
async fn claimed_step(pool: &sqlx::MySqlPool, step: StepWrite, owner: &str) -> StepWrite {
    assert!(MySqlInstanceStore::new(pool.clone())
        .claim(&step.deployment, step.instance_id, owner)
        .await
        .unwrap());
    StepWrite {
        instance_row: StepInstanceRow::Stored {
            claim_owner: owner.to_owned(),
            read_at: None,
        },
        ..step
    }
}

/// A step that would leave a new wait and a send behind.
fn later_step(instance_id: Uuid) -> StepWrite {
    StepWrite {
        snapshot: snapshot_bytes("bob"),
        waits: vec![StepWait {
            node_id: "waitDisbursement".to_owned(),
            process_id: "loan".to_owned(),
            correlation_key: None,
        }],
        resolved_waits: vec!["waitApproval".to_owned()],
        aliases: vec![],
        outbox: vec![outbox_entry(instance_id, "k-late")],
        ..step(instance_id)
    }
}

#[ignore = "docker"]
#[tokio::test]
async fn a_step_whose_claim_is_gone_writes_nothing() {
    for taken in [false, true] {
        let pool = fresh_pool().await;
        let instance_id = parked_and_admitted(&pool).await;
        let instances = MySqlInstanceStore::new(pool.clone());
        let next = claimed_step(&pool, later_step(instance_id), "host-a").await;
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        assert_eq!(
            instances
                .sweep_stuck(&dep_a(), std::time::Duration::ZERO)
                .await
                .unwrap(),
            1
        );
        if taken {
            assert!(instances
                .claim(&dep_a(), instance_id, "host-b")
                .await
                .unwrap());
        }
        let counts = table_counts(&pool).await;

        let err = commit_step(&pool, &next).await.unwrap_err();
        let PersistenceError::ClaimLost { holder, .. } = &err else {
            panic!("taken={taken}: got {err}");
        };
        assert_eq!(holder.as_deref(), taken.then_some("host-b"));
        assert_eq!(table_counts(&pool).await, counts);
    }
}

#[ignore = "docker"]
#[tokio::test]
async fn a_step_after_a_cancel_writes_nothing() {
    let pool = fresh_pool().await;
    let instance_id = parked_and_admitted(&pool).await;
    let next = claimed_step(&pool, later_step(instance_id), "host-a").await;
    commit_instance_cancel(&pool, &dep_a(), instance_id)
        .await
        .unwrap();
    let counts = table_counts(&pool).await;

    let err = commit_step(&pool, &next).await.unwrap_err();
    assert!(
        matches!(err, PersistenceError::InstanceEnded { status: None, .. }),
        "got: {err}"
    );
    assert_eq!(table_counts(&pool).await, counts);
}

#[ignore = "docker"]
#[tokio::test]
async fn a_stored_step_with_equal_bytes_commits() {
    let pool = fresh_pool().await;
    let instance_id = parked_and_admitted(&pool).await;
    let same = StepWrite {
        waits: vec![],
        aliases: vec![],
        outbox: vec![],
        ..step(instance_id)
    };
    for _ in 0..2 {
        let next = claimed_step(&pool, same.clone(), "host-a").await;
        commit_step(&pool, &next).await.unwrap();
    }
}

#[ignore = "docker"]
#[tokio::test]
async fn a_stored_step_releases_its_claim() {
    let pool = fresh_pool().await;
    let instance_id = parked_and_admitted(&pool).await;
    let instances = MySqlInstanceStore::new(pool.clone());
    let next = claimed_step(&pool, later_step(instance_id), "host-a").await;

    {
        let mut tx = sutra_persistence::mysql::scope::begin_tx(&pool)
            .await
            .unwrap();
        write_step_in(&mut tx, &next).await.unwrap();
        tx.rollback().await.unwrap();
    }
    assert!(
        !instances
            .claim(&dep_a(), instance_id, "host-b")
            .await
            .unwrap(),
        "a rolled back step leaves its claim standing"
    );

    commit_step(&pool, &next).await.unwrap();
    assert!(instances
        .claim(&dep_a(), instance_id, "host-b")
        .await
        .unwrap());
}
