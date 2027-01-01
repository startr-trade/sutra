//! The strict transactional step — commit-or-nothing proofs. The reference baseline is NOT
//! atomic here (an accepted divergence), so these tests are this engine's own conformance
//! rather than a comparison against it.

use std::collections::BTreeMap;

use sutra_persistence::placement::cancel_instance_gated_in;
use sutra_persistence::scope::begin_deployment_tx;
use sutra_persistence::snapshot::{InstanceSnapshot, STATUS_COMPLETED, STATUS_TERMINATED};
use sutra_persistence::step::{
    commit_instance_cancel, commit_step, commit_step_with_timers,
    commit_step_with_timers_retiring_gated, write_instance_cancel_in, write_step_in, CancelGate,
    CancelledInstance, CommitGate, InstanceCancelOutcome, NoGate, StepAlias, StepInstanceRow,
    StepSubject, StepWait, StepWrite,
};
use sutra_persistence::stores::{
    AliasStore, ChannelConcurrencyStore, InboxSeenState, InstanceState, InstanceStore, OutboxEntry,
    OutboxStore, PgAliasStore, PgChannelConcurrencyStore, PgInboxStore, PgInstanceStore,
    PgOutboxStore, PgSubjectIndexStore, PgWaitStateStore, ReplyMode, SubjectIndexStore,
    WaitStateStore, WaitingFilter,
};
use sutra_persistence::PersistenceError;
use uuid::Uuid;

use crate::fixture::{dep_a, dep_b, fresh_pool, now_micros};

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

/// `step` advancing a stored instance: claimed here for `owner`, which the step then releases.
async fn claimed_step(pool: &sqlx::PgPool, step: StepWrite, owner: &str) -> StepWrite {
    assert!(PgInstanceStore::new(pool.clone())
        .claim(&step.deployment, step.instance_id, owner)
        .await
        .unwrap());
    StepWrite {
        instance_row: stored_row(owner, None),
        ..step
    }
}

fn stored_row(owner: &str, read_at: Option<time::OffsetDateTime>) -> StepInstanceRow {
    StepInstanceRow::Stored {
        claim_owner: owner.to_owned(),
        read_at,
    }
}

async fn claim_owner_of(pool: &sqlx::PgPool, instance_id: Uuid) -> Option<String> {
    sqlx::query_scalar("SELECT claim_owner FROM instance_state WHERE instance_id = $1")
        .bind(instance_id)
        .fetch_one(pool)
        .await
        .unwrap()
}

async fn table_counts(pool: &sqlx::PgPool) -> (i64, i64, i64, i64) {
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

    let instance_store = PgInstanceStore::new(pool.clone());
    let loaded = instance_store
        .load(&dep_a(), instance_id)
        .await
        .unwrap()
        .unwrap();
    let snap = InstanceSnapshot::read(&loaded.serialised).unwrap();
    assert!(snap.is_suspended());
    assert_eq!(snap.waiting_nodes(), ["waitApproval".to_owned()]);

    let wait_store = PgWaitStateStore::new(pool.clone());
    let waiting = wait_store
        .list_waiting(&dep_a(), &WaitingFilter::default(), 10, 0)
        .await
        .unwrap();
    assert_eq!(waiting.len(), 1);
    assert_eq!(waiting[0].instance_id, instance_id);

    let alias_store = PgAliasStore::new(pool.clone());
    assert_eq!(
        alias_store
            .find_live(&dep_a(), "loanId", "L-1")
            .await
            .unwrap(),
        Some(instance_id)
    );

    let outbox_store = PgOutboxStore::new(pool.clone());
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

/// A RESUMED step hands the instance's ownership claim back inside its own transaction: the
/// new frontier and the released claim become visible together, so the next replica can pick
/// the instance up the instant the step is durable — no sweep wait, no window where the
/// frontier has moved while the claim still stands.
#[ignore = "docker"]
#[tokio::test]
async fn a_committed_step_releases_the_instance_claim_atomically() {
    let pool = fresh_pool().await;
    let instance_id = Uuid::new_v4();
    let instances = PgInstanceStore::new(pool.clone());

    // Park, then claim as the resuming replica would.
    commit_step(&pool, &step(instance_id)).await.unwrap();
    let next = claimed_step(&pool, step(instance_id), "host-a-101-deadbeef").await;

    // The re-park step carries its owner.
    commit_step_with_timers(&pool, &next, &[]).await.unwrap();

    let owner: Option<String> = sqlx::query_scalar(
        "SELECT claim_owner FROM instance_state WHERE deployment_id=$1 AND instance_id=$2",
    )
    .bind(dep_a().as_str())
    .bind(instance_id)
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(owner, None, "the claim was released with the step");
    assert!(
        instances
            .claim(&dep_a(), instance_id, "host-b-202-cafebabe")
            .await
            .unwrap(),
        "another replica can resume it immediately"
    );
}

/// A step of an owner that does not hold the claim is refused, and the standing claim stays.
#[ignore = "docker"]
#[tokio::test]
async fn a_step_release_never_clears_another_replicas_claim() {
    let pool = fresh_pool().await;
    let instance_id = Uuid::new_v4();
    let instances = PgInstanceStore::new(pool.clone());

    commit_step(&pool, &step(instance_id)).await.unwrap();
    assert!(instances
        .claim(&dep_a(), instance_id, "host-b-202-cafebabe")
        .await
        .unwrap());

    let stale = StepWrite {
        instance_row: stored_row("host-a-101-deadbeef", None),
        ..step(instance_id)
    };
    let err = commit_step_with_timers(&pool, &stale, &[])
        .await
        .unwrap_err();
    assert!(
        matches!(err, PersistenceError::ClaimLost { .. }),
        "got: {err}"
    );

    let owner: Option<String> = sqlx::query_scalar(
        "SELECT claim_owner FROM instance_state WHERE deployment_id=$1 AND instance_id=$2",
    )
    .bind(dep_a().as_str())
    .bind(instance_id)
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(
        owner.as_deref(),
        Some("host-b-202-cafebabe"),
        "only the holder's own release clears a claim"
    );
}

/// A step's `@subjectKey` blind-index rows are written in the SAME transaction as the snapshot,
/// so a subject is discoverable via `subject_index` iff its instance actually persisted.
#[ignore = "docker"]
#[tokio::test]
async fn step_writes_subject_index_rows_atomically_with_the_snapshot() {
    let pool = fresh_pool().await;
    let instance_id = Uuid::new_v4();

    let mut s = step(instance_id);
    s.subjects = vec![StepSubject {
        subject_name: "customerId".to_owned(),
        blind_value: "deadbeefcafe".to_owned(),
    }];
    commit_step(&pool, &s).await.unwrap();

    // The disclosure query finds the instance by its subject blind — committed atomically.
    let subjects = PgSubjectIndexStore::new(pool);
    let found = subjects
        .find_instances(&dep_a(), "customerId", "deadbeefcafe")
        .await
        .unwrap();
    assert_eq!(found, vec![instance_id]);
}

#[ignore = "docker"]
#[tokio::test]
async fn induced_failure_before_commit_leaves_zero_rows_in_all_tables() {
    let pool = fresh_pool().await;
    let instance_id = Uuid::new_v4();

    // Crash injection: perform every step write, then abandon the transaction (rollback on
    // drop) — the process dying between write and commit.
    {
        let mut tx = sutra_persistence::scope::begin_deployment_tx(&pool, &dep_a())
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
    let alias_store = PgAliasStore::new(pool.clone());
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

    // Quiescent point 2 (a relay satisfied waitApproval; execution ran to waitDisbursement):
    // one transaction resolves the old wait, rewrites the snapshot, parks the new wait.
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

    let wait_store = PgWaitStateStore::new(pool.clone());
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

    let instance_store = PgInstanceStore::new(pool);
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

// ============================ channel-call retry: withdrawal + fresh wait (F1) ============

/// The backoff-park step's two F1-specific writes, proven against the real schema:
///
/// 1. `withdrawn_call_nodes` DELETES the dead attempt's outbox rows — pending and poisoned
///    alike — by `(instance, node)`, in the same transaction, leaving other nodes' rows
///    untouched. A superseded request delivered late would double-submit against the
///    re-drive's fresh emission; poisoned later it would mis-fire a failure at the live
///    attempt.
/// 2. A node the SAME step resolved and re-parks gets the FRESH wait upsert: the dead
///    incarnation's TIMER kind / already-elapsed due-at must not ride the new MESSAGE wait
///    (the poller would claim it forever as a phantom fire), while a node the step did NOT
///    resolve keeps the plain upsert that preserves a pending timer's due-at.
#[ignore = "docker"]
#[tokio::test]
async fn a_backoff_park_withdraws_the_dead_attempts_rows_and_the_redrive_resets_the_wait() {
    use sutra_persistence::step::StepTimerWait;

    let pool = fresh_pool().await;
    let instance_id = Uuid::new_v4();
    let now = now_micros();

    // ---- the original park: Call waits (MESSAGE), its request emission enqueued ----------
    let mut call_request = outbox_entry(instance_id, "attempt-1");
    call_request.node_id = Some("Call".to_owned());
    let mut other_send = outbox_entry(instance_id, "unrelated-send");
    other_send.node_id = Some("Notify".to_owned());
    let park = StepWrite {
        deployment: dep_a(),
        instance_id,
        snapshot: snapshot_bytes("alice"),
        waits: vec![StepWait {
            node_id: "Call".to_owned(),
            process_id: "loan".to_owned(),
            correlation_key: None,
        }],
        resolved_waits: vec![],
        withdrawn_call_nodes: Vec::new(),
        inbox_seen: Vec::new(),
        aliases: vec![],
        subjects: vec![],
        outbox: vec![call_request.clone(), other_send],
        instance_row: StepInstanceRow::New,
    };
    commit_step_with_timers(
        &pool,
        &park,
        &[StepTimerWait {
            node_id: "Call#timeout".to_owned(),
            process_id: "loan".to_owned(),
            due_at: now,
        }],
    )
    .await
    .unwrap();
    // Poison the attempt's request row (the operator-configured ceiling exhausted).
    let outbox_store = PgOutboxStore::new(pool.clone());
    outbox_store
        .mark_poisoned(&dep_a(), call_request.entry_id, Some("{}"))
        .await
        .unwrap();
    assert!(outbox_store
        .poisoned_exists_for_node(&dep_a(), instance_id, "Call")
        .await
        .unwrap());
    assert!(!outbox_store
        .poisoned_exists_for_node(&dep_a(), instance_id, "Notify")
        .await
        .unwrap());

    // ---- the BACKOFF PARK: resolve the attempt's rows, withdraw its outbox rows ----------
    let backoff = StepWrite {
        resolved_waits: vec!["Call".to_owned(), "Call#timeout".to_owned()],
        withdrawn_call_nodes: vec!["Call".to_owned()],
        inbox_seen: Vec::new(),
        aliases: vec![],
        outbox: vec![],
        ..park.clone()
    };
    let backoff = claimed_step(&pool, backoff, "host-a").await;
    commit_step_with_timers(
        &pool,
        &backoff,
        &[StepTimerWait {
            node_id: "Call".to_owned(),
            process_id: "loan".to_owned(),
            due_at: now,
        }],
    )
    .await
    .unwrap();
    // The dead attempt's rows (the POISONED one included) are gone; the unrelated node's row
    // survives untouched.
    let by_node: Vec<(Option<String>,)> =
        sqlx::query_as("SELECT node_id FROM outbox_entry WHERE instance_id = $1")
            .bind(instance_id)
            .fetch_all(&pool)
            .await
            .unwrap();
    assert_eq!(by_node.len(), 1, "{by_node:?}");
    assert_eq!(by_node[0].0.as_deref(), Some("Notify"));
    assert!(!outbox_store
        .poisoned_exists_for_node(&dep_a(), instance_id, "Call")
        .await
        .unwrap());
    // The node's single row is now the backoff TIMER (same PK, new incarnation).
    let (kind, status): (String, String) = sqlx::query_as(
        "SELECT kind, status FROM waiting_event WHERE instance_id = $1 AND node_id = 'Call'",
    )
    .bind(instance_id)
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!((kind.as_str(), status.as_str()), ("TIMER", "WAITING"));

    // ---- the RE-DRIVE: the backoff row resolves into a FRESH MESSAGE wait ----------------
    let mut fresh_request = outbox_entry(instance_id, "attempt-2");
    fresh_request.node_id = Some("Call".to_owned());
    let redrive = StepWrite {
        resolved_waits: vec!["Call".to_owned()],
        withdrawn_call_nodes: Vec::new(),
        inbox_seen: Vec::new(),
        aliases: vec![],
        outbox: vec![fresh_request],
        ..park.clone()
    };
    let redrive = claimed_step(&pool, redrive, "host-a").await;
    commit_step_with_timers(
        &pool,
        &redrive,
        &[StepTimerWait {
            node_id: "Call#timeout".to_owned(),
            process_id: "loan".to_owned(),
            due_at: now,
        }],
    )
    .await
    .unwrap();
    // FRESH incarnation: kind reset to MESSAGE, no leftover due-at — the dead backoff's
    // elapsed timer must not ride the response wait as a phantom fire.
    let (kind, status, due): (String, String, Option<time::OffsetDateTime>) = sqlx::query_as(
        "SELECT kind, status, timer_due_at FROM waiting_event \
         WHERE instance_id = $1 AND node_id = 'Call'",
    )
    .bind(instance_id)
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!((kind.as_str(), status.as_str()), ("MESSAGE", "WAITING"));
    assert!(due.is_none(), "the dead backoff's due-at must not survive");
    // The fresh attempt's request rode the same commit.
    let fresh: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM outbox_entry WHERE instance_id = $1 AND node_id = 'Call'",
    )
    .bind(instance_id)
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(fresh, 1);
}

/// A wait inside a loop: each iteration's resume step RETIRES the key of the wait it left and
/// records the key the next iteration parks on — one transaction. A later iteration that parks
/// on an earlier, retired key REVIVES the instance's own row (unique or not), so the key
/// correlates again; a retired key never correlates in between.
#[ignore = "docker"]
#[tokio::test]
async fn a_resume_step_retires_the_left_waits_key_and_a_later_iteration_revives_it() {
    let pool = fresh_pool().await;
    let instance_id = Uuid::new_v4();
    let aliases = PgAliasStore::new(pool.clone());
    let iteration = |key: &str, unique: bool| StepWrite {
        resolved_waits: vec!["waitApproval".to_owned()],
        aliases: vec![StepAlias {
            alias_name: "turn".to_owned(),
            alias_value: key.to_owned(),
            unique,
        }],
        outbox: Vec::new(),
        ..step(instance_id)
    };
    let retire = |key: &str| vec![("turn".to_owned(), key.to_owned())];

    commit_step(&pool, &iteration("T-1", true)).await.unwrap();
    assert_eq!(
        aliases.find_live(&dep_a(), "turn", "T-1").await.unwrap(),
        Some(instance_id)
    );

    // Iteration 2: T-1 retires, T-2 is the live key.
    let next = claimed_step(&pool, iteration("T-2", true), "host-a").await;
    commit_step_with_timers_retiring_gated(&pool, &next, &[], &retire("T-1"), &NoGate)
        .await
        .unwrap();
    assert_eq!(
        aliases.find_live(&dep_a(), "turn", "T-1").await.unwrap(),
        None,
        "the left wait's key no longer correlates"
    );
    assert_eq!(
        aliases.find_live(&dep_a(), "turn", "T-2").await.unwrap(),
        Some(instance_id)
    );

    // Iteration 3 parks on T-1 again: the retired row comes back to life.
    let next = claimed_step(&pool, iteration("T-1", true), "host-a").await;
    commit_step_with_timers_retiring_gated(&pool, &next, &[], &retire("T-2"), &NoGate)
        .await
        .unwrap();
    assert_eq!(
        aliases.find_live(&dep_a(), "turn", "T-1").await.unwrap(),
        Some(instance_id),
        "a unique key retired by an earlier iteration is revived"
    );
    assert_eq!(
        aliases.find_live(&dep_a(), "turn", "T-2").await.unwrap(),
        None
    );

    // Same for a non-unique key.
    let next = claimed_step(&pool, iteration("T-2", false), "host-a").await;
    commit_step_with_timers_retiring_gated(&pool, &next, &[], &retire("T-1"), &NoGate)
        .await
        .unwrap();
    assert_eq!(
        aliases.find_live(&dep_a(), "turn", "T-2").await.unwrap(),
        Some(instance_id),
        "a non-unique key retired by an earlier iteration is revived"
    );

    // One row per key, ever: retire/revive flips `live`, it never duplicates.
    let rows: i64 =
        sqlx::query_scalar("SELECT COUNT(*) FROM alias_index WHERE alias_name = 'turn'")
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(rows, 2);
}

/// Reviving a unique key never steals it: while ANOTHER live instance owns the value, this
/// instance's retired row stays retired and the step reports the collision.
#[ignore = "docker"]
#[tokio::test]
async fn reviving_a_unique_key_another_instance_owns_is_a_collision() {
    let pool = fresh_pool().await;
    let first = Uuid::new_v4();
    let second = Uuid::new_v4();
    let keyed = |instance_id: Uuid, key: &str| StepWrite {
        aliases: vec![StepAlias {
            alias_name: "turn".to_owned(),
            alias_value: key.to_owned(),
            unique: true,
        }],
        outbox: Vec::new(),
        ..step(instance_id)
    };
    commit_step(&pool, &keyed(first, "T-1")).await.unwrap();
    let next = claimed_step(&pool, keyed(first, "T-2"), "host-a").await;
    commit_step_with_timers_retiring_gated(
        &pool,
        &next,
        &[],
        &[("turn".to_owned(), "T-1".to_owned())],
        &NoGate,
    )
    .await
    .unwrap();
    // A different instance takes the freed key.
    commit_step(&pool, &keyed(second, "T-1")).await.unwrap();

    let next = claimed_step(&pool, keyed(first, "T-1"), "host-a").await;
    let err = commit_step(&pool, &next)
        .await
        .expect_err("the key is owned elsewhere");
    assert!(
        matches!(err, PersistenceError::AliasCollision { .. }),
        "{err:?}"
    );
    let aliases = PgAliasStore::new(pool.clone());
    assert_eq!(
        aliases.find_live(&dep_a(), "turn", "T-1").await.unwrap(),
        Some(second)
    );
}

/// An instance parked with a wait row, a live alias and a channel admission row.
async fn parked_and_admitted(pool: &sqlx::PgPool) -> Uuid {
    let instance_id = Uuid::new_v4();
    commit_step(pool, &step(instance_id)).await.unwrap();
    PgChannelConcurrencyStore::new(pool.clone())
        .record_started(&dep_a(), instance_id, "intake")
        .await
        .unwrap();
    instance_id
}

/// What a cancel touches: waiting rows, live aliases, admission rows and the instance row's bytes.
async fn cancel_footprint(
    pool: &sqlx::PgPool,
    instance_id: Uuid,
) -> (i64, i64, i64, Option<Vec<u8>>) {
    let count = |sql: &'static str| {
        sqlx::query_scalar::<_, i64>(sql)
            .bind(instance_id)
            .fetch_one(pool)
    };
    let waits =
        count("SELECT COUNT(*) FROM waiting_event WHERE instance_id = $1 AND status = 'WAITING'")
            .await
            .unwrap();
    let aliases = count("SELECT COUNT(*) FROM alias_index WHERE instance_id = $1 AND live = TRUE")
        .await
        .unwrap();
    let admitted = count("SELECT COUNT(*) FROM channel_instance WHERE instance_id = $1")
        .await
        .unwrap();
    let row = sqlx::query_scalar("SELECT serialised FROM instance_state WHERE instance_id = $1")
        .bind(instance_id)
        .fetch_optional(pool)
        .await
        .unwrap();
    (waits, aliases, admitted, row)
}

fn status_of(serialised: &[u8]) -> String {
    InstanceSnapshot::peek(serialised).unwrap().status
}

#[ignore = "docker"]
#[tokio::test]
async fn a_cancel_ends_waits_aliases_admission_and_instance_together() {
    for retain in [true, false] {
        let pool = fresh_pool().await;
        let instance_id = parked_and_admitted(&pool).await;

        let outcome = commit_instance_cancel(&pool, &dep_a(), instance_id, retain)
            .await
            .unwrap();
        assert_eq!(
            outcome,
            InstanceCancelOutcome::Cancelled { retained: retain }
        );

        let (waits, aliases, admitted, row) = cancel_footprint(&pool, instance_id).await;
        assert_eq!((waits, aliases, admitted), (0, 0, 0), "retain={retain}");
        assert_eq!(
            row.as_deref().map(status_of),
            retain.then(|| STATUS_TERMINATED.to_owned())
        );
    }
}

#[ignore = "docker"]
#[tokio::test]
async fn a_dropped_cancel_leaves_every_row() {
    let pool = fresh_pool().await;
    let instance_id = parked_and_admitted(&pool).await;
    let before = cancel_footprint(&pool, instance_id).await;

    for retain in [true, false] {
        let mut tx = begin_deployment_tx(&pool, &dep_a()).await.unwrap();
        write_instance_cancel_in(&mut tx, &dep_a(), instance_id, retain)
            .await
            .unwrap();
        drop(tx);
        assert_eq!(cancel_footprint(&pool, instance_id).await, before);
    }
}

#[ignore = "docker"]
#[tokio::test]
async fn a_second_cancel_reports_the_first() {
    let pool = fresh_pool().await;
    let retained = parked_and_admitted(&pool).await;
    commit_instance_cancel(&pool, &dep_a(), retained, true)
        .await
        .unwrap();
    let after_first = cancel_footprint(&pool, retained).await;
    assert_eq!(
        commit_instance_cancel(&pool, &dep_a(), retained, true)
            .await
            .unwrap(),
        InstanceCancelOutcome::AlreadyFinished {
            status: STATUS_TERMINATED.to_owned()
        }
    );
    assert_eq!(cancel_footprint(&pool, retained).await, after_first);

    let pool = fresh_pool().await;
    let deleted = parked_and_admitted(&pool).await;
    commit_instance_cancel(&pool, &dep_a(), deleted, false)
        .await
        .unwrap();
    assert_eq!(
        commit_instance_cancel(&pool, &dep_a(), deleted, false)
            .await
            .unwrap(),
        InstanceCancelOutcome::NotFound
    );
}

#[ignore = "docker"]
#[tokio::test]
async fn a_cancel_waits_for_a_finishing_step_and_reports_it() {
    let pool = fresh_pool().await;
    let instance_id = parked_and_admitted(&pool).await;
    let completed =
        InstanceSnapshot::mark_terminal(&snapshot_bytes("alice"), STATUS_COMPLETED).unwrap();

    // A step that finishes the instance holds the row, and commits shortly after the cancel
    // has started waiting for it.
    let mut finishing = begin_deployment_tx(&pool, &dep_a()).await.unwrap();
    PgInstanceStore::mark_terminal_in(&mut finishing, &dep_a(), instance_id, &completed)
        .await
        .unwrap();
    let commit = tokio::spawn(async move {
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        finishing.commit().await.unwrap();
    });

    let outcome = commit_instance_cancel(&pool, &dep_a(), instance_id, true)
        .await
        .unwrap();
    commit.await.unwrap();
    assert_eq!(
        outcome,
        InstanceCancelOutcome::AlreadyFinished {
            status: STATUS_COMPLETED.to_owned()
        }
    );
    let row = cancel_footprint(&pool, instance_id).await.3.unwrap();
    assert_eq!(row, completed, "the finishing step is not overwritten");
}

#[ignore = "docker"]
#[tokio::test]
async fn a_cancel_that_cannot_lock_the_row_changes_nothing() {
    let pool = fresh_pool().await;
    let instance_id = parked_and_admitted(&pool).await;
    let before = cancel_footprint(&pool, instance_id).await;

    let mut holder = begin_deployment_tx(&pool, &dep_a()).await.unwrap();
    PgInstanceStore::load_for_update(&mut holder, &dep_a(), instance_id)
        .await
        .unwrap()
        .unwrap();

    let err = commit_instance_cancel(&pool, &dep_a(), instance_id, true)
        .await
        .unwrap_err();
    assert!(
        matches!(err, PersistenceError::Database { .. }),
        "got: {err}"
    );
    assert_eq!(cancel_footprint(&pool, instance_id).await, before);
    drop(holder);
}

#[ignore = "docker"]
#[tokio::test]
async fn a_failed_instance_can_be_cancelled() {
    let pool = fresh_pool().await;
    let instance_id = parked_and_admitted(&pool).await;
    let failed =
        InstanceSnapshot::mark_failed(&snapshot_bytes("alice"), "ACME.STEP", "boom").unwrap();
    PgInstanceStore::new(pool.clone())
        .persist(
            &dep_a(),
            &InstanceState {
                instance_id,
                serialised: failed,
            },
        )
        .await
        .unwrap();

    assert_eq!(
        commit_instance_cancel(&pool, &dep_a(), instance_id, true)
            .await
            .unwrap(),
        InstanceCancelOutcome::Cancelled { retained: true }
    );
    let row = cancel_footprint(&pool, instance_id).await.3.unwrap();
    assert_eq!(status_of(&row), STATUS_TERMINATED);
}

#[ignore = "docker"]
#[tokio::test]
async fn a_cancel_is_scoped_to_its_deployment() {
    let pool = fresh_pool().await;
    let instance_id = parked_and_admitted(&pool).await;
    let before = cancel_footprint(&pool, instance_id).await;

    assert_eq!(
        commit_instance_cancel(&pool, &dep_b(), instance_id, true)
            .await
            .unwrap(),
        InstanceCancelOutcome::NotFound
    );
    assert_eq!(cancel_footprint(&pool, instance_id).await, before);
}

// ============================ when a step may commit =========================================

/// A step that would leave a trace in every table: a new wait, a send and an inbox record.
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
        inbox_seen: vec![("relay".to_owned(), "evt-late".to_owned())],
        ..step(instance_id)
    }
}

async fn late_record(pool: &sqlx::PgPool) -> InboxSeenState {
    PgInboxStore::new(pool.clone())
        .check(&dep_a(), "relay", "evt-late")
        .await
        .unwrap()
}

#[ignore = "docker"]
#[tokio::test]
async fn a_step_after_a_cancel_writes_nothing() {
    for retain in [true, false] {
        let pool = fresh_pool().await;
        let instance_id = parked_and_admitted(&pool).await;
        let next = claimed_step(&pool, later_step(instance_id), "host-a").await;
        commit_instance_cancel(&pool, &dep_a(), instance_id, retain)
            .await
            .unwrap();
        let footprint = cancel_footprint(&pool, instance_id).await;
        let counts = table_counts(&pool).await;

        let err = commit_step(&pool, &next).await.unwrap_err();
        let PersistenceError::InstanceEnded { status, .. } = &err else {
            panic!("retain={retain}: got {err}");
        };
        assert_eq!(
            status.as_deref(),
            retain.then_some(STATUS_TERMINATED),
            "retain={retain}"
        );
        assert_eq!(cancel_footprint(&pool, instance_id).await, footprint);
        assert_eq!(table_counts(&pool).await, counts);
        assert!(matches!(late_record(&pool).await, InboxSeenState::Absent));
    }
}

/// Hold a cancel's transaction open, and end it after 100 ms: commit it, or drop it.
async fn cancel_in_flight(
    pool: &sqlx::PgPool,
    instance_id: Uuid,
    commit: bool,
) -> tokio::task::JoinHandle<()> {
    let mut tx = begin_deployment_tx(pool, &dep_a()).await.unwrap();
    write_instance_cancel_in(&mut tx, &dep_a(), instance_id, true)
        .await
        .unwrap();
    tokio::spawn(async move {
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        if commit {
            tx.commit().await.unwrap();
        } else {
            tx.rollback().await.unwrap();
        }
    })
}

#[ignore = "docker"]
#[tokio::test]
async fn a_step_that_waits_for_a_cancel_writes_nothing() {
    let pool = fresh_pool().await;
    let instance_id = parked_and_admitted(&pool).await;
    let next = claimed_step(&pool, later_step(instance_id), "host-a").await;
    let cancel = cancel_in_flight(&pool, instance_id, true).await;

    let err = commit_step(&pool, &next).await.unwrap_err();
    cancel.await.unwrap();
    assert!(
        matches!(err, PersistenceError::InstanceEnded { .. }),
        "got: {err}"
    );
    let (waits, _, _, row) = cancel_footprint(&pool, instance_id).await;
    assert_eq!(waits, 0);
    assert_eq!(status_of(&row.unwrap()), STATUS_TERMINATED);
    assert!(matches!(late_record(&pool).await, InboxSeenState::Absent));
}

#[ignore = "docker"]
#[tokio::test]
async fn a_step_that_waits_for_a_cancel_that_rolls_back_commits() {
    let pool = fresh_pool().await;
    let instance_id = parked_and_admitted(&pool).await;
    let next = claimed_step(&pool, later_step(instance_id), "host-a").await;
    let cancel = cancel_in_flight(&pool, instance_id, false).await;

    commit_step(&pool, &next).await.unwrap();
    cancel.await.unwrap();
    let (waits, _, _, row) = cancel_footprint(&pool, instance_id).await;
    assert_eq!(waits, 1, "the new wait");
    assert_eq!(row.unwrap(), next.snapshot);
    assert_eq!(table_counts(&pool).await.3, 3, "the step's send");
}

#[ignore = "docker"]
#[tokio::test]
async fn a_cancel_that_waits_for_a_step_ends_its_new_frontier() {
    let pool = fresh_pool().await;
    let instance_id = parked_and_admitted(&pool).await;
    let next = claimed_step(&pool, later_step(instance_id), "host-a").await;
    let mut tx = begin_deployment_tx(&pool, &dep_a()).await.unwrap();
    write_step_in(&mut tx, &next).await.unwrap();
    let commit = tokio::spawn(async move {
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        tx.commit().await.unwrap();
    });

    let outcome = commit_instance_cancel(&pool, &dep_a(), instance_id, true)
        .await
        .unwrap();
    commit.await.unwrap();
    assert_eq!(outcome, InstanceCancelOutcome::Cancelled { retained: true });
    let (waits, _, _, row) = cancel_footprint(&pool, instance_id).await;
    assert_eq!(waits, 0, "no waiting row at the step's new node");
    let kept = InstanceSnapshot::read(&row.unwrap()).unwrap();
    assert_eq!(
        kept.variables(),
        InstanceSnapshot::read(&next.snapshot).unwrap().variables()
    );
}

#[ignore = "docker"]
#[tokio::test]
async fn a_step_whose_claim_was_taken_writes_nothing() {
    for advanced in [false, true] {
        let pool = fresh_pool().await;
        let instance_id = parked_and_admitted(&pool).await;
        let instances = PgInstanceStore::new(pool.clone());
        let (_, read_at) = instances
            .load_read_at(&dep_a(), instance_id)
            .await
            .unwrap()
            .unwrap();
        let other = claimed_step(&pool, step(instance_id), "host-b").await;
        if advanced {
            let other = StepWrite {
                aliases: vec![],
                outbox: vec![],
                ..other
            };
            commit_step(&pool, &other).await.unwrap();
        }
        let footprint = cancel_footprint(&pool, instance_id).await;
        let counts = table_counts(&pool).await;

        let late = StepWrite {
            instance_row: stored_row("host-a", Some(read_at)),
            ..later_step(instance_id)
        };
        let err = commit_step(&pool, &late).await.unwrap_err();
        let PersistenceError::ClaimLost { holder, .. } = &err else {
            panic!("advanced={advanced}: got {err}");
        };
        assert_eq!(holder.as_deref(), (!advanced).then_some("host-b"));
        assert_eq!(cancel_footprint(&pool, instance_id).await, footprint);
        assert_eq!(table_counts(&pool).await, counts);
        assert!(matches!(late_record(&pool).await, InboxSeenState::Absent));
    }
}

#[ignore = "docker"]
#[tokio::test]
async fn a_step_whose_claim_nobody_took_commits() {
    let pool = fresh_pool().await;
    let instance_id = parked_and_admitted(&pool).await;
    let instances = PgInstanceStore::new(pool.clone());
    let (_, read_at) = instances
        .load_read_at(&dep_a(), instance_id)
        .await
        .unwrap()
        .unwrap();
    let next = claimed_step(&pool, later_step(instance_id), "host-a").await;
    assert_eq!(
        instances
            .sweep_stuck(&dep_a(), std::time::Duration::ZERO)
            .await
            .unwrap(),
        1
    );

    let err = commit_step(&pool, &next).await.unwrap_err();
    assert!(
        matches!(err, PersistenceError::ClaimLost { .. }),
        "with no read_at only the claim counts: {err}"
    );
    let next = StepWrite {
        instance_row: stored_row("host-a", Some(read_at)),
        ..next
    };
    commit_step(&pool, &next).await.unwrap();
}

#[ignore = "docker"]
#[tokio::test]
async fn a_stored_step_releases_its_claim() {
    let pool = fresh_pool().await;
    let instance_id = parked_and_admitted(&pool).await;
    let next = claimed_step(&pool, later_step(instance_id), "host-a").await;

    let mut tx = begin_deployment_tx(&pool, &dep_a()).await.unwrap();
    write_step_in(&mut tx, &next).await.unwrap();
    tx.rollback().await.unwrap();
    assert_eq!(
        claim_owner_of(&pool, instance_id).await.as_deref(),
        Some("host-a")
    );

    commit_step(&pool, &next).await.unwrap();
    assert_eq!(claim_owner_of(&pool, instance_id).await, None);
}

#[ignore = "docker"]
#[tokio::test]
async fn a_first_park_never_overwrites_a_row() {
    let pool = fresh_pool().await;
    let instance_id = parked_and_admitted(&pool).await;
    let again = StepWrite {
        instance_row: StepInstanceRow::New,
        ..later_step(instance_id)
    };

    for terminal in [false, true] {
        if terminal {
            commit_instance_cancel(&pool, &dep_a(), instance_id, true)
                .await
                .unwrap();
        }
        let footprint = cancel_footprint(&pool, instance_id).await;
        let counts = table_counts(&pool).await;
        let err = commit_step(&pool, &again).await.unwrap_err();
        if terminal {
            assert!(
                matches!(err, PersistenceError::InstanceEnded { .. }),
                "got: {err}"
            );
        } else {
            assert!(
                matches!(err, PersistenceError::ClaimLost { .. }),
                "got: {err}"
            );
        }
        assert_eq!(cancel_footprint(&pool, instance_id).await, footprint);
        assert_eq!(table_counts(&pool).await, counts);
    }
}

/// Keeps the transaction id a step hands its gate, and fails the commit when told to.
struct RecordingGate {
    xid: std::sync::Mutex<Option<String>>,
    fail: bool,
}

impl CommitGate for RecordingGate {
    fn step_written(&self, xid: &str) {
        *self.xid.lock().unwrap() = Some(xid.to_owned());
    }

    fn before_commit<'a>(
        &'a self,
        _conn: &'a mut sqlx::PgConnection,
    ) -> std::pin::Pin<
        Box<dyn std::future::Future<Output = sutra_persistence::Result<()>> + Send + 'a>,
    > {
        let fail = self.fail;
        Box::pin(async move {
            if fail {
                return Err(PersistenceError::InvalidArgument("the gate".to_owned()));
            }
            Ok(())
        })
    }
}

#[ignore = "docker"]
#[tokio::test]
async fn a_step_names_its_transaction_before_the_gate() {
    let pool = fresh_pool().await;
    for (fail, status) in [(true, "aborted"), (false, "committed")] {
        let gate = RecordingGate {
            xid: std::sync::Mutex::default(),
            fail,
        };
        let step = StepWrite {
            aliases: vec![],
            ..step(Uuid::new_v4())
        };
        let outcome = commit_step_with_timers_retiring_gated(&pool, &step, &[], &[], &gate).await;
        assert_eq!(outcome.is_err(), fail);
        let xid = gate
            .xid
            .lock()
            .unwrap()
            .clone()
            .expect("the id was handed over");
        let seen: String = sqlx::query_scalar("SELECT pg_xact_status($1::xid8)::text")
            .bind(&xid)
            .fetch_one(&pool)
            .await
            .unwrap();
        assert_eq!(seen, status);
    }
}

/// Records what it was shown, sees the cancel's own writes, and then answers as told.
struct CancelProbe {
    refuse: bool,
    seen: std::sync::Mutex<Vec<(CancelledInstance, i64)>>,
}

impl CancelGate for CancelProbe {
    fn before_commit<'a>(
        &'a self,
        conn: &'a mut sqlx::PgConnection,
        cancelled: &'a CancelledInstance,
    ) -> std::pin::Pin<
        Box<dyn std::future::Future<Output = Result<(), PersistenceError>> + Send + 'a>,
    > {
        Box::pin(async move {
            let waiting: i64 = sqlx::query_scalar(
                "SELECT COUNT(*) FROM waiting_event WHERE instance_id = $1 AND status = 'WAITING'",
            )
            .bind(cancelled.instance_id)
            .fetch_one(conn)
            .await
            .expect("read inside the cancel's transaction");
            self.seen.lock().unwrap().push((cancelled.clone(), waiting));
            if self.refuse {
                return Err(PersistenceError::InvalidArgument("refused".to_owned()));
            }
            Ok(())
        })
    }
}

#[ignore = "docker"]
#[tokio::test]
async fn a_cancel_gate_sees_the_previous_status_and_can_stop_it() {
    let pool = fresh_pool().await;
    let instance_id = parked_and_admitted(&pool).await;
    let before = cancel_footprint(&pool, instance_id).await;
    let parked = InstanceSnapshot::peek(before.3.as_deref().unwrap()).unwrap();
    let deployments = [dep_b(), dep_a()];
    let probe = |refuse| CancelProbe {
        refuse,
        seen: Default::default(),
    };

    let refusing = probe(true);
    let err = cancel_instance_gated_in(&pool, &deployments, instance_id, true, &refusing)
        .await
        .unwrap_err();
    assert!(
        matches!(err, PersistenceError::InvalidArgument(_)),
        "got: {err}"
    );
    assert_eq!(
        cancel_footprint(&pool, instance_id).await,
        before,
        "the instance is as it was"
    );
    let expected = CancelledInstance {
        deployment: dep_a(),
        instance_id,
        process_id: "loan".to_owned(),
        previous_status: parked.status,
        audit_seq: parked.audit_seq,
        retained: true,
    };
    assert_eq!(*refusing.seen.lock().unwrap(), vec![(expected.clone(), 0)]);

    let passing = probe(false);
    let cancelled = cancel_instance_gated_in(&pool, &deployments, instance_id, true, &passing)
        .await
        .unwrap();
    assert_eq!(
        cancelled,
        (
            Some(dep_a()),
            InstanceCancelOutcome::Cancelled { retained: true }
        )
    );
    assert_eq!(*passing.seen.lock().unwrap(), vec![(expected, 0)]);

    // Nothing left to cancel, and no such instance: the gate is not asked.
    for id in [instance_id, Uuid::new_v4()] {
        cancel_instance_gated_in(&pool, &deployments, id, true, &passing)
            .await
            .unwrap();
    }
    assert_eq!(passing.seen.lock().unwrap().len(), 1);
}
