//! The transactional step primitive — **strict**, and normative for this engine.
//!
//! Execution between two quiescent points (start→first wait, wait→wait, wait→end) is one
//! logical step. At the quiescent point ONE local transaction commits the instance snapshot,
//! the wait-state rows, the alias rows, and the step's outbox enqueues — **commit or
//! nothing**. This is the strict transactional outbox; the reference baseline's enqueue is
//! not strictly atomic with the snapshot (an accepted divergence), so this behaviour is
//! proven by the crate's own tests rather than by conformance against it.
//!
//! No XA, ever: external effects stay outside the transaction by construction; delivery is
//! at-least-once via the outbox drain + consumer idempotency (`outbox_key`).
//!
//! A step commits only while its instance is live and nobody else has taken it since the step read
//! it ([`StepInstanceRow`]). Both are conditions of the one statement that writes the instance
//! row, which comes before everything else the step writes; otherwise the whole step rolls back.
//! The same statement hands back the per-instance ownership CLAIM the resume paths take before
//! they rehydrate, so ownership ends exactly when the new quiescent point becomes visible.

use std::collections::BTreeMap;

use uuid::Uuid;

use crate::placement::{cancel_instance_in, lock_placement_for_move};
use crate::scope::{begin_audit_write_tx, begin_deployment_tx, set_deployment_guc, AuditOwner};
use crate::snapshot::{InstanceSnapshot, STATUS_COMPLETED, STATUS_TERMINATED};
use crate::stores::{
    attempt_of, AuditEventRow, OutboxEntry, PgAliasStore, PgAuditEventStore,
    PgChannelConcurrencyStore, PgInstanceStore, PgOutboxStore, PgSubjectIndexStore,
    PgWaitStateStore, STATUS_WAITING,
};
use crate::{DeploymentId, PersistenceError, Result};

/// One wait-state row to record at the quiescent point.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StepWait {
    /// The wait node the token parks at.
    pub node_id: String,
    /// Archive-local process id (denormalised for the admin listing).
    pub process_id: String,
    /// Reserved-but-nullable correlation key.
    pub correlation_key: Option<String>,
}

/// One alias row to record at the quiescent point (instance-start aliases).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StepAlias {
    /// Alias name from the `<q:alias>` binding.
    pub alias_name: String,
    /// Alias value.
    pub alias_value: String,
    /// Whether the unique-live guarantee applies (collision fails the whole step).
    pub unique: bool,
}

/// One GDPR blind-index row a step records atomically with the snapshot: the HMAC blind of a
/// `@subjectKey` variable's value, so the instance is enumerable for disclosure/erasure with no
/// cleartext PII. Written in the SAME transaction as the snapshot, so a subject is discoverable iff
/// its instance actually persisted.
#[derive(Debug, Clone)]
pub struct StepSubject {
    /// The subject key name (the `@subjectKey` variable's name, e.g. `customerId`).
    pub subject_name: String,
    /// The blind index — lowercase hex of `HMAC-SHA256(indexKey, normalize(value))`.
    pub blind_value: String,
}

/// Whether a step creates its instance's row or advances one that is stored.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum StepInstanceRow {
    /// The first park of a new instance: the row is inserted. A row that is there already is
    /// refused.
    New,
    /// A later step: the row must be live, and claimed by `claim_owner` or by nobody and unchanged
    /// since `read_at`. The step releases the claim.
    Stored {
        claim_owner: String,
        /// The row's `updated_at` when the pass read it; `None`: only the claim counts. Read on
        /// PostgreSQL only, where a claim commits without waiting for its WAL flush and a crash
        /// can therefore lose it. MySQL and SQL Server flush a claim like any other commit.
        read_at: Option<time::OffsetDateTime>,
    },
}

/// Everything one logical step persists atomically at its quiescent point.
#[derive(Debug, Clone)]
pub struct StepWrite {
    /// The instance's pinned deployment (isolation column + GUC value for the transaction).
    pub deployment: DeploymentId,
    /// The instance the step advanced.
    pub instance_id: Uuid,
    /// Snapshot v2 bytes ([`crate::snapshot::InstanceSnapshot::write`]) to write.
    pub snapshot: Vec<u8>,
    /// Wait frontier reached by this step (empty when the step ran to a terminal point).
    pub waits: Vec<StepWait>,
    /// Wait nodes this step satisfied (resolved on the way through, e.g. a relay resume).
    pub resolved_waits: Vec<String>,
    /// Aliases recorded by this step.
    pub aliases: Vec<StepAlias>,
    /// GDPR blind-index rows for this step's `@subjectKey` variables, written atomically with
    /// the snapshot. Empty when encryption/blind-indexing is off or the instance has no subject keys.
    pub subjects: Vec<StepSubject>,
    /// Outbox enqueues emitted by this step (`<q:send>` / async `<q:reply>`). Each entry's
    /// `deployment` and `instance_id` must match the step's.
    pub outbox: Vec<OutboxEntry>,
    /// Channel-call nodes whose OUTSTANDING outbox rows this step WITHDRAWS (deletes by
    /// `(instance, node)`, pending and poisoned alike) — the nodes sitting in a `<q:retry>`
    /// BACKOFF window at this quiescent point. A backoff park kills its attempt's request in
    /// the same commit that parks the backoff timer: delivered late it would double-submit
    /// against the re-drive's fresh emission, and poisoned later it would mis-fire a failure
    /// against the live attempt. Idempotent by construction (a marked node has no rows after
    /// its first park; the re-drive clears the marker BEFORE its fresh emission enqueues), so
    /// callers pass the full marked set, not a delta. Empty for every step outside the
    /// channel-call retry feature — the pre-F1 behaviour.
    pub withdrawn_call_nodes: Vec<String>,
    /// Inbox dedup records `(channel, event_id)` of the deliveries this step processes, written
    /// in the SAME transaction (0.6.5): the record exists iff the step's effects do, so a crash
    /// before the commit leaves the delivery unrecorded and its redelivery runs, and a delivery
    /// whose record another delivery committed first rolls the step back
    /// ([`PersistenceError::InboxDuplicate`]).
    pub inbox_seen: Vec<(String, String)>,
    /// Whether this step creates the instance row or advances it.
    pub instance_row: StepInstanceRow,
}

/// Commits one logical step in a single deployment-scoped transaction — or nothing.
///
/// Write order inside the transaction: inbox records → instance row → resolved waits → withdrawn
/// requests → new wait rows → alias rows → subject rows → outbox enqueues. The instance row comes
/// before the waits and aliases, as in a migration and a cancel, so the three cannot deadlock on
/// these rows. Any failure (a step refused on its instance row, a unique-live alias collision
/// surfaced as [`PersistenceError::AliasCollision`]) rolls the whole transaction back: zero rows
/// land in ANY table.
pub async fn commit_step(pool: &sqlx::PgPool, step: &StepWrite) -> Result<()> {
    for entry in &step.outbox {
        if entry.deployment != step.deployment || entry.instance_id != step.instance_id {
            return Err(PersistenceError::InvalidArgument(format!(
                "outbox entry {} does not belong to step instance {} / {}",
                entry.entry_id, step.instance_id, step.deployment
            )));
        }
    }
    let mut tx = begin_deployment_tx(pool, &step.deployment).await?;
    write_step_in(&mut tx, step).await?;
    tx.commit()
        .await
        .map_err(PersistenceError::db("step commit"))
}

/// The step's writes on an already-open (deployment-scoped) transaction. Exposed so tests
/// can prove atomicity by dropping the transaction before commit; production callers use
/// [`commit_step`].
pub async fn write_step_in(conn: &mut sqlx::PgConnection, step: &StepWrite) -> Result<()> {
    write_step_rows(conn, step, &[]).await.map(drop)
}

/// Every write of a step, with the `(alias_name, alias_value)` rows it retires. Answers the
/// transaction's id.
async fn write_step_rows(
    conn: &mut sqlx::PgConnection,
    step: &StepWrite,
    retired_aliases: &[(String, String)],
) -> Result<String> {
    record_inbox_seen_in(
        conn,
        &step.deployment,
        &step.inbox_seen,
        Some(step.instance_id),
    )
    .await?;
    // The instance row first: its conditions decide whether the step may be written at all, and
    // its lock keeps a cancel or another replica off what the step writes next.
    let xid = PgInstanceStore::write_step_snapshot_in(
        conn,
        &step.deployment,
        step.instance_id,
        &step.snapshot,
        &step.instance_row,
    )
    .await?;

    for node_id in &step.resolved_waits {
        sqlx::query(
            "UPDATE waiting_event SET status = 'RESOLVED', resolved_at = CURRENT_TIMESTAMP \
             WHERE deployment_id = $1 AND instance_id = $2 AND node_id = $3 AND status = 'WAITING'",
        )
        .bind(step.deployment.as_str())
        .bind(step.instance_id)
        .bind(node_id)
        .execute(&mut *conn)
        .await
        .map_err(PersistenceError::db("step resolve wait"))?;
    }

    // The channel-call retry WITHDRAWAL: a backoff-parked node's dead attempt loses its
    // outstanding request rows in the same commit. Runs BEFORE the step's own enqueues, so a
    // re-drive that (illegally) marked and emitted for one node could never delete its own
    // fresh row.
    for node_id in &step.withdrawn_call_nodes {
        PgOutboxStore::withdraw_for_node_in(conn, &step.deployment, step.instance_id, node_id)
            .await?;
    }

    for (alias_name, alias_value) in retired_aliases {
        PgAliasStore::retire_one_in(
            conn,
            &step.deployment,
            step.instance_id,
            alias_name,
            alias_value,
        )
        .await?;
    }

    for wait in &step.waits {
        // A node this same step RESOLVED and re-parks is a NEW incarnation of the wait (the
        // channel-call `<q:retry>` re-drive resolving its backoff TIMER row into a fresh
        // response MESSAGE wait): reset the timer columns, or the dead backoff's
        // already-elapsed due-at would ride the new row as a phantom fire. Every other wait
        // keeps the plain upsert, which deliberately preserves a pending timer's due-at.
        let fresh = step.resolved_waits.iter().any(|n| n == &wait.node_id);
        if fresh {
            PgWaitStateStore::record_waiting_fresh_in(
                conn,
                &step.deployment,
                step.instance_id,
                &wait.process_id,
                &wait.node_id,
                wait.correlation_key.as_deref(),
            )
            .await?;
        } else {
            PgWaitStateStore::record_waiting_in(
                conn,
                &step.deployment,
                step.instance_id,
                &wait.process_id,
                &wait.node_id,
                wait.correlation_key.as_deref(),
            )
            .await?;
        }
    }

    for alias in &step.aliases {
        let recorded = PgAliasStore::record_in(
            conn,
            &step.deployment,
            step.instance_id,
            &alias.alias_name,
            &alias.alias_value,
            alias.unique,
        )
        .await?;
        if !recorded {
            // A DIFFERENT live instance owns this unique alias — the step must not commit.
            return Err(PersistenceError::AliasCollision {
                deployment: step.deployment.clone(),
                alias_name: alias.alias_name.clone(),
                alias_value: alias.alias_value.clone(),
            });
        }
    }

    for subject in &step.subjects {
        // Idempotent (ON CONFLICT DO NOTHING) — re-parking the same instance re-writes the same
        // (subject_name, blind_value) harmlessly. RLS GUC is already SET LOCAL by the caller's tx.
        PgSubjectIndexStore::record_in(
            conn,
            &step.deployment,
            step.instance_id,
            &subject.subject_name,
            &subject.blind_value,
        )
        .await?;
    }

    for entry in &step.outbox {
        PgOutboxStore::enqueue_in(conn, entry).await?;
    }
    Ok(xid)
}

/// Write inbox dedup records on an open transaction; the first that another delivery already
/// committed fails the transaction with [`PersistenceError::InboxDuplicate`]. A concurrent
/// insert of the same key blocks on the unique index until the other transaction ends, so the
/// loser always sees the winner's row. `instance_id` is the instance the step belongs to, kept with
/// each record so a later duplicate can name it.
pub async fn record_inbox_seen_in(
    conn: &mut sqlx::PgConnection,
    deployment: &DeploymentId,
    records: &[(String, String)],
    instance_id: Option<uuid::Uuid>,
) -> Result<()> {
    for (channel, event_id) in records {
        let first = crate::stores::PgInboxStore::record_seen_for_in(
            conn,
            deployment,
            channel,
            event_id,
            instance_id,
        )
        .await?;
        if !first {
            return Err(PersistenceError::InboxDuplicate {
                deployment: deployment.clone(),
                channel: channel.clone(),
                event_id: event_id.clone(),
            });
        }
    }
    Ok(())
}

// ---- timer addendum (ADDITIVE; the base StepWrite shape is untouched) -----------------------

/// One TIMER wait row a park step records atomically with the snapshot (the
/// `waiting_event` TIMER marker, V803).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StepTimerWait {
    /// The timer node (timer catch event / timer boundary / `#timeout` synthetic).
    pub node_id: String,
    /// Archive-local process id (denormalised, same as the MESSAGE rows).
    pub process_id: String,
    /// When the timer becomes claimable.
    pub due_at: time::OffsetDateTime,
}

/// [`commit_step`] plus TIMER wait rows — one deployment-scoped transaction, commit or
/// nothing. The timer rows are written AFTER the base step's wait rows, so a node that is
/// both a token position and a timer (an intermediate timer catch) ends up marked TIMER
/// with its due-at. A synchronous-call chain's in-flight marker ends with the step.
pub async fn commit_step_with_timers(
    pool: &sqlx::PgPool,
    step: &StepWrite,
    timer_waits: &[StepTimerWait],
) -> Result<()> {
    commit_step_with_timers_retiring_gated(pool, step, timer_waits, &[], &NoGate).await
}

/// What a caller runs inside a step transaction, after its writes and right before `COMMIT`
/// (the engine's audit spool: it records the transaction id and waits for its sync). An error
/// rolls the transaction back.
pub trait CommitGate: Send + Sync {
    /// The step wrote its instance row in transaction `xid`. Called before `before_commit`.
    fn step_written(&self, _xid: &str) {}

    fn before_commit<'a>(
        &'a self,
        conn: &'a mut sqlx::PgConnection,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<()>> + Send + 'a>>;
}

/// A gate that lets every commit through.
pub struct NoGate;

impl CommitGate for NoGate {
    fn before_commit<'a>(
        &'a self,
        _conn: &'a mut sqlx::PgConnection,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<()>> + Send + 'a>> {
        Box::pin(async { Ok(()) })
    }
}

/// [`commit_step_with_timers`] that also RETIRES the `(alias_name, alias_value)` rows in
/// `retired_aliases` and runs `gate` right before `COMMIT`.
///
/// A resume step passes the correlation keys of the waits it resolved: once the instance has
/// left a wait, a late relay carrying that wait's key must not find the instance any more —
/// the case that matters is a loop, whose earlier iteration's key would otherwise keep matching
/// while the instance waits in a later iteration. The retirement runs BEFORE the step records
/// its own alias rows, and recording revives a retired row of the same instance, so a key the
/// new iteration parks on again stays live.
pub async fn commit_step_with_timers_retiring_gated(
    pool: &sqlx::PgPool,
    step: &StepWrite,
    timer_waits: &[StepTimerWait],
    retired_aliases: &[(String, String)],
    gate: &dyn CommitGate,
) -> Result<()> {
    for entry in &step.outbox {
        if entry.deployment != step.deployment || entry.instance_id != step.instance_id {
            return Err(PersistenceError::InvalidArgument(format!(
                "outbox entry {} does not belong to step instance {} / {}",
                entry.entry_id, step.instance_id, step.deployment
            )));
        }
    }
    let mut tx = begin_deployment_tx(pool, &step.deployment).await?;
    let xid =
        write_step_with_timers_retiring_in(&mut tx, step, timer_waits, retired_aliases).await?;
    gate.step_written(&xid);
    // A synchronous-call chain's in-flight marker ends with the step that ends the chain.
    crate::stores::PgInflightChainStore::clear_in(&mut tx, &step.deployment, step.instance_id)
        .await?;
    gate.before_commit(&mut tx).await?;
    tx.commit()
        .await
        .map_err(PersistenceError::db("step commit"))
}

/// The timer-carrying step's writes on an already-open (deployment-scoped) transaction —
/// the crash-injection building block, mirroring [`write_step_in`].
pub async fn write_step_with_timers_in(
    conn: &mut sqlx::PgConnection,
    step: &StepWrite,
    timer_waits: &[StepTimerWait],
) -> Result<()> {
    write_step_with_timers_retiring_in(conn, step, timer_waits, &[])
        .await
        .map(drop)
}

/// The step's rows, its retired aliases and its timer rows. Answers the transaction's id.
async fn write_step_with_timers_retiring_in(
    conn: &mut sqlx::PgConnection,
    step: &StepWrite,
    timer_waits: &[StepTimerWait],
    retired_aliases: &[(String, String)],
) -> Result<String> {
    let xid = write_step_rows(conn, step, retired_aliases).await?;
    for timer in timer_waits {
        PgWaitStateStore::record_timer_waiting_in(
            conn,
            &step.deployment,
            step.instance_id,
            &timer.process_id,
            &timer.node_id,
            timer.due_at,
        )
        .await?;
    }
    Ok(xid)
}

// ---- instance migration (P1-8): the one commit shape that spans TWO deployment scopes -------

/// Everything the admin migrate operation moves from one deployment pin to another.
///
/// Deliberately a data record rather than a set of store calls: the move must be
/// commit-or-nothing across five tables AND two RLS scopes, and the only way to say that is one
/// transaction that owns the whole set. See [`commit_instance_migration`].
#[derive(Debug, Clone)]
pub struct InstanceMigration {
    /// The pin the instance currently lives under (the READ scope).
    pub from: DeploymentId,
    /// The pin it is moving to (the WRITE scope) — an ACTIVE deployment, checked by the caller.
    pub to: DeploymentId,
    /// The instance being moved.
    pub instance_id: Uuid,
    /// The re-pinned + node-rewritten snapshot bytes
    /// ([`crate::snapshot::InstanceSnapshot::migrate_pinned`]).
    pub snapshot: Vec<u8>,
    /// Source node id → target node id. Entries absent from the map map to themselves, so an
    /// identity migration passes an empty map.
    pub node_mapping: BTreeMap<String, String>,
    /// The process id the instance is being re-homed INTO (v2 cross-process migration), or `None`
    /// for the overwhelmingly common same-process move.
    ///
    /// `Some` rewrites the `process_id` column of every wait row the move carries, matching the
    /// `sutra.processId` the caller already patched into the snapshot
    /// ([`crate::snapshot::InstanceSnapshot::migrate_pinned`]). The two must not disagree: the
    /// timer poller reads the row's process id when it reports a due park, and the admin listing
    /// renders it, so a row still naming the source process would describe the instance as living
    /// somewhere it no longer does.
    pub process_id: Option<String>,
    /// Re-arm the instance's parks as part of THIS transaction — the durable half of the
    /// migrate-then-resume convenience (v2). `None` (the default, and every v1 caller) moves the
    /// rows exactly as they were.
    ///
    /// `Some(frontier)` carries the TARGET-side node ids of the snapshot's wait frontier. Rows are
    /// re-armed (`status = WAITING`, `resolved_at = NULL`) when they are named by that frontier OR
    /// when they share the instance's LATEST `resolved_at` — which is precisely the set the failure
    /// commit tore down, because it resolves every live park in one statement and nothing touches a
    /// FAILED instance's rows afterwards. That set is the park step's own arming: the frontier's
    /// rows plus the boundary / `<q:timeout>` rows attached to them, whose ids the frontier does not
    /// name. An EMPTY frontier re-arms nothing — an instance with no durable park has nothing to
    /// restore, and an older satisfied wait is spent history, not a park.
    pub rearm_parks: Option<std::collections::BTreeSet<String>>,
    /// The ownership claim the caller holds on the source row, re-asserted under the row lock.
    /// The move DROPS the claim with the source row, so the migrated row lands unowned and
    /// immediately resumable.
    pub claim_owner: String,
}

const SQL_MIGRATE_DELETE_WAITS: &str =
    "DELETE FROM waiting_event WHERE deployment_id = $1 AND instance_id = $2";
const SQL_MIGRATE_DELETE_ALIASES: &str =
    "DELETE FROM alias_index WHERE deployment_id = $1 AND instance_id = $2";
const SQL_MIGRATE_DELETE_SUBJECTS: &str =
    "DELETE FROM subject_index WHERE deployment_id = $1 AND instance_id = $2";
const SQL_MIGRATE_DELETE_INSTANCE: &str =
    "DELETE FROM instance_state WHERE deployment_id = $1 AND instance_id = $2";
const SQL_MIGRATE_DELETE_JOURNAL: &str =
    "DELETE FROM audit_event WHERE deployment_id = $1 AND instance_id = $2 AND engine = $3";

/// What one migration actually moved — the machine-readable half of the admin response.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct InstanceMigrationOutcome {
    /// `waiting_event` rows re-written under the target pin (message + timer parks alike).
    pub wait_rows: u64,
    /// `alias_index` rows carried over (relay correlation must keep resolving the instance).
    pub alias_rows: u64,
    /// `subject_index` blind-index rows carried over (GDPR erasure must keep finding it).
    pub subject_rows: u64,
    /// `audit_event` rows carried over. Always 0 from [`commit_instance_migration`]: the journal
    /// lives in the separate audit database and moves with [`carry_instance_journal`], whose
    /// count the caller records here.
    pub audit_rows: u64,
    /// Parks re-armed by the migrate-then-resume convenience (`rearm_parks`) — rows that landed
    /// under the target pin as WAITING although the failure commit had resolved them. 0 for every
    /// ordinary migration.
    pub rearmed_rows: u64,
}

/// Move one instance — its snapshot, its wait rows, its aliases and its blind-index rows — from
/// one deployment pin to another, in ONE transaction. Its audit journal is in the separate audit
/// database and moves after this commit, with [`carry_instance_journal`].
///
/// # The two-scope problem, and why the GUC is set twice
///
/// Every other commit shape in this module runs inside a SINGLE deployment scope: open the
/// transaction, `set_config('sutra.deployment_id', …, true)`, write, commit. Migration is the one
/// operation that cannot, because it reads rows pinned to `from` and writes rows pinned to `to`.
///
/// A plain `UPDATE … SET deployment_id = to` does not work under Row-Level Security. The shipped
/// policies (V403 / V802 / V101 / V1101 / V201) are `USING (deployment_id =
/// current_setting('sutra.deployment_id', true))` with no explicit `WITH CHECK`, and PostgreSQL
/// then uses the `USING` expression as the `WITH CHECK` expression for `UPDATE`. There is no GUC
/// value that satisfies both ends of a scope-CHANGING update, and the two failures differ — which
/// is what makes the trap worth naming (both halves are pinned by
/// `the_two_scope_move_commits_under_an_enforcing_rls_role_where_a_plain_update_cannot`):
///
/// * **GUC = `from`** — the old row passes `USING`, then the re-scoped NEW row is rejected by the
///   implied `WITH CHECK`: an outright `row-level security policy` error.
/// * **GUC = `to`** — the old row is not even visible to `USING`, so the statement SUCCEEDS and
///   matches nothing. Silently. That is the dangerous half.
///
/// What DOES work is the shape below: the GUC is transaction-LOCAL (`set_config(…, true)`), not
/// transaction-IMMUTABLE, so one transaction may re-scope itself between statements. The move runs
/// as two phases inside one commit envelope:
///
/// 1. **GUC = `from`** — lock the instance row, re-assert the claim, read every row that belongs to
///    the instance, then DELETE them. Every statement here sees only source-scoped rows, which is
///    exactly what the policy is for.
/// 2. **GUC = `to`** — INSERT the rewritten rows. Every statement here writes only target-scoped
///    rows, which the policy also permits.
///
/// The commit is still atomic: a failure in phase 2 rolls phase 1 back, and no other session ever
/// observes the instance existing under both pins or under neither. The isolation guarantee is not
/// weakened either — the transaction is never scoped to two deployments AT ONCE; it is scoped to
/// one, finishes with it, and then scopes to the other.
///
/// # What is rewritten, and what is deliberately not
///
/// * The **snapshot** arrives already re-pinned and node-rewritten (a byte-level key patch, so
///   at-rest encryption rides through untouched).
/// * **Wait rows** carry their node id through `node_mapping`, keeping their kind, due-at, status
///   and timestamps — a timer parked for another hour stays parked for another hour. Two v2
///   opt-ins alter that: `process_id` re-homes the rows onto a different process (cross-process
///   migration), and `rearm_parks` brings a FAILED instance's torn-down parks back to WAITING in
///   this same transaction, so migrate-then-resume is one commit rather than two.
/// * **Alias rows** and **blind-index rows** move verbatim: they name business keys, not nodes.
///   Aliases MUST move or relay correlation would stop resolving the instance; blind-index rows
///   MUST move or a GDPR erasure would stop finding it.
/// * **Audit rows** are not in this database: see [`carry_instance_journal`].
/// * **Outbox rows are NOT moved.** A pending emission was minted by the SOURCE deployment's
///   channel bindings and is dispatched against them; the dispatcher covers draining deployments,
///   so those rows drain where they were made. Moving them would re-target a message at bindings
///   that never produced it.
///
/// Fails closed on: a vanished row, a terminal row, a claim held by anyone else, a mapping that
/// collapses two wait nodes onto one target id, and a unique-live alias already owned by a
/// different live instance under the target (surfaced as [`PersistenceError::AliasCollision`]).
pub async fn commit_instance_migration(
    pool: &sqlx::PgPool,
    migration: &InstanceMigration,
) -> Result<InstanceMigrationOutcome> {
    if migration.from == migration.to {
        return Err(PersistenceError::InvalidArgument(format!(
            "instance {} is already pinned to {} — a migration must name a different target",
            migration.instance_id, migration.to
        )));
    }
    let map_node = |id: &str| -> String {
        migration
            .node_mapping
            .get(id)
            .cloned()
            .unwrap_or_else(|| id.to_owned())
    };

    let mut tx = pool
        .begin()
        .await
        .map_err(PersistenceError::db("begin migration transaction"))?;
    // Before the row lock, the order a cancel takes the two in: while this transaction is open no
    // search looks for an instance, so none can miss the one that moves.
    lock_placement_for_move(&mut tx).await?;

    // ---- phase 1: the SOURCE scope — lock, verify, read, delete -----------------------------
    set_deployment_guc(&mut tx, &migration.from).await?;

    let owned =
        PgInstanceStore::load_owned_for_update(&mut tx, &migration.from, migration.instance_id)
            .await?
            .ok_or_else(|| {
                PersistenceError::InvalidArgument(format!(
                    "instance {} vanished from {} before the migration could move it",
                    migration.instance_id, migration.from
                ))
            })?;
    if owned.terminal {
        return Err(PersistenceError::InvalidArgument(format!(
            "instance {} became terminal before the migration could move it — a finished \
             instance is history, not live state",
            migration.instance_id
        )));
    }
    if owned.claim_owner.as_deref() != Some(migration.claim_owner.as_str()) {
        return Err(PersistenceError::InvalidArgument(format!(
            "instance {}'s ownership claim is no longer held by this migration (now: {}) — \
             refusing to move a row something else is advancing",
            migration.instance_id,
            owned.claim_owner.as_deref().unwrap_or("<unowned>")
        )));
    }

    type WaitRowColumns = (
        String,
        String,
        Option<String>,
        String,
        time::OffsetDateTime,
        Option<time::OffsetDateTime>,
        String,
        Option<time::OffsetDateTime>,
    );
    let waits: Vec<WaitRowColumns> = sqlx::query_as(
        "SELECT node_id, process_id, correlation_key, status, created_at, resolved_at, kind, \
         timer_due_at FROM waiting_event WHERE deployment_id = $1 AND instance_id = $2 FOR UPDATE",
    )
    .bind(migration.from.as_str())
    .bind(migration.instance_id)
    .fetch_all(&mut *tx)
    .await
    .map_err(PersistenceError::db("migration read wait rows"))?;
    // The wait table is keyed (deployment, instance, node): a mapping that folds two parked nodes
    // onto one target id would silently lose a park. Caught here rather than as a raw key
    // violation so the refusal names the collision.
    let mut mapped_wait_nodes: std::collections::BTreeSet<String> =
        std::collections::BTreeSet::new();
    for w in &waits {
        let mapped = map_node(&w.0);
        if !mapped_wait_nodes.insert(mapped.clone()) {
            return Err(PersistenceError::InvalidArgument(format!(
                "the node mapping folds more than one parked wait node onto target node \
                 '{mapped}' — a wait point would be lost"
            )));
        }
    }

    type AliasRowColumns = (String, String, bool, bool, time::OffsetDateTime);
    let aliases: Vec<AliasRowColumns> = sqlx::query_as(
        "SELECT alias_name, alias_value, unique_alias, live, created_at FROM alias_index \
         WHERE deployment_id = $1 AND instance_id = $2",
    )
    .bind(migration.from.as_str())
    .bind(migration.instance_id)
    .fetch_all(&mut *tx)
    .await
    .map_err(PersistenceError::db("migration read alias rows"))?;

    type SubjectRowColumns = (String, String, bool, time::OffsetDateTime);
    let subjects: Vec<SubjectRowColumns> = sqlx::query_as(
        "SELECT subject_name, blind_value, live, created_at FROM subject_index \
         WHERE deployment_id = $1 AND instance_id = $2",
    )
    .bind(migration.from.as_str())
    .bind(migration.instance_id)
    .fetch_all(&mut *tx)
    .await
    .map_err(PersistenceError::db("migration read subject rows"))?;

    for (sql, operation) in [
        (SQL_MIGRATE_DELETE_WAITS, "migration delete source waits"),
        (
            SQL_MIGRATE_DELETE_ALIASES,
            "migration delete source aliases",
        ),
        (
            SQL_MIGRATE_DELETE_SUBJECTS,
            "migration delete source subjects",
        ),
        (
            SQL_MIGRATE_DELETE_INSTANCE,
            "migration delete source instance",
        ),
    ] {
        sqlx::query(sql)
            .bind(migration.from.as_str())
            .bind(migration.instance_id)
            .execute(&mut *tx)
            .await
            .map_err(PersistenceError::db(operation))?;
    }
    // ---- phase 2: the TARGET scope — write the rewritten rows -------------------------------
    set_deployment_guc(&mut tx, &migration.to).await?;

    PgInstanceStore::persist_in(
        &mut tx,
        &migration.to,
        &crate::stores::InstanceState {
            instance_id: migration.instance_id,
            serialised: migration.snapshot.clone(),
        },
    )
    .await?;

    let mut outcome = InstanceMigrationOutcome::default();
    // The migrate-then-resume re-arm set, decided BEFORE any row is written (see `rearm_parks`):
    // the frontier's own rows, plus every row the failure commit tore down — identified by the
    // single `resolved_at` that one statement stamped on all of them.
    let newest_resolution = migration
        .rearm_parks
        .as_ref()
        .filter(|frontier| !frontier.is_empty())
        .and_then(|_| waits.iter().filter_map(|w| w.5).max());
    for (node_id, process_id, correlation_key, status, created_at, resolved_at, kind, due_at) in
        &waits
    {
        let mapped_node = map_node(node_id);
        let rearm = migration
            .rearm_parks
            .as_ref()
            .filter(|frontier| !frontier.is_empty())
            .is_some_and(|frontier| {
                frontier.contains(&mapped_node)
                    || (resolved_at.is_some() && *resolved_at == newest_resolution)
            });
        let (status, resolved_at) = if rearm {
            (STATUS_WAITING, None)
        } else {
            (status.as_str(), *resolved_at)
        };
        sqlx::query(
            "INSERT INTO waiting_event (deployment_id, instance_id, node_id, process_id, \
             correlation_key, status, created_at, resolved_at, kind, timer_due_at) \
             VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)",
        )
        .bind(migration.to.as_str())
        .bind(migration.instance_id)
        .bind(&mapped_node)
        .bind(migration.process_id.as_deref().unwrap_or(process_id))
        .bind(correlation_key)
        .bind(status)
        .bind(created_at)
        .bind(resolved_at)
        .bind(kind)
        .bind(due_at)
        .execute(&mut *tx)
        .await
        .map_err(PersistenceError::db("migration write wait rows"))?;
        outcome.wait_rows += 1;
        if rearm {
            outcome.rearmed_rows += 1;
        }
    }

    for (alias_name, alias_value, unique_alias, live, created_at) in &aliases {
        let inserted = sqlx::query(
            "INSERT INTO alias_index (deployment_id, instance_id, alias_name, alias_value, \
             unique_alias, live, created_at) VALUES ($1, $2, $3, $4, $5, $6, $7) \
             ON CONFLICT DO NOTHING",
        )
        .bind(migration.to.as_str())
        .bind(migration.instance_id)
        .bind(alias_name)
        .bind(alias_value)
        .bind(unique_alias)
        .bind(live)
        .bind(created_at)
        .execute(&mut *tx)
        .await
        .map_err(PersistenceError::db("migration write alias rows"))?;
        // The unique-live partial index is per-DEPLOYMENT, so an alias that was unambiguous under
        // the source pin can be already taken under the target. `ON CONFLICT DO NOTHING` covers
        // that index too, so the collision arrives as "0 rows written" rather than as an error —
        // and a silently-dropped alias would mean a migrated instance no relay can correlate to.
        // The instance had no rows under the target before this transaction, so 0 rows on a
        // unique live alias can only be somebody else's.
        if inserted.rows_affected() == 0 && *unique_alias && *live {
            return Err(PersistenceError::AliasCollision {
                deployment: migration.to.clone(),
                alias_name: alias_name.clone(),
                alias_value: alias_value.clone(),
            });
        }
        outcome.alias_rows += inserted.rows_affected();
    }

    for (subject_name, blind_value, live, created_at) in &subjects {
        sqlx::query(
            "INSERT INTO subject_index (deployment_id, instance_id, subject_name, blind_value, \
             live, created_at) VALUES ($1, $2, $3, $4, $5, $6) ON CONFLICT DO NOTHING",
        )
        .bind(migration.to.as_str())
        .bind(migration.instance_id)
        .bind(subject_name)
        .bind(blind_value)
        .bind(live)
        .bind(created_at)
        .execute(&mut *tx)
        .await
        .map_err(PersistenceError::db("migration write subject rows"))?;
        outcome.subject_rows += 1;
    }

    tx.commit()
        .await
        .map_err(PersistenceError::db("instance migration commit"))?;
    Ok(outcome)
}

/// A journal row read by a carry, as it is written under `to`, and when its clear values were
/// removed.
fn journal_row(
    stored: &sqlx::postgres::PgRow,
    to: &DeploymentId,
    instance: Uuid,
) -> std::result::Result<(AuditEventRow, Option<time::OffsetDateTime>), sqlx::Error> {
    use sqlx::Row;
    let row = AuditEventRow {
        deployment: to.clone(),
        instance_id: Some(instance),
        seq: stored.try_get("seq")?,
        at: stored.try_get("at")?,
        event_type: stored.try_get("event_type")?,
        node_id: stored.try_get("node_id")?,
        diagnostic_code: stored.try_get("diagnostic_code")?,
        diagnostic_json: stored.try_get("diagnostic_json")?,
        payload_json: stored.try_get("payload_json")?,
        spool_ref: stored.try_get("spool_ref")?,
        attempt: attempt_of(stored)?,
        undecided: stored.try_get("undecided")?,
        masked_json: stored.try_get("masked_json")?,
        redaction_off: stored.try_get("redaction_off")?,
        point: stored.try_get("point")?,
        point_key: stored.try_get("point_key")?,
        fields_json: stored.try_get("fields_json")?,
        correlation_json: stored.try_get("correlation_json")?,
        trace_id: stored.try_get("trace_id")?,
    };
    Ok((row, stored.try_get("clear_erased_at")?))
}

/// Move one instance's audit journal from one deployment pin to another in the AUDIT database, in
/// one transaction of that database, and return the number of rows moved. The engine calls it
/// after [`commit_instance_migration`] has committed, once the SQL audit store has shipped
/// everything the audit spool had made durable, so the journal it moves is complete.
///
/// The same two-scope shape as the instance move: under the `from` scope it reads every row of
/// the instance and deletes them; under the `to` scope it inserts them again, in the order they
/// reached the store (their numbers can repeat). Rows move verbatim, with the attempt that wrote
/// them and their marks, `node_id` INCLUDED: the trail records what happened at the node it happened at, under the graph
/// that was live then, and rewriting those ids would falsify it. Only the scope column changes,
/// because the instance-history endpoint resolves scope from the row's owning deployment and a
/// journal left behind would be silently unreachable. A row keeps its `spool_ref`, so a late
/// re-ship of it is still dropped under the target.
pub async fn carry_instance_journal(
    audit: &sqlx::PgPool,
    owner: AuditOwner,
    from: &DeploymentId,
    to: &DeploymentId,
    instance: Uuid,
) -> Result<u64> {
    if from == to {
        return Err(PersistenceError::InvalidArgument(format!(
            "instance {instance}'s journal is already under {to} — a carry must name a different \
             target"
        )));
    }
    // Rows without an engine are taken over first, in a transaction of its own: in the move's
    // transaction it would hold the source's journal lock while it waits for the target's, and a
    // batch with both deployments can hold them the other way round.
    PgAuditEventStore::new(audit.clone(), owner)
        .adopt_instances(from, &[instance])
        .await?;
    let mut tx = begin_audit_write_tx(audit, owner, from).await?;
    let journal = sqlx::query(
        "SELECT seq, at, event_type, node_id, diagnostic_code, diagnostic_json, payload_json, \
         spool_ref, attempt_id, attempt_base, attempt_at, undecided, masked_json, redaction_off, \
         clear_erased_at, point, point_key, fields_json::text AS fields_json, \
         correlation_json::text AS correlation_json, trace_id FROM audit_event \
         WHERE deployment_id = $1 AND instance_id = $2 AND engine = $3 ORDER BY ordinal",
    )
    .bind(from.as_str())
    .bind(instance)
    .bind(owner.key())
    .fetch_all(&mut *tx)
    .await
    .map_err(PersistenceError::db("journal carry read rows"))?;
    if journal.is_empty() {
        return Ok(0);
    }
    sqlx::query(SQL_MIGRATE_DELETE_JOURNAL)
        .bind(from.as_str())
        .bind(instance)
        .bind(owner.key())
        .execute(&mut *tx)
        .await
        .map_err(PersistenceError::db("journal carry delete source rows"))?;

    set_deployment_guc(&mut tx, to).await?;
    let mut moved = 0u64;
    for stored in &journal {
        let (row, clear_erased_at) =
            journal_row(stored, to, instance).map_err(PersistenceError::db("journal carry row"))?;
        PgAuditEventStore::insert_erased_in(&mut tx, owner, &row, clear_erased_at).await?;
        moved += 1;
    }
    tx.commit()
        .await
        .map_err(PersistenceError::db("journal carry commit"))?;
    Ok(moved)
}

/// What a cancel found and did.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum InstanceCancelOutcome {
    /// The instance is ended. `retained`: its row stays as `TERMINATED` history; else it is deleted.
    Cancelled { retained: bool },
    /// It had already reached this terminal status. Nothing was written.
    AlreadyFinished { status: String },
    /// This deployment has no such instance. Nothing was written.
    NotFound,
}

/// Whether the database refused a statement because another transaction holds a lock it needs:
/// `55P03` (lock timeout) or `40P01` (deadlock).
pub(crate) fn is_lock_contention(e: &PersistenceError) -> bool {
    matches!(
        e,
        PersistenceError::Database {
            source: sqlx::Error::Database(db),
            ..
        } if matches!(db.code().as_deref(), Some("55P03" | "40P01"))
    )
}

/// End one instance in ONE deployment-scoped transaction, or change nothing.
///
/// The open waits are resolved, the live aliases retired, the channel admission row removed and the
/// instance row either re-stamped `TERMINATED` (`retain`) or deleted. Any error rolls all of it
/// back, so the call can be made again. After a success a second call reports
/// [`InstanceCancelOutcome::AlreadyFinished`] (row retained) or
/// [`InstanceCancelOutcome::NotFound`] (row deleted).
///
/// A step and a cancel both lock the instance row first. A step holds it while it waits for its
/// audit sync, so the cancel does not wait for long: its lock timeout is shorter than the server's
/// default deadlock timeout, and it starts again a bounded number of times before it returns the
/// error. A step that commits after the cancel finds the instance ended and writes nothing.
///
/// This is [`cancel_instance_in`] for one deployment.
pub async fn commit_instance_cancel(
    pool: &sqlx::PgPool,
    deployment: &DeploymentId,
    instance_id: Uuid,
    retain: bool,
) -> Result<InstanceCancelOutcome> {
    let (_, outcome) =
        cancel_instance_in(pool, std::slice::from_ref(deployment), instance_id, retain).await?;
    Ok(outcome)
}

/// What a cancel is about to end, for the caller's gate.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CancelledInstance {
    pub deployment: DeploymentId,
    pub instance_id: Uuid,
    pub process_id: String,
    /// The status the instance had before the cancel.
    pub previous_status: String,
    /// The stored number of the instance's last audit event before the cancel.
    pub audit_seq: u32,
    /// The instance's row stays as `TERMINATED` history; else it is deleted.
    pub retained: bool,
}

/// What a caller runs inside a cancel's transaction, after its writes and before `COMMIT`. An error
/// rolls the cancel back. A cancel that starts again after a lock conflict calls it again.
pub trait CancelGate: Send + Sync {
    fn before_commit<'a>(
        &'a self,
        conn: &'a mut sqlx::PgConnection,
        cancelled: &'a CancelledInstance,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<()>> + Send + 'a>>;
}

/// The writes of [`commit_instance_cancel`] on an open deployment-scoped transaction, so a test can
/// drop it before the commit. The caller commits only on `Cancelled`.
pub async fn write_instance_cancel_in(
    conn: &mut sqlx::PgConnection,
    deployment: &DeploymentId,
    instance_id: Uuid,
    retain: bool,
) -> Result<InstanceCancelOutcome> {
    let (outcome, _) = write_instance_cancel_rows(conn, deployment, instance_id, retain).await?;
    Ok(outcome)
}

/// [`write_instance_cancel_in`], also saying what it ended: `Some` exactly on `Cancelled`.
pub(crate) async fn write_instance_cancel_rows(
    conn: &mut sqlx::PgConnection,
    deployment: &DeploymentId,
    instance_id: Uuid,
    retain: bool,
) -> Result<(InstanceCancelOutcome, Option<CancelledInstance>)> {
    // Locked first, so the status checked here and the bytes re-stamped below are the current ones.
    let Some(row) = PgInstanceStore::load_for_update(conn, deployment, instance_id).await? else {
        return Ok((InstanceCancelOutcome::NotFound, None));
    };
    // `peek` reads the status without decrypting anything. A FAILED instance can be cancelled.
    let keys =
        InstanceSnapshot::peek(&row.serialised).map_err(PersistenceError::InvalidArgument)?;
    let status = keys.status;
    if status == STATUS_COMPLETED || status == STATUS_TERMINATED {
        return Ok((InstanceCancelOutcome::AlreadyFinished { status }, None));
    }
    sqlx::query(
        "UPDATE waiting_event SET status = 'RESOLVED', resolved_at = CURRENT_TIMESTAMP \
         WHERE deployment_id = $1 AND instance_id = $2 AND status = 'WAITING'",
    )
    .bind(deployment.as_str())
    .bind(instance_id)
    .execute(&mut *conn)
    .await
    .map_err(PersistenceError::db("instance cancel resolve waits"))?;
    sqlx::query(
        "UPDATE alias_index SET live = FALSE \
         WHERE deployment_id = $1 AND instance_id = $2 AND live = TRUE",
    )
    .bind(deployment.as_str())
    .bind(instance_id)
    .execute(&mut *conn)
    .await
    .map_err(PersistenceError::db("instance cancel retire aliases"))?;
    PgChannelConcurrencyStore::record_terminal_in(conn, deployment, instance_id).await?;
    if retain {
        let terminal = InstanceSnapshot::mark_terminal(&row.serialised, STATUS_TERMINATED)
            .map_err(PersistenceError::InvalidArgument)?;
        PgInstanceStore::mark_terminal_in(conn, deployment, instance_id, &terminal).await?;
    } else {
        sqlx::query("DELETE FROM instance_state WHERE deployment_id = $1 AND instance_id = $2")
            .bind(deployment.as_str())
            .bind(instance_id)
            .execute(&mut *conn)
            .await
            .map_err(PersistenceError::db("instance cancel delete"))?;
    }
    let cancelled = CancelledInstance {
        deployment: deployment.clone(),
        instance_id,
        process_id: keys.process_id,
        previous_status: status,
        audit_seq: keys.audit_seq,
        retained: retain,
    };
    Ok((
        InstanceCancelOutcome::Cancelled { retained: retain },
        Some(cancelled),
    ))
}
