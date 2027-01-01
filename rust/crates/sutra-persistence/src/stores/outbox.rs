//! Outbox store (`outbox_entry`, V601–V606) — the durable half of the transactional outbox.
//!
//! Semantics: row-exists-and-not-`poisoned` = pending; the dispatcher claims
//! due rows with `SELECT ... FOR UPDATE SKIP LOCKED` and LEASES them (moves `next_attempt_at` to
//! the lease end, renewed while in flight) so concurrent replicas never deliver the same row —
//! the row locks alone end at the claim's commit, before delivery; `delete` on success, `defer` (backoff + diagnostic) on failure, and — only
//! when the operator configured `sutra.outbox.retry.max-attempts` — [`OutboxStore::mark_poisoned`]
//! when an entry exhausts that ceiling (V604). A poisoned row is TERMINAL, not gone: it is never
//! claimed again, but it is never deleted either (at-least-once is not traded for silence), it
//! keeps its last diagnostic, and clearing the flag re-arms delivery. The
//! `traceparent` column carries the enqueuing request's W3C trace context; `labels_json`
//! carries the emitting deployment's authoring labels as PAYLOAD data (never an isolation
//! key).
//!
//! The ancillary JSON columns (`cloud_event_json`, `auth_ref_json`, `last_diagnostic_json`)
//! are opaque JSON strings at this layer — their shapes belong to the channels/codecs layer;
//! persistence stores and returns them verbatim.

use std::collections::BTreeMap;

use sqlx::{PgConnection, PgPool, Row};
use sutra_crypto::Sensitive;
use time::OffsetDateTime;
use uuid::Uuid;

use crate::scope::begin_deployment_tx;
use crate::{DeploymentId, PersistenceError, Result};

/// Delivery mode of one outbound reply.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReplyMode {
    /// Plain body + headers on the destination.
    Native,
    /// CloudEvents binary content mode.
    CloudEventBinary,
    /// CloudEvents structured content mode.
    CloudEventStructured,
    /// Mirror whatever mode the inbound message used.
    MatchInbound,
}

impl ReplyMode {
    /// Column string form (the enum constant names).
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Native => "NATIVE",
            Self::CloudEventBinary => "CLOUDEVENT_BINARY",
            Self::CloudEventStructured => "CLOUDEVENT_STRUCTURED",
            Self::MatchInbound => "MATCH_INBOUND",
        }
    }

    /// Parses the column string form.
    pub fn parse(s: &str) -> Result<Self> {
        match s {
            "NATIVE" => Ok(Self::Native),
            "CLOUDEVENT_BINARY" => Ok(Self::CloudEventBinary),
            "CLOUDEVENT_STRUCTURED" => Ok(Self::CloudEventStructured),
            "MATCH_INBOUND" => Ok(Self::MatchInbound),
            other => Err(PersistenceError::InvalidArgument(format!(
                "unknown reply mode '{other}'"
            ))),
        }
    }
}

/// One outbox row (entry columns + embedded outbound-reply columns, flattened to the table
/// shape).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OutboxEntry {
    /// Deployment binding (matches the originating instance's pin).
    pub deployment: DeploymentId,
    /// UUID of the outbox row itself (distinct from `outbox_key`).
    pub entry_id: Uuid,
    /// Originating process instance.
    pub instance_id: Uuid,
    /// The BPMN node that emitted this entry (V606). `None` on rows enqueued before the
    /// column existed. Load-bearing for channel-call `<q:retry>`: the backoff park WITHDRAWS
    /// the dead attempt's rows by (instance, node), and the poison wake is verified against a
    /// poisoned row for that exact pair.
    pub node_id: Option<String>,
    /// Codec-encoded reply body — [`Sensitive`]-wrapped so a stray `{:?}` on an `OutboxEntry`
    /// (the persisted at-rest row) masks the payload; `into_inner()`/`get()` at the SQL bind +
    /// the engine hand-off are the explicit, greppable unwrap boundaries.
    pub body: Sensitive<Vec<u8>>,
    /// MIME type of `body`, when known.
    pub content_type: Option<String>,
    /// Destination URI string.
    pub destination: String,
    /// Reply headers (stored as `headers_json`).
    pub headers: BTreeMap<String, String>,
    /// Whether delivery failure must surface as an incident (vs best-effort).
    pub required: bool,
    /// Delivery mode.
    pub mode: ReplyMode,
    /// Consumer idempotency key (`Idempotency-Key` on delivery).
    pub outbox_key: String,
    /// Opaque CloudEvents JSON, when the reply is a CloudEvent.
    pub cloud_event_json: Option<String>,
    /// Opaque auth-reference JSON for the delivering sink.
    pub auth_ref_json: Option<String>,
    /// The emitting deployment's authoring labels — payload data, never isolation.
    pub labels: BTreeMap<String, String>,
    /// Enqueue time.
    pub created_at: OffsetDateTime,
    /// Not returned by `claim_due` before this instant.
    pub next_attempt_at: OffsetDateTime,
    /// Failed delivery attempts so far.
    pub attempt_count: i32,
    /// Opaque diagnostic JSON from the last failed attempt.
    pub last_diagnostic_json: Option<String>,
    /// W3C `traceparent` of the enqueuing request (the async trace-context bridge); `None` when
    /// untraced.
    pub traceparent: Option<String>,
}

/// Store trait for the outbound-reply outbox.
pub trait OutboxStore {
    /// Persists a new entry. For commit atomicity with the instance snapshot use
    /// [`crate::step::commit_step`] — this method manages its own transaction.
    async fn enqueue(&self, entry: &OutboxEntry) -> Result<()>;
    /// Claims up to `max_entries` due rows via `FOR UPDATE SKIP LOCKED` and commits: the
    /// claim transaction closes before dispatch; delivery idempotency rides on `outbox_key`.
    /// The row locks end at that commit, so this claim alone does not keep another replica off a
    /// row while it is delivered — the leasing claim (`PgOutboxStore::claim_due_excluding`) does.
    async fn claim_due(
        &self,
        deployment: &DeploymentId,
        now: OffsetDateTime,
        max_entries: i64,
    ) -> Result<Vec<OutboxEntry>>;
    /// Deletes an entry after successful delivery; missing row is a no-op.
    async fn delete(&self, deployment: &DeploymentId, entry_id: Uuid) -> Result<()>;
    /// Schedules a retry: sets `next_attempt_at`, increments `attempt_count`, records the
    /// diagnostic JSON.
    async fn defer(
        &self,
        deployment: &DeploymentId,
        entry_id: Uuid,
        new_due_at: OffsetDateTime,
        new_diagnostic_json: Option<&str>,
    ) -> Result<()>;
    /// Marks an entry TERMINAL (V604 `poisoned = TRUE`) and records the diagnostic that ended it.
    /// Called only when the operator configured `sutra.outbox.retry.max-attempts` and this entry
    /// exhausted it. Unlike [`Self::defer`] it does NOT move `next_attempt_at` and does NOT
    /// increment `attempt_count`: the row stops being claimable because of the flag, and its final
    /// attempt count stays the honest record of how many deliveries were tried. A missing row is a
    /// no-op (the delivery raced a redrive/delete).
    async fn mark_poisoned(
        &self,
        deployment: &DeploymentId,
        entry_id: Uuid,
        new_diagnostic_json: Option<&str>,
    ) -> Result<()>;
    /// Deployment-scoped pending count — every non-`poisoned` row bound to `deployment`
    /// regardless of `next_attempt_at` (a not-yet-due row is still undelivered work). Terminal
    /// rows are excluded deliberately: they are undelivered but they will never progress, so
    /// counting them would block the DRAINING deployment they belong to from EVER retiring — the
    /// gate asks "is there work still moving here", not "is the table empty". The quiescence half
    /// of the DRAINING-deployment retirement gate, mirroring
    /// [`crate::stores::InstanceStore::count_active`]: both sides of that gate MUST run
    /// through the deployment-scoped path, never the raw pool. A raw-pool count would read
    /// with the `sutra.deployment_id` GUC unset, so under an enforcing RLS posture the policy
    /// evaluates `deployment_id = NULL` and returns 0 — retiring a deployment whose outbox
    /// still holds undelivered replies.
    async fn count_pending_for_deployment(&self, deployment: &DeploymentId) -> Result<i64>;
}

/// PostgreSQL implementation.
#[derive(Debug, Clone)]
pub struct PgOutboxStore {
    pool: PgPool,
}

/// The insert of one row, as [`SQL_INSERT`] and [`SQL_INSERT_ANSWERING`] share it.
macro_rules! outbox_insert {
    () => {
        "INSERT INTO outbox_entry \
     (entry_id, deployment_id, instance_id, body, content_type, destination, \
      headers_json, required, mode, outbox_key, cloud_event_json, auth_ref_json, \
      created_at, next_attempt_at, attempt_count, last_diagnostic_json, traceparent, \
      labels_json, node_id) \
     VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17, $18, \
      $19)"
    };
}

const SQL_INSERT: &str = outbox_insert!();

/// [`SQL_INSERT`], answering with the id of the writing transaction.
const SQL_INSERT_ANSWERING: &str =
    concat!(outbox_insert!(), " RETURNING pg_current_xact_id()::text");

const SQL_CLAIM_DUE: &str = "SELECT entry_id, deployment_id, instance_id, body, content_type, \
      destination, headers_json, required, mode, outbox_key, cloud_event_json, auth_ref_json, \
      created_at, next_attempt_at, attempt_count, last_diagnostic_json, traceparent, labels_json, \
      node_id \
     FROM outbox_entry \
     WHERE deployment_id = $1 AND NOT poisoned AND next_attempt_at <= $2 \
     ORDER BY next_attempt_at, created_at \
     LIMIT $3 \
     FOR UPDATE SKIP LOCKED";

/// The channel-call `<q:retry>` WITHDRAWAL: delete every row the named node emitted for this
/// instance — pending AND poisoned alike. Runs inside the backoff-park step transaction. The
/// deliberate exception to "the outbox never deletes undelivered rows": a superseded request
/// delivered late would race the re-drive's fresh emission into a double-submit, and one
/// poisoned later would mis-fire a failure against the live attempt. The durable record of the
/// failure lives in the snapshot marker and the poison incident, not in this row.
const SQL_WITHDRAW_FOR_NODE: &str = "DELETE FROM outbox_entry \
     WHERE deployment_id = $1 AND instance_id = $2 AND node_id = $3";

/// The poison-wake evidence read: does a TERMINALLY POISONED row exist for this exact
/// (instance, node)? The engine refuses to fail a parked channel-call on the in-process
/// notification alone — the durable row is the fact.
const SQL_POISONED_EXISTS: &str = "SELECT COUNT(*) FROM outbox_entry \
     WHERE deployment_id = $1 AND instance_id = $2 AND node_id = $3 AND poisoned";

const SQL_DELETE: &str = "DELETE FROM outbox_entry WHERE deployment_id = $1 AND entry_id = $2";

/// [`SQL_CLAIM_DUE`] past the entries the caller already has in flight, LEASING what it claims.
///
/// The row locks of a claim end when its transaction commits, which is before the rows are
/// delivered. Without a lease a second replica's claim would find a row another replica is still
/// delivering due and deliver it again. So the claim moves each claimed row's `next_attempt_at` to
/// the lease end (`$5`): no other claim returns the row until then, the claiming process renews the
/// lease while the row is in flight ([`PgOutboxStore::renew_claims`]), and a process that dies
/// holding it lets the lease lapse — any replica then delivers the row (at-least-once, as before).
/// Deferral, requeue and poison all overwrite or end the lease; delivery deletes the row.
///
/// The original due time is returned as `next_attempt_at` (`due.due_at`), so the claimed entry
/// reads as it was enqueued. `RETURNING` has no order: the caller sorts by (due, created).
const SQL_CLAIM_DUE_EXCLUDING: &str = "WITH due AS ( \
       SELECT entry_id, next_attempt_at AS due_at FROM outbox_entry \
       WHERE deployment_id = $1 AND NOT poisoned AND next_attempt_at <= $2 \
         AND NOT (entry_id = ANY($4)) \
       ORDER BY next_attempt_at, created_at \
       LIMIT $3 \
       FOR UPDATE SKIP LOCKED) \
     UPDATE outbox_entry o SET next_attempt_at = $5 \
     FROM due \
     WHERE o.deployment_id = $1 AND o.entry_id = due.entry_id \
     RETURNING o.entry_id, o.deployment_id, o.instance_id, o.body, o.content_type, \
      o.destination, o.headers_json, o.required, o.mode, o.outbox_key, o.cloud_event_json, \
      o.auth_ref_json, o.created_at, due.due_at AS next_attempt_at, o.attempt_count, \
      o.last_diagnostic_json, o.traceparent, o.labels_json, o.node_id";

/// Extend the lease of rows this process still has in flight (see [`SQL_CLAIM_DUE_EXCLUDING`]).
/// Only ever moves a due time LATER: a row whose due time is already past the new lease end (a
/// deferral with a long backoff) keeps it.
///
/// It never waits for a row lock. The rows are locked in `entry_id` order, and a row another
/// transaction holds is SKIPPED: the only holders of an in-flight row are the transactions that
/// end its lease on purpose (the delete of a delivered row, a deferral, a requeue, a poison, a
/// withdrawal) or another replica's claim of a lease that has already lapsed. Waiting for any of
/// them would only renew a row that is about to stop needing it, and that wait was where the
/// renewal spent seconds under load, and, locking in a different order than a concurrent batch
/// delete, where the two deadlocked.
///
/// The update then names the locked rows by an id array computed once (an init plan), not by a
/// join. (A plain `UPDATE … WHERE entry_id = ANY($2)` waits for every row lock it meets and takes
/// them in plan order; against the batch delete of delivered rows that was a deadlock.) The outbox is a queue: its size swings from empty to tens of thousands of rows between two
/// autovacuum analyses, and a self-join planned on an "empty table" estimate rescans the whole
/// table once per row (seconds, measured). Against the array the worst plan is one scan per
/// statement. (Not by `ctid`: a row updated after the statement's snapshot has a tuple id the
/// snapshot cannot see, so a `ctid` match would silently miss it — measured as redeliveries.)
const SQL_RENEW_CLAIMS: &str = "UPDATE outbox_entry SET next_attempt_at = $3 \
     WHERE entry_id = ANY(ARRAY( \
       SELECT entry_id FROM outbox_entry \
       WHERE deployment_id = $1 AND entry_id = ANY($2) AND NOT poisoned \
         AND next_attempt_at < $3 \
       ORDER BY entry_id \
       FOR UPDATE SKIP LOCKED))";

/// Make entries due at `$3` that are still exactly as inserted: due at the time named for each in
/// `$4` (parallel to the ids in `$2`) and never attempted. A row a claim has since leased (its due
/// time moved to the lease end), deferred, poisoned or deleted no longer matches and is left alone.
const SQL_MAKE_DUE_IF_UNCLAIMED: &str = "UPDATE outbox_entry o SET next_attempt_at = $3 \
     FROM UNNEST($2::uuid[], $4::timestamptz[]) AS h(entry_id, due_at) \
     WHERE o.deployment_id = $1 AND o.entry_id = h.entry_id \
       AND o.next_attempt_at = h.due_at AND o.attempt_count = 0 AND NOT o.poisoned";

/// The batched delete of delivered entries (one transaction for a burst of deliveries). It may
/// wait for a row lock, but only ever behind a statement that does not wait in turn (a lease
/// renewal skips locked rows, a deferral or poison touches one row), so it cannot be part of a
/// deadlock with them.
const SQL_DELETE_MANY: &str =
    "DELETE FROM outbox_entry WHERE deployment_id = $1 AND entry_id = ANY($2)";

/// The most ids one lease-renewal statement names. Each chunk is its own short transaction, so a
/// renewal of thousands of in-flight rows never holds thousands of row locks at once.
const RENEW_CHUNK: usize = 1024;

const SQL_DEFER: &str = "UPDATE outbox_entry SET next_attempt_at = $1, \
      attempt_count = attempt_count + 1, last_diagnostic_json = $2 \
     WHERE deployment_id = $3 AND entry_id = $4";

/// Put an entry back WITHOUT counting an attempt (a pooled request waiting for a slot).
const SQL_REQUEUE: &str = "UPDATE outbox_entry SET next_attempt_at = $1, \
      last_diagnostic_json = $2 \
     WHERE deployment_id = $3 AND entry_id = $4";

const SQL_POISON: &str = "UPDATE outbox_entry SET poisoned = TRUE, last_diagnostic_json = $1 \
     WHERE deployment_id = $2 AND entry_id = $3";

const SQL_COUNT_PENDING: &str =
    "SELECT COUNT(*) FROM outbox_entry WHERE deployment_id = $1 AND NOT poisoned";

/// [`SQL_COUNT_PENDING`] narrowed to one instance — the admin instance-migration read. Migration
/// does NOT move outbox rows (they were minted by the source deployment's channel bindings and are
/// dispatched against them), so this count exists to REPORT that fact rather than to act on it.
const SQL_COUNT_PENDING_FOR_INSTANCE: &str = "SELECT COUNT(*) FROM outbox_entry \
     WHERE deployment_id = $1 AND instance_id = $2 AND NOT poisoned";

fn headers_json(map: &BTreeMap<String, String>) -> String {
    serde_json::to_string(map).unwrap_or_else(|_| "{}".to_owned())
}

fn parse_headers(json: &str) -> BTreeMap<String, String> {
    serde_json::from_str(json).unwrap_or_default()
}

impl PgOutboxStore {
    /// Wraps a connection pool.
    pub fn new(pool: PgPool) -> Self {
        Self { pool }
    }

    /// INSERT on a caller-supplied connection (the transactional-step building block).
    pub async fn enqueue_in(conn: &mut PgConnection, entry: &OutboxEntry) -> Result<()> {
        Self::insert_query(SQL_INSERT, entry)
            .execute(conn)
            .await
            .map_err(PersistenceError::db("outbox enqueue"))?;
        Ok(())
    }

    /// [`Self::enqueue_in`], answering with the id of the transaction that wrote the row, in the
    /// same statement. A caller whose `COMMIT` gets no answer asks the database about that id.
    pub async fn enqueue_answering_in(
        conn: &mut PgConnection,
        entry: &OutboxEntry,
    ) -> Result<String> {
        let row = Self::insert_query(SQL_INSERT_ANSWERING, entry)
            .fetch_one(conn)
            .await
            .map_err(PersistenceError::db("outbox enqueue"))?;
        row.try_get(0)
            .map_err(PersistenceError::db("outbox enqueue transaction id"))
    }

    /// `sql` (an insert of [`outbox_insert`]) with the columns of `entry` bound.
    fn insert_query<'q>(
        sql: &'q str,
        entry: &'q OutboxEntry,
    ) -> sqlx::query::Query<'q, sqlx::Postgres, sqlx::postgres::PgArguments> {
        sqlx::query(sql)
            .bind(entry.entry_id)
            .bind(entry.deployment.as_str())
            .bind(entry.instance_id)
            .bind(entry.body.get())
            .bind(entry.content_type.as_deref())
            .bind(&entry.destination)
            .bind(headers_json(&entry.headers))
            .bind(entry.required)
            .bind(entry.mode.as_str())
            .bind(&entry.outbox_key)
            .bind(entry.cloud_event_json.as_deref())
            .bind(entry.auth_ref_json.as_deref())
            .bind(entry.created_at)
            .bind(entry.next_attempt_at)
            .bind(entry.attempt_count)
            .bind(entry.last_diagnostic_json.as_deref())
            .bind(entry.traceparent.as_deref())
            .bind(headers_json(&entry.labels))
            .bind(entry.node_id.as_deref())
    }

    /// [`SQL_WITHDRAW_FOR_NODE`] on a caller-supplied connection (the backoff-park step
    /// building block). Returns the number of rows withdrawn.
    pub async fn withdraw_for_node_in(
        conn: &mut PgConnection,
        deployment: &DeploymentId,
        instance_id: Uuid,
        node_id: &str,
    ) -> Result<u64> {
        let result = sqlx::query(SQL_WITHDRAW_FOR_NODE)
            .bind(deployment.as_str())
            .bind(instance_id)
            .bind(node_id)
            .execute(conn)
            .await
            .map_err(PersistenceError::db("outbox withdrawForNode"))?;
        Ok(result.rows_affected())
    }

    /// [`SQL_POISONED_EXISTS`] through the deployment-scoped path (RLS-safe like every read
    /// here).
    pub async fn poisoned_exists_for_node(
        &self,
        deployment: &DeploymentId,
        instance_id: Uuid,
        node_id: &str,
    ) -> Result<bool> {
        let mut tx = begin_deployment_tx(&self.pool, deployment).await?;
        let count: i64 = sqlx::query_scalar(SQL_POISONED_EXISTS)
            .bind(deployment.as_str())
            .bind(instance_id)
            .bind(node_id)
            .fetch_one(&mut *tx)
            .await
            .map_err(PersistenceError::db("outbox poisonedExistsForNode"))?;
        tx.commit()
            .await
            .map_err(PersistenceError::db("outbox poisonedExistsForNode commit"))?;
        Ok(count > 0)
    }

    /// How many non-terminal outbox rows one INSTANCE still has pending under `deployment` —
    /// read through the deployment-scoped path like every other count here, so an enforcing RLS
    /// posture cannot turn it into a silent zero.
    pub async fn count_pending_for_instance(
        &self,
        deployment: &DeploymentId,
        instance_id: Uuid,
    ) -> Result<i64> {
        let mut tx = crate::scope::begin_deployment_tx(&self.pool, deployment).await?;
        let count: i64 = sqlx::query_scalar(SQL_COUNT_PENDING_FOR_INSTANCE)
            .bind(deployment.as_str())
            .bind(instance_id)
            .fetch_one(&mut *tx)
            .await
            .map_err(PersistenceError::db("outbox countPendingForInstance"))?;
        tx.commit().await.map_err(PersistenceError::db(
            "outbox countPendingForInstance commit",
        ))?;
        Ok(count)
    }

    /// Put an entry back due at `new_due_at` WITHOUT incrementing `attempt_count` — nothing
    /// was sent (a request on a pooled channel waiting for a slot). Records the diagnostic so the
    /// wait is visible. A missing row is a no-op.
    pub async fn requeue(
        &self,
        deployment: &DeploymentId,
        entry_id: Uuid,
        new_due_at: OffsetDateTime,
        new_diagnostic_json: Option<&str>,
    ) -> Result<()> {
        let mut tx = begin_deployment_tx(&self.pool, deployment).await?;
        sqlx::query(SQL_REQUEUE)
            .bind(new_due_at)
            .bind(new_diagnostic_json)
            .bind(deployment.as_str())
            .bind(entry_id)
            .execute(&mut *tx)
            .await
            .map_err(PersistenceError::db("outbox requeue"))?;
        tx.commit()
            .await
            .map_err(PersistenceError::db("outbox requeue commit"))
    }

    /// [`OutboxStore::claim_due`] that skips `exclude` — the entries the caller already has in
    /// flight — and LEASES every row it returns until `lease_until`: no claim (on any replica)
    /// returns those rows again before then. Same SKIP LOCKED claim, same order (due time, then
    /// creation), same commit-before-dispatch posture. The caller keeps the lease alive with
    /// [`Self::renew_claims`] while it delivers; a crashed caller's lease simply lapses.
    pub async fn claim_due_excluding(
        &self,
        deployment: &DeploymentId,
        now: OffsetDateTime,
        max_entries: i64,
        exclude: &[Uuid],
        lease_until: OffsetDateTime,
    ) -> Result<Vec<OutboxEntry>> {
        if max_entries <= 0 {
            return Ok(Vec::new());
        }
        // The claim's commit need not wait for a WAL flush: if a crash loses it, the lease is
        // lost with it and the rows are claimable at once — a redelivery, which the outbox's
        // at-least-once contract already allows. Nothing is acknowledged on this commit.
        let mut tx =
            crate::scope::begin_deployment_tx_flush_deferred(&self.pool, deployment).await?;
        let rows = sqlx::query(SQL_CLAIM_DUE_EXCLUDING)
            .bind(deployment.as_str())
            .bind(now)
            .bind(max_entries)
            .bind(exclude)
            .bind(lease_until)
            .fetch_all(&mut *tx)
            .await
            .map_err(PersistenceError::db("outbox claimDueExcluding"))?;
        tx.commit()
            .await
            .map_err(PersistenceError::db("outbox claimDueExcluding commit"))?;
        let mut claimed = rows.iter().map(read_row).collect::<Result<Vec<_>>>()?;
        claimed.sort_by(|a, b| {
            (a.next_attempt_at, a.created_at).cmp(&(b.next_attempt_at, b.created_at))
        });
        Ok(claimed)
    }

    /// Extend to `lease_until` the lease of the rows named in `entry_ids` that are still pending
    /// (rows already delivered and deleted are simply not there). Never moves a due time earlier,
    /// never waits for a row lock (a row another transaction holds is skipped this round — see
    /// [`SQL_RENEW_CLAIMS`]), and renews at most [`RENEW_CHUNK`] rows per transaction.
    /// Returns how many rows were renewed.
    pub async fn renew_claims(
        &self,
        deployment: &DeploymentId,
        entry_ids: &[Uuid],
        lease_until: OffsetDateTime,
    ) -> Result<u64> {
        if entry_ids.is_empty() {
            return Ok(0);
        }
        let mut ids = entry_ids.to_vec();
        ids.sort_unstable();
        ids.dedup();
        let mut renewed = 0;
        for chunk in ids.chunks(RENEW_CHUNK) {
            // Flush-deferred like the claim: a renewal lost in a crash only shortens a lease.
            let mut tx =
                crate::scope::begin_deployment_tx_flush_deferred(&self.pool, deployment).await?;
            renewed += sqlx::query(SQL_RENEW_CLAIMS)
                .bind(deployment.as_str())
                .bind(chunk)
                .bind(lease_until)
                .execute(&mut *tx)
                .await
                .map_err(PersistenceError::db("outbox renewClaims"))?
                .rows_affected();
            tx.commit()
                .await
                .map_err(PersistenceError::db("outbox renewClaims commit"))?;
        }
        Ok(renewed)
    }

    /// Make the entries in `inserted` due at `now`, each only while it is still exactly as it was
    /// inserted: due at the paired time and never attempted. Used when rows committed for an
    /// in-process hand-off (and so inserted due only after the hand-off grace) could not be handed
    /// off after all: without this they would wait out the grace before any claim saw them. A row
    /// that was claimed, deferred, poisoned or deleted in the meantime is not touched, so a live
    /// claim lease is never cut short. Returns how many rows were made due.
    pub async fn make_due_if_unclaimed(
        &self,
        deployment: &DeploymentId,
        inserted: &[(Uuid, OffsetDateTime)],
        now: OffsetDateTime,
    ) -> Result<u64> {
        if inserted.is_empty() {
            return Ok(0);
        }
        let (ids, due): (Vec<Uuid>, Vec<OffsetDateTime>) = inserted.iter().copied().unzip();
        let mut tx = begin_deployment_tx(&self.pool, deployment).await?;
        let updated = sqlx::query(SQL_MAKE_DUE_IF_UNCLAIMED)
            .bind(deployment.as_str())
            .bind(&ids)
            .bind(now)
            .bind(&due)
            .execute(&mut *tx)
            .await
            .map_err(PersistenceError::db("outbox makeDueIfUnclaimed"))?
            .rows_affected();
        tx.commit()
            .await
            .map_err(PersistenceError::db("outbox makeDueIfUnclaimed commit"))?;
        Ok(updated)
    }

    /// Deletes several delivered entries in ONE transaction; missing rows are no-ops.
    pub async fn delete_many(&self, deployment: &DeploymentId, entry_ids: &[Uuid]) -> Result<u64> {
        if entry_ids.is_empty() {
            return Ok(0);
        }
        // The delete of rows already DELIVERED commits without waiting for its WAL flush: if a
        // crash loses it, the rows are delivered again — the at-least-once delivery the outbox
        // has always had (a failed delete redelivers the same way), absorbed by the receiver's
        // idempotency key. Nothing is acknowledged on the strength of this commit.
        let mut tx =
            crate::scope::begin_deployment_tx_flush_deferred(&self.pool, deployment).await?;
        let deleted = sqlx::query(SQL_DELETE_MANY)
            .bind(deployment.as_str())
            .bind(entry_ids)
            .execute(&mut *tx)
            .await
            .map_err(PersistenceError::db("outbox deleteMany"))?
            .rows_affected();
        tx.commit()
            .await
            .map_err(PersistenceError::db("outbox deleteMany commit"))?;
        Ok(deleted)
    }

    /// SKIP LOCKED claim on a caller-supplied transaction connection. Rows stay locked until
    /// the caller's transaction ends — this is what the concurrent-claim tests hold open.
    pub async fn claim_due_in(
        conn: &mut PgConnection,
        deployment: &DeploymentId,
        now: OffsetDateTime,
        max_entries: i64,
    ) -> Result<Vec<OutboxEntry>> {
        if max_entries <= 0 {
            return Ok(Vec::new());
        }
        let rows = sqlx::query(SQL_CLAIM_DUE)
            .bind(deployment.as_str())
            .bind(now)
            .bind(max_entries)
            .fetch_all(conn)
            .await
            .map_err(PersistenceError::db("outbox claimDue"))?;
        rows.iter().map(read_row).collect()
    }
}

fn read_row(row: &sqlx::postgres::PgRow) -> Result<OutboxEntry> {
    fn e(source: sqlx::Error) -> PersistenceError {
        PersistenceError::Database {
            operation: "outbox read row",
            source,
        }
    }
    let deployment_raw: String = row.try_get("deployment_id").map_err(e)?;
    let mode_raw: String = row.try_get("mode").map_err(e)?;
    let headers_raw: String = row.try_get("headers_json").map_err(e)?;
    let labels_raw: String = row.try_get("labels_json").map_err(e)?;
    Ok(OutboxEntry {
        deployment: DeploymentId::new(deployment_raw)?,
        entry_id: row.try_get("entry_id").map_err(e)?,
        instance_id: row.try_get("instance_id").map_err(e)?,
        node_id: row.try_get("node_id").map_err(e)?,
        body: row.try_get::<Vec<u8>, _>("body").map_err(e)?.into(),
        content_type: row.try_get("content_type").map_err(e)?,
        destination: row.try_get("destination").map_err(e)?,
        headers: parse_headers(&headers_raw),
        required: row.try_get("required").map_err(e)?,
        mode: ReplyMode::parse(&mode_raw)?,
        outbox_key: row.try_get("outbox_key").map_err(e)?,
        cloud_event_json: row.try_get("cloud_event_json").map_err(e)?,
        auth_ref_json: row.try_get("auth_ref_json").map_err(e)?,
        labels: parse_headers(&labels_raw),
        created_at: row.try_get("created_at").map_err(e)?,
        next_attempt_at: row.try_get("next_attempt_at").map_err(e)?,
        attempt_count: row.try_get("attempt_count").map_err(e)?,
        last_diagnostic_json: row.try_get("last_diagnostic_json").map_err(e)?,
        traceparent: row.try_get("traceparent").map_err(e)?,
    })
}

impl OutboxStore for PgOutboxStore {
    async fn enqueue(&self, entry: &OutboxEntry) -> Result<()> {
        let mut tx = begin_deployment_tx(&self.pool, &entry.deployment).await?;
        Self::enqueue_in(&mut tx, entry).await?;
        tx.commit()
            .await
            .map_err(PersistenceError::db("outbox enqueue commit"))
    }

    async fn claim_due(
        &self,
        deployment: &DeploymentId,
        now: OffsetDateTime,
        max_entries: i64,
    ) -> Result<Vec<OutboxEntry>> {
        let mut tx = begin_deployment_tx(&self.pool, deployment).await?;
        let claimed = Self::claim_due_in(&mut tx, deployment, now, max_entries).await?;
        tx.commit()
            .await
            .map_err(PersistenceError::db("outbox claimDue commit"))?;
        Ok(claimed)
    }

    async fn delete(&self, deployment: &DeploymentId, entry_id: Uuid) -> Result<()> {
        let mut tx = begin_deployment_tx(&self.pool, deployment).await?;
        sqlx::query(SQL_DELETE)
            .bind(deployment.as_str())
            .bind(entry_id)
            .execute(&mut *tx)
            .await
            .map_err(PersistenceError::db("outbox delete"))?;
        tx.commit()
            .await
            .map_err(PersistenceError::db("outbox delete commit"))
    }

    async fn defer(
        &self,
        deployment: &DeploymentId,
        entry_id: Uuid,
        new_due_at: OffsetDateTime,
        new_diagnostic_json: Option<&str>,
    ) -> Result<()> {
        let mut tx = begin_deployment_tx(&self.pool, deployment).await?;
        sqlx::query(SQL_DEFER)
            .bind(new_due_at)
            .bind(new_diagnostic_json)
            .bind(deployment.as_str())
            .bind(entry_id)
            .execute(&mut *tx)
            .await
            .map_err(PersistenceError::db("outbox defer"))?;
        tx.commit()
            .await
            .map_err(PersistenceError::db("outbox defer commit"))
    }

    async fn mark_poisoned(
        &self,
        deployment: &DeploymentId,
        entry_id: Uuid,
        new_diagnostic_json: Option<&str>,
    ) -> Result<()> {
        let mut tx = begin_deployment_tx(&self.pool, deployment).await?;
        sqlx::query(SQL_POISON)
            .bind(new_diagnostic_json)
            .bind(deployment.as_str())
            .bind(entry_id)
            .execute(&mut *tx)
            .await
            .map_err(PersistenceError::db("outbox markPoisoned"))?;
        tx.commit()
            .await
            .map_err(PersistenceError::db("outbox markPoisoned commit"))
    }

    async fn count_pending_for_deployment(&self, deployment: &DeploymentId) -> Result<i64> {
        let mut tx = begin_deployment_tx(&self.pool, deployment).await?;
        let count: i64 = sqlx::query_scalar(SQL_COUNT_PENDING)
            .bind(deployment.as_str())
            .fetch_one(&mut *tx)
            .await
            .map_err(PersistenceError::db("outbox countPending"))?;
        tx.commit()
            .await
            .map_err(PersistenceError::db("outbox countPending commit"))?;
        Ok(count)
    }
}
