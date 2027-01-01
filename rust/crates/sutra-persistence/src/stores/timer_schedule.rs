//! Timer-start schedule store (`timer_schedule`, V804) — the durable, deployment-scoped
//! registry of "this deployment mints an instance of process P at start node N, on this
//! schedule".
//!
//! Sibling of [`crate::stores::wait_state`], deliberately NOT the same table: a `waiting_event`
//! row belongs to an INSTANCE (its `instance_id` is a NOT NULL primary-key column), and a start
//! schedule has no instance — there is nothing to start until it fires. See the V804 header for
//! the full argument.
//!
//! Ownership: the DEPLOYMENT-ACTIVATION flip writes these rows, not the executor.
//! [`PgTimerScheduleStore::arm`] upserts one row per timer start of every ACTIVE deployment, and
//! [`PgTimerScheduleStore::resolve_deployment`] retires every row of a deployment that stopped
//! being active (flipped away, drained, undeployed, or replaced in its slot by a hot-deploy).
//! Schedules follow the ACTIVE deployment and never the DRAINING tail — a drained deployment
//! must stop MINTING work even while its already-parked instances keep resuming.
//!
//! One engine starts an occurrence. [`PgTimerScheduleStore::take_due`] writes the taker's id and
//! the occurrence into the row (V806), and only the taker moves the row on, with
//! [`PgTimerScheduleStore::settle`]. The row lock of the take ends with its transaction, so the
//! mark, not the lock, is what keeps a second leader away while the start is still running.

use sqlx::{PgPool, Row};
use time::OffsetDateTime;

use crate::scope::begin_deployment_tx;
use crate::{DeploymentId, PersistenceError, Result};

/// Row status: armed and awaiting its next occurrence.
pub const SCHEDULE_STATUS_SCHEDULED: &str = "SCHEDULED";
/// Row status: retired — the deployment stopped being ACTIVE, or the repeat budget is spent.
/// Kept with a `resolved_at` stamp (audit), never deleted.
pub const SCHEDULE_STATUS_RESOLVED: &str = "RESOLVED";

/// One timer start to arm — what deployment activation knows about a schedule.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TimerScheduleArming {
    /// Archive-local process id whose start event this is.
    pub process_id: String,
    /// The `<startEvent>` id the schedule fires.
    pub node_id: String,
    /// The tenant the synthesized start dispatch binds (tenancy + quota).
    pub tenant: String,
    /// `"<tenant>/<module>/<version>"` — the namespace key of the deployment.
    pub module_key: String,
    /// `DURATION` / `DATE` / `CYCLE` — how to read [`Self::spec`].
    pub kind: String,
    /// The authored timer text, verbatim.
    pub spec: String,
    /// The first occurrence, already computed from the arming instant.
    pub next_due_at: OffsetDateTime,
    /// Fires left INCLUDING the next one; `None` = unbounded.
    pub remaining_fires: Option<i32>,
}

/// One claimed due schedule row — what the poller turns into a synthesized start dispatch.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DueTimerSchedule {
    pub process_id: String,
    pub node_id: String,
    pub tenant: String,
    pub module_key: String,
    pub kind: String,
    pub spec: String,
    pub next_due_at: OffsetDateTime,
    pub remaining_fires: Option<i32>,
}

/// A schedule row as stored — the read projection (admin listing, tests).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TimerScheduleRow {
    pub process_id: String,
    pub node_id: String,
    pub tenant: String,
    pub module_key: String,
    pub kind: String,
    pub spec: String,
    pub next_due_at: OffsetDateTime,
    pub remaining_fires: Option<i32>,
    pub status: String,
    pub resolved_at: Option<OffsetDateTime>,
}

/// PostgreSQL implementation of the timer-start schedule registry.
#[derive(Debug, Clone)]
pub struct PgTimerScheduleStore {
    pool: PgPool,
}

// Re-arming semantics, encoded in the conflict clause and worth reading carefully:
//
//   * A deployment id is a CONTENT HASH, so for a given (deployment, process, node) the kind and
//     spec can never change. Re-activating a deployment that is still armed must therefore NOT
//     disturb `next_due_at` / `remaining_fires` — an unrelated deployment's flip would otherwise
//     silently restart every other deployment's schedule on every tick.
//   * Re-activating a deployment whose rows were RESOLVED (it drained, then a rollback brought it
//     back, or its budget ran out and it is being redeployed) DOES re-arm from scratch: the row
//     goes back to SCHEDULED with the freshly-computed first occurrence.
const SQL_ARM: &str = "INSERT INTO timer_schedule \
     (deployment_id, process_id, node_id, tenant, module_key, kind, spec, next_due_at, \
      remaining_fires, status, created_at) \
     VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, 'SCHEDULED', CURRENT_TIMESTAMP) \
     ON CONFLICT (deployment_id, process_id, node_id) DO UPDATE \
     SET tenant = EXCLUDED.tenant, module_key = EXCLUDED.module_key, \
         kind = EXCLUDED.kind, spec = EXCLUDED.spec, \
         next_due_at = CASE WHEN timer_schedule.status = 'RESOLVED' \
                            THEN EXCLUDED.next_due_at ELSE timer_schedule.next_due_at END, \
         remaining_fires = CASE WHEN timer_schedule.status = 'RESOLVED' \
                                THEN EXCLUDED.remaining_fires \
                                ELSE timer_schedule.remaining_fires END, \
         status = 'SCHEDULED', resolved_at = NULL";

// A row is free when nobody has taken it, when the taker is the caller, when the mark is of an
// earlier occurrence, or when the engine that took it has ended: its lease `engine:<id>` is gone.
const SQL_TAKE_DUE: &str = "WITH due AS MATERIALIZED ( \
       SELECT s.deployment_id, s.process_id, s.node_id \
       FROM timer_schedule s \
       WHERE s.deployment_id = $1 AND s.status = 'SCHEDULED' AND s.next_due_at <= $2 \
         AND (s.taken_by IS NULL OR s.taken_by = $4 \
              OR s.taken_due_at IS DISTINCT FROM s.next_due_at \
              OR NOT EXISTS (SELECT 1 FROM lease l \
                             WHERE l.name = 'engine:' || s.taken_by AND l.expires_at > now())) \
       ORDER BY s.next_due_at \
       LIMIT $3 \
       FOR UPDATE OF s SKIP LOCKED) \
     UPDATE timer_schedule t \
     SET taken_by = $4, taken_due_at = t.next_due_at \
     FROM due \
     WHERE t.deployment_id = due.deployment_id AND t.process_id = due.process_id \
       AND t.node_id = due.node_id \
     RETURNING t.process_id, t.node_id, t.tenant, t.module_key, t.kind, t.spec, \
       t.next_due_at, t.remaining_fires";

const SQL_SETTLE_NEXT: &str = "UPDATE timer_schedule \
     SET next_due_at = $6, remaining_fires = $7, taken_by = NULL, taken_due_at = NULL \
     WHERE deployment_id = $1 AND process_id = $2 AND node_id = $3 AND status = 'SCHEDULED' \
       AND next_due_at = $4 AND taken_by = $5";

const SQL_SETTLE_END: &str = "UPDATE timer_schedule \
     SET status = 'RESOLVED', resolved_at = CURRENT_TIMESTAMP, taken_by = NULL, \
         taken_due_at = NULL \
     WHERE deployment_id = $1 AND process_id = $2 AND node_id = $3 AND status = 'SCHEDULED' \
       AND next_due_at = $4 AND taken_by = $5";

const SQL_RESOLVE_DEPLOYMENT: &str = "UPDATE timer_schedule \
     SET status = 'RESOLVED', resolved_at = CURRENT_TIMESTAMP \
     WHERE deployment_id = $1 AND status = 'SCHEDULED'";

const SQL_LIST: &str = "SELECT process_id, node_id, tenant, module_key, kind, spec, next_due_at, \
     remaining_fires, status, resolved_at \
     FROM timer_schedule WHERE deployment_id = $1 \
     ORDER BY process_id, node_id";

impl PgTimerScheduleStore {
    /// Wraps a connection pool.
    pub fn new(pool: PgPool) -> Self {
        Self { pool }
    }

    /// Arm (or re-arm) every schedule of one ACTIVE deployment in a single transaction, and
    /// RESOLVE any row of that deployment the arming set no longer names — a deployment id is a
    /// content hash so this last case is vestigial in practice, but it keeps the table honest if
    /// an id is ever reused.
    ///
    /// Idempotent by construction: an activation flip runs on every deployment change, so this
    /// is called far more often than schedules actually change.
    pub async fn arm(
        &self,
        deployment: &DeploymentId,
        schedules: &[TimerScheduleArming],
    ) -> Result<()> {
        let mut tx = begin_deployment_tx(&self.pool, deployment).await?;
        for s in schedules {
            sqlx::query(SQL_ARM)
                .bind(deployment.as_str())
                .bind(&s.process_id)
                .bind(&s.node_id)
                .bind(&s.tenant)
                .bind(&s.module_key)
                .bind(&s.kind)
                .bind(&s.spec)
                .bind(s.next_due_at)
                .bind(s.remaining_fires)
                .execute(&mut *tx)
                .await
                .map_err(PersistenceError::db("timer_schedule arm"))?;
        }
        // Anything armed for this deployment that the plan no longer declares is retired in the
        // same transaction, so "armed set" always equals "what the ACTIVE plan says".
        let mut keep = String::from(
            "UPDATE timer_schedule SET status = 'RESOLVED', resolved_at = CURRENT_TIMESTAMP \
             WHERE deployment_id = $1 AND status = 'SCHEDULED'",
        );
        for i in 0..schedules.len() {
            keep.push_str(&format!(
                " AND NOT (process_id = ${} AND node_id = ${})",
                2 + i * 2,
                3 + i * 2
            ));
        }
        let mut prune = sqlx::query(&keep).bind(deployment.as_str());
        for s in schedules {
            prune = prune.bind(&s.process_id).bind(&s.node_id);
        }
        prune
            .execute(&mut *tx)
            .await
            .map_err(PersistenceError::db("timer_schedule prune"))?;
        tx.commit()
            .await
            .map_err(PersistenceError::db("timer_schedule arm commit"))
    }

    /// RESOLVE every armed schedule of a deployment — the flip-away / retire / undeploy /
    /// hot-deploy-handoff step. Returns how many rows stopped being armed.
    pub async fn resolve_deployment(&self, deployment: &DeploymentId) -> Result<u64> {
        let mut tx = begin_deployment_tx(&self.pool, deployment).await?;
        let done = sqlx::query(SQL_RESOLVE_DEPLOYMENT)
            .bind(deployment.as_str())
            .execute(&mut *tx)
            .await
            .map_err(PersistenceError::db("timer_schedule resolveDeployment"))?
            .rows_affected();
        tx.commit().await.map_err(PersistenceError::db(
            "timer_schedule resolveDeployment commit",
        ))?;
        Ok(done)
    }

    /// Take up to `max_entries` DUE schedule rows for the engine `holder`, in one statement: the
    /// rows are marked with the holder and the occurrence, earliest first. A row another engine
    /// has taken for its present occurrence is not given out while that engine runs, which it
    /// says with the lease `engine:<holder>`.
    ///
    /// One engine starts an occurrence, whoever leads and however long the start takes, for as
    /// long as that engine runs. Firing is at least once after a crash: where the taker dies
    /// before [`Self::settle`], the occurrence is taken and started again once its lease has
    /// ended. A schedule mints work, so there is nothing to deduplicate against. An engine that
    /// holds no lease has its rows taken by another at once.
    pub async fn take_due(
        &self,
        deployment: &DeploymentId,
        now: OffsetDateTime,
        max_entries: i64,
        holder: &str,
    ) -> Result<Vec<DueTimerSchedule>> {
        if max_entries <= 0 {
            return Ok(Vec::new());
        }
        let mut tx = begin_deployment_tx(&self.pool, deployment).await?;
        let rows = sqlx::query(SQL_TAKE_DUE)
            .bind(deployment.as_str())
            .bind(now)
            .bind(max_entries)
            .bind(holder)
            .fetch_all(&mut *tx)
            .await
            .map_err(PersistenceError::db("timer_schedule takeDue"))?;
        tx.commit()
            .await
            .map_err(PersistenceError::db("timer_schedule takeDue commit"))?;
        fn e(source: sqlx::Error) -> PersistenceError {
            PersistenceError::Database {
                operation: "timer_schedule read due row",
                source,
            }
        }
        let mut due = rows
            .iter()
            .map(|row| {
                Ok(DueTimerSchedule {
                    process_id: row.try_get("process_id").map_err(e)?,
                    node_id: row.try_get("node_id").map_err(e)?,
                    tenant: row.try_get("tenant").map_err(e)?,
                    module_key: row.try_get("module_key").map_err(e)?,
                    kind: row.try_get("kind").map_err(e)?,
                    spec: row.try_get("spec").map_err(e)?,
                    next_due_at: row.try_get("next_due_at").map_err(e)?,
                    remaining_fires: row.try_get("remaining_fires").map_err(e)?,
                })
            })
            .collect::<Result<Vec<_>>>()?;
        // `RETURNING` keeps no order; the starts go earliest first.
        due.sort_by_key(|row| row.next_due_at);
        Ok(due)
    }

    /// Move the row of a taken occurrence on, and clear its mark: to `next` (the next due time
    /// and the fires left) for a repeating cycle that still has budget, or to RESOLVED for
    /// `None`. Returns `false`, with nothing written, when the occurrence is no longer the
    /// holder's: another engine has taken it over, or the row was retired or moved on.
    pub async fn settle(
        &self,
        deployment: &DeploymentId,
        taken: &DueTimerSchedule,
        holder: &str,
        next: Option<(OffsetDateTime, Option<i32>)>,
    ) -> Result<bool> {
        let mut tx = begin_deployment_tx(&self.pool, deployment).await?;
        let sql = match next {
            Some(_) => SQL_SETTLE_NEXT,
            None => SQL_SETTLE_END,
        };
        let mut query = sqlx::query(sql)
            .bind(deployment.as_str())
            .bind(&taken.process_id)
            .bind(&taken.node_id)
            .bind(taken.next_due_at)
            .bind(holder);
        if let Some((next_due_at, remaining_fires)) = next {
            query = query.bind(next_due_at).bind(remaining_fires);
        }
        let written = query
            .execute(&mut *tx)
            .await
            .map_err(PersistenceError::db("timer_schedule settle"))?
            .rows_affected();
        tx.commit()
            .await
            .map_err(PersistenceError::db("timer_schedule settle commit"))?;
        Ok(written == 1)
    }

    /// Every schedule row of a deployment (both statuses), ordered by `(process, node)`.
    pub async fn list(&self, deployment: &DeploymentId) -> Result<Vec<TimerScheduleRow>> {
        let mut tx = begin_deployment_tx(&self.pool, deployment).await?;
        let rows = sqlx::query(SQL_LIST)
            .bind(deployment.as_str())
            .fetch_all(&mut *tx)
            .await
            .map_err(PersistenceError::db("timer_schedule list"))?;
        tx.commit()
            .await
            .map_err(PersistenceError::db("timer_schedule list commit"))?;
        fn e(source: sqlx::Error) -> PersistenceError {
            PersistenceError::Database {
                operation: "timer_schedule read row",
                source,
            }
        }
        rows.iter()
            .map(|row| {
                Ok(TimerScheduleRow {
                    process_id: row.try_get("process_id").map_err(e)?,
                    node_id: row.try_get("node_id").map_err(e)?,
                    tenant: row.try_get("tenant").map_err(e)?,
                    module_key: row.try_get("module_key").map_err(e)?,
                    kind: row.try_get("kind").map_err(e)?,
                    spec: row.try_get("spec").map_err(e)?,
                    next_due_at: row.try_get("next_due_at").map_err(e)?,
                    remaining_fires: row.try_get("remaining_fires").map_err(e)?,
                    status: row.try_get("status").map_err(e)?,
                    resolved_at: row.try_get("resolved_at").map_err(e)?,
                })
            })
            .collect()
    }
}
