//! The hand-over of audit records (`audit_hand_over`, V1601 and V1602): a step writes the records of a pass
//! as one row in its own transaction, and a shipper for each audit store reads the rows in order,
//! gives them to the store and deletes them. A row exists exactly if its step committed.
//!
//! [`PgAuditHandOverStore::insert_in`] runs on the step's connection, in the step's transaction,
//! which names its deployment. Everything else reads over deployments: each such transaction says
//! so (`sutra.audit_hand_over`), and the policy `audit_hand_over_ship` (V1602) admits it. The
//! role needs its rights on the two tables only; [`PgAuditHandOverStore::usable`] says whether the
//! pool has them.

use std::collections::BTreeMap;

use sqlx::{PgConnection, PgPool, Postgres, Row, Transaction};
use time::OffsetDateTime;
use uuid::Uuid;

use crate::{DeploymentId, PersistenceError, Result};

const SQL_INSERT: &str = "INSERT INTO audit_hand_over \
     (sink, deployment_id, instance_id, record_count, byte_count, records) \
     SELECT sink, deployment_id, instance_id, record_count, byte_count, records \
     FROM unnest($1::text[], $2::text[], $3::uuid[], $4::int4[], $5::int4[], $6::text[]) \
     WITH ORDINALITY AS r(sink, deployment_id, instance_id, record_count, byte_count, records, o) \
     ORDER BY o";

const SQL_TABLES: &str = "SELECT to_regclass('audit_hand_over') IS NOT NULL \
     AND to_regclass('audit_hand_over_state') IS NOT NULL";

/// The grants the role lacks, as `<right> on <table>`. One privilege each: a list in one call
/// answers true when the role has any of them.
const SQL_RIGHTS: &str = "SELECT p || ' on ' || t FROM (VALUES \
     (1, 'SELECT', 'audit_hand_over'), (2, 'INSERT', 'audit_hand_over'), \
     (3, 'DELETE', 'audit_hand_over'), (4, 'SELECT', 'audit_hand_over_state'), \
     (5, 'INSERT', 'audit_hand_over_state'), (6, 'UPDATE', 'audit_hand_over_state')) \
     AS needed(o, p, t) WHERE NOT has_table_privilege(t, p) ORDER BY o";

/// Row security hides rows from a shipper where it binds the role and no policy admits it.
const SQL_HIDDEN: &str = "SELECT row_security_active('audit_hand_over') AND NOT EXISTS \
     (SELECT 1 FROM pg_policy WHERE polrelid = to_regclass('audit_hand_over') \
        AND polname = 'audit_hand_over_ship')";

/// The size of a table needs no right to it, so a role that cannot see the rows can still tell
/// that there is none.
const SQL_SIGHT: &str = "SELECT CASE \
     WHEN t IS NULL THEN 'empty' \
     WHEN s IS NOT NULL AND has_table_privilege(t, 'SELECT') \
          AND has_table_privilege(s, 'SELECT') \
          AND (NOT row_security_active(t) OR EXISTS (SELECT 1 FROM pg_policy \
                 WHERE polrelid = t AND polname = 'audit_hand_over_ship')) THEN 'seen' \
     WHEN pg_relation_size(t) = 0 THEN 'empty' \
     ELSE 'hidden' END \
     FROM (SELECT to_regclass('audit_hand_over') AS t, \
                  to_regclass('audit_hand_over_state') AS s) AS named";

const SQL_OPEN: &str = "INSERT INTO audit_hand_over_state (sink) \
     SELECT unnest($1::text[]) ON CONFLICT (sink) DO NOTHING";

const SQL_STATE: &str = "SELECT sink, source, last_reference, last_id \
     FROM audit_hand_over_state ORDER BY sink";

const SQL_BEGIN_TAKE: &str = "BEGIN; SET LOCAL synchronous_commit = off; \
     SET LOCAL idle_in_transaction_session_timeout = '60s'; \
     SET LOCAL sutra.audit_hand_over = 'all'";

/// The transaction of a read over deployments. The setting ends with it, so a connection goes
/// back to the pool without it.
const SQL_BEGIN_OVER_DEPLOYMENTS: &str = "BEGIN READ ONLY; SET LOCAL sutra.audit_hand_over = 'all'";

const SQL_LOCK: &str =
    "SELECT pg_try_advisory_xact_lock(hashtextextended('audit_hand_over:' || $1, 0))";

/// The oldest rows within the bounds: a row is taken while what precedes it is under them, so the
/// first one always is.
///
/// The table is named once, behind the floor. Joining the chosen ids to it again would add a scan
/// without a floor, which the planner may answer from the whole index of the store, every dead row
/// in it: the table is nearly always empty when it is analysed, so every join order costs the same.
const SQL_TAKE: &str = "WITH head AS (\
       SELECT id, byte_count, record_count, records FROM audit_hand_over \
       WHERE sink = $1 AND id >= $6 AND id <> ALL($5) ORDER BY id LIMIT $2), \
     run AS (\
       SELECT id, records, sum(byte_count) OVER w - byte_count AS bytes_before, \
              sum(record_count) OVER w - record_count AS records_before \
       FROM head WINDOW w AS (ORDER BY id)) \
     SELECT id, records FROM run WHERE bytes_before < $3 AND records_before < $4 ORDER BY id";

const SQL_TAKE_ONLY: &str = "SELECT id, records FROM audit_hand_over \
     WHERE sink = $1 AND id = ANY($2) AND id <> ALL($3) ORDER BY id";

const SQL_SHIPPED: &str =
    "WITH gone AS (DELETE FROM audit_hand_over WHERE sink = $1 AND id = ANY($2)) \
     UPDATE audit_hand_over_state SET last_reference = $3, last_id = $4, shipped_at = now() \
     WHERE sink = $1";

const SQL_WAITS_FOR: &str = "SELECT EXISTS (SELECT 1 FROM audit_hand_over \
     WHERE instance_id = ANY($1) AND sink = ANY($2))";

const SQL_NEWEST: &str = "SELECT id FROM audit_hand_over WHERE sink = $1 ORDER BY id DESC LIMIT 1";

const SQL_WAITS_THROUGH: &str = "SELECT EXISTS (SELECT 1 FROM audit_hand_over \
     WHERE sink = $1 AND id <= $2 AND id <> ALL($3))";

const SQL_BACKLOG: &str = "SELECT sink, count(*), sum(byte_count)::int8, min(handed_at) \
     FROM audit_hand_over GROUP BY sink";

/// The statement [`PgAuditHandOverStore::take`] reads a batch with (`$1` store, `$2` rows, `$3`
/// bytes, `$4` records, `$5` ids left out, `$6` floor), for tests that check its plan.
#[doc(hidden)]
pub fn audit_hand_over_take_sql() -> &'static str {
    SQL_TAKE
}

/// The mark of a record made while redaction was off. It is the last member of its line, so the
/// end of the line tells: a value inside a record cannot end it this way.
const CLEAR_LINE_END: &str = ",\"redactionOff\":true}";

/// The records of one pass for one store, as a step hands them over.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HandOverRow {
    pub sink: String,
    pub deployment: DeploymentId,
    pub instance_id: Uuid,
    pub record_count: i32,
    /// One spool line a record, each ending in `\n`.
    pub records: String,
}

/// A row that waits to be shipped.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WaitingRow {
    pub id: i64,
    pub records: String,
}

/// What waits for one store.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HandOverBacklog {
    pub rows: i64,
    pub bytes: i64,
    pub oldest: Option<OffsetDateTime>,
}

/// What a batch may hold. The first row is always taken.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct HandOverBatch {
    pub rows: i64,
    pub records: i64,
    pub bytes: i64,
}

/// Which rows a take asks for.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct HandOverAsk {
    /// Read from this id on.
    pub floor: i64,
    /// The rows of a batch to be repeated. The floor and the bounds do not apply to them.
    pub only: Option<Vec<i64>>,
    /// Rows that could not be read.
    pub except: Vec<i64>,
}

/// How far the shipping of one store is.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HandOverState {
    pub sink: String,
    /// Names the stream of these records where a store tells streams apart.
    pub source: Uuid,
    pub last_reference: Option<String>,
    pub last_id: i64,
}

/// Whether the hand-over tables can be used through a pool.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum HandOverUse {
    Usable,
    NoTable,
    /// Every grant that is missing, as `INSERT on audit_hand_over`: of `SELECT`, `INSERT`,
    /// `DELETE` on `audit_hand_over` and `SELECT`, `INSERT`, `UPDATE` on `audit_hand_over_state`.
    NoRight(Vec<String>),
    /// Row-level security binds the role and the table has no policy that admits a shipper
    /// (V1602), so a shipper would not see the rows.
    HiddenRows,
}

/// What a caller that waits for rows can conclude through a pool.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HandOverSight {
    /// It sees every row.
    Seen,
    /// No row can be there: the table does not exist, or has never been written since it was
    /// last emptied by a vacuum.
    Empty,
    /// Rows may be there and the role cannot see them: it lacks `SELECT`, or row-level security
    /// binds it and the table has no policy that admits a shipper (V1602).
    Hidden,
}

/// Rows taken for one batch. Dropping it changes nothing: they are read again.
#[derive(Debug)]
pub struct HandOverTake {
    pub rows: Vec<WaitingRow>,
    /// Holds the lock of the store.
    tx: Transaction<'static, Postgres>,
    sink: String,
}

impl HandOverTake {
    /// The store has them: delete them, note the last one's reference, commit.
    pub async fn delete(mut self, last_reference: &str) -> Result<()> {
        let Some(last_id) = self.rows.last().map(|row| row.id) else {
            return Ok(());
        };
        let ids: Vec<i64> = self.rows.iter().map(|row| row.id).collect();
        sqlx::query(SQL_SHIPPED)
            .bind(&self.sink)
            .bind(ids)
            .bind(last_reference)
            .bind(last_id)
            .execute(&mut *self.tx)
            .await
            .map_err(PersistenceError::db("audit_hand_over delete"))?;
        self.tx
            .commit()
            .await
            .map_err(PersistenceError::db("audit_hand_over commit"))
    }
}

/// The hand-over tables of an engine database.
#[derive(Debug, Clone)]
pub struct PgAuditHandOverStore {
    pool: PgPool,
}

impl PgAuditHandOverStore {
    /// Wraps a pool of the engine database.
    pub fn new(pool: PgPool) -> Self {
        Self { pool }
    }

    /// Whether both tables exist, the role has the rights on them and sees their rows.
    pub async fn usable(&self) -> Result<HandOverUse> {
        if !self.ask(SQL_TABLES, "audit_hand_over tables").await? {
            return Ok(HandOverUse::NoTable);
        }
        let missing: Vec<String> = sqlx::query_scalar(SQL_RIGHTS)
            .fetch_all(&self.pool)
            .await
            .map_err(PersistenceError::db("audit_hand_over rights"))?;
        if !missing.is_empty() {
            return Ok(HandOverUse::NoRight(missing));
        }
        if self.ask(SQL_HIDDEN, "audit_hand_over row security").await? {
            return Ok(HandOverUse::HiddenRows);
        }
        Ok(HandOverUse::Usable)
    }

    /// What a wait for rows can conclude through this pool.
    pub async fn sight(&self) -> Result<HandOverSight> {
        let sight: String = sqlx::query_scalar(SQL_SIGHT)
            .fetch_one(&self.pool)
            .await
            .map_err(PersistenceError::db("audit_hand_over sight"))?;
        Ok(match sight.as_str() {
            "seen" => HandOverSight::Seen,
            "empty" => HandOverSight::Empty,
            _ => HandOverSight::Hidden,
        })
    }

    /// A transaction that reads the rows of every deployment.
    async fn begin_over_deployments(&self) -> Result<Transaction<'static, Postgres>> {
        self.pool
            .begin_with(SQL_BEGIN_OVER_DEPLOYMENTS)
            .await
            .map_err(PersistenceError::db("audit_hand_over begin"))
    }

    async fn commit(tx: Transaction<'static, Postgres>) -> Result<()> {
        tx.commit()
            .await
            .map_err(PersistenceError::db("audit_hand_over commit"))
    }

    async fn ask(&self, sql: &'static str, operation: &'static str) -> Result<bool> {
        sqlx::query_scalar(sql)
            .fetch_one(&self.pool)
            .await
            .map_err(PersistenceError::db(operation))
    }

    /// Insert `rows`, in their order, with one statement on the caller's transaction. A record
    /// made while redaction was off is refused: nothing clear goes into the engine database.
    pub async fn insert_in(conn: &mut PgConnection, rows: &[HandOverRow]) -> Result<()> {
        if rows.is_empty() {
            return Ok(());
        }
        let mut sinks = Vec::with_capacity(rows.len());
        let mut deployments = Vec::with_capacity(rows.len());
        let mut instances = Vec::with_capacity(rows.len());
        let mut record_counts = Vec::with_capacity(rows.len());
        let mut byte_counts = Vec::with_capacity(rows.len());
        let mut records = Vec::with_capacity(rows.len());
        for row in rows {
            if row
                .records
                .lines()
                .any(|line| line.ends_with(CLEAR_LINE_END))
            {
                return Err(PersistenceError::InvalidArgument(
                    "a record with redaction off is not handed over".to_owned(),
                ));
            }
            let bytes = i32::try_from(row.records.len()).map_err(|_| {
                PersistenceError::InvalidArgument("the records of a pass are too large".to_owned())
            })?;
            sinks.push(row.sink.as_str());
            deployments.push(row.deployment.as_str());
            instances.push(row.instance_id);
            record_counts.push(row.record_count);
            byte_counts.push(bytes);
            records.push(row.records.as_str());
        }
        sqlx::query(SQL_INSERT)
            .bind(sinks)
            .bind(deployments)
            .bind(instances)
            .bind(record_counts)
            .bind(byte_counts)
            .bind(records)
            .execute(conn)
            .await
            .map_err(PersistenceError::db("audit_hand_over insert"))?;
        Ok(())
    }

    /// The state row of each store of `sinks`, made where there is none.
    pub async fn open(&self, sinks: &[&str]) -> Result<Vec<HandOverState>> {
        sqlx::query(SQL_OPEN)
            .bind(sinks)
            .execute(&self.pool)
            .await
            .map_err(PersistenceError::db("audit_hand_over_state open"))?;
        let mut states = self.state().await?;
        states.retain(|state| sinks.contains(&state.sink.as_str()));
        Ok(states)
    }

    /// The state rows of all stores, by store.
    pub async fn state(&self) -> Result<Vec<HandOverState>> {
        let rows: Vec<(String, Uuid, Option<String>, i64)> = sqlx::query_as(SQL_STATE)
            .fetch_all(&self.pool)
            .await
            .map_err(PersistenceError::db("audit_hand_over_state read"))?;
        Ok(rows
            .into_iter()
            .map(|(sink, source, last_reference, last_id)| HandOverState {
                sink,
                source,
                last_reference,
                last_id,
            })
            .collect())
    }

    /// The oldest rows of `sink` from `ask.floor` on; `None` while another replica ships this
    /// store. The take holds the store's lock until it is deleted or dropped.
    pub async fn take(
        &self,
        sink: &str,
        batch: &HandOverBatch,
        ask: &HandOverAsk,
    ) -> Result<Option<HandOverTake>> {
        let mut tx = self
            .pool
            .begin_with(SQL_BEGIN_TAKE)
            .await
            .map_err(PersistenceError::db("audit_hand_over begin"))?;
        let locked: bool = sqlx::query_scalar(SQL_LOCK)
            .bind(sink)
            .fetch_one(&mut *tx)
            .await
            .map_err(PersistenceError::db("audit_hand_over lock"))?;
        if !locked {
            tx.rollback()
                .await
                .map_err(PersistenceError::db("audit_hand_over rollback"))?;
            return Ok(None);
        }
        let query = match &ask.only {
            Some(only) => sqlx::query(SQL_TAKE_ONLY)
                .bind(sink)
                .bind(only)
                .bind(&ask.except),
            None => sqlx::query(SQL_TAKE)
                .bind(sink)
                .bind(batch.rows)
                .bind(batch.bytes)
                .bind(batch.records)
                .bind(&ask.except)
                .bind(ask.floor),
        };
        let rows = query
            .fetch_all(&mut *tx)
            .await
            .map_err(PersistenceError::db("audit_hand_over take"))?
            .into_iter()
            .map(|row| {
                Ok(WaitingRow {
                    id: row.try_get("id")?,
                    records: row.try_get("records")?,
                })
            })
            .collect::<std::result::Result<Vec<_>, sqlx::Error>>()
            .map_err(PersistenceError::db("audit_hand_over decode"))?;
        Ok(Some(HandOverTake {
            rows,
            tx,
            sink: sink.to_owned(),
        }))
    }

    /// Whether a row of one of `instances` waits for one of `sinks`.
    pub async fn waits_for(&self, instances: &[Uuid], sinks: &[&str]) -> Result<bool> {
        let mut tx = self.begin_over_deployments().await?;
        let waits = sqlx::query_scalar(SQL_WAITS_FOR)
            .bind(instances)
            .bind(sinks)
            .fetch_one(&mut *tx)
            .await
            .map_err(PersistenceError::db("audit_hand_over waits for"))?;
        Self::commit(tx).await?;
        Ok(waits)
    }

    /// The id of the newest row of `sink` that waits.
    pub async fn newest(&self, sink: &str) -> Result<Option<i64>> {
        let mut tx = self.begin_over_deployments().await?;
        let newest = sqlx::query_scalar(SQL_NEWEST)
            .bind(sink)
            .fetch_optional(&mut *tx)
            .await
            .map_err(PersistenceError::db("audit_hand_over newest"))?;
        Self::commit(tx).await?;
        Ok(newest)
    }

    /// Whether a row of `sink` with an id up to `id` waits, those of `except` left out.
    pub async fn waits_through(&self, sink: &str, id: i64, except: &[i64]) -> Result<bool> {
        let mut tx = self.begin_over_deployments().await?;
        let waits = sqlx::query_scalar(SQL_WAITS_THROUGH)
            .bind(sink)
            .bind(id)
            .bind(except)
            .fetch_one(&mut *tx)
            .await
            .map_err(PersistenceError::db("audit_hand_over waits through"))?;
        Self::commit(tx).await?;
        Ok(waits)
    }

    /// What waits, by store. Reads the whole table.
    pub async fn backlog(&self) -> Result<BTreeMap<String, HandOverBacklog>> {
        let mut tx = self.begin_over_deployments().await?;
        let rows: Vec<(String, i64, i64, Option<OffsetDateTime>)> = sqlx::query_as(SQL_BACKLOG)
            .fetch_all(&mut *tx)
            .await
            .map_err(PersistenceError::db("audit_hand_over backlog"))?;
        Self::commit(tx).await?;
        Ok(rows
            .into_iter()
            .map(|(sink, rows, bytes, oldest)| {
                (
                    sink,
                    HandOverBacklog {
                        rows,
                        bytes,
                        oldest,
                    },
                )
            })
            .collect())
    }
}
