//! The acts on audit rows that go over engines and deployments: a subject erasure, the counts of
//! what an engine does not show, and the adoption and removal of rows.
//!
//! [`PgAuditEventStore`](super::PgAuditEventStore) reaches the rows of its own engine only, and the
//! policy of the audit database holds every other session to that. [`PgAuditAcrossStore`] is the one
//! type that lifts it, with a setting of its transaction, and it offers the calls below and nothing
//! else. The settings protect from mistakes of an engine, not from a person who has a login to the
//! database and writes SQL.

use std::time::Duration;

use sqlx::{PgConnection, PgPool, Postgres, Transaction};
use time::OffsetDateTime;
use uuid::Uuid;

use super::audit_event::{
    failure_code_only, sql_list_media_for_instance, ClearRecordRange, MEDIA_PAYLOAD_PREDICATE,
};
use crate::scope::AuditOwner;
use crate::{DeploymentId, PersistenceError, Result};

/// The setting of a transaction that reads and writes over engines and deployments.
pub(crate) const AUDIT_ACROSS_SETTING: &str = "sutra.audit_across";

/// How long after the last write of an engine that names no engine the rows without one are not
/// taken: such an engine writes at least every few minutes while it does anything.
pub const AUDIT_OLDER_WRITER_WINDOW: Duration = Duration::from_secs(2 * 60 * 60);

/// An engine not seen for this long is taken to be gone.
pub const AUDIT_ENGINE_GONE_AFTER: Duration = Duration::from_secs(30 * 24 * 60 * 60);

/// An engine seen within this time is taken to be running: its rows are not adopted.
pub const AUDIT_ENGINE_IN_USE: Duration = Duration::from_secs(60 * 60);

/// Acts on audit rows over engines and deployments.
#[derive(Debug, Clone)]
pub struct PgAuditAcrossStore {
    pool: PgPool,
    owner: AuditOwner,
    former: Vec<AuditOwner>,
}

/// The one report of an adoption that is being written: a transaction that holds a lock of the audit
/// database, so that no second leader of this engine reads the entry before the report is noted. A
/// value dropped without [`reported`](Self::reported) gives the lock back and notes nothing.
///
/// The entry is read in this transaction: a pool of one connection has no second one to read with.
#[derive(Debug)]
pub struct AdoptionReport {
    tx: Transaction<'static, Postgres>,
    owner: AuditOwner,
}

impl AdoptionReport {
    /// This engine's entry on the list of engines, as it is under the lock.
    pub async fn entry(&mut self) -> Result<Option<EngineEntry>> {
        let own = self.owner.key();
        Ok(engines_in(&mut self.tx)
            .await?
            .into_iter()
            .find(|entry| entry.engine == own))
    }

    /// This engine's rows older than `retention`: what its age retention will delete.
    pub async fn own_rows_past(&mut self, retention: Duration) -> Result<u64> {
        own_rows_past_in(&mut self.tx, self.owner, retention).await
    }

    /// The adopted rows up to the count `upto` have been reported; gives the lock back.
    pub async fn reported(mut self, upto: u64) -> Result<()> {
        adoption_reported_in(&mut self.tx, self.owner, upto).await?;
        PgAuditAcrossStore::commit(self.tx).await
    }
}

async fn engines_in(conn: &mut PgConnection) -> Result<Vec<EngineEntry>> {
    type Columns = (
        i64,
        String,
        OffsetDateTime,
        Option<OffsetDateTime>,
        Option<OffsetDateTime>,
        i64,
        i64,
        Vec<String>,
        Option<OffsetDateTime>,
        Option<OffsetDateTime>,
    );
    let rows: Vec<Columns> = sqlx::query_as(SQL_ENGINES)
        .fetch_all(conn)
        .await
        .map_err(db("audit_engine entries"))?;
    Ok(rows
        .into_iter()
        .map(
            |(
                engine,
                engine_database,
                last_seen_at,
                settled_at,
                adoption_done_at,
                adopted_rows,
                adopted_rows_reported,
                adopted_deployments,
                adopted_oldest,
                adopted_newest,
            )| EngineEntry {
                engine,
                engine_database,
                last_seen_at,
                settled_at,
                adoption_done_at,
                adopted_rows: count(adopted_rows),
                adopted_rows_reported: count(adopted_rows_reported),
                adopted_deployments,
                adopted_oldest,
                adopted_newest,
            },
        )
        .collect())
}

async fn own_rows_past_in(
    conn: &mut PgConnection,
    owner: AuditOwner,
    retention: Duration,
) -> Result<u64> {
    let past: i64 = sqlx::query_scalar(SQL_OWN_ROWS_PAST)
        .bind(owner.key())
        .bind(retention.as_secs_f64())
        .fetch_one(conn)
        .await
        .map_err(db("audit_event own rows past retention"))?;
    Ok(count(past))
}

async fn adoption_reported_in(conn: &mut PgConnection, owner: AuditOwner, upto: u64) -> Result<()> {
    sqlx::query("SELECT audit_adoption_reported($1, $2)")
        .bind(owner.key())
        .bind(i64::try_from(upto).unwrap_or(i64::MAX))
        .execute(conn)
        .await
        .map_err(db("audit_engine adoption reported"))?;
    Ok(())
}

/// The rows of one instance that the history of this engine leaves out.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct RowsElsewhere {
    pub without_engine: u64,
    pub other_engines: u64,
}

/// What an erasure emptied, by whose rows they were.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct EmptiedRows {
    pub own: u64,
    pub without_engine: u64,
    pub former: u64,
}

/// The rows of one instance under an engine an erasure does not reach.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OtherEngineRows {
    pub engine: i64,
    pub engine_database: Option<String>,
    pub last_seen_at: Option<OffsetDateTime>,
    pub rows: u64,
}

/// What one engine of the deployment list has in the audit database.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EngineRows {
    pub engine: i64,
    pub engine_database: Option<String>,
    pub last_seen_at: Option<OffsetDateTime>,
    pub deployments: u64,
    pub rows: u64,
    pub capped: bool,
    pub oldest: Option<OffsetDateTime>,
}

/// An engine that has entered its name.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EngineEntry {
    pub engine: i64,
    pub engine_database: String,
    pub last_seen_at: OffsetDateTime,
    pub settled_at: Option<OffsetDateTime>,
    pub adoption_done_at: Option<OffsetDateTime>,
    pub adopted_rows: u64,
    pub adopted_rows_reported: u64,
    pub adopted_deployments: Vec<String>,
    pub adopted_oldest: Option<OffsetDateTime>,
    pub adopted_newest: Option<OffsetDateTime>,
}

/// The rows of one engine (0: without an engine) that a route acts on.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EngineRange {
    pub engine: i64,
    pub deployment: Option<DeploymentId>,
    pub before: Option<OffsetDateTime>,
}

/// The rows of a range, counted.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct RangeCount {
    pub rows: u64,
    pub deployments: u64,
    pub media_pending: u64,
    pub past_retention: u64,
}

/// What a range still holds: rows other than media events still pending, and the count of those.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct RangeLeft {
    pub rows: bool,
    pub media_pending: u64,
}

/// What one batch of a route did.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RouteStep {
    /// The engine was seen, or an older version wrote, at that time; nothing was changed.
    InUse(OffsetDateTime),
    Changed {
        rows: u64,
        deployments: Vec<String>,
    },
}

/// Why rows without an engine may not be taken now.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AdoptionRefusal {
    OlderWriter {
        login: String,
        client: String,
        last_written_at: OffsetDateTime,
        free_at: OffsetDateTime,
    },
    EngineNotSettled {
        engine_database: String,
        last_seen_at: OffsetDateTime,
    },
}

/// What one batch of the adoption did.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AdoptionStep {
    Refused(Vec<AdoptionRefusal>),
    /// `Adopted(0)`: other transactions hold all rows that are left; ask again.
    Adopted(u64),
    NothingLeft,
}

/// The lock of an instance's journal in a deployment: the key the inserts take, so that an erasure
/// and an insert of the instance run one after the other.
const SQL_LOCK_JOURNAL: &str = "SELECT pg_advisory_xact_lock(\
     hashtextextended('audit_event:' || $1 || ':' || $2::uuid::text, 0))";

/// Mark an instance as erased for the engines `$2`: later rows of it under one of them are emptied
/// as they are written.
const SQL_MARK_ERASED: &str = "SELECT audit_mark_erased($1, $2)";

/// Subject erasure of one instance's rows of the engines `$3`: the captured payload is emptied, a
/// failure's text is cut to its code, and a row written in clear is stamped as removed. What was
/// masked stays listed.
const SQL_REDACT_INSTANCE_PAYLOADS: &str = concat!(
    "UPDATE audit_event SET payload_json = '{}', \
         diagnostic_json = CASE WHEN event_type = 'INSTANCE_FAILED' AND diagnostic_json IS NOT NULL \
                                THEN ",
    failure_code_only!(),
    " ELSE diagnostic_json END, \
         point_key = NULL, fields_json = NULL, correlation_json = NULL, \
         clear_erased_at = CASE WHEN redaction_off THEN COALESCE(clear_erased_at, now()) \
                                ELSE clear_erased_at END \
     WHERE deployment_id = $1 AND instance_id = $2 AND engine = ANY($3) \
       AND (payload_json <> '{}' \
            OR (event_type = 'INSTANCE_FAILED' AND diagnostic_json <> ",
    failure_code_only!(),
    ") \
            OR (redaction_off AND clear_erased_at IS NULL) \
            OR point_key IS NOT NULL OR fields_json IS NOT NULL OR correlation_json IS NOT NULL) \
     RETURNING engine"
);

const SQL_AMEND_PAYLOAD: &str = "UPDATE audit_event SET payload_json = $3 \
     WHERE deployment_id = $1 AND id = $2 AND engine = ANY($4)";

const SQL_DEPLOYMENTS_OF: &str = "SELECT DISTINCT d.deployment_id::text FROM audit_deployment d \
     WHERE EXISTS (SELECT 1 FROM audit_event a WHERE a.deployment_id = d.deployment_id \
                     AND a.instance_id = $1 AND a.engine = ANY($2)) \
     ORDER BY 1";

const SQL_ROWS_ELSEWHERE: &str = "SELECT COUNT(*) FILTER (WHERE a.engine = 0), \
            COUNT(*) FILTER (WHERE a.engine <> 0) \
       FROM audit_event a \
      WHERE a.deployment_id IN (SELECT deployment_id FROM audit_deployment) \
        AND a.instance_id = $1 AND a.engine <> $2";

const SQL_ROWS_OF_OTHER_ENGINES: &str =
    "SELECT a.engine, e.engine_database::text, e.last_seen_at, COUNT(*) \
       FROM audit_event a LEFT JOIN audit_engines() e ON e.engine = a.engine \
      WHERE a.deployment_id IN (SELECT deployment_id FROM audit_deployment) \
        AND a.instance_id = $1 AND NOT (a.engine = ANY($2)) \
      GROUP BY 1, 2, 3 ORDER BY 1";

/// The deployments whose rows without an engine this engine may take: those it has on the list
/// itself (`$1`: its key and those of its former names), and those no other engine has.
const SQL_ADOPTABLE_DEPLOYMENTS: &str = "SELECT deployment_id::text FROM audit_deployment \
      GROUP BY deployment_id \
     HAVING bool_or(engine = ANY($1)) OR NOT bool_or(engine <> 0 AND NOT (engine = ANY($1))) \
      ORDER BY 1";

/// Up to `$3` rows without an engine of the deployments `$2` become engine `$1`'s; rows another
/// transaction holds are left for a later batch.
const SQL_ADOPT_UNOWNED: &str = "UPDATE audit_event SET engine = $1 WHERE id = ANY(ARRAY( \
       SELECT id FROM audit_event WHERE deployment_id = ANY($2) AND engine = 0 \
        LIMIT $3 FOR UPDATE SKIP LOCKED)) \
     RETURNING deployment_id::text, instance_id, at";

const SQL_ADOPT_FORMER: &str = "UPDATE audit_event SET engine = $1 WHERE id = ANY(ARRAY( \
       SELECT id FROM audit_event \
        WHERE deployment_id IN (SELECT deployment_id FROM audit_deployment WHERE engine = $2) \
          AND engine = $2 \
        LIMIT $3 FOR UPDATE SKIP LOCKED)) \
     RETURNING deployment_id::text, instance_id";

/// Gives engine `$2` a mark for each of the instances `$1` that has one for engine `$3`.
const SQL_CARRY_MARKS: &str = "SELECT audit_mark_erased(t.id, ARRAY[$2::bigint]) \
     FROM unnest($1::uuid[]) AS t(id) WHERE audit_is_erased(t.id, $3)";

/// The instances of `$1` that have a mark for engine `$2` and no row of it left.
const SQL_MARKS_WITHOUT_ROWS: &str = "SELECT t.id FROM unnest($1::uuid[]) AS t(id) \
      WHERE audit_is_erased(t.id, $2) \
        AND NOT EXISTS (SELECT 1 FROM audit_event a \
              WHERE a.deployment_id IN (SELECT deployment_id FROM audit_deployment) \
                AND a.instance_id = t.id AND a.engine = $2)";

/// The rows of engine `$1`, in the deployment `$2` when given, older than `$3` when given.
macro_rules! rows_of_range {
    () => {
        "FROM audit_event \
          WHERE deployment_id IN (SELECT deployment_id FROM audit_deployment) AND engine = $1 \
            AND ($2::text IS NULL OR deployment_id = $2) AND ($3::timestamptz IS NULL OR at < $3)"
    };
}

const SQL_CLEAR_RECORDS_ELSEWHERE: &str = "SELECT COUNT(*) FILTER (WHERE a.engine = 0), \
            COUNT(*) FILTER (WHERE a.engine <> 0) \
       FROM audit_event a \
      WHERE a.deployment_id IN (SELECT deployment_id FROM audit_deployment) \
        AND a.engine <> $1 AND a.redaction_off AND a.clear_erased_at IS NULL \
        AND ($2::text IS NULL OR a.deployment_id = $2) \
        AND ($3::timestamptz IS NULL OR a.at >= $3) AND ($4::timestamptz IS NULL OR a.at <= $4)";

const SQL_ENGINES: &str = "SELECT engine, engine_database::text, last_seen_at, settled_at, \
            adoption_done_at, adopted_rows, adopted_rows_reported, adopted_deployments, \
            adopted_oldest, adopted_newest \
       FROM audit_engines() ORDER BY engine";

const SQL_SEEN_WITHIN: &str = "SELECT last_seen_at FROM audit_engines() \
      WHERE engine = $1 AND last_seen_at > now() - make_interval(secs => $2)";

const SQL_OLDER_WRITER_WITHIN: &str = "SELECT MAX(last_written_at) FROM audit_older_writers($1)";

const SQL_OWN_ROWS_PAST: &str = "SELECT COUNT(*) FROM audit_event \
      WHERE deployment_id IN (SELECT deployment_id FROM audit_deployment WHERE engine = $1) \
        AND engine = $1 AND at < now() - make_interval(secs => $2)";

const SQL_FORGET_ENTRIES: &str = "DELETE FROM audit_deployment d \
      WHERE d.engine = $1 AND ($2::text IS NULL OR d.deployment_id = $2) \
        AND NOT EXISTS (SELECT 1 FROM audit_event a \
              WHERE a.deployment_id = d.deployment_id AND a.engine = $1)";

fn count(n: i64) -> u64 {
    u64::try_from(n).unwrap_or(0)
}

fn db(what: &'static str) -> impl FnOnce(sqlx::Error) -> PersistenceError {
    PersistenceError::db(what)
}

/// The statements over engines that name an instance, with the name of each, for tests that check
/// their plans. The parameters are those of the statement in place.
#[doc(hidden)]
pub fn audit_across_instance_statements_sql() -> Vec<(&'static str, String)> {
    vec![
        ("erasure", SQL_REDACT_INSTANCE_PAYLOADS.to_owned()),
        ("deployments of an instance", SQL_DEPLOYMENTS_OF.to_owned()),
        ("rows elsewhere", SQL_ROWS_ELSEWHERE.to_owned()),
        (
            "rows of other engines",
            SQL_ROWS_OF_OTHER_ENGINES.to_owned(),
        ),
        ("marks without rows", SQL_MARKS_WITHOUT_ROWS.to_owned()),
    ]
}

/// The two statements of an adoption batch, with the name of each, for tests that check their
/// plans. The parameters are those of the statement in place.
#[doc(hidden)]
pub fn audit_adoption_statements_sql() -> Vec<(&'static str, String)> {
    vec![
        ("rows without an engine", SQL_ADOPT_UNOWNED.to_owned()),
        ("rows of a former engine", SQL_ADOPT_FORMER.to_owned()),
    ]
}

impl PgAuditAcrossStore {
    /// `former`: the keys of the names the engine database had before.
    pub fn new(pool: PgPool, owner: AuditOwner, former: Vec<AuditOwner>) -> Self {
        Self {
            pool,
            owner,
            former,
        }
    }

    /// The keys of this engine: its own and those of its former names.
    fn of_this_engine(&self) -> Vec<i64> {
        std::iter::once(self.owner)
            .chain(self.former.iter().copied())
            .map(AuditOwner::key)
            .collect()
    }

    /// The owners whose rows an erasure reaches: this engine's and rows without an engine.
    fn reach(&self) -> Vec<i64> {
        let mut reach = self.of_this_engine();
        reach.push(0);
        reach
    }

    async fn begin(&self) -> Result<Transaction<'static, Postgres>> {
        self.pool
            .begin_with(format!(
                "BEGIN; SELECT set_config('{AUDIT_ACROSS_SETTING}', 'on', true), \
                 set_config('sutra.audit_engine', '{}', true)",
                self.owner.key()
            ))
            .await
            .map_err(db("begin audit transaction over engines"))
    }

    async fn commit(tx: Transaction<'static, Postgres>) -> Result<()> {
        tx.commit()
            .await
            .map_err(db("commit audit transaction over engines"))
    }

    /// The listed deployments with a row of the instance in reach, in id order.
    pub async fn deployments_of(&self, instance: Uuid) -> Result<Vec<DeploymentId>> {
        let mut tx = self.begin().await?;
        let ids: Vec<String> = sqlx::query_scalar(SQL_DEPLOYMENTS_OF)
            .bind(instance)
            .bind(self.reach())
            .fetch_all(&mut *tx)
            .await
            .map_err(db("audit_event deployments of an instance"))?;
        Self::commit(tx).await?;
        Ok(ids
            .into_iter()
            .filter_map(|id| DeploymentId::new(id).ok())
            .collect())
    }

    /// How many rows of the instance are not this engine's.
    pub async fn rows_elsewhere(&self, instance: Uuid) -> Result<RowsElsewhere> {
        let mut tx = self.begin().await?;
        let (without_engine, other_engines): (i64, i64) = sqlx::query_as(SQL_ROWS_ELSEWHERE)
            .bind(instance)
            .bind(self.owner.key())
            .fetch_one(&mut *tx)
            .await
            .map_err(db("audit_event rows elsewhere"))?;
        Self::commit(tx).await?;
        Ok(RowsElsewhere {
            without_engine: u64::try_from(without_engine).unwrap_or(0),
            other_engines: u64::try_from(other_engines).unwrap_or(0),
        })
    }

    /// The rows of the instance that are not in reach, by engine.
    pub async fn rows_of_other_engines(&self, instance: Uuid) -> Result<Vec<OtherEngineRows>> {
        let mut tx = self.begin().await?;
        let rows: Vec<(i64, Option<String>, Option<OffsetDateTime>, i64)> =
            sqlx::query_as(SQL_ROWS_OF_OTHER_ENGINES)
                .bind(instance)
                .bind(self.reach())
                .fetch_all(&mut *tx)
                .await
                .map_err(db("audit_event rows of other engines"))?;
        Self::commit(tx).await?;
        Ok(rows
            .into_iter()
            .map(
                |(engine, engine_database, last_seen_at, rows)| OtherEngineRows {
                    engine,
                    engine_database,
                    last_seen_at,
                    rows: u64::try_from(rows).unwrap_or(0),
                },
            )
            .collect())
    }

    /// The not-yet-erased media payloads of one instance in reach, as `(row id, payload)`.
    pub async fn list_media_for_instance(
        &self,
        deployment: &DeploymentId,
        instance: Uuid,
    ) -> Result<Vec<(i64, String)>> {
        let mut tx = self.begin().await?;
        let rows: Vec<(i64, String)> = sqlx::query_as(&sql_list_media_for_instance())
            .bind(deployment.as_str())
            .bind(instance)
            .bind(self.reach())
            .fetch_all(&mut *tx)
            .await
            .map_err(db("audit_event list media for instance"))?;
        Self::commit(tx).await?;
        Ok(rows)
    }

    /// Subject erasure of one instance in one deployment, in one transaction: the instance's
    /// journal lock, the mark for every owner in reach, then the captured values of the rows in
    /// reach are emptied and `amended`'s rows set to their media-erasure payloads. The rows and
    /// their audit metadata stay. A row of the instance written later under one of those owners is
    /// emptied as it is written. A role that may not set the mark gets an error and nothing is
    /// erased. Rows of other engines are not touched.
    pub async fn redact_instance(
        &self,
        deployment: &DeploymentId,
        instance: Uuid,
        amended: &[(i64, String)],
    ) -> Result<EmptiedRows> {
        let mut tx = self.begin().await?;
        sqlx::query(SQL_LOCK_JOURNAL)
            .bind(deployment.as_str())
            .bind(instance)
            .execute(&mut *tx)
            .await
            .map_err(db("audit_event lock journal"))?;
        sqlx::query(SQL_MARK_ERASED)
            .bind(instance)
            .bind(self.reach())
            .execute(&mut *tx)
            .await
            .map_err(db("audit_event mark erased"))?;
        let owners: Vec<i64> = sqlx::query_scalar(SQL_REDACT_INSTANCE_PAYLOADS)
            .bind(deployment.as_str())
            .bind(instance)
            .bind(self.reach())
            .fetch_all(&mut *tx)
            .await
            .map_err(db("audit_event redact instance payloads"))?;
        for (row_id, payload) in amended {
            sqlx::query(SQL_AMEND_PAYLOAD)
                .bind(deployment.as_str())
                .bind(row_id)
                .bind(payload)
                .bind(self.reach())
                .execute(&mut *tx)
                .await
                .map_err(db("audit_event amend payload"))?;
        }
        Self::commit(tx).await?;
        let mut emptied = EmptiedRows::default();
        for owner in owners {
            if owner == self.owner.key() {
                emptied.own += 1;
            } else if owner == 0 {
                emptied.without_engine += 1;
            } else {
                emptied.former += 1;
            }
        }
        Ok(emptied)
    }

    /// Whether the deployment has rows without an engine.
    pub async fn has_rows_without_engine(&self, deployment: &DeploymentId) -> Result<bool> {
        let mut tx = self.begin().await?;
        let has: bool = sqlx::query_scalar(
            "SELECT EXISTS (SELECT 1 FROM audit_event WHERE deployment_id = $1 AND engine = 0)",
        )
        .bind(deployment.as_str())
        .fetch_one(&mut *tx)
        .await
        .map_err(db("audit_event rows without an engine"))?;
        Self::commit(tx).await?;
        Ok(has)
    }

    /// What each engine of the deployment list holds, rows counted up to `cap`.
    pub async fn rows_by_engine(&self, cap: u64) -> Result<Vec<EngineRows>> {
        type Columns = (
            i64,
            Option<String>,
            Option<OffsetDateTime>,
            i64,
            i64,
            bool,
            Option<OffsetDateTime>,
        );
        let rows: Vec<Columns> = sqlx::query_as("SELECT * FROM audit_rows_by_engine($1)")
            .bind(i64::try_from(cap).unwrap_or(i64::MAX - 1))
            .fetch_all(&self.pool)
            .await
            .map_err(db("audit_event rows by engine"))?;
        Ok(rows
            .into_iter()
            .map(
                |(engine, engine_database, last_seen_at, deployments, rows, capped, oldest)| {
                    EngineRows {
                        engine,
                        engine_database,
                        last_seen_at,
                        deployments: u64::try_from(deployments).unwrap_or(0),
                        rows: u64::try_from(rows).unwrap_or(0),
                        capped,
                        oldest,
                    }
                },
            )
            .collect())
    }

    /// Why rows without an engine may not be taken now; empty when they may.
    pub async fn adoption_refusals(&self) -> Result<Vec<AdoptionRefusal>> {
        let mut tx = self.begin().await?;
        let refusals = self.refusals_in(&mut tx).await?;
        Self::commit(tx).await?;
        Ok(refusals)
    }

    async fn refusals_in(&self, conn: &mut PgConnection) -> Result<Vec<AdoptionRefusal>> {
        let writers: Vec<(String, String, OffsetDateTime)> =
            sqlx::query_as("SELECT * FROM audit_older_writers($1)")
                .bind(AUDIT_OLDER_WRITER_WINDOW.as_secs_f64())
                .fetch_all(&mut *conn)
                .await
                .map_err(db("audit_older_writer list"))?;
        let unsettled: Vec<(String, OffsetDateTime)> = sqlx::query_as(
            "SELECT engine_database::text, last_seen_at FROM audit_engines() \
              WHERE settled_at IS NULL AND NOT (engine = ANY($1)) \
                AND last_seen_at > now() - make_interval(secs => $2) ORDER BY 1",
        )
        .bind(self.of_this_engine())
        .bind(AUDIT_ENGINE_GONE_AFTER.as_secs_f64())
        .fetch_all(&mut *conn)
        .await
        .map_err(db("audit_engine list"))?;
        let writers = writers.into_iter().map(|(login, client, last_written_at)| {
            AdoptionRefusal::OlderWriter {
                login,
                client,
                last_written_at,
                free_at: last_written_at + AUDIT_OLDER_WRITER_WINDOW,
            }
        });
        let unsettled = unsettled
            .into_iter()
            .map(
                |(engine_database, last_seen_at)| AdoptionRefusal::EngineNotSettled {
                    engine_database,
                    last_seen_at,
                },
            );
        Ok(writers.chain(unsettled).collect())
    }

    /// Lists rows that changed their owner under this engine, and gives it the marks of the former
    /// owner's erasures.
    async fn take_over(
        &self,
        conn: &mut PgConnection,
        taken: &[(String, Option<Uuid>)],
        from: i64,
    ) -> Result<()> {
        let mut deployments: Vec<&str> = taken.iter().map(|(d, _)| d.as_str()).collect();
        deployments.sort_unstable();
        deployments.dedup();
        sqlx::query("SELECT audit_touch_deployments($1, $2)")
            .bind(deployments)
            .bind(self.owner.key())
            .execute(&mut *conn)
            .await
            .map_err(db("audit_deployment touch"))?;
        let instances = instances_of(taken);
        sqlx::query(SQL_CARRY_MARKS)
            .bind(instances)
            .bind(self.owner.key())
            .bind(from)
            .execute(&mut *conn)
            .await
            .map_err(db("audit_erasure take over"))?;
        Ok(())
    }

    /// One batch of the adoption of rows without an engine, with the refusals asked again in its
    /// transaction. When no row is left, the adoption is noted as done on the engine's entry and the
    /// list entries without an engine of those deployments go.
    pub async fn adopt_unowned_batch(&self, limit: i64) -> Result<AdoptionStep> {
        let mut tx = self.begin().await?;
        let refusals = self.refusals_in(&mut tx).await?;
        if !refusals.is_empty() {
            return Ok(AdoptionStep::Refused(refusals));
        }
        let deployments: Vec<String> = sqlx::query_scalar(SQL_ADOPTABLE_DEPLOYMENTS)
            .bind(self.of_this_engine())
            .fetch_all(&mut *tx)
            .await
            .map_err(db("audit_deployment adoptable"))?;
        let rows: Vec<(String, Option<Uuid>, OffsetDateTime)> = sqlx::query_as(SQL_ADOPT_UNOWNED)
            .bind(self.owner.key())
            .bind(&deployments)
            .bind(limit)
            .fetch_all(&mut *tx)
            .await
            .map_err(db("audit_event adopt rows without an engine"))?;
        let count = rows.len() as u64;
        let oldest = rows.iter().map(|(_, _, at)| *at).min();
        let newest = rows.iter().map(|(_, _, at)| *at).max();
        let taken: Vec<(String, Option<Uuid>)> = rows
            .into_iter()
            .map(|(deployment, instance, _)| (deployment, instance))
            .collect();
        let done = if count > 0 {
            self.take_over(&mut tx, &taken, 0).await?;
            false
        } else {
            let left: bool = sqlx::query_scalar(
                "SELECT EXISTS (SELECT 1 FROM audit_event \
                   WHERE deployment_id = ANY($1) AND engine = 0)",
            )
            .bind(&deployments)
            .fetch_one(&mut *tx)
            .await
            .map_err(db("audit_event rows without an engine"))?;
            !left
        };
        sqlx::query("SELECT audit_adoption_step($1, $2, $3, $4, $5, $6)")
            .bind(self.owner.key())
            .bind(i64::try_from(count).unwrap_or(i64::MAX))
            .bind(deployments_in(&taken))
            .bind(oldest)
            .bind(newest)
            .bind(done)
            .execute(&mut *tx)
            .await
            .map_err(db("audit_engine adoption step"))?;
        if done {
            sqlx::query(
                "DELETE FROM audit_deployment WHERE engine = 0 AND deployment_id = ANY($1)",
            )
            .bind(&deployments)
            .execute(&mut *tx)
            .await
            .map_err(db("audit_deployment forget entries without an engine"))?;
        }
        Self::commit(tx).await?;
        Ok(if done {
            AdoptionStep::NothingLeft
        } else {
            AdoptionStep::Adopted(count)
        })
    }

    /// One batch of the adoption of the rows of `from`; rows another transaction holds are skipped.
    /// Nothing is changed while `from` was seen within [`AUDIT_ENGINE_IN_USE`].
    pub async fn adopt_former_batch(&self, from: AuditOwner, limit: i64) -> Result<RouteStep> {
        if from == self.owner {
            return Err(PersistenceError::InvalidArgument(
                "an engine's own rows cannot be adopted by it".to_owned(),
            ));
        }
        let mut tx = self.begin().await?;
        if let Some(seen) = in_use(&mut tx, from.key(), AUDIT_ENGINE_IN_USE).await? {
            return Ok(RouteStep::InUse(seen));
        }
        let taken: Vec<(String, Option<Uuid>)> = sqlx::query_as(SQL_ADOPT_FORMER)
            .bind(self.owner.key())
            .bind(from.key())
            .bind(limit)
            .fetch_all(&mut *tx)
            .await
            .map_err(db("audit_event adopt former rows"))?;
        if !taken.is_empty() {
            self.take_over(&mut tx, &taken, from.key()).await?;
        }
        Self::commit(tx).await?;
        Ok(changed(&taken))
    }

    /// One batch of the removal of the rows of a range, and of the marks of the instances that have
    /// no row of that engine left. A media event whose object is not erased yet stays. Nothing is
    /// changed while the engine was seen within [`AUDIT_ENGINE_GONE_AFTER`], or, for rows without
    /// an engine, an older version wrote within it.
    pub async fn remove_batch(&self, range: &EngineRange, limit: i64) -> Result<RouteStep> {
        if range.engine == self.owner.key() {
            return Err(PersistenceError::InvalidArgument(
                "an engine's own rows are not removed by this call".to_owned(),
            ));
        }
        let deployments = if range.deployment.is_some() {
            "deployment_id = $1"
        } else {
            "$1::text IS NULL AND deployment_id IN (SELECT deployment_id FROM audit_deployment)"
        };
        let statement = format!(
            "DELETE FROM audit_event WHERE id IN ( \
               SELECT id FROM audit_event \
                WHERE {deployments} AND engine = $2 \
                  AND ($3::timestamptz IS NULL OR at < $3) AND NOT ({MEDIA_PAYLOAD_PREDICATE}) \
                LIMIT $4 FOR UPDATE SKIP LOCKED) \
             RETURNING deployment_id::text, instance_id"
        );
        let mut tx = self.begin().await?;
        let used = if range.engine == 0 {
            older_writer_in(&mut tx, AUDIT_ENGINE_GONE_AFTER).await?
        } else {
            in_use(&mut tx, range.engine, AUDIT_ENGINE_GONE_AFTER).await?
        };
        if let Some(seen) = used {
            return Ok(RouteStep::InUse(seen));
        }
        let removed: Vec<(String, Option<Uuid>)> = sqlx::query_as(&statement)
            .bind(range.deployment.as_ref().map(DeploymentId::as_str))
            .bind(range.engine)
            .bind(range.before)
            .bind(limit)
            .fetch_all(&mut *tx)
            .await
            .map_err(db("audit_event remove rows"))?;
        let marked: Vec<Uuid> = sqlx::query_scalar(SQL_MARKS_WITHOUT_ROWS)
            .bind(instances_of(&removed))
            .bind(range.engine)
            .fetch_all(&mut *tx)
            .await
            .map_err(db("audit_erasure marks without rows"))?;
        if !marked.is_empty() {
            sqlx::query("SELECT audit_remove_marks($1, $2)")
                .bind(marked)
                .bind(range.engine)
                .execute(&mut *tx)
                .await
                .map_err(db("audit_erasure remove marks"))?;
        }
        Self::commit(tx).await?;
        Ok(changed(&removed))
    }

    /// Every deployment on the list, once, whatever its owner, in id order.
    pub async fn listed_deployments(&self) -> Result<Vec<DeploymentId>> {
        let mut tx = self.begin().await?;
        let ids: Vec<String> = sqlx::query_scalar(
            "SELECT DISTINCT deployment_id::text FROM audit_deployment ORDER BY 1",
        )
        .fetch_all(&mut *tx)
        .await
        .map_err(db("audit_deployment listed"))?;
        Self::commit(tx).await?;
        Ok(ids
            .into_iter()
            .filter_map(|id| DeploymentId::new(id).ok())
            .collect())
    }

    /// The clear records not emptied yet that are not this engine's.
    pub async fn clear_records_elsewhere(
        &self,
        deployment: Option<&DeploymentId>,
        range: &ClearRecordRange,
    ) -> Result<RowsElsewhere> {
        let mut tx = self.begin().await?;
        let (without_engine, other_engines): (i64, i64) =
            sqlx::query_as(SQL_CLEAR_RECORDS_ELSEWHERE)
                .bind(self.owner.key())
                .bind(deployment.map(DeploymentId::as_str))
                .bind(range.from)
                .bind(range.to)
                .fetch_one(&mut *tx)
                .await
                .map_err(db("audit_event clear records elsewhere"))?;
        Self::commit(tx).await?;
        Ok(RowsElsewhere {
            without_engine: count(without_engine),
            other_engines: count(other_engines),
        })
    }

    /// The engines that have entered their name, by key.
    pub async fn engines(&self) -> Result<Vec<EngineEntry>> {
        let mut tx = self.begin().await?;
        let entries = engines_in(&mut tx).await?;
        Self::commit(tx).await?;
        Ok(entries)
    }

    /// When an older version last wrote, if that was within `within`.
    pub async fn older_writer_within(&self, within: Duration) -> Result<Option<OffsetDateTime>> {
        let mut tx = self.begin().await?;
        let last = older_writer_in(&mut tx, within).await?;
        Self::commit(tx).await?;
        Ok(last)
    }

    /// Lets the adoption of rows without an engine run again; the counts stay.
    pub async fn reopen_adoption(&self) -> Result<()> {
        let mut tx = self.begin().await?;
        sqlx::query("SELECT audit_adoption_reopen($1)")
            .bind(self.owner.key())
            .execute(&mut *tx)
            .await
            .map_err(db("audit_engine adoption reopen"))?;
        Self::commit(tx).await
    }

    /// The adopted rows up to the count `upto` have been reported.
    pub async fn adoption_reported(&self, upto: u64) -> Result<()> {
        let mut tx = self.begin().await?;
        adoption_reported_in(&mut tx, self.owner, upto).await?;
        Self::commit(tx).await
    }

    /// Begins the report of an adoption. `None` when another holder of this engine's report has it:
    /// it writes the event, and the caller asks again later.
    pub async fn begin_adoption_report(&self) -> Result<Option<AdoptionReport>> {
        let mut tx = self.begin().await?;
        let taken: bool = sqlx::query_scalar(
            "SELECT pg_try_advisory_xact_lock(hashtextextended('audit_adoption:' || $1::text, 0))",
        )
        .bind(self.owner.key())
        .fetch_one(&mut *tx)
        .await
        .map_err(db("audit_engine adoption report lock"))?;
        Ok(taken.then_some(AdoptionReport {
            tx,
            owner: self.owner,
        }))
    }

    /// This engine's rows older than `retention`: what its age retention will delete.
    pub async fn own_rows_past(&self, retention: Duration) -> Result<u64> {
        let mut tx = self.begin().await?;
        let past = own_rows_past_in(&mut tx, self.owner, retention).await?;
        Self::commit(tx).await?;
        Ok(past)
    }

    /// The rows of a range, counted exactly. Without a retention none is past it.
    pub async fn count_range(
        &self,
        range: &EngineRange,
        retention: Option<Duration>,
    ) -> Result<RangeCount> {
        let statement = format!(
            "SELECT COUNT(*), COUNT(DISTINCT deployment_id), \
                    COUNT(*) FILTER (WHERE {MEDIA_PAYLOAD_PREDICATE}), \
                    COUNT(*) FILTER (WHERE at < now() - make_interval(secs => $4)) {}",
            rows_of_range!()
        );
        let mut tx = self.begin().await?;
        let (rows, deployments, media_pending, past_retention): (i64, i64, i64, i64) =
            sqlx::query_as(&statement)
                .bind(range.engine)
                .bind(range.deployment.as_ref().map(DeploymentId::as_str))
                .bind(range.before)
                .bind(retention.map(|r| r.as_secs_f64()))
                .fetch_one(&mut *tx)
                .await
                .map_err(db("audit_event count a range"))?;
        Self::commit(tx).await?;
        Ok(RangeCount {
            rows: count(rows),
            deployments: count(deployments),
            media_pending: count(media_pending),
            past_retention: count(past_retention),
        })
    }

    /// What a range still holds.
    pub async fn range_left(&self, range: &EngineRange) -> Result<RangeLeft> {
        let rows_of_range = rows_of_range!();
        let statement = format!(
            "SELECT EXISTS (SELECT 1 {rows_of_range} AND NOT ({MEDIA_PAYLOAD_PREDICATE})), \
                    (SELECT COUNT(*) {rows_of_range} AND {MEDIA_PAYLOAD_PREDICATE})"
        );
        let mut tx = self.begin().await?;
        let (rows, media_pending): (bool, i64) = sqlx::query_as(&statement)
            .bind(range.engine)
            .bind(range.deployment.as_ref().map(DeploymentId::as_str))
            .bind(range.before)
            .fetch_one(&mut *tx)
            .await
            .map_err(db("audit_event left in a range"))?;
        Self::commit(tx).await?;
        Ok(RangeLeft {
            rows,
            media_pending: count(media_pending),
        })
    }

    /// Takes the entries of the range's engine off the list where it has no row left.
    pub async fn forget_entries(&self, range: &EngineRange) -> Result<u64> {
        if range.engine == self.owner.key() {
            return Err(PersistenceError::InvalidArgument(
                "an engine's own list entries are not forgotten by this call".to_owned(),
            ));
        }
        let mut tx = self.begin().await?;
        let gone = sqlx::query(SQL_FORGET_ENTRIES)
            .bind(range.engine)
            .bind(range.deployment.as_ref().map(DeploymentId::as_str))
            .execute(&mut *tx)
            .await
            .map_err(db("audit_deployment forget entries"))?
            .rows_affected();
        Self::commit(tx).await?;
        Ok(gone)
    }
}

/// When engine `engine` was last seen, if that was within `within`.
async fn in_use(
    conn: &mut PgConnection,
    engine: i64,
    within: Duration,
) -> Result<Option<OffsetDateTime>> {
    sqlx::query_scalar(SQL_SEEN_WITHIN)
        .bind(engine)
        .bind(within.as_secs_f64())
        .fetch_optional(conn)
        .await
        .map_err(db("audit_engine in use"))
}

async fn older_writer_in(
    conn: &mut PgConnection,
    within: Duration,
) -> Result<Option<OffsetDateTime>> {
    sqlx::query_scalar(SQL_OLDER_WRITER_WITHIN)
        .bind(within.as_secs_f64())
        .fetch_one(conn)
        .await
        .map_err(db("audit_older_writer within"))
}

fn changed(rows: &[(String, Option<Uuid>)]) -> RouteStep {
    RouteStep::Changed {
        rows: rows.len() as u64,
        deployments: deployments_in(rows),
    }
}

fn deployments_in(rows: &[(String, Option<Uuid>)]) -> Vec<String> {
    let mut deployments: Vec<String> = rows.iter().map(|(d, _)| d.clone()).collect();
    deployments.sort_unstable();
    deployments.dedup();
    deployments
}

fn instances_of(rows: &[(String, Option<Uuid>)]) -> Vec<Uuid> {
    let mut instances: Vec<Uuid> = rows.iter().filter_map(|(_, id)| *id).collect();
    instances.sort_unstable();
    instances.dedup();
    instances
}
