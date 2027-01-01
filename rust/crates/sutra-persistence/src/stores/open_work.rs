//! What a deployment still has to do: its open instances, its undelivered messages, its external
//! tasks and its synchronous call chains. Read only, and every statement is bound to the one
//! deployment.

use std::collections::BTreeMap;

use sqlx::{PgConnection, PgPool};
use time::OffsetDateTime;
use uuid::Uuid;

use crate::scope::set_deployment_guc;
use crate::snapshot::RawSnapshot;
use crate::{DeploymentId, PersistenceError, Result};

/// The open instances by what holds them. `$1` is the deployment.
const SQL_INSTANCE_COUNTS: &str = "SELECT COUNT(*), \
       COUNT(*) FILTER (WHERE s.claim_owner IS NOT NULL), \
       COUNT(*) FILTER (WHERE s.claim_owner IS NULL AND EXISTS (SELECT 1 FROM waiting_event w \
           WHERE w.deployment_id = $1 AND w.instance_id = s.instance_id AND w.status = 'WAITING')) \
  FROM instance_state s WHERE s.deployment_id = $1 AND s.terminal_at IS NULL";

const SQL_NEXT_TIMER: &str = "SELECT MIN(timer_due_at) FROM waiting_event \
     WHERE deployment_id = $1 AND kind = 'TIMER' AND status = 'WAITING'";

const SQL_DELIVERIES: &str = "SELECT COUNT(*) FILTER (WHERE NOT poisoned), \
            COUNT(*) FILTER (WHERE poisoned) \
       FROM outbox_entry WHERE deployment_id = $1";

const SQL_EXTERNAL_TASKS: &str = "SELECT COUNT(*) FROM external_task WHERE deployment_id = $1";

const SQL_CALL_CHAINS: &str = "SELECT COUNT(*) FROM inflight_sync_chain WHERE deployment_id = $1";

/// Open instances above the id `$2` (the nil UUID stands for "from the start"), in id order.
const SQL_OPEN_PAGE: &str =
    "SELECT instance_id, claim_owner IS NOT NULL, serialised FROM instance_state \
     WHERE deployment_id = $1 AND terminal_at IS NULL \
       AND instance_id > COALESCE($2, '00000000-0000-0000-0000-000000000000'::uuid) \
     ORDER BY instance_id LIMIT $3";

const SQL_WAITS_OF: &str = "SELECT instance_id, node_id, kind, timer_due_at FROM waiting_event \
     WHERE deployment_id = $1 AND instance_id = ANY($2) AND status = 'WAITING' \
     ORDER BY instance_id, node_id";

/// The statement that counts the open instances, for a test of its plan.
pub fn open_instance_counts_sql() -> &'static str {
    SQL_INSTANCE_COUNTS
}

/// The statement that reads one page of open instances, for a test of its plan.
pub fn open_instance_page_sql() -> &'static str {
    SQL_OPEN_PAGE
}

/// Which open instances to list: up to `limit`, above the id `after`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct OpenWorkPage {
    pub limit: u32,
    pub after: Option<Uuid>,
}

/// What holds an open instance.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OpenWorkState {
    /// A replica has claimed it.
    Working,
    /// It waits for a message or a timer.
    Waiting,
    /// Neither.
    Failed,
}

/// One open instance.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OpenWorkItem {
    pub instance_id: Uuid,
    pub process_id: String,
    pub state: OpenWorkState,
    /// The nodes it waits at.
    pub waits: Vec<String>,
    pub next_timer_at: Option<OffsetDateTime>,
    /// The compliance cycle it counts for; `None` for the plain rows or when it is not known.
    pub coverage_cycle: Option<String>,
}

/// The open work of one deployment at one moment.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct OpenWork {
    pub open: u64,
    pub working: u64,
    pub waiting: u64,
    pub failed: u64,
    /// The earliest timer an instance waits for.
    pub next_timer_at: Option<OffsetDateTime>,
    /// Deliveries not settled yet, one in flight included.
    pub pending: u64,
    pub poisoned: u64,
    pub external_tasks: u64,
    pub call_chains: u64,
    pub items: Vec<OpenWorkItem>,
    /// The id to ask after for the next page, when there is one.
    pub next: Option<Uuid>,
}

/// Reads the open work of a deployment from the engine database.
#[derive(Debug, Clone)]
pub struct PgOpenWorkStore {
    pool: PgPool,
}

fn db(operation: &'static str) -> impl FnOnce(sqlx::Error) -> PersistenceError {
    PersistenceError::db(operation)
}

fn count(n: i64) -> u64 {
    u64::try_from(n).unwrap_or(0)
}

impl PgOpenWorkStore {
    /// Wraps a pool of the engine database.
    pub fn new(pool: PgPool) -> Self {
        Self { pool }
    }

    /// The counts and, with a `page`, the open instances of it, in one read-only transaction in
    /// the deployment's scope, so that they belong to one moment.
    pub async fn read(
        &self,
        deployment: &DeploymentId,
        page: Option<OpenWorkPage>,
    ) -> Result<OpenWork> {
        let mut tx = self
            .pool
            .begin_with("BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY")
            .await
            .map_err(db("open work begin"))?;
        set_deployment_guc(&mut tx, deployment).await?;
        let dep = deployment.as_str();

        let (open, working, waiting): (i64, i64, i64) = sqlx::query_as(SQL_INSTANCE_COUNTS)
            .bind(dep)
            .fetch_one(&mut *tx)
            .await
            .map_err(db("open work instances"))?;
        let next_timer_at: Option<OffsetDateTime> = sqlx::query_scalar(SQL_NEXT_TIMER)
            .bind(dep)
            .fetch_one(&mut *tx)
            .await
            .map_err(db("open work next timer"))?;
        let (pending, poisoned): (i64, i64) = sqlx::query_as(SQL_DELIVERIES)
            .bind(dep)
            .fetch_one(&mut *tx)
            .await
            .map_err(db("open work deliveries"))?;
        let external_tasks: i64 = sqlx::query_scalar(SQL_EXTERNAL_TASKS)
            .bind(dep)
            .fetch_one(&mut *tx)
            .await
            .map_err(db("open work external tasks"))?;
        let call_chains: i64 = sqlx::query_scalar(SQL_CALL_CHAINS)
            .bind(dep)
            .fetch_one(&mut *tx)
            .await
            .map_err(db("open work call chains"))?;

        let mut work = OpenWork {
            open: count(open),
            working: count(working),
            waiting: count(waiting),
            failed: count(open - working - waiting),
            next_timer_at,
            pending: count(pending),
            poisoned: count(poisoned),
            external_tasks: count(external_tasks),
            call_chains: count(call_chains),
            items: Vec::new(),
            next: None,
        };
        if let Some(page) = page {
            (work.items, work.next) = items(&mut tx, deployment, page).await?;
        }
        tx.commit().await.map_err(db("open work commit"))?;
        Ok(work)
    }
}

async fn items(
    conn: &mut PgConnection,
    deployment: &DeploymentId,
    page: OpenWorkPage,
) -> Result<(Vec<OpenWorkItem>, Option<Uuid>)> {
    let limit = usize::try_from(page.limit).unwrap_or(usize::MAX);
    // One more than asked for says whether there is a next page.
    let mut rows: Vec<(Uuid, bool, Vec<u8>)> = sqlx::query_as(SQL_OPEN_PAGE)
        .bind(deployment.as_str())
        .bind(page.after)
        .bind(i64::from(page.limit) + 1)
        .fetch_all(&mut *conn)
        .await
        .map_err(db("open work page"))?;
    let more = rows.len() > limit;
    rows.truncate(limit);
    let ids: Vec<Uuid> = rows.iter().map(|(id, _, _)| *id).collect();
    let found: Vec<(Uuid, String, String, Option<OffsetDateTime>)> = sqlx::query_as(SQL_WAITS_OF)
        .bind(deployment.as_str())
        .bind(&ids)
        .fetch_all(&mut *conn)
        .await
        .map_err(db("open work waits"))?;
    let mut waits: BTreeMap<Uuid, (Vec<String>, Option<OffsetDateTime>)> = BTreeMap::new();
    for (instance, node, kind, due) in found {
        let entry = waits.entry(instance).or_default();
        entry.0.push(node);
        if let Some(due) = due.filter(|_| kind == "TIMER") {
            entry.1 = Some(entry.1.map_or(due, |first| first.min(due)));
        }
    }
    let mut items = Vec::with_capacity(rows.len());
    for (instance_id, claimed, serialised) in rows {
        // Plain keys of the snapshot: nothing is decrypted.
        let snapshot = RawSnapshot::parse(&serialised).map_err(|e| {
            PersistenceError::InvalidArgument(format!(
                "instance {instance_id} has an undecodable snapshot: {e}"
            ))
        })?;
        let (nodes, next_timer_at) = waits.remove(&instance_id).unwrap_or_default();
        let state = if claimed {
            OpenWorkState::Working
        } else if nodes.is_empty() {
            OpenWorkState::Failed
        } else {
            OpenWorkState::Waiting
        };
        items.push(OpenWorkItem {
            instance_id,
            process_id: snapshot.process_id().unwrap_or_default().to_owned(),
            state,
            waits: nodes,
            next_timer_at,
            coverage_cycle: snapshot.coverage_cycle_label().map(str::to_owned),
        });
    }
    let next = items.last().filter(|_| more).map(|item| item.instance_id);
    Ok((items, next))
}
