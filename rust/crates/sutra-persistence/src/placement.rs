//! Finding an instance that may be moving between deployments.
//!
//! An instance is stored under its deployment, and a caller that has only its id asks one
//! deployment after another. A migration deletes the row under one deployment and inserts it under
//! another, so a search that asks the target before the move commits and the source after it finds
//! nothing. A move and a search therefore exclude each other through one transaction-scoped
//! PostgreSQL advisory lock: the move takes it exclusively, a search shares it. Each search is one
//! transaction, and under read-committed isolation every question it asks after the lock is granted
//! sees a move that held the lock as done. Steps, claims and deploys never take the lock.
//!
//! PostgreSQL only: the engine's database, and so a migration, is PostgreSQL only.

use std::future::Future;
use std::pin::Pin;

use sqlx::{PgConnection, PgPool, Postgres, Transaction};
use uuid::Uuid;

use crate::scope::set_deployment_guc;
use crate::step::{
    is_lock_contention, write_instance_cancel_rows, CancelGate, CancelledInstance,
    InstanceCancelOutcome,
};
use crate::stores::InstanceState;
use crate::{DeploymentId, PersistenceError, Result};

/// The key of the lock that keeps instances in their deployments while one is searched for: the
/// ASCII of `sutraplc`.
pub(crate) const PLACEMENT_LOCK_KEY: i64 = i64::from_be_bytes(*b"sutraplc");

/// How often a search is made before it gives up on a lock.
const PLACEMENT_ATTEMPTS: u32 = 3;

const SQL_LOCK_FOR_MOVE: &str = "SELECT pg_advisory_xact_lock($1)";
const SQL_LOCK_FOR_SEARCH: &str = "SELECT pg_advisory_xact_lock_shared($1)";

const SQL_FIND_INSTANCE: &str = "SELECT instance_id, serialised FROM instance_state \
     WHERE deployment_id = $1 AND instance_id = $2";
const SQL_FIND_ALIAS: &str = "SELECT instance_id FROM alias_index \
     WHERE deployment_id = $1 AND alias_name = $2 AND alias_value = $3 AND live = TRUE \
     LIMIT 1";
const SQL_FIND_SUBJECT: &str = "SELECT instance_id FROM subject_index \
     WHERE deployment_id = $1 AND subject_name = $2 AND blind_value = $3";

/// Taken by a transaction that moves an instance, before anything else. It waits for the searches
/// under way, and searches that start later wait behind it.
pub(crate) async fn lock_placement_for_move(conn: &mut PgConnection) -> Result<()> {
    sqlx::query(SQL_LOCK_FOR_MOVE)
        .bind(PLACEMENT_LOCK_KEY)
        .execute(conn)
        .await
        .map_err(PersistenceError::db("lock instance placement for a move"))?;
    Ok(())
}

/// Runs `search` in one transaction that shares the placement lock, and commits it.
///
/// A search does not wait without limit, for the placement lock or for a row: its lock timeout is
/// shorter than the server's default deadlock timeout, and after a timeout or a deadlock the whole
/// transaction is made again, [`PLACEMENT_ATTEMPTS`] in all, before the error is returned.
async fn with_placement_shared<T, F, Fut>(pool: &PgPool, search: F) -> Result<T>
where
    F: Fn(Transaction<'static, Postgres>) -> Fut,
    Fut: Future<Output = Result<(Transaction<'static, Postgres>, T)>>,
{
    let mut attempt = 1;
    loop {
        let outcome = async {
            let mut tx = pool
                .begin()
                .await
                .map_err(PersistenceError::db("begin placement search"))?;
            sqlx::query("SET LOCAL lock_timeout = '500ms'")
                .execute(&mut *tx)
                .await
                .map_err(PersistenceError::db("placement search lock timeout"))?;
            sqlx::query(SQL_LOCK_FOR_SEARCH)
                .bind(PLACEMENT_LOCK_KEY)
                .execute(&mut *tx)
                .await
                .map_err(PersistenceError::db("share instance placement"))?;
            let (tx, found) = search(tx).await?;
            tx.commit()
                .await
                .map_err(PersistenceError::db("placement search commit"))?;
            Ok(found)
        }
        .await;
        match outcome {
            Err(e) if attempt < PLACEMENT_ATTEMPTS && is_lock_contention(&e) => attempt += 1,
            outcome => return outcome,
        }
    }
}

/// End the instance in whichever of `deployments` holds it. One transaction: the search and the
/// cancel see every instance in exactly one place. `None` with `NotFound`.
///
/// The writes are [`write_instance_cancel_in`](crate::step::write_instance_cancel_in)'s. The wait
/// for the instance row is bounded and repeated like the wait for the placement lock, because a
/// step holds the row while it commits.
pub async fn cancel_instance_in(
    pool: &PgPool,
    deployments: &[DeploymentId],
    instance_id: Uuid,
    retain: bool,
) -> Result<(Option<DeploymentId>, InstanceCancelOutcome)> {
    cancel_instance_gated_in(pool, deployments, instance_id, retain, &NoCancelGate).await
}

/// The gate of a cancel that records nothing.
struct NoCancelGate;

impl CancelGate for NoCancelGate {
    fn before_commit<'a>(
        &'a self,
        _conn: &'a mut PgConnection,
        _cancelled: &'a CancelledInstance,
    ) -> Pin<Box<dyn Future<Output = Result<()>> + Send + 'a>> {
        Box::pin(async { Ok(()) })
    }
}

/// [`cancel_instance_in`], with `gate` run inside the transaction of a cancel, after its writes and
/// before `COMMIT`. An error of the gate rolls the cancel back. The gate is not called when nothing
/// is cancelled, and is called again when the transaction is made again.
pub async fn cancel_instance_gated_in(
    pool: &PgPool,
    deployments: &[DeploymentId],
    instance_id: Uuid,
    retain: bool,
    gate: &dyn CancelGate,
) -> Result<(Option<DeploymentId>, InstanceCancelOutcome)> {
    with_placement_shared(pool, |mut tx| async move {
        for deployment in deployments {
            set_deployment_guc(&mut tx, deployment).await?;
            let (outcome, cancelled) =
                write_instance_cancel_rows(&mut tx, deployment, instance_id, retain).await?;
            if outcome != InstanceCancelOutcome::NotFound {
                if let Some(cancelled) = &cancelled {
                    gate.before_commit(&mut tx, cancelled).await?;
                }
                return Ok((tx, (Some(deployment.clone()), outcome)));
            }
        }
        Ok((tx, (None, InstanceCancelOutcome::NotFound)))
    })
    .await
}

/// The instance's row and the deployment that holds it.
pub async fn find_instance_in(
    pool: &PgPool,
    deployments: &[DeploymentId],
    instance_id: Uuid,
) -> Result<Option<(DeploymentId, InstanceState)>> {
    with_placement_shared(pool, |mut tx| async move {
        for deployment in deployments {
            set_deployment_guc(&mut tx, deployment).await?;
            let row: Option<(Uuid, Vec<u8>)> = sqlx::query_as(SQL_FIND_INSTANCE)
                .bind(deployment.as_str())
                .bind(instance_id)
                .fetch_optional(&mut *tx)
                .await
                .map_err(PersistenceError::db("find instance"))?;
            if let Some((instance_id, serialised)) = row {
                let state = InstanceState {
                    instance_id,
                    serialised,
                };
                return Ok((tx, Some((deployment.clone(), state))));
            }
        }
        Ok((tx, None))
    })
    .await
}

/// The live instance bound to an alias, and the deployment that holds it.
pub async fn find_alias_in(
    pool: &PgPool,
    deployments: &[DeploymentId],
    alias_name: &str,
    alias_value: &str,
) -> Result<Option<(DeploymentId, Uuid)>> {
    with_placement_shared(pool, |mut tx| async move {
        for deployment in deployments {
            set_deployment_guc(&mut tx, deployment).await?;
            let owner: Option<Uuid> = sqlx::query_scalar(SQL_FIND_ALIAS)
                .bind(deployment.as_str())
                .bind(alias_name)
                .bind(alias_value)
                .fetch_optional(&mut *tx)
                .await
                .map_err(PersistenceError::db("find alias"))?;
            if let Some(instance_id) = owner {
                return Ok((tx, Some((deployment.clone(), instance_id))));
            }
        }
        Ok((tx, None))
    })
    .await
}

/// Every instance of a data subject, over all `deployments` at one moment.
pub async fn find_subject_instances_in(
    pool: &PgPool,
    deployments: &[DeploymentId],
    subject_name: &str,
    blind_value: &str,
) -> Result<Vec<(DeploymentId, Uuid)>> {
    with_placement_shared(pool, |mut tx| async move {
        let mut found = Vec::new();
        for deployment in deployments {
            set_deployment_guc(&mut tx, deployment).await?;
            let instances: Vec<Uuid> = sqlx::query_scalar(SQL_FIND_SUBJECT)
                .bind(deployment.as_str())
                .bind(subject_name)
                .bind(blind_value)
                .fetch_all(&mut *tx)
                .await
                .map_err(PersistenceError::db("find subject instances"))?;
            found.extend(instances.into_iter().map(|id| (deployment.clone(), id)));
        }
        Ok((tx, found))
    })
    .await
}
