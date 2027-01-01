//! The strict transactional step primitive on the SQL Server dialect.
//!
//! Identical orchestration to the reference implementation: one transaction commits the
//! instance snapshot, the wait-state rows, the alias rows, and the step's outbox enqueues
//! — commit or nothing. Reuses the shared [`crate::step::StepWrite`] /
//! [`crate::step::StepTimerWait`] shapes so callers are dialect-independent. An abandoned
//! [`MssqlTx`] rolls back by connection teardown — the crash-injection path.
//!
//! No XA, ever: external effects stay outside the transaction by construction; delivery
//! is at-least-once via the outbox drain + consumer idempotency (`outbox_key`).

use crate::mssql::stores::{
    MssqlAliasStore, MssqlInstanceStore, MssqlOutboxStore, MssqlWaitStateStore,
};
use crate::mssql::{MssqlClient, MssqlPool, MssqlTx};
use crate::snapshot::{InstanceSnapshot, STATUS_COMPLETED, STATUS_TERMINATED};
use crate::step::{InstanceCancelOutcome, StepTimerWait, StepWrite};
use crate::{DeploymentId, PersistenceError, Result};
use uuid::Uuid;

fn check_outbox_ownership(step: &StepWrite) -> Result<()> {
    for entry in &step.outbox {
        if entry.deployment != step.deployment || entry.instance_id != step.instance_id {
            return Err(PersistenceError::InvalidArgument(format!(
                "outbox entry {} does not belong to step instance {} / {}",
                entry.entry_id, step.instance_id, step.deployment
            )));
        }
    }
    Ok(())
}

/// Commits one logical step in a single transaction — or nothing.
///
/// Write order inside the transaction: instance row → resolved waits → new wait rows → alias
/// rows → outbox enqueues. A step writes only while its instance's row is there and its owner
/// holds the claim ([`crate::step::StepInstanceRow`]). Any failure (including a unique-live alias collision,
/// surfaced as [`PersistenceError::AliasCollision`]) abandons the transaction: zero rows
/// land in ANY table.
pub async fn commit_step(pool: &MssqlPool, step: &StepWrite) -> Result<()> {
    check_outbox_ownership(step)?;
    let mut tx = MssqlTx::begin(pool).await?;
    write_step_in(tx.client(), step).await?;
    tx.commit().await
}

/// The step's writes on an already-open transaction connection. Exposed so tests can
/// prove atomicity by dropping the transaction before commit; production callers use
/// [`commit_step`].
pub async fn write_step_in(client: &mut MssqlClient, step: &StepWrite) -> Result<()> {
    // The instance row first: its conditions decide whether the step may be written at all, and
    // its lock keeps a cancel or another replica off what the step writes next.
    MssqlInstanceStore::write_step_snapshot_in(
        client,
        &step.deployment,
        step.instance_id,
        &step.snapshot,
        &step.instance_row,
    )
    .await?;

    for node_id in &step.resolved_waits {
        client
            .execute(
                "UPDATE waiting_event SET status = 'RESOLVED', resolved_at = SYSUTCDATETIME() \
                 WHERE deployment_id = @P1 AND instance_id = @P2 AND node_id = @P3 \
                   AND status = 'WAITING'",
                &[
                    &step.deployment.as_str(),
                    &step.instance_id,
                    &node_id.as_str(),
                ],
            )
            .await
            .map_err(PersistenceError::mssql("step resolve wait"))?;
    }

    // The channel-call retry WITHDRAWAL (see the reference step.rs): the backoff-parked
    // node's dead attempt loses its outstanding request rows in the same commit, BEFORE this
    // step's own enqueues.
    for node_id in &step.withdrawn_call_nodes {
        client
            .execute(
                "DELETE FROM outbox_entry \
                 WHERE deployment_id = @P1 AND instance_id = @P2 AND node_id = @P3",
                &[
                    &step.deployment.as_str(),
                    &step.instance_id,
                    &node_id.as_str(),
                ],
            )
            .await
            .map_err(PersistenceError::mssql("step withdraw call outbox"))?;
    }

    for wait in &step.waits {
        // A node this same step resolved and re-parks is a NEW incarnation — reset its timer
        // columns (see the reference step.rs for the full rationale).
        if step.resolved_waits.iter().any(|n| n == &wait.node_id) {
            MssqlWaitStateStore::record_waiting_fresh_in(
                client,
                &step.deployment,
                step.instance_id,
                &wait.process_id,
                &wait.node_id,
                wait.correlation_key.as_deref(),
            )
            .await?;
        } else {
            MssqlWaitStateStore::record_waiting_in(
                client,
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
        let recorded = MssqlAliasStore::record_in(
            client,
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

    for entry in &step.outbox {
        MssqlOutboxStore::enqueue_in(client, entry).await?;
    }
    Ok(())
}

/// [`commit_step`] plus TIMER wait rows — one transaction, commit or nothing.
/// The timer rows are written AFTER the base step's wait rows, so a node that is both a
/// token position and a timer ends up marked TIMER with its due-at.
pub async fn commit_step_with_timers(
    pool: &MssqlPool,
    step: &StepWrite,
    timer_waits: &[StepTimerWait],
) -> Result<()> {
    check_outbox_ownership(step)?;
    let mut tx = MssqlTx::begin(pool).await?;
    write_step_with_timers_in(tx.client(), step, timer_waits).await?;
    tx.commit().await
}

/// The timer-carrying step's writes on an already-open transaction connection — the
/// crash-injection building block, mirroring [`write_step_in`].
pub async fn write_step_with_timers_in(
    client: &mut MssqlClient,
    step: &StepWrite,
    timer_waits: &[StepTimerWait],
) -> Result<()> {
    write_step_in(client, step).await?;
    for timer in timer_waits {
        MssqlWaitStateStore::record_timer_waiting_in(
            client,
            &step.deployment,
            step.instance_id,
            &timer.process_id,
            &timer.node_id,
            timer.due_at,
        )
        .await?;
    }
    Ok(())
}

/// End one instance in ONE transaction, or change nothing: the open waits are resolved, the live
/// aliases retired, the channel admission row and the instance row removed. The instance row is
/// always deleted: retained terminal history exists on PostgreSQL only, and a kept row would count
/// as active for ever. A lock conflict is returned to the caller with nothing changed.
pub async fn commit_instance_cancel(
    pool: &MssqlPool,
    deployment: &DeploymentId,
    instance_id: Uuid,
) -> Result<InstanceCancelOutcome> {
    let mut tx = MssqlTx::begin(pool).await?;
    let outcome = write_instance_cancel_in(tx.client(), deployment, instance_id).await?;
    if matches!(outcome, InstanceCancelOutcome::Cancelled { .. }) {
        tx.commit().await?;
    } else {
        // Nothing was written; end the transaction so the connection returns to the pool.
        tx.rollback().await?;
    }
    Ok(outcome)
}

/// The writes of [`commit_instance_cancel`] on an open transaction, so a test can abandon it
/// before the commit. The caller commits only on `Cancelled`.
pub async fn write_instance_cancel_in(
    client: &mut MssqlClient,
    deployment: &DeploymentId,
    instance_id: Uuid,
) -> Result<InstanceCancelOutcome> {
    // Locked first, so the status checked here is the current one.
    let Some(row) = MssqlInstanceStore::load_for_update(client, deployment, instance_id).await?
    else {
        return Ok(InstanceCancelOutcome::NotFound);
    };
    // `peek` reads the status without decrypting anything. A FAILED instance can be cancelled.
    let status = InstanceSnapshot::peek(&row.serialised)
        .map_err(PersistenceError::InvalidArgument)?
        .status;
    if status == STATUS_COMPLETED || status == STATUS_TERMINATED {
        return Ok(InstanceCancelOutcome::AlreadyFinished { status });
    }
    client
        .execute(
            "UPDATE waiting_event SET status = 'RESOLVED', resolved_at = SYSUTCDATETIME() \
             WHERE deployment_id = @P1 AND instance_id = @P2 AND status = 'WAITING'",
            &[&deployment.as_str(), &instance_id],
        )
        .await
        .map_err(PersistenceError::mssql("instance cancel resolve waits"))?;
    client
        .execute(
            "UPDATE alias_index SET live = 0 \
             WHERE deployment_id = @P1 AND instance_id = @P2 AND live = 1",
            &[&deployment.as_str(), &instance_id],
        )
        .await
        .map_err(PersistenceError::mssql("instance cancel retire aliases"))?;
    client
        .execute(
            "DELETE FROM channel_instance WHERE deployment_id = @P1 AND instance_id = @P2",
            &[&deployment.as_str(), &instance_id],
        )
        .await
        .map_err(PersistenceError::mssql("instance cancel channel admission"))?;
    client
        .execute(
            "DELETE FROM instance_state WHERE deployment_id = @P1 AND instance_id = @P2",
            &[&deployment.as_str(), &instance_id],
        )
        .await
        .map_err(PersistenceError::mssql("instance cancel delete"))?;
    Ok(InstanceCancelOutcome::Cancelled { retained: false })
}
