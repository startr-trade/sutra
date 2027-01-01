//! The outbox row-access bridge — `sutra_channels::OutboxRowStore` implemented
//! over `sutra-persistence`'s `PgOutboxStore` (SKIP-LOCKED leased claim, delete-on-delivery,
//! defer-with-diagnostic), keeping `sutra-channels` persistence-free (the
//! [`crate::bridge`] pattern applied to delivery).
//!
//! Plus [`PgOutboxIncidentSink`], the delivery-side twin of the [`crate::bridge`]
//! `IncidentSink`: where a poisoned `<q:send required>` entry's durable incident lands.

use std::str::FromStr;

use sqlx::postgres::PgPoolOptions;
use sqlx::PgPool;
use time::OffsetDateTime;
use tracing::warn;
use uuid::Uuid;

use sutra_channels::codes as channel_codes;
use sutra_channels::diag::Diagnostic;
use sutra_channels::sink::BoxFuture;
use sutra_channels::stores::{InboundIncident, IncidentSink};
use sutra_channels::{ClaimedOutboxRow, OutboxRowStore};
use sutra_persistence::stores::{
    DeadLetterRow, OutboxEntry, OutboxStore, PgDeadLetterStore, PgOutboxStore, ReplyMode,
};
use sutra_persistence::DeploymentId as PersistDeploymentId;

/// The end of a claim lease taken (or renewed) at `now`.
fn lease_end(now: OffsetDateTime) -> OffsetDateTime {
    now + time::Duration::try_from(sutra_channels::outbox_dispatch::CLAIM_LEASE)
        .unwrap_or(time::Duration::seconds(30))
}

/// PG-backed [`OutboxRowStore`].
pub struct PgOutboxRows {
    store: PgOutboxStore,
    /// The lease renewals' own store, over a one-connection pool to the same database: a renewal
    /// never queues behind the claims, deletes and deferrals for a connection of the dispatcher's
    /// pool — the backlog in which those are busiest is exactly when the leases matter.
    lease_store: PgOutboxStore,
}

impl PgOutboxRows {
    /// Rows over `pool`, plus a dedicated one-connection pool (opened lazily, same connect options)
    /// for the lease renewals.
    pub fn new(pool: PgPool) -> PgOutboxRows {
        let lease_pool = lease_pool_of(&pool);
        PgOutboxRows::over(pool, lease_pool)
    }

    /// Rows over `pool`, with `lease_pool` for the lease renewals: a caller that closes its
    /// pools makes that one itself, with [`lease_pool_of`].
    pub fn over(pool: PgPool, lease_pool: PgPool) -> PgOutboxRows {
        PgOutboxRows {
            store: PgOutboxStore::new(pool),
            lease_store: PgOutboxStore::new(lease_pool),
        }
    }
}

/// The one-connection pool of the lease renewals, over the database of `pool` and opened
/// lazily.
pub fn lease_pool_of(pool: &PgPool) -> PgPool {
    PgPoolOptions::new()
        .max_connections(1)
        .acquire_timeout(pool.options().get_acquire_timeout())
        .connect_lazy_with((*pool.connect_options()).clone())
}

fn persist_dep(
    deployment: &sutra_executor::DeploymentId,
) -> Result<PersistDeploymentId, Diagnostic> {
    PersistDeploymentId::new(deployment.value()).map_err(|e| {
        Diagnostic::error(
            channel_codes::RUNTIME_UNEXPECTED,
            format!("deployment id failed persistence-form validation: {e}"),
        )
    })
}

fn parse_entry_id(entry_id: &str) -> Result<Uuid, Diagnostic> {
    Uuid::from_str(entry_id).map_err(|e| {
        Diagnostic::error(
            channel_codes::RUNTIME_UNEXPECTED,
            format!("outbox entry id '{entry_id}' is not a UUID: {e}"),
        )
    })
}

fn store_diag(context: &str, e: sutra_persistence::PersistenceError) -> Diagnostic {
    Diagnostic::error(channel_codes::RUNTIME_UNEXPECTED, format!("{context}: {e}"))
}

/// Persistence row → the dispatcher's transport-neutral claimed shape.
pub(crate) fn to_claimed(entry: OutboxEntry) -> ClaimedOutboxRow {
    ClaimedOutboxRow {
        entry_id: entry.entry_id.to_string(),
        attempt_count: entry.attempt_count,
        destination: entry.destination,
        headers: entry.headers,
        // Boundary exit: the claimed row carries raw bytes onto the delivery leg. `into_inner()`
        // marks the deliberate unwrap of the persisted `Sensitive` body at the persistence→engine
        // hand-off (the downstream ClaimedOutboxRow/OutboundMessage sweep is a separate follow-up).
        body: entry.body.into_inner(),
        content_type: entry.content_type,
        outbox_key: entry.outbox_key,
        mode: match entry.mode {
            ReplyMode::Native => sutra_bpmn::qbindings::ReplyMode::Native,
            ReplyMode::CloudEventBinary => sutra_bpmn::qbindings::ReplyMode::CloudeventBinary,
            ReplyMode::CloudEventStructured => {
                sutra_bpmn::qbindings::ReplyMode::CloudeventStructured
            }
            ReplyMode::MatchInbound => sutra_bpmn::qbindings::ReplyMode::MatchInbound,
        },
        cloud_event_json: entry.cloud_event_json,
        auth_ref_json: entry.auth_ref_json,
        labels: entry.labels,
        traceparent: entry.traceparent,
        instance_id: entry.instance_id.to_string(),
        // The emitting node (V606) — what routes a terminal poison back to a parked
        // channel-call task's <q:retry> policy.
        node_id: entry.node_id,
        // `required` (persisted since V601) and the last diagnostic now reach the dispatcher: the
        // first says a poisoned delivery must surface as an incident, the second carries the
        // once-only marker that keeps it to ONE incident per entry.
        required: entry.required,
        last_diagnostic_json: entry.last_diagnostic_json,
        // The enqueue instant: the delivery-lag histogram measures from it.
        created_at: entry.created_at,
    }
}

/// Hand rows just committed for an in-process hand-off to the dispatcher. Those rows were
/// inserted due only after the hand-off grace, so that no claim competes with the hand-off. If
/// the hand-off has closed since (the dispatcher stopped between the reservation and the
/// commit), the rows it could not take are made due now and the dispatcher is woken, so the next
/// claim delivers them instead of waiting out the grace. Rows claimed in the meantime keep their
/// lease. If making them due fails, they are still delivered once the grace has passed: delivery
/// stays at-least-once either way.
pub async fn hand_off_or_make_due(
    signal: &sutra_channels::OutboxSignal,
    pool: &PgPool,
    deployment: &sutra_executor::DeploymentId,
    entries: Vec<OutboxEntry>,
) {
    let inserted: Vec<(Uuid, OffsetDateTime)> = entries
        .iter()
        .map(|e| (e.entry_id, e.next_attempt_at))
        .collect();
    let unsent = signal.hand_off(deployment, entries.into_iter().map(to_claimed).collect());
    if unsent.is_empty() {
        return;
    }
    let due: Vec<(Uuid, OffsetDateTime)> = inserted
        .into_iter()
        .filter(|(id, _)| unsent.contains(&id.to_string()))
        .collect();
    let dep = match persist_dep(deployment) {
        Ok(dep) => dep,
        Err(e) => {
            warn!(deployment = deployment.value(), error = %e, "outbox hand-off fallback: rows stay due after the hand-off grace");
            return;
        }
    };
    match PgOutboxStore::new(pool.clone())
        .make_due_if_unclaimed(&dep, &due, OffsetDateTime::now_utc())
        .await
    {
        Ok(_) => signal.wake(),
        Err(e) => warn!(
            deployment = deployment.value(),
            rows = due.len(),
            error = %e,
            "outbox hand-off fallback could not make rows due now: they are delivered once the hand-off grace has passed"
        ),
    }
}

impl OutboxRowStore for PgOutboxRows {
    fn claim_due_excluding<'a>(
        &'a self,
        deployment: &'a sutra_executor::DeploymentId,
        now: OffsetDateTime,
        max_entries: i64,
        exclude: &'a [String],
    ) -> BoxFuture<'a, Result<Vec<ClaimedOutboxRow>, Diagnostic>> {
        Box::pin(async move {
            let dep = persist_dep(deployment)?;
            // A non-UUID id cannot name a row in this table, so it has nothing to exclude.
            let exclude: Vec<Uuid> = exclude
                .iter()
                .filter_map(|id| Uuid::from_str(id).ok())
                .collect();
            let claimed = self
                .store
                .claim_due_excluding(&dep, now, max_entries, &exclude, lease_end(now))
                .await
                .map_err(|e| store_diag("outbox claimDue failed", e))?;
            Ok(claimed.into_iter().map(to_claimed).collect())
        })
    }

    fn renew_claims<'a>(
        &'a self,
        deployment: &'a sutra_executor::DeploymentId,
        entry_ids: &'a [String],
        now: OffsetDateTime,
    ) -> BoxFuture<'a, Result<(), Diagnostic>> {
        Box::pin(async move {
            let dep = persist_dep(deployment)?;
            // A non-UUID id cannot name a row in this table, so it has nothing to renew.
            let ids: Vec<Uuid> = entry_ids
                .iter()
                .filter_map(|id| Uuid::from_str(id).ok())
                .collect();
            self.lease_store
                .renew_claims(&dep, &ids, lease_end(now))
                .await
                .map(|_| ())
                .map_err(|e| store_diag("outbox claim lease renewal failed", e))
        })
    }

    fn delete_many<'a>(
        &'a self,
        deployment: &'a sutra_executor::DeploymentId,
        entry_ids: &'a [String],
    ) -> BoxFuture<'a, Result<(), Diagnostic>> {
        Box::pin(async move {
            let dep = persist_dep(deployment)?;
            let ids = entry_ids
                .iter()
                .map(|id| parse_entry_id(id))
                .collect::<Result<Vec<Uuid>, Diagnostic>>()?;
            self.store
                .delete_many(&dep, &ids)
                .await
                .map(|_| ())
                .map_err(|e| store_diag("outbox delete failed", e))
        })
    }

    fn claim_due<'a>(
        &'a self,
        deployment: &'a sutra_executor::DeploymentId,
        now: OffsetDateTime,
        max_entries: i64,
    ) -> BoxFuture<'a, Result<Vec<ClaimedOutboxRow>, Diagnostic>> {
        Box::pin(async move {
            let dep = persist_dep(deployment)?;
            // The leasing claim, so the serial loop is replica-safe too: a row stays off every
            // other claim while it is delivered (see `CLAIM_LEASE`).
            let claimed = self
                .store
                .claim_due_excluding(&dep, now, max_entries, &[], lease_end(now))
                .await
                .map_err(|e| store_diag("outbox claimDue failed", e))?;
            Ok(claimed.into_iter().map(to_claimed).collect())
        })
    }

    fn delete<'a>(
        &'a self,
        deployment: &'a sutra_executor::DeploymentId,
        entry_id: &'a str,
    ) -> BoxFuture<'a, Result<(), Diagnostic>> {
        Box::pin(async move {
            let dep = persist_dep(deployment)?;
            let id = parse_entry_id(entry_id)?;
            self.store
                .delete(&dep, id)
                .await
                .map_err(|e| store_diag("outbox delete failed", e))
        })
    }

    fn defer<'a>(
        &'a self,
        deployment: &'a sutra_executor::DeploymentId,
        entry_id: &'a str,
        new_due_at: OffsetDateTime,
        diagnostic_json: &'a str,
    ) -> BoxFuture<'a, Result<(), Diagnostic>> {
        Box::pin(async move {
            let dep = persist_dep(deployment)?;
            let id = parse_entry_id(entry_id)?;
            self.store
                .defer(&dep, id, new_due_at, Some(diagnostic_json))
                .await
                .map_err(|e| store_diag("outbox defer failed", e))
        })
    }

    fn requeue<'a>(
        &'a self,
        deployment: &'a sutra_executor::DeploymentId,
        entry_id: &'a str,
        new_due_at: OffsetDateTime,
        diagnostic_json: &'a str,
    ) -> BoxFuture<'a, Result<(), Diagnostic>> {
        Box::pin(async move {
            let dep = persist_dep(deployment)?;
            let id = parse_entry_id(entry_id)?;
            self.store
                .requeue(&dep, id, new_due_at, Some(diagnostic_json))
                .await
                .map_err(|e| store_diag("outbox requeue failed", e))
        })
    }

    fn mark_poisoned<'a>(
        &'a self,
        deployment: &'a sutra_executor::DeploymentId,
        entry_id: &'a str,
        diagnostic_json: &'a str,
    ) -> BoxFuture<'a, Result<(), Diagnostic>> {
        Box::pin(async move {
            let dep = persist_dep(deployment)?;
            let id = parse_entry_id(entry_id)?;
            self.store
                .mark_poisoned(&dep, id, Some(diagnostic_json))
                .await
                .map_err(|e| store_diag("outbox markPoisoned failed", e))
        })
    }
}

/// The durable [`IncidentSink`] for the OUTBOX dispatcher — where a poisoned `<q:send required>`
/// entry's incident lands in `dead_letter`.
///
/// Historically this existed because the [`crate::bridge::PersistenceBridge`]'s sink drove
/// its writes with `Handle::block_on` — a panic if entered from a runtime task like the
/// outbox dispatcher. That constraint is gone (the seam is async end to end since the
/// Phase 3 conversion; the insert is simply awaited on the dispatcher's own task), and the
/// sink is kept as the dispatcher's dedicated, dependency-light sink: it needs a pool and
/// nothing else of the engine bridge. Best-effort exactly as before — the dispatcher's
/// `tracing::error!` floor has already fired unconditionally, so a failed write costs
/// visibility, never correctness.
pub struct PgOutboxIncidentSink {
    pool: PgPool,
}

impl PgOutboxIncidentSink {
    pub fn new(pool: PgPool) -> PgOutboxIncidentSink {
        PgOutboxIncidentSink { pool }
    }
}

#[async_trait::async_trait]
impl IncidentSink for PgOutboxIncidentSink {
    async fn record(&self, incident: InboundIncident) {
        let Ok(dep) = PersistDeploymentId::new(&incident.deployment) else {
            warn!(
                deployment = %incident.deployment,
                "required-delivery incident carries an invalid deployment id — not durably \
                 recorded (the tracing::error! floor already fired)"
            );
            return;
        };
        let received_at = OffsetDateTime::parse(
            &incident.received_at,
            &time::format_description::well_known::Rfc3339,
        )
        .unwrap_or_else(|_| OffsetDateTime::now_utc());
        let row = DeadLetterRow {
            deployment: dep,
            channel: incident.channel,
            process_id: incident.process_id,
            dedup_key: incident.dedup_key,
            failure_code: incident.failure_code,
            detail: incident.detail,
            received_at,
            // An outbound incident captures no payload: there is no inbound message, and the entry
            // itself is still in `outbox_entry`, parked at the poison horizon and redrivable there.
            payload: None,
            headers: std::collections::BTreeMap::new(),
            content_type: None,
            tenant: String::new(),
            module_key: String::new(),
        };
        let store = PgDeadLetterStore::new(self.pool.clone());
        if let Err(e) = store.insert(&row).await {
            warn!(error = %e, "durable required-delivery incident write failed (best-effort)");
        }
    }
}
