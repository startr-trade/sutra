//! Engine-side audit sinks (B1) — the [`sutra_channels::AuditSink`] implementations that
//! depend on the engine's own facades, kept out of the dependency-free `sutra-channels`
//! seam (exactly like the outbox `MessageSink` trait there vs. its engine-side impls).
//!
//! The telemetry store has its own module and is named here too.

use std::collections::BTreeSet;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

use crate::audit_owner::AuditIdentity;

pub use crate::audit_otel::{OtelAuditSink, AUDIT_SERVICE_NAME};

/// A shipped row another row's key kept out of the store.
const ROW_DROPPED: &str = "SUTRA.AUDIT.ROW_DROPPED";
/// `sutra.audit.rows_dropped`: shipped rows the audit database did not take.
pub(crate) const METRIC_AUDIT_ROWS_DROPPED: &str = "sutra.audit.rows_dropped";

// ---------------------------------------------------------------------------------------------
// SQL store — the durable audit of record (`"sql"`), on the audit database.
// ---------------------------------------------------------------------------------------------

/// The SQL audit store: ships spool records into the `audit_event` table of the audit database
/// (`sutra.audit.sql.url`), a database of its own: the store never shares the engine's operational
/// database. Records that a step hands over do wait in the engine database (`audit_hand_over`)
/// until they are shipped here, so until then they are also in its write-ahead log and backups.
/// Built by the assembly on the audit pool when that URL is set.
///
/// Each shipped batch is ONE transaction ([`sutra_persistence::stores::PgAuditEventStore::insert_shipped`]),
/// re-scoped per deployment for row-level security, and every row carries its record's reference
/// (V205; [`sutra_channels::SpoolRecord::reference`]). A record shipped twice — the shipper re-sends a batch after a crash
/// between its write and its checkpoint, or after a failed call — is dropped by that reference or
/// by the `(deployment, instance, seq)` index, first writer wins, so the store is idempotent per
/// record. A database error fails the whole batch (nothing committed) and the shipper retries it.
/// `recover` is the default `None`: the shipper's checkpoint plus that dedup are enough.
pub struct SqlAuditStore {
    /// The engine the rows are written for, and the audit database.
    identity: AuditIdentity,
    /// The shipped rows this store saw the audit database leave out.
    dropped: Arc<AtomicU64>,
}

impl SqlAuditStore {
    /// The SQL store over the audit database `identity` names.
    pub fn new(identity: AuditIdentity) -> SqlAuditStore {
        SqlAuditStore {
            identity,
            dropped: Arc::default(),
        }
    }

    /// Count the rows left out in `dropped`, which the engine's meters read.
    pub(crate) fn counting(self, dropped: Arc<AtomicU64>) -> Self {
        SqlAuditStore { dropped, ..self }
    }

    /// Map one spool record onto a row: parse the instance id to a UUID (`None` when it is not
    /// one — still recorded), the RFC 3339 `at` to an `OffsetDateTime` (falling back to now on a
    /// malformed value), saturate the `u32` seq into the table's `INTEGER`, and stamp the spool
    /// reference. The deployment id parse is the only hard failure: a non-`dep-…` id cannot be
    /// RLS-scoped.
    fn to_row(
        spool_id: &str,
        record: &sutra_channels::SpoolRecord,
    ) -> Result<sutra_persistence::stores::AuditEventRow, sutra_channels::Diagnostic> {
        let e = &record.event;
        let deployment =
            sutra_persistence::DeploymentId::new(e.deployment_id.clone()).map_err(|err| {
                sutra_channels::Diagnostic::error(
                    sutra_channels::AUDIT_SINK_WRITE_FAILED,
                    format!(
                        "audit event has an unusable deployment id '{}': {err}",
                        e.deployment_id
                    ),
                )
            })?;
        let at = time::OffsetDateTime::parse(&e.at, &time::format_description::well_known::Rfc3339)
            .unwrap_or_else(|_| time::OffsetDateTime::now_utc());
        Ok(sutra_persistence::stores::AuditEventRow {
            deployment,
            instance_id: uuid::Uuid::parse_str(&e.instance_id).ok(),
            seq: e.seq.min(i32::MAX as u32) as i32,
            at,
            event_type: e.event_type.clone(),
            node_id: e.node_id.clone(),
            diagnostic_code: e.diagnostic_code.clone(),
            diagnostic_json: e.diagnostic_json.clone(),
            payload_json: e.payload_json.clone(),
            spool_ref: Some(record.reference(spool_id)),
            // The pass the event came from. `at` is kept to the microsecond, the
            // column's precision, so the batch's own comparison agrees with the database's.
            attempt: e.attempt.as_ref().map(|a| {
                let at = time::OffsetDateTime::parse(
                    &a.at,
                    &time::format_description::well_known::Rfc3339,
                )
                .unwrap_or(at);
                let micros = at.nanosecond() / 1_000 * 1_000;
                sutra_persistence::stores::AuditRowAttempt {
                    id: a.id.clone(),
                    base: a.base.min(i32::MAX as u32) as i32,
                    at: at.replace_nanosecond(micros).unwrap_or(at),
                }
            }),
            undecided: e.undecided.clone(),
            masked_json: (!e.masked.is_empty())
                .then(|| sutra_executor::listener::masked_list_to_json(&e.masked).to_string()),
            redaction_off: e.redaction_off,
            point: e.point.as_ref().map(|p| p.name.clone()),
            point_key: e.point.as_ref().and_then(|p| p.key.clone()),
            fields_json: e
                .point
                .as_ref()
                .map(|p| serde_json::json!(p.fields).to_string()),
            correlation_json: (e.point.is_some() && !e.correlation.is_empty())
                .then(|| serde_json::json!(e.correlation).to_string()),
            trace_id: e.trace_id.clone(),
        })
    }
}

impl sutra_channels::AuditSink for SqlAuditStore {
    fn name(&self) -> &str {
        "sql"
    }

    /// One transaction for the batch. A record whose deployment id cannot be scoped can never be
    /// written, by this attempt or any retry, so it is logged (ERROR, with its spool reference)
    /// and left out; every other failure fails the batch for the shipper to retry.
    fn ship<'a>(
        &'a self,
        spool_id: &'a str,
        records: &'a [sutra_channels::SpoolRecord],
    ) -> sutra_channels::BoxFuture<'a, Result<(), sutra_channels::Diagnostic>> {
        Box::pin(async move {
            let mut rows = Vec::with_capacity(records.len());
            for record in records {
                match Self::to_row(spool_id, record) {
                    Ok(row) => rows.push(row),
                    Err(d) => tracing::error!(
                        code = d.code.as_str(),
                        spool_ref = %record.reference(spool_id),
                        "{}",
                        d.message
                    ),
                }
            }
            if rows.is_empty() {
                return Ok(());
            }
            // Asked once for the batch: while the engine is not known nothing is stored.
            let owner = self.identity.owner().await?;
            let store = sutra_persistence::stores::PgAuditEventStore::new(
                self.identity.audit_pool().clone(),
                owner,
            );
            let batch = store.insert_shipped(&rows).await.map_err(|err| {
                sutra_channels::Diagnostic::error(
                    sutra_channels::AUDIT_SINK_WRITE_FAILED,
                    format!("audit_event shipped batch failed: {err}"),
                )
            })?;
            report_dropped(&self.dropped, &batch.dropped);
            Ok(())
        })
    }
}

/// Count the rows the database left out, and name the first of each instance's.
fn report_dropped(total: &AtomicU64, dropped: &[sutra_persistence::stores::DroppedAuditRow]) {
    total.fetch_add(dropped.len() as u64, Ordering::Relaxed);
    let mut named = BTreeSet::new();
    for row in dropped {
        if !named.insert((row.deployment.as_str(), row.instance_id)) {
            continue;
        }
        tracing::warn!(
            code = ROW_DROPPED,
            deployment = %row.deployment.as_str(),
            instance = %row.instance_id.map(|id| id.to_string()).unwrap_or_default(),
            seq = row.seq,
            event_type = %row.event_type,
            spool_ref = %row.spool_ref,
            "an audit row was not stored, or a migration has moved it: another row holds its number"
        );
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn each_store_counts_its_own_rows() {
        let pool = sqlx::PgPool::connect_lazy("postgres://u:p@127.0.0.1:1/db").expect("a pool");
        let counters: [Arc<AtomicU64>; 2] = Default::default();
        let [first, second] = [0, 1].map(|n| {
            SqlAuditStore::new(AuditIdentity::new(pool.clone(), pool.clone()))
                .counting(Arc::clone(&counters[n]))
        });
        let row = sutra_persistence::stores::DroppedAuditRow {
            deployment: sutra_persistence::DeploymentId::new(
                "dep-000000000000000000000001".to_string(),
            )
            .expect("a deployment id"),
            instance_id: None,
            seq: 1,
            event_type: "NODE_ENTERED".into(),
            spool_ref: "spool:1".into(),
        };
        report_dropped(&first.dropped, std::slice::from_ref(&row));
        report_dropped(&second.dropped, &[row.clone(), row]);
        assert_eq!(
            counters.map(|dropped| dropped.load(Ordering::Relaxed)),
            [1, 2]
        );
    }

    /// The SQL row holds what the record says about itself: undecided, the masked list and the
    /// redaction mark.
    #[test]
    fn the_sql_row_keeps_the_marks() {
        let record = sutra_channels::SpoolRecord {
            n: 7,
            reference: None,
            event: sutra_channels::AuditEvent {
                deployment_id: "dep-000000000000000000000001".into(),
                instance_id: "11111111-1111-1111-1111-111111111111".into(),
                seq: 3,
                at: "2026-07-19T12:00:00Z".into(),
                event_type: "NODE_ENTERED".into(),
                undecided: Some("behind".into()),
                masked: vec![sutra_executor::listener::MaskedItem::new(
                    sutra_executor::listener::MaskedPart::Payload,
                    "SUTRA.TEST.MASKED",
                )],
                redaction_off: true,
                ..Default::default()
            },
        };
        let row = SqlAuditStore::to_row("spool-a", &record).unwrap();
        assert_eq!(row.undecided.as_deref(), Some("behind"));
        assert!(row.masked_json.unwrap().contains("SUTRA.TEST.MASKED"));
        assert!(row.redaction_off);

        let plain = sutra_channels::SpoolRecord {
            n: 8,
            reference: None,
            event: sutra_channels::AuditEvent {
                masked: Vec::new(),
                undecided: None,
                redaction_off: false,
                ..record.event
            },
        };
        let row = SqlAuditStore::to_row("spool-a", &plain).unwrap();
        assert_eq!((row.undecided, row.masked_json), (None, None));
        assert_eq!((row.point, row.fields_json), (None, None));
    }

    /// A point's row holds its name, key, fields, correlation keys and trace id.
    #[test]
    fn the_sql_row_keeps_the_point() {
        let record = sutra_channels::SpoolRecord {
            n: 1,
            reference: None,
            event: sutra_channels::AuditEvent {
                deployment_id: "dep-000000000000000000000001".into(),
                event_type: "POINT".into(),
                correlation: [("orderRef".to_string(), "R-1".to_string())].into(),
                point: Some(Box::new(sutra_channels::AuditPoint {
                    name: "in.partner.reply".into(),
                    key: Some("A-17".into()),
                    fields: [("count".to_string(), serde_json::json!(3))].into(),
                })),
                trace_id: Some("4bf9".into()),
                ..Default::default()
            },
        };
        let row = SqlAuditStore::to_row("spool-a", &record).unwrap();
        assert_eq!(row.point.as_deref(), Some("in.partner.reply"));
        assert_eq!(row.point_key.as_deref(), Some("A-17"));
        assert_eq!(row.fields_json.as_deref(), Some(r#"{"count":3}"#));
        assert_eq!(
            row.correlation_json.as_deref(),
            Some(r#"{"orderRef":"R-1"}"#)
        );
        assert_eq!(row.trace_id.as_deref(), Some("4bf9"));
    }
}
