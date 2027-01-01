//! Removing the records written while redaction was off: their values go, the records and their
//! lists of what was masked stay, so the trail is whole.
//!
//! It reaches what the engine owns: the audit database, the audit files and the spool. What went
//! to the observability backend (logs, traces, a telemetry audit store) is governed there.
//!
//! The steps run in order and each can be repeated: catch the stores up with the spool, empty the
//! database's rows, write the files anew, delete the shipped spool segments, record the call.

use std::collections::{BTreeSet, HashSet};
use std::sync::Arc;
use std::time::{Duration, Instant};

use axum::http::StatusCode;
use axum::Json;
use serde_json::{json, Value};
use sutra_channels::audit_spool::{AuditSpoolSender, SpoolDropped};
use sutra_channels::{
    AuditEvent, ClearErased, ClearFilter, JsonlFileStore, RedactionWindow, ShipperProgress,
};
use sutra_executor::DeploymentId;
use sutra_persistence::stores::{ClearRecordRange, PgAuditEventStore};
use time::format_description::well_known::Rfc3339;
use time::OffsetDateTime;

use crate::server::OwnAudit;

/// The refusal of a removal while this engine still writes clear records.
pub(crate) const REDACTION_STILL_OFF: &str = "SUTRA.ADMIN.AUDIT.REDACTION_STILL_OFF";
/// The audit event of a removal.
const CLEAR_RECORDS_ERASED: &str = "SUTRA.AUDIT.CLEAR_RECORDS_ERASED";
/// How long the stores have to take what the spool holds.
const CATCH_UP: Duration = Duration::from_secs(30);

/// What the removal needs beside the spool and the audit database.
#[derive(Clone)]
pub(crate) struct ClearRecords {
    pub(crate) window: Arc<RedactionWindow>,
    /// Every store's shipper.
    pub(crate) shippers: Vec<ShipperProgress>,
    /// The audit file store, when there is one.
    pub(crate) files: Option<Arc<JsonlFileStore>>,
    /// Rows emptied per statement.
    pub(crate) batch: u32,
}

impl Default for ClearRecords {
    fn default() -> ClearRecords {
        ClearRecords {
            window: Arc::new(RedactionWindow::closed()),
            shippers: Vec::new(),
            files: None,
            batch: 10_000,
        }
    }
}

impl ClearRecords {
    /// The shipper of the file store, when there is one: its sink is `jsonl`.
    pub(crate) fn file_shipper(&self) -> Option<&ShipperProgress> {
        self.shippers.iter().find(|s| s.sink() == "jsonl")
    }
}

/// What the file and spool steps of a subject erasure did.
#[derive(Default)]
pub(crate) struct ClearOfInstances {
    pub file_records: u64,
    pub files_skipped: Vec<String>,
    pub spool_quarantined: Vec<String>,
}

type Answer = (StatusCode, Json<Value>);

fn refusal(status: StatusCode, message: String) -> Answer {
    (status, Json(json!({ "error": message })))
}

/// Make everything spooled so far durable in every store.
pub(crate) async fn catch_up(
    spool: &AuditSpoolSender,
    shippers: &[ShipperProgress],
) -> Result<(), String> {
    let deadline = Instant::now() + CATCH_UP;
    spool.barrier().await.map_err(|e| e.to_string())?;
    let through = spool.durable_through();
    for shipper in shippers {
        shipper
            .ship_through(through, deadline.saturating_duration_since(Instant::now()))
            .await
            .map_err(|d| d.message)?;
    }
    Ok(())
}

async fn erase_files(
    files: &Arc<JsonlFileStore>,
    filter: ClearFilter,
) -> Result<ClearErased, String> {
    let files = Arc::clone(files);
    tokio::task::spawn_blocking(move || files.erase_clear(&filter))
        .await
        .map_err(|e| e.to_string())?
        .map_err(|e| format!("audit files: {e}"))
}

/// Empties the clear records of `instances` in the files and the spool. Waits for nothing: the
/// caller has settled them.
pub(crate) async fn erase_for_instances(
    records: &ClearRecords,
    spool: &AuditSpoolSender,
    instances: HashSet<String>,
) -> Result<ClearOfInstances, String> {
    let mut done = ClearOfInstances::default();
    if let Some(files) = &records.files {
        let filter = ClearFilter {
            instances: Some(instances.clone()),
            ..ClearFilter::default()
        };
        let erased = erase_files(files, filter).await?;
        done.file_records = erased.records;
        done.files_skipped = erased
            .skipped
            .iter()
            .map(|p| p.display().to_string())
            .collect();
    }
    let spooled = spool
        .erase_clear_of(Arc::new(instances))
        .await
        .map_err(|e| format!("audit spool: {e}"))?;
    done.spool_quarantined = spooled.dropped.quarantined;
    Ok(done)
}

/// The body of `POST /admin/audit/clear-records/erase`.
#[derive(Debug, Default)]
struct ClearRequest {
    range: ClearRecordRange,
    deployment_id: Option<String>,
    dry_run: bool,
}

impl ClearRequest {
    fn parse(body: &Value) -> Result<ClearRequest, String> {
        let Some(body) = body.as_object() else {
            return Err("the body is a JSON object".to_string());
        };
        // A misspelled bound would widen the removal, so an unknown member is refused.
        if let Some(unknown) = body
            .keys()
            .find(|k| !["from", "to", "deploymentId", "dryRun"].contains(&k.as_str()))
        {
            return Err(format!("unknown member '{unknown}'"));
        }
        let instant = |key: &str| match body.get(key) {
            None | Some(Value::Null) => Ok(None),
            Some(value) => value
                .as_str()
                .and_then(|s| OffsetDateTime::parse(s, &Rfc3339).ok())
                .map(Some)
                .ok_or_else(|| format!("'{key}' is an RFC 3339 instant")),
        };
        let deployment_id = match body.get("deploymentId") {
            None | Some(Value::Null) => None,
            Some(value) => Some(
                value
                    .as_str()
                    .filter(|d| sutra_persistence::DeploymentId::new(*d).is_ok())
                    .ok_or("'deploymentId' is a deployment id (dep-<24 hex>)")?
                    .to_string(),
            ),
        };
        let dry_run = match body.get("dryRun") {
            None | Some(Value::Null) => false,
            Some(value) => value.as_bool().ok_or("'dryRun' is a boolean")?,
        };
        Ok(ClearRequest {
            range: ClearRecordRange {
                from: instant("from")?,
                to: instant("to")?,
            },
            deployment_id,
            dry_run,
        })
    }
}

/// The database step: every deployment the audit database or this engine knows, in batches.
async fn erase_rows(
    store: &PgAuditEventStore,
    live: &[String],
    request: &ClearRequest,
    batch: u32,
) -> Result<u64, String> {
    let deployments: BTreeSet<String> = match &request.deployment_id {
        Some(named) => [named.clone()].into(),
        None => store
            .list_deployments()
            .await
            .map_err(|e| e.to_string())?
            .into_iter()
            .map(|d| d.id.as_str().to_string())
            .chain(live.iter().cloned())
            .collect(),
    };
    let mut erased = 0;
    for id in deployments {
        let Ok(deployment) = sutra_persistence::DeploymentId::new(&id) else {
            continue;
        };
        if request.dry_run {
            erased += store
                .count_clear_records(&deployment, &request.range)
                .await
                .map_err(|e| e.to_string())?;
            continue;
        }
        loop {
            let done = store
                .erase_clear_batch(&deployment, &request.range, None, i64::from(batch))
                .await
                .map_err(|e| e.to_string())?;
            erased += done;
            if done < u64::from(batch) {
                break;
            }
        }
    }
    Ok(erased)
}

/// What the answer says of what this call cannot reach.
fn not_removable() -> Value {
    json!([
        { "store": "logs", "find": "sutra.redaction_off" },
        { "store": "traces", "find": "sutra.redaction_off" },
        { "store": "telemetry audit store", "find": "sutra.audit.redaction_off" },
    ])
}

/// What stays in the systems below the stores until they reuse or expire it.
const STAYS_BELOW: &str = "SQL: old row versions until VACUUM has run on audit_event and its \
    pages are reused, the archived write-ahead log, streaming replicas until they have replayed \
    and vacuumed, and backups. Files and spool: blocks of deleted files until reused, snapshots \
    and backups. Files and spool are local to a replica: make the call on each.";

/// `POST /admin/audit/clear-records/erase`.
pub(crate) async fn erase(
    records: &ClearRecords,
    spool: Option<&AuditSpoolSender>,
    audit: Option<&OwnAudit>,
    live: &[String],
    by: &str,
    body: &Value,
) -> Answer {
    if let Some(until) = records.window.open_until() {
        return (
            StatusCode::CONFLICT,
            Json(json!({
                "code": REDACTION_STILL_OFF,
                "error": format!(
                    "redaction is off until {until}: more clear records would follow"
                ),
            })),
        );
    }
    let request = match ClearRequest::parse(body) {
        Ok(request) => request,
        Err(message) => return refusal(StatusCode::BAD_REQUEST, message),
    };
    if let Some(spool) = spool {
        if let Err(e) = catch_up(spool, &records.shippers).await {
            return refusal(
                StatusCode::SERVICE_UNAVAILABLE,
                format!("the audit stores are behind the spool; nothing was erased: {e}"),
            );
        }
    }
    let failed = |step: &str, e: String| {
        refusal(
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("the removal stopped at the {step}, repeat the call: {e}"),
        )
    };

    let rows = match audit {
        None => None,
        Some(audit) => match erase_rows(&audit.store, live, &request, records.batch).await {
            Ok(rows) => Some(rows),
            Err(e) => return failed("audit database", e),
        },
    };
    // Clear records other engines wrote, or none: this call leaves them.
    let elsewhere = match audit {
        None => None,
        Some(audit) => {
            let named = request
                .deployment_id
                .as_deref()
                .and_then(|d| sutra_persistence::DeploymentId::new(d).ok());
            match audit
                .across
                .clear_records_elsewhere(named.as_ref(), &request.range)
                .await
            {
                Ok(found) => Some(found),
                Err(e) => return failed("audit database", e.to_string()),
            }
        }
    };
    let files = match &records.files {
        None => None,
        Some(store) => {
            let filter = ClearFilter {
                from: request.range.from,
                to: request.range.to,
                deployment_id: request.deployment_id.clone(),
                instances: None,
                dry_run: request.dry_run,
            };
            match erase_files(store, filter).await {
                Ok(files) => Some(files),
                Err(e) => return failed("audit files", e),
            }
        }
    };
    let dropped: Option<SpoolDropped> = match spool {
        Some(spool) if !request.dry_run => match spool.drop_shipped_segments().await {
            Ok(dropped) => Some(dropped),
            Err(e) => return failed("audit spool", e.to_string()),
        },
        _ => None,
    };

    let skipped: Vec<String> = files
        .iter()
        .flat_map(|f| &f.skipped)
        .map(|p| p.display().to_string())
        .collect();
    let complete = !request.dry_run
        && skipped.is_empty()
        && dropped
            .as_ref()
            .is_none_or(|d| d.kept.is_empty() && d.quarantined.is_empty());
    let instant = |at: Option<OffsetDateTime>| at.and_then(|at| at.format(&Rfc3339).ok());
    let counts = json!({
        "from": instant(request.range.from),
        "to": instant(request.range.to),
        "deploymentId": request.deployment_id,
        "sqlRecords": rows,
        "fileRecords": files.as_ref().map(|f| f.records),
        "spoolSegments": dropped.as_ref().map(|d| d.deleted),
    });
    let mut answer = json!({
        "dryRun": request.dry_run,
        "complete": complete,
        "sql": rows.map(|records| json!({ "records": records })),
        "files": files.as_ref().map(|f| json!({
            "records": f.records,
            "filesRewritten": f.files_rewritten,
            "skipped": skipped,
        })),
        "spool": spool.map(|spool| json!({
            "id": spool.spool_id(),
            "segmentsDeleted": dropped.as_ref().map(|d| d.deleted),
            "kept": dropped.as_ref().map(|d| d.kept.clone()),
            "quarantined": dropped.as_ref().map(|d| d.quarantined.clone()),
        })),
        "range": { "from": counts["from"], "to": counts["to"] },
        "notRemovable": not_removable(),
        "staysBelow": STAYS_BELOW,
    });

    if let Some(found) = elsewhere.filter(|f| f.without_engine + f.other_engines > 0) {
        answer["recordsElsewhere"] = json!({
            "withoutEngine": found.without_engine,
            "otherEngines": found.other_engines,
        });
    }

    // Recorded last: a call that stopped leaves no event and is repeated.
    match spool {
        Some(spool) if !request.dry_run => {
            let mut detail = counts.clone();
            detail["by"] = Value::String(by.to_string());
            let at = OffsetDateTime::now_utc()
                .format(&Rfc3339)
                .unwrap_or_default();
            for shipper in &records.shippers {
                spool.append(AuditEvent {
                    sink: shipper.sink().to_string(),
                    deployment_id: DeploymentId::system().value().to_string(),
                    at: at.clone(),
                    event_type: CLEAR_RECORDS_ERASED.to_string(),
                    diagnostic_json: Some(detail.to_string()),
                    payload_json: "{}".to_string(),
                    ..Default::default()
                });
            }
            if let Err(e) = spool.barrier().await {
                return failed("audit event", e.to_string());
            }
        }
        Some(_) => {}
        None => answer["auditEvent"] = "no audit store".into(),
    }
    (StatusCode::OK, Json(answer))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_misspelled_bound_is_refused_and_not_ignored() {
        assert!(ClearRequest::parse(&json!({})).is_ok());
        assert!(ClearRequest::parse(&json!({ "form": "2030-01-01T00:00:00Z" })).is_err());
        assert!(ClearRequest::parse(&json!({ "from": "yesterday" })).is_err());
        assert!(ClearRequest::parse(&json!({ "deploymentId": "x" })).is_err());
        assert!(ClearRequest::parse(&json!({ "dryRun": "yes" })).is_err());
        assert!(ClearRequest::parse(&json!([])).is_err());
    }

    #[tokio::test]
    async fn an_open_window_refuses_before_anything_is_read() {
        let now = OffsetDateTime::now_utc();
        let records = ClearRecords {
            window: Arc::new(RedactionWindow::open(
                now + time::Duration::hours(1),
                BTreeSet::new(),
                now,
            )),
            ..ClearRecords::default()
        };
        let (status, body) = erase(&records, None, None, &[], "tester", &json!({})).await;
        assert_eq!(status, StatusCode::CONFLICT);
        assert_eq!(body.0["code"], REDACTION_STILL_OFF);
    }
}
