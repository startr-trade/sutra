//! The redaction-off window records itself: it opens with an audit event that is durable before
//! the first step runs, it is announced in the log every hour, and its end is an audit event too,
//! whether the engine saw the instant pass or found it passed at the next start.
//!
//! The last recorded state is `redaction.json` in the audit spool's directory, so a restart in an
//! unchanged window writes nothing twice, and a window that was seen to end does not open again,
//! also when the clock has been set back since.

use std::collections::BTreeSet;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant};

use serde_json::{json, Value};
use sutra_channels::audit_spool::{write_atomically, AuditSpoolSender, SpoolError};
use sutra_channels::{AuditEvent, RedactionWindow};
use sutra_executor::DeploymentId;
use time::format_description::well_known::Rfc3339;
use time::OffsetDateTime;

use crate::config::{AuditConfig, AuditRedactionConfig, AuditRedactionOff};

/// The audit event of a window that opened, or whose instant, reason or scope changed.
pub(crate) const EVENT_REDACTION_OFF: &str = "AUDIT_REDACTION_OFF";
/// The audit event of a window that ended.
pub(crate) const EVENT_REDACTION_RESTORED: &str = "AUDIT_REDACTION_RESTORED";
/// The WARN at start and every hour while a window is open.
const REDACTION_OFF: &str = "SUTRA.AUDIT.REDACTION_OFF";
/// The last recorded state, in the spool directory.
const STATE_FILE: &str = "redaction.json";

const WARN_EVERY: Duration = Duration::from_secs(3600);
const TICK: Duration = Duration::from_secs(1);

/// Where the window's events are written: the spool, and the store names it serves.
pub(crate) struct RedactionRecords {
    pub(crate) spool: AuditSpoolSender,
    pub(crate) dir: PathBuf,
    pub(crate) stores: Vec<String>,
}

/// Where a recorded window stands.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum RecordedWindowState {
    Open,
    /// Over; the event that says so is not yet synced.
    Ended,
    Restored,
}

/// What `redaction.json` holds.
#[derive(Debug, Clone, PartialEq, Eq)]
struct RecordedWindow {
    until: String,
    reason: String,
    deployments: BTreeSet<String>,
    state: RecordedWindowState,
    /// The latest instant at which a window was seen to end. It is never lowered and is kept
    /// when a new window is written.
    ended_through: Option<OffsetDateTime>,
}

impl RecordedWindow {
    fn of(off: &AuditRedactionOff) -> RecordedWindow {
        RecordedWindow {
            until: off.until.format(&Rfc3339).unwrap_or_default(),
            reason: off.reason.clone(),
            deployments: off.deployments.clone(),
            state: RecordedWindowState::Open,
            ended_through: None,
        }
    }

    fn instant(&self) -> Option<OffsetDateTime> {
        OffsetDateTime::parse(&self.until, &Rfc3339).ok()
    }

    /// The same window, over: `ended_through` is raised to its instant.
    fn ended(&self) -> RecordedWindow {
        RecordedWindow {
            state: RecordedWindowState::Ended,
            ended_through: self.ended_through.max(self.instant()),
            ..self.clone()
        }
    }

    /// Whether a window until `until` may no longer be opened: one has been seen to end at or
    /// after that instant, or this window, closed, was for that instant (its configuration may
    /// have been removed before its end).
    fn refuses(&self, until: OffsetDateTime) -> bool {
        self.ended_through.is_some_and(|ended| until <= ended)
            || (self.state == RecordedWindowState::Restored && self.instant() == Some(until))
    }

    fn read(dir: &Path) -> Option<RecordedWindow> {
        let text = std::fs::read_to_string(dir.join(STATE_FILE)).ok()?;
        let value: Value = serde_json::from_str(&text).ok()?;
        Some(RecordedWindow {
            until: value["until"].as_str()?.to_string(),
            reason: value["reason"].as_str()?.to_string(),
            deployments: value["deployments"]
                .as_array()?
                .iter()
                .filter_map(|d| d.as_str().map(str::to_string))
                .collect(),
            state: match value["state"].as_str() {
                Some("open") => RecordedWindowState::Open,
                Some("ended") => RecordedWindowState::Ended,
                _ => RecordedWindowState::Restored,
            },
            ended_through: value["endedThrough"]
                .as_str()
                .and_then(|at| OffsetDateTime::parse(at, &Rfc3339).ok()),
        })
    }

    /// Written whole. A failure is logged and no more: the event is then written again at the
    /// next start, which is harmless.
    fn write(&self, dir: &Path) {
        let mut body = json!({
            "until": self.until,
            "reason": self.reason,
            "deployments": self.deployments,
            "state": match self.state {
                RecordedWindowState::Open => "open",
                RecordedWindowState::Ended => "ended",
                RecordedWindowState::Restored => "restored",
            },
        });
        if let Some(ended) = self.ended_through {
            body["endedThrough"] = Value::String(ended.format(&Rfc3339).unwrap_or_default());
        }
        if let Err(e) = write_atomically(&dir.join(STATE_FILE), body.to_string().as_bytes()) {
            tracing::warn!(error = %e, "{STATE_FILE} could not be written");
        }
    }

    fn detail(&self, key: &str, value: &str) -> Value {
        let mut detail = json!({
            "reason": self.reason,
            "until": self.until,
            "deployments": self.deployments,
        });
        detail[key] = Value::String(value.to_string());
        detail
    }
}

impl RedactionRecords {
    /// One event without an instance, under the engine's own deployment id, to every store.
    fn append(&self, event_type: &str, detail: &Value) {
        let at = OffsetDateTime::now_utc()
            .format(&Rfc3339)
            .unwrap_or_default();
        for sink in &self.stores {
            self.spool.append(AuditEvent {
                sink: sink.clone(),
                deployment_id: DeploymentId::system().value().to_string(),
                at: at.clone(),
                event_type: event_type.to_string(),
                diagnostic_json: Some(detail.to_string()),
                payload_json: "{}".to_string(),
                ..Default::default()
            });
        }
    }

    /// Wait until what was appended is synced. Callable from any thread, inside a runtime or
    /// not.
    fn sync(&self) -> Result<(), SpoolError> {
        let barrier = self.spool.barrier();
        std::thread::spawn(move || {
            tokio::runtime::Builder::new_current_thread()
                .enable_time()
                .build()
                .map_err(SpoolError::Io)?
                .block_on(barrier)
        })
        .join()
        .unwrap_or_else(|_| {
            Err(SpoolError::Io(std::io::Error::other(
                "barrier thread failed",
            )))
        })
    }
}

/// Record what this start finds, before the first step runs, and give the process's window. A
/// window whose opening event cannot be made durable is not opened: no clear record without the
/// event that announces it. `records` is `None` for an engine without an audit store.
pub(crate) fn record_start(
    records: Option<&RedactionRecords>,
    redaction: &AuditRedactionConfig,
) -> Arc<RedactionWindow> {
    let now = OffsetDateTime::now_utc();
    let closed = Arc::new(RedactionWindow::closed());
    let mut recorded = records.and_then(|r| RecordedWindow::read(&r.dir));
    let wanted = redaction.off.as_ref().map(RecordedWindow::of);

    // A window recorded as ended without its event, or as open and not continued by this start
    // because it has passed or is no longer configured, is closed here.
    if let (Some(records), Some(window)) = (records, recorded.as_mut()) {
        let over = window.state == RecordedWindowState::Ended
            || (window.state == RecordedWindowState::Open
                && window.instant().is_some_and(|until| until <= now));
        let removed = window.state == RecordedWindowState::Open && wanted.is_none();
        if over || removed {
            // Written before the event: a stop in between must not leave the window open.
            if over {
                *window = window.ended();
                window.write(&records.dir);
            }
            let cause = if over { "found-expired" } else { "removed" };
            records.append(EVENT_REDACTION_RESTORED, &window.detail("cause", cause));
            match records.sync() {
                Ok(()) => {
                    window.state = RecordedWindowState::Restored;
                    window.write(&records.dir);
                }
                Err(e) => tracing::error!(
                    error = %e,
                    "the end of the redaction-off window could not be recorded; it is tried \
                     again at the next start"
                ),
            }
        }
    }

    let (Some(off), Some(mut wanted)) = (&redaction.off, wanted) else {
        return closed;
    };
    if recorded.as_ref().is_some_and(|r| r.refuses(off.until)) {
        tracing::warn!(
            code = REDACTION_OFF,
            until = %wanted.until,
            "this window has ended before; redaction stays on; a new window needs a later \
             instant"
        );
        return closed;
    }
    if let Some(records) = records {
        // What has ended before stays with the window written, and does not make it another one.
        wanted.ended_through = recorded.as_ref().and_then(|r| r.ended_through);
        let still_open = recorded.as_ref().filter(|r| {
            r.state == RecordedWindowState::Open && r.instant().is_some_and(|until| until > now)
        });
        if still_open != Some(&wanted) {
            let change = if still_open.is_some() {
                "changed"
            } else {
                "opened"
            };
            records.append(EVENT_REDACTION_OFF, &wanted.detail("change", change));
            if let Err(e) = records.sync() {
                tracing::error!(
                    code = REDACTION_OFF,
                    error = %e,
                    "the audit spool cannot record the redaction-off window: the engine starts \
                     with redaction on"
                );
                return closed;
            }
            wanted.write(&records.dir);
        }
    }
    Arc::new(RedactionWindow::open(
        off.until,
        off.deployments.clone(),
        now,
    ))
}

/// WARN for each scope entry that names none of `deployments` (`(id, module key)`): it may be
/// deployed later.
pub(crate) fn warn_unmatched_scope(
    redaction: &AuditRedactionConfig,
    deployments: &[(String, String)],
) {
    let Some(off) = &redaction.off else { return };
    for entry in &off.deployments {
        if !deployments
            .iter()
            .any(|(id, module_key)| id == entry || module_key == entry)
        {
            tracing::warn!(
                entry = %entry,
                "sutra.audit.redaction.deployments names no deployment the engine has"
            );
        }
    }
}

/// The hourly WARN of an open window: what it covers that the engine cannot remove afterwards,
/// and the stores that keep its records until they are removed.
fn warn_open(off: &AuditRedactionOff, unbounded: &[&str]) {
    let kept = if unbounded.is_empty() {
        String::new()
    } else {
        format!(
            " These audit stores have no retention and keep the clear records until they are \
             removed: {}.",
            unbounded.join(", ")
        )
    };
    tracing::warn!(
        code = REDACTION_OFF,
        until = %off.until.format(&Rfc3339).unwrap_or_default(),
        reason = %off.reason,
        "redaction is off: logs, traces and audit records hold clear values. The engine cannot \
         remove those in logs, traces and, where one is configured, the telemetry audit store.\
         {kept}"
    );
}

/// The configured audit stores that keep every record.
fn unbounded_stores(audit: &AuditConfig) -> Vec<&'static str> {
    let mut stores = Vec::new();
    if audit.sql.url.is_some() && audit.retention.retention.is_none() {
        stores.push("sql");
    }
    let files = audit.spool.files.as_ref();
    if files.is_some_and(|f| f.retention.is_none())
        || (files.is_none() && audit.jsonl_path.is_some())
    {
        stores.push("jsonl");
    }
    stores
}

/// Announce an open window at once and every hour, and record its end. `None` when no window is
/// open.
pub(crate) fn spawn_redaction_recorder(
    handle: &tokio::runtime::Handle,
    window: Arc<RedactionWindow>,
    records: Option<RedactionRecords>,
    audit: &AuditConfig,
) -> Option<tokio::task::JoinHandle<()>> {
    window.open_until()?;
    let off = audit.redaction.off.clone()?;
    let unbounded = unbounded_stores(audit);
    warn_open(&off, &unbounded);
    Some(handle.spawn(async move {
        let mut warned = Instant::now();
        while window.open_until().is_some() {
            tokio::time::sleep(TICK).await;
            if warned.elapsed() >= WARN_EVERY {
                warn_open(&off, &unbounded);
                warned = Instant::now();
            }
        }
        tracing::info!("the redaction-off window has ended: redaction is on");
        let Some(records) = records else { return };
        // A window opens only with an instant later than every one seen to end, so its own is
        // the new `ended_through`. Written before the event: from here on no start opens it.
        let mut ended = RecordedWindow::of(&off).ended();
        ended.write(&records.dir);
        records.append(EVENT_REDACTION_RESTORED, &ended.detail("cause", "expired"));
        match records.spool.barrier().await {
            Ok(()) => {
                ended.state = RecordedWindowState::Restored;
                ended.write(&records.dir);
            }
            // Left recorded as ended: the next start records the end as found.
            Err(e) => tracing::error!(
                error = %e,
                "the end of the redaction-off window could not be recorded"
            ),
        }
    }))
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use sutra_channels::audit_spool::{AuditSpool, AuditSpoolConfig, SpoolFaultInjector};

    use super::*;

    fn records(faults: Option<Arc<SpoolFaultInjector>>) -> (AuditSpool, RedactionRecords) {
        let dir = std::env::temp_dir().join(format!("sutra-redaction-{}", uuid::Uuid::new_v4()));
        let config = AuditSpoolConfig {
            dir: dir.clone(),
            sync_linger: Duration::ZERO,
            sync_timeout: Duration::from_millis(300),
            sinks: ["sql".to_string()].into(),
            ..Default::default()
        };
        let spool = AuditSpool::open_with_faults(config, faults).expect("spool");
        let records = RedactionRecords {
            spool: spool.sender(),
            dir,
            stores: vec!["sql".to_string()],
        };
        (spool, records)
    }

    fn configured(until: OffsetDateTime) -> AuditRedactionConfig {
        AuditRedactionConfig {
            off: Some(AuditRedactionOff {
                until,
                reason: "tracing a fault".to_string(),
                deployments: BTreeSet::new(),
            }),
            ..Default::default()
        }
    }

    fn events(spool: &AuditSpool) -> Vec<(String, Value)> {
        spool
            .reader(0)
            .next_batch(100, spool.durable_through(), usize::MAX)
            .expect("read")
            .into_iter()
            .map(|r| {
                let detail = r.event.diagnostic_json.as_deref().unwrap_or("null");
                (
                    r.event.event_type.clone(),
                    serde_json::from_str(detail).expect("json"),
                )
            })
            .collect()
    }

    #[test]
    fn each_change_of_the_window_is_recorded_once() {
        let (spool, records) = records(None);
        let until = OffsetDateTime::now_utc() + time::Duration::hours(1);
        let open = record_start(Some(&records), &configured(until));
        assert!(open.open_until().is_some());
        // A restart in the same window writes nothing.
        record_start(Some(&records), &configured(until));
        record_start(
            Some(&records),
            &configured(until + time::Duration::minutes(1)),
        );
        let off = record_start(Some(&records), &AuditRedactionConfig::default());
        assert!(off.open_until().is_none());
        record_start(Some(&records), &AuditRedactionConfig::default());
        let written: Vec<(String, String)> = events(&spool)
            .into_iter()
            .map(|(event, detail)| {
                let what = detail["change"].as_str().or(detail["cause"].as_str());
                (event, what.expect("change or cause").to_string())
            })
            .collect();
        let expected = [
            (EVENT_REDACTION_OFF, "opened"),
            (EVENT_REDACTION_OFF, "changed"),
            (EVENT_REDACTION_RESTORED, "removed"),
        ]
        .map(|(a, b)| (a.to_string(), b.to_string()));
        assert_eq!(written, expected);
        let _ = std::fs::remove_dir_all(&records.dir);
    }

    #[test]
    fn a_window_that_ended_while_the_engine_was_down_is_recorded_as_found() {
        let (spool, records) = records(None);
        RecordedWindow {
            until: "2020-01-01T00:00:00Z".to_string(),
            reason: "tracing a fault".to_string(),
            deployments: BTreeSet::new(),
            state: RecordedWindowState::Open,
            ended_through: None,
        }
        .write(&records.dir);
        record_start(Some(&records), &AuditRedactionConfig::default());
        let written = events(&spool);
        assert_eq!(written.len(), 1);
        assert_eq!(written[0].0, EVENT_REDACTION_RESTORED);
        assert_eq!(written[0].1["cause"], "found-expired");
        let _ = std::fs::remove_dir_all(&records.dir);
    }

    #[test]
    fn a_window_the_spool_cannot_record_is_not_opened() {
        let faults = Arc::new(SpoolFaultInjector::default());
        let (_spool, records) = records(Some(Arc::clone(&faults)));
        faults.fail_next_syncs(1_000_000);
        let until = OffsetDateTime::now_utc() + time::Duration::hours(1);
        let window = record_start(Some(&records), &configured(until));
        assert!(window.open_until().is_none());
        assert!(RecordedWindow::read(&records.dir).is_none());
        let _ = std::fs::remove_dir_all(&records.dir);
    }

    /// The state file as it is on disk, with `endedThrough` when a window was seen to end.
    fn write_state(dir: &Path, state: &str, until: OffsetDateTime, ended_through: bool) {
        let until = until.format(&Rfc3339).expect("instant");
        let mut body = json!({
            "until": until,
            "reason": "tracing a fault",
            "deployments": [],
            "state": state,
        });
        if ended_through {
            body["endedThrough"] = json!(until);
        }
        std::fs::write(dir.join(STATE_FILE), body.to_string()).expect("state file");
    }

    /// The window's events as `(event type, change or cause)`.
    fn changes(spool: &AuditSpool) -> Vec<(String, String)> {
        events(spool)
            .into_iter()
            .map(|(event, detail)| {
                let what = detail["change"].as_str().or(detail["cause"].as_str());
                (event, what.expect("change or cause").to_string())
            })
            .collect()
    }

    /// An instant ahead of the clock that an ended window names is what a clock set back looks
    /// like.
    #[test]
    fn an_ended_window_is_not_opened_again_with_the_clock_set_back() {
        let (spool, records) = records(None);
        let until = OffsetDateTime::now_utc() + time::Duration::hours(1);
        write_state(&records.dir, "restored", until, true);
        let window = record_start(Some(&records), &configured(until));
        assert!(window.open_until().is_none());
        let other_offset = until.to_offset(time::UtcOffset::from_hms(2, 0, 0).expect("offset"));
        let window = record_start(Some(&records), &configured(other_offset));
        assert!(window.open_until().is_none());
        assert!(changes(&spool).is_empty());
        let _ = std::fs::remove_dir_all(&records.dir);
    }

    #[test]
    fn a_window_that_ended_without_its_event_is_recorded_and_stays_closed() {
        let (spool, records) = records(None);
        let until = OffsetDateTime::now_utc() + time::Duration::hours(1);
        write_state(&records.dir, "ended", until, true);
        let window = record_start(Some(&records), &configured(until));
        assert!(window.open_until().is_none());
        assert_eq!(
            changes(&spool),
            [(
                EVENT_REDACTION_RESTORED.to_string(),
                "found-expired".to_string()
            )]
        );
        let _ = std::fs::remove_dir_all(&records.dir);
    }

    #[test]
    fn a_removed_window_needs_a_new_instant() {
        let (spool, records) = records(None);
        let until = OffsetDateTime::now_utc() + time::Duration::hours(1);
        record_start(Some(&records), &configured(until));
        record_start(Some(&records), &AuditRedactionConfig::default());
        let again = record_start(Some(&records), &configured(until));
        assert!(again.open_until().is_none());
        let later = record_start(
            Some(&records),
            &configured(until + time::Duration::minutes(1)),
        );
        assert!(later.open_until().is_some());
        let expected = [
            (EVENT_REDACTION_OFF, "opened"),
            (EVENT_REDACTION_RESTORED, "removed"),
            (EVENT_REDACTION_OFF, "opened"),
        ]
        .map(|(a, b)| (a.to_string(), b.to_string()));
        assert_eq!(changes(&spool), expected);
        let _ = std::fs::remove_dir_all(&records.dir);
    }

    #[test]
    fn an_older_window_stays_ended_after_a_newer_one() {
        let (_spool, records) = records(None);
        let first = OffsetDateTime::now_utc() + time::Duration::hours(1);
        let second = first + time::Duration::hours(1);
        write_state(&records.dir, "restored", first, true);
        let window = record_start(Some(&records), &configured(second));
        assert!(window.open_until().is_some());
        record_start(Some(&records), &AuditRedactionConfig::default());
        let window = record_start(Some(&records), &configured(first));
        assert!(window.open_until().is_none());
        let _ = std::fs::remove_dir_all(&records.dir);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn the_end_is_written_before_its_event() {
        let faults = Arc::new(SpoolFaultInjector::default());
        let (_spool, records) = records(Some(Arc::clone(&faults)));
        let dir = records.dir.clone();
        let redaction = configured(OffsetDateTime::now_utc() + time::Duration::seconds(1));
        let window = record_start(Some(&records), &redaction);
        assert!(window.open_until().is_some());
        faults.fail_next_syncs(1_000_000);
        let audit = AuditConfig {
            redaction,
            ..Default::default()
        };
        spawn_redaction_recorder(
            &tokio::runtime::Handle::current(),
            window,
            Some(records),
            &audit,
        )
        .expect("an open window has its recorder")
        .await
        .expect("recorder");
        let recorded = RecordedWindow::read(&dir).expect("state file");
        assert_eq!(recorded.state, RecordedWindowState::Ended);
        assert_eq!(recorded.ended_through, recorded.instant());
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn a_file_without_ended_through_is_read() {
        let (_spool, records) = records(None);
        let until = OffsetDateTime::now_utc() + time::Duration::hours(1);
        write_state(&records.dir, "open", until, false);
        let recorded = RecordedWindow::read(&records.dir).expect("state file");
        assert_eq!(recorded.state, RecordedWindowState::Open);
        assert_eq!(recorded.ended_through, None);
        let _ = std::fs::remove_dir_all(&records.dir);
    }

    #[test]
    fn an_engine_without_an_audit_store_opens_its_window() {
        let until = OffsetDateTime::now_utc() + time::Duration::hours(1);
        assert!(record_start(None, &configured(until))
            .open_until()
            .is_some());
    }
}
