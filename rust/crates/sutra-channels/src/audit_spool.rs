//! The durable audit spool: every audit event an engine emits is appended here, and fsync'd in
//! groups, before the step that produced it commits. One shipper per configured audit store reads
//! the spool and loads it into that store (or the JSONL files are the store), so the engine's own
//! database never carries audit and a crash between the sync and the commit loses nothing.
//!
//! # Record format
//!
//! One UTF-8 JSON object per line, each line ending in `\n`:
//!
//! ```text
//! {"v":1,"spool":"<id>","n":<u64>,"sink":"<name>","deploymentId":…,"tenant":…,"instanceId":…,
//!  "seq":…,"at":…,"eventType":…,"nodeId":…|null,"diagnosticCode":…|null,
//!  "diagnosticJson":…|null,"payloadJson":"<the exact payload_json string>","correlation":{…}}
//! ```
//!
//! `n` is strictly increasing within one spool and never reused. A reader skips any record whose
//! `n` is not above the highest it has already seen, which makes a batch rewritten after an I/O
//! error harmless. `payloadJson` is the payload string verbatim, so a store row built from a
//! record is byte-for-byte the row the event would have produced directly.
//!
//! The record of a named audit point also has `point`, `fields`, `key` (when it has one) and
//! `traceId` (when known). No other record has them.

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::future::Future;
use std::io::{BufRead, Seek, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use sutra_executor::listener::{masked_list_from_json, masked_list_to_json};

use crate::audit::AuditEvent;
use crate::redaction_window::RedactionWindow;

/// The version of the spool record format, the `v` key of every line.
pub const SPOOL_RECORD_VERSION: u64 = 1;

/// One spooled audit event: its position `n` in the spool and the event itself.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SpoolRecord {
    /// The record's position in its spool: strictly increasing, never reused.
    pub n: u64,
    /// The reference the record brought along, when it did not come through the spool. Never
    /// part of a line: [`SpoolRecord::parse`] leaves it `None`.
    pub reference: Option<String>,
    pub event: AuditEvent,
}

/// Read one key of a parsed line as the type the call site needs; a missing key reads as `null`,
/// so a missing required key is serde's own "invalid type: null" error.
macro_rules! field {
    ($obj:expr, $key:expr) => {
        serde_json::from_value($obj.get($key).cloned().unwrap_or(serde_json::Value::Null))
    };
}

impl SpoolRecord {
    /// Parse one spool line (with or without its trailing newline). Unknown keys are ignored;
    /// a missing or mistyped required key is an error.
    pub fn parse(line: &str) -> Result<SpoolRecord, serde_json::Error> {
        let value: serde_json::Value = serde_json::from_str(line.trim_end_matches(['\n', '\r']))?;
        // A line that is not an object reads as an empty one: its first required key fails.
        let obj = match value {
            serde_json::Value::Object(obj) => obj,
            _ => serde_json::Map::new(),
        };
        let event = AuditEvent {
            sink: field!(obj, "sink")?,
            deployment_id: field!(obj, "deploymentId")?,
            tenant: field!(obj, "tenant")?,
            instance_id: field!(obj, "instanceId")?,
            seq: field!(obj, "seq")?,
            at: field!(obj, "at")?,
            event_type: field!(obj, "eventType")?,
            node_id: field!(obj, "nodeId")?,
            diagnostic_code: field!(obj, "diagnosticCode")?,
            diagnostic_json: field!(obj, "diagnosticJson")?,
            payload_json: field!(obj, "payloadJson")?,
            correlation: match obj.get("correlation") {
                None | Some(serde_json::Value::Null) => Default::default(),
                Some(_) => field!(obj, "correlation")?,
            },
            // Absent on pre-0.9.0 lines and on events outside a pass.
            attempt: match obj.get("attemptId") {
                None | Some(serde_json::Value::Null) => None,
                Some(_) => Some(crate::audit::AuditAttempt {
                    id: field!(obj, "attemptId")?,
                    base: field!(obj, "attemptBase")?,
                    at: field!(obj, "attemptAt")?,
                }),
            },
            ..Default::default()
        };
        let event = AuditEvent {
            point: match obj.get("point") {
                None | Some(serde_json::Value::Null) => None,
                Some(_) => Some(Box::new(crate::audit::AuditPoint {
                    name: field!(obj, "point")?,
                    key: match obj.get("key") {
                        None => None,
                        Some(_) => field!(obj, "key")?,
                    },
                    fields: field!(obj, "fields")?,
                })),
            },
            trace_id: match obj.get("traceId") {
                None => None,
                Some(_) => field!(obj, "traceId")?,
            },
            undecided: match obj.get("undecided") {
                None => None,
                Some(_) => field!(obj, "undecided")?,
            },
            masked: match obj.get("masked") {
                None => Vec::new(),
                Some(_) => {
                    let entries: Vec<serde_json::Value> = field!(obj, "masked")?;
                    masked_list_from_json(&entries)
                }
            },
            redaction_off: match obj.get("redactionOff") {
                None => false,
                Some(_) => field!(obj, "redactionOff")?,
            },
            ..event
        };
        Ok(SpoolRecord {
            n: field!(obj, "n")?,
            reference: None,
            event,
        })
    }

    /// `<spool_id>:<n>`, or the reference the record brought along. Every store keeps it, and
    /// the same reference twice is the same record.
    pub fn reference(&self, spool_id: &str) -> String {
        match &self.reference {
            Some(reference) => reference.clone(),
            None => format!("{spool_id}:{}", self.n),
        }
    }

    /// The record as one spool line of `spool_id`, ending in `\n`.
    pub fn to_line(&self, spool_id: &str) -> String {
        fn s(v: &str) -> String {
            serde_json::Value::String(v.to_string()).to_string()
        }
        fn opt(v: &Option<String>) -> String {
            v.as_deref().map(s).unwrap_or_else(|| "null".to_string())
        }
        let e = &self.event;
        let correlation = serde_json::to_string(&e.correlation).unwrap_or_else(|_| "{}".into());
        // The members of a named audit point; no other record has them.
        let mut point = String::new();
        if let Some(p) = &e.point {
            point.push_str(&format!(",\"point\":{}", s(&p.name)));
            if let Some(key) = &p.key {
                point.push_str(&format!(",\"key\":{}", s(key)));
            }
            let fields = serde_json::to_string(&p.fields).unwrap_or_else(|_| "{}".into());
            point.push_str(&format!(",\"fields\":{fields}"));
            if let Some(trace_id) = &e.trace_id {
                point.push_str(&format!(",\"traceId\":{}", s(trace_id)));
            }
        }
        // Each of these is left out of the line when it has nothing to say.
        let mut marks = String::new();
        if let Some(reason) = &e.undecided {
            marks.push_str(&format!(",\"undecided\":{}", s(reason)));
        }
        if !e.masked.is_empty() {
            let masked = masked_list_to_json(&e.masked);
            marks.push_str(&format!(",\"masked\":{masked}"));
        }
        if e.redaction_off {
            marks.push_str(",\"redactionOff\":true");
        }
        format!(
            "{{\"v\":{SPOOL_RECORD_VERSION},\"spool\":{},\"n\":{},\"sink\":{},\"deploymentId\":{},\
             \"tenant\":{},\"instanceId\":{},\"seq\":{},\"at\":{},\"eventType\":{},\"nodeId\":{},\
             \"diagnosticCode\":{},\"diagnosticJson\":{},\"payloadJson\":{},\"correlation\":{}{point}{}{marks}}}\n",
            s(spool_id),
            self.n,
            s(&e.sink),
            s(&e.deployment_id),
            s(&e.tenant),
            s(&e.instance_id),
            e.seq,
            s(&e.at),
            s(&e.event_type),
            opt(&e.node_id),
            opt(&e.diagnostic_code),
            opt(&e.diagnostic_json),
            s(&e.payload_json),
            correlation,
            match &e.attempt {
                Some(a) => format!(
                    ",\"attemptId\":{},\"attemptBase\":{},\"attemptAt\":{}",
                    s(&a.id),
                    a.base,
                    s(&a.at)
                ),
                None => String::new(),
            },
        )
    }
}

// ---------------------------------------------------------------------------------------------
// Configuration, errors, metrics
// ---------------------------------------------------------------------------------------------

/// The spool could not sync before the step's barrier timed out: the step commit fails.
pub const AUDIT_SPOOL_SYNC_FAILED: &str = "SUTRA.AUDIT.SPOOL.SYNC_FAILED";
/// A second process tried to open a spool directory another process holds.
pub const AUDIT_SPOOL_LOCKED: &str = "SUTRA.AUDIT.SPOOL.LOCKED";
/// A torn final record was cut off the last segment when the spool opened.
pub const AUDIT_SPOOL_TAIL_TRUNCATED: &str = "SUTRA.AUDIT.SPOOL.TAIL_TRUNCATED";
/// A record in the middle of a segment does not parse; it is skipped, and a copy of a closed
/// segment is kept in `quarantine/`.
pub const AUDIT_SPOOL_CORRUPT: &str = "SUTRA.AUDIT.SPOOL.CORRUPT";
/// An audit event named a store this engine does not have; it is counted, never written.
pub const AUDIT_UNDELIVERABLE: &str = "SUTRA.AUDIT.UNDELIVERABLE";

/// Metric: audit events whose store is not configured, by `sink` and `deployment.id`.
pub const METRIC_AUDIT_UNDELIVERABLE: &str = "sutra.audit.undeliverable";
/// Metric: 1 while the spool can sync, 0 while it cannot.
pub const METRIC_AUDIT_SPOOL_HEALTHY: &str = "sutra.audit.spool.healthy";
/// Metric: bytes of segments not yet shipped by every store.
pub const METRIC_AUDIT_SPOOL_UNSHIPPED_BYTES: &str = "sutra.audit.spool.unshipped_bytes";
/// Metric: corrupt records met by a shipper.
pub const METRIC_AUDIT_SPOOL_CORRUPT: &str = "sutra.audit.spool.corrupt";
/// Counter: records of aborted attempts the shippers dropped (their step did not commit).
pub const METRIC_AUDIT_ATTEMPTS_ABORTED: &str = "sutra.audit.attempts_aborted";
/// Counter: attempts kept although the database cannot say whether their step committed, by
/// `reason`.
pub const METRIC_AUDIT_ATTEMPTS_UNDECIDED: &str = "sutra.audit.attempts_undecided";
/// Metric: failed ship attempts, by `sink`.
pub const METRIC_AUDIT_SHIP_FAILURES: &str = "sutra.audit.ship.failures";
/// Metric: records durable in the spool and not yet shipped, by `sink`.
pub const METRIC_AUDIT_SHIP_LAG: &str = "sutra.audit.ship.lag";
/// Metric: replayed events the JSONL file store dropped as duplicates.
pub const METRIC_AUDIT_REPLAY_DUPLICATES_DROPPED: &str = "sutra.audit.replay_duplicates_dropped";

/// The most messages the writer takes into one group sync.
pub const SPOOL_BATCH_MAX_MESSAGES: usize = 4096;
/// The most record bytes the writer takes into one group sync.
pub const SPOOL_BATCH_MAX_BYTES: usize = 1 << 20;

const RETRY_INTERVAL: Duration = Duration::from_secs(1);
const HOUSEKEEPING_INTERVAL: Duration = Duration::from_secs(60);
const UNDELIVERABLE_LOG_INTERVAL: Duration = Duration::from_secs(60);
const BARRIER_BACKOFF: Duration = Duration::from_millis(100);
/// A group sync running longer than this stops new steps from opening their transaction.
pub const SYNC_STALL: Duration = Duration::from_secs(1);

/// The spool's settings (`sutra.audit.spool.*`) and the stores this engine has.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AuditSpoolConfig {
    /// `sutra.audit.spool.dir`.
    pub dir: PathBuf,
    /// `sutra.audit.spool.segment-bytes`: a segment rotates after a sync once it is this big.
    pub segment_bytes: u64,
    /// `sutra.audit.spool.sync-linger-ms`: how long the writer gathers a group before it syncs.
    pub sync_linger: Duration,
    /// `sutra.audit.spool.idle-sync-ms`: how old the oldest record nobody waits for may get
    /// before the writer syncs it. A barrier does not wait for this. A machine that stops can
    /// lose the records of this time and one sync.
    pub idle_sync: Duration,
    /// `sutra.audit.spool.max-bytes`: past this many unshipped bytes, barriers fail.
    pub max_bytes: u64,
    /// `sutra.audit.spool.retain`: how long a shipped segment is kept.
    pub retain: Duration,
    /// `sutra.audit.spool.sync-timeout`: how long a step waits for the spool in all.
    pub sync_timeout: Duration,
    /// The configured stores. An event naming any other store is undeliverable.
    pub sinks: BTreeSet<String>,
}

impl Default for AuditSpoolConfig {
    fn default() -> AuditSpoolConfig {
        AuditSpoolConfig {
            dir: PathBuf::from("/var/lib/sutra/audit-spool"),
            segment_bytes: 64 * 1024 * 1024,
            sync_linger: Duration::from_millis(5),
            idle_sync: Duration::from_millis(100),
            max_bytes: 8 * 1024 * 1024 * 1024,
            retain: Duration::from_secs(3600),
            sync_timeout: Duration::from_secs(30),
            sinks: BTreeSet::new(),
        }
    }
}

/// Why the spool could not do what was asked.
#[derive(Debug)]
pub enum SpoolError {
    /// A write, sync or file operation failed.
    Io(std::io::Error),
    /// More than `max-bytes` is waiting to be shipped.
    Full { unshipped_bytes: u64 },
    /// Another process holds the spool directory.
    Locked(PathBuf),
    /// A record in the middle of a segment does not parse.
    Corrupt { segment: PathBuf, line: u64 },
    /// The spool has shut down.
    Closed,
}

impl std::fmt::Display for SpoolError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            SpoolError::Io(e) => write!(f, "audit spool I/O error: {e}"),
            SpoolError::Full { unshipped_bytes } => write!(
                f,
                "audit spool is full: {unshipped_bytes} bytes are not yet shipped"
            ),
            SpoolError::Locked(dir) => write!(
                f,
                "{AUDIT_SPOOL_LOCKED}: audit spool {} is held by another process",
                dir.display()
            ),
            SpoolError::Corrupt { segment, line } => write!(
                f,
                "{AUDIT_SPOOL_CORRUPT}: {} line {line} does not parse",
                segment.display()
            ),
            SpoolError::Closed => write!(f, "the audit spool is closed"),
        }
    }
}

impl std::error::Error for SpoolError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            SpoolError::Io(e) => Some(e),
            _ => None,
        }
    }
}

impl From<std::io::Error> for SpoolError {
    fn from(e: std::io::Error) -> SpoolError {
        SpoolError::Io(e)
    }
}

impl SpoolError {
    /// A fresh copy for one more waiter (an `io::Error` cannot be cloned; its kind and text are).
    fn duplicate(&self) -> SpoolError {
        match self {
            SpoolError::Io(e) => SpoolError::Io(std::io::Error::new(e.kind(), e.to_string())),
            SpoolError::Full { unshipped_bytes } => SpoolError::Full {
                unshipped_bytes: *unshipped_bytes,
            },
            SpoolError::Locked(p) => SpoolError::Locked(p.clone()),
            SpoolError::Corrupt { segment, line } => SpoolError::Corrupt {
                segment: segment.clone(),
                line: *line,
            },
            SpoolError::Closed => SpoolError::Closed,
        }
    }
}

/// The spool's counters and gauges, read by the engine's metric callbacks.
#[derive(Debug, Default)]
pub struct AuditSpoolMetrics {
    undeliverable: Mutex<BTreeMap<(String, String), u64>>,
    unshipped_bytes: AtomicU64,
    corrupt: AtomicU64,
    ship_failures: Mutex<BTreeMap<String, u64>>,
    ship_lag: Mutex<BTreeMap<String, u64>>,
    attempts_aborted: AtomicU64,
    attempts_undecided: Mutex<BTreeMap<String, u64>>,
}

impl AuditSpoolMetrics {
    /// `sutra.audit.attempts_aborted`: records of attempts whose step did not commit, dropped
    /// by the shippers (counted per store).
    pub fn attempts_aborted(&self) -> u64 {
        self.attempts_aborted.load(Ordering::Relaxed)
    }
    pub(crate) fn count_aborted(&self, records: u64) {
        self.attempts_aborted.fetch_add(records, Ordering::Relaxed);
    }
    /// `sutra.audit.attempts_undecided`, by reason.
    pub fn attempts_undecided(&self) -> BTreeMap<String, u64> {
        lock(&self.attempts_undecided).clone()
    }
    /// One attempt was kept although its outcome is not known.
    pub fn count_undecided(&self, reason: &str) {
        *lock(&self.attempts_undecided)
            .entry(reason.to_string())
            .or_insert(0) += 1;
    }
    /// `sutra.audit.undeliverable`, by `(sink, deployment id)`.
    pub fn undeliverable(&self) -> BTreeMap<(String, String), u64> {
        lock(&self.undeliverable).clone()
    }
    /// `sutra.audit.spool.unshipped_bytes`.
    pub fn unshipped_bytes(&self) -> u64 {
        self.unshipped_bytes.load(Ordering::Relaxed)
    }
    /// `sutra.audit.spool.corrupt`.
    pub fn corrupt(&self) -> u64 {
        self.corrupt.load(Ordering::Relaxed)
    }
    /// `sutra.audit.ship.failures`, by sink.
    pub fn ship_failures(&self) -> BTreeMap<String, u64> {
        lock(&self.ship_failures).clone()
    }
    /// `sutra.audit.ship.lag`, by sink.
    pub fn ship_lag(&self) -> BTreeMap<String, u64> {
        lock(&self.ship_lag).clone()
    }
    pub(crate) fn count_corrupt(&self) {
        self.corrupt.fetch_add(1, Ordering::Relaxed);
    }
    /// One ship of `sink` failed (`sutra.audit.ship.failures`).
    pub fn count_ship_failure(&self, sink: &str) {
        *lock(&self.ship_failures)
            .entry(sink.to_string())
            .or_insert(0) += 1;
    }
    pub(crate) fn set_ship_lag(&self, sink: &str, lag: u64) {
        lock(&self.ship_lag).insert(sink.to_string(), lag);
    }
}

fn lock<T>(m: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    m.lock().unwrap_or_else(std::sync::PoisonError::into_inner)
}

/// Test hook: make the next `n` group syncs fail as if the disk had refused them.
#[doc(hidden)]
#[derive(Debug, Default)]
pub struct SpoolFaultInjector {
    fail_syncs: AtomicU64,
    stall_ms: AtomicU64,
}

impl SpoolFaultInjector {
    #[doc(hidden)]
    pub fn fail_next_syncs(&self, n: u64) {
        self.fail_syncs.store(n, Ordering::SeqCst);
    }
    /// Make the next group sync hang for `pause` before it goes on.
    #[doc(hidden)]
    pub fn stall_next_sync(&self, pause: Duration) {
        self.stall_ms
            .store(pause.as_millis() as u64, Ordering::SeqCst);
    }
    fn stall(&self) {
        let ms = self.stall_ms.swap(0, Ordering::SeqCst);
        if ms > 0 {
            std::thread::sleep(Duration::from_millis(ms));
        }
    }
    fn take(&self) -> bool {
        self.fail_syncs
            .fetch_update(Ordering::SeqCst, Ordering::SeqCst, |v| v.checked_sub(1))
            .is_ok()
    }
}

// ---------------------------------------------------------------------------------------------
// File layout helpers
// ---------------------------------------------------------------------------------------------

const SPOOL_ID_FILE: &str = "spool.id";
const SPOOL_LOCK_FILE: &str = "spool.lock";
const QUARANTINE_DIR: &str = "quarantine";

/// The file name of the segment whose first record is `first_n`.
pub fn segment_name(first_n: u64) -> String {
    format!("seg-{first_n:020}.jsonl")
}

fn segment_first_n(name: &str) -> Option<u64> {
    name.strip_prefix("seg-")?
        .strip_suffix(".jsonl")
        .filter(|d| d.len() == 20)?
        .parse()
        .ok()
}

/// The segments in `dir`, in name (= first record) order.
fn list_segments(dir: &Path) -> std::io::Result<Vec<(u64, PathBuf)>> {
    let mut segments = Vec::new();
    for entry in std::fs::read_dir(dir)? {
        let entry = entry?;
        if let Some(first) = entry.file_name().to_str().and_then(segment_first_n) {
            segments.push((first, entry.path()));
        }
    }
    segments.sort();
    Ok(segments)
}

fn checkpoint_path(dir: &Path, sink: &str) -> PathBuf {
    dir.join(format!("ship-{sink}.ckpt"))
}

/// Make the directory entry changes in `dir` durable.
pub(crate) fn sync_dir(dir: &Path) -> std::io::Result<()> {
    #[cfg(unix)]
    {
        std::fs::File::open(dir)?.sync_all()
    }
    #[cfg(not(unix))]
    {
        let _ = dir;
        Ok(())
    }
}

/// Create `dir` (and its parents) with mode `0700` where the platform has modes.
pub(crate) fn create_private_dir(dir: &Path) -> std::io::Result<()> {
    #[cfg(unix)]
    let existed = dir.is_dir();
    std::fs::create_dir_all(dir)?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        if let Err(e) = std::fs::set_permissions(dir, std::fs::Permissions::from_mode(0o700)) {
            // A directory this process does not own (a mounted volume, owned by root with
            // group write for the engine) cannot be re-moded; it is used as it is. A directory
            // created here is always ours, so failing on it is a real error.
            if !existed {
                return Err(e);
            }
            tracing::warn!(
                dir = %dir.display(),
                error = %e,
                "could not restrict an audit directory to its owner; using it with its own \
                 permissions"
            );
        }
    }
    Ok(())
}

/// Open options for a new private file (mode `0600` where the platform has modes).
pub(crate) fn private_file_options() -> std::fs::OpenOptions {
    #[cfg_attr(not(unix), allow(unused_mut))]
    let mut options = std::fs::OpenOptions::new();
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    options
}

/// Write `body` to `path` atomically: a `.tmp` file, fsync'd, renamed over, directory fsync'd.
pub fn write_atomically(path: &Path, body: &[u8]) -> std::io::Result<()> {
    let tmp = path.with_extension("tmp");
    {
        let mut file = private_file_options()
            .write(true)
            .create(true)
            .truncate(true)
            .open(&tmp)?;
        file.write_all(body)?;
        file.sync_all()?;
    }
    std::fs::rename(&tmp, path)?;
    sync_dir(path.parent().unwrap_or(Path::new(".")))
}

/// The `through` of the shipper checkpoint of `sink` in `dir`, if it belongs to `spool_id`.
/// A checkpoint of another spool reads as `0`, with a WARN.
pub fn read_checkpoint(dir: &Path, sink: &str, spool_id: &str) -> u64 {
    let path = checkpoint_path(dir, sink);
    let Ok(body) = std::fs::read_to_string(&path) else {
        return 0;
    };
    let Ok(v) = serde_json::from_str::<serde_json::Value>(&body) else {
        tracing::warn!(path = %path.display(), "unreadable audit shipper checkpoint; starting at 0");
        return 0;
    };
    if v["spool"].as_str() != Some(spool_id) {
        tracing::warn!(
            path = %path.display(),
            "audit shipper checkpoint belongs to another spool; starting at 0"
        );
        return 0;
    }
    v["through"].as_u64().unwrap_or(0)
}

/// Write the shipper checkpoint of `sink`: `{"v":1,"spool":…,"sink":…,"through":…}`.
pub fn write_checkpoint(
    dir: &Path,
    sink: &str,
    spool_id: &str,
    through: u64,
) -> std::io::Result<()> {
    write_checkpoint_read(dir, sink, spool_id, through, through, None)
}

/// [`write_checkpoint`] with the shipper's read position as well: every record up to `through`
/// is settled (shipped or dropped); past it, records up to `read` without an attempt were
/// shipped already, while some attempt records there may still be held for their marker.
/// `last` is the number of the last record the store accepted.
pub fn write_checkpoint_read(
    dir: &Path,
    sink: &str,
    spool_id: &str,
    through: u64,
    read: u64,
    last: Option<u64>,
) -> std::io::Result<()> {
    let body = serde_json::json!({
        "v": 1, "spool": spool_id, "sink": sink, "through": through, "read": read.max(through),
        "last": last
    })
    .to_string();
    write_atomically(&checkpoint_path(dir, sink), body.as_bytes())
}

/// The read position of a checkpoint (see [`write_checkpoint_read`]); its `through` when it
/// has none, 0 when there is no checkpoint of this spool.
pub fn read_checkpoint_read(dir: &Path, sink: &str, spool_id: &str) -> u64 {
    let through = read_checkpoint(dir, sink, spool_id);
    let Ok(body) = std::fs::read_to_string(checkpoint_path(dir, sink)) else {
        return through;
    };
    serde_json::from_str::<serde_json::Value>(&body)
        .ok()
        .and_then(|v| v["read"].as_u64())
        .map_or(through, |read| read.max(through))
}

/// The last record the store accepted, as its checkpoint holds it; `None` when there is no
/// checkpoint of this spool or it has none.
pub fn read_checkpoint_last(dir: &Path, sink: &str, spool_id: &str) -> Option<u64> {
    let body = std::fs::read_to_string(checkpoint_path(dir, sink)).ok()?;
    let v = serde_json::from_str::<serde_json::Value>(&body).ok()?;
    (v["spool"].as_str() == Some(spool_id))
        .then(|| v["last"].as_u64())
        .flatten()
}

/// Move `segment` into the spool's `quarantine/` directory (under `suffix`, when given).
fn move_to_quarantine(dir: &Path, segment: &Path, suffix: &str) -> std::io::Result<PathBuf> {
    let quarantine = dir.join(QUARANTINE_DIR);
    create_private_dir(&quarantine)?;
    let name = segment
        .file_name()
        .map(|n| n.to_string_lossy().into_owned())
        .unwrap_or_default();
    let target = quarantine.join(format!("{name}{suffix}"));
    std::fs::rename(segment, &target)?;
    sync_dir(dir)?;
    Ok(target)
}

/// Keep a copy of `segment` in `quarantine/` under its own name, unless one is there. Written
/// beside it and renamed, so a copy under that name is whole.
fn copy_to_quarantine(dir: &Path, segment: &Path) -> std::io::Result<()> {
    let quarantine = dir.join(QUARANTINE_DIR);
    create_private_dir(&quarantine)?;
    let name = segment
        .file_name()
        .map(|n| n.to_string_lossy().into_owned())
        .unwrap_or_default();
    let target = quarantine.join(&name);
    if target.exists() {
        return Ok(());
    }
    let part = quarantine.join(format!("{name}.part"));
    std::fs::copy(segment, &part)?;
    std::fs::OpenOptions::new()
        .write(true)
        .open(&part)?
        .sync_all()?;
    std::fs::rename(&part, &target)?;
    sync_dir(&quarantine)
}

// ---------------------------------------------------------------------------------------------
// Emptying clear records in closed segments
// ---------------------------------------------------------------------------------------------

/// What the file of a rewritten segment is called until it takes the segment's place.
const REWRITE_SUFFIX: &str = ".erase";

/// `line` (without its line feed) with the values of a clear record of `instances` taken out, in
/// the same number of bytes: readers go on from a byte offset, so spaces fill what was taken,
/// and the JSON parser passes over them. `None`: nothing to take out.
fn emptied_spool_line(line: &[u8], instances: &HashSet<String>) -> Option<Vec<u8>> {
    use serde_json::Value;
    let mut record: Value = serde_json::from_slice(line).ok()?;
    let object = record.as_object_mut()?;
    if object.get("redactionOff") != Some(&Value::Bool(true))
        || !object
            .get("instanceId")
            .and_then(Value::as_str)
            .is_some_and(|id| instances.contains(id))
    {
        return None;
    }
    let mut changed = false;
    // A reference to media holds no value, and is what finds the media again. A string shorter
    // than `{}` would grow.
    if let Some(Value::String(payload)) = object.get_mut("payloadJson") {
        if payload.len() >= 2 && payload != "{}" && !payload.starts_with("{\"media\":") {
            *payload = "{}".to_string();
            changed = true;
        }
    }
    if let Some(Value::Object(correlation)) = object.get_mut("correlation") {
        if !correlation.is_empty() {
            correlation.clear();
            changed = true;
        }
    }
    // The values of a named audit point.
    if let Some(Value::Object(fields)) = object.get_mut("fields") {
        if !fields.is_empty() {
            fields.clear();
            changed = true;
        }
    }
    if object.remove("key").is_some() {
        changed = true;
    }
    if object.get("eventType").and_then(Value::as_str) == Some("INSTANCE_FAILED") {
        let cut = object
            .get("diagnosticCode")
            .and_then(Value::as_str)
            .map(|code| serde_json::json!({ "error": format!("[{code}]") }).to_string());
        if let Some(detail @ Value::String(_)) = object.get_mut("diagnosticJson") {
            // Compared as they stand in the line, escapes included.
            let cut = cut.map(Value::String);
            if cut.as_ref() != Some(&*detail) {
                let length = detail.to_string().len();
                *detail = cut
                    .filter(|cut| cut.to_string().len() < length)
                    .unwrap_or(Value::Null);
                changed = true;
            }
        }
    }
    if !changed {
        return None;
    }
    let mut out = record.to_string().into_bytes();
    // A line this spool wrote can only have become shorter.
    if out.len() > line.len() {
        return None;
    }
    out.resize(line.len(), b' ');
    Some(out)
}

/// The new content of a closed segment and the number of lines emptied; 0: leave the file as it
/// is. A line that does not parse is copied. What follows the last complete line (zero-filled
/// space, or the torn end of a failed write, which stands again in the next segment) is left
/// out: a reader never passes that point.
fn emptied_segment(body: &[u8], instances: &HashSet<String>) -> (Vec<u8>, u64) {
    let mut out = Vec::with_capacity(body.len());
    let mut emptied = 0;
    for piece in body.split_inclusive(|b| *b == b'\n') {
        let Some(line) = piece.strip_suffix(b"\n") else {
            break;
        };
        match emptied_spool_line(line, instances) {
            Some(new) => {
                emptied += 1;
                out.extend_from_slice(&new);
                out.push(b'\n');
            }
            None => out.extend_from_slice(piece),
        }
    }
    (out, emptied)
}

/// Write the emptied content of `segment` beside it, with the segment's modification time, which
/// `retain` goes by. Returns the file and the number of lines emptied; `None` when there is
/// nothing to empty, or the segment was shipped and deleted meanwhile.
fn write_emptied_copy(
    segment: &Path,
    instances: &HashSet<String>,
) -> std::io::Result<Option<(PathBuf, u64)>> {
    let read = std::fs::metadata(segment)
        .and_then(|m| m.modified())
        .and_then(|modified| Ok((modified, std::fs::read(segment)?)));
    let (modified, body) = match read {
        Ok(read) => read,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(e) => return Err(e),
    };
    let (new, records) = emptied_segment(&body, instances);
    if records == 0 {
        return Ok(None);
    }
    let mut by = segment.as_os_str().to_owned();
    by.push(REWRITE_SUFFIX);
    let by = PathBuf::from(by);
    let written = private_file_options()
        .write(true)
        .create(true)
        .truncate(true)
        .open(&by)
        .and_then(|mut file| {
            file.write_all(&new)?;
            file.set_modified(modified)?;
            file.sync_all()
        });
    if let Err(e) = written {
        let _ = std::fs::remove_file(&by);
        return Err(e);
    }
    Ok(Some((by, records)))
}

/// Delete the files of rewrites a stop interrupted; their segments are as they were.
fn remove_unfinished_rewrites(dir: &Path) -> std::io::Result<()> {
    for entry in std::fs::read_dir(dir)? {
        let entry = entry?;
        let unfinished = entry
            .file_name()
            .to_str()
            .and_then(|name| name.strip_suffix(REWRITE_SUFFIX))
            .and_then(segment_first_n)
            .is_some();
        if unfinished {
            std::fs::remove_file(entry.path())?;
        }
    }
    Ok(())
}

// ---------------------------------------------------------------------------------------------
// The spool
// ---------------------------------------------------------------------------------------------

enum SpoolMsg {
    Event(Box<AuditEvent>),
    Barrier(tokio::sync::oneshot::Sender<Result<(), SpoolError>>),
    DropShipped(tokio::sync::oneshot::Sender<Result<SpoolDropped, SpoolError>>),
    /// Rename `by` over the closed segment `segment`; `false` when the segment is gone.
    Replace {
        segment: PathBuf,
        by: PathBuf,
        answer: tokio::sync::oneshot::Sender<Result<bool, SpoolError>>,
    },
    Close(std::sync::mpsc::Sender<Result<(), SpoolError>>),
    Crash,
}

/// State shared by the spool handle, its senders, its writer and its shippers.
pub(crate) struct SpoolShared {
    /// The redaction-off window, set once by the process that has one.
    redaction: std::sync::OnceLock<Arc<RedactionWindow>>,
    pub(crate) spool_id: String,
    pub(crate) dir: PathBuf,
    durable: tokio::sync::watch::Sender<u64>,
    healthy: AtomicBool,
    /// Over `max-bytes` unshipped: barriers fail with `Full` until the stores catch up.
    full: AtomicBool,
    /// Barriers sent and not yet answered, across every sender: the writer lingers for more
    /// only while another one is on its way (see [`SpoolWriter::gather`]).
    outstanding_barriers: AtomicU64,
    /// When this handle was opened: the origin of `sync_started_ms`.
    opened: Instant,
    /// When the running group sync began, in milliseconds after `opened` plus one; 0 when no
    /// sync is running.
    sync_started_ms: AtomicU64,
    /// Cleared when the writer thread ends, however it ends.
    writer_running: AtomicBool,
    /// Each store's shipped-through, as its shipper last checkpointed it.
    progress: Mutex<BTreeMap<String, u64>>,
    /// Held by one [`AuditSpoolSender::erase_clear_of`] at a time: two rewrites of a segment
    /// would each start from the old content, and the later one would bring back what the
    /// earlier one took out.
    erasing: tokio::sync::Mutex<()>,
    /// The corrupt lines already reported, as (segment, line number).
    corrupt_seen: Mutex<BTreeSet<(PathBuf, u64)>>,
    pub(crate) metrics: Arc<AuditSpoolMetrics>,
}

impl SpoolShared {
    pub(crate) fn set_progress(&self, sink: &str, through: u64) {
        lock(&self.progress).insert(sink.to_string(), through);
    }
    pub(crate) fn durable_through(&self) -> u64 {
        *self.durable.borrow()
    }
    fn now_ms(&self) -> u64 {
        self.opened.elapsed().as_millis() as u64 + 1
    }
    fn sync_stalled(&self) -> bool {
        let started = self.sync_started_ms.load(Ordering::Acquire);
        started != 0 && self.now_ms().saturating_sub(started) > SYNC_STALL.as_millis() as u64
    }
    pub(crate) fn subscribe(&self) -> tokio::sync::watch::Receiver<u64> {
        self.durable.subscribe()
    }
}

/// What [`AuditSpoolSender::drop_shipped_segments`] did.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct SpoolDropped {
    /// The segments deleted.
    pub deleted: u64,
    /// Segments that hold a record some store has not shipped (of a step not yet decided, for
    /// one).
    pub kept: Vec<String>,
    /// Segments set aside or copied into `quarantine/`, which nothing deletes.
    pub quarantined: Vec<String>,
}

/// What [`AuditSpoolSender::erase_clear_of`] did.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct SpoolErased {
    /// What happened to the segments before any was written anew.
    pub dropped: SpoolDropped,
    /// The records whose values were removed.
    pub records: u64,
    /// The segments written anew.
    pub segments_rewritten: u64,
}

/// The local durable audit spool of this process (see the module docs).
pub struct AuditSpool {
    shared: Arc<SpoolShared>,
    /// `spool.lock`, held (`flock`) for the life of this handle.
    _lock: std::fs::File,
    tx: std::sync::mpsc::Sender<SpoolMsg>,
    sync_timeout: Duration,
    writer: Option<std::thread::JoinHandle<()>>,
    /// The last record a previous life of this spool wrote (`0` for a new spool): the attempts
    /// up to it with no marker are recovery's to decide.
    recovered_through: u64,
    /// The store names this spool serves.
    sinks: BTreeSet<String>,
}

impl AuditSpool {
    /// Open (creating when new) the spool in `cfg.dir`: take its lock, read or mint its id,
    /// truncate a torn tail record off the last segment, and start the writer thread.
    pub fn open(cfg: AuditSpoolConfig) -> Result<AuditSpool, SpoolError> {
        Self::open_with_faults(cfg, None)
    }

    /// [`Self::open`] with a fault injector (tests only).
    #[doc(hidden)]
    pub fn open_with_faults(
        cfg: AuditSpoolConfig,
        faults: Option<Arc<SpoolFaultInjector>>,
    ) -> Result<AuditSpool, SpoolError> {
        create_private_dir(&cfg.dir)?;
        let lock_file = private_file_options()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(cfg.dir.join(SPOOL_LOCK_FILE))?;
        match lock_file.try_lock() {
            Ok(()) => {}
            Err(std::fs::TryLockError::WouldBlock) => {
                return Err(SpoolError::Locked(cfg.dir.clone()));
            }
            Err(std::fs::TryLockError::Error(e)) => return Err(SpoolError::Io(e)),
        }
        let spool_id = read_or_mint_spool_id(&cfg.dir)?;
        remove_unfinished_rewrites(&cfg.dir)?;
        let recovered = recover_segments(&cfg.dir, cfg.segment_bytes)?;
        let mut progress = BTreeMap::new();
        let mut highest_checkpoint = 0;
        for sink in &cfg.sinks {
            let through = read_checkpoint(&cfg.dir, sink, &spool_id);
            highest_checkpoint = highest_checkpoint.max(through);
            progress.insert(sink.clone(), through);
        }
        let next_n = recovered.next_n.max(highest_checkpoint + 1);
        let (durable, _) = tokio::sync::watch::channel(next_n - 1);
        let shared = Arc::new(SpoolShared {
            redaction: std::sync::OnceLock::new(),
            spool_id,
            dir: cfg.dir.clone(),
            durable,
            healthy: AtomicBool::new(true),
            full: AtomicBool::new(false),
            outstanding_barriers: AtomicU64::new(0),
            opened: Instant::now(),
            sync_started_ms: AtomicU64::new(0),
            writer_running: AtomicBool::new(true),
            progress: Mutex::new(progress),
            erasing: tokio::sync::Mutex::new(()),
            corrupt_seen: Default::default(),
            metrics: Arc::new(AuditSpoolMetrics::default()),
        });
        let (tx, rx) = std::sync::mpsc::channel();
        let sync_timeout = cfg.sync_timeout;
        let recovered_sinks = cfg.sinks.clone();
        let mut writer = SpoolWriter {
            cfg,
            shared: Arc::clone(&shared),
            rx,
            next_n,
            segments: recovered.segments,
            write_pos: recovered.write_pos,
            allocated: recovered.write_pos,
            file: recovered.open_file,
            pending: None,
            unsynced: None,
            full: false,
            warned_80: false,
            faults,
            last_housekeeping: Instant::now(),
            last_recount: Instant::now(),
            undeliverable_logged: HashMap::new(),
        };
        writer.update_unshipped();
        let writer = std::thread::Builder::new()
            .name("sutra-audit-spool".into())
            .spawn(move || {
                let _running = WriterRunning(Arc::clone(&writer.shared));
                writer.run()
            })?;
        Ok(AuditSpool {
            shared,
            _lock: lock_file,
            tx,
            sync_timeout,
            writer: Some(writer),
            recovered_through: next_n.saturating_sub(1),
            sinks: recovered_sinks,
        })
    }

    /// Tell the spool the process's redaction-off window, before anything is appended.
    pub fn set_redaction_window(&self, window: Arc<RedactionWindow>) {
        let _ = self.shared.redaction.set(window);
    }

    /// The spool's id (a UUID minted when the directory was first used).
    pub fn spool_id(&self) -> &str {
        &self.shared.spool_id
    }

    /// The spool's directory.
    pub fn dir(&self) -> &Path {
        &self.shared.dir
    }

    /// A sender for listeners, journals and bridges.
    pub fn sender(&self) -> AuditSpoolSender {
        AuditSpoolSender {
            tx: self.tx.clone(),
            shared: Arc::clone(&self.shared),
            sync_timeout: self.sync_timeout,
        }
    }

    /// The highest `n` synced to disk.
    pub fn durable_through(&self) -> u64 {
        self.shared.durable_through()
    }

    /// The last record a previous life of this spool wrote (0 for a new spool).
    pub fn recovered_through(&self) -> u64 {
        self.recovered_through
    }

    /// The lowest checkpoint over the stores this spool serves: every record up to it is
    /// settled in every store.
    pub fn settled_through(&self) -> u64 {
        let progress = lock(&self.shared.progress);
        self.sinks
            .iter()
            .map(|sink| progress.get(sink).copied().unwrap_or(0))
            .min()
            .unwrap_or(0)
    }

    /// Watch [`Self::durable_through`].
    pub fn subscribe(&self) -> tokio::sync::watch::Receiver<u64> {
        self.shared.subscribe()
    }

    /// A reader over the records after `from_exclusive`.
    pub fn reader(&self, from_exclusive: u64) -> SpoolReader {
        SpoolReader::new_at(self.shared.dir.clone(), from_exclusive)
    }

    /// Whether the last sync succeeded (readiness reports DOWN while it is `false`).
    pub fn healthy(&self) -> bool {
        self.shared.healthy.load(Ordering::Acquire)
    }

    /// The spool's metrics.
    pub fn metrics(&self) -> Arc<AuditSpoolMetrics> {
        Arc::clone(&self.shared.metrics)
    }

    pub(crate) fn shared(&self) -> Arc<SpoolShared> {
        Arc::clone(&self.shared)
    }

    /// Drain what is queued, sync it, close the segment and release the lock.
    pub fn shutdown(mut self) -> Result<(), SpoolError> {
        let (ack, done) = std::sync::mpsc::channel();
        let result = if self.tx.send(SpoolMsg::Close(ack)).is_ok() {
            done.recv().unwrap_or(Err(SpoolError::Closed))
        } else {
            Err(SpoolError::Closed)
        };
        if let Some(writer) = self.writer.take() {
            let _ = writer.join();
        }
        result
    }

    /// Test hook: stop the writer at once, as a killed process would: whatever it has not
    /// synced is lost, the open file is dropped unsynced, and the lock is released.
    #[doc(hidden)]
    pub fn crash(mut self) {
        let _ = self.tx.send(SpoolMsg::Crash);
        if let Some(writer) = self.writer.take() {
            let _ = writer.join();
        }
    }
}

impl Drop for AuditSpool {
    fn drop(&mut self) {
        if let Some(writer) = self.writer.take() {
            let (ack, done) = std::sync::mpsc::channel();
            if self.tx.send(SpoolMsg::Close(ack)).is_ok() {
                let _ = done.recv();
            }
            let _ = writer.join();
        }
    }
}

/// The append side of the spool, cloned into every listener, journal and bridge.
#[derive(Clone)]
pub struct AuditSpoolSender {
    tx: std::sync::mpsc::Sender<SpoolMsg>,
    shared: Arc<SpoolShared>,
    sync_timeout: Duration,
}

impl std::fmt::Debug for AuditSpoolSender {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AuditSpoolSender")
            .field("spool_id", &self.shared.spool_id)
            .finish()
    }
}

impl AuditSpoolSender {
    /// Queue `event` for the next group sync. Never blocks; after the spool has closed the event
    /// is dropped.
    pub fn append(&self, mut event: AuditEvent) {
        // Every other record of a deployment in scope during a redaction-off window is marked
        // too, so the marked records are the window's whole record.
        event.redaction_off |= self.redaction_off_for(&event.deployment_id);
        let _ = self.tx.send(SpoolMsg::Event(Box::new(event)));
    }

    /// Close the open segment, start an empty one that carries the next number, and delete
    /// every closed segment all stores have shipped, whatever its age. For the removal of
    /// clear records, and the first thing [`Self::erase_clear_of`] does.
    pub fn drop_shipped_segments(
        &self,
    ) -> impl Future<Output = Result<SpoolDropped, SpoolError>> + Send + 'static {
        let (answer, done) = tokio::sync::oneshot::channel();
        let sent = self.tx.send(SpoolMsg::DropShipped(answer)).is_ok();
        async move {
            if !sent {
                return Err(closed());
            }
            done.await.unwrap_or_else(|_| Err(closed()))
        }
    }

    /// Do what [`Self::drop_shipped_segments`] does, then empty the clear records of
    /// `instances` in every segment that stays. Steps go on meanwhile. Calls run one after the
    /// other.
    pub fn erase_clear_of(
        &self,
        instances: Arc<HashSet<String>>,
    ) -> impl Future<Output = Result<SpoolErased, SpoolError>> + Send + 'static {
        let sender = self.clone();
        async move {
            // A task of its own: a caller that gives up does not let the next call start while
            // this one is still writing a segment anew.
            tokio::spawn(async move { sender.erase_in_turn(instances).await })
                .await
                .map_err(|e| SpoolError::Io(std::io::Error::other(e)))?
        }
    }

    /// The body of [`Self::erase_clear_of`].
    async fn erase_in_turn(
        &self,
        instances: Arc<HashSet<String>>,
    ) -> Result<SpoolErased, SpoolError> {
        let _turn = self.shared.erasing.lock().await;
        // This closes the open segment, so nothing is written any more to one it names in `kept`.
        let mut done = SpoolErased {
            dropped: self.drop_shipped_segments().await?,
            ..Default::default()
        };
        for name in &done.dropped.kept {
            let segment = self.shared.dir.join(name);
            let (from, ids) = (segment.clone(), Arc::clone(&instances));
            let written = tokio::task::spawn_blocking(move || write_emptied_copy(&from, &ids))
                .await
                .map_err(|e| SpoolError::Io(std::io::Error::other(e)))??;
            let Some((by, records)) = written else {
                continue;
            };
            let (answer, answered) = tokio::sync::oneshot::channel();
            let replace = SpoolMsg::Replace {
                segment,
                by,
                answer,
            };
            if self.tx.send(replace).is_err() {
                return Err(closed());
            }
            if answered.await.unwrap_or_else(|_| Err(closed()))? {
                done.records += records;
                done.segments_rewritten += 1;
            }
        }
        Ok(done)
    }

    /// Whether redaction is off for this deployment now.
    pub fn redaction_off_for(&self, deployment_id: &str) -> bool {
        self.shared
            .redaction
            .get()
            .is_some_and(|window| window.clear_until_of_deployment(deployment_id).is_some())
    }

    /// `sync-timeout`: how long a step waits for the spool in all.
    pub fn sync_timeout(&self) -> Duration {
        self.sync_timeout
    }

    /// Resolve once every event appended before this call, through this or any other sender on
    /// the same thread, is synced to disk. Retries every 100 ms while the spool cannot sync, until
    /// `sync-timeout`; the last error is returned then.
    pub fn barrier(&self) -> impl Future<Output = Result<(), SpoolError>> + Send + 'static {
        let tx = self.tx.clone();
        let timeout = self.sync_timeout;
        let shared = Arc::clone(&self.shared);
        async move {
            shared.outstanding_barriers.fetch_add(1, Ordering::AcqRel);
            let _outstanding = OutstandingBarrier(&shared);
            let deadline = tokio::time::Instant::now() + timeout;
            loop {
                let (answer, answered) = tokio::sync::oneshot::channel();
                if tx.send(SpoolMsg::Barrier(answer)).is_err() {
                    return Err(SpoolError::Closed);
                }
                let result = match tokio::time::timeout_at(deadline, answered).await {
                    Ok(Ok(result)) => result,
                    Ok(Err(_)) => Err(SpoolError::Closed),
                    Err(_) => {
                        return Err(SpoolError::Io(std::io::Error::new(
                            std::io::ErrorKind::TimedOut,
                            "the audit spool did not sync within sync-timeout",
                        )));
                    }
                };
                match result {
                    Ok(()) => return Ok(()),
                    Err(SpoolError::Closed) => return Err(SpoolError::Closed),
                    Err(e) => {
                        if tokio::time::Instant::now() + BARRIER_BACKOFF >= deadline {
                            return Err(e);
                        }
                        tokio::time::sleep(BARRIER_BACKOFF).await;
                    }
                }
            }
        }
    }

    /// One question to the writer: its first answer, or a timeout after `limit`. Never asks
    /// again, so a step that holds a transaction open waits for one answer and no longer.
    pub fn barrier_once(
        &self,
        limit: Duration,
    ) -> impl Future<Output = Result<(), SpoolError>> + Send + 'static {
        let tx = self.tx.clone();
        let shared = Arc::clone(&self.shared);
        async move {
            shared.outstanding_barriers.fetch_add(1, Ordering::AcqRel);
            let _outstanding = OutstandingBarrier(&shared);
            let (answer, answered) = tokio::sync::oneshot::channel();
            if tx.send(SpoolMsg::Barrier(answer)).is_err() {
                return Err(SpoolError::Closed);
            }
            match tokio::time::timeout(limit, answered).await {
                Ok(Ok(result)) => result,
                Ok(Err(_)) => Err(SpoolError::Closed),
                Err(_) => Err(SpoolError::Io(std::io::Error::new(
                    std::io::ErrorKind::TimedOut,
                    "the audit spool did not answer in time",
                ))),
            }
        }
    }

    /// Whether a step may open its transaction: the writer runs, the spool accepts, and no sync
    /// has been running for longer than [`SYNC_STALL`].
    pub fn ready_for_step(&self) -> bool {
        self.accepting() && !self.shared.sync_stalled()
    }

    /// The highest `n` synced to disk (see [`AuditSpool::durable_through`]).
    pub fn durable_through(&self) -> u64 {
        self.shared.durable_through()
    }

    /// Whether the spool's last sync succeeded.
    pub fn healthy(&self) -> bool {
        self.shared.healthy.load(Ordering::Acquire)
    }

    /// Whether step commits can go ahead: the writer runs, the last sync succeeded and no more
    /// than `max-bytes` waits to be shipped. Readiness reports DOWN while this is `false`.
    pub fn accepting(&self) -> bool {
        self.healthy()
            && !self.shared.full.load(Ordering::Acquire)
            && self.shared.writer_running.load(Ordering::Acquire)
    }

    /// The spool's id.
    pub fn spool_id(&self) -> &str {
        &self.shared.spool_id
    }

    /// The spool's metrics.
    pub fn metrics(&self) -> Arc<AuditSpoolMetrics> {
        Arc::clone(&self.shared.metrics)
    }
}

/// What a request to the writer gets when the writer is gone.
fn closed() -> SpoolError {
    SpoolError::Io(std::io::Error::other("the audit spool is closed"))
}

/// Marks the writer as stopped when its thread ends, by return or by panic.
struct WriterRunning(Arc<SpoolShared>);

impl Drop for WriterRunning {
    fn drop(&mut self) {
        self.0.writer_running.store(false, Ordering::Release);
    }
}

/// Counts a barrier as outstanding for as long as it waits.
struct OutstandingBarrier<'a>(&'a SpoolShared);

impl Drop for OutstandingBarrier<'_> {
    fn drop(&mut self) {
        self.0.outstanding_barriers.fetch_sub(1, Ordering::AcqRel);
    }
}

fn read_or_mint_spool_id(dir: &Path) -> std::io::Result<String> {
    let path = dir.join(SPOOL_ID_FILE);
    match std::fs::read_to_string(&path) {
        Ok(id) if !id.trim().is_empty() => Ok(id.trim().to_string()),
        Ok(_) | Err(_) if !path.exists() || std::fs::metadata(&path)?.len() == 0 => {
            let id = uuid::Uuid::new_v4().to_string();
            write_atomically(&path, id.as_bytes())?;
            Ok(id)
        }
        Ok(_) => Err(std::io::Error::other("spool.id is empty")),
        Err(e) => Err(e),
    }
}

/// Write zeros over `from..to` of `file` (the next sync makes them durable with the records).
fn zero_fill(file: &mut std::fs::File, from: u64, to: u64) -> std::io::Result<()> {
    static ZEROS: [u8; 64 * 1024] = [0; 64 * 1024];
    file.seek(std::io::SeekFrom::Start(from))?;
    let mut left = to.saturating_sub(from);
    while left > 0 {
        let n = left.min(ZEROS.len() as u64) as usize;
        file.write_all(&ZEROS[..n])?;
        left -= n as u64;
    }
    Ok(())
}

struct Segment {
    path: PathBuf,
    first_n: u64,
    /// The last record's `n`; `None` while the segment holds none.
    last_n: Option<u64>,
    bytes: u64,
}

struct Recovered {
    segments: Vec<Segment>,
    open_file: Option<std::fs::File>,
    /// The end of the open segment's records.
    write_pos: u64,
    next_n: u64,
}

/// The open segment is zero-filled this far ahead of its records, as a database pre-zeroes its
/// log. A record then lands inside the file's existing size, so its sync is a data-only flush:
/// appending past the end makes every sync also commit the file's new size to the filesystem
/// journal, which costs about three times as much, and every step commit waits for that sync.
/// The zeros are never records: readers and recovery stop at the first NUL, and a closed
/// segment is cut back to its records.
const PREALLOC_CHUNK: u64 = 4 * 1024 * 1024;

/// Read the segment list, scan the last segment, and cut a torn tail off it.
fn recover_segments(dir: &Path, segment_bytes: u64) -> Result<Recovered, SpoolError> {
    let listed = list_segments(dir)?;
    let mut segments = Vec::with_capacity(listed.len());
    for (i, (first_n, path)) in listed.iter().enumerate() {
        let bytes = std::fs::metadata(path)?.len();
        let last_n = listed
            .get(i + 1)
            .and_then(|(next, _)| next.checked_sub(1))
            .filter(|last| *last >= *first_n);
        segments.push(Segment {
            path: path.clone(),
            first_n: *first_n,
            last_n,
            bytes,
        });
    }
    let Some(last) = segments.last_mut() else {
        return Ok(Recovered {
            segments,
            open_file: None,
            write_pos: 0,
            next_n: 1,
        });
    };
    let body = std::fs::read(&last.path)?;
    let mut good_end = 0usize;
    let mut last_good_n: Option<u64> = None;
    let mut start = 0usize;
    while start < body.len() {
        if body[start] == 0 {
            break; // the zero-filled space ahead of the records
        }
        let Some(rel) = body[start..].iter().position(|b| *b == b'\n') else {
            break; // a final line with no newline: torn
        };
        let end = start + rel + 1;
        let parsed = std::str::from_utf8(&body[start..end])
            .ok()
            .and_then(|line| SpoolRecord::parse(line).ok());
        if let Some(record) = parsed {
            last_good_n = Some(record.n);
            good_end = end;
        }
        start = end;
    }
    let file = private_file_options()
        .read(true)
        .write(true)
        .open(&last.path)?;
    if good_end < body.len() {
        file.set_len(good_end as u64)?;
        file.sync_all()?;
        // Zeros are the preallocated space, not a torn record.
        let cut = body[good_end..].iter().filter(|b| **b != 0).count();
        if cut > 0 {
            tracing::warn!(
                code = AUDIT_SPOOL_TAIL_TRUNCATED,
                segment = %last.path.display(),
                bytes = cut,
                "audit spool: a torn tail record was truncated ({cut} bytes)"
            );
        }
    }
    last.bytes = good_end as u64;
    last.last_n = last_good_n;
    let next_n = last_good_n.map_or(last.first_n, |n| n + 1);
    // A segment already at its size rotates now: the next batch starts a new one.
    let open_file = (last.bytes < segment_bytes).then_some(file);
    Ok(Recovered {
        segments,
        open_file,
        write_pos: good_end as u64,
        next_n,
    })
}

/// A batch the writer could not sync: kept in memory and retried into a new segment.
struct PendingBatch {
    first_n: u64,
    last_n: u64,
    text: String,
}

struct SpoolWriter {
    cfg: AuditSpoolConfig,
    shared: Arc<SpoolShared>,
    rx: std::sync::mpsc::Receiver<SpoolMsg>,
    next_n: u64,
    segments: Vec<Segment>,
    /// The open (last) segment, when there is one to append to.
    file: Option<std::fs::File>,
    /// Where the next record goes in the open segment: the end of its records.
    write_pos: u64,
    /// How far the open segment is zero-filled ahead of `write_pos` (see [`PREALLOC_CHUNK`]).
    allocated: u64,
    pending: Option<PendingBatch>,
    /// Records written to the open segment and not yet synced, and when the oldest was
    /// written. They are synced when a barrier or a close needs them, or once the oldest is
    /// `idle-sync` old: an event no step waits for is durable within that time and one sync.
    unsynced: Option<(PendingBatch, Instant)>,
    /// Over `max-bytes` after the last batch: later barriers answer `Full`.
    full: bool,
    warned_80: bool,
    faults: Option<Arc<SpoolFaultInjector>>,
    last_housekeeping: Instant,
    /// When the unshipped bytes were last counted.
    last_recount: Instant,
    undeliverable_logged: HashMap<(String, String), Instant>,
}

impl SpoolWriter {
    fn run(mut self) {
        let mut next_retry = Instant::now() + RETRY_INTERVAL;
        loop {
            let wait = if self.pending.is_some() {
                next_retry.saturating_duration_since(Instant::now())
            } else if let Some((_, since)) = &self.unsynced {
                self.cfg.idle_sync.saturating_sub(since.elapsed())
            } else if self.full {
                // Nothing may ask while the spool is full: count again on a clock, so that the
                // stores catching up is noticed.
                RETRY_INTERVAL.saturating_sub(self.last_recount.elapsed())
            } else {
                HOUSEKEEPING_INTERVAL.saturating_sub(self.last_housekeeping.elapsed())
            };
            let first = match self.rx.recv_timeout(wait) {
                Ok(msg) => Some(msg),
                Err(std::sync::mpsc::RecvTimeoutError::Timeout) => None,
                Err(std::sync::mpsc::RecvTimeoutError::Disconnected) => {
                    if self.pending.is_some() {
                        self.retry_pending();
                    }
                    self.close_segment();
                    return;
                }
            };
            if self.pending.is_some() && Instant::now() >= next_retry {
                self.retry_pending();
                next_retry = Instant::now() + RETRY_INTERVAL;
            }
            if self.full && self.last_recount.elapsed() >= RETRY_INTERVAL {
                self.update_unshipped();
            }
            if first.is_none()
                && self
                    .unsynced
                    .as_ref()
                    .is_some_and(|(_, since)| since.elapsed() >= self.cfg.idle_sync)
            {
                let _ = self.sync_unsynced();
            }
            if let Some(first) = first {
                let batch = self.gather(first);
                match self.process(batch) {
                    Flow::Continue => {}
                    Flow::Crash => return,
                    Flow::Close(ack) => {
                        if self.pending.is_some() {
                            self.retry_pending();
                        }
                        let result = match &self.pending {
                            Some(_) => Err(SpoolError::Io(std::io::Error::other(
                                "the audit spool could not sync its last batch",
                            ))),
                            None => Ok(()),
                        };
                        self.close_segment();
                        let _ = ack.send(result);
                        return;
                    }
                }
            }
            if self.last_housekeeping.elapsed() >= HOUSEKEEPING_INTERVAL {
                self.housekeeping();
            }
        }
    }

    /// Step 2: gather more messages until the linger passes, or a cap is reached.
    ///
    /// The linger is a group-commit window, as a database's commit delay: it is waited only
    /// while a barrier is in the batch and another barrier is still outstanding, so a lone
    /// step (one lane, light load) never waits for company that is not coming.
    fn gather(&self, first: SpoolMsg) -> Vec<SpoolMsg> {
        let deadline = Instant::now() + self.cfg.sync_linger;
        let mut barriers = usize::from(matches!(first, SpoolMsg::Barrier(_)));
        let mut batch = vec![first];
        let mut bytes = 0usize;
        while batch.len() < SPOOL_BATCH_MAX_MESSAGES && bytes < SPOOL_BATCH_MAX_BYTES {
            let siblings = barriers > 0
                && self.shared.outstanding_barriers.load(Ordering::Acquire) > barriers as u64;
            let next = if self.cfg.sync_linger.is_zero() || !siblings {
                self.rx.try_recv().ok()
            } else {
                let left = deadline.saturating_duration_since(Instant::now());
                if left.is_zero() {
                    self.rx.try_recv().ok()
                } else {
                    self.rx.recv_timeout(left).ok()
                }
            };
            let Some(msg) = next else { break };
            if let SpoolMsg::Event(e) = &msg {
                bytes += e.payload_json.len() + 256;
            }
            if matches!(msg, SpoolMsg::Barrier(_)) {
                barriers += 1;
            }
            let stop = matches!(msg, SpoolMsg::Close(_) | SpoolMsg::Crash);
            batch.push(msg);
            if stop {
                break;
            }
        }
        batch
    }

    /// Steps 3–6 for one gathered batch.
    fn process(&mut self, batch: Vec<SpoolMsg>) -> Flow {
        // A batch that hit a cap closes the group at once, linger or not.
        let capped = batch.len() >= SPOOL_BATCH_MAX_MESSAGES;
        let mut text = String::new();
        let mut first_n = None;
        let mut barriers = Vec::new();
        let mut drops = Vec::new();
        let mut replaces = Vec::new();
        let mut close = None;
        for msg in batch {
            match msg {
                SpoolMsg::Event(event) => {
                    // A commit marker is for every store (`*`).
                    if !self.cfg.sinks.contains(&event.sink)
                        && !crate::audit_attempts::is_marker(&event)
                    {
                        self.undeliverable(&event);
                        continue;
                    }
                    let n = self.next_n;
                    self.next_n += 1;
                    first_n.get_or_insert(n);
                    let record = SpoolRecord {
                        n,
                        reference: None,
                        event: *event,
                    };
                    text.push_str(&record.to_line(&self.shared.spool_id));
                }
                SpoolMsg::Barrier(answer) => barriers.push(answer),
                SpoolMsg::DropShipped(answer) => drops.push(answer),
                SpoolMsg::Replace {
                    segment,
                    by,
                    answer,
                } => replaces.push((segment, by, answer)),
                SpoolMsg::Close(ack) => close = Some(ack),
                SpoolMsg::Crash => return Flow::Crash,
            }
        }
        let last_n = self.next_n - 1;
        let outcome: Result<(), SpoolError> = if let Some(pending) = &mut self.pending {
            // Unhealthy: hold the new records behind the failed batch; barriers fail at once.
            pending.text.push_str(&text);
            if first_n.is_some() {
                pending.last_n = last_n;
            }
            Err(SpoolError::Io(std::io::Error::other(
                "the audit spool is unhealthy: its last sync failed",
            )))
        } else {
            let written = match first_n {
                Some(first_n) => self.write_unsynced(first_n, last_n, text),
                None => Ok(()),
            };
            match written {
                Err(e) => Err(SpoolError::Io(e)),
                Ok(()) => {
                    let due = !barriers.is_empty()
                        || close.is_some()
                        || capped
                        || self
                            .unsynced
                            .as_ref()
                            .is_some_and(|(held, _)| held.text.len() >= SPOOL_BATCH_MAX_BYTES)
                        || self
                            .unsynced
                            .as_ref()
                            .is_some_and(|(_, since)| since.elapsed() >= self.cfg.idle_sync);
                    if due {
                        self.sync_unsynced().map_err(SpoolError::Io)
                    } else {
                        Ok(())
                    }
                }
            }
        };
        let outcome = match outcome {
            Ok(()) if self.full => Err(SpoolError::Full {
                unshipped_bytes: self.shared.metrics.unshipped_bytes(),
            }),
            other => other,
        };
        for answer in barriers {
            let _ = answer.send(match &outcome {
                Ok(()) => Ok(()),
                Err(e) => Err(e.duplicate()),
            });
        }
        if self.pending.is_none() && self.unsynced.is_none() {
            self.after_sync();
        }
        for answer in drops {
            let _ = answer.send(self.drop_shipped());
        }
        for (segment, by, answer) in replaces {
            let _ = answer.send(self.replace_segment(&segment, &by).map_err(SpoolError::Io));
        }
        match close {
            Some(ack) => Flow::Close(ack),
            None => Flow::Continue,
        }
    }

    /// Append `text` (records `first_n..=last_n`) to the open segment without syncing it; it
    /// joins the unsynced records. A failed write fails the spool as a failed sync would.
    fn write_unsynced(&mut self, first_n: u64, last_n: u64, text: String) -> std::io::Result<()> {
        match self.write_records(first_n, last_n, &text) {
            Ok(()) => {
                match &mut self.unsynced {
                    Some((held, _)) => {
                        held.last_n = last_n;
                        held.text.push_str(&text);
                    }
                    None => {
                        self.unsynced = Some((
                            PendingBatch {
                                first_n,
                                last_n,
                                text,
                            },
                            Instant::now(),
                        ))
                    }
                }
                Ok(())
            }
            Err(e) => {
                let mut held = self.unsynced.take().map(|(held, _)| held);
                match &mut held {
                    Some(held) => {
                        held.last_n = last_n;
                        held.text.push_str(&text);
                    }
                    None => {
                        held = Some(PendingBatch {
                            first_n,
                            last_n,
                            text,
                        })
                    }
                }
                self.fail(held.expect("set above"), &e);
                Err(e)
            }
        }
    }

    /// Sync the unsynced records and publish them as durable. A failed sync holds them for a
    /// retry into a new segment, and the spool is unhealthy until it succeeds.
    fn sync_unsynced(&mut self) -> std::io::Result<()> {
        let Some((held, _)) = self.unsynced.take() else {
            return Ok(());
        };
        match self.sync_open() {
            Ok(()) => {
                self.publish(held.last_n);
                self.after_sync();
                Ok(())
            }
            Err(e) => {
                self.fail(held, &e);
                Err(e)
            }
        }
    }

    /// The spool could not write or sync `held`: never touch the open file again, keep the
    /// records in memory and go unhealthy until a retry into a new segment succeeds.
    fn fail(&mut self, held: PendingBatch, e: &std::io::Error) {
        tracing::error!(
            code = AUDIT_SPOOL_SYNC_FAILED,
            error = %e,
            "audit spool write or sync failed; retrying into a new segment"
        );
        self.shared.healthy.store(false, Ordering::Release);
        self.abandon_segment(held.first_n);
        self.pending = Some(held);
    }

    /// Append `text` (records `first_n..=last_n`) to the open segment and sync it.
    fn write_and_sync(&mut self, first_n: u64, last_n: u64, text: &str) -> std::io::Result<()> {
        self.write_records(first_n, last_n, text)?;
        self.sync_open()
    }

    /// Append `text` (records `first_n..=last_n`) to the open segment (its page cache).
    fn write_records(&mut self, first_n: u64, last_n: u64, text: &str) -> std::io::Result<()> {
        if self.file.is_none() {
            self.start_segment(first_n)?;
        }
        let file = self.file.as_mut().expect("a segment is open");
        let need = self.write_pos + text.len() as u64;
        if need > self.allocated {
            let target = need.max((self.allocated + PREALLOC_CHUNK).min(self.cfg.segment_bytes));
            zero_fill(file, self.allocated, target)?;
            self.allocated = target;
        }
        file.seek(std::io::SeekFrom::Start(self.write_pos))?;
        file.write_all(text.as_bytes())?;
        file.flush()?;
        self.write_pos = need;
        let segment = self.segments.last_mut().expect("a segment is open");
        segment.bytes += text.len() as u64;
        segment.last_n = Some(last_n);
        Ok(())
    }

    /// Sync the open segment's data.
    fn sync_open(&mut self) -> std::io::Result<()> {
        self.shared
            .sync_started_ms
            .store(self.shared.now_ms(), Ordering::Release);
        if let Some(faults) = &self.faults {
            faults.stall();
        }
        let result = if self.faults.as_ref().is_some_and(|f| f.take()) {
            Err(std::io::Error::other("injected sync failure"))
        } else {
            match &self.file {
                Some(file) => file.sync_data(),
                None => Ok(()),
            }
        };
        self.shared.sync_started_ms.store(0, Ordering::Release);
        result
    }

    /// Create the segment whose first record is `first_n` and make it the open one. A file of
    /// that name left by a failed attempt holds only records about to be rewritten: it moves to
    /// `quarantine/`.
    fn start_segment(&mut self, first_n: u64) -> std::io::Result<()> {
        let path = self.cfg.dir.join(segment_name(first_n));
        if path.exists() {
            let stamp = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map(|d| d.as_millis())
                .unwrap_or(0);
            move_to_quarantine(&self.cfg.dir, &path, &format!(".failed-{stamp}"))?;
            self.segments.retain(|s| s.path != path);
        }
        let file = private_file_options()
            .read(true)
            .write(true)
            .create_new(true)
            .open(&path)?;
        sync_dir(&self.cfg.dir)?;
        self.write_pos = 0;
        self.allocated = 0;
        self.segments.push(Segment {
            path,
            first_n,
            last_n: None,
            bytes: 0,
        });
        self.file = Some(file);
        Ok(())
    }

    /// After a failed write: never touch that file again (Linux fsync-error semantics). What it
    /// may hold of the failed batch is rewritten into a new segment, so its records end before
    /// `first_n`.
    fn abandon_segment(&mut self, first_n: u64) {
        self.file = None;
        if let Some(segment) = self.segments.last_mut() {
            segment.last_n = first_n
                .checked_sub(1)
                .filter(|last| *last >= segment.first_n);
            // `bytes` keeps the records that synced: the file's own length counts the
            // zero-filled space ahead of them.
        }
    }

    /// Retry the failed batch into a new segment named after its first record.
    fn retry_pending(&mut self) {
        let Some(pending) = self.pending.take() else {
            return;
        };
        let attempt = self
            .start_segment(pending.first_n)
            .and_then(|()| self.write_and_sync(pending.first_n, pending.last_n, &pending.text));
        match attempt {
            Ok(()) => {
                tracing::info!(
                    first = pending.first_n,
                    last = pending.last_n,
                    "audit spool recovered: the held batch is synced"
                );
                self.shared.healthy.store(true, Ordering::Release);
                self.publish(pending.last_n);
                self.after_sync();
            }
            Err(e) => {
                tracing::error!(
                    code = AUDIT_SPOOL_SYNC_FAILED,
                    error = %e,
                    "audit spool retry failed; retrying again in 1 s"
                );
                self.abandon_segment(pending.first_n);
                self.pending = Some(pending);
            }
        }
    }

    fn publish(&self, durable: u64) {
        self.shared.durable.send_replace(durable);
    }

    /// Step 6: rotation, then the `max-bytes` check.
    fn after_sync(&mut self) {
        let rotate = self
            .segments
            .last()
            .is_some_and(|s| self.file.is_some() && s.bytes >= self.cfg.segment_bytes);
        if rotate {
            self.close_segment();
            self.sweep_segments();
        }
        self.update_unshipped();
    }

    /// [`AuditSpoolSender::drop_shipped_segments`], on the writer thread.
    fn drop_shipped(&mut self) -> Result<SpoolDropped, SpoolError> {
        if self.pending.is_some() {
            return Err(SpoolError::Io(std::io::Error::other(
                "the audit spool is unhealthy: its last sync failed",
            )));
        }
        self.sync_unsynced().map_err(SpoolError::Io)?;
        if self.segments.last().is_some_and(|s| s.last_n.is_some()) {
            self.close_segment();
            self.start_segment(self.next_n).map_err(SpoolError::Io)?;
        }
        let shipped = self.min_shipped();
        let newest = self.segments.last().map(|s| s.path.clone());
        let mut done = SpoolDropped::default();
        let mut failed = None;
        self.segments.retain(|s| {
            if Some(&s.path) == newest.as_ref() {
                return true;
            }
            let name = s
                .path
                .file_name()
                .map(|n| n.to_string_lossy().into_owned())
                .unwrap_or_default();
            if s.last_n.is_some_and(|last| last > shipped) {
                done.kept.push(name);
                return true;
            }
            match std::fs::remove_file(&s.path) {
                Ok(()) => {
                    done.deleted += 1;
                    false
                }
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => false,
                Err(e) => {
                    failed = Some(e);
                    true
                }
            }
        });
        if let Some(e) = failed {
            return Err(SpoolError::Io(e));
        }
        sync_dir(&self.cfg.dir).map_err(SpoolError::Io)?;
        if let Ok(entries) = std::fs::read_dir(self.cfg.dir.join(QUARANTINE_DIR)) {
            done.quarantined = entries
                .flatten()
                .map(|e| e.file_name().to_string_lossy().into_owned())
                .collect();
            done.quarantined.sort();
        }
        self.update_unshipped();
        Ok(done)
    }

    /// Rename `by` over `segment`, if that segment is still one of the spool's and its file is
    /// there; otherwise delete `by` and answer `false`. Only the writer deletes segments, so one
    /// it has deleted does not come back.
    fn replace_segment(&mut self, segment: &Path, by: &Path) -> std::io::Result<bool> {
        if !self.segments.iter().any(|s| s.path == segment) || !segment.try_exists()? {
            match std::fs::remove_file(by) {
                Err(e) if e.kind() != std::io::ErrorKind::NotFound => return Err(e),
                _ => return Ok(false),
            }
        }
        std::fs::rename(by, segment)?;
        sync_dir(&self.cfg.dir)?;
        Ok(true)
    }

    fn close_segment(&mut self) {
        if let Some(file) = self.file.take() {
            // Cut the zero-filled space off: a closed segment holds its records only.
            if let Err(e) = file.set_len(self.write_pos) {
                tracing::warn!(error = %e, "audit spool: trimming the closed segment failed");
            }
            if let Err(e) = file.sync_all() {
                tracing::warn!(error = %e, "audit spool: closing segment sync failed");
            }
            let _ = sync_dir(&self.cfg.dir);
        }
    }

    /// The lowest shipped-through over every configured store.
    fn min_shipped(&self) -> u64 {
        let progress = lock(&self.shared.progress);
        self.cfg
            .sinks
            .iter()
            .map(|sink| progress.get(sink).copied().unwrap_or(0))
            .min()
            .unwrap_or(0)
    }

    fn update_unshipped(&mut self) {
        self.last_recount = Instant::now();
        let shipped = self.min_shipped();
        let unshipped: u64 = self
            .segments
            .iter()
            .filter(|s| s.last_n.is_some_and(|last| last > shipped))
            .map(|s| s.bytes)
            .sum();
        self.shared
            .metrics
            .unshipped_bytes
            .store(unshipped, Ordering::Relaxed);
        let full = unshipped > self.cfg.max_bytes;
        if full && !self.full {
            tracing::error!(
                code = AUDIT_SPOOL_SYNC_FAILED,
                unshipped_bytes = unshipped,
                max_bytes = self.cfg.max_bytes,
                "audit spool is over max-bytes: step commits fail until the audit stores catch up"
            );
        } else if !full && self.full {
            tracing::info!("audit spool is back under max-bytes: step commits go ahead");
        }
        self.full = full;
        self.shared.full.store(full, Ordering::Release);
        let warn_at = self.cfg.max_bytes / 10 * 8;
        if unshipped >= warn_at && !self.warned_80 {
            self.warned_80 = true;
            tracing::warn!(
                unshipped_bytes = unshipped,
                max_bytes = self.cfg.max_bytes,
                "audit spool is over 80% of max-bytes: the audit stores are not keeping up"
            );
        } else if unshipped < warn_at {
            self.warned_80 = false;
        }
    }

    /// Delete each segment every store has shipped, once it is older than `retain`. The
    /// newest segment is never deleted (it is the open one, and it carries the next `n`).
    fn sweep_segments(&mut self) {
        let shipped = self.min_shipped();
        let retain = self.cfg.retain;
        let newest = self.segments.last().map(|s| s.path.clone());
        let mut removed = false;
        self.segments.retain(|s| {
            if Some(&s.path) == newest.as_ref() {
                return true;
            }
            let done = s.last_n.is_none_or(|last| last <= shipped);
            let old = std::fs::metadata(&s.path)
                .and_then(|m| m.modified())
                .ok()
                .and_then(|t| t.elapsed().ok())
                .is_some_and(|age| age >= retain);
            if done && old {
                match std::fs::remove_file(&s.path) {
                    Ok(()) => {
                        removed = true;
                        return false;
                    }
                    Err(e) if e.kind() == std::io::ErrorKind::NotFound => return false,
                    Err(e) => tracing::warn!(
                        segment = %s.path.display(),
                        error = %e,
                        "audit spool: a shipped segment could not be deleted"
                    ),
                }
            }
            true
        });
        if removed {
            let _ = sync_dir(&self.cfg.dir);
        }
    }

    fn housekeeping(&mut self) {
        self.last_housekeeping = Instant::now();
        // A segment that is gone from the directory is forgotten.
        self.segments.retain(|s| s.path.exists());
        self.sweep_segments();
        self.update_unshipped();
    }

    /// An event whose store is not configured is counted and logged, never written or re-routed.
    fn undeliverable(&mut self, event: &AuditEvent) {
        let key = (event.sink.clone(), event.deployment_id.clone());
        *lock(&self.shared.metrics.undeliverable)
            .entry(key.clone())
            .or_insert(0) += 1;
        let now = Instant::now();
        let due = self
            .undeliverable_logged
            .get(&key)
            .is_none_or(|at| now.duration_since(*at) >= UNDELIVERABLE_LOG_INTERVAL);
        if due {
            self.undeliverable_logged.insert(key, now);
            let sink = if event.sink.is_empty() {
                "<none>"
            } else {
                event.sink.as_str()
            };
            tracing::error!(
                code = AUDIT_UNDELIVERABLE,
                sink,
                deployment = %event.deployment_id,
                "audit events for store '{sink}' are not recorded: no such audit store is \
                 configured on this engine"
            );
        }
    }
}

enum Flow {
    Continue,
    Close(std::sync::mpsc::Sender<Result<(), SpoolError>>),
    Crash,
}

// ---------------------------------------------------------------------------------------------
// The reader
// ---------------------------------------------------------------------------------------------

/// Reads a spool's records in `n` order, across segments in name order.
pub struct SpoolReader {
    dir: PathBuf,
    /// The highest `n` returned (or the starting point).
    high: u64,
    /// The segment being read, and the byte offset and line number reached in it.
    segment: Option<PathBuf>,
    offset: u64,
    line: u64,
}

impl SpoolReader {
    pub(crate) fn new_at(dir: PathBuf, from_exclusive: u64) -> SpoolReader {
        SpoolReader {
            dir,
            high: from_exclusive,
            segment: None,
            offset: 0,
            line: 0,
        }
    }

    /// The highest `n` this reader has returned (or started after).
    pub fn position(&self) -> u64 {
        self.high
    }

    /// The segment being read, if any.
    pub fn current_segment(&self) -> Option<&Path> {
        self.segment.as_deref()
    }

    /// Up to `max` records with `position < n ≤ upto`, in order, stopping before the record
    /// whose line would take the batch past `max_bytes`; the first record is always taken,
    /// whatever its size. A record at or below the
    /// highest already returned is skipped. A torn last line of an older segment (left by a
    /// failed write) is skipped; one that does not parse in the middle of a segment is
    /// [`SpoolError::Corrupt`].
    ///
    /// An error is answered only when there is no record to hand out: the records read before it
    /// are returned, the reader stands at the failing line, and the next call meets the error.
    pub fn next_batch(
        &mut self,
        max: usize,
        upto: u64,
        max_bytes: usize,
    ) -> Result<Vec<SpoolRecord>, SpoolError> {
        self.next_batch_after(max, upto, max_bytes, &mut 0)
    }

    /// [`Self::next_batch`] for a batch that already holds `taken` line bytes: `max_bytes` counts
    /// them, and a record is taken whatever its size only when there are none. The bytes of the
    /// records returned are added to `taken`.
    pub(crate) fn next_batch_after(
        &mut self,
        max: usize,
        upto: u64,
        max_bytes: usize,
        taken: &mut usize,
    ) -> Result<Vec<SpoolRecord>, SpoolError> {
        let mut out = Vec::new();
        match self.read_into(max, upto, max_bytes, taken, &mut out) {
            Err(e) if out.is_empty() => Err(e),
            _ => Ok(out),
        }
    }

    /// Read into `out` as [`Self::next_batch_after`] says. The reader moves past each record as
    /// it is pushed, so what is in `out` at an error must still be handed out.
    fn read_into(
        &mut self,
        max: usize,
        upto: u64,
        max_bytes: usize,
        taken: &mut usize,
        out: &mut Vec<SpoolRecord>,
    ) -> Result<(), SpoolError> {
        if max == 0 || upto <= self.high {
            return Ok(());
        }
        let segments = list_segments(&self.dir)?;
        if segments.is_empty() {
            return Ok(());
        }
        // Where to read from: the current segment if it is still there, else the segment that
        // can hold `high + 1`.
        let mut index = match &self.segment {
            Some(current) => match segments.iter().position(|(_, p)| p == current) {
                Some(i) => i,
                None => {
                    self.offset = 0;
                    self.line = 0;
                    let name_first = current
                        .file_name()
                        .and_then(|n| n.to_str())
                        .and_then(segment_first_n)
                        .unwrap_or(0);
                    match segments.iter().position(|(first, _)| *first > name_first) {
                        Some(i) => i,
                        None => return Ok(()),
                    }
                }
            },
            None => {
                self.offset = 0;
                self.line = 0;
                segments
                    .iter()
                    .rposition(|(first, _)| *first <= self.high + 1)
                    .unwrap_or(0)
            }
        };
        loop {
            let (_, path) = &segments[index];
            let is_last = index + 1 == segments.len();
            if self.segment.as_ref() != Some(path) {
                self.segment = Some(path.clone());
                self.offset = 0;
                self.line = 0;
            }
            let file = match std::fs::File::open(path) {
                Ok(f) => f,
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                    if is_last {
                        return Ok(());
                    }
                    index += 1;
                    continue;
                }
                Err(e) => return Err(SpoolError::Io(e)),
            };
            let mut reader = std::io::BufReader::new(file);
            reader.seek(std::io::SeekFrom::Start(self.offset))?;
            let mut buf = Vec::new();
            let mut stop = false;
            loop {
                if out.len() >= max {
                    return Ok(());
                }
                buf.clear();
                // The open segment is zero-filled ahead of its records: a NUL is the end.
                if reader.fill_buf()?.first() == Some(&0) {
                    if is_last {
                        return Ok(());
                    }
                    break;
                }
                let read = reader.read_until(b'\n', &mut buf)?;
                if read == 0 {
                    break; // end of this segment
                }
                if buf.last() != Some(&b'\n') {
                    // An incomplete line: still being written (last segment), or a failed
                    // write's torn tail (older segment).
                    if is_last {
                        return Ok(());
                    }
                    break;
                }
                let parsed = std::str::from_utf8(&buf)
                    .ok()
                    .and_then(|line| SpoolRecord::parse(line).ok());
                match parsed {
                    Some(record) => {
                        if record.n > upto {
                            stop = true;
                            break;
                        }
                        if record.n > self.high
                            && *taken > 0
                            && taken.saturating_add(read) > max_bytes
                        {
                            return Ok(());
                        }
                        self.offset += read as u64;
                        self.line += 1;
                        if record.n > self.high {
                            *taken = taken.saturating_add(read);
                            self.high = record.n;
                            out.push(record);
                        }
                    }
                    None => {
                        // A final line of an older segment that does not parse is a failed
                        // write's tail; anywhere else it is corruption.
                        let mut rest = [0u8; 1];
                        let at_end = std::io::Read::read(&mut reader, &mut rest)? == 0;
                        if at_end && !is_last {
                            break;
                        }
                        if at_end && is_last {
                            // The writer has not finished this line yet (it is past `upto`).
                            return Ok(());
                        }
                        return Err(SpoolError::Corrupt {
                            segment: path.clone(),
                            line: self.line + 1,
                        });
                    }
                }
            }
            if stop || is_last {
                return Ok(());
            }
            index += 1;
        }
    }

    /// After [`SpoolError::Corrupt`]: skip the corrupt line and go on in the same segment.
    pub fn skip_line(&mut self) -> Result<(), SpoolError> {
        let Some(path) = &self.segment else {
            return Ok(());
        };
        let mut reader = std::io::BufReader::new(std::fs::File::open(path)?);
        reader.seek(std::io::SeekFrom::Start(self.offset))?;
        let mut buf = Vec::new();
        let read = reader.read_until(b'\n', &mut buf)?;
        self.offset += read as u64;
        self.line += 1;
        Ok(())
    }
}

/// Report the line `line` of `segment` that a shipper could not parse. Each line is counted and
/// logged once, whichever shipper meets it first. Of a closed segment a copy is kept in
/// `quarantine/`; the segment itself stays for the other stores and is deleted as any other once
/// every store has passed it. The newest segment, the one the writer appends to, is not copied.
pub(crate) fn report_corrupt_line(shared: &SpoolShared, segment: &Path, line: u64) {
    if !lock(&shared.corrupt_seen).insert((segment.to_path_buf(), line)) {
        return;
    }
    shared.metrics.count_corrupt();
    tracing::error!(
        code = AUDIT_SPOOL_CORRUPT,
        segment = %segment.display(),
        line,
        "audit spool: a record does not parse; it is skipped"
    );
    let newest = list_segments(&shared.dir)
        .ok()
        .and_then(|s| s.last().map(|(_, p)| p.clone()));
    if newest.as_deref() == Some(segment) {
        return;
    }
    if let Err(e) = copy_to_quarantine(&shared.dir, segment) {
        tracing::warn!(
            segment = %segment.display(),
            error = %e,
            "audit spool: a damaged segment could not be copied to quarantine"
        );
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample() -> AuditEvent {
        AuditEvent {
            sink: "jsonl".into(),
            deployment_id: "dep-000000000000000000000001".into(),
            tenant: "acme".into(),
            instance_id: "11111111-1111-1111-1111-111111111111".into(),
            seq: 7,
            at: "2026-11-24T12:00:00Z".into(),
            event_type: "NODE_ENTERED".into(),
            node_id: Some("Start".into()),
            diagnostic_code: None,
            diagnostic_json: Some("{\"error\":\"x\"}".into()),
            payload_json: "{\"b\":1,  \"a\":\"\\u00e9\"}".into(),
            correlation: [("orderRef".to_string(), "R-1".to_string())]
                .into_iter()
                .collect(),
            attempt: Some(crate::audit::AuditAttempt {
                id: "a-1".into(),
                base: 6,
                at: "2026-11-24T12:00:00.000000001Z".into(),
            }),
            ..Default::default()
        }
    }

    #[test]
    fn record_line_round_trips_and_keeps_the_payload_string_verbatim() {
        let record = SpoolRecord {
            n: 42,
            reference: None,
            event: sample(),
        };
        let line = record.to_line("spool-a");
        assert!(line.ends_with('\n'));
        assert_eq!(line.matches('\n').count(), 1);
        let back = SpoolRecord::parse(&line).unwrap();
        assert_eq!(back, record);
        assert_eq!(back.event.payload_json, "{\"b\":1,  \"a\":\"\\u00e9\"}");
        let v: serde_json::Value = serde_json::from_str(&line).unwrap();
        assert_eq!(v["v"], 1);
        assert_eq!(v["spool"], "spool-a");
        assert_eq!(v["diagnosticCode"], serde_json::Value::Null);
    }

    #[test]
    fn the_marks_of_a_record_round_trip_and_are_left_out_when_empty() {
        let plain = SpoolRecord {
            n: 1,
            reference: None,
            event: sample(),
        }
        .to_line("s");
        for key in ["undecided", "masked", "redactionOff"] {
            assert!(!plain.contains(key), "{plain}");
        }
        let record = SpoolRecord {
            n: 2,
            reference: None,
            event: AuditEvent {
                undecided: Some("behind".into()),
                masked: vec![sutra_executor::listener::MaskedItem {
                    name: Some("n".to_string()),
                    ..sutra_executor::listener::MaskedItem::new(
                        sutra_executor::listener::MaskedPart::Payload,
                        "C",
                    )
                }],
                redaction_off: true,
                ..sample()
            },
        };
        let line = record.to_line("s");
        assert_eq!(SpoolRecord::parse(&line).unwrap(), record);
        let jsonl: serde_json::Value = serde_json::from_str(&record.event.to_jsonl()).unwrap();
        assert_eq!(jsonl["undecided"], "behind");
        assert_eq!(jsonl["masked"][0]["name"], "n");
        assert_eq!(jsonl["redactionOff"], true);
    }

    #[test]
    fn a_torn_or_partial_line_does_not_parse() {
        let line = SpoolRecord {
            n: 1,
            reference: None,
            event: sample(),
        }
        .to_line("s");
        assert!(SpoolRecord::parse(&line[..line.len() / 2]).is_err());
        assert!(SpoolRecord::parse("[1,2]").is_err());
        assert!(SpoolRecord::parse("{\"v\":1}").is_err());
    }

    fn only(instance: &str) -> HashSet<String> {
        [instance.to_string()].into_iter().collect()
    }

    fn clear(event_type: &str) -> AuditEvent {
        AuditEvent {
            event_type: event_type.into(),
            redaction_off: true,
            ..sample()
        }
    }

    fn line_of(event: &AuditEvent) -> Vec<u8> {
        let line = SpoolRecord {
            n: 9,
            reference: None,
            event: event.clone(),
        }
        .to_line("s");
        line.trim_end_matches('\n').as_bytes().to_vec()
    }

    #[test]
    fn an_emptied_line_is_as_long_as_before() {
        let ids = only(&sample().instance_id);
        let failed = |code: Option<&str>| AuditEvent {
            diagnostic_code: code.map(str::to_string),
            diagnostic_json: Some("{\"error\":\"[C.X] key K-1 refused\"}".into()),
            ..clear("INSTANCE_FAILED")
        };
        let multi_byte = AuditEvent {
            payload_json: "{\"name\":\"\u{e9}\u{4e16}\u{1f600}\"}".into(),
            correlation: [("k\u{e9}".to_string(), "\u{4e16}".to_string())]
                .into_iter()
                .collect(),
            ..clear("NODE_LEFT")
        };
        let cases = [
            (clear("NODE_ENTERED"), sample().diagnostic_json),
            (
                failed(Some("C.X")),
                Some("{\"error\":\"[C.X]\"}".to_string()),
            ),
            (failed(None), None),
            (multi_byte, sample().diagnostic_json),
        ];
        for (event, diagnostic) in cases {
            let line = line_of(&event);
            let new = emptied_spool_line(&line, &ids).expect("there are values to take out");
            assert_eq!(new.len(), line.len());
            let back = SpoolRecord::parse(std::str::from_utf8(&new).unwrap()).unwrap();
            let expected = SpoolRecord {
                n: 9,
                reference: None,
                event: AuditEvent {
                    payload_json: "{}".into(),
                    correlation: Default::default(),
                    diagnostic_json: diagnostic,
                    ..event
                },
            };
            assert_eq!(back, expected);
            assert_eq!(emptied_spool_line(&new, &ids), None, "nothing is left");
        }
        let empty = AuditEvent {
            payload_json: "{}".into(),
            correlation: Default::default(),
            diagnostic_json: None,
            ..clear("INSTANCE_FAILED")
        };
        assert_eq!(emptied_spool_line(&line_of(&empty), &ids), None);
        // A code that is no shorter than the text it would replace goes too.
        let short = AuditEvent {
            diagnostic_code: Some("A.LONG.CODE".into()),
            diagnostic_json: Some("{\"error\":\"K-1\"}".into()),
            ..clear("INSTANCE_FAILED")
        };
        let new = emptied_spool_line(&line_of(&short), &ids).unwrap();
        let back = SpoolRecord::parse(std::str::from_utf8(&new).unwrap()).unwrap();
        assert_eq!(back.event.diagnostic_json, None);
    }

    #[test]
    fn a_failed_writes_tail_is_left_out() {
        let ids = only(&sample().instance_id);
        let mut records = line_of(&clear("NODE_ENTERED"));
        records.push(b'\n');
        records.extend_from_slice(b"not a record\n");
        for tail in [&[0u8; 64][..], &records[..records.len() / 3]] {
            let body = [&records[..], tail].concat();
            let (new, emptied) = emptied_segment(&body, &ids);
            assert_eq!(emptied, 1);
            assert_eq!(new.len(), records.len());
            assert!(new.ends_with(b"\nnot a record\n"), "copied as it stands");
        }
        let (_, emptied) = emptied_segment(&records, &only("another"));
        assert_eq!(emptied, 0);
    }

    #[tokio::test]
    async fn a_segment_that_was_deleted_does_not_come_back() {
        let dir = std::env::temp_dir().join(format!("sutra-spool-gone-{}", uuid::Uuid::new_v4()));
        let spool = AuditSpool::open(AuditSpoolConfig {
            dir: dir.clone(),
            ..AuditSpoolConfig::default()
        })
        .unwrap();
        let segment = dir.join(segment_name(1));
        let by = dir.join(format!("{}{REWRITE_SUFFIX}", segment_name(1)));
        std::fs::write(&by, b"{}\n").unwrap();
        let (answer, answered) = tokio::sync::oneshot::channel();
        let sent = spool.tx.send(SpoolMsg::Replace {
            segment: segment.clone(),
            by: by.clone(),
            answer,
        });
        assert!(sent.is_ok());
        assert!(!answered.await.unwrap().unwrap());
        assert!(!segment.exists() && !by.exists());
        spool.shutdown().unwrap();
        let _ = std::fs::remove_dir_all(dir);
    }
}
