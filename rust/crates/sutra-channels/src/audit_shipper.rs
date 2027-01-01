//! The audit shipper: one tokio task per configured audit store, loading the durable spool into
//! that store in order.
//!
//! At start it resumes after the larger of its checkpoint (`ship-<sink>.ckpt` in the spool
//! directory) and what the store itself reports already holding ([`AuditSink::recover`]). It then
//! waits for the spool to sync past that point, reads up to `batch-max` records (waiting
//! `batch-linger-ms` after the first for more), keeps the ones addressed to its store, ships them,
//! and checkpoints the last record READ, which includes other stores' records. A failed ship is
//! retried, the same batch, with exponential backoff: a record is never skipped. A store therefore
//! sees every one of its records at least once; a store whose `ship` is idempotent (SQL, JSONL)
//! holds each exactly once.
//!
//! A record of an attempt (every event a pass emits under a persistence bridge) is HELD until
//! that attempt's commit marker (`audit_attempts`): shipped on `COMMITTED`, dropped on
//! `ABORTED`. A `COMMITTED` marker that says the outcome is not known marks each released record
//! so. Holding blocks nothing else. The checkpoint stops before the oldest held record,
//! with the read position alongside it: after a restart the shipper re-reads from the
//! checkpoint, skips the records without an attempt up to the read position (they shipped), and
//! settles the attempts again from their markers; a store drops what it already holds.
//!
//! A call chain holds one record, its interruption record, for as long as its calls are out.
//! The checkpoint stops before it like before any held record, but a caller that waits for the
//! store ([`ShipperProgress::ship_through`]) does not wait for it.
//!
//! A caller concerned with some instances only waits for those
//! ([`ShipperProgress::settle_instances`]): the shipper publishes how far it has read and whose
//! records it holds, so another instance's long step does not keep such a caller waiting.

use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use crate::audit::AuditSink;
use crate::audit_attempts::INTERRUPTION_BASE;
use crate::audit_spool::{
    read_checkpoint, read_checkpoint_last, read_checkpoint_read, report_corrupt_line,
    write_checkpoint_read, AuditSpool, SpoolError, SpoolReader, SpoolRecord, SpoolShared,
};
use crate::diag::Diagnostic;

/// A store did not reach the requested record before the timeout.
pub const AUDIT_SHIP_TIMEOUT: &str = "SUTRA.AUDIT.SHIP.TIMEOUT";

const BACKOFF_START: Duration = Duration::from_millis(100);
const EMPTY_READ_PAUSE: Duration = Duration::from_millis(50);

/// The shipper's settings (`sutra.audit.batch-max`, `sutra.audit.batch-linger-ms`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ShipperConfig {
    /// The most records read into one batch.
    pub batch_max: usize,
    /// How long to wait after the first record of a batch for more.
    pub batch_linger: Duration,
    /// The longest pause between two attempts at a failing batch.
    pub backoff_max: Duration,
}

impl Default for ShipperConfig {
    fn default() -> ShipperConfig {
        ShipperConfig {
            batch_max: crate::audit::AUDIT_BATCH_MAX,
            batch_linger: Duration::from_millis(5),
            backoff_max: Duration::from_secs(30),
        }
    }
}

/// What the shipper has read, and the first record it holds of each instance (interruption
/// records left out).
#[derive(Default, Clone)]
struct ReadState {
    /// The last record read whose batch has been shipped and checkpointed. After a restart it
    /// starts at the checkpoint, from where the shipper reads again.
    read: u64,
    /// Instance id to the number of its oldest held record.
    held: Arc<HashMap<String, u64>>,
}

struct ShipperState {
    sink: String,
    /// The checkpoint: everything through it is settled.
    shipped: tokio::sync::watch::Sender<u64>,
    /// The number up to which nothing but interruption records is held: what a caller that
    /// waits for the store waits on.
    reached: tokio::sync::watch::Sender<u64>,
    /// What a caller that waits for some instances waits on.
    position: tokio::sync::watch::Sender<ReadState>,
    /// `n` of the last record the store accepted.
    last: tokio::sync::watch::Sender<Option<u64>>,
}

/// The handle of one running shipper.
pub struct ShipperHandle {
    state: Arc<ShipperState>,
    spool: Arc<SpoolShared>,
    stop: tokio::sync::watch::Sender<bool>,
    task: tokio::task::JoinHandle<()>,
}

impl ShipperHandle {
    /// The store this shipper loads.
    pub fn sink(&self) -> &str {
        &self.state.sink
    }

    /// The highest `n` checkpointed as shipped.
    pub fn shipped_through(&self) -> u64 {
        *self.state.shipped.borrow()
    }

    /// A cloneable view of this shipper's progress, for callers that must wait for the store to
    /// hold everything spooled before they read or amend it.
    pub fn progress(&self) -> ShipperProgress {
        ShipperProgress {
            state: Arc::clone(&self.state),
        }
    }

    /// Wait until the shipper has shipped through `n`, for at most `timeout`.
    pub async fn ship_through(&self, n: u64, timeout: Duration) -> Result<(), Diagnostic> {
        self.progress().ship_through(n, timeout).await
    }

    /// Ship what the spool has made durable, for at most `timeout`, then stop.
    pub async fn shutdown(self, timeout: Duration) {
        let durable = self.spool.durable_through();
        if let Err(d) = self.ship_through(durable, timeout).await {
            tracing::warn!(code = %d.code, "{}", d.message);
        }
        let _ = self.stop.send(true);
        let task = self.task;
        if tokio::time::timeout(Duration::from_millis(500), task)
            .await
            .is_err()
        {
            tracing::warn!(sink = %self.state.sink, "audit shipper did not stop in time");
        }
    }
}

/// How far one shipper has shipped (see [`ShipperHandle::progress`]).
#[derive(Clone)]
pub struct ShipperProgress {
    state: Arc<ShipperState>,
}

impl std::fmt::Debug for ShipperProgress {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ShipperProgress")
            .field("sink", &self.state.sink)
            .finish()
    }
}

impl ShipperProgress {
    /// The store this shipper loads.
    pub fn sink(&self) -> &str {
        &self.state.sink
    }

    /// The highest `n` checkpointed as shipped.
    pub fn shipped_through(&self) -> u64 {
        *self.state.shipped.borrow()
    }

    /// The last record read whose batch the store has. Held attempts do not hold it back, unlike
    /// [`ShipperProgress::shipped_through`].
    pub fn read_through(&self) -> u64 {
        self.state.position.borrow().read
    }

    /// The number [`Self::ship_through`] waits on: like [`Self::shipped_through`], but the
    /// interruption record of a call chain in flight does not hold it back.
    pub fn reached_through(&self) -> u64 {
        *self.state.reached.borrow()
    }

    /// `n` of the last record the store accepted, in the order of shipping; `None` when it has
    /// accepted none. A record released after being held can have a lower number than one
    /// accepted before it.
    pub fn last_sent(&self) -> Option<u64> {
        *self.state.last.borrow()
    }

    /// Wait until the shipper has shipped through `n`, for at most `timeout`. The interruption
    /// record of a call chain still in flight is not waited for: it would make the caller wait
    /// for every such chain.
    pub async fn ship_through(&self, n: u64, timeout: Duration) -> Result<(), Diagnostic> {
        let mut reached = self.state.reached.subscribe();
        let done = tokio::time::timeout(timeout, reached.wait_for(|through| *through >= n)).await;
        match done {
            Ok(Ok(_)) => Ok(()),
            _ => Err(Diagnostic::error(
                AUDIT_SHIP_TIMEOUT,
                format!(
                    "audit store '{}' shipped through {} of {n} within {timeout:?}; the rest ships \
                     at the next start",
                    self.state.sink,
                    *self.state.reached.borrow()
                ),
            )),
        }
    }

    /// Wait until every record of `instances` up to `n` is shipped or dropped, for at most
    /// `timeout`. Records of other instances are not waited for. The interruption record of a
    /// call chain is not waited for either. An instance id is unique across deployments, so it
    /// alone names the instance, also one whose records stand under two.
    pub async fn settle_instances(
        &self,
        instances: &[String],
        n: u64,
        timeout: Duration,
    ) -> Result<(), Diagnostic> {
        let held_up_to = |state: &ReadState, id: &str| state.held.get(id).is_some_and(|h| *h <= n);
        let mut position = self.state.position.subscribe();
        let done = tokio::time::timeout(
            timeout,
            position.wait_for(|state| {
                state.read >= n && !instances.iter().any(|id| held_up_to(state, id))
            }),
        )
        .await;
        match done {
            Ok(Ok(_)) => Ok(()),
            _ => {
                let state = self.state.position.borrow().clone();
                let held: Vec<&str> = instances
                    .iter()
                    .map(String::as_str)
                    .filter(|id| held_up_to(&state, id))
                    .collect();
                Err(Diagnostic::error(
                    AUDIT_SHIP_TIMEOUT,
                    format!(
                        "audit store '{}' read through {} of {n} within {timeout:?}; instances \
                         with records still held: [{}]",
                        self.state.sink,
                        state.read,
                        held.join(", ")
                    ),
                ))
            }
        }
    }
}

/// Start the shipper of `sink` over `spool` on `handle`.
pub fn spawn_audit_shipper(
    handle: &tokio::runtime::Handle,
    spool: &AuditSpool,
    sink: Arc<dyn AuditSink>,
    cfg: ShipperConfig,
) -> ShipperHandle {
    let (_, never) = tokio::sync::watch::channel(false);
    spawn_audit_shipper_held(handle, spool, sink, cfg, never)
}

/// As [`spawn_audit_shipper`], which passes a channel that stays `false`: while `hold` is `true`
/// the shipper hands its store nothing.
pub fn spawn_audit_shipper_held(
    handle: &tokio::runtime::Handle,
    spool: &AuditSpool,
    sink: Arc<dyn AuditSink>,
    cfg: ShipperConfig,
    hold: tokio::sync::watch::Receiver<bool>,
) -> ShipperHandle {
    let shared = spool.shared();
    let initial = read_checkpoint(&shared.dir, sink.name(), &shared.spool_id);
    let (shipped, _) = tokio::sync::watch::channel(initial);
    let (reached, _) = tokio::sync::watch::channel(initial);
    let (position, _) = tokio::sync::watch::channel(ReadState {
        read: initial,
        held: Default::default(),
    });
    let (last, _) = tokio::sync::watch::channel(read_checkpoint_last(
        &shared.dir,
        sink.name(),
        &shared.spool_id,
    ));
    let state = Arc::new(ShipperState {
        sink: sink.name().to_string(),
        shipped,
        reached,
        position,
        last,
    });
    let (stop, stop_rx) = tokio::sync::watch::channel(false);
    let task = handle.spawn(run(
        Arc::clone(&shared),
        Arc::clone(&state),
        sink,
        cfg,
        stop_rx,
        hold,
    ));
    ShipperHandle {
        state,
        spool: shared,
        stop,
        task,
    }
}

/// Read a batch, or the rest of one that already holds `taken` line bytes, off the blocking
/// pool: `(reader back, records or error, line bytes of the batch)`.
async fn read_batch(
    reader: SpoolReader,
    max: usize,
    upto: u64,
    mut taken: usize,
) -> (SpoolReader, Result<Vec<SpoolRecord>, SpoolError>, usize) {
    let mut reader = reader;
    match tokio::task::spawn_blocking(move || {
        let result =
            reader.next_batch_after(max, upto, crate::audit::AUDIT_BATCH_MAX_BYTES, &mut taken);
        (reader, result, taken)
    })
    .await
    {
        Ok(done) => done,
        Err(e) => std::panic::resume_unwind(e.into_panic()),
    }
}

async fn run(
    spool: Arc<SpoolShared>,
    state: Arc<ShipperState>,
    sink: Arc<dyn AuditSink>,
    cfg: ShipperConfig,
    mut stop: tokio::sync::watch::Receiver<bool>,
    mut hold: tokio::sync::watch::Receiver<bool>,
) {
    let name = state.sink.clone();
    let checkpoint = *state.shipped.borrow();
    // Step 1: resume after the larger of the checkpoint and what the store reports holding.
    let mut backoff = BACKOFF_START;
    let recovered = loop {
        match sink.recover(&spool.spool_id).await {
            Ok(n) => break n.unwrap_or(0),
            Err(d) => {
                tracing::warn!(code = %d.code, sink = %name, "audit store recovery failed: {}", d.message);
                spool.metrics.count_ship_failure(&name);
                if sleep_or_stop(&mut stop, backoff).await {
                    return;
                }
                backoff = (backoff * 2).min(cfg.backoff_max);
            }
        }
    };
    // Held attempts mean the store can hold records past the checkpoint while older ones are
    // still held: re-read from the checkpoint, and skip only the records without an attempt
    // up to what was read (or what the store reports holding).
    let mut through = checkpoint;
    let mut read_pos = read_checkpoint_read(&spool.dir, &name, &spool.spool_id).max(recovered);
    let skip_upto = read_pos;
    let mut reached = through;
    state.shipped.send_replace(through);
    state.reached.send_replace(reached);
    spool.set_progress(&name, through);
    let mut reader = SpoolReader::new_at(spool.dir.clone(), through);
    // Attempt id -> this store's records of it, waiting for the attempt's marker.
    let mut held: HashMap<String, Vec<SpoolRecord>> = Default::default();
    // Whose records `held` has, as published: built anew only when an attempt came or went.
    let mut held_instances: Arc<HashMap<String, u64>> = Default::default();
    let mut durable = spool.subscribe();
    loop {
        // Step 2: wait for records past `through`.
        let upto = loop {
            let now = *durable.borrow_and_update();
            spool
                .metrics
                .set_ship_lag(&name, now.saturating_sub(through));
            // Past what was read, not what is settled: held records are already read.
            if now > reader.position() {
                break now;
            }
            tokio::select! {
                changed = durable.changed() => if changed.is_err() { return; },
                _ = stop.changed() => return,
            }
        };
        let (back, first, taken) = read_batch(reader, cfg.batch_max, upto, 0).await;
        reader = back;
        let mut batch = match first {
            Ok(records) => records,
            Err(e) => {
                reader = handle_read_error(&spool, reader, e).await;
                continue;
            }
        };
        if !batch.is_empty() && batch.len() < cfg.batch_max && !cfg.batch_linger.is_zero() {
            if sleep_or_stop(&mut stop, cfg.batch_linger).await {
                return;
            }
            let upto = *durable.borrow();
            let (back, more, _) =
                read_batch(reader, cfg.batch_max - batch.len(), upto, taken).await;
            reader = back;
            match more {
                Ok(more) => batch.extend(more),
                Err(e) => reader = handle_read_error(&spool, reader, e).await,
            }
        }
        let Some(last_read) = batch.last().map(|r| r.n) else {
            // Nothing readable below `upto` yet (the directory listing raced the writer): look
            // again shortly.
            if sleep_or_stop(&mut stop, EMPTY_READ_PAUSE).await {
                return;
            }
            continue;
        };
        let mut mine: Vec<SpoolRecord> = Vec::new();
        let mut held_changed = false;
        for record in batch {
            if crate::audit_attempts::is_marker(&record.event) {
                let Some(attempt) = &record.event.attempt else {
                    continue;
                };
                // A prepare settles nothing: its outcome marker (or recovery's) follows.
                if record.event.event_type == crate::audit_attempts::MARKER_PREPARED {
                    continue;
                }
                if let Some(mut records) = held.remove(&attempt.id) {
                    held_changed = true;
                    if record.event.event_type == crate::audit_attempts::MARKER_COMMITTED {
                        // Kept on doubt: every record of the attempt says so.
                        if let Some(reason) = undecided_reason(&record.event) {
                            for held in &mut records {
                                held.event.undecided = Some(reason.clone());
                            }
                        }
                        mine.extend(records);
                    } else if !records.iter().any(is_interruption) {
                        // An interruption record that is dropped is a chain that ended: no
                        // step of it failed to commit.
                        spool.metrics.count_aborted(records.len() as u64);
                    }
                }
                continue;
            }
            if record.event.sink != name {
                continue;
            }
            match &record.event.attempt {
                Some(attempt) => held
                    .entry(attempt.id.clone())
                    .or_insert_with(|| {
                        held_changed = true;
                        Vec::new()
                    })
                    .push(record),
                None if record.n > skip_upto => mine.push(record),
                None => {}
            }
        }
        mine.sort_by_key(|r| r.n);
        // Steps 3 and 4: ship, retrying the same batch until it is accepted.
        let mut backoff = BACKOFF_START;
        while !mine.is_empty() {
            if wait_released(&mut hold, &mut stop).await {
                return;
            }
            match sink.ship(&spool.spool_id, &mine).await {
                Ok(()) => break,
                Err(d) => {
                    spool.metrics.count_ship_failure(&name);
                    tracing::warn!(
                        code = %d.code,
                        sink = %name,
                        records = mine.len(),
                        "audit ship failed; retrying the same batch: {}",
                        d.message
                    );
                    if sleep_or_stop(&mut stop, backoff).await {
                        return;
                    }
                    backoff = (backoff * 2).min(cfg.backoff_max);
                }
            }
        }
        // Before the progress is published: who waited for the store reads its last record too.
        if let Some(record) = mine.last() {
            state.last.send_replace(Some(record.n));
        }
        let last = *state.last.borrow();
        let dir: PathBuf = spool.dir.clone();
        let spool_id = spool.spool_id.clone();
        let sink_name = name.clone();
        read_pos = read_pos.max(last_read);
        // Settled through the record before the oldest one still held.
        let before_oldest = |interruptions: bool| {
            held.values()
                .filter_map(|records| records.first())
                .filter(|first| interruptions || !is_interruption(first))
                .map(|first| first.n)
                .min()
                .map_or(last_read, |oldest| oldest.saturating_sub(1).min(last_read))
        };
        let settled = before_oldest(true);
        let waited = before_oldest(false);
        let read = read_pos;
        let written = tokio::task::spawn_blocking(move || {
            write_checkpoint_read(&dir, &sink_name, &spool_id, settled, read, last)
        })
        .await;
        match written {
            Ok(Ok(())) => {}
            Ok(Err(e)) => tracing::warn!(
                sink = %name,
                error = %e,
                "audit shipper checkpoint write failed; those records may ship again"
            ),
            Err(e) => tracing::warn!(sink = %name, "audit shipper checkpoint task failed: {e}"),
        }
        through = through.max(settled);
        spool.set_progress(&name, through);
        state.shipped.send_replace(through);
        reached = reached.max(waited);
        state.reached.send_replace(reached);
        if held_changed {
            held_instances = Arc::new(oldest_held_by_instance(&held));
        }
        state.position.send_replace(ReadState {
            read: last_read,
            held: Arc::clone(&held_instances),
        });
        let now = *durable.borrow();
        spool
            .metrics
            .set_ship_lag(&name, now.saturating_sub(through));
    }
}

/// The number of the oldest held record of each instance, interruption records left out. The
/// records of one attempt are held in the order read, so the first is its oldest.
fn oldest_held_by_instance(held: &HashMap<String, Vec<SpoolRecord>>) -> HashMap<String, u64> {
    let mut oldest: HashMap<String, u64> = HashMap::new();
    for first in held
        .values()
        .filter_map(|records| records.first())
        .filter(|first| !is_interruption(first))
    {
        oldest
            .entry(first.event.instance_id.clone())
            .and_modify(|n| *n = (*n).min(first.n))
            .or_insert(first.n);
    }
    oldest
}

/// Whether `record` is a call chain's interruption record.
fn is_interruption(record: &SpoolRecord) -> bool {
    record
        .event
        .attempt
        .as_ref()
        .is_some_and(|a| a.base == INTERRUPTION_BASE)
}

/// The reason a `COMMITTED` marker gives when the attempt's outcome is not known.
fn undecided_reason(marker: &crate::audit::AuditEvent) -> Option<String> {
    let diagnostic: serde_json::Value =
        serde_json::from_str(marker.diagnostic_json.as_deref()?).ok()?;
    diagnostic["undecided"].as_str().map(str::to_string)
}

/// Step 6: a corrupt record is reported and skipped; any other read error is logged and retried
/// after a pause.
async fn handle_read_error(
    spool: &Arc<SpoolShared>,
    mut reader: SpoolReader,
    e: SpoolError,
) -> SpoolReader {
    match e {
        SpoolError::Corrupt { segment, line } => {
            let shared = Arc::clone(spool);
            if let Err(e) =
                tokio::task::spawn_blocking(move || report_corrupt_line(&shared, &segment, line))
                    .await
            {
                tracing::warn!("audit spool: the report of a corrupt line failed: {e}");
            }
            if let Err(e) = reader.skip_line() {
                tracing::warn!("audit spool: could not skip a corrupt line: {e}");
            }
        }
        other => {
            tracing::warn!("audit spool read failed: {other}");
            tokio::time::sleep(EMPTY_READ_PAUSE).await;
        }
    }
    reader
}

/// Wait while `hold` is `true`; `true` when the shipper was told to stop meanwhile. A hold whose
/// sender is gone stays as it was left.
async fn wait_released(
    hold: &mut tokio::sync::watch::Receiver<bool>,
    stop: &mut tokio::sync::watch::Receiver<bool>,
) -> bool {
    while *hold.borrow_and_update() {
        tokio::select! {
            changed = hold.changed() => if changed.is_err() {
                let _ = stop.changed().await;
                return true;
            },
            _ = stop.changed() => return true,
        }
    }
    false
}

/// Sleep `pause`; `true` when the shipper was told to stop meanwhile.
async fn sleep_or_stop(stop: &mut tokio::sync::watch::Receiver<bool>, pause: Duration) -> bool {
    tokio::select! {
        _ = tokio::time::sleep(pause) => *stop.borrow(),
        _ = stop.changed() => true,
    }
}
