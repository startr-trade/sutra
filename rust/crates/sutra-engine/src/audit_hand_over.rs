//! The shipping of the records a step hands over in its own transaction (`audit_hand_over`): one
//! task for each audit store reads the rows addressed to it, gives them to the store and deletes
//! them.
//!
//! Each task also keeps the store's switch, which says whether a pass that begins now hands its
//! records over or appends them to the spool. It is closed at the start, when the records that
//! wait for a store reach `sutra.audit.hand-over.max-bytes`, and when a step's insert is refused.
//! At each closing the store's spool shipper is held back until the rows that stood there have
//! been shipped, because the spool's records are the later ones.
//!
//! After a batch that was not full the next one waits, so that a steady load is gathered into few
//! commits of the store.

use std::collections::{BTreeMap, VecDeque};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::{Duration, Instant};

use sutra_channels::audit_shipper::AUDIT_SHIP_TIMEOUT;
use sutra_channels::{
    AuditSink, AuditSpoolSender, Diagnostic, HandOverSwitch, HeldRecords, ShipperConfig,
    ShipperProgress, SpoolRecord, AUDIT_BATCH_MAX_BYTES,
};
use sutra_persistence::stores::{
    HandOverAsk, HandOverBatch, HandOverRow, HandOverSight, HandOverTake, HandOverUse,
    PgAuditHandOverStore,
};
use sutra_persistence::PersistenceError;
use tokio::runtime::Handle;
use tokio::sync::{watch, Notify};
use tokio::task::JoinHandle;
use uuid::Uuid;

use crate::config::HandOverConfig;

/// Passes do not hand their records over, with the reason.
pub(crate) const AUDIT_HAND_OVER_UNAVAILABLE: &str = "SUTRA.AUDIT.HAND_OVER.UNAVAILABLE";
/// The records that wait for a store reached their bound.
const AUDIT_HAND_OVER_FULL: &str = "SUTRA.AUDIT.HAND_OVER.FULL";
/// Passes hand their records over again.
const AUDIT_HAND_OVER_RESUMED: &str = "SUTRA.AUDIT.HAND_OVER.RESUMED";
/// Rows wait for a store this engine does not have.
const AUDIT_HAND_OVER_NO_STORE: &str = "SUTRA.AUDIT.HAND_OVER.NO_STORE";
/// A waiting row does not parse.
const AUDIT_HAND_OVER_UNREADABLE: &str = "SUTRA.AUDIT.HAND_OVER.UNREADABLE";

/// `sutra.audit.hand_over.rows`, by `sink`: the rows that wait.
pub(crate) const METRIC_AUDIT_HAND_OVER_ROWS: &str = "sutra.audit.hand_over.rows";
/// `sutra.audit.hand_over.bytes`, by `sink`: the bytes of records that wait.
pub(crate) const METRIC_AUDIT_HAND_OVER_BYTES: &str = "sutra.audit.hand_over.bytes";
/// `sutra.audit.hand_over.oldest_seconds`, by `sink`: the age of the oldest row.
pub(crate) const METRIC_AUDIT_HAND_OVER_OLDEST: &str = "sutra.audit.hand_over.oldest_seconds";
/// `sutra.audit.hand_over.open`, by `sink`: 1 while passes hand over.
pub(crate) const METRIC_AUDIT_HAND_OVER_OPEN: &str = "sutra.audit.hand_over.open";

/// How often a task looks for rows without being woken.
const HAND_OVER_POLL: Duration = Duration::from_secs(1);
/// The least time between the beginnings of two batches when the first was not full: each is a
/// commit of the store that waits for a sync.
const HAND_OVER_GATHER: Duration = Duration::from_millis(50);
/// How long a store may take for one batch.
const HAND_OVER_SHIP_TIMEOUT: Duration = Duration::from_secs(30);
/// How long after a refused insert the switch stays closed, and how long a table that cannot be
/// used is left alone.
const HAND_OVER_RETRY: Duration = Duration::from_secs(60);
/// The most rows of one batch.
const BATCH_ROWS: i64 = 256;
/// The pause while another replica ships a store.
const LOCKED_PAUSE: Duration = Duration::from_millis(50);
const BACKOFF_START: Duration = Duration::from_millis(100);
/// How often the waiting rows are measured while a store is behind.
const BACKLOG_EVERY: Duration = Duration::from_secs(5);
/// How long after a closing the passes that had begun before it have written their rows.
const MARK_AFTER: Duration = Duration::from_secs(5);
/// How often an open is considered while the switch is closed, and how often the gate looks.
const GATE_EVERY: Duration = Duration::from_secs(1);
/// The switch opens only with fewer records than this left in the spool for the store.
const SPOOL_LEFT_BOUND: u64 = 1_000;
/// The age of the batch a read begins at.
const FLOOR_AGE: Duration = Duration::from_secs(10);
/// How often a read begins at the start of the table.
const FULL_READ_EVERY: Duration = Duration::from_secs(60);
/// The pause between two looks of a caller that waits for rows to be shipped.
const SETTLE_POLL: Duration = Duration::from_millis(50);

/// Why nothing can be concluded about the rows that wait.
pub(crate) const HIDDEN_ROWS: &str = "rows may wait in audit_hand_over and this role cannot see \
     them: it needs SELECT on audit_hand_over and audit_hand_over_state, and the policy of migration V1602";

fn locked<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(std::sync::PoisonError::into_inner)
}

/// What the task of a store last saw of the rows that wait.
#[derive(Debug, Clone, Copy, Default)]
pub(crate) struct HandOverFigures {
    pub rows: u64,
    pub bytes: u64,
    pub oldest: Option<time::OffsetDateTime>,
}

#[derive(Debug)]
struct SinkState {
    /// Wakes the shipping of the store.
    wake: Notify,
    /// Wakes the keeper of its switch.
    gate: Notify,
    /// Holds the store's spool shipper back while `true`.
    hold: watch::Sender<bool>,
    refused: Mutex<Option<Instant>>,
    figures: Mutex<HandOverFigures>,
}

/// What the lanes, the bridges and the waiting callers share with the shipping tasks.
#[derive(Clone, Debug)]
pub(crate) struct HandOverLink {
    pub store: PgAuditHandOverStore,
    pub switch: HandOverSwitch,
    sinks: Arc<BTreeMap<String, SinkState>>,
}

impl HandOverLink {
    /// Rows of `sink` have been committed.
    pub(crate) fn wake(&self, sink: &str) {
        if let Some(state) = self.sinks.get(sink) {
            state.wake.notify_one();
        }
    }

    /// A step's insert was refused: close the switch of these stores and note the time.
    pub(crate) fn refused(&self, sinks: &[String], error: &PersistenceError) {
        for sink in sinks {
            let Some(state) = self.sinks.get(sink) else {
                continue;
            };
            *locked(&state.refused) = Some(Instant::now());
            if self.switch.set(sink, false) {
                state.hold.send_replace(true);
                state.gate.notify_one();
                tracing::warn!(
                    code = AUDIT_HAND_OVER_UNAVAILABLE,
                    sink = %sink,
                    "audit records are not handed over; they take the spool: {error}"
                );
            }
        }
    }

    /// The stores of the link.
    pub(crate) fn sinks(&self) -> impl Iterator<Item = &str> {
        self.sinks.keys().map(String::as_str)
    }

    /// What the task of `sink` last saw.
    pub(crate) fn figures(&self, sink: &str) -> HandOverFigures {
        self.sinks
            .get(sink)
            .map(|state| *locked(&state.figures))
            .unwrap_or_default()
    }

    /// Whether the table has to be waited for: `false` where no row can be there. An error where
    /// rows may be there that this role cannot see, at once, since waiting does not change it.
    async fn look(
        &self,
        deadline: Instant,
        sinks: &str,
        timeout: Duration,
    ) -> Result<bool, Diagnostic> {
        loop {
            match self.store.sight().await {
                Ok(HandOverSight::Seen) => return Ok(true),
                Ok(HandOverSight::Empty) => return Ok(false),
                Ok(HandOverSight::Hidden) => return Err(behind(sinks, HIDDEN_ROWS)),
                Err(e) => {
                    // `false` while a transient error may still pass, else the error.
                    settled(Err(e), deadline, sinks, timeout)?;
                    tokio::time::sleep(SETTLE_POLL).await;
                }
            }
        }
    }

    /// Wait until no row of `instances` waits for one of `sinks`.
    pub(crate) async fn settle_instances(
        &self,
        instances: &[Uuid],
        sinks: &[&str],
        timeout: Duration,
    ) -> Result<(), Diagnostic> {
        if instances.is_empty() || sinks.is_empty() {
            return Ok(());
        }
        sinks.iter().for_each(|sink| self.wake(sink));
        let deadline = Instant::now() + timeout;
        if !self.look(deadline, &sinks.join(", "), timeout).await? {
            return Ok(());
        }
        loop {
            let waits = self.store.waits_for(instances, sinks).await;
            match settled(waits, deadline, &sinks.join(", "), timeout)? {
                true => return Ok(()),
                false => tokio::time::sleep(SETTLE_POLL).await,
            }
        }
    }

    /// Wait until every row of `sink` that is committed now has been shipped.
    pub(crate) async fn settle(&self, sink: &str, timeout: Duration) -> Result<(), Diagnostic> {
        self.wake(sink);
        let deadline = Instant::now() + timeout;
        if !self.look(deadline, sink, timeout).await? {
            return Ok(());
        }
        let mut newest = None;
        loop {
            let waits = match newest {
                Some(id) => self.store.waits_through(sink, id, &[]).await,
                None => match self.store.newest(sink).await {
                    Ok(None) => Ok(false),
                    Ok(id) => {
                        newest = id;
                        Ok(true)
                    }
                    Err(e) => Err(e),
                },
            };
            match settled(waits, deadline, sink, timeout)? {
                true => return Ok(()),
                false => tokio::time::sleep(SETTLE_POLL).await,
            }
        }
    }
}

#[cfg(test)]
impl HandOverLink {
    /// A link of one store that ships nothing and reaches no database.
    pub(crate) fn idle(sink: &str) -> HandOverLink {
        let state = SinkState {
            wake: Notify::new(),
            gate: Notify::new(),
            hold: watch::channel(false).0,
            refused: Mutex::new(None),
            figures: Mutex::new(HandOverFigures::default()),
        };
        let pool = sqlx::PgPool::connect_lazy("postgres://localhost/none").expect("a lazy pool");
        HandOverLink {
            store: PgAuditHandOverStore::new(pool),
            switch: HandOverSwitch::new([sink.to_string()]),
            sinks: Arc::new([(sink.to_string(), state)].into_iter().collect()),
        }
    }
}

/// Whether a wait is over: nothing waits any more, or the caller is told why not.
fn settled(
    waits: sutra_persistence::Result<bool>,
    deadline: Instant,
    sinks: &str,
    timeout: Duration,
) -> Result<bool, Diagnostic> {
    let reason = match waits {
        Ok(false) => return Ok(true),
        Ok(true) if Instant::now() < deadline => return Ok(false),
        Err(e) if e.is_transient() && Instant::now() < deadline => return Ok(false),
        Ok(true) => format!("records still wait after {timeout:?}"),
        Err(e) => e.to_string(),
    };
    Err(behind(sinks, &reason))
}

/// The answer to a wait that did not end.
fn behind(sinks: &str, reason: &str) -> Diagnostic {
    Diagnostic::error(
        AUDIT_SHIP_TIMEOUT,
        format!("audit store '{sinks}' is behind: {reason}"),
    )
}

/// The held attempts as rows of the table.
pub(crate) fn hand_over_rows(held: &[HeldRecords]) -> sutra_persistence::Result<Vec<HandOverRow>> {
    held.iter()
        .map(|held| {
            let invalid = |what: String| PersistenceError::InvalidArgument(what);
            Ok(HandOverRow {
                sink: held.sink.clone(),
                deployment: sutra_persistence::DeploymentId::new(&held.deployment_id)
                    .map_err(|e| invalid(e.to_string()))?,
                instance_id: Uuid::parse_str(&held.instance_id)
                    .map_err(|e| invalid(e.to_string()))?,
                record_count: i32::try_from(held.record_count)
                    .map_err(|e| invalid(e.to_string()))?,
                records: held.lines.clone(),
            })
        })
        .collect()
}

/// The facts the opening of a switch depends on.
#[derive(Debug, Clone, Copy)]
struct OpenFacts {
    /// `sutra.audit.hand-over.enabled`.
    enabled: bool,
    /// The tables can be used.
    usable: bool,
    /// The time since an insert was last refused.
    since_refused: Option<Duration>,
    /// Rows of the last closing still wait.
    mark_waits: bool,
    /// Records left in the spool for the store.
    left_in_spool: u64,
}

/// Whether the switch of a store may open.
fn may_open(facts: &OpenFacts) -> bool {
    facts.enabled
        && facts.usable
        && facts
            .since_refused
            .is_none_or(|since| since >= HAND_OVER_RETRY)
        && !facts.mark_waits
        && facts.left_in_spool < SPOOL_LEFT_BOUND
}

/// One store, and the spool's shipper of it.
pub(crate) struct HandOverSide {
    pub sink: Arc<dyn AuditSink>,
    pub spooled: ShipperProgress,
    pub hold: watch::Sender<bool>,
}

/// The shipping tasks of the hand-over, one for each store.
pub(crate) struct HandOverRuntime {
    link: HandOverLink,
    stop: watch::Sender<bool>,
    tasks: Vec<JoinHandle<()>>,
}

impl HandOverRuntime {
    /// Start one task for each store on `handle` and return at once. Every switch is closed.
    /// `shipper`: the linger and the batch of both shippers.
    pub(crate) fn start(
        handle: &Handle,
        store: PgAuditHandOverStore,
        sides: Vec<HandOverSide>,
        spool: AuditSpoolSender,
        cfg: HandOverConfig,
        shipper: ShipperConfig,
    ) -> HandOverRuntime {
        let switch = HandOverSwitch::new(sides.iter().map(|side| side.sink.name().to_string()));
        let mut states = BTreeMap::new();
        let mut stores = Vec::with_capacity(sides.len());
        for side in sides {
            let name = side.sink.name().to_string();
            states.insert(
                name.clone(),
                SinkState {
                    wake: Notify::new(),
                    gate: Notify::new(),
                    hold: side.hold,
                    refused: Mutex::new(None),
                    figures: Mutex::new(HandOverFigures::default()),
                },
            );
            stores.push((name, side.sink, side.spooled));
        }
        let link = HandOverLink {
            store,
            switch,
            sinks: Arc::new(states),
        };
        handle.spawn(warn_rows_without_a_store(link.clone()));
        let (stop, stopped) = watch::channel(false);
        let tasks = stores
            .into_iter()
            .map(|(name, sink, spooled)| {
                handle.spawn(ship_store(Arc::new(StoreTask {
                    link: link.clone(),
                    name,
                    sink,
                    spooled,
                    spool: spool.clone(),
                    cfg,
                    shipper: shipper.clone(),
                    ready: AtomicBool::new(false),
                    answered: AtomicBool::new(false),
                    refusing: AtomicBool::new(false),
                    congested: AtomicBool::new(false),
                    except: Mutex::new(Vec::new()),
                    unavailable: Mutex::new(None),
                    stopped: stopped.clone(),
                })))
            })
            .collect();
        HandOverRuntime { link, stop, tasks }
    }

    pub(crate) fn link(&self) -> HandOverLink {
        self.link.clone()
    }

    /// After the lanes have stopped: ship what waits, for at most `timeout`. The rest ships at
    /// the next start, or by another replica.
    pub(crate) async fn shutdown(self, timeout: Duration) {
        let _ = self.stop.send(true);
        let deadline = tokio::time::Instant::now() + timeout;
        for mut task in self.tasks {
            if tokio::time::timeout_at(deadline, &mut task).await.is_err() {
                task.abort();
                tracing::warn!("audit hand-over: rows are left to ship at the next start");
            }
        }
    }
}

/// Rows of a store that is no longer configured stay until it is back.
async fn warn_rows_without_a_store(link: HandOverLink) {
    let backlog = match link.store.backlog().await {
        Ok(backlog) => backlog,
        Err(e) => {
            tracing::debug!("audit hand-over: the waiting rows could not be counted: {e}");
            return;
        }
    };
    for (sink, waiting) in backlog {
        if !link.sinks.contains_key(&sink) {
            let age = waiting.oldest.map_or(0, age_seconds);
            tracing::warn!(
                code = AUDIT_HAND_OVER_NO_STORE,
                sink = %sink,
                rows = waiting.rows,
                oldest_seconds = age,
                "audit records wait for a store this engine does not have"
            );
        }
    }
}

/// The whole seconds since `at`.
pub(crate) fn age_seconds(at: time::OffsetDateTime) -> u64 {
    u64::try_from((time::OffsetDateTime::now_utc() - at).whole_seconds()).unwrap_or(0)
}

/// Where the reads of a store begin. While another transaction holds an old snapshot, deleted
/// rows cannot be removed, and a read from the start passes over all of them.
#[derive(Default)]
struct Floor {
    /// The first id of each batch read, by the time of the read.
    read: VecDeque<(Instant, i64)>,
    full_read: Option<Instant>,
}

impl Floor {
    fn next(&mut self, now: Instant) -> i64 {
        if self
            .full_read
            .is_none_or(|at| now.duration_since(at) >= FULL_READ_EVERY)
        {
            self.full_read = Some(now);
            return 0;
        }
        while self.read.len() > 1 && now.duration_since(self.read[1].0) >= FLOOR_AGE {
            self.read.pop_front();
        }
        match self.read.front() {
            Some((at, id)) if now.duration_since(*at) >= FLOOR_AGE => *id,
            _ => 0,
        }
    }

    fn note(&mut self, now: Instant, first: i64) {
        if self
            .read
            .back()
            .is_none_or(|(at, _)| now.duration_since(*at) >= GATE_EVERY)
        {
            self.read.push_back((now, first));
        }
    }
}

struct StoreTask {
    link: HandOverLink,
    name: String,
    sink: Arc<dyn AuditSink>,
    spooled: ShipperProgress,
    spool: AuditSpoolSender,
    cfg: HandOverConfig,
    shipper: ShipperConfig,
    /// The tables can be used and the store's state row is there.
    ready: AtomicBool,
    /// It is known whether the tables can be used.
    answered: AtomicBool,
    /// The store refused the last batch.
    refusing: AtomicBool,
    /// A batch was full, or another replica ships the store, since the rows were last measured.
    congested: AtomicBool,
    /// Rows that do not parse.
    except: Mutex<Vec<i64>>,
    /// The reason logged last for tables that cannot be used.
    unavailable: Mutex<Option<String>>,
    stopped: watch::Receiver<bool>,
}

impl StoreTask {
    fn state(&self) -> &SinkState {
        &self.link.sinks[&self.name]
    }

    fn stopping(&self) -> bool {
        *self.stopped.borrow()
    }

    /// Sleep, or less when the task is told to stop.
    async fn pause(&self, pause: Duration) {
        let mut stopped = self.stopped.clone();
        if !*stopped.borrow_and_update() {
            let _ = tokio::time::timeout(pause, stopped.changed()).await;
        }
    }

    /// Log why the tables cannot be used, once for each reason.
    fn log_unavailable(&self, reason: String) {
        let mut last = locked(&self.unavailable);
        if last.as_ref() != Some(&reason) {
            tracing::warn!(
                code = AUDIT_HAND_OVER_UNAVAILABLE,
                sink = %self.name,
                "audit records are not handed over; they take the spool: {reason}"
            );
            *last = Some(reason);
        }
    }

    /// Whether the tables can be used through the engine's pool; the reason is logged when not.
    async fn usable(&self) -> Result<bool, PersistenceError> {
        let reason = match self.link.store.usable().await? {
            HandOverUse::Usable => return Ok(true),
            HandOverUse::NoTable => "the hand-over tables are not there".to_string(),
            HandOverUse::NoRight(missing) => {
                format!("rights are missing: {}", missing.join(", "))
            }
            HandOverUse::HiddenRows => {
                "row-level security hides the rows from this role".to_string()
            }
        };
        self.log_unavailable(reason);
        Ok(false)
    }

    /// The store's source, once the tables can be used; `None` when told to stop first.
    async fn make_ready(&self) -> Option<String> {
        let mut pause = BACKOFF_START;
        while !self.stopping() {
            let opened = match self.usable().await {
                Ok(true) => self
                    .link
                    .store
                    .open(&[&self.name])
                    .await
                    .map(|states| states.first().map(|state| state.source.to_string())),
                Ok(false) => Ok(None),
                Err(e) => Err(e),
            };
            match opened {
                Ok(Some(source)) => {
                    self.ready.store(true, Ordering::SeqCst);
                    self.answered.store(true, Ordering::SeqCst);
                    self.state().gate.notify_one();
                    return Some(source);
                }
                Ok(None) => {
                    self.answered.store(true, Ordering::SeqCst);
                    self.state().gate.notify_one();
                    self.pause(HAND_OVER_RETRY).await;
                }
                Err(e) => {
                    if !e.is_transient() {
                        self.answered.store(true, Ordering::SeqCst);
                        self.state().gate.notify_one();
                    }
                    self.log_unavailable(e.to_string());
                    self.pause(pause).await;
                    pause = (pause * 2).min(self.shipper.backoff_max);
                }
            }
        }
        None
    }

    /// The records of the rows of `take`, each with its reference. A row that does not parse is
    /// logged, taken out of the batch and passed over from now on.
    fn records(&self, take: &mut HandOverTake) -> Vec<SpoolRecord> {
        let mut records = Vec::new();
        take.rows.retain(|row| match parse_row(&row.records) {
            Some(parsed) => {
                records.extend(parsed);
                true
            }
            None => {
                tracing::error!(
                    code = AUDIT_HAND_OVER_UNREADABLE,
                    sink = %self.name,
                    row = row.id,
                    "a waiting row of audit records does not parse; it stays in the table"
                );
                locked(&self.except).push(row.id);
                false
            }
        });
        records
    }

    /// Ship the rows of the store until told to stop, and then until none is left or the store
    /// refuses.
    async fn ship(&self) {
        let Some(source) = self.make_ready().await else {
            return;
        };
        let batch = HandOverBatch {
            rows: BATCH_ROWS,
            records: i64::try_from(self.shipper.batch_max).unwrap_or(i64::MAX),
            bytes: i64::try_from(AUDIT_BATCH_MAX_BYTES).unwrap_or(i64::MAX),
        };
        let mut floor = Floor::default();
        let mut only: Option<Vec<i64>> = None;
        let mut backoff = BACKOFF_START;
        let mut gather: Option<Instant> = None;
        loop {
            if !self.stopping() {
                let mut stopped = self.stopped.clone();
                let woken = tokio::select! {
                    () = self.state().wake.notified() => true,
                    () = tokio::time::sleep(HAND_OVER_POLL) => false,
                    _ = stopped.changed() => false,
                };
                if woken {
                    self.pause(self.shipper.batch_linger).await;
                }
            }
            loop {
                if let Some(since) = gather.take() {
                    let apart = HAND_OVER_GATHER.max(self.shipper.batch_linger);
                    self.pause(apart.saturating_sub(since.elapsed())).await;
                }
                let ask = HandOverAsk {
                    floor: match only {
                        Some(_) => 0,
                        None => floor.next(Instant::now()),
                    },
                    only: only.clone(),
                    except: locked(&self.except).clone(),
                };
                let began = Instant::now();
                let mut take = match self.link.store.take(&self.name, &batch, &ask).await {
                    Ok(Some(take)) => take,
                    Ok(None) => {
                        self.congested.store(true, Ordering::SeqCst);
                        if self.stopping() {
                            return;
                        }
                        tokio::time::sleep(LOCKED_PAUSE).await;
                        continue;
                    }
                    Err(e) => {
                        tracing::warn!(sink = %self.name, "audit hand-over read failed: {e}");
                        break;
                    }
                };
                if only.as_ref().is_some_and(|ids| take.rows.len() < ids.len()) {
                    // Another replica has shipped some of them.
                    only = None;
                    continue;
                }
                let Some(first) = take.rows.first().map(|row| row.id) else {
                    self.refusing.store(false, Ordering::SeqCst);
                    *locked(&self.state().figures) = HandOverFigures::default();
                    break;
                };
                floor.note(Instant::now(), first);
                let full = take.rows.len() as i64 >= batch.rows
                    || take.rows.iter().map(|r| r.records.len()).sum::<usize>()
                        >= AUDIT_BATCH_MAX_BYTES;
                let records = self.records(&mut take);
                let Some(last) = records.last().map(|r| r.reference(&source)) else {
                    continue;
                };
                let full = full || records.len() >= self.shipper.batch_max;
                let shipped =
                    tokio::time::timeout(HAND_OVER_SHIP_TIMEOUT, self.sink.ship(&source, &records))
                        .await;
                let failure = match shipped {
                    Ok(Ok(())) => None,
                    Ok(Err(d)) => Some(format!("{}: {}", d.code, d.message)),
                    Err(_) => Some(format!("no answer in {HAND_OVER_SHIP_TIMEOUT:?}")),
                };
                if let Some(failure) = failure {
                    self.spool.metrics().count_ship_failure(&self.name);
                    tracing::warn!(
                        sink = %self.name,
                        records = records.len(),
                        "audit ship failed; retrying the same rows: {failure}"
                    );
                    only = Some(take.rows.iter().map(|row| row.id).collect());
                    // Nothing stays open while waiting.
                    drop(take);
                    self.refusing.store(true, Ordering::SeqCst);
                    if self.stopping() {
                        return;
                    }
                    self.pause(backoff).await;
                    backoff = (backoff * 2).min(self.shipper.backoff_max);
                    continue;
                }
                only = None;
                backoff = BACKOFF_START;
                self.refusing.store(false, Ordering::SeqCst);
                if full {
                    self.congested.store(true, Ordering::SeqCst);
                }
                if let Err(e) = take.delete(&last).await {
                    tracing::warn!(
                        sink = %self.name,
                        "shipped audit rows could not be deleted; they are shipped again: {e}"
                    );
                    break;
                }
                if !full {
                    gather = Some(began);
                }
            }
            if self.stopping() {
                return;
            }
        }
    }

    /// Keep the store's switch and the hold of its spool shipper.
    async fn keep_switch(&self) {
        let state = self.state();
        let mut keeper = Keeper {
            mark: Some(Mark::At(Instant::now())),
            open: false,
            opened_before: false,
            full: false,
            measured: None,
            tried: None,
        };
        loop {
            tokio::select! {
                () = state.gate.notified() => {}
                () = tokio::time::sleep(GATE_EVERY) => {}
            }
            // A step's insert was refused.
            if keeper.open && !self.link.switch.is_open(&self.name) {
                keeper.close(state);
            }
            if !self.answered.load(Ordering::SeqCst) {
                continue;
            }
            self.measure(&mut keeper).await;
            self.release(&mut keeper).await;
            self.open(&mut keeper).await;
        }
    }

    /// While the store is behind, measure what waits, and close the switch at the bound.
    async fn measure(&self, keeper: &mut Keeper) {
        if keeper
            .measured
            .is_some_and(|at| at.elapsed() < BACKLOG_EVERY)
        {
            return;
        }
        let congested = self.congested.swap(false, Ordering::SeqCst);
        if !congested && !self.refusing.load(Ordering::SeqCst) {
            return;
        }
        keeper.measured = Some(Instant::now());
        let waiting = match self.link.store.backlog().await {
            Ok(mut backlog) => backlog.remove(&self.name),
            Err(e) => {
                tracing::warn!(sink = %self.name, "audit hand-over: rows not measured: {e}");
                return;
            }
        };
        let figures = waiting.map_or_else(HandOverFigures::default, |w| HandOverFigures {
            rows: u64::try_from(w.rows).unwrap_or(0),
            bytes: u64::try_from(w.bytes).unwrap_or(0),
            oldest: w.oldest,
        });
        let state = self.state();
        *locked(&state.figures) = figures;
        if figures.bytes < self.cfg.max_bytes {
            keeper.full = false;
            return;
        }
        if !keeper.full {
            keeper.full = true;
            tracing::warn!(
                code = AUDIT_HAND_OVER_FULL,
                sink = %self.name,
                bytes = figures.bytes,
                "the audit records that wait reached sutra.audit.hand-over.max-bytes; new \
                 passes take the spool"
            );
        }
        if keeper.open || keeper.mark.is_none() {
            self.link.switch.set(&self.name, false);
            keeper.close(state);
        }
    }

    /// Let the spool's shipper go on once no row of the last closing waits.
    async fn release(&self, keeper: &mut Keeper) {
        let waits = match keeper.mark {
            None => return,
            Some(Mark::At(at)) => {
                if Instant::now() < at {
                    return;
                }
                match self.link.store.newest(&self.name).await {
                    Ok(Some(id)) => {
                        keeper.mark = Some(Mark::Row(id));
                        self.waits_through(id).await
                    }
                    Ok(None) => Ok(false),
                    Err(e) => Err(e),
                }
            }
            Some(Mark::Row(id)) => self.waits_through(id).await,
        };
        // A table that cannot be read must not stop the spool too.
        let released = match waits {
            Ok(waits) => !waits,
            Err(e) => !e.is_transient(),
        };
        if released {
            keeper.mark = None;
            self.state().hold.send_replace(false);
        }
    }

    async fn waits_through(&self, id: i64) -> sutra_persistence::Result<bool> {
        let except = locked(&self.except).clone();
        self.link.store.waits_through(&self.name, id, &except).await
    }

    /// Open the switch when every condition holds.
    async fn open(&self, keeper: &mut Keeper) {
        if keeper.open
            || !self.ready.load(Ordering::SeqCst)
            || keeper.tried.is_some_and(|at| at.elapsed() < GATE_EVERY)
        {
            return;
        }
        let mut facts = OpenFacts {
            enabled: self.cfg.enabled,
            usable: true,
            since_refused: locked(&self.state().refused).map(|at| at.elapsed()),
            mark_waits: keeper.mark.is_some(),
            left_in_spool: self
                .spool
                .durable_through()
                .saturating_sub(self.spooled.read_through()),
        };
        if !may_open(&facts) {
            return;
        }
        keeper.tried = Some(Instant::now());
        facts.usable = matches!(self.usable().await, Ok(true));
        if !may_open(&facts) {
            return;
        }
        self.link.switch.set(&self.name, true);
        keeper.open = true;
        *locked(&self.unavailable) = None;
        if keeper.opened_before {
            tracing::info!(
                code = AUDIT_HAND_OVER_RESUMED,
                sink = %self.name,
                "audit records are handed over again"
            );
        }
        keeper.opened_before = true;
    }
}

/// The rows that stood in the table at a closing of the switch.
#[derive(Clone, Copy)]
enum Mark {
    /// To be noted at this time.
    At(Instant),
    /// The newest of them.
    Row(i64),
}

struct Keeper {
    /// Set while the spool's shipper is held back.
    mark: Option<Mark>,
    /// Whether the keeper has the switch open.
    open: bool,
    opened_before: bool,
    /// Whether the bound has been reported.
    full: bool,
    measured: Option<Instant>,
    tried: Option<Instant>,
}

impl Keeper {
    /// The switch is closed and the spool's shipper held: note what waits a little later.
    fn close(&mut self, state: &SinkState) {
        self.open = false;
        state.hold.send_replace(true);
        self.mark = Some(Mark::At(Instant::now() + MARK_AFTER));
    }
}

/// The records of one row, each with its reference `<attemptId>:<seq>`; `None` when a line does
/// not parse or names no attempt.
fn parse_row(records: &str) -> Option<Vec<SpoolRecord>> {
    records
        .lines()
        .map(|line| {
            let mut record = SpoolRecord::parse(line).ok()?;
            let attempt = record.event.attempt.as_ref()?;
            record.reference = Some(format!("{}:{}", attempt.id, record.event.seq));
            Some(record)
        })
        .collect()
}

/// The task of one store.
async fn ship_store(task: Arc<StoreTask>) {
    tokio::select! {
        () = task.ship() => {}
        () = task.keep_switch() => {}
    }
    // At a stop with nothing left the spool's shipper need not wait.
    if matches!(task.link.store.newest(&task.name).await, Ok(None)) {
        task.state().hold.send_replace(false);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_switch_opens_when_every_condition_holds() {
        let open = OpenFacts {
            enabled: true,
            usable: true,
            since_refused: None,
            mark_waits: false,
            left_in_spool: 0,
        };
        assert!(may_open(&open));
        for closed in [
            OpenFacts {
                enabled: false,
                ..open
            },
            OpenFacts {
                usable: false,
                ..open
            },
            OpenFacts {
                since_refused: Some(HAND_OVER_RETRY - Duration::from_millis(1)),
                ..open
            },
            OpenFacts {
                mark_waits: true,
                ..open
            },
            OpenFacts {
                left_in_spool: 1_000,
                ..open
            },
        ] {
            assert!(!may_open(&closed), "{closed:?}");
        }
        assert!(may_open(&OpenFacts {
            since_refused: Some(HAND_OVER_RETRY),
            left_in_spool: 999,
            ..open
        }));
    }

    #[test]
    fn a_read_begins_at_a_batch_of_ten_seconds_ago() {
        let start = Instant::now();
        let at = |seconds| start + Duration::from_secs(seconds);
        let mut floor = Floor::default();
        assert_eq!(floor.next(at(0)), 0, "the first read");
        floor.note(at(0), 5);
        assert_eq!(floor.next(at(9)), 0);
        floor.note(at(9), 40);
        assert_eq!(floor.next(at(10)), 5);
        assert_eq!(floor.next(at(19)), 40);
        assert_eq!(floor.next(at(60)), 0, "one read a minute is whole");
        assert_eq!(floor.next(at(61)), 40);
    }
}
