//! Commit markers for audit attempts.
//!
//! Every audit event a pass emits carries its attempt ([`crate::AuditAttempt`]). The shippers
//! hold an attempt's records until the spool says what became of its step:
//!
//! - [`MARKER_COMMITTED`]: the step's database commit succeeded; the records ship.
//! - [`MARKER_ABORTED`]: the step did not commit; the records are dropped, never shipped.
//!
//! A marker is a spool record with sink [`MARKER_SINK`] (every shipper reads it, none ships it),
//! the attempt, its deployment and instance, and the attempt's last seq. Markers ride the next
//! group sync: no step waits for them.
//!
//! One [`AuditAttemptTracker`] serves a lane: its audit listener registers every attempt it
//! opens, its persistence bridge settles them after each commit, and the lane aborts whatever is
//! still open when it finishes a request. An attempt whose commit returned an error is handed to
//! the engine's resolver ([`AuditAttemptTracker::take_unknown`]), which decides it from the
//! status of the transactions it was prepared under, as recovery does at start for the attempts a
//! crash left unmarked.
//!
//! A synchronous call chain holds one more record while its calls are out, its interruption
//! record (base [`INTERRUPTION_BASE`]): the end its trail gets if it never reaches one.
//!
//! An attempt keeps every transaction it was prepared under: a commit that is retried runs in a
//! new one, and any of them can be the one that landed. Beside each id stands where it ran
//! ([`StepDatabaseMark`]), so that a database that was replaced or restored is not asked about an
//! id that means something else there. An attempt nobody can decide is kept, and its marker says
//! why ([`OpenAttempt::undecided_marker`]).
//!
//! A tracker with a [`HandOverSwitch`] keeps the records of a pass in memory while the switch is
//! open for their store, so that the step's own transaction can write them
//! ([`AuditAttemptTracker::held`]). Such a pass needs no marker: its records are there exactly
//! when its step committed. A pass that cannot be handed over is appended to the spool and marked
//! as above.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Instant;

use crate::audit::{AuditAttempt, AuditEvent, SpoolRecord};
use crate::audit_spool::AuditSpoolSender;

/// The most record bytes a pass keeps in memory for its step's transaction; a larger pass takes the
/// spool.
pub const HAND_OVER_MAX_ATTEMPT_BYTES: usize = 4 * 1024 * 1024;

/// What a held record is counted as beyond the lengths of its texts.
const HELD_RECORD_OVERHEAD_BYTES: usize = 512;

/// For each store, whether a pass that begins now may hand its records over. Shared by the lanes,
/// the shippers and the bridge.
#[derive(Debug, Clone, Default)]
pub struct HandOverSwitch(Arc<BTreeMap<String, AtomicBool>>);

impl HandOverSwitch {
    /// All `sinks`, closed until [`Self::set`].
    pub fn new(sinks: impl IntoIterator<Item = String>) -> HandOverSwitch {
        HandOverSwitch(Arc::new(
            sinks
                .into_iter()
                .map(|sink| (sink, AtomicBool::new(false)))
                .collect(),
        ))
    }

    /// `false` for a store it does not know.
    pub fn is_open(&self, sink: &str) -> bool {
        self.0
            .get(sink)
            .is_some_and(|open| open.load(Ordering::SeqCst))
    }

    /// Whether any store is open.
    pub fn any_open(&self) -> bool {
        self.0.values().any(|open| open.load(Ordering::SeqCst))
    }

    /// Open or close `sink`. Answers whether this changed it.
    pub fn set(&self, sink: &str, open: bool) -> bool {
        self.0
            .get(sink)
            .is_some_and(|state| state.swap(open, Ordering::SeqCst) != open)
    }
}

/// Where the records of an open attempt are.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AttemptRecords {
    /// No record yet: the first one decides.
    None,
    /// In memory, for the step's transaction. All go to one store.
    Held {
        sink: String,
        records: Vec<AuditEvent>,
        bytes: usize,
    },
    /// Appended to the spool.
    Spooled,
}

/// One held attempt, written out.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HeldRecords {
    pub sink: String,
    pub deployment_id: String,
    pub instance_id: String,
    pub record_count: usize,
    /// One spool line a record, numbered from 1.
    pub lines: String,
}

/// The size a held record counts with.
fn held_bytes(event: &AuditEvent) -> usize {
    let correlation: usize = event
        .correlation
        .iter()
        .map(|(name, value)| name.len() + value.len())
        .sum();
    let point = event.point.as_ref().map_or(0, |point| {
        point.name.len()
            + point.key.as_ref().map_or(0, String::len)
            + serde_json::to_string(&point.fields).map_or(0, |fields| fields.len())
    });
    event.payload_json.len()
        + event.diagnostic_json.as_ref().map_or(0, String::len)
        + correlation
        + point
        + HELD_RECORD_OVERHEAD_BYTES
}

/// The attempt's records belong to step transaction `xid` (written inside it, before the
/// barrier that precedes its `COMMIT`); recovery asks the database how it ended.
pub const MARKER_PREPARED: &str = "SUTRA.AUDIT.ATTEMPT_PREPARED";
/// The step of the attempt committed: ship its records.
pub const MARKER_COMMITTED: &str = "SUTRA.AUDIT.ATTEMPT_COMMITTED";
/// The step of the attempt did not commit: drop its records.
pub const MARKER_ABORTED: &str = "SUTRA.AUDIT.ATTEMPT_ABORTED";
/// The sink a marker is addressed to: every shipper reads it, none ships it.
pub const MARKER_SINK: &str = "*";

/// The base of an administration event's attempt (a cancel): a number no pass begins from, so in
/// every store it neither replaces a pass's records nor is replaced by one. A later one of the same
/// instance does not replace an earlier one by this number either.
pub const ADMIN_EVENT_BASE: u32 = i32::MAX as u32 - 1;

/// The base of a call chain's interruption record: like [`ADMIN_EVENT_BASE`], a number no pass
/// begins from, so it replaces no pass's records and none replaces it.
pub const INTERRUPTION_BASE: u32 = i32::MAX as u32;

/// The transaction id of a step that wrote nothing to the database.
pub(crate) const NO_TRANSACTION: &str = "none";

/// Whether `event` is a commit marker.
pub fn is_marker(event: &AuditEvent) -> bool {
    event.sink == MARKER_SINK
        && (event.event_type == MARKER_COMMITTED
            || event.event_type == MARKER_ABORTED
            || event.event_type == MARKER_PREPARED)
}

/// Where a step transaction ran: enough to tell later whether the database that is asked about it is
/// the one that ran it. A member the server did not give is `None`.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct StepDatabaseMark {
    /// The cluster's system identifier.
    pub system: Option<String>,
    /// The WAL timeline, 8 hex digits.
    pub timeline: Option<String>,
    /// The WAL insert position when the step was prepared.
    pub position: Option<String>,
}

/// One transaction an attempt was prepared under.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PreparedStep {
    /// The transaction id, or `none` for a step that wrote nothing.
    pub xid: String,
    /// Where that transaction ran.
    pub mark: StepDatabaseMark,
    /// When this process prepared it; `None` for one read back from the spool. Not written.
    pub since: Option<Instant>,
}

/// An attempt a lane opened and has not settled yet.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OpenAttempt {
    pub attempt: AuditAttempt,
    pub deployment_id: String,
    pub instance_id: String,
    /// The seq of its last event so far.
    pub last_seq: u32,
    /// Whether it recorded `INSTANCE_COMPLETED` or `INSTANCE_FAILED`.
    pub terminal: bool,
    /// Every transaction the attempt was prepared under, oldest first.
    pub prepared: Vec<PreparedStep>,
    /// The record is a call chain's interruption record.
    pub interruption: bool,
    /// Where the attempt's records are.
    pub records: AttemptRecords,
}

impl OpenAttempt {
    /// The `PREPARED` marker of this attempt under `step`. A member of the mark the server did
    /// not give is left out.
    pub fn prepared_marker(&self, step: &PreparedStep) -> AuditEvent {
        let mut diagnostic = serde_json::Map::new();
        diagnostic.insert("xid".into(), step.xid.clone().into());
        for (key, value) in [
            ("system", &step.mark.system),
            ("timeline", &step.mark.timeline),
            ("position", &step.mark.position),
        ] {
            if let Some(value) = value {
                diagnostic.insert(key.into(), value.clone().into());
            }
        }
        AuditEvent {
            event_type: MARKER_PREPARED.to_string(),
            diagnostic_json: Some(serde_json::Value::Object(diagnostic).to_string()),
            ..self.marker(false)
        }
    }

    /// `COMMITTED` for an attempt nobody can decide: its records are kept, and `diagnosticJson`
    /// (`{"undecided":"<reason>"}`) says that its outcome is not known.
    pub fn undecided_marker(&self, reason: &str) -> AuditEvent {
        AuditEvent {
            diagnostic_json: Some(serde_json::json!({ "undecided": reason }).to_string()),
            ..self.marker(true)
        }
    }

    /// End this attempt. `Spooled`: append `marker(committed)`. `Held` and committed: append the
    /// records, then the marker. `Held` or `None` and not committed: nothing, no store ever hears
    /// of it.
    pub fn settle_into(mut self, spool: &AuditSpoolSender, committed: bool) {
        match self.records {
            AttemptRecords::Spooled => {}
            AttemptRecords::Held { .. } if committed => self.spill(spool),
            AttemptRecords::Held { .. } | AttemptRecords::None => return,
        }
        spool.append(self.marker(committed));
    }

    /// Append held records to the spool; from here the attempt is `Spooled`.
    pub fn spill(&mut self, spool: &AuditSpoolSender) {
        if let AttemptRecords::Held { records, .. } =
            std::mem::replace(&mut self.records, AttemptRecords::Spooled)
        {
            for record in records {
                spool.append(record);
            }
        }
    }

    /// The marker that settles this attempt.
    pub fn marker(&self, committed: bool) -> AuditEvent {
        AuditEvent {
            sink: MARKER_SINK.to_string(),
            deployment_id: self.deployment_id.clone(),
            tenant: String::new(),
            instance_id: self.instance_id.clone(),
            seq: self.last_seq,
            at: self.attempt.at.clone(),
            event_type: if committed {
                MARKER_COMMITTED
            } else {
                MARKER_ABORTED
            }
            .to_string(),
            node_id: None,
            diagnostic_code: None,
            diagnostic_json: None,
            payload_json: "{}".to_string(),
            correlation: Default::default(),
            attempt: Some(self.attempt.clone()),
            ..Default::default()
        }
    }
}

/// The attempts one lane has open (see the module docs). Cheap to clone: one shared list.
#[derive(Debug, Clone, Default)]
pub struct AuditAttemptTracker {
    open: Arc<Mutex<Vec<OpenAttempt>>>,
    /// `None`: every pass takes the spool.
    switch: Option<HandOverSwitch>,
    /// The instance whose passes take the spool, whatever the switch says.
    spool_only: Arc<Mutex<Option<String>>>,
}

impl AuditAttemptTracker {
    pub fn new() -> AuditAttemptTracker {
        AuditAttemptTracker::default()
    }

    /// A tracker whose passes hand over while `switch` is open.
    pub fn with_hand_over(switch: HandOverSwitch) -> AuditAttemptTracker {
        AuditAttemptTracker {
            switch: Some(switch),
            ..AuditAttemptTracker::default()
        }
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, Vec<OpenAttempt>> {
        self.open.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// The listener opened `attempt` for an instance.
    pub fn register(&self, deployment_id: &str, instance_id: &str, attempt: &AuditAttempt) {
        self.lock().push(OpenAttempt {
            attempt: attempt.clone(),
            deployment_id: deployment_id.to_string(),
            instance_id: instance_id.to_string(),
            last_seq: attempt.base,
            terminal: false,
            prepared: Vec::new(),
            interruption: false,
            // Without a switch there is nothing for the first record to decide.
            records: match self.switch {
                Some(_) => AttemptRecords::None,
                None => AttemptRecords::Spooled,
            },
        });
    }

    /// Take one event of an open attempt: keep it, or append it to the spool.
    pub fn record(&self, spool: &AuditSpoolSender, mut event: AuditEvent) {
        event.redaction_off |= spool.redaction_off_for(&event.deployment_id);
        let mut open = self.lock();
        let Some(attempt) = event
            .attempt
            .as_ref()
            .and_then(|a| open.iter_mut().find(|o| o.attempt.id == a.id))
        else {
            spool.append(event);
            return;
        };
        if attempt.records == AttemptRecords::None {
            let holds = self
                .switch
                .as_ref()
                .is_some_and(|switch| switch.is_open(&event.sink))
                && !self.is_spool_only(&attempt.instance_id)
                && !event.redaction_off
                && uuid::Uuid::parse_str(&attempt.instance_id).is_ok();
            attempt.records = if holds {
                AttemptRecords::Held {
                    sink: event.sink.clone(),
                    records: Vec::new(),
                    bytes: 0,
                }
            } else {
                AttemptRecords::Spooled
            };
        }
        if let AttemptRecords::Held {
            sink,
            records,
            bytes,
        } = &mut attempt.records
        {
            let total = bytes.saturating_add(held_bytes(&event));
            if !event.redaction_off && event.sink == *sink && total <= HAND_OVER_MAX_ATTEMPT_BYTES {
                *bytes = total;
                records.push(event);
                return;
            }
            attempt.spill(spool);
        }
        spool.append(event);
    }

    /// Whether an open attempt is in the spool, so that the step needs its marker and its sync.
    pub fn has_spooled(&self) -> bool {
        self.lock()
            .iter()
            .any(|o| o.records == AttemptRecords::Spooled)
    }

    /// While set, passes of this instance take the spool, whatever the switch says.
    pub fn spool_only(&self, instance_id: Option<&str>) {
        *self.spool_only.lock().unwrap_or_else(|e| e.into_inner()) =
            instance_id.map(str::to_string);
    }

    fn is_spool_only(&self, instance_id: &str) -> bool {
        self.spool_only
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .as_deref()
            == Some(instance_id)
    }

    /// [`OpenAttempt::spill`] for every open attempt.
    pub fn spill_all(&self, spool: &AuditSpoolSender) {
        for attempt in self.lock().iter_mut() {
            attempt.spill(spool);
        }
    }

    /// The held attempts as rows, in the order the attempts began. Does not change them: a step
    /// that is run again hands over again.
    pub fn held(&self) -> Vec<HeldRecords> {
        self.lock()
            .iter()
            .filter_map(|o| {
                let AttemptRecords::Held { sink, records, .. } = &o.records else {
                    return None;
                };
                let lines = (1..)
                    .zip(records)
                    .map(|(n, event)| {
                        SpoolRecord {
                            n,
                            reference: None,
                            event: event.clone(),
                        }
                        .to_line("-")
                    })
                    .collect();
                Some(HeldRecords {
                    sink: sink.clone(),
                    deployment_id: o.deployment_id.clone(),
                    instance_id: o.instance_id.clone(),
                    record_count: records.len(),
                    lines,
                })
            })
            .collect()
    }

    /// The transaction that took the held attempts has committed: forget them. Answers their
    /// stores, each once.
    pub fn handed_over(&self) -> Vec<String> {
        let mut stores: Vec<String> = Vec::new();
        self.lock().retain(|o| {
            let AttemptRecords::Held { sink, .. } = &o.records else {
                return true;
            };
            if !stores.contains(sink) {
                stores.push(sink.clone());
            }
            false
        });
        stores
    }

    /// The listener emitted event `seq` of type `event_type` under `attempt_id`.
    pub fn observe(&self, attempt_id: &str, seq: u32, event_type: &str) {
        if let Some(open) = self.lock().iter_mut().find(|o| o.attempt.id == attempt_id) {
            open.last_seq = open.last_seq.max(seq);
            open.terminal |= event_type == "INSTANCE_COMPLETED" || event_type == "INSTANCE_FAILED";
        }
    }

    /// Whether any attempt is open.
    pub fn has_open(&self) -> bool {
        !self.lock().is_empty()
    }

    /// Whether `attempt_id` is still open (not settled).
    pub fn is_open(&self, attempt_id: &str) -> bool {
        self.lock().iter().any(|o| o.attempt.id == attempt_id)
    }

    /// The highest seq an open attempt of `instance_id` has emitted: what the step about to
    /// commit persists as the instance's audit high-water.
    pub fn high_water(&self, deployment_id: &str, instance_id: &str) -> Option<u32> {
        self.lock()
            .iter()
            .filter(|o| o.deployment_id == deployment_id && o.instance_id == instance_id)
            .map(|o| o.last_seq)
            .max()
    }

    /// Take the open attempts of one instance out of the list, without a marker: a call chain
    /// keeps them while the lane serves other requests.
    pub fn detach(&self, deployment_id: &str, instance_id: &str) -> Vec<OpenAttempt> {
        let mut open = self.lock();
        let (taken, rest) = std::mem::take(&mut *open)
            .into_iter()
            .partition(|o| o.deployment_id == deployment_id && o.instance_id == instance_id);
        *open = rest;
        taken
    }

    /// Put attempts taken with [`Self::detach`] back.
    pub fn attach(&self, attempts: Vec<OpenAttempt>) {
        self.lock().extend(attempts);
    }

    /// Settle every open attempt ([`OpenAttempt::settle_into`]): `committed` after a successful
    /// commit, aborted otherwise. Returns how many were settled.
    pub fn settle(&self, spool: &AuditSpoolSender, committed: bool) -> usize {
        let settled: Vec<OpenAttempt> = std::mem::take(&mut *self.lock());
        let count = settled.len();
        for open in settled {
            open.settle_into(spool, committed);
        }
        count
    }

    /// Inside a step transaction, before its barrier: append a `PREPARED` marker for every open
    /// attempt in the spool and remember the step. Returns how many were prepared.
    pub fn prepare_step(&self, spool: &AuditSpoolSender, step: &PreparedStep) -> usize {
        let mut open = self.lock();
        let mut prepared = 0;
        for attempt in open
            .iter_mut()
            .filter(|o| o.records == AttemptRecords::Spooled)
        {
            attempt.prepared.push(step.clone());
            spool.append(attempt.prepared_marker(step));
            prepared += 1;
        }
        prepared
    }

    /// The transaction `xid` was rolled back before its `COMMIT` was sent: no open attempt has to
    /// ask about it.
    pub fn rolled_back(&self, xid: &str) {
        for attempt in self.lock().iter_mut() {
            attempt.prepared.retain(|step| step.xid != xid);
        }
    }

    /// Mark every spooled attempt with nothing in `prepared` as aborted. Returns how many.
    pub fn abort_unprepared(&self, spool: &AuditSpoolSender) -> usize {
        let mut open = self.lock();
        let before = open.len();
        open.retain(|attempt| {
            if attempt.records == AttemptRecords::Spooled && attempt.prepared.is_empty() {
                spool.append(attempt.marker(false));
                false
            } else {
                true
            }
        });
        before - open.len()
    }

    /// Take every open attempt without a marker: a commit returned an error, so whether it
    /// landed is decided from its transactions' status (the engine's resolver). Only spooled
    /// attempts are answered; a held one has no unknown outcome (its row is there or it is not)
    /// and is dropped.
    pub fn take_unknown(&self) -> Vec<OpenAttempt> {
        let mut taken = std::mem::take(&mut *self.lock());
        taken.retain(|o| o.records == AttemptRecords::Spooled);
        taken
    }
}

/// The attempts a previous life of `spool` left without a marker (a crash between the spool
/// sync and the marker's), oldest first, each with every transaction it was prepared under:
/// recovery decides each from their status and appends the marker. Read from the lowest store checkpoint up to [`crate::AuditSpool::recovered_through`].
///
/// A call chain's interruption record is judged here as far as the spool alone can: it is
/// dropped (returned with nothing in `prepared`) when a later commit of its instance closed the
/// chain, or when a later interruption record of the instance replaced it; otherwise it is kept
/// (returned as prepared under no transaction). The resolver still drops a kept one if another
/// attempt of the instance turns out to have committed.
pub fn unsettled_attempts(
    spool: &crate::AuditSpool,
) -> Result<Vec<OpenAttempt>, crate::audit_spool::SpoolError> {
    let upto = spool.recovered_through();
    let mut reader = spool.reader(spool.settled_through());
    let mut open: Vec<OpenAttempt> = Vec::new();
    // Attempt ids of the interruption records that are no longer the end of their trail.
    let mut dropped: std::collections::HashSet<String> = Default::default();
    loop {
        let batch = match reader.next_batch(4096, upto, crate::audit::AUDIT_BATCH_MAX_BYTES) {
            Ok(batch) => batch,
            // The shipper that reads the line reports it. An attempt whose marker was on it
            // stays open and is decided from its transaction.
            Err(crate::audit_spool::SpoolError::Corrupt { .. }) => {
                reader.skip_line()?;
                continue;
            }
            Err(e) => return Err(e),
        };
        if batch.is_empty() {
            break;
        }
        for record in batch {
            let event = &record.event;
            let Some(attempt) = &event.attempt else {
                continue;
            };
            let same_instance = |o: &OpenAttempt| {
                o.interruption
                    && o.deployment_id == event.deployment_id
                    && o.instance_id == event.instance_id
                    && o.attempt.id != attempt.id
            };
            // Of two interruption records of one instance the later one stands, and a commit
            // that closes the chain ends the need for either.
            let replaces = !is_marker(event) && attempt.base == INTERRUPTION_BASE;
            if replaces || closes_chain(event) {
                dropped.extend(
                    open.iter()
                        .filter(|o| same_instance(o))
                        .map(|o| o.attempt.id.clone()),
                );
            }
            if event.event_type == MARKER_PREPARED && event.sink == MARKER_SINK {
                let step = prepared_step(event);
                match open.iter_mut().find(|o| o.attempt.id == attempt.id) {
                    Some(o) => o.prepared.extend(step),
                    None => open.push(OpenAttempt {
                        attempt: attempt.clone(),
                        deployment_id: event.deployment_id.clone(),
                        instance_id: event.instance_id.clone(),
                        last_seq: event.seq,
                        terminal: false,
                        prepared: step.into_iter().collect(),
                        interruption: attempt.base == INTERRUPTION_BASE,
                        records: AttemptRecords::Spooled,
                    }),
                }
                continue;
            }
            if is_marker(event) {
                open.retain(|o| o.attempt.id != attempt.id);
                continue;
            }
            match open.iter_mut().find(|o| o.attempt.id == attempt.id) {
                Some(o) => {
                    o.last_seq = o.last_seq.max(event.seq);
                    o.terminal |= event.event_type == "INSTANCE_COMPLETED"
                        || event.event_type == "INSTANCE_FAILED";
                }
                None => open.push(OpenAttempt {
                    attempt: attempt.clone(),
                    deployment_id: event.deployment_id.clone(),
                    instance_id: event.instance_id.clone(),
                    last_seq: event.seq,
                    terminal: event.event_type == "INSTANCE_COMPLETED"
                        || event.event_type == "INSTANCE_FAILED",
                    prepared: Vec::new(),
                    interruption: attempt.base == INTERRUPTION_BASE,
                    records: AttemptRecords::Spooled,
                }),
            }
        }
        if reader.position() >= upto {
            break;
        }
    }
    for record in open.iter_mut().filter(|o| o.interruption) {
        record.prepared.clear();
        if !dropped.contains(&record.attempt.id) {
            record.prepared.push(PreparedStep {
                xid: NO_TRANSACTION.to_string(),
                mark: StepDatabaseMark::default(),
                since: None,
            });
        }
    }
    Ok(open)
}

/// Whether `marker` is the commit of a step that closes its instance's chain: every
/// `COMMITTED` marker but the one written at a chain's turn.
fn closes_chain(marker: &AuditEvent) -> bool {
    marker.event_type == MARKER_COMMITTED
        && marker.sink == MARKER_SINK
        && !marker
            .diagnostic_json
            .as_deref()
            .and_then(|d| serde_json::from_str::<serde_json::Value>(d).ok())
            .is_some_and(|d| d["chain"] == "open")
}

/// The step a `PREPARED` marker records; a marker that carries the id alone reads with an empty
/// mark.
fn prepared_step(marker: &AuditEvent) -> Option<PreparedStep> {
    let diagnostic: serde_json::Value =
        serde_json::from_str(marker.diagnostic_json.as_deref()?).ok()?;
    let member = |key: &str| diagnostic[key].as_str().map(str::to_string);
    Some(PreparedStep {
        xid: member("xid")?,
        mark: StepDatabaseMark {
            system: member("system"),
            timeline: member("timeline"),
            position: member("position"),
        },
        since: None,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn attempt(id: &str, base: u32) -> AuditAttempt {
        AuditAttempt {
            id: id.into(),
            base,
            at: "2026-11-24T10:00:00Z".into(),
        }
    }

    /// The spool a crashed process leaves: a turn's commit, then the chain's end record, then
    /// what `after` appends, read back as recovery reads it.
    fn recovered(after: impl FnOnce(&AuditSpoolSender)) -> Vec<OpenAttempt> {
        let dir = std::env::temp_dir().join(format!(
            "sutra-interruption-{}",
            crate::audit::new_attempt_id()
        ));
        let cfg = crate::AuditSpoolConfig {
            dir: dir.clone(),
            sync_linger: std::time::Duration::ZERO,
            sinks: ["jsonl".to_string()].into_iter().collect(),
            ..Default::default()
        };
        let spool = crate::AuditSpool::open(cfg.clone()).expect("opens");
        let sender = spool.sender();
        interruption(&sender, "end-1");
        after(&sender);
        spool.shutdown().expect("closes");
        let spool = crate::AuditSpool::open(cfg).expect("reopens");
        let open = unsettled_attempts(&spool).expect("reads");
        spool.shutdown().expect("closes");
        let _ = std::fs::remove_dir_all(dir);
        open
    }

    fn record(id: &str, base: u32) -> OpenAttempt {
        let tracker = AuditAttemptTracker::new();
        tracker.register("dep-1", "i-1", &attempt(id, base));
        tracker.take_unknown().remove(0)
    }

    fn data(sender: &AuditSpoolSender, of: &OpenAttempt, event_type: &str) {
        sender.append(AuditEvent {
            sink: "jsonl".to_string(),
            event_type: event_type.to_string(),
            ..of.marker(true)
        });
    }

    fn interruption(sender: &AuditSpoolSender, id: &str) {
        let end = record(id, INTERRUPTION_BASE);
        data(sender, &end, "SUTRA.INSTANCE_INTERRUPTED");
        sender.append(end.prepared_marker(&PreparedStep {
            xid: NO_TRANSACTION.to_string(),
            mark: StepDatabaseMark::default(),
            since: None,
        }));
    }

    fn turn_marker(of: &OpenAttempt) -> AuditEvent {
        AuditEvent {
            diagnostic_json: Some(r#"{"chain":"open"}"#.to_string()),
            ..of.marker(true)
        }
    }

    /// `(attempt id, is an interruption record, is kept)`.
    fn verdicts(open: &[OpenAttempt]) -> Vec<(&str, bool, bool)> {
        open.iter()
            .map(|o| {
                (
                    o.attempt.id.as_str(),
                    o.interruption,
                    !o.prepared.is_empty(),
                )
            })
            .collect()
    }

    #[test]
    fn an_interruption_record_is_judged_after_the_last_turn() {
        // Nothing followed, and another turn's commit does not close the chain: kept.
        let open = recovered(|sender| {
            let turn = record("turn", 2);
            data(sender, &turn, "NODE_ENTERED");
            sender.append(turn_marker(&turn));
        });
        assert_eq!(verdicts(&open), [("end-1", true, true)]);

        // The last commit of the chain closed it.
        let open = recovered(|sender| {
            let last = record("last", 4);
            data(sender, &last, "INSTANCE_COMPLETED");
            sender.append(last.marker(true));
        });
        assert_eq!(verdicts(&open), [("end-1", true, false)]);

        // The last turn is still to be decided: the resolver judges the record after it.
        let open = recovered(|sender| {
            let last = record("last", 4);
            data(sender, &last, "INSTANCE_COMPLETED");
            sender.append(last.prepared_marker(&PreparedStep {
                xid: "731".to_string(),
                mark: StepDatabaseMark::default(),
                since: None,
            }));
        });
        assert_eq!(
            verdicts(&open),
            [("end-1", true, true), ("last", false, true)]
        );

        // Of two records, left by a stop before the earlier one was dropped, the later.
        let open = recovered(|sender| interruption(sender, "end-2"));
        assert_eq!(
            verdicts(&open),
            [("end-1", true, false), ("end-2", true, true)]
        );
    }

    #[test]
    fn detach_takes_one_instance_and_attach_returns_it() {
        let tracker = AuditAttemptTracker::new();
        tracker.register("dep-1", "i-1", &attempt("a", 0));
        tracker.register("dep-1", "i-2", &attempt("b", 0));
        let taken = tracker.detach("dep-1", "i-1");
        assert_eq!(taken.len(), 1);
        assert!(!tracker.is_open("a"));
        assert!(tracker.is_open("b"));
        tracker.attach(taken);
        assert!(tracker.is_open("a"));
    }

    #[test]
    fn tracker_follows_seq_and_terminal_events() {
        let tracker = AuditAttemptTracker::new();
        tracker.register("dep-1", "i-1", &attempt("a", 2));
        tracker.observe("a", 3, "NODE_LEFT");
        tracker.observe("a", 4, "INSTANCE_COMPLETED");
        assert!(tracker.is_open("a"));
        assert_eq!(tracker.high_water("dep-1", "i-1"), Some(4));
        let unknown = tracker.take_unknown();
        assert_eq!(unknown.len(), 1);
        assert!(unknown[0].terminal);
        assert_eq!(unknown[0].last_seq, 4);
        assert!(!tracker.is_open("a"));
        let marker = unknown[0].marker(true);
        assert!(is_marker(&marker));
        assert_eq!(marker.event_type, MARKER_COMMITTED);
        assert_eq!(marker.seq, 4);
    }

    #[test]
    fn a_marker_of_an_older_engine_reads_with_an_empty_mark() {
        let marker = AuditEvent {
            diagnostic_json: Some(r#"{"xid":"731"}"#.to_string()),
            ..Default::default()
        };
        assert_eq!(
            prepared_step(&marker),
            Some(PreparedStep {
                xid: "731".to_string(),
                mark: StepDatabaseMark::default(),
                since: None,
            })
        );
    }

    #[test]
    fn a_prepared_marker_carries_the_mark_it_was_given() {
        let tracker = AuditAttemptTracker::new();
        tracker.register("dep-1", "i-1", &attempt("a", 2));
        let open = tracker.take_unknown().remove(0);
        let step = PreparedStep {
            xid: "731".to_string(),
            mark: StepDatabaseMark {
                system: Some("7".to_string()),
                timeline: Some("00000002".to_string()),
                position: None,
            },
            since: None,
        };
        let marker = open.prepared_marker(&step);
        assert_eq!(prepared_step(&marker), Some(step));
        assert!(!marker.diagnostic_json.unwrap().contains("position"));
    }
}
