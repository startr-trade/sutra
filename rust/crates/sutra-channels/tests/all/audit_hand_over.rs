//! Which way a pass's audit records take: kept in memory for the step's transaction, or appended
//! to the spool. The two tests of call chains stand with the chain rig, in `inline_call_test`.

use std::path::PathBuf;

use sutra_channels::{
    AuditAttempt, AuditAttemptTracker, AuditEvent, AuditSpool, HandOverSwitch, SpoolRecord,
    HAND_OVER_MAX_ATTEMPT_BYTES,
};

use crate::audit_spool::{config, event, temp_dir};

const INSTANCE: &str = "44444444-1111-4111-8111-111111111111";
const DEPLOYMENT: &str = "dep-000000000000000000000001";

fn open_spool() -> (AuditSpool, PathBuf) {
    let dir = temp_dir("hand-over");
    (AuditSpool::open(config(&dir)).expect("opens"), dir)
}

fn close(spool: AuditSpool, dir: PathBuf) {
    spool.shutdown().expect("closes");
    let _ = std::fs::remove_dir_all(dir);
}

/// A switch over the file store alone.
fn switch(open: bool) -> HandOverSwitch {
    let switch = HandOverSwitch::new(["jsonl".to_string()]);
    switch.set("jsonl", open);
    switch
}

fn attempt(id: &str) -> AuditAttempt {
    AuditAttempt {
        id: id.into(),
        base: 0,
        at: "2026-11-24T10:00:00Z".into(),
    }
}

fn begin(tracker: &AuditAttemptTracker, id: &str) {
    tracker.register(DEPLOYMENT, INSTANCE, &attempt(id));
}

fn of(id: &str, sink: &str, seq: u32) -> AuditEvent {
    AuditEvent {
        instance_id: INSTANCE.into(),
        attempt: Some(attempt(id)),
        ..event(sink, seq)
    }
}

async fn spooled(spool: &AuditSpool) -> Vec<AuditEvent> {
    spool.sender().barrier().await.expect("syncs");
    spool
        .reader(0)
        .next_batch(10_000, spool.durable_through(), usize::MAX)
        .expect("reads")
        .into_iter()
        .map(|r| r.event)
        .collect()
}

fn seqs(events: &[AuditEvent]) -> Vec<u32> {
    events.iter().map(|e| e.seq).collect()
}

#[tokio::test]
async fn a_pass_is_held_while_the_switch_is_open() {
    let (spool, dir) = open_spool();
    let sender = spool.sender();
    let switch = switch(false);
    assert!(!switch.any_open());
    let tracker = AuditAttemptTracker::with_hand_over(switch.clone());

    // Closed: spooled, and opening it does not move a pass that has begun.
    begin(&tracker, "closed");
    tracker.record(&sender, of("closed", "jsonl", 1));
    assert!(switch.set("jsonl", true));
    assert!(!switch.set("jsonl", true), "nothing changed");
    tracker.record(&sender, of("closed", "jsonl", 2));
    assert!(tracker.has_spooled());
    assert!(tracker.held().is_empty());
    tracker.settle(&sender, true);

    // Open: held, and closing it does not move the pass either.
    begin(&tracker, "open");
    tracker.record(&sender, of("open", "jsonl", 3));
    switch.set("jsonl", false);
    tracker.record(&sender, of("open", "jsonl", 4));
    assert!(!tracker.has_spooled());
    let rows = tracker.held();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows, tracker.held(), "asking does not change them");
    assert_eq!(rows[0].sink, "jsonl");
    assert_eq!(rows[0].deployment_id, DEPLOYMENT);
    assert_eq!(rows[0].instance_id, INSTANCE);
    assert_eq!(rows[0].record_count, 2);
    let records: Vec<SpoolRecord> = rows[0]
        .lines
        .lines()
        .map(|l| SpoolRecord::parse(l).expect("a spool line"))
        .collect();
    assert_eq!(records.iter().map(|r| r.n).collect::<Vec<_>>(), [1, 2]);
    assert_eq!(records[0].event, of("open", "jsonl", 3));
    assert_eq!(tracker.handed_over(), ["jsonl"]);
    assert!(!tracker.has_open());
    assert_eq!(
        seqs(&spooled(&spool).await),
        [1, 2, 0],
        "the closed pass and its marker alone"
    );

    // An instance marked spool-only is not held, whatever the switch says.
    switch.set("jsonl", true);
    tracker.spool_only(Some(INSTANCE));
    begin(&tracker, "marked");
    tracker.record(&sender, of("marked", "jsonl", 5));
    assert!(tracker.has_spooled() && tracker.held().is_empty());
    tracker.settle(&sender, true);
    tracker.spool_only(None);
    begin(&tracker, "lifted");
    tracker.record(&sender, of("lifted", "jsonl", 6));
    assert_eq!(tracker.held().len(), 1);
    close(spool, dir);
}

#[tokio::test]
async fn a_clear_record_spills_the_whole_pass() {
    let (spool, dir) = open_spool();
    let sender = spool.sender();
    let tracker = AuditAttemptTracker::with_hand_over(switch(true));
    begin(&tracker, "a");
    tracker.record(&sender, of("a", "jsonl", 1));
    tracker.record(
        &sender,
        AuditEvent {
            redaction_off: true,
            ..of("a", "jsonl", 2)
        },
    );
    tracker.record(&sender, of("a", "jsonl", 3));
    assert!(tracker.has_spooled() && tracker.held().is_empty());
    assert_eq!(seqs(&spooled(&spool).await), [1, 2, 3]);

    // A first record in clear is not held at all.
    tracker.settle(&sender, true);
    begin(&tracker, "b");
    tracker.record(
        &sender,
        AuditEvent {
            redaction_off: true,
            ..of("b", "jsonl", 4)
        },
    );
    assert!(tracker.has_spooled() && tracker.held().is_empty());
    close(spool, dir);
}

#[tokio::test]
async fn a_large_pass_spills() {
    let (spool, dir) = open_spool();
    let sender = spool.sender();
    let tracker = AuditAttemptTracker::with_hand_over(switch(true));
    let large = |seq, bytes| AuditEvent {
        payload_json: "x".repeat(bytes),
        ..of("a", "jsonl", seq)
    };
    begin(&tracker, "a");
    tracker.record(&sender, large(1, HAND_OVER_MAX_ATTEMPT_BYTES / 2));
    assert_eq!(tracker.held().len(), 1);
    tracker.record(&sender, large(2, HAND_OVER_MAX_ATTEMPT_BYTES / 2));
    assert!(tracker.has_spooled() && tracker.held().is_empty());
    assert_eq!(seqs(&spooled(&spool).await), [1, 2]);
    close(spool, dir);
}

#[tokio::test]
async fn an_unknown_store_is_counted_not_held() {
    let (spool, dir) = open_spool();
    let sender = spool.sender();
    let tracker = AuditAttemptTracker::with_hand_over(switch(true));
    begin(&tracker, "a");
    tracker.record(&sender, of("a", "nowhere", 1));
    assert!(tracker.held().is_empty());
    tracker.settle(&sender, true);
    // Also one that follows held records.
    begin(&tracker, "b");
    tracker.record(&sender, of("b", "jsonl", 2));
    tracker.record(&sender, of("b", "nowhere", 3));
    assert!(tracker.held().is_empty());
    // The first pass's marker, then the held record.
    assert_eq!(seqs(&spooled(&spool).await), [0, 2]);
    assert_eq!(
        spool
            .metrics()
            .undeliverable()
            .get(&("nowhere".to_string(), DEPLOYMENT.to_string())),
        Some(&2)
    );
    close(spool, dir);
}

#[tokio::test]
async fn without_a_switch_every_pass_is_spooled() {
    let (spool, dir) = open_spool();
    let sender = spool.sender();
    let tracker = AuditAttemptTracker::new();
    begin(&tracker, "a");
    assert!(tracker.has_spooled());
    tracker.record(&sender, of("a", "jsonl", 1));
    assert!(tracker.held().is_empty());
    assert!(tracker.handed_over().is_empty());
    assert_eq!(seqs(&spooled(&spool).await), [1]);
    close(spool, dir);
}

#[tokio::test]
async fn a_spilled_pass_reads_like_a_spooled_one() {
    let mut written = Vec::new();
    for tracker in [
        AuditAttemptTracker::new(),
        AuditAttemptTracker::with_hand_over(switch(true)),
    ] {
        let (spool, dir) = open_spool();
        let sender = spool.sender();
        begin(&tracker, "a");
        tracker.record(&sender, of("a", "jsonl", 1));
        tracker.record(&sender, of("a", "jsonl", 2));
        tracker.spill_all(&sender);
        tracker.record(&sender, of("a", "jsonl", 3));
        tracker.settle(&sender, true);
        written.push(spooled(&spool).await);
        close(spool, dir);
    }
    assert_eq!(written[0], written[1]);
    assert_eq!(seqs(&written[1]), [1, 2, 3, 0]);
}

#[tokio::test]
async fn a_held_pass_without_a_commit_is_spooled_and_committed() {
    let (spool, dir) = open_spool();
    let sender = spool.sender();
    let tracker = AuditAttemptTracker::with_hand_over(switch(true));
    begin(&tracker, "a");
    tracker.record(&sender, of("a", "jsonl", 1));
    tracker.observe("a", 1, "NODE_ENTERED");
    assert!(spooled(&spool).await.is_empty());
    assert_eq!(tracker.settle(&sender, true), 1);
    let events = spooled(&spool).await;
    assert_eq!(events.len(), 2, "{events:?}");
    assert_eq!(events[0], of("a", "jsonl", 1));
    assert_eq!(
        events[1].event_type,
        sutra_channels::audit_attempts::MARKER_COMMITTED
    );
    close(spool, dir);
}

#[tokio::test]
async fn a_failed_held_pass_leaves_nothing() {
    let (spool, dir) = open_spool();
    let sender = spool.sender();
    let tracker = AuditAttemptTracker::with_hand_over(switch(true));
    begin(&tracker, "a");
    tracker.record(&sender, of("a", "jsonl", 1));
    assert_eq!(tracker.abort_unprepared(&sender), 0);
    tracker.settle(&sender, false);
    // Nor does one whose commit answered with an error.
    begin(&tracker, "b");
    tracker.record(&sender, of("b", "jsonl", 2));
    assert!(tracker.take_unknown().is_empty());
    assert!(!tracker.has_open());
    assert!(spooled(&spool).await.is_empty());
    close(spool, dir);
}
