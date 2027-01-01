//! The durable audit spool (tier 1, temporary directories): group sync and its barrier, crash
//! recovery, the lock, I/O-error recovery, back-pressure, undeliverable events, linger and
//! segment retention.

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant};

use sutra_channels::audit_attempts::unsettled_attempts;
use sutra_channels::audit_spool::{segment_name, write_checkpoint, SpoolFaultInjector};
use sutra_channels::{AuditAttempt, AuditEvent, AuditSpool, AuditSpoolConfig, SpoolError};

pub(crate) fn temp_dir(name: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!("sutra-{name}-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

pub(crate) fn config(dir: &Path) -> AuditSpoolConfig {
    AuditSpoolConfig {
        dir: dir.to_path_buf(),
        sync_linger: Duration::ZERO,
        sync_timeout: Duration::from_secs(5),
        sinks: ["jsonl", "otel"].map(String::from).into_iter().collect(),
        ..AuditSpoolConfig::default()
    }
}

pub(crate) fn event(sink: &str, seq: u32) -> AuditEvent {
    AuditEvent {
        sink: sink.into(),
        deployment_id: "dep-000000000000000000000001".into(),
        tenant: "acme".into(),
        instance_id: "11111111-1111-1111-1111-111111111111".into(),
        seq,
        at: "2026-11-24T12:00:00Z".into(),
        event_type: "NODE_ENTERED".into(),
        node_id: Some("Start".into()),
        diagnostic_code: None,
        diagnostic_json: None,
        payload_json: "{}".into(),
        correlation: Default::default(),
        attempt: None,
        ..Default::default()
    }
}

fn segments(dir: &Path) -> Vec<String> {
    let mut names: Vec<String> = std::fs::read_dir(dir)
        .unwrap()
        .filter_map(|e| e.ok()?.file_name().into_string().ok())
        .filter(|n| n.starts_with("seg-"))
        .collect();
    names.sort();
    names
}

fn read_all(spool: &AuditSpool) -> Vec<(u64, u32)> {
    spool
        .reader(0)
        .next_batch(100_000, spool.durable_through(), usize::MAX)
        .unwrap()
        .into_iter()
        .map(|r| (r.n, r.event.seq))
        .collect()
}

#[tokio::test]
async fn barrier_resolves_after_fsync() {
    let dir = temp_dir("spool-barrier");
    let spool = AuditSpool::open(AuditSpoolConfig {
        sync_linger: Duration::from_millis(200),
        ..config(&dir)
    })
    .unwrap();
    let sender = spool.sender();
    sender.append(event("jsonl", 1));
    assert_eq!(
        spool.durable_through(),
        0,
        "nothing is durable before the sync"
    );
    sender.barrier().await.unwrap();
    assert!(
        spool.durable_through() >= 1,
        "the barrier waited for the sync"
    );
    spool.shutdown().unwrap();
    let _ = std::fs::remove_dir_all(dir);
}

#[tokio::test]
async fn events_before_barrier_are_durable() {
    let dir = temp_dir("spool-durable");
    let spool = AuditSpool::open(config(&dir)).unwrap();
    let sender = spool.sender();
    for seq in 1..=3 {
        sender.append(event("jsonl", seq));
    }
    sender.barrier().await.unwrap();
    // The writer stops as a killed process would: nothing more is synced or closed.
    spool.crash();
    let reopened = AuditSpool::open(config(&dir)).unwrap();
    assert_eq!(read_all(&reopened), vec![(1, 1), (2, 2), (3, 3)]);
    reopened.shutdown().unwrap();
    let _ = std::fs::remove_dir_all(dir);
}

#[tokio::test]
async fn torn_tail_truncated_on_open() {
    let dir = temp_dir("spool-torn");
    let spool = AuditSpool::open(config(&dir)).unwrap();
    let sender = spool.sender();
    sender.append(event("jsonl", 1));
    sender.append(event("jsonl", 2));
    sender.barrier().await.unwrap();
    spool.shutdown().unwrap();
    let segment = dir.join(&segments(&dir)[0]);
    let good = std::fs::metadata(&segment).unwrap().len();
    {
        use std::io::Write;
        let mut file = std::fs::OpenOptions::new()
            .append(true)
            .open(&segment)
            .unwrap();
        file.write_all(b"{\"v\":1,\"spool\":\"x\",\"n\":3,\"si")
            .unwrap();
    }
    let reopened = AuditSpool::open(config(&dir)).unwrap();
    assert_eq!(std::fs::metadata(&segment).unwrap().len(), good);
    assert_eq!(reopened.durable_through(), 2);
    let sender = reopened.sender();
    sender.append(event("jsonl", 3));
    sender.barrier().await.unwrap();
    assert_eq!(read_all(&reopened), vec![(1, 1), (2, 2), (3, 3)]);
    reopened.shutdown().unwrap();
    let _ = std::fs::remove_dir_all(dir);
}

#[tokio::test]
async fn n_monotonic_across_reopen() {
    let dir = temp_dir("spool-reopen");
    for round in 0..3u32 {
        let spool = AuditSpool::open(config(&dir)).unwrap();
        let sender = spool.sender();
        sender.append(event("jsonl", round * 2 + 1));
        sender.append(event("otel", round * 2 + 2));
        sender.barrier().await.unwrap();
        spool.shutdown().unwrap();
    }
    let spool = AuditSpool::open(config(&dir)).unwrap();
    let ns: Vec<u64> = read_all(&spool).into_iter().map(|(n, _)| n).collect();
    assert_eq!(ns, vec![1, 2, 3, 4, 5, 6]);
    let id = spool.spool_id().to_string();
    spool.shutdown().unwrap();
    // The spool id is minted once and kept.
    let again = AuditSpool::open(config(&dir)).unwrap();
    assert_eq!(again.spool_id(), id);
    again.shutdown().unwrap();
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn second_open_same_dir_locked() {
    let dir = temp_dir("spool-lock");
    let first = AuditSpool::open(config(&dir)).unwrap();
    match AuditSpool::open(config(&dir)) {
        Err(SpoolError::Locked(locked)) => assert_eq!(locked, dir),
        Err(other) => panic!("expected Locked, got {other}"),
        Ok(_) => panic!("a second open of a held spool must be refused"),
    }
    first.shutdown().unwrap();
    // Released at shutdown: the next process opens it.
    AuditSpool::open(config(&dir)).unwrap().shutdown().unwrap();
    let _ = std::fs::remove_dir_all(dir);
}

#[tokio::test]
async fn io_error_fails_barrier_and_recovers_into_new_segment() {
    let dir = temp_dir("spool-ioerr");
    let faults = Arc::new(SpoolFaultInjector::default());
    let spool = AuditSpool::open_with_faults(
        AuditSpoolConfig {
            sync_timeout: Duration::from_millis(300),
            ..config(&dir)
        },
        Some(Arc::clone(&faults)),
    )
    .unwrap();
    let sender = spool.sender();
    sender.append(event("jsonl", 1));
    sender.barrier().await.unwrap();
    faults.fail_next_syncs(1);
    sender.append(event("jsonl", 2));
    match sender.barrier().await {
        Err(SpoolError::Io(_)) => {}
        other => panic!("a failed sync fails the barrier, got {other:?}"),
    }
    assert!(!spool.healthy(), "unhealthy while the batch is held");
    // The writer retries every second, into a new segment; work resumes by itself.
    let deadline = Instant::now() + Duration::from_secs(5);
    while !spool.healthy() {
        assert!(Instant::now() < deadline, "the spool recovers");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    sender.append(event("jsonl", 3));
    sender.barrier().await.unwrap();
    let names = segments(&dir);
    assert!(names.contains(&segment_name(1)));
    assert!(
        names.contains(&segment_name(2)),
        "the held batch went to a new segment named after its first record: {names:?}"
    );
    // Every record exactly once, though the failed segment may hold a copy of record 2.
    assert_eq!(read_all(&spool), vec![(1, 1), (2, 2), (3, 3)]);
    spool.shutdown().unwrap();
    let _ = std::fs::remove_dir_all(dir);
}

#[tokio::test]
async fn full_spool_fails_barrier_keeps_writing() {
    let dir = temp_dir("spool-full");
    let spool = AuditSpool::open(AuditSpoolConfig {
        max_bytes: 1,
        sync_timeout: Duration::from_millis(250),
        ..config(&dir)
    })
    .unwrap();
    let sender = spool.sender();
    sender.append(event("jsonl", 1));
    // This batch puts the spool over max-bytes (its own barrier may or may not ride with it).
    let _ = sender.barrier().await;
    sender.append(event("jsonl", 2));
    match sender.barrier().await {
        Err(SpoolError::Full { unshipped_bytes }) => assert!(unshipped_bytes > 1),
        other => panic!("an over-full spool fails the barrier, got {other:?}"),
    }
    assert_eq!(spool.durable_through(), 2, "events are still written");
    assert!(spool.healthy(), "the disk is fine");
    assert!(
        !sender.accepting(),
        "but readiness is DOWN while the spool is full"
    );
    assert!(spool.metrics().unshipped_bytes() > 1);
    spool.shutdown().unwrap();
    let _ = std::fs::remove_dir_all(dir);
}

#[tokio::test]
async fn missing_sink_counts_undeliverable_never_reroutes() {
    let dir = temp_dir("spool-undeliverable");
    let spool = AuditSpool::open(AuditSpoolConfig {
        sinks: ["jsonl".to_string()].into_iter().collect(),
        ..config(&dir)
    })
    .unwrap();
    let sender = spool.sender();
    sender.append(event("sql", 1));
    sender.append(event("", 2));
    sender.append(event("sql", 3));
    sender.barrier().await.unwrap();
    assert_eq!(
        spool.durable_through(),
        0,
        "nothing is spooled for a missing store"
    );
    assert!(read_all(&spool).is_empty(), "and nothing is re-routed");
    let counted = spool.metrics().undeliverable();
    let dep = "dep-000000000000000000000001".to_string();
    assert_eq!(counted.get(&("sql".to_string(), dep.clone())), Some(&2));
    assert_eq!(counted.get(&(String::new(), dep)), Some(&1));
    spool.shutdown().unwrap();
    let _ = std::fs::remove_dir_all(dir);
}

#[tokio::test]
async fn linger_zero_drains_without_wait() {
    let dir = temp_dir("spool-linger0");
    let spool = AuditSpool::open(config(&dir)).unwrap();
    let sender = spool.sender();
    let started = Instant::now();
    for seq in 1..=10 {
        sender.append(event("jsonl", seq));
        sender.barrier().await.unwrap();
    }
    assert!(
        started.elapsed() < Duration::from_secs(2),
        "ten syncs with no linger: {:?}",
        started.elapsed()
    );
    assert_eq!(spool.durable_through(), 10);
    spool.shutdown().unwrap();
    let _ = std::fs::remove_dir_all(dir);
}

#[tokio::test]
async fn linger_groups_until_deadline() {
    let dir = temp_dir("spool-linger");
    let spool = AuditSpool::open(AuditSpoolConfig {
        sync_linger: Duration::from_millis(300),
        ..config(&dir)
    })
    .unwrap();
    let mut durable = spool.subscribe();
    let sender = spool.sender();
    sender.append(event("jsonl", 1));
    tokio::time::sleep(Duration::from_millis(50)).await;
    sender.append(event("jsonl", 2));
    durable.changed().await.unwrap();
    assert_eq!(
        *durable.borrow(),
        2,
        "both events went out in the one sync that the linger held open"
    );
    spool.shutdown().unwrap();
    let _ = std::fs::remove_dir_all(dir);
}

#[tokio::test]
async fn cap_flushes_early() {
    let dir = temp_dir("spool-cap");
    let spool = AuditSpool::open(AuditSpoolConfig {
        sync_linger: Duration::from_secs(30),
        ..config(&dir)
    })
    .unwrap();
    let mut durable = spool.subscribe();
    let sender = spool.sender();
    for seq in 0..sutra_channels::audit_spool::SPOOL_BATCH_MAX_MESSAGES as u32 {
        sender.append(event("jsonl", seq + 1));
    }
    // A cap (4096 messages or 1 MiB) closes the group long before the 30 s linger.
    tokio::time::timeout(Duration::from_secs(10), durable.wait_for(|n| *n >= 1000))
        .await
        .expect("the cap syncs long before the 30 s linger")
        .unwrap();
    drop(durable);
    spool.crash();
    let _ = std::fs::remove_dir_all(dir);
}

/// Three synced batches, each in its own segment (`segment-bytes` 1 rotates after every sync).
async fn three_segments(dir: &Path) -> String {
    let spool = AuditSpool::open(AuditSpoolConfig {
        segment_bytes: 1,
        retain: Duration::ZERO,
        sinks: ["jsonl".to_string()].into_iter().collect(),
        ..config(dir)
    })
    .unwrap();
    let sender = spool.sender();
    for seq in 1..=2 {
        sender.append(event("jsonl", seq));
        sender.barrier().await.unwrap();
    }
    let id = spool.spool_id().to_string();
    spool.shutdown().unwrap();
    id
}

#[tokio::test]
async fn shipped_segment_deleted_after_retain() {
    let dir = temp_dir("spool-retain");
    let id = three_segments(&dir).await;
    assert_eq!(segments(&dir), vec![segment_name(1), segment_name(2)]);
    write_checkpoint(&dir, "jsonl", &id, 2).unwrap();
    let spool = AuditSpool::open(AuditSpoolConfig {
        segment_bytes: 1,
        retain: Duration::ZERO,
        sinks: ["jsonl".to_string()].into_iter().collect(),
        ..config(&dir)
    })
    .unwrap();
    let sender = spool.sender();
    sender.append(event("jsonl", 3));
    sender.barrier().await.unwrap();
    // The rotation after this sync sweeps both shipped segments; the newest stays.
    let deadline = Instant::now() + Duration::from_secs(5);
    while segments(&dir) != vec![segment_name(3)] {
        assert!(Instant::now() < deadline, "swept: {:?}", segments(&dir));
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    spool.shutdown().unwrap();
    let _ = std::fs::remove_dir_all(dir);
}

#[tokio::test]
async fn unshipped_segment_kept() {
    let dir = temp_dir("spool-keep");
    three_segments(&dir).await;
    let spool = AuditSpool::open(AuditSpoolConfig {
        segment_bytes: 1,
        retain: Duration::ZERO,
        sinks: ["jsonl".to_string()].into_iter().collect(),
        ..config(&dir)
    })
    .unwrap();
    let sender = spool.sender();
    sender.append(event("jsonl", 3));
    sender.barrier().await.unwrap();
    // Give a sweep the time it would need, then check nothing went.
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert_eq!(
        segments(&dir),
        vec![segment_name(1), segment_name(2), segment_name(3)],
        "no store has shipped them: nothing is deleted"
    );
    spool.shutdown().unwrap();
    let _ = std::fs::remove_dir_all(dir);
}

/// The open segment is zero-filled ahead of its records, so a sync never extends the file.
/// The zeros are never read as records, a crash leaves them behind harmlessly (the next open
/// continues the numbering and cuts them off without reporting a torn tail), and a cleanly
/// closed segment holds its records only.
#[tokio::test]
async fn open_segment_is_preallocated_and_zeros_are_never_records() {
    let dir = temp_dir("spool-prealloc");
    let spool = AuditSpool::open(config(&dir)).unwrap();
    let sender = spool.sender();
    sender.append(event("jsonl", 1));
    sender.append(event("jsonl", 2));
    sender.barrier().await.unwrap();
    let segment = dir.join(&segments(&dir)[0]);
    let len = std::fs::metadata(&segment).unwrap().len();
    let body = std::fs::read(&segment).unwrap();
    let records = body.iter().position(|b| *b == 0).expect("zero-filled tail");
    assert!(len > records as u64, "the file is longer than its records");
    assert_eq!(read_all(&spool), vec![(1, 1), (2, 2)]);
    spool.crash();

    let spool = AuditSpool::open(config(&dir)).unwrap();
    assert_eq!(
        read_all(&spool),
        vec![(1, 1), (2, 2)],
        "zeros are not records"
    );
    let sender = spool.sender();
    sender.append(event("jsonl", 3));
    sender.barrier().await.unwrap();
    assert_eq!(read_all(&spool), vec![(1, 1), (2, 2), (3, 3)]);
    spool.shutdown().unwrap();
    let body = std::fs::read(&segment).unwrap();
    assert!(
        !body.contains(&0),
        "a closed segment holds its records only"
    );
    assert_eq!(body.iter().filter(|b| **b == b'\n').count(), 3);
    let _ = std::fs::remove_dir_all(dir);
}

/// The linger is a group-commit window: a lone barrier (one lane, nobody else waiting) is
/// synced at once instead of waiting out the linger for company that is not coming, and the
/// events before it are durable when it resolves.
#[tokio::test]
async fn lone_barrier_does_not_wait_out_the_linger() {
    let dir = temp_dir("spool-lone");
    let spool = AuditSpool::open(AuditSpoolConfig {
        sync_linger: Duration::from_millis(500),
        ..config(&dir)
    })
    .unwrap();
    let sender = spool.sender();
    sender.append(event("jsonl", 1));
    let started = std::time::Instant::now();
    sender.barrier().await.unwrap();
    assert!(
        started.elapsed() < Duration::from_millis(250),
        "a lone barrier waited {:?}",
        started.elapsed()
    );
    assert_eq!(spool.durable_through(), 1);
    spool.shutdown().unwrap();
    let _ = std::fs::remove_dir_all(dir);
}

#[tokio::test]
async fn a_step_on_an_unhealthy_spool_gets_its_answer_at_once() {
    let dir = temp_dir("spool-once");
    let faults = Arc::new(SpoolFaultInjector::default());
    let spool = AuditSpool::open_with_faults(config(&dir), Some(Arc::clone(&faults))).unwrap();
    let sender = spool.sender();
    faults.fail_next_syncs(u64::MAX);
    sender.append(event("jsonl", 1));
    // The first question writes a new segment before its sync fails, so it takes as long as the
    // disk does. What it must get is the writer's own answer, not the end of its limit.
    let answer = sender.barrier_once(Duration::from_secs(5)).await;
    assert!(
        matches!(&answer, Err(SpoolError::Io(e)) if e.kind() != std::io::ErrorKind::TimedOut),
        "{answer:?}"
    );
    // The second meets an unhealthy spool, which answers without touching the disk.
    let started = Instant::now();
    let answer = sender.barrier_once(Duration::from_secs(5)).await;
    assert!(matches!(answer, Err(SpoolError::Io(_))), "{answer:?}");
    assert!(
        started.elapsed() < Duration::from_millis(100),
        "one question, one answer: {:?}",
        started.elapsed()
    );
    assert!(!sender.ready_for_step());
    faults.fail_next_syncs(0);
    spool.shutdown().unwrap();
    let _ = std::fs::remove_dir_all(dir);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_stalled_sync_is_not_ready_for_a_step() {
    let dir = temp_dir("spool-stall");
    let faults = Arc::new(SpoolFaultInjector::default());
    let spool = AuditSpool::open_with_faults(config(&dir), Some(Arc::clone(&faults))).unwrap();
    let sender = spool.sender();
    assert!(sender.ready_for_step());
    faults.stall_next_sync(Duration::from_millis(2500));
    sender.append(event("jsonl", 1));
    let limited = sender.barrier_once(Duration::from_millis(100)).await;
    assert!(matches!(limited, Err(SpoolError::Io(_))), "{limited:?}");
    assert!(sender.ready_for_step(), "a sync may take a moment");
    tokio::time::sleep(Duration::from_millis(1200)).await;
    assert!(!sender.ready_for_step(), "the sync has stalled");
    sender.barrier().await.unwrap();
    assert!(sender.ready_for_step(), "and is over");
    spool.shutdown().unwrap();
    let _ = std::fs::remove_dir_all(dir);
}

#[tokio::test]
async fn a_stopped_writer_and_a_full_spool_are_not_ready() {
    let dir = temp_dir("spool-stopped");
    let spool = AuditSpool::open(config(&dir)).unwrap();
    let sender = spool.sender();
    assert!(sender.ready_for_step() && sender.accepting());
    spool.crash();
    assert!(!sender.accepting(), "nothing writes the spool");
    assert!(!sender.ready_for_step());
    let answer = sender.barrier_once(Duration::from_secs(1)).await;
    assert!(matches!(answer, Err(SpoolError::Closed)), "{answer:?}");

    let spool = AuditSpool::open(AuditSpoolConfig {
        max_bytes: 1,
        ..config(&dir)
    })
    .unwrap();
    let sender = spool.sender();
    sender.append(event("jsonl", 1));
    let _ = sender.barrier_once(Duration::from_secs(5)).await;
    let full = sender.barrier_once(Duration::from_secs(5)).await;
    assert!(matches!(full, Err(SpoolError::Full { .. })), "{full:?}");
    assert!(!sender.ready_for_step());
    spool.shutdown().unwrap();
    let _ = std::fs::remove_dir_all(dir);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_full_spool_notices_its_store_without_a_barrier() {
    let dir = temp_dir("spool-caught-up");
    let spool = AuditSpool::open(AuditSpoolConfig {
        max_bytes: 1,
        sinks: ["jsonl".to_string()].into_iter().collect(),
        ..config(&dir)
    })
    .unwrap();
    let sender = spool.sender();
    sender.append(event("jsonl", 1));
    let _ = sender.barrier_once(Duration::from_secs(5)).await;
    let full = sender.barrier_once(Duration::from_secs(5)).await;
    assert!(matches!(full, Err(SpoolError::Full { .. })), "{full:?}");
    let store = crate::audit_shipper::RecordingStore::named("jsonl");
    let shipper = sutra_channels::spawn_audit_shipper(
        &tokio::runtime::Handle::current(),
        &spool,
        store,
        sutra_channels::ShipperConfig::default(),
    );
    let deadline = Instant::now() + Duration::from_secs(5);
    while !sender.accepting() {
        assert!(
            Instant::now() < deadline,
            "the writer counts again although nothing asks it"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    shipper.shutdown(Duration::from_secs(1)).await;
    spool.shutdown().unwrap();
    let _ = std::fs::remove_dir_all(dir);
}

/// The removal of clear records deletes every shipped segment whatever its age, keeps one that
/// some store has not shipped, and carries the numbering on.
#[tokio::test]
async fn drop_shipped_segments_keeps_only_what_is_not_shipped() {
    let dir = temp_dir("spool-drop");
    let id = three_segments(&dir).await;
    write_checkpoint(&dir, "jsonl", &id, 1).unwrap();
    let open = || AuditSpoolConfig {
        sinks: ["jsonl".to_string()].into_iter().collect(),
        ..config(&dir)
    };
    let spool = AuditSpool::open(open()).unwrap();
    let dropped = spool.sender().drop_shipped_segments().await.unwrap();
    assert_eq!(dropped.deleted, 1);
    assert_eq!(dropped.kept, vec![segment_name(2)]);
    spool.shutdown().unwrap();

    write_checkpoint(&dir, "jsonl", &id, 2).unwrap();
    let spool = AuditSpool::open(open()).unwrap();
    let sender = spool.sender();
    let dropped = sender.drop_shipped_segments().await.unwrap();
    assert!(dropped.kept.is_empty(), "{dropped:?}");
    assert_eq!(segments(&dir), vec![segment_name(3)]);
    sender.append(event("jsonl", 3));
    sender.barrier().await.unwrap();
    assert_eq!(read_all(&spool), vec![(3, 3)]);
    spool.shutdown().unwrap();
    let _ = std::fs::remove_dir_all(dir);
}

/// A record written while redaction was off, with a value in the payload and in a correlation key.
fn clear_event(instance: &str, seq: u32) -> AuditEvent {
    AuditEvent {
        instance_id: instance.into(),
        payload_json: format!("{{\"secret\":\"V-{instance}-{seq}\"}}"),
        correlation: [("orderRef".to_string(), format!("R-{instance}-{seq}"))]
            .into_iter()
            .collect(),
        redaction_off: true,
        ..event("jsonl", seq)
    }
}

fn instances(ids: &[&str]) -> Arc<std::collections::HashSet<String>> {
    Arc::new(ids.iter().map(|id| id.to_string()).collect())
}

/// One store, so that a marker and the records are all that is spooled.
fn one_store(dir: &Path) -> AuditSpoolConfig {
    AuditSpoolConfig {
        sinks: ["jsonl".to_string()].into_iter().collect(),
        ..config(dir)
    }
}

/// `(content, modification time)` of every segment that holds something.
fn snapshot(dir: &Path) -> Vec<(String, Vec<u8>, std::time::SystemTime)> {
    segments(dir)
        .into_iter()
        .map(|name| {
            let path = dir.join(&name);
            let modified = std::fs::metadata(&path).unwrap().modified().unwrap();
            (name, std::fs::read(path).unwrap(), modified)
        })
        .filter(|(_, body, _)| !body.is_empty())
        .collect()
}

#[tokio::test]
async fn an_erasure_empties_its_records_in_segments_that_stay() {
    let dir = temp_dir("spool-erase");
    // Every sync rotates; the linger leaves each sync to its barrier, so a group is a segment.
    let spool = AuditSpool::open(AuditSpoolConfig {
        segment_bytes: 1,
        sync_linger: Duration::from_secs(5),
        ..one_store(&dir)
    })
    .unwrap();
    let sender = spool.sender();
    let media = AuditEvent {
        payload_json: "{\"media\":[{\"ref\":\"m-1\"}]}".into(),
        ..clear_event("i-a", 5)
    };
    let marker = sutra_channels::OpenAttempt {
        attempt: sutra_channels::AuditAttempt {
            id: "a-1".into(),
            base: 0,
            at: "2026-11-24T12:00:00Z".into(),
        },
        deployment_id: media.deployment_id.clone(),
        instance_id: "i-a".into(),
        last_seq: 1,
        terminal: false,
        prepared: Vec::new(),
        interruption: false,
        records: sutra_channels::AttemptRecords::Spooled,
    }
    .marker(true);
    let unmarked = AuditEvent {
        redaction_off: false,
        ..clear_event("i-a", 3)
    };
    let groups = [
        vec![clear_event("i-a", 1), clear_event("i-b", 2)],
        vec![unmarked, marker],
        vec![media, clear_event("i-b", 6), clear_event("i-a", 7)],
    ];
    for group in groups {
        for event in group {
            sender.append(event);
        }
        sender.barrier().await.unwrap();
    }
    let before = snapshot(&dir);
    assert_eq!(before.len(), 3);

    let erased = sender.erase_clear_of(instances(&["i-a"])).await.unwrap();
    assert_eq!(erased.dropped.deleted, 0);
    assert_eq!((erased.records, erased.segments_rewritten), (3, 2));

    let after = snapshot(&dir);
    assert_eq!(after.len(), 3);
    let mut changed = Vec::new();
    for ((name, old, was), (same, new, is)) in before.iter().zip(&after) {
        assert_eq!((name, old.len(), was), (same, new.len(), is));
        let lines = |body: &[u8]| -> Vec<Vec<u8>> {
            body.split(|b| *b == b'\n').map(<[u8]>::to_vec).collect()
        };
        for (old, new) in lines(old).iter().zip(&lines(new)) {
            if old != new {
                let line: serde_json::Value = serde_json::from_slice(new).unwrap();
                assert_eq!(line["instanceId"], "i-a");
                assert_eq!(line["redactionOff"], true);
                assert_eq!(line["correlation"], serde_json::json!({}));
                changed.push((
                    line["seq"].as_u64().unwrap(),
                    line["payloadJson"].as_str().unwrap().to_string(),
                ));
            }
        }
    }
    assert_eq!(
        changed,
        vec![
            (1, "{}".to_string()),
            (5, "{\"media\":[{\"ref\":\"m-1\"}]}".to_string()),
            (7, "{}".to_string()),
        ]
    );
    spool.shutdown().unwrap();
    let _ = std::fs::remove_dir_all(dir);
}

#[tokio::test]
async fn a_reader_goes_on_over_a_rewritten_segment() {
    let dir = temp_dir("spool-erase-reader");
    let spool = AuditSpool::open(one_store(&dir)).unwrap();
    let sender = spool.sender();
    for seq in 1..=4 {
        sender.append(clear_event("i-a", seq));
    }
    sender.barrier().await.unwrap();
    let mut reader = spool.reader(0);
    let first = reader.next_batch(2, 4, usize::MAX).unwrap();
    let erased = sender.erase_clear_of(instances(&["i-a"])).await.unwrap();
    assert_eq!((erased.records, erased.segments_rewritten), (4, 1));
    let rest = reader.next_batch(10, 4, usize::MAX).unwrap();
    let ns: Vec<u64> = first.iter().chain(&rest).map(|r| r.n).collect();
    assert_eq!(ns, vec![1, 2, 3, 4]);
    assert!(
        rest.iter().all(|r| r.event.payload_json == "{}"),
        "{rest:?}"
    );
    spool.shutdown().unwrap();
    let _ = std::fs::remove_dir_all(dir);
}

#[tokio::test]
async fn what_an_unfinished_rewrite_left_is_removed_at_open() {
    let dir = temp_dir("spool-erase-left");
    three_segments(&dir).await;
    let left = dir.join(format!("{}.erase", segment_name(1)));
    std::fs::write(&left, b"half of a segment").unwrap();
    let spool = AuditSpool::open(one_store(&dir)).unwrap();
    assert!(!left.exists());
    assert_eq!(read_all(&spool), vec![(1, 1), (2, 2)]);
    spool.shutdown().unwrap();
    let _ = std::fs::remove_dir_all(dir);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn two_erasures_at_once_both_hold() {
    let dir = temp_dir("spool-erase-twice");
    let spool = AuditSpool::open(one_store(&dir)).unwrap();
    let sender = spool.sender();
    for seq in 1..=200 {
        sender.append(clear_event(if seq % 2 == 0 { "i-a" } else { "i-b" }, seq));
    }
    sender.barrier().await.unwrap();
    let (a, b) = tokio::join!(
        sender.erase_clear_of(instances(&["i-a"])),
        sender.erase_clear_of(instances(&["i-b"]))
    );
    assert_eq!(a.unwrap().records + b.unwrap().records, 200);
    let records = spool.reader(0).next_batch(1000, 200, usize::MAX).unwrap();
    assert_eq!(records.len(), 200);
    assert!(
        records
            .iter()
            .all(|r| r.event.payload_json == "{}" && r.event.correlation.is_empty()),
        "neither instance has a value left"
    );
    spool.shutdown().unwrap();
    let _ = std::fs::remove_dir_all(dir);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn records_nobody_waits_for_are_synced_after_the_idle_time() {
    let dir = temp_dir("spool-idle");
    let spool = AuditSpool::open(AuditSpoolConfig {
        sync_linger: Duration::from_millis(5),
        idle_sync: Duration::from_millis(600),
        ..config(&dir)
    })
    .unwrap();
    let start = Instant::now();
    spool.sender().append(event("jsonl", 1));
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert_eq!(spool.durable_through(), 0, "the linger does not sync it");
    while spool.durable_through() == 0 {
        assert!(start.elapsed() < Duration::from_secs(5), "never synced");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert!(start.elapsed() >= Duration::from_millis(600));
    spool.shutdown().unwrap();
    let _ = std::fs::remove_dir_all(dir);
}

#[tokio::test]
async fn a_barrier_does_not_wait_for_the_idle_time() {
    let dir = temp_dir("spool-idle-barrier");
    let spool = AuditSpool::open(AuditSpoolConfig {
        idle_sync: Duration::from_secs(600),
        ..config(&dir)
    })
    .unwrap();
    let sender = spool.sender();
    sender.append(event("jsonl", 1));
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert_eq!(spool.durable_through(), 0);
    let start = Instant::now();
    sender.barrier().await.unwrap();
    assert!(start.elapsed() < Duration::from_secs(5));
    assert_eq!(spool.durable_through(), 1);
    spool.shutdown().unwrap();
    let _ = std::fs::remove_dir_all(dir);
}

/// A closed spool that holds `events` in one segment, with the line at `damaged` (from 0)
/// overwritten. With `closed`, an empty segment follows it, so it is no longer the one the
/// writer appends to.
pub(crate) async fn damaged_spool(
    name: &str,
    events: Vec<AuditEvent>,
    damaged: usize,
    closed: bool,
) -> PathBuf {
    let dir = temp_dir(name);
    let spool = AuditSpool::open(config(&dir)).unwrap();
    let sender = spool.sender();
    let count = events.len() as u64;
    for event in events {
        sender.append(event);
    }
    sender.barrier().await.unwrap();
    spool.shutdown().unwrap();
    let segment = dir.join(segment_name(1));
    damage_line(&segment, damaged);
    if closed {
        std::fs::write(dir.join(segment_name(count + 1)), b"").unwrap();
    }
    dir
}

/// Overwrite the line at `index` (from 0) of `segment`, keeping its length.
pub(crate) fn damage_line(segment: &Path, index: usize) {
    let mut body = std::fs::read(segment).unwrap();
    let start = body
        .split_inclusive(|b| *b == b'\n')
        .take(index)
        .map(<[u8]>::len)
        .sum::<usize>();
    let length = body[start..].iter().position(|b| *b == b'\n').unwrap();
    body[start..start + length].fill(b'#');
    std::fs::write(segment, body).unwrap();
}

#[tokio::test]
async fn records_before_a_corrupt_line_are_handed_out() {
    for closed in [false, true] {
        let events = (1..=3).map(|seq| event("jsonl", seq)).collect();
        let dir = damaged_spool("spool-corrupt", events, 1, closed).await;
        let spool = AuditSpool::open(config(&dir)).unwrap();
        let upto = spool.durable_through();
        let mut reader = spool.reader(0);
        let numbers = |reader: &mut sutra_channels::SpoolReader| {
            reader
                .next_batch(10, upto, usize::MAX)
                .map(|batch| batch.iter().map(|r| r.n).collect::<Vec<_>>())
        };
        assert_eq!(numbers(&mut reader).unwrap(), vec![1], "closed: {closed}");
        match numbers(&mut reader) {
            Err(SpoolError::Corrupt { line, .. }) => assert_eq!(line, 2),
            other => panic!("closed: {closed}: {other:?}"),
        }
        reader.skip_line().unwrap();
        assert_eq!(numbers(&mut reader).unwrap(), vec![3], "closed: {closed}");
        spool.shutdown().unwrap();
        let _ = std::fs::remove_dir_all(dir);
    }
}

#[tokio::test]
async fn recovery_reads_past_a_corrupt_line() {
    let attempted = AuditEvent {
        attempt: Some(AuditAttempt {
            id: "a-1".into(),
            base: 0,
            at: "2026-11-24T12:00:00Z".into(),
        }),
        ..event("jsonl", 3)
    };
    let events = vec![event("jsonl", 1), event("jsonl", 2), attempted];
    let dir = damaged_spool("spool-corrupt-recovery", events, 1, false).await;
    let spool = AuditSpool::open(config(&dir)).unwrap();
    let open = unsettled_attempts(&spool).expect("reads past the line");
    let ids: Vec<&str> = open.iter().map(|o| o.attempt.id.as_str()).collect();
    assert_eq!(ids, ["a-1"]);
    spool.shutdown().unwrap();
    let _ = std::fs::remove_dir_all(dir);
}
