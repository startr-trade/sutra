//! The audit shipper (tier 1, temporary directories): checkpointing, crash idempotence, retry,
//! the durable bound, quarantine, close and linger.

use std::sync::{Arc, Mutex};
use std::time::Duration;

use sutra_channels::audit_attempts::{MARKER_COMMITTED, MARKER_SINK};
use sutra_channels::audit_shipper::spawn_audit_shipper_held;
use sutra_channels::audit_spool::{read_checkpoint, segment_name, SpoolFaultInjector};
use sutra_channels::{
    spawn_audit_shipper, AuditAttempt, AuditEvent, AuditFilesConfig, AuditSink, AuditSpool,
    AuditSpoolConfig, BoxFuture, Diagnostic, JsonlFileStore, ShipperConfig, SpoolRecord,
};

use crate::audit_spool::{config, damage_line, damaged_spool, event, temp_dir};

fn shipper_config() -> ShipperConfig {
    ShipperConfig {
        batch_max: 256,
        batch_linger: Duration::ZERO,
        backoff_max: Duration::from_millis(200),
    }
}

/// A store that records the `n`s of each batch it is handed, failing the first `fail` calls.
#[derive(Default)]
pub(crate) struct RecordingStore {
    name: String,
    batches: Mutex<Vec<Vec<u64>>>,
    /// `(n, undecided)` of every record handed over.
    marks: Mutex<Vec<(u64, Option<String>)>>,
    /// `(n, payload, correlation keys)` of every record handed over.
    values: Mutex<Vec<(u64, String, usize)>>,
    fail: Mutex<u32>,
}

impl RecordingStore {
    pub(crate) fn named(name: &str) -> Arc<RecordingStore> {
        Arc::new(RecordingStore {
            name: name.into(),
            ..Default::default()
        })
    }
    fn failing(name: &str, fail: u32) -> Arc<RecordingStore> {
        let store = Self::named(name);
        *store.fail.lock().unwrap() = fail;
        store
    }
    fn batches(&self) -> Vec<Vec<u64>> {
        self.batches.lock().unwrap().clone()
    }
    fn shipped(&self) -> Vec<u64> {
        self.batches().into_iter().flatten().collect()
    }
}

impl AuditSink for RecordingStore {
    fn name(&self) -> &str {
        &self.name
    }
    fn ship<'a>(
        &'a self,
        _spool_id: &'a str,
        records: &'a [SpoolRecord],
    ) -> BoxFuture<'a, Result<(), Diagnostic>> {
        self.batches
            .lock()
            .unwrap()
            .push(records.iter().map(|r| r.n).collect());
        self.marks
            .lock()
            .unwrap()
            .extend(records.iter().map(|r| (r.n, r.event.undecided.clone())));
        self.values.lock().unwrap().extend(records.iter().map(|r| {
            let event = &r.event;
            (r.n, event.payload_json.clone(), event.correlation.len())
        }));
        let mut fail = self.fail.lock().unwrap();
        let result = if *fail > 0 {
            *fail -= 1;
            Err(Diagnostic::error("TEST.SHIP", "refused"))
        } else {
            Ok(())
        };
        Box::pin(async move { result })
    }
}

fn file_lines(dir: &std::path::Path) -> Vec<serde_json::Value> {
    let mut names: Vec<_> = std::fs::read_dir(dir)
        .unwrap()
        .filter_map(|e| Some(e.ok()?.path()))
        .filter(|p| p.extension().is_some_and(|x| x == "jsonl"))
        .collect();
    names.sort();
    names
        .iter()
        .flat_map(|p| {
            std::fs::read_to_string(p)
                .unwrap()
                .lines()
                .map(|l| serde_json::from_str(l).unwrap())
                .collect::<Vec<_>>()
        })
        .collect()
}

fn handle() -> tokio::runtime::Handle {
    tokio::runtime::Handle::current()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn ship_then_checkpoint() {
    let dir = temp_dir("ship-ckpt");
    let files = temp_dir("ship-ckpt-files");
    let spool = AuditSpool::open(config(&dir)).unwrap();
    let store =
        Arc::new(JsonlFileStore::open(AuditFilesConfig::new(&files), spool.spool_id()).unwrap());
    let shipper = spawn_audit_shipper(&handle(), &spool, store, shipper_config());
    let sender = spool.sender();
    for seq in 1..=3 {
        sender.append(event("jsonl", seq));
    }
    sender.barrier().await.unwrap();
    shipper
        .ship_through(3, Duration::from_secs(5))
        .await
        .unwrap();
    assert_eq!(read_checkpoint(&dir, "jsonl", spool.spool_id()), 3);
    let lines = file_lines(&files);
    assert_eq!(lines.len(), 3);
    assert_eq!(lines[2]["spoolRef"], format!("{}:3", spool.spool_id()));
    shipper.shutdown(Duration::from_secs(1)).await;
    spool.shutdown().unwrap();
    let _ = std::fs::remove_dir_all(dir);
    let _ = std::fs::remove_dir_all(files);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn crash_after_ship_before_checkpoint_no_duplicate() {
    let dir = temp_dir("ship-crash-after");
    let files = temp_dir("ship-crash-after-files");
    let spool = AuditSpool::open(config(&dir)).unwrap();
    let sender = spool.sender();
    for seq in 1..=3 {
        sender.append(event("jsonl", seq));
    }
    sender.barrier().await.unwrap();
    let store =
        Arc::new(JsonlFileStore::open(AuditFilesConfig::new(&files), spool.spool_id()).unwrap());
    // A previous run shipped records 1..=3 into the files, then died before its checkpoint.
    let records = spool.reader(0).next_batch(10, 3, usize::MAX).unwrap();
    store.ship(spool.spool_id(), &records).await.unwrap();
    assert_eq!(read_checkpoint(&dir, "jsonl", spool.spool_id()), 0);
    let shipper = spawn_audit_shipper(&handle(), &spool, store, shipper_config());
    sender.append(event("jsonl", 4));
    sender.barrier().await.unwrap();
    shipper
        .ship_through(4, Duration::from_secs(5))
        .await
        .unwrap();
    let seqs: Vec<u64> = file_lines(&files)
        .iter()
        .map(|l| l["seq"].as_u64().unwrap())
        .collect();
    assert_eq!(
        seqs,
        vec![1, 2, 3, 4],
        "recover() resumed after the records the files hold"
    );
    shipper.shutdown(Duration::from_secs(1)).await;
    spool.shutdown().unwrap();
    let _ = std::fs::remove_dir_all(dir);
    let _ = std::fs::remove_dir_all(files);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn crash_before_ship_no_loss() {
    let dir = temp_dir("ship-crash-before");
    let spool = AuditSpool::open(config(&dir)).unwrap();
    let sender = spool.sender();
    for seq in 1..=3 {
        sender.append(event("jsonl", seq));
    }
    sender.barrier().await.unwrap();
    spool.crash();
    let spool = AuditSpool::open(config(&dir)).unwrap();
    let store = RecordingStore::named("jsonl");
    let shipper = spawn_audit_shipper(&handle(), &spool, store.clone(), shipper_config());
    shipper
        .ship_through(3, Duration::from_secs(5))
        .await
        .unwrap();
    assert_eq!(store.shipped(), vec![1, 2, 3]);
    shipper.shutdown(Duration::from_secs(1)).await;
    spool.shutdown().unwrap();
    let _ = std::fs::remove_dir_all(dir);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn failed_ship_retries_same_batch() {
    let dir = temp_dir("ship-retry");
    let spool = AuditSpool::open(config(&dir)).unwrap();
    let sender = spool.sender();
    sender.append(event("jsonl", 1));
    sender.append(event("jsonl", 2));
    sender.barrier().await.unwrap();
    let store = RecordingStore::failing("jsonl", 2);
    let shipper = spawn_audit_shipper(&handle(), &spool, store.clone(), shipper_config());
    shipper
        .ship_through(2, Duration::from_secs(5))
        .await
        .unwrap();
    assert_eq!(store.batches(), vec![vec![1, 2], vec![1, 2], vec![1, 2]]);
    assert_eq!(spool.metrics().ship_failures().get("jsonl"), Some(&2));
    shipper.shutdown(Duration::from_secs(1)).await;
    spool.shutdown().unwrap();
    let _ = std::fs::remove_dir_all(dir);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn never_ships_past_durable() {
    let dir = temp_dir("ship-durable");
    let faults = Arc::new(SpoolFaultInjector::default());
    let spool = AuditSpool::open_with_faults(
        AuditSpoolConfig {
            sync_timeout: Duration::from_millis(200),
            ..config(&dir)
        },
        Some(Arc::clone(&faults)),
    )
    .unwrap();
    let store = RecordingStore::named("jsonl");
    let shipper = spawn_audit_shipper(&handle(), &spool, store.clone(), shipper_config());
    let sender = spool.sender();
    sender.append(event("jsonl", 1));
    sender.barrier().await.unwrap();
    shipper
        .ship_through(1, Duration::from_secs(5))
        .await
        .unwrap();
    // Record 2 reaches the file, but its sync fails: it is not durable, so it is not shipped.
    faults.fail_next_syncs(1);
    sender.append(event("jsonl", 2));
    assert!(sender.barrier().await.is_err());
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert_eq!(store.shipped(), vec![1]);
    // Once the writer has re-synced it, it ships.
    shipper
        .ship_through(2, Duration::from_secs(5))
        .await
        .unwrap();
    assert_eq!(store.shipped(), vec![1, 2]);
    shipper.shutdown(Duration::from_secs(1)).await;
    spool.shutdown().unwrap();
    let _ = std::fs::remove_dir_all(dir);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_damaged_segment_is_kept_in_quarantine() {
    let dir = temp_dir("ship-corrupt");
    let cfg = AuditSpoolConfig {
        segment_bytes: 1,
        sync_linger: Duration::from_millis(100),
        ..config(&dir)
    };
    let spool = AuditSpool::open(cfg.clone()).unwrap();
    let sender = spool.sender();
    sender.append(event("jsonl", 1));
    sender.append(event("jsonl", 2));
    sender.barrier().await.unwrap(); // records 1 and 2 share the first segment
    sender.append(event("jsonl", 3));
    sender.barrier().await.unwrap(); // record 3 is alone in the second
    spool.shutdown().unwrap();
    let first = dir.join(segment_name(1));
    damage_line(&first, 0);
    let damaged = std::fs::read(&first).unwrap();

    let spool = AuditSpool::open(cfg).unwrap();
    let store = RecordingStore::named("jsonl");
    let shipper = spawn_audit_shipper(&handle(), &spool, store.clone(), shipper_config());
    shipper
        .ship_through(3, Duration::from_secs(5))
        .await
        .unwrap();
    let copy = dir.join("quarantine").join(segment_name(1));
    assert_eq!(std::fs::read(copy).unwrap(), damaged);
    assert_eq!(store.shipped(), vec![2, 3]);
    assert_eq!(spool.metrics().corrupt(), 1);
    shipper.shutdown(Duration::from_secs(1)).await;
    spool.shutdown().unwrap();
    let _ = std::fs::remove_dir_all(dir);
}

fn ten_at_once() -> ShipperConfig {
    ShipperConfig {
        batch_max: 10,
        ..shipper_config()
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_corrupt_line_loses_no_other_record() {
    for closed in [false, true] {
        let events = (1..=3).map(|seq| event("jsonl", seq)).collect();
        let dir = damaged_spool("ship-corrupt-line", events, 1, closed).await;
        let spool = AuditSpool::open(config(&dir)).unwrap();
        let store = RecordingStore::named("jsonl");
        let shipper = spawn_audit_shipper(&handle(), &spool, store.clone(), ten_at_once());
        shipper
            .ship_through(3, Duration::from_secs(5))
            .await
            .unwrap();
        assert_eq!(store.shipped(), vec![1, 3], "closed: {closed}");
        assert_eq!(shipper.shipped_through(), 3);
        assert_eq!(spool.metrics().corrupt(), 1);
        shipper.shutdown(Duration::from_secs(1)).await;
        spool.shutdown().unwrap();
        let _ = std::fs::remove_dir_all(dir);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_slow_store_gets_the_records_of_a_damaged_segment() {
    // The events 1 and 3 of each store, around one line that does not parse.
    let events = vec![
        event("jsonl", 1),
        event("otel", 1),
        event("jsonl", 2),
        event("jsonl", 3),
        event("otel", 3),
    ];
    let dir = damaged_spool("ship-corrupt-slow", events, 2, true).await;
    let spool = AuditSpool::open(config(&dir)).unwrap();
    let fast = RecordingStore::named("jsonl");
    let slow = RecordingStore::failing("otel", u32::MAX);
    let slow_shipper = spawn_audit_shipper(&handle(), &spool, slow.clone(), ten_at_once());
    let fast_shipper = spawn_audit_shipper(&handle(), &spool, fast.clone(), ten_at_once());
    fast_shipper
        .ship_through(5, Duration::from_secs(5))
        .await
        .unwrap();
    *slow.fail.lock().unwrap() = 0;
    slow_shipper
        .ship_through(5, Duration::from_secs(5))
        .await
        .unwrap();
    assert_eq!(fast.shipped(), vec![1, 4]);
    // A refused batch is handed over again.
    let held_by_slow: std::collections::BTreeSet<u64> = slow.shipped().into_iter().collect();
    assert_eq!(held_by_slow, [2, 5].into());
    assert_eq!(spool.metrics().corrupt(), 1);
    fast_shipper.shutdown(Duration::from_secs(1)).await;
    slow_shipper.shutdown(Duration::from_secs(1)).await;
    spool.shutdown().unwrap();
    let _ = std::fs::remove_dir_all(dir);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_attempt_settles_behind_a_corrupt_line() {
    let attempt = AuditAttempt {
        id: "a-1".into(),
        base: 0,
        at: "2026-11-24T12:00:00Z".into(),
    };
    let record = AuditEvent {
        attempt: Some(attempt),
        ..event("jsonl", 1)
    };
    let marker = AuditEvent {
        sink: MARKER_SINK.into(),
        event_type: MARKER_COMMITTED.into(),
        ..record.clone()
    };
    let events = vec![record, event("jsonl", 2), marker];
    let dir = damaged_spool("ship-corrupt-attempt", events, 1, true).await;
    let spool = AuditSpool::open(config(&dir)).unwrap();
    let store = RecordingStore::named("jsonl");
    let shipper = spawn_audit_shipper(&handle(), &spool, store.clone(), ten_at_once());
    shipper
        .ship_through(3, Duration::from_secs(5))
        .await
        .unwrap();
    assert_eq!(store.shipped(), vec![1]);
    assert_eq!(shipper.shipped_through(), 3);
    shipper.shutdown(Duration::from_secs(1)).await;
    spool.shutdown().unwrap();
    let _ = std::fs::remove_dir_all(dir);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn close_flushes_pending() {
    let dir = temp_dir("ship-close");
    let spool = AuditSpool::open(config(&dir)).unwrap();
    let store = RecordingStore::named("jsonl");
    let shipper = spawn_audit_shipper(
        &handle(),
        &spool,
        store.clone(),
        ShipperConfig {
            batch_linger: Duration::from_millis(500),
            ..shipper_config()
        },
    );
    let sender = spool.sender();
    sender.append(event("jsonl", 1));
    sender.barrier().await.unwrap();
    // Shut down while the batch is still lingering: it ships before the shipper stops.
    shipper.shutdown(Duration::from_secs(5)).await;
    assert_eq!(store.shipped(), vec![1]);
    spool.shutdown().unwrap();
    let _ = std::fs::remove_dir_all(dir);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn other_sinks_records_advance_checkpoint() {
    let dir = temp_dir("ship-other");
    let spool = AuditSpool::open(config(&dir)).unwrap();
    let store = RecordingStore::named("jsonl");
    let shipper = spawn_audit_shipper(&handle(), &spool, store.clone(), shipper_config());
    let sender = spool.sender();
    sender.append(event("jsonl", 1));
    sender.append(event("otel", 2));
    sender.append(event("jsonl", 3));
    sender.append(event("otel", 4));
    sender.barrier().await.unwrap();
    shipper
        .ship_through(4, Duration::from_secs(5))
        .await
        .unwrap();
    assert_eq!(store.shipped(), vec![1, 3], "only its own store's records");
    assert_eq!(
        read_checkpoint(&dir, "jsonl", spool.spool_id()),
        4,
        "the checkpoint covers every record read"
    );
    shipper.shutdown(Duration::from_secs(1)).await;
    spool.shutdown().unwrap();
    let _ = std::fs::remove_dir_all(dir);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn shipper_linger_batches() {
    let dir = temp_dir("ship-linger");
    let spool = AuditSpool::open(config(&dir)).unwrap();
    let store = RecordingStore::named("jsonl");
    let shipper = spawn_audit_shipper(
        &handle(),
        &spool,
        store.clone(),
        ShipperConfig {
            batch_linger: Duration::from_millis(400),
            ..shipper_config()
        },
    );
    let sender = spool.sender();
    sender.append(event("jsonl", 1));
    sender.barrier().await.unwrap();
    tokio::time::sleep(Duration::from_millis(50)).await;
    sender.append(event("jsonl", 2));
    sender.barrier().await.unwrap();
    shipper
        .ship_through(2, Duration::from_secs(5))
        .await
        .unwrap();
    assert_eq!(
        store.batches(),
        vec![vec![1, 2]],
        "the linger after the first record gathered the second into the same batch"
    );
    shipper.shutdown(Duration::from_secs(1)).await;
    spool.shutdown().unwrap();
    let _ = std::fs::remove_dir_all(dir);
}

/// An event of attempt `id` (base 0) for instance `instance`.
fn attempt_event(instance: &str, seq: u32, id: &str) -> sutra_channels::AuditEvent {
    sutra_channels::AuditEvent {
        instance_id: instance.into(),
        attempt: Some(sutra_channels::AuditAttempt {
            id: id.into(),
            base: 0,
            at: "2026-11-24T10:00:00Z".into(),
        }),
        ..event("jsonl", seq)
    }
}

fn open_attempt(instance: &str, id: &str, last_seq: u32) -> sutra_channels::OpenAttempt {
    sutra_channels::OpenAttempt {
        attempt: sutra_channels::AuditAttempt {
            id: id.into(),
            base: 0,
            at: "2026-11-24T10:00:00Z".into(),
        },
        deployment_id: event("jsonl", 1).deployment_id,
        instance_id: instance.into(),
        last_seq,
        terminal: false,
        prepared: Vec::new(),
        interruption: false,
        records: sutra_channels::AttemptRecords::Spooled,
    }
}

/// An attempt waiting for its commit marker holds back only its own records; the
/// others (a committed attempt, a record outside any pass) ship, and the checkpoint stops
/// before the held record.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn held_attempt_does_not_block_other_attempts() {
    let dir = temp_dir("ship-held");
    let spool = AuditSpool::open(config(&dir)).unwrap();
    let store = RecordingStore::named("jsonl");
    let shipper = spawn_audit_shipper(&handle(), &spool, store.clone(), shipper_config());
    let sender = spool.sender();
    sender.append(attempt_event("i-a", 1, "slow")); // n 1: held
    sender.append(attempt_event("i-b", 1, "fast")); // n 2
    sender.append(open_attempt("i-b", "fast", 1).marker(true)); // n 3
    sender.append(event("jsonl", 0)); // n 4: no attempt
    sender.barrier().await.unwrap();
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    while store.shipped().len() < 2 {
        assert!(
            std::time::Instant::now() < deadline,
            "{:?}",
            store.batches()
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert_eq!(
        store.shipped(),
        vec![2, 4],
        "the held attempt blocks nothing"
    );
    assert_eq!(read_checkpoint(&dir, "jsonl", spool.spool_id()), 0);
    sender.append(open_attempt("i-a", "slow", 1).marker(true)); // n 5
    sender.barrier().await.unwrap();
    shipper
        .ship_through(5, Duration::from_secs(5))
        .await
        .unwrap();
    assert_eq!(store.shipped(), vec![2, 4, 1]);
    shipper.shutdown(Duration::from_secs(1)).await;
    spool.shutdown().unwrap();
    let _ = std::fs::remove_dir_all(dir);
}

/// An attempt whose step did not commit is never shipped, to any store.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn aborted_attempt_is_never_shipped() {
    let dir = temp_dir("ship-aborted");
    let spool = AuditSpool::open(config(&dir)).unwrap();
    let store = RecordingStore::named("jsonl");
    let shipper = spawn_audit_shipper(&handle(), &spool, store.clone(), shipper_config());
    let sender = spool.sender();
    sender.append(attempt_event("i-a", 1, "lost"));
    sender.append(attempt_event("i-a", 2, "lost"));
    sender.append(open_attempt("i-a", "lost", 2).marker(false));
    sender.append(attempt_event("i-a", 1, "rerun"));
    sender.append(open_attempt("i-a", "rerun", 1).marker(true));
    sender.barrier().await.unwrap();
    shipper
        .ship_through(5, Duration::from_secs(5))
        .await
        .unwrap();
    assert_eq!(store.shipped(), vec![4], "only the committed re-run");
    assert_eq!(spool.metrics().attempts_aborted(), 2);
    shipper.shutdown(Duration::from_secs(1)).await;
    spool.shutdown().unwrap();
    let _ = std::fs::remove_dir_all(dir);
}

/// A commit that is retried prepares its attempt under a new transaction id each time, and any
/// of them can be the one that landed: recovery must read back every one.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_attempt_prepared_twice_keeps_both_transactions() {
    let dir = temp_dir("ship-prepared-twice");
    let spool = AuditSpool::open(config(&dir)).unwrap();
    let sender = spool.sender();
    let tracker = sutra_channels::AuditAttemptTracker::new();
    tracker.register(
        "dep-000000000000000000000001",
        "i-1",
        &sutra_channels::AuditAttempt {
            id: "twice".into(),
            base: 0,
            at: "2026-11-24T10:00:00Z".into(),
        },
    );
    tracker.prepare_step(&sender, &step("7001111"));
    tracker.prepare_step(&sender, &step("7002222"));
    sender.barrier().await.unwrap();
    spool.crash();
    let spool = AuditSpool::open(config(&dir)).unwrap();
    let open = sutra_channels::audit_attempts::unsettled_attempts(&spool).unwrap();
    assert_eq!(open.len(), 1, "{open:?}");
    let text = format!("{:?}", open[0]);
    let first = text.find("7001111");
    let second = text.find("7002222");
    assert!(
        first.is_some() && second.is_some() && first < second,
        "both transaction ids, in the order of their markers: {text}"
    );
    spool.shutdown().unwrap();
    let _ = std::fs::remove_dir_all(dir);
}

/// The records of an attempt kept on doubt reach the store with the reason, after a restart that
/// came before the checkpoint too; those of a decided attempt have none.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn records_released_undecided_carry_the_reason() {
    let dir = temp_dir("ship-undecided");
    let spool = AuditSpool::open(config(&dir)).unwrap();
    let sender = spool.sender();
    sender.append(attempt_event("i-a", 1, "doubt")); // n 1
    sender.append(attempt_event("i-b", 1, "known")); // n 2
    sender.append(open_attempt("i-b", "known", 1).marker(true)); // n 3
    sender.append(open_attempt("i-a", "doubt", 1).undecided_marker("behind")); // n 4
    sender.barrier().await.unwrap();
    let expected = vec![(1, Some("behind".to_string())), (2, None)];
    for round in 0..2 {
        let store = RecordingStore::named("jsonl");
        let shipper = spawn_audit_shipper(&handle(), &spool, store.clone(), shipper_config());
        shipper
            .ship_through(4, Duration::from_secs(5))
            .await
            .unwrap();
        let mut marks = store.marks.lock().unwrap().clone();
        marks.sort_by_key(|(n, _)| *n);
        assert_eq!(marks, expected, "round {round}");
        shipper.shutdown(Duration::from_secs(1)).await;
        // As after a stop between the shipment and its checkpoint.
        sutra_channels::audit_spool::write_checkpoint(&dir, "jsonl", spool.spool_id(), 0).unwrap();
    }
    spool.shutdown().unwrap();
    let _ = std::fs::remove_dir_all(dir);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_erasure_does_not_wait_for_a_chain_in_flight() {
    let dir = temp_dir("ship-chain");
    let spool = AuditSpool::open(config(&dir)).unwrap();
    let store = RecordingStore::named("jsonl");
    let shipper = spawn_audit_shipper(&handle(), &spool, store.clone(), shipper_config());
    let sender = spool.sender();
    // The end a call chain would get: held while its calls are out.
    let mut end = event("jsonl", 1);
    end.event_type = "SUTRA.INSTANCE_INTERRUPTED".into();
    end.attempt = Some(sutra_channels::audit::AuditAttempt {
        id: "end".into(),
        base: i32::MAX as u32,
        at: "2026-11-24T12:00:00Z".into(),
    });
    sender.append(end);
    sender.append(event("jsonl", 2));
    sender.barrier().await.unwrap();

    shipper
        .ship_through(spool.durable_through(), Duration::from_secs(5))
        .await
        .expect("an interruption record holds nobody up");
    assert_eq!(store.shipped(), [2]);
    assert_eq!(
        read_checkpoint(&dir, "jsonl", spool.spool_id()),
        0,
        "the checkpoint stays before the held record"
    );
    shipper.shutdown(Duration::from_secs(1)).await;
    spool.shutdown().unwrap();
    let _ = std::fs::remove_dir_all(dir);
}

/// A caller that asks about one instance is not held by another's running step.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_instance_is_settled_while_another_ones_step_runs() {
    let dir = temp_dir("ship-instance-settled");
    let spool = AuditSpool::open(config(&dir)).unwrap();
    let store = RecordingStore::named("jsonl");
    let shipper = spawn_audit_shipper(&handle(), &spool, store.clone(), shipper_config());
    let sender = spool.sender();
    sender.append(attempt_event("i-b", 1, "running")); // n 1: held
    sender.append(attempt_event("i-a", 1, "done")); // n 2
    sender.append(open_attempt("i-a", "done", 1).marker(true)); // n 3
    sender.barrier().await.unwrap();
    let n = spool.durable_through();
    shipper
        .progress()
        .settle_instances(&["i-a".into()], n, Duration::from_secs(5))
        .await
        .expect("nothing of i-a is held");
    assert_eq!(store.shipped(), [2]);
    shipper
        .ship_through(n, Duration::from_millis(200))
        .await
        .expect_err("everything the spool holds includes the running step");
    shipper.shutdown(Duration::from_millis(200)).await;
    spool.shutdown().unwrap();
    let _ = std::fs::remove_dir_all(dir);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_instance_with_an_open_step_is_waited_for() {
    let dir = temp_dir("ship-instance-open");
    let spool = AuditSpool::open(config(&dir)).unwrap();
    let store = RecordingStore::named("jsonl");
    let shipper = spawn_audit_shipper(&handle(), &spool, store.clone(), shipper_config());
    let sender = spool.sender();
    sender.append(attempt_event("i-b", 1, "running")); // n 1: held
    sender.barrier().await.unwrap();
    let progress = shipper.progress();
    let wanted = ["i-b".to_string()];
    let refused = progress
        .settle_instances(&wanted, 1, Duration::from_millis(300))
        .await
        .expect_err("its step has not ended");
    assert_eq!(refused.code, "SUTRA.AUDIT.SHIP.TIMEOUT");
    assert!(refused.message.contains("[i-b]"), "{}", refused.message);
    let waiting = tokio::spawn(async move {
        progress
            .settle_instances(&wanted, 1, Duration::from_secs(5))
            .await
    });
    sender.append(open_attempt("i-b", "running", 1).marker(true)); // n 2
    sender.barrier().await.unwrap();
    waiting.await.unwrap().expect("settled by its marker");
    assert_eq!(store.shipped(), [1]);
    shipper.shutdown(Duration::from_secs(1)).await;
    spool.shutdown().unwrap();
    let _ = std::fs::remove_dir_all(dir);
}

/// A restarted shipper has to read again what follows its checkpoint: until then it says nothing
/// about those records, although the shipper before it had read them.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_restarted_shipper_does_not_report_records_it_has_not_read() {
    let dir = temp_dir("ship-instance-restart");
    let spool = AuditSpool::open(config(&dir)).unwrap();
    let sender = spool.sender();
    sender.append(attempt_event("i-b", 1, "running")); // n 1: held, the checkpoint stays at 0
    sender.append(event("jsonl", 2)); // n 2
    sender.barrier().await.unwrap();
    let first = RecordingStore::named("jsonl");
    let shipper = spawn_audit_shipper(&handle(), &spool, first.clone(), shipper_config());
    let wanted = ["i-a".to_string()];
    shipper
        .progress()
        .settle_instances(&wanted, 2, Duration::from_secs(5))
        .await
        .unwrap();
    shipper.shutdown(Duration::from_millis(200)).await;

    // The next shipper cannot get past its store's recovery, so it reads nothing.
    let stuck: Arc<dyn AuditSink> = Arc::new(Unrecovered);
    let shipper = spawn_audit_shipper(&handle(), &spool, stuck, shipper_config());
    shipper
        .progress()
        .settle_instances(&wanted, 2, Duration::from_millis(300))
        .await
        .expect_err("nothing has been read again");
    shipper.shutdown(Duration::from_millis(200)).await;
    spool.shutdown().unwrap();
    let _ = std::fs::remove_dir_all(dir);
}

/// A store that never says what it holds.
struct Unrecovered;

impl AuditSink for Unrecovered {
    fn name(&self) -> &str {
        "jsonl"
    }
    fn recover<'a>(&'a self, _spool_id: &'a str) -> BoxFuture<'a, Result<Option<u64>, Diagnostic>> {
        Box::pin(async { Err(Diagnostic::error("TEST.SHIP", "unreachable")) })
    }
    fn ship<'a>(
        &'a self,
        _spool_id: &'a str,
        _records: &'a [SpoolRecord],
    ) -> BoxFuture<'a, Result<(), Diagnostic>> {
        Box::pin(async { Ok(()) })
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_interruption_record_is_not_waited_for() {
    let dir = temp_dir("ship-instance-chain");
    let spool = AuditSpool::open(config(&dir)).unwrap();
    let store = RecordingStore::named("jsonl");
    let shipper = spawn_audit_shipper(&handle(), &spool, store.clone(), shipper_config());
    let sender = spool.sender();
    let mut end = attempt_event("i-a", 1, "end");
    end.event_type = "SUTRA.INSTANCE_INTERRUPTED".into();
    end.attempt.as_mut().unwrap().base = i32::MAX as u32;
    sender.append(end);
    sender.barrier().await.unwrap();
    shipper
        .progress()
        .settle_instances(&["i-a".into()], 1, Duration::from_secs(5))
        .await
        .expect("an interruption record holds nobody up");
    assert!(store.shipped().is_empty(), "{:?}", store.batches());
    shipper.shutdown(Duration::from_millis(200)).await;
    spool.shutdown().unwrap();
    let _ = std::fs::remove_dir_all(dir);
}

/// A step of which only the transaction id is known.
fn step(xid: &str) -> sutra_channels::audit_attempts::PreparedStep {
    sutra_channels::audit_attempts::PreparedStep {
        xid: xid.to_string(),
        mark: Default::default(),
        since: None,
    }
}

/// The checkpoint stays before another instance's open step, so a restarted shipper reads an
/// erased instance's records again: they are in the spool without their values.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_restarted_shipper_takes_the_emptied_records() {
    let dir = temp_dir("ship-erased-again");
    let spool = AuditSpool::open(config(&dir)).unwrap();
    let sender = spool.sender();
    sender.append(attempt_event("i-a", 1, "slow")); // n 1: held
    sender.append(sutra_channels::AuditEvent {
        payload_json: "{\"secret\":\"V-1\"}".into(),
        correlation: [("orderRef".to_string(), "R-1".to_string())]
            .into_iter()
            .collect(),
        redaction_off: true,
        ..attempt_event("i-b", 1, "fast")
    }); // n 2
    sender.append(open_attempt("i-b", "fast", 1).marker(true)); // n 3
    sender.barrier().await.unwrap();

    let first = RecordingStore::named("jsonl");
    let shipper = spawn_audit_shipper(&handle(), &spool, first.clone(), shipper_config());
    shipper
        .progress()
        .settle_instances(&["i-b".into()], 3, Duration::from_secs(5))
        .await
        .unwrap();
    assert_eq!(first.shipped(), [2]);
    shipper.shutdown(Duration::from_millis(200)).await;

    let erased = sender
        .erase_clear_of(Arc::new(["i-b".to_string()].into_iter().collect()))
        .await
        .unwrap();
    assert_eq!(erased.records, 1);

    let again = RecordingStore::named("jsonl");
    let shipper = spawn_audit_shipper(&handle(), &spool, again.clone(), shipper_config());
    sender.append(open_attempt("i-a", "slow", 1).marker(true)); // n 4
    sender.barrier().await.unwrap();
    shipper
        .ship_through(4, Duration::from_secs(5))
        .await
        .unwrap();
    let mut values = again.values.lock().unwrap().clone();
    values.sort();
    assert_eq!(values.len(), 2, "{values:?}");
    assert_eq!(values[1], (2, "{}".to_string(), 0));
    shipper.shutdown(Duration::from_secs(1)).await;
    spool.shutdown().unwrap();
    let _ = std::fs::remove_dir_all(dir);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_held_back_shipper_ships_nothing_and_goes_on() {
    let dir = temp_dir("ship-held-back");
    let spool = AuditSpool::open(config(&dir)).unwrap();
    let sender = spool.sender();
    sender.append(event("jsonl", 1));
    sender.barrier().await.unwrap();
    let store = RecordingStore::named("jsonl");
    let (hold, held) = tokio::sync::watch::channel(true);
    let shipper =
        spawn_audit_shipper_held(&handle(), &spool, store.clone(), shipper_config(), held);
    let progress = shipper.progress();
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert!(store.shipped().is_empty());
    assert_eq!(progress.read_through(), 0);

    hold.send_replace(false);
    shipper
        .ship_through(1, Duration::from_secs(5))
        .await
        .unwrap();
    assert_eq!(store.shipped(), vec![1]);

    // Held again, then released: the next record waits and then ships.
    hold.send_replace(true);
    sender.append(event("jsonl", 2));
    sender.barrier().await.unwrap();
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert_eq!(store.shipped(), vec![1]);
    hold.send_replace(false);
    shipper
        .ship_through(2, Duration::from_secs(5))
        .await
        .unwrap();
    assert_eq!(store.shipped(), vec![1, 2]);
    assert_eq!(progress.read_through(), 2);

    // A held shipper still stops.
    hold.send_replace(true);
    sender.append(event("jsonl", 3));
    sender.barrier().await.unwrap();
    shipper.shutdown(Duration::from_millis(100)).await;
    assert_eq!(store.shipped(), vec![1, 2]);
    spool.shutdown().unwrap();
    let _ = std::fs::remove_dir_all(dir);
}

/// A step that runs holds back what is reached and what is checkpointed, not what is read.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_running_step_holds_back_what_is_reached_and_not_what_is_read() {
    let dir = temp_dir("ship-read-through");
    let spool = AuditSpool::open(config(&dir)).unwrap();
    let store = RecordingStore::named("jsonl");
    let shipper = spawn_audit_shipper(&handle(), &spool, store.clone(), shipper_config());
    let progress = shipper.progress();
    let sender = spool.sender();
    sender.append(attempt_event("i-a", 1, "running")); // n 1: held
    sender.append(event("jsonl", 0)); // n 2: no attempt
    sender.barrier().await.unwrap();
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    while progress.read_through() < 2 {
        assert!(std::time::Instant::now() < deadline, "not read through 2");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert_eq!(progress.read_through(), 2);
    assert_eq!(progress.reached_through(), 0);
    assert_eq!(progress.shipped_through(), 0);

    sender.append(open_attempt("i-a", "running", 1).marker(true)); // n 3
    sender.barrier().await.unwrap();
    progress
        .ship_through(3, Duration::from_secs(5))
        .await
        .unwrap();
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    while progress.read_through() < 3 || progress.shipped_through() < 3 {
        assert!(
            std::time::Instant::now() < deadline,
            "not settled through 3"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert_eq!(progress.reached_through(), 3);
    shipper.shutdown(Duration::from_secs(1)).await;
    spool.shutdown().unwrap();
    let _ = std::fs::remove_dir_all(dir);
}
