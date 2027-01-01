//! Named audit points in the written forms (the file line, the spool record, the emptying of a
//! clear record) and the byte bound of a batch. Tier 1, temporary directories.

use std::sync::{Arc, Mutex};
use std::time::Duration;

use sutra_channels::audit_files::file_line;
use sutra_channels::AuditFilesConfig;
use sutra_channels::{
    spawn_audit_shipper, AuditEvent, AuditPoint, AuditSink, AuditSpool, AuditSpoolConfig,
    BoxFuture, ClearFilter, Diagnostic, JsonlFileStore, ShipperConfig, SpoolRecord,
    AUDIT_BATCH_MAX_BYTES,
};

use crate::audit_spool::{config, event, temp_dir};

const SPOOL: &str = "4f6c7a2e-0000-4000-8000-000000000003";

fn point_event(seq: u32) -> AuditEvent {
    AuditEvent {
        event_type: "POINT".into(),
        node_id: Some("LogReply".into()),
        point: Some(Box::new(AuditPoint {
            name: "in.partner.reply".into(),
            key: Some("A-17|2026-12-31T09:15:02.417Z".into()),
            fields: [
                ("orderRef".to_string(), serde_json::json!("A-17")),
                ("count".to_string(), serde_json::json!(3)),
                ("note".to_string(), serde_json::Value::Null),
            ]
            .into_iter()
            .collect(),
        })),
        trace_id: Some("4bf92f3577b34da6a3ce929d0e0e4736".into()),
        ..event("jsonl", seq)
    }
}

fn parsed(line: &str) -> serde_json::Value {
    serde_json::from_str(line).unwrap()
}

#[test]
fn point_line_members() {
    let line = parsed(&file_line(&point_event(14), &format!("{SPOOL}:7")));
    assert_eq!(line["eventType"], "POINT");
    assert_eq!(line["nodeId"], "LogReply");
    assert_eq!(line["payload"], serde_json::json!({}));
    assert_eq!(line["point"], "in.partner.reply");
    assert_eq!(line["key"], "A-17|2026-12-31T09:15:02.417Z");
    assert_eq!(
        line["fields"],
        serde_json::json!({"orderRef": "A-17", "count": 3, "note": null})
    );
    assert_eq!(line["traceId"], "4bf92f3577b34da6a3ce929d0e0e4736");
    assert_eq!(line["diagnosticJson"], serde_json::Value::Null);
    assert_eq!(line["spoolRef"], format!("{SPOOL}:7"));

    // No key: the member is left out. `fields` is always there.
    let mut bare = point_event(15);
    let point = bare.point.as_mut().unwrap();
    point.key = None;
    point.fields.clear();
    bare.trace_id = None;
    let line = parsed(&file_line(&bare, &format!("{SPOOL}:8")));
    assert!(line.get("key").is_none() && line.get("traceId").is_none());
    assert_eq!(line["fields"], serde_json::json!({}));
}

#[test]
fn other_lines_keep_their_bytes() {
    // A trace id without a point is not written either.
    let other = AuditEvent {
        trace_id: Some("4bf92f3577b34da6a3ce929d0e0e4736".into()),
        ..event("jsonl", 1)
    };
    let record = SpoolRecord {
        n: 5,
        reference: None,
        event: other.clone(),
    };
    assert_eq!(
        record.to_line(SPOOL),
        format!(
            "{{\"v\":1,\"spool\":\"{SPOOL}\",\"n\":5,\"sink\":\"jsonl\",\
             \"deploymentId\":\"dep-000000000000000000000001\",\"tenant\":\"acme\",\
             \"instanceId\":\"11111111-1111-1111-1111-111111111111\",\"seq\":1,\
             \"at\":\"2026-11-24T12:00:00Z\",\"eventType\":\"NODE_ENTERED\",\"nodeId\":\"Start\",\
             \"diagnosticCode\":null,\"diagnosticJson\":null,\"payloadJson\":\"{{}}\",\
             \"correlation\":{{}}}}\n"
        )
    );
    // Built in the order the line is, so the comparison holds however the map orders its keys.
    let mut expected = serde_json::json!({
        "instanceId": "11111111-1111-1111-1111-111111111111",
        "deploymentId": "dep-000000000000000000000001",
        "tenant": "acme",
        "seq": 1,
        "at": "2026-11-24T12:00:00Z",
        "eventType": "NODE_ENTERED",
        "nodeId": "Start",
        "payload": {},
    })
    .to_string();
    expected.pop();
    assert_eq!(
        file_line(&other, &format!("{SPOOL}:5")),
        format!("{expected},\"diagnosticJson\":null,\"spoolRef\":\"{SPOOL}:5\"}}\n")
    );
}

#[test]
fn spool_round_trip_of_a_point() {
    let mut without_key = point_event(2);
    without_key.point.as_mut().unwrap().key = None;
    without_key.trace_id = None;
    for event in [point_event(1), without_key] {
        let record = SpoolRecord {
            n: 9,
            reference: None,
            event,
        };
        let line = record.to_line(SPOOL);
        assert_eq!(parsed(&line)["v"], 1);
        assert_eq!(parsed(&line)["point"], "in.partner.reply");
        assert_eq!(SpoolRecord::parse(&line).unwrap(), record);
    }
}

#[tokio::test]
async fn clear_point_is_emptied_in_spool_and_file() {
    let dir = temp_dir("point-erase");
    let files = temp_dir("point-erase-files");
    let spool = AuditSpool::open(AuditSpoolConfig {
        sinks: ["jsonl".to_string()].into_iter().collect(),
        ..config(&dir)
    })
    .unwrap();
    let clear = AuditEvent {
        redaction_off: true,
        ..point_event(1)
    };
    let sender = spool.sender();
    sender.append(clear.clone());
    sender.barrier().await.unwrap();
    let erased = sender
        .erase_clear_of(Arc::new([clear.instance_id.clone()].into_iter().collect()))
        .await
        .unwrap();
    assert_eq!(erased.records, 1);
    let read = spool
        .reader(0)
        .next_batch(10, spool.durable_through(), usize::MAX)
        .unwrap();
    let point = read[0].event.point.as_deref().unwrap();
    assert_eq!(point.name, "in.partner.reply");
    assert_eq!(point.key, None);
    assert!(point.fields.is_empty());

    let store = JsonlFileStore::open(AuditFilesConfig::new(&files), SPOOL).unwrap();
    store
        .ship(
            SPOOL,
            &[SpoolRecord {
                n: 1,
                reference: None,
                event: clear,
            }],
        )
        .await
        .unwrap();
    let file = store.open_file().unwrap();
    assert_eq!(
        store.erase_clear(&ClearFilter::default()).unwrap().records,
        1
    );
    let line = parsed(std::fs::read_to_string(file).unwrap().trim_end());
    assert_eq!(line["clearErased"], true);
    assert_eq!(line["point"], "in.partner.reply");
    assert_eq!(line["fields"], serde_json::json!({}));
    assert!(line.get("key").is_none(), "{line}");
    spool.shutdown().unwrap();
    let _ = std::fs::remove_dir_all(dir);
    let _ = std::fs::remove_dir_all(files);
}

/// A record whose line is a little over `bytes` long.
fn sized(seq: u32, bytes: usize) -> AuditEvent {
    AuditEvent {
        payload_json: "x".repeat(bytes),
        ..event("jsonl", seq)
    }
}

#[tokio::test]
async fn batch_stops_at_its_bytes() {
    let dir = temp_dir("batch-bytes");
    let spool = AuditSpool::open(config(&dir)).unwrap();
    let sender = spool.sender();
    for seq in 1..=5 {
        sender.append(sized(seq, 1000));
    }
    sender.barrier().await.unwrap();
    let upto = spool.durable_through();
    let line = SpoolRecord {
        n: 1,
        reference: None,
        event: sized(1, 1000),
    }
    .to_line(spool.spool_id())
    .len();
    let seqs = |batch: Vec<SpoolRecord>| batch.iter().map(|r| r.event.seq).collect::<Vec<_>>();

    let mut reader = spool.reader(0);
    // Exactly two lines fit; the third would pass the bound.
    let first = reader.next_batch(10, upto, 2 * line).unwrap();
    assert_eq!(seqs(first), vec![1, 2]);
    let second = reader.next_batch(10, upto, 2 * line - 1).unwrap();
    assert_eq!(seqs(second), vec![3]);
    // The first record is taken whatever its size.
    let third = reader.next_batch(10, upto, 1).unwrap();
    assert_eq!(seqs(third), vec![4]);
    let rest = reader.next_batch(10, upto, usize::MAX).unwrap();
    assert_eq!(seqs(rest), vec![5]);
    spool.shutdown().unwrap();
    let _ = std::fs::remove_dir_all(dir);
}

/// A store that records the `seq`s of each batch it is handed.
#[derive(Default)]
struct BatchStore {
    batches: Mutex<Vec<Vec<u32>>>,
}

impl AuditSink for BatchStore {
    fn name(&self) -> &str {
        "jsonl"
    }
    fn ship<'a>(
        &'a self,
        _spool_id: &'a str,
        records: &'a [SpoolRecord],
    ) -> BoxFuture<'a, Result<(), Diagnostic>> {
        self.batches
            .lock()
            .unwrap()
            .push(records.iter().map(|r| r.event.seq).collect());
        Box::pin(async { Ok(()) })
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_large_record_ships_alone() {
    let dir = temp_dir("batch-large");
    let spool = AuditSpool::open(config(&dir)).unwrap();
    let sender = spool.sender();
    sender.append(event("jsonl", 1));
    sender.append(sized(2, AUDIT_BATCH_MAX_BYTES + 1));
    sender.append(event("jsonl", 3));
    sender.barrier().await.unwrap();
    // With a linger, so that the second read of a batch keeps to the bound too.
    let store = Arc::new(BatchStore::default());
    let shipper = spawn_audit_shipper(
        &tokio::runtime::Handle::current(),
        &spool,
        store.clone(),
        ShipperConfig {
            batch_linger: Duration::from_millis(20),
            ..ShipperConfig::default()
        },
    );
    shipper
        .ship_through(3, Duration::from_secs(10))
        .await
        .unwrap();
    assert_eq!(
        *store.batches.lock().unwrap(),
        vec![vec![1], vec![2], vec![3]]
    );
    shipper.shutdown(Duration::from_secs(1)).await;
    spool.shutdown().unwrap();
    let _ = std::fs::remove_dir_all(dir);
}
