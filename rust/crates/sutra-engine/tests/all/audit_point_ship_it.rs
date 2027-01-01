//! Named audit points from the spool to the SQL store, at the largest message text a record can
//! carry: the shipper's batches are bounded by bytes, so hundreds of such records ship.

use std::sync::Arc;
use std::time::Duration;

use sutra_channels::audit_spool::{AuditSpool, AuditSpoolConfig};
use sutra_channels::{AuditEvent, AuditPoint, ShipperConfig};
use sutra_engine::audit_sinks::SqlAuditStore;
use uuid::Uuid;

use crate::audit_faults_it::{databases, LIVE};

/// The most `sutra.audit.message-text-max-bytes` allows.
const TEXT_BYTES: usize = 4 * 1024 * 1024;
const RECORDS: u32 = 300;

#[tokio::test(flavor = "multi_thread")]
#[ignore = "docker"]
async fn largest_message_texts_ship() {
    let db = databases().await;
    // On disk: the records are more than a gigabyte.
    let dir = std::path::Path::new(env!("CARGO_TARGET_TMPDIR"))
        .join(format!("largest-texts-{}", Uuid::new_v4()));
    let spool = AuditSpool::open(AuditSpoolConfig {
        dir: dir.clone(),
        sinks: ["sql".to_string()].into_iter().collect(),
        sync_timeout: Duration::from_secs(120),
        ..AuditSpoolConfig::default()
    })
    .expect("spool");
    let instance = Uuid::new_v4().to_string();
    let text = "x".repeat(TEXT_BYTES);
    let sender = spool.sender();
    for seq in 1..=RECORDS {
        sender.append(AuditEvent {
            sink: "sql".into(),
            deployment_id: LIVE.into(),
            instance_id: instance.clone(),
            seq,
            at: "2026-07-19T12:00:00Z".into(),
            event_type: "POINT".into(),
            node_id: Some("LogReply".into()),
            payload_json: "{}".into(),
            correlation: [("orderRef".to_string(), "R-1".to_string())].into(),
            point: Some(Box::new(AuditPoint {
                name: "in.partner.reply".into(),
                key: Some(format!("A-{seq}")),
                fields: [("message".to_string(), text.clone().into())].into(),
            })),
            trace_id: Some("4bf92f3577b34da6a3ce929d0e0e4736".into()),
            ..Default::default()
        });
        // Waited for in turns, so the queue does not hold every text at once.
        if seq % 16 == 0 {
            sender.barrier().await.expect("sync");
        }
    }
    sender.barrier().await.expect("sync");
    let shipper = sutra_channels::spawn_audit_shipper(
        &tokio::runtime::Handle::current(),
        &spool,
        Arc::new(SqlAuditStore::new(db.audit_identity())),
        ShipperConfig::default(),
    );
    shipper
        .ship_through(u64::from(RECORDS), Duration::from_secs(600))
        .await
        .expect("shipped");

    let filled: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM audit_event \
          WHERE point = 'in.partner.reply' AND point_key = 'A-' || seq \
            AND octet_length(fields_json ->> 'message') = $1 \
            AND correlation_json ->> 'orderRef' = 'R-1' \
            AND trace_id = '4bf92f3577b34da6a3ce929d0e0e4736'",
    )
    .bind(TEXT_BYTES as i32)
    .fetch_one(&db.audit)
    .await
    .expect("rows");
    assert_eq!(filled, i64::from(RECORDS));

    shipper.shutdown(Duration::from_secs(30)).await;
    spool.shutdown().expect("shutdown");
    let _ = std::fs::remove_dir_all(&dir);
}
