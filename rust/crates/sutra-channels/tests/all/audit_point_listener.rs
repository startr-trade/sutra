//! What the audit listener emits for a token leaving a node, with and without a named point.

use std::collections::BTreeMap;

use sutra_channels::{AuditEvent, AuditListener, AuditSpool};
use sutra_executor::listener::{ClearAudit, ExecutionListener, TokenEvent};
use sutra_executor::{AuditPointRecord, ClearPoint, DeploymentId};

use crate::audit_spool::{config, temp_dir};

fn token() -> TokenEvent {
    TokenEvent {
        deployment: DeploymentId::of("dep-000000000000000000000001").unwrap(),
        labels: BTreeMap::new(),
        instance_id: "i-1".into(),
        node_id: "LogReply".into(),
        node_type: "serviceTask".into(),
        audit_sink: Some("jsonl".into()),
        payload_json: None,
        correlation: BTreeMap::new(),
        masked: Vec::new(),
        clear: None,
        point: None,
        trace_id: None,
    }
}

async fn emitted(event: &TokenEvent) -> AuditEvent {
    let dir = temp_dir("audit-point-listener");
    let spool = AuditSpool::open(config(&dir)).unwrap();
    AuditListener::new(spool.sender(), || "t".to_string()).on_token_left(event);
    spool.sender().barrier().await.unwrap();
    let mut read = spool
        .reader(0)
        .next_batch(10, spool.durable_through(), usize::MAX)
        .unwrap();
    assert_eq!(read.len(), 1);
    spool.shutdown().unwrap();
    let _ = std::fs::remove_dir_all(dir);
    read.remove(0).event
}

fn fields(value: &str) -> BTreeMap<String, serde_json::Value> {
    [("secret".to_string(), serde_json::json!(value))].into()
}

#[tokio::test]
async fn a_node_without_a_point_keeps_node_left() {
    let got = emitted(&token()).await;
    assert_eq!(got.event_type, "NODE_LEFT");
    assert_eq!(got.point, None);
    assert_eq!(got.trace_id, None);
    assert_eq!(got.diagnostic_code, None);
    assert_eq!(got.payload_json, "{}");
}

#[tokio::test]
async fn a_point_takes_the_place_of_node_left() {
    let mut event = token();
    event.trace_id = Some("t-1".into());
    event.point = Some(Box::new(AuditPointRecord {
        name: "in.reply".into(),
        key: Some("A-17".into()),
        fields: fields("v"),
        faults: [("status".to_string(), "failed")].into(),
        ..Default::default()
    }));
    let got = emitted(&event).await;
    assert_eq!(got.event_type, "POINT");
    assert_eq!(got.node_id.as_deref(), Some("LogReply"));
    let point = got.point.expect("a point");
    assert_eq!(point.name, "in.reply");
    assert_eq!(point.key.as_deref(), Some("A-17"));
    assert_eq!(point.fields, fields("v"));
    assert_eq!(got.trace_id.as_deref(), Some("t-1"));
    assert_eq!(
        got.diagnostic_code.as_deref(),
        Some("SUTRA.AUDIT.POINT.FIELD_FAILED")
    );
    assert_eq!(
        got.diagnostic_json.as_deref(),
        Some(r#"{"fields":{"status":"failed"}}"#)
    );
}

#[tokio::test]
async fn point_is_clear_in_a_window_and_marked() {
    let mut event = token();
    event.clear = Some(Box::new(ClearAudit::default()));
    event.point = Some(Box::new(AuditPointRecord {
        name: "in.reply".into(),
        key: Some("[REDACTED]".into()),
        fields: fields("[REDACTED]"),
        clear: Some(ClearPoint {
            key: Some("S-1".into()),
            fields: fields("S-1"),
        }),
        ..Default::default()
    }));
    let got = emitted(&event).await;
    assert!(got.redaction_off);
    let point = got.point.expect("a point");
    assert_eq!(point.key.as_deref(), Some("S-1"));
    assert_eq!(point.fields, fields("S-1"));
}
