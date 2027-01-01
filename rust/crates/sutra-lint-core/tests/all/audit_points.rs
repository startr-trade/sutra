//! The audit report's findings about declared audit points.

use std::collections::BTreeMap;

use sutra_lint_core::audit::{
    audit_report, AuditFinding, LINT_AUDIT_PAYLOAD_IN_FILE_STORE, LINT_AUDIT_POINT_MASKED,
    LINT_AUDIT_POINT_NOT_RECORDED,
};
use sutra_loader::ManifestAudit;

/// A one-process package: `process_audit` on the process and `point` on its service task.
fn findings(
    process_audit: &str,
    point: &str,
    manifest: Option<&ManifestAudit>,
    code: &str,
) -> Vec<AuditFinding> {
    let xml = format!(
        r#"<?xml version="1.0"?>
<bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL"
                  xmlns:q="urn:sutra:q:1.0" targetNamespace="urn:sutra:module:demo:1.0.0">
  <bpmn:process id="p1">
    <bpmn:extensionElements>
      <q:variables><q:variable name="secret" sensitive="true"/></q:variables>
      {process_audit}
    </bpmn:extensionElements>
    <bpmn:startEvent id="S"><bpmn:outgoing>f1</bpmn:outgoing></bpmn:startEvent>
    <bpmn:serviceTask id="T" implementation="${{noop}}">
      <bpmn:extensionElements>{point}</bpmn:extensionElements>
      <bpmn:incoming>f1</bpmn:incoming><bpmn:outgoing>f2</bpmn:outgoing>
    </bpmn:serviceTask>
    <bpmn:endEvent id="E"><bpmn:incoming>f2</bpmn:incoming></bpmn:endEvent>
    <bpmn:sequenceFlow id="f1" sourceRef="S" targetRef="T"/>
    <bpmn:sequenceFlow id="f2" sourceRef="T" targetRef="E"/>
  </bpmn:process>
</bpmn:definitions>
"#
    );
    let bpmn = BTreeMap::from([("bpmn/flow.bpmn".to_string(), xml)]);
    let report = audit_report(&bpmn, manifest, &BTreeMap::new());
    assert_eq!(report.processes.len(), 1, "{:?}", report.findings);
    report
        .findings
        .into_iter()
        .filter(|f| f.code == code)
        .collect()
}

#[test]
fn point_not_recorded_warns() {
    let point = r#"<q:audit point="seen"/>"#;
    let code = LINT_AUDIT_POINT_NOT_RECORDED;
    for recorded in [r#"<q:audit/>"#, r#"<q:audit events="all"/>"#] {
        assert_eq!(findings(recorded, point, None, code), vec![], "{recorded}");
    }
    for (process_audit, node_audit) in [
        (r#"<q:audit events="instance"/>"#, point),
        (r#"<q:audit capture="none"/>"#, point),
        ("", point),
        (r#"<q:audit/>"#, r#"<q:audit point="seen" capture="none"/>"#),
    ] {
        let found = findings(process_audit, node_audit, None, code);
        assert_eq!(found.len(), 1, "{process_audit} {node_audit}: {found:?}");
        assert!(
            found[0].message.contains("node 'T' audit point 'seen'"),
            "{found:?}"
        );
    }
}

#[test]
fn point_masked_warns() {
    let code = LINT_AUDIT_POINT_MASKED;
    let clear =
        r#"<q:audit point="seen" key="ref"><q:field name="a" expression="status"/></q:audit>"#;
    assert_eq!(findings("<q:audit/>", clear, None, code), vec![]);

    let read = r#"<q:audit point="seen" key="secret.id"><q:field name="a" expression="secret"/></q:audit>"#;
    let found = findings("<q:audit/>", read, None, code);
    assert_eq!(found.len(), 2, "{found:?}");
    assert!(
        found[0]
            .message
            .contains("key reads sensitive variable 'secret'"),
        "{found:?}"
    );
    assert!(
        found[1]
            .message
            .contains("field 'a' reads sensitive variable 'secret'"),
        "{found:?}"
    );
}

#[test]
fn point_message_field_into_the_file_store_warns() {
    let point = r#"<q:audit point="seen"><q:field name="message" expression="body"/></q:audit>"#;
    let code = LINT_AUDIT_PAYLOAD_IN_FILE_STORE;
    let file_store = ManifestAudit {
        sink: Some("jsonl".to_string()),
        ..ManifestAudit::default()
    };
    let found = findings("<q:audit/>", point, Some(&file_store), code);
    assert_eq!(found.len(), 1, "{found:?}");

    assert_eq!(findings("<q:audit/>", point, None, code), vec![]);
    let unrecorded = r#"<q:audit events="instance"/>"#;
    assert_eq!(findings(unrecorded, point, Some(&file_store), code), vec![]);
}
