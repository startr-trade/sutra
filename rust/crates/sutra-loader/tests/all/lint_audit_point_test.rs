//! The key and field expressions of an audit point are parse-checked with the package, which is
//! the check a deploy runs.

use std::path::Path;

use sutra_loader::{lint_dir, LintSeverity};

fn write(root: &Path, rel: &str, content: &str) {
    let path = root.join(rel);
    std::fs::create_dir_all(path.parent().unwrap()).unwrap();
    std::fs::write(path, content).unwrap();
}

/// A package whose end event declares an audit point with `key` and one field.
fn build(root: &Path, key: &str, expression: &str) {
    write(
        root,
        "package.yaml",
        "labels:\n  \"tenant\": \"t1\"\n  \"module\": \"demo\"\n  \"version\": \"1.0.0\"\nengine:\n  minContract: 1\n",
    );
    write(
        root,
        "bpmn/flow.bpmn",
        &format!(
            r#"<?xml version="1.0"?>
<bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL"
                  xmlns:q="urn:sutra:q:1.0" targetNamespace="urn:sutra:module:demo:1.0.0">
  <bpmn:process id="p1">
    <bpmn:extensionElements><q:audit/></bpmn:extensionElements>
    <bpmn:startEvent id="S"><bpmn:outgoing>f1</bpmn:outgoing></bpmn:startEvent>
    <bpmn:endEvent id="E">
      <bpmn:extensionElements>
        <q:audit point="done" key="{key}"><q:field name="status" expression="{expression}"/></q:audit>
      </bpmn:extensionElements>
      <bpmn:incoming>f1</bpmn:incoming>
    </bpmn:endEvent>
    <bpmn:sequenceFlow id="f1" sourceRef="S" targetRef="E"/>
  </bpmn:process>
</bpmn:definitions>
"#
        ),
    );
}

/// The parse errors of the package in `root`.
fn refusals(root: &Path) -> Vec<String> {
    lint_dir(root)
        .diagnostics
        .into_iter()
        .filter(|d| d.severity == LintSeverity::Error && d.message.contains("does not parse"))
        .map(|d| d.message)
        .collect()
}

#[test]
fn a_point_expression_that_does_not_parse_is_refused() {
    let dir = tempfile::tempdir().unwrap();
    build(dir.path(), "order.ref", "reply.status");
    assert_eq!(refusals(dir.path()), Vec::<String>::new());

    build(dir.path(), "order.ref +", "reply.status");
    let found = refusals(dir.path());
    assert_eq!(found.len(), 1, "{found:?}");
    assert!(
        found[0].contains("process 'p1' node 'E' audit point 'done' key does not parse"),
        "{found:?}"
    );

    build(dir.path(), "order.ref", "reply.status +");
    let found = refusals(dir.path());
    assert_eq!(found.len(), 1, "{found:?}");
    assert!(
        found[0].contains("process 'p1' node 'E' audit point 'done' field 'status' does not parse"),
        "{found:?}"
    );
}
