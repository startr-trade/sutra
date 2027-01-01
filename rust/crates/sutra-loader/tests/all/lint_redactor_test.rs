//! `SUTRA.LINT.REDACTOR.NOT_DECLARED`: a package names a redactor that declares no class of
//! content. The redactor still masks what it locates; the warning says that nothing describes what
//! that is. A package's own redactor templates always declare a class.

use std::path::Path;

use sutra_executor::Variables;
use sutra_feel::FeelValue;
use sutra_loader::{lint_dir, LintSeverity};
use sutra_redactor_spi::{ContentRedactor, RedactionLocator, RedactorEntry};

const CODE: &str = "SUTRA.LINT.REDACTOR.NOT_DECLARED";

/// A linked redactor written without `classes()`.
struct SilentRedactor;

impl ContentRedactor for SilentRedactor {
    fn name(&self) -> &str {
        "lint-silent"
    }

    fn locate(&self, _: &FeelValue, _: &Variables) -> Result<Vec<RedactionLocator>, String> {
        Ok(Vec::new())
    }
}

inventory::submit! {
    RedactorEntry { name: "lint-silent", make: || Box::new(SilentRedactor) }
}

fn write(root: &Path, rel: &str, content: &str) {
    let path = root.join(rel);
    std::fs::create_dir_all(path.parent().unwrap()).unwrap();
    std::fs::write(path, content).unwrap();
}

/// A package whose start event masks its message with `reference`.
fn build(root: &Path, reference: &str) {
    write(
        root,
        "package.yaml",
        "labels:\n  \"tenant\": \"t1\"\n  \"module\": \"demo\"\n  \"version\": \"1.0.0\"\nengine:\n  minContract: 1\n",
    );
    write(
        root,
        "channels.yaml",
        "channels:\n  - name: ch\n    transport: http\n    bind: \"POST /channels/ch\"\n    codec: \"urn:sutra:codec:json\"\n",
    );
    write(
        root,
        "bpmn/flow.bpmn",
        &format!(
            r#"<?xml version="1.0"?>
<bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL"
                  xmlns:q="urn:sutra:q:1.0" targetNamespace="urn:sutra:module:demo:1.0.0">
  <bpmn:process id="p1">
    <bpmn:startEvent id="S">
      <bpmn:extensionElements>
        <q:source channel="ch" name="payload">
          <q:redactors><q:redactor ref="{reference}"/></q:redactors>
        </q:source>
      </bpmn:extensionElements>
      <bpmn:outgoing>f1</bpmn:outgoing>
    </bpmn:startEvent>
    <bpmn:endEvent id="E"><bpmn:incoming>f1</bpmn:incoming></bpmn:endEvent>
    <bpmn:sequenceFlow id="f1" sourceRef="S" targetRef="E"/>
  </bpmn:process>
</bpmn:definitions>
"#
        ),
    );
}

/// The `NOT_DECLARED` findings of the package in `root`.
fn findings(root: &Path) -> Vec<(LintSeverity, String)> {
    lint_dir(root)
        .diagnostics
        .into_iter()
        .filter(|d| d.code == CODE)
        .map(|d| (d.severity, d.message))
        .collect()
}

#[test]
fn a_redactor_that_declares_nothing_is_warned_about() {
    let dir = tempfile::tempdir().unwrap();
    build(dir.path(), "lint-silent");
    let found = findings(dir.path());
    assert_eq!(found.len(), 1, "{found:?}");
    assert_eq!(found[0].0, LintSeverity::Warning, "{found:?}");
    assert!(found[0].1.contains("lint-silent"), "{found:?}");

    // The package's own template of that name is the one the deployment resolves, and it declares.
    write(dir.path(), "redactors/lint-silent.hbs", "/card\n");
    assert!(findings(dir.path()).is_empty());
}
