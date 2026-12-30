//! The `.srl` rule-language files of a schema folder travel with the deployment package: a
//! codec manifest may name them, so dropping them would leave the codec without its rules.
//! The loader carries them as bytes; it neither parses them nor counts them as schemas.

use std::path::Path;

use sutra_loader::{assemble_dir, read_archive_file, LoadedArchive, PackageOptions};

const PACKAGE_YAML: &str = "labels:\n  module: \"solo\"\n  tenant: \"default\"\n  \
                            version: \"1.0.0\"\nentryProcesses:\n  - \"solo\"\n";

const PROCESS: &str = r#"<?xml version="1.0" encoding="UTF-8"?>
<bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL"
                  xmlns:q="urn:sutra:q:1.0"
                  targetNamespace="urn:sutra:module:solo:1.0.0">
  <bpmn:process id="solo" isExecutable="true">
    <bpmn:startEvent id="Start"/>
    <bpmn:sequenceFlow id="f1" sourceRef="Start" targetRef="End"/>
    <bpmn:endEvent id="End"/>
  </bpmn:process>
</bpmn:definitions>
"#;

const XSD: &str = r#"<?xml version="1.0" encoding="UTF-8"?>
<xs:schema xmlns:xs="http://www.w3.org/2001/XMLSchema">
  <xs:element name="note" type="xs:string"/>
</xs:schema>
"#;

const CONTENT_RULES: &str = "// content rules\n";
const REQUEST_RULES: &str = "// request rules\n";

fn write(root: &Path, rel: &str, content: &str) {
    let path = root.join(rel);
    std::fs::create_dir_all(path.parent().unwrap()).unwrap();
    std::fs::write(path, content).unwrap();
}

fn package(root: &Path) {
    write(root, "package.yaml", PACKAGE_YAML);
    write(root, "bpmn/solo.bpmn", PROCESS);
    write(
        root,
        "schemas/acme-format/codec-manifest.yaml",
        "schemaKind: xsd\nformats: [xml]\n",
    );
    write(root, "schemas/acme-format/a.xsd", XSD);
    write(root, "schemas/acme-format/content.srl", CONTENT_RULES);
    write(root, "schemas/acme-format/requests/b.srl", REQUEST_RULES);
}

fn seal(root: &Path, out: &Path) -> LoadedArchive {
    let outcome = assemble_dir(root, out, &PackageOptions::default()).expect("the package seals");
    read_archive_file(&outcome.archives[0].file_path).expect("round-trips")
}

#[test]
fn schema_folder_carries_rule_files() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("pkg");
    package(&root);

    let deployment = seal(&root, &dir.path().join("out")).deployment;

    let content = |sub: &str| deployment.schema_files.get(sub).map(|a| a.content.as_str());
    assert_eq!(content("acme-format/content.srl"), Some(CONTENT_RULES));
    assert_eq!(content("acme-format/requests/b.srl"), Some(REQUEST_RULES));
    let schemas: Vec<&str> = deployment.codecs["acme-format"]
        .iter()
        .map(|a| a.content.as_str())
        .collect();
    assert_eq!(schemas, [XSD], "rule files are not schemas");
}

#[test]
fn loose_rule_file_under_schemas_is_not_carried() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("pkg");
    package(&root);
    write(&root, "schemas/loose.srl", CONTENT_RULES);

    let deployment = seal(&root, &dir.path().join("out")).deployment;

    assert!(!deployment.schema_files.contains_key("loose.srl"));
}

#[test]
fn rule_file_in_a_schema_folder_changes_the_seal() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("pkg");
    package(&root);
    let before = seal(&root, &dir.path().join("out-1")).deployment.id;

    write(
        &root,
        "schemas/acme-format/content.srl",
        "// content rulez\n",
    );
    let after = seal(&root, &dir.path().join("out-2")).deployment.id;

    assert_ne!(before, after);
}
