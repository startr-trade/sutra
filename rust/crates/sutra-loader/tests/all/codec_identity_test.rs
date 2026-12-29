//! The package check judges a schema bundle by the bundle's own codec, under every reference its
//! manifest gives it.

use std::path::Path;
use std::sync::Arc;

use sutra_codec_schema::bundle::{BundleCodecKind, BundleError, BundleFactory, BundleSource};
use sutra_codec_spi::shape::{SchemaShape, ShapeFieldType};
use sutra_codec_spi::{
    AttributeKind, AttributeSpec, BuiltinCodec, CodecValue, DecodeResult, PayloadCodec,
};
use sutra_loader::error::codes;
use sutra_loader::{lint_dir, LintReport, LintSeverity};

/// One message type, `Created { Id }`, reporting one attribute, `direction`.
struct OrderCodec;

impl PayloadCodec for OrderCodec {
    fn name(&self) -> &str {
        "identity-order"
    }
    fn accepted_content_types(&self) -> Vec<String> {
        vec!["application/xml".to_string()]
    }
    fn decode(&self, body: &[u8], _: Option<&str>) -> DecodeResult {
        DecodeResult::ok(CodecValue::Bytes(body.to_vec()), "application/xml")
    }
    fn encode(&self, _: &CodecValue, _: Option<&str>) -> Result<Vec<u8>, String> {
        Ok(Vec::new())
    }
    fn declared_message_types(&self) -> Vec<String> {
        vec!["Created".to_string()]
    }
    fn declared_attributes(&self, _: Option<&str>) -> Vec<AttributeSpec> {
        vec![AttributeSpec {
            key: "direction".to_string(),
            kind: AttributeKind::Text,
            domain: Vec::new(),
            required: true,
        }]
    }
    fn shape_of(&self, _: Option<&str>) -> Option<SchemaShape> {
        Some(SchemaShape::default().path("Id", ShapeFieldType::String))
    }
}

/// A built-in of this test binary, with message types no bundle here declares.
struct LegacyCodec;

impl PayloadCodec for LegacyCodec {
    fn name(&self) -> &str {
        "identity-builtin"
    }
    fn accepted_content_types(&self) -> Vec<String> {
        vec!["application/xml".to_string()]
    }
    fn decode(&self, body: &[u8], _: Option<&str>) -> DecodeResult {
        DecodeResult::ok(CodecValue::Bytes(body.to_vec()), "application/xml")
    }
    fn encode(&self, _: &CodecValue, _: Option<&str>) -> Result<Vec<u8>, String> {
        Ok(Vec::new())
    }
    fn declared_message_types(&self) -> Vec<String> {
        vec!["Legacy".to_string()]
    }
}

inventory::submit! {
    BuiltinCodec { name: "identity-builtin", make: || Arc::new(LegacyCodec) }
}

fn build_order(_: &BundleSource<'_>) -> Result<BundleFactory, BundleError> {
    Ok(Arc::new(|| Arc::new(OrderCodec) as Arc<dyn PayloadCodec>))
}

fn build_broken(_: &BundleSource<'_>) -> Result<BundleFactory, BundleError> {
    Err(BundleError::manifest("the edition map is missing"))
}

inventory::submit! {
    BundleCodecKind { kind: "identity-order", build: build_order }
}

inventory::submit! {
    BundleCodecKind { kind: "identity-broken", build: build_broken }
}

const PACKAGE_YAML: &str = "labels:\n  \"tenant\": \"t1\"\n  \"module\": \"demo\"\n  \"version\": \"1.0.0\"\nengine:\n  minContract: 1\n";
const URN: &str = "urn:acme:codec:orders";

fn write(root: &Path, rel: &str, content: &str) {
    let path = root.join(rel);
    std::fs::create_dir_all(path.parent().unwrap()).unwrap();
    std::fs::write(path, content).unwrap();
}

/// A package with one channel bound to `codec`, one process and one `schemas/orders` manifest.
fn package(codec: &str, manifest: &str, process: &str) -> tempfile::TempDir {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    write(root, "package.yaml", PACKAGE_YAML);
    write(
        root,
        "channels.yaml",
        &format!(
            "channels:\n  - name: in\n    transport: http\n    bind: \"POST /channels/in\"\n    codec: \"{codec}\"\n"
        ),
    );
    write(root, "schemas/orders/codec-manifest.yaml", manifest);
    write(root, "bpmn/flow.bpmn", process);
    dir
}

fn manifest(kind: &str) -> String {
    format!("schemaKind: {kind}\nurn: \"{URN}\"\n")
}

fn definitions(body: &str) -> String {
    format!(
        r#"<?xml version="1.0"?>
<bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL"
                  xmlns:q="urn:sutra:q:1.0" targetNamespace="urn:sutra:module:demo:1.0.0">
  <bpmn:process id="orders">
{body}
  </bpmn:process>
</bpmn:definitions>
"#
    )
}

fn subscriber(source_attrs: &str) -> String {
    definitions(&format!(
        r#"    <bpmn:startEvent id="S">
      <bpmn:extensionElements><q:source channel="in"{source_attrs}/></bpmn:extensionElements>
      <bpmn:outgoing>f</bpmn:outgoing>
    </bpmn:startEvent>
    <bpmn:endEvent id="E"><bpmn:incoming>f</bpmn:incoming></bpmn:endEvent>
    <bpmn:sequenceFlow id="f" sourceRef="S" targetRef="E"/>"#
    ))
}

fn plain() -> String {
    subscriber(r#" messageTypeValue="Created" dedupKey="body.Id""#)
}

fn errors(report: &LintReport) -> Vec<String> {
    report.errors().map(|d| d.code.clone()).collect()
}

fn with_code<'a>(report: &'a LintReport, code: &str) -> Vec<&'a str> {
    report
        .diagnostics
        .iter()
        .filter(|d| d.code == code)
        .map(|d| d.message.as_str())
        .collect()
}

#[test]
fn types_attributes_and_shapes_come_from_the_bundle() {
    let manifest = manifest("identity-order");
    let good = lint_dir(package(URN, &manifest, &plain()).path());
    assert!(!good.has_errors(), "{:?}", good.diagnostics);

    for (attrs, code) in [
        (
            r#" messageTypeValue="Cancelled" dedupKey="body.Id""#,
            codes::CONFIG_BPMN_MESSAGE_TYPE_UNKNOWN,
        ),
        (
            r#" messageTypeValue="Created" dedupKey="body.Id" filterExpression="attr.colour = &quot;red&quot;""#,
            codes::CONFIG_BPMN_SELECT_ATTRIBUTE_UNKNOWN,
        ),
        (
            r#" messageTypeValue="Created" dedupKey="body.Nope""#,
            codes::CONFIG_BPMN_PATH_UNKNOWN_FIELD,
        ),
    ] {
        let report = lint_dir(package(URN, &manifest, &subscriber(attrs)).path());
        assert!(
            errors(&report).iter().any(|c| c == code),
            "{code}: {:?}",
            report.diagnostics
        );
    }

    // The folder's own reference, bare or in full, reaches the same codec.
    for codec in ["orders", "urn:sutra:codec:orders"] {
        let report = lint_dir(package(codec, &manifest, &plain()).path());
        assert!(!report.has_errors(), "{codec}: {:?}", report.diagnostics);
    }
}

#[test]
fn an_unserved_kind_says_why() {
    let report = lint_dir(package(URN, &manifest("nobody-serves-this"), &plain()).path());
    let found = with_code(&report, codes::INBOUND_CODEC_NOT_FOUND);
    assert_eq!(found.len(), 1, "{:?}", report.diagnostics);
    assert!(
        found[0].contains(
            "schemas/orders declares kind 'nobody-serves-this', which this build does not serve"
        ),
        "{}",
        found[0]
    );
}

#[test]
fn a_bundle_that_does_not_build_is_one_error() {
    let report = lint_dir(package(URN, &manifest("identity-broken"), &plain()).path());
    assert_eq!(
        errors(&report),
        vec![codes::CONFIG_CODEC_MANIFEST_REJECTED.to_string()],
        "{:?}",
        report.diagnostics
    );
}

#[test]
fn a_retired_folder_is_refused() {
    let manifest = "schemaKind: identity-order\naliases: [\"urn:sutra:codec:old\"]\n";
    let dir = package("urn:sutra:codec:orders", manifest, &plain());
    write(
        dir.path(),
        "schemas/old/old.xsd",
        r#"<xs:schema xmlns:xs="http://www.w3.org/2001/XMLSchema"><xs:element name="A" type="xs:string"/></xs:schema>"#,
    );
    let report = lint_dir(dir.path());
    assert_eq!(
        with_code(&report, codes::CONFIG_CODEC_RETIRED_FOLDER).len(),
        1,
        "{:?}",
        report.diagnostics
    );
}

/// A process that names a codec on a `q:decode`, a `q:send` and a `q:reply`.
fn every_codec_site([decode, send, reply]: [&str; 3]) -> String {
    definitions(&format!(
        r#"    <bpmn:startEvent id="S">
      <bpmn:extensionElements><q:source channel="in" messageTypeValue="Created" dedupKey="body.Id"/></bpmn:extensionElements>
      <bpmn:outgoing>f1</bpmn:outgoing>
    </bpmn:startEvent>
    <bpmn:serviceTask id="Parse">
      <bpmn:extensionElements><q:decode name="doc" expression="body.Id" codec="{decode}"/></bpmn:extensionElements>
      <bpmn:incoming>f1</bpmn:incoming><bpmn:outgoing>f2</bpmn:outgoing>
    </bpmn:serviceTask>
    <bpmn:sendTask id="Send">
      <bpmn:extensionElements><q:send destination="http://example.invalid/x" contentType="application/xml" codec="{send}"/></bpmn:extensionElements>
      <bpmn:incoming>f2</bpmn:incoming><bpmn:outgoing>f3</bpmn:outgoing>
    </bpmn:sendTask>
    <bpmn:endEvent id="E">
      <bpmn:extensionElements><q:reply contentType="application/xml" codec="{reply}"/></bpmn:extensionElements>
      <bpmn:incoming>f3</bpmn:incoming>
    </bpmn:endEvent>
    <bpmn:sequenceFlow id="f1" sourceRef="S" targetRef="Parse"/>
    <bpmn:sequenceFlow id="f2" sourceRef="Parse" targetRef="Send"/>
    <bpmn:sequenceFlow id="f3" sourceRef="Send" targetRef="E"/>"#
    ))
}

#[test]
fn every_place_that_names_a_codec_is_listed() {
    let places = [
        ("via-channel", "channels.yaml"),
        ("via-send", "bpmn/flow.bpmn"),
        ("via-reply", "bpmn/flow.bpmn"),
        ("via-decode", "bpmn/flow.bpmn"),
        ("via-store", "datastores.yaml"),
    ];
    let aliases: Vec<String> = places
        .iter()
        .map(|(name, _)| format!("\"urn:sutra:codec:{name}\""))
        .collect();
    let manifest = format!(
        "schemaKind: identity-order\naliases: [{}]\n",
        aliases.join(", ")
    );
    let process = every_codec_site([
        "urn:sutra:codec:via-decode",
        "urn:sutra:codec:via-send",
        "urn:sutra:codec:via-reply",
    ]);
    let dir = package("urn:sutra:codec:via-channel", &manifest, &process);
    write(
        dir.path(),
        "datastores.yaml",
        "datastores:\n  - name: accounts\n    type: sql\n    structure:\n      schema: urn:sutra:codec:via-store\n      type: Created\n    sql:\n      url-ref: env:ACCOUNTS_DB_URL\n      migrations: migrations/accounts\n",
    );
    let report = lint_dir(dir.path());
    let warnings = with_code(&report, codes::CONFIG_CODEC_DEPRECATED_REFERENCE);
    assert_eq!(warnings.len(), places.len(), "{:?}", report.diagnostics);
    for (name, file) in places {
        let alias = format!("'urn:sutra:codec:{name}'");
        assert!(
            warnings.iter().any(|m| m.contains(&alias)
                && m.contains("write 'urn:sutra:codec:orders'")
                && m.contains(file)),
            "{name} in {file}: {warnings:?}"
        );
    }
}

#[test]
fn an_alias_of_another_namespace_is_reported_as_written() {
    let manifest = format!(
        "{}aliases: [\"urn:other:codec:orders\"]\n",
        manifest("identity-order")
    );
    let report = lint_dir(package("urn:other:codec:orders", &manifest, &plain()).path());
    assert!(!report.has_errors(), "{:?}", report.diagnostics);
    let warnings = with_code(&report, codes::CONFIG_CODEC_DEPRECATED_REFERENCE);
    assert_eq!(warnings.len(), 1, "{:?}", report.diagnostics);
    assert!(
        warnings[0].contains("'urn:other:codec:orders'"),
        "{}",
        warnings[0]
    );
}

#[test]
fn a_package_without_the_keys_has_the_same_findings() {
    let report = lint_dir(
        package(
            "urn:sutra:codec:orders",
            "schemaKind: identity-order\n",
            &plain(),
        )
        .path(),
    );
    assert!(!report.has_errors(), "{:?}", report.diagnostics);
    assert!(with_code(&report, codes::CONFIG_CODEC_DEPRECATED_REFERENCE).is_empty());

    // A generic codec folder is referenced by its path, as before.
    let dir = package("urn:orders", "schemaKind: xsd\nformats: [xml]\n", &plain());
    write(
        dir.path(),
        "schemas/orders/orders.xsd",
        r#"<xs:schema xmlns:xs="http://www.w3.org/2001/XMLSchema"><xs:element name="Created"><xs:complexType><xs:sequence><xs:element name="Id" type="xs:string"/></xs:sequence></xs:complexType></xs:element></xs:schema>"#,
    );
    let report = lint_dir(dir.path());
    assert!(!report.has_errors(), "{:?}", report.diagnostics);
}

/// Every finding as `(is it an error, its code)`, sorted.
fn findings(report: &LintReport) -> Vec<(bool, &str)> {
    let mut found: Vec<(bool, &str)> = report
        .diagnostics
        .iter()
        .map(|d| (d.severity == LintSeverity::Error, d.code.as_str()))
        .collect();
    found.sort_unstable();
    found
}

const CREATED_XSD: &str = r#"<xs:schema xmlns:xs="http://www.w3.org/2001/XMLSchema" targetNamespace="urn:ex" xmlns="urn:ex" elementFormDefault="qualified"><xs:element name="Created"><xs:complexType><xs:sequence><xs:element name="Id" type="xs:string"/></xs:sequence></xs:complexType></xs:element></xs:schema>"#;

/// A store whose structure is `type_name` of `schema`.
fn store(schema: &str, type_name: &str) -> String {
    format!(
        "datastores:\n  - name: accounts\n    type: sql\n    structure:\n      schema: {schema}\n      type: {type_name}\n    sql:\n      url-ref: env:ACCOUNTS_DB_URL\n      migrations: migrations/accounts\n"
    )
}

#[test]
fn a_package_without_the_keys_keeps_its_findings_exactly() {
    let posture = (false, codes::CONFIG_VALIDATION_POSTURE_UNDECLARED);
    let generic = "schemaKind: xsd\nformats: [xml]\n";
    for (codec, attrs, expected) in [
        (
            "urn:orders",
            r#" messageTypeValue="Nope" dedupKey="body.Id""#,
            vec![
                posture,
                // No shape for a type the codec does not declare.
                (false, codes::CONFIG_BPMN_PATH_UNVERIFIABLE),
                (true, codes::CONFIG_BPMN_MESSAGE_TYPE_UNKNOWN),
            ],
        ),
        (
            "orders",
            r#" messageTypeValue="Created" dedupKey="body.Id""#,
            vec![posture, (true, codes::INBOUND_CODEC_NOT_FOUND)],
        ),
    ] {
        let dir = package(codec, generic, &subscriber(attrs));
        write(dir.path(), "schemas/orders/orders.xsd", CREATED_XSD);
        let report = lint_dir(dir.path());
        let mut expected = expected;
        expected.sort_unstable();
        assert_eq!(
            findings(&report),
            expected,
            "{codec}: {:?}",
            report.diagnostics
        );
    }

    // A keyless bundle is not found by its engine-form reference in `structure.schema`.
    let dir = package(
        "json",
        "schemaKind: identity-order\n",
        &subscriber(r#" dedupKey="body.Id""#),
    );
    write(
        dir.path(),
        "datastores.yaml",
        &store("urn:sutra:codec:orders", "Created"),
    );
    let report = lint_dir(dir.path());
    assert_eq!(
        with_code(&report, codes::CONFIG_DATASTORE_INVALID).len(),
        1,
        "{:?}",
        report.diagnostics
    );
    assert!(with_code(&report, codes::CONFIG_DATASTORE_DDL_UNVERIFIABLE).is_empty());
}

#[test]
fn a_structure_schema_finds_a_named_bundle_by_any_reference() {
    let manifest = format!(
        "{}aliases: [\"urn:sutra:codec:old-orders\"]\n",
        manifest("identity-order")
    );
    for reference in [
        URN,
        "urn:sutra:codec:old-orders",
        "urn:sutra:codec:orders",
        "urn:orders",
    ] {
        // With XSDs the type is looked for in them.
        let dir = package(URN, &manifest, &plain());
        write(dir.path(), "schemas/orders/orders.xsd", CREATED_XSD);
        write(dir.path(), "datastores.yaml", &store(reference, "Missing"));
        let report = lint_dir(dir.path());
        assert!(
            with_code(&report, codes::CONFIG_DATASTORE_INVALID)
                .iter()
                .any(|m| m.contains("declares neither as a type nor as a root element")),
            "{reference}: {:?}",
            report.diagnostics
        );

        // Without, the deploy refuses the store, so the check does.
        let dir = package(URN, &manifest, &plain());
        write(dir.path(), "datastores.yaml", &store(reference, "Created"));
        let report = lint_dir(dir.path());
        assert!(
            with_code(&report, codes::CONFIG_DATASTORE_INVALID)
                .iter()
                .any(|m| m.contains("has no XSD files")),
            "{reference}: {:?}",
            report.diagnostics
        );
    }
}

#[test]
fn a_bundle_with_xsds_is_not_reached_by_its_folder_path() {
    let dir = package("urn:orders", &manifest("identity-order"), &plain());
    write(dir.path(), "schemas/orders/orders.xsd", CREATED_XSD);
    let report = lint_dir(dir.path());
    let found = with_code(&report, codes::INBOUND_CODEC_NOT_FOUND);
    assert_eq!(found.len(), 1, "{:?}", report.diagnostics);
    assert!(
        found[0].contains(&format!("reference it as '{URN}'")),
        "{}",
        found[0]
    );
}

#[test]
fn a_bundle_shadows_a_builtin_by_folder_and_by_alias() {
    let by_alias = "schemaKind: identity-order\naliases: [\"urn:sutra:codec:identity-builtin\"]\n";
    let by_folder = package(
        "urn:sutra:codec:identity-builtin",
        "schemaKind: xsd\nformats: [xml]\n",
        &plain(),
    );
    std::fs::remove_dir_all(by_folder.path().join("schemas")).unwrap();
    write(
        by_folder.path(),
        "schemas/identity-builtin/codec-manifest.yaml",
        "schemaKind: identity-order\n",
    );
    let by_alias = package("urn:sutra:codec:identity-builtin", by_alias, &plain());
    for dir in [&by_folder, &by_alias] {
        // The bundle's types, not the built-in's.
        let report = lint_dir(dir.path());
        assert!(!report.has_errors(), "{:?}", report.diagnostics);
        write(
            dir.path(),
            "bpmn/flow.bpmn",
            &subscriber(r#" messageTypeValue="Legacy" dedupKey="body.Id""#),
        );
        let report = lint_dir(dir.path());
        assert!(
            errors(&report)
                .iter()
                .any(|c| c == codes::CONFIG_BPMN_MESSAGE_TYPE_UNKNOWN),
            "{:?}",
            report.diagnostics
        );
    }
}

#[test]
fn an_unreadable_or_malformed_manifest_is_one_error() {
    for (codec, manifest) in [
        ("orders", "schemaKind: [identity-order\n"),
        (URN, "schemaKind: identity-order\nurn: 7\n"),
    ] {
        let report = lint_dir(package(codec, manifest, &plain()).path());
        assert_eq!(
            errors(&report),
            vec![codes::CONFIG_CODEC_MANIFEST_REJECTED.to_string()],
            "{manifest}: {:?}",
            report.diagnostics
        );
    }
}

#[test]
fn an_unserved_kind_says_why_on_decode_send_and_reply() {
    let unserved = manifest("nobody-serves-this");
    let decoding = lint_dir(package(URN, &unserved, &every_codec_site([URN, URN, URN])).path());
    let found = with_code(&decoding, sutra_bpmn::codes::CONFIG_DECODE_CODEC_UNKNOWN);
    assert!(
        found.len() == 1 && found[0].contains("does not serve"),
        "{:?}",
        decoding.diagnostics
    );

    // The output check reads the codec stated on a templated task's `q:send` or `q:reply`.
    let task = |id: &str, from: &str, to: &str, binding: &str| {
        format!(
            r#"    <bpmn:serviceTask id="{id}" implementation="out.hbs">
      <bpmn:extensionElements>{binding}</bpmn:extensionElements>
      <bpmn:incoming>{from}</bpmn:incoming><bpmn:outgoing>{to}</bpmn:outgoing>
    </bpmn:serviceTask>"#
        )
    };
    let send = format!(
        r#"<q:send destination="http://example.invalid/x" contentType="application/xml" codec="{URN}" messageType="Created"/>"#
    );
    let reply = format!(r#"<q:reply contentType="application/xml" codec="{URN}"/>"#);
    let process = definitions(&format!(
        r#"    <bpmn:startEvent id="S">
      <bpmn:extensionElements><q:source channel="in" messageTypeValue="Created" dedupKey="body.Id"/></bpmn:extensionElements>
      <bpmn:outgoing>f1</bpmn:outgoing>
    </bpmn:startEvent>
{}
{}
    <bpmn:endEvent id="E"><bpmn:incoming>f3</bpmn:incoming></bpmn:endEvent>
    <bpmn:sequenceFlow id="f1" sourceRef="S" targetRef="Send"/>
    <bpmn:sequenceFlow id="f2" sourceRef="Send" targetRef="Reply"/>
    <bpmn:sequenceFlow id="f3" sourceRef="Reply" targetRef="E"/>"#,
        task("Send", "f1", "f2", &send),
        task("Reply", "f2", "f3", &reply),
    ));
    let dir = package(URN, &unserved, &process);
    write(dir.path(), "templates/out.hbs", "<Created/>");
    write(
        dir.path(),
        "templates/template-manifest.yaml",
        "templates:\n  - file: out.hbs\n    outputMessageType: Created\n",
    );
    let report = lint_dir(dir.path());
    let found = with_code(&report, codes::CONFIG_OUTPUT_CODEC_UNKNOWN);
    assert!(
        found.len() == 2 && found.iter().all(|m| m.contains("does not serve")),
        "{:?}",
        report.diagnostics
    );
}
