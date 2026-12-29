//! The identity a schema bundle's manifest gives it: `urn` and `aliases`.

use std::collections::BTreeMap;
use std::sync::Arc;

use sutra_codec_schema::bundle::{
    plan, plan_served, BundleCodecKind, BundleError, BundleFactory, BundleSource,
};

fn build(_: &BundleSource<'_>) -> Result<BundleFactory, BundleError> {
    Ok(Arc::new(|| {
        Arc::new(sutra_formats::CsvCodec::new(',', true))
    }))
}

inventory::submit! {
    BundleCodecKind { kind: "identity-test", build }
}

fn files(entries: &[(&str, &str)]) -> BTreeMap<String, Vec<u8>> {
    entries
        .iter()
        .map(|(path, text)| (path.to_string(), text.as_bytes().to_vec()))
        .collect()
}

fn bundle(folder: &str, keys: &str) -> (String, String) {
    (
        format!("{folder}/codec-manifest.yaml"),
        format!("schemaKind: identity-test\n{keys}"),
    )
}

fn package(bundles: &[(&str, &str)]) -> BTreeMap<String, Vec<u8>> {
    bundles
        .iter()
        .map(|(folder, keys)| bundle(folder, keys))
        .map(|(path, text)| (path, text.into_bytes()))
        .collect()
}

fn refusal(files: &BTreeMap<String, Vec<u8>>) -> (String, String) {
    let error = plan(files).expect_err("refused");
    (error.code().to_string(), error.message().to_string())
}

#[test]
fn manifest_urn_and_aliases_are_read() {
    let planned = plan(&package(&[(
        "orders",
        "urn: \"urn:acme:codec:orders\"\naliases: [\"urn:sutra:codec:old-orders\"]\n",
    )]))
    .expect("plans");
    assert_eq!(planned[0].preferred(), "urn:acme:codec:orders");
    assert_eq!(
        planned[0].references(),
        vec![
            ("urn:acme:codec:orders".to_string(), false),
            ("urn:sutra:codec:orders".to_string(), false),
            ("urn:sutra:codec:old-orders".to_string(), true),
        ]
    );

    let plain = plan(&package(&[("orders", "")])).expect("plans");
    assert_eq!(plain[0].preferred(), "urn:sutra:codec:orders");
    assert_eq!(plain[0].references().len(), 1);

    let (served, unserved) = plan_served(&files(&[(
        "other/codec-manifest.yaml",
        "schemaKind: nobody-serves-this\nurn: \"urn:acme:codec:other\"\n",
    )]))
    .expect("an unserved kind is reported");
    assert!(served.is_empty());
    assert_eq!(unserved[0].kind, "nobody-serves-this");
    assert_eq!(unserved[0].preferred(), "urn:acme:codec:other");
}

#[test]
fn an_engine_urn_is_refused_as_urn() {
    let (code, message) = refusal(&package(&[("orders", "urn: \"urn:sutra:codec:x\"\n")]));
    assert_eq!(code, "SUTRA.CONFIG.CODEC_MANIFEST.INVALID");
    assert!(message.contains("urn:sutra:"), "{message}");
    for malformed in [
        "urn: orders\n",
        "urn: \"urn:Acme:codec:orders\"\n",
        "urn: \"urn:a:codec:orders\"\n",
        "urn: 7\n",
        "aliases: \"urn:acme:codec:x\"\n",
        "aliases: [\"urn:acme:orders\"]\n",
    ] {
        let (code, _) = refusal(&package(&[("orders", malformed)]));
        assert_eq!(code, "SUTRA.CONFIG.CODEC_MANIFEST.INVALID", "{malformed}");
    }
}

#[test]
fn the_keys_are_refused_on_a_generic_kind() {
    for (kind, key) in [
        ("xsd", "urn: \"urn:acme:codec:x\""),
        ("json-schema", "aliases: []"),
    ] {
        let manifest = format!("schemaKind: {kind}\n{key}\n");
        let (code, _) = refusal(&files(&[("x/codec-manifest.yaml", &manifest)]));
        assert_eq!(code, "SUTRA.CONFIG.CODEC_MANIFEST.INVALID", "{kind}");
    }
}

#[test]
fn one_reference_one_codec() {
    let conflict = "SUTRA.CONFIG.CODEC.REFERENCE_CONFLICT";
    let same = "urn: \"urn:acme:codec:orders\"\n";
    let (code, message) = refusal(&package(&[("a", same), ("b", same)]));
    assert_eq!(code, conflict);
    assert!(
        message.contains("'a'") && message.contains("'b'"),
        "{message}"
    );

    let (code, _) = refusal(&package(&[
        ("a", "aliases: [\"urn:sutra:codec:b\"]\n"),
        ("b", ""),
    ]));
    assert_eq!(code, conflict);

    let mut with_folder = package(&[("a", same)]);
    with_folder.extend(files(&[(
        "acme/codec/orders/codec-manifest.yaml",
        "schemaKind: xsd\n",
    )]));
    with_folder.extend(files(&[("acme/codec/orders/o.xsd", "<schema/>")]));
    let (code, _) = refusal(&with_folder);
    assert_eq!(code, conflict);

    // A folder the alias takes over, still written to by some layer.
    let mut retired = package(&[("a", "aliases: [\"urn:sutra:codec:old\"]\n")]);
    retired.extend(files(&[("old/o.xsd", "<schema/>")]));
    let (code, message) = refusal(&retired);
    assert_eq!(code, "SUTRA.CONFIG.CODEC.RETIRED_FOLDER");
    assert!(message.contains("schemas/old/"), "{message}");
}

#[test]
fn an_alias_cannot_take_a_format_name() {
    for format in ["json", "xml", "fixed-width"] {
        let alias = format!("aliases: [\"urn:sutra:codec:{format}\"]\n");
        let (code, message) = refusal(&package(&[("orders", &alias)]));
        assert_eq!(code, "SUTRA.CONFIG.CODEC.REFERENCE_CONFLICT", "{format}");
        assert!(message.contains(format), "{message}");
    }
    // Under another namespace the same name is free.
    plan(&package(&[(
        "orders",
        "aliases: [\"urn:acme:codec:json\"]\n",
    )]))
    .expect("plans");
}

#[test]
fn two_spellings_of_one_registry_key_clash() {
    let (code, _) = refusal(&package(&[
        ("urn/acme/codec/orders", ""),
        ("b", "urn: \"urn:acme:codec:orders\"\n"),
    ]));
    assert_eq!(code, "SUTRA.CONFIG.CODEC.REFERENCE_CONFLICT");
}

#[test]
fn the_number_of_aliases_is_bounded() {
    let aliases = |n: usize| {
        let list: Vec<String> = (0..n).map(|i| format!("\"urn:acme:codec:a{i}\"")).collect();
        format!("aliases: [{}]\n", list.join(", "))
    };
    plan(&package(&[("orders", &aliases(32))])).expect("plans");
    let (code, _) = refusal(&package(&[("orders", &aliases(33))]));
    assert_eq!(code, "SUTRA.CONFIG.CODEC_MANIFEST.INVALID");
}

#[test]
fn a_bundle_directly_under_schemas_is_refused_served_or_not() {
    for kind in ["identity-test", "nobody-serves-this"] {
        let manifest = format!("schemaKind: {kind}\n");
        let found = files(&[("codec-manifest.yaml", &manifest)]);
        let error = plan_served(&found).expect_err("refused");
        assert_eq!(error.code(), "SUTRA.CONFIG.CODEC_LAYOUT.INVALID", "{kind}");
    }
}
