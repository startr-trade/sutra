//! **Schema-bundle codecs** — the third `schemaKind` family, beside the generic `xsd`
//! ([`crate::structural`]) and `json-schema` ([`crate::json_schema`]) folders.
//!
//! Some standards are not "a folder of schemas the engine can validate against" but a whole
//! PROFILE: an envelope grammar, a wrapper→schema mapping, versioned editions that a deployment
//! adopts on the standard's own release cadence. Their codec lives in its own crate and knows all
//! of that; what a deployment supplies is CONFIGURATION — which schema file backs which message,
//! for this archive version.
//!
//! A bundle folder is therefore an ordinary `schemas/<name>/` folder whose `codec-manifest.yaml`
//! declares a `schemaKind` that a codec crate has registered here:
//!
//! ```yaml
//! # schemas/<name>/codec-manifest.yaml
//! schemaKind: <kind>
//! ```
//!
//! plus whatever files that kind's own manifest references (edition subfolders and all — a bundle
//! sees its folder's WHOLE file tree, not just the direct `.xsd` children).
//!
//! Registration is the same inventory pull model as [`sutra_codec_spi::BuiltinCodec`]: a codec
//! crate `inventory::submit!`s a [`BundleCodecKind`] next to its impl, so implementing the kind IS
//! registering it and this crate stays free of any knowledge about the standards it serves. The
//! dependency direction is codec crate → this crate, never back.
//!
//! # Identity
//!
//! A bundle is referenced as `urn:sutra:codec:<folder>`. Its manifest may also give it a name of
//! its own (`urn:`) and names it still answers to with a warning (`aliases:`):
//!
//! ```yaml
//! schemaKind: <kind>
//! urn: "urn:acme:codec:orders"                 # the preferred reference
//! aliases: ["urn:sutra:codec:old-orders"]      # still resolves, deprecated
//! ```
//!
//! Every problem here is a DEPLOY-time, fail-closed error carrying a stable `SUTRA.CONFIG.*`
//! code: the archive either produces a working codec or it does not deploy.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use sutra_codec_spi::codec::PayloadCodec;
use sutra_codec_spi::codes;

use crate::schema_codec_loader::{CodecLoadError, CODEC_MANIFEST_FILE};

/// The files of ONE bundle folder, keyed by the folder-relative `'/'`-separated path
/// (`release-2025/OrderCreated_order.created.001.08.xsd`).
pub struct BundleSource<'a> {
    codec_name: &'a str,
    files: BTreeMap<String, &'a [u8]>,
}

impl<'a> BundleSource<'a> {
    pub fn new(codec_name: &'a str, files: BTreeMap<String, &'a [u8]>) -> BundleSource<'a> {
        BundleSource { codec_name, files }
    }

    /// The codec folder's name — the bundle's local id, and the diagnostic subject.
    pub fn codec_name(&self) -> &str {
        self.codec_name
    }

    /// One file by folder-relative path.
    pub fn file(&self, relative_path: &str) -> Option<&'a [u8]> {
        self.files.get(relative_path).copied()
    }

    /// Every file in the folder, sorted by relative path.
    pub fn files(&self) -> impl Iterator<Item = (&str, &'a [u8])> {
        self.files.iter().map(|(k, v)| (k.as_str(), *v))
    }
}

/// Builds a codec instance. `Send + Sync` (and therefore usable from a deploy PLAN prepared
/// off the engine actor); the codec it mints is `Send + Sync` too, so the ONE instance the
/// activation builds is shared by every engine lane (execution scale-out §2 row 10) instead of
/// being minted per lane.
pub type BundleFactory = Arc<dyn Fn() -> Arc<dyn PayloadCodec> + Send + Sync>;

/// A bundle build failure, carrying the stable `SUTRA.CONFIG.*` code the deploy fails with.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BundleError {
    pub code: &'static str,
    pub message: String,
}

impl BundleError {
    /// A malformed manifest / an unknown message name — `SUTRA.CONFIG.CODEC_MANIFEST.INVALID`.
    pub fn manifest(message: impl Into<String>) -> BundleError {
        BundleError {
            code: codes::CONFIG_CODEC_MANIFEST_INVALID,
            message: message.into(),
        }
    }

    /// A missing / unreadable / uncompilable schema file — `SUTRA.CONFIG.SCHEMA.INVALID`.
    pub fn schema(message: impl Into<String>) -> BundleError {
        BundleError {
            code: codes::CONFIG_SCHEMA_INVALID,
            message: message.into(),
        }
    }
}

/// A self-registered bundle codec kind. Submitted by the codec crate that implements it.
pub struct BundleCodecKind {
    /// The `schemaKind` token (a free-form name, e.g. `order-envelope`) — must not collide
    /// with the generic `xsd` /
    /// `json-schema` kinds.
    pub kind: &'static str,
    /// Compile the folder into a codec factory, fail-closed.
    pub build: fn(&BundleSource<'_>) -> Result<BundleFactory, BundleError>,
}

inventory::collect!(BundleCodecKind);

/// The registered kind for a `schemaKind` token, if a linked codec crate serves it.
pub fn bundle_kind(kind: &str) -> Option<&'static BundleCodecKind> {
    inventory::iter::<BundleCodecKind>().find(|k| k.kind == kind)
}

/// Every registered bundle kind token, sorted (inventory link order is unspecified) — the
/// diagnostic that tells an author which kinds this build serves.
pub fn bundle_kinds() -> Vec<&'static str> {
    let mut kinds: Vec<&'static str> = inventory::iter::<BundleCodecKind>()
        .map(|k| k.kind)
        .collect();
    kinds.sort_unstable();
    kinds
}

/// The prefix of the engine's own codec references. A manifest's `urn` may not claim it.
const ENGINE_URN_PREFIX: &str = "urn:sutra:";
const ENGINE_CODEC_PREFIX: &str = "urn:sutra:codec:";
/// Every alias is a registry entry and a comparison on each lookup, so their number is bounded.
const MAX_ALIASES: usize = 32;

/// One bundle codec compiled out of an archive, ready to register.
pub struct PlannedBundle {
    /// The bundle folder's path under `schemas/`, `'/'`→`':'` — the artifact URN's local id
    /// (`urn:sutra:codec:<local_id>:<deploymentId>`).
    pub local_id: String,
    /// The `schemaKind` that built it.
    pub kind: &'static str,
    pub make: BundleFactory,
    /// The manifest's `urn`, the preferred reference when given.
    pub urn: Option<String>,
    /// The manifest's `aliases`: references that still resolve, deprecated.
    pub aliases: Vec<String>,
}

impl PlannedBundle {
    /// The reference to write: `urn`, else `urn:sutra:codec:<local_id>`.
    pub fn preferred(&self) -> String {
        preferred_of(&self.local_id, self.urn.as_deref())
    }

    /// Every reference that reaches this bundle, and whether it is deprecated.
    pub fn references(&self) -> Vec<(String, bool)> {
        references_of(&self.local_id, self.urn.as_deref(), &self.aliases)
    }
}

// Hand-written: the factory is a closure, so `derive(Debug)` cannot cover it.
impl std::fmt::Debug for PlannedBundle {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PlannedBundle")
            .field("local_id", &self.local_id)
            .field("kind", &self.kind)
            .field("urn", &self.urn)
            .field("aliases", &self.aliases)
            .finish_non_exhaustive()
    }
}

/// A bundle folder that is not built: its kind is not served by this build (from
/// [`plan_served`]), or only its manifest was read (from [`declared_bundles`]).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UnservedBundle {
    pub local_id: String,
    pub kind: String,
    pub urn: Option<String>,
    pub aliases: Vec<String>,
}

impl UnservedBundle {
    /// The reference to write: `urn`, else `urn:sutra:codec:<local_id>`.
    pub fn preferred(&self) -> String {
        preferred_of(&self.local_id, self.urn.as_deref())
    }

    /// Every reference that would reach this bundle, and whether it is deprecated.
    pub fn references(&self) -> Vec<(String, bool)> {
        references_of(&self.local_id, self.urn.as_deref(), &self.aliases)
    }
}

fn preferred_of(local_id: &str, urn: Option<&str>) -> String {
    match urn {
        Some(urn) => urn.to_string(),
        None => format!("{ENGINE_CODEC_PREFIX}{local_id}"),
    }
}

/// The preferred reference, the folder's default one (which always resolves without a warning),
/// then the aliases. A reference listed twice keeps its first, non-deprecated, entry.
fn references_of(local_id: &str, urn: Option<&str>, aliases: &[String]) -> Vec<(String, bool)> {
    let mut out = vec![(preferred_of(local_id, urn), false)];
    let default = preferred_of(local_id, None);
    let others = std::iter::once((default, false)).chain(aliases.iter().map(|a| (a.clone(), true)));
    for (reference, deprecated) in others {
        if !out.iter().any(|(known, _)| *known == reference) {
            out.push((reference, deprecated));
        }
    }
    out
}

/// Discover and compile every schema BUNDLE in an archive's `schemas/**` (keyed by the
/// `'/'`-separated subpath relative to `schemas/`). Generic-kind folders (`xsd`, `json-schema`)
/// are left to the per-folder schema codecs and reported by [`PlannedBundle::local_id`] only for
/// the bundles, so a caller can skip the folders this consumed.
///
/// Fail-closed: an unreadable manifest, an unknown `schemaKind`, a malformed or clashing `urn` /
/// `aliases`, or a bundle whose own manifest does not build is a deploy error.
pub fn plan(
    schema_files: &BTreeMap<String, Vec<u8>>,
) -> Result<Vec<PlannedBundle>, CodecLoadError> {
    plan_with(schema_files, false).map(|(planned, _)| planned)
}

/// [`plan`], except that a kind this build does not serve is reported instead of refused.
pub fn plan_served(
    schema_files: &BTreeMap<String, Vec<u8>>,
) -> Result<(Vec<PlannedBundle>, Vec<UnservedBundle>), CodecLoadError> {
    plan_with(schema_files, true)
}

/// What every non-generic manifest says about its folder, read without building anything and
/// without judging it: a malformed key reads as absent, and an unreadable manifest leaves its
/// folder with an empty kind and no identity of its own.
/// For callers that only need to map a reference to a folder.
pub fn declared_bundles(schema_files: &BTreeMap<String, Vec<u8>>) -> Vec<UnservedBundle> {
    let mut out = Vec::new();
    for (folder, content) in manifests(schema_files) {
        if folder.is_empty() {
            continue;
        }
        let Ok(value) = manifest_value(content, folder) else {
            out.push(UnservedBundle {
                local_id: folder.replace('/', ":"),
                kind: String::new(),
                urn: None,
                aliases: Vec::new(),
            });
            continue;
        };
        let kind = declared_kind(&value);
        if kind.is_empty() || is_generic(&kind) {
            continue;
        }
        out.push(UnservedBundle {
            local_id: folder.replace('/', ":"),
            kind,
            urn: value
                .get("urn")
                .and_then(|v| v.as_str())
                .map(str::to_string),
            aliases: value
                .get("aliases")
                .and_then(|v| v.as_sequence())
                .map(|seq| {
                    seq.iter()
                        .take(MAX_ALIASES)
                        .filter_map(|v| v.as_str().map(str::to_string))
                        .collect()
                })
                .unwrap_or_default(),
        });
    }
    out
}

/// `(folder, manifest bytes)` for every `codec-manifest.yaml` under `schemas/`.
fn manifests(schema_files: &BTreeMap<String, Vec<u8>>) -> impl Iterator<Item = (&str, &[u8])> {
    schema_files.iter().filter_map(|(subpath, content)| {
        let folder = match subpath.rsplit_once('/') {
            Some((folder, CODEC_MANIFEST_FILE)) => folder,
            None if subpath == CODEC_MANIFEST_FILE => "",
            _ => return None,
        };
        Some((folder, content.as_slice()))
    })
}

fn plan_with(
    schema_files: &BTreeMap<String, Vec<u8>>,
    tolerate_unserved: bool,
) -> Result<(Vec<PlannedBundle>, Vec<UnservedBundle>), CodecLoadError> {
    let mut found: Vec<(&str, UnservedBundle, Option<&'static BundleCodecKind>)> = Vec::new();
    for (folder, content) in manifests(schema_files) {
        let name = if folder.is_empty() { "schemas" } else { folder };
        let name = name.replace('/', ":");
        let value = manifest_value(content, &name)?;
        let declared = declared_kind(&value);
        let kind = match classify(&declared, &name) {
            Ok(None) => {
                refuse_identity_on_generic(&value, &name)?;
                continue; // a generic schema-codec folder — not ours
            }
            Ok(Some(kind)) => Some(kind),
            Err(_) if tolerate_unserved => None,
            Err(e) => return Err(e),
        };
        if folder.is_empty() {
            if declared.is_empty() {
                continue; // no kind at all, so no bundle to place
            }
            return Err(CodecLoadError::new(
                codes::CONFIG_CODEC_LAYOUT_INVALID,
                format!(
                    "a '{}' schema bundle must live in its own schemas/<name>/ folder, not \
                     directly under schemas/",
                    kind.map_or(declared.as_str(), |kind| kind.kind)
                ),
            ));
        }
        let (urn, aliases) = read_identity(&value, &name)?;
        found.push((
            folder,
            UnservedBundle {
                local_id: name,
                kind: declared,
                urn,
                aliases,
            },
            kind,
        ));
    }

    let identities: Vec<&UnservedBundle> = found.iter().map(|(_, bundle, _)| bundle).collect();
    check_references(schema_files, &identities)?;

    let mut planned = Vec::new();
    let mut unserved = Vec::new();
    for (folder, bundle, kind) in found {
        let Some(kind) = kind else {
            unserved.push(bundle);
            continue;
        };
        let prefix = format!("{folder}/");
        let files: BTreeMap<String, &[u8]> = schema_files
            .iter()
            .filter_map(|(path, bytes)| {
                path.strip_prefix(&prefix)
                    .map(|rest| (rest.to_string(), bytes.as_slice()))
            })
            .collect();
        let local_id = bundle.local_id;
        let source = BundleSource::new(&local_id, files);
        let make = (kind.build)(&source).map_err(|e| {
            CodecLoadError::new(
                e.code,
                format!("schema bundle '{local_id}' ({}): {}", kind.kind, e.message),
            )
        })?;
        planned.push(PlannedBundle {
            local_id,
            kind: kind.kind,
            make,
            urn: bundle.urn,
            aliases: bundle.aliases,
        });
    }
    Ok((planned, unserved))
}

fn manifest_value(manifest: &[u8], name: &str) -> Result<serde_yaml_ng::Value, CodecLoadError> {
    let text = std::str::from_utf8(manifest).map_err(|e| {
        CodecLoadError::new(
            codes::CONFIG_CODEC_MANIFEST_INVALID,
            format!("codec '{name}': {CODEC_MANIFEST_FILE} is not valid UTF-8: {e}"),
        )
    })?;
    serde_yaml_ng::from_str(text).map_err(|e| {
        CodecLoadError::new(
            codes::CONFIG_CODEC_MANIFEST_INVALID,
            format!(
                "codec '{name}': malformed {CODEC_MANIFEST_FILE} — {}",
                e.to_string().replace(['\n', '\r'], " ")
            ),
        )
    })
}

fn declared_kind(manifest: &serde_yaml_ng::Value) -> String {
    manifest
        .get("schemaKind")
        .and_then(|v| v.as_str())
        .unwrap_or("")
        .trim()
        .to_lowercase()
}

fn is_generic(kind: &str) -> bool {
    matches!(kind, "xsd" | "json-schema" | "jsonschema" | "json_schema")
}

fn invalid_identity(name: &str, detail: String) -> CodecLoadError {
    CodecLoadError::new(
        codes::CONFIG_CODEC_MANIFEST_INVALID,
        format!("codec '{name}': {detail}"),
    )
}

/// `urn` and `aliases` belong to a bundle kind; a generic folder is referenced by its path.
pub(crate) fn refuse_identity_on_generic(
    manifest: &serde_yaml_ng::Value,
    name: &str,
) -> Result<(), CodecLoadError> {
    match ["urn", "aliases"]
        .into_iter()
        .find(|key| manifest.get(key).is_some())
    {
        Some(key) => Err(invalid_identity(
            name,
            format!("'{key}' is read on a schema bundle only, not on an xsd or json-schema codec"),
        )),
        None => Ok(()),
    }
}

/// The checked `urn` and `aliases` of a bundle manifest.
pub(crate) fn read_identity(
    manifest: &serde_yaml_ng::Value,
    name: &str,
) -> Result<(Option<String>, Vec<String>), CodecLoadError> {
    let checked = |key: &str, value: &serde_yaml_ng::Value| {
        value
            .as_str()
            .filter(|text| is_codec_reference(text))
            .map(str::to_string)
            .ok_or_else(|| {
                invalid_identity(
                    name,
                    format!("'{key}' must be a codec reference of the form urn:<namespace>:codec:<name>"),
                )
            })
    };
    let urn = match manifest.get("urn") {
        Some(value) => Some(checked("urn", value)?),
        None => None,
    };
    if urn
        .as_deref()
        .is_some_and(|u| u.starts_with(ENGINE_URN_PREFIX))
    {
        return Err(invalid_identity(
            name,
            format!("'urn' must not start with {ENGINE_URN_PREFIX}, which is the engine's own"),
        ));
    }
    let aliases = match manifest.get("aliases") {
        None => Vec::new(),
        Some(value) => value
            .as_sequence()
            .ok_or_else(|| invalid_identity(name, "'aliases' must be a list".to_string()))
            .and_then(|list| match list.len() {
                0..=MAX_ALIASES => Ok(list),
                more => Err(invalid_identity(
                    name,
                    format!("'aliases' lists {more} references; at most {MAX_ALIASES} are read"),
                )),
            })?
            .iter()
            .map(|alias| checked("aliases", alias))
            .collect::<Result<_, _>>()?,
    };
    Ok((urn, aliases))
}

/// `^urn:[a-z0-9][a-z0-9-]{1,31}:codec:[a-z0-9][a-z0-9-]{0,63}$`
fn is_codec_reference(text: &str) -> bool {
    let segment = |part: &str, min: usize, max: usize| {
        (min..=max).contains(&part.len())
            && !part.starts_with('-')
            && part
                .bytes()
                .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
    };
    let parts: Vec<&str> = text.split(':').collect();
    matches!(parts.as_slice(), ["urn", namespace, "codec", name]
        if segment(namespace, 2, 32) && segment(name, 1, 64))
}

/// One reference reaches one codec in a package: no two bundles share one, none spells a schema
/// folder's own `urn:<folder>`, no alias takes a built-in format's name, and no alias takes over
/// a folder that is still being written to.
fn check_references(
    schema_files: &BTreeMap<String, Vec<u8>>,
    bundles: &[&UnservedBundle],
) -> Result<(), CodecLoadError> {
    let conflict =
        |detail: String| CodecLoadError::new(codes::CONFIG_CODEC_REFERENCE_CONFLICT, detail);
    let formats: Vec<&str> = sutra_codec_spi::builtin_formats()
        .iter()
        .map(|f| f.name)
        .chain([sutra_formats::FixedWidthCodec::NAME])
        .collect();
    let folders = schema_folders(schema_files, bundles);
    let mut owners: BTreeMap<String, &str> = BTreeMap::new();
    for bundle in bundles {
        let id = bundle.local_id.as_str();
        for alias in &bundle.aliases {
            let Some(short) = alias.strip_prefix(ENGINE_CODEC_PREFIX) else {
                continue;
            };
            if formats.contains(&short) {
                return Err(conflict(format!(
                    "codec '{id}': alias '{alias}' names the built-in format '{short}', which is \
                     chosen before any codec is looked up"
                )));
            }
        }
        for (reference, _) in bundle.references() {
            // Keyed as it is registered: two spellings of one key are one reference.
            let key = if reference.starts_with(ENGINE_CODEC_PREFIX) {
                reference.clone()
            } else {
                format!("{ENGINE_CODEC_PREFIX}{reference}")
            };
            if let Some(other) = owners.insert(key, id).filter(|other| *other != id) {
                return Err(conflict(format!(
                    "codecs '{other}' and '{id}' both answer to '{reference}'"
                )));
            }
            if let Some(folder) = reference.strip_prefix("urn:") {
                if folders.contains(folder) {
                    return Err(conflict(format!(
                        "codec '{id}': '{reference}' is already the reference of the schema \
                         folder '{folder}'"
                    )));
                }
            }
        }
    }
    for bundle in bundles {
        for alias in &bundle.aliases {
            let Some(old) = alias.strip_prefix(ENGINE_CODEC_PREFIX) else {
                continue;
            };
            let prefix = format!("{old}/");
            let written = schema_files.keys().any(|path| path.starts_with(&prefix));
            let manifest = format!("{old}/{CODEC_MANIFEST_FILE}");
            if written && !schema_files.contains_key(&manifest) {
                return Err(CodecLoadError::new(
                    codes::CONFIG_CODEC_RETIRED_FOLDER,
                    format!(
                        "codec '{}' takes over '{alias}', but schemas/{old}/ still has files \
                         and no {CODEC_MANIFEST_FILE}: they would be ignored. Move them into \
                         the bundle's folder",
                        bundle.local_id
                    ),
                ));
            }
        }
    }
    Ok(())
}

/// The path-derived names of the schema folders that are not bundles: a file belongs to its
/// nearest folder holding a manifest, else to its first folder (or its stem, when flat).
fn schema_folders(
    schema_files: &BTreeMap<String, Vec<u8>>,
    bundles: &[&UnservedBundle],
) -> BTreeSet<String> {
    let manifest_folders: BTreeSet<&str> = manifests(schema_files).map(|(f, _)| f).collect();
    schema_files
        .keys()
        .filter(|path| path.ends_with(".xsd"))
        .map(|path| {
            let mut dir = path.as_str();
            while let Some((parent, _)) = dir.rsplit_once('/') {
                if manifest_folders.contains(parent) {
                    return parent.replace('/', ":");
                }
                dir = parent;
            }
            match path.split_once('/') {
                Some((first, _)) => first.to_string(),
                None => path.trim_end_matches(".xsd").to_string(),
            }
        })
        .filter(|folder| !bundles.iter().any(|b| b.local_id == *folder))
        .collect()
}

/// `xsd`/`json-schema` → `None` (generic); a registered bundle kind → `Some`; anything else is a
/// fail-closed manifest error naming what this build DOES serve.
pub(crate) fn classify(
    declared: &str,
    codec_name: &str,
) -> Result<Option<&'static BundleCodecKind>, CodecLoadError> {
    match declared {
        "xsd" | "json-schema" | "jsonschema" | "json_schema" => Ok(None),
        other => match bundle_kind(other) {
            Some(kind) => Ok(Some(kind)),
            None => Err(CodecLoadError::new(
                codes::CONFIG_CODEC_MANIFEST_INVALID,
                format!(
                    "codec '{codec_name}': schemaKind must be 'xsd', 'json-schema' or a bundle \
                     kind this build serves ({:?}), got '{other}'",
                    bundle_kinds()
                ),
            )),
        },
    }
}
