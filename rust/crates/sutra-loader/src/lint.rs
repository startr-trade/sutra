//! The package-time validation suite — ONE fail-closed code path shared by
//! `sutra lint` (validate without emitting), `sutra package` (validate then emit), and the
//! archive reader (the engine re-validates on load).
//!
//! Coverage = everything the Rust loaders already enforce (BPMN/DMN/channels/datastores/
//! templates parse fail-closed, `SUTRA.CONFIG.COVERAGE.{UNKNOWN_FLOW,INVALID_ROUTE,
//! DUPLICATE_PATH}`) PLUS the deploy-pass validators this module reproduces:
//! channel-uniqueness (`SUTRA.CHANNEL.*`), the coverage STORE_MISSING static check,
//! message-type pin declaration, template-input root availability + payload-field checks
//! (to the extent compiled shapes exist), output conformance (`template-manifest.yaml`),
//! rules applicability (`rules-manifest.yaml`), FEEL determinism at replay-bound sites,
//! tenant-configuration checks, and `migrations/<store>/` validation (every `migrations/<dir>`
//! must name a store declared in `datastores.yaml`).
//!
//! Posture note: the reference CLI ran extension codecs "advise-don't-gatekeep" because
//! they were not loadable; every codec is a built-in crate here, so unknown codec
//! references are deploy-blocking ERRORs — a deliberate posture upgrade.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::path::{Path, PathBuf};
use std::sync::Arc;

use regex::Regex;
use serde::{Deserialize, Serialize};
use sutra_bpmn::model::{
    BoundaryKind, BpmnDataSpelling, DeclaredVariable, FieldType, Node, ProcessDefinition,
    SequenceFlow, ThrowKind,
};
use sutra_bpmn::qbindings::{AuditPointBinding, SourceBinding};
use sutra_channels::{load_channel_definitions, ChannelDefinition, CODEC_BUILTIN_URN_PREFIX};
use sutra_codec_schema::{schema_codec_loader::CodecLoadError, UnservedBundle};
use sutra_codec_spi::shape::{PathResolution, SchemaShape};
use sutra_codec_spi::{AttributeSpec, PayloadCodec};
use sutra_datastore::projection::Projection;
use sutra_datastore::{
    parse_datastores, substitute_placeholders, MigrationPlaceholders, StoreDefinition, StructureRef,
};
use sutra_feel::paths::Usage;
use sutra_templates::HandlebarsTemplateEngine;

use crate::error::codes;
use crate::scanner::LoadedDeployment;
use crate::selector::{self, Analysis, Cube};

/// Diagnostic severity — ERROR is deploy-blocking (fail-closed); WARNING is advisory.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum LintSeverity {
    Warning,
    Error,
}

/// The in-file element a diagnostic anchors to — a *logical* locator the editor resolves to a
/// text Range. The lint parsers are streaming and track no byte offsets, so the lint never
/// carries a line:col; instead a diagnostic names the artifact + the element it concerns, and a
/// range-aware consumer (the VS Code LSP, whose XML scanner already captures element/attribute
/// ranges) maps that to a Range by locating the element in the live document.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "camelCase")]
pub enum DiagnosticAnchor {
    /// A BPMN flow node or sequence flow — the editor resolves the element whose `id` is `node`
    /// inside `<bpmn:process id="{process}">` (the process disambiguates a multi-process file).
    BpmnNode { process: String, node: String },
    /// A whole BPMN `<bpmn:process id="{process}">` — no single offending node.
    BpmnProcess { process: String },
    /// A named entry in a config YAML (a `channels.yaml` channel / `datastores.yaml` store),
    /// keyed by `name` — the editor resolves the mapping key.
    NamedEntry { name: String },
}

/// Where a diagnostic applies. `file` is the archive-relative artifact path (`bpmn/order.bpmn`,
/// `channels.yaml`, `rules/forex.dmn`); `anchor` names the in-file element. Both are best-effort —
/// an empty `file` means the diagnostic is deployment-level (no single file), a `None` anchor means
/// whole-file. Consumed by the CLI (rendered as a human location string) and the LSP (mapped to an
/// editor Range). For BPMN anchors the emit site sets only the anchor; [`attach_bpmn_files`] fills
/// `file` in a single post-pass from the deployment's process→source-file index.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct DiagnosticSite {
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub file: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub anchor: Option<DiagnosticAnchor>,
}

impl DiagnosticSite {
    /// A compact human-readable location (`bpmn/order.bpmn › process 'order' › node 'task1'`) for
    /// the CLI's `[SEVERITY] CODE — message (location)` rendering. Empty parts are elided.
    pub fn human(&self) -> String {
        let mut parts: Vec<String> = Vec::new();
        if !self.file.is_empty() {
            parts.push(self.file.clone());
        }
        match &self.anchor {
            Some(DiagnosticAnchor::BpmnNode { process, node }) => {
                parts.push(format!("process '{process}'"));
                parts.push(format!("node '{node}'"));
            }
            Some(DiagnosticAnchor::BpmnProcess { process }) => {
                parts.push(format!("process '{process}'"));
            }
            Some(DiagnosticAnchor::NamedEntry { name }) => {
                parts.push(format!("'{name}'"));
            }
            None => {}
        }
        parts.join(" › ")
    }
}

/// One package-time diagnostic: `[severity] code — message`, optionally located at a [`DiagnosticSite`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LintDiagnostic {
    pub severity: LintSeverity,
    /// Stable `SUTRA.*` code string (from the diagnostics registry).
    pub code: String,
    pub message: String,
    /// Where the diagnostic applies (`None` when not attributable). Set via the `at_*` builders at
    /// the emit site; BPMN sites have their `file` filled by the [`attach_bpmn_files`] post-pass.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub site: Option<DiagnosticSite>,
}

impl LintDiagnostic {
    pub fn error(code: &str, message: impl Into<String>) -> LintDiagnostic {
        LintDiagnostic {
            severity: LintSeverity::Error,
            code: code.to_string(),
            message: message.into(),
            site: None,
        }
    }

    pub fn warning(code: &str, message: impl Into<String>) -> LintDiagnostic {
        LintDiagnostic {
            severity: LintSeverity::Warning,
            code: code.to_string(),
            message: message.into(),
            site: None,
        }
    }

    /// Anchor at a BPMN flow node / sequence flow. `file` is left empty here and filled by the
    /// [`attach_bpmn_files`] post-pass from the process→source-file index.
    pub fn at_node(mut self, process: &str, node: &str) -> LintDiagnostic {
        self.site = Some(DiagnosticSite {
            file: String::new(),
            anchor: Some(DiagnosticAnchor::BpmnNode {
                process: process.to_string(),
                node: node.to_string(),
            }),
        });
        self
    }

    /// Anchor at a whole BPMN process (no single node). `file` filled by [`attach_bpmn_files`].
    pub fn at_process(mut self, process: &str) -> LintDiagnostic {
        self.site = Some(DiagnosticSite {
            file: String::new(),
            anchor: Some(DiagnosticAnchor::BpmnProcess {
                process: process.to_string(),
            }),
        });
        self
    }

    /// Anchor at a whole artifact file (a rules/template/migration parse error) — the file is known
    /// at the emit site and there is no finer element.
    pub fn at_file(mut self, file: impl Into<String>) -> LintDiagnostic {
        self.site = Some(DiagnosticSite {
            file: file.into(),
            anchor: None,
        });
        self
    }

    /// Anchor at a named entry in a config YAML (`channels.yaml` channel / `datastores.yaml` store).
    pub fn at_named(mut self, file: impl Into<String>, name: &str) -> LintDiagnostic {
        self.site = Some(DiagnosticSite {
            file: file.into(),
            anchor: Some(DiagnosticAnchor::NamedEntry {
                name: name.to_string(),
            }),
        });
        self
    }

    /// Anchor at a pre-built [`DiagnosticAnchor`] with an empty `file` — the threading form the
    /// deeply-nested BPMN checks (navigation / template-field) use, where a `BpmnNode` or
    /// `BpmnProcess` anchor is assembled at the call site and [`attach_bpmn_files`] fills the file.
    pub fn at_anchor(mut self, anchor: DiagnosticAnchor) -> LintDiagnostic {
        self.site = Some(DiagnosticSite {
            file: String::new(),
            anchor: Some(anchor),
        });
        self
    }
}

impl std::fmt::Display for LintDiagnostic {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let severity = match self.severity {
            LintSeverity::Error => "ERROR",
            LintSeverity::Warning => "WARN",
        };
        write!(f, "[{severity}] {} — {}", self.code, self.message)
    }
}

/// Fill in the `file` of every BPMN-anchored diagnostic from the deployment's effective
/// process→source-file index (mirrors [`check_partial_shadow`]'s effective-file test). BPMN emit
/// sites set only the process/node anchor (the source subpath is not in scope there); this single
/// post-pass resolves each `BpmnNode`/`BpmnProcess` process id to its `bpmn/<subpath>` file. Sites
/// that already carry a `file` (YAML / artifact anchors) or have no BPMN anchor are left untouched.
fn attach_bpmn_files(deployment: &LoadedDeployment, out: &mut [LintDiagnostic]) {
    let mut file_of: BTreeMap<String, String> = BTreeMap::new();
    for (subpath, file) in &deployment.process_files {
        for pid in file.module.process_ids() {
            let effective = deployment
                .processes
                .get(pid)
                .is_some_and(|m| std::sync::Arc::ptr_eq(m, &file.module));
            if effective {
                file_of.insert(pid.to_string(), format!("bpmn/{subpath}"));
            }
        }
    }
    for diagnostic in out.iter_mut() {
        let Some(site) = &mut diagnostic.site else {
            continue;
        };
        if !site.file.is_empty() {
            continue; // YAML / artifact anchors already know their file
        }
        let pid = match &site.anchor {
            Some(DiagnosticAnchor::BpmnNode { process, .. })
            | Some(DiagnosticAnchor::BpmnProcess { process }) => process.as_str(),
            _ => continue,
        };
        if let Some(file) = file_of.get(pid) {
            site.file = file.clone();
        }
    }
}

/// The outcome of a lint / package-validation pass. "Lint-clean" = no ERROR diagnostics
/// (warnings are advisory and do not block packaging).
#[derive(Debug, Clone, Default)]
pub struct LintReport {
    pub diagnostics: Vec<LintDiagnostic>,
}

impl LintReport {
    pub fn has_errors(&self) -> bool {
        self.diagnostics
            .iter()
            .any(|d| d.severity == LintSeverity::Error)
    }

    pub fn errors(&self) -> impl Iterator<Item = &LintDiagnostic> {
        self.diagnostics
            .iter()
            .filter(|d| d.severity == LintSeverity::Error)
    }

    pub fn warnings(&self) -> impl Iterator<Item = &LintDiagnostic> {
        self.diagnostics
            .iter()
            .filter(|d| d.severity == LintSeverity::Warning)
    }
}

/// Authoring-side validation manifests (they inform validation and are NOT packaged —
/// the archive interior layout does not carry them): `rules-manifest.yaml` applicability and
/// `template-manifest.yaml` transform contracts.
#[derive(Debug, Clone, Default)]
pub struct ValidationManifests {
    /// rule file (archive-local id under `rules/`) → declared message types
    /// (`"*"` = any; entries may be exact types or anchored-regex patterns).
    pub rule_applicability: BTreeMap<String, Vec<String>>,
    /// template file (archive-local id under `templates/`) → declared outputMessageType.
    pub template_outputs: BTreeMap<String, String>,
    /// template file id → the message ATTRIBUTES the author declares its render will carry
    /// (`outputAttributes:` in `template-manifest.yaml`), as authored key/value strings.
    ///
    /// The engine attaches no meaning to either side: a key is checked against what the
    /// destination codec says it can report, and the value against what that codec says the
    /// render actually carries. Both answers come from the codec SPI.
    pub template_output_attributes: BTreeMap<String, BTreeMap<String, String>>,
}

impl ValidationManifests {
    /// Absorb the CO-LOCATED validation manifests under `dir` (ruled 2026-07-14): every
    /// `rules/**/rules-manifest.yaml` and `templates/**/template-manifest.yaml`, recursively.
    /// Each manifest's `file:` refs are relative to ITS OWN folder; they rebase to the
    /// artifact-folder-relative id (under `rules/`/`templates/`) the validators key on — so a
    /// manifest at `rules/finance/rules-manifest.yaml` with `file: forex.dmn` declares the id
    /// `finance/forex.dmn`. A single manifest at the `rules/` (or `templates/`) root is the
    /// zero-prefix case and behaves exactly as the pre-co-location root manifest did. Later
    /// reads shadow earlier ones per id (deterministic sorted path order).
    pub fn absorb_dir(&mut self, dir: &Path, out: &mut Vec<LintDiagnostic>) {
        self.absorb_manifests(&dir.join("rules"), "rules-manifest.yaml", true, out);
        self.absorb_manifests(&dir.join("templates"), "template-manifest.yaml", false, out);
    }

    /// Recursively collect + absorb every `manifest_name` under `artifact_dir`, rebasing each
    /// entry's `file:` by the manifest's subpath (relative to `artifact_dir`).
    fn absorb_manifests(
        &mut self,
        artifact_dir: &Path,
        manifest_name: &str,
        is_rules: bool,
        out: &mut Vec<LintDiagnostic>,
    ) {
        if !artifact_dir.is_dir() {
            return;
        }
        let mut found: Vec<PathBuf> = Vec::new();
        collect_named_files(artifact_dir, manifest_name, &mut found);
        found.sort();
        for manifest in found {
            let prefix = manifest
                .parent()
                .and_then(|p| p.strip_prefix(artifact_dir).ok())
                .map(|p| p.to_string_lossy().replace('\\', "/"))
                .unwrap_or_default();
            let source = manifest.display().to_string();
            match std::fs::read_to_string(&manifest) {
                Ok(text) if is_rules => self.absorb_rules_yaml(&text, &source, &prefix, out),
                Ok(text) => self.absorb_templates_yaml(&text, &source, &prefix, out),
                Err(e) => out.push(LintDiagnostic::error(
                    codes::CONFIG_MODULE_MANIFEST_INVALID,
                    format!("failed to read {}: {e}", manifest.display()),
                )),
            }
        }
    }

    fn absorb_rules_yaml(
        &mut self,
        text: &str,
        source: &str,
        prefix: &str,
        out: &mut Vec<LintDiagnostic>,
    ) {
        let Some(entries) = parse_manifest_entries(text, "rules", source, out) else {
            return;
        };
        for entry in entries {
            let Some(file) = string_of(&entry, "file") else {
                out.push(LintDiagnostic::error(
                    codes::CONFIG_MODULE_MANIFEST_INVALID,
                    format!("{source}: every rules[] entry needs a 'file'"),
                ));
                continue;
            };
            let types = entry
                .get(serde_yaml::Value::from("messageTypes"))
                .and_then(|v| v.as_sequence())
                .map(|seq| {
                    seq.iter()
                        .filter_map(|v| v.as_str().map(str::to_string))
                        .collect()
                })
                .unwrap_or_default();
            self.rule_applicability
                .insert(join_prefix(prefix, &file), types);
        }
    }

    fn absorb_templates_yaml(
        &mut self,
        text: &str,
        source: &str,
        prefix: &str,
        out: &mut Vec<LintDiagnostic>,
    ) {
        let Some(entries) = parse_manifest_entries(text, "templates", source, out) else {
            return;
        };
        for entry in entries {
            let Some(file) = string_of(&entry, "file") else {
                out.push(LintDiagnostic::error(
                    codes::CONFIG_MODULE_MANIFEST_INVALID,
                    format!("{source}: every templates[] entry needs a 'file'"),
                ));
                continue;
            };
            if let Some(output) = string_of(&entry, "outputMessageType") {
                self.template_outputs
                    .insert(join_prefix(prefix, &file), output);
            }
            if let Some(attrs) = map_of(&entry, "outputAttributes") {
                if attrs.is_empty() {
                    out.push(LintDiagnostic::error(
                        codes::CONFIG_MODULE_MANIFEST_INVALID,
                        format!(
                            "{source}: templates[] entry '{file}' declares an empty \
                             'outputAttributes'; omit the key instead"
                        ),
                    ));
                } else {
                    self.template_output_attributes
                        .insert(join_prefix(prefix, &file), attrs);
                }
            }
        }
    }
}

/// Recursively collect every file named `name` under `dir` (unsorted; caller sorts).
fn collect_named_files(dir: &Path, name: &str, out: &mut Vec<PathBuf>) {
    let Ok(entries) = std::fs::read_dir(dir) else {
        return;
    };
    for entry in entries.flatten() {
        let path = entry.path();
        if path.is_dir() {
            collect_named_files(&path, name, out);
        } else if path.file_name().and_then(|n| n.to_str()) == Some(name) {
            out.push(path);
        }
    }
}

/// Rebase a manifest `file:` ref (relative to the manifest's folder) to the artifact-folder id
/// (relative to `rules/` or `templates/`) the validators key on.
fn join_prefix(prefix: &str, file: &str) -> String {
    if prefix.is_empty() {
        file.to_string()
    } else {
        format!("{prefix}/{file}")
    }
}

fn parse_manifest_entries(
    text: &str,
    key: &str,
    source: &str,
    out: &mut Vec<LintDiagnostic>,
) -> Option<Vec<serde_yaml::Mapping>> {
    let parsed: serde_yaml::Value = match serde_yaml::from_str(text) {
        Ok(v) => v,
        Err(e) => {
            out.push(LintDiagnostic::error(
                codes::CONFIG_MODULE_MANIFEST_INVALID,
                format!("{source} does not parse: {e}"),
            ));
            return None;
        }
    };
    let list = parsed
        .as_mapping()
        .and_then(|m| m.get(serde_yaml::Value::from(key)))
        .and_then(|v| v.as_sequence())?;
    Some(
        list.iter()
            .filter_map(|v| v.as_mapping().cloned())
            .collect(),
    )
}

/// A flat mapping of scalar key → scalar value, as authored. Non-scalar values are skipped:
/// an attribute is a routing/classification LABEL, and the codec SPI carries only scalars.
fn map_of(entry: &serde_yaml::Mapping, key: &str) -> Option<BTreeMap<String, String>> {
    let mapping = entry.get(serde_yaml::Value::from(key))?.as_mapping()?;
    let mut out = BTreeMap::new();
    for (k, v) in mapping {
        let Some(k) = k.as_str().map(str::trim).filter(|s| !s.is_empty()) else {
            continue;
        };
        let value = match v {
            serde_yaml::Value::String(s) => s.trim().to_string(),
            serde_yaml::Value::Bool(b) => b.to_string(),
            serde_yaml::Value::Number(n) => n.to_string(),
            _ => continue,
        };
        out.insert(k.to_string(), value);
    }
    Some(out)
}

fn string_of(entry: &serde_yaml::Mapping, key: &str) -> Option<String> {
    entry
        .get(serde_yaml::Value::from(key))
        .and_then(|v| v.as_str())
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string)
}

// ==================================================================================
// Per-deployment validation (the fail-closed suite shared by `sutra lint`, `sutra
// package`, and the archive reader)
// ==================================================================================

/// The per-deployment suite without authoring-side manifests — what the archive reader
/// runs (manifests are authoring inputs and do not travel; their absence downgrades the
/// applicability/output checks to their "undeclared" behaviours).
pub fn validate_deployment(deployment: &LoadedDeployment, out: &mut Vec<LintDiagnostic>) {
    validate_deployment_with_manifests(deployment, &ValidationManifests::default(), out);
}

/// The per-deployment fail-closed suite.
pub fn validate_deployment_with_manifests(
    deployment: &LoadedDeployment,
    manifests: &ValidationManifests,
    out: &mut Vec<LintDiagnostic>,
) {
    let dep_label = format!(
        "{}/{}/{} ({})",
        deployment.tenant,
        deployment.module,
        deployment.version,
        deployment.id.value()
    );

    // ---- channels.yaml + datastores.yaml parse fail-closed ---------------------------
    let definitions = parse_channels(deployment, &dep_label, out);
    let stores = parse_stores(deployment, &dep_label, out);

    check_untyped_tasks(deployment, &dep_label, out);
    check_variable_spelling_conflicts(deployment, &dep_label, out);
    check_partial_shadow(deployment, &dep_label, out);
    check_reserved_first_level_folders(deployment, &dep_label, out);
    check_reserved_codec_names(deployment, &dep_label, out);
    check_rule_artifacts(deployment, &dep_label, out);
    check_templates_compile(deployment, &dep_label, out);
    check_channel_declarations(deployment, &definitions, &dep_label, out);
    check_channel_uniqueness(deployment, &definitions, &dep_label, out);
    check_uncorrelated_routes(deployment, &definitions, &dep_label, out);
    check_coverage_store(deployment, &stores, &dep_label, out);
    check_coverage_correlations(deployment, &definitions, &dep_label, out);
    check_requirements_map(deployment, &dep_label, out);
    check_store_references(deployment, &stores, &dep_label, out);
    check_literal_credentials(&stores, &definitions, &dep_label, out);
    check_migrations(deployment, &stores, &dep_label, out);
    check_store_structures(deployment, &stores, &dep_label, out);
    check_optional_columns(deployment, &dep_label, out);
    check_node_references(deployment, &definitions, &dep_label, out);
    check_local_send_destinations(deployment, &dep_label, out);
    check_called_elements(deployment, &dep_label, out);
    check_waits_in_inline_scopes(deployment, &dep_label, out);
    check_loop_markers(deployment, &dep_label, out);
    check_compensation_handlers(deployment, &dep_label, out);
    check_end_event_throws(deployment, &dep_label, out);
    check_escalation_boundaries(deployment, &dep_label, out);
    check_start_and_wait(deployment, &definitions, &dep_label, out);
    check_feel_sites(deployment, &dep_label, out);
    check_receipt_attributes(deployment, &dep_label, out);
    check_reply_heads(deployment, &definitions, &dep_label, out);
    check_timer_config_keys(deployment, &dep_label, out);
    out.extend(timer_expression_name_faults(deployment, &dep_label));
    check_template_inputs(deployment, &definitions, &dep_label, out);
    check_transient_reads(deployment, &dep_label, out);
    check_message_decodes(deployment, &dep_label, out);
    check_raw_body_masking(deployment, &dep_label, out);
    check_redactor_declarations(deployment, &dep_label, out);
    check_never_initialized(deployment, &dep_label, out);
    for found in unrecognised_dedup_keys(deployment) {
        out.push(
            LintDiagnostic::error(
                sutra_bpmn::codes::PARSE_Q_SOURCE_DEDUP_KEY_UNRECOGNISED,
                found.describe_refusal(),
            )
            .at_node(&found.process, &found.node),
        );
    }
    check_validation_posture(deployment, &definitions, &dep_label, out);
    check_codec_manifests(deployment, &dep_label, out);
    check_codec_identity(deployment, &dep_label, out);
    check_navigation_paths(deployment, &definitions, &dep_label, out);
    check_output_conformance(deployment, &definitions, manifests, &dep_label, out);
    check_rules_applicability(deployment, &definitions, manifests, &dep_label, out);

    // Resolve every BPMN-anchored diagnostic's `file` from the process→source-file index in one
    // pass (the emit sites carry only the process/node anchor).
    attach_bpmn_files(deployment, out);
}

fn parse_channels(
    deployment: &LoadedDeployment,
    dep_label: &str,
    out: &mut Vec<LintDiagnostic>,
) -> Vec<ChannelDefinition> {
    let Some(yaml) = &deployment.channels_yaml else {
        return Vec::new();
    };
    // The reader path may carry no authoring labels; the channel Namespace shim needs
    // non-empty strings (runtime keying only — never archive identity).
    match load_channel_definitions(
        yaml.as_bytes(),
        &deployment.tenant,
        &deployment.module,
        &deployment.version,
        "channels.yaml",
    ) {
        Ok(defs) => defs,
        Err(diag) => {
            out.push(
                LintDiagnostic::error(
                    &diag.code.clone(),
                    format!("deployment {dep_label}: {}", diag.message),
                )
                .at_file("channels.yaml"),
            );
            Vec::new()
        }
    }
}

fn parse_stores(
    deployment: &LoadedDeployment,
    dep_label: &str,
    out: &mut Vec<LintDiagnostic>,
) -> Vec<StoreDefinition> {
    let Some(yaml) = &deployment.datastores_yaml else {
        return Vec::new();
    };
    match parse_datastores(yaml) {
        Ok(stores) => stores,
        Err(e) => {
            out.push(
                LintDiagnostic::error(
                    codes::CONFIG_DATASTORE_INVALID,
                    format!("deployment {dep_label}: datastores.yaml failed to load: {e}"),
                )
                .at_file("datastores.yaml"),
            );
            Vec::new()
        }
    }
}

/// A multi-process file must be fully effective: a partially shadowed/inherited file
/// cannot be materialised into archive `bpmn/**` without duplicating a process id.
fn check_partial_shadow(
    deployment: &LoadedDeployment,
    dep_label: &str,
    out: &mut Vec<LintDiagnostic>,
) {
    for (subpath, file) in &deployment.process_files {
        for pid in file.module.process_ids() {
            let effective = deployment
                .processes
                .get(pid)
                .is_some_and(|m| std::sync::Arc::ptr_eq(m, &file.module));
            if !effective {
                out.push(
                    LintDiagnostic::error(
                        codes::DEPLOY_BPMN_PARTIAL_SHADOW,
                        format!(
                            "deployment {dep_label}: bpmn/{subpath} defines process '{pid}', \
                             which is shadowed or not inherited while other processes of the \
                             same file are effective — a sealed archive cannot materialise a \
                             partially-effective file. Split the file or shadow/inherit all of \
                             its processes together."
                        ),
                    )
                    .at_process(pid),
                );
            }
        }
    }
}

/// The single rule slot `rules/**` (the former `decisions/` folder merged in) admits
/// `.dmn` (DMN decisions/tables) and `.srl` (the Sutra Rule Language DSL). Both
/// parse fail-closed: a `.dmn` that fails `DmnFileLoader::load` or a `.srl` that fails
/// `sutra_srl::parse` is a deploy ERROR (the runtime `SrlEngine` executes valid `.srl`).
fn check_rule_artifacts(
    deployment: &LoadedDeployment,
    dep_label: &str,
    out: &mut Vec<LintDiagnostic>,
) {
    let dmn_loader = sutra_dmn::DmnFileLoader::new();
    for (id, artifact) in &deployment.rules {
        if id.ends_with(".dmn") {
            if let Err(e) = dmn_loader.load(artifact.content.as_bytes()) {
                out.push(
                    LintDiagnostic::error(
                        &e.code.clone(),
                        format!(
                            "deployment {dep_label}: rules/{id} fails to parse: {}",
                            e.message
                        ),
                    )
                    .at_file(format!("rules/{id}")),
                );
            }
        } else if id.ends_with(".srl") {
            if let Err(e) = sutra_srl::parse(&artifact.content) {
                out.push(
                    LintDiagnostic::error(
                        &e.code.clone(),
                        format!(
                            "deployment {dep_label}: rules/{id} fails to parse: {}",
                            e.message
                        ),
                    )
                    .at_file(format!("rules/{id}")),
                );
            }
        } else {
            out.push(
                LintDiagnostic::error(
                    codes::DEPLOY_ARTIFACT_UNSUPPORTED,
                    format!(
                        "deployment {dep_label}: rules/{id} is neither a .dmn ruleset nor a .srl \
                         rule-DSL — rules/ admits .dmn and .srl only"
                    ),
                )
                .at_file(format!("rules/{id}")),
            );
        }
    }
}

/// `sutra` is the engine's reserved URN keyword. The FIRST-level subfolder under an
/// artifact folder becomes the first segment of a user codec URN (`schemas/<first>/…` →
/// `urn:<first>:…`), so a first-level `sutra` would produce a `urn:sutra:…` reference that
/// collides with the engine namespace. Reject it (case-insensitive) under every artifact
/// folder. A DEEPER `sutra` (`schemas/hr/sutra/…`) is fine and is NOT flagged.
fn check_reserved_first_level_folders(
    deployment: &LoadedDeployment,
    dep_label: &str,
    out: &mut Vec<LintDiagnostic>,
) {
    let folders: [(&str, Vec<&String>); 6] = [
        ("bpmn", deployment.process_files.keys().collect()),
        ("rules", deployment.rules.keys().collect()),
        ("templates", deployment.templates.keys().collect()),
        ("scripts", deployment.scripts.keys().collect()),
        ("redactors", deployment.redactors.keys().collect()),
        ("schemas", deployment.schema_files.keys().collect()),
    ];
    for (folder, subpaths) in folders {
        // A first-level FOLDER (not a bare top-level file) named `sutra` is the hazard.
        let hit = subpaths.iter().any(|sub| {
            sub.contains('/')
                && sub
                    .split('/')
                    .next()
                    .is_some_and(|first| first.eq_ignore_ascii_case("sutra"))
        });
        if hit {
            out.push(
                LintDiagnostic::error(
                    codes::CONFIG_RESERVED_FIRST_LEVEL_FOLDER,
                    format!(
                        "deployment {dep_label}: '{folder}/sutra/' — 'sutra' is a reserved \
                         namespace keyword and may not be a first-level subfolder under \
                         {folder}/ (it would collide with the engine's urn:sutra: namespace). \
                         Rename the folder; a deeper 'sutra' segment is allowed."
                    ),
                )
                .at_file(format!("{folder}/sutra")),
            );
        }
    }
}

/// A user codec (a `schemas/` codec-manifest) may not shadow an engine-provided (built-in)
/// codec name: the reference forms differ (`urn:<name>` vs `urn:sutra:codec:<name>`), but a
/// shared short name is a resolution hazard. Deploy-blocking.
///
/// EXCEPTION: a schema BUNDLE whose registered `schemaKind` equals the folder name shadows its
/// like-named built-in BY DESIGN — deployment-scoped override of that codec's schemas is the
/// bundle mechanism: the archive's mapping wins for its own deployment while
/// `channels.yaml` keeps binding the same codec URN. Shadowing an UNRELATED built-in
/// name remains the footgun this check exists for.
fn check_reserved_codec_names(
    deployment: &LoadedDeployment,
    dep_label: &str,
    out: &mut Vec<LintDiagnostic>,
) {
    for name in deployment.codecs.keys() {
        if builtin_codec_names().contains(name) {
            let is_like_named_bundle = deployment
                .schema_files
                .get(&format!("{name}/codec-manifest.yaml"))
                .and_then(|manifest| {
                    serde_yaml::from_str::<serde_yaml::Value>(&manifest.content)
                        .ok()?
                        .get("schemaKind")?
                        .as_str()
                        .map(str::to_owned)
                })
                .is_some_and(|kind| {
                    kind == *name && sutra_codec_schema::bundle::bundle_kind(&kind).is_some()
                });
            if is_like_named_bundle {
                continue;
            }
            out.push(
                LintDiagnostic::error(
                    codes::CONFIG_CODEC_RESERVED_NAME,
                    format!(
                        "deployment {dep_label}: user codec '{name}' (schemas/{}/) shadows the \
                         engine-provided codec '{name}' — built-in codec names are reserved. \
                         Rename the codec folder.",
                        name.replace(':', "/")
                    ),
                )
                .at_file(format!("schemas/{}", name.replace(':', "/"))),
            );
        }
    }
}

/// Every `.hbs` template/script/redactor must compile under the strict engine. `redactors/`
/// is HBS-only (a redactor is a single-engine artifact type, with no XSLT counterpart), so every
/// entry there is checked (the `.hbs`-only guard below is a no-op for it, kept for the
/// templates/scripts arms which also admit `.xsl`/`.xslt`).
fn check_templates_compile(
    deployment: &LoadedDeployment,
    dep_label: &str,
    out: &mut Vec<LintDiagnostic>,
) {
    let engine = HandlebarsTemplateEngine::new();
    for (folder, artifacts) in [
        ("templates", &deployment.templates),
        ("scripts", &deployment.scripts),
        ("redactors", &deployment.redactors),
    ] {
        for (id, artifact) in artifacts {
            if !id.ends_with(".hbs") {
                continue; // .xsl compile validation is engine-side (no Rust analyzer yet)
            }
            if let Err(e) = engine.check(artifact.content.as_bytes()) {
                out.push(
                    LintDiagnostic::error(
                        codes::CONFIG_MODULE_LAYOUT_INVALID,
                        format!("deployment {dep_label}: {folder}/{id} does not compile: {e}"),
                    )
                    .at_file(format!("{folder}/{id}")),
                );
            }
        }
    }
}

// ---- codec model ---------------------------------------------------------------------

/// The engine-provided (global) built-in codec + format names — the canonical sources are
/// [`sutra_codec_spi::builtin_codecs`] (schema-backed codecs) and [`sutra_codec_spi::builtin_formats`]
/// (the schema-less formats json/xml/yaml/raw-*/csv); this lint never hardcodes the set. All are
/// RESERVED (a user `schemas/` codec may not shadow one) and referenced as `urn:sutra:codec:<name>`
/// with an OPEN (non-enumerable) declared type set. Computed once.
fn builtin_codec_names() -> &'static BTreeSet<String> {
    static NAMES: std::sync::OnceLock<BTreeSet<String>> = std::sync::OnceLock::new();
    NAMES.get_or_init(|| {
        sutra_codec_spi::builtin_codecs()
            .iter()
            .map(|c| c.name().to_string())
            .chain(
                sutra_codec_spi::builtin_formats()
                    .iter()
                    .map(|f| f.name.to_string()),
            )
            .collect()
    })
}

/// The path-derived name a user codec reference resolves to (the key of
/// `deployment.codecs`). User codecs are referenced canonically as `urn:<path-derived>`
/// (e.g. `urn:transfer`, `urn:hr:employee`); a bare name (no `urn:` prefix) passes through.
fn user_codec_name(codec_ref: &str) -> &str {
    let r = codec_ref.trim();
    r.strip_prefix("urn:").unwrap_or(r)
}

/// The archive's own bundle codecs, by every reference that reaches them.
pub struct BundleCodecs {
    by_reference: BTreeMap<String, BundleRef>,
    /// Bundle folders whose kind this build does not serve.
    unserved: Vec<UnservedBundle>,
    /// Why nothing was built.
    fault: Option<CodecLoadError>,
    /// Every bundle folder's manifest as declared, built or not.
    declared: Vec<UnservedBundle>,
}

pub(crate) struct BundleRef {
    /// Made without `bind_refs`: a package check has no secrets.
    pub codec: Arc<dyn PayloadCodec>,
    pub preferred: String,
    pub deprecated: bool,
}

impl std::fmt::Debug for BundleCodecs {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("BundleCodecs")
            .field("references", &self.by_reference.keys())
            .field("unserved", &self.unserved)
            .field("fault", &self.fault)
            .finish_non_exhaustive()
    }
}

impl BundleCodecs {
    fn build(deployment: &LoadedDeployment) -> BundleCodecs {
        let files: BTreeMap<String, Vec<u8>> = deployment
            .schema_files
            .iter()
            .map(|(path, artifact)| (path.clone(), artifact.content.clone().into_bytes()))
            .collect();
        let mut codecs = BundleCodecs {
            by_reference: BTreeMap::new(),
            unserved: Vec::new(),
            fault: None,
            declared: sutra_codec_schema::declared_bundles(&files),
        };
        match sutra_codec_schema::plan_served_schema_bundles(&files) {
            Ok((planned, unserved)) => {
                codecs.unserved = unserved;
                for bundle in planned {
                    let codec = (bundle.make)();
                    let preferred = bundle.preferred();
                    for (reference, deprecated) in bundle.references() {
                        // A format is chosen before any codec is looked up.
                        let is_format = reference
                            .strip_prefix(CODEC_BUILTIN_URN_PREFIX)
                            .is_some_and(|short| builtin_format_names().contains(short));
                        if !is_format {
                            codecs.by_reference.insert(
                                sutra_executor::logical_of("codec", &reference),
                                BundleRef {
                                    codec: Arc::clone(&codec),
                                    preferred: preferred.clone(),
                                    deprecated,
                                },
                            );
                        }
                    }
                }
            }
            Err(fault) => codecs.fault = Some(fault),
        }
        codecs
    }

    /// The built bundle `reference` reaches; a bare name means `urn:sutra:codec:<name>`.
    pub(crate) fn get(&self, reference: &str) -> Option<&BundleRef> {
        self.by_reference
            .get(&sutra_executor::logical_of("codec", reference.trim()))
    }

    /// `reference` names a bundle of a package whose bundles did not build.
    fn silenced(&self, reference: &str) -> bool {
        self.fault.is_some() && find_bundle(&self.declared, reference).is_some()
    }

    /// The bundle declared in folder `local` (`':'`-separated). Its XSDs are its own: the engine
    /// registers no `urn:<folder>` codec for them.
    fn bundle_folder(&self, local: &str) -> Option<&UnservedBundle> {
        self.declared
            .iter()
            .find(|bundle| !bundle.kind.is_empty() && bundle.local_id == local)
    }

    /// What a package's bundles add to a "codec not found" message, as a suffix: the kind this
    /// build does not serve, or the reference to write instead of a bundle's folder path.
    fn not_found_reason(&self, reference: &str) -> Option<String> {
        let folder = self.bundle_folder(user_codec_name(reference));
        let unserved = find_bundle(&self.unserved, reference).or_else(|| {
            let local = &folder?.local_id;
            self.unserved.iter().find(|u| u.local_id == *local)
        });
        if let Some(bundle) = unserved {
            // The kind is free text from the package: keep it to one short line.
            let kind: String = bundle
                .kind
                .chars()
                .filter(|c| !c.is_control())
                .take(64)
                .collect();
            return Some(format!(
                " — schemas/{} declares kind '{kind}', which this build does not serve",
                bundle.local_id.replace(':', "/")
            ));
        }
        folder.map(|bundle| {
            format!(
                " — schemas/{} is a schema bundle: reference it as '{}'",
                bundle.local_id.replace(':', "/"),
                bundle.preferred()
            )
        })
    }
}

fn find_bundle<'a>(bundles: &'a [UnservedBundle], reference: &str) -> Option<&'a UnservedBundle> {
    let reference = reference.trim();
    if reference.is_empty() {
        return None;
    }
    let logical = sutra_executor::logical_of("codec", reference);
    bundles.iter().find(|bundle| {
        bundle
            .references()
            .iter()
            .any(|(r, _)| sutra_executor::logical_of("codec", r) == logical)
    })
}

fn bundle_codecs(deployment: &LoadedDeployment) -> &BundleCodecs {
    deployment
        .bundle_codecs
        .get_or_init(|| Arc::new(BundleCodecs::build(deployment)))
}

/// Reports what is wrong with how the package names its bundle codecs: a bundle that does not
/// build, a reference two codecs claim, a folder an alias left behind, an alias still in use.
fn check_codec_identity(
    deployment: &LoadedDeployment,
    dep_label: &str,
    out: &mut Vec<LintDiagnostic>,
) {
    let bundles = bundle_codecs(deployment);
    if let Some(fault) = &bundles.fault {
        let (code, detail) =
            match fault.code() {
                code @ (codes::CONFIG_CODEC_REFERENCE_CONFLICT
                | codes::CONFIG_CODEC_RETIRED_FOLDER) => (code, fault.message().to_string()),
                code => (
                    codes::CONFIG_CODEC_MANIFEST_REJECTED,
                    format!("{} [{code}]", fault.message()),
                ),
            };
        // A generic codec folder's manifest is also judged by `check_codec_manifests`.
        let reported = out.iter().any(|d| {
            d.code == codes::CONFIG_CODEC_MANIFEST_REJECTED && d.message.contains(fault.message())
        });
        if !reported {
            out.push(
                LintDiagnostic::error(code, format!("deployment {dep_label}: {detail}"))
                    .at_file("schemas"),
            );
        }
        return;
    }

    let mut used: BTreeMap<String, (String, BTreeSet<String>)> = BTreeMap::new();
    for (reference, file) in crate::codec_refs::codec_references(deployment) {
        let Some(bundle) = bundles.get(&reference).filter(|b| b.deprecated) else {
            continue;
        };
        // Name the alias as the manifest spells it: a bare name stands for the engine's form.
        let alias = if reference.starts_with("urn:") {
            reference
        } else {
            sutra_executor::logical_of("codec", &reference)
        };
        used.entry(alias)
            .or_insert_with(|| (bundle.preferred.clone(), BTreeSet::new()))
            .1
            .insert(file);
    }
    for (alias, (preferred, files)) in used {
        out.push(LintDiagnostic::warning(
            codes::CONFIG_CODEC_DEPRECATED_REFERENCE,
            format!(
                "deployment {dep_label}: codec reference '{alias}' is deprecated: write \
                 '{preferred}' (used in {})",
                files.into_iter().collect::<Vec<_>>().join(", ")
            ),
        ));
    }
}

/// What a channel's codec declares, for the uniqueness/conformance checks.
enum DeclaredTypes {
    /// No codec bound — schema-less ingress.
    NoCodec,
    /// A known codec with an open (non-enumerable) type set — message-standard codecs, media
    /// codecs.
    Open,
    /// A module structural codec with an enumerable root set.
    Closed(Vec<String>),
    /// The codec name resolves to nothing — deploy-blocking (posture upgrade).
    Unknown,
}

impl DeclaredTypes {
    fn as_list(&self) -> &[String] {
        match self {
            DeclaredTypes::Closed(types) => types,
            _ => &[],
        }
    }
}

fn declared_types(deployment: &LoadedDeployment, codec_name: &str) -> DeclaredTypes {
    let name = codec_name.trim();
    if name.is_empty() {
        return DeclaredTypes::NoCodec;
    }
    // The package's own bundle first, as at run time: its types are the ones that will run.
    let bundles = bundle_codecs(deployment);
    if let Some(bundle) = bundles.get(name) {
        let mut declared = bundle.codec.declared_message_types();
        if declared.is_empty() {
            return DeclaredTypes::Open;
        }
        declared.sort();
        return DeclaredTypes::Closed(declared);
    }
    if bundles.silenced(name) {
        return DeclaredTypes::Open;
    }
    // Engine-provided / global codecs — the reserved `urn:sutra:codec:<name>` reference or a
    // bare short name (`raw-text`, a message-standard codec's name), mirroring
    // `CodecRegistry::find`. A built-in whose `declared_message_types()` is non-empty (a
    // rail-variant envelope codec: its message types are the closed wrapper-element set) is
    // ENUMERABLE and verified against; an empty declaration (a codec whose types are
    // namespace slugs, the schema-less formats) stays Open.
    let builtin_short = name.strip_prefix(CODEC_BUILTIN_URN_PREFIX).unwrap_or(name);
    if builtin_codec_names().contains(builtin_short) {
        let mut declared: Vec<String> = sutra_codec_spi::builtin_codecs()
            .iter()
            .find(|c| c.name() == builtin_short)
            .map(|c| c.declared_message_types())
            .unwrap_or_default();
        if declared.is_empty() {
            return DeclaredTypes::Open;
        }
        declared.sort();
        return DeclaredTypes::Closed(declared);
    }
    // A module schema codec must be referenced the way the RUNTIME registers it: `urn:<folder>`
    // (sutra_engine::assembly builds the registry with `format!("urn:{name}")`). Accepting the
    // bare folder name here was a FALSE GREEN of the worst kind — `sutra package` succeeded and
    // the deployment then answered every message with a 500
    // (SUTRA.INBOUND.CODEC_NOT_FOUND: "Known: [\"urn:sample\"]"), which is a package-time
    // check failing at its one job. So the bare form is now rejected, and the diagnostic names
    // the form to write.
    let local = user_codec_name(name);
    if bundles.bundle_folder(local).is_none() {
        if name == local && deployment.codecs.contains_key(local) {
            return DeclaredTypes::Unknown; // bare name: resolvable here, unresolvable at runtime
        }
        if let Some(xsds) = deployment.codecs.get(local) {
            let refs: Vec<&[u8]> = xsds.iter().map(|a| a.content.as_bytes()).collect();
            let compiled = sutra_codec_schema::StructuralCodec::compile(name, &refs);
            let mut roots: Vec<String> = compiled.roots().iter().cloned().collect();
            roots.sort();
            return DeclaredTypes::Closed(roots);
        }
    }
    // While a manifest is at fault, what it would have named is unknown: that fault is the finding.
    if bundles.fault.is_some() {
        return DeclaredTypes::Open;
    }
    DeclaredTypes::Unknown
}

/// The navigation shape of one pinned message type against the channel's codec — obtained by
/// asking the CODEC itself ([`sutra_codec_spi::PayloadCodec::shape_of`]), never per-standard
/// hardcodes. Opaque / format-only codecs (xml/json/yaml/csv/raw-*) answer `None`; the
/// schema-aware message-standard codecs (supplied by proprietary extension crates) and a user
/// schema-backed codec answer their shape — every one of them automatically.
fn resolve_shape(
    deployment: &LoadedDeployment,
    codec_name: &str,
    message_type: &str,
) -> Option<SchemaShape> {
    resolve_codec_for_shape(deployment, codec_name)?.shape_of(Some(message_type))
}

/// Resolve a channel's codec reference to a codec INSTANCE for shape introspection: a global
/// built-in (the reserved `urn:sutra:codec:<name>` or a bare short name) from the canonical
/// [`sutra_codec_spi::builtin_codecs`] set, or a user schema-backed
/// [`sutra_codec_schema::StructuralCodec`] compiled from the deployment's `schemas/<name>/` XSDs (the
/// validating build, so its `shape_of` resolves). Conservative fail-closed: an XSD outside the
/// `sutra_xsd` subset yields `None` (an Unverifiable WARNING upstream, never a false ERROR).
fn resolve_codec_for_shape(
    deployment: &LoadedDeployment,
    codec_name: &str,
) -> Option<Arc<dyn PayloadCodec>> {
    let name = codec_name.trim();
    let bundles = bundle_codecs(deployment);
    if let Some(bundle) = bundles.get(name) {
        return Some(Arc::clone(&bundle.codec));
    }
    if bundles.silenced(name) {
        return None;
    }
    let short = name.strip_prefix(CODEC_BUILTIN_URN_PREFIX).unwrap_or(name);
    if let Some(codec) = sutra_codec_spi::builtin_codecs()
        .into_iter()
        .find(|c| c.name() == short)
    {
        return Some(codec);
    }
    let local = user_codec_name(name);
    if bundles.bundle_folder(local).is_some() {
        return None;
    }
    let xsds = deployment.codecs.get(local)?;
    let refs: Vec<&[u8]> = xsds.iter().map(|a| a.content.as_bytes()).collect();
    // The validating build retains the compiled schema set that `shape_of` navigates; `formats`
    // affects only decode/content-types (not the shape), so a minimal `xml` is passed.
    sutra_codec_schema::StructuralCodec::compile_with_formats(name, &refs, &["xml"])
        .ok()
        .map(|codec| Arc::new(codec) as Arc<dyn PayloadCodec>)
}

/// What a channel's codec declares about the ATTRIBUTES it can report — the vocabulary a
/// `<q:source filterExpression>` is checked against, and the sibling of [`DeclaredTypes`].
enum DeclaredAttributes {
    /// No codec bound — schema-less ingress, nothing to check against.
    NoCodec,
    /// The codec declares no attributes, so its key set is OPEN: a predicate over it is
    /// unverifiable, never provably wrong.
    Open,
    /// A CLOSED key set, keyed by attribute name. Each spec's own `domain` closes or leaves open
    /// the value side independently.
    Closed(BTreeMap<String, AttributeSpec>),
    /// The codec name resolves to nothing — already deploy-blocking as `INBOUND_CODEC_NOT_FOUND`,
    /// so the predicate checks stay silent rather than piling a second fault on one cause.
    Unknown,
}

/// Resolve the attribute vocabulary a subscriber's predicate is checked against.
///
/// `pinned_type` is the subscriber's `messageTypeValue`. When it pins nothing the answer is the
/// UNION over the codec's declared message types, with `required` degraded to `false`: an
/// attribute that only some types carry is still spellable, and claiming it is always present
/// would make a legitimate predicate look wrong. A key whose declared KIND differs between two
/// types degrades the whole resolution to [`DeclaredAttributes::Open`] — a union of
/// contradictory kinds is not a vocabulary, and guessing one would manufacture a type mismatch.
fn declared_attributes(
    deployment: &LoadedDeployment,
    codec_name: &str,
    pinned_type: Option<&str>,
) -> DeclaredAttributes {
    match declared_types(deployment, codec_name) {
        DeclaredTypes::NoCodec => return DeclaredAttributes::NoCodec,
        DeclaredTypes::Unknown => return DeclaredAttributes::Unknown,
        DeclaredTypes::Open | DeclaredTypes::Closed(_) => {}
    }
    // No instance (an XSD outside the parsed subset) — conservative: open, never a false error.
    let Some(codec) = resolve_codec_for_shape(deployment, codec_name) else {
        return DeclaredAttributes::Open;
    };
    let specs = match pinned_type {
        Some(message_type) => codec.declared_attributes(Some(message_type)),
        None => {
            let types = codec.declared_message_types();
            if types.is_empty() {
                codec.declared_attributes(None)
            } else {
                let mut union: BTreeMap<String, AttributeSpec> = BTreeMap::new();
                for message_type in &types {
                    for spec in codec.declared_attributes(Some(message_type)) {
                        match union.get_mut(&spec.key) {
                            None => {
                                union.insert(
                                    spec.key.clone(),
                                    AttributeSpec {
                                        required: false,
                                        ..spec
                                    },
                                );
                            }
                            Some(existing) => {
                                if existing.kind != spec.kind {
                                    return DeclaredAttributes::Open;
                                }
                                // One open value side opens the union's.
                                if existing.domain.is_empty() || spec.domain.is_empty() {
                                    existing.domain.clear();
                                } else {
                                    for literal in spec.domain {
                                        if !existing.domain.contains(&literal) {
                                            existing.domain.push(literal);
                                        }
                                    }
                                }
                            }
                        }
                    }
                }
                union.into_values().collect()
            }
        }
    };
    if specs.is_empty() {
        return DeclaredAttributes::Open;
    }
    DeclaredAttributes::Closed(specs.into_iter().map(|s| (s.key.clone(), s)).collect())
}

// ---- channel declaration checks --------------------------------------------------------

fn check_channel_declarations(
    deployment: &LoadedDeployment,
    definitions: &[ChannelDefinition],
    dep_label: &str,
    out: &mut Vec<LintDiagnostic>,
) {
    let mut seen = BTreeSet::new();
    for def in definitions {
        let name = &def.binding.channel_name;
        if !seen.insert(name.clone()) {
            out.push(
                LintDiagnostic::error(
                    sutra_channels::codes::CHANNEL_NAME_COLLISION,
                    format!("deployment {dep_label}: channel '{name}' is declared more than once"),
                )
                .at_named("channels.yaml", name),
            );
        }
        // Codec must resolve — every codec is a built-in crate now (fail-closed upgrade
        // over the reference CLI's advise-don't-gatekeep posture for unresolvable codecs).
        if matches!(
            declared_types(deployment, &def.binding.codec),
            DeclaredTypes::Unknown
        ) {
            out.push(
                LintDiagnostic::error(
                    codes::INBOUND_CODEC_NOT_FOUND,
                    format!(
                        "deployment {dep_label}: channel '{name}' binds codec '{}', which is \
                         neither a bundled codec nor a module schema codec of namespace '{}'{}",
                        def.binding.codec,
                        deployment.namespace,
                        // The near-miss worth naming: a schemas/<folder> codec referenced without
                        // the `urn:` prefix the runtime registers it under.
                        if let Some(reason) =
                            bundle_codecs(deployment).not_found_reason(&def.binding.codec)
                        {
                            reason
                        } else if deployment.codecs.contains_key(def.binding.codec.trim()) {
                            format!(
                                " — the schema codec exists; reference it as 'urn:{}'",
                                def.binding.codec.trim()
                            )
                        } else {
                            String::new()
                        }
                    ),
                )
                .at_named("channels.yaml", name),
            );
        }
        if def.is_outbound() {
            // Outbound targets resolve fail-closed: transport + scheme-bearing bind.
            if !def.has_transport() {
                out.push(
                    LintDiagnostic::error(
                        codes::DEPLOY_CHANNEL_OUTBOUND_INVALID,
                        format!(
                            "deployment {dep_label}: outbound channel '{name}' declares no \
                             transport"
                        ),
                    )
                    .at_named("channels.yaml", name),
                );
            }
            match def
                .bind_spec
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
            {
                None => out.push(
                    LintDiagnostic::error(
                        codes::DEPLOY_CHANNEL_OUTBOUND_INVALID,
                        format!(
                            "deployment {dep_label}: outbound channel '{name}' declares no \
                             'bind' destination URI"
                        ),
                    )
                    .at_named("channels.yaml", name),
                ),
                Some(bind) => {
                    // `${ENV}` indirection resolves at engine startup; only a literal
                    // bind can be scheme-checked here.
                    if !bind.contains("${") && sutra_channels::sink::scheme_of(bind).is_none() {
                        out.push(
                            LintDiagnostic::error(
                                codes::DEPLOY_CHANNEL_OUTBOUND_INVALID,
                                format!(
                                    "deployment {dep_label}: outbound channel '{name}' bind \
                                     '{bind}' has no URI scheme — a MessageSink resolves \
                                     destinations by scheme"
                                ),
                            )
                            .at_named("channels.yaml", name),
                        );
                    }
                    // A `local://<target>` bind (in-process routing) or a `pull://<target>` bind
                    // (park for a worker, then deliver its RESULT) must name a real
                    // `transport: local` inbound channel of the SAME deployment — both hops
                    // dispatch to it in-process, so an unknown target would poison every send
                    // (`local`) or every completion (`pull`). Co-deployed collaboration = one
                    // deployment (`definitions`).
                    if matches!(
                        sutra_channels::sink::scheme_of(bind),
                        Some("local") | Some(sutra_channels::PULL_SCHEME)
                    ) {
                        let target = local_bind_target(bind);
                        let target_declared = definitions.iter().any(|d| {
                            !d.is_outbound()
                                && d.transport.as_deref() == Some("local")
                                && d.binding.channel_name == target
                        });
                        if !target_declared {
                            out.push(
                                LintDiagnostic::error(
                                    codes::CONFIG_CHANNEL_LOCAL_TARGET_UNKNOWN,
                                    format!(
                                        "deployment {dep_label}: outbound channel '{name}' binds \
                                         '{bind}', but no 'transport: local' inbound channel \
                                         named '{target}' is declared in this deployment"
                                    ),
                                )
                                .at_named("channels.yaml", name),
                            );
                        }
                    }
                }
            }
        } else if !def.has_transport() && def.transport.is_none() {
            out.push(
                LintDiagnostic::warning(
                    codes::CONFIG_CHANNEL_INERT,
                    format!(
                        "deployment {dep_label}: channel '{name}' declares no transport — \
                         nothing can deliver into it"
                    ),
                )
                .at_named("channels.yaml", name),
            );
        }
    }
}

/// The target inbound-channel name a `local://<target>` or `pull://<target>` bind names — the
/// last path segment (a bare `local://orders-in` and a qualified
/// `local://<module_key>/orders-in` both yield `orders-in`). Both schemes share the grammar
/// because they name the same thing: the inbound channel the hop lands on.
fn local_bind_target(bind: &str) -> &str {
    bind.strip_prefix("local://")
        .or_else(|| bind.strip_prefix("pull://"))
        .map(|rest| rest.rsplit('/').next().unwrap_or(rest))
        .unwrap_or(bind)
}

/// Resolve a `<q:send channel=X>` to the inbound channel the consumer listens on. When X names a
/// declared `direction: outbound` channel binding `local://<target>` (in-process routing) or
/// `pull://<target>` (parked for a worker, whose RESULT lands there), the hop delivers to
/// <target>, so a correlation link resolves against <target>; any other X (a direct channel, or
/// an outbound bind on another scheme) resolves to itself.
fn resolve_local_send_target<'a>(
    definitions: &'a [ChannelDefinition],
    channel: &'a str,
) -> &'a str {
    for def in definitions {
        if def.is_outbound() && def.binding.channel_name == channel {
            if let Some(bind) = def.bind_spec.as_deref() {
                if matches!(
                    sutra_channels::sink::scheme_of(bind),
                    Some("local") | Some(sutra_channels::PULL_SCHEME)
                ) {
                    return local_bind_target(bind);
                }
            }
            break;
        }
    }
    channel
}

// ---- channel uniqueness suite --------------------------------------------------------------

/// The four documented escapes from a selector diagnostic, in the order a diagnostic must list
/// them. There is deliberately NO per-source override: an `allow-overlap` attribute would turn a
/// package-time proof into a runtime coin-flip on process-id ordering.
const SELECTOR_ESCAPES: &str = "rewrite the predicate into the recognised form (and / or / not \
                                over `attr.<key>` equality, `!=`, `in [..]`, a relational \
                                operator on a numerically-declared attribute, or `matches()` \
                                over a closed declared domain); split the channel; make the \
                                message-type clauses distinct; or declare the channel \
                                `broadcast: true`";

/// One subscriber's analysed `<q:source filterExpression>`.
struct SelectPredicate {
    /// The predicate source, for the diagnostic text.
    source_text: String,
    /// The parsed AST — `None` when the text does not parse. The parse failure itself is already
    /// reported by [`check_feel_sites`], so the vocabulary checks stay quiet on it rather than
    /// reporting one fault twice.
    expr: Option<sutra_feel::ast::FeelExpr>,
    analysis: Analysis,
}

struct Subscriber<'a> {
    process_id: &'a str,
    node_id: &'a str,
    source: &'a SourceBinding,
    /// The process's `<q:process idempotent>` assertion: a flow that says a second run is safe
    /// needs no dedup key to be told about.
    idempotent: bool,
    /// Filled in by [`check_channel_uniqueness`], which is the first place that knows the
    /// channel's codec and so the vocabulary to analyse against. `None` = no `filterExpression`.
    predicate: Option<SelectPredicate>,
}

/// The analysis of a subscriber that declares no predicate: one cube constraining nothing, i.e.
/// eligible for every message its message-type clause admits.
fn catch_all_analysis() -> &'static Analysis {
    static ANY: std::sync::OnceLock<Analysis> = std::sync::OnceLock::new();
    ANY.get_or_init(|| Analysis::Cubes(vec![Cube::any()]))
}

impl Subscriber<'_> {
    fn value(&self) -> Option<&str> {
        self.source.message_type_value.as_deref()
    }
    fn pattern(&self) -> Option<&str> {
        self.source.message_type_pattern.as_deref()
    }
    /// The predicate's cube set, or the catch-all when it declares none.
    fn analysis(&self) -> &Analysis {
        match &self.predicate {
            Some(predicate) => &predicate.analysis,
            None => catch_all_analysis(),
        }
    }
    fn has_predicate(&self) -> bool {
        self.predicate.is_some()
    }
}

fn subscribers_of<'a>(deployment: &'a LoadedDeployment, channel: &str) -> Vec<Subscriber<'a>> {
    let mut subs = Vec::new();
    let mut seen = BTreeSet::new();
    for module in deployment.processes.values() {
        for process in module.processes() {
            if !seen.insert(process.id.clone()) {
                continue; // multi-process Arc shared across pid keys
            }
            for node in process.nodes() {
                if let Node::StartEvent { id, channels, .. } = node {
                    if !channels.iter().any(|c| c == channel) {
                        continue;
                    }
                    if let Some(source) = process.bindings_for(id).source() {
                        if source.channel == channel {
                            subs.push(Subscriber {
                                process_id: &process.id,
                                node_id: id,
                                source,
                                idempotent: process.idempotent,
                                predicate: None,
                            });
                        }
                    }
                }
            }
        }
    }
    subs
}

/// Whether a wait node (a message catch, a receive or user task, a channel-call's reply) of
/// some process takes its messages from `channel` — a relay-only channel is not inert.
fn waits_on(deployment: &LoadedDeployment, channel: &str) -> bool {
    deployment.processes.values().any(|module| {
        module.processes().iter().any(|process| {
            let mut waits = false;
            visit_nodes(process, &mut |owner, node| {
                waits |= !matches!(node, Node::StartEvent { .. })
                    && owner
                        .bindings_for(node.id())
                        .source()
                        .is_some_and(|source| source.channel == channel);
            });
            waits
        })
    })
}

fn full_match(message_type: &str, pattern: &str) -> bool {
    Regex::new(&format!("^(?:{pattern})$"))
        .map(|re| re.is_match(message_type))
        .unwrap_or(false) // a malformed pattern matches nothing here
}

/// Analyse one subscriber's `filterExpression` against the channel's declared vocabulary.
///
/// An unparseable predicate is `Opaque`: `check_feel_sites` owns the parse diagnostic, and
/// treating it as analysable here would be the unsound direction.
fn analyse_predicate(source_text: &str, vocabulary: &DeclaredAttributes) -> SelectPredicate {
    let specs = match vocabulary {
        DeclaredAttributes::Closed(specs) => specs.clone(),
        _ => BTreeMap::new(),
    };
    match sutra_feel::expressions::parse(source_text) {
        Ok(expr) => {
            let analysis = selector::analyse(&expr, &specs);
            SelectPredicate {
                source_text: source_text.to_string(),
                expr: Some(expr),
                analysis,
            }
        }
        Err(e) => SelectPredicate {
            source_text: source_text.to_string(),
            expr: None,
            analysis: Analysis::Opaque {
                construct: format!("a predicate that does not parse ({})", e.message),
                offset: 0,
            },
        },
    }
}

/// `uncorrelated: start: <processId>` names a process of this deployment that has a start event
/// on the channel — otherwise an uncorrelated message would have nowhere to go.
fn check_uncorrelated_routes(
    deployment: &LoadedDeployment,
    definitions: &[ChannelDefinition],
    dep_label: &str,
    out: &mut Vec<LintDiagnostic>,
) {
    for def in definitions {
        let Some(process_id) = def.binding.uncorrelated_start() else {
            continue;
        };
        let channel = &def.binding.channel_name;
        let exists = deployment
            .processes
            .values()
            .any(|module| module.processes().iter().any(|p| p.id == process_id));
        let problem = if !exists {
            Some(format!(
                "deployment {dep_label}: channel '{channel}' uncorrelated start names process \
                 '{process_id}', which is not a process of this deployment"
            ))
        } else if !subscribers_of(deployment, channel)
            .iter()
            .any(|sub| sub.process_id == process_id)
        {
            Some(format!(
                "deployment {dep_label}: channel '{channel}' uncorrelated start names process \
                 '{process_id}', which has no start event on channel '{channel}' (add a start \
                 event with <q:source channel=\"{channel}\"/>)"
            ))
        } else {
            None
        };
        if let Some(message) = problem {
            out.push(
                LintDiagnostic::error(
                    sutra_channels::codes::CONFIG_CHANNEL_UNCORRELATED_INVALID,
                    message,
                )
                .at_named("channels.yaml", channel),
            );
        }
    }
}

fn check_channel_uniqueness(
    deployment: &LoadedDeployment,
    definitions: &[ChannelDefinition],
    dep_label: &str,
    out: &mut Vec<LintDiagnostic>,
) {
    for def in definitions {
        if def.is_outbound() {
            continue;
        }
        let channel = &def.binding.channel_name;
        let mut subscribers = subscribers_of(deployment, channel);
        // The start events an `uncorrelated: start` reserves take only messages no wait
        // correlates, so they never compete with the channel's ordinary starts.
        if let Some(reserved) = def.binding.uncorrelated_start() {
            subscribers.retain(|sub| sub.process_id != reserved);
        }
        if subscribers.is_empty() {
            // A relay-only channel (its messages resume a waiting instance) has no start
            // subscriber, and is not inert. Neither is a channel another channel names as its
            // `session-end: on-message` — its messages correlate to an instance and release
            // that instance's slots, with no wait in the flow taking them.
            let ends_a_session = definitions.iter().any(|other| {
                other
                    .binding
                    .session_end
                    .as_ref()
                    .and_then(|end| end.on_message.as_deref())
                    == Some(channel.as_str())
            });
            if !waits_on(deployment, channel) && !ends_a_session {
                out.push(
                    LintDiagnostic::warning(
                        codes::CONFIG_CHANNEL_INERT,
                        format!(
                            "deployment {dep_label}: channel '{channel}' has no <q:source> \
                             subscriber — nothing handles its messages"
                        ),
                    )
                    .at_named("channels.yaml", channel),
                );
            }
            continue;
        }
        let declared = declared_types(deployment, &def.binding.codec);
        let declared_list = declared.as_list().to_vec();
        let codec_label = if def.binding.codec.trim().is_empty() {
            "none".to_string()
        } else {
            def.binding.codec.clone()
        };

        // Each subscriber's predicate is analysed against the vocabulary its OWN pinned message
        // type scopes (an unpinned source gets the union over the codec's declared types).
        for sub in &mut subscribers {
            let Some(text) = sub.source.filter_expression.as_deref() else {
                continue;
            };
            let vocabulary = declared_attributes(
                deployment,
                &def.binding.codec,
                sub.source.message_type_value.as_deref(),
            );
            let predicate = analyse_predicate(text, &vocabulary);
            check_select_vocabulary(
                sub.process_id,
                sub.node_id,
                channel,
                &codec_label,
                &vocabulary,
                &predicate,
                dep_label,
                out,
            );
            sub.predicate = Some(predicate);
        }

        // ERROR — a predicate no message can satisfy: a dead start event, reported whether or
        // not the channel has other subscribers (the same posture as a `messageTypeValue` pin
        // that can never match).
        for sub in &subscribers {
            let Some(predicate) = &sub.predicate else {
                continue;
            };
            if predicate.analysis.is_unsatisfiable() {
                out.push(
                    LintDiagnostic::error(
                        codes::CHANNEL_SELECTOR_UNSATISFIABLE,
                        format!(
                            "deployment {dep_label}: process '{}' subscribes to channel \
                             '{channel}' with filterExpression '{}', which no message can \
                             satisfy — its conjuncts contradict each other (or exclude every \
                             value the codec declares), so the start event is dead",
                            sub.process_id, predicate.source_text
                        ),
                    )
                    .at_node(sub.process_id, sub.node_id),
                );
            }
        }

        // WARN — schema-less channel: no message type can be derived.
        if declared_list.is_empty() && !matches!(declared, DeclaredTypes::Unknown) {
            out.push(
                LintDiagnostic::warning(
                    codes::CHANNEL_NO_SCHEMA,
                    format!(
                        "deployment {dep_label}: channel '{channel}' has {} subscriber(s) but \
                         its codec ({codec_label}) declares no message types — no type can be \
                         derived, so only a catch-all <q:source> can match. Schema-less \
                         ingress is legitimate; this warns so it is explicit.",
                        subscribers.len()
                    ),
                )
                .at_named("channels.yaml", channel),
            );
        }

        // WARN — a messageTypePattern matching more than one declared type.
        for sub in &subscribers {
            let Some(pattern) = sub.pattern() else {
                continue;
            };
            let matched: Vec<&String> = declared_list
                .iter()
                .filter(|t| full_match(t, pattern))
                .collect();
            if matched.len() > 1 {
                out.push(
                    LintDiagnostic::warning(
                        codes::CHANNEL_AMBIGUOUS_PATTERN,
                        format!(
                            "deployment {dep_label}: channel '{channel}': process '{}' declares \
                             messageTypePattern '{pattern}', which matches {} of the codec's \
                             message types {matched:?} — the one-process-per-type intent is \
                             blurred",
                            sub.process_id,
                            matched.len()
                        ),
                    )
                    .at_process(sub.process_id),
                );
            }
        }

        // Message-type pin must be declarable on a closed codec.
        for sub in &subscribers {
            if let Some(value) = sub.value() {
                if !declared_list.is_empty() && !declared_list.iter().any(|t| t == value) {
                    out.push(
                        LintDiagnostic::error(
                            codes::CONFIG_BPMN_MESSAGE_TYPE_UNKNOWN,
                            format!(
                                "deployment {dep_label}: process '{}' pins messageTypeValue \
                                 '{value}' on channel '{channel}', but the codec's declared \
                                 types are {declared_list:?} — the pin can never match",
                                sub.process_id
                            ),
                        )
                        .at_process(sub.process_id),
                    );
                }
            }
        }

        // WARN — a subscriber that gets its own copy, with no dedup key anything reads.
        let own_copy = receives_its_own_copy(def);
        if own_copy {
            check_redelivery_dedup(channel, def, &subscribers, dep_label, out);
        } else if redelivers_point_to_point(def) {
            check_queue_redelivery_dedup(channel, def, &subscribers, dep_label, out);
        }

        // ERROR — non-broadcast uniqueness (broadcast channels are exempt: pub/sub, so any
        // predicate including an opaque one is accepted there).
        if !def.binding.broadcast {
            check_non_broadcast_uniqueness(
                channel,
                &subscribers,
                &declared_list,
                dep_label,
                own_copy,
                out,
            );
        }
    }

    check_replies(deployment, definitions, dep_label, out);
}

/// The four `SELECT_*` vocabulary checks for one subscriber's predicate.
///
/// They run independently of the disjointness tier — including on an OPAQUE predicate, because
/// [`selector::attribute_refs`] / [`selector::attribute_comparisons`] see inside the constructs
/// the analyser refuses. A typo in a key is worth catching whether or not the predicate as a
/// whole is in the recognised form.
#[allow(clippy::too_many_arguments)]
fn check_select_vocabulary(
    process_id: &str,
    node_id: &str,
    channel: &str,
    codec_label: &str,
    vocabulary: &DeclaredAttributes,
    predicate: &SelectPredicate,
    dep_label: &str,
    out: &mut Vec<LintDiagnostic>,
) {
    let Some(expr) = &predicate.expr else {
        return; // the parse failure is `check_feel_sites`'s diagnostic
    };
    let text = &predicate.source_text;
    let specs = match vocabulary {
        // `INBOUND_CODEC_NOT_FOUND` already blocks the deployment; a second code on one cause is
        // noise.
        DeclaredAttributes::Unknown => return,
        DeclaredAttributes::NoCodec | DeclaredAttributes::Open => {
            let mut keys: Vec<String> = selector::attribute_refs(expr)
                .into_iter()
                .map(|r| r.key)
                .collect();
            keys.sort();
            keys.dedup();
            if !keys.is_empty() {
                out.push(
                    LintDiagnostic::warning(
                        codes::CONFIG_BPMN_SELECT_UNVERIFIABLE,
                        format!(
                            "deployment {dep_label}: process '{process_id}' filters channel \
                             '{channel}' on attr.{keys:?}, but its codec ({codec_label}) \
                             declares no attributes — the predicate's keys and values cannot be \
                             verified. Declaring the codec's attribute vocabulary turns a typo \
                             here into a package-time error; an open vocabulary is \
                             unverifiable, not wrong."
                        ),
                    )
                    .at_node(process_id, node_id),
                );
            }
            return;
        }
        DeclaredAttributes::Closed(specs) => specs,
    };

    let declared_keys: Vec<&String> = specs.keys().collect();
    let mut reported_keys: BTreeSet<String> = BTreeSet::new();
    for reference in selector::attribute_refs(expr) {
        match specs.get(&reference.key) {
            None => {
                if !reported_keys.insert(reference.key.clone()) {
                    continue;
                }
                let hint = match selector::nearest_key(&reference.key, specs.keys()) {
                    Some(near) => format!(" — did you mean 'attr.{near}'?"),
                    None => String::new(),
                };
                out.push(
                    LintDiagnostic::error(
                        codes::CONFIG_BPMN_SELECT_ATTRIBUTE_UNKNOWN,
                        format!(
                            "deployment {dep_label}: process '{process_id}' filters channel \
                             '{channel}' on 'attr.{}' (offset {} in '{text}'), but its codec \
                             ({codec_label}) declares only {declared_keys:?} — the comparison \
                             can never be true{hint}",
                            reference.key, reference.start
                        ),
                    )
                    .at_node(process_id, node_id),
                );
            }
            Some(spec) if reference.numeric && !is_numeric_kind(spec.kind) => {
                out.push(
                    LintDiagnostic::error(
                        codes::CONFIG_BPMN_SELECT_TYPE_MISMATCH,
                        format!(
                            "deployment {dep_label}: process '{process_id}' applies a relational \
                             operator to 'attr.{}' (offset {} in '{text}') on channel \
                             '{channel}', but its codec ({codec_label}) declares that attribute \
                             {} — a relational comparison needs a numeric attribute",
                            reference.key,
                            reference.start,
                            selector::kind_name(spec.kind)
                        ),
                    )
                    .at_node(process_id, node_id),
                );
            }
            Some(_) => {}
        }
    }

    for comparison in selector::attribute_comparisons(expr) {
        let Some(spec) = specs.get(&comparison.key) else {
            continue; // already reported as an unknown key
        };
        if !comparison.literal.matches_kind(spec.kind) {
            out.push(
                LintDiagnostic::error(
                    codes::CONFIG_BPMN_SELECT_TYPE_MISMATCH,
                    format!(
                        "deployment {dep_label}: process '{process_id}' compares 'attr.{}' \
                         against {} (offset {} in '{text}') on channel '{channel}', but its \
                         codec ({codec_label}) declares that attribute {} — a FEEL comparison \
                         across types is null, so the start event can never match",
                        comparison.key,
                        comparison.literal,
                        comparison.start,
                        selector::kind_name(spec.kind)
                    ),
                )
                .at_node(process_id, node_id),
            );
            continue;
        }
        if let Some(domain) = selector::closed_domain(spec) {
            if !domain.contains(&comparison.literal) {
                let permitted: Vec<String> = domain.iter().map(|v| v.to_string()).collect();
                out.push(
                    LintDiagnostic::error(
                        codes::CONFIG_BPMN_SELECT_VALUE_UNKNOWN,
                        format!(
                            "deployment {dep_label}: process '{process_id}' compares 'attr.{}' \
                             against {} (offset {} in '{text}') on channel '{channel}', but its \
                             codec ({codec_label}) declares that attribute can only be one of \
                             [{}] — the comparison can never be true",
                            comparison.key,
                            comparison.literal,
                            comparison.start,
                            permitted.join(", ")
                        ),
                    )
                    .at_node(process_id, node_id),
                );
            }
        }
    }
}

fn is_numeric_kind(kind: sutra_codec_spi::AttributeKind) -> bool {
    matches!(
        kind,
        sutra_codec_spi::AttributeKind::Integer | sutra_codec_spi::AttributeKind::Decimal
    )
}

/// The verdict for a set of subscribers the message-type tier could NOT separate.
enum GroupVerdict {
    /// Every pair is provably disjoint by its predicate.
    Disjoint,
    /// Some pair provably co-matches one message; the witness is the assignment (empty = any
    /// message at all).
    Overlap(BTreeMap<String, String>),
    /// Some pair's predicate left the Recognised Predicate Normal Form, so neither verdict can
    /// be proven.
    Unanalysable {
        process: String,
        node: String,
        construct: String,
        offset: usize,
        predicate: String,
    },
}

/// The ONE disjointness procedure. Callers supply a group the message-type clauses do not
/// separate (so `mt_disjoint` is already false for every pair in it) and this answers the
/// `pred_disjoint` half of `mt_disjoint ∨ pred_disjoint`. A provable overlap outranks an
/// unanalysable one: it is the stronger fault and the more actionable message.
fn group_verdict(group: &[&Subscriber<'_>]) -> GroupVerdict {
    let mut unanalysable: Option<GroupVerdict> = None;
    for (i, a) in group.iter().enumerate() {
        for b in &group[i + 1..] {
            match selector::pred_disjoint(a.analysis(), b.analysis()) {
                selector::Disjointness::Disjoint => {}
                selector::Disjointness::Overlap(witness) => return GroupVerdict::Overlap(witness),
                selector::Disjointness::Unanalysable { construct, offset } => {
                    if unanalysable.is_none() {
                        // Name the side that is actually opaque — a subscriber with no
                        // predicate never is.
                        let culprit = if a.analysis().is_opaque() { a } else { b };
                        unanalysable = Some(GroupVerdict::Unanalysable {
                            process: culprit.process_id.to_string(),
                            node: culprit.node_id.to_string(),
                            construct,
                            offset,
                            predicate: culprit
                                .predicate
                                .as_ref()
                                .map(|p| p.source_text.clone())
                                .unwrap_or_default(),
                        });
                    }
                }
            }
        }
    }
    unanalysable.unwrap_or(GroupVerdict::Disjoint)
}

/// Decide and report one message-type-overlapping group.
fn report_group(
    channel: &str,
    message_type: &str,
    group: &[&Subscriber<'_>],
    dep_label: &str,
    out: &mut Vec<LintDiagnostic>,
) {
    if group.len() < 2 {
        return;
    }
    match group_verdict(group) {
        GroupVerdict::Disjoint => {}
        GroupVerdict::Overlap(witness) => {
            let processes: Vec<&str> = group.iter().map(|s| s.process_id).collect();
            if !group.iter().any(|s| s.has_predicate()) {
                // The message-type-only overlap this check has always reported — same code,
                // same text, now derived from the one procedure.
                out.push(
                    LintDiagnostic::error(
                        codes::CHANNEL_AMBIGUOUS_HANDLER,
                        format!(
                            "deployment {dep_label}: non-broadcast channel '{channel}': message \
                             type {message_type} is claimed by {processes:?}. A non-broadcast \
                             channel must resolve to exactly one process — this is an ambiguous \
                             routing target, so the deployment must not package."
                        ),
                    )
                    .at_named("channels.yaml", channel),
                );
                return;
            }
            let assignment = if witness.is_empty() {
                "any message".to_string()
            } else {
                witness
                    .iter()
                    .map(|(key, value)| format!("{key} = {value}"))
                    .collect::<Vec<_>>()
                    .join(", ")
            };
            out.push(
                LintDiagnostic::error(
                    codes::CHANNEL_SELECTOR_OVERLAP,
                    format!(
                        "deployment {dep_label}: non-broadcast channel '{channel}': message type \
                         {message_type} is claimed by {processes:?}, and their <q:source \
                         filterExpression> predicates do not separate them — a message with \
                         {assignment} is eligible for more than one of them. To fix: \
                         {SELECTOR_ESCAPES}."
                    ),
                )
                .at_named("channels.yaml", channel),
            );
        }
        GroupVerdict::Unanalysable {
            process,
            node,
            construct,
            offset,
            predicate,
        } => {
            let processes: Vec<&str> = group.iter().map(|s| s.process_id).collect();
            out.push(
                LintDiagnostic::error(
                    codes::CHANNEL_SELECTOR_NOT_ANALYSABLE,
                    format!(
                        "deployment {dep_label}: non-broadcast channel '{channel}': message type \
                         {message_type} is claimed by {processes:?}, so their predicates must be \
                         PROVEN disjoint — but process '{process}' uses {construct} at offset \
                         {offset} of '{predicate}', which is outside the analysable form, so \
                         neither disjointness nor overlap can be established. The analysable \
                         form is permanent, not a temporary limitation. To fix: \
                         {SELECTOR_ESCAPES}."
                    ),
                )
                .at_node(&process, &node),
            );
        }
    }
}

/// Does a channel hand each subscriber its own copy of every event: one flagged `broadcast`, or one
/// bound to a topic, which fans out to every channel on it in any deployment. One delivery answers
/// for all of those, so one failure brings the event back to all of them.
fn receives_its_own_copy(def: &ChannelDefinition) -> bool {
    def.binding.broadcast
        || match def.transport.as_deref() {
            Some("dapr" | "knative") => true,
            Some("amqp") => def.properties.contains_key("topic"),
            _ => false,
        }
}

/// Is there a key to dedupe on? One the flow declares is read at dispatch, wherever it names. A
/// channel's `idempotency-key-header` is an explicit signal of its own. Anything less leaves only
/// whatever id an event happens to carry.
fn has_a_dedup_key(source: &SourceBinding, def: &ChannelDefinition) -> bool {
    source.dedup_key.is_some()
        || def
            .idempotency_key_header
            .as_deref()
            .is_some_and(|header| !header.trim().is_empty())
}

fn check_redelivery_dedup(
    channel: &str,
    def: &ChannelDefinition,
    subscribers: &[Subscriber<'_>],
    dep_label: &str,
    out: &mut Vec<LintDiagnostic>,
) {
    for sub in subscribers {
        if has_a_dedup_key(sub.source, def) {
            continue;
        }
        out.push(
            LintDiagnostic::warning(
                codes::CHANNEL_NO_IDEMPOTENCY_KEY,
                format!(
                    "deployment {dep_label}: process '{}' gets its own copy of each event on \
                     channel '{channel}', and declares no dedup key. When another subscriber fails \
                     the event comes back to all of them, so this flow can run twice. A CloudEvents \
                     id dedupes it where the event has one and the channel reads CloudEvents; to be \
                     sure, declare <q:source dedupKey> (header.<name>, ce.id or body.<path>) or the \
                     channel's idempotency-key-header",
                    sub.process_id,
                ),
            )
            .at_process(sub.process_id),
        );
    }
}

/// A queue-style broker intake: one copy per message, but delivered at least once. The sender's
/// outbox sends again when it cannot tell that a send arrived (no settlement in time, or the row's
/// delete failing after the send), and the broker redelivers what a lost consumer never settled.
/// Either way the same message arrives twice, and only a key the engine treats as explicit keeps
/// the second from running again. The transport's fallback key (the broker's message id, an
/// offset, a delivery coordinate) is deliberately not one, so without a `sutra-outbox-key` property
/// on the message, a declared `dedupKey` or a key header, the flow runs twice.
fn redelivers_point_to_point(def: &ChannelDefinition) -> bool {
    matches!(
        def.transport.as_deref(),
        Some("amqp" | "rabbitmq" | "kafka" | "sqs" | "gcp-pubsub")
    )
}

/// WARN — a catch-all start on a queue-style broker intake with no dedup key, in a process that
/// does not assert it is safe to run twice. Typed subscribers are told by
/// [`check_non_broadcast_uniqueness`]; this covers the catch-all, the common shape of a relay that
/// takes everything a queue holds.
fn check_queue_redelivery_dedup(
    channel: &str,
    def: &ChannelDefinition,
    subscribers: &[Subscriber<'_>],
    dep_label: &str,
    out: &mut Vec<LintDiagnostic>,
) {
    for sub in subscribers {
        let typed = sub.value().is_some() || sub.pattern().is_some();
        if typed || sub.idempotent || has_a_dedup_key(sub.source, def) {
            continue;
        }
        out.push(
            LintDiagnostic::warning(
                codes::CHANNEL_NO_IDEMPOTENCY_KEY,
                format!(
                    "deployment {dep_label}: process '{}' starts on every message of broker \
                     channel '{channel}' and declares no dedup key. The broker delivers at least \
                     once: a sender's retry or a redelivery brings the same message again, and \
                     unless it carries a sutra-outbox-key property the flow runs twice. Declare \
                     <q:source dedupKey> (amqp.message-id, header.<name>, ce.id or body.<path>), \
                     the channel's idempotency-key-header, or <q:process idempotent=\"true\"> \
                     if a second run is safe",
                    sub.process_id,
                ),
            )
            .at_process(sub.process_id),
        );
    }
}

fn check_non_broadcast_uniqueness(
    channel: &str,
    subscribers: &[Subscriber<'_>],
    declared_list: &[String],
    dep_label: &str,
    own_copy: bool,
    out: &mut Vec<LintDiagnostic>,
) {
    let mut catch_all = Vec::new();
    let mut exact = Vec::new();
    let mut patterns = Vec::new();
    for sub in subscribers {
        if sub.value().is_some() {
            exact.push(sub);
        } else if sub.pattern().is_some() {
            patterns.push(sub);
        } else {
            catch_all.push(sub);
        }
    }

    // WARN — a typed subscriber without an explicit dedup key: redeliveries are NOT deduped.
    // The transport's sha256(body) fallback is a variables-level key only — it is
    // deliberately EXCLUDED from inbox dedup (dispatch.rs), so it provides no duplicate
    // suppression. Only an explicit `<q:source dedupKey>` (header/ce.id/body.<path>) or a
    // transport-side explicit signal deduplicates.
    for sub in subscribers {
        let typed = sub.value().is_some() || sub.pattern().is_some();
        if typed && !own_copy && sub.source.dedup_key.is_none() {
            out.push(
                LintDiagnostic::warning(
                    codes::CHANNEL_NO_IDEMPOTENCY_KEY,
                    format!(
                        "deployment {dep_label}: process '{}' subscribes to non-broadcast \
                         channel '{channel}' (message type '{}') without a <q:source \
                         dedupKey>; redeliveries are NOT deduplicated (the sha256(body) \
                         fallback does not drive inbox dedup)",
                        sub.process_id,
                        sub.value().or(sub.pattern()).unwrap_or_default()
                    ),
                )
                .at_process(sub.process_id),
            );
        }
    }

    // (A) Catch-all overlap: a catch-all claims every message type, so it overlaps every other
    // subscriber, and two catch-alls overlap each other. One group, one verdict.
    if catch_all.len() > 1 || (!catch_all.is_empty() && (!exact.is_empty() || !patterns.is_empty()))
    {
        let mut group: Vec<&Subscriber<'_>> = catch_all.clone();
        group.extend(exact.iter().copied());
        group.extend(patterns.iter().copied());
        report_group(
            channel,
            "(catch-all)",
            &dedup_by_process(group),
            dep_label,
            out,
        );
    }

    // (B) Concrete-type overlap: candidates = exact values ∪ the codec's declared set.
    let mut candidates: Vec<String> = Vec::new();
    for sub in &exact {
        let value = sub.value().expect("exact");
        if !candidates.iter().any(|c| c == value) {
            candidates.push(value.to_string());
        }
    }
    for t in declared_list {
        if !candidates.iter().any(|c| c == t) {
            candidates.push(t.clone());
        }
    }
    for message_type in &candidates {
        let mut group: Vec<&Subscriber<'_>> = Vec::new();
        for sub in &exact {
            if sub.value() == Some(message_type) {
                group.push(sub);
            }
        }
        for sub in &patterns {
            if full_match(message_type, sub.pattern().expect("pattern")) {
                group.push(sub);
            }
        }
        report_group(
            channel,
            message_type,
            &dedup_by_process(group),
            dep_label,
            out,
        );
    }
}

/// Keep one subscriber per process, as this check has always done: two start events of ONE
/// process on one channel resolve by the runtime's own ambiguity check, not here.
fn dedup_by_process<'s, 'a>(group: Vec<&'s Subscriber<'a>>) -> Vec<&'s Subscriber<'a>> {
    let mut seen: BTreeSet<&str> = BTreeSet::new();
    group
        .into_iter()
        .filter(|sub| seen.insert(sub.process_id))
        .collect()
}

/// Outbound reply conformance: every `<q:reply messageType>` must be emittable on the
/// process's reply (= inbound) channel codec.
fn check_replies(
    deployment: &LoadedDeployment,
    definitions: &[ChannelDefinition],
    dep_label: &str,
    out: &mut Vec<LintDiagnostic>,
) {
    let mut seen = BTreeSet::new();
    for module in deployment.processes.values() {
        for process in module.processes() {
            if !seen.insert(process.id.clone()) {
                continue;
            }
            let mut reply_types = Vec::new();
            visit_nodes(process, &mut |owner, node| {
                if let Some(reply) = &owner.bindings_for(node.id()).reply {
                    if let Some(message_type) = &reply.message_type {
                        reply_types.push(message_type.clone());
                    }
                }
            });
            if reply_types.is_empty() {
                continue;
            }
            let mut inbound = Vec::new();
            for node in process.start_events() {
                if let Node::StartEvent { channels, .. } = node {
                    for channel in channels {
                        if !inbound.contains(channel) {
                            inbound.push(channel.clone());
                        }
                    }
                }
            }
            for channel in &inbound {
                let Some(def) = definitions
                    .iter()
                    .find(|d| &d.binding.channel_name == channel)
                else {
                    continue;
                };
                let declared = declared_types(deployment, &def.binding.codec);
                let declared_list = declared.as_list();
                for message_type in &reply_types {
                    if declared_list.is_empty() && bundle_codecs(deployment).fault.is_none() {
                        out.push(
                            LintDiagnostic::warning(
                                codes::CHANNEL_REPLY_SCHEMALESS,
                                format!(
                                    "deployment {dep_label}: process '{}' declares reply \
                                     messageType '{message_type}' on channel '{channel}', but \
                                     that codec declares no message types — the reply type is \
                                     unvalidated",
                                    process.id
                                ),
                            )
                            .at_process(&process.id),
                        );
                    } else if !declared_list.iter().any(|t| t == message_type) {
                        out.push(
                            LintDiagnostic::error(
                                codes::CHANNEL_REPLY_NOT_EMITTABLE,
                                format!(
                                    "deployment {dep_label}: process '{}' replies messageType \
                                     '{message_type}' on channel '{channel}', but that codec \
                                     can only emit {declared_list:?} — the reply is not \
                                     emittable",
                                    process.id
                                ),
                            )
                            .at_process(&process.id),
                        );
                    }
                }
            }
        }
    }
}

// ---- coverage / stores / migrations -----------------------------------------------------

/// The static STORE_MISSING check: `<q:coverage>` declared ⇒ a `coverage` store
/// must be present in `datastores.yaml`.
///
/// KEPT by the 2026-08-04 superseding ruling, and now for
/// the TRUE reason: that store is *where the coverage marks are persisted*. The author chooses
/// their database by pointing it at a data source; the engine owns the coverage schema and applies
/// it to that connection on first use, so no coverage SQL — and no `migrations:` key — is the
/// author's to supply. Without the declaration a mark has nowhere to go.
fn check_coverage_store(
    deployment: &LoadedDeployment,
    stores: &[StoreDefinition],
    dep_label: &str,
    out: &mut Vec<LintDiagnostic>,
) {
    if let Some(store) = stores.iter().find(|s| s.name == "coverage") {
        // Declared — but a `migrations:` key on it is now a fault, not a leftover: the engine
        // applies its OWN coverage DDL to that connection, so an author's script would sit there
        // never being applied. Said loudly rather than silently ignored (it is the same
        // layout-invalid family as a migrations folder no store applies).
        if store
            .properties
            .get("sql.migrations")
            .is_some_and(|v| !v.trim().is_empty())
        {
            out.push(
                LintDiagnostic::error(
                    codes::DEPLOY_MIGRATIONS_LAYOUT_INVALID,
                    format!(
                        "deployment {dep_label}: store 'coverage' declares sql.migrations, but \
                         the engine owns the coverage schema and applies it to this store's \
                         connection on first use — those scripts would never be applied. Remove \
                         the migrations key (and the folder it names)."
                    ),
                )
                .at_file("datastores.yaml"),
            );
        }
        return;
    }
    let mut seen = BTreeSet::new();
    for module in deployment.processes.values() {
        for process in module.processes() {
            if !seen.insert(process.id.clone()) {
                continue;
            }
            if !process.coverage_paths.is_empty() {
                out.push(
                    LintDiagnostic::error(
                        codes::CONFIG_COVERAGE_STORE_MISSING,
                        format!(
                            "deployment {dep_label}: process '{}' declares <q:coverage> paths \
                             but datastores.yaml declares no 'coverage' store — that store is \
                             where coverage marks are persisted, and its data source is how you \
                             choose their database. Declare it (it needs no migrations: key — the \
                             engine owns the coverage schema and applies it on first use), or \
                             remove the coverage paths.",
                            process.id
                        ),
                    )
                    .at_process(&process.id),
                );
            }
        }
    }
}

// ==================================================================================
// Cross-process (collaboration) coverage: the deployment-level checks over
// `coverage/**`. A coverage file spans several
// processes, so — unlike the intra-process `<q:coverage>` checks in sutra-bpmn — these
// belong in the DEPLOYMENT linter. `COVERAGE_STORE_REQUIRED` is NOT a distinct code: each
// route desugar-injects into the referenced processes' `coverage_paths` at load, so the
// existing `check_coverage_store` above already fires `COVERAGE.STORE_MISSING` for them.
// ==================================================================================

/// The requirements map against what the deployment declares. A key that matches nothing is an
/// error, because a typo would silently leave its requirement ids and weight out of every report.
/// A declared path the map omits is only a warning: it still counts, at the default weight.
fn check_requirements_map(
    deployment: &LoadedDeployment,
    dep_label: &str,
    out: &mut Vec<LintDiagnostic>,
) {
    // A malformed map already failed the load.
    let Ok(Some(map)) = deployment.requirements_map() else {
        return;
    };
    let declared = deployment.declared_coverage_urns();
    let file_ref = format!("coverage/{}", crate::coverage::REQUIREMENTS_MAP_FILE);
    for route in map.routes.keys() {
        if !declared.iter().any(|urn| urn == route) {
            out.push(
                LintDiagnostic::error(
                    codes::CONFIG_COVERAGE_MAPPING_ROUTE_UNKNOWN,
                    format!(
                        "deployment {dep_label}: {file_ref} maps route '{route}', which this \
                         deployment does not declare."
                    ),
                )
                .at_named(&file_ref, route),
            );
        }
    }
    for urn in &declared {
        if !map.routes.contains_key(urn) {
            out.push(
                LintDiagnostic::warning(
                    codes::CONFIG_COVERAGE_MAPPING_ROUTE_UNMAPPED,
                    format!(
                        "deployment {dep_label}: declared path '{urn}' is not in {file_ref}. It \
                         still counts, at weight {} and against no requirement.",
                        crate::coverage::DEFAULT_ROUTE_WEIGHT
                    ),
                )
                .at_named(&file_ref, urn),
            );
        }
    }
}

/// The effective [`ProcessDefinition`] for `pid` (looked up in its owning module — the
/// desugar-inject keeps `processes` coherent). `None` when the deployment declares no such
/// process (⇒ `PROCESS_UNKNOWN`).
fn effective_def<'a>(deployment: &'a LoadedDeployment, pid: &str) -> Option<&'a ProcessDefinition> {
    deployment
        .processes
        .get(pid)
        .and_then(|module| module.process(pid).ok())
}

/// The channels a node CONSUMES inbound on: a start-event spawn or an `imec` relay-wait
/// (`MessageCatchEvent` / `ReceiveTask` / `UserTask`) node's own channels, plus any `<q:source channel>`
/// binding on it. Empty ⇒ the node is not a channel consumer.
fn consumed_channels(def: &ProcessDefinition, node_id: &str) -> Vec<String> {
    let mut channels: Vec<String> = Vec::new();
    if let Ok(
        Node::StartEvent { channels: ch, .. }
        | Node::MessageCatchEvent { channels: ch, .. }
        | Node::ReceiveTask { channels: ch, .. }
        | Node::UserTask { channels: ch, .. },
    ) = def.node(node_id)
    {
        channels.extend(ch.iter().cloned());
    }
    for src in &def.bindings_for(node_id).sources {
        channels.push(src.channel.clone());
    }
    channels.sort();
    channels.dedup();
    channels.retain(|c| !c.trim().is_empty());
    channels
}

/// The cross-process coverage checks over `deployment.coverages`:
/// `PATH_ID_DUPLICATE`, `PROCESS_UNKNOWN`, `FLOW_UNKNOWN`, `LINK_UNRESOLVED`, `KEY_RESOLVABLE`.
fn check_coverage_correlations(
    deployment: &LoadedDeployment,
    definitions: &[ChannelDefinition],
    dep_label: &str,
    out: &mut Vec<LintDiagnostic>,
) {
    for file in &deployment.coverages {
        let file_ref = file.urn.as_str();

        // ---- PATH_ID_DUPLICATE — route path mnemonics are unique under the file URN ------
        let mut seen_paths: BTreeSet<&str> = BTreeSet::new();
        let mut dup_reported: BTreeSet<&str> = BTreeSet::new();
        for corr in &file.correlations {
            for route in &corr.coverages {
                if !seen_paths.insert(route.path.as_str())
                    && dup_reported.insert(route.path.as_str())
                {
                    out.push(
                        LintDiagnostic::error(
                            codes::CONFIG_CORRELATION_PATH_ID_DUPLICATE,
                            format!(
                                "deployment {dep_label}: coverage file '{file_ref}' declares \
                                 coverage route path '{}' more than once — path mnemonics are \
                                 unique under the file URN.",
                                route.path
                            ),
                        )
                        .at_named(file_ref, &route.path),
                    );
                }
            }
        }

        for corr in &file.correlations {
            // ---- PROCESS_UNKNOWN + FLOW_UNKNOWN over each route's per-process segments ----
            for route in &corr.coverages {
                for (pid, flows) in &route.segments {
                    let Some(def) = effective_def(deployment, pid) else {
                        out.push(
                            LintDiagnostic::error(
                                codes::CONFIG_CORRELATION_PROCESS_UNKNOWN,
                                format!(
                                    "deployment {dep_label}: coverage file '{file_ref}' \
                                     correlation '{}' route '{}' references process '{pid}', which \
                                     is not a process in this deployment.",
                                    corr.id, route.path
                                ),
                            )
                            .at_named(file_ref, &corr.id),
                        );
                        continue;
                    };
                    check_segment_flows(def, pid, file_ref, &route.path, flows, dep_label, out);
                }
            }

            // ---- the hops: PROCESS_UNKNOWN (hop nodes), LINK_UNRESOLVED, KEY_RESOLVABLE ----
            for hop in &corr.links {
                check_hop(deployment, definitions, file_ref, corr, hop, dep_label, out);
            }
        }
    }
}

/// `FLOW_UNKNOWN` — every flow id in a route's `segments[p]` must be one of process `p`'s own
/// sequence flows, and the sub-path must be contiguous within `p` (by
/// [`ProcessDefinition::flow_follows`], as the intra-process validator, so the two never drift).
fn check_segment_flows(
    def: &ProcessDefinition,
    pid: &str,
    file_ref: &str,
    path: &str,
    flows: &[String],
    dep_label: &str,
    out: &mut Vec<LintDiagnostic>,
) {
    let by_id: BTreeMap<&str, &SequenceFlow> =
        def.flows().iter().map(|f| (f.id.as_str(), f)).collect();
    for fid in flows {
        if !by_id.contains_key(fid.as_str()) {
            out.push(
                LintDiagnostic::error(
                    codes::CONFIG_CORRELATION_FLOW_UNKNOWN,
                    format!(
                        "deployment {dep_label}: coverage file '{file_ref}' route '{path}' segment \
                         for process '{pid}' references flow '{fid}', which is not a \
                         <bpmn:sequenceFlow> of that process."
                    ),
                )
                .at_process(pid),
            );
        }
    }
    // Contiguity over consecutive pairs that are BOTH present (unknown flows already reported).
    for w in flows.windows(2) {
        let (Some(a), Some(b)) = (by_id.get(w[0].as_str()), by_id.get(w[1].as_str())) else {
            continue;
        };
        if !def.flow_follows(a, b) {
            out.push(
                LintDiagnostic::error(
                    codes::CONFIG_CORRELATION_FLOW_UNKNOWN,
                    format!(
                        "deployment {dep_label}: coverage file '{file_ref}' route '{path}' segment \
                         for process '{pid}' is not contiguous: flow '{}' ends at '{}' but the next \
                         flow '{}' starts at '{}'.",
                        a.id, a.target_ref, b.id, b.source_ref
                    ),
                )
                .at_process(pid),
            );
        }
    }
}

/// One correlation hop — `PROCESS_UNKNOWN` (either `<process>:<node>` endpoint), then
/// `LINK_UNRESOLVED` (channel link) and `KEY_RESOLVABLE` (effective-key resolution). The two
/// endpoint refs are `<processId>:<nodeId>` (split on the first colon).
fn check_hop(
    deployment: &LoadedDeployment,
    definitions: &[ChannelDefinition],
    file_ref: &str,
    corr: &crate::coverage::BusinessCorrelation,
    hop: &crate::coverage::Hop,
    dep_label: &str,
    out: &mut Vec<LintDiagnostic>,
) {
    let link_err = |detail: String| -> LintDiagnostic {
        LintDiagnostic::error(
            codes::CONFIG_CORRELATION_LINK_UNRESOLVED,
            format!(
                "deployment {dep_label}: coverage file '{file_ref}' correlation '{}' hop '{}' → \
                 '{}' does not resolve: {detail}.",
                corr.id, hop.from_node, hop.to_node
            ),
        )
    };

    // Parse + PROCESS_UNKNOWN for each endpoint.
    let endpoints = [
        ("from", hop.from_node.as_str()),
        ("to", hop.to_node.as_str()),
    ];
    let mut parsed: Vec<Option<(&str, &str)>> = Vec::with_capacity(2);
    let mut ok = true;
    for (_which, node_ref) in endpoints {
        match node_ref.split_once(':') {
            Some((p, n)) if effective_def(deployment, p).is_some() => parsed.push(Some((p, n))),
            Some((p, _)) => {
                ok = false;
                parsed.push(None);
                out.push(
                    LintDiagnostic::error(
                        codes::CONFIG_CORRELATION_PROCESS_UNKNOWN,
                        format!(
                            "deployment {dep_label}: coverage file '{file_ref}' correlation '{}' \
                             hop endpoint '{node_ref}' references process '{p}', which is not a \
                             process in this deployment.",
                            corr.id
                        ),
                    )
                    .at_named(file_ref, &corr.id),
                );
            }
            None => {
                ok = false;
                parsed.push(None);
                out.push(
                    link_err(format!(
                        "endpoint '{node_ref}' is not a '<process>:<node>' reference"
                    ))
                    .at_named(file_ref, &corr.id),
                );
            }
        }
    }
    if !ok {
        return;
    }
    let (from_pid, from_node) = parsed[0].unwrap();
    let (to_pid, to_node) = parsed[1].unwrap();
    let from_def = effective_def(deployment, from_pid).unwrap();
    let to_def = effective_def(deployment, to_pid).unwrap();

    // Node existence — a missing endpoint node is an unresolved link.
    if from_def.node(from_node).is_err() {
        out.push(
            link_err(format!(
                "from-node '{from_node}' is not a node of process '{from_pid}'"
            ))
            .at_process(from_pid),
        );
        return;
    }
    if to_def.node(to_node).is_err() {
        out.push(
            link_err(format!(
                "to-node '{to_node}' is not a node of process '{to_pid}'"
            ))
            .at_process(to_pid),
        );
        return;
    }

    // ---- LINK_UNRESOLVED — the from-node emits on a channel the to-node consumes ----------
    let from_b = from_def.bindings_for(from_node);
    let emits = from_b.send.is_some() || from_b.reply.is_some();
    // An explicit `<q:send channel=X>` pins the channel; a `<q:reply>` (or a `destination`-send)
    // routes dynamically — the channel is not statically pinned, so it is accepted if the
    // consumer listens at all.
    let emit_channel: Option<&str> = from_b.send.as_ref().and_then(|s| s.channel.as_deref());
    let consumed = consumed_channels(to_def, to_node);
    if !emits {
        out.push(
            link_err(format!(
                "from-node '{from_node}' has no <q:send>/<q:reply> — it emits nothing on a channel"
            ))
            .at_node(from_pid, from_node),
        );
    } else if consumed.is_empty() {
        out.push(
            link_err(format!(
                "to-node '{to_node}' consumes no channel — it is neither a start-event \
                 <q:source> spawn nor an imec relay-wait (<q:messageCatchEvent>/<q:userTask>)"
            ))
            .at_node(to_pid, to_node),
        );
    } else if let Some(ch) = emit_channel {
        // Resolve an outbound `local://` indirection: a `<q:send channel="to-X">` naming a
        // `direction: outbound` channel that binds `local://<target>` delivers IN-PROCESS to
        // <target> (co-deployed collaboration), so the correlation link resolves
        // against <target> — the channel the consumer actually listens on — not the outbound
        // channel's own name. Any other channel (a direct inbound, or a non-local outbound bind)
        // resolves to itself.
        let effective = resolve_local_send_target(definitions, ch);
        if !consumed.iter().any(|c| c == effective) {
            out.push(
                link_err(format!(
                    "from-node <q:send channel=\"{ch}\"> but to-node '{to_node}' consumes only [{}]",
                    consumed.join(", ")
                ))
                .at_node(from_pid, from_node),
            );
        }
    }

    // ---- KEY_RESOLVABLE — the effective key resolves at BOTH endpoints --------------------
    check_hop_key(
        from_def, from_pid, from_node, to_def, to_pid, to_node, file_ref, corr, hop, dep_label, out,
    );
}

/// `KEY_RESOLVABLE` — the hop's EFFECTIVE key (`hop.key`, else the correlation's default `key`)
/// must resolve at both endpoints: the consumer reads it via a `<q:alias>` (whose `name` or
/// `expression` matches the key), and the emitter carries the value — a payload field (accepted:
/// carried in the body) or, for a `header.<field>` key, a `<q:header>` the `<q:send>`/`<q:reply>`
/// sets. A correlation value, NOT the `idempotencyKey`.
#[allow(clippy::too_many_arguments)]
fn check_hop_key(
    from_def: &ProcessDefinition,
    from_pid: &str,
    from_node: &str,
    to_def: &ProcessDefinition,
    to_pid: &str,
    to_node: &str,
    file_ref: &str,
    corr: &crate::coverage::BusinessCorrelation,
    hop: &crate::coverage::Hop,
    dep_label: &str,
    out: &mut Vec<LintDiagnostic>,
) {
    let key = hop.key.as_deref().unwrap_or(corr.key.as_str());
    let key_err = |detail: String| -> LintDiagnostic {
        LintDiagnostic::error(
            codes::CONFIG_CORRELATION_KEY_RESOLVABLE,
            format!(
                "deployment {dep_label}: coverage file '{file_ref}' correlation '{}' hop '{}' → \
                 '{}' key '{key}' does not resolve: {detail}.",
                corr.id, hop.from_node, hop.to_node
            ),
        )
    };

    // Consumer must be able to READ the key — a `<q:alias>` whose name or expression matches it.
    let matched = to_def
        .bindings_for(to_node)
        .aliases
        .iter()
        .find(|a| a.name == key || a.expression == key);
    let Some(alias) = matched else {
        out.push(
            key_err(format!(
                "the consumer to-node '{to_node}' declares no <q:alias> resolving it — add a \
                 <q:alias name=\"{key}\" expression=\"…\"/> (payload or header.<field>)"
            ))
            .at_node(to_pid, to_node),
        );
        return;
    };

    // The FEEL expression that carries the value: the matched alias's expression (matched by
    // name), or the key itself (the key already IS the expression).
    let carrier = if alias.name == key {
        alias.expression.as_str()
    } else {
        key
    };

    // Emitter must CARRY the value. A `header.<field>` key requires the emitter's
    // `<q:send>`/`<q:reply>` to SET that header; a payload-sourced key rides the body
    // and is accepted (no static field check).
    if let Some(field) = carrier.strip_prefix("header.") {
        let from_b = from_def.bindings_for(from_node);
        let sets_header = from_b
            .send
            .as_ref()
            .is_some_and(|s| s.headers.iter().any(|h| h.name == field))
            || from_b
                .reply
                .as_ref()
                .is_some_and(|r| r.headers.iter().any(|h| h.name == field));
        if !sets_header {
            out.push(
                key_err(format!(
                    "the emitter from-node '{from_node}' sets no <q:header name=\"{field}\"> \
                     carrying it — add the header to its <q:send>/<q:reply>"
                ))
                .at_node(from_pid, from_node),
            );
        }
    }
}

/// Every `<q:store>`-style read/write must reference a declared store.
fn check_store_references(
    deployment: &LoadedDeployment,
    stores: &[StoreDefinition],
    dep_label: &str,
    out: &mut Vec<LintDiagnostic>,
) {
    let declared: BTreeSet<&str> = stores.iter().map(|s| s.name.as_str()).collect();
    let mut seen = BTreeSet::new();
    for module in deployment.processes.values() {
        for process in module.processes() {
            if !seen.insert(process.id.clone()) {
                continue;
            }
            visit_nodes(process, &mut |_, node| {
                let mapping = match node {
                    Node::ServiceTask { data_mapping, .. } => data_mapping,
                    Node::DataTask { data_mapping, .. } => data_mapping,
                    _ => return,
                };
                // A key query runs on a `sql` store. On a projected (typed-column) store each
                // aggregate's `field`/`groupBy` must name one declared field, and a summed field
                // must be numeric.
                for read in mapping.store_reads.iter() {
                    let Some(query) = &read.query else { continue };
                    let Some(def) = stores.iter().find(|s| s.name == read.store) else {
                        continue; // undeclared: reported below
                    };
                    let mut faults: Vec<String> = Vec::new();
                    if !def.store_type.eq_ignore_ascii_case("sql") {
                        faults.push(
                            "is not a `sql` store; key queries run on sql stores only".to_string(),
                        );
                    } else if let Some(structure) = &def.structure {
                        faults = typed_query_faults(deployment, structure, &query.aggregates);
                    }
                    for fault in faults {
                        out.push(
                            LintDiagnostic::error(
                                codes::CONFIG_DATASTORE_INVALID,
                                format!(
                                    "deployment {dep_label}: process '{}' node '{}' runs a key \
                                     query on data store '{}', which {fault}",
                                    process.id,
                                    node.id(),
                                    read.store
                                ),
                            )
                            .at_node(&process.id, node.id()),
                        );
                    }
                }
                for store in mapping
                    .store_reads
                    .iter()
                    .map(|r| r.store.as_str())
                    .chain(mapping.store_writes.iter().map(|w| w.store.as_str()))
                {
                    if !declared.contains(store) {
                        out.push(
                            LintDiagnostic::error(
                                codes::CONFIG_DATASTORE_INVALID,
                                format!(
                                    "deployment {dep_label}: process '{}' node '{}' references \
                                     data store '{store}', which datastores.yaml does not \
                                     declare",
                                    process.id,
                                    node.id()
                                ),
                            )
                            .at_node(&process.id, node.id()),
                        );
                    }
                }
            });
        }
    }
}

/// The faults of a key query's aggregates on a projected (typed-column) store: a `field` or
/// `groupBy` that is not exactly one declared field of the structure (a typed store aggregates
/// one column), or a summed field whose declared type is not numeric. An unresolvable structure
/// raises nothing here — [`check_store_structures`] reports it.
fn typed_query_faults(
    deployment: &LoadedDeployment,
    structure: &StructureRef,
    aggregates: &[sutra_bpmn::model::StoreQueryAggregate],
) -> Vec<String> {
    if aggregates.is_empty() {
        return Vec::new();
    }
    let StructureFields::Fields(fields) = structure_fields(deployment, structure) else {
        return Vec::new();
    };
    let Ok(projection) = structure.project(&fields) else {
        return Vec::new();
    };
    let declared: Vec<&str> = projection.fields.iter().map(|f| f.field.as_str()).collect();
    let mut faults = Vec::new();
    for agg in aggregates {
        let sum = agg.function == sutra_bpmn::model::StoreAggregateFunction::Sum;
        for (role, path) in [("field", &agg.field), ("groupBy", &agg.group_by)] {
            let Some(path) = path.as_deref() else {
                continue;
            };
            if path.contains('.') {
                faults.push(format!(
                    "declares structure '{}' (typed columns): aggregate {role} '{path}' is a \
                     nested path — name exactly one declared field",
                    projection.type_name
                ));
                continue;
            }
            let Some(field) = projection.field(path) else {
                faults.push(format!(
                    "declares structure '{}' (typed columns): aggregate {role} '{path}' is not \
                     one of its fields ({})",
                    projection.type_name,
                    declared.join(", ")
                ));
                continue;
            };
            if sum
                && role == "field"
                && sutra_datastore::ValueClass::of(field.builtin)
                    != Some(sutra_datastore::ValueClass::Number)
            {
                faults.push(format!(
                    "declares structure '{}' (typed columns): aggregate field '{path}' is \
                     declared '{}', which is not numeric — sum needs a decimal or integer field",
                    projection.type_name,
                    field.builtin.name()
                ));
            }
        }
    }
    faults
}

/// R14 security posture: a `.sutra` must reference datastore/broker credentials indirectly
/// (`env:` / `secret:` / `${…}`), never inline. A LITERAL username/password, or a URL/URI that
/// carries an embedded literal password, is deploy-blocking — the estate credentials live in
/// the mounted Secret, not the deployments ConfigMap (k8s has no field-level sensitivity in
/// ConfigMaps, so a literal there is exposed at ConfigMap RBAC/etcd treatment).
///
/// Detection is vocabulary-agnostic: it keys on the property's LAST dotted segment
/// (`.url` / `.username` / `.password`, plus their `-ref` misuse forms), so every connection
/// key family flags equally — `sql.password` and `broker.password` are both caught, and no key
/// prefix has to be enumerated for a store to be covered.
fn check_literal_credentials(
    stores: &[StoreDefinition],
    definitions: &[ChannelDefinition],
    dep_label: &str,
    out: &mut Vec<LintDiagnostic>,
) {
    // ---- datastores.yaml: the store's own connection wiring (url / username / password) ----
    for store in stores {
        for (key, value) in &store.properties {
            report_literal_credential(
                &format!("datastores.yaml store '{}' key '{key}'", store.name),
                key,
                value,
                dep_label,
                ("datastores.yaml", store.name.as_str()),
                out,
            );
        }
    }
    // ---- channels.yaml: broker user-info in the bind URI + username/password properties ----
    for def in definitions {
        let channel = def.binding.channel_name.as_str();
        // `bind:` is a reserved key held in bind_spec (an HTTP "POST /path" or an outbound
        // transport URI); an outbound broker bind may embed user-info.
        if let Some(bind) = &def.bind_spec {
            if url_has_literal_password(bind) {
                out.push(
                    LintDiagnostic::error(
                        codes::DEPLOY_CREDENTIALS_LITERAL,
                        format!(
                            "deployment {dep_label}: channel '{channel}' bind embeds a literal \
                             password in its URI — reference credentials with env:/secret:/${{…}} \
                             so they stay in the mounted estate Secret, never the deployments \
                             ConfigMap (R14)"
                        ),
                    )
                    .at_named("channels.yaml", channel),
                );
            }
        }
        for (key, value) in &def.properties {
            report_literal_credential(
                &format!("channel '{channel}' key '{key}'"),
                key,
                value,
                dep_label,
                ("channels.yaml", channel),
                out,
            );
        }
    }
}

/// Flag one connection property whose last dotted segment is a credential field carrying a
/// literal (a bare username/password, or a URL with an embedded literal password). The
/// diagnostic never echoes the value — it names the offending key so the secret is not leaked
/// into logs.
fn report_literal_credential(
    location: &str,
    key: &str,
    value: &str,
    dep_label: &str,
    (named_file, named): (&str, &str),
    out: &mut Vec<LintDiagnostic>,
) {
    if value.trim().is_empty() {
        return;
    }
    let segment = credential_key_segment(key);
    let is_secret_field = matches!(
        segment,
        "username" | "username-ref" | "password" | "password-ref"
    );
    let is_url_field = matches!(segment, "url" | "url-ref" | "uri" | "uri-ref");

    if is_secret_field && !is_credential_ref(value) {
        out.push(
            LintDiagnostic::error(
                codes::DEPLOY_CREDENTIALS_LITERAL,
                format!(
                    "deployment {dep_label}: {location} is a literal credential — reference it with \
                     env:/secret:/${{…}} so credentials stay in the mounted estate Secret, never \
                     the deployments ConfigMap (R14)"
                ),
            )
            .at_named(named_file, named),
        );
        return;
    }
    if is_url_field && url_has_literal_password(value) {
        out.push(
            LintDiagnostic::error(
                codes::DEPLOY_CREDENTIALS_LITERAL,
                format!(
                    "deployment {dep_label}: {location} embeds a literal password in its URL — \
                     reference credentials with env:/secret:/${{…}} (R14)"
                ),
            )
            .at_named(named_file, named),
        );
    }
}

/// The last dotted segment of a flattened property key (`sql.password` → `password`,
/// `sql.username-ref` → `username-ref`). Detection keys on this, so the key's PREFIX is
/// irrelevant — every connection key family is covered without enumerating it.
fn credential_key_segment(key: &str) -> &str {
    key.rsplit('.').next().unwrap_or(key)
}

/// A credential value that is an INDIRECTION reference, not a literal: `env:NAME`,
/// `secret:KEY` (R14 file-backed scheme), or any value carrying a `${…}` placeholder.
fn is_credential_ref(value: &str) -> bool {
    let v = value.trim();
    v.starts_with("env:") || v.starts_with("secret:") || v.contains("${")
}

/// A URL/URI value carrying a LITERAL embedded password: `scheme://user:pass@host…` whose
/// user-info password is not a `${…}`/`env:`/`secret:` reference, or a
/// `;password=<literal>` / `pwd=<literal>` connection parameter (the mssql
/// `sqlserver://host;password=…` form). Vocabulary-agnostic.
fn url_has_literal_password(value: &str) -> bool {
    // user-info form: scheme://[user[:pass]@]authority/…
    if let Some((_, after_scheme)) = value.split_once("://") {
        let authority_end = after_scheme.find('/').unwrap_or(after_scheme.len());
        let authority = &after_scheme[..authority_end];
        if let Some(at) = authority.find('@') {
            let userinfo = &authority[..at];
            // A ':' in the user-info means a password component; it is literal unless the whole
            // user-info uses a `${…}`/`env:`/`secret:` reference.
            if userinfo.contains(':') && !is_credential_ref(userinfo) {
                return true;
            }
        }
    }
    // Connection-string / query-parameter form: `;password=…`, `&password=…`, `?pwd=…`.
    let lower = value.to_ascii_lowercase();
    for key in ["password=", "pwd="] {
        let mut from = 0;
        while let Some(rel) = lower[from..].find(key) {
            let start = from + rel + key.len();
            let raw = &value[start..];
            let val = raw.split([';', '&', ' ']).next().unwrap_or(raw).trim();
            if !val.is_empty() && !is_credential_ref(val) {
                return true;
            }
            from = start;
        }
    }
    false
}

/// Archive `migrations/<store>/*.sql` are datastore-scoped. Every dir names a
/// declared store whose `sql.migrations` points at exactly that dir; scripts are
/// V-numbered well-formed SQL (`V<n>__<desc>.sql`, unique version per store, non-empty).
fn check_migrations(
    deployment: &LoadedDeployment,
    stores: &[StoreDefinition],
    dep_label: &str,
    out: &mut Vec<LintDiagnostic>,
) {
    // Store-declared side: sql.migrations must be the archive-normative layout and the
    // folder must contain at least one script.
    for store in stores {
        let Some(declared) = store
            .properties
            .get("sql.migrations")
            .map(String::as_str)
            .filter(|s| !s.trim().is_empty())
        else {
            continue;
        };
        let canonical = format!("migrations/{}", store.name);
        if declared != canonical {
            out.push(
                LintDiagnostic::error(
                    codes::DEPLOY_MIGRATIONS_LAYOUT_INVALID,
                    format!(
                        "deployment {dep_label}: store '{}' declares sql.migrations \
                         '{declared}' — the sealed-archive layout requires '{canonical}' \
                         (migrations are datastore-scoped: migrations/<store>/)",
                        store.name
                    ),
                )
                .at_named("datastores.yaml", &store.name),
            );
            continue;
        }
        let prefix = format!("{}/", store.name);
        if !deployment.migrations.keys().any(|k| k.starts_with(&prefix)) {
            out.push(
                LintDiagnostic::error(
                    codes::DEPLOY_MIGRATIONS_LAYOUT_INVALID,
                    format!(
                        "deployment {dep_label}: store '{}' declares sql.migrations \
                         '{canonical}' but the folder contains no .sql scripts",
                        store.name
                    ),
                )
                .at_named("datastores.yaml", &store.name),
            );
        }
    }

    // File side: every migration belongs to a declared store and is V-numbered.
    let declares_migrations: BTreeMap<&str, bool> = stores
        .iter()
        .map(|s| {
            (
                s.name.as_str(),
                s.properties
                    .get("sql.migrations")
                    .is_some_and(|v| !v.trim().is_empty()),
            )
        })
        .collect();
    let mut versions_by_store: BTreeMap<&str, BTreeMap<u64, &str>> = BTreeMap::new();
    for (key, artifact) in &deployment.migrations {
        let Some((store_dir, file_name)) = key.split_once('/') else {
            out.push(
                LintDiagnostic::error(
                    codes::DEPLOY_MIGRATIONS_STORE_UNDECLARED,
                    format!(
                        "deployment {dep_label}: migrations/{key} is not inside a \
                         migrations/<store>/ folder (app SQL is datastore-scoped)"
                    ),
                )
                .at_file(format!("migrations/{key}")),
            );
            continue;
        };
        match declares_migrations.get(store_dir) {
            None => {
                out.push(
                    LintDiagnostic::error(
                        codes::DEPLOY_MIGRATIONS_STORE_UNDECLARED,
                        format!(
                            "deployment {dep_label}: migrations/{store_dir}/ names no store \
                             declared in datastores.yaml"
                        ),
                    )
                    .at_file(format!("migrations/{key}")),
                );
                continue;
            }
            Some(false) => {
                out.push(
                    LintDiagnostic::error(
                        codes::DEPLOY_MIGRATIONS_LAYOUT_INVALID,
                        format!(
                            "deployment {dep_label}: migrations/{store_dir}/ exists but store \
                             '{store_dir}' declares no sql.migrations — the scripts would \
                             never be applied"
                        ),
                    )
                    .at_file(format!("migrations/{key}")),
                );
                continue;
            }
            Some(true) => {}
        }
        match parse_migration_version(file_name) {
            None => out.push(
                LintDiagnostic::error(
                    codes::DEPLOY_MIGRATIONS_SCRIPT_INVALID,
                    format!(
                        "deployment {dep_label}: migrations/{key} is not V-numbered — scripts \
                         must be named V<n>__<description>.sql"
                    ),
                )
                .at_file(format!("migrations/{key}")),
            ),
            Some(version) => {
                // Placeholders are substituted exactly as the engine will (with this package's
                // labels), so an unknown or unterminated `${…}` fails here, not at first use.
                if let Some(store) = stores.iter().find(|s| s.name == store_dir) {
                    let placeholders = MigrationPlaceholders::for_store(
                        store,
                        &deployment.tenant,
                        &deployment.module,
                        &deployment.version,
                    );
                    let file = format!("migrations/{key}");
                    if let Err(e) = substitute_placeholders(&file, &artifact.content, &placeholders)
                    {
                        out.push(
                            LintDiagnostic::error(
                                codes::CONFIG_DATASTORE_MIGRATION_PLACEHOLDER,
                                format!("deployment {dep_label}: {}", e.message()),
                            )
                            .at_file(format!("migrations/{key}")),
                        );
                    }
                }
                if artifact.content.trim().is_empty() {
                    out.push(
                        LintDiagnostic::error(
                            codes::DEPLOY_MIGRATIONS_SCRIPT_INVALID,
                            format!("deployment {dep_label}: migrations/{key} is empty"),
                        )
                        .at_file(format!("migrations/{key}")),
                    );
                }
                if let Some(previous) = versions_by_store
                    .entry(store_dir)
                    .or_default()
                    .insert(version, file_name)
                {
                    out.push(
                        LintDiagnostic::error(
                            codes::DEPLOY_MIGRATIONS_SCRIPT_INVALID,
                            format!(
                                "deployment {dep_label}: migrations/{store_dir}/ declares \
                                 version V{version} twice ('{previous}' and '{file_name}')"
                            ),
                        )
                        .at_file(format!("migrations/{key}")),
                    );
                }
            }
        }
    }
}

// ---- projected data stores ----------------

/// Verify every store that declares a `structure:` block against the row shape its own
/// migrations build — statically, with no database and no credentials.
///
/// The pass is skipped entirely for a store with no `structure:`: that store is the opaque
/// key→JSON store it always was, and nothing here applies to it.
///
/// Three states, deliberately (the `PATH_UNVERIFIABLE` house style):
///
/// - **ERROR** — a definite fault: the type is not flat, a column is missing, a column cannot
///   hold the declared value space, the key is not a key over the projected columns, a column
///   name is unusable.
/// - **WARNING** — unprovable: the migrations are outside [`crate::ddl`]'s subset, the table is
///   created elsewhere, the declared schema is not an enumerable XSD, a column type is not
///   comparable, or the table carries columns the projection never writes.
/// - **silence** — the projection matches.
///
/// The table the projection lives in is the one named by the store's optional `sql.table`
/// property; failing that, the table named after the store; failing that, the single table the
/// migrations create. When none of those resolves, the store is unverifiable rather than wrong.
fn check_store_structures(
    deployment: &LoadedDeployment,
    stores: &[StoreDefinition],
    dep_label: &str,
    out: &mut Vec<LintDiagnostic>,
) {
    for store in stores {
        let Some(structure) = &store.structure else {
            continue; // no `structure:` — the opaque store, unchanged
        };
        check_one_store_structure(deployment, store, structure, dep_label, out);
    }
}

fn check_one_store_structure(
    deployment: &LoadedDeployment,
    store: &StoreDefinition,
    structure: &StructureRef,
    dep_label: &str,
    out: &mut Vec<LintDiagnostic>,
) {
    match read_projected_table(deployment, store, structure, dep_label) {
        Ok((projection, table)) => {
            let name = store.name.as_str();
            let subject = format!("deployment {dep_label}: data store '{name}'");
            compare_projection_to_table(&projection, &table, &subject, name, out);
        }
        Err(diagnostic) => out.push(*diagnostic),
    }
}

/// One store's projection and the table its own migrations build, or the diagnostic that says
/// why the two cannot be compared.
fn read_projected_table(
    deployment: &LoadedDeployment,
    store: &StoreDefinition,
    structure: &StructureRef,
    dep_label: &str,
) -> Result<(Projection, crate::ddl::TableShape), Box<LintDiagnostic>> {
    let name = store.name.as_str();
    let subject = format!("deployment {dep_label}: data store '{name}'");
    let at = |diagnostic: LintDiagnostic| diagnostic.at_named("datastores.yaml", name);

    // ---- 1. the declared type's fields ------------------------------------------------
    let fields = match structure_fields(deployment, structure) {
        StructureFields::Fields(fields) => fields,
        StructureFields::Unknown(reason) => {
            return Err(Box::new(at(LintDiagnostic::error(
                codes::CONFIG_DATASTORE_INVALID,
                format!(
                    "{subject}: {reason}. Point 'structure.schema'/'structure.type' at a \
                     declared type, or remove the 'structure' block and keep the opaque store"
                ),
            ))));
        }
        StructureFields::Unverifiable(reason) => {
            return Err(Box::new(at(LintDiagnostic::warning(
                codes::CONFIG_DATASTORE_DDL_UNVERIFIABLE,
                format!(
                    "{subject}: {reason}, so its declared structure could not be verified \
                     against migrations/{name}/ — it may be valid; it is simply not provable here"
                ),
            ))));
        }
    };

    // ---- 2. flatness + column naming (design §4.2/§4.4) -------------------------------
    let projection = match structure.project(&fields) {
        Ok(projection) => projection,
        Err(fault) => {
            return Err(Box::new(at(LintDiagnostic::error(
                fault.code(),
                format!("{subject}: {fault}"),
            ))));
        }
    };
    // A declared field may not claim one of the engine's control columns (design §4.3): the
    // runtime maintains those itself, so the projection would fight it for the column.
    let claimed: Vec<String> = projection
        .fields
        .iter()
        .filter(|field| is_control_column(&field.column))
        .map(|field| format!("'{}' → '{}'", field.field, field.column))
        .collect();
    if !claimed.is_empty() {
        return Err(Box::new(at(LintDiagnostic::error(
            codes::CONFIG_DATASTORE_COLUMN_NAME_INVALID,
            format!(
                "{subject}: structure type '{}' declares field(s) {} that resolve to a control \
                 column the engine owns ({}) — the runtime maintains those itself. Map them to \
                 different column names under 'columns:'",
                projection.type_name,
                claimed.join(", "),
                CONTROL_COLUMNS.join(", ")
            ),
        ))));
    }

    // ---- 3. the effective table shape, from the package's own migrations --------------
    let scripts = store_migration_scripts(deployment, store);
    if scripts.is_empty() {
        return Err(Box::new(at(LintDiagnostic::warning(
            codes::CONFIG_DATASTORE_DDL_UNVERIFIABLE,
            format!(
                "{subject} declares a structure but ships no migrations under \
                 migrations/{name}/ — its table is created elsewhere, so the projection could \
                 not be verified (it may be valid; it is simply not provable here)"
            ),
        ))));
    }
    let tables = match crate::ddl::parse_migrations(&scripts) {
        crate::ddl::DdlShape::Parsed(tables) => tables,
        crate::ddl::DdlShape::Unverifiable { file, reason } => {
            return Err(Box::new(
                LintDiagnostic::warning(
                    codes::CONFIG_DATASTORE_DDL_UNVERIFIABLE,
                    format!(
                        "{subject}: {file} could not be fully parsed — {reason} — so the \
                         effective table shape was not derived and the declared structure was \
                         not verified; no column diagnostic is raised for this store (it may be \
                         valid; it is simply not provable here)"
                    ),
                )
                .at_file(file.clone()),
            ));
        }
    };
    let table = match select_projected_table(&tables, store) {
        Ok(table) => table,
        Err(reason) => {
            return Err(Box::new(at(LintDiagnostic::warning(
                codes::CONFIG_DATASTORE_DDL_UNVERIFIABLE,
                format!(
                    "{subject}: {reason}, so the declared structure was not verified (it may be \
                     valid; it is simply not provable here)"
                ),
            ))));
        }
    };

    Ok((projection, table.clone()))
}

/// An optional field needs a column that admits NULL, a `DEFAULT` notwithstanding. The column
/// without a `DEFAULT` is reported by the table comparison; this reports the one with it. Stores
/// whose table cannot be read are reported by [`check_store_structures`].
fn check_optional_columns(
    deployment: &LoadedDeployment,
    dep_label: &str,
    out: &mut Vec<LintDiagnostic>,
) {
    // A `datastores.yaml` that does not load is reported by the full lint.
    for store in parse_stores(deployment, dep_label, &mut Vec::new()) {
        let Some(structure) = &store.structure else {
            continue;
        };
        let Ok((projection, table)) =
            read_projected_table(deployment, &store, structure, dep_label)
        else {
            continue;
        };
        for field in &projection.fields {
            let Some(column) = table.column(&field.column) else {
                continue;
            };
            let Some(reason) = field.nullability_fault(column.nullable) else {
                continue;
            };
            if !column.has_default {
                continue;
            }
            out.push(
                LintDiagnostic::error(
                    codes::CONFIG_DATASTORE_COLUMN_NOT_NULLABLE,
                    format!(
                        "deployment {dep_label}: data store '{}': column '{}' of table '{}' is \
                         NOT NULL: {reason}. Drop NOT NULL in a new migration (the DEFAULT may stay), or \
                         make the field required",
                        store.name, column.name, table.name
                    ),
                )
                .at_named("datastores.yaml", &store.name),
            );
        }
    }
}

/// The declared type's fields, or why they could not be enumerated.
enum StructureFields {
    /// The declared children, in declared order.
    Fields(Vec<sutra_xsd::FieldDecl>),
    /// A definite fault — the schema or the type does not exist (an ERROR).
    Unknown(String),
    /// The schema exists but its fields are not enumerable here (a WARNING).
    Unverifiable(String),
}

/// Resolve `structure.schema` + `structure.type` against the deployment's own compiled schemas.
///
/// Only a package `schemas/<folder>` XSD codec carries an enumerable, facet-bearing type table.
/// An engine-provided codec, a JSON-Schema / bundle codec folder, or an XSD set outside the
/// `sutra_xsd` subset is *unverifiable*, not wrong — the honest warning, never a false error.
fn structure_fields(deployment: &LoadedDeployment, structure: &StructureRef) -> StructureFields {
    let reference = structure.schema.trim();
    // A bundle named by its manifest is found as the engine finds it, ahead of a built-in.
    let bundle = crate::codec_refs::structure_schema_bundle(deployment, reference);
    let builtin = reference
        .strip_prefix(CODEC_BUILTIN_URN_PREFIX)
        .unwrap_or(reference);
    if bundle.is_none() && builtin_codec_names().contains(builtin) {
        return StructureFields::Unverifiable(format!(
            "'structure.schema' names the engine-provided codec '{builtin}', whose type set is \
             open (no declared field list to project)"
        ));
    }
    let local = bundle
        .as_deref()
        .unwrap_or_else(|| user_codec_name(reference));
    let Some(xsds) = deployment.codecs.get(local) else {
        if bundle.is_some() {
            return StructureFields::Unknown(format!(
                "'structure.schema' names '{reference}', the schema bundle in schemas/{}, which \
                 has no XSD files to project from",
                local.replace(':', "/")
            ));
        }
        // A codec folder with no XSDs is a JSON-Schema or schema-bundle codec: it exists, but
        // this pass cannot enumerate its fields (its facets are not carried, see the design's
        // §4.5 note), so it is unprovable rather than unknown.
        let folder = format!("{local}/");
        if deployment
            .schema_files
            .keys()
            .any(|key| key.starts_with(&folder))
        {
            return StructureFields::Unverifiable(format!(
                "'structure.schema' names schema '{local}', which is not an XSD codec (only XSD \
                 schemas carry the declared facets a column comparison needs)"
            ));
        }
        return StructureFields::Unknown(format!(
            "'structure.schema' names '{}', which this package's schemas/ declares no codec for",
            structure.schema
        ));
    };
    let refs: Vec<&[u8]> = xsds.iter().map(|a| a.content.as_bytes()).collect();
    let set = match sutra_xsd::SchemaSet::compile(&refs) {
        Ok(set) => set,
        Err(e) => {
            let reason = format!("schema '{local}' is outside the supported XSD subset ({e})");
            return match bundle {
                Some(_) => StructureFields::Unknown(reason),
                None => StructureFields::Unverifiable(reason),
            };
        }
    };
    for schema in set.schemas() {
        if let Some(fields) = schema.fields_of(&structure.type_name) {
            return StructureFields::Fields(fields);
        }
    }
    StructureFields::Unknown(format!(
        "'structure.type' names '{}', which schema '{local}' declares neither as a type nor as a \
         root element",
        structure.type_name
    ))
}

/// This store's migration scripts, in migration-version order — `(archive path, SQL)` pairs.
/// Scripts whose name is not `V<n>__<desc>.sql` are skipped here; `check_migrations` already
/// reports them, and a second diagnostic would add nothing.
fn store_migration_scripts(
    deployment: &LoadedDeployment,
    store: &StoreDefinition,
) -> Vec<(String, String)> {
    let prefix = format!("{}/", store.name);
    // Replay what the engine will run: the placeholder-substituted text. A script whose
    // placeholders do not resolve is replayed raw — `check_migrations` already reports it.
    let placeholders = MigrationPlaceholders::for_store(
        store,
        &deployment.tenant,
        &deployment.module,
        &deployment.version,
    );
    let mut scripts: Vec<(u64, String, String)> = deployment
        .migrations
        .iter()
        .filter_map(|(key, artifact)| {
            let file_name = key.strip_prefix(&prefix)?;
            let version = parse_migration_version(file_name)?;
            let sql = substitute_placeholders(key, &artifact.content, &placeholders)
                .unwrap_or_else(|_| artifact.content.clone());
            Some((version, format!("migrations/{key}"), sql))
        })
        .collect();
    scripts.sort_by(|a, b| (a.0, &a.1).cmp(&(b.0, &b.1)));
    scripts
        .into_iter()
        .map(|(_, file, sql)| (file, sql))
        .collect()
}

/// Which of the migrations' tables the projection lives in: the declared `sql.table`, else the
/// table named after the store, else the single table the migrations create.
fn select_projected_table<'a>(
    tables: &'a BTreeMap<String, crate::ddl::TableShape>,
    store: &StoreDefinition,
) -> Result<&'a crate::ddl::TableShape, String> {
    let complete =
        |table: &'a crate::ddl::TableShape| -> Result<&'a crate::ddl::TableShape, String> {
            if table.complete {
                Ok(table)
            } else {
                Err(format!(
                    "table '{}' is altered by these migrations but created elsewhere, so its full \
                 column set is unknown",
                    table.name
                ))
            }
        };
    if let Some(declared) = store
        .properties
        .get("sql.table")
        .map(|value| value.trim())
        .filter(|value| !value.is_empty())
    {
        return match tables.get(&declared.to_ascii_lowercase()) {
            Some(table) => complete(table),
            None => Err(format!(
                "its declared sql.table '{declared}' is created by no migration under \
                 migrations/{}/",
                store.name
            )),
        };
    }
    for candidate in [
        store.name.to_ascii_lowercase(),
        sutra_datastore::projection::default_column_name(&store.name),
    ] {
        if let Some(table) = tables.get(&candidate) {
            return complete(table);
        }
    }
    let created: Vec<&crate::ddl::TableShape> = tables.values().filter(|t| t.complete).collect();
    match created.as_slice() {
        [only] => Ok(only),
        [] => Err(format!(
            "its migrations create no table named '{}' (or any other)",
            store.name
        )),
        many => Err(format!(
            "its migrations create {} tables ({}) and none is named after the store — name the \
             projected one with 'sql.table: <table>' in datastores.yaml",
            many.len(),
            many.iter()
                .map(|t| t.name.as_str())
                .collect::<Vec<_>>()
                .join(", ")
        )),
    }
}

/// The engine's control columns on a projected table (design §4.3): `store_key` (the PRIMARY
/// KEY), `rev` (the CAS revision) and `updated_at` (the write timestamp). They are the fixed part
/// of every projected table, maintained by the RUNTIME rather than derived from the declared
/// structure — so lint requires them, keys on `store_key`, and never reports them as unmapped.
/// Sourced from the runtime's own constants so the two sides cannot drift apart.
const CONTROL_COLUMNS: [&str; 3] = sutra_datastore::projected::CONTROL_COLUMNS;

/// The store-key column — the projected table's PRIMARY KEY.
const KEY_COLUMN: &str = sutra_datastore::projected::KEY_COLUMN;

fn is_control_column(name: &str) -> bool {
    CONTROL_COLUMNS
        .iter()
        .any(|control| control.eq_ignore_ascii_case(name))
}

/// The five table-comparison diagnostics: `COLUMN_MISSING`, `COLUMN_TYPE_MISMATCH`,
/// `KEY_MISMATCH` (errors) and `DDL_UNVERIFIABLE` / `COLUMN_UNMAPPED` (warnings).
///
/// The table is compared as the design's §4.3 shape — **control columns + declared field
/// columns**: the three control columns must exist (their absence is `COLUMN_MISSING`; the
/// runtime genuinely cannot serve the store without them), `store_key` must be the key, and none
/// of them is ever reported as an unmapped column.
///
/// Everything the author has to fix is reported in one pass — the checks never short-circuit
/// each other.
fn compare_projection_to_table(
    projection: &Projection,
    table: &crate::ddl::TableShape,
    subject: &str,
    store: &str,
    out: &mut Vec<LintDiagnostic>,
) {
    let at = |diagnostic: LintDiagnostic| diagnostic.at_named("datastores.yaml", store);
    let mut unprovable: Vec<String> = Vec::new();

    // ---- the control columns (design §4.3) -------------------------------------------
    let missing_control: Vec<&str> = CONTROL_COLUMNS
        .iter()
        .copied()
        .filter(|control| table.column(control).is_none())
        .collect();
    if !missing_control.is_empty() {
        out.push(at(LintDiagnostic::error(
            codes::CONFIG_DATASTORE_COLUMN_MISSING,
            format!(
                "{subject}: table '{}' is missing the control column(s) {} a projected store \
                 needs. A projected table is control columns ({}) plus one column per declared \
                 field — 'store_key' is its PRIMARY KEY, 'rev' backs compare-and-set and \
                 'updated_at' the write timestamp. Add them in a migration under \
                 migrations/{store}/",
                table.name,
                missing_control
                    .iter()
                    .map(|c| format!("'{c}'"))
                    .collect::<Vec<_>>()
                    .join(", "),
                CONTROL_COLUMNS.join(", ")
            ),
        )));
    }

    // ---- per declared field ----------------------------------------------------------
    for field in &projection.fields {
        let Some(column) = table.column(&field.column) else {
            out.push(at(LintDiagnostic::error(
                codes::CONFIG_DATASTORE_COLUMN_MISSING,
                format!(
                    "{subject}: declared field '{}' projects to column '{}', which table '{}' \
                     does not have. Add it in a new V-numbered migration under \
                     migrations/{store}/, or map the field to an existing column under \
                     'columns:'",
                    field.field, field.column, table.name
                ),
            )));
            continue;
        };
        match crate::ddl::column_fit(field.builtin, &field.facets, column) {
            crate::ddl::Fit::Fits => {}
            crate::ddl::Fit::Mismatch(reason) => out.push(at(LintDiagnostic::error(
                codes::CONFIG_DATASTORE_COLUMN_TYPE_MISMATCH,
                format!(
                    "{subject}: declared field '{}' → column '{}' of table '{}': {reason}. \
                     Widen the column in a new migration, or narrow the declared type",
                    field.field, column.name, table.name
                ),
            ))),
            crate::ddl::Fit::Unprovable(reason) => {
                unprovable.push(format!("'{}' → '{}': {reason}", field.field, column.name))
            }
        }
        // A NOT NULL column with a DEFAULT under an optional field is
        // `check_optional_columns`'s, which a stored package must not be refused on.
        let nullability = field.nullability_fault(column.nullable);
        if let Some(reason) = nullability.as_ref().filter(|_| !column.has_default) {
            out.push(at(LintDiagnostic::error(
                codes::CONFIG_DATASTORE_COLUMN_TYPE_MISMATCH,
                format!(
                    "{subject}: column '{}' of table '{}' is NOT NULL: {reason}. Make the column nullable, \
                     or make the field required",
                    column.name, table.name
                ),
            )));
        } else if !field.nullable && !column.nullable && !column.has_default && column.from_alter {
            out.push(at(LintDiagnostic::error(
                codes::CONFIG_DATASTORE_COLUMN_TYPE_MISMATCH,
                format!(
                    "{subject}: column '{}' of table '{}' is added by an ALTER as NOT NULL with \
                     no DEFAULT, so rows written before that migration cannot satisfy it \
                     (declared field '{}'). Give the column a DEFAULT, or add it nullable and \
                     declare the field optional",
                    column.name, table.name, field.field
                ),
            )));
        }
    }

    // ---- the key (design §4.3: it is `store_key`, never a declared field) -------------
    //
    // A projected store reads, upserts, CAS-updates and deletes ONE row by its store key, so
    // that key — not any business field — is the row's identity. A table keyed on a declared
    // field would let two store keys collide on one row.
    let key = table.key();
    let key_is_store_key = matches!(key, [only] if only.eq_ignore_ascii_case(KEY_COLUMN));
    if key.is_empty() {
        out.push(at(LintDiagnostic::error(
            codes::CONFIG_DATASTORE_KEY_MISMATCH,
            format!(
                "{subject}: table '{}' declares no PRIMARY KEY (nor a unique constraint) — a \
                 projected store reads, upserts and CAS-updates one row by its store key, so \
                 '{KEY_COLUMN}' must be the table's PRIMARY KEY. Add it in a migration, or \
                 remove the 'structure' block and keep the opaque store",
                table.name
            ),
        )));
    } else if !key_is_store_key {
        out.push(at(LintDiagnostic::error(
            codes::CONFIG_DATASTORE_KEY_MISMATCH,
            format!(
                "{subject}: table '{}' is keyed on {} — a projected store addresses one row by \
                 its store key, so '{KEY_COLUMN}' must be the PRIMARY KEY (a declared field is \
                 never the key; two store keys would collide on one row). Re-key the table in a \
                 migration",
                table.name,
                key.iter()
                    .map(|c| format!("'{c}'"))
                    .collect::<Vec<_>>()
                    .join(", ")
            ),
        )));
    }

    // ---- columns the projection never writes -----------------------------------------
    // The control columns are written by the RUNTIME, not by the projection, so they are never
    // "unmapped" — reporting them would make every correct projected table warn.
    let unmapped: Vec<&crate::ddl::ColumnDef> = table
        .columns
        .iter()
        .filter(|column| {
            !is_control_column(&column.name) && projection.by_column(&column.name).is_none()
        })
        .collect();
    if !unmapped.is_empty() {
        let described: Vec<String> = unmapped
            .iter()
            .map(|column| {
                if column.nullable || column.has_default {
                    format!("'{}'", column.name)
                } else {
                    format!("'{}' (NOT NULL with no DEFAULT)", column.name)
                }
            })
            .collect();
        let blocking = unmapped
            .iter()
            .any(|column| !column.nullable && !column.has_default);
        out.push(at(LintDiagnostic::warning(
            codes::CONFIG_DATASTORE_COLUMN_UNMAPPED,
            format!(
                "{subject}: table '{}' has {} column(s) the projection never writes: {}. {}",
                table.name,
                unmapped.len(),
                described.join(", "),
                if blocking {
                    "A NOT NULL column with no DEFAULT would make every insert fail — give it a \
                     DEFAULT, declare it in the structure type, or drop it"
                } else {
                    "Usually fine (a legacy or operator column); declare it in the structure \
                     type if the projection should own it"
                }
            ),
        )));
    }

    // ---- what could not be proven ----------------------------------------------------
    if !unprovable.is_empty() {
        out.push(at(LintDiagnostic::warning(
            codes::CONFIG_DATASTORE_DDL_UNVERIFIABLE,
            format!(
                "{subject}: {} declared field(s) against table '{}' could be neither confirmed \
                 nor refuted — {}. They may be valid; they are simply not provable here",
                unprovable.len(),
                table.name,
                unprovable.join("; ")
            ),
        )));
    }
}

/// `V<n>__<desc>.sql` → n.
fn parse_migration_version(file_name: &str) -> Option<u64> {
    let rest = file_name.strip_prefix('V')?;
    let (digits, tail) = rest.split_once("__")?;
    if digits.is_empty() || !digits.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    let desc = tail.strip_suffix(".sql")?;
    if desc.is_empty() {
        return None;
    }
    digits.parse().ok()
}

// ---- node reference resolution ---------------------------------------------------------

/// Template / script / decision / channel references on flow nodes must resolve inside
/// the deployment (cross-deployment references do not exist).
fn check_node_references(
    deployment: &LoadedDeployment,
    definitions: &[ChannelDefinition],
    dep_label: &str,
    out: &mut Vec<LintDiagnostic>,
) {
    let channel_names: BTreeSet<&str> = definitions
        .iter()
        .map(|d| d.binding.channel_name.as_str())
        .collect();
    // `reply-stream: sse` needs a connection held open for the answer: an http channel that
    // answers on-complete.
    for def in definitions {
        if def.wants_reply_stream_sse()
            && (def.transport.as_deref() != Some("http")
                || !def.effective_ack_mode().eq_ignore_ascii_case("on-complete")
                || def.is_outbound())
        {
            out.push(LintDiagnostic::error(
                codes::CONFIG_STREAM_REPLY_STREAM_UNSUPPORTED,
                format!(
                    "deployment {dep_label}: channel '{}' declares reply-stream: sse, which only \
                     an inbound http channel with ack-mode: on-complete can serve",
                    def.binding.channel_name
                ),
            ));
        }
    }
    let mut seen = BTreeSet::new();
    for module in deployment.processes.values() {
        for process in module.processes() {
            if !seen.insert(process.id.clone()) {
                continue;
            }
            visit_nodes(process, &mut |owner, node| {
                match node {
                    Node::ServiceTask {
                        id,
                        implementation,
                        stream,
                        ..
                    } => {
                        let implementation = implementation.trim();
                        // `q:stream` streams a model answer made INLINE to the waiting caller:
                        // only a synchronous `llm` channel-call can do that.
                        if *stream {
                            let target = implementation
                                .strip_prefix(sutra_bpmn::model::CHANNEL_CALL_PREFIX)
                                .and_then(|channel| {
                                    definitions
                                        .iter()
                                        .find(|d| d.binding.channel_name == channel)
                                });
                            let sync_llm = target.is_some_and(|d| {
                                d.is_sync_outbound() && d.transport.as_deref() == Some("llm")
                            });
                            if !sync_llm {
                                out.push(
                                    LintDiagnostic::error(
                                        codes::CONFIG_STREAM_TARGET_NOT_SYNC_LLM,
                                        format!(
                                            "deployment {dep_label}: process '{}' task '{id}' \
                                             declares q:stream=\"true\" but '{implementation}' \
                                             is not a channel-call to a synchronous \
                                             (ack-mode: on-complete) llm channel; only such a \
                                             call's answer can stream to the caller",
                                            process.id
                                        ),
                                    )
                                    .at_node(&process.id, id),
                                );
                            }
                        }
                        if is_template_implementation(implementation)
                            && !deployment.templates.contains_key(implementation)
                        {
                            out.push(
                                LintDiagnostic::error(
                                    codes::RESOLVE_TEMPLATE_UNKNOWN,
                                    format!(
                                        "deployment {dep_label}: process '{}' serviceTask \
                                         '{id}' references template '{implementation}', which \
                                         templates/ does not provide",
                                        process.id
                                    ),
                                )
                                .at_node(&process.id, id),
                            );
                        }
                        if let Some(channel) =
                            implementation.strip_prefix(sutra_bpmn::model::CHANNEL_CALL_PREFIX)
                        {
                            if !channel_names.contains(channel) {
                                out.push(
                                    LintDiagnostic::error(
                                        codes::CONFIG_CHANNEL_OUTBOUND_UNKNOWN,
                                        format!(
                                            "deployment {dep_label}: process '{}' channel-call \
                                             task '{id}' targets channel '{channel}', which \
                                             channels.yaml does not declare",
                                            process.id
                                        ),
                                    )
                                    .at_node(&process.id, id),
                                );
                            }
                            // An ASYNC call's response resumes the instance by correlation, so
                            // its park needs a declared `<q:alias>`; a synchronous call
                            // (`ack-mode: on-complete`) is answered on its own connection.
                            let sync = definitions
                                .iter()
                                .any(|d| d.binding.channel_name == channel && d.is_sync_outbound());
                            if channel_names.contains(channel)
                                && !sync
                                && owner.bindings_for(id).aliases.is_empty()
                            {
                                out.push(
                                    LintDiagnostic::error(
                                        sutra_bpmn::codes::DISPATCH_CHANNEL_CALL_ALIAS_REQUIRED,
                                        format!(
                                            "deployment {dep_label}: process '{}' channel-call \
                                             task '{id}' targets the asynchronous channel \
                                             '{channel}' but declares no <q:alias>; the park is \
                                             keyed by a DECLARED correlation alias — without \
                                             one the correlated response could never resume the \
                                             instance (declare ack-mode: on-complete on the \
                                             channel to make the call synchronous instead)",
                                            process.id
                                        ),
                                    )
                                    .at_node(&process.id, id),
                                );
                            }
                        }
                    }
                    Node::ScriptTask {
                        id, script_file, ..
                    } if !deployment.scripts.contains_key(script_file.trim()) => {
                        out.push(
                            LintDiagnostic::error(
                                codes::DEPLOY_ARTIFACT_REF_UNRESOLVED,
                                format!(
                                    "deployment {dep_label}: process '{}' scriptTask '{id}' \
                                     references script '{script_file}', which scripts/ does \
                                     not provide",
                                    process.id
                                ),
                            )
                            .at_node(&process.id, id),
                        );
                    }
                    Node::BusinessRuleTask {
                        id, decision_file, ..
                    } if !deployment.rules.contains_key(decision_file.trim()) => {
                        out.push(
                            LintDiagnostic::error(
                                codes::DEPLOY_ARTIFACT_REF_UNRESOLVED,
                                format!(
                                    "deployment {dep_label}: process '{}' businessRuleTask \
                                     '{id}' references decision '{decision_file}', which \
                                     rules/ does not provide",
                                    process.id
                                ),
                            )
                            .at_node(&process.id, id),
                        );
                    }
                    _ => {}
                }
                // `<q:send channel>` targets a declared channel.
                if let Some(send) = &owner.bindings_for(node.id()).send {
                    if let Some(channel) = &send.channel {
                        if !channel_names.contains(channel.as_str()) {
                            out.push(
                                LintDiagnostic::error(
                                    codes::CONFIG_CHANNEL_OUTBOUND_UNKNOWN,
                                    format!(
                                        "deployment {dep_label}: process '{}' node '{}' \
                                         <q:send channel=\"{channel}\"> targets a channel \
                                         channels.yaml does not declare",
                                        process.id,
                                        node.id()
                                    ),
                                )
                                .at_node(&process.id, node.id()),
                            );
                        }
                    }
                }
                // `<q:source complexValidator>` refs must exist under rules/.
                for source in &owner.bindings_for(node.id()).sources {
                    for validator in &source.complex_validators {
                        if !deployment.rules.contains_key(validator.trim()) {
                            out.push(
                                LintDiagnostic::error(
                                    codes::DEPLOY_ARTIFACT_REF_UNRESOLVED,
                                    format!(
                                        "deployment {dep_label}: process '{}' <q:source \
                                         channel='{}'> references complexValidator \
                                         '{validator}', which rules/ does not provide",
                                        process.id, source.channel
                                    ),
                                )
                                .at_node(&process.id, node.id()),
                            );
                        }
                    }
                }
            });
        }
    }
}

fn is_template_implementation(implementation: &str) -> bool {
    implementation.ends_with(".hbs")
        || implementation.ends_with(".xsl")
        || implementation.ends_with(".xslt")
}

// ---- FEEL checks -------------------------------------------------------------------------

/// Parse + determinism-check the replay-bound FEEL sites: `<q:alias>` expressions and
/// `<q:dispatch>` case predicates (`require_pure`); sequence-flow conditions parse-check
/// only (evaluated per token pass — not replay-bound).
fn check_feel_sites(deployment: &LoadedDeployment, dep_label: &str, out: &mut Vec<LintDiagnostic>) {
    let mut seen = BTreeSet::new();
    for module in deployment.processes.values() {
        for process in module.processes() {
            if !seen.insert(process.id.clone()) {
                continue;
            }
            visit_nodes(process, &mut |owner, node| {
                let bindings = owner.bindings_for(node.id());
                let node_anchor = || DiagnosticAnchor::BpmnNode {
                    process: process.id.clone(),
                    node: node.id().to_string(),
                };
                for alias in &bindings.aliases {
                    let site = format!(
                        "process '{}' node '{}' alias '{}'",
                        process.id,
                        node.id(),
                        alias.name
                    );
                    check_feel_pure(&alias.expression, &site, node_anchor(), dep_label, out);
                }
                // A point's key and fields are evaluated once, when the token leaves, so they are
                // parse-checked and not held to the replay rule.
                if let Some(point) = bindings.audit.as_ref().and_then(|a| a.point.as_ref()) {
                    let site = format!(
                        "process '{}' node '{}' audit point '{}'",
                        process.id,
                        node.id(),
                        point.name
                    );
                    if let Some(key) = &point.key {
                        let site = format!("{site} key");
                        check_feel_parses(key, &site, node_anchor(), dep_label, out);
                    }
                    for field in &point.fields {
                        let site = format!("{site} field '{}'", field.name);
                        check_feel_parses(&field.expression, &site, node_anchor(), dep_label, out);
                    }
                }
                // The intake predicate is replay-bound the same way a dispatch case is: it
                // decides which process handles a message, so a `now()` in it would make routing
                // depend on the clock. Parse + determinism live here; the vocabulary and
                // disjointness analysis lives in the channel-uniqueness suite, which is the
                // first place that knows the bound codec.
                if let Some(source) = bindings.source() {
                    if let Some(filter) = &source.filter_expression {
                        let site = format!(
                            "process '{}' node '{}' <q:source filterExpression=\"{filter}\">",
                            process.id,
                            node.id()
                        );
                        check_feel_pure(filter, &site, node_anchor(), dep_label, out);
                    }
                }
                if let Some(dispatch) = &bindings.dispatch {
                    for case in &dispatch.cases {
                        let site = format!(
                            "process '{}' node '{}' <q:case when=\"{}\">",
                            process.id,
                            node.id(),
                            case.when
                        );
                        check_feel_pure(&case.when, &site, node_anchor(), dep_label, out);
                    }
                }
            });
            // Sequence-flow conditions, in the process and in every sub-process it contains.
            for_each_flow(process, &mut |flow| {
                if let Some(condition) = &flow.condition {
                    if let Err(e) = sutra_feel::expressions::parse(condition) {
                        out.push(
                            LintDiagnostic::error(
                                &e.code.clone(),
                                format!(
                                    "deployment {dep_label}: process '{}' flow '{}' condition \
                                     does not parse: {}",
                                    process.id, flow.id, e.message
                                ),
                            )
                            .at_node(&process.id, &flow.id),
                        );
                    }
                }
            });
            // Assignment-side FEEL — data-task `<assignment><from>` expressions, the data-store
            // key and query expressions, `<q:param>` expressions and multi-instance completion
            // conditions. Evaluated per pass (not replay-bound), so parse-checked only; a text
            // that does not parse would otherwise surface as a runtime failure on first use.
            visit_nodes(process, &mut |_, node| {
                let site =
                    |what: &str| format!("process '{}' node '{}' {what}", process.id, node.id());
                let anchor = || DiagnosticAnchor::BpmnNode {
                    process: process.id.clone(),
                    node: node.id().to_string(),
                };
                for (what, text) in assignment_feel_sites(node) {
                    check_feel_parses(&text, &site(&what), anchor(), dep_label, out);
                }
            });
        }
    }
}

/// `<q:receipt>` attributes: the expression must parse, each name may appear once (the receipt is a
/// map, so a second would silently hide the first), and an attribute reading a `sensitive` variable
/// is pointed out, because the engine masks it on every receipt and the caller learns nothing.
/// Parse-checked rather than purity-checked: the value is computed once for one answer, never
/// replayed.
fn check_receipt_attributes(
    deployment: &LoadedDeployment,
    dep_label: &str,
    out: &mut Vec<LintDiagnostic>,
) {
    let mut seen_processes = BTreeSet::new();
    for module in deployment.processes.values() {
        for process in module.processes() {
            if !seen_processes.insert(process.id.clone()) {
                continue;
            }
            let anchor = || DiagnosticAnchor::BpmnNode {
                process: process.id.clone(),
                node: process.id.clone(),
            };
            let mut names = BTreeSet::new();
            for attribute in &process.receipt_attributes {
                let site = format!(
                    "process '{}' <q:receipt> attribute '{}'",
                    process.id, attribute.name
                );
                check_feel_parses(&attribute.expression, &site, anchor(), dep_label, out);
                if !names.insert(attribute.name.as_str()) {
                    out.push(
                        LintDiagnostic::error(
                            sutra_bpmn::codes::CONFIG_RECEIPT_ATTRIBUTE_DUPLICATE,
                            format!(
                                "deployment {dep_label}: {site} is declared more than once; a \
                                 receipt carries one value per name."
                            ),
                        )
                        .at_anchor(anchor()),
                    );
                }
                for declared in process.declared_variables.iter().filter(|d| d.sensitive) {
                    if sutra_executor::audit_correlation::expression_reads(
                        &attribute.expression,
                        &declared.name,
                    ) {
                        out.push(
                            LintDiagnostic::warning(
                                sutra_bpmn::codes::CONFIG_RECEIPT_ATTRIBUTE_SENSITIVE,
                                format!(
                                    "deployment {dep_label}: {site} reads sensitive variable \
                                     '{}', so every receipt shows it as {}. Expose a value that \
                                     is safe for the caller to see, or remove the attribute.",
                                    declared.name,
                                    sutra_bpmn::REDACTED_PLACEHOLDER
                                ),
                            )
                            .at_anchor(anchor()),
                        );
                    }
                }
            }
        }
    }
}

/// `<q:reply status>` and the response headers of a destination-less `<q:reply>`: what can be
/// known before anything runs. A literal status must be 200–599, and a literal 3xx needs a
/// declared `Location`; a status expression must parse; each header name must be an HTTP token
/// the flow may set. The same codes as the refusals at the answer, which catch what only an
/// evaluated value shows. A status on a process with no synchronous HTTP intake is pointed out,
/// because nothing would send it.
fn check_reply_heads(
    deployment: &LoadedDeployment,
    definitions: &[ChannelDefinition],
    dep_label: &str,
    out: &mut Vec<LintDiagnostic>,
) {
    use sutra_channels::codes::{OUTBOUND_REPLY_HEADER_INVALID, OUTBOUND_REPLY_STATUS_INVALID};
    use sutra_channels::reply_head as head;
    let mut seen = BTreeSet::new();
    for module in deployment.processes.values() {
        for process in module.processes() {
            if !seen.insert(process.id.clone()) {
                continue;
            }
            let mut status_nodes = Vec::new();
            visit_nodes(process, &mut |owner, node| {
                let Some(reply) = &owner.bindings_for(node.id()).reply else {
                    return;
                };
                if reply.destination.is_some() {
                    return;
                }
                let site = format!("process '{}' node '{}' <q:reply>", process.id, node.id());
                let anchor = || DiagnosticAnchor::BpmnNode {
                    process: process.id.clone(),
                    node: node.id().to_string(),
                };
                for header in &reply.headers {
                    if let Some(fault) = head::reply_header_name_fault(&header.name) {
                        out.push(
                            LintDiagnostic::error(
                                OUTBOUND_REPLY_HEADER_INVALID,
                                format!("deployment {dep_label}: {site}: {fault}."),
                            )
                            .at_anchor(anchor()),
                        );
                    }
                }
                let Some(spec) = &reply.status else {
                    return;
                };
                status_nodes.push(node.id().to_string());
                match head::parse_reply_status_spec(spec) {
                    head::ReplyStatusSpec::Literal(status) => {
                        let has_location = reply
                            .headers
                            .iter()
                            .any(|h| h.name.eq_ignore_ascii_case("location"));
                        if let Some(fault) = head::reply_status_fault(status, has_location) {
                            out.push(
                                LintDiagnostic::error(
                                    OUTBOUND_REPLY_STATUS_INVALID,
                                    format!("deployment {dep_label}: {site}: {fault}."),
                                )
                                .at_anchor(anchor()),
                            );
                        }
                    }
                    head::ReplyStatusSpec::Expression(expr) => check_feel_parses(
                        expr,
                        &format!("{site} status=\"{expr}\""),
                        anchor(),
                        dep_label,
                        out,
                    ),
                }
            });
            if status_nodes.is_empty() {
                continue;
            }
            let inbound: Vec<&ChannelDefinition> = process
                .start_events()
                .into_iter()
                .filter_map(|node| match node {
                    Node::StartEvent { channels, .. } => Some(channels),
                    _ => None,
                })
                .flatten()
                .filter_map(|channel| {
                    definitions
                        .iter()
                        .find(|d| &d.binding.channel_name == channel)
                })
                .collect();
            // A process with no resolvable intake (a callee, a timer start) says nothing either way.
            if inbound.is_empty() {
                continue;
            }
            let answers_synchronously = inbound.iter().any(|def| {
                def.transport.as_deref() == Some("http")
                    && def.effective_ack_mode().eq_ignore_ascii_case("on-complete")
            });
            if !answers_synchronously {
                out.push(
                    LintDiagnostic::warning(
                        codes::CHANNEL_REPLY_STATUS_IGNORED,
                        format!(
                            "deployment {dep_label}: process '{}' sets a reply status (node {}), \
                             but none of its intakes is a synchronous HTTP channel (transport: \
                             http, ack-mode: on-complete). A broker has no status, and an \
                             asynchronous ack always answers 202, so the status is never sent.",
                            process.id,
                            status_nodes.join(", ")
                        ),
                    )
                    .at_process(&process.id),
                );
            }
        }
    }
}

/// The assignment-side FEEL texts one node carries, each with a short label for the diagnostic.
fn assignment_feel_sites(node: &Node) -> Vec<(String, String)> {
    let mut sites = Vec::new();
    match node {
        Node::ServiceTask {
            data_mapping,
            params,
            ..
        } => {
            push_data_mapping_sites(data_mapping, &mut sites);
            for param in params {
                sites.push((
                    format!("<q:param name=\"{}\"> expression", param.name),
                    param.expression.clone(),
                ));
            }
        }
        Node::DataTask { data_mapping, .. } => push_data_mapping_sites(data_mapping, &mut sites),
        Node::MultiInstance {
            completion_condition: Some(condition),
            ..
        } => sites.push((
            "multi-instance completionCondition".to_string(),
            condition.clone(),
        )),
        _ => {}
    }
    sites
}

fn push_data_mapping_sites(
    mapping: &sutra_bpmn::model::DataMapping,
    sites: &mut Vec<(String, String)>,
) {
    for assignment in &mapping.assignments {
        sites.push((
            format!("<assignment> to '{}'", assignment.target_var),
            assignment.expression.clone(),
        ));
    }
    for read in &mapping.store_reads {
        sites.push((
            format!("data-store '{}' read key", read.store),
            read.key_expression.clone(),
        ));
        if let Some(query) = &read.query {
            if let sutra_bpmn::StoreQueryMode::Range { to_expression } = &query.mode {
                sites.push((
                    format!("data-store '{}' query @to", read.store),
                    to_expression.clone(),
                ));
            }
            if let Some(after) = &query.after_expression {
                sites.push((
                    format!("data-store '{}' query @after", read.store),
                    after.clone(),
                ));
            }
        }
    }
    for write in &mapping.store_writes {
        sites.push((
            format!("data-store '{}' write key", write.store),
            write.key_expression.clone(),
        ));
    }
    for decode in &mapping.message_decodes {
        sites.push((
            format!("<q:decode> '{}' expression", decode.name),
            decode.expression.clone(),
        ));
        if let Some(content_type) = &decode.content_type_expression {
            sites.push((
                format!("<q:decode> '{}' contentType", decode.name),
                content_type.clone(),
            ));
        }
    }
}

/// Apply `f` to every sequence flow of `process` and, recursively, of its embedded /
/// transaction / event / ad-hoc sub-processes.
fn for_each_flow(
    process: &ProcessDefinition,
    f: &mut impl FnMut(&sutra_bpmn::model::SequenceFlow),
) {
    for flow in process.flows() {
        f(flow);
    }
    for node in process.nodes() {
        match node {
            Node::SubProcess { inner, .. }
            | Node::TransactionSubProcess { inner, .. }
            | Node::EventSubProcess { inner, .. }
            | Node::AdHocSubProcess { inner, .. } => for_each_flow(inner, f),
            Node::MultiInstance { inner, .. } | Node::StandardLoop { inner, .. } => {
                if let Node::SubProcess { inner, .. } | Node::TransactionSubProcess { inner, .. } =
                    inner.as_ref()
                {
                    for_each_flow(inner, f);
                }
            }
            _ => {}
        }
    }
}

/// Parse-check one FEEL text (no determinism requirement).
fn check_feel_parses(
    expression: &str,
    site: &str,
    anchor: DiagnosticAnchor,
    dep_label: &str,
    out: &mut Vec<LintDiagnostic>,
) {
    if let Err(e) = sutra_feel::expressions::parse(expression) {
        out.push(
            LintDiagnostic::error(
                &e.code.clone(),
                format!(
                    "deployment {dep_label}: {site} does not parse: {}",
                    e.message
                ),
            )
            .at_anchor(anchor),
        );
    }
}

/// Every `config.<key>` a timer expression reads must be declared under `properties:` in
/// `package.yaml` — otherwise it would evaluate to null when the timer is armed, and a start
/// timer would refuse to activate. Caught here so `sutra lint` and `sutra package` say so first.
fn check_timer_config_keys(
    deployment: &LoadedDeployment,
    dep_label: &str,
    out: &mut Vec<LintDiagnostic>,
) {
    let mut seen = BTreeSet::new();
    for module in deployment.processes.values() {
        for process in module.processes() {
            if !seen.insert(process.id.clone()) {
                continue;
            }
            visit_nodes(process, &mut |owner, node| {
                for site in owner.node_timer_expressions(node) {
                    let Ok(keys) =
                        sutra_bpmn::timer::timer_expression_config_keys(&site.expression)
                    else {
                        continue; // the loader already refused an unparseable expression
                    };
                    for key in keys {
                        if deployment.properties.contains_key(&key) {
                            continue;
                        }
                        out.push(
                            LintDiagnostic::error(
                                sutra_bpmn::codes::CONFIG_BPMN_TIMER_CONFIG_UNDECLARED,
                                format!(
                                    "deployment {dep_label}: process '{}' node '{}' {} expression \
                                     '{}' reads config.{key}, but package.yaml declares no \
                                     property '{key}' (declared: {}). Add it under properties:.",
                                    process.id,
                                    site.node_id,
                                    site.site,
                                    site.expression,
                                    if deployment.properties.is_empty() {
                                        "none".to_string()
                                    } else {
                                        deployment
                                            .properties
                                            .keys()
                                            .cloned()
                                            .collect::<Vec<_>>()
                                            .join(", ")
                                    }
                                ),
                            )
                            .at_node(&process.id, &site.node_id),
                        );
                    }
                }
            });
        }
    }
}

/// Every name a timer expression reads (a timer event body, `q:timeout@duration`,
/// `q:retry@initialDelay` / `@maxDelay`) must be one something in scope provides: `config`, a
/// declared variable or data object, the intake payload, or a variable the process (or a process
/// that calls it) provably sets — the same reasoning the template-input check applies. Anything
/// else would be null when the timer is armed; most often it is a mistyped literal, and the
/// message then names the literal that was meant. Errors, so `sutra lint`, `sutra package` and
/// the engine's deployment planning all refuse it.
pub fn timer_expression_name_faults(
    deployment: &LoadedDeployment,
    dep_label: &str,
) -> Vec<LintDiagnostic> {
    let mut out = Vec::new();
    let reachable = reachable_roots(deployment);
    let mut seen = BTreeSet::new();
    for module in deployment.processes.values() {
        for process in module.processes() {
            if !seen.insert(process.id.clone()) {
                continue;
            }
            let mut available: BTreeSet<String> =
                FIXED_ROOTS.iter().map(|s| s.to_string()).collect();
            available.insert("config".to_string());
            available.insert("payload".to_string());
            if let Some(roots) = reachable.get(&process.id) {
                available.extend(roots.iter().cloned());
            }
            visit_nodes(process, &mut |owner, node| {
                for site in owner.node_timer_expressions(node) {
                    let Ok(roots) = sutra_bpmn::timer::timer_expression_roots(&site.expression)
                    else {
                        continue; // the loader already refused an unparseable expression
                    };
                    for root in roots {
                        if available.contains(&root) {
                            continue;
                        }
                        let hint =
                            match sutra_bpmn::timer::suggest_duration_literal(&site.expression) {
                                Some(literal) => format!(
                                    " It looks like a mistyped literal: did you mean {literal}?"
                                ),
                                None => " Declare it (<q:variable>), set it before the timer, or \
                                     read it from config.<key>."
                                    .to_string(),
                            };
                        out.push(
                            LintDiagnostic::error(
                                sutra_bpmn::codes::CONFIG_BPMN_TIMER_EXPRESSION_UNKNOWN_NAME,
                                format!(
                                    "deployment {dep_label}: process '{}' node '{}' {} expression \
                                     '{}' reads '{root}', which nothing in scope provides (not \
                                     config, a declared variable, the payload or a variable the \
                                     process sets), so it would be null when the timer is \
                                     armed.{hint}",
                                    process.id, site.node_id, site.site, site.expression
                                ),
                            )
                            .at_node(&process.id, &site.node_id),
                        );
                    }
                }
            });
        }
    }
    out
}

fn check_feel_pure(
    expression: &str,
    site: &str,
    anchor: DiagnosticAnchor,
    dep_label: &str,
    out: &mut Vec<LintDiagnostic>,
) {
    match sutra_feel::expressions::parse(expression) {
        Err(e) => out.push(
            LintDiagnostic::error(
                &e.code.clone(),
                format!(
                    "deployment {dep_label}: {site} does not parse: {}",
                    e.message
                ),
            )
            .at_anchor(anchor),
        ),
        Ok(expr) => {
            if let Err(e) = sutra_feel::expressions::require_pure_expr(&expr, site) {
                out.push(
                    LintDiagnostic::error(
                        &e.code.clone(),
                        format!("deployment {dep_label}: {}", e.message),
                    )
                    .at_anchor(anchor),
                );
            }
        }
    }
}

// ---- template input validation (type safety) ------------------------------------------------

/// The fixed render-context roots the executor always supplies.
/// The template inputs every intake provides, whatever the channel or codec. `validation`
/// belongs here because `sutra_channels::intake` inserts it UNCONDITIONALLY on every
/// message — before the `<q:onValidation>` policy runs, and whether or not the codec has a
/// structural tier. Omitting it made this check reject a template reading `validation.*`
/// that the runtime would have rendered perfectly well: the scaffolded validation-gateway
/// sample could not be packaged at all.
const FIXED_ROOTS: [&str; 5] = ["uuid", "now", "vars", "event", "validation"];

/// A process's resolved intake for the field checks.
struct Intake {
    payload_var: String,
    codec_label: String,
    fields: IntakeFields,
}

/// How a resolved intake's payload paths are field-checked.
enum IntakeFields {
    /// A single pinned message type: resolve each path against `shape` (`None` = an opaque
    /// codec / no schema ⇒ an Unverifiable WARNING).
    Single {
        message_type: String,
        shape: Option<SchemaShape>,
    },
    /// A `messageTypePattern` (or multi-type codec) with no pin and no enumerable
    /// candidates — a blanket FIELD_TYPE_UNPINNED warning.
    Unpinned,
    /// C5 — a `messageTypePattern` over an enumerable codec: the matching message types and
    /// their shapes, for the field-intersection check.
    Candidates {
        types: Vec<String>,
        shapes: Vec<SchemaShape>,
    },
}

fn resolve_intake(
    deployment: &LoadedDeployment,
    process: &ProcessDefinition,
    definitions: &[ChannelDefinition],
) -> Option<Intake> {
    let mut source: Option<&SourceBinding> = None;
    for node in process.start_events() {
        if let Some(s) = process.bindings_for(node.id()).source() {
            if source.is_some() {
                return None; // more than one intake — ambiguous, skip
            }
            source = Some(s);
        }
    }
    let source = source?;
    let payload_var = source.name.clone();
    let def = definitions
        .iter()
        .find(|d| d.binding.channel_name == source.channel);
    let codec_name = def.map(|d| d.binding.codec.clone()).unwrap_or_default();
    let codec_label = if codec_name.trim().is_empty() {
        "none".to_string()
    } else {
        codec_name.clone()
    };
    // No channel / no codec — an intake-less flow whose payload paths cannot be shaped.
    if codec_name.trim().is_empty() || def.is_none() {
        return Some(Intake {
            payload_var,
            codec_label,
            fields: IntakeFields::Single {
                message_type: String::new(),
                shape: None,
            },
        });
    }
    // C5 — a messageTypePattern intake resolves to every matching type's shape.
    if let Some(pattern) = &source.message_type_pattern {
        return Some(pattern_intake(
            deployment,
            payload_var,
            codec_label,
            &codec_name,
            pattern,
        ));
    }
    let declared = declared_types(deployment, &codec_name);
    let pinned_type = match &source.message_type_value {
        Some(value) => Some(value.clone()),
        None => match declared.as_list() {
            [only] => Some(only.clone()),
            [] => None, // open codec, no pin — shape resolves to none (Unverifiable)
            _ => {
                return Some(Intake {
                    payload_var,
                    codec_label,
                    fields: IntakeFields::Unpinned,
                })
            }
        },
    };
    let message_type = pinned_type.unwrap_or_default();
    let shape = resolve_shape(deployment, &codec_name, &message_type);
    Some(Intake {
        payload_var,
        codec_label,
        fields: IntakeFields::Single {
            message_type,
            shape,
        },
    })
}

/// C5 — a `messageTypePattern` source. When the codec has an enumerable type set the intake
/// carries the pattern-matching types + their shapes so the field check can intersect them.
/// An open-typed codec, an uncompilable pattern, or a pattern matching no shapeable type
/// stays type-not-pinned (blanket WARN) — the dead-pattern ERROR is the uniqueness check's.
fn pattern_intake(
    deployment: &LoadedDeployment,
    payload_var: String,
    codec_label: String,
    codec_name: &str,
    pattern: &str,
) -> Intake {
    let Ok(re) = Regex::new(&format!("^(?:{pattern})$")) else {
        return Intake {
            payload_var,
            codec_label,
            fields: IntakeFields::Unpinned,
        };
    };
    let declared = declared_types(deployment, codec_name);
    let types: Vec<String> = declared
        .as_list()
        .iter()
        .filter(|t| re.is_match(t))
        .cloned()
        .collect();
    let shapes: Vec<SchemaShape> = types
        .iter()
        .filter_map(|t| resolve_shape(deployment, codec_name, t))
        .collect();
    let fields = if shapes.is_empty() {
        IntakeFields::Unpinned
    } else {
        IntakeFields::Candidates { types, shapes }
    };
    Intake {
        payload_var,
        codec_label,
        fields,
    }
}

/// A process's own roots: `<q:variables>` declarations, alias names, payload-var names —
/// plus (a deliberate superset over the reference pass, to stay conservative until
/// the analyzers converge) data-mapping targets and `<q:output variable>` bindings.
fn own_roots(process: &ProcessDefinition) -> BTreeSet<String> {
    let mut roots: BTreeSet<String> = process
        .declared_variables
        .iter()
        .map(|d| d.name.clone())
        .collect();
    visit_nodes(process, &mut |owner, node| {
        let bindings = owner.bindings_for(node.id());
        for alias in &bindings.aliases {
            roots.insert(alias.name.clone());
        }
        for source in &bindings.sources {
            roots.insert(source.name.clone());
        }
        if let Some(output) = &bindings.output {
            roots.insert(output.variable.clone());
        }
        let mapping = match node {
            Node::ServiceTask { data_mapping, .. } => Some(data_mapping),
            Node::DataTask { data_mapping, .. } => Some(data_mapping),
            _ => None,
        };
        if let Some(mapping) = mapping {
            for read in &mapping.store_reads {
                roots.insert(read.target_var.clone());
            }
            for decode in &mapping.message_decodes {
                roots.insert(decode.name.clone());
            }
            for assignment in &mapping.assignments {
                roots.insert(assignment.target_var.clone());
            }
        }
    });
    roots
}

/// The sibling process ids a process dispatches into (call activities + `<q:dispatch>`).
fn callees_of(process: &ProcessDefinition, module_pids: &BTreeSet<String>) -> BTreeSet<String> {
    let mut callees = BTreeSet::new();
    let mut add = |called: &str| {
        if called.is_empty() {
            return;
        }
        if module_pids.contains(called) {
            callees.insert(called.to_string());
        } else if let Some((_, local)) = called.rsplit_once(':') {
            if module_pids.contains(local) {
                callees.insert(local.to_string());
            }
        }
    };
    visit_nodes(process, &mut |owner, node| {
        if let Node::CallActivity { called_element, .. } = node {
            add(called_element);
        }
        if let Some(dispatch) = &owner.bindings_for(node.id()).dispatch {
            if let Some(default) = &dispatch.default_called_element {
                add(default);
            }
            for case in &dispatch.cases {
                add(&case.called_element);
            }
        }
    });
    callees
}

/// The refusals a deploy adds for a package that reads, and that a stored package keeps running
/// with: a literal `local://` send to another package, a called element no process of the package
/// answers to, a wait inside a sub-process, a called process or a compensation handler, a loop
/// marker the engine cannot run, a compensation boundary event with no handler, and a NOT NULL
/// column with a DEFAULT under an optional member of a data-store record. The archive reader lets them through, so what an earlier engine accepted
/// still loads; each deploy path asks this, and refuses a new deploy on an error.
pub fn deployment_send_faults(deployment: &LoadedDeployment) -> Vec<LintDiagnostic> {
    let dep_label = format!(
        "{}/{}/{} ({})",
        deployment.tenant,
        deployment.module,
        deployment.version,
        deployment.id.value()
    );
    let mut out = Vec::new();
    check_local_send_destinations(deployment, &dep_label, &mut out);
    check_called_elements(deployment, &dep_label, &mut out);
    check_waits_in_inline_scopes(deployment, &dep_label, &mut out);
    check_loop_markers(deployment, &dep_label, &mut out);
    check_compensation_handlers(deployment, &dep_label, &mut out);
    check_end_event_throws(deployment, &dep_label, &mut out);
    check_optional_columns(deployment, &dep_label, &mut out);
    out
}

/// The codes [`deployment_send_faults`] raises, which the archive reader does not refuse on.
pub(crate) const DEPLOY_PATH_ONLY_CODES: [&str; 7] = [
    codes::CONFIG_SEND_LOCAL_DESTINATION_CROSSES_PACKAGE,
    codes::CONFIG_CALL_ACTIVITY_UNKNOWN_CALLED_ELEMENT,
    sutra_bpmn::codes::CONFIG_BPMN_WAIT_UNSUPPORTED_SCOPE,
    sutra_bpmn::codes::CONFIG_BPMN_LOOP_NOT_APPLICABLE,
    sutra_bpmn::codes::PARSE_BOUNDARY_EVENT_INVALID_REF,
    codes::CONFIG_DATASTORE_COLUMN_NOT_NULLABLE,
    sutra_bpmn::codes::PARSE_THROW_SEND_REQUIRED,
];

/// A literal `<q:send destination="local://…">` must address one of this package's own
/// `transport: local` inbound channels, as `local://<tenant>/<module>/<version>/<channel>`. Any
/// other is another package (another version of this one included) or an address the runtime
/// cannot read. A destination with `${` is built at run time and is not judged.
fn check_local_send_destinations(
    deployment: &LoadedDeployment,
    dep_label: &str,
    out: &mut Vec<LintDiagnostic>,
) {
    let local_inbound: BTreeSet<String> = deployment
        .channels_yaml
        .as_ref()
        .and_then(|yaml| {
            load_channel_definitions(
                yaml.as_bytes(),
                &deployment.tenant,
                &deployment.module,
                &deployment.version,
                "channels.yaml",
            )
            .ok()
        })
        .unwrap_or_default()
        .into_iter()
        .filter(|d| !d.is_outbound() && d.transport.as_deref() == Some("local"))
        .map(|d| d.binding.channel_name)
        .collect();
    let own_prefix = format!(
        "local://{}/{}/{}/",
        deployment.tenant, deployment.module, deployment.version
    );
    let mut seen = BTreeSet::new();
    for module in deployment.processes.values() {
        for process in module.processes() {
            if !seen.insert(process.id.clone()) {
                continue;
            }
            visit_nodes(process, &mut |owner, node| {
                let Some(send) = &owner.bindings_for(node.id()).send else {
                    return;
                };
                let Some(destination) = send.destination.as_deref().map(str::trim) else {
                    return;
                };
                if !destination.starts_with("local://") || destination.contains("${") {
                    return;
                }
                let own = destination
                    .strip_prefix(&own_prefix)
                    .is_some_and(|channel| local_inbound.contains(channel));
                if own {
                    return;
                }
                out.push(
                    LintDiagnostic::error(
                        codes::CONFIG_SEND_LOCAL_DESTINATION_CROSSES_PACKAGE,
                        format!(
                            "deployment {dep_label}: process '{}' node '{}' sends to \
                             '{destination}', which is not a 'transport: local' inbound channel \
                             of this package ({own_prefix}<channel>). A local address does not \
                             cross packages, versions of one package included: send on an \
                             outbound channel the other package listens on",
                            process.id,
                            node.id()
                        ),
                    )
                    .at_node(&process.id, node.id()),
                );
            });
        }
    }
}

/// Every call activity's `calledElement` (unless a `<q:dispatch>` replaces it), and every
/// `<q:dispatch>` case and default, must name a process of this package: by id, or by the part
/// after its last `:`, as a call resolves it.
fn check_called_elements(
    deployment: &LoadedDeployment,
    dep_label: &str,
    out: &mut Vec<LintDiagnostic>,
) {
    let mut seen = BTreeSet::new();
    for module in deployment.processes.values() {
        for process in module.processes() {
            if !seen.insert(process.id.clone()) {
                continue;
            }
            visit_nodes(process, &mut |owner, node| {
                for (what, called) in called_elements_of(owner, node) {
                    let called = called.trim();
                    if called.is_empty() || called_process(deployment, called).is_some() {
                        continue;
                    }
                    out.push(
                        LintDiagnostic::error(
                            codes::CONFIG_CALL_ACTIVITY_UNKNOWN_CALLED_ELEMENT,
                            format!(
                                "deployment {dep_label}: process '{}' node '{}' {what} \
                                 '{called}' names no process of this package",
                                process.id,
                                node.id()
                            ),
                        )
                        .at_node(&process.id, node.id()),
                    );
                }
            });
        }
    }
}

/// Every called element `node` can select: (where it is written, the name).
fn called_elements_of<'a>(
    owner: &'a ProcessDefinition,
    node: &'a Node,
) -> Vec<(&'static str, &'a str)> {
    let mut named = Vec::new();
    let dispatch = &owner.bindings_for(node.id()).dispatch;
    // With a `<q:dispatch>` the static `calledElement` is never used.
    if let (Node::CallActivity { called_element, .. }, None) = (node, dispatch) {
        named.push(("calledElement", called_element.as_str()));
    }
    if let Some(dispatch) = dispatch {
        if let Some(default) = &dispatch.default_called_element {
            named.push(("<q:dispatch> default", default.as_str()));
        }
        for case in &dispatch.cases {
            named.push(("<q:dispatch> case", case.called_element.as_str()));
        }
    }
    named
}

/// The process of this package `called` names: by id, or by the part after its last `:`.
fn called_process<'a>(
    deployment: &'a LoadedDeployment,
    called: &str,
) -> Option<&'a ProcessDefinition> {
    let find = |id: &str| {
        deployment
            .processes
            .get(id)
            .and_then(|module| module.process(id).ok())
    };
    find(called).or_else(|| called.rsplit_once(':').and_then(|(_, local)| find(local)))
}

/// Visit every embedded definition of `process`: the scope's node and its inner definition.
/// Descends to any depth and looks through loop wrappers.
fn visit_scopes(process: &ProcessDefinition, visit: &mut impl FnMut(&Node, &ProcessDefinition)) {
    for node in process.nodes() {
        let scope = unwrap_loop(node);
        if let Node::SubProcess { inner, .. }
        | Node::TransactionSubProcess { inner, .. }
        | Node::AdHocSubProcess { inner, .. }
        | Node::EventSubProcess { inner, .. } = scope
        {
            visit(scope, inner);
            visit_scopes(inner, visit);
        }
    }
}

/// The activity a loop wrapper repeats; any other node is itself.
fn unwrap_loop(node: &Node) -> &Node {
    match node {
        Node::MultiInstance { inner, .. } | Node::StandardLoop { inner, .. } => unwrap_loop(inner),
        other => other,
    }
}

/// How `node` parks a durable wait when it runs, in the words of the diagnostic; `None` if it does
/// not. Bindings are read from `owner`. A sub-process node answers `None`: its own nodes are judged.
fn parking_construct(owner: &ProcessDefinition, node: &Node) -> Option<&'static str> {
    match unwrap_loop(node) {
        Node::UserTask { .. } => Some("a userTask"),
        Node::ReceiveTask { .. } => Some("a receiveTask"),
        Node::MessageCatchEvent { .. } => Some("a message catch event"),
        Node::TimerCatchEvent { .. } => Some("a timer catch event"),
        Node::ServiceTask {
            id, implementation, ..
        } => {
            if implementation.starts_with(sutra_bpmn::model::CHANNEL_CALL_PREFIX) {
                Some("a channel call")
            } else if owner.has_retry_policy(id) {
                Some("a serviceTask with <q:retry>")
            } else if owner.has_continue_reply(id) {
                Some("a serviceTask with <q:reply continue=\"true\">")
            } else {
                None
            }
        }
        _ => None,
    }
}

/// A sub-process, a called process and a compensation handler run within one step, so none can
/// wait: a wait inside one, and a call to a process that waits, are refused.
fn check_waits_in_inline_scopes(
    deployment: &LoadedDeployment,
    dep_label: &str,
    out: &mut Vec<LintDiagnostic>,
) {
    let mut seen = BTreeSet::new();
    for module in deployment.processes.values() {
        for process in module.processes() {
            if !seen.insert(process.id.clone()) {
                continue;
            }
            visit_scopes(process, &mut |scope, inner| {
                for node in inner.nodes() {
                    let Some(construct) = parking_construct(inner, node) else {
                        continue;
                    };
                    out.push(
                        LintDiagnostic::error(
                            sutra_bpmn::codes::CONFIG_BPMN_WAIT_UNSUPPORTED_SCOPE,
                            format!(
                                "deployment {dep_label}: process '{}' sub-process '{}' contains \
                                 '{}', {construct}. A sub-process runs in one step and cannot \
                                 wait: the token would pass the wait. Move it to the top level of \
                                 the process",
                                process.id,
                                scope.id(),
                                node.id()
                            ),
                        )
                        .at_node(&process.id, node.id()),
                    );
                }
            });
            // The handlers of the top level; an inner scope refuses every wait already.
            let mut reported = BTreeSet::new();
            for (boundary, node) in handler_paths(process) {
                let Some(construct) = parking_construct(process, node) else {
                    continue;
                };
                if !reported.insert(node.id()) {
                    continue;
                }
                out.push(
                    LintDiagnostic::error(
                        sutra_bpmn::codes::CONFIG_BPMN_WAIT_UNSUPPORTED_SCOPE,
                        format!(
                            "deployment {dep_label}: process '{}' compensation handler of boundary \
                             '{boundary}' reaches '{}', {construct}. A handler runs in one step \
                             and cannot wait. Move the wait to the main flow of the process",
                            process.id,
                            node.id()
                        ),
                    )
                    .at_node(&process.id, node.id()),
                );
            }
            visit_nodes(process, &mut |owner, node| {
                if !matches!(node, Node::CallActivity { .. }) {
                    return;
                }
                let mut judged = BTreeSet::new();
                for (_, called) in called_elements_of(owner, node) {
                    let Some(callee) = called_process(deployment, called.trim()) else {
                        continue;
                    };
                    if !judged.insert(callee.id.as_str()) {
                        continue;
                    }
                    let waits: Vec<String> = callee
                        .nodes()
                        .iter()
                        .filter(|n| parking_construct(callee, n).is_some())
                        .map(|n| format!("'{}'", n.id()))
                        .collect();
                    if waits.is_empty() {
                        continue;
                    }
                    let called = called.trim();
                    out.push(
                        LintDiagnostic::error(
                            sutra_bpmn::codes::CONFIG_BPMN_WAIT_UNSUPPORTED_SCOPE,
                            format!(
                                "deployment {dep_label}: process '{}' call activity '{}' calls \
                                 '{called}', which waits at {}. A called process runs in one step \
                                 and cannot wait. Move the wait to the calling process, or start \
                                 '{called}' by a message",
                                process.id,
                                node.id(),
                                waits.join(", ")
                            ),
                        )
                        .at_node(&process.id, node.id()),
                    );
                }
            });
        }
    }
}

/// The nodes on the path of each compensation handler of `process`, with the boundary the path
/// starts at: along the flows, from a link throw to its catch, and through the boundary events
/// attached to what is reached.
fn handler_paths(process: &ProcessDefinition) -> Vec<(&str, &Node)> {
    let mut paths = Vec::new();
    for boundary in process.nodes() {
        let Node::BoundaryEvent {
            id,
            kind: BoundaryKind::Compensation,
            ..
        } = boundary
        else {
            continue;
        };
        let mut queue: Vec<&str> = process
            .outgoing(id)
            .iter()
            .map(|f| f.target_ref.as_str())
            .collect();
        let mut seen = BTreeSet::new();
        while let Some(next) = queue.pop() {
            if !seen.insert(next) {
                continue;
            }
            let Ok(node) = process.node(next) else {
                continue;
            };
            paths.push((id.as_str(), node));
            queue.extend(process.outgoing(next).iter().map(|f| f.target_ref.as_str()));
            for other in process.nodes() {
                match (node, other) {
                    (
                        Node::IntermediateThrowEvent {
                            kind: ThrowKind::Link,
                            reference: Some(name),
                            ..
                        },
                        Node::LinkCatchEvent { id, link_name, .. },
                    ) if link_name == name => queue.push(id),
                    (
                        _,
                        Node::BoundaryEvent {
                            id,
                            attached_to_ref,
                            ..
                        },
                    ) if attached_to_ref == next => queue.push(id),
                    _ => {}
                }
            }
        }
    }
    paths
}

/// `process` and every definition embedded in it, to any depth.
fn scopes_of(process: &ProcessDefinition, visit: &mut impl FnMut(&ProcessDefinition)) {
    visit(process);
    visit_scopes(process, &mut |_, inner| visit(inner));
}

/// A message end event declares what it emits, like a message throw.
fn check_end_event_throws(
    deployment: &LoadedDeployment,
    dep_label: &str,
    out: &mut Vec<LintDiagnostic>,
) {
    let mut seen = BTreeSet::new();
    for module in deployment.processes.values() {
        for process in module.processes() {
            if !seen.insert(process.id.clone()) {
                continue;
            }
            scopes_of(process, &mut |scope| {
                for node in scope.nodes() {
                    let Node::EndEvent {
                        id,
                        throws: Some(throw),
                        ..
                    } = node
                    else {
                        continue;
                    };
                    if throw.kind != ThrowKind::Message || scope.bindings_for(id).send.is_some() {
                        continue;
                    }
                    out.push(
                        LintDiagnostic::error(
                            sutra_bpmn::codes::PARSE_THROW_SEND_REQUIRED,
                            format!(
                                "deployment {dep_label}: process '{}' end event '{id}' is a \
                                 message end but carries no <q:send>: declare what it emits",
                                process.id
                            ),
                        )
                        .at_node(&process.id, id),
                    );
                }
            });
        }
    }
}

/// A compensation boundary leads to its handler, by an association or a sequence flow; one that
/// leads nowhere compensates nothing.
fn check_compensation_handlers(
    deployment: &LoadedDeployment,
    dep_label: &str,
    out: &mut Vec<LintDiagnostic>,
) {
    let mut seen = BTreeSet::new();
    for module in deployment.processes.values() {
        for process in module.processes() {
            if !seen.insert(process.id.clone()) {
                continue;
            }
            scopes_of(process, &mut |scope| {
                for node in scope.nodes() {
                    let Node::BoundaryEvent {
                        id,
                        kind: BoundaryKind::Compensation,
                        ..
                    } = node
                    else {
                        continue;
                    };
                    if !scope.outgoing(id).is_empty() {
                        continue;
                    }
                    out.push(
                        LintDiagnostic::error(
                            sutra_bpmn::codes::PARSE_BOUNDARY_EVENT_INVALID_REF,
                            format!(
                                "deployment {dep_label}: process '{}' compensation boundary event \
                                 '{id}' has no handler: draw an association or a sequence flow \
                                 to one",
                                process.id
                            ),
                        )
                        .at_node(&process.id, id),
                    );
                }
            });
        }
    }
}

/// An escalation boundary on a task catches what is thrown beside the task, at any time: a warning,
/// since that is rarely what the drawing says.
fn check_escalation_boundaries(
    deployment: &LoadedDeployment,
    dep_label: &str,
    out: &mut Vec<LintDiagnostic>,
) {
    let mut seen = BTreeSet::new();
    for module in deployment.processes.values() {
        for process in module.processes() {
            if !seen.insert(process.id.clone()) {
                continue;
            }
            scopes_of(process, &mut |scope| {
                for node in scope.nodes() {
                    let Node::BoundaryEvent {
                        id,
                        kind: BoundaryKind::Escalation,
                        attached_to_ref,
                        ..
                    } = node
                    else {
                        continue;
                    };
                    let has_inner_scope = scope.node(attached_to_ref).is_ok_and(|on| {
                        matches!(
                            unwrap_loop(on),
                            Node::SubProcess { .. }
                                | Node::TransactionSubProcess { .. }
                                | Node::AdHocSubProcess { .. }
                                | Node::CallActivity { .. }
                        )
                    });
                    if has_inner_scope {
                        continue;
                    }
                    out.push(
                        LintDiagnostic::warning(
                            sutra_bpmn::codes::PARSE_BOUNDARY_EVENT_INVALID_REF,
                            format!(
                                "deployment {dep_label}: process '{}' escalation boundary event \
                                 '{id}' is attached to '{attached_to_ref}', which throws no \
                                 escalation: it catches what is thrown beside it, at any time. Put \
                                 the part that can escalate into a sub-process and attach it there",
                                process.id
                            ),
                        )
                        .at_node(&process.id, id),
                    );
                }
            });
        }
    }
}

/// A loop is one step: it repeats only an activity that finishes within it. A marker the loader
/// dropped, and one on a transaction or event sub-process, are refused.
fn check_loop_markers(
    deployment: &LoadedDeployment,
    dep_label: &str,
    out: &mut Vec<LintDiagnostic>,
) {
    let mut seen = BTreeSet::new();
    for module in deployment.processes.values() {
        for process in module.processes() {
            if !seen.insert(process.id.clone()) {
                continue;
            }
            let mut refuse = |node_id: &str, why: String| {
                out.push(
                    LintDiagnostic::error(
                        sutra_bpmn::codes::CONFIG_BPMN_LOOP_NOT_APPLICABLE,
                        format!(
                            "deployment {dep_label}: process '{}' node '{node_id}' {why}",
                            process.id
                        ),
                    )
                    .at_node(&process.id, node_id),
                );
            };
            dropped_and_unrunnable_loops(process, &mut refuse);
            visit_scopes(process, &mut |_, inner| {
                dropped_and_unrunnable_loops(inner, &mut refuse);
            });
        }
    }
}

/// The loop faults one definition shows by itself.
fn dropped_and_unrunnable_loops(
    definition: &ProcessDefinition,
    refuse: &mut impl FnMut(&str, String),
) {
    for node_id in &definition.ignored_loop_markers {
        let mut why = "has a loop marker, but only an activity that finishes within one step can \
                       be looped; it would run once"
            .to_string();
        if definition.node(node_id).is_ok_and(Node::is_wait_state) {
            why.push_str("; to wait several times, loop back to it with a gateway");
        }
        refuse(node_id, why);
    }
    for node in definition.nodes() {
        if !matches!(node, Node::MultiInstance { .. } | Node::StandardLoop { .. }) {
            continue;
        }
        let kind = match unwrap_loop(node) {
            Node::TransactionSubProcess { .. } => "a transaction",
            Node::EventSubProcess { .. } => "an event sub-process",
            _ => continue,
        };
        refuse(
            node.id(),
            format!("is {kind} with a loop marker, which the engine does not run"),
        );
    }
}

/// A start event and a wait on one channel, with message types that can overlap: a message that
/// correlates to a parked instance answers its wait and starts nothing, so a flow that meant to
/// start a second instance with a repeated key does not. A warning, at the start. Not for a start
/// the channel's `uncorrelated: start` reserves: taking only what no wait correlates is its point.
fn check_start_and_wait(
    deployment: &LoadedDeployment,
    definitions: &[ChannelDefinition],
    dep_label: &str,
    out: &mut Vec<LintDiagnostic>,
) {
    let mut processes: Vec<&ProcessDefinition> = Vec::new();
    let mut seen = BTreeSet::new();
    for module in deployment.processes.values() {
        for process in module.processes() {
            if seen.insert(process.id.clone()) {
                processes.push(process);
            }
        }
    }
    let waits: Vec<sutra_channels::WaitSubscription> = processes
        .iter()
        .flat_map(|p| sutra_channels::wait_subscriptions(p))
        .collect();
    for process in &processes {
        for start in process.start_events() {
            let Node::StartEvent { channels, .. } = start else {
                continue;
            };
            let source = process.bindings_for(start.id()).source();
            let (start_type, start_pattern) = (
                source.and_then(|s| s.message_type_value.as_deref()),
                source.and_then(|s| s.message_type_pattern.as_deref()),
            );
            for channel in channels {
                let reserved = definitions.iter().any(|d| {
                    !d.is_outbound()
                        && d.binding.channel_name == *channel
                        && d.binding.uncorrelated_start() == Some(process.id.as_str())
                });
                if reserved {
                    continue;
                }
                let overlapping: Vec<String> = waits
                    .iter()
                    .filter(|w| {
                        w.channel == *channel
                            && sutra_channels::message_types_can_overlap(
                                w.message_type.as_deref(),
                                w.message_type_pattern.as_deref(),
                                start_type,
                                start_pattern,
                            )
                    })
                    .map(|w| format!("{}/{}", w.process_id, w.node_id))
                    .collect();
                if overlapping.is_empty() {
                    continue;
                }
                out.push(
                    LintDiagnostic::warning(
                        codes::CONFIG_CHANNEL_START_AND_WAIT,
                        format!(
                            "deployment {dep_label}: process '{}' start event '{}' and the wait at \
                             {} are both on channel '{channel}' with message types that can \
                             overlap. A message that correlates to a parked instance answers its \
                             wait and starts nothing, so a repeated key never starts a second \
                             instance; give them disjoint message types or separate channels if one \
                             is meant",
                            process.id,
                            start.id(),
                            overlapping.join(", ")
                        ),
                    )
                    .at_node(&process.id, start.id()),
                );
            }
        }
    }
}

/// reachable(P) = own(P) ∪ ⋃ own(Q) over every transitive caller Q (a dispatched
/// sub-process inherits its caller's execution context).
fn reachable_roots(deployment: &LoadedDeployment) -> BTreeMap<String, BTreeSet<String>> {
    let mut own: BTreeMap<String, BTreeSet<String>> = BTreeMap::new();
    let mut callers: BTreeMap<String, BTreeSet<String>> = BTreeMap::new();
    let module_pids: BTreeSet<String> = deployment.processes.keys().cloned().collect();
    let mut seen = BTreeSet::new();
    for module in deployment.processes.values() {
        for process in module.processes() {
            if !seen.insert(process.id.clone()) {
                continue;
            }
            own.insert(process.id.clone(), own_roots(process));
            for callee in callees_of(process, &module_pids) {
                callers
                    .entry(callee)
                    .or_default()
                    .insert(process.id.clone());
            }
        }
    }
    let mut reachable = BTreeMap::new();
    for pid in own.keys() {
        let mut owners = BTreeSet::new();
        let mut stack = vec![pid.clone()];
        while let Some(current) = stack.pop() {
            if !owners.insert(current.clone()) {
                continue; // cycle / diamond guard
            }
            if let Some(direct) = callers.get(&current) {
                stack.extend(direct.iter().cloned());
            }
        }
        let mut roots = BTreeSet::new();
        for owner in owners {
            if let Some(r) = own.get(&owner) {
                roots.extend(r.iter().cloned());
            }
        }
        reachable.insert(pid.clone(), roots);
    }
    reachable
}

/// The set of node ids reachable *after* a wait state — every node on a path forward from a wait
/// node's successors. Computed over the top-level process flow graph.
fn nodes_after_wait(process: &ProcessDefinition) -> BTreeSet<String> {
    let mut after: BTreeSet<String> = BTreeSet::new();
    let mut stack: Vec<String> = Vec::new();
    for node in process.nodes() {
        // Every way a node can PARK, matching `is_sync_eligible`'s three conditions. Using
        // `is_wait_state()` alone was a blind spot: it knows user tasks, catches and channel-call
        // service tasks, but not `<q:reply continue="true">` or a `<q:retry>` backoff — both of
        // which park just as durably. A @transient variable set before a respond-and-continue
        // reply and read after it is dropped at that park and silently reads null, which is
        // exactly what this gate exists to prevent.
        if node.is_wait_state()
            || process.has_continue_reply(node.id())
            || process.has_retry_policy(node.id())
        {
            for flow in process.outgoing(node.id()) {
                stack.push(flow.target_ref.clone());
            }
        }
    }
    while let Some(n) = stack.pop() {
        if !after.insert(n.clone()) {
            continue; // already visited — cycle / diamond guard
        }
        for flow in process.outgoing(&n) {
            stack.push(flow.target_ref.clone());
        }
    }
    after
}

fn check_raw_body_masking(
    deployment: &LoadedDeployment,
    dep_label: &str,
    out: &mut Vec<LintDiagnostic>,
) {
    let mut seen = BTreeSet::new();
    let mut flows: Vec<RawBodyFlow<'_>> = Vec::new();
    for module in deployment.processes.values() {
        for process in module.processes() {
            if seen.insert(process.id.clone()) {
                flows.push(RawBodyFlow::of(process));
            }
        }
    }
    if !flows.iter().any(|flow| flow.declares_masking) {
        return;
    }

    // Stored raw text follows the store's name, so a retrieval flow with no redactors of its own is
    // still covered. Other packages reading the same database are not seen.
    let mut tainted_stores: BTreeSet<String> = BTreeSet::new();
    loop {
        let before = tainted_stores.len();
        for flow in &mut flows {
            flow.spread(&tainted_stores);
            for (_, write) in &flow.writes {
                if !write.delete && flow.tainted.contains(&write.value_var) {
                    tainted_stores.insert(write.store.clone());
                }
            }
        }
        if tainted_stores.len() == before {
            break;
        }
    }
    for flow in &flows {
        flow.report(dep_label, out);
    }
}

/// One process's view for the raw-body check. Taint starts at an assignment reading `event.body` or
/// `event` whole in a process that declares masking, and spreads through assignments and through
/// store writes and reads to a fixpoint. `<q:alias>` and `<q:param>` are not sources. A `<q:decode>`
/// does not spread it: its target is a parsed message, masked by its own rule, and not raw text.
struct RawBodyFlow<'p> {
    process: &'p ProcessDefinition,
    sensitive: BTreeSet<&'p str>,
    declares_masking: bool,
    assignments: Vec<(String, sutra_bpmn::model::Assignment)>,
    reads: Vec<(String, sutra_bpmn::model::StoreRead)>,
    writes: Vec<(String, sutra_bpmn::model::StoreWrite)>,
    decodes: Vec<(String, sutra_bpmn::qbindings::MessageDecodeBinding)>,
    tainted: BTreeSet<String>,
}

impl<'p> RawBodyFlow<'p> {
    fn of(process: &'p ProcessDefinition) -> RawBodyFlow<'p> {
        let sensitive: BTreeSet<&str> = process
            .declared_variables
            .iter()
            .filter(|d| d.sensitive)
            .map(|d| d.name.as_str())
            .collect();
        let mut flow = RawBodyFlow {
            process,
            sensitive,
            declares_masking: false,
            assignments: Vec::new(),
            reads: Vec::new(),
            writes: Vec::new(),
            decodes: Vec::new(),
            tainted: BTreeSet::new(),
        };
        visit_nodes(process, &mut |owner, node| {
            flow.declares_masking |= owner
                .bindings_for(node.id())
                .sources
                .iter()
                .any(|s| !s.redactors.is_empty() || flow.sensitive.contains(s.name.as_str()));
            let mapping = match node {
                Node::ServiceTask { data_mapping, .. } | Node::DataTask { data_mapping, .. } => {
                    data_mapping
                }
                _ => return,
            };
            let id = node.id().to_string();
            flow.assignments
                .extend(mapping.assignments.iter().map(|a| (id.clone(), a.clone())));
            flow.reads
                .extend(mapping.store_reads.iter().map(|r| (id.clone(), r.clone())));
            flow.writes
                .extend(mapping.store_writes.iter().map(|w| (id.clone(), w.clone())));
            flow.decodes.extend(
                mapping
                    .message_decodes
                    .iter()
                    .map(|d| (id.clone(), d.clone())),
            );
        });
        flow
    }

    /// True when `expression` reads the raw message or a tainted variable.
    fn reads_raw(&self, expression: &str) -> bool {
        let Ok(paths) = sutra_feel::expressions::paths(expression) else {
            return false;
        };
        paths.iter().any(|path| {
            let dotted = path.dotted();
            (self.declares_masking && (dotted == "event" || dotted == "event.body"))
                || self.tainted.contains(path.root())
        })
    }

    fn spread(&mut self, tainted_stores: &BTreeSet<String>) {
        for (_, read) in &self.reads {
            if tainted_stores.contains(&read.store) {
                self.tainted.insert(read.target_var.clone());
            }
        }
        loop {
            let before = self.tainted.len();
            let raw: Vec<String> = self
                .assignments
                .iter()
                .filter(|(_, a)| self.reads_raw(&a.expression))
                .map(|(_, a)| a.target_var.clone())
                .collect();
            self.tainted.extend(raw);
            if self.tainted.len() == before {
                break;
            }
        }
    }

    fn report(&self, dep_label: &str, out: &mut Vec<LintDiagnostic>) {
        let process_id = &self.process.id;
        let why = if self.declares_masking {
            format!("process '{process_id}' declares masking, but")
        } else {
            format!("process '{process_id}' reads text a masking process stored, and")
        };
        let mut warned = BTreeSet::new();
        let assigned = self
            .assignments
            .iter()
            .map(|(node, a)| (node, a.target_var.as_str()));
        let read = self
            .reads
            .iter()
            .map(|(node, r)| (node, r.target_var.as_str()));
        for (node, name) in assigned.chain(read) {
            if self.tainted.contains(name) && !self.sensitive.contains(name) && warned.insert(name)
            {
                out.push(
                    LintDiagnostic::warning(
                        codes::CONFIG_BPMN_RAW_BODY_UNMASKED,
                        format!(
                            "deployment {dep_label}: {why} variable '{name}' holds raw event.body \
                             text and is not sensitive, so the raw message shows in audit and \
                             inspect and is stored unencrypted. Declare it \
                             <q:variable name=\"{name}\" sensitive=\"true\"/>. This becomes an \
                             error in a later release."
                        ),
                    )
                    .at_node(process_id, node),
                );
            }
        }
        for (node, write) in &self.writes {
            if !write.delete && self.tainted.contains(&write.value_var) {
                out.push(
                    LintDiagnostic::warning(
                        codes::CONFIG_BPMN_RAW_BODY_STORED,
                        format!(
                            "deployment {dep_label}: {why} writes raw event.body text to data \
                             store '{}' through variable '{}'. A store column has no at-rest \
                             encryption, and sensitive does not reach it.",
                            write.store, write.value_var
                        ),
                    )
                    .at_node(process_id, node),
                );
            }
        }
        for (node, decode) in &self.decodes {
            if self.reads_raw(&decode.expression)
                && decode.redactors.is_empty()
                && !self.sensitive.contains(decode.name.as_str())
            {
                out.push(
                    LintDiagnostic::error(
                        sutra_bpmn::codes::CONFIG_DECODE_REDACTORS_MISSING,
                        format!(
                            "deployment {dep_label}: {why} <q:decode name=\"{}\"> parses raw \
                             event.body text into a variable with no masking, so the message shows \
                             in audit and inspect. Declare it <q:variable name=\"{}\" \
                             sensitive=\"true\"/>, or give the step <q:redactors>.",
                            decode.name, decode.name
                        ),
                    )
                    .at_node(process_id, node),
                );
            }
        }
    }
}

/// Every `<q:decode>` names a codec and redactors that resolve: the same answers the runtime gets,
/// caught at package time instead of on the first message.
fn check_message_decodes(
    deployment: &LoadedDeployment,
    dep_label: &str,
    out: &mut Vec<LintDiagnostic>,
) {
    let builtin_redactors = sutra_channels::RedactorRegistry::with_builtins().names();
    let redactor_known = |reference: &str| {
        let logical = sutra_executor::logical_of("redactor", reference);
        builtin_redactors
            .iter()
            .any(|name| name == reference || name == &sutra_executor::builtin_key(&logical))
            || deployment.redactors.keys().any(|path| {
                let stem = path.strip_suffix(".hbs").unwrap_or(path).replace('/', ":");
                sutra_executor::logical_urn("redactor", &stem) == logical
            })
    };
    let mut seen = BTreeSet::new();
    for module in deployment.processes.values() {
        for process in module.processes() {
            if !seen.insert(process.id.clone()) {
                continue;
            }
            visit_nodes(process, &mut |_, node| {
                let Node::DataTask { data_mapping, .. } = node else {
                    return;
                };
                for decode in &data_mapping.message_decodes {
                    if matches!(
                        declared_types(deployment, &decode.codec),
                        DeclaredTypes::Unknown
                    ) {
                        out.push(
                            LintDiagnostic::error(
                                sutra_bpmn::codes::CONFIG_DECODE_CODEC_UNKNOWN,
                                format!(
                                    "deployment {dep_label}: <q:decode name=\"{}\"> names codec \
                                     '{}', which is neither built in nor in this package. A \
                                     package codec is written urn:<folder under schemas/>.{}",
                                    decode.name,
                                    decode.codec,
                                    bundle_codecs(deployment)
                                        .not_found_reason(&decode.codec)
                                        .unwrap_or_default()
                                ),
                            )
                            .at_node(&process.id, node.id()),
                        );
                    }
                    for reference in &decode.redactors {
                        if !redactor_known(reference) {
                            out.push(
                                LintDiagnostic::error(
                                    sutra_bpmn::codes::CONFIG_DECODE_REDACTOR_UNKNOWN,
                                    format!(
                                        "deployment {dep_label}: <q:decode name=\"{}\"> names \
                                         redactor '{reference}', which is neither built in nor \
                                         in this package.",
                                        decode.name
                                    ),
                                )
                                .at_node(&process.id, node.id()),
                            );
                        }
                    }
                }
            });
        }
    }
}

/// A referenced redactor declares no class of content, so nothing describes what it masks.
pub const LINT_REDACTOR_NOT_DECLARED: &str = "SUTRA.LINT.REDACTOR.NOT_DECLARED";

/// One `<q:redactors>` chain of a process and the variable it masks.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RedactorSite {
    pub node: String,
    /// `q:source` or `q:decode`.
    pub element: &'static str,
    pub variable: String,
    /// The `<q:redactor ref>` values, in order.
    pub references: Vec<String>,
}

/// Every `<q:redactors>` chain of `process`, those of its embedded sub-processes included.
pub fn redactor_sites(process: &ProcessDefinition) -> Vec<RedactorSite> {
    let mut sites = Vec::new();
    visit_nodes(process, &mut |owner, node| {
        let mut push = |element, variable: &str, references: &[String]| {
            if !references.is_empty() {
                sites.push(RedactorSite {
                    node: node.id().to_string(),
                    element,
                    variable: variable.to_string(),
                    references: references.to_vec(),
                });
            }
        };
        for source in &owner.bindings_for(node.id()).sources {
            push("q:source", &source.name, &source.redactors);
        }
        if let Node::DataTask { data_mapping, .. } = node {
            for decode in &data_mapping.message_decodes {
                push("q:decode", &decode.name, &decode.redactors);
            }
        }
    });
    sites
}

/// One node's declared audit point, with what the audit report needs to judge it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AuditPointSite {
    pub node: String,
    pub point: AuditPointBinding,
    /// The variables declared `sensitive` that the node can see.
    pub sensitive_variables: BTreeSet<String>,
}

/// Every declared audit point of `process`, those of its embedded sub-processes included.
pub fn audit_point_sites(process: &ProcessDefinition) -> Vec<AuditPointSite> {
    let sensitive = |definition: &ProcessDefinition| {
        definition
            .declared_variables
            .iter()
            .filter(|d| d.sensitive)
            .map(|d| d.name.clone())
            .collect::<BTreeSet<String>>()
    };
    let outer = sensitive(process);
    let mut sites = Vec::new();
    visit_nodes(process, &mut |owner, node| {
        let bindings = owner.bindings_for(node.id());
        let Some(point) = bindings.audit.as_ref().and_then(|a| a.point.as_ref()) else {
            return;
        };
        // A loop wrapper and the activity it wraps share one id and one declaration.
        if sites.iter().any(|s: &AuditPointSite| s.node == node.id()) {
            return;
        }
        let mut sensitive_variables = sensitive(owner);
        sensitive_variables.extend(outer.iter().cloned());
        sites.push(AuditPointSite {
            node: node.id().to_string(),
            point: point.clone(),
            sensitive_variables,
        });
    });
    sites
}

/// Warn where a referenced redactor declares no class. A package's own redactor template always
/// declares one, and it is what a deployment resolves ahead of a linked redactor of its name; a
/// reference that resolves to nothing is another check's to report.
fn check_redactor_declarations(
    deployment: &LoadedDeployment,
    dep_label: &str,
    out: &mut Vec<LintDiagnostic>,
) {
    let linked = sutra_channels::RedactorRegistry::with_builtins();
    let in_package = |reference: &str| {
        let logical = sutra_executor::logical_of("redactor", reference);
        deployment.redactors.keys().any(|path| {
            let stem = path.strip_suffix(".hbs").unwrap_or(path).replace('/', ":");
            sutra_executor::logical_urn("redactor", &stem) == logical
        })
    };
    let mut seen = BTreeSet::new();
    for module in deployment.processes.values() {
        for process in module.processes() {
            if !seen.insert(process.id.clone()) {
                continue;
            }
            for site in redactor_sites(process) {
                for reference in &site.references {
                    if in_package(reference) {
                        continue;
                    }
                    let silent = linked
                        .resolve(reference, &sutra_executor::DeploymentId::unresolved())
                        .is_some_and(|redactor| redactor.classes().is_empty());
                    if silent {
                        out.push(
                            LintDiagnostic::warning(
                                LINT_REDACTOR_NOT_DECLARED,
                                format!(
                                    "deployment {dep_label}: <{} name=\"{}\"> names redactor \
                                     '{reference}', which declares no class of content: what it \
                                     masks is not described",
                                    site.element, site.variable
                                ),
                            )
                            .at_node(&process.id, &site.node),
                        );
                    }
                }
            }
        }
    }
}

/// Fail-closed authoring gate: a `<q:variable transient="true">` must not be READ by a
/// node reachable *after* a wait state. A transient variable is held in memory only and dropped at
/// the park, so a post-wait read silently yields null. The check walks the process flow graph
/// forward from every wait node and flags a transient-variable read in a reachable service-task
/// template — the primary read surface. (A transient read in a downstream FEEL flow-condition or
/// `<q:param>` expression is not caught here; it degrades safely to null at runtime rather than
/// leaking or corrupting — the persistence layer never carries the value across the wait.)
fn check_transient_reads(
    deployment: &LoadedDeployment,
    dep_label: &str,
    out: &mut Vec<LintDiagnostic>,
) {
    let engine = HandlebarsTemplateEngine::new();
    let mut seen = BTreeSet::new();
    for module in deployment.processes.values() {
        for process in module.processes() {
            if !seen.insert(process.id.clone()) {
                continue;
            }
            let transient: BTreeSet<&str> = process
                .declared_variables
                .iter()
                .filter(|d| d.transient)
                .map(|d| d.name.as_str())
                .collect();
            if transient.is_empty() {
                continue; // nothing to guard
            }
            let after_wait = nodes_after_wait(process);
            if after_wait.is_empty() {
                continue; // no wait state — a transient never has to survive a park
            }
            for node in process.nodes() {
                let Node::ServiceTask {
                    id, implementation, ..
                } = node
                else {
                    continue;
                };
                if !after_wait.contains(node.id()) {
                    continue;
                }
                let implementation = implementation.trim();
                if !implementation.ends_with(".hbs") {
                    continue; // only the Handlebars analyzer exists Rust-side
                }
                let Some(template) = deployment.templates.get(implementation) else {
                    continue; // a missing template is already an ERROR elsewhere
                };
                let analysis = engine.analyze(template.content.as_bytes());
                for root in &analysis.roots {
                    if transient.contains(root.as_str()) {
                        out.push(
                            LintDiagnostic::error(
                                codes::CONFIG_TRANSIENT_READ_AFTER_WAIT,
                                format!(
                                    "deployment {dep_label}: process '{}' serviceTask '{id}' template \
                                     '{implementation}' reads transient variable '{root}' after a wait \
                                     state — a @transient variable is never persisted and is gone on \
                                     resume. Drop @transient, or read it only before the wait.",
                                    process.id
                                ),
                            )
                            .at_node(&process.id, id),
                        );
                    }
                }
            }
        }
    }
}

// ---- codec manifests: build each one the way the ENGINE will ------------------------------

/// Compile every `schemas/<codec>` XSD codec through the SAME entry point the engine assembly
/// uses, so a manifest fault is a package-time ERROR instead of a deployment-time surprise.
///
/// This is what makes the `formats:` / layout declaration checkable at all: lint's other codec
/// passes read the XSDs directly and never open `codec-manifest.yaml`, so an unknown format, a
/// tabular format missing its layout block, or a fixed-width layout whose columns disagree with
/// the bound type all sailed through `sutra lint` and `sutra package` — and then failed every
/// row of every upload at runtime.
fn check_codec_manifests(
    deployment: &LoadedDeployment,
    dep_label: &str,
    out: &mut Vec<LintDiagnostic>,
) {
    for (name, xsds) in &deployment.codecs {
        let Some(manifest) = deployment
            .schema_files
            .get(&format!("{}/codec-manifest.yaml", name.replace(':', "/")))
        else {
            continue; // no manifest: the conventional xml/json/yaml codec, nothing declared to check
        };
        // Only the two GENERIC schema kinds are this build's to judge. A bundle kind
        // (`schemaKind: fednow`, …) is served by a codec crate a DISTRIBUTION links, and this
        // workspace links none — so `bundle_kinds()` is empty here and the loader would reject a
        // perfectly valid package that targets a distribution which does serve it. Refusing what
        // we cannot know about would put the neutrality boundary the wrong way round; a bundle
        // folder is also excluded from the engine's own `plan.codecs`, so nothing is skipped that
        // this pass would otherwise cover.
        if !is_generic_schema_kind(&manifest.content) {
            continue;
        }
        let bytes: Vec<&[u8]> = xsds.iter().map(|a| a.content.as_bytes()).collect();
        if let Err(e) = sutra_codec_schema::schema_codec_loader::compile_module_codec(
            &format!("urn:{name}"),
            name,
            Some(&manifest.content),
            &bytes,
        ) {
            out.push(
                LintDiagnostic::error(
                    codes::CONFIG_CODEC_MANIFEST_REJECTED,
                    // The loader's message already names the codec; don't say it twice.
                    format!("deployment {dep_label}: {} [{}]", e.message(), e.code()),
                )
                .at_named("codec-manifest.yaml", name),
            );
        }
    }
}

/// Whether a `codec-manifest.yaml` declares one of the two generic schema kinds (`xsd` /
/// `json-schema`) — the kinds any build can compile. Read off the raw text rather than through
/// the loader's parser, because the parser's own verdict on an unserved bundle kind is the thing
/// being avoided.
fn is_generic_schema_kind(manifest: &str) -> bool {
    manifest
        .lines()
        .filter_map(|line| line.trim().strip_prefix("schemaKind:"))
        .map(|kind| kind.trim().trim_matches(['"', '\'']).to_ascii_lowercase())
        .any(|kind| {
            matches!(
                kind.as_str(),
                "xsd" | "json-schema" | "jsonschema" | "json_schema"
            )
        })
}

// ---- R5 migration: an undeclared validation posture on a contract-bearing intake ----------

/// The built-in FORMAT names — a channel binding one of these is schema-less ingress, not a
/// validation contract (the format layer is fail-open by construction and never rejects).
fn builtin_format_names() -> &'static BTreeSet<String> {
    static NAMES: std::sync::OnceLock<BTreeSet<String>> = std::sync::OnceLock::new();
    NAMES.get_or_init(|| {
        sutra_codec_spi::builtin_formats()
            .iter()
            .map(|f| f.name.to_string())
            .collect()
    })
}

/// The migration notice for the fail-closed validation default.
///
/// An intake that carries a validation CONTRACT (a schema-backed codec, or a declared
/// `<q:validators>` chain) but declares no `<q:onValidation>` used to pass a failing payload
/// through to the flow and now refuses it. That is a behaviour change for an already-deployed
/// package, so it is surfaced at package time, naming both explicit choices, rather than being
/// discovered when a caller starts getting 400s.
///
/// Schema-less ingress is deliberately NOT flagged: with no contract there is nothing to fail,
/// its posture is unchanged, and warning about it would be noise on every raw/format channel.
fn check_validation_posture(
    deployment: &LoadedDeployment,
    definitions: &[ChannelDefinition],
    dep_label: &str,
    out: &mut Vec<LintDiagnostic>,
) {
    let mut seen = BTreeSet::new();
    for module in deployment.processes.values() {
        for process in module.processes() {
            if !seen.insert(process.id.clone()) {
                continue;
            }
            visit_nodes(process, &mut |owner, node| {
                let bindings = owner.bindings_for(node.id());
                if bindings.on_validation.is_some() {
                    return; // the posture is stated — nothing to migrate
                }
                for source in &bindings.sources {
                    let has_validators = !source.complex_validators.is_empty()
                        || !source.simple_validators.is_empty();
                    let codec = definitions
                        .iter()
                        .find(|d| d.binding.channel_name == source.channel)
                        .map(|d| d.binding.codec.trim().to_string())
                        .unwrap_or_default();
                    let schema_backed = !codec.is_empty()
                        && !builtin_format_names().contains(user_codec_name(&codec));
                    if !schema_backed && !has_validators {
                        continue; // schema-less ingress: no contract, posture unchanged
                    }
                    let contract = if schema_backed {
                        format!("binds the schema codec '{codec}'")
                    } else {
                        "declares a <q:validators> chain".to_string()
                    };
                    out.push(
                        LintDiagnostic::warning(
                            codes::CONFIG_VALIDATION_POSTURE_UNDECLARED,
                            format!(
                                "deployment {dep_label}: process '{}' intake '{}' {contract} but                                  declares no <q:onValidation>. A validation failure is now                                  REFUSED at intake (the caller gets the issue list); it used to                                  be passed through to the flow. State the intent:                                  <q:onValidation mode=\"route\"/> keeps the old behaviour                                  (triage payload.validation.issues in-flow),                                  <q:onValidation mode=\"reject\"/> makes the refusal explicit.",
                                process.id,
                                node.id()
                            ),
                        )
                        .at_node(&process.id, node.id()),
                    );
                }
            });
        }
    }
}

// ---- B2 (deploy-time static lint): read-but-never-initialised variable ----------------

/// B2 slice 1 — the statically-SOUND read-before-init check. A runtime "read before write" can
/// never distinguish a legitimate null-guard from a bug; this instead flags the provable case:
/// a `<q:variables>`-declared variable that is READ somewhere in the process but has NO writer of
/// any kind — no `@source` intake, no data-task output, no `<q:output variable>` capture — so every
/// read of it necessarily yields null.
///
/// Posture is deliberately conservative (correctness over coverage), because an *un-enumerated*
/// writer kind would false-block a deploy: the diagnostic is an advisory **WARNING**, and the
/// whole check is SUPPRESSED for any process that carries an opaque writer (see
/// [`has_opaque_writer`]) — a `scriptTask` / `businessRuleTask` / non-template serviceTask can merge
/// variable names the analyzer cannot see, so nothing in such a process is provably never-written.
/// A `<q:source dedupKey>` in a form nothing reads.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UnrecognisedDedupKey {
    pub process: String,
    pub node: String,
    pub form: String,
}

impl UnrecognisedDedupKey {
    /// Why a new seal, lint or deploy is refused.
    pub fn describe_refusal(&self) -> String {
        format!(
            "process '{}' node '{}' declares dedupKey '{}', which nothing reads. The recognised \
             forms are {}.",
            self.process,
            self.node,
            self.form,
            sutra_bpmn::qbindings::RECOGNISED_DEDUP_KEY_FORMS
        )
    }

    /// What a deployment already running with one is told, at each load.
    pub fn describe_running(&self, package: &str) -> String {
        format!(
            "package {package}: process '{}' node '{}' declares dedupKey '{}', which dedupes \
             nothing, so it runs as if it declared no key. The package keeps running, and a new \
             deploy of it is refused. The recognised forms are {}.",
            self.process,
            self.node,
            self.form,
            sutra_bpmn::qbindings::RECOGNISED_DEDUP_KEY_FORMS
        )
    }
}

/// Every `dedupKey` of `deployment` in a form nothing reads.
pub fn unrecognised_dedup_keys(deployment: &LoadedDeployment) -> Vec<UnrecognisedDedupKey> {
    let mut seen = BTreeSet::new();
    let mut found = Vec::new();
    for module in deployment.processes.values() {
        for process in module.processes() {
            if !seen.insert(process.id.clone()) {
                continue;
            }
            for node in process.nodes() {
                for source in &process.bindings_for(node.id()).sources {
                    let Some(form) = source.dedup_key.as_deref() else {
                        continue;
                    };
                    if !sutra_bpmn::qbindings::is_recognised_dedup_key(form) {
                        found.push(UnrecognisedDedupKey {
                            process: process.id.clone(),
                            node: node.id().to_string(),
                            form: form.to_string(),
                        });
                    }
                }
            }
        }
    }
    found
}

fn check_never_initialized(
    deployment: &LoadedDeployment,
    dep_label: &str,
    out: &mut Vec<LintDiagnostic>,
) {
    let engine = HandlebarsTemplateEngine::new();
    let mut seen = BTreeSet::new();
    for module in deployment.processes.values() {
        for process in module.processes() {
            if !seen.insert(process.id.clone()) {
                continue;
            }
            // A process that can initialise arbitrary (statically-invisible) variable names cannot
            // support a "provably never written" claim about ANY of its variables — bail whole.
            if has_opaque_writer(process) {
                continue;
            }
            let writers = variable_writers(process);
            let readers = variable_readers(process, deployment, &engine);
            for var in &process.declared_variables {
                // `@source` is itself an intake initialiser.
                if var.source.is_some() {
                    continue;
                }
                // Only variables that are actually READ are a concern — a declared-but-unread
                // variable is dead config, a different (and non-fail-closed) matter.
                if !readers.contains(&var.name) {
                    continue;
                }
                if writers.contains(&var.name) {
                    continue; // some enumerated writer initialises it
                }
                out.push(
                    LintDiagnostic::warning(
                        codes::CONFIG_VARIABLE_NEVER_INITIALIZED,
                        format!(
                            "deployment {dep_label}: process '{}' declares variable '{}', which is read \
                             but never initialised — it has no @source, no data-task output \
                             (<dataOutputAssociation>/<assignment>/store read) and no <q:output \
                             variable> writer, so every read yields null. Add an initialiser or remove \
                             the declaration.",
                            process.id, var.name
                        ),
                    )
                    .at_process(&process.id),
                );
            }
        }
    }
}

/// True when the process (including its sub-process tree) carries a node that can write variable
/// names the static analyzer cannot enumerate — the executor merges the node's produced output
/// wholesale into the shared scope:
/// - a `scriptTask` (its parsed script output is merged),
/// - a `businessRuleTask` (its decision result is merged),
/// - a NON-template `serviceTask` with no declared `<dataOutputAssociation>` outputs (a decision-
///   suffix or registered task function whose full output is merged when no outputs pin it).
///
/// A `.hbs` template serviceTask is NOT opaque — it produces only `responseBody` plus its
/// `<q:output variable>` (both enumerated as writers), never arbitrary names.
fn has_opaque_writer(process: &ProcessDefinition) -> bool {
    let mut opaque = false;
    visit_nodes(process, &mut |_, node| match node {
        Node::ScriptTask { .. } | Node::BusinessRuleTask { .. } => opaque = true,
        Node::ServiceTask {
            implementation,
            data_mapping,
            ..
        } => {
            let is_template = implementation.trim().ends_with(".hbs");
            if !is_template && data_mapping.outputs.is_empty() {
                opaque = true;
            }
        }
        _ => {}
    });
    opaque
}

/// Every variable name written by an enumerated (statically-visible) writer anywhere in the
/// process tree: intake payload vars (`<q:source name>`), alias keys (`<q:alias name>`),
/// `<q:output variable>` captures, data-task `<dataOutputAssociation>` outputs, store reads
/// (`target_var`) and FEEL `<assignment>` targets — plus `responseBody`, which every template
/// serviceTask binds.
fn variable_writers(process: &ProcessDefinition) -> BTreeSet<String> {
    let mut writers: BTreeSet<String> = BTreeSet::new();
    visit_nodes(process, &mut |owner, node| {
        let bindings = owner.bindings_for(node.id());
        for source in &bindings.sources {
            writers.insert(source.name.clone());
        }
        for alias in &bindings.aliases {
            writers.insert(alias.name.clone());
        }
        if let Some(output) = &bindings.output {
            writers.insert(output.variable.clone());
        }
        let mapping = match node {
            Node::ServiceTask {
                data_mapping,
                implementation,
                ..
            } => {
                if implementation.trim().ends_with(".hbs") {
                    writers.insert("responseBody".to_string());
                }
                Some(data_mapping)
            }
            Node::DataTask { data_mapping, .. } => Some(data_mapping),
            // Loop characteristics bind their OWN variables on every iteration, with no data
            // association to see: `run_multi_instance` inserts the item variable and
            // `loopCounter`, `run_standard_loop` inserts `loopCounter`. They are engine-supplied
            // writers, so a `<q:variables>` declaration of one is initialised — omitting them here
            // made every declared loop item variable a false NEVER_INITIALIZED warning.
            Node::MultiInstance {
                loop_data_input_ref,
                input_data_item,
                ..
            } => {
                writers.insert(sutra_bpmn::LOOP_COUNTER_VARIABLE.to_string());
                // Only a COLLECTION-driven loop binds an item: `run_multi_instance` inserts it
                // per element, so a cardinality-only loop leaves the name genuinely unwritten.
                if loop_data_input_ref.is_some() {
                    writers.insert(
                        input_data_item
                            .as_deref()
                            .unwrap_or(sutra_bpmn::DEFAULT_LOOP_ITEM_VARIABLE)
                            .to_string(),
                    );
                }
                None
            }
            Node::StandardLoop { .. } => {
                writers.insert(sutra_bpmn::LOOP_COUNTER_VARIABLE.to_string());
                None
            }
            _ => None,
        };
        if let Some(mapping) = mapping {
            for out_var in &mapping.outputs {
                writers.insert(out_var.clone());
            }
            for read in &mapping.store_reads {
                writers.insert(read.target_var.clone());
            }
            for decode in &mapping.message_decodes {
                writers.insert(decode.name.clone());
            }
            for assignment in &mapping.assignments {
                writers.insert(assignment.target_var.clone());
            }
        }
    });
    writers
}

/// Every variable name READ anywhere in the process tree — the path ROOT of every FEEL read site
/// [`check_navigation_paths`] walks (`<q:alias>` / `<q:dispatch>` case `when` / `<q:source
/// idempotencyKey>` / `<q:simpleValidator path>` / `<q:param>` expressions / sequence-flow
/// conditions), the read side of data-task mappings (`<assignment>` from-expressions, store-read /
/// store-write key expressions, a store-write `value_var`), and every `{{root}}` a serviceTask
/// template dereferences. Roots that fail to parse as FEEL are ignored (a different lint's concern).
fn variable_readers(
    process: &ProcessDefinition,
    deployment: &LoadedDeployment,
    engine: &HandlebarsTemplateEngine,
) -> BTreeSet<String> {
    let mut readers: BTreeSet<String> = BTreeSet::new();
    visit_nodes(process, &mut |owner, node| {
        let bindings = owner.bindings_for(node.id());
        for alias in &bindings.aliases {
            add_feel_roots(&alias.expression, &mut readers);
        }
        if let Some(dispatch) = &bindings.dispatch {
            for case in &dispatch.cases {
                add_feel_roots(&case.when, &mut readers);
            }
        }
        for source in &bindings.sources {
            if let Some(key) = &source.dedup_key {
                add_feel_roots(key, &mut readers);
            }
            for sv in &source.simple_validators {
                add_feel_roots(&sv.path, &mut readers);
            }
        }
        if let Node::ServiceTask { params, .. } = node {
            for param in params {
                add_feel_roots(&param.expression, &mut readers);
            }
        }
        let mapping = match node {
            Node::ServiceTask { data_mapping, .. } | Node::DataTask { data_mapping, .. } => {
                Some(data_mapping)
            }
            _ => None,
        };
        if let Some(mapping) = mapping {
            for assignment in &mapping.assignments {
                add_feel_roots(&assignment.expression, &mut readers);
            }
            for decode in &mapping.message_decodes {
                add_feel_roots(&decode.expression, &mut readers);
                if let Some(content_type) = &decode.content_type_expression {
                    add_feel_roots(content_type, &mut readers);
                }
            }
            for read in &mapping.store_reads {
                add_feel_roots(&read.key_expression, &mut readers);
                if let Some(query) = &read.query {
                    if let sutra_bpmn::StoreQueryMode::Range { to_expression } = &query.mode {
                        add_feel_roots(to_expression, &mut readers);
                    }
                    if let Some(after) = &query.after_expression {
                        add_feel_roots(after, &mut readers);
                    }
                }
            }
            for write in &mapping.store_writes {
                add_feel_roots(&write.key_expression, &mut readers);
                if !write.delete {
                    readers.insert(write.value_var.clone()); // a bare variable read
                }
            }
        }
        // Template `{{root}}` reads — only the Handlebars analyzer exists Rust-side.
        if let Node::ServiceTask { implementation, .. } = node {
            let implementation = implementation.trim();
            if implementation.ends_with(".hbs") {
                if let Some(template) = deployment.templates.get(implementation) {
                    let analysis = engine.analyze(template.content.as_bytes());
                    for root in &analysis.roots {
                        readers.insert(root.clone());
                    }
                }
            }
        }
    });
    // Sequence-flow conditions across the process AND its sub-process tree.
    for_each_flow_condition(process, &mut |condition| {
        add_feel_roots(condition, &mut readers)
    });
    readers
}

/// Parse `expr` as FEEL and insert the ROOT (first segment) of every dereferenced path into
/// `readers`. A FEEL parse error is ignored — malformed expressions are `check_feel_sites`' concern.
fn add_feel_roots(expr: &str, readers: &mut BTreeSet<String>) {
    if let Ok(paths) = sutra_feel::expressions::paths(expr) {
        for path in &paths {
            readers.insert(path.root().to_string());
        }
    }
}

/// Apply `f` to every sequence-flow `conditionExpression` in the process and, recursively, in its
/// embedded / transaction / event / ad-hoc sub-processes (which share the process variable scope).
fn for_each_flow_condition(process: &ProcessDefinition, f: &mut impl FnMut(&str)) {
    for flow in process.flows() {
        if let Some(condition) = &flow.condition {
            f(condition);
        }
    }
    for node in process.nodes() {
        match node {
            Node::SubProcess { inner, .. }
            | Node::TransactionSubProcess { inner, .. }
            | Node::EventSubProcess { inner, .. }
            | Node::AdHocSubProcess { inner, .. } => for_each_flow_condition(inner, f),
            _ => {}
        }
    }
}

/// The inputs a multi-instance activity puts in scope for every node it runs — its
/// `<inputDataItem>` (or the default item variable) when it iterates a collection, and
/// `loopCounter` — keyed by the id of each node inside it (the wrapped activity itself and,
/// for a sub-process, everything the sub-process contains).
fn loop_scoped_inputs(process: &ProcessDefinition) -> HashMap<String, BTreeSet<String>> {
    fn mark(node: &Node, names: &BTreeSet<String>, out: &mut HashMap<String, BTreeSet<String>>) {
        out.entry(node.id().to_string())
            .or_default()
            .extend(names.iter().cloned());
        match node {
            Node::SubProcess { inner, .. }
            | Node::TransactionSubProcess { inner, .. }
            | Node::EventSubProcess { inner, .. }
            | Node::AdHocSubProcess { inner, .. } => {
                for n in inner.nodes() {
                    mark(n, names, out);
                }
            }
            Node::MultiInstance { inner, .. } | Node::StandardLoop { inner, .. } => {
                mark(inner, names, out)
            }
            _ => {}
        }
    }
    fn walk(nodes: &[Node], out: &mut HashMap<String, BTreeSet<String>>) {
        for node in nodes {
            match node {
                Node::MultiInstance {
                    inner,
                    loop_data_input_ref,
                    input_data_item,
                    ..
                } => {
                    let mut names = BTreeSet::new();
                    names.insert(sutra_bpmn::LOOP_COUNTER_VARIABLE.to_string());
                    if let Some(item) = input_data_item {
                        names.insert(item.clone());
                    } else if loop_data_input_ref.is_some() {
                        names.insert(sutra_bpmn::DEFAULT_LOOP_ITEM_VARIABLE.to_string());
                    }
                    mark(inner, &names, out);
                    walk(std::slice::from_ref(inner.as_ref()), out);
                }
                Node::SubProcess { inner, .. }
                | Node::TransactionSubProcess { inner, .. }
                | Node::EventSubProcess { inner, .. }
                | Node::AdHocSubProcess { inner, .. } => walk(inner.nodes(), out),
                Node::StandardLoop { inner, .. } => walk(std::slice::from_ref(inner.as_ref()), out),
                _ => {}
            }
        }
    }
    let mut out = HashMap::new();
    walk(process.nodes(), &mut out);
    out
}

fn check_template_inputs(
    deployment: &LoadedDeployment,
    definitions: &[ChannelDefinition],
    dep_label: &str,
    out: &mut Vec<LintDiagnostic>,
) {
    let engine = HandlebarsTemplateEngine::new();
    let reachable = reachable_roots(deployment);
    let mut seen = BTreeSet::new();
    for module in deployment.processes.values() {
        for process in module.processes() {
            if !seen.insert(process.id.clone()) {
                continue;
            }
            let intake = resolve_intake(deployment, process, definitions);
            let mut available: BTreeSet<String> =
                FIXED_ROOTS.iter().map(|s| s.to_string()).collect();
            available.insert(
                intake
                    .as_ref()
                    .map(|i| i.payload_var.clone())
                    .unwrap_or_else(|| "payload".to_string()),
            );
            if let Some(roots) = reachable.get(&process.id) {
                available.extend(roots.iter().cloned());
            }
            let loop_scoped = loop_scoped_inputs(process);
            visit_nodes(process, &mut |_, node| {
                let Node::ServiceTask {
                    id,
                    implementation,
                    params,
                    ..
                } = node
                else {
                    return;
                };
                let implementation = implementation.trim();
                if !implementation.ends_with(".hbs") {
                    return; // only the Handlebars analyzer exists Rust-side
                }
                let Some(template) = deployment.templates.get(implementation) else {
                    return; // missing template is already an ERROR (reference resolution)
                };
                let analysis = engine.analyze(template.content.as_bytes());
                let site = format!("serviceTask '{id}' template '{implementation}'");
                let mut available_here = available.clone();
                for param in params {
                    available_here.insert(param.name.clone());
                }
                // Inside a multi-instance activity the loop item and `loopCounter` are inputs.
                if let Some(names) = loop_scoped.get(id.as_str()) {
                    available_here.extend(names.iter().cloned());
                }
                for root in &analysis.roots {
                    if !available_here.contains(root) {
                        out.push(
                            LintDiagnostic::error(
                                codes::CONFIG_TEMPLATE_INPUT_UNSATISFIED,
                                format!(
                                    "deployment {dep_label}: process '{}' ({site}) references \
                                     input '{root}', but the deployment provides no such input \
                                     (available: {:?})",
                                    process.id,
                                    available_here.iter().collect::<Vec<_>>()
                                ),
                            )
                            .at_node(&process.id, id),
                        );
                    }
                }
                check_payload_fields(
                    &analysis,
                    intake.as_ref(),
                    process,
                    id,
                    &site,
                    dep_label,
                    out,
                );
                // Field-check variable-rooted reads (`{{myVar.field}}`) against the
                // shape a `<q:variable schema=…>` or `<q:variable source="channel">`
                // binds, with the same closed→ERROR / open→WARN discipline.
                check_variable_fields(
                    &analysis,
                    process,
                    id,
                    deployment,
                    definitions,
                    &site,
                    dep_label,
                    out,
                );
                // A construct the analyzer could not tie to a concrete field (a dynamic /
                // computed lookup key) cannot be statically validated — a hard error, mirroring
                // the deploy-time type-safety contract (precise: ambiguity is reported).
                for construct in &analysis.unresolvable {
                    out.push(
                        LintDiagnostic::error(
                            codes::CONFIG_TEMPLATE_NOT_VALIDATABLE,
                            format!(
                                "deployment {dep_label}: process '{}' ({site}) uses a construct that \
                                 cannot be statically validated: {construct}. Declare it or refactor \
                                 to the validatable subset.",
                                process.id
                            ),
                        )
                        .at_node(&process.id, id),
                    );
                }
            });
        }
    }
}

/// The `SchemaShape` a `<q:variable schema="…">` binds. `@schema` is a codec reference (the
/// same form as `channels.yaml codec:` — a builtin `urn:sutra:codec:<name>` or a path-derived
/// `urn:<folder>` user codec). The variable's shape is that codec's shape for its single declared
/// message type. A codec that declares no type (opaque/open) or more than one (ambiguous, no way to
/// pick a root for a bare variable) yields `None` — its variable-rooted reads are Unverifiable
/// (WARN), never a false ERROR.
fn variable_shape(deployment: &LoadedDeployment, schema_ref: &str) -> Option<SchemaShape> {
    match declared_types(deployment, schema_ref).as_list() {
        [only] => resolve_shape(deployment, schema_ref, only),
        _ => None,
    }
}

/// Field-check the variable-rooted template reads (`{{myVar.field}}`) of every typed
/// `<q:variable>` against the shape it binds: a `@schema` codec reference, or — when `@schema`
/// is absent — the intake channel a `<q:variable source="channel">` feeds off (the channel's
/// bound codec). Applies the same closed→ERROR / open→WARN discipline the `payload` root already
/// gets ([`check_payload_fields`]). Reuses the template analyzer's per-root paths and the codec
/// shape machinery — no new subsystem.
#[allow(clippy::too_many_arguments)]
fn check_variable_fields(
    analysis: &sutra_templates::TemplateAnalysis,
    process: &ProcessDefinition,
    node: &str,
    deployment: &LoadedDeployment,
    definitions: &[ChannelDefinition],
    site: &str,
    dep_label: &str,
    out: &mut Vec<LintDiagnostic>,
) {
    for var in &process.declared_variables {
        // `@schema` binds the shape; else a `<q:variable source="channel">` derives it from
        // that intake channel's codec. A plain scalar/untyped variable is nothing to check.
        let Some((shape_opt, ref_label)) = declared_variable_shape(deployment, definitions, var)
        else {
            continue;
        };
        let Some(paths) = analysis.root_paths.get(&var.name) else {
            continue; // this template reads no dotted path under the variable
        };
        let Some(shape) = shape_opt else {
            for path in paths {
                out.push(
                    LintDiagnostic::warning(
                        codes::CONFIG_TEMPLATE_FIELD_UNVERIFIABLE,
                        format!(
                            "deployment {dep_label}: process '{}' ({site}) reads {}.{path}, \
                             unverifiable: {ref_label} exposes no single message shape \
                             (opaque, open, or multi-root codec)",
                            process.id, var.name
                        ),
                    )
                    .at_node(&process.id, node),
                );
            }
            continue;
        };
        for path in paths {
            match shape.resolve(path) {
                PathResolution::DeclaredField(_) => {}
                PathResolution::UnknownInClosed { container, .. } => {
                    out.push(
                        LintDiagnostic::error(
                            codes::CONFIG_TEMPLATE_FIELD_UNKNOWN,
                            format!(
                                "deployment {dep_label}: process '{}' ({site}) reads {}.{path}, but \
                                 {ref_label} declares no such field under the closed container \
                                 '{container}'",
                                process.id, var.name
                            ),
                        )
                        .at_node(&process.id, node),
                    );
                }
                PathResolution::Unverifiable(detail) => {
                    out.push(
                        LintDiagnostic::warning(
                            codes::CONFIG_TEMPLATE_FIELD_UNVERIFIABLE,
                            format!(
                                "deployment {dep_label}: process '{}' ({site}) reads {}.{path}, \
                                 unverifiable: {detail}",
                                process.id, var.name
                            ),
                        )
                        .at_node(&process.id, node),
                    );
                }
            }
        }
    }
}

/// The [`SchemaShape`] a `<q:variable source="channel">` derives from that intake channel's
/// codec: the codec's shape for its single declared message type. An opaque / open / multi-root
/// codec (or an unbound channel) yields `None` ⇒ the reads are Unverifiable (WARN), never a false
/// ERROR — mirroring [`variable_shape`]'s `@schema` resolution but keyed off the channel's codec.
fn source_shape(
    deployment: &LoadedDeployment,
    definitions: &[ChannelDefinition],
    channel: &str,
) -> Option<SchemaShape> {
    let def = definitions
        .iter()
        .find(|d| d.binding.channel_name == channel)?;
    let codec_name = def.binding.codec.clone();
    if codec_name.trim().is_empty() {
        return None;
    }
    match declared_types(deployment, &codec_name).as_list() {
        [only] => resolve_shape(deployment, &codec_name, only),
        _ => None,
    }
}

/// The [`SchemaShape`] a declared `<q:variable>` binds — its `@schema` codec reference or,
/// absent that, the codec of the `@source` intake channel it feeds off. Returns `None` when
/// the variable is a plain scalar / untyped declaration (nothing to field-check); otherwise
/// `Some((shape, ref_label))` where an inner `None` shape means the reference exposes no single
/// message shape (opaque / open / multi-root) ⇒ its field reads are Unverifiable (WARN), never a
/// false ERROR. Shared by the template field-check ([`check_variable_fields`]) and the navigation
/// field-check ([`check_nav_variable_path`]) so both apply an identical schema-resolution policy.
fn declared_variable_shape(
    deployment: &LoadedDeployment,
    definitions: &[ChannelDefinition],
    var: &DeclaredVariable,
) -> Option<(Option<SchemaShape>, String)> {
    if let Some(schema_ref) = var.schema.as_deref() {
        return Some((
            variable_shape(deployment, schema_ref),
            format!("schema '{schema_ref}'"),
        ));
    }
    var.source.as_deref().map(|source| {
        (
            source_shape(deployment, definitions, source),
            format!("source channel '{source}'"),
        )
    })
}

#[allow(clippy::too_many_arguments)]
fn check_payload_fields(
    analysis: &sutra_templates::TemplateAnalysis,
    intake: Option<&Intake>,
    process: &ProcessDefinition,
    node: &str,
    site: &str,
    dep_label: &str,
    out: &mut Vec<LintDiagnostic>,
) {
    if analysis.payload_paths.is_empty() {
        return;
    }
    let Some(intake) = intake else {
        for path in &analysis.payload_paths {
            out.push(
                LintDiagnostic::warning(
                    codes::CONFIG_TEMPLATE_FIELD_TYPE_UNPINNED,
                    format!(
                        "deployment {dep_label}: process '{}' ({site}) reads payload.{path}, \
                         not field-checked: no typed intake could be resolved for this flow",
                        process.id
                    ),
                )
                .at_node(&process.id, node),
            );
        }
        return;
    };
    match &intake.fields {
        IntakeFields::Unpinned => {
            for path in &analysis.payload_paths {
                out.push(
                    LintDiagnostic::warning(
                        codes::CONFIG_TEMPLATE_FIELD_TYPE_UNPINNED,
                        format!(
                            "deployment {dep_label}: process '{}' ({site}) reads payload.{path}, \
                             not field-checked: the flow's <q:source> pins no exact \
                             messageTypeValue (a messageTypePattern / multi-type codec)",
                            process.id
                        ),
                    )
                    .at_node(&process.id, node),
                );
            }
        }
        // C5 — a messageTypePattern over an enumerable codec: intersect the matching types.
        IntakeFields::Candidates { types, shapes } => {
            check_fields_intersection(analysis, types, shapes, process, node, site, dep_label, out);
        }
        IntakeFields::Single {
            message_type,
            shape,
        } => {
            let Some(shape) = shape else {
                for path in &analysis.payload_paths {
                    out.push(
                        LintDiagnostic::warning(
                            codes::CONFIG_TEMPLATE_FIELD_UNVERIFIABLE,
                            format!(
                                "deployment {dep_label}: process '{}' ({site}) reads \
                                 payload.{path}, unverifiable: the codec '{}' exposes no schema",
                                process.id, intake.codec_label
                            ),
                        )
                        .at_node(&process.id, node),
                    );
                }
                return;
            };
            for path in &analysis.payload_paths {
                match shape.resolve(path) {
                    PathResolution::DeclaredField(_) => {}
                    PathResolution::UnknownInClosed { container, .. } => {
                        out.push(
                            LintDiagnostic::error(
                                codes::CONFIG_TEMPLATE_FIELD_UNKNOWN,
                                format!(
                                    "deployment {dep_label}: process '{}' ({site}) reads \
                                     payload.{path}, but the schema for message type \
                                     '{message_type}' declares no such field under the closed \
                                     container '{container}'",
                                    process.id
                                ),
                            )
                            .at_node(&process.id, node),
                        );
                    }
                    PathResolution::Unverifiable(detail) => {
                        out.push(
                            LintDiagnostic::warning(
                                codes::CONFIG_TEMPLATE_FIELD_UNVERIFIABLE,
                                format!(
                                    "deployment {dep_label}: process '{}' ({site}) reads \
                                     payload.{path}, unverifiable: {detail}",
                                    process.id
                                ),
                            )
                            .at_node(&process.id, node),
                        );
                    }
                }
            }
        }
    }
}

/// C5 — resolve each payload path against the shape of every type a `messageTypePattern`
/// matches, then combine: unknown-in-a-closed-container across ALL matching types is a
/// provable dead reference (ERROR); unknown in only some is partial/ambiguous (WARN);
/// unverifiable everywhere is a WARN; declared in every matching type is clean.
#[allow(clippy::too_many_arguments)]
fn check_fields_intersection(
    analysis: &sutra_templates::TemplateAnalysis,
    types: &[String],
    shapes: &[SchemaShape],
    process: &ProcessDefinition,
    node: &str,
    site: &str,
    dep_label: &str,
    out: &mut Vec<LintDiagnostic>,
) {
    for path in &analysis.payload_paths {
        let mut unknown = 0usize;
        let mut unverifiable = 0usize;
        for shape in shapes {
            match shape.resolve(path) {
                PathResolution::DeclaredField(_) => {}
                PathResolution::UnknownInClosed { .. } => unknown += 1,
                PathResolution::Unverifiable(_) => unverifiable += 1,
            }
        }
        if unknown == shapes.len() {
            out.push(
                LintDiagnostic::error(
                    codes::CONFIG_TEMPLATE_FIELD_UNKNOWN,
                    format!(
                        "deployment {dep_label}: process '{}' ({site}) reads payload.{path}, but \
                         none of the messageTypePattern's matching types {types:?} declare it",
                        process.id
                    ),
                )
                .at_node(&process.id, node),
            );
        } else if unknown > 0 {
            out.push(
                LintDiagnostic::warning(
                    codes::CONFIG_TEMPLATE_FIELD_PARTIAL,
                    format!(
                        "deployment {dep_label}: process '{}' ({site}) reads payload.{path}, \
                         declared in only some of the matching types {types:?} (partial — \
                         ambiguous under the messageTypePattern)",
                        process.id
                    ),
                )
                .at_node(&process.id, node),
            );
        } else if unverifiable > 0 {
            out.push(
                LintDiagnostic::warning(
                    codes::CONFIG_TEMPLATE_FIELD_UNVERIFIABLE,
                    format!(
                        "deployment {dep_label}: process '{}' ({site}) reads payload.{path}, \
                         unverifiable across the matching types {types:?}",
                        process.id
                    ),
                )
                .at_node(&process.id, node),
            );
        }
    }
}

// ---- navigation ⇒ schema --------------------------------------------------------------------

/// A process's single typed intake for the navigation⇒schema check. `shape` is `None` for an
/// opaque codec; `unpinned_multi_type` flags a multi-type codec whose `<q:source>` pins no
/// type (its paths are unverifiable — a MESSAGE_TYPE_UNPINNED warning, never an error).
struct NavIntake {
    channel: String,
    payload_var: String,
    message_type: String,
    codec_label: String,
    shape: Option<SchemaShape>,
    unpinned_multi_type: bool,
    declared_count: usize,
}

/// For each process resolve the typed intake schema (start event → `<q:source>` channel →
/// codec → message-type shape) and check every FEEL data path it dereferences (`<q:alias>`
/// expressions, `<q:dispatch>` case `when`s, `<q:source idempotencyKey>`, `<q:simpleValidator
/// path>`, sequence-flow conditions). Posture is advise-don't-gatekeep: a path is an ERROR
/// only where provably wrong (absent from a closed container, or a numeric operator on a
/// declared non-numeric field/variable); everything else is a WARNING.
fn check_navigation_paths(
    deployment: &LoadedDeployment,
    definitions: &[ChannelDefinition],
    dep_label: &str,
    out: &mut Vec<LintDiagnostic>,
) {
    let mut seen = BTreeSet::new();
    for module in deployment.processes.values() {
        for process in module.processes() {
            if !seen.insert(process.id.clone()) {
                continue;
            }
            let Some(intake) = resolve_nav_intake(deployment, process, definitions) else {
                continue; // no single coherent typed intake — nothing to anchor on
            };
            if intake.unpinned_multi_type {
                out.push(
                    LintDiagnostic::warning(
                        codes::CONFIG_BPMN_MESSAGE_TYPE_UNPINNED,
                        format!(
                            "deployment {dep_label}: process '{}' navigates its payload on \
                             channel '{}', but its codec declares {} message types and the \
                             <q:source> pins none — no concrete schema can be selected, so its \
                             paths are unverifiable",
                            process.id, intake.channel, intake.declared_count
                        ),
                    )
                    .at_process(&process.id),
                );
                continue;
            }
            visit_nodes(process, &mut |owner, node| {
                let bindings = owner.bindings_for(node.id());
                let anchor = DiagnosticAnchor::BpmnNode {
                    process: process.id.clone(),
                    node: node.id().to_string(),
                };
                for alias in &bindings.aliases {
                    check_nav_expression(
                        &alias.expression,
                        &format!("alias '{}'", alias.name),
                        process,
                        &anchor,
                        &intake,
                        deployment,
                        definitions,
                        dep_label,
                        out,
                    );
                }
                if let Some(dispatch) = &bindings.dispatch {
                    for case in &dispatch.cases {
                        check_nav_expression(
                            &case.when,
                            &format!("dispatch case → {}", case.called_element),
                            process,
                            &anchor,
                            &intake,
                            deployment,
                            definitions,
                            dep_label,
                            out,
                        );
                    }
                }
                for source in &bindings.sources {
                    // Only a body path navigates the payload; the other forms name no field of it.
                    if let Some(path) = source
                        .dedup_key
                        .as_deref()
                        .and_then(|key| key.trim().strip_prefix("body."))
                    {
                        check_nav_expression(
                            &format!("payload.{path}"),
                            "dedupKey",
                            process,
                            &anchor,
                            &intake,
                            deployment,
                            definitions,
                            dep_label,
                            out,
                        );
                    }
                    for sv in &source.simple_validators {
                        check_nav_expression(
                            &sv.path,
                            &format!("simpleValidator '{}'", sv.reference),
                            process,
                            &anchor,
                            &intake,
                            deployment,
                            definitions,
                            dep_label,
                            out,
                        );
                    }
                }
                // `<q:param name= expression=/>` reads on a serviceTask (B2) — field-check the
                // param FEEL's payload-/variable-rooted `x.field` reads via the shared extractor
                // (bare-scalar guard checks do not apply to a value-binding expression).
                if let Node::ServiceTask { params, .. } = node {
                    for param in params {
                        check_nav_param_expression(
                            &param.expression,
                            &format!("param '{}'", param.name),
                            process,
                            &anchor,
                            &intake,
                            deployment,
                            definitions,
                            dep_label,
                            out,
                        );
                    }
                }
            });
            // Sequence-flow conditions — the canonical navigation site (e.g. payload.amount >
            // 1000 on a gateway branch), where a numeric operator on a declared string surfaces.
            for flow in process.flows() {
                if let Some(condition) = &flow.condition {
                    let anchor = DiagnosticAnchor::BpmnNode {
                        process: process.id.clone(),
                        node: flow.id.clone(),
                    };
                    check_nav_expression(
                        condition,
                        &format!("flow '{}' condition", flow.id),
                        process,
                        &anchor,
                        &intake,
                        deployment,
                        definitions,
                        dep_label,
                        out,
                    );
                }
            }
        }
    }
}

/// Extract the FEEL paths of one expression and resolve each payload/variable-rooted path.
#[allow(clippy::too_many_arguments)]
fn check_nav_expression(
    expression: &str,
    site: &str,
    process: &ProcessDefinition,
    anchor: &DiagnosticAnchor,
    intake: &NavIntake,
    deployment: &LoadedDeployment,
    definitions: &[ChannelDefinition],
    dep_label: &str,
    out: &mut Vec<LintDiagnostic>,
) {
    let Ok(paths) = sutra_feel::expressions::paths(expression) else {
        return; // a FEEL parse error is a different lint's concern (check_feel_sites)
    };
    for path in &paths {
        if path.root() == intake.payload_var {
            check_nav_payload_path(path, site, process, anchor, intake, dep_label, out);
        } else if declared_variable_type(process, path.root()).is_some() {
            check_nav_variable_path(
                path,
                process,
                anchor,
                deployment,
                definitions,
                site,
                dep_label,
                out,
            );
        }
        // else: header- or undeclared-variable root — not the typed payload, skip
    }
}

/// A payload-rooted path: strip the payload variable root and resolve the remainder against
/// the intake shape (or WARN unverifiable when the codec exposes none).
#[allow(clippy::too_many_arguments)]
fn check_nav_payload_path(
    path: &sutra_feel::paths::PathRef,
    site: &str,
    process: &ProcessDefinition,
    anchor: &DiagnosticAnchor,
    intake: &NavIntake,
    dep_label: &str,
    out: &mut Vec<LintDiagnostic>,
) {
    if path.segments.len() == 1 {
        return; // a bare payload reference — whole-message, nothing to resolve
    }
    let relative = path.segments[1..].join(".");
    let Some(shape) = &intake.shape else {
        out.push(
            LintDiagnostic::warning(
                codes::CONFIG_BPMN_PATH_UNVERIFIABLE,
                nav_unverifiable_msg(
                    process,
                    site,
                    path,
                    &format!(
                        "the channel codec '{}' exposes no schema",
                        intake.codec_label
                    ),
                ),
            )
            .at_anchor(anchor.clone()),
        );
        return;
    };
    match shape.resolve(&relative) {
        PathResolution::DeclaredField(field_type) => {
            if path.usage == Usage::Numeric && !field_type.is_numeric_compatible() {
                out.push(
                    LintDiagnostic::error(
                        codes::CONFIG_BPMN_PATH_TYPE_MISMATCH,
                        format!(
                            "deployment {dep_label}: process '{}' ({site}) uses {} in a numeric \
                             operator, but the intake schema for message type '{}' declares it \
                             as {field_type:?}",
                            process.id,
                            path.dotted(),
                            intake.message_type
                        ),
                    )
                    .at_anchor(anchor.clone()),
                );
            }
        }
        PathResolution::UnknownInClosed { container, .. } => {
            out.push(
                LintDiagnostic::error(
                    codes::CONFIG_BPMN_PATH_UNKNOWN_FIELD,
                    format!(
                        "deployment {dep_label}: process '{}' ({site}) navigates {}, but the \
                         intake schema for message type '{}' declares no such field under the \
                         closed container '{container}'",
                        process.id,
                        path.dotted(),
                        intake.message_type
                    ),
                )
                .at_anchor(anchor.clone()),
            );
        }
        PathResolution::Unverifiable(detail) => {
            out.push(
                LintDiagnostic::warning(
                    codes::CONFIG_BPMN_PATH_UNVERIFIABLE,
                    nav_unverifiable_msg(process, site, path, &detail),
                )
                .at_anchor(anchor.clone()),
            );
        }
    }
}

/// A path rooted at a `<q:variables>`-declared variable. A bare scalar variable used in a
/// numeric operator but not declared number is a PATH_TYPE_MISMATCH (the bare-scalar check). A
/// `var.field` descent is field-checked against the variable's bound shape — its `@schema` codec, or the
/// codec of the `@source` channel it feeds off: a field absent from a closed container is
/// PATH_UNKNOWN_FIELD (ERROR), a numeric operator on a declared non-numeric field is a
/// PATH_TYPE_MISMATCH (ERROR), and an open / opaque shape is PATH_UNVERIFIABLE (WARN) — the same
/// closed→ERROR / open→WARN discipline the `payload` root gets ([`check_nav_payload_path`]).
#[allow(clippy::too_many_arguments)]
fn check_nav_variable_path(
    path: &sutra_feel::paths::PathRef,
    process: &ProcessDefinition,
    anchor: &DiagnosticAnchor,
    deployment: &LoadedDeployment,
    definitions: &[ChannelDefinition],
    site: &str,
    dep_label: &str,
    out: &mut Vec<LintDiagnostic>,
) {
    let Some(var) = process
        .declared_variables
        .iter()
        .find(|d| d.name == path.root())
    else {
        return; // undeclared root — not checkable (the caller already gates on this)
    };
    if path.segments.len() == 1 {
        // A bare variable reference — the scalar numeric-type check on its declared `@type`.
        if path.usage == Usage::Numeric && !field_type_numeric_compatible(var.ty) {
            out.push(
                LintDiagnostic::error(
                    codes::CONFIG_BPMN_PATH_TYPE_MISMATCH,
                    format!(
                        "deployment {dep_label}: process '{}' ({site}) uses variable '{}' in a \
                         numeric operator, but <q:variables> declares it as {:?}",
                        process.id,
                        path.dotted(),
                        var.ty
                    ),
                )
                .at_anchor(anchor.clone()),
            );
        }
        return;
    }
    check_nav_variable_field(
        path,
        var,
        process,
        anchor,
        deployment,
        definitions,
        site,
        dep_label,
        out,
    );
}

/// The `var.field…` field-descent: resolve the sub-path (everything after the variable
/// root) against the variable's bound schema shape — its `@schema` codec, or the codec of the
/// `@source` channel it feeds off. A field absent from a closed container is
/// PATH_UNKNOWN_FIELD (ERROR); a numeric operator on a declared non-numeric field is a
/// PATH_TYPE_MISMATCH (ERROR); an open / opaque shape is PATH_UNVERIFIABLE (WARN) — the same
/// closed→ERROR / open→WARN discipline the `payload` root gets ([`check_nav_payload_path`]). The
/// caller guarantees `path.segments.len() > 1`.
#[allow(clippy::too_many_arguments)]
fn check_nav_variable_field(
    path: &sutra_feel::paths::PathRef,
    var: &DeclaredVariable,
    process: &ProcessDefinition,
    anchor: &DiagnosticAnchor,
    deployment: &LoadedDeployment,
    definitions: &[ChannelDefinition],
    site: &str,
    dep_label: &str,
    out: &mut Vec<LintDiagnostic>,
) {
    let Some((shape_opt, ref_label)) = declared_variable_shape(deployment, definitions, var) else {
        return; // a plain scalar/untyped variable exposes no shape to descend into
    };
    let relative = path.segments[1..].join(".");
    let Some(shape) = shape_opt else {
        out.push(
            LintDiagnostic::warning(
                codes::CONFIG_BPMN_PATH_UNVERIFIABLE,
                nav_unverifiable_msg(
                    process,
                    site,
                    path,
                    &format!("{ref_label} exposes no single message shape (opaque, open, or multi-root codec)"),
                ),
            )
            .at_anchor(anchor.clone()),
        );
        return;
    };
    match shape.resolve(&relative) {
        PathResolution::DeclaredField(field_type) => {
            if path.usage == Usage::Numeric && !field_type.is_numeric_compatible() {
                out.push(
                    LintDiagnostic::error(
                        codes::CONFIG_BPMN_PATH_TYPE_MISMATCH,
                        format!(
                            "deployment {dep_label}: process '{}' ({site}) uses {} in a numeric \
                             operator, but {ref_label} declares it as {field_type:?}",
                            process.id,
                            path.dotted()
                        ),
                    )
                    .at_anchor(anchor.clone()),
                );
            }
        }
        PathResolution::UnknownInClosed { container, .. } => {
            out.push(
                LintDiagnostic::error(
                    codes::CONFIG_BPMN_PATH_UNKNOWN_FIELD,
                    format!(
                        "deployment {dep_label}: process '{}' ({site}) navigates {}, but {ref_label} \
                         declares no such field under the closed container '{container}'",
                        process.id,
                        path.dotted()
                    ),
                )
                .at_anchor(anchor.clone()),
            );
        }
        PathResolution::Unverifiable(detail) => {
            out.push(
                LintDiagnostic::warning(
                    codes::CONFIG_BPMN_PATH_UNVERIFIABLE,
                    nav_unverifiable_msg(process, site, path, &detail),
                )
                .at_anchor(anchor.clone()),
            );
        }
    }
}

/// Field-check a `<q:param name= expression=/>` FEEL read on a serviceTask (B2). A param binds a
/// value expression, not a navigation guard, so it gets only the field-descent existence/type
/// resolution — `payload.field` against the intake shape and `var.field` against the variable's
/// bound shape — and NOT the *bare-scalar* numeric-type check the guard sites apply: binding
/// a whole scalar variable into a value expression (e.g. `riskBand + "-band"`) is legitimate, so a
/// bare root is skipped. Shares the extraction + shape helpers with [`check_nav_expression`].
#[allow(clippy::too_many_arguments)]
fn check_nav_param_expression(
    expression: &str,
    site: &str,
    process: &ProcessDefinition,
    anchor: &DiagnosticAnchor,
    intake: &NavIntake,
    deployment: &LoadedDeployment,
    definitions: &[ChannelDefinition],
    dep_label: &str,
    out: &mut Vec<LintDiagnostic>,
) {
    let Ok(paths) = sutra_feel::expressions::paths(expression) else {
        return; // a FEEL parse error is a different lint's concern (check_feel_sites)
    };
    for path in &paths {
        if path.segments.len() == 1 {
            continue; // a bare root (whole-value read) — nothing to field-check on a param
        }
        if path.root() == intake.payload_var {
            check_nav_payload_path(path, site, process, anchor, intake, dep_label, out);
        } else if let Some(var) = process
            .declared_variables
            .iter()
            .find(|d| d.name == path.root())
        {
            check_nav_variable_field(
                path,
                var,
                process,
                anchor,
                deployment,
                definitions,
                site,
                dep_label,
                out,
            );
        }
        // else: header- or undeclared-variable root — not the typed payload, skip
    }
}

fn nav_unverifiable_msg(
    process: &ProcessDefinition,
    site: &str,
    path: &sutra_feel::paths::PathRef,
    detail: &str,
) -> String {
    format!(
        "process '{}' ({site}) navigates {}, which cannot be verified: {detail}. The path \
         may be valid — it is simply not provable",
        process.id,
        path.dotted()
    )
}

/// Whether a `<q:variables>`-declared scalar type may stand in a numeric FEEL position.
fn field_type_numeric_compatible(field_type: FieldType) -> bool {
    matches!(field_type, FieldType::Number | FieldType::Any)
}

fn declared_variable_type(process: &ProcessDefinition, root: &str) -> Option<FieldType> {
    process
        .declared_variables
        .iter()
        .find(|d| d.name == root)
        .map(|d| d.ty)
}

/// Resolve a process's single typed intake for navigation checks. Returns `None` when there
/// is not exactly one coherent source-bound start-event intake (a differing second intake is
/// ambiguous to anchor node paths on) or the channel is unregistered.
fn resolve_nav_intake(
    deployment: &LoadedDeployment,
    process: &ProcessDefinition,
    definitions: &[ChannelDefinition],
) -> Option<NavIntake> {
    let mut source: Option<&SourceBinding> = None;
    for node in process.start_events() {
        if let Some(s) = process.bindings_for(node.id()).source() {
            if let Some(prev) = source {
                if !same_nav_intake(prev, s) {
                    return None; // more than one distinct intake — ambiguous anchor
                }
            }
            source = Some(s);
        }
    }
    let source = source?;
    let payload_var = source.name.clone();
    let channel = source.channel.clone();
    let def = definitions
        .iter()
        .find(|d| d.binding.channel_name == source.channel)?; // unregistered → skip
    let codec_name = def.binding.codec.clone();
    let codec_label = if codec_name.trim().is_empty() {
        "none".to_string()
    } else {
        codec_name.clone()
    };
    if codec_name.trim().is_empty() {
        return Some(NavIntake {
            channel,
            payload_var,
            message_type: String::new(),
            codec_label,
            shape: None,
            unpinned_multi_type: false,
            declared_count: 0,
        });
    }
    let declared = declared_types(deployment, &codec_name);
    let declared_list = declared.as_list();
    let mut pinned = source.message_type_value.clone();
    if pinned.is_none() {
        match declared_list {
            [only] => pinned = Some(only.clone()),
            [] => {} // open codec, no pin — shape resolves to none (opaque)
            _ => {
                return Some(NavIntake {
                    channel,
                    payload_var,
                    message_type: String::new(),
                    codec_label,
                    shape: None,
                    unpinned_multi_type: true,
                    declared_count: declared_list.len(),
                });
            }
        }
    }
    let message_type = pinned.unwrap_or_default();
    let shape = resolve_shape(deployment, &codec_name, &message_type);
    Some(NavIntake {
        channel,
        payload_var,
        message_type,
        codec_label,
        shape,
        unpinned_multi_type: false,
        declared_count: declared_list.len(),
    })
}

/// Two start events share an intake only if same channel, payload variable, and message-type
/// pin (the same-intake rule).
fn same_nav_intake(a: &SourceBinding, b: &SourceBinding) -> bool {
    a.channel == b.channel && a.name == b.name && a.message_type_value == b.message_type_value
}

// ---- untyped tasks ------------------------------------------------------------------------

/// Warn on BPMN's untyped `<task>`.
///
/// It loads — `tTask` is concrete in the BPMN 2.0 XSD, so rejecting a conformant element would
/// break a round trip from a modelling tool — and it executes as a pass-through, because an
/// untyped task has no behaviour to run. The hazard is only that an author who meant
/// `<serviceTask>` and typed `<task>` gets a step that silently does nothing, which is precisely
/// the failure a package-time advisory exists to catch.
///
/// The authored spelling comes from the model rather than the XML: the loader records it on
/// [`Node::ManualTask`], because the loader itself has no warning channel — it fails closed or
/// accepts — and re-scanning the source for `<bpmn:task` would depend on the namespace prefix
/// the modelling tool happened to emit.
fn check_untyped_tasks(
    deployment: &LoadedDeployment,
    dep_label: &str,
    out: &mut Vec<LintDiagnostic>,
) {
    let mut seen = BTreeSet::new();
    for module in deployment.processes.values() {
        for process in module.processes() {
            if !seen.insert(process.id.clone()) {
                continue;
            }
            visit_nodes(process, &mut |_owner, node| {
                if let Node::ManualTask {
                    id, untyped: true, ..
                } = node
                {
                    out.push(
                        LintDiagnostic::warning(
                            codes::CONFIG_BPMN_UNTYPED_TASK,
                            format!(
                                "deployment {dep_label}: process '{}' node '{id}' is an untyped \
                                 <bpmn:task>, which executes as a pass-through and does nothing. \
                                 That is valid BPMN and may be deliberate — a placeholder, or a \
                                 step performed outside the system. If you meant behaviour, name \
                                 a concrete task type (<serviceTask>, <scriptTask>, \
                                 <businessRuleTask>, <sendTask>, <userTask>); if you meant work \
                                 done by a person off-system, <manualTask> says so.",
                                process.id
                            ),
                        )
                        .at_node(&process.id, id),
                    );
                }
            });
        }
    }
}

/// A name declared both in BPMN's data vocabulary and in `<q:variables>`.
///
/// Like the untyped-task advisory, the collision comes from the model rather than the XML: the
/// loader merges the two spellings into one declared-variable list and records what it dropped on
/// [`sutra_bpmn::model::ProcessDefinition::shadowed_bpmn_variables`], because by the time anything
/// can warn, the BPMN element is no longer there to find.
fn check_variable_spelling_conflicts(
    deployment: &LoadedDeployment,
    dep_label: &str,
    out: &mut Vec<LintDiagnostic>,
) {
    let mut seen = BTreeSet::new();
    for module in deployment.processes.values() {
        for process in module.processes() {
            if !seen.insert(process.id.clone()) {
                continue;
            }
            for shadowed in &process.shadowed_bpmn_variables {
                let spelling = match shadowed.spelling {
                    BpmnDataSpelling::Property => "<bpmn:property>",
                    BpmnDataSpelling::DataObject => "<bpmn:dataObject>/<dataObjectReference>",
                };
                out.push(
                    LintDiagnostic::warning(
                        codes::CONFIG_BPMN_VARIABLE_SPELLING_CONFLICT,
                        format!(
                            "deployment {dep_label}: process '{}' declares variable '{}' twice: \
                             as {spelling} on '{}' and as <q:variable>. The <q:variable> wins, \
                             because it is the only spelling that can say transient, sensitive, \
                             subjectKey or source; the BPMN spelling contributes nothing further \
                             and its type (if any) is ignored. Drop one of the two so the model \
                             says what you mean.",
                            process.id, shadowed.name, shadowed.element_id
                        ),
                    )
                    .at_node(&process.id, &shadowed.element_id),
                );
            }
        }
    }
}

// ---- output conformance (template-manifest.yaml) ------------------------------------------

fn check_output_conformance(
    deployment: &LoadedDeployment,
    definitions: &[ChannelDefinition],
    manifests: &ValidationManifests,
    dep_label: &str,
    out: &mut Vec<LintDiagnostic>,
) {
    if manifests.template_outputs.is_empty() {
        return;
    }
    let mut seen = BTreeSet::new();
    for module in deployment.processes.values() {
        for process in module.processes() {
            if !seen.insert(process.id.clone()) {
                continue;
            }
            // The REPLY codec = the single-intake channel's codec (a <q:reply> rides the
            // inbound channel back to the caller).
            let intake = resolve_intake(deployment, process, definitions);
            let reply_codec = intake.as_ref().and_then(|i| {
                if i.codec_label == "none" {
                    None
                } else {
                    Some(i.codec_label.clone())
                }
            });
            visit_nodes(process, &mut |owner, node| {
                let Node::ServiceTask {
                    id, implementation, ..
                } = node
                else {
                    return;
                };
                let Some(output_type) = manifests.template_outputs.get(implementation.trim())
                else {
                    return;
                };
                let site = format!("serviceTask '{id}' (template {implementation})");
                // Which codec must be able to PRODUCE this render depends on where it goes. A
                // <q:send channel="X"> does not ride the inbound channel — it is encoded for X's
                // consumer — so checking it against the intake codec compares the render to the
                // wrong contract (and errors on a perfectly good transform). Resolve the send's
                // target first; only a reply (or a node with no send) falls back to the intake.
                let node_bindings = owner.bindings_for(id);
                let send = node_bindings.send.clone();
                // A STATED codec settles it, wherever the bytes are headed. Inference only
                // answers "which codec will carry this"; the author answers "which contract must
                // this satisfy", and a translating flow is exactly the case where the two differ.
                let stated = send
                    .as_ref()
                    .and_then(|s| s.codec.as_deref())
                    .or_else(|| {
                        node_bindings
                            .reply
                            .as_ref()
                            .and_then(|r| r.codec.as_deref())
                    })
                    .map(str::trim)
                    .filter(|c| !c.is_empty())
                    .map(str::to_string);
                if let Some(stated) = &stated {
                    if matches!(declared_types(deployment, stated), DeclaredTypes::Unknown) {
                        out.push(
                            LintDiagnostic::error(
                                codes::CONFIG_OUTPUT_CODEC_UNKNOWN,
                                format!(
                                    "deployment {dep_label}: process '{}' ({site}) states codec \
                                     '{stated}' for its output, but this deployment carries no \
                                     such codec{}",
                                    process.id,
                                    bundle_codecs(deployment)
                                        .not_found_reason(stated)
                                        .unwrap_or_default()
                                ),
                            )
                            .at_node(&process.id, id),
                        );
                        return;
                    }
                }
                let codec_name = match (&stated, &send) {
                    (Some(stated), _) => Some(stated.clone()),
                    (None, Some(send)) => match send.channel.as_deref() {
                        Some(channel) => {
                            // An outbound channel binding `local://<target>` / `pull://<target>`
                            // delivers to <target>, so the CONSUMER's codec is the contract.
                            let target = resolve_local_send_target(definitions, channel);
                            definitions
                                .iter()
                                .find(|d| d.binding.channel_name == target)
                                .map(|d| d.binding.codec.trim().to_string())
                                .filter(|c| !c.is_empty())
                        }
                        // <q:send destination="…"> names an endpoint, not a declared channel:
                        // there is no codec to check against in this deployment.
                        None => {
                            out.push(
                                LintDiagnostic::warning(
                                    codes::CONFIG_TEMPLATE_OUTPUT_UNVERIFIABLE,
                                    format!(
                                        "deployment {dep_label}: process '{}' ({site}) declares \
                                         outputMessageType '{output_type}', not verifiable: the \
                                         send targets an explicit destination, not a declared \
                                         channel with a codec. State <q:send codec=\"…\"> to \
                                         have the render held to a contract anyway.",
                                        process.id
                                    ),
                                )
                                .at_node(&process.id, id),
                            );
                            return;
                        }
                    },
                    (None, None) => reply_codec.clone(),
                };
                let Some(codec_name) = &codec_name else {
                    out.push(
                        LintDiagnostic::warning(
                            codes::CONFIG_TEMPLATE_OUTPUT_UNVERIFIABLE,
                            format!(
                                "deployment {dep_label}: process '{}' ({site}) declares \
                                 outputMessageType '{output_type}', not verifiable: no single \
                                 codec resolves for this render's destination",
                                process.id
                            ),
                        )
                        .at_node(&process.id, id),
                    );
                    return;
                };
                let producible = declared_types(deployment, codec_name);
                let producible_list = producible.as_list();
                if producible_list.is_empty() {
                    out.push(
                        LintDiagnostic::warning(
                            codes::CONFIG_TEMPLATE_OUTPUT_UNVERIFIABLE,
                            format!(
                                "deployment {dep_label}: process '{}' ({site}) declares \
                                 outputMessageType '{output_type}', not verifiable: codec \
                                 '{codec_name}' has an open type set",
                                process.id
                            ),
                        )
                        .at_node(&process.id, id),
                    );
                } else if !producible_list.iter().any(|t| t == output_type) {
                    out.push(
                        LintDiagnostic::error(
                            codes::CONFIG_TEMPLATE_OUTPUT_TYPE_UNKNOWN,
                            format!(
                                "deployment {dep_label}: process '{}' ({site}) declares \
                                 outputMessageType '{output_type}', but the codec this render \
                                 is destined for ('{codec_name}') can only produce \
                                 {producible_list:?} — a dead output binding",
                                process.id
                            ),
                        )
                        .at_node(&process.id, id),
                    );
                    return;
                }
                // The render itself, asked of the codec that must carry it. Everything above
                // compares two DECLARATIONS; this compares the declaration to the artifact.
                check_render_against_codec(
                    deployment,
                    codec_name,
                    implementation.trim(),
                    output_type,
                    manifests
                        .template_output_attributes
                        .get(implementation.trim()),
                    dep_label,
                    &process.id,
                    id,
                    &site,
                    out,
                );
            });
        }
    }
}

/// Ask the destination codec what the template's own bytes ARE, and hold the author's
/// declaration to that answer.
///
/// This is the only check in the family that is not declaration-against-declaration. A template
/// is text with holes, and for every text-shaped wire format the holes are leaf content: the
/// element and attribute structure that decides a message's classification is present in the
/// unrendered file, so the codec can classify it. That makes the check cheap and, more to the
/// point, SOUND in the direction that matters — it cannot pass a template whose structure is
/// wrong, which is the failure a declared `outputMessageType` alone cannot see.
///
/// Nothing here knows a wire format, a standard or a vocabulary. The codec answers both
/// questions — what type did I just read, and which attributes did I recognise — and the engine
/// only compares. A codec that cannot classify the unrendered text (a binary format, a template
/// whose holes straddle the structure) yields a WARNING, never an error: the author declared
/// something this check simply cannot adjudicate, and a lint that errors on what it cannot prove
/// is a lint authors route around.
#[allow(clippy::too_many_arguments)]
fn check_render_against_codec(
    deployment: &LoadedDeployment,
    codec_name: &str,
    template_id: &str,
    output_type: &str,
    declared_attributes: Option<&BTreeMap<String, String>>,
    dep_label: &str,
    process_id: &str,
    node_id: &str,
    site: &str,
    out: &mut Vec<LintDiagnostic>,
) {
    let Some(codec) = resolve_codec_for_shape(deployment, codec_name) else {
        return; // unresolvable codec — the type check above already warned
    };

    // ---- the declared attribute vocabulary, against what the codec says it reports ----
    if let Some(declared) = declared_attributes {
        let specs = codec.declared_attributes(Some(output_type));
        if !specs.is_empty() {
            for (key, value) in declared {
                let Some(spec) = specs.iter().find(|s| &s.key == key) else {
                    let known: Vec<&str> = specs.iter().map(|s| s.key.as_str()).collect();
                    out.push(
                        LintDiagnostic::error(
                            codes::CONFIG_TEMPLATE_OUTPUT_ATTRIBUTE_UNKNOWN,
                            format!(
                                "deployment {dep_label}: process '{process_id}' ({site}) \
                                 declares outputAttributes.{key}, but codec '{codec_name}' \
                                 reports no such attribute on '{output_type}' — it reports \
                                 {known:?}"
                            ),
                        )
                        .at_node(process_id, node_id),
                    );
                    continue;
                };
                if !spec.domain.is_empty()
                    && !spec
                        .domain
                        .iter()
                        .any(|lit| attribute_literal_text(lit) == *value)
                {
                    let domain: Vec<String> =
                        spec.domain.iter().map(attribute_literal_text).collect();
                    out.push(
                        LintDiagnostic::error(
                            codes::CONFIG_TEMPLATE_OUTPUT_ATTRIBUTE_VALUE_UNKNOWN,
                            format!(
                                "deployment {dep_label}: process '{process_id}' ({site}) \
                                 declares outputAttributes.{key} = '{value}', outside the \
                                 values codec '{codec_name}' declares for it on \
                                 '{output_type}': {domain:?}"
                            ),
                        )
                        .at_node(process_id, node_id),
                    );
                }
            }
        }
    }

    // ---- the render, classified by the codec that will carry it ----
    let Some(template) = deployment.templates.get(template_id) else {
        return; // a missing template is a separate, louder diagnostic
    };
    let decoded = codec.decode(template.content.as_bytes(), None);
    let Some(reported) = decoded.message_type.as_deref() else {
        out.push(
            LintDiagnostic::warning(
                codes::CONFIG_TEMPLATE_OUTPUT_UNVERIFIABLE,
                format!(
                    "deployment {dep_label}: process '{process_id}' ({site}) declares \
                     outputMessageType '{output_type}', not verifiable: codec '{codec_name}' \
                     cannot classify the unrendered template, so only the declaration was \
                     checked. The render is still validated at run time before it leaves."
                ),
            )
            .at_node(process_id, node_id),
        );
        return;
    };
    if reported != output_type {
        out.push(
            LintDiagnostic::error(
                codes::CONFIG_TEMPLATE_OUTPUT_MISMATCH,
                format!(
                    "deployment {dep_label}: process '{process_id}' ({site}) declares \
                     outputMessageType '{output_type}', but codec '{codec_name}' reads the \
                     template as '{reported}' — the template produces a different message than \
                     the manifest claims"
                ),
            )
            .at_node(process_id, node_id),
        );
        return;
    }
    if let Some(declared) = declared_attributes {
        for (key, value) in declared {
            let Some(actual) = decoded.attributes.get(key) else {
                out.push(
                    LintDiagnostic::error(
                        codes::CONFIG_TEMPLATE_OUTPUT_MISMATCH,
                        format!(
                            "deployment {dep_label}: process '{process_id}' ({site}) declares \
                             outputAttributes.{key} = '{value}', but codec '{codec_name}' \
                             reports no '{key}' when it reads the template"
                        ),
                    )
                    .at_node(process_id, node_id),
                );
                continue;
            };
            let actual_text = feel_scalar_text(actual);
            if actual_text.as_deref() != Some(value.as_str()) {
                let shown = actual_text.unwrap_or_else(|| format!("{actual:?}"));
                out.push(
                    LintDiagnostic::error(
                        codes::CONFIG_TEMPLATE_OUTPUT_MISMATCH,
                        format!(
                            "deployment {dep_label}: process '{process_id}' ({site}) declares \
                             outputAttributes.{key} = '{value}', but codec '{codec_name}' reads \
                             '{shown}' from the template"
                        ),
                    )
                    .at_node(process_id, node_id),
                );
            }
        }
    }
}

/// The authored text of one declared attribute literal, so a manifest's string value can be
/// compared to a typed domain without the manifest having to carry types of its own.
fn attribute_literal_text(lit: &sutra_codec_spi::AttributeLiteral) -> String {
    use sutra_codec_spi::AttributeLiteral;
    match lit {
        AttributeLiteral::Text(s) => s.clone(),
        AttributeLiteral::Integer(i) => i.to_string(),
        AttributeLiteral::Decimal(d) => d.clone(),
        AttributeLiteral::Boolean(b) => b.to_string(),
    }
}

/// The authored text of a scalar FEEL value — the only values an attribute declaration can
/// name. `None` for anything else, which the caller reports as a mismatch rather than guessing.
fn feel_scalar_text(value: &sutra_feel::value::FeelValue) -> Option<String> {
    use sutra_feel::value::FeelValue;
    match value {
        FeelValue::String(s) => Some(s.clone()),
        FeelValue::Boolean(b) => Some(b.to_string()),
        FeelValue::Number(n) => Some(n.to_string()),
        _ => None,
    }
}

// ---- rules applicability (rules-manifest.yaml) --------------------------------------------

fn check_rules_applicability(
    deployment: &LoadedDeployment,
    definitions: &[ChannelDefinition],
    manifests: &ValidationManifests,
    dep_label: &str,
    out: &mut Vec<LintDiagnostic>,
) {
    let mut seen = BTreeSet::new();
    for module in deployment.processes.values() {
        for process in module.processes() {
            if !seen.insert(process.id.clone()) {
                continue;
            }
            visit_nodes(process, &mut |owner, node| {
                for source in &owner.bindings_for(node.id()).sources {
                    if source.complex_validators.is_empty() {
                        continue;
                    }
                    let message_type = resolve_source_message_type(deployment, source, definitions);
                    for rule_file in &source.complex_validators {
                        let site = format!(
                            "process '{}' <q:source channel='{}'> complexValidator \
                             '{rule_file}'",
                            process.id, source.channel
                        );
                        let Some(applicability) =
                            manifests.rule_applicability.get(rule_file.trim())
                        else {
                            out.push(
                                LintDiagnostic::warning(
                                    codes::CONFIG_RULES_MESSAGE_TYPE_UNDECLARED,
                                    format!(
                                        "deployment {dep_label}: {site} declares no \
                                         message-type applicability in rules-manifest.yaml — \
                                         its applicability cannot be checked"
                                    ),
                                )
                                .at_node(&process.id, node.id()),
                            );
                            continue;
                        };
                        let Some(message_type) = &message_type else {
                            continue; // node type unresolvable — nothing concrete to check
                        };
                        let applies = applicability.iter().any(|declared| {
                            declared == "*"
                                || declared == message_type
                                || full_match(message_type, declared)
                        });
                        if !applies {
                            out.push(
                                LintDiagnostic::error(
                                    codes::CONFIG_BPMN_RULE_MESSAGE_TYPE_MISMATCH,
                                    format!(
                                        "deployment {dep_label}: {site} reasons over \
                                         {applicability:?}, but the node's intake message type \
                                         is '{message_type}' — a rule may only be attached to \
                                         a node whose intake it supports"
                                    ),
                                )
                                .at_node(&process.id, node.id()),
                            );
                        }
                    }
                }
            });
        }
    }
}

/// The concrete message type a source carries, or `None` when it cannot be pinned to
/// exactly one type (pattern family, unknown channel, schema-less codec, or a multi-type
/// codec with no pin).
fn resolve_source_message_type(
    deployment: &LoadedDeployment,
    source: &SourceBinding,
    definitions: &[ChannelDefinition],
) -> Option<String> {
    if let Some(value) = &source.message_type_value {
        return Some(value.clone());
    }
    if source.message_type_pattern.is_some() {
        return None;
    }
    let def = definitions
        .iter()
        .find(|d| d.binding.channel_name == source.channel)?;
    match declared_types(deployment, &def.binding.codec).as_list() {
        [only] => Some(only.clone()),
        _ => None,
    }
}

// ---- shared node walking -------------------------------------------------------------------

/// Visit every node of a process recursively, descending into embedded sub-process /
/// transaction / ad-hoc / event-sub-process definitions and loop wrappers; the callback
/// receives the DEFINITION owning the node (whose `bindings_for` resolves it).
pub(crate) fn visit_nodes(
    process: &ProcessDefinition,
    visit: &mut impl FnMut(&ProcessDefinition, &Node),
) {
    fn visit_in(
        owner: &ProcessDefinition,
        node: &Node,
        visit: &mut impl FnMut(&ProcessDefinition, &Node),
    ) {
        visit(owner, node);
        match node {
            Node::SubProcess { inner, .. }
            | Node::TransactionSubProcess { inner, .. }
            | Node::EventSubProcess { inner, .. } => {
                for n in inner.nodes() {
                    visit_in(inner, n, visit);
                }
            }
            Node::AdHocSubProcess { inner, .. } => {
                for n in inner.nodes() {
                    visit_in(inner, n, visit);
                }
            }
            Node::MultiInstance { inner, .. } | Node::StandardLoop { inner, .. } => {
                visit_in(owner, inner, visit);
            }
            _ => {}
        }
    }
    for node in process.nodes() {
        visit_in(process, node, visit);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn absorb_dir_reads_co_located_manifests_recursively_with_folder_relative_refs() {
        let tmp = tempfile::tempdir().unwrap();
        let root = tmp.path();
        std::fs::create_dir_all(root.join("rules/finance")).unwrap();
        // A root manifest (prefix "") and a nested one (prefix "finance") — folder-relative refs.
        std::fs::write(
            root.join("rules/rules-manifest.yaml"),
            "rules:\n  - file: top.dmn\n    messageTypes: [a.1]\n",
        )
        .unwrap();
        std::fs::write(
            root.join("rules/finance/rules-manifest.yaml"),
            "rules:\n  - file: forex.dmn\n    messageTypes: [fx.1]\n",
        )
        .unwrap();
        std::fs::create_dir_all(root.join("templates/mt")).unwrap();
        std::fs::write(
            root.join("templates/mt/template-manifest.yaml"),
            "templates:\n  - file: t.hbs\n    outputMessageType: out.1\n",
        )
        .unwrap();

        let mut m = ValidationManifests::default();
        let mut out = Vec::new();
        m.absorb_dir(root, &mut out);

        assert!(out.is_empty(), "no diagnostics expected: {out:?}");
        // Rebased to rules/-relative ids: root → "top.dmn"; nested → "finance/forex.dmn".
        assert_eq!(
            m.rule_applicability.get("top.dmn"),
            Some(&vec!["a.1".to_string()])
        );
        assert_eq!(
            m.rule_applicability.get("finance/forex.dmn"),
            Some(&vec!["fx.1".to_string()])
        );
        // Template nested manifest → templates/-relative id "mt/t.hbs".
        assert_eq!(
            m.template_outputs.get("mt/t.hbs"),
            Some(&"out.1".to_string())
        );
    }

    #[test]
    fn migration_version_parsing() {
        assert_eq!(parse_migration_version("V001__accounts.sql"), Some(1));
        assert_eq!(parse_migration_version("V803__timers.sql"), Some(803));
        assert_eq!(parse_migration_version("001__x.sql"), None);
        assert_eq!(parse_migration_version("V__x.sql"), None);
        assert_eq!(parse_migration_version("V1__.sql"), None);
        assert_eq!(parse_migration_version("V1__x.txt"), None);
    }

    #[test]
    fn full_match_is_anchored_and_tolerant() {
        assert!(full_match("order.created.001.14", r"order\.created\..*"));
        assert!(!full_match("order.created.001.14", r"order\.cancelled"));
        assert!(!full_match("anything", r"([")); // malformed pattern matches nothing
    }

    // ===== R14 literal-credential lint (SUTRA.DEPLOY.CREDENTIALS.LITERAL) ======================

    fn credential_findings(diags: &[LintDiagnostic]) -> Vec<&LintDiagnostic> {
        diags
            .iter()
            .filter(|d| d.code == codes::DEPLOY_CREDENTIALS_LITERAL)
            .collect()
    }

    fn stores_of(yaml: &str) -> Vec<StoreDefinition> {
        parse_datastores(yaml).expect("datastores.yaml parses")
    }

    fn channels_of(yaml: &str) -> Vec<ChannelDefinition> {
        load_channel_definitions(yaml.as_bytes(), "t", "m", "1.0.0", "channels.yaml")
            .expect("channels.yaml parses")
    }

    fn run_credential_check(
        stores: &[StoreDefinition],
        channels: &[ChannelDefinition],
    ) -> Vec<LintDiagnostic> {
        let mut out = Vec::new();
        check_literal_credentials(stores, channels, "t/m/1.0.0 (id)", &mut out);
        out
    }

    #[test]
    fn is_credential_ref_recognises_the_three_schemes() {
        assert!(is_credential_ref("env:DB_PASSWORD"));
        assert!(is_credential_ref("secret:DB_PASSWORD"));
        assert!(is_credential_ref("${RABBITMQ_PASSWORD}"));
        assert!(is_credential_ref("  ${X}  "));
        assert!(!is_credential_ref("hunter2"));
        assert!(!is_credential_ref("postgres"));
    }

    #[test]
    fn url_literal_password_detection_covers_userinfo_and_query_forms() {
        // user-info embedded literal password.
        assert!(url_has_literal_password(
            "rabbitmq://svc:hunter2@rabbitmq:5672/q"
        ));
        assert!(url_has_literal_password(
            "postgres://acme:s3cr3t@db:5432/app"
        ));
        // mssql connection-string parameter literal password.
        assert!(url_has_literal_password(
            "sqlserver://db;user=sa;password=hunter2;encrypt=false"
        ));
        // Placeholder / ref user-info is clean (the example broker binds).
        assert!(!url_has_literal_password(
            "rabbitmq://${RABBITMQ_USERNAME}:${RABBITMQ_PASSWORD}@rabbitmq:5672/mx.out.q"
        ));
        assert!(!url_has_literal_password(
            "sqlserver://db;password=${DB_PW}"
        ));
        // No user-info / no password component is clean.
        assert!(!url_has_literal_password("http://${MX_DEST_HOST}/mx-in"));
        assert!(!url_has_literal_password("postgres://db:5432/app"));
        assert!(!url_has_literal_password("postgres://user@db:5432/app"));
    }

    #[test]
    fn detection_keys_on_the_segment_so_any_key_family_flags() {
        // Two different key prefixes over the same last segment flag identically — the store
        // `type` here is `file` so parse_datastores accepts an arbitrary property bag.
        let broker = stores_of(
            "datastores:\n  - name: a\n    type: file\n    broker:\n      password: hunter2\n",
        );
        let sql = stores_of(
            "datastores:\n  - name: a\n    type: file\n    sql:\n      password: hunter2\n",
        );
        assert_eq!(
            credential_findings(&run_credential_check(&broker, &[])).len(),
            1
        );
        assert_eq!(
            credential_findings(&run_credential_check(&sql, &[])).len(),
            1
        );
    }

    #[test]
    fn ref_based_datastore_connection_is_clean() {
        // The money-transfer shape — every connection field is an env: ref.
        let stores = stores_of(
            "datastores:\n  - name: accounts\n    type: sql\n    sql:\n      \
             url-ref: env:ACCOUNTS_DB_URL\n      username-ref: env:ACCOUNTS_DB_USER\n      \
             password-ref: env:ACCOUNTS_DB_PASSWORD\n      migrations: migrations/accounts\n    \
             dataClass: financial\n",
        );
        assert!(credential_findings(&run_credential_check(&stores, &[])).is_empty());
    }

    #[test]
    fn literal_datastore_url_username_and_password_each_flag() {
        let url = stores_of(
            "datastores:\n  - name: a\n    type: sql\n    sql:\n      \
             url: postgres://acme:s3cr3t@db:5432/app\n",
        );
        let user =
            stores_of("datastores:\n  - name: a\n    type: sql\n    sql:\n      username: acme\n");
        let pass = stores_of(
            "datastores:\n  - name: a\n    type: sql\n    sql:\n      password: hunter2\n",
        );
        // A `-ref` key that carries a LITERAL (misuse) is a literal credential too.
        let ref_misused = stores_of(
            "datastores:\n  - name: a\n    type: sql\n    sql:\n      password-ref: hunter2\n",
        );
        assert_eq!(
            credential_findings(&run_credential_check(&url, &[])).len(),
            1
        );
        assert_eq!(
            credential_findings(&run_credential_check(&user, &[])).len(),
            1
        );
        assert_eq!(
            credential_findings(&run_credential_check(&pass, &[])).len(),
            1
        );
        assert_eq!(
            credential_findings(&run_credential_check(&ref_misused, &[])).len(),
            1
        );
    }

    fn local_target_findings(defs: &[ChannelDefinition]) -> Vec<LintDiagnostic> {
        let deployment = deployment_with(&[], &[], &[]);
        let mut out = Vec::new();
        check_channel_declarations(&deployment, defs, "t/m/1.0.0 (id)", &mut out);
        out.into_iter()
            .filter(|d| d.code == codes::CONFIG_CHANNEL_LOCAL_TARGET_UNKNOWN)
            .collect()
    }

    #[test]
    fn local_outbound_bind_requires_a_declared_local_inbound_target() {
        // Positive: `to-orders` binds `local://orders-in`, and `orders-in` IS a real
        // `transport: local` inbound channel of this deployment — no finding.
        let ok = channels_of(
            "channels:\n  - name: orders-in\n    transport: local\n  - name: to-orders\n    \
             direction: outbound\n    transport: local\n    bind: local://orders-in\n",
        );
        assert!(local_target_findings(&ok).is_empty());

        // Negative: the target channel does not exist at all.
        let unknown = channels_of(
            "channels:\n  - name: to-nowhere\n    direction: outbound\n    transport: local\n    \
             bind: local://nope\n",
        );
        assert_eq!(local_target_findings(&unknown).len(), 1);

        // Negative: the target exists but is an HTTP inbound (not `transport: local`).
        let wrong_transport = channels_of(
            "channels:\n  - name: sender-in\n    transport: http\n    auth-scheme: apikey\n  \
             - name: to-sender\n    direction: outbound\n    transport: local\n    \
             bind: local://sender-in\n",
        );
        assert_eq!(local_target_findings(&wrong_transport).len(), 1);
    }

    #[test]
    fn pull_outbound_bind_requires_a_declared_local_inbound_target() {
        // A `pull://` bind names the channel the WORKER'S COMPLETION lands on, so it gets the
        // same target check `local://` gets — a dangling target would poison every completion
        // rather than every send, which is the worse failure of the two.
        let ok = channels_of(
            "channels:\n  - name: score-in\n    transport: local\n  - name: to-score\n    \
             direction: outbound\n    transport: pull\n    bind: pull://score-in\n",
        );
        assert!(local_target_findings(&ok).is_empty());

        let unknown = channels_of(
            "channels:\n  - name: to-nowhere\n    direction: outbound\n    transport: pull\n    \
             bind: pull://nope\n",
        );
        assert_eq!(local_target_findings(&unknown).len(), 1);
    }

    #[test]
    fn a_pull_send_target_resolves_to_the_channel_its_completion_lands_on() {
        // Correlation analysis must follow the pull indirection the same way it follows
        // `local://`: a `<q:send channel="to-score">` ultimately reaches `score-in`.
        let defs = channels_of(
            "channels:\n  - name: score-in\n    transport: local\n  - name: to-score\n    \
             direction: outbound\n    transport: pull\n    bind: pull://score-in\n",
        );
        assert_eq!(resolve_local_send_target(&defs, "to-score"), "score-in");
        // A channel with no outbound pull indirection resolves to itself.
        assert_eq!(resolve_local_send_target(&defs, "score-in"), "score-in");
    }

    #[test]
    fn ref_based_broker_channels_are_clean_but_literals_flag() {
        // The broker-backed request/response shape — ${ENV} placeholders on username/password
        // + an outbound bind whose user-info is placeholder-based. All clean.
        let clean = channels_of(
            "channels:\n  - name: orders-request\n    transport: rabbitmq\n    queue: q\n    \
             host: rabbitmq\n    port: 5672\n    username: ${RABBITMQ_USERNAME}\n    \
             password: ${RABBITMQ_PASSWORD}\n  - name: orders-response\n    direction: outbound\n    \
             transport: rabbitmq\n    bind: \"rabbitmq://${RABBITMQ_USERNAME}:${RABBITMQ_PASSWORD}@rabbitmq:5672/out\"\n",
        );
        assert!(credential_findings(&run_credential_check(&[], &clean)).is_empty());

        // A literal broker password + a literal outbound bind user-info each flag.
        let literal = channels_of(
            "channels:\n  - name: in\n    transport: rabbitmq\n    queue: q\n    host: h\n    \
             port: 5672\n    username: svc\n    password: hunter2\n  - name: out\n    \
             direction: outbound\n    transport: rabbitmq\n    bind: \"rabbitmq://svc:hunter2@h:5672/out\"\n",
        );
        let findings = run_credential_check(&[], &literal);
        // username(literal) + password(literal) + bind(embedded literal password) = 3.
        assert_eq!(credential_findings(&findings).len(), 3, "{findings:?}");
    }

    // ===== reserved `sutra` first-level folder + reserved built-in codec name =============

    /// A minimal deployment carrying just the artifact subpaths / codec names under test.
    fn deployment_with(rules: &[&str], schemas: &[&str], codecs: &[&str]) -> LoadedDeployment {
        use crate::scanner::LoadedArtifact;
        use std::path::PathBuf;
        use sutra_executor::deployment::DeploymentId;
        let art = |sub: &str| LoadedArtifact {
            path: PathBuf::from(sub),
            content: String::new(),
        };
        LoadedDeployment {
            id: DeploymentId::of("dep-0000000000000000000000d1").expect("valid deployment id"),
            tenant: "t".to_string(),
            module: "m".to_string(),
            version: "1.0.0".to_string(),
            namespace: "urn:sutra:module:m:1.0.0".to_string(),
            processes: BTreeMap::new(),
            process_files: BTreeMap::new(),
            rules: rules.iter().map(|s| (s.to_string(), art(s))).collect(),
            templates: BTreeMap::new(),
            scripts: BTreeMap::new(),
            redactors: BTreeMap::new(),
            codecs: codecs
                .iter()
                .map(|s| (s.to_string(), vec![art(&format!("{s}/x.xsd"))]))
                .collect(),
            schema_files: schemas.iter().map(|s| (s.to_string(), art(s))).collect(),
            migrations: BTreeMap::new(),
            coverage_files: BTreeMap::new(),
            coverages: Vec::new(),
            channels_yaml: None,
            datastores_yaml: None,
            properties: Default::default(),
            binding_dir: PathBuf::new(),
            bundle_codecs: Default::default(),
        }
    }

    #[test]
    fn reserved_first_level_sutra_folder_is_rejected_but_deeper_is_allowed() {
        let flagged = |dep: &LoadedDeployment| {
            let mut out = Vec::new();
            check_reserved_first_level_folders(dep, "t/m/1.0.0 (id)", &mut out);
            out.iter()
                .any(|d| d.code == codes::CONFIG_RESERVED_FIRST_LEVEL_FOLDER)
        };
        // First-level `sutra` under an artifact folder → rejected.
        assert!(flagged(&deployment_with(&["sutra/rule.dmn"], &[], &[])));
        // Case-insensitive, and under schemas/ too.
        assert!(flagged(&deployment_with(&[], &["Sutra/x.xsd"], &[])));
        // A DEEPER `sutra` segment (schemas/hr/sutra/…, rules/hr/sutra/…) → allowed.
        assert!(!flagged(&deployment_with(
            &["hr/sutra/rule.dmn"],
            &["hr/sutra/x.xsd"],
            &[]
        )));
        // A top-level file literally named `sutra.dmn` is not a folder → allowed.
        assert!(!flagged(&deployment_with(&["sutra.dmn"], &[], &[])));
    }

    /// A minimal deployment carrying a single `redactors/<subpath>` entry — mirrors
    /// `deployment_with` but for the redactor folder (kept separate so the existing
    /// `deployment_with` call sites need no 4th argument).
    fn deployment_with_redactor(subpath: &str, hbs_source: &str) -> LoadedDeployment {
        let mut dep = deployment_with(&[], &[], &[]);
        dep.redactors.insert(
            subpath.to_string(),
            crate::scanner::LoadedArtifact {
                path: std::path::PathBuf::from(format!("redactors/{subpath}")),
                content: hbs_source.to_string(),
            },
        );
        dep
    }

    #[test]
    fn reserved_first_level_sutra_folder_under_redactors_is_rejected() {
        let dep = deployment_with_redactor("sutra/x.hbs", "/card\n");
        let mut out = Vec::new();
        check_reserved_first_level_folders(&dep, "t/m/1.0.0 (id)", &mut out);
        assert!(out
            .iter()
            .any(|d| d.code == codes::CONFIG_RESERVED_FIRST_LEVEL_FOLDER));
    }

    #[test]
    fn a_broken_redactor_template_fails_the_compile_check() {
        let dep = deployment_with_redactor("broken.hbs", "<A>{{#if x}}unterminated");
        let mut out = Vec::new();
        check_templates_compile(&dep, "t/m/1.0.0 (id)", &mut out);
        assert!(
            out.iter()
                .any(|d| d.message.contains("redactors/broken.hbs")),
            "{out:?}"
        );
    }

    #[test]
    fn user_codec_shadowing_a_builtin_name_is_rejected() {
        let flagged = |dep: &LoadedDeployment| {
            let mut out = Vec::new();
            check_reserved_codec_names(dep, "t/m/1.0.0 (id)", &mut out);
            out.iter()
                .any(|d| d.code == codes::CONFIG_CODEC_RESERVED_NAME)
        };
        // A user codec `schemas/xml/` shadows a built-in name → rejected. A NEUTRAL format
        // built-in is used here: this test lives in the domain-neutral loader crate, whose test
        // binary does not (and must not) link any business codec crate. The reserved-name check
        // derives the builtin set from `builtin_codecs()`, so any linked builtin proves the rule.
        assert!(flagged(&deployment_with(&[], &[], &["xml"])));
        // A distinct user codec name is fine.
        assert!(!flagged(&deployment_with(&[], &[], &["transfer"])));
    }

    #[test]
    fn apikey_auth_values_and_http_binds_are_not_flagged() {
        // The apikey `value` is the channel's own demo auth token (a literal in all 4 shipped
        // examples) — out of scope; only datastore/broker CONNECTION credentials are ruled.
        let http = channels_of(
            "channels:\n  - name: mt-in\n    transport: http\n    bind: \"POST /channels/mt-in\"\n    \
             auth:\n      scheme: apikey\n      apikey:\n        value: mtmx-demo-key\n        \
             header: X-Api-Key\n  - name: mx-out\n    direction: outbound\n    transport: http\n    \
             bind: \"http://${MX_DEST_HOST}/mx-in\"\n",
        );
        assert!(credential_findings(&run_credential_check(&[], &http)).is_empty());
    }

    // ===== structured DiagnosticSite population ===============================================

    /// The full per-deployment pass must attach a structured `site` to each diagnostic: a
    /// channel-scoped finding anchors to its `channels.yaml` mapping key (`NamedEntry`), while
    /// artifact-file findings carry their archive-relative `file`. (BPMN process/node anchors are
    /// exercised end-to-end by the wasm round-trip test over a real archive.)
    #[test]
    fn diagnostics_carry_structured_sites() {
        // Three independent findings, three anchor forms: an unresolvable channel codec
        // (`NamedEntry` in channels.yaml), a reserved built-in codec-name shadow (a schemas/ file),
        // and an unsupported rules/ artifact (a rules/ file).
        let mut dep = deployment_with(&["bad.txt"], &[], &["xml"]);
        dep.channels_yaml = Some(
            "channels:\n  - name: in\n    transport: http\n    bind: \"POST /channels/in\"\n    \
             codec: urn:doesnotexist\n"
                .to_string(),
        );
        let mut out = Vec::new();
        validate_deployment(&dep, &mut out);

        let site_of = |code: &str| {
            out.iter()
                .find(|d| d.code == code)
                .unwrap_or_else(|| panic!("expected a {code} diagnostic in {out:?}"))
                .site
                .clone()
                .unwrap_or_else(|| panic!("{code} carries no site"))
        };

        // at_named — the channel's channels.yaml mapping key.
        let codec = site_of(codes::INBOUND_CODEC_NOT_FOUND);
        assert_eq!(codec.file, "channels.yaml");
        assert_eq!(
            codec.anchor,
            Some(DiagnosticAnchor::NamedEntry {
                name: "in".to_string()
            })
        );

        // at_file — the reserved codec-name shadow points at the schemas/ folder, no finer anchor.
        let reserved = site_of(codes::CONFIG_CODEC_RESERVED_NAME);
        assert_eq!(reserved.file, "schemas/xml");
        assert_eq!(reserved.anchor, None);

        // at_file — the unsupported artifact points at the rules/ file.
        let unsupported = site_of(codes::DEPLOY_ARTIFACT_UNSUPPORTED);
        assert_eq!(unsupported.file, "rules/bad.txt");
        assert_eq!(unsupported.anchor, None);
    }

    // ===== cross-process (collaboration) coverage checks ====================================

    use crate::coverage::{BusinessCorrelation, CoverageFile, CoverageRoute, Hop};
    use crate::scanner::LoadedProcessFile;
    use std::collections::HashMap;
    use std::sync::Arc;
    use sutra_bpmn::model::ProcessModule;
    use sutra_bpmn::qbindings::{
        AckMode, AliasBinding, DataClass, HeaderAttr, NodeBindings, ReplyMode, SendBinding,
        SourceBinding,
    };
    use sutra_executor::deployment::DeploymentId;

    fn cc_sf(id: &str, s: &str, t: &str) -> SequenceFlow {
        SequenceFlow {
            id: id.into(),
            source_ref: s.into(),
            target_ref: t.into(),
            condition: None,
        }
    }
    fn cc_headers(hs: &[(&str, &str)]) -> Vec<HeaderAttr> {
        hs.iter()
            .map(|(n, v)| HeaderAttr {
                name: n.to_string(),
                value: v.to_string(),
            })
            .collect()
    }
    /// A `<q:send>` on `channel` (or a `destination` send when `None`), setting `headers`.
    fn cc_send(channel: Option<&str>, headers: &[(&str, &str)]) -> SendBinding {
        SendBinding {
            mode: ReplyMode::Native,
            destination: channel.is_none().then(|| "external".to_string()),
            channel: channel.map(str::to_string),
            codec: None,
            content_type: None,
            ce_type: None,
            ce_source: None,
            ce_subject: None,
            ce_data_content_type: None,
            auth: None,
            auth_secret_ref: None,
            auth_header: None,
            message_type: None,
            headers: cc_headers(headers),
        }
    }
    fn cc_alias(name: &str, expr: &str) -> AliasBinding {
        AliasBinding {
            name: name.into(),
            expression: expr.into(),
            unique: false,
            on_conflict: None,
            multi: false,
        }
    }
    fn cc_source(channel: &str) -> SourceBinding {
        SourceBinding {
            channel: channel.into(),
            name: "payload".into(),
            ack: AckMode::OnComplete,
            dedup_key: None,
            message_type: None,
            data_class: DataClass::None,
            complex_validators: vec![],
            simple_validators: vec![],
            redactors: vec![],
            message_type_value: None,
            message_type_pattern: None,
            filter_expression: None,
        }
    }

    /// Fixed topology — p1 (sender): `s1 -f1-> send1 -f2-> e1` (send1 carries `p1_send`);
    /// p2 (receiver): `start2 -g1-> e2` (start2 listens on `consume_ch`, carries `p2_aliases`).
    /// Both processes live in ONE module reached by both `processes` keys (the collaboration shape).
    fn corr_dep(
        p1_send: Option<SendBinding>,
        consume_ch: &str,
        p2_aliases: Vec<AliasBinding>,
        coverages: Vec<CoverageFile>,
    ) -> LoadedDeployment {
        let mut p1_bindings: HashMap<String, NodeBindings> = HashMap::new();
        if let Some(send) = p1_send {
            p1_bindings.insert(
                "send1".into(),
                NodeBindings {
                    send: Some(send),
                    ..Default::default()
                },
            );
        }
        let p1 = ProcessDefinition::of(
            "p1",
            None,
            true,
            "1.0",
            vec![
                Node::StartEvent {
                    id: "s1".into(),
                    name: None,
                    channels: vec![],
                    timer: None,
                },
                Node::SendTask {
                    id: "send1".into(),
                    name: None,
                },
                Node::EndEvent {
                    throws: None,
                    id: "e1".into(),
                    name: None,
                },
            ],
            vec![cc_sf("f1", "s1", "send1"), cc_sf("f2", "send1", "e1")],
            p1_bindings,
            vec![],
        )
        .expect("p1 builds");

        let mut p2_bindings: HashMap<String, NodeBindings> = HashMap::new();
        p2_bindings.insert(
            "start2".into(),
            NodeBindings {
                sources: vec![cc_source(consume_ch)],
                aliases: p2_aliases,
                ..Default::default()
            },
        );
        let p2 = ProcessDefinition::of(
            "p2",
            None,
            true,
            "1.0",
            vec![
                Node::StartEvent {
                    id: "start2".into(),
                    name: None,
                    channels: vec![consume_ch.into()],
                    timer: None,
                },
                Node::EndEvent {
                    throws: None,
                    id: "e2".into(),
                    name: None,
                },
            ],
            vec![cc_sf("g1", "start2", "e2")],
            p2_bindings,
            vec![],
        )
        .expect("p2 builds");

        let module = Arc::new(
            ProcessModule::of("urn:sutra:module:cc:1.0.0", vec![], vec![p1, p2])
                .expect("module builds"),
        );
        let mut processes = BTreeMap::new();
        processes.insert("p1".to_string(), Arc::clone(&module));
        processes.insert("p2".to_string(), Arc::clone(&module));
        let mut process_files = BTreeMap::new();
        process_files.insert(
            "combined.bpmn".to_string(),
            LoadedProcessFile {
                path: PathBuf::from("bpmn/combined.bpmn"),
                content: String::new(),
                module: Arc::clone(&module),
            },
        );
        LoadedDeployment {
            id: DeploymentId::of("dep-0000000000000000000000d1").expect("valid id"),
            tenant: "t".into(),
            module: "m".into(),
            version: "1.0.0".into(),
            namespace: "urn:sutra:module:cc:1.0.0".into(),
            processes,
            process_files,
            rules: BTreeMap::new(),
            templates: BTreeMap::new(),
            scripts: BTreeMap::new(),
            redactors: BTreeMap::new(),
            codecs: BTreeMap::new(),
            schema_files: BTreeMap::new(),
            migrations: BTreeMap::new(),
            coverage_files: BTreeMap::new(),
            coverages,
            channels_yaml: None,
            datastores_yaml: None,
            properties: Default::default(),
            binding_dir: PathBuf::new(),
            bundle_codecs: Default::default(),
        }
    }

    fn cc_hop(from: &str, to: &str, key: Option<&str>) -> Hop {
        Hop {
            from_node: from.into(),
            to_node: to.into(),
            key: key.map(str::to_string),
        }
    }
    fn cc_route(path: &str, segs: &[(&str, &[&str])]) -> CoverageRoute {
        let mut segments = BTreeMap::new();
        for (p, fs) in segs {
            segments.insert(p.to_string(), fs.iter().map(|s| s.to_string()).collect());
        }
        CoverageRoute {
            path: path.into(),
            segments,
        }
    }
    /// One coverage file `urn:sutra:coverage:cc:e2e`, one correlation `transfer` (default `key`).
    fn cc_file(key: &str, hops: Vec<Hop>, routes: Vec<CoverageRoute>) -> CoverageFile {
        CoverageFile {
            urn: "urn:sutra:coverage:cc:e2e".into(),
            correlations: vec![BusinessCorrelation {
                id: "transfer".into(),
                key: key.into(),
                links: hops,
                coverages: routes,
            }],
        }
    }
    fn cc_diags(dep: &LoadedDeployment) -> Vec<LintDiagnostic> {
        cc_diags_with(dep, &[])
    }
    /// [`cc_diags`] with explicit channel definitions — exercises the outbound `local://`
    /// send-target resolution in the hop's LINK_UNRESOLVED check.
    fn cc_diags_with(dep: &LoadedDeployment, defs: &[ChannelDefinition]) -> Vec<LintDiagnostic> {
        let mut out = Vec::new();
        check_coverage_correlations(dep, defs, "t/m/1.0.0 (id)", &mut out);
        out
    }
    fn cc_has(diags: &[LintDiagnostic], code: &str) -> bool {
        diags.iter().any(|d| d.code == code)
    }

    /// The all-good baseline: one linked hop `p1:send1 → p2:start2` on channel `chA`, key `txnId`
    /// (payload-sourced), one contiguous route over both processes.
    #[test]
    fn the_requirements_map_is_checked_against_what_is_declared() {
        let with_map = |content: String| {
            let mut dep = positive_dep();
            dep.coverage_files.insert(
                crate::coverage::REQUIREMENTS_MAP_FILE.to_string(),
                crate::LoadedArtifact {
                    path: PathBuf::from("coverage/requirements-map.yaml"),
                    content,
                },
            );
            let mut out = Vec::new();
            check_requirements_map(&dep, "t/m/1.0.0 (id)", &mut out);
            out
        };
        let declared = positive_dep().declared_coverage_urns();
        assert!(!declared.is_empty());

        // A key that matches nothing is an error, naming the key.
        let mapped_all: String = declared
            .iter()
            .map(|urn| format!("  {urn}: {{ weight: 2 }}\n"))
            .collect();
        let out = with_map(format!(
            "routes:\n{mapped_all}  typo-route: {{ weight: 1 }}\n"
        ));
        assert_eq!(out.len(), 1, "{out:?}");
        assert_eq!(out[0].code, codes::CONFIG_COVERAGE_MAPPING_ROUTE_UNKNOWN);
        assert!(out[0].message.contains("typo-route"));

        // A declared path the map omits still counts, and the author hears that it is unmapped.
        let out = with_map("routes: {}\n".to_string());
        assert_eq!(out.len(), declared.len(), "{out:?}");
        assert!(out
            .iter()
            .all(|d| d.code == codes::CONFIG_COVERAGE_MAPPING_ROUTE_UNMAPPED));

        // No map, no findings: a package without one lints as it always has.
        let mut out = Vec::new();
        check_requirements_map(&positive_dep(), "t/m/1.0.0 (id)", &mut out);
        assert!(out.is_empty(), "{out:?}");
    }

    fn positive_dep() -> LoadedDeployment {
        corr_dep(
            Some(cc_send(Some("chA"), &[])),
            "chA",
            vec![cc_alias("txnId", "payload.txnId")],
            vec![cc_file(
                "txnId",
                vec![cc_hop("p1:send1", "p2:start2", None)],
                vec![cc_route("r1", &[("p1", &["f1", "f2"]), ("p2", &["g1"])])],
            )],
        )
    }

    #[test]
    fn cross_process_positive_is_clean() {
        let diags = cc_diags(&positive_dep());
        assert!(
            diags.is_empty(),
            "expected a clean coverage file, got {diags:?}"
        );
    }

    #[test]
    fn hop_resolves_outbound_local_send_target() {
        // Co-deployed collaboration: the emitter sends on the OUTBOUND channel
        // `to-p2` (bind `local://p2-in`); the consumer listens on the internal `p2-in`. The hop
        // link resolves through the in-process indirection — no LINK_UNRESOLVED.
        let dep = corr_dep(
            Some(cc_send(Some("to-p2"), &[])),
            "p2-in",
            vec![cc_alias("txnId", "payload.txnId")],
            vec![cc_file(
                "txnId",
                vec![cc_hop("p1:send1", "p2:start2", None)],
                vec![cc_route("r1", &[("p1", &["f1", "f2"]), ("p2", &["g1"])])],
            )],
        );
        let defs = channels_of(
            "channels:\n  - name: p2-in\n    transport: local\n  - name: to-p2\n    \
             direction: outbound\n    transport: local\n    bind: local://p2-in\n",
        );
        assert!(
            cc_diags_with(&dep, &defs).is_empty(),
            "outbound local:// send-target should resolve: {:?}",
            cc_diags_with(&dep, &defs)
        );
        // WITHOUT the channel defs, the bare `to-p2` cannot resolve to `p2-in` → LINK_UNRESOLVED
        // (guards that the clean verdict above comes from the resolution, not a skipped check).
        assert!(cc_has(
            &cc_diags_with(&dep, &[]),
            codes::CONFIG_CORRELATION_LINK_UNRESOLVED
        ));
    }

    #[test]
    fn segment_unknown_process_flags_process_unknown() {
        // A route segment names an undeclared process (p9).
        let dep = corr_dep(
            Some(cc_send(Some("chA"), &[])),
            "chA",
            vec![cc_alias("txnId", "payload.txnId")],
            vec![cc_file(
                "txnId",
                vec![cc_hop("p1:send1", "p2:start2", None)],
                vec![cc_route("r1", &[("p1", &["f1", "f2"]), ("p9", &["z1"])])],
            )],
        );
        assert!(cc_has(
            &cc_diags(&dep),
            codes::CONFIG_CORRELATION_PROCESS_UNKNOWN
        ));
    }

    #[test]
    fn hop_unknown_process_flags_process_unknown_only() {
        // A hop endpoint names an undeclared process — PROCESS_UNKNOWN, and the hop returns early
        // so it emits no LINK/KEY noise.
        let dep = corr_dep(
            Some(cc_send(Some("chA"), &[])),
            "chA",
            vec![cc_alias("txnId", "payload.txnId")],
            vec![cc_file(
                "txnId",
                vec![cc_hop("p1:send1", "p9:start2", None)],
                vec![cc_route("r1", &[("p1", &["f1", "f2"]), ("p2", &["g1"])])],
            )],
        );
        let diags = cc_diags(&dep);
        assert!(cc_has(&diags, codes::CONFIG_CORRELATION_PROCESS_UNKNOWN));
        assert!(!cc_has(&diags, codes::CONFIG_CORRELATION_LINK_UNRESOLVED));
        assert!(!cc_has(&diags, codes::CONFIG_CORRELATION_KEY_RESOLVABLE));
    }

    #[test]
    fn segment_unknown_flow_flags_flow_unknown() {
        let dep = corr_dep(
            Some(cc_send(Some("chA"), &[])),
            "chA",
            vec![cc_alias("txnId", "payload.txnId")],
            vec![cc_file(
                "txnId",
                vec![cc_hop("p1:send1", "p2:start2", None)],
                vec![cc_route("r1", &[("p1", &["f1", "f9"]), ("p2", &["g1"])])],
            )],
        );
        assert!(cc_has(
            &cc_diags(&dep),
            codes::CONFIG_CORRELATION_FLOW_UNKNOWN
        ));
    }

    #[test]
    fn segment_non_contiguous_flags_flow_unknown() {
        // [f2, f1] — f2 ends at e1 but f1 starts at s1: not contiguous (reused relation).
        let dep = corr_dep(
            Some(cc_send(Some("chA"), &[])),
            "chA",
            vec![cc_alias("txnId", "payload.txnId")],
            vec![cc_file(
                "txnId",
                vec![cc_hop("p1:send1", "p2:start2", None)],
                vec![cc_route("r1", &[("p1", &["f2", "f1"]), ("p2", &["g1"])])],
            )],
        );
        assert!(cc_has(
            &cc_diags(&dep),
            codes::CONFIG_CORRELATION_FLOW_UNKNOWN
        ));
    }

    #[test]
    fn hop_channel_mismatch_flags_link_unresolved() {
        // Emit on chB, consumer listens on chA — no channel link.
        let dep = corr_dep(
            Some(cc_send(Some("chB"), &[])),
            "chA",
            vec![cc_alias("txnId", "payload.txnId")],
            vec![cc_file(
                "txnId",
                vec![cc_hop("p1:send1", "p2:start2", None)],
                vec![cc_route("r1", &[("p1", &["f1", "f2"]), ("p2", &["g1"])])],
            )],
        );
        assert!(cc_has(
            &cc_diags(&dep),
            codes::CONFIG_CORRELATION_LINK_UNRESOLVED
        ));
    }

    #[test]
    fn hop_from_non_emitter_flags_link_unresolved() {
        // The hop's from-node is the start event `s1`, which emits nothing.
        let dep = corr_dep(
            Some(cc_send(Some("chA"), &[])),
            "chA",
            vec![cc_alias("txnId", "payload.txnId")],
            vec![cc_file(
                "txnId",
                vec![cc_hop("p1:s1", "p2:start2", None)],
                vec![cc_route("r1", &[("p1", &["f1", "f2"]), ("p2", &["g1"])])],
            )],
        );
        assert!(cc_has(
            &cc_diags(&dep),
            codes::CONFIG_CORRELATION_LINK_UNRESOLVED
        ));
    }

    #[test]
    fn hop_key_missing_consumer_alias_flags_key_resolvable() {
        // The consumer has NO <q:alias>, so it cannot read the correlation key.
        let dep = corr_dep(
            Some(cc_send(Some("chA"), &[])),
            "chA",
            vec![],
            vec![cc_file(
                "txnId",
                vec![cc_hop("p1:send1", "p2:start2", None)],
                vec![cc_route("r1", &[("p1", &["f1", "f2"]), ("p2", &["g1"])])],
            )],
        );
        assert!(cc_has(
            &cc_diags(&dep),
            codes::CONFIG_CORRELATION_KEY_RESOLVABLE
        ));
    }

    #[test]
    fn hop_header_key_resolves_when_emitter_sets_header() {
        // Consumer alias reads `header.msgId`; the emitter's <q:send> sets that header → clean.
        let dep = corr_dep(
            Some(cc_send(Some("chA"), &[("msgId", "payload.txnId")])),
            "chA",
            vec![cc_alias("txnId", "header.msgId")],
            vec![cc_file(
                "txnId",
                vec![cc_hop("p1:send1", "p2:start2", None)],
                vec![cc_route("r1", &[("p1", &["f1", "f2"]), ("p2", &["g1"])])],
            )],
        );
        assert!(!cc_has(
            &cc_diags(&dep),
            codes::CONFIG_CORRELATION_KEY_RESOLVABLE
        ));
    }

    #[test]
    fn hop_header_key_flags_when_emitter_omits_header() {
        // Consumer alias reads `header.msgId`, but the emitter sets no header carrying it.
        let dep = corr_dep(
            Some(cc_send(Some("chA"), &[])),
            "chA",
            vec![cc_alias("txnId", "header.msgId")],
            vec![cc_file(
                "txnId",
                vec![cc_hop("p1:send1", "p2:start2", None)],
                vec![cc_route("r1", &[("p1", &["f1", "f2"]), ("p2", &["g1"])])],
            )],
        );
        assert!(cc_has(
            &cc_diags(&dep),
            codes::CONFIG_CORRELATION_KEY_RESOLVABLE
        ));
    }

    #[test]
    fn duplicate_route_path_flags_path_id_duplicate() {
        let dep = corr_dep(
            Some(cc_send(Some("chA"), &[])),
            "chA",
            vec![cc_alias("txnId", "payload.txnId")],
            vec![cc_file(
                "txnId",
                vec![cc_hop("p1:send1", "p2:start2", None)],
                vec![
                    cc_route("r1", &[("p1", &["f1", "f2"]), ("p2", &["g1"])]),
                    cc_route("r1", &[("p1", &["f1", "f2"]), ("p2", &["g1"])]),
                ],
            )],
        );
        assert!(cc_has(
            &cc_diags(&dep),
            codes::CONFIG_CORRELATION_PATH_ID_DUPLICATE
        ));
    }

    #[test]
    fn cross_process_routes_reuse_store_missing_check() {
        // COVERAGE_STORE_REQUIRED is deliberately NOT a distinct code — the routes
        // desugar-inject `coverage_paths`, so the existing STORE_MISSING check fires for them.
        let mut dep = positive_dep();
        dep.inject_coverage_paths();
        assert!(
            !dep.processes["p1"]
                .process("p1")
                .unwrap()
                .coverage_paths
                .is_empty(),
            "the route must have injected a coverage_path onto p1"
        );

        let mut out = Vec::new();
        check_coverage_store(&dep, &[], "t/m/1.0.0 (id)", &mut out);
        assert!(
            cc_has(&out, codes::CONFIG_COVERAGE_STORE_MISSING),
            "cross-process routes must trip the reused STORE_MISSING check with no coverage store"
        );

        // With a `coverage` store declared, it does not fire.
        let store = StoreDefinition {
            name: "coverage".into(),
            store_type: "sql".into(),
            properties: BTreeMap::new(),
            structure: None,
        };
        let mut out2 = Vec::new();
        check_coverage_store(
            &dep,
            std::slice::from_ref(&store),
            "t/m/1.0.0 (id)",
            &mut out2,
        );
        assert!(!cc_has(&out2, codes::CONFIG_COVERAGE_STORE_MISSING));
    }

    #[test]
    fn coverage_diagnostics_carry_structured_sites() {
        // FLOW_UNKNOWN anchors at the (known) process; the BPMN post-pass resolves its file.
        let dep = corr_dep(
            Some(cc_send(Some("chA"), &[])),
            "chA",
            vec![cc_alias("txnId", "payload.txnId")],
            vec![cc_file(
                "txnId",
                vec![cc_hop("p1:send1", "p2:start2", None)],
                vec![cc_route("r1", &[("p1", &["f1", "f9"]), ("p2", &["g1"])])],
            )],
        );
        let mut out = cc_diags(&dep);
        attach_bpmn_files(&dep, &mut out);
        let flow = out
            .iter()
            .find(|d| d.code == codes::CONFIG_CORRELATION_FLOW_UNKNOWN)
            .expect("a FLOW_UNKNOWN diagnostic")
            .site
            .clone()
            .expect("carries a site");
        assert_eq!(flow.file, "bpmn/combined.bpmn");
        assert_eq!(
            flow.anchor,
            Some(DiagnosticAnchor::BpmnProcess {
                process: "p1".into()
            })
        );

        // PROCESS_UNKNOWN anchors at the coverage file URN + correlation id (at_named).
        let dep2 = corr_dep(
            Some(cc_send(Some("chA"), &[])),
            "chA",
            vec![cc_alias("txnId", "payload.txnId")],
            vec![cc_file(
                "txnId",
                vec![cc_hop("p1:send1", "p9:start2", None)],
                vec![cc_route("r1", &[("p1", &["f1", "f2"]), ("p2", &["g1"])])],
            )],
        );
        let proc = cc_diags(&dep2)
            .iter()
            .find(|d| d.code == codes::CONFIG_CORRELATION_PROCESS_UNKNOWN)
            .expect("a PROCESS_UNKNOWN diagnostic")
            .site
            .clone()
            .expect("carries a site");
        assert_eq!(proc.file, "urn:sutra:coverage:cc:e2e");
        assert_eq!(
            proc.anchor,
            Some(DiagnosticAnchor::NamedEntry {
                name: "transfer".into()
            })
        );
    }
}
