//! The audit report of a package: for each process, its audit plan (which element records
//! what, and why), and the findings about its audit declarations. I/O-free, like the rest of
//! this crate: the caller hands in the BPMN texts, the manifest's `audit` block and the
//! package's redactor templates.

use std::collections::{BTreeMap, BTreeSet};

use sutra_bpmn::model::ProcessDefinition;
use sutra_bpmn::qbindings::AuditCapture;
use sutra_bpmn::{AuditPlan, BpmnModelLoader, ElementAuditDisposition};
use sutra_executor::audit_correlation::expression_reads;
use sutra_executor::{archive_key, logical_urn, DeploymentId};
use sutra_loader::lint::{audit_point_sites, redactor_sites, AuditPointSite};
use sutra_loader::ManifestAudit;
use sutra_redactor_spi::{RedactionClass, RedactorRegistry};
use sutra_redactor_template::HbsContentRedactor;

/// A process declares no `<q:audit>`, so it is not audited (info).
pub const LINT_AUDIT_NOT_DECLARED: &str = "SUTRA.LINT.AUDIT.NOT_DECLARED";
/// A process's only `<q:audit>` carries just `version`, which now also turns audit on (warning).
pub const LINT_AUDIT_VERSION_PIN_AUDITS: &str = "SUTRA.LINT.AUDIT.VERSION_PIN_AUDITS";
/// A process captures payloads (or media references), or records an audit point with a `message`
/// field, into the JSONL file store, whose append-only files cannot be redacted later (warning).
pub const LINT_AUDIT_PAYLOAD_IN_FILE_STORE: &str = "SUTRA.LINT.AUDIT.PAYLOAD_IN_FILE_STORE";
/// A `<q:audit>` carries the removed `sink` / `target` (error; the BPMN does not load).
pub const LINT_AUDIT_SINK_REMOVED: &str = "SUTRA.LINT.AUDIT.SINK_REMOVED";

/// A process captures payloads: the classes and paths its redactors declare, which its records
/// will have masked (info).
pub const LINT_AUDIT_MASKED: &str = "SUTRA.LINT.AUDIT.MASKED";

/// A node declares an audit point that is never recorded (warning).
pub const LINT_AUDIT_POINT_NOT_RECORDED: &str = "SUTRA.LINT.AUDIT.POINT_NOT_RECORDED";
/// An audit point's key or field reads a `sensitive` variable, so every record shows it masked
/// (warning).
pub const LINT_AUDIT_POINT_MASKED: &str = "SUTRA.LINT.AUDIT.POINT_MASKED";

/// The field name under which an audit point holds message text.
const MESSAGE_FIELD: &str = "message";

/// How serious an audit finding is.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AuditFindingSeverity {
    Info,
    Warning,
    Error,
}

impl AuditFindingSeverity {
    pub fn as_str(self) -> &'static str {
        match self {
            AuditFindingSeverity::Info => "info",
            AuditFindingSeverity::Warning => "warning",
            AuditFindingSeverity::Error => "error",
        }
    }
}

/// One finding about a package's audit declarations.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AuditFinding {
    pub severity: AuditFindingSeverity,
    pub code: &'static str,
    pub message: String,
    /// The BPMN file (package-relative) the finding is about.
    pub file: String,
    pub process_id: Option<String>,
}

impl AuditFinding {
    pub fn to_json(&self) -> serde_json::Value {
        serde_json::json!({
            "severity": self.severity.as_str(),
            "code": self.code,
            "message": self.message,
            "file": self.file,
            "processId": self.process_id,
        })
    }
}

/// One process's plan, with the file it comes from and the destination its manifest names.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProcessAuditReport {
    pub file: String,
    pub plan: AuditPlan,
    /// The store the manifest routes it to (`audit.sinks`, then `audit.sink`), if any. The
    /// engine may still default it at deploy.
    pub sink: Option<String>,
}

/// The audit report of a package.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct AuditReport {
    pub processes: Vec<ProcessAuditReport>,
    pub findings: Vec<AuditFinding>,
}

impl AuditReport {
    pub fn has_errors(&self) -> bool {
        self.findings
            .iter()
            .any(|f| f.severity == AuditFindingSeverity::Error)
    }
}

/// Build the audit report of the BPMN files `bpmn` (package-relative path → XML text) under
/// the manifest's `audit` block. `templates` are the package's redactor templates
/// (package-relative path, `redactors/….hbs` → text).
pub fn audit_report(
    bpmn: &BTreeMap<String, String>,
    manifest: Option<&ManifestAudit>,
    templates: &BTreeMap<String, String>,
) -> AuditReport {
    let mut report = AuditReport::default();
    let redactors = redactor_registry(templates);
    let destinations = manifest
        .map(ManifestAudit::destinations)
        .unwrap_or_default();
    for (file, xml) in bpmn {
        let sources = sutra_bpmn::scan_audit_sources(xml.as_bytes()).unwrap_or_default();
        let mut removed = false;
        for source in &sources {
            for (host, attr, value) in &source.removed_attributes {
                removed = true;
                report.findings.push(AuditFinding {
                    severity: AuditFindingSeverity::Error,
                    code: LINT_AUDIT_SINK_REMOVED,
                    message: format!(
                        "'{host}': q:audit {attr}=\"{value}\" was removed in 0.9; where audit is \
                         stored is set in the package manifest. Run `sutra lint --fix audit`"
                    ),
                    file: file.clone(),
                    process_id: Some(source.process_id.clone()),
                });
            }
            if source.is_version_only() {
                report.findings.push(AuditFinding {
                    severity: AuditFindingSeverity::Warning,
                    code: LINT_AUDIT_VERSION_PIN_AUDITS,
                    message: format!(
                        "process '{}': use `versionTag`; this tag now also turns audit on",
                        source.process_id
                    ),
                    file: file.clone(),
                    process_id: Some(source.process_id.clone()),
                });
            }
        }
        if removed {
            // The loader refuses the document; there is no plan to show until it is fixed.
            continue;
        }
        let Ok(module) = BpmnModelLoader::new().load(xml.as_bytes()) else {
            // A document that does not load is the ordinary lint's to report.
            continue;
        };
        for process in module.processes() {
            let plan = process.audit_plan().clone();
            let sink = destinations
                .per_process
                .get(&process.id)
                .or(destinations.default.as_ref())
                .cloned();
            let points = audit_point_sites(process);
            let records_message_text = points.iter().any(|site| {
                is_recorded(&plan, &site.node)
                    && site.point.fields.iter().any(|f| f.name == MESSAGE_FIELD)
            });
            for site in &points {
                report.findings.extend(point_findings(file, &plan, site));
            }
            match plan.declared {
                None => report.findings.push(AuditFinding {
                    severity: AuditFindingSeverity::Info,
                    code: LINT_AUDIT_NOT_DECLARED,
                    message: format!(
                        "process '{}' declares no <q:audit>: not audited (add <q:audit/> or run \
                         `sutra lint --fix audit`)",
                        process.id
                    ),
                    file: file.clone(),
                    process_id: Some(process.id.clone()),
                }),
                Some((_, capture))
                    if matches!(capture, AuditCapture::Payload | AuditCapture::Media)
                        && sink.as_deref() == Some("jsonl") =>
                {
                    report.findings.push(AuditFinding {
                        severity: AuditFindingSeverity::Warning,
                        code: LINT_AUDIT_PAYLOAD_IN_FILE_STORE,
                        message: format!(
                            "process '{}' captures {} into the jsonl file store: payloads in the \
                             file store cannot be redacted later",
                            process.id,
                            capture.as_str()
                        ),
                        file: file.clone(),
                        process_id: Some(process.id.clone()),
                    })
                }
                Some(_) if records_message_text && sink.as_deref() == Some("jsonl") => {
                    report.findings.push(AuditFinding {
                        severity: AuditFindingSeverity::Warning,
                        code: LINT_AUDIT_PAYLOAD_IN_FILE_STORE,
                        message: format!(
                            "process '{}' records message text at an audit point into the jsonl \
                             file store: payloads in the file store cannot be redacted later",
                            process.id
                        ),
                        file: file.clone(),
                        process_id: Some(process.id.clone()),
                    })
                }
                Some(_) => {}
            }
            if matches!(
                plan.declared,
                Some((_, AuditCapture::Payload | AuditCapture::Media))
            ) {
                report.findings.push(AuditFinding {
                    severity: AuditFindingSeverity::Info,
                    code: LINT_AUDIT_MASKED,
                    message: masked_message(process, &redactors),
                    file: file.clone(),
                    process_id: Some(process.id.clone()),
                });
            }
            report.processes.push(ProcessAuditReport {
                file: file.clone(),
                plan,
                sink,
            });
        }
    }
    report
}

/// Whether `plan` records the audit point declared on `node`.
fn is_recorded(plan: &AuditPlan, node: &str) -> bool {
    matches!(
        plan.disposition(node),
        Some(ElementAuditDisposition::Explicit { .. })
    )
}

/// The findings about one declared audit point.
fn point_findings(file: &str, plan: &AuditPlan, site: &AuditPointSite) -> Vec<AuditFinding> {
    let warning = |code, message| AuditFinding {
        severity: AuditFindingSeverity::Warning,
        code,
        message,
        file: file.to_string(),
        process_id: Some(plan.process_id.clone()),
    };
    let subject = format!(
        "process '{}' node '{}' audit point '{}'",
        plan.process_id, site.node, site.point.name
    );
    let mut findings = Vec::new();
    if !is_recorded(plan, &site.node) {
        let why = match plan.disposition(&site.node) {
            Some(ElementAuditDisposition::OptedOut) => "node q:audit capture=none",
            Some(ElementAuditDisposition::NotAudited { reason }) => reason,
            _ => "not audited",
        };
        findings.push(warning(
            LINT_AUDIT_POINT_NOT_RECORDED,
            format!("{subject} is never recorded: {why}"),
        ));
    }
    let key = site.point.key.iter().map(|k| ("key".to_string(), k));
    let fields = site
        .point
        .fields
        .iter()
        .map(|f| (format!("field '{}'", f.name), &f.expression));
    for (part, expression) in key.chain(fields) {
        for variable in &site.sensitive_variables {
            if expression_reads(expression, variable) {
                findings.push(warning(
                    LINT_AUDIT_POINT_MASKED,
                    format!(
                        "{subject} {part} reads sensitive variable '{variable}': every record \
                         shows it masked"
                    ),
                ));
            }
        }
    }
    findings
}

/// The linked redactors and the package's templates, keyed as a deployment keys them. A template
/// that does not compile is left out: the ordinary lint reports it.
fn redactor_registry(templates: &BTreeMap<String, String>) -> RedactorRegistry {
    let mut registry = RedactorRegistry::with_builtins();
    for (path, text) in templates {
        let local = path.strip_prefix("redactors/").unwrap_or(path);
        let Some(stem) = local.strip_suffix(".hbs") else {
            continue;
        };
        if let Ok(redactor) = HbsContentRedactor::new(text) {
            let logical = logical_urn("redactor", &stem.replace('/', ":"));
            registry.register_under(
                &archive_key(&logical, &DeploymentId::unresolved()),
                redactor,
            );
        }
    }
    registry
}

/// What the records of `process` will have masked by its `<q:redactors>`, each variable and
/// redactor once.
fn masked_message(process: &ProcessDefinition, redactors: &RedactorRegistry) -> String {
    let mut masked = BTreeSet::new();
    for site in redactor_sites(process) {
        for reference in &site.references {
            let declared = match redactors.resolve(reference, &DeploymentId::unresolved()) {
                Some(redactor) => describe(&redactor.classes()),
                None => "not in this binary or package".to_string(),
            };
            masked.insert(format!("'{}' by {reference} ({declared})", site.variable));
        }
    }
    if masked.is_empty() {
        return format!(
            "process '{}' captures payloads and has no <q:redactors>",
            process.id
        );
    }
    let masked: Vec<String> = masked.into_iter().collect();
    format!(
        "process '{}' captures payloads; its records have masked: {}",
        process.id,
        masked.join("; ")
    )
}

/// Each class as `CODE: paths`.
fn describe(classes: &[RedactionClass]) -> String {
    if classes.is_empty() {
        return "declares no class".to_string();
    }
    classes
        .iter()
        .map(|class| {
            let paths = if class.paths.is_empty() {
                "found by content".to_string()
            } else {
                class.paths.join(", ")
            };
            format!("{}: {paths}", class.code)
        })
        .collect::<Vec<_>>()
        .join(" | ")
}
