//! BPMN 2.0 model + loader — the engine-internal process model and the loader that
//! parses the BPMN 2.0 subset the engine supports.
//!
//! Scope: the engine-internal process model ([`model`] — the `Node` variants,
//! [`model::ProcessDefinition`], [`model::SequenceFlow`], [`qbindings`], coverage paths) and
//! the [`loader::BpmnModelLoader`] that parses BPMN 2.0 XML plus the `q:` extension namespace
//! (`q:source`, `q:validators`, `q:onValidation`, `q:alias`, `q:dispatch`, `q:case`,
//! `q:reply`, `q:send`, `q:audit`, `q:param`, `q:variable`, `q:store`, `q:coverage`).
//!
//! Security posture matches the hardened XML load: quick-xml never resolves DTDs or external
//! entities, and a `<!DOCTYPE>` declaration is rejected outright (see [`xml`]).
#![forbid(unsafe_code)]

pub mod audit_plan;
pub mod audit_points;
pub mod audit_source;
pub mod codes;
pub mod duration;
pub mod error;
pub mod loader;
pub mod model;
pub mod qbindings;
pub mod timer;
mod xml;

/// The canonical mask substituted for an `@sensitive`-declared variable's value wherever a
/// value would otherwise surface (audit payloads, the inspect projection, logs).
/// Single source so every redaction layer masks identically.
pub const REDACTED_PLACEHOLDER: &str = "***REDACTED***";

/// Suffix of the variable the intake redactor chain writes alongside a source's raw payload:
/// `<source.name>.redacted` holds the DLP-masked projection every observability surface shows
/// IN PLACE OF the raw `<source.name>`. Single source so intake (which writes it) and the read
/// sites (audit snapshot, inspect projection — which prefer it) agree on the name.
pub const REDACTION_COMPANION_SUFFIX: &str = ".redacted";

/// Suffix of the list written beside a `.redacted` companion: `<name>.redactions` says which
/// places the projection masks and why. It holds paths and reason codes, never a value.
pub const REDACTION_LIST_SUFFIX: &str = ".redactions";

/// Whether `name` is a variable the engine keeps about another one (a masked projection or its
/// list). Every surface that lists variables skips these.
pub fn is_companion_name(name: &str) -> bool {
    name.ends_with(REDACTION_COMPANION_SUFFIX) || name.ends_with(REDACTION_LIST_SUFFIX)
}

pub use audit_plan::{AuditPlan, ElementAuditDisposition};
pub use audit_points::{audit_point_rule, audit_point_rules_json, is_audit_point, AuditPointRule};
pub use audit_source::{
    audit_edit_sites, scan_audit_sources, ProcessAuditEdits, ProcessAuditSource,
};
pub use error::{ClearText, SutraError};
pub use loader::BpmnModelLoader;
pub use model::{
    AuditDestinations, BpmnDataSpelling, BpmnImport, CoveragePath, DataMapping, DeclaredVariable,
    EndThrow, FieldType, Node, PredicateAlways, PredicateUnavailable, ProcessAudit,
    ProcessDefinition, ProcessModule, SequenceFlow, ShadowedBpmnVariable, SourcePredicate,
    StoreAggregateFunction, StoreQuery, StoreQueryAggregate, StoreQueryMode, TimerExpressionSite,
    DEFAULT_LOOP_ITEM_VARIABLE, LOOP_COUNTER_VARIABLE, STORE_QUERY_DEFAULT_LIMIT,
    STORE_QUERY_MAX_LIMIT,
};
pub use timer::{
    TimerCycleSpec, TimerDefinition, TimerExpressionForm, TimerSpecRejection, TimerTextClass,
};
