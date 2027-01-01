//! Execution lifecycle listeners — the `ProcessExecutionListener` contract (the
//! sync-relevant callbacks). Listeners MUST NOT mutate execution state; the executor
//! protects itself by catching any panic a listener raises and dropping it (listener
//! panics are swallowed, never propagated).

use std::collections::{BTreeMap, HashMap};

use sutra_bpmn::qbindings::ReplyMode;
use sutra_bpmn::{ClearText, SutraError};
use sutra_feel::value::FeelValue;

use crate::audit_point::AuditPointRecord;
use crate::deployment::DeploymentId;

/// Masked because the variable, or one a correlation key's expression reads, is declared
/// sensitive.
pub const REDACT_SENSITIVE_VARIABLE: &str = "SUTRA.REDACT.SENSITIVE_VARIABLE";
/// The named redactor failed, so the whole value is masked.
pub const REDACT_FAILED: &str = "SUTRA.REDACT.FAILED";
/// `event` and `header`, masked because the source masks its payload.
pub const REDACT_INBOUND_MESSAGE: &str = "SUTRA.REDACT.INBOUND_MESSAGE";
/// The body and headers of `sent`.
pub const REDACT_SENT_MESSAGE: &str = "SUTRA.REDACT.SENT_MESSAGE";
/// A field a transport named as sensitive.
pub const REDACT_TRANSPORT_FIELD: &str = "SUTRA.REDACT.TRANSPORT_FIELD";
/// A protected value in a failure's text.
pub const REDACT_FAILURE_TEXT: &str = "SUTRA.REDACT.FAILURE_TEXT";
/// A text or value in a validation result.
pub const REDACT_VALIDATION_RESULT: &str = "SUTRA.REDACT.VALIDATION_RESULT";
/// A correlation alias that copies a protected value.
pub const REDACT_ALIAS_VALUE: &str = "SUTRA.REDACT.ALIAS_VALUE";
/// A message attribute that holds a protected value.
pub const REDACT_MESSAGE_ATTRIBUTE: &str = "SUTRA.REDACT.MESSAGE_ATTRIBUTE";
/// A projection stored without a list of what it masks.
pub const REDACT_UNATTRIBUTED: &str = "SUTRA.REDACT.UNATTRIBUTED";
/// The last entry of a list that was cut to its bound.
pub const REDACT_LIST_TRUNCATED: &str = "SUTRA.REDACT.LIST_TRUNCATED";

/// The most entries a record's list holds, and the most bytes it takes written as JSON.
const MASKED_LIST_MAX_ENTRIES: usize = 100;
const MASKED_LIST_MAX_BYTES: usize = 16 * 1024;

/// Which part of a record a masked item belongs to.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MaskedPart {
    Payload,
    Correlation,
    Diagnostic,
    /// The key or a field of a named audit point.
    Point,
}

/// One entry of a record's list of what was masked. It names places and reasons, never a value.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MaskedItem {
    /// `None` only on the entry that says the list was cut.
    pub part: Option<MaskedPart>,
    /// The variable or correlation key.
    pub name: Option<String>,
    /// Where inside it, when the mask covers less than the whole.
    pub path: Option<String>,
    /// Why.
    pub code: String,
    /// The redactor that located it.
    pub redactor: Option<String>,
    /// The redactor declares classes and this code is not among them.
    pub undeclared: bool,
    /// How many spans the entry stands for, when more than one.
    pub count: Option<u64>,
    /// How many entries the list left out, on its last entry.
    pub omitted: Option<u64>,
}

impl MaskedItem {
    pub fn new(part: MaskedPart, code: &str) -> MaskedItem {
        MaskedItem {
            part: Some(part),
            name: None,
            path: None,
            code: code.to_string(),
            redactor: None,
            undeclared: false,
            count: None,
            omitted: None,
        }
    }
}

impl MaskedPart {
    fn as_str(self) -> &'static str {
        match self {
            MaskedPart::Payload => "payload",
            MaskedPart::Correlation => "correlation",
            MaskedPart::Diagnostic => "diagnostic",
            MaskedPart::Point => "point",
        }
    }
}

impl MaskedItem {
    /// The entry as every store writes it: a member with nothing to say is left out.
    pub fn to_json(&self) -> serde_json::Value {
        let mut out = serde_json::Map::new();
        let mut put = |key: &str, value: serde_json::Value| {
            out.insert(key.to_string(), value);
        };
        if let Some(part) = self.part {
            put("in", part.as_str().into());
        }
        if let Some(name) = &self.name {
            put("name", name.as_str().into());
        }
        if let Some(path) = &self.path {
            put("path", path.as_str().into());
        }
        put("code", self.code.as_str().into());
        if let Some(redactor) = &self.redactor {
            put("redactor", redactor.as_str().into());
        }
        if self.undeclared {
            put("undeclared", true.into());
        }
        if let Some(count) = self.count {
            put("count", count.into());
        }
        if let Some(omitted) = self.omitted {
            put("omitted", omitted.into());
        }
        serde_json::Value::Object(out)
    }

    /// Read back what [`Self::to_json`] wrote; `None` for anything else.
    pub fn from_json(value: &serde_json::Value) -> Option<MaskedItem> {
        let object = value.as_object()?;
        let text = |key: &str| object.get(key).and_then(|v| v.as_str()).map(str::to_string);
        let number = |key: &str| object.get(key).and_then(serde_json::Value::as_u64);
        let part = match text("in").as_deref() {
            None => None,
            Some("payload") => Some(MaskedPart::Payload),
            Some("correlation") => Some(MaskedPart::Correlation),
            Some("diagnostic") => Some(MaskedPart::Diagnostic),
            Some("point") => Some(MaskedPart::Point),
            Some(_) => return None,
        };
        Some(MaskedItem {
            part,
            name: text("name"),
            path: text("path"),
            code: text("code")?,
            redactor: text("redactor"),
            undeclared: object
                .get("undeclared")
                .and_then(serde_json::Value::as_bool)
                .unwrap_or(false),
            count: number("count"),
            omitted: number("omitted"),
        })
    }
}

/// The list as the JSON array every store writes.
pub fn masked_list_to_json(items: &[MaskedItem]) -> serde_json::Value {
    serde_json::Value::Array(items.iter().map(MaskedItem::to_json).collect())
}

/// Read back what [`masked_list_to_json`] wrote. An entry that is not one is passed over.
pub fn masked_list_from_json(entries: &[serde_json::Value]) -> Vec<MaskedItem> {
    entries.iter().filter_map(MaskedItem::from_json).collect()
}

/// One masked span of a variable, without its value.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub struct MaskedSpan {
    /// JSON pointer into the variable; empty for the whole of it.
    pub path: String,
    pub code: String,
    pub redactor: Option<String>,
    pub undeclared: bool,
}

/// `spans` as the value of a `<name>.redactions` variable.
pub fn redaction_list(spans: &[MaskedSpan]) -> FeelValue {
    let text = |s: &str| FeelValue::String(s.to_string());
    FeelValue::List(
        spans
            .iter()
            .map(|span| {
                let mut entry = BTreeMap::from([
                    ("path".to_string(), text(&span.path)),
                    ("code".to_string(), text(&span.code)),
                ]);
                if let Some(redactor) = &span.redactor {
                    entry.insert("redactor".to_string(), text(redactor));
                }
                if span.undeclared {
                    entry.insert("undeclared".to_string(), FeelValue::Boolean(true));
                }
                FeelValue::Map(entry)
            })
            .collect(),
    )
}

/// An entry of a `<name>.redactions` variable that names no place inside the variable.
pub fn redaction_entry(code: &str) -> FeelValue {
    FeelValue::Map(BTreeMap::from([(
        "code".to_string(),
        FeelValue::String(code.to_string()),
    )]))
}

/// The record's entries for the variable `name`, from the value of its `<name>.redactions`.
pub(crate) fn masked_items_of_list(
    part: MaskedPart,
    name: &str,
    list: &FeelValue,
) -> Vec<MaskedItem> {
    let FeelValue::List(entries) = list else {
        return vec![named_item(part, name, REDACT_UNATTRIBUTED)];
    };
    entries
        .iter()
        .filter_map(|entry| {
            let FeelValue::Map(entry) = entry else {
                return None;
            };
            let text = |key: &str| match entry.get(key) {
                Some(FeelValue::String(s)) => Some(s.clone()),
                _ => None,
            };
            let mut item = named_item(part, name, &text("code")?);
            item.path = text("path");
            item.redactor = text("redactor");
            item.undeclared = entry.get("undeclared") == Some(&FeelValue::Boolean(true));
            Some(item)
        })
        .collect()
}

pub(crate) fn named_item(part: MaskedPart, name: &str, code: &str) -> MaskedItem {
    let mut item = MaskedItem::new(part, code);
    item.name = Some(name.to_string());
    item
}

/// `items` as a record carries them: spans that differ only in list positions become one entry
/// with `*` and a count, and the list is cut to its bound, its last entry saying how many entries
/// it left out.
pub fn bounded_masked_list(items: Vec<MaskedItem>) -> Vec<MaskedItem> {
    let mut grouped: Vec<MaskedItem> = Vec::with_capacity(items.len());
    let mut at: HashMap<String, usize> = HashMap::new();
    for mut item in items {
        if let Some(path) = &item.path {
            item.path = Some(without_positions(path));
        }
        let key = item.to_json().to_string();
        match at.get(&key) {
            Some(&index) => {
                let first: &mut MaskedItem = &mut grouped[index];
                if first.path.as_deref().is_some_and(|p| p.contains('*')) {
                    first.count = Some(first.count.unwrap_or(1) + 1);
                }
            }
            None => {
                at.insert(key, grouped.len());
                grouped.push(item);
            }
        }
    }
    let total = grouped.len();
    // The brackets, and one separator for each entry.
    let mut bytes = 2;
    let fitting = grouped
        .iter()
        .take(MASKED_LIST_MAX_ENTRIES)
        .take_while(|item| {
            bytes += item.to_json().to_string().len() + 1;
            bytes <= MASKED_LIST_MAX_BYTES
        })
        .count();
    if fitting == total {
        return grouped;
    }
    // Room for the entry that says what was left out.
    let mut marker = MaskedItem {
        part: None,
        ..MaskedItem::new(MaskedPart::Payload, REDACT_LIST_TRUNCATED)
    };
    let mut kept = fitting.min(MASKED_LIST_MAX_ENTRIES - 1);
    loop {
        marker.omitted = Some((total - kept) as u64);
        let mut list: Vec<MaskedItem> = grouped[..kept].to_vec();
        list.push(marker.clone());
        if kept == 0 || masked_list_to_json(&list).to_string().len() <= MASKED_LIST_MAX_BYTES {
            return list;
        }
        kept -= 1;
    }
}

fn without_positions(path: &str) -> String {
    path.split('/')
        .map(|token| {
            if !token.is_empty() && token.bytes().all(|b| b.is_ascii_digit()) {
                "*"
            } else {
                token
            }
        })
        .collect::<Vec<_>>()
        .join("/")
}

/// What the audit record of an event shows instead of its masked members while redaction is off
/// for the instance's deployment. `Debug` prints no value.
#[derive(Clone, PartialEq, Eq, Default)]
pub struct ClearAudit {
    /// The correlation keys as they are.
    pub correlation: BTreeMap<String, String>,
    /// The captured variables as they are; `None` when the event captures none.
    pub payload_json: Option<String>,
    /// The failure's text as it was raised.
    pub failure: Option<ClearText>,
}

impl std::fmt::Debug for ClearAudit {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ClearAudit")
            .field("correlation", &self.correlation.keys().collect::<Vec<_>>())
            .field("payload_json", &self.payload_json.as_ref().map(|_| "***"))
            .field("failure", &self.failure)
            .finish()
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InstanceEvent {
    pub deployment: DeploymentId,
    pub labels: BTreeMap<String, String>,
    pub instance_id: String,
    pub process_id: String,
    pub module_version: String,
    /// B1 — the SINGLE audit sink this process's events route to (process `<q:audit sink>` →
    /// deployment-manifest default → engine default). `None` = the process is not audited; the
    /// audit listener then emits nothing. Audit goes to exactly one sink (one source of truth).
    pub audit_sink: Option<String>,
    /// The instance's correlation keys at this event: each declared `<q:alias>` name and its
    /// current value, redacted like every other observability surface (see
    /// [`crate::audit_correlation`]). Filled only when the event is audited; empty otherwise.
    pub correlation: BTreeMap<String, String>,
    /// What was masked in the record of this event.
    pub masked: Vec<MaskedItem>,
    /// Set only for an audited event while redaction is off. The members above stay masked.
    pub clear: Option<Box<ClearAudit>>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TokenEvent {
    pub deployment: DeploymentId,
    pub labels: BTreeMap<String, String>,
    pub instance_id: String,
    pub node_id: String,
    pub node_type: String,
    /// B1 — the SINGLE audit sink this node's events route to (the process's sink). `None` = this
    /// node is SUPPRESSED (node-level `<q:audit capture="none">`, the only per-node override) OR the
    /// process is not audited; the listener emits nothing for it.
    pub audit_sink: Option<String>,
    /// B1 — when the PROCESS captures at payload level, the redacted variable-context JSON at node
    /// entry (`@sensitive` values masked); `None` at metadata level. Ridden into `NODE_ENTERED`.
    pub payload_json: Option<String>,
    /// The instance's correlation keys at this event: each declared `<q:alias>` name and its
    /// current value, redacted like every other observability surface (see
    /// [`crate::audit_correlation`]). Filled only when the event is audited; empty otherwise.
    pub correlation: BTreeMap<String, String>,
    /// What was masked in the record of this event.
    pub masked: Vec<MaskedItem>,
    /// Set only for an audited event while redaction is off. The members above stay masked.
    pub clear: Option<Box<ClearAudit>>,
    /// The node's named audit point, evaluated as the token left; only on the event of a token
    /// leaving a node that declares one.
    pub point: Option<Box<AuditPointRecord>>,
    /// The trace id of the instance's correlation state; set only beside [`Self::point`].
    pub trace_id: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TaskEvent {
    pub deployment: DeploymentId,
    pub labels: BTreeMap<String, String>,
    pub instance_id: String,
    pub task_name: String,
    pub duration_nanos: u128,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DispatchEvent {
    pub deployment: DeploymentId,
    pub labels: BTreeMap<String, String>,
    pub instance_id: String,
    pub node_id: String,
    pub default_called_element: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReplyEvent {
    pub deployment: DeploymentId,
    pub labels: BTreeMap<String, String>,
    pub instance_id: String,
    pub node_id: String,
    pub mode: ReplyMode,
    pub destination: String,
}

/// Timer seam: one timer wait state,
/// as observed by the lifecycle bus. `node_id` is the waiting timer node — a BPMN timer
/// boundary / intermediate timer catch, or the synthetic boundary a `<q:timeout>` binds.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TimerEvent {
    pub deployment: DeploymentId,
    pub labels: BTreeMap<String, String>,
    pub instance_id: String,
    pub node_id: String,
    /// RFC 3339 due timestamp — the value the TIMER `waiting_event` row carries.
    pub due_at: String,
}

/// The resume input a DUE timer produces — the timer poller claims a due TIMER
/// `waiting_event` row, maps it to this, and drives the executor's resume path
/// with `satisfied_wait_node = node_id` (the timer route/timeout path is the resumed
/// frontier; no relay payload rides a timer fire). Plain data so the poller, the
/// dispatcher and tests all speak the same shape.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TimerFire {
    pub deployment: DeploymentId,
    pub instance_id: String,
    /// The waiting timer node being satisfied.
    pub node_id: String,
    /// RFC 3339 due timestamp the claimed row carried.
    pub due_at: String,
    /// RFC 3339 observation stamp of the actual fire (poller clock).
    pub fired_at: String,
}

/// Per-instance / per-token / per-task lifecycle callbacks (all default no-ops).
pub trait ExecutionListener {
    fn on_instance_started(&self, _event: &InstanceEvent) {}
    fn on_instance_completed(&self, _event: &InstanceEvent) {}
    /// S-X1 — the instance parked at a wait state (dehydrating; a resume opens fresh state).
    fn on_instance_suspended(&self, _event: &InstanceEvent) {}
    /// S-X1 — a relay re-entered a suspended instance (the resume segment's lifecycle marker).
    fn on_instance_resumed(&self, _event: &InstanceEvent) {}
    fn on_instance_failed(&self, _event: &InstanceEvent, _diagnostic: &SutraError) {}
    fn on_token_entered(&self, _event: &TokenEvent) {}
    fn on_token_left(&self, _event: &TokenEvent) {}
    fn on_task_invoked(&self, _event: &TaskEvent) {}
    fn on_task_completed(&self, _event: &TaskEvent) {}
    fn on_task_failed(&self, _event: &TaskEvent, _diagnostic: &SutraError) {}
    fn on_dispatch_skipped(&self, _event: &DispatchEvent) {}
    fn on_reply_emitted(&self, _event: &ReplyEvent) {}
    /// Fired once per NEW `<q:coverage>` path mark.
    fn on_path_covered(&self, _event: &InstanceEvent, _path_id: &str) {}
    // ---- timer seam — default no-ops the timer poller drives --------------------------
    /// A timer wait state was scheduled: the park step recorded a TIMER `waiting_event`
    /// row due at `event.due_at`.
    fn on_timer_scheduled(&self, _event: &TimerEvent) {}
    /// A due timer fired — the poller claimed the row and is driving the resume path.
    fn on_timer_fired(&self, _event: &TimerEvent) {}
    /// The timer's wait node was satisfied or retired BEFORE firing (e.g. the channel-call
    /// response arrived first) — the pending TIMER row was cancelled.
    fn on_timer_cancelled(&self, _event: &TimerEvent) {}
}
