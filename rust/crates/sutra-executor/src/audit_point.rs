//! What a named audit point records as a token leaves its node: the key and the fields, evaluated
//! over the instance variables and masked as every other observability surface masks.
//!
//! A record holds scalars only, and building it never fails: a value that cannot be recorded is
//! `null` with a fault that names the field and the reason, never the value.

use std::collections::{BTreeMap, HashSet};

use bigdecimal::ToPrimitive;
use sutra_bpmn::model::ProcessDefinition;
use sutra_bpmn::qbindings::AuditPointBinding;
use sutra_feel::value::{canonical_string_of, FeelValue};

use crate::audit_correlation::{
    holds_redactor_projection, projection_code, shown_value, AliasEvaluator,
};
use crate::failure_text::sensitive_names;
use crate::listener::{named_item, MaskedItem, MaskedPart, REDACT_SENSITIVE_VARIABLE};
use crate::variables::Variables;

/// The code of an audit record whose point has a field or a key that is not as declared.
pub const POINT_FIELD_FAILED: &str = "SUTRA.AUDIT.POINT.FIELD_FAILED";

/// The field that holds message text.
const MESSAGE_FIELD: &str = "message";
/// Added beside a message text that was cut: its full size, and the mark.
const MESSAGE_BYTES_FIELD: &str = "messageBytes";
const MESSAGE_CUT_FIELD: &str = "messageCut";
/// How the key is named in faults and in the list of what was masked.
const KEY_NAME: &str = "key";

const FIELD_MAX_BYTES: usize = 4096;
const KEY_MAX_CHARS: usize = 512;

const FAILED: &str = "failed";
const NOT_SCALAR: &str = "notScalar";
const CUT: &str = "cut";
const REPLACED: &str = "replaced";

/// One evaluated audit point.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct AuditPointRecord {
    pub name: String,
    pub key: Option<String>,
    /// Scalars or null, by name.
    pub fields: BTreeMap<String, serde_json::Value>,
    /// Field name, or `key` -> `failed` | `notScalar` | `cut` | `replaced`. Never a value.
    pub faults: BTreeMap<String, &'static str>,
    pub masked: Vec<MaskedItem>,
    /// While redaction is off: the same point unmasked. `Debug` prints no value of it.
    pub clear: Option<ClearPoint>,
}

/// The key and the fields of a point as they are.
#[derive(Clone, PartialEq, Eq, Default)]
pub struct ClearPoint {
    pub key: Option<String>,
    pub fields: BTreeMap<String, serde_json::Value>,
}

impl std::fmt::Debug for ClearPoint {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ClearPoint")
            .field("key", &self.key.as_ref().map(|_| "***"))
            .field("fields", &self.fields.keys().collect::<Vec<_>>())
            .finish()
    }
}

/// Whether a point's `message` field is kept, and up to how many bytes of text.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MessageTextPolicy {
    pub keep: bool,
    pub max_bytes: usize,
}

impl Default for MessageTextPolicy {
    fn default() -> Self {
        MessageTextPolicy {
            keep: false,
            max_bytes: 262_144,
        }
    }
}

/// The record of `binding` over `variables`. With `clear`, the record also holds the values as
/// they are.
pub fn audit_point_record(
    process: &ProcessDefinition,
    binding: &AuditPointBinding,
    variables: &Variables,
    evaluate: AliasEvaluator<'_>,
    text: MessageTextPolicy,
    clear: bool,
) -> AuditPointRecord {
    let sensitive = sensitive_names(process);
    let mut evaluation = Evaluation {
        variables,
        evaluate,
        any_redactor: holds_redactor_projection(variables),
        sensitive,
        record: AuditPointRecord {
            name: binding.name.clone(),
            clear: clear.then(ClearPoint::default),
            ..AuditPointRecord::default()
        },
    };
    if let Some(expression) = &binding.key {
        evaluation.key(expression);
    }
    for field in &binding.fields {
        if field.name != MESSAGE_FIELD {
            evaluation.field(&field.name, &field.expression);
        } else if text.keep {
            evaluation.message(&field.expression, text.max_bytes);
        }
    }
    evaluation.record
}

struct Evaluation<'a> {
    variables: &'a Variables,
    evaluate: AliasEvaluator<'a>,
    sensitive: HashSet<&'a str>,
    any_redactor: bool,
    record: AuditPointRecord,
}

impl Evaluation<'_> {
    /// The value of `expression` when there is something to record; a failure is noted under
    /// `name`.
    fn value(&mut self, name: &str, expression: &str) -> Option<FeelValue> {
        let Some(value) = (self.evaluate)(expression, self.variables) else {
            self.record.faults.insert(name.to_string(), FAILED);
            return None;
        };
        (!value.is_null()).then_some(value)
    }

    fn fault(&mut self, name: &str, fault: Option<&'static str>) {
        if let Some(fault) = fault {
            self.record.faults.insert(name.to_string(), fault);
        }
    }

    fn mask(&mut self, name: &str, code: &str) {
        self.record
            .masked
            .push(named_item(MaskedPart::Point, name, code));
    }

    /// The masked text of `value` when it must not be shown, listed under `name`.
    fn masked(&mut self, name: &str, expression: &str, value: &FeelValue) -> Option<String> {
        let (shown, code) = shown_value(
            expression,
            value,
            self.variables,
            &self.sensitive,
            self.any_redactor,
        )?;
        self.mask(name, code);
        Some(shown)
    }

    fn key(&mut self, expression: &str) {
        let Some(value) = self.value(KEY_NAME, expression) else {
            return;
        };
        if scalar(&value).is_none() {
            self.fault(KEY_NAME, Some(NOT_SCALAR));
            return;
        }
        let (real, fault) = key_text(&canonical_string_of(&value));
        let shown = match self.masked(KEY_NAME, expression, &value) {
            Some(masked) => key_text(&masked).0,
            None => real.clone(),
        };
        self.fault(KEY_NAME, fault);
        self.record.key = Some(shown);
        if let Some(clear) = &mut self.record.clear {
            clear.key = Some(real);
        }
    }

    fn field(&mut self, name: &str, expression: &str) {
        let Some(value) = self.value(name, expression) else {
            self.put(name, serde_json::Value::Null, None);
            return;
        };
        let Some(json) = scalar(&value) else {
            self.fault(name, Some(NOT_SCALAR));
            self.put(name, serde_json::Value::Null, None);
            return;
        };
        let (real, fault) = match json {
            serde_json::Value::String(s) => {
                let (s, fault) = bounded_text(&s, FIELD_MAX_BYTES);
                (s.into(), fault)
            }
            other => (other, None),
        };
        self.fault(name, fault);
        let shown = self
            .masked(name, expression, &value)
            .map(|masked| bounded_text(&masked, FIELD_MAX_BYTES).0.into());
        self.put(name, real, shown);
    }

    /// Message text has no partly masked form: a redactor works on decoded values, so the whole
    /// text is masked once the instance holds a projection or declares a sensitive variable.
    fn message(&mut self, expression: &str, max_bytes: usize) {
        let Some(value) = self.value(MESSAGE_FIELD, expression) else {
            self.put(MESSAGE_FIELD, serde_json::Value::Null, None);
            return;
        };
        if scalar(&value).is_none() {
            self.fault(MESSAGE_FIELD, Some(NOT_SCALAR));
            self.put(MESSAGE_FIELD, serde_json::Value::Null, None);
            return;
        }
        let full = canonical_string_of(&value);
        let (real, fault) = bounded_text(&full, max_bytes);
        // A cut is said by the two added fields, not by a fault.
        let cut = fault == Some(CUT);
        if !cut {
            self.fault(MESSAGE_FIELD, fault);
        }
        let code = if !self.sensitive.is_empty() {
            Some(REDACT_SENSITIVE_VARIABLE)
        } else {
            self.any_redactor.then(|| {
                let roots = crate::audit_correlation::expression_roots(expression);
                projection_code(&roots, self.variables)
            })
        };
        let shown = code.map(|code| {
            self.mask(MESSAGE_FIELD, code);
            serde_json::Value::from(sutra_bpmn::REDACTED_PLACEHOLDER)
        });
        let masked = shown.is_some();
        self.put(MESSAGE_FIELD, real.into(), shown);
        if cut {
            let markers = [
                (MESSAGE_BYTES_FIELD, serde_json::Value::from(full.len())),
                (MESSAGE_CUT_FIELD, serde_json::Value::from(true)),
            ];
            for (name, marker) in markers {
                if !masked {
                    self.record.fields.insert(name.to_string(), marker.clone());
                }
                if let Some(clear) = &mut self.record.clear {
                    clear.fields.insert(name.to_string(), marker);
                }
            }
        }
    }

    /// Record `real`, or `masked` in its place; the clear record always takes `real`.
    fn put(&mut self, name: &str, real: serde_json::Value, masked: Option<serde_json::Value>) {
        if let Some(clear) = &mut self.record.clear {
            clear.fields.insert(name.to_string(), real.clone());
        }
        self.record
            .fields
            .insert(name.to_string(), masked.unwrap_or(real));
    }
}

/// `value` as a JSON scalar; `None` for a list, a map, a range or a function. A number that is
/// not a whole `i64` stays text: a decimal is never written as a floating-point number.
fn scalar(value: &FeelValue) -> Option<serde_json::Value> {
    Some(match value {
        FeelValue::Null => serde_json::Value::Null,
        FeelValue::Boolean(b) => (*b).into(),
        FeelValue::Number(n) => match n.is_integer().then(|| n.to_i64()).flatten() {
            Some(whole) => whole.into(),
            None => canonical_string_of(value).into(),
        },
        FeelValue::String(s) => s.as_str().into(),
        FeelValue::Instant(..)
        | FeelValue::Date(_)
        | FeelValue::Time(..)
        | FeelValue::Duration(_) => canonical_string_of(value).into(),
        FeelValue::List(_)
        | FeelValue::Map(_)
        | FeelValue::Function(_)
        | FeelValue::Range(_)
        | FeelValue::Invocable(_) => return None,
    })
}

/// `text` with every U+0000 replaced, which a JSON column refuses, cut to `max_bytes` on a
/// character boundary; and what was done to it.
fn bounded_text(text: &str, max_bytes: usize) -> (String, Option<&'static str>) {
    let mut fault = None;
    let mut out = if text.contains('\0') {
        fault = Some(REPLACED);
        text.replace('\0', "\u{FFFD}")
    } else {
        text.to_string()
    };
    if out.len() > max_bytes {
        let mut end = max_bytes;
        while !out.is_char_boundary(end) {
            end -= 1;
        }
        out.truncate(end);
        fault = Some(CUT);
    }
    (out, fault)
}

/// [`bounded_text`] with the key's bound, which counts characters.
fn key_text(text: &str) -> (String, Option<&'static str>) {
    let (mut out, mut fault) = bounded_text(text, usize::MAX);
    if let Some((end, _)) = out.char_indices().nth(KEY_MAX_CHARS) {
        out.truncate(end);
        fault = Some(CUT);
    }
    (out, fault)
}

#[cfg(test)]
mod tests {
    use serde_json::{json, Value};
    use sutra_bpmn::qbindings::AuditFieldBinding;

    use super::*;

    fn process(variables: &str) -> ProcessDefinition {
        let xml = format!(
            r#"<?xml version="1.0" encoding="UTF-8"?>
<bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL"
                  xmlns:q="urn:sutra:q:1.0" id="D" targetNamespace="urn:t">
  <bpmn:process id="p" isExecutable="true">
    <bpmn:extensionElements><q:variables>{variables}</q:variables></bpmn:extensionElements>
    <bpmn:startEvent id="Start"/>
    <bpmn:sequenceFlow id="F1" sourceRef="Start" targetRef="End"/>
    <bpmn:endEvent id="End"/>
  </bpmn:process>
</bpmn:definitions>"#
        );
        sutra_bpmn::BpmnModelLoader::new()
            .load(xml.as_bytes())
            .expect("fixture loads")
            .process("p")
            .expect("one process")
            .clone()
    }

    fn binding(key: Option<&str>, fields: &[(&str, &str)]) -> AuditPointBinding {
        AuditPointBinding {
            name: "a.point".into(),
            key: key.map(str::to_string),
            fields: fields
                .iter()
                .map(|(name, expression)| AuditFieldBinding {
                    name: name.to_string(),
                    expression: expression.to_string(),
                })
                .collect(),
        }
    }

    fn feel(expression: &str, variables: &Variables) -> Option<FeelValue> {
        sutra_feel::expressions::eval(expression, variables.as_feel_context()).ok()
    }

    fn s(v: &str) -> FeelValue {
        FeelValue::String(v.to_string())
    }

    fn map(pairs: &[(&str, FeelValue)]) -> FeelValue {
        FeelValue::Map(
            pairs
                .iter()
                .map(|(k, v)| (k.to_string(), v.clone()))
                .collect(),
        )
    }

    fn vars(pairs: Vec<(&str, FeelValue)>) -> Variables {
        pairs.into_iter().map(|(k, v)| (k.to_string(), v)).collect()
    }

    const KEEP: MessageTextPolicy = MessageTextPolicy {
        keep: true,
        max_bytes: 8,
    };

    fn record(p: &ProcessDefinition, b: &AuditPointBinding, v: &Variables) -> AuditPointRecord {
        audit_point_record(p, b, v, &feel, MessageTextPolicy::default(), false)
    }

    #[test]
    fn point_values_by_type() {
        let rows: [(&str, &str, Value, Option<&str>); 14] = [
            ("text", r#""a""#, json!("a"), None),
            ("flag", "true", json!(true), None),
            ("whole", "41 + 1", json!(42), None),
            ("wholeDecimal", "3.00", json!(3), None),
            ("decimal", "1.50", json!("1.50"), None),
            (
                "huge",
                "9223372036854775808",
                json!("9223372036854775808"),
                None,
            ),
            ("day", r#"date("2026-12-31")"#, json!("2026-12-31"), None),
            ("clock", r#"time("09:15:02")"#, json!("09:15:02"), None),
            ("span", r#"duration("P1D")"#, json!("P1D"), None),
            ("nothing", "null", Value::Null, None),
            ("list", "[1, 2]", Value::Null, Some(NOT_SCALAR)),
            ("object", "{a: 1}", Value::Null, Some(NOT_SCALAR)),
            ("code", "function(x) x", Value::Null, Some(NOT_SCALAR)),
            ("broken", "1 +", Value::Null, Some(FAILED)),
        ];
        let fields: Vec<(&str, &str)> = rows.iter().map(|r| (r.0, r.1)).collect();
        let got = record(&process(""), &binding(None, &fields), &vars(vec![]));
        for (name, _, value, fault) in &rows {
            assert_eq!(got.fields.get(*name), Some(value), "{name}");
            assert_eq!(got.faults.get(*name).copied(), *fault, "{name}");
        }

        // A text is cut at 4,096 bytes on a character boundary, the key at 512 characters.
        let long = "é".repeat(3000);
        let got = record(
            &process(""),
            &binding(Some("t"), &[("t", "t")]),
            &vars(vec![("t", s(&format!("a{long}")))]),
        );
        assert_eq!(got.fields["t"].as_str().map(str::len), Some(4095));
        assert_eq!(got.key.as_ref().map(|k| k.chars().count()), Some(512));
        assert_eq!(got.faults["t"], CUT);
        assert_eq!(got.faults[KEY_NAME], CUT);

        // The key is text whatever its type; a null key is no key and no fault.
        let key =
            |expression: &str| record(&process(""), &binding(Some(expression), &[]), &vars(vec![]));
        assert_eq!(key("42").key.as_deref(), Some("42"));
        assert_eq!(
            key("null"),
            record(&process(""), &binding(None, &[]), &vars(vec![]))
        );
        assert_eq!(key("[1]").faults[KEY_NAME], NOT_SCALAR);
        assert_eq!(key("1 +").faults[KEY_NAME], FAILED);
    }

    #[test]
    fn a_failed_field_does_not_fail_the_step() {
        let got = record(
            &process(""),
            &binding(None, &[("bad", "1 +"), ("good", "2")]),
            &vars(vec![]),
        );
        assert_eq!(got.fields["bad"], Value::Null);
        assert_eq!(got.fields["good"], json!(2));
        assert_eq!(got.faults.len(), 1);
    }

    #[test]
    fn nul_is_replaced() {
        let got = record(
            &process(""),
            &binding(Some("t"), &[("t", "t")]),
            &vars(vec![("t", s("a\0b"))]),
        );
        assert_eq!(got.fields["t"], json!("a\u{FFFD}b"));
        assert_eq!(got.key.as_deref(), Some("a\u{FFFD}b"));
        assert_eq!(got.faults["t"], REPLACED);
        assert_eq!(got.faults[KEY_NAME], REPLACED);
    }

    #[test]
    fn point_masks_sensitive_and_redacted_inputs() {
        let companion = format!("req{}", sutra_bpmn::REDACTION_COMPANION_SUFFIX);
        let v = vars(vec![
            ("secret", s("S-1")),
            ("req", map(&[("card", s("4111")), ("ref", s("R-1"))])),
            (&companion, map(&[("card", s("****")), ("ref", s("R-1"))])),
            ("event", map(&[("body", s("4111")), ("channel", s("c"))])),
        ]);
        let got = record(
            &process(r#"<q:variable name="secret" sensitive="true"/>"#),
            &binding(
                Some("secret"),
                &[
                    ("secret", "secret"),
                    ("card", "req.card"),
                    ("ref", "req.ref"),
                    ("body", "event.body"),
                    ("channel", "event.channel"),
                ],
            ),
            &v,
        );
        let placeholder = sutra_bpmn::REDACTED_PLACEHOLDER;
        assert_eq!(got.key.as_deref(), Some(placeholder));
        assert_eq!(got.fields["secret"], json!(placeholder));
        assert_eq!(got.fields["card"], json!("****"));
        assert_eq!(got.fields["ref"], json!("R-1"));
        assert_eq!(got.fields["body"], json!(placeholder));
        assert_eq!(got.fields["channel"], json!("c"));
        assert_eq!(got.clear, None);
        let listed: Vec<(MaskedPart, &str)> = got
            .masked
            .iter()
            .map(|m| (m.part.expect("a part"), m.name.as_deref().expect("a name")))
            .collect();
        assert_eq!(
            listed,
            ["key", "secret", "card", "body"].map(|n| (MaskedPart::Point, n))
        );
        assert_eq!(got.masked[0].to_json()["in"], "point");
        assert_eq!(
            MaskedItem::from_json(&got.masked[0].to_json()).as_ref(),
            Some(&got.masked[0])
        );
    }

    #[test]
    fn point_is_clear_in_a_window_and_marked() {
        let got = audit_point_record(
            &process(r#"<q:variable name="secret" sensitive="true"/>"#),
            &binding(Some("secret"), &[("secret", "secret")]),
            &vars(vec![("secret", s("S-1"))]),
            &feel,
            MessageTextPolicy::default(),
            true,
        );
        let clear = got.clear.as_ref().expect("a clear record");
        assert_eq!(clear.key.as_deref(), Some("S-1"));
        assert_eq!(clear.fields["secret"], json!("S-1"));
        // The masked form and the list of what was masked stay.
        assert_eq!(
            got.fields["secret"],
            json!(sutra_bpmn::REDACTED_PLACEHOLDER)
        );
        assert_eq!(got.masked.len(), 2);
        assert!(!format!("{got:?}").contains("S-1"), "{got:?}");
    }

    #[test]
    fn message_text_is_off_by_default() {
        let evaluate = |expression: &str, _: &Variables| -> Option<FeelValue> {
            assert_ne!(expression, "body", "the text is not even evaluated");
            Some(s("x"))
        };
        let got = audit_point_record(
            &process(""),
            &binding(None, &[("message", "body"), ("other", "o")]),
            &vars(vec![]),
            &evaluate,
            MessageTextPolicy::default(),
            true,
        );
        assert_eq!(got.fields.keys().collect::<Vec<_>>(), ["other"]);
        assert!(!got.clear.unwrap().fields.contains_key("message"));
        assert_eq!(
            MessageTextPolicy::default(),
            MessageTextPolicy {
                keep: false,
                max_bytes: 262_144
            }
        );
    }

    #[test]
    fn message_text_is_cut_and_says_so() {
        let run = |text: &str| {
            audit_point_record(
                &process(""),
                &binding(None, &[("message", "body")]),
                &vars(vec![("body", s(text))]),
                &feel,
                KEEP,
                false,
            )
        };
        let whole = run("12345678");
        assert_eq!(whole.fields.len(), 1);
        assert_eq!(whole.fields["message"], json!("12345678"));
        let cut = run("1234567é9");
        assert_eq!(cut.fields["message"], json!("1234567"));
        assert_eq!(cut.fields["messageBytes"], json!(10));
        assert_eq!(cut.fields["messageCut"], json!(true));
        assert!(cut.faults.is_empty(), "{:?}", cut.faults);
    }

    #[test]
    fn message_text_is_masked_whole() {
        let run = |declared: &str, extra: Vec<(&str, FeelValue)>| {
            let mut v = vec![("body", s("123456789012"))];
            v.extend(extra);
            audit_point_record(
                &process(declared),
                &binding(None, &[("message", "body")]),
                &vars(v),
                &feel,
                KEEP,
                true,
            )
        };
        let companion = format!("other{}", sutra_bpmn::REDACTION_COMPANION_SUFFIX);
        for got in [
            run(r#"<q:variable name="secret" sensitive="true"/>"#, vec![]),
            run("", vec![(companion.as_str(), map(&[]))]),
        ] {
            assert_eq!(got.fields.len(), 1, "{:?}", got.fields);
            assert_eq!(
                got.fields["message"],
                json!(sutra_bpmn::REDACTED_PLACEHOLDER)
            );
            assert_eq!(got.masked.len(), 1);
            let clear = got.clear.expect("a clear record");
            assert_eq!(clear.fields["message"], json!("12345678"));
            assert_eq!(clear.fields["messageBytes"], json!(12));
        }
    }
}
