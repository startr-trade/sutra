//! A failure's text as every surface may show it.
//!
//! A diagnostic can quote a value: the key of a data-store operation, a driver's refusal, what a
//! handler or a counterpart answered. The same text reaches the audit records, the stored failure
//! detail, a dead letter, the answer to the caller and the log, so it is masked once, where the
//! pass ends, by looking for the instance's protected values in it ([`ProtectedValues`]).

use std::collections::HashSet;

use sutra_bpmn::model::ProcessDefinition;
use sutra_bpmn::qbindings::MessageDecodeBinding;
use sutra_bpmn::Node;
use sutra_feel::value::FeelValue;

pub use sutra_bpmn::ClearText;

use crate::audit_correlation::{expression_roots, EVENT_METADATA_FIELDS};
use crate::listener::{MaskedItem, MaskedPart, REDACT_FAILURE_TEXT};
use crate::protected_values::ProtectedValues;
use crate::variables::Variables;

/// A failure's text as every surface may show it, and what was masked in it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MaskedFailure {
    pub text: String,
    pub masked: Vec<MaskedItem>,
    /// The raw text, held only while redaction is off.
    pub clear: Option<ClearText>,
}

/// `text` with every protected value of the instance replaced by the placeholder. With
/// `variables: None` (the caller has no pass state) a process that protects anything gets the
/// placeholder for the whole text. `window` is the end of the redaction-off window when one is
/// open for the instance's deployment: `clear` then holds the raw text, and only then.
pub fn mask_failure_text(
    process: &ProcessDefinition,
    variables: Option<&Variables>,
    text: &str,
    window: Option<&str>,
) -> MaskedFailure {
    let shown = match variables {
        Some(variables) => {
            let protected = protected_values_of(process, variables);
            protected.found_in(text).then(|| protected.masked(text))
        }
        None => (protects_anything(process) && !text.is_empty())
            .then(|| sutra_bpmn::REDACTED_PLACEHOLDER.to_string()),
    };
    let (shown, masked) = match shown {
        Some(shown) => (
            shown,
            vec![MaskedItem::new(MaskedPart::Diagnostic, REDACT_FAILURE_TEXT)],
        ),
        None => (text.to_string(), Vec::new()),
    };
    let clear = window.map(|until| {
        let codes = masked.iter().map(|item| item.code.clone()).collect();
        ClearText::new(text, until, codes)
    });
    MaskedFailure {
        text: shown,
        masked,
        clear,
    }
}

/// The names of the variables `process` declares `sensitive`.
pub(crate) fn sensitive_names(process: &ProcessDefinition) -> HashSet<&str> {
    process
        .declared_variables
        .iter()
        .filter(|d| d.sensitive)
        .map(|d| d.name.as_str())
        .collect()
}

/// The values of an instance that no surface may show: every leaf of a sensitive variable, the
/// leaves a masked projection hides, and, once anything is masked, what `event` repeats of the
/// message outside its metadata.
fn protected_values_of(process: &ProcessDefinition, variables: &Variables) -> ProtectedValues {
    let sensitive = sensitive_names(process);
    let mut protected = ProtectedValues::new();
    let mut any_companion = false;
    for (name, value) in variables.iter() {
        if name.ends_with(sutra_bpmn::REDACTION_COMPANION_SUFFIX) {
            any_companion = true;
            continue;
        }
        if sensitive.contains(name) {
            protected.protect(value);
        } else if let Some(shown) = variables.get(&companion_of(name)) {
            protected.protect_hidden(value, shown);
        }
    }
    if any_companion {
        if let Some(FeelValue::Map(event)) = variables.get("event") {
            for (field, value) in event {
                if !EVENT_METADATA_FIELDS.contains(&field.as_str()) {
                    protected.protect(value);
                }
            }
        }
    }
    protected
}

fn companion_of(name: &str) -> String {
    format!("{name}{}", sutra_bpmn::REDACTION_COMPANION_SUFFIX)
}

/// Whether `process`, its inner scopes included, declares anything that is masked.
fn protects_anything(process: &ProcessDefinition) -> bool {
    process.declared_variables.iter().any(|d| d.sensitive)
        || process.nodes().iter().any(|node| {
            process
                .bindings_for(node.id())
                .sources
                .iter()
                .any(|source| !source.redactors.is_empty())
                || node_protects(node)
        })
}

fn node_protects(node: &Node) -> bool {
    match node {
        Node::DataTask { data_mapping, .. } => data_mapping
            .message_decodes
            .iter()
            .any(|decode| !decode.redactors.is_empty()),
        Node::SubProcess { inner, .. }
        | Node::TransactionSubProcess { inner, .. }
        | Node::AdHocSubProcess { inner, .. }
        | Node::EventSubProcess { inner, .. } => protects_anything(inner),
        Node::MultiInstance { inner, .. } | Node::StandardLoop { inner, .. } => {
            node_protects(inner)
        }
        _ => false,
    }
}

/// Whether the text a `<q:decode>` reads is protected: the step masks what it decodes, its
/// variable is sensitive, or the expression reads a protected variable. A codec's refusal of such
/// a text must not be quoted, and nothing was decoded that a search could find it by.
pub(crate) fn decode_reads_protected(
    process: &ProcessDefinition,
    decode: &MessageDecodeBinding,
    variables: &Variables,
) -> bool {
    let sensitive = sensitive_names(process);
    !decode.redactors.is_empty()
        || sensitive.contains(decode.name.as_str())
        || expression_roots(&decode.expression)
            .iter()
            .any(|root| sensitive.contains(root) || variables.get(&companion_of(root)).is_some())
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use super::*;

    fn process(extensions: &str) -> ProcessDefinition {
        let xml = format!(
            r#"<?xml version="1.0" encoding="UTF-8"?>
<bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL"
                  xmlns:q="urn:sutra:q:1.0" id="D" targetNamespace="urn:t">
  <bpmn:process id="p" isExecutable="true">
    <bpmn:extensionElements><q:variables>{extensions}</q:variables></bpmn:extensionElements>
    <bpmn:startEvent id="S"/>
    <bpmn:sequenceFlow id="f" sourceRef="S" targetRef="E"/>
    <bpmn:endEvent id="E"/>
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

    fn s(v: &str) -> FeelValue {
        FeelValue::String(v.to_string())
    }

    fn map(pairs: &[(&str, FeelValue)]) -> FeelValue {
        FeelValue::Map(
            pairs
                .iter()
                .map(|(k, v)| (k.to_string(), v.clone()))
                .collect::<BTreeMap<_, _>>(),
        )
    }

    #[test]
    fn a_redacted_messages_values_are_masked_except_what_its_projection_shows() {
        let variables: Variables = [
            (
                "request".to_string(),
                map(&[("card", s("4111-RAW")), ("ref", s("open-ref"))]),
            ),
            (
                companion_of("request"),
                map(&[("card", s("[REDACTED]")), ("ref", s("open-ref"))]),
            ),
            (
                "event".to_string(),
                map(&[("body", s("BODY-RAW")), ("channel", s("orders-in"))]),
            ),
        ]
        .into_iter()
        .collect();
        let masked = mask_failure_text(
            &process(""),
            Some(&variables),
            "4111-RAW open-ref BODY-RAW orders-in",
            None,
        );
        assert_eq!(
            masked.text,
            "***REDACTED*** open-ref ***REDACTED*** orders-in"
        );
        assert_eq!(
            masked.masked,
            [MaskedItem::new(MaskedPart::Diagnostic, REDACT_FAILURE_TEXT)]
        );
        assert!(masked.clear.is_none());
    }

    #[test]
    fn a_text_without_pass_state_is_masked_whole() {
        let protecting = process(r#"<q:variable name="secret" sensitive="true"/>"#);
        let masked = mask_failure_text(&protecting, None, "key K-1 refused", None);
        assert_eq!(masked.text, sutra_bpmn::REDACTED_PLACEHOLDER);
        assert_eq!(masked.masked.len(), 1);

        let plain = mask_failure_text(&process(""), None, "key K-1 refused", None);
        assert_eq!(plain.text, "key K-1 refused");
        assert!(plain.masked.is_empty());
    }

    #[test]
    fn the_raw_text_is_kept_only_in_a_window_and_never_printed() {
        let protecting = process(r#"<q:variable name="secret" sensitive="true"/>"#);
        let until = "2030-01-01T00:00:00Z";
        let masked = mask_failure_text(&protecting, None, "key K-1 refused", Some(until));
        assert_eq!(masked.text, sutra_bpmn::REDACTED_PLACEHOLDER);
        let clear = masked.clear.as_ref().expect("a window keeps the raw text");
        assert_eq!(clear.text(), "key K-1 refused");
        assert_eq!(clear.until, until);
        assert!(clear.codes.contains(REDACT_FAILURE_TEXT));
        assert!(!format!("{masked:?}").contains("K-1"));
    }
}
