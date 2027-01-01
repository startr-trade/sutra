//! Values that no surface may show, and the rule that finds them in a text.
//!
//! A masked variable keeps its real value for the flow, and the same value can turn up in a text
//! or in another variable: a message attribute a codec copied from a field, a failure text that
//! quotes a key. Those copies have no path to mask by, so they are found by content.
//!
//! Each value is looked for as FEEL renders it and as JSON escapes it. A value of fewer than four
//! characters matches only where the characters on both sides are neither letters nor digits, so
//! that a short code does not blank every number that happens to contain it. Empty strings,
//! booleans and null are not values to look for.
//!
//! A value that was cut, re-encoded or changed in letter case before being quoted is not
//! recognised: no text search can find it.

use std::collections::BTreeSet;

use sutra_feel::value::{canonical_string_of, FeelValue};

/// Below this many characters a value matches only as a word.
const WORD_MATCH_BELOW: usize = 4;

/// The set of values to keep out of a text.
#[derive(Debug, Clone, Default)]
pub struct ProtectedValues {
    needles: BTreeSet<String>,
}

impl ProtectedValues {
    pub fn new() -> ProtectedValues {
        ProtectedValues::default()
    }

    /// Protect every scalar leaf of `value`.
    pub fn protect(&mut self, value: &FeelValue) {
        match value {
            FeelValue::Map(map) => map.values().for_each(|inner| self.protect(inner)),
            FeelValue::List(items) => items.iter().for_each(|inner| self.protect(inner)),
            FeelValue::Null | FeelValue::Boolean(_) => {}
            scalar => self.add(canonical_string_of(scalar)),
        }
    }

    /// Protect the leaves of `value` that `shown`, its masked projection, does not show
    /// unchanged at the same place.
    pub fn protect_hidden(&mut self, value: &FeelValue, shown: &FeelValue) {
        if value == shown {
            return;
        }
        match (value, shown) {
            (FeelValue::Map(value), FeelValue::Map(shown)) => {
                for (name, inner) in value {
                    match shown.get(name) {
                        Some(shown) => self.protect_hidden(inner, shown),
                        None => self.protect(inner),
                    }
                }
            }
            (FeelValue::List(value), FeelValue::List(shown)) if value.len() == shown.len() => {
                for (inner, shown) in value.iter().zip(shown) {
                    self.protect_hidden(inner, shown);
                }
            }
            _ => self.protect(value),
        }
    }

    fn add(&mut self, rendered: String) {
        if rendered.is_empty() {
            return;
        }
        if let Ok(quoted) = serde_json::to_string(&rendered) {
            // Without the surrounding quotes.
            self.needles.insert(quoted[1..quoted.len() - 1].to_string());
        }
        self.needles.insert(rendered);
    }

    pub fn is_empty(&self) -> bool {
        self.needles.is_empty()
    }

    /// Whether `text` holds a protected value.
    pub fn found_in(&self, text: &str) -> bool {
        !self.spans(text).is_empty()
    }

    /// `text` with each stretch that holds a protected value replaced by
    /// [`sutra_bpmn::REDACTED_PLACEHOLDER`]. Values that overlap are replaced as one stretch.
    pub fn masked(&self, text: &str) -> String {
        let mut out = String::with_capacity(text.len());
        let mut copied = 0;
        for (start, end) in self.spans(text) {
            out.push_str(&text[copied..start]);
            out.push_str(sutra_bpmn::REDACTED_PLACEHOLDER);
            copied = end;
        }
        out.push_str(&text[copied..]);
        out
    }

    /// The byte ranges of `text` that hold a protected value, in order, overlaps merged.
    fn spans(&self, text: &str) -> Vec<(usize, usize)> {
        let mut found: Vec<(usize, usize)> = Vec::new();
        for needle in &self.needles {
            let as_word = needle.chars().count() < WORD_MATCH_BELOW;
            let mut from = 0;
            while let Some(at) = text[from..].find(needle.as_str()) {
                let start = from + at;
                let end = start + needle.len();
                let in_a_word = text[..start]
                    .chars()
                    .next_back()
                    .is_some_and(char::is_alphanumeric)
                    || text[end..]
                        .chars()
                        .next()
                        .is_some_and(char::is_alphanumeric);
                if !(as_word && in_a_word) {
                    found.push((start, end));
                }
                // The next occurrence may overlap this one.
                from = start + text[start..].chars().next().map_or(1, char::len_utf8);
            }
        }
        found.sort_unstable();
        let mut merged: Vec<(usize, usize)> = Vec::with_capacity(found.len());
        for (start, end) in found {
            match merged.last_mut() {
                Some(last) if start < last.1 => last.1 = last.1.max(end),
                _ => merged.push((start, end)),
            }
        }
        merged
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use super::*;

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

    fn protecting(value: FeelValue) -> ProtectedValues {
        let mut protected = ProtectedValues::new();
        protected.protect(&value);
        protected
    }

    #[test]
    fn a_short_value_is_masked_only_as_a_word() {
        let protected = protecting(s("42"));
        assert_eq!(protected.masked("code 42"), "code ***REDACTED***");
        assert_eq!(protected.masked("1423"), "1423");
        assert!(!protected.found_in("a42b"));
        assert_eq!(
            protected.masked("42, (42)"),
            "***REDACTED***, (***REDACTED***)"
        );
    }

    #[test]
    fn a_longer_value_is_masked_anywhere_and_overlaps_are_one_stretch() {
        let protected = protecting(FeelValue::List(vec![s("4111"), s("1122")]));
        assert_eq!(protected.masked("x411122y"), "x***REDACTED***y");
    }

    #[test]
    fn a_value_is_found_as_json_escapes_it() {
        let protected = protecting(s("a\"b\nc"));
        assert!(protected.found_in("a\"b\nc"));
        assert!(protected.found_in(r#"{"v":"a\"b\nc"}"#));
    }

    #[test]
    fn empty_strings_booleans_and_null_are_not_looked_for() {
        let protected = protecting(FeelValue::List(vec![
            s(""),
            FeelValue::Boolean(true),
            FeelValue::Null,
        ]));
        assert!(protected.is_empty());
    }

    #[test]
    fn only_what_the_projection_hides_is_protected() {
        let value = map(&[("card", s("4111-RAW")), ("ref", s("open-ref"))]);
        let shown = map(&[("card", s("***REDACTED***")), ("ref", s("open-ref"))]);
        let mut protected = ProtectedValues::new();
        protected.protect_hidden(&value, &shown);
        assert!(protected.found_in("card 4111-RAW"));
        assert!(!protected.found_in("open-ref"));
    }
}
