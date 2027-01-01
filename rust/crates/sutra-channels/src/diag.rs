//! Structured diagnostic — the load-bearing subset of the diagnostic contract
//! (code + message + string attributes) that the intake pipeline and the HTTP problem
//! rendering need.

use std::collections::BTreeMap;
use std::fmt;

use sutra_executor::failure_text::ClearText;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Diagnostic {
    /// Stable `SUTRA.*` code string.
    pub code: String,
    pub message: String,
    /// Structured attributes (`errorCode`, `channel`, …) — stringly, deterministic order.
    pub attributes: BTreeMap<String, String>,
    /// Set only while redaction is off. Never serialised, never part of an answer; `Debug`
    /// prints no value.
    pub clear: Option<Box<ClearText>>,
}

impl Diagnostic {
    pub fn error(code: &str, message: impl Into<String>) -> Diagnostic {
        Diagnostic {
            code: code.to_string(),
            message: message.into(),
            attributes: BTreeMap::new(),
            clear: None,
        }
    }

    /// What a log line shows: the raw text while redaction is off, else `message`.
    pub fn log_text(&self) -> &str {
        self.clear
            .as_ref()
            .map_or(self.message.as_str(), |clear| clear.text())
    }

    /// The `sutra.redaction_off` field of a line that shows [`Self::log_text`]: the window's end,
    /// and nothing for a masked line.
    pub fn clear_until(&self) -> Option<&str> {
        self.clear.as_ref().map(|clear| clear.until.as_str())
    }

    /// The `sutra.redaction_off.codes` field: the reason codes of what would have been masked.
    pub fn clear_codes(&self) -> Option<String> {
        self.clear.as_ref().map(|clear| {
            clear
                .codes
                .iter()
                .map(String::as_str)
                .collect::<Vec<_>>()
                .join(",")
        })
    }

    pub fn with_attribute(mut self, key: &str, value: impl Into<String>) -> Diagnostic {
        self.attributes.insert(key.to_string(), value.into());
        self
    }
}

impl fmt::Display for Diagnostic {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "[{}] {}", self.code, self.message)
    }
}

impl std::error::Error for Diagnostic {}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_clear_text_is_in_the_log_and_in_no_answer() {
        let mut diagnostic = Diagnostic::error("SUTRA.TEST.BROKEN", "key *** refused");
        assert_eq!(diagnostic.log_text(), "key *** refused");
        assert_eq!(diagnostic.clear_until(), None);
        diagnostic.clear = Some(Box::new(ClearText::new(
            "key K-1 refused",
            "2030-01-01T00:00:00Z",
            ["SUTRA.REDACT.FAILURE_TEXT".to_string()].into(),
        )));
        assert_eq!(diagnostic.log_text(), "key K-1 refused");
        assert_eq!(diagnostic.clear_until(), Some("2030-01-01T00:00:00Z"));
        assert_eq!(
            diagnostic.clear_codes().as_deref(),
            Some("SUTRA.REDACT.FAILURE_TEXT")
        );
        // What an answer is made of, and what a stray `{:?}` prints.
        assert_eq!(diagnostic.message, "key *** refused");
        assert!(!diagnostic.to_string().contains("K-1"));
        assert!(!format!("{diagnostic:?}").contains("K-1"));
        assert!(!format!("{:?}", diagnostic.attributes).contains("K-1"));
    }
}
