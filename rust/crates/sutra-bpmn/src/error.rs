//! Minimal coded-error type — loader and model raise coded errors carrying a stable `SUTRA.*`
//! diagnostic code string (see [`crate::codes`]).

use std::collections::BTreeSet;
use std::fmt;

/// A coded engine error carrying a stable diagnostic code string.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SutraError {
    /// Stable diagnostic code string (see [`crate::codes`]).
    pub code: String,
    pub message: String,
    /// Set only while redaction is off. Never part of `message`, of an answer or of a stored
    /// state.
    pub clear: Option<Box<ClearText>>,
}

/// A raw text that only an audit record or a log line may show, and only while redaction is off.
/// `Debug` prints no value.
#[derive(Clone, PartialEq, Eq)]
pub struct ClearText {
    text: String,
    /// When the window in which it may be shown ends.
    pub until: String,
    /// The reason codes of what would have been masked.
    pub codes: BTreeSet<String>,
}

impl ClearText {
    pub fn new(text: impl Into<String>, until: &str, codes: BTreeSet<String>) -> Self {
        ClearText {
            text: text.into(),
            until: until.to_string(),
            codes,
        }
    }

    pub fn text(&self) -> &str {
        &self.text
    }
}

impl fmt::Debug for ClearText {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ClearText")
            .field("until", &self.until)
            .field("codes", &self.codes)
            .finish_non_exhaustive()
    }
}

impl SutraError {
    pub fn new(code: &str, message: impl Into<String>) -> Self {
        SutraError {
            code: code.to_string(),
            message: message.into(),
            clear: None,
        }
    }
}

impl fmt::Display for SutraError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "[{}] {}", self.code, self.message)
    }
}

impl std::error::Error for SutraError {}
