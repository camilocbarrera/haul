//! Structured errors that carry a fix and next actions, so an agent can act on
//! them without reading a stack trace.

use std::fmt;

use serde::{Deserialize, Serialize};

/// Coarse classification of an error. Drives the process exit code and lets
/// callers branch without string matching.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ErrorCode {
    /// haul.yaml, a `.env` file or a placeholder is wrong or incomplete.
    Config,
    /// Credentials were rejected, or a secret a connector needs is missing.
    Auth,
    /// A source or destination could not be reached or opened.
    Connection,
    /// An input does not hold together: a bad flag or argument, a manifest, a column that does not exist.
    Validation,
    /// Reading a catalog failed, the source's or the warehouse's `_haul` one.
    Discovery,
    /// Reading rows from a source failed.
    Extract,
    /// Writing to a destination failed.
    Load,
    /// Saved sync state could not be read, written or trusted.
    State,
    /// Something this source, destination or build does not offer, or not yet.
    Unsupported,
    /// An unexpected failure: io, JSON, Arrow, or a bug.
    Internal,
}

impl ErrorCode {
    /// Exit code contract: 0 ok, 1 error, 2 auth, 3 validation or config.
    pub fn exit_code(self) -> i32 {
        match self {
            ErrorCode::Auth => 2,
            ErrorCode::Validation | ErrorCode::Config => 3,
            _ => 1,
        }
    }
}

/// The one error type the workspace returns. `fix` is a sentence a person or
/// agent can act on; `next_actions` are commands worth running next.
#[derive(Debug, Serialize)]
pub struct HaulError {
    /// What kind of failure; sets the exit code.
    pub code: ErrorCode,
    /// What went wrong. Never carries a credential.
    pub message: String,
    /// One sentence saying how to fix it.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub fix: Option<String>,
    /// Commands worth running next, in order.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub next_actions: Vec<String>,
    /// The underlying error, for logs and `Error::source`. Never serialized.
    #[serde(skip)]
    pub source: Option<Box<dyn std::error::Error + Send + Sync + 'static>>,
}

impl HaulError {
    /// An error of the given kind, with no fix or next actions yet.
    pub fn new(code: ErrorCode, message: impl Into<String>) -> Self {
        Self {
            code,
            message: message.into(),
            fix: None,
            next_actions: Vec::new(),
            source: None,
        }
    }

    /// A problem in haul.yaml, a `.env` file or a placeholder. Exits 3.
    pub fn config(message: impl Into<String>) -> Self {
        Self::new(ErrorCode::Config, message)
    }

    /// Rejected credentials or a missing connector secret. Exits 2.
    pub fn auth(message: impl Into<String>) -> Self {
        Self::new(ErrorCode::Auth, message)
    }

    /// A source or destination that cannot be reached or opened.
    pub fn connection(message: impl Into<String>) -> Self {
        Self::new(ErrorCode::Connection, message)
    }

    /// Input that does not hold together, including CLI usage errors. Exits 3.
    pub fn validation(message: impl Into<String>) -> Self {
        Self::new(ErrorCode::Validation, message)
    }

    /// A catalog that cannot be read.
    pub fn discovery(message: impl Into<String>) -> Self {
        Self::new(ErrorCode::Discovery, message)
    }

    /// A failure reading rows from a source.
    pub fn extract(message: impl Into<String>) -> Self {
        Self::new(ErrorCode::Extract, message)
    }

    /// A failure writing to a destination.
    pub fn load(message: impl Into<String>) -> Self {
        Self::new(ErrorCode::Load, message)
    }

    /// Sync state that cannot be read, written or trusted.
    pub fn state(message: impl Into<String>) -> Self {
        Self::new(ErrorCode::State, message)
    }

    /// A mode or feature this source, destination or build does not offer.
    pub fn unsupported(message: impl Into<String>) -> Self {
        Self::new(ErrorCode::Unsupported, message)
    }

    /// An unexpected failure: io, serialization, Arrow, or a bug.
    pub fn internal(message: impl Into<String>) -> Self {
        Self::new(ErrorCode::Internal, message)
    }

    /// Sets the sentence that says how to fix it, replacing any earlier one.
    pub fn with_fix(mut self, fix: impl Into<String>) -> Self {
        self.fix = Some(fix.into());
        self
    }

    /// Appends a command worth running next.
    pub fn with_next_action(mut self, action: impl Into<String>) -> Self {
        self.next_actions.push(action.into());
        self
    }

    /// Keeps the underlying error for logs and `Error::source`.
    pub fn with_source(mut self, source: impl std::error::Error + Send + Sync + 'static) -> Self {
        self.source = Some(Box::new(source));
        self
    }

    pub fn exit_code(&self) -> i32 {
        self.code.exit_code()
    }
}

impl fmt::Display for HaulError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.message)?;
        if let Some(fix) = &self.fix {
            write!(f, " Fix: {fix}")?;
        }
        Ok(())
    }
}

impl std::error::Error for HaulError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        self.source.as_deref().map(|e| e as &(dyn std::error::Error + 'static))
    }
}

impl From<std::io::Error> for HaulError {
    fn from(e: std::io::Error) -> Self {
        HaulError::internal(format!("io error: {e}")).with_source(e)
    }
}

impl From<serde_yaml::Error> for HaulError {
    fn from(e: serde_yaml::Error) -> Self {
        HaulError::config(format!("invalid yaml: {e}"))
            .with_fix("Check the indentation and keys against examples/haul.yaml.")
            .with_source(e)
    }
}

impl From<serde_json::Error> for HaulError {
    fn from(e: serde_json::Error) -> Self {
        HaulError::internal(format!("json error: {e}")).with_source(e)
    }
}

impl From<arrow::error::ArrowError> for HaulError {
    fn from(e: arrow::error::ArrowError) -> Self {
        HaulError::internal(format!("arrow error: {e}")).with_source(e)
    }
}

/// The result every fallible function in the workspace returns.
pub type Result<T> = std::result::Result<T, HaulError>;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn exit_codes_follow_the_contract() {
        assert_eq!(HaulError::auth("x").exit_code(), 2);
        assert_eq!(HaulError::validation("x").exit_code(), 3);
        assert_eq!(HaulError::config("x").exit_code(), 3);
        assert_eq!(HaulError::extract("x").exit_code(), 1);
    }

    #[test]
    fn serializes_without_the_source() {
        let e = HaulError::load("boom").with_fix("retry").with_next_action("haul run x");
        let json = serde_json::to_value(&e).unwrap();
        assert_eq!(json["code"], "load");
        assert_eq!(json["fix"], "retry");
        assert_eq!(json["next_actions"][0], "haul run x");
        assert!(json.get("source").is_none());
    }
}
