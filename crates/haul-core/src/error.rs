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
    /// Stopped by Ctrl-C or a termination signal.
    Interrupted,
}

impl ErrorCode {
    /// The process exit code this kind of error ends with (see [`exit`]).
    pub fn exit_code(self) -> u8 {
        match self {
            ErrorCode::Auth => exit::AUTH,
            ErrorCode::Validation | ErrorCode::Config => exit::VALIDATION,
            ErrorCode::Interrupted => exit::INTERRUPTED,
            ErrorCode::Connection
            | ErrorCode::Discovery
            | ErrorCode::Extract
            | ErrorCode::Load
            | ErrorCode::State
            | ErrorCode::Unsupported
            | ErrorCode::Internal => exit::ERROR,
        }
    }
}

/// Process exit codes. `docs/cli-contract.md` is the contract; agents branch
/// on these, so a code never changes meaning.
pub mod exit {
    /// Success.
    pub const OK: u8 = 0;
    /// An error, or a failed stream, model or test.
    pub const ERROR: u8 = 1;
    /// Authentication failed or a secret is missing.
    pub const AUTH: u8 = 2;
    /// A validation or config error, including a bad flag or argument.
    pub const VALIDATION: u8 = 3;
    /// A destructive command needs `--confirm`; the JSON carries `confirm_command`.
    pub const CONFIRMATION_REQUIRED: u8 = 4;
    /// Ctrl-C: 128 plus SIGINT, the shell convention. A process stopped by a
    /// signal ends by that signal, so SIGTERM shows as 143.
    pub const INTERRUPTED: u8 = 130;

    /// [`OK`] when everything succeeded, [`ERROR`] otherwise.
    pub fn status(ok: bool) -> u8 {
        if ok { OK } else { ERROR }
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
    /// True when trying again may work: a dropped connection, a server that is
    /// restarting. Never serialized; the engine acts on it.
    #[serde(skip)]
    pub transient: bool,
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
            transient: false,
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

    /// Says whether trying again may work.
    pub fn with_transient(mut self, transient: bool) -> Self {
        self.transient = transient;
        self
    }

    /// Keeps the underlying error for logs and `Error::source`.
    pub fn with_source(mut self, source: impl std::error::Error + Send + Sync + 'static) -> Self {
        self.source = Some(Box::new(source));
        self
    }

    /// The process exit code this error ends with.
    pub fn exit_code(&self) -> u8 {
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

impl From<crate::yaml::Error> for HaulError {
    fn from(e: crate::yaml::Error) -> Self {
        HaulError::config(format!("invalid yaml: {}", crate::yaml::describe(&e)))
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
        assert_eq!(HaulError::new(ErrorCode::Interrupted, "x").exit_code(), 130);
        assert_eq!(exit::status(true), exit::OK);
        assert_eq!(exit::status(false), exit::ERROR);
    }

    #[test]
    fn serializes_without_the_source() {
        let e = HaulError::load("boom")
            .with_fix("retry")
            .with_next_action("haul sync x");
        let json = serde_json::to_value(&e).unwrap();
        assert_eq!(json["code"], "load");
        assert_eq!(json["fix"], "retry");
        assert_eq!(json["next_actions"][0], "haul sync x");
        assert!(json.get("source").is_none());
    }
}
