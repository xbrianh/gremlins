//! The executor runtime layer.
//!
//! A private `ownership` parent confines writable backing acquisition to its
//! two children, publicly available as `executor::gremlin` and `executor::state`.
//! [`state`] owns physical construction, observations, resolver selection and
//! handoff; [`gremlin`] owns logical run selection and retains backing authority.
//! Callers use named claimed operations such as `open_claimed`, `put_claimed_artifact`
//! and `remove_claimed`; the registry alone issues the inactive claim. Visibility
//! is not a reservation or claim, and views and projections remain read-only.
//!
//! [`gremlin`] owns the [`gremlin::Gremlin`] handle — id validation, environment resolution,
//! fresh launch, claimed reopening, and claimed child construction. Parallel
//! retains the destination claim through setup and hands it with the prepared
//! worker to the issuing registry for registration. [`run`] owns the sequential
//! run loop that walks a definition's stages and drives each
//! one through its guard, scope, and bail bookkeeping.

#[cfg(test)]
#[path = "accounting_support_tests.rs"]
pub(crate) mod accounting_test_support;

use serde_json::{Map, Value};
use thiserror::Error;

use self::accounting::AccountingError;
use crate::clients::backend::ClientError;
use crate::executor::state::contracts::StateError;

/// Read a string field from a JSON object, defaulting to `""`.
pub(crate) fn str_field(map: &Map<String, Value>, field: &str) -> String {
    map.get(field)
        .and_then(Value::as_str)
        .unwrap_or("")
        .to_string()
}

/// Why a gremlin run failed.
///
/// The variants are deliberately coarse: the run loop (M2/M3) reports a
/// stage-level failure as [`StageFailed`](RunError::StageFailed), a bootstrap
/// script that exits non-zero as [`BootstrapFailed`](RunError::BootstrapFailed),
/// and a requested bail as [`Bail`](RunError::Bail) — the three outcomes the
/// Python executor distinguished. The remaining variants carry through the
/// lower layers' errors unchanged.
#[derive(Debug, Error)]
pub enum RunError {
    /// The definition asked to bail; the reason is the operator-facing message.
    #[error("{reason}")]
    Bail { reason: String },

    /// A bootstrap command exited non-zero.
    #[error("bootstrap failed (exit {exit_code}): {stderr}")]
    BootstrapFailed { exit_code: i32, stderr: String },

    /// A stage failed, named so the operator knows where.
    #[error("stage {stage}: {message}")]
    StageFailed {
        stage: String,
        message: String,
        #[source]
        source: Option<Box<AccountingError>>,
    },

    /// A git operation failed.
    #[error("{message}")]
    Git { message: String },

    /// A failure with no more specific home: a bad gremlin id, an unloadable
    /// definition, or a state directory that is missing or malformed.
    #[error("{0}")]
    Message(String),

    /// A filesystem or process failure.
    #[error(transparent)]
    Io(#[from] std::io::Error),

    /// A model client failed.
    #[error(transparent)]
    Client(#[from] ClientError),

    /// The operator cancelled the agent loop.
    #[error("cancelled")]
    Cancelled,

    #[error(transparent)]
    TerminalPublication(Box<RunError>),

    #[error("{primary}; finalization failed: {secondary}")]
    Finalization {
        #[source]
        primary: Box<RunError>,
        secondary: Box<RunError>,
    },

    /// Native usage accounting failed.
    #[error(transparent)]
    Accounting(#[from] AccountingError),

    /// `state.json` I/O failed.
    #[error(transparent)]
    State(#[from] StateError),
}

impl RunError {
    pub(crate) fn with_finalization(self, secondary: RunError) -> Self {
        Self::Finalization {
            primary: Box::new(self),
            secondary: Box::new(secondary),
        }
    }

    pub(crate) fn accounting_conflict_request_id(&self) -> Option<&str> {
        match self {
            Self::StageFailed {
                source: Some(error),
                ..
            } => error.accounting_conflict_request_id(),
            Self::Accounting(error) => error.accounting_conflict_request_id(),
            Self::TerminalPublication(error) => error.accounting_conflict_request_id(),
            Self::Finalization { primary, secondary } => primary
                .accounting_conflict_request_id()
                .or_else(|| secondary.accounting_conflict_request_id()),
            _ => None,
        }
    }

    pub(crate) fn accounting_failed(stage: &str, error: AccountingError) -> Self {
        Self::StageFailed {
            stage: stage.to_owned(),
            message: error.to_string(),
            source: Some(Box::new(error)),
        }
    }

    pub(crate) fn artifact_resolution(
        error: crate::artifacts::resolve::ResolveError,
        stage: &str,
    ) -> Self {
        match error {
            crate::artifacts::resolve::ResolveError::MissingArtifact(key) => Self::Bail {
                reason: format!("artifact not bound: {key:?}"),
            },
            other => Self::stage_failed(stage, other),
        }
    }

    pub(crate) fn client_run(error: ClientError, stage: &str) -> Self {
        match error {
            ClientError::Bail { reason } => Self::Bail { reason },
            ClientError::Cancelled => Self::Cancelled,
            // Preserve the terminal error type rather than treating it as a
            // stage failure eligible for retry.
            error @ ClientError::HookFailed { .. } => Self::Client(error),
            other => Self::stage_failed(stage, other),
        }
    }

    pub(crate) fn stage_failed(stage: &str, error: impl ToString) -> Self {
        Self::StageFailed {
            stage: stage.to_string(),
            message: error.to_string(),
            source: None,
        }
    }
}

pub(crate) fn stage_failed(stage: &str, error: impl ToString) -> RunError {
    RunError::stage_failed(stage, error)
}

#[cfg(test)]
#[path = "accounting_error_tests.rs"]
mod accounting_error_tests;
#[cfg(test)]
mod cursor_tests;
#[cfg(test)]
mod resume_dispatch_tests;

pub mod accounting;
pub mod agent_runner;
pub mod bootstrap;
pub(crate) mod chat_conversation;
mod checkout;
pub mod daemon_log_level;
pub(crate) mod dsl_done;
pub mod exec_runner;
#[path = "."]
mod ownership {
    pub mod gremlin;
    pub mod state;
}
pub use ownership::{gremlin, state};
pub(crate) mod model_resolution;
pub mod parallel;
mod project_guidance;
pub mod protected_publication;
pub mod run;
pub mod run_agent;
pub mod run_exec;
pub(crate) mod run_log;
#[cfg(test)]
mod scratchpad_tests;
pub mod socket;
pub(crate) mod stage_boundary;
#[cfg(test)]
mod stage_invocation_tests;
pub mod supervisor;
pub mod vars;

#[cfg(test)]
pub(crate) use gremlin::test_harness;

pub(crate) mod rewind;
