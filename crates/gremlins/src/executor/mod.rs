//! The executor runtime layer.
//!
//! A private `ownership` parent confines writable backing acquisition to its
//! two children, publicly available as `executor::gremlin` and `executor::state`.
//! [`state`] owns physical construction, observations, resolver selection and
//! handoff; [`gremlin`] owns logical run selection and retains backing authority.
//! Mutating a run requires a writable [`gremlin::Gremlin`], opened or created only
//! while holding that run ID's lock in the run registry; views and projections
//! remain read-only. See "Run-ID exclusion" in `executor/AGENTS.md`.
//!
//! [`gremlin`] owns the [`gremlin::Gremlin`] handle — id validation, environment resolution,
//! fresh launch, reopening, and child construction. Parallel holds the child's ID
//! lock through setup and registration. [`run`] owns the sequential
//! run loop that walks a definition's stages and drives each
//! one through its guard, scope, and bail bookkeeping.

#[cfg(test)]
pub(crate) use gremlin::accounting_test_support;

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

/// Byte-stable classification stored in a stage's bail record.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum BailClass {
    ReviewerRequestedChanges,
    Security,
    Secrets,
    Other,
}

impl BailClass {
    fn from_token(token: &str) -> Option<Self> {
        [
            Self::ReviewerRequestedChanges,
            Self::Security,
            Self::Secrets,
            Self::Other,
        ]
        .into_iter()
        .find(|class| class.as_str() == token)
    }

    fn as_str(self) -> &'static str {
        match self {
            Self::ReviewerRequestedChanges => "reviewer_requested_changes",
            Self::Security => "security",
            Self::Secrets => "secrets",
            Self::Other => "other",
        }
    }
}

/// Why a gremlin run failed.
///
/// The variants distinguish stage and bootstrap failures, requested bails,
/// cancellation, and lower-layer I/O, state, accounting, or diagnostic errors.
/// Stage failures identify the stage; accounting failures retain typed causes.
/// Terminal publication and finalization wrappers preserve completion failures.
#[derive(Debug, Error)]
pub enum RunError {
    /// The definition asked to bail; the reason is the operator-facing message.
    #[error("{reason}")]
    Bail { class: BailClass, reason: String },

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

    /// A failure with no more specific home: a bad gremlin id, an unloadable
    /// definition, or a state directory that is missing or malformed.
    #[error("{0}")]
    Message(String),

    /// A filesystem or process failure.
    #[error(transparent)]
    Io(#[from] std::io::Error),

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
                class: BailClass::Other,
                reason: format!("artifact not bound: {key:?}"),
            },
            other => Self::stage_failed(stage, other),
        }
    }

    pub(crate) fn client_run(error: ClientError, stage: &str) -> Self {
        match error {
            ClientError::Bail { reason } => Self::Bail {
                class: BailClass::Other,
                reason,
            },
            ClientError::Cancelled => Self::Cancelled,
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
mod outputs;
pub mod parallel;
mod project_guidance;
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
