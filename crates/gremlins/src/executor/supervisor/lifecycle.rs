//! Child gremlin lifecycle: channel setup, task spawning, log writing, and terminal reap.

use futures::FutureExt;

use crate::clients::client::Client;
use crate::clients::interactive::{InteractiveHandle, InteractiveSessionFactory};
use crate::executor::gremlin::Gremlin;
use crate::executor::run::RunCompletion;
use crate::executor::run_log::RunLog;
use crate::executor::RunError;
use gremlins_state::contracts::StateError;

/// Set up interactive channels and the run-owned log.
pub(crate) fn setup_gremlin_channels(gremlin: &mut Gremlin) -> (InteractiveHandle, RunLog) {
    let (sessions, interactive_handle) = InteractiveSessionFactory::new();
    gremlin.attach_interactive_sessions(sessions);

    let log = gremlin.install_registered_run_log();
    (interactive_handle, log)
}

pub(crate) async fn run_gremlin_task(
    mut gremlin: Gremlin,
    resume_from: Option<&str>,
) -> (RunCompletion, Gremlin, Option<StateError>) {
    // Catch unwinds while retaining the gremlin and its accounting collector.
    let result = std::panic::AssertUnwindSafe(gremlin.drive_registered(resume_from))
        .catch_unwind()
        .await
        .unwrap_or_else(|_| {
            Err(crate::executor::RunError::Message(
                "run task panicked".into(),
            ))
        });
    let result = match result {
        Ok((Ok(RunCompletion::Bail), Err(error))) => {
            let recording_failed = error.recording_failed();
            let error = crate::executor::RunError::from(error);
            let completion = match gremlin.report_run_error(&error.to_string()).await {
                Ok(()) if !recording_failed => RunCompletion::Bail,
                Ok(()) | Err(_) => RunCompletion::Exit(1),
            };
            Ok(completion)
        }
        Ok((outcome, finish_result)) => Gremlin::complete_run(
            outcome,
            finish_result.map_err(crate::executor::RunError::from),
        ),
        Err(primary) => match gremlin.flush_accounting().await {
            Ok(()) => Err(primary),
            Err(secondary) => Err(primary.with_finalization(secondary.into())),
        },
    };
    match result {
        Ok(completion) => (completion, gremlin, None),
        Err(error) => {
            // The owner has already emitted all diagnostics, including recording failures.
            match gremlin.report_run_error(&error.to_string()).await {
                Ok(()) | Err(_) => {}
            }
            (RunCompletion::Exit(1), gremlin, storage_error(error))
        }
    }
}

fn storage_error(error: RunError) -> Option<StateError> {
    match error {
        RunError::State(error) => Some(error),
        RunError::TerminalPublication(error) => storage_error(*error),
        error @ RunError::Finalization { .. } if contains_storage_error(&error) => {
            Some(StateError::Other(error.to_string()))
        }
        _ => None,
    }
}

fn contains_storage_error(error: &RunError) -> bool {
    match error {
        RunError::State(_) => true,
        RunError::TerminalPublication(error) => contains_storage_error(error),
        RunError::Finalization { primary, secondary } => {
            contains_storage_error(primary) || contains_storage_error(secondary)
        }
        _ => false,
    }
}

// ── Terminal reap ──────────────────────────────────────────────────────

/// Reap the client recorded on the completed attempt, without reopening by ID.
pub(crate) fn reap_client_for(id: &str, spec: &str) {
    if spec.is_empty() {
        return;
    }
    match Client::parse(spec) {
        Ok(client) => client.reap_all(id),
        Err(e) => log::warn!("reap_client_for {id}: failed to parse model spec {spec:?}: {e}"),
    }
}

#[cfg(test)]
#[path = "lifecycle_tests.rs"]
mod tests;
