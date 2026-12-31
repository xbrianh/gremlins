//! Child gremlin lifecycle: channel setup, task spawning, log writing, and terminal reap.

use futures::FutureExt;

use crate::clients::client::Client;
use crate::clients::interactive::{InteractiveHandle, InteractiveSessionFactory};
use crate::executor::gremlin::Gremlin;
use crate::executor::run::RunCompletion;
use crate::executor::run_log::RunLog;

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
) -> (RunCompletion, Gremlin) {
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
            let completion = match gremlin.report_run_error(&error.to_string()) {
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
    let completion = result.unwrap_or_else(|error| {
        // The owner has already emitted all diagnostics, including recording failures.
        match gremlin.report_run_error(&error.to_string()) {
            Ok(()) | Err(_) => RunCompletion::Exit(1),
        }
    });
    (completion, gremlin)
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
