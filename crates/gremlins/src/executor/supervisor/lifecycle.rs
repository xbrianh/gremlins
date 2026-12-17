//! Child gremlin lifecycle: channel setup, task spawning, log writing, and terminal reap.

use futures::FutureExt;

use crate::clients::client::Client;
use crate::clients::interactive::{InteractiveHandle, InteractiveSessionFactory};
use crate::executor::gremlin::Gremlin;
use crate::executor::run::RunCompletion;
use crate::executor::run_log::RunLog;
use crate::executor::state;

use crate::events::{emit_corr_event, init_bus, CorrId, EventKind, SubscriberRegistration};

/// Set up interactive channels and the run-owned log.
pub(crate) fn setup_gremlin_channels(gremlin: &mut Gremlin) -> (InteractiveHandle, RunLog) {
    let (sessions, interactive_handle) = if gremlin.state.read_str("kind") == "chat" {
        InteractiveSessionFactory::for_chat()
    } else {
        InteractiveSessionFactory::for_pipeline()
    };
    interactive_handle.set_input_registry(gremlin.execution_inputs.clone());
    sessions.set_run_id(gremlin.id.to_string());
    gremlin.interactive_sessions = Some(sessions);
    gremlin.is_daemon_run = true;

    let store = gremlin.state.store_handle();
    let run_id = gremlin.id.to_string();

    // The run prefix includes descendants; persist their original records too.
    let (log_sub, log_rx) = init_bus()
        .subscribe(SubscriberRegistration::lossless(
            CorrId::new().with_run(&run_id),
        ))
        .expect("lossless subscription cannot fail");

    let log = RunLog::start(store, run_id, Some((log_sub, log_rx)));
    gremlin.run_log = Some(log.clone());
    (interactive_handle, log)
}

pub(crate) async fn run_gremlin_task(
    mut gremlin: Gremlin,
    resume_from: Option<&str>,
) -> (RunCompletion, Gremlin) {
    // Catch unwinds while retaining the gremlin and its accounting collector.
    let result = std::panic::AssertUnwindSafe(gremlin.drive_run(resume_from))
        .catch_unwind()
        .await;
    let result = match result {
        Ok(Ok((Ok(RunCompletion::Bail), Err(error)))) => {
            record_run_error(
                gremlin.id.as_str(),
                &gremlin.state.store_handle(),
                &error.to_string(),
            );
            Ok(RunCompletion::Bail)
        }
        Ok(Ok((outcome, finish_result))) => Gremlin::complete_run(outcome, finish_result),
        Ok(Err(error)) => Err(error),
        Err(_) => Err(crate::executor::RunError::Message(
            "run task panicked".into(),
        )),
    };
    let mut completion = result.unwrap_or_else(|error| {
        record_run_error(
            gremlin.id.as_str(),
            &gremlin.state.store_handle(),
            &error.to_string(),
        );
        RunCompletion::Exit(1)
    });
    if let Err(error) = gremlin.flush_accounting().await {
        record_run_error(
            gremlin.id.as_str(),
            &gremlin.state.store_handle(),
            &format!("accounting flush failed: {error}"),
        );
        if completion != RunCompletion::Bail {
            completion = RunCompletion::Exit(1);
        }
    }
    (completion, gremlin)
}

/// Persist and publish failures before the terminal state is exposed.
pub(super) fn record_run_error(id: &str, store: &super::run_registry::StoreHandle, detail: &str) {
    state::record_stage_error(store.as_ref(), "other", detail);
    emit_corr_event(
        &CorrId::new().with_run(id),
        EventKind::log_line(crate::events::LogLevel::Error, format!("error: {detail}")),
    );
}

// ── Terminal reap ──────────────────────────────────────────────────────

pub(crate) fn reap_client_for(id: &str) {
    let spec = state::StateData::open(id)
        .map(|sd| sd.read_str("model"))
        .unwrap_or_default();
    if spec.is_empty() {
        return;
    }
    match Client::parse(&spec) {
        Ok(client) => client.reap_all(id),
        Err(e) => log::warn!("reap_client_for {id}: failed to parse model spec {spec:?}: {e}"),
    }
}

#[cfg(test)]
#[path = "lifecycle_tests.rs"]
mod tests;
