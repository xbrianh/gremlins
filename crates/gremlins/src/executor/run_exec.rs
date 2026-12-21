//! Exec stage runner.
//!
//! [`run_exec`] drives a single exec stage from preparation through shell
//! execution to artifact commit.

use indexmap::IndexMap;

use crate::artifacts::resolve::collect_checkout_keys;
use crate::definition::ExecutorStage;
use crate::events::{emit_corr_event, EventKind};
use crate::executor::exec_runner::{
    commit_exec, exec_commit_err, exec_prepare_err, prepare_exec, run_shell,
};
use crate::executor::gremlin::Gremlin;
use crate::executor::stage_boundary::StageInvocation;
use crate::executor::state::contracts::Checkout;
use crate::executor::RunError;
use crate::model_uri::ModelURI;

// ---------------------------------------------------------------------------
// Exec
// ---------------------------------------------------------------------------

pub(crate) async fn run_exec(
    node: &ExecutorStage,
    gremlin: &mut Gremlin,
    invocation: &StageInvocation,
    _enclosing_model: Option<&ModelURI>,
    _enclosing_task_models: Option<&IndexMap<String, String>>,
) -> Result<(), RunError> {
    let ExecutorStage::Exec {
        stage: exec,
        model: _stage_model,
        task_models: _task_models,
        ..
    } = node
    else {
        unreachable!("run_exec is only called for exec stages")
    };

    let framework_subs = gremlin.framework_subs(&exec.name);
    let _attempt = gremlin.state.read_str("attempt");
    let loop_iter = gremlin.loop_iter.clone();

    let msg = "exec: preparing".to_string();
    emit_corr_event(&invocation.corr_id(), EventKind::info(msg));

    // Compute checkout keys from outputs_map + filepath interpolation map.
    let checkout_keys = collect_checkout_keys(
        gremlin.state.store_ref(),
        &exec.interpolation_map,
        &exec.outputs_map,
        &exec.options,
        &loop_iter,
        &framework_subs,
    )
    .await
    .map_err(|error| RunError::artifact_resolution(error, &exec.name))?;

    let Checkout {
        store: local_registry,
        artifact_dir,
    } = gremlin
        .state
        .checkout_registry(&checkout_keys)
        .await
        .map_err(|error| RunError::stage_failed(&exec.name, error))?;

    let mut prepared = prepare_exec(
        exec,
        gremlin.state.store_ref(),
        local_registry.as_ref(),
        &loop_iter,
        &framework_subs,
    )
    .await
    .map_err(|e| exec_prepare_err(e, &exec.name))?;

    prepared.cwd = gremlin.cwd();
    prepared.artifact_dir = artifact_dir;
    prepared.env = gremlin.env.clone();
    prepared.base_env = gremlin.runtime_config.base_process_env.clone();
    prepared.gremlin_id = Some(gremlin.id.to_string());
    prepared.output_corr_id = invocation.corr_id();

    if !prepared.cmds.is_empty() {
        emit_corr_event(
            &invocation.corr_id(),
            EventKind::info(format!("exec: running {} command(s)", prepared.cmds.len())),
        );
        let writer = gremlin.exec_log_writer(&prepared.name).await;
        // Shell failures stay errors; even produced outputs must remain private.
        run_shell(&prepared, writer)
            .await
            .map_err(|error| RunError::stage_failed(&prepared.name, error))?;
    }

    if gremlin
        .cancel_token
        .as_ref()
        .is_some_and(|token| token.is_cancelled())
    {
        return Err(RunError::Cancelled);
    }

    let produced_keys = commit_exec(&prepared, local_registry.as_ref())
        .await
        .map_err(|error| exec_commit_err(error, &prepared.name))?;

    if gremlin
        .cancel_token
        .as_ref()
        .is_some_and(|token| token.is_cancelled())
    {
        return Err(RunError::Cancelled);
    }
    // Publish outputs and progress in one durable snapshot.
    gremlin
        .state
        .store_ref()
        .publish_stage_outputs_cancellable(
            local_registry.as_ref(),
            &produced_keys,
            &crate::executor::state::progress::primitive_cursor_path(gremlin.state.store_ref()),
            gremlin.cancel_token.clone(),
        )
        .await
        .map_err(|error| RunError::stage_failed(&prepared.name, error))?;

    Ok(())
}
