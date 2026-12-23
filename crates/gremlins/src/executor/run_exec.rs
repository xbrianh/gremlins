//! Exec stage runner.
//!
//! [`run_exec`] orchestrates worker-owned preparation and log access, shell
//! execution, checkout verification and worker-owned output publication.
//! Backing access and checkout selection live in `gremlin::primitives`; leaf
//! preparation, shell mechanics and verification live in `exec_runner`.

use indexmap::IndexMap;

use crate::definition::ExecutorStage;
use crate::events::{emit_corr_event, EventKind};
use crate::executor::exec_runner::{commit_exec, exec_commit_err, run_shell};
use crate::executor::gremlin::Gremlin;
use crate::executor::stage_boundary::StageInvocation;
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
    let loop_iter = gremlin.loop_iter.clone();

    let msg = "exec: preparing".to_string();
    emit_corr_event(&invocation.corr_id(), EventKind::info(msg));

    let (mut prepared, mut checkout) = gremlin
        .prepare_exec_primitive(exec, &framework_subs, &loop_iter)
        .await?;

    prepared.cwd = gremlin.cwd();
    prepared.artifact_dir = checkout.artifact_dir().to_path_buf();
    prepared.env = gremlin.env.clone();
    prepared.base_env = gremlin.runtime_config.base_process_env.clone();
    prepared.gremlin_id = Some(gremlin.id().to_string());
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

    let produced_keys = commit_exec(&prepared, &mut checkout)
        .await
        .map_err(|error| exec_commit_err(error, &prepared.name))?;

    gremlin
        .publish_primitive_outputs(checkout, &produced_keys, |error| {
            RunError::stage_failed(&prepared.name, error)
        })
        .await?;

    Ok(())
}
