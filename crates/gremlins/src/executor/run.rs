//! Sequential stage run loop: one gremlin, one stage at a time.
//!
//! [`Gremlin::run`] walks the definition's stages and drives each through
//! [`run_stage`]. Parallel groups delegate to [`run_parallel`].

#[cfg(test)]
use std::collections::HashMap;

use serde_json::Value;

use crate::config;
use crate::core::text::truncate;
#[cfg(test)]
use crate::core::text::truncate_tail;
use crate::definition::ExecutorStage;
use crate::executor::bootstrap::run_definition_bootstrap;
use crate::executor::gremlin::Gremlin;
#[cfg(test)]
use crate::executor::gremlin::GremlinConfig;
#[cfg(test)]
use crate::executor::model_resolution::resolve_model_spec;
use crate::executor::model_resolution::AgentClient;
use crate::executor::parallel::run_parallel;
use crate::model_uri::ModelURI;

use crate::events::{emit_corr_event, CorrId, EventKind};
use crate::executor::stage_boundary::{stage_key, stage_path, StageInvocation};
use crate::executor::state::contracts::StateStore;
#[cfg(test)]
use crate::executor::state::contracts::ACTIVE_INVOCATIONS;
use crate::executor::state::progress::{cursor_frame, sequence_cursor_path};
use crate::executor::RunError;
use indexmap::IndexMap;

pub(crate) fn validate_resume_cursor(
    stages: &[crate::stage_spec::node::StageSpec],
    cursor: &Value,
) -> Result<(), String> {
    let stage = stages
        .iter()
        .find(|stage| Some(stage.name()) == cursor["name"].as_str())
        .ok_or("resume cursor names an unknown stage")?;
    validate_frame(stage, cursor)
}

fn validate_frame(stage: &crate::stage_spec::node::StageSpec, frame: &Value) -> Result<(), String> {
    use crate::stage_spec::node::StageSpec;
    let kind = match stage {
        StageSpec::Agent { .. } => "agent",
        StageSpec::Exec { .. } => "exec",
        StageSpec::Sequence { .. } => "sequence",
        StageSpec::Parallel { .. } => "parallel",
    };
    if frame["name"].as_str() != Some(stage.name())
        || frame["type"].as_str() != Some(kind)
        || frame["done"].as_bool().is_none()
    {
        return Err("invalid or unrunnable resume cursor".into());
    }
    if frame["done"] == true && frame.get("child").is_some() {
        return Err("completed cursor still has a pending child".into());
    }
    if let StageSpec::Sequence {
        body,
        max_iterations,
        ..
    } = stage
    {
        let iteration = frame["iteration"]
            .as_u64()
            .ok_or("invalid cursor iteration")?;
        let index = frame["child_index"]
            .as_u64()
            .ok_or("invalid cursor child index")? as usize;
        if iteration == 0 || iteration > u64::from((*max_iterations).max(1)) || index > body.len() {
            return Err("resume cursor is outside sequence bounds".into());
        }
        if let Some(child) = frame.get("child") {
            if child["done"] == true {
                return Err("completed sequence child was not advanced".into());
            }
            validate_frame(
                body.get(index)
                    .ok_or("cursor child past sequence boundary")?,
                child,
            )?;
        }
    } else if frame.get("child").is_some() {
        return Err("unexpected cursor child".into());
    }
    Ok(())
}

fn resume_frame(gremlin: &Gremlin, depth: usize) -> Option<&Value> {
    let mut frame = gremlin.resume_cursor.as_ref()?;
    for _ in 0..depth {
        frame = frame.get("child")?;
    }
    Some(frame)
}

fn prepare_child_cursor(
    gremlin: &mut Gremlin,
    stage: &ExecutorStage,
    depth: usize,
    index: usize,
    iteration: u32,
) -> Result<(), RunError> {
    if resume_frame(gremlin, depth).is_some_and(|frame| {
        frame["child_index"].as_u64() == Some(index as u64)
            && frame["iteration"].as_u64() == Some(u64::from(iteration))
            && frame.get("child").is_some()
    }) {
        return Ok(());
    }
    gremlin.resume_cursor = None;
    set_sequence_position(gremlin, stage, depth, index, iteration)
}

// ---------------------------------------------------------------------------
// Scope bookkeeping
// ---------------------------------------------------------------------------

/// Whether `key` is registered, accepting both a bare key and its `artifact://` URI:
/// guards and stop conditions are spelled either way in the wild.
async fn is_registered_uri(state: &dyn StateStore, key: &str) -> bool {
    state.data_uri(key).await.is_ok() || state.data_uri(&format!("artifact://{key}")).await.is_ok()
}

/// An unavailable loop reference is false, never a literal registry key.
async fn skip_guard_exists(state: &dyn StateStore, text: &str, scope: &str) -> bool {
    let Some(key) = crate::artifacts::loop_refs::replace_loop_references(text, scope) else {
        return false;
    };
    !key.is_empty() && is_registered_uri(state, &key).await
}

fn set_sequence_position(
    gremlin: &Gremlin,
    stage: &ExecutorStage,
    depth: usize,
    index: usize,
    iteration: u32,
) -> Result<(), RunError> {
    let mut frame = cursor_frame(stage);
    frame["child_index"] = index.into();
    frame["iteration"] = iteration.into();
    frame["admitted"] = true.into();
    gremlin.enter_cursor(&sequence_cursor_path(depth), frame)?;
    Ok(())
}

/// Run one top-level stage.
pub(crate) async fn run_stage(
    stage: &ExecutorStage,
    gremlin: &mut Gremlin,
) -> Result<(), RunError> {
    run_stage_scoped(stage, gremlin, "", &[], None, None, None).await
}

/// Run an already-announced chat invocation with its exact resolved selection.
pub(crate) async fn run_chat_stage_with_client(
    stage: &ExecutorStage,
    gremlin: &mut Gremlin,
    invocation: StageInvocation,
    client: Option<Result<AgentClient, RunError>>,
) -> Result<(), RunError> {
    run_stage_scoped(
        stage,
        gremlin,
        "",
        &[],
        None,
        None,
        Some((invocation, client)),
    )
    .await
}

#[cfg(test)]
pub(crate) async fn run_chat_stage(
    stage: &ExecutorStage,
    gremlin: &mut Gremlin,
    invocation: StageInvocation,
) -> Result<(), RunError> {
    let client = if matches!(stage, ExecutorStage::Agent { .. }) {
        Some(
            gremlin
                .resolve_agent_client(stage, gremlin.enclosing_model.as_ref())
                .await,
        )
    } else {
        None
    };
    run_chat_stage_with_client(stage, gremlin, invocation, client).await
}

/// Run one stage under `scope`.
///
/// `sequences` is the structural path of enclosing sequences. Its first
/// element is the display stage; the full path identifies the active leaf
/// and scopes token accounting independently of attempts and iterations.
async fn run_stage_scoped(
    stage: &ExecutorStage,
    gremlin: &mut Gremlin,
    scope: &str,
    sequences: &[&str],
    enclosing_model: Option<&ModelURI>,
    enclosing_task_models: Option<&IndexMap<String, String>>,
    invocation: Option<(StageInvocation, Option<Result<AgentClient, RunError>>)>,
) -> Result<(), RunError> {
    let cursor_path = sequence_cursor_path(sequences.len());
    if resume_frame(gremlin, sequences.len()).is_some_and(|frame| frame["done"] == true) {
        gremlin.complete_cursor(&cursor_path)?;
        gremlin.resume_cursor = None;
        return Ok(());
    }
    let resuming = resume_frame(gremlin, sequences.len()).is_some();
    if !resuming {
        gremlin.enter_cursor(&cursor_path, cursor_frame(stage))?;
    }
    let stage_usage_path = sequences.join("/");
    let invocation_path = stage_path(sequences, stage.name());
    let tm = gremlin.enclosing_task_models.clone();
    let enc_tm = enclosing_task_models.or(tm.as_ref());
    let m = gremlin.enclosing_model.clone();
    let enc_model = enclosing_model.or(m.as_ref());

    let top_level = scope.is_empty() && sequences.is_empty();
    let display_stage = sequences.first().copied();

    // Every dispatched stage gets boundaries, including stages omitted from display state.
    let (invocation, client) = match invocation {
        Some((invocation, client)) => (invocation, client),
        None => {
            // Retain errors as well as successful selections: execution must not
            // retry resolution after the lifecycle identity has been announced.
            let client = if matches!(stage, ExecutorStage::Agent { .. }) {
                Some(gremlin.resolve_agent_client(stage, enc_model).await)
            } else {
                None
            };
            let model = super::model_resolution::stage_event_model(client.as_ref());
            let invocation =
                StageInvocation::new_with_model(gremlin, &invocation_path, stage, None, model);
            (invocation, client)
        }
    };
    emit_corr_event(&invocation.corr_id(), EventKind::info("starting"));
    emit_corr_event(&invocation.corr_id(), EventKind::info("entering"));

    let runs_once = !matches!(stage, ExecutorStage::Sequence(seq) if seq.max_iterations > 1);
    if runs_once && !stage.skip_if_exists().is_empty() {
        let mut frame = resume_frame(gremlin, sequences.len())
            .cloned()
            .unwrap_or_else(|| cursor_frame(stage));
        let admitted = frame["admitted"] == true;
        if !admitted {
            if skip_guard_exists(
                gremlin.state.store_ref(),
                stage.skip_if_exists(),
                &gremlin.loop_iter,
            )
            .await
            {
                emit_corr_event(
                    &invocation.corr_id(),
                    EventKind::info("skipped (artifact exists)"),
                );
                gremlin.complete_cursor(&cursor_path)?;
                gremlin.resume_cursor = None;
                return Ok(());
            }
            frame["admitted"] = true.into();
            gremlin.enter_cursor(&cursor_path, frame)?;
        }
    }

    let is_leaf = matches!(
        stage,
        ExecutorStage::Agent { .. } | ExecutorStage::Exec { .. }
    );
    if is_leaf {
        emit_corr_event(
            &invocation.corr_id(),
            EventKind::StageTransition {
                stage: display_stage.unwrap_or(stage.name()).to_owned(),
                sub_stage: display_stage.map(|_| stage.name().to_owned()),
            },
        );
    }

    let result = match stage {
        ExecutorStage::Agent { .. } => {
            let client = client.expect("agent selection was resolved");
            if client.is_ok() {
                gremlin.ensure_accounting()?;
            }
            crate::executor::run_agent::run_agent_with_client(
                stage,
                gremlin,
                &invocation,
                client,
                enc_tm,
            )
            .await
        }
        ExecutorStage::Exec { .. } => {
            crate::executor::run_exec::run_exec(stage, gremlin, &invocation, enc_model, enc_tm)
                .await
        }
        ExecutorStage::Sequence(_) => {
            run_sequence(
                stage,
                gremlin,
                &invocation,
                scope,
                sequences,
                enc_model,
                enc_tm,
            )
            .await
        }
        ExecutorStage::Parallel { .. } => {
            run_parallel(
                stage,
                gremlin,
                &stage_usage_path,
                &cursor_path,
                enc_model,
                enc_tm,
            )
            .await
        }
        ExecutorStage::Done => Ok(()),
    };

    if result.is_ok() && (is_leaf || matches!(stage, ExecutorStage::Parallel { .. })) {
        gremlin.resume_cursor = None;
    }
    if result.is_ok() && !is_leaf {
        gremlin.resume_cursor = None;
        gremlin.complete_cursor(&cursor_path)?;
    }
    if top_level {
        let line = match &result {
            Err(RunError::Bail { reason }) => Some(format!("bailed: {reason}")),
            Err(RunError::StageFailed {
                stage: _, message, ..
            })
            | Err(RunError::Git { message })
            | Err(RunError::Message(message)) => Some(format!("error: {message}")),
            Err(RunError::BootstrapFailed { exit_code, stderr }) => Some(format!(
                "error: bootstrap failed (exit {exit_code}): {stderr}"
            )),
            Err(RunError::Io(error)) => Some(format!("error: {error}")),
            Err(RunError::Client(error)) => Some(format!("error: {error}")),
            Err(RunError::State(error)) => Some(format!("error: {error}")),
            Err(RunError::Cancelled) => Some("error: cancelled".into()),
            Err(error @ (RunError::Finalization { .. } | RunError::TerminalPublication(_))) => {
                Some(format!("error: {error}"))
            }
            Ok(()) => None,
        };
        if let Some(line) = line {
            emit_corr_event(&invocation.corr_id(), EventKind::info(line));
        }
    }
    result
}

// ---------------------------------------------------------------------------
// Sequence
// ---------------------------------------------------------------------------

/// Run a sequence's children in order, repeating when `max_iterations > 1`.
async fn run_sequence(
    node: &ExecutorStage,
    gremlin: &mut Gremlin,
    invocation: &StageInvocation,
    scope: &str,
    sequences: &[&str],
    enclosing_model: Option<&ModelURI>,
    enclosing_task_models: Option<&IndexMap<String, String>>,
) -> Result<(), RunError> {
    let ExecutorStage::Sequence(seq) = node else {
        unreachable!("run_sequence is only called for sequence stages")
    };

    let enclosing_model = seq.model.as_ref().or(enclosing_model);
    let merged =
        config::merge_task_models_runtime(None, enclosing_task_models, seq.task_models.as_ref());
    let enclosing_task_models = merged.as_ref();

    let key = stage_key(scope, &seq.name);
    let mut child_sequences = sequences.to_vec();
    child_sequences.push(&seq.name);
    let max_iterations = seq.max_iterations.max(1);
    let skip_guard = &seq.skip_if_exists;
    let saved_frame = resume_frame(gremlin, sequences.len()).cloned();
    let start_iteration = saved_frame
        .as_ref()
        .and_then(|f| f["iteration"].as_u64())
        .unwrap_or(1) as u32;
    let start_child = saved_frame
        .as_ref()
        .and_then(|f| f["child_index"].as_u64())
        .unwrap_or(0) as usize;

    let admitted = saved_frame
        .as_ref()
        .is_some_and(|frame| frame["admitted"] == true);

    // Non-repeating: run children once. Preparing each child persists the parent
    // position and admission before dispatch, including on unguarded sequences.
    if max_iterations == 1 {
        for (index, child) in seq.stages.iter().enumerate().skip(start_child) {
            prepare_child_cursor(gremlin, node, sequences.len(), index, 1)?;
            Box::pin(run_stage_scoped(
                child,
                gremlin,
                &key,
                &child_sequences,
                enclosing_model,
                enclosing_task_models,
                None,
            ))
            .await?;
        }
        return Ok(());
    }

    // Repeating: iteration loop.
    let saved_loop_iter = gremlin.loop_iter.clone();
    let mut outcome: Result<(), RunError> = Ok(());
    let mut stopped = false;

    for iteration in start_iteration..=max_iterations {
        gremlin.loop_iter = format!("{}~{}~{}", saved_loop_iter, seq.name, iteration);
        let loop_iter = gremlin.loop_iter.clone();

        // Guard before body: skip/stops if artifact exists.
        if !(admitted && iteration == start_iteration)
            && !skip_guard.is_empty()
            && skip_guard_exists(gremlin.state.store_ref(), skip_guard, &loop_iter).await
        {
            emit_corr_event(
                &invocation.corr_id(),
                EventKind::info(if iteration == 1 {
                    "skipped (artifact exists)"
                } else {
                    "stopped (artifact exists)"
                }),
            );
            if iteration == 1 {
                gremlin.loop_iter = saved_loop_iter;
                return Ok(());
            }
            stopped = true;
            break;
        }

        if !(admitted && iteration == start_iteration) {
            set_sequence_position(gremlin, node, sequences.len(), 0, iteration)?;
        }
        emit_corr_event(
            &invocation.corr_id(),
            EventKind::info(format!("iteration {iteration}/{max_iterations} starting")),
        );

        let first_child = if iteration == start_iteration {
            start_child
        } else {
            0
        };
        for (index, child) in seq.stages.iter().enumerate().skip(first_child) {
            prepare_child_cursor(gremlin, node, sequences.len(), index, iteration)?;
            if let Err(error) = Box::pin(run_stage_scoped(
                child,
                gremlin,
                &loop_iter,
                &child_sequences,
                enclosing_model,
                enclosing_task_models,
                None,
            ))
            .await
            {
                emit_corr_event(
                    &invocation.corr_id(),
                    EventKind::info(format!("child stage failed: {error}")),
                );
                outcome = Err(error);
                gremlin.loop_iter = saved_loop_iter;
                return outcome;
            }
        }

        // Guard after body: produced artifact stops loop.
        if !skip_guard.is_empty()
            && skip_guard_exists(gremlin.state.store_ref(), skip_guard, &loop_iter).await
        {
            let msg = "stopped (artifact produced)".to_string();
            emit_corr_event(&invocation.corr_id(), EventKind::info(msg));
            stopped = true;
            break;
        }

        if let Some(seconds) = seq.interval {
            if iteration < max_iterations {
                tokio::time::sleep(std::time::Duration::from_secs_f64(seconds.max(0.0))).await;
            }
        }
    }

    gremlin.loop_iter = saved_loop_iter;

    if outcome.is_ok() && !stopped && !skip_guard.is_empty() {
        outcome = Err(RunError::Bail {
            reason: format!(
                "sequence '{}' exhausted {max_iterations} iterations",
                seq.name
            ),
        });
    }
    outcome
}

// ---------------------------------------------------------------------------
// The run loop
// ---------------------------------------------------------------------------

/// The semantic completion of one execution attempt.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum RunCompletion {
    Exit(i32),
    Bail,
}

impl RunCompletion {
    pub(crate) fn exit_code(self) -> i32 {
        match self {
            Self::Exit(code) => code,
            Self::Bail => 1,
        }
    }
}

struct ExecutedRun {
    outcome: Result<RunCompletion, RunError>,
    exit_code: i32,
    accounting: Result<(), RunError>,
}

impl Gremlin {
    /// Construct a fresh run-only correlation envelope for the current scope.
    fn run_corr_id(&self) -> CorrId {
        CorrId::new().with_run(self.id.as_str())
    }

    fn stage_corr_id(&self, stage: &ExecutorStage) -> CorrId {
        self.run_corr_id().with_stage(stage_path(&[], stage.name()))
    }

    async fn run_announced_stage(&mut self, stage: &ExecutorStage) -> Result<(), RunError> {
        let corr = self.stage_corr_id(stage);
        emit_corr_event(
            &corr,
            EventKind::StageTransition {
                stage: stage.name().to_string(),
                sub_stage: None,
            },
        );

        self.prepare_stage_attempt(stage.name());

        let result = run_stage(stage, self).await;

        if let Err(RunError::Bail { reason }) = &result {
            emit_corr_event(
                &corr,
                EventKind::Bail {
                    reason: reason.clone(),
                },
            );
        }
        result
    }

    /// Consume this worker and retain its exact backing for read-only artifact access.
    /// `resume_from` names a stage to resume from (None = fresh start).
    pub async fn run(mut self, resume_from: Option<&str>) -> super::gremlin::DirectRunResult {
        assert!(
            !self.is_daemon_run,
            "terminal authority already transferred"
        );
        match self.drive_run(resume_from).await {
            Ok(executed) => {
                self.finish(executed.outcome, executed.exit_code, executed.accounting)
                    .await
            }
            Err(error) => self.finish_early(error).await,
        }
    }

    /// Registered execution lends the worker, never its transferred terminal authority.
    pub(in crate::executor) async fn drive_registered(
        &mut self,
        resume_from: Option<&str>,
    ) -> Result<(Result<RunCompletion, RunError>, Result<(), RunError>), RunError> {
        assert!(
            self.is_daemon_run,
            "registered terminal authority not transferred"
        );
        let executed = self.drive_run(resume_from).await?;
        Ok((executed.outcome, executed.accounting))
    }

    /// Common execution body; neither drains writers nor publishes terminal state.
    async fn drive_run(&mut self, resume_from: Option<&str>) -> Result<ExecutedRun, RunError> {
        self.prepare_run(resume_from).await?;
        let outcome = self.execute_run(resume_from).await;
        if matches!(outcome, Ok(RunCompletion::Exit(0))) {
            self.complete_cursor(&[])?;
        }
        let exit_code = outcome
            .as_ref()
            .map(|result| result.exit_code())
            .unwrap_or(1);
        let (exit_code, accounting) = self.worker_cut(exit_code).await;
        Ok(ExecutedRun {
            outcome,
            exit_code,
            accounting,
        })
    }

    async fn prepare_run(&mut self, resume_from: Option<&str>) -> Result<(), RunError> {
        self.ensure_run_log();
        self.clear_stale_active_invocations();
        // Replay an interrupted projection even when this run only uses exec
        // stages and never starts an accounting collector.
        super::accounting::journal::recover(self.state.store_handle()).await?;
        self.init_runtime(resume_from).await?;
        if let Some(cursor) = &self.resume_cursor {
            let name = cursor["name"]
                .as_str()
                .ok_or_else(|| RunError::Message("invalid resume cursor".into()))?;
            self.definition.goto(name);
        }

        Ok(())
    }

    async fn execute_run(&mut self, resume_from: Option<&str>) -> Result<RunCompletion, RunError> {
        let bootstrap = self.definition.bootstrap();
        let is_fork = !self.state.read_str("parent_id").is_empty();
        let has_bootstrap = !bootstrap.cmds.is_empty()
            || (!is_fork
                && (!bootstrap.bind.is_empty()
                    || !bootstrap.launch_cmds.is_empty()
                    || !bootstrap.outputs.is_empty()));
        if self.workdir.is_some()
            && resume_from.is_none()
            && self.resume_cursor.is_none()
            && has_bootstrap
        {
            if let Err(error) = run_definition_bootstrap(self, is_fork).await {
                emit_corr_event(&self.run_corr_id(), EventKind::info("bootstrap failed"));
                self.state.record_stage_error(
                    "other",
                    &truncate(&format!("bootstrap failed: {error}"), 200),
                );
                return Ok(RunCompletion::Exit(1));
            }
        }

        loop {
            let stage = match self.definition.next_stage().await {
                Ok(stage) => stage,
                Err(error) => {
                    self.state.record_stage_error(
                        "other",
                        &truncate(&format!("definition error: {error}"), 200),
                    );
                    return Err(RunError::Message(error.to_string()));
                }
            };

            if matches!(stage, ExecutorStage::Done) {
                return Ok(RunCompletion::Exit(0));
            }

            if let Some(ref ct) = self.cancel_token {
                if ct.is_cancelled() {
                    emit_corr_event(&self.run_corr_id(), EventKind::info("cancelled"));
                    return Ok(RunCompletion::Exit(-1));
                }
            }

            match self.run_announced_stage(&stage).await {
                Ok(()) => {}
                Err(RunError::Bail { reason }) => {
                    self.state
                        .record_stage_error("other", &truncate(&reason, 200));
                    return Ok(RunCompletion::Bail);
                }
                Err(error) => {
                    self.state.record_stage_error(
                        "other",
                        &truncate(&format!("unexpected error: {error}"), 200),
                    );
                    return Err(error);
                }
            }
        }
    }

    pub(crate) fn complete_run(
        outcome: Result<RunCompletion, RunError>,
        finish_result: Result<(), RunError>,
    ) -> Result<RunCompletion, RunError> {
        if matches!(
            &finish_result,
            Err(RunError::Finalization { .. } | RunError::TerminalPublication(_))
        ) {
            return match (outcome, finish_result) {
                (Err(primary), Err(secondary)) => Err(primary.with_finalization(secondary)),
                (_, Err(error)) => Err(error),
                _ => unreachable!(),
            };
        }
        // Keep stage attribution when finish repeats the same sticky duplicate error.
        if let (Err(stage_error), Err(finish_error)) = (&outcome, &finish_result) {
            if stage_error.accounting_conflict_request_id().is_some()
                && stage_error.accounting_conflict_request_id()
                    == finish_error.accounting_conflict_request_id()
            {
                return outcome;
            }
        }
        finish_result?;
        outcome
    }

    /// Cut worker accounting, reap clients, and emit the final projected usage.
    async fn worker_cut(&mut self, exit_code: i32) -> (i32, Result<(), RunError>) {
        let corr = self.run_corr_id();
        let accounting_result = self.flush_accounting().await;
        let exit_code = if let Err(error) = &accounting_result {
            self.state
                .record_stage_error("other", &format!("accounting flush failed: {error}"));
            1
        } else {
            exit_code
        };
        let msg = format!("finished (exit_code={exit_code})");
        emit_corr_event(&corr, EventKind::info(msg));
        if let Some(client) = self
            .definition
            .default_model()
            .cloned()
            .and_then(|model| crate::clients::client::Client::from_uri(model).ok())
        {
            client.reap_all(self.id.as_str());
        }

        if accounting_result.is_ok() {
            let usage = super::gremlin::RunUsage::from_tree(&self.state.state_tree());
            crate::events::emit_usage_committed(&corr, usage);
        }
        (exit_code, accounting_result.map_err(RunError::from))
    }
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;
    use crate::events::{CorrId, DispatchEvent};
    use crate::executor::chat_conversation::{
        chat_turn_from_stage_name, conversation_to_json, messages_from_conversation,
        persist_chat_conversation_turn, read_chat_conversation,
    };
    use crate::executor::gremlin::{GremlinView, RuntimeConfig};
    use crate::executor::run_agent::resolve_task_models;
    use crate::executor::state::{self, contracts::CheckpointWrite};
    use crate::executor::test_harness::{exec, GremlinBuilder};
    use crate::task_kind::TaskKind;
    use crate::test_support::{assert_contains, drain_events, drain_log_lines, Subscription};

    use crate::artifacts::uri::Uri;
    use crate::builders::agent::AgentBuilder;
    use crate::builders::artifacts::output;
    use crate::builders::composite::{ParallelBuilder, SequenceBuilder};
    use crate::builders::exec::ExecBuilder;

    use crate::definition::{GremlinDefinition, StageSpec, StaticDefinition};
    use crate::schemas::bootstrap::Bootstrap;
    use crate::test_support::{GitSandbox, Sandbox};

    use rig_core::completion::Message;

    type Fixture = (Sandbox, Gremlin);

    macro_rules! async_cases {
        ($helper:ident; $($name:ident => ($($arg:expr),* $(,)?);)*) => {
            $(#[tokio::test]
            async fn $name() {
                $helper($($arg),*).await;
            })*
        };
    }

    fn corrupt_accounting(gremlin: &Gremlin) {
        std::fs::write(
            gremlin.state.state_dir().join("usage_checkpoint.json"),
            b"invalid journal",
        )
        .unwrap();
    }

    fn model(spec: &str) -> ModelURI {
        ModelURI::parse(spec).unwrap()
    }

    #[tokio::test]
    async fn standalone_finish_joins_cancelled_output_before_publishing_finished() {
        use std::sync::atomic::{AtomicU8, Ordering};
        use std::sync::Arc;

        let (_sandbox, mut gremlin) = stage_fixture([]);
        assert!(gremlin.run_log.is_none());
        let view = GremlinView::from(gremlin.id.as_str()).unwrap();
        let writer = gremlin
            .state
            .store_ref()
            .reserve_checkpoint_writer()
            .await
            .unwrap();
        let probe = Arc::new(AtomicU8::new(0));
        let job_probe = probe.clone();
        let (entered, started) = tokio::sync::oneshot::channel();
        let (release, wait) = std::sync::mpsc::channel();
        let mut write = Box::pin(writer.submit(move |_, _| {
            job_probe.store(1, Ordering::SeqCst);
            let _ = entered.send(());
            wait.recv().unwrap();
            job_probe.store(2, Ordering::SeqCst);
            Ok(())
        }));
        assert!(futures::poll!(write.as_mut()).is_pending());
        started.await.unwrap();
        drop(write);
        let (exit, accounting) = gremlin.worker_cut(0).await;
        let mut finish = Box::pin(gremlin.finish(Ok(RunCompletion::Exit(0)), exit, accounting));
        assert!(futures::poll!(finish.as_mut()).is_pending());
        assert!(!view.is_finished());
        assert_eq!(probe.load(Ordering::SeqCst), 1);
        release.send(()).unwrap();
        finish.await.into_outcome().unwrap();
        assert!(view.is_finished());
        assert_eq!(probe.load(Ordering::SeqCst), 2);
    }

    #[tokio::test]
    async fn run_clears_stale_active_invocations_before_accounting_failure() {
        let (_sandbox, gremlin) = stage_fixture([]);
        let stale = serde_json::json!({"stage": "interrupted-stage", "stage_type": "exec"});
        let store = gremlin.state.store_ref();
        let snapshot = store.read_checkpoint().expect("read fixture checkpoint");
        let mut candidate = snapshot.decode_object().expect("decode fixture checkpoint");
        candidate.insert(
            ACTIVE_INVOCATIONS.into(),
            serde_json::json!({"stale-execution": stale.clone()}),
        );
        let bytes = serde_json::to_vec(&candidate).expect("serialize fixture checkpoint");
        assert_eq!(
            store
                .replace_checkpoint(snapshot.version(), &bytes)
                .expect("replace fixture checkpoint"),
            CheckpointWrite::Applied,
        );
        assert_eq!(
            gremlin.state.read_field(ACTIVE_INVOCATIONS).unwrap(),
            serde_json::json!({"stale-execution": stale})
        );
        corrupt_accounting(&gremlin);

        let directory = gremlin.state.state_dir();
        assert!(gremlin.run(None).await.into_outcome().is_err());

        let raw = read_state(&directory);
        assert!(raw.get(ACTIVE_INVOCATIONS).is_none());
        assert!(!directory.join("finished").exists());
    }

    #[tokio::test]
    async fn run_retains_one_collector_and_finish_surfaces_barrier_errors() {
        let (_sandbox, mut gremlin) = stage_fixture([]);
        let collector = gremlin.ensure_accounting().unwrap();
        let weak = std::sync::Arc::downgrade(&collector);
        drop(collector);
        let retained = weak
            .upgrade()
            .expect("run retains collector between stages");
        assert!(std::sync::Arc::ptr_eq(
            &retained,
            &gremlin.ensure_accounting().unwrap()
        ));
        gremlin.flush_accounting().await.unwrap();
        // Make checkpoint persistence fail even though the journal is cached.
        let checkpoint = gremlin.state.state_dir().join("usage_checkpoint.json");
        std::fs::remove_file(&checkpoint).unwrap();
        std::fs::create_dir(&checkpoint).unwrap();
        let mut subscription = Subscription::for_run(&gremlin);
        let id = gremlin.id.to_string();
        let (exit, accounting) = gremlin.worker_cut(0).await;
        assert!(gremlin
            .finish(Ok(RunCompletion::Exit(0)), exit, accounting)
            .await
            .into_outcome()
            .is_err());
        let events = subscription.drain();
        assert!(!events.iter().any(|event| matches!(
            event.kind(),
            EventKind::UsageCommitted { .. } | EventKind::TokenUsage { .. }
        )));
        assert!(GremlinView::from(&id)
            .unwrap()
            .status_view()
            .bail_info
            .is_some());
    }

    #[tokio::test]
    async fn finish_emits_final_snapshot_without_token_usage() {
        let (_sandbox, mut gremlin) = stage_fixture([]);
        gremlin.ensure_accounting().unwrap();
        gremlin.flush_accounting().await.unwrap();
        let mut subscription = Subscription::for_run(&gremlin);

        let id = gremlin.id.to_string();
        let corr = gremlin.run_corr_id();
        let (exit, accounting) = gremlin.worker_cut(0).await;
        gremlin
            .finish(Ok(RunCompletion::Exit(0)), exit, accounting)
            .await
            .into_outcome()
            .unwrap();

        let projected = GremlinView::from(&id).unwrap().status_view().usage;
        assert_eq!(projected.revision, 0);
        let events = subscription.drain();
        assert!(!events
            .iter()
            .any(|event| matches!(event.kind(), EventKind::TokenUsage { .. })));
        let commits: Vec<_> = events
            .iter()
            .filter(|event| matches!(event.kind(), EventKind::UsageCommitted { .. }))
            .collect();
        assert_eq!(commits.len(), 1);
        assert_eq!(commits[0].corr_id(), &corr);
        match commits[0].kind() {
            EventKind::UsageCommitted { revision, usage } => {
                assert_eq!(*revision, projected.revision);
                assert_eq!(usage, &projected);
            }
            _ => unreachable!(),
        }
    }

    fn sequence(
        name: &str,
        iterations: u32,
        children: impl IntoIterator<Item = StageSpec>,
    ) -> StageSpec {
        children
            .into_iter()
            .fold(
                SequenceBuilder::new(name).max_iterations(iterations),
                |builder, child| builder.stage(child),
            )
            .build()
            .unwrap()
    }

    async fn register(gremlin: &Gremlin, uri: &str, content: &str) {
        gremlin
            .state
            .store_ref()
            .write_bound_bytes(&Uri::parse(uri).unwrap(), content.as_bytes())
            .await
            .unwrap();
    }

    fn bootstrap_fixture(stage: StageSpec, command: &str) -> Fixture {
        GremlinBuilder::new([stage])
            .random_id()
            .bootstrap(Bootstrap {
                cmds: vec![command.into()],
                ..Default::default()
            })
            .worktree()
            .build()
    }

    fn sequence_fixture(
        name: &str,
        iterations: u32,
        children: impl IntoIterator<Item = StageSpec>,
    ) -> Fixture {
        stage_fixture([sequence(name, iterations, children)])
    }

    fn stage_fixture(stages: impl IntoIterator<Item = StageSpec>) -> Fixture {
        GremlinBuilder::new(stages).land(None).random_id().build()
    }

    fn assert_stage_failed<T: std::fmt::Debug>(result: Result<T, RunError>, expected: &str) {
        match result {
            Err(RunError::StageFailed { stage, .. }) => assert_eq!(stage, expected),
            other => panic!("expected StageFailed, got {other:?}"),
        }
    }

    fn assert_exhausted(result: Result<(), RunError>) {
        match result {
            Err(RunError::Bail { reason }) => assert!(reason.contains("exhausted"), "{reason}"),
            other => panic!("expected Bail, got {other:?}"),
        }
    }

    fn parallel(children: impl IntoIterator<Item = StageSpec>) -> StageSpec {
        children
            .into_iter()
            .fold(ParallelBuilder::new("group"), |b, child| b.stage(child))
            .build()
            .unwrap()
    }

    fn agent(name: &str, spec: &str, prompt: &str) -> AgentBuilder {
        AgentBuilder::new(name).model(model(spec)).prompt(prompt)
    }

    fn log_line<'a>(lines: &'a [String], text: &str) -> &'a str {
        lines
            .iter()
            .find(|line| line.contains(text))
            .expect("expected log line")
    }

    async fn dispatch_first(gremlin: &mut Gremlin) -> Result<(), RunError> {
        let stage = gremlin.definition.next_stage().await.unwrap();
        run_stage(&stage, gremlin).await
    }

    async fn assert_dispatch(stages: impl IntoIterator<Item = StageSpec>, failure: Option<&str>) {
        let (_sandbox, mut gremlin) = stage_fixture(stages);
        let result = dispatch_first(&mut gremlin).await;
        match failure {
            Some(stage) => assert_stage_failed(result, stage),
            None => assert!(result.is_ok(), "expected Ok, got {result:?}"),
        }
    }

    fn execution_events(
        events: &[DispatchEvent<EventKind>],
        stage: &str,
    ) -> Vec<DispatchEvent<EventKind>> {
        let owner = events
            .iter()
            .find(|event| {
                matches!(event.kind(), EventKind::StageBoundary { .. })
                    && event.corr_id().stage() == Some(stage)
            })
            .expect("stage boundary");
        events
            .iter()
            .filter(|event| event.corr_id() == owner.corr_id())
            .cloned()
            .collect()
    }

    fn assert_start_before_enter(events: &[DispatchEvent<EventKind>], owner: &CorrId) {
        let stage = owner.stage().unwrap();
        let owned: Vec<_> = events
            .iter()
            .filter(|event| event.corr_id() == owner)
            .cloned()
            .collect();
        let positions = ["starting", "entering"].map(|action| {
            let prefix = action;
            log_lines(&owned)
                .enumerate()
                .filter_map(|(index, line)| (line == prefix).then_some(index))
                .collect::<Vec<_>>()
        });
        assert_eq!(positions[0].len(), 1);
        assert_eq!(positions[1].len(), 1);
        assert!(
            positions[0][0] < positions[1][0],
            "starting must precede entering for {stage}"
        );
    }

    fn log_lines(events: &[DispatchEvent<EventKind>]) -> impl Iterator<Item = &str> {
        events.iter().filter_map(|event| match event.kind() {
            EventKind::LogLine { line, .. } => Some(line.as_str()),
            _ => None,
        })
    }

    fn has_log(events: &[DispatchEvent<EventKind>], text: &str) -> bool {
        log_lines(events).any(|line| line.contains(text))
    }

    #[tokio::test]
    async fn run_logs_starting_with_stage_identity_only_in_corr_id() {
        let (_sandbox, gremlin) = stage_fixture([exec("build", "true")]);
        let mut subscription = Subscription::for_run(&gremlin);
        assert_eq!(gremlin.run(None).await.into_outcome().unwrap(), 0);
        let events = subscription.drain();
        let execution = execution_events(&events, "build");
        let starting = execution
            .iter()
            .find(|event| matches!(event.kind(), EventKind::LogLine { line, .. } if line == "starting"))
            .expect("exact starting log line");
        assert_eq!(starting.corr_id().stage(), Some("build"));
        assert_eq!(starting.corr_id().stage_type(), Some("exec"));
        let route = starting.corr_id().to_string();
        assert!(route.contains("s:build"), "{route}");
        assert!(route.contains("y:exec"), "{route}");
        assert_start_before_enter(&events, starting.corr_id());
    }

    #[tokio::test]
    async fn execution_filter_receives_live_shell_error_but_not_run_finish() {
        let stages = vec![exec("broken", "sleep 0.1; exit 7")];
        let (_sandbox, gremlin) = stage_fixture(stages);
        let mut events = Subscription::for_run(&gremlin);
        let run = gremlin.run(None);
        tokio::pin!(run);
        let boundary = tokio::select! {
            result = &mut run => panic!("run ended before boundary: {:?}", result.into_outcome()),
            events = events.until("stage boundary", |kind| matches!(kind, EventKind::StageBoundary { .. })) => events,
        };
        let owner = boundary.last().unwrap().corr_id().clone();
        let mut execution_events = Subscription::new(owner.clone());
        assert!(run.await.into_outcome().is_err());
        let execution = execution_events.drain();
        assert!(has_log(&execution, "error:"));
        assert!(execution.iter().all(|event| event.corr_id() == &owner));
        assert!(!has_log(&execution, "finished ("));
        let events = events.drain();
        assert!(events.iter().any(|event| {
            matches!(event.kind(), EventKind::LogLine { line, .. } if line.contains("finished ("))
                && event.corr_id().stage_run_id().is_none()
        }));
    }

    #[tokio::test]
    async fn sequence_logs_use_own_execution_and_bail_stays_run_only() {
        let stages = [
            guarded_sequence("poll", 2, "artifact://missing", exec("tick", "true"))
                .build()
                .unwrap(),
        ];
        let (_sandbox, gremlin) = stage_fixture(stages);
        let id = gremlin.id.clone();
        let (_subscription, mut rx) = crate::events::subscribe_run(gremlin.id.as_str());
        assert_eq!(gremlin.run(None).await.into_outcome().unwrap(), 1);
        let events = drain_events(&mut rx);
        let boundaries: Vec<_> = events
            .iter()
            .filter(|event| matches!(event.kind(), EventKind::StageBoundary { active: true, .. }))
            .collect();
        assert_eq!(boundaries.len(), 3, "sequence and both child attempts");
        for boundary in boundaries {
            assert_start_before_enter(&events, boundary.corr_id());
        }
        let sequence = execution_events(&events, "poll");
        assert!(has_log(&sequence, "iteration 1/2 starting"));
        assert!(has_log(&sequence, "iteration 2/2 starting"));
        assert!(has_log(&sequence, "starting"));
        assert!(has_log(&sequence, "bailed:"));
        assert!(!sequence
            .iter()
            .any(|event| matches!(event.kind(), EventKind::Bail { .. })));
        let bail: Vec<_> = events
            .iter()
            .filter(|event| matches!(event.kind(), EventKind::Bail { .. }))
            .collect();
        assert_eq!(bail.len(), 1);
        assert_eq!(bail[0].corr_id().run(), Some(id.as_str()));
        assert_eq!(bail[0].corr_id().stage(), Some("poll"));
        assert!(bail[0].corr_id().stage_run_id().is_none());
    }

    #[tokio::test]
    async fn two_stage_subscriptions_isolate_run_loop_transitions_and_bail() {
        let stages = [
            exec("first", "true"),
            guarded_sequence("poll", 2, "artifact://missing", exec("tick", "true"))
                .build()
                .unwrap(),
        ];
        let (_sandbox, gremlin) = stage_fixture(stages);
        let run_corr = CorrId::new().with_run(gremlin.id.as_str());
        let mut run_events = Subscription::new(run_corr.clone());
        let mut first_events = Subscription::new(run_corr.clone().with_stage("first"));
        let mut poll_events = Subscription::new(run_corr.clone().with_stage("poll"));

        assert_eq!(gremlin.run(None).await.into_outcome().unwrap(), 1);

        let run = run_events.drain();
        let first = first_events.drain();
        let poll = poll_events.drain();
        for (events, stage) in [(&first, "first"), (&poll, "poll")] {
            assert!(!events.is_empty());
            assert!(events.iter().all(|event| {
                event.corr_id().run() == run_corr.run()
                    && event
                        .corr_id()
                        .stage()
                        .is_some_and(|path| CorrId::is_self_or_descendant(path, stage))
            }));
            let transitions: Vec<_> = events
                .iter()
                .filter(|event| {
                    event.corr_id().stage_run_id().is_none()
                        && matches!(
                            event.kind(),
                            EventKind::StageTransition {
                                sub_stage: None,
                                ..
                            }
                        )
                })
                .collect();
            assert_eq!(transitions.len(), 1);
            assert!(
                matches!(transitions[0].kind(), EventKind::StageTransition { stage: name, .. } if name == stage)
            );
            assert!(transitions[0].corr_id().stage_run_id().is_none());
            assert!(!has_log(events, "finished ("));
        }
        assert!(!first
            .iter()
            .any(|event| matches!(event.kind(), EventKind::Bail { .. })));
        let bails: Vec<_> = poll
            .iter()
            .filter(|event| matches!(event.kind(), EventKind::Bail { .. }))
            .collect();
        assert_eq!(bails.len(), 1);
        assert!(bails[0].corr_id().stage_run_id().is_none());
        assert!(run
            .iter()
            .any(|event| matches!(event.kind(), EventKind::Bail { .. })));
        assert!(has_log(&run, "finished (exit_code=1)"));
        for event in run.iter().filter(|event| {
            matches!(event.kind(), EventKind::LogLine { line, .. } if line.contains("finished ("))
        }) {
            assert_eq!(event.corr_id(), &run_corr);
        }
    }

    #[tokio::test]
    async fn sequence_skip_and_child_failure_routes_belong_to_sequence() {
        for iterations in [1, 2] {
            let stages = vec![
                guarded_sequence(
                    "skip",
                    iterations,
                    "artifact://done",
                    exec("unused", "true"),
                )
                .build()
                .unwrap(),
                sequence("failed", 2, [exec("bad", "exit 1")]),
            ];
            let (_sandbox, gremlin) = stage_fixture(stages);
            register(&gremlin, "artifact://done", "yes").await;
            let (_subscription, mut rx) = crate::events::subscribe_run(gremlin.id.as_str());
            assert!(gremlin.run(None).await.into_outcome().is_err());
            let events = drain_events(&mut rx);
            assert!(has_log(
                &execution_events(&events, "skip"),
                "skipped (artifact exists)"
            ));
            let failed = execution_events(&events, "failed");
            assert!(has_log(&failed, "child stage failed:"));
            assert!(has_log(&failed, "error:"));
            assert!(!has_log(
                &execution_events(&events, "failed.bad"),
                "child stage failed:"
            ));
        }
    }

    // --- scope keys ---

    #[test]
    fn stage_key_uses_the_enclosing_scope() {
        assert_eq!(stage_key("", "plan"), "plan");
        assert_eq!(stage_key("a", "b"), "a/b");
        assert_eq!(stage_key("a/b", "c"), "a/b/c");
    }

    #[tokio::test]
    async fn loop_iter_defaults_to_one() {
        let (_sandbox, gremlin) = stage_fixture([]);
        assert_eq!(gremlin.loop_iter, "1");
    }

    #[tokio::test]
    async fn fork_loop_iter_resolves_to_inherited_scope() {
        // A forked gremlin inherits its parent's loop_iter scope. Artifact
        // URIs containing {loop_iter} must resolve to the inherited value
        // (e.g. "1"), not the child's attempt-scoped value.
        let stages = [ExecBuilder::new("child-stage")
            .cmd("echo ok > {result}")
            .output("result", output("artifact://test-{loop_iter}.txt"))
            .build()
            .unwrap()];
        let (_sandbox, gremlin) = stage_fixture(stages);

        // Write parent_id to state so is_fork is true.
        let store = gremlin.state.store_ref();
        let snapshot = store.read_checkpoint().expect("read fixture checkpoint");
        let mut candidate = snapshot.decode_object().expect("decode fixture checkpoint");
        candidate.insert("parent_id".into(), Value::from("parent-gr-1234"));
        let bytes = serde_json::to_vec(&candidate).expect("serialize fixture checkpoint");
        assert_eq!(
            store
                .replace_checkpoint(snapshot.version(), &bytes)
                .expect("replace fixture checkpoint"),
            CheckpointWrite::Applied,
        );

        let result = gremlin.run(None).await;
        assert_eq!(result.outcome().as_ref().unwrap(), &0);

        // The artifact must be registered with the inherited loop_iter ("1"),
        // not with the child's attempt suffix (e.g. "1~child-stage-xxxx").
        result
            .assert_artifact_registered("artifact://test-1.txt", true)
            .await;
    }

    #[test]
    fn truncate_cuts_on_a_char_boundary() {
        assert_eq!(truncate("short", 200), "short");
        assert_eq!(truncate("abcdef", 3), "abc");
        // "é" is two bytes, so a naive slice at 3 would split it.
        assert_eq!(truncate("aé", 2), "a");
    }

    #[test]
    fn truncate_tail_keeps_the_end() {
        assert_eq!(truncate_tail("short", 200), "short");
        assert_eq!(truncate_tail("abcdef", 3), "def");
        // "é" is two bytes, so a naive tail slice could split it.
        assert_eq!(truncate_tail("éa", 2), "a");
        // The last char is the one most likely to survive.
        assert_eq!(truncate_tail("0123456789", 3), "789");
    }

    /// `messages_from_conversation` must round-trip all `Message` variants.
    /// The artifact is an envelope containing role-tagged `Message` values.
    #[test]
    fn messages_from_conversation_round_trips_all_variants() {
        use rig_core::completion::message::{CallId, ToolName};
        let messages = vec![
            Message::System {
                content: "you are a chat assistant".to_string(),
            },
            Message::user("hello".to_string()),
            crate::clients::format::assistant_tool_message("hi there", &[], &[], true, None),
            Message::tool_result(
                CallId::from_wire("call_1".to_string()),
                ToolName::new("Read".to_string()).unwrap(),
                "file contents".to_string(),
            ),
        ];

        let json = conversation_to_json(&messages, None).unwrap();
        let round_tripped = messages_from_conversation(&json).expect("must parse");
        let re_serialized = conversation_to_json(&round_tripped, None).unwrap();

        assert_eq!(re_serialized, json, "round-trip must be byte-stable");
    }

    fn user_messages(text: &str) -> Vec<Message> {
        vec![Message::user(text.to_string())]
    }

    async fn conversation_fixture(turns: &[(usize, Vec<Message>)]) -> Fixture {
        let fixture = stage_fixture([]);
        for (turn, messages) in turns {
            persist_chat_conversation_turn(fixture.1.state.store_ref(), *turn, messages)
                .await
                .unwrap();
        }
        fixture
    }

    #[tokio::test]
    async fn read_chat_conversation_walks_per_turn_artifacts() {
        let turn1 = user_messages("hello");
        let turn2 = user_messages("world");
        let (_sandbox, gremlin) =
            conversation_fixture(&[(1, turn1.clone()), (2, turn2.clone())]).await;

        let history = read_chat_conversation(gremlin.state.store_ref(), None).await;
        assert_eq!(history.len(), 2);
        assert_eq!(history[0], turn1[0]);
        assert_eq!(history[1], turn2[0]);
    }

    #[test]
    fn chat_turn_from_stage_name_parses_turn() {
        assert_eq!(chat_turn_from_stage_name("chat-0001"), Some(1));
        assert_eq!(chat_turn_from_stage_name("chat-0042"), Some(42));
        assert_eq!(chat_turn_from_stage_name("not-chat-3"), None);
        assert_eq!(chat_turn_from_stage_name("chat-"), None);
        assert_eq!(chat_turn_from_stage_name(""), None);
    }

    // --- agent ---

    /// Regression: ensure task-model maps aren't confused with stage-model maps.
    #[tokio::test]
    async fn resolve_task_models_uses_task_maps_not_stage_maps() {
        let (_sandbox, mut gremlin) = stage_fixture([]);
        gremlin.runtime_config = model_maps(&[
            (GlobalExact, "writer", "openai/stage-model"),
            (GlobalPrefix, "wri", "openai/stage-prefix"),
        ]);
        gremlin.runtime_config.default_task_models =
            Some(IndexMap::from([("Scout".into(), "openai/mini".into())]));
        let by_kind = resolve_task_models(
            gremlin.runtime_config.default_task_models.as_ref(),
            None,
            None,
        )
        .unwrap();
        assert_eq!(
            by_kind.get(&TaskKind::Scout),
            Some(&"openai/mini".to_string())
        );
        assert!(
            !by_kind.contains_key(&TaskKind::Implement),
            "stage-model entries must not leak"
        );
    }

    // --- model resolution ---

    #[derive(Clone, Copy)]
    enum ModelMap {
        GlobalExact,
        GlobalPrefix,
        ProfileExact,
        ProfilePrefix,
    }

    use ModelMap::*;

    fn model_maps(entries: &[(ModelMap, &str, &str)]) -> RuntimeConfig {
        let mut config = RuntimeConfig::default();
        for (map, key, value) in entries {
            let target = match map {
                GlobalExact => &mut config.stage_models_exact,
                GlobalPrefix => &mut config.stage_models_prefix,
                ProfileExact => &mut config.profile_stage_models_exact,
                ProfilePrefix => &mut config.profile_stage_models_prefix,
            };
            target.insert((*key).into(), (*value).into());
        }
        config
    }

    async fn assert_map_precedence(stage: &str, maps: [ModelMap; 2], keys: [&str; 2]) {
        let entries = [
            (maps[0], keys[0], "openai/winner"),
            (maps[1], keys[1], "openai/loser"),
        ];
        assert_mapped(stage, &entries, "openai/winner").await;
    }

    async fn assert_pin_beats_profile(pins: [Option<&str>; 2], expected: &str) {
        assert_resolved(
            "plan",
            pins,
            model_maps(&[(ProfileExact, "plan", "openai/profile-plan")]),
            expected,
        )
        .await;
    }

    /// Shared helper for resolve_model_spec assertions.
    async fn assert_mapped(stage: &str, maps: &[(ModelMap, &str, &str)], expected: &str) {
        assert_resolved(stage, [None, None], model_maps(maps), expected).await;
    }

    async fn assert_resolved(
        stage_name: &str,
        pins: [Option<&str>; 2],
        config: RuntimeConfig,
        expected: &str,
    ) {
        let mut b = AgentBuilder::new(stage_name).prompt("hi");
        if let Some(m) = pins[0] {
            b = b.model(model(m));
        }
        let (_sandbox, mut gremlin) = GremlinBuilder::new(vec![b.build().unwrap()])
            .model("openai/default")
            .random_id()
            .build();
        gremlin.runtime_config = config;
        let stage = gremlin.definition.next_stage().await.unwrap();
        let resolved = resolve_model_spec(
            &stage,
            &gremlin.runtime_config,
            gremlin.state.store_ref(),
            gremlin.definition.default_model(),
            pins[1].map(model).as_ref(),
        )
        .unwrap();
        assert_eq!(resolved, model(expected));
    }

    #[tokio::test]
    async fn resolved_selection_keeps_nonempty_cursor_path_when_leaf_differs() {
        let (_sandbox, mut gremlin) = GremlinBuilder::new(vec![AgentBuilder::new("work")
            .prompt("hi")
            .build()
            .unwrap()])
        .model("openai/default")
        .random_id()
        .build();
        gremlin.runtime_config.resolved_model_selection =
            Some(crate::definition::ResolvedModelSelection {
                requested: "profile/replacement".into(),
                default_model: "openai/default".into(),
                stage_models_exact: [
                    ("pipeline/review".into(), "openai/cursor".into()),
                    ("work".into(), "openai/bare".into()),
                ]
                .into(),
                stage_models_prefix: Default::default(),
                task_models: None,
            });
        gremlin
            .enter_cursor(
                &[],
                serde_json::json!({
                    "name": "pipeline", "type": "sequence", "done": false,
                    "child": {"name": "review", "type": "agent", "done": false}
                }),
            )
            .unwrap();
        let stage = gremlin.definition.next_stage().await.unwrap();
        let resolved = resolve_model_spec(
            &stage,
            &gremlin.runtime_config,
            gremlin.state.store_ref(),
            gremlin.definition.default_model(),
            None,
        )
        .unwrap();
        assert_eq!(resolved.to_string(), "model://openai/cursor");
    }

    #[tokio::test]
    async fn resolved_replacement_overrides_all_old_pins() {
        for (name, expected) in [
            ("review-exact", "openai/new-exact"),
            ("review-long-leaf", "openai/new-long"),
            ("review-leaf", "openai/new-prefix"),
            ("other", "openai/new-default"),
        ] {
            assert_resolved(
                name,
                [Some("openai/old-stage"), Some("openai/old-enclosing")],
                RuntimeConfig {
                    resolved_model_selection: Some(crate::definition::ResolvedModelSelection {
                        requested: "profile/replacement".into(),
                        default_model: "openai/new-default".into(),
                        stage_models_exact: [("review-exact".into(), "openai/new-exact".into())]
                            .into(),
                        stage_models_prefix: [
                            ("review-".into(), "openai/new-prefix".into()),
                            ("review-long-".into(), "openai/new-long".into()),
                        ]
                        .into(),
                        task_models: None,
                    }),
                    ..model_maps(&[
                        (GlobalExact, name, "openai/old-global"),
                        (ProfileExact, name, "openai/old-profile"),
                    ])
                },
                expected,
            )
            .await;
        }
    }

    async_cases! { assert_map_precedence;
        resolve_model_spec_profile_map_wins_over_global_map => (
            "plan", [ProfileExact, GlobalExact], ["plan", "plan"]
        );
        resolve_model_spec_profile_exact_beats_profile_prefix => (
            "plan-stage", [ProfileExact, ProfilePrefix], ["plan-stage", "plan-"]
        );
        resolve_model_spec_profile_prefix_wins_over_global_prefix => (
            "plan-work", [ProfilePrefix, GlobalPrefix], ["plan-", "plan-"]
        );
    }

    async_cases! { assert_pin_beats_profile;
        resolve_model_spec_stage_model_beats_profile_map => ([Some("openai/stage"), None], "openai/stage");
        resolve_model_spec_enclosing_model_beats_profile_map => ([None, Some("openai/enclosing")], "openai/enclosing");
    }

    async_cases! { assert_mapped;
        resolve_model_spec_falls_back_to_global_map => (
            "review", &[(GlobalExact, "review", "openai/global-review")], "openai/global-review"
        );
        resolve_model_spec_falls_back_to_definition_default => ("review", &[], "openai/default");
    }

    // --- agent ---

    async fn assert_guard_skips_failing_agent(guard: &str) {
        let spec = format!("openai/guard-skips-{}", state::token_hex(8));
        crate::clients::client::install_test_backend(
            &model(&spec).to_string(),
            std::sync::Arc::new(crate::test_support::ClosureBackend::new(
                "guard-skips",
                |_| {
                    Err(crate::clients::error::ClientError::Runtime {
                        message: "guarded agent must not run".into(),
                    })
                },
            )),
        );
        let child = agent("writer-inner", &spec, "hi").build().unwrap();
        let stages = [guarded_sequence("writer", 1, guard, child).build().unwrap()];
        let (_sandbox, mut gremlin) = stage_fixture(stages);
        register(&gremlin, "artifact://done.md", "done").await;
        // The backend fails if either spelling misses the registered artifact.
        assert!(dispatch_first(&mut gremlin).await.is_ok(), "guard {guard}");
    }

    async_cases! { assert_guard_skips_failing_agent;
        agent_skips_when_the_guard_artifact_is_live => ("artifact://done.md");
        skip_guard_accepts_a_bare_key => ("done.md");
    }

    #[tokio::test]
    async fn agent_commits_a_produced_bound_artifact() {
        let spec = "openai/agent-commits-produced-bound-artifact";
        crate::clients::client::install_test_backend(
            &model(spec).to_string(),
            std::sync::Arc::new(crate::test_support::ClosureBackend::new(
                "bound-artifact",
                |params| {
                    std::fs::write(
                        params.artifact_dir.as_ref().unwrap().join("writer.md"),
                        "written",
                    )
                    .unwrap();
                    Ok(serde_json::from_value(serde_json::json!({"exit_code": 0})).unwrap())
                },
            )),
        );
        let stages = vec![AgentBuilder::new("writer")
            .model(model(spec))
            .output("out?", output("artifact://{name}.md"))
            .prompt("write {out}")
            .build()
            .unwrap()];
        let (_sandbox, mut gremlin) = stage_fixture(stages);
        dispatch_first(&mut gremlin).await.unwrap();
        assert!(gremlin.state.data_uri("artifact://writer.md").await.is_ok());
    }

    #[tokio::test]
    async fn agent_missing_artifact_bails() {
        let (_sandbox, mut gremlin) = stage_fixture([missing_output_agent("write {out}")]);
        match dispatch_first(&mut gremlin).await {
            Err(RunError::Bail { .. }) => {}
            other => panic!("expected Bail, got {other:?}"),
        }
    }

    // --- exec ---

    #[tokio::test]
    async fn exec_runs_its_commands() {
        assert_dispatch([exec("noop", "true")], None).await;
    }

    #[tokio::test]
    async fn exec_non_zero_exit_fails_the_stage() {
        assert_dispatch([broken_exec("broken")], Some("broken")).await;
    }

    // --- sequence ---

    #[tokio::test]
    async fn sequence_runs_children_in_order() {
        let (sandbox, mut gremlin) = sequence_fixture(
            "seq",
            1,
            [
                exec("one", "echo one > one.marker"),
                exec("two", "echo two > two.marker"),
            ],
        );
        dispatch_first(&mut gremlin).await.unwrap();
        assert!(sandbox.path().join("one.marker").exists());
        assert!(sandbox.path().join("two.marker").exists());
    }

    async_cases! { assert_dispatch;
        sequence_propagates_a_child_failure => (
            [sequence("seq", 1, [broken_exec("broken")])], Some("broken")
        );
    }

    fn guarded_sequence(
        name: &str,
        iterations: u32,
        guard: &str,
        child: StageSpec,
    ) -> SequenceBuilder {
        SequenceBuilder::new(name)
            .max_iterations(iterations)
            .skip_if_exists(guard)
            .stage(child)
    }

    fn polling_sequence(iterations: u32) -> SequenceBuilder {
        guarded_sequence("poll", iterations, "artifact://done", exec("tick", "true"))
    }

    // --- repeating sequence (was loop) ---

    #[tokio::test]
    async fn repeating_sequence_stops_when_the_artifact_exists() {
        // `skip_if_exists` on a sequence with max_iterations > 1 stops early
        // when the guard artifact is present.
        let (_sandbox, mut gremlin) = stage_fixture([polling_sequence(3).build().unwrap()]);
        register(&gremlin, "artifact://done", "yes").await;

        assert!(dispatch_first(&mut gremlin).await.is_ok());
        // The loop_iter is reset on the stop path too.
        assert_eq!(gremlin.loop_iter, "1");
    }

    async fn assert_poll_exhausted(builder: SequenceBuilder) {
        let (_sandbox, mut gremlin) = stage_fixture([builder.build().unwrap()]);
        assert_exhausted(dispatch_first(&mut gremlin).await);
        assert_eq!(gremlin.loop_iter, "1");
    }

    async_cases! { assert_poll_exhausted;
        repeating_sequence_exhaustion_bails => (polling_sequence(2));
        repeating_sequence_with_interval_sleeps => (polling_sequence(3).interval(0.01));
    }

    #[tokio::test]
    async fn repeating_sequence_child_error_propagates() {
        // A child that fails with a non-zero exit causes the repeating
        // sequence to propagate the error.
        let (_sandbox, mut gremlin) = sequence_fixture("poll", 3, [broken_exec("bad")]);

        let (_sub, mut event_rx) = crate::events::subscribe_all();

        assert_stage_failed(dispatch_first(&mut gremlin).await, "bad");

        // The repeating sequence logs the child failure via LogLine events.
        let lines = drain_log_lines(&mut event_rx);
        let failure_line = log_line(&lines, "child stage failed");
        assert!(
            failure_line.starts_with("child stage failed: "),
            "{failure_line}"
        );
        assert!(!failure_line.contains("poll"), "{failure_line}");
        assert_contains(failure_line, "bad");
    }

    async_cases! { assert_dispatch;
        repeating_sequence_iter_scope_is_preserved => (
            [sequence("seq", 1, [sequence("poll", 2, [exec("tick", "true")])])], None
        );
    }

    #[tokio::test]
    async fn nested_repeating_sequences_join_their_own_names() {
        let (_sandbox, mut gremlin) =
            sequence_fixture("outer", 2, [sequence("inner", 2, [exec("tick", "true")])]);
        dispatch_first(&mut gremlin).await.unwrap();
        assert_eq!(gremlin.loop_iter, "1");
    }

    async fn assert_feedback_artifacts(gremlin: &super::super::gremlin::DirectRunResult) {
        for iteration in 1..=4 {
            let uri = format!("artifact://feedback/1~passes~{iteration}");
            assert_eq!(
                gremlin.content(&uri, None).await.unwrap(),
                "x".repeat(iteration),
            );
        }
    }

    // --- Markdown loop and recipe integration ---

    fn markdown_fixture(source: &str, recipes: &[(&str, &str)]) -> Fixture {
        let (sandbox, mut gremlin) = stage_fixture([]);
        let overlay = sandbox.path().join(".gremlins");
        std::fs::create_dir_all(overlay.join("stages")).unwrap();
        for (name, text) in recipes {
            let path = overlay.join("stages").join(format!("{name}.gremlin.md"));
            std::fs::write(path, text).unwrap();
        }
        let path = overlay.join("local.gremlin.md");
        let source = source.replace("{fixture_root}", &sandbox.path().to_string_lossy());
        std::fs::write(
            &path,
            format!("---\ndescription: Runtime integration\nmodel: openai/true\n---\n{source}"),
        )
        .unwrap();
        gremlin.definition = Box::new(
            StaticDefinition::from_source_file(&path, None, &crate::config::Config::default())
                .unwrap(),
        );
        gremlin.definition_path = Some(path);
        crate::executor::gremlin::publication::initialize(
            gremlin.state.store_ref(),
            &gremlin.definition.serialize().unwrap(),
        )
        .unwrap();
        (sandbox, gremlin)
    }

    #[tokio::test]
    async fn four_pass_previous_feedback_flow() {
        let mut source = String::from("# @sequence passes\n```config\nmax-iterations: 4\n```\n## @exec feedback\n```config\noutputs.out: artifact://feedback/{loop_iter}\n");
        for offset in 1..=3 {
            source.push_str(&format!(
                "inputs.c{offset}: content(\"artifact://feedback/{{loop_iter-{offset}}}\")?\ninputs.p{offset}: artifact://feedback/{{loop_iter-{offset}}}?\n"
            ));
        }
        source.push_str("```\n```run\nprevious=\"{c1}\"\nn=$((${previous:-0} + 1))\nprintf '%s' \"$n\" > {out}\n");
        for offset in 1..=3 {
            source.push_str(&format!(
                "if [ \"$n\" -gt {offset} ]; then expected=$((n - {offset})); test \"{{c{offset}}}\" = \"$expected\" && test -f \"{{p{offset}}}\" && test \"$(cat \"{{p{offset}}}\")\" = \"$expected\" || exit 1; else test \"{{c{offset}}}\" = '' && test \"{{p{offset}}}\" = '' || exit 1; fi\n"
            ));
        }
        source.push_str("printf '%s\\n' \"$n\" >> feedback.trace\n```\n");
        let (sandbox, gremlin) = markdown_fixture(&source, &[]);
        let result = gremlin.run(None).await;
        assert_eq!(result.outcome().as_ref().unwrap(), &0);
        for iteration in 1..=4 {
            let uri = format!("artifact://feedback/1~passes~{iteration}");
            assert_eq!(
                result.content(&uri, None).await.unwrap(),
                iteration.to_string()
            );
        }
        assert_eq!(
            std::fs::read_to_string(sandbox.path().join("feedback.trace")).unwrap(),
            "1\n2\n3\n4\n"
        );
    }

    #[tokio::test]
    async fn markdown_caller_namespace_crosses_two_recipes_and_parallel_snapshot() {
        let forward = r#"---
options.ns: string
---
# @use worker
```config
options.ns: {{options.ns}}
```
"#;
        let worker = r#"---
options.ns: string
---
# @sequence inner
```config
max-iterations: 2
```
## @exec produce
```config
inputs.seed: content("artifact://{{options.ns}}seed")
outputs.mixed: artifact://{{options.ns}}{loop_iter}/note
```
```run
printf '%s' "{seed}" > {mixed}
```
## @exec consume
```config
inputs.mixed: content("artifact://{{options.ns}}{loop_iter}/note")
inputs.seed: content("artifact://{{options.ns}}seed")
outputs.consumed: artifact://{{options.ns}}{loop_iter}/consumed
```
```run
test "{mixed}" = "{seed}" && printf '%s' "{mixed}" > {consumed}
```
## @sequence publish_once
```config
skip-if-exists: artifact://{{options.ns}}result
```
### @exec publish
```config
inputs.seed: content("artifact://{{options.ns}}seed")
outputs.result: artifact://{{options.ns}}result
```
```run
printf '%s' "{seed}" > {result}
```
## @parallel fanout
### @exec reader
```config
inputs.seed: content("artifact://{{options.ns}}seed")
inputs.seed_path: artifact://{{options.ns}}seed
```
```run
test "{seed}" = "$(cat {seed_path})"
```
"#;
        let caller = r#"# @sequence caller
```config
max-iterations: 2
```
## @exec seed
```config
outputs.seed: artifact://drag/{loop_iter}/seed
```
```run
printf '%s' "{seed}" > {seed}
```
## @use forward
```config
options.ns: drag/{loop_iter}/
```
## @exec after
```config
inputs.result: content("artifact://drag/{loop_iter}/result")
inputs.seed: content("artifact://drag/{loop_iter}/seed")
outputs.checked: artifact://drag/{loop_iter}/checked
```
```run
test "{result}" = "{seed}" && printf '%s' "{result}" > {checked}
```
"#;
        let (_sandbox, gremlin) =
            markdown_fixture(caller, &[("forward", forward), ("worker", worker)]);
        let id = gremlin.id.clone();
        let result = gremlin.run(None).await;
        assert_eq!(result.outcome().as_ref().unwrap(), &0);
        for pass in 1..=2 {
            let ns = format!("artifact://drag/1~caller~{pass}/");
            let seed = result.content(&format!("{ns}seed"), None).await.unwrap();
            for suffix in ["result", "checked"] {
                assert_eq!(
                    result
                        .content(&format!("{ns}{suffix}"), None)
                        .await
                        .unwrap(),
                    seed
                );
            }
            for inner in 1..=2 {
                for suffix in ["note", "consumed"] {
                    let uri = format!("{ns}1~caller~{pass}~inner~{inner}/{suffix}");
                    result.assert_committed_file(&uri).await;
                    assert_eq!(result.content(&uri, None).await.unwrap(), seed);
                }
                let ordinal = (pass - 1) * 2 + inner;
                let child_id = format!("{}.fanout.{ordinal}.reader", id);
                let child = GremlinView::from(&child_id).unwrap();
                let snapshot = child.definition_snapshot().unwrap();
                let expanded = snapshot.to_expanded_json();
                let inputs = &expanded["stages"][0]["interpolation"]["inputs"];
                assert_eq!(
                    inputs["seed"],
                    "content(\"artifact://drag/{loop_iter@1-0}/seed\")"
                );
                assert_eq!(inputs["seed_path"], "artifact://drag/{loop_iter@1-0}/seed");
                assert_eq!(child.exit_code(), Some(0), "{child_id}");
            }
        }
    }

    #[tokio::test]
    async fn four_pass_previous_feedback_resumes_at_interrupted_iteration() {
        let source = r#"# @sequence passes
```config
max-iterations: 4
```
## @exec feedback
```config
inputs.previous: content("artifact://feedback/{loop_iter - 1}")?
outputs.out: artifact://feedback/{loop_iter}
```
```run
if [ "{previous}" = xx ] && [ ! -f {fixture_root}/interrupted.marker ]; then touch {fixture_root}/interrupted.marker; exit 1; fi
printf '%s' "{previous}" > {out}
printf x >> {out}
printf '%s\n' "{previous}" >> {fixture_root}/feedback.trace
```
"#;
        let (sandbox, gremlin) = markdown_fixture(source, &[]);
        let id = gremlin.id.to_string();
        let registry = gremlin.runtime_config.registry.clone().unwrap();
        let store = gremlin.state.store_ref();
        let snapshot = store.read_checkpoint().expect("read fixture checkpoint");
        let mut candidate = snapshot.decode_object().expect("decode fixture checkpoint");
        candidate.insert(
            "project_root".into(),
            serde_json::json!(gremlin.project_root),
        );
        candidate.insert(
            "definition_path".into(),
            serde_json::json!(gremlin.definition_path),
        );
        let bytes = serde_json::to_vec(&candidate).expect("serialize fixture checkpoint");
        assert_eq!(
            store
                .replace_checkpoint(snapshot.version(), &bytes)
                .expect("replace fixture checkpoint"),
            CheckpointWrite::Applied,
        );
        let result = gremlin.run(None).await.into_outcome();
        assert_stage_failed(result, "feedback");

        let claim = registry.claim_inactive_run(&id).await.unwrap();
        let mut resumed = Gremlin::open_claimed(&claim).unwrap();
        resumed.runtime_config.registry = Some(registry.clone());
        let cursor = resumed.state.read_field("cursor").unwrap();
        assert_eq!(cursor["iteration"], 3);
        resumed.admit_relaunch_claimed(&claim).unwrap();
        let result = resumed.run(None).await;
        drop(claim);
        assert_eq!(result.outcome().as_ref().unwrap(), &0);
        assert_feedback_artifacts(&result).await;
        // Completed iterations must not run again on resume.
        assert_eq!(
            std::fs::read_to_string(sandbox.path().join("feedback.trace")).unwrap(),
            "\nx\nxx\nxxx\n",
        );
    }

    // --- parallel ---

    async_cases! { assert_dispatch;
        parallel_is_dispatched_to_run_parallel => ([parallel([exec("a", "true")])], None);
    }

    #[tokio::test]
    async fn repeating_sequence_parallel_advances_try_for_each_scope() {
        let fanout = ParallelBuilder::new("fanout")
            .stage(exec("tick", "true"))
            .build()
            .unwrap();
        let (_sandbox, mut gremlin) = sequence_fixture("poll", 2, [fanout]);
        let (_sub, mut event_rx) = crate::events::subscribe_all();

        dispatch_first(&mut gremlin).await.unwrap();

        let events = drain_events(&mut event_rx);
        let child_ids = parallel_child_starts(&events, gremlin.id.as_str(), "tick");
        assert_eq!(
            child_ids,
            (1..=2)
                .map(|ordinal| format!("{}.fanout.{ordinal}.tick", gremlin.id))
                .collect::<Vec<_>>()
        );
        let cursor = gremlin.state.read_field("cursor").unwrap();
        assert_eq!(cursor["name"], "poll");
        assert_eq!(cursor["type"], "sequence");
        assert_eq!(cursor["iteration"], 2);
        assert_eq!(cursor["done"], true);
        assert!(cursor.get("child").is_none());
        assert_eq!(
            gremlin.state.read_field("parallel_tries").unwrap(),
            serde_json::json!({"poll/fanout": {
                "scope": "child", "ordinal": 2, "group": "fanout"
            }})
        );
    }

    fn parallel_child_starts(
        events: &[DispatchEvent<EventKind>],
        parent: &str,
        stage: &str,
    ) -> Vec<String> {
        let prefix = format!("{parent}.");
        events
            .iter()
            .filter(|event| {
                matches!(event.kind(), EventKind::StageBoundary { active: true, .. })
                    && event.corr_id().stage() == Some(stage)
            })
            .filter_map(|event| event.corr_id().run())
            .filter(|run| run.starts_with(&prefix))
            .map(str::to_owned)
            .collect()
    }

    // --- the run loop ---

    #[tokio::test]
    async fn run_walks_every_stage_and_writes_terminal_state() {
        let (_sandbox, gremlin) = stage_fixture([exec("one", "true"), exec("two", "true")]);
        let state_dir = gremlin.state.state_dir().to_path_buf();

        let raw = run_and_read_state(gremlin, 0).await;
        assert!(state_dir.join("finished").is_file());
        assert_terminal(&raw, "done", 0);
    }

    #[tokio::test]
    async fn run_unknown_provider_default_completes_exec_then_fails_agent() {
        let (sandbox, mut gremlin) = stage_fixture([
            exec("before", "touch before.marker"),
            AgentBuilder::new("agent")
                .prompt("must not run")
                .build()
                .unwrap(),
            exec("after", "touch after.marker"),
        ]);
        gremlin
            .definition
            .with_model(&model("unknown-run-default/model"));
        crate::executor::gremlin::publication::initialize(
            gremlin.state.store_ref(),
            &gremlin.definition.serialize().unwrap(),
        )
        .unwrap();
        gremlin.definition = Box::new(StaticDefinition::stub());

        let directory = gremlin.state.state_dir();
        let result = gremlin.run(None).await;
        assert_contains(
            result.outcome().as_ref().unwrap_err(),
            "unknown provider 'unknown-run-default'",
        );
        let error = result.into_outcome().unwrap_err();
        assert!(sandbox.path().join("before.marker").is_file());
        assert!(!sandbox.path().join("after.marker").exists());
        assert_stage_failed::<i32>(Err(error), "agent");
        assert!(directory.join("finished").is_file());
        assert_terminal(&read_state(&directory), "stopped", 1);
    }

    fn broken_exec(name: &str) -> StageSpec {
        exec(name, "gremlins-nonexistent-cmd-xyz")
    }

    async fn run_and_read_state(gremlin: Gremlin, code: i32) -> Value {
        let directory = gremlin.state.state_dir();
        assert_eq!(gremlin.run(None).await.into_outcome().unwrap(), code);
        read_state(&directory)
    }

    fn assert_terminal(state: &Value, status: &str, exit_code: i32) {
        assert_eq!(state["status"], status);
        assert_eq!(state["exit_code"], exit_code);
    }

    fn broken_fixture() -> Fixture {
        stage_fixture([broken_exec("broken")])
    }

    fn missing_output_agent(prompt: &str) -> StageSpec {
        let spec = format!("openai/missing-output-{}", state::token_hex(8));
        crate::clients::client::install_test_backend(
            &model(&spec).to_string(),
            std::sync::Arc::new(crate::test_support::ClosureBackend::new(
                "missing-output",
                |_| Ok(serde_json::from_value(serde_json::json!({"exit_code": 0})).unwrap()),
            )),
        );
        agent("writer", &spec, prompt)
            .output("out", output("artifact://out.md"))
            .build()
            .unwrap()
    }

    #[tokio::test]
    async fn run_records_a_bail_and_returns_one() {
        let (_sandbox, gremlin) = stage_fixture([missing_output_agent("hi {out}")]);
        let directory = gremlin.state.state_dir();
        let raw = run_and_read_state(gremlin, 1).await;
        assert_eq!(read_bail(&directory)["class"], "other");
        assert_terminal(&raw, "stopped", 1);
    }

    #[tokio::test]
    async fn run_bail_logs_artifact_key_in_child_log_and_parent_relay() {
        // A missing non-optional artifact causes a Bail. The artifact key
        // must appear in the child's own log and in the parent relay channel.
        let (_sandbox, gremlin) = stage_fixture([missing_output_agent("hi {out}")]);

        let id = gremlin.id.clone();
        let state_dir = gremlin.state.state_dir();
        // Subscribe to the event bus before running so we see the Bail and log lines.
        let (_event_sub, mut event_rx) = crate::events::subscribe_all();

        assert_eq!(gremlin.run(None).await.into_outcome().unwrap(), 1);

        // ── log via bus ──
        let events = drain_events(&mut event_rx);
        let mut got_bail = false;
        for event in &events {
            if let EventKind::Bail { reason } = event.kind() {
                assert_eq!(event.corr_id().run(), Some(id.as_ref()));
                assert_contains(reason, "out");
                got_bail = true;
            }
        }
        assert!(got_bail, "expected a Bail event, but none was received");
        let bail_line = log_lines(&events)
            .find(|line| line.starts_with("bailed:"))
            .expect("parent log should contain the bail line");
        assert_contains(bail_line, "out");

        // ── persisted bail file ──
        let bail = read_bail(&state_dir);
        assert_eq!(bail["class"], "other");
    }

    #[tokio::test]
    async fn run_non_bail_failure_reaches_parent_log() {
        // A non-bail failure (StageFailed) must still reach the parent log
        // channel so operators can see it in the live log.
        let (_sandbox, gremlin) = broken_fixture();

        let (_sub, mut event_rx) = crate::events::subscribe_all();

        assert_stage_failed(gremlin.run(None).await.into_outcome(), "broken");

        let lines = drain_log_lines(&mut event_rx);
        let error_line = log_line(&lines, "error:");
        assert!(error_line.starts_with("error: "), "{error_line}");
        assert!(!error_line.contains("stage '"), "{error_line}");
    }

    #[tokio::test]
    async fn run_resumes_from_a_named_stage() {
        let stages = vec![
            exec("first", "touch first.marker"),
            exec("second", "touch second.marker"),
            exec("third", "touch third.marker"),
        ];
        let (sandbox, gremlin) = stage_fixture(stages);

        assert_eq!(gremlin.run(Some("second")).await.into_outcome().unwrap(), 0);
        assert!(!sandbox.path().join("first.marker").exists());
        assert!(sandbox.path().join("second.marker").exists());
        assert!(sandbox.path().join("third.marker").exists());
    }

    #[tokio::test]
    async fn run_exec_only_resume_reconciles_interrupted_native_accounting() {
        let (sandbox, gremlin) = stage_fixture([exec("resume", "touch resumed.marker")]);
        let state_dir = gremlin.state.state_dir();
        let state_path = state_dir.join("state.json");
        let rows_path = state_dir.join("token_usage.jsonl");
        let original_state = std::fs::read(&state_path).unwrap();
        let record = crate::executor::accounting::UsageRecord {
            corr_id: CorrId::new()
                .with_run(gremlin.id.as_str())
                .with_stage("pipeline.agent")
                .with_stage_run_id("interrupted-execution")
                .with_turn(1),
            usage: serde_json::from_value(serde_json::json!({
                "request_id": "interrupted-request", "provider": "test", "model": "test",
                "agent_id": "agent", "request_kind": "", "reported": true, "completed": true,
                "raw": {}, "usage": {"prompt_tokens":17, "completion_tokens":5, "turns":1}
            }))
            .unwrap(),
        };
        let dispatch = crate::events::DispatchEvent::new(
            record.corr_id.clone(),
            EventKind::ModelCallUsage {
                usage: record.usage.clone(),
            },
        );
        let line = crate::log_record::encode_usage_line(&dispatch).unwrap();
        let store = gremlin.state.store_handle();
        let log =
            crate::executor::run_log::RunLog::start(store.clone(), gremlin.id.to_string(), None);
        let mut journal = crate::executor::accounting::journal::NativeJournal::load(store.clone())
            .await
            .unwrap();
        assert!(journal
            .prepare(store.clone(), &record, line.as_bytes())
            .await
            .unwrap());
        log.durable_append(line.into_bytes()).await.unwrap();
        journal
            .project(store, false, Some(&record.usage.request_id))
            .await
            .unwrap();
        log.close().await.unwrap();
        // Simulate interruption after the journal commit but before either
        // derived projection was written.
        std::fs::write(&state_path, original_state).unwrap();
        std::fs::remove_file(&rows_path).unwrap();

        assert_eq!(gremlin.run(Some("resume")).await.into_outcome().unwrap(), 0);
        assert!(sandbox.path().join("resumed.marker").exists());
        let state = read_json(&state_path);
        assert_eq!(
            state["token_usage"],
            serde_json::json!({"prompt_tokens": 17, "completion_tokens": 5, "turns": 1})
        );
        let rows = crate::executor::accounting_test_support::usage_rows(&state_dir);
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0]["stage"], "pipeline.agent");
        assert_eq!(rows[0]["stage_run_id"], "interrupted-execution");
        assert_eq!(rows[0]["prompt_tokens"], 17);
        assert_eq!(rows[0]["completion_tokens"], 5);
        assert_eq!(rows[0]["turns"], 1);
    }

    #[tokio::test]
    async fn run_resume_preserves_parallel_cursor_progress_and_child_identity() {
        // Completed branches are skipped and unfinished branches retain their
        // child identity on resume, independently of the stage attempt.
        let stages = [parallel([exec("good", "true"), exec("bad", "false")])];
        let (_sandbox, gremlin) = stage_fixture(stages);
        let state_dir = gremlin.state.state_dir().to_path_buf();
        let id = gremlin.id.to_string();
        let registry = gremlin.runtime_config.registry.clone().unwrap();
        let store = gremlin.state.store_ref();
        let snapshot = store.read_checkpoint().expect("read fixture checkpoint");
        let mut candidate = snapshot.decode_object().expect("decode fixture checkpoint");
        candidate.insert(
            "project_root".into(),
            serde_json::json!(gremlin.project_root),
        );
        let bytes = serde_json::to_vec(&candidate).expect("serialize fixture checkpoint");
        assert_eq!(
            store
                .replace_checkpoint(snapshot.version(), &bytes)
                .expect("replace fixture checkpoint"),
            CheckpointWrite::Applied,
        );
        crate::executor::gremlin::publication::initialize(
            gremlin.state.store_ref(),
            &gremlin.definition.serialize().unwrap(),
        )
        .unwrap();

        let (_sub, mut event_rx) = crate::events::subscribe_all();

        // First run: group fails because "bad" exits non-zero.
        let result = gremlin.run(None).await.into_outcome();
        assert_stage_failed(result, "bad");
        let events = drain_events(&mut event_rx);
        let bad_id = format!("{}.group.1.bad", id);
        assert_eq!(
            parallel_child_starts(&events, id.as_str(), "bad"),
            vec![bad_id.clone()]
        );
        assert_eq!(
            parallel_child_starts(&events, id.as_str(), "good"),
            vec![format!("{}.group.1.good", id)]
        );
        let bad = GremlinView::from(&bad_id).unwrap();
        assert_eq!(bad.exit_code(), Some(1));
        let bad_state_dir = bad.status_view().state_dir;
        let state_after: Value = read_state(&state_dir);
        let first_attempt = state_after["attempt"].as_str().unwrap().to_string();
        assert!(
            first_attempt.starts_with("group-"),
            "unexpected attempt: {first_attempt}"
        );
        assert_eq!(state_after["status"], "stopped");

        let cursor = &state_after["cursor"];
        assert_eq!(cursor["name"], "group");
        assert_eq!(cursor["type"], "parallel");
        assert_eq!(cursor["done"], false);
        assert_eq!(cursor["ordinal"], 1);
        let branches = &cursor["branches"];
        assert_eq!(branches.as_object().unwrap().len(), 2);
        assert_eq!(branches["good"]["done"], true);
        assert_eq!(
            branches["good"]["cursor_run_id"],
            format!("{}.group.1.good", id)
        );
        assert_eq!(branches["bad"]["done"], false);
        assert_eq!(branches["bad"]["cursor_run_id"], bad_id);
        assert_eq!(
            state_after["parallel_tries"],
            serde_json::json!({"group": {
                "scope": "", "ordinal": 1, "group": "group"
            }})
        );

        // Reset terminal state only on the newly claimed parent.
        let retry_claim = registry.claim_inactive_run(&id).await.unwrap();
        let mut resumed = Gremlin::open_claimed(&retry_claim).unwrap();
        resumed.runtime_config.registry = Some(registry.clone());
        resumed.admit_relaunch_claimed(&retry_claim).unwrap();
        let store = resumed.state.store_ref();
        let snapshot = store.read_checkpoint().expect("read fixture checkpoint");
        let mut candidate = snapshot.decode_object().expect("decode fixture checkpoint");
        candidate.remove("exit_code");
        candidate.insert("status".into(), Value::from("running"));
        let bytes = serde_json::to_vec(&candidate).expect("serialize fixture checkpoint");
        assert_eq!(
            store
                .replace_checkpoint(snapshot.version(), &bytes)
                .expect("replace fixture checkpoint"),
            CheckpointWrite::Applied,
        );

        // Resume the same structural occurrence: only "bad" runs again.
        let result = resumed.run(None).await.into_outcome();
        drop(retry_claim);
        assert_stage_failed(result, "bad");
        let events = drain_events(&mut event_rx);
        assert_eq!(
            parallel_child_starts(&events, id.as_str(), "bad"),
            vec![bad_id.clone()]
        );
        assert!(parallel_child_starts(&events, id.as_str(), "good").is_empty());
        let bad = GremlinView::from(&bad_id).unwrap();
        assert_eq!(bad.exit_code(), Some(1));
        assert_eq!(bad.status_view().state_dir, bad_state_dir);

        let state_final: Value = read_state(&state_dir);
        assert_eq!(state_final["parallel_tries"], state_after["parallel_tries"]);
        let second_attempt = state_final["attempt"].as_str().unwrap();
        assert_eq!(
            second_attempt, first_attempt,
            "attempt was regenerated on resume: {first_attempt} vs {second_attempt}"
        );

        assert_eq!(state_final["cursor"], state_after["cursor"]);

        // A fresh attempt still resumes the same structural occurrence.
        let fresh_attempt_claim = registry.claim_inactive_run(&id).await.unwrap();
        let mut resumed = Gremlin::open_claimed(&fresh_attempt_claim).unwrap();
        resumed.runtime_config.registry = Some(registry.clone());
        let store = resumed.state.store_ref();
        let snapshot = store.read_checkpoint().expect("read fixture checkpoint");
        let mut candidate = snapshot.decode_object().expect("decode fixture checkpoint");
        candidate.insert("attempt".into(), serde_json::json!(""));
        let bytes = serde_json::to_vec(&candidate).expect("serialize fixture checkpoint");
        assert_eq!(
            store
                .replace_checkpoint(snapshot.version(), &bytes)
                .expect("replace fixture checkpoint"),
            CheckpointWrite::Applied,
        );
        resumed
            .admit_relaunch_claimed(&fresh_attempt_claim)
            .unwrap();
        let result = resumed.run(None).await.into_outcome();
        drop(fresh_attempt_claim);
        assert_stage_failed(result, "bad");
        let events = drain_events(&mut event_rx);
        let fresh_bad_id = bad_id;
        assert_eq!(
            parallel_child_starts(&events, id.as_str(), "bad"),
            vec![fresh_bad_id.clone()]
        );
        assert!(parallel_child_starts(&events, id.as_str(), "good").is_empty());
        let bad = GremlinView::from(&fresh_bad_id).unwrap();
        assert_eq!(bad.exit_code(), Some(1));
        assert_eq!(bad.status_view().state_dir, bad_state_dir);
        let state_final = read_state(&state_dir);
        assert_eq!(state_final["cursor"], state_after["cursor"]);
        assert_eq!(state_final["parallel_tries"], state_after["parallel_tries"]);
        let suffix = state_final["attempt"]
            .as_str()
            .unwrap()
            .strip_prefix("group-")
            .unwrap();
        assert_eq!(suffix.len(), 8);
        assert!(suffix.bytes().all(|byte| byte.is_ascii_hexdigit()));
    }

    #[tokio::test]
    async fn run_propagates_a_non_bail_failure() {
        let (_sandbox, gremlin) = broken_fixture();
        let state_dir = gremlin.state.state_dir().to_path_buf();

        assert_stage_failed(gremlin.run(None).await.into_outcome(), "broken");
        // The failure is on record even though it is not a bail.
        let raw: Value = read_state(&state_dir);
        let attempt = raw["attempt"].as_str().unwrap();
        assert!(state_dir.join(format!("bail_{attempt}.json")).is_file());
        // ...and the terminal state is written on that path too.
        assert!(state_dir.join("finished").is_file());
        assert_terminal(&raw, "stopped", 1);
    }

    // --- bootstrap integration ---

    /// `run` runs the bootstrap before the stage walk; failure is a bail.
    #[tokio::test]
    async fn run_fails_the_bootstrap_and_records_a_bail() {
        let (sandbox, gremlin) = bootstrap_fixture(exec("never", "touch never.marker"), "exit 5");
        let worktree = sandbox.path().join("worktree");
        let state_dir = gremlin.state.state_dir().to_path_buf();

        let raw = run_and_read_state(gremlin, 1).await;
        assert!(!worktree.join("never.marker").exists());
        assert_terminal(&raw, "stopped", 1);
        let bail = read_json(state_dir.join("bail_test-0001.json"));
        assert_eq!(bail["class"], "other");
        assert!(bail["detail"]
            .as_str()
            .unwrap()
            .starts_with("bootstrap failed:"));
    }

    #[tokio::test]
    async fn run_runs_the_bootstrap_before_the_stages() {
        let (sandbox, gremlin) = bootstrap_fixture(
            exec("reader", "cat marker.txt > read.txt"),
            "echo prepared > marker.txt",
        );
        let worktree = sandbox.path().join("worktree");

        // The stage `cat`s a file only the bootstrap wrote: a non-zero exit
        // here would mean the ordering was wrong.
        let result = gremlin.run(None).await;
        assert_eq!(result.outcome().as_ref().unwrap(), &0);
        assert!(worktree.join("marker.txt").is_file());
        assert!(worktree.join("read.txt").is_file());
    }

    #[tokio::test]
    async fn run_skips_the_bootstrap_on_resume() {
        let (sandbox, gremlin) = bootstrap_fixture(exec("only", "true"), "touch bootstrap.marker");
        let worktree = sandbox.path().join("worktree");

        let result = gremlin.run(Some("only")).await;
        assert_eq!(result.outcome().as_ref().unwrap(), &0);
        assert!(!worktree.join("bootstrap.marker").exists());
    }

    // --- git-backed end to end ---

    #[tokio::test]
    // Holding a plain std::sync::Mutex across awaits is safe on #[tokio::test]
    // (current-thread runtime). The lock guards the sandbox env override.
    #[allow(clippy::await_holding_lock)]
    async fn create_then_run_end_to_end() {
        let fx = GitSandbox::with_definition(
            r#"{
                "default_model": "openai/true",
                "stages": [
                    { "name": "solo", "type": "exec", "options": { "cmds": ["true"] } },
                    { "name": "seq", "type": "sequence", "body": [ { "name": "inner", "type": "exec", "options": { "cmds": ["true"] } } ] }
                ]
            }"#,
        );
        if fx.is_skipped() {
            eprintln!("git unavailable; skipping create_then_run_end_to_end");
            return;
        }

        let definition = StaticDefinition::from_source_file(
            fx.definition_path(),
            None,
            &crate::config::Config::default(),
        )
        .unwrap();
        let gremlin = Gremlin::init(
            "gr-e2e",
            fx.definition_path(),
            &definition,
            &HashMap::new(),
            None,
            &GremlinConfig::default(),
            std::sync::Arc::new(crate::config::Config::default()),
        )
        .unwrap();
        let id = gremlin.id.clone();
        let result = gremlin.run(None).await;
        let code = result.into_outcome().unwrap();
        let status = GremlinView::from(id.as_str()).unwrap().status_view();
        assert_eq!(code, 0);
        assert_eq!(status.status, "done");
        assert_eq!(status.exit_code(), Some(0));
    }

    fn read_json(path: impl AsRef<std::path::Path>) -> Value {
        serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap()
    }

    fn read_state(state_dir: &std::path::Path) -> Value {
        read_json(state_dir.join("state.json"))
    }

    fn read_bail(state_dir: &std::path::Path) -> Value {
        let state = read_state(state_dir);
        let attempt = state["attempt"].as_str().unwrap();
        read_json(state_dir.join(format!("bail_{attempt}.json")))
    }
}
