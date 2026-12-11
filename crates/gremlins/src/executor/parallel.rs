//! The parallel fan-out / fan-in executor.
//!
//! [`run_parallel`] destructures a [`StageSpec::Parallel`], guards against
//! already-completed groups, forks one child gremlin per stage via
//! [`Gremlin::fork`], launches each through [`supervisor::launch_child`] so
//! they appear in `gremlins ls` with live status, awaits completion via
//! [`watch::Receiver<RunState>`] channels, applies the group's
//! [`ErrorPolicy`], merges artifacts from successful children into the parent
//! registry, cleans up child worktrees (best-effort), and aggregates child
//! costs into the parent.
//!
//! Children are first-class gremlins: the supervisor owns their lifecycle,
//! they can be inspected and stopped like any other gremlin, and the
//! "orphan" display in `gremlins ls` is gone.

use std::collections::{HashMap, HashSet};
use std::path::PathBuf;
use std::sync::Arc;

use futures::stream::{FuturesUnordered, StreamExt};
use indexmap::IndexMap;
use tokio::sync::watch;

use crate::artifacts::uri::Uri;
use crate::clients::client::ModelURI;
use crate::core::proc::{run_logged_commands, sanitize_log_filename};
use crate::definition::ErrorPolicy;
use crate::definition::{ExecutorStage, GremlinDefinition};
use crate::executor::gremlin::Gremlin;
use crate::executor::stage_boundary::stage_key;
use crate::executor::state;
use crate::executor::state::{BlobMode, StateStore};
use crate::executor::supervisor::{self, LaunchResult, RunState};
use crate::executor::RunError;

mod identity;

use identity::{child_id, done_uri, resolve_try};

/// Build a human-readable failure reason for a child that exited non-zero.
///
/// Prefers the recorded bail record first, then the child's state.json
/// `stage` field, falling back to the bare exit code.
fn child_failure_reason(
    raw: &serde_json::Map<String, serde_json::Value>,
    bail: Option<&serde_json::Map<String, serde_json::Value>>,
    exit_code: i64,
) -> String {
    let fallback = raw
        .get("stage")
        .and_then(|v| v.as_str())
        .filter(|s| !s.is_empty() && *s != "starting")
        .map(|s| format!("stage {s}: exited {exit_code}"))
        .unwrap_or_else(|| format!("exited {exit_code}"));
    match bail {
        Some(bail) => {
            let detail = bail.get("detail").and_then(|v| v.as_str()).unwrap_or("");
            let class = bail.get("class").and_then(|v| v.as_str()).unwrap_or("");
            if !detail.is_empty() {
                if !class.is_empty() && class != "other" {
                    format!("{class}: {detail}")
                } else {
                    detail.to_string()
                }
            } else {
                fallback
            }
        }
        None => fallback,
    }
}

/// Record `child_name` as done under `scope` in the artifact registry.
async fn mark_child_done(state: &dyn StateStore, scope: &str, child_name: &str) {
    let uri_str = done_uri(scope, child_name);
    match Uri::parse(&uri_str) {
        Ok(uri) => {
            if let Err(e) = state.write_into_registry(&uri, "").await {
                log::warn!("parallel group: failed to mark {child_name} done at {uri_str}: {e}");
            }
        }
        Err(e) => log::warn!("parallel group: invalid done URI {uri_str}: {e}"),
    }
}

/// Run a parallel group: fork one child per stage, launch via supervisor,
/// await completion, and apply the error policy.
pub(crate) async fn run_parallel(
    stage: &ExecutorStage,
    gremlin: &mut Gremlin,
    scope: &str,
    stage_usage_path: &str,
    enclosing_model: Option<&ModelURI>,
    enclosing_task_models: Option<&IndexMap<String, String>>,
) -> Result<(), RunError> {
    let ExecutorStage::Parallel {
        name: group_name,
        max_concurrent,
        cancel_on_error,
        error_policy,
        model,
        children,
        skip_if_exists: _,
        fork,
        join,
        task_models,
    } = stage
    else {
        unreachable!("run_parallel is only called for parallel stages")
    };

    let merged_task_models = crate::config::merge_task_models_runtime(
        None, // global defaults already baked into enclosing
        enclosing_task_models,
        task_models.as_ref(),
    );
    let enclosing_task_models = merged_task_models.as_ref();

    let total_children = children.len();

    // The run registry is threaded onto every launched gremlin's runtime
    // config so parallel children can be registered without a global run map.
    // When running standalone (no supervisor), build a throwaway registry for
    // the duration of this parallel group.
    let registry = gremlin.runtime_config.registry.clone().unwrap_or_else(|| {
        let (shutdown_tx, _rx) = tokio::sync::watch::channel(false);
        Arc::new(supervisor::run_registry::RunRegistry::new(shutdown_tx))
    });

    log::debug!(
        "parallel group {group_name}: starting with {total_children} children (max_concurrent={max_concurrent:?}, cancel_on_error={cancel_on_error}, error_policy={error_policy:?})"
    );

    // --- Resumption guard ---
    //
    // Done markers use a resume-stable scope: we strip the per-stage
    // attempt suffix from loop_iter so that markers written during an
    // earlier attempt are still visible after the supervisor appends
    // -resume-XXXX to the attempt on restart.
    let stable_loop_iter = {
        // loop_iter is "{base}~{stage_name}-{hex}[-resume-{hex}]*"
        // Strip the per-stage attempt suffix so done markers are
        // stable across resume regardless of nesting depth.
        let attempt = gremlin.state.read_str("attempt");
        if !attempt.is_empty() {
            let suffix = format!("~{attempt}");
            if let Some(pos) = gremlin.loop_iter.rfind(&suffix) {
                gremlin.loop_iter[..pos].to_string()
            } else {
                gremlin.loop_iter.clone()
            }
        } else {
            gremlin.loop_iter.clone()
        }
    };
    let inner_scope = stage_key(&stable_loop_iter, group_name);
    // Scope children under the enclosing sequence so that two
    // callers of the same recipe get distinct completion keys.
    let scope = stage_key(scope, &inner_scope);
    // Structural path for per-stage token accounting: the enclosing
    // `stage_usage_path` (stable sequence names, no iteration) plus this
    // group's own name. Deliberately excludes `loop_iter` (defaults to
    // "1", gains "~{seq}~{iteration}" inside loops) so repeated/resumed
    // executions accumulate into the same entry.
    let usage_scope = stage_key(stage_usage_path, group_name);
    let mut done: HashSet<String> = HashSet::new();
    for child in children {
        let child_name = child.first_stage_name().to_string();
        if gremlin
            .state
            .is_registered(&done_uri(&scope, &child_name))
            .await
        {
            done.insert(child_name);
        }
    }
    if done.len() == total_children && total_children > 0 {
        log::info!(
            "parallel group {group_name}: all {total_children} children already done — skipping"
        );
        return Ok(());
    }

    // Done-marker scopes stay unchanged. Identity also tracks the stage attempt:
    // a fresh attempt may share markers, but must not reuse a failed child's id.
    let ordinal = resolve_try(gremlin.state.store_ref(), &usage_scope, &scope, group_name)?;

    // --- Concurrency bound ---
    let semaphore: Option<Arc<tokio::sync::Semaphore>> = max_concurrent
        .filter(|&n| n > 0)
        .map(|n| Arc::new(tokio::sync::Semaphore::new(n as usize)));

    // --- Fork and launch children ---
    //
    // Each child is forked (artifacts copied, worktree branched, state
    // written) then launched via supervisor::launch_child, which registers
    // it in the run_map and spawns its tokio task. The semaphore permit is
    // acquired inside the spawned monitoring task so the launch loop never
    // blocks — max_concurrent bounds in-flight children without deadlocking
    // the parent.
    struct LaunchedChild {
        child_name: String,
        child_id: String,
        state_rx: watch::Receiver<RunState>,
        gremlin_rx: tokio::sync::oneshot::Receiver<Gremlin>,
    }

    let mut launched: Vec<LaunchedChild> = Vec::with_capacity(children.len());

    for child in children {
        let effective_model: Option<&ModelURI> = model.as_ref().or(enclosing_model);

        let child_name = child.first_stage_name().to_string();

        // Skip children already marked done.
        if done.contains(&child_name) {
            log::info!("parallel group {group_name}: child {child_name} already done — skipping");
            continue;
        }

        let child_id = child_id(gremlin.id.as_str(), group_name, ordinal, &child_name);
        let parent_id = gremlin.id.to_string();
        let group_name_owned = group_name.to_string();

        log::debug!(
            "parallel group {group_name}: forking child {child_name} (child_id={child_id})"
        );

        // Fork the child gremlin.
        let child_gremlin = gremlin
            .fork_with_context(
                &child_id,
                &parent_id,
                &group_name_owned,
                &child_name,
                None,
                child.clone_box(),
                effective_model,
                enclosing_task_models,
            )
            .await?;

        // Keep the original structural ancestry when the child runs its
        // branch-local definition, including after ID-based resume.
        let model_prefix = stage_key(&gremlin.state.read_str("model_stage_prefix"), &usage_scope);
        child_gremlin.state.patch(
            &[],
            &[(
                "model_stage_prefix".into(),
                serde_json::Value::String(model_prefix),
            )]
            .into_iter()
            .collect(),
        );

        // Populate the child workspace (fork commands run after fork()
        // completes). On failure the child state has already been
        // persisted as `running` by fork(), so record a terminal failure
        // and clean the partial workspace before propagating the error —
        // otherwise no child task ever finalizes the state and the
        // workspace is stranded.
        if let Err(error) = gremlin
            .run_fork_cmds(
                &child_id,
                &child_name,
                &parent_id,
                &group_name_owned,
                child_gremlin.workdir.as_ref().unwrap().path(),
                fork.as_ref().map(|f| f.cmds.as_slice()),
            )
            .await
        {
            child_gremlin.state.write_terminal_state(1);
            child_gremlin.clean(false).await;
            return Err(error);
        }

        log::debug!(
            "parallel group {group_name}: child {child_name} forked (state_dir={}, artifact_dir={})",
            child_gremlin.state.state_uri_display(),
            child_gremlin.state.artifact_uri_display()
        );

        // Launch the child via the supervisor — it becomes a first-class
        // gremlin visible in `gremlins ls`.
        let LaunchResult {
            state_rx,
            gremlin_rx,
        } = registry.launch_child(child_gremlin).await;

        launched.push(LaunchedChild {
            child_name,
            child_id,
            state_rx,
            gremlin_rx,
        });

        log::debug!("parallel group {group_name}: launched child via supervisor");
    }

    if launched.is_empty() {
        return Ok(());
    }

    // --- Await completion ---
    //
    // Each child has a watch::Receiver<RunState> that fires when the child
    // reaches a terminal state. We collect them via FuturesUnordered.
    let mut child_results: Vec<ChildOutcome> = Vec::with_capacity(launched.len());
    let mut first_error: Option<RunError> = None;

    // Indexed by position in `launched` — O(1) lookup for cancel_on_error.
    let child_ids: Vec<String> = launched.iter().map(|lc| lc.child_id.clone()).collect();

    // Track which children are still running (for cancel_on_error).
    let mut running: HashSet<usize> = (0..launched.len()).collect();

    // Spawn a future for each child that waits for its state_rx to change
    // to a terminal status, then reads the child's state.json to determine
    // the real outcome (exit code, error message).
    type ChildResult = (usize, String, String, Result<(), RunError>, Option<Gremlin>);
    let mut futs: FuturesUnordered<tokio::task::JoinHandle<ChildResult>> = FuturesUnordered::new();

    for (idx, lc) in launched.into_iter().enumerate() {
        let child_name = lc.child_name.clone();
        let child_id = lc.child_id.clone();
        let mut state_rx = lc.state_rx;
        let gremlin_rx = lc.gremlin_rx;
        let sem = semaphore.clone();
        let handle = tokio::spawn(async move {
            // Acquire semaphore permit inside the spawned task so the
            // launch loop never blocks on max_concurrent.
            let _permit = match sem {
                Some(s) => Some(s.acquire_owned().await.expect("semaphore closed")),
                None => None,
            };
            // Wait for the state to change to a terminal status.
            loop {
                match state_rx.changed().await {
                    Ok(()) => {
                        let state = state_rx.borrow().clone();
                        if state.status == "done" || state.status == "stopped" {
                            // Receive the gremlin back from the child task so
                            // we can use it for post-processing without
                            // reopening via config::state_root().
                            let gremlin = gremlin_rx.await.ok();
                            // Read the child's state.json to get the real outcome.
                            let outcome = match &gremlin {
                                Some(g) => {
                                    let raw = g.state.state_tree();
                                    let exit_code =
                                        raw.get("exit_code").and_then(|v| v.as_i64()).unwrap_or(1);
                                    if exit_code == 0 {
                                        Ok(())
                                    } else {
                                        let reason = child_failure_reason(
                                            &raw,
                                            g.state.stage_error().as_ref(),
                                            exit_code,
                                        );
                                        Err(RunError::StageFailed {
                                            stage: child_name.clone(),
                                            message: reason,
                                            source: None,
                                        })
                                    }
                                }
                                None => Err(RunError::Message(format!(
                                    "child {child_name} state file not found"
                                ))),
                            };
                            return (idx, child_name, child_id, outcome, gremlin);
                        }
                    }
                    Err(_) => {
                        // The sender dropped — the child task panicked or was
                        // cancelled before sending a terminal state. Treat as
                        // a failure so the parent doesn't hang.
                        return (
                            idx,
                            child_name.clone(),
                            child_id,
                            Err(RunError::Message(format!(
                                "child {child_name} terminated without reporting status"
                            ))),
                            None,
                        );
                    }
                }
            }
        });

        futs.push(handle);
    }

    while let Some(result) = futs.next().await {
        match result {
            Ok((idx, child_name, _child_id, outcome, gremlin)) => {
                running.remove(&idx);
                log::debug!(
                    "parallel group {group_name}: child {child_name} completed (outcome={})",
                    match &outcome {
                        Ok(()) => "Ok".to_string(),
                        Err(e) => format!("Err: {e}"),
                    }
                );

                match outcome {
                    Ok(()) => {
                        child_results.push(ChildOutcome {
                            child_name,
                            outcome: Ok(()),
                            gremlin,
                        });
                    }
                    Err(err) => {
                        if *cancel_on_error && first_error.is_none() {
                            first_error = Some(RunError::StageFailed {
                                stage: child_name.clone(),
                                message: err.to_string(),
                                source: None,
                            });
                            // Cancel all remaining running children — O(1)
                            // lookup via the child_ids vec.
                            for &running_idx in &running {
                                if let Some(rid) = child_ids.get(running_idx) {
                                    registry.stop_and_reap(rid).await;
                                }
                            }
                            child_results.push(ChildOutcome {
                                child_name,
                                outcome: Err(err),
                                gremlin,
                            });
                        } else {
                            child_results.push(ChildOutcome {
                                child_name,
                                outcome: Err(err),
                                gremlin,
                            });
                        }
                    }
                }
            }
            Err(join_error) => {
                if join_error.is_panic() {
                    let msg =
                        format!("parallel group {group_name}: a child task panicked: {join_error}");
                    log::error!("{msg}");
                    if first_error.is_none() {
                        first_error = Some(RunError::Message(msg));
                    }
                }
            }
        }
    }

    // --- Apply error policy ---
    let mut failed_names: HashSet<String> = HashSet::new();
    let mut real_errors: Vec<RunError> = Vec::new();
    let mut success_count = done.len();

    for outcome in &mut child_results {
        let outcome_ok = outcome.outcome.is_ok();
        if outcome_ok {
            success_count += 1;
        } else {
            failed_names.insert(outcome.child_name.clone());
            let err = std::mem::replace(&mut outcome.outcome, Ok(())).unwrap_err();
            real_errors.push(err);
        }
        log::debug!(
            "parallel group {group_name}: child {} recorded as {} (success_count={}, failed_names={:?})",
            outcome.child_name,
            if outcome_ok { "success" } else { "failure" },
            success_count,
            failed_names
        );
    }

    log::debug!(
        "parallel group {group_name}: applying error_policy={error_policy:?} (success_count={success_count}, failed_count={}, errors={:?})",
        real_errors.len(),
        real_errors.iter().map(|e| e.to_string()).collect::<Vec<_>>()
    );

    let group_error = match *error_policy {
        ErrorPolicy::Any => real_errors.into_iter().next(),
        ErrorPolicy::All => {
            if success_count == 0 && !real_errors.is_empty() {
                Some(real_errors.into_iter().next().unwrap())
            } else {
                None
            }
        }
    };

    let group_error = first_error.or(group_error);

    log::debug!(
        "parallel group {group_name}: group_error={:?}",
        group_error.as_ref().map(|e| e.to_string())
    );

    // --- Run join commands for each child (best-effort) ---
    if let Some(ref join_spec) = join {
        let parent_workdir = gremlin
            .workdir
            .as_ref()
            .map(|w| w.path().to_string_lossy().into_owned())
            .unwrap_or_default();
        let join_cwd = if parent_workdir.is_empty() {
            gremlin.project_root.clone()
        } else {
            PathBuf::from(&parent_workdir)
        };
        let cmd_strings: Vec<String> = join_spec.cmds.clone();
        for outcome in &child_results {
            let child_workdir = match &outcome.gremlin {
                Some(g) => g
                    .workdir
                    .as_ref()
                    .map(|w| w.path().to_string_lossy().into_owned())
                    .unwrap_or_default(),
                None => continue,
            };
            if child_workdir.is_empty() {
                continue;
            }
            let child_name = &outcome.child_name;

            let log_name = format!("join-{child_name}");
            let safe_name = sanitize_log_filename(child_name);
            let blob_name = format!("command_logs/join-{safe_name}.log");
            let log_writer = gremlin
                .state
                .open_blob(&blob_name, BlobMode::Append)
                .ok()
                .map(|b| b as Box<dyn std::io::Write + Send>);

            let mut env: HashMap<String, String> = gremlin.env.clone();
            env.insert("GREMLIN_WORKDIR".to_string(), parent_workdir.clone());
            env.insert("GREMLIN_FORK_WORKDIR".to_string(), child_workdir.clone());
            let empty_subs = HashMap::new();

            let result = run_logged_commands(
                &log_name,
                &cmd_strings,
                &join_cwd,
                &env,
                &empty_subs,
                None,
                log_writer,
                None,
            )
            .await;

            match result {
                Ok(r) if r.rc == 0 => {}
                Ok(r) => {
                    let detail = if !r.stderr.is_empty() {
                        &r.stderr
                    } else {
                        &r.output
                    };
                    log::warn!(
                        "parallel group {group_name}: join command(s) for child {child_name} exited {}: {}",
                        r.rc,
                        crate::core::text::truncate_tail(detail, 500),
                    );
                }
                Err(e) => {
                    log::warn!(
                        "parallel group {group_name}: join command(s) for child {child_name} failed: {e}",
                    );
                }
            }
        }
    }

    // --- Merge artifacts from successful children ---
    log::debug!(
        "parallel group {group_name}: merging artifacts from {} successful children",
        child_results.len() - failed_names.len()
    );
    for outcome in &child_results {
        if !failed_names.contains(&outcome.child_name) {
            if let Err(e) = merge_child_artifacts(gremlin, outcome).await {
                log::warn!(
                    "parallel group {group_name}: failed to merge artifacts from {}: {e}",
                    outcome.child_name
                );
            }
        }
    }

    // --- Aggregate child costs ---
    log::debug!(
        "parallel group {group_name}: aggregating costs from {} children",
        child_results.len()
    );
    for outcome in &child_results {
        aggregate_child_costs(
            gremlin,
            outcome,
            &usage_scope,
            !failed_names.contains(&outcome.child_name),
        );
    }

    // --- Mark children done ---
    for outcome in &child_results {
        if !failed_names.contains(&outcome.child_name) {
            mark_child_done(gremlin.state.store_ref(), &scope, &outcome.child_name).await;
        }
    }

    // --- Clean up children (best-effort) ---
    //
    // On success: remove everything (state and workspace).
    // On failure: only remove workspace (preserve state for forensics).
    // The pipeline author handles workspace cleanup in join.cmds; here we
    // clean up workspaces that join didn't handle.
    log::debug!(
        "parallel group {group_name}: cleaning up {} children",
        child_results.len()
    );
    for outcome in child_results {
        let child_name = &outcome.child_name;
        if group_error.is_none() {
            cleanup_child_fully(child_name, outcome.gremlin).await;
        } else {
            cleanup_child_workspace(child_name, outcome.gremlin).await;
        }
    }

    match group_error {
        Some(err) => Err(err),
        None => Ok(()),
    }
}

/// The result of one child gremlin's run.
struct ChildOutcome {
    child_name: String,
    outcome: Result<(), RunError>,
    gremlin: Option<Gremlin>,
}

/// Merge artifacts from a successful child into the parent registry.
async fn merge_child_artifacts(
    gremlin: &mut Gremlin,
    outcome: &ChildOutcome,
) -> Result<(), RunError> {
    use crate::executor::state::Collision;

    let child_gremlin = outcome.gremlin.as_ref().ok_or_else(|| {
        RunError::Message(format!(
            "child {} gremlin not available",
            outcome.child_name
        ))
    })?;
    gremlin
        .state
        .join(
            child_gremlin.state.store_ref(),
            Collision::Ignore,
            Some(&outcome.child_name),
        )
        .await
        .map_err(|e| RunError::Message(format!("artifact merge failed: {e}")))?;

    Ok(())
}

/// Aggregate token usage and subprocess cost from a child into the parent.
///
/// `usage_scope` is the structural enclosing group path for per-stage
/// token accounting; `child_succeeded` gates the per-stage breakdown so
/// failed children don't contribute partial usage (issue #2174). Flat
/// token usage and subprocess cost are aggregated regardless.
fn aggregate_child_costs(
    gremlin: &mut Gremlin,
    outcome: &ChildOutcome,
    usage_scope: &str,
    child_succeeded: bool,
) {
    let child_gremlin = match &outcome.gremlin {
        Some(g) => g,
        None => return,
    };
    let tree = child_gremlin.state.state_tree();
    if tree.is_empty() {
        return;
    }

    // Token usage.
    let mut usage_folded = false;
    if let Some(usage) = tree.get("token_usage").and_then(|v| v.as_object()) {
        let mut delta = HashMap::new();
        for (key, value) in usage {
            if let Some(n) = value.as_i64() {
                delta.insert(key.clone(), n);
            }
        }
        gremlin.state.accumulate_token_usage(&delta);
        usage_folded = !delta.is_empty();
    }

    // Per-stage token breakdown: read child's token_usage.jsonl, prefix
    // each stage with the enclosing scope, and append to the parent's.
    if child_succeeded
        && child_gremlin
            .state
            .store_ref()
            .exists(state::TOKEN_USAGE_JSONL)
    {
        let result = (|| -> Result<(), state::StateError> {
            let mut src_blob = child_gremlin
                .state
                .store_ref()
                .open(state::TOKEN_USAGE_JSONL, state::BlobMode::Read)?;
            let mut body = String::new();
            use std::io::Read;
            src_blob.read_to_string(&mut body)?;
            if body.is_empty() {
                return Ok(());
            }
            let mut dst_blob = gremlin
                .state
                .store_ref()
                .open(state::TOKEN_USAGE_JSONL, state::BlobMode::Append)?;
            use std::io::Write;
            let scope_dotted = usage_scope.replace('/', ".");
            for line in body.lines() {
                let trimmed = line.trim();
                if trimmed.is_empty() {
                    continue;
                }
                let mut val: serde_json::Value = match serde_json::from_str(trimmed) {
                    Ok(v) => v,
                    Err(e) => {
                        log::warn!("aggregate_child_costs: skipping malformed line: {e}");
                        continue;
                    }
                };
                match val.get_mut("stage").and_then(|s| s.as_str()) {
                    Some(stage) => {
                        let prefixed = format!("{scope_dotted}.{stage}");
                        val["stage"] = serde_json::Value::String(prefixed);
                    }
                    None => {
                        log::warn!(
                            "aggregate_child_costs: line missing 'stage' field \
                             — copying without prefix"
                        );
                    }
                }
                if let Err(e) = writeln!(dst_blob, "{}", val) {
                    log::warn!("aggregate_child_costs: write error merging token_usage.jsonl: {e}");
                }
            }
            Ok(())
        })();
        if let Err(e) = result {
            log::warn!("aggregate_child_costs: failed to merge token_usage.jsonl: {e}");
        }
    }

    // Subprocess cost.
    if let Some(cost) = tree.get("subprocess_cost_usd") {
        if let Some(n) = cost.as_f64() {
            gremlin.state.add_subprocess_cost(n);
        }
    }

    // Publish only after every parent write, including dropping the JSONL
    // writer above so buffered backends have committed the stage breakdown.
    if usage_folded {
        crate::events::emit_usage_committed(
            &crate::events::CorrId::new().with_run(gremlin.id.as_str()),
        );
    }
}

/// Remove everything a child owns (state and workspace).
async fn cleanup_child_fully(child_name: &str, gremlin: Option<Gremlin>) {
    match gremlin {
        Some(child) => child.clean(true).await,
        None => {
            log::debug!("parallel group: child {child_name} left nothing to clean (no gremlin)")
        }
    }
}

/// Remove only the child's workspace, preserving state for forensics.
async fn cleanup_child_workspace(child_name: &str, gremlin: Option<Gremlin>) {
    match gremlin {
        Some(child) => child.clean(false).await,
        None => {
            log::debug!("parallel group: child {child_name} left nothing to clean (no gremlin)")
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::builders::agent::AgentBuilder;
    use crate::builders::artifacts::output;
    use crate::builders::composite::ParallelBuilder;
    use crate::builders::exec::ExecBuilder;
    use crate::executor::test_harness::{exec, GremlinBuilder};
    use crate::test_support::within;

    use crate::clients::client::ModelURI;
    use crate::definition::ExecutorStage;
    use crate::definition::StageSpec;
    use crate::executor::state::{self, StateData};

    fn model(spec: &str) -> ModelURI {
        ModelURI::parse(spec).unwrap()
    }

    async fn fixture(
        stages: Vec<StageSpec>,
    ) -> (crate::test_support::Sandbox, Gremlin, ExecutorStage) {
        let (sandbox, mut gremlin) = GremlinBuilder::new(stages).build();
        let stage = gremlin.definition.next_stage().await.unwrap();
        (sandbox, gremlin, stage)
    }

    async fn run_group(stage: &ExecutorStage, gremlin: &mut Gremlin) -> Result<(), RunError> {
        run_parallel(stage, gremlin, "", "", None, None).await
    }

    fn group(children: impl IntoIterator<Item = StageSpec>) -> StageSpec {
        children
            .into_iter()
            .fold(ParallelBuilder::new("group"), |builder, child| {
                builder.stage(child)
            })
            .build()
            .unwrap()
    }

    #[tokio::test]
    async fn parallel_identity_distinguishes_paths_and_fresh_attempts() {
        let (_sandbox, mut gremlin, stage) = fixture(vec![group([exec("bad", "exit 1")])]).await;
        let set_attempt = |gremlin: &mut Gremlin, attempt: &str| {
            gremlin.state.patch(
                &[],
                &[("attempt".into(), serde_json::json!(attempt))]
                    .into_iter()
                    .collect(),
            );
        };
        set_attempt(&mut gremlin, "group-abcd");
        for (path, ordinal) in [("left", 1), ("right", 2)] {
            assert!(run_parallel(&stage, &mut gremlin, path, path, None, None)
                .await
                .is_err());
            let id = child_id(gremlin.id.as_str(), "group", ordinal, "bad");
            assert!(StateData::open(&id).is_ok(), "missing {id}");
        }
        let first_dir = StateData::open(&child_id(gremlin.id.as_str(), "group", 1, "bad"))
            .unwrap()
            .state_dir();
        // Revisiting the earlier path resumes its own ordinal, not the latest one.
        set_attempt(&mut gremlin, "group-abcd-resume-1234-resume-5678");
        assert!(
            run_parallel(&stage, &mut gremlin, "left", "left", None, None)
                .await
                .is_err()
        );
        assert_eq!(
            gremlin.state.read_field("parallel_tries").unwrap()["left/group"]["ordinal"],
            1
        );
        assert_eq!(
            StateData::open(&child_id(gremlin.id.as_str(), "group", 1, "bad"))
                .unwrap()
                .state_dir(),
            first_dir
        );
        // A fresh attempt gets a new id even though its marker scope is unchanged.
        let old = gremlin.state.read_field("parallel_tries").unwrap()["left/group"].clone();
        set_attempt(&mut gremlin, "group-ef01");
        assert!(
            run_parallel(&stage, &mut gremlin, "left", "left", None, None)
                .await
                .is_err()
        );
        let new = gremlin.state.read_field("parallel_tries").unwrap()["left/group"].clone();
        assert_eq!(old["scope"], new["scope"]);
        assert_eq!(new["ordinal"], 3);
        assert!(StateData::open(&child_id(gremlin.id.as_str(), "group", 3, "bad")).is_ok());
    }

    // --- Empty group ---

    #[tokio::test]
    async fn empty_parallel_group_succeeds() {
        let stage = ParallelBuilder::new("empty").build().unwrap();
        let (_sandbox, mut gremlin, stage) = fixture(vec![stage]).await;
        let result = run_group(&stage, &mut gremlin).await;
        assert!(result.is_ok());
    }

    // --- Single child success ---

    async fn assert_single_child_succeeds() {
        let (_sandbox, mut gremlin, stage) = fixture(vec![group([exec("a", "true")])]).await;
        let result = run_group(&stage, &mut gremlin).await;
        assert!(result.is_ok(), "expected Ok, got {result:?}");
    }

    #[tokio::test]
    async fn single_child_succeeds() {
        assert_single_child_succeeds().await;
    }

    // --- ErrorPolicy::Any ---

    #[tokio::test]
    async fn error_policy_any_bails_on_first_child_failure() {
        let stages = vec![ParallelBuilder::new("group")
            .error_policy(crate::definition::ErrorPolicy::Any)
            .stage(exec("bad", "gremlins-nonexistent-cmd-xyz"))
            .stage(exec("good", "true"))
            .build()
            .unwrap()];
        let (_sandbox, mut gremlin, stage) = fixture(stages).await;
        let result = run_group(&stage, &mut gremlin).await;
        match result {
            Err(RunError::StageFailed { stage, .. }) => {
                assert_eq!(stage, "bad");
            }
            other => panic!("expected StageFailed for 'bad', got {other:?}"),
        }
    }

    // --- ErrorPolicy::All ---

    #[tokio::test]
    async fn error_policy_all_succeeds_when_one_child_succeeds() {
        let stages = vec![ParallelBuilder::new("group")
            .error_policy(crate::definition::ErrorPolicy::All)
            .stage(exec("bad", "gremlins-nonexistent-cmd-xyz"))
            .stage(exec("good", "true"))
            .build()
            .unwrap()];
        let (_sandbox, mut gremlin, stage) = fixture(stages).await;
        let result = run_group(&stage, &mut gremlin).await;
        assert!(result.is_ok(), "expected Ok, got {result:?}");
    }

    #[tokio::test]
    async fn error_policy_all_bails_when_every_child_fails() {
        let stages = vec![ParallelBuilder::new("group")
            .error_policy(crate::definition::ErrorPolicy::All)
            .stage(exec("bad1", "gremlins-nonexistent-cmd-xyz"))
            .stage(exec("bad2", "gremlins-nonexistent-cmd-xyz"))
            .build()
            .unwrap()];
        let (_sandbox, mut gremlin, stage) = fixture(stages).await;
        let result = run_group(&stage, &mut gremlin).await;
        match result {
            Err(RunError::StageFailed { .. }) => {}
            other => panic!("expected StageFailed, got {other:?}"),
        }
    }

    // --- cancel_on_error ---

    #[tokio::test]
    async fn cancel_on_error_aborts_siblings_on_first_failure() {
        let stages = vec![ParallelBuilder::new("group")
            .cancel_on_error(true)
            .error_policy(crate::definition::ErrorPolicy::Any)
            .max_concurrent(1)
            .stage(exec("bad", "gremlins-nonexistent-cmd-xyz"))
            .stage(exec("slow", "sleep 1"))
            .build()
            .unwrap()];
        let (_sandbox, mut gremlin, stage) = fixture(stages).await;
        let result = run_group(&stage, &mut gremlin).await;
        match result {
            Err(RunError::StageFailed { stage, .. }) => {
                assert_eq!(stage, "bad");
            }
            other => panic!("expected StageFailed for 'bad', got {other:?}"),
        }
    }

    // --- max_concurrent bounding ---

    #[tokio::test]
    async fn max_concurrent_bounds_concurrency() {
        let stages = vec![ParallelBuilder::new("group")
            .max_concurrent(1)
            .stage(exec("a", "sleep 0.1"))
            .stage(exec("b", "sleep 0.1"))
            .stage(exec("c", "sleep 0.1"))
            .build()
            .unwrap()];
        let (_sandbox, mut gremlin, stage) = fixture(stages).await;
        let result = run_group(&stage, &mut gremlin).await;
        assert!(result.is_ok(), "expected Ok, got {result:?}");
    }

    // --- Resumption after partial completion ---

    #[tokio::test]
    async fn resumption_skips_already_done_children() {
        let stages = vec![group([exec("a", "true"), exec("b", "true")])];
        let (_sandbox, mut gremlin, stage) = fixture(stages).await;

        let scope = stage_key(&gremlin.loop_iter, "group");
        mark_child_done(gremlin.state.store_ref(), &scope, "a").await;

        let result = run_group(&stage, &mut gremlin).await;
        assert!(result.is_ok(), "expected Ok, got {result:?}");

        assert!(gremlin.state.is_registered(&done_uri(&scope, "a")).await);
        assert!(gremlin.state.is_registered(&done_uri(&scope, "b")).await);
    }

    #[tokio::test]
    async fn fully_done_group_is_skipped_entirely() {
        let stages = vec![group([
            exec("a", "gremlins-nonexistent-cmd-xyz"),
            exec("b", "gremlins-nonexistent-cmd-xyz"),
        ])];
        let (_sandbox, mut gremlin, stage) = fixture(stages).await;

        let scope = stage_key(&gremlin.loop_iter, "group");
        mark_child_done(gremlin.state.store_ref(), &scope, "a").await;
        mark_child_done(gremlin.state.store_ref(), &scope, "b").await;

        let result = run_group(&stage, &mut gremlin).await;
        assert!(result.is_ok(), "expected Ok, got {result:?}");
    }

    // --- Artifact merge ---

    #[tokio::test]
    async fn child_artifacts_are_merged_into_parent() {
        let stages = vec![ParallelBuilder::new("group")
            .stage(
                ExecBuilder::new("writer")
                    .output("output", output("artifact://out.txt"))
                    .cmds(vec!["echo hello > {output}".to_string()])
                    .build()
                    .unwrap(),
            )
            .build()
            .unwrap()];
        let (_sandbox, mut gremlin, stage) = fixture(stages).await;

        let result = run_group(&stage, &mut gremlin).await;
        assert!(result.is_ok(), "expected Ok, got {result:?}");

        let merged_key = "writer/out.txt";
        let registered = gremlin
            .state
            .is_registered(&format!("artifact://{merged_key}"))
            .await;
        assert!(registered, "parent registry should contain {merged_key}");
    }

    /// A parallel group's explicit `model:` is an enclosing model for its
    /// children, so it must keep beating the selected profile's
    /// `model-by-stage` map. The group model succeeds, the profile
    /// `plan` mapping would fail the child.
    #[tokio::test]
    async fn parallel_group_model_beats_profile_stage_model() {
        let stages = vec![ParallelBuilder::new("group")
            .model(model("cmd/sh -c 'cat > /dev/null'"))
            .stage(AgentBuilder::new("plan").prompt("hi").build().unwrap())
            .build()
            .unwrap()];
        let (_sandbox, mut gremlin, stage) = fixture(stages).await;
        gremlin
            .runtime_config
            .profile_stage_models_exact
            .insert("plan".to_string(), "cmd/false".to_string());

        let result = run_group(&stage, &mut gremlin).await;
        assert!(
            result.is_ok(),
            "group model should beat profile stage model, got {result:?}"
        );
    }

    // --- Descendant log routing ---

    #[tokio::test]
    async fn registry_parallel_logs_preserve_child_and_nested_dispatch_records() {
        use crate::builders::composite::SequenceBuilder;
        use crate::events::{
            emit_corr_event_with_context, init_bus, CorrId, EventContext, EventKind, Recv,
            SubscriberRegistration,
        };
        use crate::log_record::LogRecord;

        let parent = format!("log-parallel-{}", state::token_hex(8));
        let child = format!("{parent}.fanout.1.child");
        let grandchild = format!("{child}.inner.1.grandchild");
        let gates = tempfile::tempdir().unwrap();
        let child_gate = gates.path().join("child");
        let grandchild_gate = gates.path().join("grandchild");
        let gated = |name: &str, path: &std::path::Path, code| {
            exec(
                name,
                &format!(
                    "while [ ! -f '{}' ]; do sleep 0.01; done; exit {code}",
                    path.display()
                ),
            )
        };
        // Failure keeps both descendant stores available after real fan-in cleanup.
        let inner = ParallelBuilder::new("inner")
            .stage(gated("grandchild", &grandchild_gate, 1))
            .build()
            .unwrap();
        let branch = SequenceBuilder::new("child")
            .stage(gated("emit", &child_gate, 0))
            .stage(inner)
            .build()
            .unwrap();
        let fanout = ParallelBuilder::new("fanout")
            .stage(branch)
            .build()
            .unwrap();
        let (_sandbox, gremlin) = GremlinBuilder::new([fanout]).id(&parent).build();
        let registry = gremlin.runtime_config.registry.clone().unwrap();
        let (observer, mut rx) = init_bus()
            .subscribe(SubscriberRegistration::lossless(
                CorrId::new().with_run(&parent),
            ))
            .unwrap();
        let mut launched = registry.launch_child(gremlin).await;
        let ids = [&child, &grandchild];
        let paths = [&child_gate, &grandchild_gate];
        let mut injected = [false; 2];
        let mut originals = Vec::new();
        within(10, "nested parallel fixture emission", async {
            while !injected.iter().all(|done| *done) {
                let Recv::Event(event) = rx.recv().await else { panic!("bus closed") };
                for level in 0..2 {
                    if !injected[level]
                        && event.corr_id().run() == Some(ids[level].as_str())
                        && matches!(event.kind(), EventKind::LogLine { line, .. } if line == "exec: preparing")
                    {
                        let corr = event.corr_id().clone().with_turn_token(format!("fixture-turn-{level}"));
                        assert!(corr.stage_run_id().is_some());
                        for payload in [
                            EventKind::LogLine { level: crate::events::LogLevel::Info, line: format!("fixture-{level}: first\nsecond\n") },
                            EventKind::StreamChunk { text: format!("fixture-{level}: stream\nchunk\n") },
                        ] {
                            emit_corr_event_with_context(&corr, EventContext {
                                model: Some(format!("fixture-model-{level}")),
                                task_kind: Some(format!("fixture-task-{level}")),
                            }, payload);
                        }
                        injected[level] = true;
                        std::fs::write(paths[level], "go").unwrap();
                    }
                }
                originals.push(event);
            }
        }).await;
        within(10, "registry parent completion", async {
            while launched.state_rx.borrow().status == "running" {
                launched.state_rx.changed().await.unwrap();
            }
        })
        .await;
        assert_eq!(launched.state_rx.borrow().status, "stopped");
        let _finished = launched.gremlin_rx.await.unwrap();
        drop(observer);
        while let Recv::Event(event) = rx.recv().await {
            originals.push(event);
        }
        let fixture_event = |kind: &EventKind| match kind {
            EventKind::LogLine { line, .. } => line.starts_with("fixture-"),
            EventKind::StreamChunk { text } => text.starts_with("fixture-"),
            _ => false,
        };
        let originals: Vec<_> = originals
            .iter()
            .filter(|event| fixture_event(event.kind()))
            .collect();
        assert_eq!(originals.len(), 4, "no synthetic parent relays");
        for (level, id) in [&parent, &child, &grandchild].into_iter().enumerate() {
            let store = StateData::open(id).unwrap();
            let mut content = String::new();
            store
                .open_blob(state::RUN_LOG_BLOB, state::BlobMode::Read)
                .unwrap()
                .read_to_string(&mut content)
                .unwrap();
            assert!(!content.contains("[parallel:"), "relay prefix in {id}");
            let records: Vec<_> = content
                .lines()
                .map(|line| LogRecord::decode(line).unwrap())
                .filter(|record| fixture_event(&record.event))
                .map(|record| serde_json::to_value(record).unwrap())
                .collect();
            let expected: Vec<_> = originals
                .iter()
                .filter(|event| level < 2 || event.corr_id().run() == Some(grandchild.as_str()))
                .map(|event| {
                    serde_json::from_str::<serde_json::Value>(&LogRecord::encode(event).unwrap())
                        .unwrap()
                })
                .collect();
            assert_eq!(records.len(), if level < 2 { 4 } else { 2 });
            // Full equality checks timestamp, sequence, CorrId, context and multiline payload.
            assert_eq!(records, expected, "dispatch metadata changed in {id}");
        }
    }

    async fn descendant_lines(
        rx: &mut crate::events::ReceiverHalf<crate::events::EventKind>,
        run: &str,
        prefixes: &[&str],
    ) -> Vec<String> {
        within(10, "expected descendant log lines", async {
            let mut lines = Vec::new();
            loop {
                let crate::events::Recv::Event(event) = rx.recv().await else {
                    panic!("descendant log bus closed");
                };
                if let crate::events::EventKind::LogLine { line, .. } = event.kind() {
                    if event
                        .corr_id()
                        .run()
                        .is_some_and(|id| id.starts_with(&format!("{run}.")))
                    {
                        lines.push(format!("{} {line}", event.corr_id().run().unwrap()));
                    }
                }
                if prefixes.iter().all(|prefix| {
                    lines
                        .iter()
                        .any(|line| line.contains(prefix) && line.contains("exec: running"))
                }) {
                    return lines;
                }
            }
        })
        .await
    }

    #[tokio::test]
    async fn child_logs_keep_descendant_identity_without_relay() {
        let stages = vec![ParallelBuilder::new("group")
            .error_policy(crate::definition::ErrorPolicy::All)
            .stage(exec("a", "true"))
            .stage(exec("bad", "gremlins-nonexistent-cmd-xyz"))
            .build()
            .unwrap()];
        let (_sandbox, mut gremlin, stage) = fixture(stages).await;

        let (_sub, mut parent_log_rx) = crate::events::subscribe_all();

        // ErrorPolicy::All with one failing child keeps group_error None so
        // `run_parallel` still cleans up successful children (child `a`).
        let _ = run_group(&stage, &mut gremlin).await;

        let lines = descendant_lines(
            &mut parent_log_rx,
            gremlin.id.as_str(),
            &[".group.1.a ", ".group.1.bad "],
        )
        .await;

        // The successful child `a` is cleaned up after fan-in, so its own log
        // is gone; its events still retain the original descendant identity.
        assert!(
            lines.iter().any(|l| l.contains(".group.1.a ")),
            "parent log should receive successful child `a`'s lines: {lines:?}"
        );
        assert!(
            lines.iter().any(|l| l.contains(".group.1.bad ")),
            "parent log should receive failing child `bad`'s lines: {lines:?}"
        );
    }

    #[tokio::test]
    async fn child_own_log_file_is_not_prefixed() {
        let stages = vec![ParallelBuilder::new("group")
            .error_policy(crate::definition::ErrorPolicy::Any)
            .stage(exec("bad", "gremlins-nonexistent-cmd-xyz"))
            .build()
            .unwrap()];
        let (_sandbox, mut gremlin, stage) = fixture(stages).await;

        let (_sub, mut parent_log_rx) = crate::events::subscribe_all();

        let result = run_group(&stage, &mut gremlin).await;
        assert!(result.is_err(), "expected failing child, got Ok");

        let lines =
            descendant_lines(&mut parent_log_rx, gremlin.id.as_str(), &[".group.1.bad "]).await;

        // Descendant events preserve the raw, un-timestamped payload.
        // Routing adds no synthetic parent events or payload prefixes.
        let relayed: Vec<&str> = lines
            .iter()
            .filter_map(|l| l.split_once(".group.1.bad ").map(|(_, payload)| payload))
            .collect();
        assert!(
            !relayed.is_empty(),
            "parent log should relay `bad`'s line: {lines:?}"
        );
        assert!(
            relayed.iter().any(|p| p.contains("exec: running")),
            "relayed payload should include the raw child part: {relayed:?}"
        );
        for payload in &relayed {
            assert!(
                !payload.chars().next().is_some_and(|c| c.is_ascii_digit()),
                "relayed payload must be un-timestamped, got: {payload:?}"
            );
        }

        // Failed children keep their state for forensics; their own log file
        // must stay unprefixed and timestamped.
        let child_state =
            StateData::open(&child_id(gremlin.id.as_str(), "group", 1, "bad")).unwrap();
        let mut child_log = String::new();
        child_state
            .open_blob("log", state::BlobMode::Read)
            .unwrap()
            .read_to_string(&mut child_log)
            .unwrap();
        assert!(
            child_log.contains("exec: running"),
            "child log should contain its own log lines: {child_log}"
        );
        assert!(
            !child_log.contains("[parallel:group/bad]"),
            "child's own log file must not contain parent relay prefix: {child_log}"
        );
    }

    fn stage_state(stage: &str) -> serde_json::Map<String, serde_json::Value> {
        serde_json::json!({"stage": stage})
            .as_object()
            .unwrap()
            .clone()
    }

    fn bail_state(class: &str) -> serde_json::Map<String, serde_json::Value> {
        serde_json::json!({"class": class, "detail": "artifact not bound: hello"})
            .as_object()
            .unwrap()
            .clone()
    }

    #[test]
    fn child_failure_reason_prefers_bail_detail_with_class() {
        let raw = stage_state("starting");
        let bail = bail_state("wiring");
        assert_eq!(
            child_failure_reason(&raw, Some(&bail), 1),
            "wiring: artifact not bound: hello"
        );
    }

    #[test]
    fn child_failure_reason_omits_other_class_prefix() {
        let raw = stage_state("starting");
        let bail = bail_state("other");
        assert_eq!(
            child_failure_reason(&raw, Some(&bail), 1),
            "artifact not bound: hello"
        );
    }

    #[test]
    fn child_failure_reason_falls_back_to_stage_field() {
        let raw = stage_state("run");
        assert_eq!(child_failure_reason(&raw, None, 3), "stage run: exited 3");
    }

    #[test]
    fn child_failure_reason_falls_back_to_bare_exit_code() {
        let raw = stage_state("starting");
        assert_eq!(child_failure_reason(&raw, None, 2), "exited 2");
    }

    // --- Token usage JSONL merge ---

    #[tokio::test]
    async fn child_cost_commit_observes_persisted_success_and_failure() {
        use crate::events::{init_bus, CorrId, EventKind, SubscriberRegistration};
        use std::sync::atomic::{AtomicUsize, Ordering};

        for succeeded in [true, false] {
            let (_child_dir, child) = GremlinBuilder::new([]).build();
            child.state.accumulate_token_usage(&HashMap::from([
                ("prompt_tokens".into(), 10),
                ("completion_tokens".into(), 3),
            ]));
            let parent_dir = tempfile::tempdir().unwrap();
            let id = if succeeded {
                "gr-parallel-commit-success"
            } else {
                "gr-parallel-commit-failure"
            };
            let mut parent = GremlinBuilder::new([]).id(id).at(
                parent_dir.path().to_owned(),
                None,
                parent_dir.path().to_owned(),
            );
            state::write_state(
                parent_dir.path(),
                serde_json::json!({"id": id}).as_object().unwrap(),
            )
            .unwrap();
            parent
                .state
                .accumulate_token_usage(&HashMap::from([("prompt_tokens".into(), 2)]));
            let path = parent.state.state_dir().to_owned();
            let corr = CorrId::new().with_run(id);
            let expected_corr = corr.clone();
            let commits = Arc::new(AtomicUsize::new(0));
            let observed = commits.clone();
            // Filters execute synchronously inside emit: reading here catches
            // notifications sent before run totals are persisted.
            let (_subscriber, _receiver) = init_bus()
                .subscribe_filtered(SubscriberRegistration::lossless(corr), move |event| {
                    if event.corr_id() == &expected_corr
                        && matches!(event.kind(), EventKind::UsageCommitted {})
                    {
                        let totals: serde_json::Value = serde_json::from_slice(
                            &std::fs::read(path.join("state.json")).unwrap(),
                        )
                        .unwrap();
                        assert_eq!(totals["token_usage"]["prompt_tokens"], 12);
                        assert_eq!(totals["token_usage"]["completion_tokens"], 3);
                        observed.fetch_add(1, Ordering::SeqCst);
                    }
                    true
                })
                .unwrap();
            let outcome = ChildOutcome {
                child_name: "scout".into(),
                outcome: if succeeded {
                    Ok(())
                } else {
                    Err(RunError::Message("child failed".into()))
                },
                gremlin: Some(child),
            };
            aggregate_child_costs(&mut parent, &outcome, "outer/group", succeeded);
            assert_eq!(commits.load(Ordering::SeqCst), 1);
        }
    }

    #[tokio::test]
    async fn child_without_token_usage_does_not_commit_usage() {
        use crate::events::{init_bus, CorrId, EventKind, SubscriberRegistration};
        use std::sync::atomic::{AtomicUsize, Ordering};

        for cost_only in [false, true] {
            let (_child_dir, child) = GremlinBuilder::new([]).build();
            if cost_only {
                child.state.add_subprocess_cost(0.25);
            }
            let id = if cost_only {
                "gr-parallel-no-usage-cost-only"
            } else {
                "gr-parallel-no-usage"
            };
            let parent_dir = tempfile::tempdir().unwrap();
            let mut parent = GremlinBuilder::new([]).id(id).at(
                parent_dir.path().to_owned(),
                None,
                parent_dir.path().to_owned(),
            );
            state::write_state(
                parent_dir.path(),
                serde_json::json!({"id": id}).as_object().unwrap(),
            )
            .unwrap();
            // Existing parent usage must not cause a child usage notification.
            parent
                .state
                .accumulate_token_usage(&HashMap::from([("prompt_tokens".into(), 2)]));
            let corr = CorrId::new().with_run(id);
            let expected_corr = corr.clone();
            let commits = Arc::new(AtomicUsize::new(0));
            let observed = commits.clone();
            // Count synchronously so the assertion needs no receiver scheduling.
            let (_subscriber, _receiver) = init_bus()
                .subscribe_filtered(SubscriberRegistration::lossless(corr), move |event| {
                    if event.corr_id() == &expected_corr
                        && matches!(event.kind(), EventKind::UsageCommitted {})
                    {
                        observed.fetch_add(1, Ordering::SeqCst);
                    }
                    true
                })
                .unwrap();
            let outcome = ChildOutcome {
                child_name: "scout".into(),
                outcome: Ok(()),
                gremlin: Some(child),
            };
            aggregate_child_costs(&mut parent, &outcome, "group", true);
            assert_eq!(commits.load(Ordering::SeqCst), 0);
        }
    }

    #[tokio::test]
    async fn child_token_usage_jsonl_is_prefixed_and_merged() {
        let (_child_dir, child) = GremlinBuilder::new([]).build();
        std::fs::write(
            child.state.state_dir().join(state::TOKEN_USAGE_JSONL),
            "{\"stage\":\"scout\",\"prompt_tokens\":10}\n",
        )
        .unwrap();
        let parent_dir = tempfile::tempdir().unwrap();
        let mut parent = GremlinBuilder::new([]).id("gr-parent").at(
            parent_dir.path().to_owned(),
            None,
            parent_dir.path().to_owned(),
        );
        let outcome = ChildOutcome {
            child_name: "scout".into(),
            outcome: Ok(()),
            gremlin: Some(child),
        };
        aggregate_child_costs(&mut parent, &outcome, "group", true);
        let body = std::fs::read_to_string(parent.state.state_dir().join(state::TOKEN_USAGE_JSONL))
            .unwrap();
        let v: serde_json::Value = serde_json::from_str(body.trim()).unwrap();
        assert_eq!(v["stage"], "group.scout");
        assert_eq!(v["prompt_tokens"], 10);
    }
}
