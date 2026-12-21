//! The parallel fan-out / fan-in executor.
//!
//! [`run_parallel`] destructures a [`StageSpec::Parallel`], guards against
//! already-completed groups, forks one child gremlin per stage via
//! [`Gremlin::fork`], launches each through [`supervisor::run_registry::RunRegistry::launch_claimed_child`] so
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

use crate::core::proc::{run_logged_commands, sanitize_log_filename};
use crate::definition::ErrorPolicy;
use crate::definition::{ExecutorStage, GremlinDefinition};
use crate::executor::gremlin::Gremlin;
use crate::executor::stage_boundary::stage_key;
use crate::executor::state::progress::{branch_cursor_frame, branch_cursor_path};
use crate::executor::supervisor::run_registry::InactiveRunClaim;
use crate::executor::supervisor::{self, LaunchResult, RunState};
use crate::executor::RunError;
use crate::model_uri::ModelURI;

mod identity;

#[cfg(test)]
#[path = "parallel/accounting_tests.rs"]
mod accounting_tests;

#[cfg(test)]
#[path = "parallel/resume_tests.rs"]
mod resume_tests;

#[cfg(test)]
#[path = "parallel/rewind_tests.rs"]
mod rewind_tests;

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct RewindSeed {
    cursor: serde_json::Value,
    keys: Vec<String>,
    source_snapshot: Option<RewindSource>,
}

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct RewindSource {
    attempt: std::path::PathBuf,
    bindings: std::collections::BTreeMap<String, String>,
    history: serde_json::Value,
}

fn rewind_seed(
    frame: Option<&serde_json::Value>,
    name: &str,
) -> Result<Option<RewindSeed>, RunError> {
    let Some(value) = frame.and_then(|frame| frame.get("rewind_seed")) else {
        return Ok(None);
    };
    let invalid = || RunError::Message(format!("invalid rewind_seed for branch {name}"));
    let seed: RewindSeed = serde_json::from_value(value.clone()).map_err(|_| invalid())?;
    if frame.is_some_and(|frame| {
        frame.get("done").and_then(|v| v.as_bool()) != Some(false)
            || frame.get("cursor_run_id").is_some()
    }) || !seed.cursor.is_object()
        || seed.cursor.get("name").and_then(|v| v.as_str()) != Some(name)
        || seed.cursor.get("type").and_then(|v| v.as_str()).is_none()
        || seed.cursor.get("done").and_then(|v| v.as_bool()) != Some(false)
        || seed.source_snapshot.as_ref().is_some_and(|source| {
            !source.attempt.is_absolute()
                || !source.history.is_array()
                || seed
                    .keys
                    .iter()
                    .any(|key| !source.bindings.contains_key(key))
                || source.bindings.len() != seed.keys.len()
        })
    {
        return Err(invalid());
    }
    Ok(Some(seed))
}

async fn seed_rewind_child(child: &mut Gremlin, seed: RewindSeed) -> Result<(), RunError> {
    // Historical seeds carry exact immutable publication bindings, not a run ID
    // whose latest attempt can change between planning and dispatch.
    let retained = if seed.source_snapshot.is_none() {
        let registered = child.state.keys().await;
        let keys = if seed.keys.is_empty() {
            registered
        } else {
            if let Some(key) = seed.keys.iter().find(|key| !registered.contains(key)) {
                return Err(RunError::Message(format!(
                    "rewind seed artifact is not registered: {key}"
                )));
            }
            seed.keys.clone()
        };
        Some(
            child
                .state
                .store_ref()
                .checkout_registry(&keys)
                .await
                .map_err(|error| RunError::Message(error.to_string()))?,
        )
    } else {
        None
    };
    let expected = child.state.state_tree();
    let mut fields = expected.clone();
    fields.insert("cursor".into(), seed.cursor);
    fields.remove("parallel_attempts");
    fields.remove("published_outputs");
    fields.insert(
        "progress_history".into(),
        seed.source_snapshot
            .as_ref()
            .map_or_else(|| serde_json::json!([]), |source| source.history.clone()),
    );
    fields.insert("progress_history_complete".into(), true.into());
    // Fork the NEW child's attempt, never the historical source child's.
    // This retains fresh identity/model/definition provenance and drops all
    // inherited registry bindings before importing the selected source keys.
    let forked = child
        .state
        .fork_to_stage_conditional(&expected, &[], &fields, None)
        .await
        .map_err(|error| RunError::Message(error.to_string()))?;
    child.state.swap_store(forked);
    if let Some(retained) = retained {
        child
            .state
            .join(
                retained.store.as_ref(),
                crate::executor::state::contracts::Collision::Error,
                None,
            )
            .await
            .map_err(|error| RunError::Message(error.to_string()))?;
    }
    if let Some(source) = seed.source_snapshot {
        for (key, binding) in source.bindings {
            let uri = crate::artifacts::uri::Uri::parse(&key)
                .map_err(|error| RunError::Message(error.to_string()))?;
            child
                .state
                .copy_into_registry(&uri, std::path::Path::new(&binding))
                .await
                .map_err(|error| RunError::Message(error.to_string()))?;
        }
    }
    Ok(())
}

// Before a fresh child's first stage, bootstrap is still pending. A stage
// cursor here would incorrectly skip bootstrap on both launch and recovery.
fn awaiting_first_stage(child: &Gremlin) -> bool {
    let state = child.state.state_tree();
    state.get("parallel_admitted") == Some(&serde_json::Value::Bool(true))
        && state.get("progress_history_complete") == Some(&serde_json::Value::Bool(true))
        && state
            .get("progress_history")
            .and_then(|v| v.as_array())
            .is_some_and(Vec::is_empty)
}

fn propagate_selection(
    child: &mut Gremlin,
    selection: &crate::definition::ResolvedModelSelection,
) -> Result<(), RunError> {
    let expected = child.state.state_tree();
    let bytes = child.state.read_definition()?;
    let mut snapshot = crate::definition::r#static::expanded::parse_expanded_json(&bytes)
        .map_err(|e| RunError::Message(e.to_string()))?;
    let root = snapshot
        .as_object_mut()
        .ok_or_else(|| RunError::Message("invalid child definition snapshot".into()))?;
    let resolved = serde_json::json!(selection);
    if root.get("resolved_model_selection") == Some(&resolved) {
        return Ok(());
    }
    root.insert("resolved_model_selection".into(), resolved);
    root.insert(
        "default_model".into(),
        selection.default_model.clone().into(),
    );
    let bytes = serde_json::to_vec(&snapshot).map_err(|e| RunError::Message(e.to_string()))?;
    crate::definition::StaticDefinition::from_expanded_bytes(&bytes, None, None)
        .map_err(|e| RunError::Message(e.to_string()))?;
    let fields = serde_json::json!({"model":selection.default_model,"model_override":selection.default_model,"model_selection_profile":null});
    child
        .state
        .publish_resume_conditional(
            &expected,
            fields.as_object().unwrap(),
            Some(&bytes),
            &Default::default(),
        )
        .map_err(RunError::Message)?;
    child.model_override = Some(selection.default_model.clone());
    Ok(())
}

use identity::{child_id, resolve_try};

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

/// Run a parallel group: fork one child per stage, launch via supervisor,
/// await completion, and apply the error policy.
pub(crate) async fn run_parallel(
    stage: &ExecutorStage,
    gremlin: &mut Gremlin,
    stage_usage_path: &str,
    cursor_path: &[String],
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

    let usage_scope = stage_key(stage_usage_path, group_name);
    let group = ParallelGroup {
        name: group_name,
        children,
        cursor_path,
        usage_scope: &usage_scope,
        model: model.as_ref().or(enclosing_model),
        task_models: merged_task_models.as_ref(),
        fork: fork.as_ref(),
        registry,
    };
    let Some((done, pending)) = group.read_frame(gremlin)? else {
        return Ok(());
    };
    let ordinal = resolve_try(
        gremlin.state.store_ref(),
        &usage_scope,
        cursor_path,
        group_name,
    )?;
    gremlin.ensure_accounting()?;
    let limit = max_concurrent
        .filter(|n| *n > 0)
        .map(|n| n as usize)
        .unwrap_or(usize::MAX);
    let (mut child_results, first_error) = group
        .schedule_pending(gremlin, pending, ordinal, limit, *cancel_on_error)
        .await?;
    let group_error = apply_error_policy(
        group_name,
        *error_policy,
        done.len(),
        &mut child_results,
        first_error,
    );
    run_join_commands(gremlin, group_name, join.as_ref(), &child_results).await;
    if group_error.is_none() {
        finalize_group(gremlin, cursor_path, child_results).await?;
    }
    match group_error {
        Some(err) => Err(err),
        None => Ok(()),
    }
}

struct PendingChild<'a> {
    definition: &'a dyn GremlinDefinition,
    recorded: Option<String>,
    completed: bool,
    seed: Option<RewindSeed>,
}

struct ParallelGroup<'a> {
    name: &'a str,
    children: &'a [Box<dyn GremlinDefinition>],
    cursor_path: &'a [String],
    usage_scope: &'a str,
    model: Option<&'a ModelURI>,
    task_models: Option<&'a IndexMap<String, String>>,
    fork: Option<&'a crate::definition::ForkSpec>,
    registry: Arc<supervisor::run_registry::RunRegistry>,
}

impl<'a> ParallelGroup<'a> {
    #[allow(clippy::type_complexity)]
    fn read_frame(
        &self,
        gremlin: &Gremlin,
    ) -> Result<
        Option<(
            HashSet<String>,
            std::collections::VecDeque<PendingChild<'a>>,
        )>,
        RunError,
    > {
        let cursor_path = self.cursor_path;
        let parent_store = gremlin.state.store_handle();
        let cursor = gremlin.state.read_field("cursor");
        let group_frame = cursor_path.iter().fold(cursor.as_ref(), |frame, key| {
            frame.and_then(|frame| frame.get(key))
        });
        if group_frame
            .and_then(|f| f.get("finalized"))
            .and_then(|v| v.as_bool())
            == Some(true)
        {
            return Ok(None);
        }
        if group_frame
            .and_then(|f| f.get("branches"))
            .is_some_and(|v| !v.is_object())
        {
            return Err(RunError::Message("invalid parallel branches".into()));
        }
        let mut done = HashSet::new();
        let mut pending = std::collections::VecDeque::new();
        for child in self.children {
            let name = child.first_stage_name();
            let previous = group_frame
                .and_then(|f| f.get("branches"))
                .and_then(|f| f.get(name));
            if let Some(frame) = previous {
                if frame.get("type").and_then(|v| v.as_str()) != Some("branch")
                    || frame.get("name").and_then(|v| v.as_str()) != Some(name)
                    || frame.get("done").and_then(|v| v.as_bool()).is_none()
                {
                    return Err(RunError::Message(format!(
                        "invalid branch frame for {name}"
                    )));
                }
            }
            let completed = previous
                .and_then(|f| f.get("done"))
                .and_then(|v| v.as_bool())
                == Some(true);
            let seed = rewind_seed(previous, name)?;
            let recorded = previous.and_then(|f| f.get("cursor_run_id"));
            let recorded = match recorded {
                Some(value) => Some(
                    value
                        .as_str()
                        .filter(|id| !id.is_empty())
                        .ok_or_else(|| {
                            RunError::Message(format!("invalid cursor_run_id for branch {name}"))
                        })?
                        .to_owned(),
                ),
                None => None,
            };
            if previous.is_none() {
                parent_store.cursor_enter(
                    &branch_cursor_path(cursor_path, name),
                    branch_cursor_frame(name, None),
                )?;
            }
            if completed && recorded.is_none() {
                done.insert(name.to_owned());
            } else {
                pending.push_back(PendingChild {
                    definition: child.as_ref(),
                    recorded,
                    completed,
                    seed,
                });
            }
        }
        Ok(Some((done, pending)))
    }
    async fn schedule_pending(
        &self,
        gremlin: &mut Gremlin,
        mut pending: std::collections::VecDeque<PendingChild<'a>>,
        ordinal: u64,
        limit: usize,
        cancel_on_error: bool,
    ) -> Result<(Vec<ChildOutcome>, Option<RunError>), RunError> {
        let group_name = self.name;
        let registry = &self.registry;
        let mut active: HashSet<String> = HashSet::new();
        let mut futs = FuturesUnordered::new();
        let mut child_results = Vec::new();
        let mut first_error = None;
        // All dispatch errors share the concurrent stop/reap path below.
        let dispatch: Result<(), RunError> = async {
            loop {
                let mut recovered = None;
                while first_error.is_none() && futs.len() < limit {
                    if gremlin
                        .cancel_token
                        .as_ref()
                        .is_some_and(|token| token.is_cancelled())
                    {
                        return Err(RunError::Message("parallel group cancelled".into()));
                    }
                    let Some(entry) = pending.pop_front() else {
                        break;
                    };
                    let child_name = entry.definition.first_stage_name().to_owned();
                    let child_id = entry.recorded.clone().unwrap_or_else(|| {
                        child_id(gremlin.id.as_str(), group_name, ordinal, &child_name)
                    });
                    if child_id == gremlin.id.as_str() {
                        return Err(RunError::Message(format!(
                            "parallel branch '{child_name}' has invalid parent target '{child_id}'"
                        )));
                    }
                    let claim = tokio::select! {
                        biased;
                        _ = async {
                            match &gremlin.cancel_token {
                                Some(token) => token.cancelled().await,
                                None => std::future::pending::<()>().await,
                            }
                        } => return Err(RunError::Message("parallel group cancelled".into())),
                        claim = registry.claim_inactive_run(&child_id) => claim.map_err(|()| {
                            RunError::Message(format!("child {child_id} is already running"))
                        })?,
                    };
                    let completed = entry.completed;
                    let child = self
                        .prepare_child(gremlin, entry, &claim, &child_name)
                        .await?;
                    if completed || child.has_published_success() {
                        self.publish_child_outputs(gremlin, &child, &child_name)
                            .await?;
                        child_results.push(ChildOutcome {
                            child_name,
                            outcome: Ok(()),
                            gremlin: Some(child),
                        });
                        drop(claim);
                        continue;
                    }
                    if child
                        .state
                        .read_field("cursor")
                        .is_some_and(|cursor| cursor["done"] == true)
                    {
                        let raw = child.state.state_tree();
                        let code = raw
                            .get("exit_code")
                            .and_then(|value| value.as_i64())
                            .unwrap_or(1);
                        let message = if code == 0 {
                            "child terminal publication was not successful".into()
                        } else {
                            child_failure_reason(&raw, child.state.stage_error().as_ref(), code)
                        };
                        recovered = Some((
                            child_id,
                            ChildOutcome {
                                outcome: Err(RunError::StageFailed {
                                    stage: child_name.clone(),
                                    message,
                                    source: None,
                                }),
                                child_name,
                                gremlin: Some(child),
                            },
                        ));
                        drop(claim);
                        break;
                    }
                    let LaunchResult {
                        state_rx,
                        gremlin_rx,
                    } = registry.launch_claimed_child(claim, child).await?;
                    active.insert(child_id.clone());
                    futs.push(wait_child(child_name, child_id, state_rx, gremlin_rx));
                }
                let next = if recovered.is_some() {
                    recovered
                } else {
                    tokio::select! {
                        result = futs.next() => result,
                        _ = async {
                            match &gremlin.cancel_token {
                                Some(token) => token.cancelled().await,
                                None => std::future::pending::<()>().await,
                            }
                        } => {
                            return Err(RunError::Message("parallel group cancelled".into()));
                        }
                    }
                };
                let Some((child_id, result)) = next else {
                    break;
                };
                active.remove(&child_id);
                if result.outcome.is_ok() {
                    let child = result.gremlin.as_ref().expect("successful child handle");
                    self.publish_child_outputs(gremlin, child, &result.child_name)
                        .await?;
                }
                if let Some(error) = result
                    .outcome
                    .as_ref()
                    .err()
                    .filter(|_| cancel_on_error && first_error.is_none())
                {
                    first_error = Some(RunError::StageFailed {
                        stage: result.child_name.clone(),
                        message: error.to_string(),
                        source: None,
                    });
                    pending.clear();
                    futures::future::join_all(active.iter().map(|id| registry.stop_and_reap(id)))
                        .await;
                }
                child_results.push(result);
            }

            gremlin.flush_accounting().await?;
            Ok(())
        }
        .await;
        if let Err(error) = dispatch {
            futures::future::join_all(active.iter().map(|id| registry.stop_and_reap(id))).await;
            return Err(error);
        }

        Ok((child_results, first_error))
    }
    async fn prepare_child(
        &self,
        gremlin: &Gremlin,
        entry: PendingChild<'_>,
        claim: &InactiveRunClaim,
        child_name: &str,
    ) -> Result<Gremlin, RunError> {
        if entry.recorded.is_some() {
            self.restore_child(gremlin, claim, entry.completed).await
        } else {
            self.fork_child(gremlin, entry.definition, entry.seed, claim, child_name)
                .await
        }
    }
    async fn restore_child(
        &self,
        gremlin: &Gremlin,
        claim: &InactiveRunClaim,
        completed: bool,
    ) -> Result<Gremlin, RunError> {
        let child_id = claim.id();
        let registry = &self.registry;
        let mut child = Gremlin::open_claimed(claim)?;
        child.scripts = gremlin.scripts.clone();
        // Successful terminal runs normally have no cursor. Do not
        // initialize runtime or relaunch during publication recovery.
        if completed || child.has_published_success() {
            return Ok(child);
        }
        if child
            .state
            .store_ref()
            .recover_resume()
            .map_err(RunError::Message)?
        {
            drop(child);
            child = Gremlin::open_claimed(claim)?;
        }
        let cursor = child.state.read_field("cursor");
        if cursor.as_ref().is_some_and(|cursor| cursor["done"] == true) {
            return Ok(child);
        }
        if cursor.is_none() && !awaiting_first_stage(&child) {
            return Err(RunError::Message(format!(
                "child {child_id} has no resume cursor"
            )));
        }
        child.install_config(gremlin.runtime_config.settings.clone());
        if cursor.as_ref().is_none_or(|f| f["done"] != true) {
            if let Some(selection) = &gremlin.runtime_config.resolved_model_selection {
                propagate_selection(&mut child, selection)?;
            }
        }
        child.runtime_config.registry = Some(registry.clone());
        // Fork snapshots need no external source path, but runtime
        // initialization still requires a display path.
        if child.definition_path.is_none()
            && child.state.read_field("definition_revision").is_some()
        {
            child.definition_path = Some(child.state.state_dir().join("definition.json"));
        }
        child.scripts = gremlin.scripts.clone();
        child.init_runtime(None).await?;
        if child
            .state
            .read_field("cursor")
            .and_then(|f| f.get("done").cloned())
            .and_then(|v| v.as_bool())
            != Some(true)
        {
            child.state.clear_finished().map_err(RunError::Message)?;
        }
        Ok(child)
    }
    async fn fork_child(
        &self,
        gremlin: &Gremlin,
        definition: &dyn GremlinDefinition,
        seed: Option<RewindSeed>,
        claim: &InactiveRunClaim,
        child_name: &str,
    ) -> Result<Gremlin, RunError> {
        let child_id = claim.id();
        let group_name = self.name;
        let usage_scope = self.usage_scope;
        let fork = self.fork;
        let parent_store = gremlin.state.store_handle();
        let branch_path = branch_cursor_path(self.cursor_path, child_name);
        let mut child = gremlin
            .fork_with_context(
                child_id,
                gremlin.id.as_str(),
                group_name,
                child_name,
                None,
                definition.clone_box(),
                self.model,
                self.task_models,
            )
            .await?;
        let prefix = stage_key(&gremlin.state.read_str("model_stage_prefix"), usage_scope);
        if let Err(error) = gremlin
            .run_fork_cmds(
                child_id,
                child_name,
                gremlin.id.as_str(),
                group_name,
                child.workdir.as_ref().unwrap().path(),
                fork.map(|f| f.cmds.as_slice()),
            )
            .await
        {
            let publication = Gremlin::publish_terminal_state(child.state.store_ref(), 1);
            cleanup_child_workspace(child_name, Some(child)).await;
            return Err(match publication {
                Ok(()) => error,
                Err(secondary) => error.with_finalization(RunError::Message(format!(
                    "child {child_id} ({child_name}) terminal publication failed after setup failure: {secondary}"
                ))),
            });
        }
        let admission = serde_json::json!({
            "parallel_admitted": seed.is_none(),
            "model_stage_prefix": prefix,
        });
        child
            .state
            .store_ref()
            .publish_resume(admission.as_object().unwrap(), None)
            .map_err(RunError::Message)?;
        if let Some(seed) = seed {
            if let Err(error) = seed_rewind_child(&mut child, seed).await {
                let publication = Gremlin::publish_terminal_state(child.state.store_ref(), 1);
                cleanup_child_workspace(child_name, Some(child)).await;
                return Err(match publication {
                    Ok(()) => error,
                    Err(secondary) => error.with_finalization(RunError::Message(format!(
                        "child {child_id} ({child_name}) terminal publication failed after setup failure: {secondary}"
                    ))),
                });
            }
        }
        parent_store.cursor_enter(
            &branch_path,
            branch_cursor_frame(
                child_name,
                Some(&serde_json::Value::String(child_id.to_owned())),
            ),
        )?;
        Ok(child)
    }
    async fn publish_child_outputs(
        &self,
        gremlin: &mut Gremlin,
        child: &Gremlin,
        child_name: &str,
    ) -> Result<(), RunError> {
        gremlin.flush_accounting().await?;
        gremlin
            .state
            .store_ref()
            .publish_branch_outputs(
                child.state.store_ref(),
                &branch_cursor_path(self.cursor_path, child_name),
                child_name,
            )
            .await?;
        Ok(())
    }
}

fn apply_error_policy(
    group_name: &str,
    error_policy: ErrorPolicy,
    done_count: usize,
    child_results: &mut [ChildOutcome],
    first_error: Option<RunError>,
) -> Option<RunError> {
    // --- Apply error policy ---
    let mut failed_names: HashSet<String> = HashSet::new();
    let mut real_errors: Vec<RunError> = Vec::new();
    let mut success_count = done_count;

    for outcome in child_results {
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

    let group_error = match error_policy {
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

    group_error
}

async fn run_join_commands(
    gremlin: &Gremlin,
    group_name: &str,
    join: Option<&crate::definition::JoinSpec>,
    child_results: &[ChildOutcome],
) {
    // --- Run join commands for each child (best-effort) ---
    if let Some(join_spec) = join {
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
        for outcome in child_results {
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
                .store_ref()
                .append_stream(&blob_name)
                .await
                .ok();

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
}

async fn finalize_group(
    gremlin: &Gremlin,
    cursor_path: &[String],
    child_results: Vec<ChildOutcome>,
) -> Result<(), RunError> {
    let parent_store = gremlin.state.store_handle();
    // Publication is not finalization: retained siblings still need join.
    let cursor = gremlin.state.read_field("cursor").unwrap_or_default();
    let mut frame = cursor_path
        .iter()
        .fold(&cursor, |frame, key| &frame[key])
        .clone();
    frame["finalized"] = true.into();
    parent_store.cursor_enter(cursor_path, frame)?;
    for outcome in child_results {
        cleanup_child_workspace(&outcome.child_name, outcome.gremlin).await;
    }
    Ok(())
}

/// The result of one child gremlin's run.
struct ChildOutcome {
    child_name: String,
    outcome: Result<(), RunError>,
    gremlin: Option<Gremlin>,
}

async fn wait_child(
    child_name: String,
    child_id: String,
    mut state_rx: watch::Receiver<RunState>,
    gremlin_rx: tokio::sync::oneshot::Receiver<Gremlin>,
) -> (String, ChildOutcome) {
    loop {
        let terminal = {
            let state = state_rx.borrow();
            state.status == "done" || state.status == "stopped"
        };
        if terminal {
            break;
        }
        if state_rx.changed().await.is_err() {
            break;
        }
    }
    let gremlin = gremlin_rx.await.ok();
    let outcome = match &gremlin {
        Some(child) => {
            let raw = child.state.state_tree();
            let code = raw.get("exit_code").and_then(|v| v.as_i64()).unwrap_or(1);
            let terminal = state_rx.borrow();
            if terminal.status == "done" && code == 0 {
                Ok(())
            } else {
                let reason = if code == 0 {
                    format!(
                        "child terminal publication was not successful (supervisor status: {})",
                        terminal.status
                    )
                } else {
                    child_failure_reason(&raw, child.state.stage_error().as_ref(), code)
                };
                Err(RunError::StageFailed {
                    stage: child_name.clone(),
                    message: reason,
                    source: None,
                })
            }
        }
        None => Err(RunError::Message(format!(
            "child {child_name} terminated without reporting status"
        ))),
    };
    (
        child_id,
        ChildOutcome {
            child_name,
            outcome,
            gremlin,
        },
    )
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
    use crate::executor::gremlin::{list_runs, GremlinView};
    use crate::executor::test_harness::{exec, GremlinBuilder};
    use crate::test_support::within;

    use crate::definition::ExecutorStage;
    use crate::definition::StageSpec;
    use crate::executor::state::{self, StateData};
    use crate::model_uri::ModelURI;

    fn model(spec: &str) -> ModelURI {
        ModelURI::parse(spec).unwrap()
    }

    async fn fixture(
        stages: Vec<StageSpec>,
    ) -> (crate::test_support::Sandbox, Gremlin, ExecutorStage) {
        let (sandbox, mut gremlin) = GremlinBuilder::new(stages).build();
        let stage = gremlin.definition.next_stage().await.unwrap();
        gremlin
            .state
            .store_ref()
            .cursor_enter(&[], crate::executor::state::progress::cursor_frame(&stage))
            .unwrap();
        (sandbox, gremlin, stage)
    }

    async fn run_group(stage: &ExecutorStage, gremlin: &mut Gremlin) -> Result<(), RunError> {
        run_parallel(stage, gremlin, "", &[], None, None).await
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

    fn set_branch_done(gremlin: &Gremlin, name: &str) {
        let path = branch_cursor_path(&[], name);
        gremlin
            .state
            .store_ref()
            .cursor_enter(&path, branch_cursor_frame(name, None))
            .unwrap();
        gremlin.state.store_ref().cursor_complete(&path).unwrap();
    }

    #[tokio::test]
    async fn parallel_identity_follows_structural_occurrence() {
        let (_sandbox, mut gremlin, stage) = fixture(vec![group([exec("bad", "exit 1")])]).await;
        assert!(run_group(&stage, &mut gremlin).await.is_err());
        let first =
            gremlin.state.read_field("cursor").unwrap()["branches"]["bad"]["cursor_run_id"].clone();
        let child = GremlinView::from(first.as_str().unwrap()).unwrap();
        let workdir = &child.status_view().workdir;
        assert!(!workdir.as_os_str().is_empty());
        assert!(workdir.exists(), "failed child workspace must survive");
        let sentinel = workdir.join("resume-sentinel");
        std::fs::write(&sentinel, "preserved").unwrap();
        gremlin.state.patch(
            &[],
            &[("attempt".into(), serde_json::json!("entirely-new-attempt"))]
                .into_iter()
                .collect(),
        );
        let resumed = run_group(&stage, &mut gremlin).await.unwrap_err();
        assert!(matches!(resumed, RunError::StageFailed { .. }), "{resumed}");
        assert_eq!(
            gremlin.state.read_field("cursor").unwrap()["branches"]["bad"]["cursor_run_id"],
            first
        );
        assert_eq!(std::fs::read_to_string(&sentinel).unwrap(), "preserved");
        gremlin
            .state
            .store_ref()
            .cursor_enter(&[], crate::executor::state::progress::cursor_frame(&stage))
            .unwrap();
        assert!(run_group(&stage, &mut gremlin).await.is_err());
        let second =
            gremlin.state.read_field("cursor").unwrap()["branches"]["bad"]["cursor_run_id"].clone();
        assert_ne!(first, second);
        assert_eq!(
            gremlin.state.read_field("parallel_tries").unwrap()["group"]["ordinal"],
            2
        );
    }

    async fn assert_recorded_child_rejected(damage: fn(&Gremlin)) {
        let counter = tempfile::tempdir().unwrap();
        let executions = counter.path().join("executions");
        let command = format!("echo run >> '{}'; exit 1", executions.display());
        let (_sandbox, mut gremlin, stage) = fixture(vec![group([exec("bad", &command)])]).await;
        assert!(matches!(
            run_group(&stage, &mut gremlin).await,
            Err(RunError::StageFailed { .. })
        ));
        let branch = gremlin.state.read_field("cursor").unwrap()["branches"]["bad"].clone();
        let registry = gremlin.runtime_config.registry.clone().unwrap();
        let claim = registry
            .claim_inactive_run(branch["cursor_run_id"].as_str().unwrap())
            .await
            .unwrap();
        let child = Gremlin::open_claimed(&claim).unwrap();
        let sentinel = child
            .workdir
            .as_ref()
            .unwrap()
            .path()
            .join("resume-sentinel");
        std::fs::write(&sentinel, "preserved").unwrap();
        damage(&child);
        drop(child);
        drop(claim);

        let error = run_group(&stage, &mut gremlin).await.unwrap_err();
        assert!(
            !matches!(error, RunError::StageFailed { .. }),
            "must reject recorded state before executing the child: {error}"
        );
        assert_eq!(std::fs::read_to_string(executions).unwrap(), "run\n");
        assert_eq!(std::fs::read_to_string(sentinel).unwrap(), "preserved");
        assert_eq!(
            gremlin.state.read_field("cursor").unwrap()["branches"]["bad"],
            branch
        );
    }

    #[tokio::test]
    async fn recorded_child_missing_state_is_rejected_without_refork_or_replay() {
        assert_recorded_child_rejected(|child| {
            std::fs::remove_file(child.state.state_dir().join("state.json")).unwrap();
        })
        .await;
    }

    #[tokio::test]
    async fn recorded_child_corrupt_state_is_rejected_without_refork_or_replay() {
        assert_recorded_child_rejected(|child| {
            std::fs::write(child.state.state_dir().join("state.json"), "not json").unwrap();
        })
        .await;
    }

    #[tokio::test]
    async fn recorded_child_missing_cursor_is_rejected_without_refork_or_replay() {
        assert_recorded_child_rejected(|child| {
            let mut state = child.state.state_tree();
            assert!(state.remove("cursor").is_some());
            child.state.store_ref().write_state(&state).unwrap();
        })
        .await;
    }

    #[tokio::test]
    async fn recorded_child_corrupt_cursor_is_rejected_without_refork_or_replay() {
        assert_recorded_child_rejected(|child| {
            let mut state = child.state.state_tree();
            state["cursor"]["type"] = serde_json::json!("invalid-stage-type");
            child.state.store_ref().write_state(&state).unwrap();
        })
        .await;
    }

    #[tokio::test]
    async fn recorded_child_missing_iteration_is_rejected_without_refork_or_replay() {
        assert_recorded_child_rejected(|child| {
            let mut state = child.state.state_tree();
            assert!(state.remove("parallel_loop_iter").is_some());
            child.state.store_ref().write_state(&state).unwrap();
        })
        .await;
    }

    #[tokio::test]
    async fn recorded_child_malformed_iteration_is_rejected_without_refork_or_replay() {
        assert_recorded_child_rejected(|child| {
            let mut state = child.state.state_tree();
            state.insert("parallel_loop_iter".into(), serde_json::json!(42));
            child.state.store_ref().write_state(&state).unwrap();
        })
        .await;
    }

    #[tokio::test]
    async fn recorded_child_corrupt_definition_is_rejected_without_refork_or_replay() {
        assert_recorded_child_rejected(|child| {
            let revision = child.state.read_str("definition_revision");
            assert!(!revision.is_empty());
            let snapshot = child
                .state
                .state_dir()
                .join("definition-revisions")
                .join(format!("{revision}.json"));
            std::fs::write(snapshot, "not json").unwrap();
        })
        .await;
    }

    #[tokio::test]
    async fn parallel_cursor_preserves_completed_and_active_branches() {
        use crate::builders::composite::SequenceBuilder;
        use std::io::{Read, Write};

        let gates = tempfile::tempdir().unwrap();
        let ready = gates.path().join("ready");
        let release = gates.path().join("release");
        assert!(std::process::Command::new("mkfifo")
            .args([&ready, &release])
            .status()
            .unwrap()
            .success());
        let leaf = exec(
            "actual-leaf",
            &format!(
                "printf ready > '{}'; read release < '{}'",
                ready.display(),
                release.display()
            ),
        );
        let nested = SequenceBuilder::new("nested").stage(leaf).build().unwrap();
        let slow = SequenceBuilder::new("slow").stage(nested).build().unwrap();
        let (_sandbox, mut gremlin, stage) =
            fixture(vec![group([exec("fast", "exit 99"), slow])]).await;
        // A resumed completed sibling is stable while the nested leaf is blocked.
        set_branch_done(&gremlin, "fast");
        let store = gremlin.state.store_handle();
        let inspect = async {
            tokio::task::spawn_blocking(move || {
                let mut signal = String::new();
                std::fs::File::open(ready)
                    .unwrap()
                    .read_to_string(&mut signal)
                    .unwrap();
                assert_eq!(signal, "ready");
                let snapshot = store.state_tree();
                let branches = &snapshot["cursor"]["branches"];
                assert_eq!(branches["fast"]["done"], true);
                let branch = &branches["slow"];
                assert_eq!(branch["name"], "slow");
                assert_eq!(branch["type"], "branch");
                assert_eq!(branch["done"], false);
                let fork = StateData::open(branch["cursor_run_id"].as_str().unwrap()).unwrap();
                let cursor = fork.read_field("cursor").unwrap();
                assert_eq!(cursor["name"], "slow");
                assert_eq!(cursor["child"]["name"], "nested");
                let leaf = &cursor["child"]["child"];
                assert_eq!(leaf["name"], "actual-leaf");
                assert_eq!(leaf["type"], "exec");
                assert_eq!(leaf["done"], false);
                std::fs::OpenOptions::new()
                    .write(true)
                    .open(release)
                    .unwrap()
                    .write_all(b"release\n")
                    .unwrap();
            })
            .await
            .unwrap();
        };
        let (result, ()) = tokio::join!(run_group(&stage, &mut gremlin), inspect);
        result.unwrap();
        let snapshot = gremlin.state.state_tree();
        let branches = &snapshot["cursor"]["branches"];
        assert_eq!(branches["fast"]["done"], true);
        assert_eq!(branches["slow"]["done"], true);
        assert_eq!(branches["slow"]["type"], "branch");
        let fork = StateData::open(branches["slow"]["cursor_run_id"].as_str().unwrap()).unwrap();
        assert_eq!(fork.read_field("exit_code").unwrap(), 0);
        let reference = branches["slow"]["cursor_run_id"].clone();
        run_group(&stage, &mut gremlin).await.unwrap();
        let resumed = gremlin.state.read_field("cursor").unwrap();
        assert_eq!(resumed["branches"]["slow"]["cursor_run_id"], reference);
        assert_eq!(resumed["branches"]["slow"]["done"], true);
    }

    #[tokio::test]
    async fn malformed_branch_frames_are_rejected() {
        for frame in [
            serde_json::json!(null),
            serde_json::json!({"type":"exec", "name":"a", "done":false}),
            serde_json::json!({"type":"branch", "name":"wrong", "done":false}),
            serde_json::json!({"type":"branch", "name":"a", "done":"true"}),
            serde_json::json!({"type":"branch", "name":"a"}),
        ] {
            let (_sandbox, mut gremlin, stage) = fixture(vec![group([exec("a", "exit 99")])]).await;
            let mut cursor = gremlin.state.read_field("cursor").unwrap();
            cursor["branches"]["a"] = frame;
            gremlin
                .state
                .store_ref()
                .cursor_enter(&[], cursor.clone())
                .unwrap();
            let error = run_group(&stage, &mut gremlin).await.unwrap_err();
            assert!(
                error.to_string().contains("invalid branch frame"),
                "{error}"
            );
            assert_eq!(gremlin.state.read_field("cursor").unwrap(), cursor);
        }
    }

    #[tokio::test]
    async fn retained_sibling_joins_on_retry_and_all_done_recovery() {
        let gates = tempfile::tempdir().unwrap();
        let release = gates.path().join("release");
        let joined = gates.path().join("joined");
        let executions = gates.path().join("executions");
        let stages = vec![ParallelBuilder::new("group")
            .stage(exec("good", &format!("echo run >> '{}'; echo retained > payload", executions.display())))
            .stage(exec("bad", &format!("test -f '{}'", release.display())))
            .join(vec![format!("test ! -f \"$GREMLIN_FORK_WORKDIR/payload\" || cat \"$GREMLIN_FORK_WORKDIR/payload\" >> '{}'", joined.display())])
            .build().unwrap()];
        let (_sandbox, mut gremlin, stage) = fixture(stages).await;
        assert!(run_group(&stage, &mut gremlin).await.is_err());
        assert_child_workspace(&gremlin, "good", true);
        assert_ne!(
            gremlin.state.read_field("cursor").unwrap()["finalized"],
            true
        );
        std::fs::write(&release, "go").unwrap();
        run_group(&stage, &mut gremlin).await.unwrap();
        assert_eq!(std::fs::read_to_string(&executions).unwrap(), "run\n");
        assert_eq!(
            std::fs::read_to_string(&joined).unwrap(),
            "retained\nretained\n"
        );
        // Reconstruct interruption after publication, before group join/finalization.
        let mut cursor = gremlin.state.read_field("cursor").unwrap();
        let child = GremlinView::from(
            cursor["branches"]["good"]["cursor_run_id"]
                .as_str()
                .unwrap(),
        )
        .unwrap();
        let workdir = &child.status_view().workdir;
        assert!(!workdir.as_os_str().is_empty());
        std::fs::create_dir_all(workdir).unwrap();
        std::fs::write(workdir.join("payload"), "recovered\n").unwrap();
        cursor["finalized"] = false.into();
        gremlin.state.store_ref().cursor_enter(&[], cursor).unwrap();
        run_group(&stage, &mut gremlin).await.unwrap();
        assert_eq!(
            std::fs::read_to_string(&joined).unwrap(),
            "retained\nretained\nrecovered\n"
        );
        assert_eq!(std::fs::read_to_string(&executions).unwrap(), "run\n");
    }

    // --- Empty group ---

    #[tokio::test]
    async fn empty_parallel_group_succeeds() {
        let stage = ParallelBuilder::new("empty").build().unwrap();
        let (_sandbox, mut gremlin, stage) = fixture(vec![stage]).await;
        let result = run_group(&stage, &mut gremlin).await;
        assert!(result.is_ok());
    }

    #[tokio::test]
    async fn failed_fork_setup_is_cleaned_and_retried_before_recording_child() {
        let stages = vec![ParallelBuilder::new("group")
            .fork(vec!["exit 1".into()])
            .stage(exec("a", "true"))
            .build()
            .unwrap()];
        let (_sandbox, mut gremlin, mut stage) = fixture(stages).await;
        let id = child_id(gremlin.id.as_str(), "group", 1, "a");

        assert!(run_group(&stage, &mut gremlin).await.is_err());
        let cursor = gremlin.state.read_field("cursor").unwrap();
        assert!(cursor["branches"]["a"].get("cursor_run_id").is_none());
        let failed_child = GremlinView::from(&id).unwrap();
        assert!(failed_child.is_finished());
        assert_eq!(failed_child.exit_code(), Some(1));

        let ExecutorStage::Parallel { fork, .. } = &mut stage else {
            unreachable!()
        };
        *fork = None;
        run_group(&stage, &mut gremlin).await.unwrap();
        let cursor = gremlin.state.read_field("cursor").unwrap();
        assert_eq!(cursor["branches"]["a"]["cursor_run_id"], id);
        assert_eq!(cursor["branches"]["a"]["done"], true);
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

    fn assert_child_workspace(gremlin: &Gremlin, name: &str, retained: bool) {
        let id = child_id(gremlin.id.as_str(), "group", 1, name);
        let child = GremlinView::from(&id).unwrap();
        let workdir = &child.status_view().workdir;
        assert!(!workdir.as_os_str().is_empty());
        assert_eq!(workdir.exists(), retained);
        assert_eq!(list_runs().iter().any(|run| run.view.id == id), retained);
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
        assert_child_workspace(&gremlin, "bad", true);
        assert_child_workspace(&gremlin, "good", true);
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
        assert_child_workspace(&gremlin, "bad", false);
        assert_child_workspace(&gremlin, "good", false);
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
        assert_child_workspace(&gremlin, "bad1", true);
        assert_child_workspace(&gremlin, "bad2", true);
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
        let gates = tempfile::tempdir().unwrap();
        let lock = gates.path().join("active");
        let command = format!(
            "mkdir '{}' || exit 77; sleep 0.1; rmdir '{}'",
            lock.display(),
            lock.display()
        );
        let stages = vec![ParallelBuilder::new("group")
            .max_concurrent(1)
            .stage(exec("a", &command))
            .stage(exec("b", &command))
            .stage(exec("c", &command))
            .build()
            .unwrap()];
        let (_sandbox, mut gremlin, stage) = fixture(stages).await;
        let result = run_group(&stage, &mut gremlin).await;
        assert!(result.is_ok(), "expected Ok, got {result:?}");
    }

    // --- Resumption after partial completion ---

    #[tokio::test]
    async fn resumption_skips_already_done_children() {
        let stages = vec![group([exec("a", "exit 99"), exec("b", "true")])];
        let (_sandbox, mut gremlin, stage) = fixture(stages).await;

        set_branch_done(&gremlin, "a");

        let result = run_group(&stage, &mut gremlin).await;
        assert!(result.is_ok(), "expected Ok, got {result:?}");

        assert_eq!(
            gremlin.state.read_field("cursor").unwrap()["branches"]["a"]["done"],
            true
        );
        assert_eq!(
            gremlin.state.read_field("cursor").unwrap()["branches"]["b"]["done"],
            true
        );
    }

    #[tokio::test]
    async fn fully_done_group_is_skipped_entirely() {
        let stages = vec![group([
            exec("a", "gremlins-nonexistent-cmd-xyz"),
            exec("b", "gremlins-nonexistent-cmd-xyz"),
        ])];
        let (_sandbox, mut gremlin, stage) = fixture(stages).await;

        set_branch_done(&gremlin, "a");
        set_branch_done(&gremlin, "b");

        let result = run_group(&stage, &mut gremlin).await;
        assert!(result.is_ok(), "expected Ok, got {result:?}");
    }

    #[tokio::test]
    async fn finished_child_is_published_without_relaunch() {
        let counter = tempfile::tempdir().unwrap();
        let executions = counter.path().join("executions");
        let command = format!(
            "echo run >> '{}'; echo hello > {{output}}",
            executions.display()
        );
        let stages = vec![ParallelBuilder::new("group")
            .stage(
                ExecBuilder::new("writer")
                    .output("output", output("artifact://out.txt"))
                    .cmds(vec![command])
                    .build()
                    .unwrap(),
            )
            .build()
            .unwrap()];
        let (_sandbox, mut gremlin, stage) = fixture(stages).await;
        run_group(&stage, &mut gremlin).await.unwrap();
        let published = gremlin.state.state_tree();
        let mut cursor = gremlin.state.read_field("cursor").unwrap();
        let id = cursor["branches"]["writer"]["cursor_run_id"].clone();
        let child = GremlinView::from(id.as_str().unwrap()).unwrap();
        // Use the real terminal snapshot, not a manufactured done cursor.
        assert!(child.is_finished());
        assert_eq!(child.exit_code(), Some(0));
        state::assert_terminal_cursor(id.as_str().unwrap());
        // Reconstruct the crash window after child completion but before fan-in.
        cursor["branches"]["writer"]["done"] = false.into();
        cursor["finalized"] = false.into();
        gremlin.state.store_ref().cursor_enter(&[], cursor).unwrap();
        run_group(&stage, &mut gremlin).await.unwrap();
        assert_eq!(std::fs::read_to_string(&executions).unwrap(), "run\n");
        let mut recovered = gremlin.state.state_tree();
        let mut published = published;
        // Cursor recovery records structural history, but never republishes outputs.
        recovered.remove("progress_history");
        published.remove("progress_history");
        assert_eq!(recovered, published);
        let stable = gremlin.state.state_tree();
        run_group(&stage, &mut gremlin).await.unwrap();
        assert_eq!(gremlin.state.state_tree(), stable);
        assert_eq!(std::fs::read_to_string(&executions).unwrap(), "run\n");
        let cursor = gremlin.state.read_field("cursor").unwrap();
        assert_eq!(cursor["branches"]["writer"]["done"], true);
        assert_eq!(cursor["branches"]["writer"]["cursor_run_id"], id);
        assert!(
            gremlin
                .state
                .is_registered("artifact://writer/out.txt")
                .await
        );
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
        let registry = gremlin.runtime_config.registry.clone().unwrap();
        let id = child_id(gremlin.id.as_str(), "group", 1, "writer");
        let claim = registry.claim_inactive_run(&id).await.unwrap();
        {
            let dispatch = run_group(&stage, &mut gremlin);
            tokio::pin!(dispatch);
            assert!(futures::poll!(&mut dispatch).is_pending());
            assert!(
                GremlinView::from(&id).is_err(),
                "preparation must wait for authority"
            );
            drop(claim);
            let result = dispatch.await;
            assert!(result.is_ok(), "expected Ok, got {result:?}");
        }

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
        let selected = "openai/parallel-group-model-beats-profile";
        let rejected = "openai/parallel-group-rejected-profile";
        for (spec, succeeds) in [(selected, true), (rejected, false)] {
            crate::clients::client::install_test_backend(
                &model(spec).to_string(),
                std::sync::Arc::new(crate::test_support::ClosureBackend::new(spec, move |_| {
                    if !succeeds {
                        return Err(crate::clients::error::ClientError::Runtime {
                            message: "rejected profile model".into(),
                        });
                    }
                    Ok(serde_json::from_value(serde_json::json!({})).unwrap())
                })),
            );
        }
        let stages = vec![ParallelBuilder::new("group")
            .model(model(selected))
            .stage(AgentBuilder::new("plan").prompt("hi").build().unwrap())
            .build()
            .unwrap()];
        let (_sandbox, mut gremlin, stage) = fixture(stages).await;
        gremlin
            .runtime_config
            .profile_stage_models_exact
            .insert("plan".to_string(), rejected.to_string());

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
        let claim = registry
            .claim_inactive_run(gremlin.id.as_str())
            .await
            .unwrap();
        let mut launched = registry.launch_claimed_child(claim, gremlin).await.unwrap();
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
            let content = String::from_utf8(
                store
                    .store_ref()
                    .read_blob(state::contracts::RUN_LOG_BLOB)
                    .unwrap(),
            )
            .unwrap();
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
        let child_log =
            String::from_utf8(child_state.store_ref().read_blob("log").unwrap()).unwrap();
        assert!(
            child_log.contains("exec: running"),
            "child log should contain its own log lines: {child_log}"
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
}
