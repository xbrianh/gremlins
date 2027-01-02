//! The parallel fan-out / fan-in executor.
//!
//! [`run_parallel`] destructures a [`StageSpec::Parallel`], guards against
//! already-completed groups, constructs each child while holding the child's
//! registry ID lock, and registers the prepared worker through the registry's
//! child launch so they appear in `gremlins ls` with live status, awaits
//! completion via
//! [`LaunchResult::wait`], applies the group's
//! [`ErrorPolicy`], merges artifacts from successful children into the parent
//! registry, cleans up child worktrees (best-effort), and aggregates child
//! costs into the parent.
//!
//! Children are first-class gremlins: the supervisor owns their lifecycle,
//! they can be inspected and stopped like any other gremlin, and the
//! "orphan" display in `gremlins ls` is gone.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use futures::future::Either;
use futures::stream::{FuturesUnordered, StreamExt};

use crate::definition::ErrorPolicy;
use crate::definition::{ExecutorStage, GremlinDefinition};
use crate::executor::gremlin::{branch_cursor_frame, branch_cursor_path};
use crate::executor::gremlin::{ChildResult, Gremlin, RewindSeed};
use crate::executor::stage_boundary::stage_key;
use crate::executor::supervisor::run_registry::ChildStop;
use crate::executor::supervisor::{self, run_registry::LaunchResult};
use crate::executor::RunError;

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

use identity::child_id;

/// Run a parallel group: fork one child per stage, launch via supervisor,
/// await completion, and apply the error policy.
pub(crate) async fn run_parallel(
    stage: &ExecutorStage,
    gremlin: &mut Gremlin,
    stage_usage_path: &str,
    cursor_path: &[String],
) -> Result<(), RunError> {
    let ExecutorStage::Parallel {
        name: group_name,
        max_concurrent,
        cancel_on_error,
        error_policy,
        model: _,
        children,
        skip_if_exists: _,
        fork,
        join,
        task_models: _,
    } = stage
    else {
        unreachable!("run_parallel is only called for parallel stages")
    };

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
        cursor_path,
        usage_scope: &usage_scope,
        fork: fork.as_ref(),
        registry,
    };
    let Some((done, pending)) = gremlin
        .prepare_parallel_branches(cursor_path, children)
        .await?
    else {
        return Ok(());
    };
    let ordinal = gremlin
        .resolve_parallel_try(&usage_scope, cursor_path, group_name)
        .await?;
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
        done,
        &mut child_results,
        first_error,
    );
    let join_result = run_join_commands(gremlin, group_name, join.as_ref(), &child_results).await;
    match (group_error, join_result) {
        (Some(error), Err(join_error)) => Err(error.with_finalization(join_error)),
        (Some(error), Ok(())) | (None, Err(error)) => Err(error),
        (None, Ok(())) => finalize_group(gremlin, cursor_path, child_results).await,
    }
}

type PendingChild<'a> = (
    &'a dyn GremlinDefinition,
    Either<Option<RewindSeed>, (String, bool)>,
);

enum PreparedChild {
    Completed(ChildResult),
    Terminal(ChildResult),
    Launch(Box<Gremlin>),
}

struct ParallelGroup<'a> {
    name: &'a str,
    cursor_path: &'a [String],
    usage_scope: &'a str,
    fork: Option<&'a crate::definition::ForkSpec>,
    registry: Arc<supervisor::run_registry::RunRegistry>,
}

impl<'a> ParallelGroup<'a> {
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
        // A recorded ID can have multiple outstanding waits; only its own wait
        // retires a launch's stop handle. Recovered outcomes have none.
        let mut active: HashMap<usize, ChildStop> = HashMap::new();
        let mut next_launch_key = 0;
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
                    let child_name = entry.0.first_stage_name().to_owned();
                    let child_id = match &entry.1 {
                        Either::Left(_) => {
                            child_id(gremlin.id().as_str(), group_name, ordinal, &child_name)
                        }
                        Either::Right((id, _)) => id.clone(),
                    };
                    if child_id == gremlin.id().as_str() {
                        return Err(RunError::Message(format!(
                            "parallel branch '{child_name}' has invalid parent target '{child_id}'"
                        )));
                    }
                    let lock = tokio::select! {
                        biased;
                        _ = async {
                            match &gremlin.cancel_token {
                                Some(token) => token.cancelled().await,
                                None => std::future::pending::<()>().await,
                            }
                        } => return Err(RunError::Message("parallel group cancelled".into())),
                        lock = registry.lock_inactive(&child_id) => lock.ok_or_else(|| {
                            RunError::Message(format!("child {child_id} is already running"))
                        })?,
                    };
                    // The child's ID lock is held through preparation and registration,
                    // and by any detached storage work preparation leaves behind.
                    let lock = Arc::new(lock);
                    let prepared = gremlins_state::contracts::storage_work_scope(
                        lock.clone(),
                        Box::pin(self.prepare_child(gremlin, entry, &child_id, &child_name)),
                    )
                    .await?;
                    match prepared {
                        PreparedChild::Completed(child) => {
                            self.publish_child_outputs(gremlin, &child, &child_name)
                                .await?;
                            child_results.push(ChildOutcome {
                                child_name,
                                outcome: Ok(()),
                                gremlin: Some(child),
                            });
                            drop(lock);
                            continue;
                        }
                        PreparedChild::Terminal(child) => {
                            let message = child.assessment().await?.err().unwrap_or_else(|| {
                                "child terminal publication was not successful".into()
                            });
                            recovered = Some((
                                None,
                                Ok(ChildOutcome {
                                    outcome: Err(RunError::StageFailed {
                                        stage: child_name.clone(),
                                        message,
                                        source: None,
                                    }),
                                    child_name,
                                    gremlin: Some(child),
                                }),
                            ));
                            drop(lock);
                            break;
                        }
                        PreparedChild::Launch(child) => {
                            let (launched, stop) = registry.launch_child(lock, *child).await;
                            let launch_key = next_launch_key;
                            next_launch_key += 1;
                            active.insert(launch_key, stop);
                            futs.push(wait_child(child_name, launch_key, launched));
                        }
                    }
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
                let Some((launch_key, result)) = next else {
                    break;
                };
                if let Some(launch_key) = launch_key {
                    active.remove(&launch_key);
                }
                let result = result?;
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
                    futures::future::join_all(active.values().map(ChildStop::stop_and_reap)).await;
                }
                child_results.push(result);
            }

            gremlin.flush_accounting().await?;
            Ok(())
        }
        .await;
        if let Err(error) = dispatch {
            futures::future::join_all(active.values().map(ChildStop::stop_and_reap)).await;
            return Err(error);
        }

        Ok((child_results, first_error))
    }
    async fn prepare_child(
        &self,
        gremlin: &Gremlin,
        entry: PendingChild<'_>,
        child_id: &str,
        child_name: &str,
    ) -> Result<PreparedChild, RunError> {
        let (definition, decision) = entry;
        match decision {
            Either::Left(seed) => self
                .fork_child(gremlin, definition, seed, child_id, child_name)
                .await
                .map(|child| PreparedChild::Launch(Box::new(child))),
            Either::Right((_, completed)) => self.restore_child(gremlin, child_id, completed).await,
        }
    }
    async fn restore_child(
        &self,
        gremlin: &Gremlin,
        child_id: &str,
        completed: bool,
    ) -> Result<PreparedChild, RunError> {
        let registry = &self.registry;
        let mut child = gremlin.open_child(child_id).await?;
        child.scripts = gremlin.scripts.clone();
        // Successful terminal runs normally have no cursor. Do not
        // initialize runtime or relaunch during publication recovery.
        if completed || child.has_published_success().await? {
            return Ok(PreparedChild::Completed(child.into_child_result()));
        }
        if child.terminal_cursor_done().await? {
            return Ok(PreparedChild::Terminal(child.into_child_result()));
        }
        if !child.can_resume_parallel_child().await? {
            return Err(RunError::Message(format!(
                "child {child_id} has no resume cursor"
            )));
        }
        child.install_config(gremlin.runtime_config.settings.clone());
        child.runtime_config.registry = Some(registry.clone());
        child.scripts = gremlin.scripts.clone();
        child.init_runtime(None).await?;
        child.admit_relaunch().await?;
        Ok(PreparedChild::Launch(Box::new(child)))
    }
    async fn fork_child(
        &self,
        gremlin: &Gremlin,
        definition: &dyn GremlinDefinition,
        seed: Option<RewindSeed>,
        child_id: &str,
        child_name: &str,
    ) -> Result<Gremlin, RunError> {
        let group_name = self.name;
        let usage_scope = self.usage_scope;
        let fork = self.fork;
        let branch_path = branch_cursor_path(self.cursor_path, child_name);
        let prefix = gremlin.parallel_child_scope(usage_scope).await?;
        let mut child = gremlin
            .fork_with_context(
                child_id,
                gremlin.id().as_str(),
                group_name,
                child_name,
                None,
                definition.clone_box(),
            )
            .await?;
        if let Err(error) = gremlin
            .run_fork_cmds(
                child_id,
                child_name,
                gremlin.id().as_str(),
                group_name,
                child.workdir().unwrap(),
                fork.map(|f| f.cmds.as_slice()),
            )
            .await
        {
            return Err(fail_child_setup(child, child_name, error).await);
        }
        if let Err(error) = child.admit_fresh_child(&prefix, seed.as_ref()).await {
            return Err(fail_child_setup(child, child_name, error).await);
        }
        if let Some(seed) = seed {
            child = match child.prepare_rewind_child(seed).await {
                Ok(successor) => successor,
                Err((failed_child, error)) => {
                    return Err(fail_child_setup(*failed_child, child_name, error).await);
                }
            };
        }
        if let Err(error) = gremlin
            .enter_cursor(
                &branch_path,
                branch_cursor_frame(
                    child_name,
                    Some(&serde_json::Value::String(child_id.to_owned())),
                ),
            )
            .await
        {
            return Err(fail_child_setup(child, child_name, error.into()).await);
        }
        Ok(child)
    }
    async fn publish_child_outputs(
        &self,
        gremlin: &mut Gremlin,
        child: &ChildResult,
        child_name: &str,
    ) -> Result<(), RunError> {
        gremlin
            .publish_child_outputs(
                child,
                &branch_cursor_path(self.cursor_path, child_name),
                child_name,
            )
            .await?;
        Ok(())
    }
}

async fn fail_child_setup(child: Gremlin, child_name: &str, error: RunError) -> RunError {
    let child_id = child.id().to_string();
    let publication = child.publish_setup_failure().await;
    child.clean(false).await;
    match publication {
        Ok(()) => error,
        Err(secondary) => error.with_finalization(RunError::Message(format!(
            "child {child_id} ({child_name}) terminal publication failed after setup failure: {secondary}"
        ))),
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
        real_errors
            .iter()
            .map(|e| e.to_string())
            .collect::<Vec<_>>()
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
) -> Result<(), RunError> {
    let Some(join) = join else {
        return Ok(());
    };
    let mut first_error = None;
    for outcome in child_results {
        if let Some(child) = &outcome.gremlin {
            if let Err(error) = child
                .join(gremlin, group_name, &outcome.child_name, &join.cmds)
                .await
            {
                first_error.get_or_insert(error);
            }
        }
    }
    match first_error {
        Some(error) => Err(error),
        None => Ok(()),
    }
}

async fn finalize_group(
    gremlin: &Gremlin,
    cursor_path: &[String],
    child_results: Vec<ChildOutcome>,
) -> Result<(), RunError> {
    // Publication is not finalization: retained siblings still need join.
    gremlin.finalize_parallel_group(cursor_path).await?;
    for outcome in child_results {
        if let Some(child) = outcome.gremlin {
            child.clean().await;
        }
    }
    Ok(())
}

/// The result of one child gremlin's run.
struct ChildOutcome {
    child_name: String,
    outcome: Result<(), RunError>,
    gremlin: Option<ChildResult>,
}

async fn wait_child(
    child_name: String,
    launch_key: usize,
    launched: LaunchResult,
) -> (Option<usize>, Result<ChildOutcome, RunError>) {
    let (terminal, gremlin) = match launched.wait().await {
        Ok(result) => result,
        Err(error) => return (Some(launch_key), Err(error.into())),
    };
    let assessment = match &gremlin {
        Some(child) => child.assessment().await,
        None => Ok(Ok(())),
    };
    let assessment = match assessment {
        Ok(assessment) => assessment,
        Err(error) => return (Some(launch_key), Err(error.into())),
    };
    let outcome = match &gremlin {
        Some(_) => {
            if terminal.status == "done" && assessment.is_ok() {
                Ok(())
            } else {
                let reason = assessment.err().unwrap_or_else(|| {
                    format!(
                        "child terminal publication was not successful (supervisor status: {})",
                        terminal.status
                    )
                });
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
        Some(launch_key),
        Ok(ChildOutcome {
            child_name,
            outcome,
            gremlin,
        }),
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::builders::artifacts::output;
    use crate::builders::composite::ParallelBuilder;
    use crate::builders::exec::ExecBuilder;
    use crate::executor::gremlin::{list_runs, GremlinView};
    use crate::executor::test_harness::{exec, GremlinBuilder};
    use crate::test_support::within;

    use crate::definition::ExecutorStage;
    use crate::definition::StageSpec;

    async fn fixture(
        stages: Vec<StageSpec>,
    ) -> (crate::test_support::Sandbox, Gremlin, ExecutorStage) {
        let (sandbox, mut gremlin) = GremlinBuilder::new(stages).build().await;
        let stage = gremlin.next_stage().await.unwrap();
        gremlin
            .enter_cursor(&[], crate::executor::gremlin::cursor_frame(&stage))
            .await
            .unwrap();
        (sandbox, gremlin, stage)
    }

    async fn run_group(stage: &ExecutorStage, gremlin: &mut Gremlin) -> Result<(), RunError> {
        run_parallel(stage, gremlin, "", &[]).await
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

    async fn set_branch_done(gremlin: &Gremlin, name: &str) {
        let path = branch_cursor_path(&[], name);
        gremlin
            .enter_cursor(&path, branch_cursor_frame(name, None))
            .await
            .unwrap();
        gremlin.complete_cursor(&path).await.unwrap();
    }

    #[tokio::test]
    async fn parallel_identity_follows_structural_occurrence() {
        let (_sandbox, mut gremlin, stage) = fixture(vec![group([exec("bad", "exit 1")])]).await;
        assert!(run_group(&stage, &mut gremlin).await.is_err());
        let first = child_id(gremlin.id().as_str(), "group", 1, "bad");
        let child = GremlinView::from(first.as_str()).await.unwrap();
        let workdir = &child.status_view().workdir;
        assert!(!workdir.as_os_str().is_empty());
        assert!(workdir.exists(), "failed child workspace must survive");
        let sentinel = workdir.join("resume-sentinel");
        std::fs::write(&sentinel, "preserved").unwrap();
        gremlin.arrange_parallel_new_attempt().await;
        let resumed = run_group(&stage, &mut gremlin).await.unwrap_err();
        assert!(matches!(resumed, RunError::StageFailed { .. }), "{resumed}");
        assert!(GremlinView::from(&first)
            .await
            .unwrap()
            .is_finished()
            .await
            .unwrap());
        assert_eq!(std::fs::read_to_string(&sentinel).unwrap(), "preserved");
        gremlin
            .enter_cursor(&[], crate::executor::gremlin::cursor_frame(&stage))
            .await
            .unwrap();
        assert!(run_group(&stage, &mut gremlin).await.is_err());
        let second = child_id(gremlin.id().as_str(), "group", 2, "bad");
        assert_ne!(first, second);
        assert!(GremlinView::from(&second)
            .await
            .unwrap()
            .is_finished()
            .await
            .unwrap());
    }

    async fn assert_recorded_child_rejected() {
        let counter = tempfile::tempdir().unwrap();
        let executions = counter.path().join("executions");
        let command = format!("echo run >> '{}'; exit 1", executions.display());
        let (_sandbox, mut gremlin, stage) = fixture(vec![group([exec("bad", &command)])]).await;
        assert!(matches!(
            run_group(&stage, &mut gremlin).await,
            Err(RunError::StageFailed { .. })
        ));
        let child_id = child_id(gremlin.id().as_str(), "group", 1, "bad");
        let registry = gremlin.runtime_config.registry.clone().unwrap();
        let lock = registry.lock_inactive(&child_id).await.unwrap();
        let child = Gremlin::open(&child_id).await.unwrap();
        let sentinel = child.workdir().unwrap().join("resume-sentinel");
        std::fs::write(&sentinel, "preserved").unwrap();
        crate::executor::gremlin::write_invalid_checkpoint_json(&child_id).await;
        drop(child);
        drop(lock);

        let error = run_group(&stage, &mut gremlin).await.unwrap_err();
        assert!(
            !matches!(error, RunError::StageFailed { .. }),
            "must reject recorded state before executing the child: {error}"
        );
        assert_eq!(std::fs::read_to_string(executions).unwrap(), "run\n");
        assert_eq!(std::fs::read_to_string(sentinel).unwrap(), "preserved");
    }

    #[tokio::test]
    async fn recorded_child_corrupt_state_is_rejected_without_refork_or_replay() {
        assert_recorded_child_rejected().await;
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
        set_branch_done(&gremlin, "fast").await;
        let slow_id = child_id(gremlin.id().as_str(), "group", 1, "slow");
        let observed_id = slow_id.clone();
        let inspect = async {
            tokio::task::spawn_blocking(move || {
                let mut signal = String::new();
                std::fs::File::open(ready)
                    .unwrap()
                    .read_to_string(&mut signal)
                    .unwrap();
                assert_eq!(signal, "ready");
            })
            .await
            .unwrap();
            let child = GremlinView::from(&observed_id).await.unwrap();
            assert!(!child.is_finished().await.unwrap());
            assert!(child.status_view().stage.contains("actual-leaf"));
            tokio::task::spawn_blocking(move || {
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
        let child = GremlinView::from(&slow_id).await.unwrap();
        assert!(child.is_finished().await.unwrap());
        assert_eq!(child.exit_code().await.unwrap(), Some(0));
        run_group(&stage, &mut gremlin).await.unwrap();
    }

    #[tokio::test]
    async fn retained_sibling_joins_on_retry() {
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
        assert_child_workspace(&gremlin, "good", true).await;

        std::fs::write(&release, "go").unwrap();
        run_group(&stage, &mut gremlin).await.unwrap();
        assert_eq!(std::fs::read_to_string(&executions).unwrap(), "run\n");
        assert_eq!(
            std::fs::read_to_string(&joined).unwrap(),
            "retained\nretained\n"
        );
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
        let id = child_id(gremlin.id().as_str(), "group", 1, "a");

        assert!(run_group(&stage, &mut gremlin).await.is_err());

        let failed_child = GremlinView::from(&id).await.unwrap();
        assert!(failed_child.is_finished().await.unwrap());
        assert_eq!(failed_child.exit_code().await.unwrap(), Some(1));

        let ExecutorStage::Parallel { fork, .. } = &mut stage else {
            unreachable!()
        };
        *fork = None;
        run_group(&stage, &mut gremlin).await.unwrap();
        let child = GremlinView::from(&id).await.unwrap();
        assert!(child.is_finished().await.unwrap());
        assert_eq!(child.exit_code().await.unwrap(), Some(0));
    }

    #[tokio::test]
    async fn failed_branch_recording_publishes_setup_failure_and_cleans_workspace() {
        let (_sandbox, mut gremlin, stage) = fixture(vec![group([exec("a", "true")])]).await;
        let registry = gremlin.runtime_config.registry.clone().unwrap();
        let id = child_id(gremlin.id().as_str(), "group", 1, "a");
        let lock = registry.lock_inactive(&id).await.unwrap();
        let parent_id = gremlin.id().to_string();
        let dispatch = run_group(&stage, &mut gremlin);
        tokio::pin!(dispatch);
        // Wait for the group's initial checkpoint writes before obstructing branch
        // recording. Async reads may suspend dispatch before it reaches the ID lock.
        let prepared = async {
            loop {
                let parent = GremlinView::from(&parent_id).await.unwrap();
                if parent.parallel_tries().await.unwrap().is_some() {
                    break;
                }
                tokio::task::yield_now().await;
            }
        };
        within(10, "parallel group preparation", async {
            tokio::select! {
                result = &mut dispatch => panic!("dispatch completed before child admission: {result:?}"),
                () = prepared => {}
            }
        })
        .await;
        assert!(GremlinView::from(&id).await.is_err());
        let _blocked = crate::executor::gremlin::block_checkpoint_writes(&parent_id).await;
        drop(lock);
        assert!(dispatch.await.is_err());

        let child = GremlinView::from(&id).await.unwrap();
        assert!(child.is_finished().await.unwrap());
        assert_eq!(child.exit_code().await.unwrap(), Some(1));
        let workdir = &child.status_view().workdir;
        assert!(!workdir.as_os_str().is_empty());
        assert!(
            !workdir.exists(),
            "failed setup must remove the persistent workspace"
        );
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

    async fn assert_child_workspace(gremlin: &Gremlin, name: &str, retained: bool) {
        let id = child_id(gremlin.id().as_str(), "group", 1, name);
        let child = GremlinView::from(&id).await.unwrap();
        let workdir = &child.status_view().workdir;
        assert!(!workdir.as_os_str().is_empty());
        assert_eq!(workdir.exists(), retained);
        assert_eq!(
            list_runs(None)
                .await
                .unwrap()
                .iter()
                .any(|run| run.id() == id),
            retained
        );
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
        assert_child_workspace(&gremlin, "bad", true).await;
        assert_child_workspace(&gremlin, "good", true).await;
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
        assert_child_workspace(&gremlin, "bad", false).await;
        assert_child_workspace(&gremlin, "good", false).await;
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
        assert_child_workspace(&gremlin, "bad1", true).await;
        assert_child_workspace(&gremlin, "bad2", true).await;
    }

    // --- cancel_on_error ---

    #[tokio::test]
    async fn cancel_on_error_aborts_siblings_on_first_failure() {
        let stages = vec![ParallelBuilder::new("group")
            .cancel_on_error(true)
            .error_policy(crate::definition::ErrorPolicy::Any)
            .max_concurrent(1)
            .stage(exec("bad", "gremlins-nonexistent-cmd-xyz"))
            .stage(exec("slow", "true"))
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
        let slow_id = child_id(gremlin.id().as_str(), "group", 1, "slow");
        assert!(
            GremlinView::from(&slow_id).await.is_err(),
            "queued child must never be forked"
        );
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

        set_branch_done(&gremlin, "a").await;

        let result = run_group(&stage, &mut gremlin).await;
        assert!(result.is_ok(), "expected Ok, got {result:?}");

        let skipped = child_id(gremlin.id().as_str(), "group", 1, "a");
        assert!(GremlinView::from(&skipped).await.is_err());
        let completed = child_id(gremlin.id().as_str(), "group", 1, "b");
        assert_eq!(
            GremlinView::from(&completed)
                .await
                .unwrap()
                .exit_code()
                .await
                .unwrap(),
            Some(0)
        );
    }

    #[tokio::test]
    async fn fully_done_group_is_skipped_entirely() {
        let stages = vec![group([
            exec("a", "gremlins-nonexistent-cmd-xyz"),
            exec("b", "gremlins-nonexistent-cmd-xyz"),
        ])];
        let (_sandbox, mut gremlin, stage) = fixture(stages).await;

        set_branch_done(&gremlin, "a").await;
        set_branch_done(&gremlin, "b").await;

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
        let registry = gremlin.runtime_config.registry.clone().unwrap();
        let ExecutorStage::Parallel { children, .. } = &stage else {
            unreachable!()
        };
        let id = child_id(gremlin.id().as_str(), "group", 1, "writer");
        gremlin
            .resolve_parallel_try("group", &[], "group")
            .await
            .unwrap();
        let group = ParallelGroup {
            name: "group",
            cursor_path: &[],
            usage_scope: "group",
            fork: None,
            registry: registry.clone(),
        };
        let lock = registry.lock_inactive(&id).await.unwrap();
        let child = group
            .fork_child(&gremlin, children[0].as_ref(), None, &id, "writer")
            .await
            .unwrap();
        let (launched, _) = registry.launch_child(Arc::new(lock), child).await;
        let (terminal, _result) = launched.wait().await.unwrap();
        assert_eq!(terminal.status, "done");
        let child = GremlinView::from(&id).await.unwrap();
        assert!(child.is_finished().await.unwrap());
        assert_eq!(child.exit_code().await.unwrap(), Some(0));
        run_group(&stage, &mut gremlin).await.unwrap();
        run_group(&stage, &mut gremlin).await.unwrap();
        assert_eq!(std::fs::read_to_string(&executions).unwrap(), "run\n");
        gremlin
            .assert_artifact_registered("artifact://writer/out.txt", true)
            .await;
    }

    #[tokio::test]
    async fn finished_child_checkpoint_error_bypasses_group_error_policy() {
        let stages = vec![ParallelBuilder::new("group")
            .error_policy(ErrorPolicy::All)
            .stage(exec("finished", "true"))
            .stage(exec("blocked", "true"))
            .build()
            .unwrap()];
        let (_sandbox, mut gremlin, stage) = fixture(stages).await;
        let registry = gremlin.runtime_config.registry.clone().unwrap();
        let finished_id = child_id(gremlin.id().as_str(), "group", 1, "finished");
        let blocked_id = child_id(gremlin.id().as_str(), "group", 1, "blocked");
        let lock = registry.lock_inactive(&blocked_id).await.unwrap();
        let inspect = async {
            within(10, "first child terminal publication", async {
                loop {
                    if match GremlinView::from(&finished_id).await {
                        Ok(view) => view.is_finished().await.unwrap(),
                        Err(_) => false,
                    } {
                        break;
                    }
                    tokio::task::yield_now().await;
                }
            })
            .await;
            let obstruction = crate::executor::gremlin::obstruct(
                &finished_id,
                gremlins_state::StoredObject::Checkpoint,
            )
            .await;
            drop(lock);
            obstruction
        };
        let (result, _obstruction) = tokio::join!(run_group(&stage, &mut gremlin), inspect);
        assert!(matches!(result, Err(RunError::State(_))), "{result:?}");
    }

    // --- Artifact merge ---

    #[tokio::test]
    async fn child_artifacts_are_merged_into_parent() {
        let stages = vec![ParallelBuilder::new("group")
            .stage(
                ExecBuilder::new("writer")
                    .output("output", output("artifact://nested/out"))
                    .cmds(vec!["echo hello > {output}".to_string()])
                    .build()
                    .unwrap(),
            )
            .build()
            .unwrap()];
        let (_sandbox, mut gremlin, stage) = fixture(stages).await;
        let registry = gremlin.runtime_config.registry.clone().unwrap();
        let id = child_id(gremlin.id().as_str(), "group", 1, "writer");
        let lock = registry.lock_inactive(&id).await.unwrap();
        {
            let dispatch = run_group(&stage, &mut gremlin);
            tokio::pin!(dispatch);
            assert!(futures::poll!(&mut dispatch).is_pending());
            assert!(
                GremlinView::from(&id).await.is_err(),
                "preparation must wait for the child's ID lock"
            );
            drop(lock);
            let result = dispatch.await;
            assert!(result.is_ok(), "expected Ok, got {result:?}");
        }

        gremlin
            .assert_artifact_registered("artifact://writer/nested/out", true)
            .await;
        gremlin
            .assert_artifact_text("artifact://nested/out", "hello\n")
            .await;
    }

    // --- Descendant log routing ---

    async fn persisted_log_text(id: &str) -> String {
        let view = GremlinView::from(id).await.unwrap();
        let log = view.open_log().await.unwrap().unwrap();
        String::from_utf8(log.chunk(0..u64::MAX).await.unwrap().bytes).unwrap()
    }

    #[tokio::test]
    async fn registry_parallel_logs_preserve_child_and_nested_dispatch_records() {
        use crate::builders::composite::SequenceBuilder;
        use crate::events::{
            emit_corr_event_with_context, init_bus, CorrId, EventContext, EventKind, Recv,
            SubscriberRegistration,
        };
        use crate::log_record::LogRecord;

        let parent = format!("log-parallel-{}", crate::core::entropy::token_hex(8));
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
        let (_sandbox, gremlin) = GremlinBuilder::new([fanout]).id(&parent).build().await;
        let registry = gremlin.runtime_config.registry.clone().unwrap();
        let (observer, mut rx) = init_bus()
            .subscribe(SubscriberRegistration::lossless(
                CorrId::new().with_run(&parent),
            ))
            .unwrap();
        let lock = registry.lock_inactive(gremlin.id().as_str()).await.unwrap();
        let (launched, _) = registry.launch_child(Arc::new(lock), gremlin).await;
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
        let (terminal, finished) = within(10, "registry parent completion", launched.wait())
            .await
            .unwrap();
        assert_eq!(terminal.status, "stopped");
        assert!(finished.is_some());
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
            let content = persisted_log_text(id).await;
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
}
