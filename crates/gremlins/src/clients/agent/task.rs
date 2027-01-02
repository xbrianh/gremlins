use std::sync::Arc;

use crate::clients::error::ClientError;
use crate::clients::path_context::PathContext;
use crate::clients::tools::{self, AgentLoopRuntime};
use crate::events::{DisplayEnd, EventContext, ToolDisplay, ToolStatus};
use crate::model_uri::ModelURI;
use crate::task_kind::TaskKind;
use rig_core::driver::DynModel;
use rig_core::operation::Completion;

use super::done_assess::DoneAssessment;
use super::task_id::child_task_id;
pub(crate) use super::task_models::*;

const MAX_DEPTH: u32 = 3;

fn child_runtime(
    mut ctx: AgentLoopRuntime,
    task_id: &str,
    raw_tool_call_id: &str,
    kind: TaskKind,
    model: Option<&str>,
) -> AgentLoopRuntime {
    // Hooks and their project root remain inherited from the parent runtime.
    // The parent's prompt-specific path cache must not short-circuit child discovery.
    ctx.policy = ctx.policy.restricted_child();
    ctx.path_context = PathContext::default();
    ctx.command_context.jobs = None;
    ctx.task_jobs = None;
    ctx.route.context = EventContext {
        model: model.map(str::to_owned),
        task_kind: Some(kind.to_string()),
    };
    let corr_id = ctx.route.corr_id.with_task(task_id);
    ctx.route.corr_id = if raw_tool_call_id.is_empty() {
        corr_id.without_launch()
    } else {
        corr_id.with_launch(raw_tool_call_id)
    };
    ctx
}

/// Build a task runner closure. Called once per backend before the agent loop.
/// The returned closure captures the model and original `AgentLoopRuntime`.
/// Each launch supplies its cancellation token for the nested agent loop.
/// Structured event context carries task and model identity.
///
/// `task_model_selector` carries the `task-models` configuration, so each
/// invocation resolves its own model from its own `kind`. `None` means
/// no overrides are configured.
///
/// Recursive tasks are supported and bounded by `MAX_DEPTH`. Depth is a
/// true per-call-chain recursion bound, not a concurrency cap: each invocation
/// injects a child runner at `depth + 1` into the sub-context, so N sibling
/// tasks launched from one parent all share the same depth and never
/// exhaust the bound between them. Only genuine nesting increments depth.
#[allow(clippy::too_many_arguments)]
pub(crate) fn make_task_runner(
    model: DynModel<Completion>,
    provider: String,
    task_model_selector: Option<TaskModelSelector>,
    ctx: AgentLoopRuntime,
    idle_timeout: f64,
    max_turns: usize,
    completion_nudge_budget: usize,
    temperature: Option<f64>,
    max_tokens: Option<u64>,
    extra: Option<serde_json::Value>,
    preserve_reasoning_in_history: bool,
    child_assessment: Option<DoneAssessment>,
) -> tools::TaskFn {
    make_task_runner_at_depth(
        model,
        provider,
        task_model_selector,
        ctx,
        idle_timeout,
        max_turns,
        0,
        String::new(),
        completion_nudge_budget,
        temperature,
        max_tokens,
        extra,
        preserve_reasoning_in_history,
        child_assessment,
    )
}

#[allow(clippy::too_many_arguments)]
fn make_task_runner_at_depth(
    model: DynModel<Completion>,
    provider: String,
    task_model_selector: Option<TaskModelSelector>,
    ctx: AgentLoopRuntime,
    idle_timeout: f64,
    max_turns: usize,
    depth: u32,
    parent_task_id: String,
    completion_nudge_budget: usize,
    temperature: Option<f64>,
    max_tokens: Option<u64>,
    extra: Option<serde_json::Value>,
    preserve_reasoning_in_history: bool,
    child_assessment: Option<DoneAssessment>,
) -> tools::TaskFn {
    Arc::new(
        move |launch: tools::TaskLaunch,
              parent_conversation: Box<dyn crate::clients::conversation::Conversation>| {
            let tools::TaskLaunch {
                kind,
                prompt: task,
                model: model_name,
                raw_tool_call_id,
                cancel,
                turn,
                ..
            } = launch;
            let model = model.clone();
            let provider = provider.clone();
            let task_model_selector = task_model_selector.clone();
            let child_ctx = ctx.clone();
            let parent_task_id = parent_task_id.clone();
            let extra = extra.clone();
            let child_assessment = child_assessment.clone();

            let task_cwd = ctx.command_context.cwd.clone();

            Box::pin(async move {
                if depth >= MAX_DEPTH {
                    return Ok(tools::ToolOutcome::from(Err(format!(
                        "Error: task max depth ({MAX_DEPTH}) exceeded"
                    ))));
                }

                // A selector, when configured, may swap in a different model
                // based on this task's own `kind`; otherwise the parent's
                // stands. Fork always inherits the parent model directly and
                // never consults the task-models lookup.
                let parent_selection = TaskModel {
                    model: model.clone(),
                    // Inheritance keeps the launcher's already-resolved URI.
                    event_model: child_ctx.route.context.model.clone(),
                    backend: None,
                    temperature,
                    max_tokens,
                    extra: extra.clone(),
                    preserve_reasoning: None,
                };
                let selection = if kind == TaskKind::Fork {
                    Ok((parent_selection.clone(), None))
                } else {
                    tokio::select! {
                        biased;
                        _ = cancel.cancelled() => Err(ClientError::Cancelled.to_string()),
                        selection = TaskModelSelector::model_for(
                            task_model_selector.as_ref(),
                            kind,
                            model_name.as_deref(),
                            &parent_selection,
                        ) => selection,
                    }
                };
                let (selected, selected_spec) = match selection {
                    Ok(selection) => selection,
                    Err(reason) => {
                        return Ok(tools::ToolOutcome::from(Err(format!(
                            "Task error: {reason}"
                        ))));
                    }
                };
                let selected_provider = selected
                    .backend
                    .as_ref()
                    .map(|backend| backend.name().to_owned())
                    .or_else(|| {
                        selected_spec
                            .as_deref()
                            .and_then(|spec| ModelURI::parse(spec).ok())
                            .map(|uri| uri.provider().to_owned())
                    })
                    .unwrap_or(provider);
                let selected_model = selected.model.clone();
                let selected_temperature = selected.temperature;
                let selected_max_tokens = selected.max_tokens;
                let selected_extra = selected.extra.clone();
                let child_preserve_reasoning = selected
                    .preserve_reasoning
                    .unwrap_or(preserve_reasoning_in_history);
                let event_model = selected.event_model.clone();
                let task_id = child_task_id(&parent_task_id, turn);
                let mut child_ctx = child_runtime(
                    child_ctx,
                    &task_id,
                    &raw_tool_call_id,
                    kind,
                    event_model.as_deref(),
                );

                // Inject a child runner one level deeper so a nested task can
                // recurse again, bounded by MAX_DEPTH along this call chain.
                child_ctx.task_fn = Some(make_task_runner_at_depth(
                    selected_model.clone(),
                    selected_provider.clone(),
                    task_model_selector.clone(),
                    child_ctx.clone(),
                    idle_timeout,
                    max_turns,
                    depth + 1,
                    task_id.clone(),
                    completion_nudge_budget,
                    selected_temperature,
                    selected_max_tokens,
                    selected_extra.clone(),
                    child_preserve_reasoning,
                    child_assessment.clone(),
                ));

                let work_root = crate::core::paths::worktree_root(task_cwd.as_deref());
                let system_prompt = if kind == TaskKind::Fork {
                    Some(super::system_prompts::fork_system_prompt(&work_root))
                } else {
                    Some(super::system_prompts::task_system_prompt(&work_root))
                };

                let mut prepopulated_conversation = parent_conversation;
                if selected_spec.is_some() {
                    prepopulated_conversation.set_request_backend(selected.backend.clone());
                }

                let result = super::agent_loop::run_agent_loop_nested(
                    selected_model.clone(),
                    &selected_provider,
                    &task,
                    system_prompt.clone(),
                    &child_ctx,
                    &cancel,
                    &task_id,
                    idle_timeout,
                    max_turns,
                    completion_nudge_budget,
                    selected_temperature,
                    selected_max_tokens,
                    selected_extra.clone(),
                    child_preserve_reasoning,
                    prepopulated_conversation,
                    child_assessment,
                    task_model_selector
                        .as_ref()
                        .is_some_and(TaskModelSelector::has_names),
                )
                .await;

                match result {
                    Ok(completed) => {
                        let out = completed.text_result.unwrap_or_default();
                        let display = ToolDisplay::new(&out, DisplayEnd::Start, None);
                        log::info!(
                            "task complete: kind={kind} prompt_len={p_len} prompt_preview={p_preview:?} output_len={o_len} output_preview={o_preview:?} has_done_header={has_done} has_md_header={has_md}",
                            p_len = task.len(),
                            p_preview = tools::preview_str(&task, 120),
                            o_len = out.len(),
                            o_preview = tools::preview_str(&out, 300),
                            has_done = out.starts_with("Done."),
                            has_md = out.starts_with("# "),
                        );
                        // A Scout/Implement child's tool evidence rides
                        // the Task tool result, so the parent keeps the proof
                        // after the child loop is gone. Fork children already
                        // inherited the parent transcript — no need to repeat it.
                        let output = if kind == TaskKind::Fork {
                            out
                        } else {
                            let evidence = completed.evidence;
                            if evidence.is_empty() {
                                out
                            } else {
                                format!("{out}\n\n{evidence}")
                            }
                        };
                        Ok(tools::ToolOutcome {
                            text: output,
                            display,
                            status: ToolStatus::Succeeded,
                            retained_content: None,
                        })
                    }
                    Err(e @ ClientError::HookFailed { .. }) => Err(e),
                    Err(e) => Ok(tools::ToolOutcome::from(Err(format!("Task error: {e}")))),
                }
            })
        },
    )
}

#[cfg(test)]
mod tests {
    use super::super::agent_loop::test_tool_ctx;
    use super::*;
    use crate::conversation::new_blank_conversation;
    use crate::events::{CorrId, EventRoute, Recv, SubscriberRegistration};
    use crate::task_kind::TaskModelKey;
    use rig_core::completion::Message;
    use std::collections::{HashMap, HashSet};
    use std::sync::atomic::{AtomicU64, Ordering};

    /// A [`TaskModel`] wrapping a mock completion model with no request
    /// options, for selector tests that distinguish the built model by its
    /// carried options.
    fn gm_mock_task() -> TaskModel {
        let model = rig_core::test_utils::MockCompletionModel::from_turns([]);
        TaskModel {
            model: model.erase(),
            event_model: None,
            backend: None,
            temperature: None,
            max_tokens: None,
            extra: None,
            preserve_reasoning: None,
        }
    }

    #[tokio::test]
    async fn task_inherits_text_only_finish_without_nudge() {
        use crate::clients::agent::scripted::{
            named_mock, scripted_turn, task_selector, LoopFixture,
        };
        use rig_core::test_utils::MockStreamEvent;

        let assessment = DoneAssessment::new([], None, None, false);
        let mut parent = LoopFixture::assessed(2, assessment);
        let child = named_mock(
            "scout",
            [scripted_turn([MockStreamEvent::text("child answer")])],
        );
        parent.ctx.params.task_models = task_selector(TaskKind::Scout, &child, None, None);
        parent.script_task("Report the answer.");

        parent.finish("go").await;

        assert_eq!(child.requests().len(), 1);
        parent.assert_request_text(1, "child answer");
    }

    #[tokio::test]
    async fn named_task_model_selects_child_and_unknown_name_stays_private() {
        use super::super::scripted::{
            named_mock, reply_turn, request_tool_results, scripted_turn, LoopFixture,
        };
        use rig_core::test_utils::MockStreamEvent;

        let mut parent = LoopFixture::new();
        let child = named_mock(
            "opus-child",
            [reply_turn("named child answer", "child done")],
        );
        let selected = child.clone();
        parent.ctx.params.task_models = TaskModelSelector::new(
            HashMap::from([(
                TaskModelKey::Name("opus".into()),
                "openai/built-child".into(),
            )]),
            sync_factory(move |spec| {
                assert_eq!(spec, "openai/built-child");
                Ok(TaskModel {
                    model: selected.clone().erase(),
                    ..gm_mock_task()
                })
            }),
        );
        let task = |id: &str, name: &str| {
            scripted_turn([MockStreamEvent::tool_call(
                id,
                "Task",
                serde_json::json!({"kind": "Scout", "model": name, "prompt": "Report the answer."}),
            )])
        };
        parent
            .run(
                "go",
                [
                    task("named", "opus"),
                    task("unknown", "missing"),
                    reply_turn("finished", "parent done"),
                ],
            )
            .await;

        assert_eq!(child.requests().len(), 1);
        parent.assert_request_text(1, "named child answer");
        let results = request_tool_results(&parent.model.requests()[2]);
        let error = results
            .iter()
            .find(|text| text.contains("task model 'missing' is not configured"))
            .unwrap();
        assert!(!error.contains("opus"));
    }

    #[tokio::test]
    async fn task_model_selector_named_precedence_and_unknown_name() {
        let factory = sync_factory(|spec| {
            Ok(TaskModel {
                event_model: Some(spec.to_owned()),
                ..gm_mock_task()
            })
        });
        let selector = TaskModelSelector::from_overrides(
            HashMap::from([
                (TaskModelKey::Name("opus".into()), "openai/named".into()),
                (TaskModelKey::Kind(TaskKind::Scout), "openai/kind".into()),
            ]),
            factory,
        )
        .with_fallback_spec("openai/fallback");
        assert!(selector.has_names());
        let mut default = gm_mock_task();
        default.event_model = Some("openai/default".into());
        let (selected, spec) =
            TaskModelSelector::model_for(Some(&selector), TaskKind::Scout, Some("opus"), &default)
                .await
                .unwrap();
        assert_eq!(selected.event_model.as_deref(), Some("openai/named"));
        assert_eq!(spec.as_deref(), Some("openai/named"));
        assert!(TaskModelSelector::model_for(
            Some(&selector),
            TaskKind::Scout,
            Some("missing"),
            &default,
        )
        .await
        .is_err());
    }

    #[test]
    fn background_schema_availability_table() {
        let headless = depth_test_ctx();
        let mut chat = headless.clone();
        chat.command_context.jobs = Some(tools::JobTable::new());
        let mut pipeline = headless.clone();
        pipeline.task_jobs = Some(tools::TaskJobs::Owned(tools::JobTable::new()));
        let mut both = chat.clone();
        both.task_jobs = pipeline.task_jobs.clone();
        let child = child_runtime(both.clone(), "2.a3f1", "launch", TaskKind::Scout, None);

        for (label, runtime, bash_available, task_available) in [
            ("session chat", &chat, true, false),
            ("headless without table", &headless, false, false),
            ("pipeline", &pipeline, false, true),
            ("independent tables", &both, true, true),
            ("nested runtime", &child, false, false),
        ] {
            let defs = runtime.tool_definitions(false);
            let bash = defs
                .iter()
                .find(|tool| tool.name.as_str() == "Bash")
                .unwrap();
            assert_eq!(
                bash.parameters["properties"]
                    .get("run_in_background")
                    .is_some(),
                bash_available,
                "{label}: Bash"
            );
            let task = defs
                .iter()
                .find(|tool| tool.name.as_str() == "Task")
                .unwrap();
            assert_eq!(
                task.parameters["properties"]
                    .get("run_in_background")
                    .is_some(),
                task_available,
                "{label}: Task"
            );
        }
    }

    #[test]
    fn child_runtime_resets_paths_and_preserves_parent_route() {
        let tmp = tempfile::tempdir().unwrap();
        std::fs::write(tmp.path().join("parent.rs"), "fn parent() {}\n").unwrap();
        let mut parent = depth_test_ctx();
        parent.policy.session = tools::SessionAccess::Session(Default::default());
        parent.policy.allowed_tools = Some(vec!["Read".into(), "LoadSkill".into()]);
        parent.path_context = PathContext::new("parent.rs");
        parent.path_context.resolve(tmp.path());
        assert!(!parent.path_context.is_empty());
        parent.route.context = EventContext {
            model: Some("parent-model".into()),
            task_kind: None,
        };
        parent.route.corr_id = CorrId::new()
            .with_run("child-runtime-run")
            .with_stage("agent")
            .with_stage_run_id("parent-execution")
            .with_task("parent-task")
            .with_launch("parent-launch");
        let parent_route = parent.route.clone();
        let child = child_runtime(
            parent.clone(),
            "2.a3f1",
            "raw-launch",
            TaskKind::Scout,
            Some("child-model"),
        );

        let definitions = child.tool_definitions(false);
        assert!(definitions.iter().any(|tool| tool.name.as_str() == "Read"));
        assert!(!definitions.iter().any(|tool| tool.name.as_str() == "Bash"));
        assert!(!definitions
            .iter()
            .any(|tool| tool.name.as_str() == "LoadSkill"));
        assert!(child.path_context.is_empty());
        assert!(!parent.path_context.is_empty());
        assert_eq!(
            child.route.corr_id,
            parent_route
                .corr_id
                .clone()
                .with_task("2.a3f1")
                .with_launch("raw-launch")
        );
        assert_eq!(child.route.context.model.as_deref(), Some("child-model"));
        assert_eq!(
            child.route.context.task_kind,
            Some(TaskKind::Scout.to_string())
        );
        assert_eq!(parent.route.context, parent_route.context);
        assert_eq!(parent.route.corr_id, parent_route.corr_id);
        assert_eq!(child.command_context.cwd, parent.command_context.cwd);
        assert_eq!(child.event_payload_id, parent.event_payload_id);
    }

    #[test]
    fn child_runtime_empty_launch_clears_root_and_inherited_launch() {
        let root = CorrId::new().with_run("run").with_stage("agent");
        for route in [
            root.clone(),
            root.clone().with_task("parent").with_launch("inherited"),
        ] {
            let mut parent = depth_test_ctx();
            parent.route.corr_id = route.clone();
            let child = child_runtime(parent.clone(), "2.a3f1", "", TaskKind::Scout, None);

            assert_eq!(child.route.corr_id.launch(), None);
            assert_eq!(child.route.corr_id, root.clone().with_task("2.a3f1"));
            assert_eq!(parent.route.corr_id, route);
        }
    }

    #[tokio::test]
    async fn task_model_selector_builds_matched_model_or_defaults() {
        let target = TaskModel {
            model: rig_core::test_utils::MockCompletionModel::from_turns([]).erase(),
            event_model: None,
            backend: None,
            temperature: Some(0.2),
            max_tokens: Some(123),
            extra: Some(serde_json::json!({ "parallel_tool_calls": true })),
            preserve_reasoning: None,
        };
        let factory: TaskModelFactory =
            crate::clients::agent::task_models::sync_factory(move |spec: &str| {
                assert_eq!(spec, "openai/mini");
                Ok(target.clone())
            });
        let selector = TaskModelSelector::new(
            HashMap::from([(TaskModelKey::Kind(TaskKind::Scout), "openai/mini".into())]),
            factory,
        )
        .expect("a non-empty task-models map yields a selector");

        let (selected, spec) =
            TaskModelSelector::model_for(Some(&selector), TaskKind::Scout, None, &gm_mock_task())
                .await
                .unwrap();
        assert_eq!(spec.as_deref(), Some("openai/mini"));
        assert_eq!(selected.temperature, Some(0.2));
        assert_eq!(selected.max_tokens, Some(123));
        assert_eq!(
            selected.extra,
            Some(serde_json::json!({ "parallel_tool_calls": true }))
        );

        // No match — the default model and its options stand.
        let (selected, spec) = TaskModelSelector::model_for(
            Some(&selector),
            TaskKind::Implement,
            None,
            &gm_mock_task(),
        )
        .await
        .unwrap();
        assert_eq!(spec, None);
        assert_eq!(selected.temperature, None);
        assert_eq!(selected.max_tokens, None);
        assert_eq!(selected.extra, None);
    }

    #[tokio::test]
    async fn yielding_factory_runs_only_on_match_and_surfaces_late_failure() {
        let calls = Arc::new(AtomicU64::new(0));
        let calls_flag = calls.clone();
        let factory: TaskModelFactory = Arc::new(move |_spec: &str| {
            calls_flag.fetch_add(1, Ordering::SeqCst);
            Box::pin(async {
                tokio::task::yield_now().await;
                Err("late credential failure".to_string())
            })
        });
        let selector = TaskModelSelector::new(
            HashMap::from([(TaskModelKey::Kind(TaskKind::Scout), "openai/mini".into())]),
            factory,
        )
        .unwrap();

        TaskModelSelector::model_for(Some(&selector), TaskKind::Implement, None, &gm_mock_task())
            .await
            .unwrap();
        assert_eq!(
            calls.load(Ordering::SeqCst),
            0,
            "unmatched kind skips factory"
        );

        let err =
            TaskModelSelector::model_for(Some(&selector), TaskKind::Scout, None, &gm_mock_task())
                .await
                .unwrap_err();
        assert!(err.contains("late credential failure"));
        assert_eq!(calls.load(Ordering::SeqCst), 1);
    }

    #[test]
    fn task_model_selector_is_none_when_unconfigured() {
        let factory: TaskModelFactory =
            crate::clients::agent::task_models::sync_factory(|_spec: &str| {
                Err("unused".to_string())
            });
        assert!(TaskModelSelector::new(HashMap::new(), factory).is_none());
    }

    #[tokio::test]
    async fn empty_replacement_selector_retains_lazy_fallback_on_clone() {
        let calls = Arc::new(AtomicU64::new(0));
        let flag = calls.clone();
        let factory = sync_factory(move |spec| {
            assert_eq!(spec, "effective/stage");
            flag.fetch_add(1, Ordering::SeqCst);
            Err("fallback credential failure".into())
        });
        let selector = TaskModelSelector::from_overrides(HashMap::new(), factory)
            .with_fallback_spec("effective/stage");
        let cloned = selector.clone();
        assert_eq!(calls.load(Ordering::SeqCst), 0);
        for selector in [selector, cloned] {
            let err = TaskModelSelector::model_for(
                Some(&selector),
                TaskKind::Implement,
                None,
                &gm_mock_task(),
            )
            .await
            .unwrap_err();
            assert_eq!(err, "fallback credential failure");
        }
        assert_eq!(calls.load(Ordering::SeqCst), 2);
    }

    #[tokio::test]
    async fn build_task_selector_does_not_eagerly_resolve_entries() {
        let calls = Arc::new(AtomicU64::new(0));
        let calls_flag = calls.clone();
        let factory: TaskModelFactory =
            crate::clients::agent::task_models::sync_factory(move |_spec: &str| {
                calls_flag.fetch_add(1, Ordering::SeqCst);
                Err("unused".to_string())
            });
        let selector = build_task_selector(
            factory,
            &HashMap::from([(TaskModelKey::Kind(TaskKind::Scout), "openai/mini".into())]),
        )
        .expect("a non-empty task-models map yields a selector");

        // Construction alone must not resolve (and therefore not build) any
        // backend: the whole point of the factory is lazy credential access.
        assert_eq!(
            calls.load(Ordering::SeqCst),
            0,
            "selector construction must not resolve entries"
        );

        let result =
            TaskModelSelector::model_for(Some(&selector), TaskKind::Scout, None, &gm_mock_task())
                .await;
        assert_eq!(
            calls.load(Ordering::SeqCst),
            1,
            "the matching lookup must resolve the entry exactly once"
        );
        assert!(result.is_err(), "factory error must surface");

        // A non-matching kind must not trigger another resolution.
        let (_selected, spec) = TaskModelSelector::model_for(
            Some(&selector),
            TaskKind::Implement,
            None,
            &gm_mock_task(),
        )
        .await
        .unwrap();
        assert_eq!(spec, None);
        assert_eq!(
            calls.load(Ordering::SeqCst),
            1,
            "a non-matching lookup must not resolve the factory"
        );
    }

    fn depth_test_ctx() -> AgentLoopRuntime {
        let dir = std::env::temp_dir().join(format!(
            "gremlins-sub-depth-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        AgentLoopRuntime {
            command_context: tools::CommandContext {
                cwd: Some(dir.clone()),
                ..test_tool_ctx().command_context
            },
            sandbox: tools::SandboxMode::Roots(vec![dir]),
            route: EventRoute::new(CorrId::new().with_run("task-test"), EventContext::default()),
            ..test_tool_ctx()
        }
    }

    #[tokio::test]
    async fn task_display_shows_the_answer_or_background_reference() {
        use super::super::scripted::{named_mock, read_call, reply_turn, scripted_turn};

        for background in [false, true] {
            let mut ctx = depth_test_ctx();
            std::fs::write(
                ctx.command_context.cwd.as_ref().unwrap().join("input.txt"),
                "child tool evidence",
            )
            .unwrap();
            let model = named_mock(
                "task-display",
                [
                    scripted_turn([read_call("read-proof", "input.txt")]),
                    reply_turn("The child's answer.\nWith its line break.", "finished"),
                ],
            );
            ctx.task_fn = Some(make_task_runner(
                model.erase(),
                String::new(),
                None,
                ctx.clone(),
                5.0,
                10,
                0,
                None,
                None,
                None,
                false,
                None,
            ));
            ctx.task_jobs = Some(tools::TaskJobs::Owned(tools::JobTable::new()));
            let conversation = new_blank_conversation("inspect", false, None);
            let cancel = crate::clients::cancel::CancelToken::new();
            let invocation = tools::Invocation::new(&*conversation, &cancel);
            let args = serde_json::json!({
                "kind": "Scout",
                "prompt": "Inspect the file and report.",
                "run_in_background": background,
            });
            let outcome = tools::invoke_with_conversation(
                "launch",
                "Task",
                &ctx,
                &args.to_string(),
                &invocation,
            )
            .await
            .unwrap();

            assert_eq!(outcome.display.keep, DisplayEnd::Start);
            assert_eq!(outcome.display.note, None);
            if background {
                let jobs = ctx.task_jobs.as_ref().unwrap().table();
                let listed = jobs.list();
                let id = listed[0]["id"].as_str().unwrap();
                assert_eq!(outcome.display.text, format!("task://{id}"));
                assert!(jobs.wait_for_report().await);
            } else {
                assert!(outcome.text.starts_with("# Scout\n\n"), "{}", outcome.text);
                assert!(
                    outcome.text.contains("child tool evidence"),
                    "{}",
                    outcome.text
                );
                assert_eq!(
                    outcome.display.text,
                    "The child's answer.\nWith its line break."
                );
            }
        }
    }

    #[tokio::test]
    async fn make_task_runner_invokes_and_sets_task_fn() {
        for kind in [TaskKind::Scout, TaskKind::Implement] {
            assert_task_bus_envelopes(kind, false).await;
        }
    }

    #[tokio::test]
    async fn fork_retains_invocation_bus_envelopes() {
        for alternate_model in [false, true] {
            assert_task_bus_envelopes(TaskKind::Fork, alternate_model).await;
        }
    }

    #[tokio::test]
    async fn alternate_model_retains_invocation_bus_envelopes() {
        for kind in [TaskKind::Scout, TaskKind::Implement] {
            assert_task_bus_envelopes(kind, true).await;
        }
    }

    #[tokio::test]
    async fn invalid_mapped_spec_leaves_child_event_model_absent() {
        let spec = "model://";
        assert!(crate::model_uri::ModelURI::parse(spec).is_err());
        for kind in [TaskKind::Scout, TaskKind::Implement] {
            assert_task_bus_envelopes_with_spec(kind, Some(spec)).await;
        }
    }

    async fn assert_task_bus_envelopes(task_kind: TaskKind, alternate_model: bool) {
        assert_task_bus_envelopes_with_spec(
            task_kind,
            alternate_model.then_some("alternate/model"),
        )
        .await;
    }

    #[tokio::test]
    async fn mapped_alias_emits_factory_resolved_uri() {
        for kind in [TaskKind::Scout, TaskKind::Implement] {
            assert_task_bus_envelopes_with_identity(
                kind,
                Some("configured/scout-alias"),
                Some("model://openai/resolved-child?temperature=0.2".into()),
            )
            .await;
        }
    }

    struct EffectiveIdentityBackend {
        model: super::super::scripted::ScriptedModel,
        effective_uri: String,
    }

    #[async_trait::async_trait]
    impl crate::clients::backend::Backend for EffectiveIdentityBackend {
        async fn run(
            &self,
            params: crate::clients::backend::RunParams,
            interactive: crate::clients::InteractiveSession,
        ) -> Result<crate::clients::protocol::CompletedRun, crate::clients::backend::ClientError>
        {
            assert_eq!(params.model.as_deref(), Some(self.model()));
            assert_eq!(
                params.event_model.as_deref(),
                Some(self.effective_uri.as_str())
            );
            let prompt = params.prompt.clone();
            super::super::agent_loop::run_agent_loop(
                self.model.clone().erase(),
                &prompt,
                super::super::run_context::RunContext::from_params(params),
                crate::clients::cancel::CancelToken::new(),
                super::super::agent_loop::loop_opts(None),
                interactive,
            )
            .await
        }

        fn model(&self) -> &str {
            "effective-request-model"
        }
    }

    #[tokio::test]
    async fn public_run_inherited_task_and_fork_emit_effective_override_identity() {
        for kind in [TaskKind::Scout, TaskKind::Fork] {
            assert_public_run_inherited_effective_identity(kind).await;
        }
    }

    async fn assert_public_run_inherited_effective_identity(kind: TaskKind) {
        use super::super::scripted::{named_mock, read_call, reply_turn, scripted_turn, task_call};
        use crate::clients::backend::RunParams;
        use crate::clients::client::{install_test_backend, Client};
        use crate::clients::InteractiveSession;
        use crate::events::EventKind;

        let _sandbox = crate::test_support::Sandbox::new();
        static NEXT_RUN: AtomicU64 = AtomicU64::new(0);
        let run = format!(
            "test.inherited-effective-identity.{kind}.{}",
            NEXT_RUN.fetch_add(1, Ordering::Relaxed)
        );
        let launcher = Client::parse(&format!(
            "openai/launcher-{run}?temperature=0.7,max_tokens=123"
        ))
        .unwrap();
        let effective = Client::new(
            launcher.provider().into(),
            "effective-request-model".into(),
            launcher.extra_params().clone(),
        )
        .unwrap();
        let effective_uri = effective.to_string();
        assert_ne!(launcher.to_string(), effective_uri);
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join("input.txt"), "evidence").unwrap();
        let model = named_mock(
            "effective-request-model",
            [
                scripted_turn([task_call(
                    "launch-child",
                    &kind.to_string(),
                    "read evidence",
                )]),
                scripted_turn([read_call("child-read", "input.txt")]),
                reply_turn("child reply", "child finished"),
                reply_turn("parent reply", "parent finished"),
            ],
        );
        install_test_backend(
            &effective_uri,
            Arc::new(EffectiveIdentityBackend {
                model: model.clone(),
                effective_uri: effective_uri.clone(),
            }),
        );
        let corr = CorrId::new()
            .with_run(&run)
            .with_stage("agent")
            .with_stage_run_id("effective-execution");
        let (_subscription, mut rx) = crate::events::init_bus()
            .subscribe(SubscriberRegistration::lossless(corr.clone()))
            .unwrap();
        let mut params = RunParams::empty(corr.clone());
        params.prompt = "delegate, then finish".into();
        params.model = Some("effective-request-model".into());
        // A stale supplied identity must not survive the public run boundary.
        params.event_model = Some(launcher.to_string());
        params.cwd = Some(dir.path().to_path_buf());
        params.gremlin_id = Some(run);
        params.idle_timeout = Some(5.0);
        assert!(params.task_models.is_none());
        let _result = launcher
            .run(params, InteractiveSession::unattached())
            .await
            .unwrap();
        assert_eq!(model.requests().len(), 4, "parent and child must both run");

        let mut child_id = None;
        let mut saw_stream = false;
        let mut saw_complete = false;
        let mut saw_read = false;
        while let Ok(event) = rx.try_recv() {
            let Some(task_id) = event.corr_id().task() else {
                continue;
            };
            let expected_id = child_id.get_or_insert_with(|| task_id.to_owned());
            assert_eq!(task_id, expected_id);
            assert_eq!(
                event.corr_id(),
                &corr.clone().with_task(task_id).with_launch("launch-child")
            );
            assert_eq!(
                event.context().model.as_deref(),
                Some(effective_uri.as_str()),
                "{event:?}"
            );
            assert_eq!(event.context().task_kind, Some(kind.to_string()));
            match event.into_kind() {
                EventKind::StreamChunk { text } => saw_stream |= text.contains("child reply"),
                EventKind::TurnComplete { text, .. } => {
                    saw_complete |= text.contains("child reply")
                }
                EventKind::ToolResult { id, .. } if id.ends_with(".child-read") => {
                    assert!(!saw_read, "duplicate child Read result");
                    saw_read = true;
                }
                _ => {}
            }
        }
        assert!(child_id.is_some(), "child events must be observable");
        assert!(saw_stream, "child stream must carry effective identity");
        assert!(
            saw_complete,
            "child completion must carry effective identity"
        );
        assert!(saw_read, "child tool result must carry effective identity");
    }

    #[tokio::test]
    async fn unmapped_task_emits_inherited_launcher_uri() {
        for kind in [TaskKind::Scout, TaskKind::Implement, TaskKind::Fork] {
            assert_task_bus_envelopes_with_identity(kind, None, None).await;
        }
    }

    async fn assert_task_bus_envelopes_with_spec(task_kind: TaskKind, spec: Option<&str>) {
        let resolved = spec
            .and_then(|spec| crate::model_uri::ModelURI::parse(spec).ok())
            .map(|uri| uri.to_string());
        assert_task_bus_envelopes_with_identity(task_kind, spec, resolved).await;
    }

    async fn assert_task_bus_envelopes_with_identity(
        task_kind: TaskKind,
        spec: Option<&str>,
        resolved: Option<String>,
    ) {
        use super::super::scripted::named_mock;
        use crate::events::EventKind;
        use rig_core::test_utils::MockStreamEvent;

        crate::events::init_bus();
        let mut ctx = depth_test_ctx();
        ctx.event_payload_id = "task-runner-payload".into();
        let alternate_model = spec.is_some();
        let run = format!("test.task-runner.{task_kind}.{spec:?}");
        ctx.route.corr_id = CorrId::new()
            .with_run(&run)
            .with_stage("agent")
            .with_stage_run_id("execution-original");
        ctx.route.context = EventContext {
            model: Some("model://anthropic/launcher?temperature=0.7".into()),
            task_kind: Some("parent-kind".into()),
        };
        let corr_id = ctx.route.corr_id.clone();
        // Run-only subscriptions would hide progress routed to the wrong stage/execution.
        let (_sub, mut rx) = crate::events::init_bus()
            .subscribe(SubscriberRegistration::lossless(corr_id.clone()))
            .unwrap();
        std::fs::write(
            ctx.command_context.cwd.as_ref().unwrap().join("input.txt"),
            "evidence",
        )
        .unwrap();

        let model_id = if alternate_model && task_kind != TaskKind::Fork {
            "selected-request-model"
        } else {
            "parent-request-model"
        };
        let model = named_mock(
            model_id,
            [
                vec![
                    MockStreamEvent::tool_call(
                        "read-call",
                        "Read",
                        serde_json::json!({"file_path": "input.txt"}),
                    ),
                    MockStreamEvent::final_response_with_default_usage(),
                ],
                vec![
                    MockStreamEvent::text("nested reply"),
                    MockStreamEvent::final_response_with_default_usage(),
                ],
            ],
        );

        let expected_context = crate::events::EventContext {
            model: if task_kind == TaskKind::Fork || spec.is_none() {
                Some("model://anthropic/launcher?temperature=0.7".into())
            } else {
                resolved
            },
            task_kind: Some(task_kind.to_string()),
        };
        let unused_parent = named_mock("unused-parent-model", []);
        let selected = model.clone();
        let selected_event_model = expected_context.model.clone();
        let configured_spec = spec.map(str::to_owned);
        let selector = alternate_model.then(|| {
            TaskModelSelector::new(
                HashMap::from([(TaskModelKey::Kind(task_kind), spec.unwrap().into())]),
                crate::clients::agent::task_models::sync_factory(move |requested| {
                    assert_eq!(Some(requested), configured_spec.as_deref());
                    Ok(TaskModel {
                        model: selected.clone().erase(),
                        event_model: selected_event_model.clone(),
                        backend: None,
                        temperature: None,
                        max_tokens: None,
                        extra: None,
                        preserve_reasoning: None,
                    })
                }),
            )
            .unwrap()
        });
        let cancel = crate::clients::cancel::CancelToken::new();
        let runner = make_task_runner(
            if alternate_model && task_kind != TaskKind::Fork {
                unused_parent.clone().erase()
            } else {
                model.clone().erase()
            },
            String::new(),
            selector,
            ctx,
            5.0,
            10,
            0,
            None,
            None,
            None,
            false,
            None,
        );

        // First invocation: depth 0 < 3, should succeed.
        let output = runner(
            tools::TaskLaunch {
                kind: task_kind,
                prompt: "first call".into(),
                cancel,
                raw_tool_call_id: "parent-message".into(),
                model: None,
                turn: 1,
            },
            new_blank_conversation("", false, None),
        )
        .await
        .unwrap();
        assert_eq!(output.status, ToolStatus::Succeeded);
        assert!(output.text.contains("nested reply"));
        let mut stream_chain = None;
        let mut saw_complete = false;
        let mut read_result_id = None;
        let mut saw_log = false;
        let mut saw_reply = false;
        while let Ok(event) = rx.try_recv() {
            let task_id = event.corr_id().task().expect("child task id");
            assert_eq!(
                event.corr_id(),
                &corr_id
                    .clone()
                    .with_task(task_id)
                    .with_launch("parent-message")
            );
            assert!(task_id.starts_with("1."));
            assert_eq!(event.corr_id().stage_run_id(), Some("execution-original"));
            assert_eq!(event.context(), &expected_context, "{event:?}");
            let task_id = task_id.to_owned();
            match event.into_kind() {
                EventKind::StreamChunk { text } => {
                    stream_chain = Some(task_id.to_owned());
                    saw_reply |= text.contains("nested reply");
                }
                EventKind::TurnComplete { text, .. } => {
                    saw_complete |= text.contains("nested reply");
                }
                EventKind::ToolResult { id, .. } => {
                    assert!(
                        read_result_id.replace(id).is_none(),
                        "duplicate tool result"
                    );
                }
                EventKind::LogLine { .. } => {
                    saw_log = true;
                }
                _ => {}
            }
        }
        let chain = stream_chain.expect("nested model must emit StreamChunk");
        assert!(saw_complete, "nested reply must emit TurnComplete");
        assert_eq!(read_result_id, Some(format!("{chain}.read-call")));
        assert!(saw_reply, "nested text must reach StreamChunk");
        assert!(saw_log, "nested runner must emit logs");
        assert!(unused_parent.requests().is_empty());

        // The task harness prompt must reach the model as a leading system message.
        for req in model.requests() {
            match req.chat_history.first().map(|m| m.as_ref()) {
                Some(Message::System { content }) => assert!(
                    content.contains("<tools>"),
                    "unexpected system prompt: {content}"
                ),
                other => panic!("task must inject a system prompt, got: {other:?}"),
            }
        }
    }

    #[tokio::test]
    async fn parent_events_remain_top_level_after_task_returns() {
        use super::super::scripted::{
            bash_call, named_mock, read_call, reply_turn, scripted_turn, task_call, task_selector,
            LoopFixture,
        };
        use crate::events::{EventContext, EventKind};

        for kind in [TaskKind::Scout, TaskKind::Implement, TaskKind::Fork] {
            for alternate_model in [false, true]
                .into_iter()
                .filter(|alternate| kind != TaskKind::Fork || !alternate)
            {
                let run = format!("parent-envelope-{}", uuid::Uuid::new_v4());
                let mut fixture = LoopFixture::new().identified(&run);
                fixture.ctx.params.event_model = Some("model://openai/parent".into());
                fixture.file("input.txt", "child evidence");
                let route = fixture.ctx.params.output_corr_id.clone();
                let (_sub, mut rx) = crate::events::init_bus()
                    .subscribe(SubscriberRegistration::lossless(route.clone()))
                    .unwrap();
                let delegated =
                    scripted_turn([task_call("delegate", &kind.to_string(), "read input.txt")]);
                let child_read = scripted_turn([
                    read_call("child-read", "input.txt"),
                    bash_call("child-output", "printf 'child chunk evidence'"),
                ]);
                let child_reply = reply_turn("child reply", "child done");
                let parent_reply = reply_turn("parent resumed", "parent done");
                let selected = alternate_model && kind != TaskKind::Fork;
                if selected {
                    let child = named_mock("child-model", [child_read, child_reply]);
                    fixture.task_models(task_selector(kind, &child, None, None));
                    fixture.model = named_mock("parent-model", [delegated, parent_reply]);
                } else {
                    fixture.model = named_mock(
                        "parent-model",
                        [delegated, child_read, child_reply, parent_reply],
                    );
                }
                fixture.finish("delegate then finish").await;

                let parent_context = EventContext {
                    model: Some("parent-model".into()),
                    task_kind: None,
                };
                let child_context = EventContext {
                    model: Some(
                        if selected {
                            "model://test/model"
                        } else {
                            "model://openai/parent"
                        }
                        .into(),
                    ),
                    task_kind: Some(kind.to_string()),
                };
                let mut parent_resumed = false;
                let mut parent_tool = false;
                let mut parent_complete = false;
                let mut child_stream = false;
                let mut child_tool = false;
                let mut child_chain = None;
                let mut child_chunk_ids = Vec::new();
                while let Ok(event) = rx.try_recv() {
                    if let Some(task_id) = event.corr_id().task() {
                        assert_eq!(
                            event.corr_id(),
                            &route.clone().with_task(task_id).with_launch("delegate")
                        );
                    } else {
                        assert_eq!(event.corr_id(), &route);
                    }
                    if let EventKind::ToolOutputChunk { id, name, text, .. } = event.kind() {
                        if !text.is_empty() {
                            assert_eq!(event.context(), &child_context, "{event:?}");
                            assert_eq!(name, "Bash");
                            assert!(text.contains("child chunk evidence"), "{event:?}");
                            child_chunk_ids.push(id.clone());
                        }
                    }
                    if event.context().task_kind.is_some() {
                        assert_eq!(event.context(), &child_context, "{event:?}");
                        if let EventKind::StreamChunk { text } = event.kind() {
                            child_chain = event.corr_id().task().map(str::to_owned);
                            child_stream |= text == "child reply";
                        }
                        child_tool |= matches!(event.kind(), EventKind::ToolResult { .. });
                    } else {
                        assert_eq!(event.context(), &parent_context, "{event:?}");
                        assert_eq!(event.corr_id().task(), None, "parent must remain top-level");
                        parent_resumed |= matches!(event.kind(), EventKind::StreamChunk { text } if text == "parent resumed");
                        parent_tool |= matches!(event.kind(), EventKind::ToolResult { .. });
                        parent_complete |= matches!(event.kind(), EventKind::TurnComplete { .. });
                    }
                }
                assert!(parent_resumed, "resumed parent must retain task_kind None");
                assert!(parent_tool, "parent Task result must retain task_kind None");
                assert!(
                    parent_complete,
                    "parent completion must retain task_kind None"
                );
                assert!(child_stream, "child must emit attributed StreamChunk");
                assert!(child_tool, "child must emit attributed tool results");
                let child_chain = child_chain.expect("child must emit StreamChunk");
                assert!(
                    !child_chunk_ids.is_empty(),
                    "child Bash must emit output chunks"
                );
                for id in child_chunk_ids {
                    assert_eq!(id, format!("{child_chain}.child-output"));
                }
            }
        }
    }

    #[tokio::test]
    async fn oversized_task_prompt_returns_string_without_calling_model() {
        let ctx = depth_test_ctx();
        let conversation = Box::new(crate::conversation::standard::StandardConversation::new(
            "",
            false,
            None,
            None,
            crate::config::RunLimits {
                max_prompt_bytes: 16,
                ..crate::config::RunLimits::default()
            },
        ));
        let inner = rig_core::test_utils::MockCompletionModel::from_stream_turns([vec![
            rig_core::test_utils::MockStreamEvent::text("should not run"),
        ]]);
        let model = inner.clone().erase();
        let cancel = crate::clients::cancel::CancelToken::new();
        let runner = make_task_runner(
            model,
            String::new(),
            None,
            ctx,
            5.0,
            10,
            0,
            None,
            None,
            None,
            false,
            None,
        );

        let output = runner(
            tools::TaskLaunch {
                kind: TaskKind::Scout,
                prompt: "x".repeat(10_000),
                cancel,
                raw_tool_call_id: "task-launch".into(),
                model: None,
                turn: 1,
            },
            conversation,
        )
        .await
        .unwrap();
        assert_eq!(output.status, ToolStatus::Failed);
        assert!(
            output.text.starts_with("Task error: prompt size"),
            "oversized task prompt must be rejected before reaching the model, got: {}",
            output.text,
        );
        assert!(
            inner.requests().is_empty(),
            "oversized task prompt must not reach the model"
        );
    }

    #[tokio::test]
    async fn fork_inherits_parent_history_and_parent_model() {
        use rig_core::test_utils::{MockCompletionModel, MockStreamEvent};

        let ctx = depth_test_ctx();
        let child = MockCompletionModel::from_stream_turns([vec![
            MockStreamEvent::text("fork reply"),
            MockStreamEvent::tool_call(
                "done1",
                "Done",
                serde_json::json!({"summary": "fork reply"}),
            ),
            MockStreamEvent::final_response_with_default_usage(),
        ]]);

        let factory_called = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let factory_flag = factory_called.clone();
        let factory: TaskModelFactory =
            crate::clients::agent::task_models::sync_factory(move |_spec: &str| {
                factory_flag.store(true, Ordering::SeqCst);
                Err("factory must not run for Fork".to_string())
            });
        let selector = TaskModelSelector::new(
            HashMap::from([
                (TaskModelKey::Kind(TaskKind::Scout), "openai/mini".into()),
                (TaskModelKey::Kind(TaskKind::Fork), "openai/fork".into()),
            ]),
            factory,
        )
        .expect("a configured task-models map yields a selector");

        let cancel = crate::clients::cancel::CancelToken::new();
        let runner = make_task_runner(
            child.clone().erase(),
            String::new(),
            Some(selector),
            ctx,
            5.0,
            10,
            0,
            None,
            None,
            None,
            false,
            None,
        );

        let parent_history = vec![Message::user("earlier parent turn")];
        let parent_conversation = new_blank_conversation("", false, Some(parent_history));
        let output = runner(
            tools::TaskLaunch {
                kind: TaskKind::Fork,
                prompt: "child task".into(),
                cancel,
                raw_tool_call_id: "task-launch".into(),
                model: None,
                turn: 1,
            },
            parent_conversation,
        )
        .await
        .unwrap();

        assert_eq!(output.status, ToolStatus::Succeeded);
        assert_eq!(output.text, "fork reply");
        // Fork must bypass task-models entirely, even when another kind is
        // configured with an override.
        assert!(
            !factory_called.load(Ordering::SeqCst),
            "Fork must never consult the task-models factory"
        );

        // The child's first request must carry the inherited parent turn
        // followed by the fork prompt as the next user message.
        let requests = child.requests();
        let child_history = format!("{:?}", requests[0].chat_history);
        assert!(
            child_history.contains("earlier parent turn"),
            "fork child must be seeded with parent history, got: {child_history}"
        );
        assert!(
            child_history.contains("child task"),
            "fork prompt must follow inherited history, got: {child_history}"
        );
    }

    /// A matched, non-fork override must run with the *target* model's own
    /// resolved request options — not the parent model's. This mirrors a
    /// cross-provider swap (e.g. an Anthropic parent delegating one task to
    /// `openai/gpt-4o`), where the parent's defaults would be invalid for the
    /// child provider.
    #[tokio::test]
    async fn task_override_uses_target_resolved_options() {
        let _env = crate::test_support::EnvGuard::lock();
        use rig_core::test_utils::{MockCompletionModel, MockStreamEvent};

        let ctx = depth_test_ctx();

        let task_call = |id: &str| {
            MockStreamEvent::tool_call(
                id,
                "Task",
                serde_json::json!({"kind": "Scout", "prompt": "look"}),
            )
        };
        let done_call = |id: &str, summary: &str| {
            MockStreamEvent::tool_call(id, "Done", serde_json::json!({"summary": summary}))
        };

        let parent = MockCompletionModel::from_stream_turns([
            vec![
                task_call("t1"),
                MockStreamEvent::final_response_with_default_usage(),
            ],
            vec![
                done_call("d1", "outer done"),
                MockStreamEvent::final_response_with_default_usage(),
            ],
        ]);
        // The overridden model is the one that actually answers the task.
        let child = MockCompletionModel::from_stream_turns([vec![
            MockStreamEvent::text("scout result"),
            done_call("d2", "scout result"),
            MockStreamEvent::final_response_with_default_usage(),
        ]]);

        // The parent's options must not leak through the override.
        let parent_extra = serde_json::json!({ "cache_control": { "type": "ephemeral" } });
        let target_extra = serde_json::json!({ "parallel_tool_calls": true });
        let target_extra_for_factory = target_extra.clone();
        let child_handle = child.clone();
        let factory: TaskModelFactory =
            crate::clients::agent::task_models::sync_factory(move |_spec: &str| {
                Ok(TaskModel {
                    model: child_handle.clone().erase(),
                    event_model: None,
                    backend: None,
                    temperature: Some(0.7),
                    max_tokens: Some(8192),
                    extra: Some(target_extra_for_factory.clone()),
                    preserve_reasoning: None,
                })
            });
        let selector = TaskModelSelector::new(
            HashMap::from([(
                TaskModelKey::Kind(TaskKind::Scout),
                "openai/mini".to_string(),
            )]),
            factory,
        )
        .expect("configured");

        let cancel = crate::clients::cancel::CancelToken::new();
        let runner = make_task_runner(
            parent.clone().erase(),
            String::new(),
            Some(selector),
            ctx,
            5.0,
            10,
            0,
            None,
            None,
            Some(parent_extra.clone()),
            false,
            None,
        );

        let output = runner(
            tools::TaskLaunch {
                kind: TaskKind::Scout,
                prompt: "go".into(),
                cancel,
                raw_tool_call_id: "task-launch".into(),
                model: None,
                turn: 1,
            },
            new_blank_conversation("", false, None),
        )
        .await
        .unwrap();
        assert_eq!(output.status, ToolStatus::Succeeded);

        for req in child.requests() {
            assert_eq!(
                req.temperature,
                Some(0.7),
                "nested turn must carry the target temperature, not the parent's"
            );
            assert_eq!(
                req.max_tokens,
                Some(8192),
                "nested turn must carry the target max_tokens, not the parent's"
            );
            assert_eq!(
                req.additional_params,
                Some(target_extra.clone()),
                "nested turn must carry the target passthrough, not the parent's"
            );
        }
    }

    /// Exercise selection through the Task tool installed on a mapped child,
    /// rather than calling model_for directly with a fabricated parent.
    async fn assert_recursive_task_selection(pinned_fallback: bool, grandchild_kind: TaskKind) {
        use rig_core::test_utils::{MockCompletionModel, MockStreamEvent};

        let done_turn = |id: &str, summary: &str| {
            vec![
                MockStreamEvent::text(summary),
                MockStreamEvent::tool_call(id, "Done", serde_json::json!({"summary": summary})),
                MockStreamEvent::final_response_with_default_usage(),
            ]
        };
        const MAPPED: &str = "openrouter/scout?temperature=0.7,reasoning_effort=high";
        const STAGE: &str = "openai/stage?temperature=0.2";
        let uses_stage = pinned_fallback && grandchild_kind != TaskKind::Fork;
        let mut mapped_turns = vec![vec![
            MockStreamEvent::text("mapped scout history sentinel"),
            MockStreamEvent::tool_call(
                "recursive-task",
                "Task",
                serde_json::json!({
                    "kind": grandchild_kind.to_string(),
                    "prompt": "grandchild prompt sentinel"
                }),
            ),
            MockStreamEvent::final_response_with_default_usage(),
        ]];
        if !uses_stage {
            mapped_turns.push(done_turn("grandchild-done", "grandchild result"));
        }
        mapped_turns.push(done_turn("scout-done", "scout result"));
        let mapped = MockCompletionModel::from_stream_turns(mapped_turns);
        let stage = MockCompletionModel::from_stream_turns(if uses_stage {
            vec![done_turn("stage-grandchild-done", "grandchild result")]
        } else {
            vec![]
        });
        let stage_extra = serde_json::json!({"stage_option": true});
        let mapped_extra = serde_json::json!({"mapped_option": true});
        let calls = Arc::new(std::sync::Mutex::new(Vec::<String>::new()));
        let calls_for_factory = calls.clone();
        let mapped_for_factory = mapped.clone();
        let stage_for_factory = stage.clone();
        let mapped_options = mapped_extra.clone();
        let stage_options = stage_extra.clone();
        let factory: TaskModelFactory =
            crate::clients::agent::task_models::sync_factory(move |spec: &str| {
                calls_for_factory.lock().unwrap().push(spec.to_owned());
                match spec {
                    "configured/scout-alias" => Ok(TaskModel {
                        model: mapped_for_factory.clone().erase(),
                        event_model: Some(format!("model://{MAPPED}")),
                        backend: None,
                        temperature: Some(0.7),
                        max_tokens: Some(8192),
                        extra: Some(mapped_options.clone()),
                        preserve_reasoning: None,
                    }),
                    STAGE => Ok(TaskModel {
                        model: stage_for_factory.clone().erase(),
                        event_model: Some(format!("model://{STAGE}")),
                        backend: None,
                        temperature: Some(0.2),
                        max_tokens: Some(2048),
                        extra: Some(stage_options.clone()),
                        preserve_reasoning: None,
                    }),
                    other => panic!("unexpected model resolution: {other}"),
                }
            });
        let selector = TaskModelSelector::from_overrides(
            HashMap::from([(
                TaskModelKey::Kind(TaskKind::Scout),
                "configured/scout-alias".into(),
            )]),
            factory,
        );
        let selector = if pinned_fallback {
            selector.with_fallback_spec(STAGE)
        } else {
            selector
        };
        assert!(calls.lock().unwrap().is_empty(), "selection must be lazy");
        crate::events::init_bus();
        let run = format!("test.task-recursive.{pinned_fallback}.{grandchild_kind}");
        let mut ctx = depth_test_ctx();
        ctx.event_payload_id = "recursive-task-payload".into();
        ctx.route.context.model = Some(format!("model://{STAGE}"));
        ctx.route.corr_id = CorrId::new()
            .with_run(&run)
            .with_stage_run_id("recursive-execution")
            .with_stage("nested-agent");
        let corr_id = ctx.route.corr_id.clone();
        let (_sub, mut rx) = crate::events::init_bus()
            .subscribe(SubscriberRegistration::lossless(corr_id.clone()))
            .unwrap();
        let runner = make_task_runner(
            stage.clone().erase(),
            String::new(),
            Some(selector),
            ctx,
            5.0,
            10,
            0,
            Some(0.2),
            Some(2048),
            Some(stage_extra.clone()),
            false,
            None,
        );
        let output = runner(
            tools::TaskLaunch {
                kind: TaskKind::Scout,
                prompt: "mapped scout prompt sentinel".into(),
                cancel: crate::clients::cancel::CancelToken::new(),
                raw_tool_call_id: "outer-task-id".into(),
                model: None,
                turn: 1,
            },
            new_blank_conversation("", false, None),
        )
        .await
        .unwrap();
        assert_eq!(output.status, ToolStatus::Succeeded);
        assert_eq!(output.text, "scout result");
        let mut chains = HashSet::new();
        let mut nested_launches = HashSet::new();
        let mut nested_text_chains = HashSet::new();
        let mut result_ids = HashSet::new();
        while let Ok(event) = rx.try_recv() {
            let task_id = event.corr_id().task().expect("nested task id");
            let segment_count = task_id
                .split(gremlins_magic_bus::HIERARCHY_SEPARATOR)
                .count();
            let nested = segment_count > 2;
            let launch = if nested {
                "recursive-task"
            } else {
                "outer-task-id"
            };
            assert_eq!(
                event.corr_id(),
                &corr_id.clone().with_task(task_id).with_launch(launch)
            );
            let expected_kind = if nested {
                grandchild_kind
            } else {
                TaskKind::Scout
            };
            assert_eq!(event.context().task_kind, Some(expected_kind.to_string()));
            let expected_model = if nested && uses_stage { STAGE } else { MAPPED };
            assert_eq!(
                event.context().model.as_deref(),
                Some(format!("model://{expected_model}").as_str()),
                "event identity must follow actual selection, including nested Fork"
            );
            if nested {
                nested_launches.insert(launch.to_owned());
            }
            let chain = task_id.to_owned();
            match event.into_kind() {
                crate::events::EventKind::StreamChunk { text }
                | crate::events::EventKind::ReasoningChunk { text }
                | crate::events::EventKind::TurnComplete { text, .. } => {
                    if nested && text.contains("grandchild result") {
                        nested_text_chains.insert(chain.clone());
                    }
                    chains.insert(chain);
                }
                crate::events::EventKind::ToolResult { id, .. } => {
                    result_ids.insert(id);
                }
                _ => {}
            }
        }
        assert_eq!(chains.len(), 2, "both levels must emit progress");
        let parent_chain = chains
            .iter()
            .find(|id| id.split(gremlins_magic_bus::HIERARCHY_SEPARATOR).count() == 2)
            .unwrap();
        let child_chain = chains
            .iter()
            .find(|id| id.split(gremlins_magic_bus::HIERARCHY_SEPARATOR).count() == 4)
            .unwrap();
        assert!(child_chain.starts_with(&format!("{parent_chain}.")));
        assert_eq!(
            nested_text_chains,
            HashSet::from([child_chain.clone()]),
            "grandchild text must reach the originating stage/execution with its task chain intact"
        );
        assert_eq!(
            nested_launches,
            HashSet::from(["recursive-task".to_owned()])
        );
        assert!(!nested_launches.contains(&format!("{parent_chain}.recursive-task")));
        assert!(result_ids.contains(&format!("{parent_chain}.recursive-task")));
        let expected_calls = if uses_stage {
            vec!["configured/scout-alias", STAGE]
        } else {
            vec!["configured/scout-alias"]
        };
        assert_eq!(*calls.lock().unwrap(), expected_calls);
        let mapped_requests = mapped.requests();
        let stage_requests = stage.requests();
        assert_eq!(mapped_requests.len(), if uses_stage { 2 } else { 3 });
        assert_eq!(stage_requests.len(), usize::from(uses_stage));
        let resumed_history = format!("{:?}", mapped_requests.last().unwrap().chat_history);
        assert!(
            resumed_history.contains("grandchild result"),
            "grandchild result must reach the resumed Scout: {resumed_history}"
        );
        for req in &mapped_requests {
            assert_eq!(req.temperature, Some(0.7));
            assert_eq!(req.max_tokens, Some(8192));
            assert_eq!(req.additional_params, Some(mapped_extra.clone()));
        }
        for req in &stage_requests {
            assert_eq!(req.temperature, Some(0.2));
            assert_eq!(req.max_tokens, Some(2048));
            assert_eq!(req.additional_params, Some(stage_extra.clone()));
        }
        let grandchild_request = if uses_stage {
            &stage_requests[0]
        } else {
            &mapped_requests[1]
        };
        let history = format!("{:?}", grandchild_request.chat_history);
        assert!(history.contains("grandchild prompt sentinel"), "{history}");
        if grandchild_kind == TaskKind::Fork {
            assert!(
                history.contains("mapped scout prompt sentinel"),
                "{history}"
            );
            // The active Task turn is not committed yet; Fork inherits the
            // preceding conversation, including the mapped child's prompt.
        } else {
            assert!(
                !history.contains("mapped scout history sentinel"),
                "{history}"
            );
        }
    }

    #[tokio::test]
    async fn recursive_unmapped_task_inherits_mapped_parent_model_and_options() {
        assert_recursive_task_selection(false, TaskKind::Implement).await;
    }

    #[tokio::test]
    async fn recursive_unmapped_task_uses_pinned_stage_fallback_model_and_options() {
        assert_recursive_task_selection(true, TaskKind::Implement).await;
    }

    #[tokio::test]
    async fn recursive_fork_bypasses_pinned_fallback_and_inherits_mapped_history() {
        assert_recursive_task_selection(true, TaskKind::Fork).await;
    }

    /// When the factory fails to resolve a matched spec, the task must return
    /// a `Task error: …` string rather than quietly falling back to the parent
    /// model. The parent model is not invoked for that task.
    #[tokio::test]
    async fn task_build_failure_surfaces_as_task_error_without_invoking_parent() {
        use rig_core::test_utils::{MockCompletionModel, MockStreamEvent};

        let ctx = depth_test_ctx();
        let parent = MockCompletionModel::from_stream_turns([vec![
            MockStreamEvent::text("parent must not run"),
            MockStreamEvent::final_response_with_default_usage(),
        ]]);

        let factory: TaskModelFactory =
            crate::clients::agent::task_models::sync_factory(|_spec: &str| {
                Err("backend build failed: missing credential".to_string())
            });
        let selector = TaskModelSelector::new(
            HashMap::from([(
                TaskModelKey::Kind(TaskKind::Scout),
                "openai/mini".to_string(),
            )]),
            factory,
        )
        .expect("configured");

        let cancel = crate::clients::cancel::CancelToken::new();
        let runner = make_task_runner(
            parent.clone().erase(),
            String::new(),
            Some(selector),
            ctx,
            5.0,
            10,
            0,
            None,
            None,
            None,
            false,
            None,
        );

        let output = runner(
            tools::TaskLaunch {
                kind: TaskKind::Scout,
                prompt: "go".into(),
                cancel,
                raw_tool_call_id: "task-launch".into(),
                model: None,
                turn: 1,
            },
            new_blank_conversation("", false, None),
        )
        .await
        .unwrap();
        assert_eq!(output.status, ToolStatus::Failed);
        assert!(
            output.text.starts_with("Task error: backend build failed"),
            "backend build failure must surface as a Task error string, got: {}",
            output.text
        );
        assert!(
            output.text.contains("missing credential"),
            "the reason must be included in the Task error, got: {}",
            output.text
        );
        assert!(
            parent.requests().is_empty(),
            "a failed task-models resolution must not invoke the parent model"
        );
    }

    #[tokio::test]
    async fn make_task_runner_cancels_pending_model_selection() {
        use crate::clients::cancel::CancelToken;
        use std::time::Duration;
        use tokio::sync::Notify;

        let entered = Arc::new(Notify::new());
        let factory_entered = entered.clone();
        let factory: TaskModelFactory = Arc::new(move |_spec: &str| {
            let entered = factory_entered.clone();
            Box::pin(async move {
                entered.notify_one();
                std::future::pending().await
            })
        });
        let selector = TaskModelSelector::new(
            HashMap::from([(TaskModelKey::Kind(TaskKind::Scout), "openai/mini".into())]),
            factory,
        );
        let runner = make_task_runner(
            gm_mock_task().model,
            String::new(),
            selector,
            depth_test_ctx(),
            5.0,
            10,
            0,
            None,
            None,
            None,
            false,
            None,
        );
        let cancel = CancelToken::new();
        let mut launch = runner(
            tools::TaskLaunch {
                kind: TaskKind::Scout,
                prompt: "go".into(),
                cancel: cancel.clone(),
                raw_tool_call_id: "task-launch".into(),
                model: None,
                turn: 1,
            },
            new_blank_conversation("", false, None),
        );
        assert!(futures::poll!(launch.as_mut()).is_pending());
        tokio::time::timeout(Duration::from_secs(5), entered.notified())
            .await
            .expect("task must enter model selection");

        cancel.cancel();
        let output = tokio::time::timeout(Duration::from_secs(5), launch)
            .await
            .expect("cancellation must not wait for model selection")
            .unwrap();
        assert_eq!(output.status, ToolStatus::Failed);
        assert_eq!(output.text, "Task error: cancelled");
    }

    #[tokio::test]
    async fn make_task_runner_rejects_at_max_depth() {
        let ctx = depth_test_ctx();
        let model = rig_core::test_utils::MockCompletionModel::from_turns([]).erase();
        let cancel = crate::clients::cancel::CancelToken::new();
        let runner = make_task_runner_at_depth(
            model,
            String::new(),
            None,
            ctx,
            0.2,
            10,
            MAX_DEPTH,
            String::new(),
            0,
            None,
            None,
            None,
            false,
            None,
        );

        let blocked = runner(
            tools::TaskLaunch {
                kind: TaskKind::Scout,
                prompt: "too deep".into(),
                cancel,
                raw_tool_call_id: "task-launch".into(),
                model: None,
                turn: 1,
            },
            new_blank_conversation("", false, None),
        )
        .await
        .unwrap();
        assert_eq!(blocked.status, ToolStatus::Failed);
        assert!(
            blocked.text.contains("max depth (3) exceeded"),
            "call at MAX_DEPTH should be rejected, got: {}",
            blocked.text
        );
    }

    /// Retry a transient nested-loop failure; a 429 on the first attempt
    /// must back off and try again, yielding the successful text.
    #[tokio::test(start_paused = true)]
    async fn make_task_runner_retries_transient_errors() {
        let _env = crate::test_support::EnvGuard::lock();
        use rig_core::test_utils::{MockCompletionModel, MockStreamEvent};

        let ctx = depth_test_ctx();
        let model = MockCompletionModel::from_stream_turns([
            vec![MockStreamEvent::error("http://429: slow down")],
            vec![
                MockStreamEvent::text("recovered"),
                MockStreamEvent::final_response_with_default_usage(),
            ],
        ])
        .erase();
        let cancel = crate::clients::cancel::CancelToken::new();
        let runner = make_task_runner(
            model,
            String::new(),
            None,
            ctx,
            5.0,
            10,
            0,
            None,
            None,
            None,
            false,
            None,
        );

        let handle = tokio::spawn(runner(
            tools::TaskLaunch {
                kind: TaskKind::Scout,
                prompt: "transient".into(),
                cancel,
                raw_tool_call_id: "task-launch".into(),
                model: None,
                turn: 1,
            },
            new_blank_conversation("", false, None),
        ));
        tokio::time::advance(std::time::Duration::from_secs(60)).await;
        let output = handle.await.unwrap().unwrap();
        assert_eq!(output.status, ToolStatus::Succeeded);
        assert_eq!(output.text, "recovered");
    }

    /// When every attempt fails retryably, the Task still returns a string
    /// result (not an unwinding error) so the parent sees `Task error: …`.
    ///
    /// The inner agent loop retries 429s at the turn boundary (five slots in
    /// the default `turn-retry` schedule). After exhaustion the inner loop
    /// returns `RetryExhausted`, which is not retried again by the backend
    /// wrapper. Total: 6 requests (initial + 5 turn-level retries).
    #[tokio::test(start_paused = true)]
    async fn make_task_runner_exhausts_retries_as_string() {
        use rig_core::test_utils::{MockCompletionModel, MockStreamEvent};

        let ctx = depth_test_ctx();
        let model = MockCompletionModel::from_stream_turns([
            vec![MockStreamEvent::error("http://429: slow down")],
            vec![MockStreamEvent::error("http://429: slow down")],
        ]);
        let cancel = crate::clients::cancel::CancelToken::new();
        let runner = make_task_runner(
            model.clone().erase(),
            String::new(),
            None,
            ctx,
            5.0,
            10,
            0,
            None,
            None,
            None,
            false,
            None,
        );

        let handle = tokio::spawn(runner(
            tools::TaskLaunch {
                kind: TaskKind::Scout,
                prompt: "exhaust".into(),
                cancel,
                raw_tool_call_id: "task-launch".into(),
                model: None,
                turn: 1,
            },
            new_blank_conversation("", false, None),
        ));
        tokio::time::advance(std::time::Duration::from_secs(200)).await;
        let output = handle.await.unwrap().unwrap();
        assert_eq!(output.status, ToolStatus::Failed);
        // Inner loop: 5 turn-level retries (6 attempts) before giving up.
        assert_eq!(
            model.requests().len(),
            6,
            "turn-level retries exhaust after five backoff slots"
        );
    }

    #[tokio::test]
    async fn scripted_sibling_launch_cancellation_is_isolated_and_root_cancels_both() {
        use super::super::scripted::{finished_turn, Scripted, Step};
        use crate::clients::cancel::CancelToken;
        use crate::events::{EventKind, TaskOutcome};
        use std::time::Duration;
        use tokio::sync::Notify;

        for cancel_root in [false, true] {
            let root = CancelToken::new();
            let tokens = [root.child_token(), root.child_token()];
            let started = [Arc::new(Notify::new()), Arc::new(Notify::new())];
            let release = [Arc::new(Notify::new()), Arc::new(Notify::new())];
            let model = Scripted::steps((0..2).map(|i| {
                vec![
                    Step::Wait {
                        started: started[i].clone(),
                        release: release[i].clone(),
                    },
                    Step::Events(finished_turn("done", "sibling answer")),
                ]
            }));
            let run = uuid::Uuid::new_v4().to_string();
            let (_subscription, mut events) = crate::events::subscribe_run(&run);
            let mut ctx = depth_test_ctx();
            ctx.route.corr_id = CorrId::new().with_run(&run);
            let runner = make_task_runner(
                model.clone().erase("siblings"),
                String::new(),
                None,
                ctx,
                5.0,
                2,
                0,
                None,
                None,
                None,
                false,
                None,
            );
            let launch = |i: usize| {
                runner(
                    tools::TaskLaunch {
                        kind: TaskKind::Scout,
                        prompt: "work".into(),
                        model: None,
                        raw_tool_call_id: format!("sibling-{i}"),
                        turn: 1,
                        cancel: tokens[i].clone(),
                    },
                    new_blank_conversation("", false, None),
                )
            };
            let mut first = launch(0);
            let mut second = launch(1);
            assert!(futures::poll!(first.as_mut()).is_pending());
            assert!(futures::poll!(second.as_mut()).is_pending());
            for signal in &started {
                tokio::time::timeout(Duration::from_secs(5), signal.notified())
                    .await
                    .expect("sibling must reach its scripted wait");
            }
            assert_eq!(model.requests().len(), 2);
            if cancel_root {
                root.cancel();
            } else {
                tokens[0].cancel();
                assert!(futures::poll!(second.as_mut()).is_pending());
                release[1].notify_one();
            }
            let first = tokio::time::timeout(Duration::from_secs(5), first)
                .await
                .unwrap()
                .unwrap();
            let second = tokio::time::timeout(Duration::from_secs(5), second)
                .await
                .unwrap()
                .unwrap();
            assert_eq!(first.status, ToolStatus::Failed);
            assert_eq!(
                second.status,
                if cancel_root {
                    ToolStatus::Failed
                } else {
                    ToolStatus::Succeeded
                }
            );
            if !cancel_root {
                assert_eq!(second.text, "sibling answer");
            }
            let terminals: Vec<_> = crate::test_support::drain_events(&mut events)
                .into_iter()
                .filter_map(|event| match event.kind() {
                    EventKind::TaskFinished { outcome } => {
                        Some((event.corr_id().launch().unwrap().to_owned(), *outcome))
                    }
                    _ => None,
                })
                .collect();
            assert_eq!(terminals.len(), 2, "one terminal event per sibling");
            let terminals: HashMap<_, _> = terminals.into_iter().collect();
            assert_eq!(terminals.len(), 2, "distinct sibling launch identities");
            assert_eq!(terminals["sibling-0"], TaskOutcome::Cancelled);
            assert_eq!(
                terminals["sibling-1"],
                if cancel_root {
                    TaskOutcome::Cancelled
                } else {
                    TaskOutcome::Succeeded
                }
            );
        }
    }

    /// A transport whose frames never resolve — the stream hangs forever.
    #[derive(Clone)]
    struct PendingTransport;

    impl rig_core::driver::Transport<rig_core::test_utils::MockScript> for PendingTransport {
        fn send(
            &self,
            _request: rig_core::completion::CompletionRequest,
            _exchange: rig_core::driver::Exchange,
        ) -> rig_core::driver::Opening<rig_core::test_utils::MockFrame> {
            rig_core::driver::Opening::ready(rig_core::driver::Opened::new(
                futures::stream::pending(),
            ))
        }
    }

    /// Concurrent siblings share one depth level: N calls from the same parent
    /// must not exhaust the recursion bound between them.
    #[tokio::test(start_paused = true)]
    async fn make_task_runner_concurrent_siblings_do_not_exhaust_depth() {
        let ctx = depth_test_ctx();
        let model = rig_core::driver::Model::new(
            rig_core::test_utils::MockScript::default(),
            PendingTransport,
        )
        .erase();
        let cancel = crate::clients::cancel::CancelToken::new();
        let runner = make_task_runner(
            model,
            String::new(),
            None,
            ctx,
            0.2,
            10,
            0,
            None,
            None,
            None,
            false,
            None,
        );

        // Ten concurrent siblings at depth 0 — none should be rejected as
        // "max depth" even though they overlap in time.
        let handles: Vec<_> = (0..10)
            .map(|i| {
                tokio::spawn(runner.clone()(
                    tools::TaskLaunch {
                        kind: TaskKind::Scout,
                        prompt: format!("call {i}"),
                        cancel: cancel.clone(),
                        raw_tool_call_id: format!("task-launch-{i}"),
                        model: None,
                        turn: 1,
                    },
                    new_blank_conversation("", false, None),
                ))
            })
            .collect();
        for h in handles {
            let out = h.await.unwrap().unwrap();
            assert!(
                !out.text.contains("max depth"),
                "sibling at depth 0 must not hit the recursion guard, got: {}",
                out.text
            );
        }
    }

    /// Lineage lives in log event correlation ids, not text prefixes.
    mod capture {
        use super::*;
        use crate::events::{EventKind, ReceiverHalf, Subscriber};

        /// Base for isolated test run routes.
        const TEST_BASE: &str = "[task-test]";

        fn task_ids(lines: &[(String, String)]) -> Vec<String> {
            lines
                .iter()
                .filter(|(_, line)| line.contains("task: begin"))
                .map(|(id, line)| {
                    assert!(line.starts_with("task: begin"), "{line:?}");
                    assert!(!id.is_empty());
                    id.clone()
                })
                .collect()
        }

        fn block_on(fut: impl std::future::Future) {
            tokio::runtime::Builder::new_current_thread()
                .enable_time()
                .build()
                .unwrap()
                .block_on(fut);
        }

        fn turn_text(text: &str) -> Vec<rig_core::test_utils::MockStreamEvent> {
            vec![
                rig_core::test_utils::MockStreamEvent::text(text),
                rig_core::test_utils::MockStreamEvent::final_response_with_default_usage(),
            ]
        }

        /// Per-test unique run route isolates captured bus log lines.
        fn unique_prefix() -> String {
            static SEQ: AtomicU64 = AtomicU64::new(0);
            format!("{TEST_BASE}{}", SEQ.fetch_add(1, Ordering::Relaxed))
        }

        fn runner_with_turns(
            turns: Vec<Vec<rig_core::test_utils::MockStreamEvent>>,
        ) -> (
            tools::TaskFn,
            Subscriber<EventKind>,
            ReceiverHalf<EventKind>,
        ) {
            let mut ctx = depth_test_ctx();
            let prefix = unique_prefix();
            ctx.event_payload_id = prefix.clone();
            ctx.route.corr_id = CorrId::new().with_run(&prefix);
            let (subscription, log_rx) = crate::events::subscribe_run(&prefix);
            let runner = make_task_runner(
                rig_core::test_utils::MockCompletionModel::from_stream_turns(turns).erase(),
                String::new(),
                None,
                ctx,
                5.0,
                10,
                0,
                None,
                None,
                None,
                false,
                None,
            );
            (runner, subscription, log_rx)
        }

        /// Drain the captured `LogLine` bus events into a Vec.
        fn drain_log(rx: &mut ReceiverHalf<EventKind>) -> Vec<(String, String)> {
            let mut lines = Vec::new();
            while let Ok(dispatch) = rx.try_recv() {
                if let EventKind::LogLine { line, .. } = dispatch.kind() {
                    lines.push((
                        dispatch.corr_id().task().expect("task log id").to_owned(),
                        line.clone(),
                    ));
                }
            }
            lines
        }

        /// Two invocations of the same runner are siblings: distinct ids, no
        /// shared parent segment.
        #[test]
        fn sibling_invocations_get_distinct_segments() {
            let (runner, _guard, mut log_rx) =
                runner_with_turns(vec![turn_text("a"), turn_text("b")]);
            block_on(async {
                runner(
                    tools::TaskLaunch {
                        kind: TaskKind::Scout,
                        prompt: "one".into(),
                        cancel: crate::clients::cancel::CancelToken::new(),
                        raw_tool_call_id: "task-launch-one".into(),
                        model: None,
                        turn: 7,
                    },
                    new_blank_conversation("", false, None),
                )
                .await
                .unwrap();
                runner(
                    tools::TaskLaunch {
                        kind: TaskKind::Scout,
                        prompt: "two".into(),
                        cancel: crate::clients::cancel::CancelToken::new(),
                        raw_tool_call_id: "task-launch-two".into(),
                        model: None,
                        turn: 8,
                    },
                    new_blank_conversation("", false, None),
                )
                .await
                .unwrap();
            });
            let lines = drain_log(&mut log_rx);
            let segments = task_ids(&lines);
            assert_eq!(segments.len(), 2, "got {segments:?} from {lines:?}");
            assert_ne!(segments[0], segments[1], "siblings must not share an id");
            assert!(segments[0].starts_with("7."));
            assert!(segments[1].starts_with("8."));
        }
    }

    /// Nested task output remains on the shared event bus.
    mod live_events {
        use super::*;
        use crate::clients::agent::agent_loop::run_agent_loop_nested;
        use rig_core::test_utils::{MockCompletionModel, MockStreamEvent};
        use std::sync::Arc;
        use std::time::Duration;

        fn task_ctx(dir: std::path::PathBuf) -> AgentLoopRuntime {
            AgentLoopRuntime {
                command_context: tools::CommandContext {
                    cwd: Some(dir.clone()),
                    ..test_tool_ctx().command_context
                },
                sandbox: tools::SandboxMode::Roots(vec![dir]),
                route: EventRoute::new(
                    CorrId::new().with_run("task-test"),
                    EventContext::default(),
                ),
                ..test_tool_ctx()
            }
        }

        /// Build a model that produces a Read tool call (non-Done) in one
        /// turn so the nested loop exercises the code path that writes
        /// tool_use + tool_result events. Done is produced in a second turn.
        fn read_then_done_model(path: &str, summary: &str) -> MockCompletionModel {
            let path_owned = path.to_string();
            let summary_owned = summary.to_string();
            MockCompletionModel::from_stream_turns([
                vec![
                    MockStreamEvent::tool_call(
                        "c1",
                        "Read",
                        serde_json::json!({"file_path": path_owned}),
                    ),
                    MockStreamEvent::final_response_with_default_usage(),
                ],
                vec![
                    MockStreamEvent::text(summary_owned.clone()),
                    MockStreamEvent::tool_call(
                        "done1",
                        "Done",
                        serde_json::json!({"summary": summary_owned}),
                    ),
                    MockStreamEvent::final_response_with_default_usage(),
                ],
            ])
        }

        /// Child tool results reach the live event consumer exactly once.
        #[tokio::test]
        async fn child_tool_results_reach_live_events_once() {
            crate::events::init_bus();
            let _env = crate::test_support::EnvGuard::lock();
            let dir = tempfile::tempdir().unwrap();
            let run_id = "task_live_event_test";

            let mut ctx = task_ctx(dir.path().to_path_buf());
            ctx.event_payload_id = run_id.to_string();
            ctx.route.corr_id = CorrId::new().with_run(run_id);

            let collected = Arc::new(std::sync::Mutex::new(Vec::<crate::events::EventKind>::new()));
            let sink = collected.clone();
            let (_sub, mut bus_rx) = crate::events::subscribe_run(run_id);
            let drain = tokio::spawn(async move {
                loop {
                    match bus_rx.recv().await {
                        Recv::Event(e) => {
                            sink.lock().unwrap().push(e.into_kind());
                        }
                        Recv::Closed => break,
                        Recv::Lagged(_) => continue,
                    }
                }
            });

            // Use a model that makes a Read call, so we get ToolResult events.
            let model = read_then_done_model("a.txt", "finished").erase();

            let result = run_agent_loop_nested(
                model,
                "",
                "task",
                Some("system".to_string()),
                &ctx,
                &crate::clients::cancel::CancelToken::new(),
                "task-prefix",
                5.0,
                10,
                0,
                None,
                None,
                None,
                false,
                new_blank_conversation("", false, None),
                None,
                false,
            )
            .await;
            result.expect("nested loop must succeed");

            let _ = tokio::time::timeout(Duration::from_secs(2), drain).await;

            let events = collected.lock().unwrap().clone();

            // There must be at least one ToolResult for the Read call.
            let tool_results: Vec<_> = events
                .iter()
                .filter(|e| matches!(e, crate::events::EventKind::ToolResult { .. }))
                .collect();
            assert!(
                !tool_results.is_empty(),
                "child tool results must be delivered via live events"
            );

            // Each tool result id must appear exactly once.
            let mut id_counts: std::collections::HashMap<String, usize> =
                std::collections::HashMap::new();
            for e in &events {
                if let crate::events::EventKind::ToolResult { id, .. } = e {
                    *id_counts.entry(id.clone()).or_insert(0) += 1;
                }
            }
            for (id, count) in &id_counts {
                assert_eq!(
                    *count, 1,
                    "ToolResult id {id} must appear exactly once in live events, got {count}"
                );
            }
        }
    }
}
