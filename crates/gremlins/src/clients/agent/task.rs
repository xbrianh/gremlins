use std::sync::Arc;

use crate::clients::path_context::PathContext;
use crate::clients::tools::{self, AgentLoopRuntime};
use crate::events::EventContext;
use crate::task_kind::TaskKind;
use rig_core::driver::DynModel;
use rig_core::operation::Completion;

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
    // The parent's prompt-specific path cache must not short-circuit child discovery.
    ctx.path_context = PathContext::default();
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
/// The returned closure captures the model, tool filter, cancel token,
/// and the original `AgentLoopRuntime` — everything needed to run
/// a nested agent loop. Structured event context carries task and model identity.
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
    task_model_selector: Option<TaskModelSelector>,
    tool_filter: Option<Vec<String>>,
    cancel: Arc<crate::clients::cancel::CancelToken>,
    ctx: AgentLoopRuntime,
    idle_timeout: f64,
    max_turns: usize,
    completion_nudge_budget: usize,
    temperature: Option<f64>,
    max_tokens: Option<u64>,
    extra: Option<serde_json::Value>,
    preserve_reasoning_in_history: bool,
) -> tools::TaskFn {
    make_task_runner_at_depth(
        model,
        task_model_selector,
        tool_filter,
        cancel,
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
    )
}

#[allow(clippy::too_many_arguments)]
fn make_task_runner_at_depth(
    model: DynModel<Completion>,
    task_model_selector: Option<TaskModelSelector>,
    tool_filter: Option<Vec<String>>,
    cancel: Arc<crate::clients::cancel::CancelToken>,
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
) -> tools::TaskFn {
    Arc::new(
        move |launch: tools::TaskLaunch,
              parent_conversation: Box<dyn crate::clients::conversation::Conversation>| {
            let tools::TaskLaunch {
                kind,
                prompt: task,
                raw_tool_call_id,
                turn,
                ..
            } = launch;
            let model = model.clone();
            let task_model_selector = task_model_selector.clone();
            let tool_filter = tool_filter.clone();
            let cancel = cancel.clone();
            let child_ctx = ctx.clone();
            let parent_task_id = parent_task_id.clone();
            let extra = extra.clone();

            let task_cwd = ctx.cwd.clone();

            Box::pin(async move {
                if depth >= MAX_DEPTH {
                    return tools::ToolOutcome::text(format!(
                        "Error: task max depth ({MAX_DEPTH}) exceeded"
                    ));
                }

                // A selector, when configured, may swap in a different model
                // based on this task's own `kind`; otherwise the parent's
                // stands. Fork always inherits the parent model directly and
                // never consults the task-models lookup.
                let parent_selection = TaskModel {
                    model: model.clone(),
                    backend: None,
                    temperature,
                    max_tokens,
                    extra: extra.clone(),
                    preserve_reasoning: None,
                };
                let selection = if kind == TaskKind::Fork {
                    Ok((parent_selection.clone(), None))
                } else {
                    match &task_model_selector {
                        Some(selector) => selector.model_for(kind, &parent_selection).await.map(
                            |(mut selected, spec)| {
                                if selected.preserve_reasoning.is_none() {
                                    selected.preserve_reasoning =
                                        Some(preserve_reasoning_in_history);
                                }
                                (selected, spec)
                            },
                        ),
                        None => Ok((parent_selection.clone(), None)),
                    }
                };
                let (selected, selected_spec) = match selection {
                    Ok(selection) => selection,
                    Err(reason) => {
                        return tools::ToolOutcome::text(format!("Task error: {reason}"));
                    }
                };
                let selected_model = selected.model.clone();
                let selected_temperature = selected.temperature;
                let selected_max_tokens = selected.max_tokens;
                let selected_extra = selected.extra.clone();
                let child_preserve_reasoning = selected
                    .preserve_reasoning
                    .unwrap_or(preserve_reasoning_in_history);
                let task_id = child_task_id(&parent_task_id, turn);
                let mut child_ctx = child_runtime(
                    child_ctx,
                    &task_id,
                    &raw_tool_call_id,
                    kind,
                    selected_model.id(),
                );

                // Inject a child runner one level deeper so a nested task can
                // recurse again, bounded by MAX_DEPTH along this call chain.
                child_ctx.task_fn = Some(make_task_runner_at_depth(
                    selected_model.clone(),
                    task_model_selector.clone(),
                    tool_filter.clone(),
                    cancel.clone(),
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
                    &task,
                    system_prompt.clone(),
                    &child_ctx,
                    &cancel,
                    tool_filter.as_deref(),
                    &task_id,
                    idle_timeout,
                    max_turns,
                    completion_nudge_budget,
                    selected_temperature,
                    selected_max_tokens,
                    selected_extra.clone(),
                    child_preserve_reasoning,
                    prepopulated_conversation,
                )
                .await;

                match result {
                    Ok(completed) => {
                        let out = completed.text_result.unwrap_or_default();
                        log::info!(
                            "task complete: kind={kind} prompt_len={p_len} prompt_preview={p_preview:?} output_len={o_len} output_preview={o_preview:?} has_done_header={has_done} has_md_header={has_md}",
                            p_len = task.len(),
                            p_preview = tools::preview_str(&task, 120),
                            o_len = out.len(),
                            o_preview = tools::preview_str(&out, 300),
                            has_done = out.starts_with("Done."),
                            has_md = out.starts_with("# "),
                        );
                        // A Scout/Implement child's Read/Grep evidence rides
                        // the Task tool result, so the parent keeps the proof
                        // after the child loop is gone. Fork children already
                        // inherited the parent transcript — no need to repeat it.
                        let output = if kind == TaskKind::Fork {
                            out
                        } else {
                            let evidence = completed
                                .conversation
                                .as_ref()
                                .map(|conv| conv.tool_evidence())
                                .unwrap_or_default();
                            if evidence.is_empty() {
                                out
                            } else {
                                format!("{out}\n\n{evidence}")
                            }
                        };
                        tools::ToolOutcome::text(output)
                    }
                    Err(e) => tools::ToolOutcome::text(format!("Task error: {e}")),
                }
            })
        },
    )
}

#[cfg(test)]
mod tests {
    use super::super::agent_loop::test_tool_ctx;
    use super::*;
    use crate::clients::conversation::ConversationStub;
    use crate::events::{CorrId, EventRoute, Recv, SubscriberRegistration};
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
            backend: None,
            temperature: None,
            max_tokens: None,
            extra: None,
            preserve_reasoning: None,
        }
    }

    #[test]
    fn child_runtime_resets_paths_and_preserves_parent_route() {
        let tmp = tempfile::tempdir().unwrap();
        std::fs::write(tmp.path().join("parent.rs"), "fn parent() {}\n").unwrap();
        let mut parent = depth_test_ctx();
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
            .with_attempt(7)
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
        assert_eq!(child.cwd, parent.cwd);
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

    fn parse_task_id(task_id: &str) -> Vec<(usize, &str)> {
        super::super::task_id::parse_task_id(task_id).expect("valid task id")
    }

    #[test]
    fn task_model_overrides_match_by_kind() {
        let overrides = TaskModelOverrides {
            by_kind: HashMap::from([(TaskKind::Scout, "openai/mini".into())]),
        };

        assert_eq!(overrides.spec_for(TaskKind::Scout), Some("openai/mini"));
        // A configurable kind without an override falls through to `None`.
        assert_eq!(overrides.spec_for(TaskKind::Implement), None);
    }

    #[tokio::test]
    async fn task_model_selector_builds_matched_model_or_defaults() {
        let target = TaskModel {
            model: rig_core::test_utils::MockCompletionModel::from_turns([]).erase(),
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
            HashMap::from([(TaskKind::Scout, "openai/mini".into())]),
            factory,
        )
        .expect("a non-empty task-models map yields a selector");

        let (selected, spec) = selector
            .model_for(TaskKind::Scout, &gm_mock_task())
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
        let (selected, spec) = selector
            .model_for(TaskKind::Implement, &gm_mock_task())
            .await
            .unwrap();
        assert_eq!(spec, None);
        assert_eq!(selected.temperature, None);
        assert_eq!(selected.max_tokens, None);
        assert_eq!(selected.extra, None);
    }

    #[tokio::test]
    async fn task_model_selector_surfaces_factory_errors() {
        let factory: TaskModelFactory =
            crate::clients::agent::task_models::sync_factory(|_spec: &str| {
                Err("backend build failed: missing credential".to_string())
            });
        let selector = TaskModelSelector::new(
            HashMap::from([(TaskKind::Scout, "openai/mini".into())]),
            factory,
        )
        .expect("a non-empty map yields a selector");

        // Spec matches but the factory fails — the error must surface.
        let err = selector
            .model_for(TaskKind::Scout, &gm_mock_task())
            .await
            .unwrap_err();
        assert!(
            err.contains("missing credential"),
            "factory error must be returned verbatim, got: {err}"
        );

        // No match still returns the default.
        let (selected, spec) = selector
            .model_for(TaskKind::Implement, &gm_mock_task())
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
            HashMap::from([(TaskKind::Scout, "openai/mini".into())]),
            factory,
        )
        .unwrap();

        selector
            .model_for(TaskKind::Implement, &gm_mock_task())
            .await
            .unwrap();
        assert_eq!(
            calls.load(Ordering::SeqCst),
            0,
            "unmatched kind skips factory"
        );

        let err = selector
            .model_for(TaskKind::Scout, &gm_mock_task())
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
            let err = selector
                .model_for(TaskKind::Implement, &gm_mock_task())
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
            &HashMap::from([(TaskKind::Scout, "openai/mini".into())]),
        )
        .expect("a non-empty task-models map yields a selector");

        // Construction alone must not resolve (and therefore not build) any
        // backend: the whole point of the factory is lazy credential access.
        assert_eq!(
            calls.load(Ordering::SeqCst),
            0,
            "selector construction must not resolve entries"
        );

        let result = selector.model_for(TaskKind::Scout, &gm_mock_task()).await;
        assert_eq!(
            calls.load(Ordering::SeqCst),
            1,
            "the matching lookup must resolve the entry exactly once"
        );
        assert!(result.is_err(), "factory error must surface");

        // A non-matching kind must not trigger another resolution.
        let (_selected, spec) = selector
            .model_for(TaskKind::Implement, &gm_mock_task())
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
            cwd: Some(dir.clone()),
            sandbox: tools::SandboxMode::Roots(vec![dir]),
            audit_lock: None,
            route: EventRoute::new(CorrId::new().with_run("task-test"), EventContext::default()),
            ..test_tool_ctx()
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

    async fn assert_task_bus_envelopes(task_kind: TaskKind, alternate_model: bool) {
        use super::super::scripted::named_mock;
        use crate::events::EventKind;
        use rig_core::test_utils::MockStreamEvent;

        crate::events::init_bus();
        let mut ctx = depth_test_ctx();
        ctx.event_payload_id = "task-runner-payload".into();
        let run = format!("test.task-runner.{task_kind}.{alternate_model}");
        ctx.route.corr_id = CorrId::new()
            .with_run(&run)
            .with_stage("agent")
            .with_attempt(7)
            .with_stage_run_id("execution-original");
        ctx.route.context = EventContext {
            model: Some("parent-model".into()),
            task_kind: Some("parent-kind".into()),
        };
        let corr_id = ctx.route.corr_id.clone();
        // Run-only subscriptions would hide progress routed to the wrong stage/execution.
        let (_sub, mut rx) = crate::events::init_bus()
            .subscribe(SubscriberRegistration::lossless(corr_id.clone()))
            .unwrap();
        std::fs::write(ctx.cwd.as_ref().unwrap().join("input.txt"), "evidence").unwrap();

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
            model: Some(model.clone().erase().id().unwrap_or("?").to_string()),
            task_kind: Some(task_kind.to_string()),
        };
        let unused_parent = named_mock("unused-parent-model", []);
        let selected = model.clone();
        let selector = alternate_model.then(|| {
            TaskModelSelector::new(
                HashMap::from([(task_kind, "alternate/model".into())]),
                crate::clients::agent::task_models::sync_factory(move |_| {
                    Ok(TaskModel {
                        model: selected.clone().erase(),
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
            selector,
            None,
            cancel,
            ctx,
            5.0,
            10,
            0,
            None,
            None,
            None,
            false,
        );

        // First invocation: depth 0 < 3, should succeed.
        let output = runner(
            tools::TaskLaunch {
                kind: task_kind,
                prompt: "first call".into(),
                raw_tool_call_id: "parent-message".into(),
                turn: 1,
            },
            Box::new(ConversationStub::new("")),
        )
        .await;
        assert!(
            !output.output.contains("max depth"),
            "depth 0 should not hit guard, got: {}",
            output.output
        );

        assert!(output.output.contains("nested reply"));
        let mut stream_chain = None;
        let mut saw_reasoning = false;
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
            assert_eq!(parse_task_id(task_id)[0].0, 1);
            assert_eq!(event.corr_id().stage_run_id(), Some("execution-original"));
            assert_eq!(event.context(), &expected_context, "{event:?}");
            let task_id = task_id.to_owned();
            match event.into_kind() {
                EventKind::StreamChunk { text } => {
                    stream_chain = Some(task_id.to_owned());
                    saw_reply |= text.contains("nested reply");
                }
                EventKind::ReasoningChunk { .. } => saw_reasoning = true,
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
        assert!(saw_reasoning, "nested tool call must emit ReasoningChunk");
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
                            "child-model"
                        } else {
                            "parent-model"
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
                        parse_task_id(task_id);
                    } else {
                        assert_eq!(event.corr_id(), &route);
                    }
                    if let EventKind::ToolOutputChunk { id, name, text, .. } = event.kind() {
                        assert_eq!(event.context(), &child_context, "{event:?}");
                        assert_eq!(name, "Bash");
                        assert!(text.contains("child chunk evidence"), "{event:?}");
                        child_chunk_ids.push(id.clone());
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
                        parent_resumed |= matches!(event.kind(), EventKind::LogLine { line, .. } if line.contains("parent resumed"));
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
        let _env = crate::test_support::EnvGuard::lock();
        crate::config::set_test_max_prompt_bytes(16);
        let ctx = depth_test_ctx();
        let inner = rig_core::test_utils::MockCompletionModel::from_stream_turns([vec![
            rig_core::test_utils::MockStreamEvent::text("should not run"),
        ]]);
        let model = inner.clone().erase();
        let cancel = crate::clients::cancel::CancelToken::new();
        let runner = make_task_runner(
            model, None, None, cancel, ctx, 5.0, 10, 0, None, None, None, false,
        );

        let output = runner(
            tools::TaskLaunch {
                kind: TaskKind::Scout,
                prompt: "x".repeat(10_000),
                raw_tool_call_id: "task-launch".into(),
                turn: 1,
            },
            Box::new(ConversationStub::new("")),
        )
        .await;
        assert!(
            output.output.starts_with("Task error: prompt size"),
            "oversized task prompt must be rejected before reaching the model, got: {}",
            output.output,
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
                (TaskKind::Scout, "openai/mini".into()),
                (TaskKind::Fork, "openai/fork".into()),
            ]),
            factory,
        )
        .expect("a configured task-models map yields a selector");

        let cancel = crate::clients::cancel::CancelToken::new();
        let runner = make_task_runner(
            child.clone().erase(),
            Some(selector),
            None,
            cancel,
            ctx,
            5.0,
            10,
            0,
            None,
            None,
            None,
            false,
        );

        let parent_history = vec![Message::user("earlier parent turn")];
        let parent_conversation = Box::new(ConversationStub::with_history("", parent_history));
        let output = runner(
            tools::TaskLaunch {
                kind: TaskKind::Fork,
                prompt: "child task".into(),
                raw_tool_call_id: "task-launch".into(),
                turn: 1,
            },
            parent_conversation,
        )
        .await;

        assert_eq!(output.output, "fork reply");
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
                    backend: None,
                    temperature: Some(0.7),
                    max_tokens: Some(8192),
                    extra: Some(target_extra_for_factory.clone()),
                    preserve_reasoning: None,
                })
            });
        let selector = TaskModelSelector::new(
            HashMap::from([(TaskKind::Scout, "openai/mini".to_string())]),
            factory,
        )
        .expect("configured");

        let cancel = crate::clients::cancel::CancelToken::new();
        let runner = make_task_runner(
            parent.clone().erase(),
            Some(selector),
            None,
            cancel,
            ctx,
            5.0,
            10,
            0,
            None,
            None,
            Some(parent_extra.clone()),
            false,
        );

        let output = runner(
            tools::TaskLaunch {
                kind: TaskKind::Scout,
                prompt: "go".into(),
                raw_tool_call_id: "task-launch".into(),
                turn: 1,
            },
            Box::new(ConversationStub::new("")),
        )
        .await;
        assert!(
            !output.output.contains("Task error"),
            "unexpected error: {}",
            output.output
        );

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
                    "mapped/scout" => Ok(TaskModel {
                        model: mapped_for_factory.clone().erase(),
                        backend: None,
                        temperature: Some(0.7),
                        max_tokens: Some(8192),
                        extra: Some(mapped_options.clone()),
                        preserve_reasoning: None,
                    }),
                    "stage/model" => Ok(TaskModel {
                        model: stage_for_factory.clone().erase(),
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
            HashMap::from([(TaskKind::Scout, "mapped/scout".into())]),
            factory,
        );
        let selector = if pinned_fallback {
            selector.with_fallback_spec("stage/model")
        } else {
            selector
        };
        assert!(calls.lock().unwrap().is_empty(), "selection must be lazy");
        crate::events::init_bus();
        let run = format!("test.task-recursive.{pinned_fallback}.{grandchild_kind}");
        let mut ctx = depth_test_ctx();
        ctx.event_payload_id = "recursive-task-payload".into();
        ctx.route.corr_id = CorrId::new()
            .with_run(&run)
            .with_stage_run_id("recursive-execution")
            .with_stage("nested-agent")
            .with_attempt(3);
        let corr_id = ctx.route.corr_id.clone();
        let (_sub, mut rx) = crate::events::init_bus()
            .subscribe(SubscriberRegistration::lossless(corr_id.clone()))
            .unwrap();
        let runner = make_task_runner(
            stage.clone().erase(),
            Some(selector),
            None,
            crate::clients::cancel::CancelToken::new(),
            ctx,
            5.0,
            10,
            0,
            Some(0.2),
            Some(2048),
            Some(stage_extra.clone()),
            false,
        );
        let output = runner(
            tools::TaskLaunch {
                kind: TaskKind::Scout,
                prompt: "mapped scout prompt sentinel".into(),
                raw_tool_call_id: "outer-task-id".into(),
                turn: 1,
            },
            Box::new(ConversationStub::new("")),
        )
        .await;
        assert_eq!(output.output, "scout result");
        let mut chains = HashSet::new();
        let mut nested_launches = HashSet::new();
        let mut nested_text_chains = HashSet::new();
        let mut result_ids = HashSet::new();
        while let Ok(event) = rx.try_recv() {
            let task_id = event.corr_id().task().expect("nested task id");
            let nested = parse_task_id(task_id).len() > 1;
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
            .find(|id| parse_task_id(id).len() == 1)
            .unwrap();
        let child_chain = chains
            .iter()
            .find(|id| parse_task_id(id).len() == 2)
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
            vec!["mapped/scout", "stage/model"]
        } else {
            vec!["mapped/scout"]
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
            HashMap::from([(TaskKind::Scout, "openai/mini".to_string())]),
            factory,
        )
        .expect("configured");

        let cancel = crate::clients::cancel::CancelToken::new();
        let runner = make_task_runner(
            parent.clone().erase(),
            Some(selector),
            None,
            cancel,
            ctx,
            5.0,
            10,
            0,
            None,
            None,
            None,
            false,
        );

        let output = runner(
            tools::TaskLaunch {
                kind: TaskKind::Scout,
                prompt: "go".into(),
                raw_tool_call_id: "task-launch".into(),
                turn: 1,
            },
            Box::new(ConversationStub::new("")),
        )
        .await;
        assert!(
            output
                .output
                .starts_with("Task error: backend build failed"),
            "backend build failure must surface as a Task error string, got: {}",
            output.output
        );
        assert!(
            output.output.contains("missing credential"),
            "the reason must be included in the Task error, got: {}",
            output.output
        );
        assert!(
            parent.requests().is_empty(),
            "a failed task-models resolution must not invoke the parent model"
        );
    }

    #[tokio::test]
    async fn make_task_runner_rejects_at_max_depth() {
        let ctx = depth_test_ctx();
        let model = rig_core::test_utils::MockCompletionModel::from_turns([]).erase();
        let cancel = crate::clients::cancel::CancelToken::new();
        let runner = make_task_runner_at_depth(
            model,
            None,
            None,
            cancel,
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
        );

        let blocked = runner(
            tools::TaskLaunch {
                kind: TaskKind::Scout,
                prompt: "too deep".into(),
                raw_tool_call_id: "task-launch".into(),
                turn: 1,
            },
            Box::new(ConversationStub::new("")),
        )
        .await;
        assert!(
            blocked.output.contains("max depth (3) exceeded"),
            "call at MAX_DEPTH should be rejected, got: {}",
            blocked.output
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
            model, None, None, cancel, ctx, 5.0, 10, 0, None, None, None, false,
        );

        let handle = tokio::spawn(runner(
            tools::TaskLaunch {
                kind: TaskKind::Scout,
                prompt: "transient".into(),
                raw_tool_call_id: "task-launch".into(),
                turn: 1,
            },
            Box::new(ConversationStub::new("")),
        ));
        tokio::time::advance(std::time::Duration::from_secs(60)).await;
        let output = handle.await.unwrap();
        assert!(
            !output.output.contains("Task error"),
            "transient error must be retried, got: {}",
            output.output
        );
        assert_eq!(output.output, "recovered");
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
            None,
            None,
            cancel,
            ctx,
            5.0,
            10,
            0,
            None,
            None,
            None,
            false,
        );

        let handle = tokio::spawn(runner(
            tools::TaskLaunch {
                kind: TaskKind::Scout,
                prompt: "exhaust".into(),
                raw_tool_call_id: "task-launch".into(),
                turn: 1,
            },
            Box::new(ConversationStub::new("")),
        ));
        tokio::time::advance(std::time::Duration::from_secs(200)).await;
        let output = handle.await.unwrap();
        assert!(
            output.output.starts_with("Task error: "),
            "exhausted retries must remain in the tool result, got: {}",
            output.output
        );
        // Inner loop: 5 turn-level retries (6 attempts) before giving up.
        assert_eq!(
            model.requests().len(),
            6,
            "turn-level retries exhaust after five backoff slots"
        );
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
    #[tokio::test]
    async fn make_task_runner_concurrent_siblings_do_not_exhaust_depth() {
        let ctx = depth_test_ctx();
        let model = rig_core::driver::Model::new(
            rig_core::test_utils::MockScript::default(),
            PendingTransport,
        )
        .erase();
        let cancel = crate::clients::cancel::CancelToken::new();
        let runner = make_task_runner(
            model, None, None, cancel, ctx, 0.2, 10, 0, None, None, None, false,
        );

        // Ten concurrent siblings at depth 0 — none should be rejected as
        // "max depth" even though they overlap in time.
        let handles: Vec<_> = (0..10)
            .map(|i| {
                tokio::spawn(runner.clone()(
                    tools::TaskLaunch {
                        kind: TaskKind::Scout,
                        prompt: format!("call {i}"),
                        raw_tool_call_id: format!("task-launch-{i}"),
                        turn: 1,
                    },
                    Box::new(ConversationStub::new("")),
                ))
            })
            .collect();
        for h in handles {
            let out = h.await.unwrap();
            assert!(
                !out.output.contains("max depth"),
                "sibling at depth 0 must not hit the recursion guard, got: {}",
                out.output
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
                    assert!(!line.contains("[task."), "{line:?}");
                    parse_task_id(id);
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

        fn turn_task_call() -> Vec<rig_core::test_utils::MockStreamEvent> {
            vec![
                rig_core::test_utils::MockStreamEvent::tool_call(
                    "c1",
                    "Task",
                    serde_json::json!({"kind": "Scout", "prompt": "child task"}),
                ),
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
                None,
                None,
                crate::clients::cancel::CancelToken::new(),
                ctx,
                5.0,
                10,
                0,
                None,
                None,
                None,
                false,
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

        #[test]
        fn task_id_has_one_turn_segment_pair_at_depth_one() {
            let (runner, _guard, mut log_rx) = runner_with_turns(vec![turn_text("only")]);
            block_on(runner(
                tools::TaskLaunch {
                    kind: TaskKind::Scout,
                    prompt: "task".into(),
                    raw_tool_call_id: "task-launch".into(),
                    turn: 7,
                },
                Box::new(ConversationStub::new("")),
            ));
            let lines = drain_log(&mut log_rx);
            let segments = task_ids(&lines);
            assert_eq!(segments.len(), 1, "get {segments:?} from {lines:?}");
            let pairs = parse_task_id(&segments[0]);
            assert_eq!(pairs.len(), 1);
            assert_eq!(pairs[0].0, 7);
        }

        /// The child runner the parent injects is what a nested call runs, so
        /// its task id must carry the parent's turn/segment pair as lineage.
        #[test]
        fn nested_task_ids_preserve_lineage_without_text_prefixes() {
            let (runner, _guard, mut log_rx) =
                runner_with_turns(vec![turn_task_call(), turn_text("leaf"), turn_text("done")]);
            block_on(runner(
                tools::TaskLaunch {
                    kind: TaskKind::Scout,
                    prompt: "task".into(),
                    raw_tool_call_id: "task-launch".into(),
                    turn: 7,
                },
                Box::new(ConversationStub::new("")),
            ));
            let lines = drain_log(&mut log_rx);
            let segments = task_ids(&lines);
            assert_eq!(segments.len(), 2, "got {segments:?} from {lines:?}");
            for (_, line) in &lines {
                assert!(!line.contains(TEST_BASE), "{line:?}");
                assert!(!line.contains("[stage]"), "{line:?}");
                assert!(!line.contains("[model]"), "{line:?}");
            }
            let (parent, child) = (&segments[0], &segments[1]);
            assert_eq!(
                parse_task_id(child).len(),
                2,
                "{child} should be a two-segment chain"
            );
            assert!(
                child.starts_with(&format!("{parent}.")),
                "child {child} should extend parent {parent}"
            );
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
                        raw_tool_call_id: "task-launch-one".into(),
                        turn: 7,
                    },
                    Box::new(ConversationStub::new("")),
                )
                .await;
                runner(
                    tools::TaskLaunch {
                        kind: TaskKind::Scout,
                        prompt: "two".into(),
                        raw_tool_call_id: "task-launch-two".into(),
                        turn: 8,
                    },
                    Box::new(ConversationStub::new("")),
                )
                .await;
            });
            let lines = drain_log(&mut log_rx);
            let segments = task_ids(&lines);
            assert_eq!(segments.len(), 2, "got {segments:?} from {lines:?}");
            assert_ne!(segments[0], segments[1], "siblings must not share an id");
            assert_eq!(parse_task_id(&segments[0])[0].0, 7);
            assert_eq!(parse_task_id(&segments[1])[0].0, 8);
        }
    }

    /// Tests for per-task raw stream files.
    mod raw_stream {
        use super::*;
        use crate::clients::agent::agent_loop::{
            loop_opts, run_agent_loop, run_agent_loop_nested, test_ctx,
        };
        use crate::task_kind::TaskKind;
        use rig_core::test_utils::{MockCompletionModel, MockStreamEvent};
        use std::collections::HashMap;
        use std::sync::Arc;
        use std::time::Duration;

        fn task_ctx(
            dir: std::path::PathBuf,
            root_raw_stream_path: Option<std::path::PathBuf>,
        ) -> AgentLoopRuntime {
            AgentLoopRuntime {
                cwd: Some(dir.clone()),
                sandbox: tools::SandboxMode::Roots(vec![dir]),
                audit_lock: None,
                route: EventRoute::new(
                    CorrId::new().with_run("task-test"),
                    EventContext::default(),
                ),
                root_raw_stream_path,
                ..test_tool_ctx()
            }
        }

        fn lines(path: &std::path::Path) -> Vec<serde_json::Value> {
            std::fs::read_to_string(path)
                .unwrap()
                .lines()
                .filter(|l| !l.trim().is_empty())
                .map(|l| serde_json::from_str(l).unwrap())
                .collect()
        }

        /// Build a model that produces a single Done turn with the given
        /// summary, so the nested loop completes cleanly in one turn.
        fn done_model(summary: &str) -> MockCompletionModel {
            MockCompletionModel::from_stream_turns([vec![
                MockStreamEvent::text(summary),
                MockStreamEvent::tool_call(
                    "done1",
                    "Done",
                    serde_json::json!({"summary": summary}),
                ),
                MockStreamEvent::final_response_with_default_usage(),
            ]])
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

        /// Two concurrent sibling tasks each get their own JSONL file.  Each
        /// sibling file is valid JSONL containing only that loop's events.
        /// The parent's raw stream (pre-created with sentinel content) is
        /// untouched — it does not receive children's internal events.
        #[tokio::test]
        async fn concurrent_siblings_each_get_own_file() {
            let dir = tempfile::tempdir().unwrap();
            let root = dir.path().join("stream-implement.jsonl");
            // Parent stream starts with sentinel content.
            std::fs::write(&root, "[]\n").unwrap();

            let ctx = task_ctx(dir.path().to_path_buf(), Some(root.clone()));
            let cancel = crate::clients::cancel::CancelToken::new();

            // Pre-create the expected child filename with sentinel content.
            // The nested loop should detect it exists and fall back to a
            // suffixed name (exclusive creation).
            let expected_child = dir.path().join("stream-implement.task.1.a3f1.jsonl");
            std::fs::write(&expected_child, "pre-existing sentinel\n").unwrap();

            // Two models with distinguishable summaries so sibling files differ.
            let model_a = read_then_done_model("a.txt", "alpha");
            let model_b = read_then_done_model("b.txt", "beta");

            // Run two siblings concurrently via join! rather than spawn so
            // stack-local borrows of ctx and cancel satisfy the lifetime.
            let fut_a = run_agent_loop_nested(
                model_a.erase(),
                "sibling A",
                Some("system".to_string()),
                &ctx,
                &cancel,
                None,
                "1.a3f1",
                5.0,
                10,
                0,
                None,
                None,
                None,
                false,
                Box::new(ConversationStub::new("")),
            );
            let fut_b = run_agent_loop_nested(
                model_b.erase(),
                "sibling B",
                Some("system".to_string()),
                &ctx,
                &cancel,
                None,
                "1.b72e",
                5.0,
                10,
                0,
                None,
                None,
                None,
                false,
                Box::new(ConversationStub::new("")),
            );

            let (r_a, r_b) = tokio::join!(fut_a, fut_b);
            assert!(r_a.is_ok());
            assert!(r_b.is_ok());

            // The pre-created file must still contain the sentinel.
            assert_eq!(
                std::fs::read_to_string(&expected_child).unwrap().trim(),
                "pre-existing sentinel",
                "pre-existing child file must be untouched"
            );

            // A suffixed file should have been created for sibling A.
            let suffixed = dir.path().join("stream-implement.task.1.a3f1-0001.jsonl");
            assert!(
                suffixed.exists(),
                "suffixed file {} should exist",
                suffixed.display()
            );

            // Sibling B file with distinct chain.
            let second_child = dir.path().join("stream-implement.task.1.b72e.jsonl");
            assert!(
                second_child.exists(),
                "second sibling file {} should exist",
                second_child.display()
            );

            // Each sibling file must be valid JSONL with its own events.
            let first_events = lines(&suffixed);
            assert!(
                !first_events.is_empty(),
                "first sibling file must contain events"
            );
            // Each file must contain the assistant text event for its sibling.
            let first_has_text = first_events.iter().any(|ev| {
                ev["type"] == "assistant"
                    && ev["message"]["content"].as_array().is_some_and(|c| {
                        c.iter()
                            .any(|ci| ci.get("text").is_some_and(|t| t == "alpha"))
                    })
            });
            assert!(first_has_text, "first sibling must contain 'alpha' text");

            let second_events = lines(&second_child);
            assert!(
                !second_events.is_empty(),
                "second sibling file must contain events"
            );
            let second_has_text = second_events.iter().any(|ev| {
                ev["type"] == "assistant"
                    && ev["message"]["content"].as_array().is_some_and(|c| {
                        c.iter()
                            .any(|ci| ci.get("text").is_some_and(|t| t == "beta"))
                    })
            });
            assert!(second_has_text, "second sibling must contain 'beta' text");

            // Each sibling's tool_use event must have a matching tool_result.
            for (events, label) in [(&first_events, "first"), (&second_events, "second")] {
                let calls: std::collections::HashSet<String> = events
                    .iter()
                    .filter(|ev| {
                        ev["message"]["content"].as_array().is_some_and(|c| {
                            c.iter()
                                .any(|ci| ci.get("type").is_some_and(|t| t == "tool_use"))
                        })
                    })
                    .map(|ev| {
                        ev["message"]["content"][0]["id"]
                            .as_str()
                            .unwrap()
                            .to_string()
                    })
                    .collect();
                let results: std::collections::HashSet<String> = events
                    .iter()
                    .filter(|ev| {
                        ev["message"]["content"].as_array().is_some_and(|c| {
                            c.iter()
                                .any(|ci| ci.get("type").is_some_and(|t| t == "tool_result"))
                        })
                    })
                    .map(|ev| {
                        ev["message"]["content"][0]["tool_use_id"]
                            .as_str()
                            .unwrap()
                            .to_string()
                    })
                    .collect();
                assert!(!calls.is_empty(), "{label} sibling must have tool calls");
                assert!(
                    !results.is_empty(),
                    "{label} sibling must have tool results"
                );
                for call_id in &calls {
                    assert!(
                        results.contains(call_id),
                        "{label} sibling: result for call {call_id} must exist"
                    );
                }
            }

            // Parent file must not include children's internal events.
            let parent_lines = std::fs::read_to_string(&root).unwrap();
            assert_eq!(
                parent_lines.trim(),
                "[]",
                "parent raw stream must only have sentinel content, not child events"
            );
        }

        /// A grandchild filename preserves both turn/segment pairs.
        #[tokio::test]
        async fn grandchild_gets_two_turn_segment_pairs_in_filename() {
            let dir = tempfile::tempdir().unwrap();
            let root = dir.path().join("stream-main.jsonl");
            std::fs::write(&root, "[]\n").unwrap();

            // The grandchild model will Read this file, so it must exist.
            std::fs::write(dir.path().join("gc.txt"), "hello from grandchild\n").unwrap();

            // Build a runner that will be injected as the child's task_fn.
            // The child's model produces a Task call (to spawn a grandchild).
            // But we need the child to actually have a task_fn that can be
            // invoked.  We set up the child_ctx with task_fn pointing to a
            // runner that, when invoked, returns a static result.
            let grandchild_model = read_then_done_model("gc.txt", "gc-done").erase();
            let child_task_id = "1.0001".to_string();

            // Run as if a parent spawned task 1.0001.
            let ctx = task_ctx(dir.path().to_path_buf(), Some(root.clone()));
            let cancel = crate::clients::cancel::CancelToken::new();

            // The parent model calls Task, which invokes the task_fn.  We
            // pre-seed the ctx's task_fn so the parent's Task tool actually
            // spawns a child (depth 1), and *that* child's task_fn spawns
            // the grandchild (depth 2).
            let mut ctx_with_fn = ctx.clone();
            ctx_with_fn.task_fn = Some(make_task_runner_at_depth(
                grandchild_model.clone(),
                None,
                None,
                cancel.clone(),
                ctx.clone(),
                5.0,
                10,
                0, // depth 0 for the runner that *becomes* depth 1 when called
                child_task_id.clone(),
                0,
                None,
                None,
                None,
                false,
            ));

            // Now the child model calls Task to spawn a grandchild — the
            // injected task_fn will route this to itself at depth 1→2.
            // The child_model must call Task, and we run as a nested loop
            // at task id 1.0001.
            let child_model = MockCompletionModel::from_stream_turns([
                vec![
                    MockStreamEvent::tool_call(
                        "tc1",
                        "Task",
                        serde_json::json!({"kind": "Scout", "prompt": "spawn"}),
                    ),
                    MockStreamEvent::final_response_with_default_usage(),
                ],
                vec![
                    MockStreamEvent::text("child done"),
                    MockStreamEvent::tool_call(
                        "dc1",
                        "Done",
                        serde_json::json!({"summary": "child done"}),
                    ),
                    MockStreamEvent::final_response_with_default_usage(),
                ],
            ])
            .erase();

            let _ = run_agent_loop_nested(
                child_model,
                "child",
                Some("system".to_string()),
                &ctx_with_fn,
                &cancel,
                None,
                "1.0001",
                5.0,
                10,
                0,
                None,
                None,
                None,
                false,
                Box::new(ConversationStub::new("")),
            )
            .await
            .expect("child nested loop must succeed");

            // The child (depth 1) file must exist.
            let child_file = dir.path().join("stream-main.task.1.0001.jsonl");
            assert!(
                child_file.exists(),
                "child file {} should exist",
                child_file.display()
            );

            // The grandchild file includes its parent's id and launching turn.
            let gc_files: Vec<_> = std::fs::read_dir(dir.path())
                .unwrap()
                .filter_map(|e| e.ok())
                .filter(|e| {
                    let name = e.file_name().to_string_lossy().to_string();
                    name.starts_with("stream-main.task.1.0001.")
                        && name.ends_with(".jsonl")
                        && name != "stream-main.task.1.0001.jsonl"
                })
                .collect();
            assert!(
                !gc_files.is_empty(),
                "grandchild file must exist with parent and child turn/segment pairs"
            );

            // Validate the full task id encoded in the filename.
            let gc_name = gc_files[0].file_name().to_string_lossy().to_string();
            assert!(
                gc_name.starts_with("stream-main.task.1.0001.")
                    && gc_name.ends_with(".jsonl")
                    && gc_name != "stream-main.task.1.0001.jsonl",
                "grandchild filename must preserve its parent task id: {gc_name}"
            );
            // Each nesting level contributes a decimal turn and four hex digits.
            let task_id = gc_name
                .strip_prefix("stream-main.task.")
                .unwrap()
                .strip_suffix(".jsonl")
                .unwrap();
            let pairs = parse_task_id(task_id);
            assert_eq!(pairs.len(), 2);
            assert_eq!(pairs[0], (1, "0001"));
            assert_eq!(pairs[1].0, 1);

            // The grandchild file must be valid JSONL.
            let gc_events = lines(&gc_files[0].path());
            assert!(!gc_events.is_empty(), "grandchild file must contain events");
            // Must have tool call + result pair.
            let has_call = gc_events.iter().any(|ev| {
                ev["message"]["content"].as_array().is_some_and(|c| {
                    c.iter()
                        .any(|ci| ci.get("type").is_some_and(|t| t == "tool_use"))
                })
            });
            assert!(has_call, "grandchild file must contain a tool_use event");
        }

        /// With no root stream path, no per-task files are created.
        #[tokio::test]
        async fn no_root_stream_creates_no_sibling_files() {
            let dir = tempfile::tempdir().unwrap();
            let ctx = task_ctx(dir.path().to_path_buf(), None);

            let model = done_model("done").erase();

            let result = run_agent_loop_nested(
                model,
                "task",
                Some("system".to_string()),
                &ctx,
                &crate::clients::cancel::CancelToken::new(),
                None,
                "1.0001",
                5.0,
                10,
                0,
                None,
                None,
                None,
                false,
                Box::new(ConversationStub::new("")),
            )
            .await;
            result.expect("nested loop with no root stream must succeed");

            // No task-*.jsonl files must exist.
            let task_files: Vec<_> = std::fs::read_dir(dir.path())
                .unwrap()
                .filter_map(|e| e.ok())
                .filter(|e| e.file_name().to_string_lossy().contains("task."))
                .collect();
            assert!(
                task_files.is_empty(),
                "no task files should be created when root_raw_stream_path is None, got {:?}",
                task_files.iter().map(|e| e.file_name()).collect::<Vec<_>>()
            );
        }

        /// When the root stream is disabled (None), child tool results must
        /// still reach the live event consumer exactly once.
        #[tokio::test]
        async fn no_root_stream_child_tool_results_reach_live_events_once() {
            crate::events::init_bus();
            let _env = crate::test_support::EnvGuard::lock();
            let dir = tempfile::tempdir().unwrap();
            let run_id = "raw_stream_live_event_test";

            let mut ctx = task_ctx(dir.path().to_path_buf(), None);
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
                "task",
                Some("system".to_string()),
                &ctx,
                &crate::clients::cancel::CancelToken::new(),
                None,
                "1.0001",
                5.0,
                10,
                0,
                None,
                None,
                None,
                false,
                Box::new(ConversationStub::new("")),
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
                "child tool results must be delivered via live events even without root stream"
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

        /// Integration test: run_agent_loop with raw_path set. The parent
        /// model calls Task, which delegates to a nested loop. The child's
        /// internal events go ONLY to the per-task JSONL file, never to the
        /// parent's raw stream. The parent's stream receives its own events
        /// (including the ToolResult from the task) but not child-internal
        /// assistant/tool_use/tool_result events.
        #[tokio::test]
        async fn outer_loop_raw_path_isolates_child_transcript() {
            let dir = tempfile::tempdir().unwrap();
            let root = dir.path().join("stream-main.jsonl");
            std::fs::write(&root, "[]\n").unwrap();
            std::fs::write(dir.path().join("x.txt"), "hello\n").unwrap();

            let task_call = |id: &str| {
                MockStreamEvent::tool_call(
                    id,
                    "Task",
                    serde_json::json!({"kind": "Scout", "prompt": "scout this"}),
                )
            };
            let done_call = |id: &str, summary: &str| {
                MockStreamEvent::tool_call(id, "Done", serde_json::json!({"summary": summary}))
            };

            // Parent: turn 0 calls Task → turn 1 calls Done.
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
            // Child: two turns — first calls Read (non-Done, tool_use written),
            // then text + Done. The Done tool_use is handled before
            // execute_tools and won't appear in the raw stream.
            let child = MockCompletionModel::from_stream_turns([
                vec![
                    MockStreamEvent::tool_call(
                        "tc_child",
                        "Read",
                        serde_json::json!({"file_path": "x.txt"}),
                    ),
                    MockStreamEvent::final_response_with_default_usage(),
                ],
                vec![
                    MockStreamEvent::text("inner work"),
                    done_call("d2", "inner done"),
                    MockStreamEvent::final_response_with_default_usage(),
                ],
            ]);
            let child_handle = child.clone();

            // Wire child into a TaskModelSelector so the Task tool dispatches
            // to it.  Without a selector, the parent model handles the task.
            let factory: TaskModelFactory =
                crate::clients::agent::task_models::sync_factory(move |_spec: &str| {
                    Ok(TaskModel {
                        model: child_handle.clone().erase(),
                        backend: None,
                        temperature: None,
                        max_tokens: None,
                        extra: None,
                        preserve_reasoning: None,
                    })
                });
            let selector = TaskModelSelector::new(
                HashMap::from([(TaskKind::Scout, "openai/mini".to_string())]),
                factory,
            )
            .expect("configured");

            let mut ctx = test_ctx(Some(dir.path().to_path_buf()), Some(root.clone()));
            ctx.idle_timeout = 5.0;
            ctx.params.idle_timeout = Some(5.0);
            ctx.params.task_models = Some(selector);
            let cancel = crate::clients::cancel::CancelToken::new();

            run_agent_loop(
                parent.clone().erase(),
                "go",
                ctx,
                cancel,
                loop_opts(None),
                crate::clients::interactive::InteractiveSession::unattached(),
            )
            .await
            .expect("outer loop must succeed");

            // ── Parent stream: must NOT contain child-internal events ──
            let parent_lines = std::fs::read_to_string(&root).unwrap();
            let parent_events: Vec<_> = parent_lines
                .lines()
                .filter(|l| !l.trim().is_empty())
                .map(|l| serde_json::from_str::<serde_json::Value>(l).unwrap())
                .collect();

            // The parent's raw stream must have at least the outer-loop
            // assistant events (tool_use for Task, assistant for Done).
            let parent_has_task_call = parent_events.iter().any(|ev| {
                ev["message"]["content"].as_array().is_some_and(|c| {
                    c.iter()
                        .any(|ci| ci.get("name").is_some_and(|n| n == "Task"))
                })
            });
            assert!(
                parent_has_task_call,
                "parent raw stream must contain its own Tool call to Task"
            );

            // The parent must NOT contain child-internal events. The child
            // model emits "inner work" text — that must NOT appear.
            let parent_has_child_text = parent_events.iter().any(|ev| {
                ev["message"]["content"].as_array().is_some_and(|c| {
                    c.iter()
                        .any(|ci| ci.get("text").is_some_and(|t| t == "inner work"))
                })
            });
            assert!(
                !parent_has_child_text,
                "parent raw stream must NOT contain child-internal assistant text"
            );

            // ── Per-task file: must exist and contain the child's events ──
            // The child's chain segment is assigned by the task runner, so
            // we look for files matching stream-main.task.*.jsonl (excluding
            // the parent's stream-main.jsonl).
            let task_files: Vec<_> = std::fs::read_dir(dir.path())
                .unwrap()
                .filter_map(|e| e.ok())
                .filter(|e| {
                    let name = e.file_name().to_string_lossy().to_string();
                    name.starts_with("stream-main.task.") && name.ends_with(".jsonl")
                })
                .collect();
            assert!(
                !task_files.is_empty(),
                "per-task JSONL file must exist when outer loop has raw_path set"
            );

            let child_events = lines(&task_files[0].path());
            let child_has_text = child_events.iter().any(|ev| {
                ev["message"]["content"].as_array().is_some_and(|c| {
                    c.iter()
                        .any(|ci| ci.get("text").is_some_and(|t| t == "inner work"))
                })
            });
            assert!(
                child_has_text,
                "per-task file must contain the child's own assistant text"
            );

            // The child's tool_call (tc_child -> Read) must also be present.
            // (Done is intercepted by handle_done_decision and never written
            //  to raw — a known characteristic, not a bug.)
            let child_has_read_call = child_events.iter().any(|ev| {
                ev["message"]["content"].as_array().is_some_and(|c| {
                    c.iter().any(|ci| {
                        ci.get("name").is_some_and(|n| n == "Read")
                            && ci.get("id").is_some_and(|i| i == "tc_child")
                    })
                })
            });
            assert!(
                child_has_read_call,
                "per-task file must contain the child's own Read tool call"
            );

            // ── Captured events: parent must include ToolResult from child ──
            // (The parent gets a Task result string; the child's internal
            //  tool_use/tool_result for Done are not captured by the parent.)
            // We already verified parent raw stream isolation above.
        }
    }
}
