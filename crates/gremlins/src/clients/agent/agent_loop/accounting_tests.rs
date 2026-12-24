#[tokio::test(start_paused = true)]
async fn retry_live_usage_charges_failed_attempt_without_replacing_last_prompt() {
    let run = uuid::Uuid::new_v4().to_string();
    let (_guard, mut events) = crate::events::subscribe_run(&run);
    let mock = named_mock("retry-live", [vec![usage(10)], done(20)]);
    let probe = mock.transport.clone();
    let model =
        rig_core::driver::Model::new(ReportedFailureWire::new("retry-live", 10), mock.transport)
            .erase();
    let ctx = accounting_context(None, &run, "retry-execution");
    let result = run_test_loop(model, "finish", ctx).await.unwrap();
    assert_eq!(probe.requests().len(), 2);
    let local = result.token_usage.unwrap();
    assert_eq!((local.prompt_tokens, local.turns), (Some(30), 1));
    let (attempts, live) = usage_events(crate::test_support::drain_events(&mut events));
    assert_eq!(attempts.len(), 2);
    assert_ne!(attempts[0].1.request_id, attempts[1].1.request_id);
    assert_eq!(attempts[0].0, attempts[1].0);
    for (corr, _) in &attempts {
        assert_execution(corr, &run, "retry-execution");
    }
    assert_eq!(attempts[0].1.agent_id, attempts[1].1.agent_id);
    for ((_, attempt), outcome) in attempts.iter().zip([(false, 0), (true, 1)]) {
        assert_eq!((attempt.completed, attempt.usage.turns), outcome);
    }
    assert_eq!(live.len(), 1);
    assert_eq!(live[0], (Some(20), Some(10)));
}

use super::tests::run_test_loop;
use super::*;
use crate::clients::agent::scripted::usage_events;
use crate::clients::agent::task_models::{sync_factory, TaskModel, TaskModelSelector};
use crate::executor::state::contracts::StateStore;
use crate::task_kind::TaskKind;
use rig_core::test_utils::MockStreamEvent as Event;
use serde_json::json;
use std::collections::{HashMap, HashSet};
use std::path::Path;
use std::time::Duration;

use crate::clients::agent::scripted::{done, held_model, named_mock, usage, ReportedFailureWire};
use crate::executor::accounting_test_support::{
    accounting_run, assert_totals, read_summary, records, usage_rows, wait_for_projection,
};

fn task(id: &str, kind: &str) -> Event {
    Event::tool_call(
        id,
        "Task",
        json!({"kind":kind,"prompt":"finish delegated work"}),
    )
}

fn child_selector(spec: &str, child: DynModel<Completion>) -> Option<TaskModelSelector> {
    TaskModelSelector::new(
        HashMap::from([(TaskKind::Scout, spec.into())]),
        sync_factory(move |_| Ok(selected(child.clone()))),
    )
}

fn selected(model: DynModel<Completion>) -> TaskModel {
    TaskModel {
        model,
        event_model: None,
        backend: None,
        temperature: None,
        max_tokens: None,
        extra: None,
        preserve_reasoning: None,
    }
}

#[tokio::test]
async fn headless_parallel_and_nested_tasks_persist_each_request_once() {
    let (store, run, collector) = accounting_run();
    let workdir = tempfile::tempdir().unwrap();
    let (_events_guard, mut events) = crate::events::subscribe_run(&run);
    let (result, parent_probe) = delegated_run(workdir.path(), &run).await;
    collector.flush().await.unwrap();
    let records = assert_request_records(store.as_ref(), "nested tasks", 5, 110_060, "execution");
    assert!(records
        .iter()
        .all(|r| r.usage.completed && r.usage.reported));
    assert_projected_totals(
        "headless_parallel_and_nested_tasks_persist_each_request_once",
        store.as_ref(),
        "execution",
        [110_060, 11_006, 65_030, 5],
    );
    let events = crate::test_support::drain_events(&mut events);
    let context_events: Vec<_> = events
        .iter()
        .filter(|event| matches!(event.kind(), EventKind::TokenUsage { .. }))
        .collect();
    assert_eq!(context_events.len(), 2);
    for (event, (prompt, cached)) in context_events
        .iter()
        .zip([(50_000, 25_000), (60_000, 40_000)])
    {
        assert!(
            event.corr_id().task().is_none(),
            "nested context leaked: {event:?}"
        );
        assert_eq!(
            serde_json::to_value(event.kind()).unwrap(),
            json!({
                "type": "token_usage",
                "last_prompt_tokens": prompt,
                "last_cached_input_tokens": cached,
            }),
            "context events must serialize without counters or cost",
        );
    }
    let done_events: Vec<_> = events
        .iter()
        .filter(|event| matches!(event.kind(), EventKind::Done { .. }))
        .collect();
    assert_eq!(done_events.len(), 1);
    let done = serde_json::to_value(done_events[0].kind()).unwrap();
    assert_eq!(done.as_object().unwrap().len(), 3);
    assert!(done.get("usage").is_none());
    let (_, live) = usage_events(events);
    assert_eq!(
        live,
        [(Some(50_000), Some(25_000)), (Some(60_000), Some(40_000))]
    );
    for (tokens, cached, model) in [
        (10, 5, "nested-model"),
        (20, 10, "implement-model"),
        (30, 15, "scout-model"),
        (50_000, 25_000, "parent-model"),
        (60_000, 40_000, "parent-model"),
    ] {
        let row = records
            .iter()
            .find(|r| r.usage.usage.prompt_tokens == Some(tokens))
            .unwrap();
        assert_eq!(row.usage.model, model);
        assert_totals(
            model,
            &json!(row.usage.usage),
            [tokens, tokens / 10, cached, 1],
        );
    }
    assert_eq!(result.token_usage.unwrap().prompt_tokens, Some(110_000));
    let (mut parents, children): (Vec<_>, Vec<_>) =
        records.iter().partition(|r| r.usage.agent_id.is_empty());
    assert_eq!(parents.len(), 2);
    assert_eq!(parent_probe.requests().len(), 2);

    parents.sort_by_key(|r| r.corr_id.turn());
    assert_eq!(
        parents.last().unwrap().usage.usage.prompt_tokens,
        Some(60_000)
    );
    assert_eq!(children.len(), 3);
    assert!(parents.iter().all(|r| r.usage.model == "parent-model"));
    let agent_ids: HashSet<_> = children.iter().map(|r| &r.usage.agent_id).collect();
    assert_eq!(agent_ids.len(), 3);
}

#[tokio::test]
async fn cancellation_usage_cases() {
    for outstanding in [false, true] {
        let case = if outstanding {
            "cancellation_while_task_is_outstanding_preserves_child_usage"
        } else {
            "cancellation_preserves_child_usage_before_parent_returns"
        };
        for before_open in [false, true] {
            let case = format!("{case}: before_open={before_open}");
            cancellation_preserves_usage(&case, outstanding, before_open).await;
        }
    }
}

fn assert_live_totals(case: &str, store: &dyn StateStore) {
    assert_projected_totals(case, store, "cancel-execution", [50_030, 5_003, 25_015, 2]);
}

fn assert_projected_totals(
    case: &str,
    store: &dyn StateStore,
    execution: &str,
    expected: [u64; 4],
) {
    let state = read_summary(store);
    let rows = usage_rows(store);
    assert_eq!(rows.len(), 1, "{case}: usage row count");
    assert_eq!(rows[0]["stage"], "plan", "{case}: stage");
    assert_eq!(rows[0]["stage_run_id"], execution, "{case}: stage run");
    for totals in [&state["token_usage"], &rows[0]] {
        assert_totals(case, totals, expected);
    }
}

async fn cancellation_preserves_usage(case: &str, task_outstanding: bool, before_open: bool) {
    let (store, run, _collector) = accounting_run();
    let workdir = tempfile::tempdir().unwrap();
    let waiting = Arc::new(tokio::sync::Notify::new());
    let (model, parent_calls) = held_model(
        "cancel-parent",
        vec![task("child", "Scout"), usage(50_000)],
        if task_outstanding {
            Arc::new(tokio::sync::Notify::new())
        } else {
            waiting.clone()
        },
        before_open,
    );
    let child = if task_outstanding {
        held_model(
            "cancel-child",
            vec![
                Event::tool_call("read", "Read", json!({"file_path":"state.json"})),
                usage(30),
            ],
            waiting.clone(),
            before_open,
        )
        .0
    } else {
        named_mock("cancel-child", [done(30)]).erase()
    };
    let child_model = child.id().unwrap().to_owned();
    assert_eq!(child_model, "cancel-child", "{case}: child model");
    assert_ne!(model.id().unwrap(), child_model, "{case}: distinct models");
    let mut ctx = accounting_context(Some(workdir.path().to_owned()), &run, "cancel-execution");
    ctx.idle_timeout = 30.0;
    ctx.prepopulated_conversation = crate::conversation::new_blank_conversation("hi", false, None);
    ctx.params.task_models = child_selector("child", child);
    let cancel = CancelToken::new();
    let handle = tokio::spawn(run_agent_loop(
        model,
        "delegate",
        ctx,
        cancel.clone(),
        loop_opts(None),
        InteractiveSession::unattached(),
    ));
    tokio::time::timeout(Duration::from_secs(5), waiting.notified())
        .await
        .unwrap();
    wait_for_projection(case, store.as_ref(), 2, 2).await;
    assert_live_totals(case, store.as_ref());
    assert!(!handle.is_finished(), "{case}: model must remain blocked");
    // In the outstanding case the parent has not resumed from Task dispatch.
    assert_eq!(
        parent_calls.requests().len(),
        if task_outstanding { 1 } else { 2 },
        "{case}: parent call count"
    );
    assert!(
        records(store.as_ref())
            .iter()
            .any(|r| !r.usage.agent_id.is_empty() && r.usage.usage.prompt_tokens == Some(30)),
        "{case}: child usage must be persisted"
    );
    cancel.cancel();
    assert_live_totals(case, store.as_ref());
    let result = tokio::time::timeout(Duration::from_secs(5), handle)
        .await
        .unwrap()
        .unwrap();
    assert!(
        result.is_err(),
        "{case}: cancelled loop must return an error"
    );
    wait_for_projection(case, store.as_ref(), 3, 2).await;
    assert_live_totals(case, store.as_ref());
    let records = assert_request_records(store.as_ref(), case, 3, 50_030, "cancel-execution");
    let incomplete: Vec<_> = records
        .iter()
        .filter(|r| !r.usage.completed)
        .map(|r| (!r.usage.agent_id.is_empty(), r.usage.reported))
        .collect();
    assert_eq!(
        incomplete,
        [(task_outstanding, false)],
        "{case}: single blocked, unreported request"
    );
    let child = records
        .iter()
        .find(|r| r.usage.usage.prompt_tokens == Some(30))
        .unwrap();
    assert_eq!(
        (&child.usage.model, child.usage.usage.cached_input_tokens),
        (&child_model, Some(15)),
        "{case}: persisted child model and cached tokens"
    );
}

fn accounting_context(cwd: Option<std::path::PathBuf>, run: &str, execution: &str) -> RunContext {
    let mut ctx = test_ctx(cwd);
    ctx.params.gremlin_id = Some(run.to_owned());
    ctx.params.output_corr_id = CorrId::new()
        .with_run(run)
        .with_stage("plan")
        .with_stage_run_id(execution);
    ctx
}

fn assert_request_records(
    store: &dyn StateStore,
    case: &str,
    count: usize,
    tokens: u64,
    execution: &str,
) -> Vec<crate::executor::accounting::UsageRecord> {
    let records = records(store);
    assert_eq!(records.len(), count, "{case}: persisted request count");
    let request_ids: HashSet<_> = records.iter().map(|r| &r.usage.request_id).collect();
    assert_eq!(request_ids.len(), count, "{case}: unique request count");
    let total: u64 = records
        .iter()
        .filter_map(|r| r.usage.usage.prompt_tokens)
        .sum();
    assert_eq!(total, tokens, "{case}: prompt tokens");
    assert!(
        records
            .iter()
            .all(|r| r.corr_id.stage() == Some("plan")
                && r.corr_id.stage_run_id() == Some(execution)),
        "{case}: execution correlation"
    );
    records
}

async fn delegated_run(
    dir: &Path,
    run: &str,
) -> (CompletedRun, crate::clients::agent::scripted::ScriptedModel) {
    let parent = named_mock(
        "parent-model",
        [
            vec![
                task("scout", "Scout"),
                task("implement", "Implement"),
                usage(50_000),
            ],
            vec![
                Event::tool_call("done", "Done", json!({"summary":"finished"})),
                Event::final_response(
                    Usage::new()
                        .input_tokens(60_000)
                        .output_tokens(6_000)
                        .cached_input_tokens(40_000),
                ),
            ],
        ],
    );
    // Bound child loops to one turn: the delegating child exits after its Task.
    // Done cannot share a turn with Task; that would reject the entire batch.
    let scout = named_mock("scout-model", [vec![task("nested", "Scout"), usage(30)]]).erase();
    let implement = named_mock("implement-model", [done(20)]).erase();
    let nested = named_mock("nested-model", [done(10)]).erase();
    for (model, expected) in [
        (&scout, "scout-model"),
        (&implement, "implement-model"),
        (&nested, "nested-model"),
    ] {
        assert_eq!(model.id().unwrap(), expected);
    }
    let scouts = std::sync::atomic::AtomicUsize::new(0);
    let selector = TaskModelSelector::new(
        HashMap::from([
            (TaskKind::Scout, "scout".into()),
            (TaskKind::Implement, "implement".into()),
        ]),
        sync_factory(move |spec| {
            Ok(selected(if spec == "scout" {
                if scouts.fetch_add(1, std::sync::atomic::Ordering::SeqCst) == 0 {
                    scout.clone()
                } else {
                    nested.clone()
                }
            } else {
                implement.clone()
            }))
        }),
    );
    let parent_probe = parent.clone();
    let model = parent.erase();
    assert_eq!(model.id().unwrap(), "parent-model");

    let cancel = CancelToken::new();
    let mut runtime = test_tool_ctx();
    runtime.command_context.cwd = Some(dir.to_owned());
    runtime.event_payload_id = run.to_owned();
    runtime.route.corr_id = CorrId::new()
        .with_run(run)
        .with_stage("plan")
        .with_stage_run_id("execution");
    runtime.task_fn = Some(super::super::task::make_task_runner(
        model.clone(),
        String::new(),
        selector,
        cancel.clone(),
        runtime.clone(),
        5.0,
        1,
        0,
        None,
        None,
        None,
        false,
        None,
    ));
    let result = tokio::time::timeout(
        Duration::from_secs(10),
        run_agent_loop_core(
            false,
            Vec::new(),
            &model,
            "delegate",
            None,
            None,
            &runtime,
            &tools::tool_definitions(
                &crate::clients::tools::runtime::ToolPolicy {
                    session: Default::default(),
                    mode: ToolMode::Full,
                    allowed_tools: None,
                },
                false,
            ),
            &cancel,
            &loop_opts(None),
            "[plan]",
            2,
            5.0,
            false,
            None,
            0,
            0,
            InteractiveSession::unattached(),
            crate::conversation::new_blank_conversation("hi", false, None),
            true,
            "",
        ),
    )
    .await
    .expect("scripted headless loop must terminate")
    .unwrap();
    (result, parent_probe)
}

fn assert_execution(corr: &CorrId, run: &str, execution: &str) {
    assert_eq!(
        (corr.run(), corr.stage(), corr.stage_run_id()),
        (Some(run), Some("plan"), Some(execution))
    );
}

#[tokio::test]
async fn native_request_identity() {
    let (_store, run, collector) = accounting_run();
    let workdir = tempfile::tempdir().unwrap();
    let (_guard, mut events) = crate::events::subscribe_run(&run);
    let child = named_mock("native-loop-child", [done(30)]).erase();
    let parent = named_mock(
        "native-loop-test",
        [vec![task("task", "Scout"), usage(100)], done(50)],
    )
    .erase();
    let mut ctx = accounting_context(Some(workdir.path().to_owned()), &run, "execution");
    ctx.params.task_models = child_selector("test/child", child);
    ctx.idle_timeout = 5.0;
    run_test_loop(parent, "finish", ctx).await.unwrap();
    collector.flush().await.unwrap();
    let (requests, _) = usage_events(crate::test_support::drain_events(&mut events));
    assert_eq!(requests.len(), 3);
    let ids: HashSet<_> = requests
        .iter()
        .map(|(_, usage)| &usage.request_id)
        .collect();
    assert_eq!(ids.len(), 3);
    assert!(requests
        .iter()
        .all(|(corr, _)| corr.stage_run_id() == Some("execution")));
}
