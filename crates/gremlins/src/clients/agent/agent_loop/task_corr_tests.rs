use super::*;
use crate::clients::agent::scripted::{
    finished_turn, named_mock, read_call, scripted_turn, task_call,
};
use crate::clients::agent::task_models::{sync_factory, TaskModel, TaskModelSelector};
use crate::task_kind::TaskKind;
use rig_core::test_utils::MockStreamEvent as Event;
use std::collections::{HashMap, HashSet};
use std::time::Duration;

#[tokio::test]
async fn task_terminal_facts_survive_info_suppression_once_with_result_correlation() {
    use crate::events::{RunLogLevel, TaskOutcome};
    for expected in [
        TaskOutcome::Succeeded,
        TaskOutcome::Failed,
        TaskOutcome::Cancelled,
    ] {
        let dir = tempfile::tempdir().unwrap();
        let run = format!("gr-test-{}", uuid::Uuid::new_v4());
        let mut gremlin = crate::executor::test_harness::GremlinBuilder::new([])
            .id(&run)
            .at(dir.path().to_owned(), None, dir.path().to_owned());
        let (_interactive, writer) =
            crate::executor::supervisor::lifecycle::setup_gremlin_channels(&mut gremlin);
        let (_sub, mut events) = crate::events::subscribe_run(&run);
        crate::events::set_run_log_level(&run, RunLogLevel::Off);
        let mut runtime = test_tool_ctx();
        runtime.event_payload_id = run.clone();
        runtime.route.corr_id = CorrId::new()
            .with_run(&run)
            .with_stage("plan.agent")
            .with_stage_run_id("execution")
            .with_turn_token("operator")
            .with_turn(7)
            .with_tool("stage-tool")
            .with_task("2.abcd.1.ef01")
            .with_launch("raw-launch");
        runtime.route.context = crate::events::EventContext {
            model: Some("child-model".into()),
            task_kind: Some("Implement".into()),
        };
        let cancel = CancelToken::new();
        if expected == TaskOutcome::Cancelled {
            cancel.cancel();
        }
        let model = named_mock("child-model", [finished_turn("done", "child result")]);
        let result = run_agent_loop_nested(
            model.erase(),
            "",
            "work",
            None,
            &runtime,
            &cancel,
            "2.abcd.1.ef01",
            5.0,
            if expected == TaskOutcome::Failed {
                0
            } else {
                2
            },
            0,
            None,
            None,
            None,
            false,
            crate::conversation::new_blank_conversation("hi", false, None),
            None,
        )
        .await;
        match expected {
            TaskOutcome::Succeeded => {
                assert_eq!(result.unwrap().text_result.as_deref(), Some("child result"))
            }
            TaskOutcome::Failed => assert!(matches!(result, Err(ClientError::Runtime { .. }))),
            TaskOutcome::Cancelled => assert!(matches!(result, Err(ClientError::Cancelled))),
        }
        let events = crate::test_support::drain_events(&mut events);
        assert!(!events
            .iter()
            .any(|event| matches!(event.kind(), EventKind::LogLine { .. })));
        let terminal: Vec<_> = events
            .iter()
            .filter(|event| matches!(event.kind(), EventKind::TaskFinished { .. }))
            .collect();
        assert_eq!(terminal.len(), 1);
        let event = terminal[0];
        assert_eq!(event.corr_id(), &runtime.route.corr_id);
        assert_eq!(event.context(), &runtime.route.context);
        assert!(
            matches!(event.kind(), EventKind::TaskFinished { outcome } if *outcome == expected)
        );
        tokio::time::timeout(Duration::from_secs(5), writer.close())
            .await
            .expect("run log writer must drain and terminate")
            .expect("run log must close successfully");
        let records: Vec<_> = std::fs::read_to_string(dir.path().join("log"))
            .unwrap()
            .lines()
            .map(|line| crate::log_record::LogRecord::decode(line).unwrap())
            .collect();
        assert!(!records
            .iter()
            .any(|record| matches!(record.event, EventKind::LogLine { .. })));
        let terminal: Vec<_> = records
            .iter()
            .filter(|record| matches!(record.event, EventKind::TaskFinished { .. }))
            .collect();
        assert_eq!(terminal.len(), 1, "one persisted terminal for {expected:?}");
        let record = terminal[0];
        assert_eq!(record.seq, event.seq());
        assert_eq!(record.corr_id, runtime.route.corr_id);
        assert_eq!(record.model, runtime.route.context.model);
        assert_eq!(record.task_kind, runtime.route.context.task_kind);
        assert!(matches!(record.event, EventKind::TaskFinished { outcome } if outcome == expected));
        crate::events::remove_run_log_level(&run);
    }
}

#[tokio::test]
async fn dropped_nested_loop_reports_cancellation_only_when_parent_cancelled() {
    use crate::clients::agent::scripted::{Scripted, Step};
    use crate::events::TaskOutcome;
    use tokio::sync::Notify;

    for expected in [TaskOutcome::Cancelled, TaskOutcome::Failed] {
        let run = uuid::Uuid::new_v4().to_string();
        let (_subscription, mut events) = crate::events::subscribe_run(&run);
        let mut runtime = test_tool_ctx();
        runtime.route.corr_id = CorrId::new()
            .with_run(&run)
            .with_stage("plan.agent")
            .with_task("child")
            .with_launch("launch");
        runtime.route.context.model = Some("child-model".into());
        let cancel = CancelToken::new();
        let started = Arc::new(Notify::new());
        let model = Scripted::steps([vec![Step::WaitBeforeOpen {
            started: started.clone(),
            release: Arc::new(Notify::new()),
        }]])
        .erase("child-model");
        let mut future = Box::pin(run_agent_loop_nested(
            model,
            "",
            "work",
            None,
            &runtime,
            &cancel,
            "child",
            5.0,
            2,
            0,
            None,
            None,
            None,
            false,
            crate::conversation::new_blank_conversation("hi", false, None),
            None,
        ));
        assert!(futures::poll!(future.as_mut()).is_pending());
        tokio::time::timeout(Duration::from_secs(5), started.notified())
            .await
            .expect("nested loop must reach the pending model request");
        assert!(!crate::test_support::drain_events(&mut events)
            .iter()
            .any(|event| matches!(event.kind(), EventKind::TaskFinished { .. })));
        if expected == TaskOutcome::Cancelled {
            cancel.cancel();
        }
        // Drop without another poll, as when the parent's cancellation arm wins.
        drop(future);
        let events = crate::test_support::drain_events(&mut events);
        let terminal: Vec<_> = events
            .iter()
            .filter(|event| matches!(event.kind(), EventKind::TaskFinished { .. }))
            .collect();
        assert_eq!(terminal.len(), 1);
        assert_eq!(terminal[0].corr_id(), &runtime.route.corr_id);
        assert_eq!(terminal[0].context(), &runtime.route.context);
        assert!(matches!(
            terminal[0].kind(),
            EventKind::TaskFinished { outcome } if *outcome == expected
        ));
    }
}

#[tokio::test]
async fn nested_tasks_preserve_stage_correlation_and_route_by_launching_turn() {
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("evidence.txt");
    std::fs::write(&file, "evidence").unwrap();
    let run = uuid::Uuid::new_v4().to_string();
    let stage = CorrId::new()
        .with_run(&run)
        .with_stage("pipeline.plan")
        .with_stage_run_id("execution-original")
        .with_stage_type("agent")
        .with_turn_token("operator-turn")
        .with_turn(7)
        .with_tool("stage-tool");
    let (_guard, mut events) = crate::events::subscribe_run(&run);
    let (_prefix_guard, mut prefix_events) = crate::events::init_bus()
        .subscribe(crate::events::SubscriberRegistration::lossless(
            stage.clone().with_task("2"),
        ))
        .unwrap();

    let (_launch_guard, mut launch_events) = crate::events::init_bus()
        .subscribe(crate::events::SubscriberRegistration::lossless(
            stage.clone().with_launch("t1"),
        ))
        .unwrap();
    let (_nested_guard, mut nested_events) = crate::events::init_bus()
        .subscribe(crate::events::SubscriberRegistration::lossless(
            stage.clone().with_launch("t2"),
        ))
        .unwrap();

    let parent = named_mock(
        "stage-model",
        [
            scripted_turn([read_call("read", &file)]),
            scripted_turn([
                Event::text("parent progress"),
                task_call("t1", "Scout", "child work"),
            ]),
            finished_turn("done", "stage finished"),
        ],
    );
    let child = named_mock(
        "child-model",
        [
            scripted_turn([
                Event::text("child progress"),
                Event::reasoning("child thinking"),
                task_call("t2", "Implement", "grandchild work"),
            ]),
            finished_turn("done", "child finished"),
        ],
    );
    let grandchild = named_mock(
        "grandchild-model",
        [
            scripted_turn([
                Event::text("grandchild progress"),
                Event::reasoning("grandchild thinking"),
                read_call("read", &file),
            ]),
            finished_turn("done", "grandchild finished"),
        ],
    );
    let child_model = child.clone().erase();
    let grandchild_model = grandchild.clone().erase();
    let selector = TaskModelSelector::new(
        HashMap::from([
            (TaskKind::Scout, "test/child".into()),
            (TaskKind::Implement, "test/grandchild".into()),
        ]),
        sync_factory(move |spec| {
            Ok(TaskModel {
                model: if spec == "test/child" {
                    child_model.clone()
                } else {
                    grandchild_model.clone()
                },
                event_model: Some(format!("model://{spec}")),
                backend: None,
                temperature: None,
                max_tokens: None,
                extra: None,
                preserve_reasoning: None,
            })
        }),
    );
    let model = parent.clone().erase();
    let cancel = CancelToken::new();
    let mut runtime = test_tool_ctx();
    runtime.command_context.cwd = Some(dir.path().to_owned());
    runtime.event_payload_id = run;
    runtime.route.corr_id = stage.clone();
    runtime.route.context.model = Some("stage-model".into());
    runtime.task_fn = Some(super::super::task::make_task_runner(
        model.clone(),
        String::new(),
        selector,
        cancel.clone(),
        runtime.clone(),
        5.0,
        2,
        0,
        None,
        None,
        None,
        false,
        None,
    ));
    tokio::time::timeout(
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
            3,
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
    .expect("scripted nested loops must terminate")
    .unwrap();
    assert_eq!(parent.requests().len(), 3);
    assert_eq!(child.requests().len(), 2);
    assert_eq!(grandchild.requests().len(), 2);

    let events = crate::test_support::drain_events(&mut events);
    // Discover generated task identities from ordinary stream events.
    let task_id_for_model = |model: &str| {
        let ids: HashSet<_> = events
            .iter()
            .filter(|event| event.context().model.as_deref() == Some(model))
            .filter_map(|event| match event.kind() {
                EventKind::StreamChunk { .. } => event.corr_id().task().map(str::to_owned),
                _ => None,
            })
            .collect();
        assert_eq!(ids.len(), 1, "one task identity for {model}");
        ids.into_iter().next().unwrap()
    };
    let child_id = task_id_for_model("model://test/child");
    let grandchild_id = task_id_for_model("model://test/grandchild");
    let tasks = HashSet::from([child_id.clone(), grandchild_id.clone()]);
    assert_eq!(tasks.len(), 2);
    assert!(child_id.starts_with("2."), "{child_id}");
    assert!(
        grandchild_id.starts_with(&format!("{child_id}.1.")),
        "{grandchild_id}"
    );
    for id in &tasks {
        for segment in id
            .split(gremlins_magic_bus::HIERARCHY_SEPARATOR)
            .skip(1)
            .step_by(2)
        {
            assert_eq!(segment.len(), 4);
            assert!(segment
                .bytes()
                .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b)));
        }
    }

    let mut stage_count = 0;
    let mut tool_tasks = HashSet::new();
    let mut stream_tasks = HashSet::new();
    let mut reasoning_tasks = HashSet::new();
    let mut complete_tasks = HashSet::new();
    let mut log_tasks = HashSet::new();
    let mut terminal_tasks = HashSet::new();
    for event in &events {
        let corr = event.corr_id();
        let expected_corr = match event.context().model.as_deref() {
            Some("stage-model") => {
                stage_count += 1;
                stage.clone()
            }
            Some("model://test/child") => stage.clone().with_task(&child_id).with_launch("t1"),
            Some("model://test/grandchild") => {
                stage.clone().with_task(&grandchild_id).with_launch("t2")
            }
            model => panic!("unexpected originating model {model:?}: {event:?}"),
        };
        assert_eq!(corr, &expected_corr, "{event:?}");
        match event.kind() {
            EventKind::TaskFinished { outcome } => {
                assert_eq!(*outcome, crate::events::TaskOutcome::Succeeded);
                assert!(
                    terminal_tasks.insert(corr.task().unwrap().to_owned()),
                    "duplicate terminal fact"
                );
            }
            EventKind::ToolResult { id, .. } | EventKind::ToolOutputChunk { id, .. } => {
                if let Some(task) = corr.task() {
                    assert!(id.starts_with(&format!("{task}.")), "{id}");
                    tool_tasks.insert(task.to_owned());
                }
            }
            EventKind::StreamChunk { .. }
            | EventKind::ReasoningChunk { .. }
            | EventKind::TurnComplete { .. } => {
                if let Some(task) = corr.task() {
                    match event.kind() {
                        EventKind::StreamChunk { .. } => &mut stream_tasks,
                        EventKind::ReasoningChunk { .. } => &mut reasoning_tasks,
                        _ => &mut complete_tasks,
                    }
                    .insert(task.to_owned());
                }
            }
            EventKind::LogLine { .. } => {
                if let Some(task) = corr.task() {
                    log_tasks.insert(task.to_owned());
                }
            }
            _ => {}
        }
    }
    assert!(stage_count > 0);
    assert_eq!(terminal_tasks, tasks);
    assert_eq!(tool_tasks, tasks);
    assert_eq!(stream_tasks, tasks);
    assert_eq!(reasoning_tasks, tasks);
    assert_eq!(complete_tasks, tasks);
    assert_eq!(log_tasks, tasks);

    // Real reasoning and formatted tool calls share an event kind: require both.
    for (task, thinking, tool) in [
        (&child_id, "child thinking", "Task("),
        (&grandchild_id, "grandchild thinking", "Read("),
    ] {
        let reasoning: Vec<_> = events
            .iter()
            .filter(|event| event.corr_id().task() == Some(task.as_str()))
            .filter_map(|event| match event.kind() {
                EventKind::ReasoningChunk { text } => Some(text.as_str()),
                _ => None,
            })
            .collect();
        assert!(
            reasoning.contains(&thinking),
            "missing real reasoning: {reasoning:?}"
        );
        assert!(
            reasoning.iter().any(|text| text.starts_with(tool)),
            "missing tool call: {reasoning:?}"
        );
    }
    let parent_text: Vec<_> = events
        .iter()
        .filter(|event| event.corr_id().task().is_none())
        .filter_map(|event| match event.kind() {
            EventKind::StreamChunk { text }
            | EventKind::ReasoningChunk { text }
            | EventKind::TurnComplete { text, .. } => Some(text.as_str()),
            _ => None,
        })
        .collect();
    assert!(parent_text.contains(&"parent progress"));
    assert!(
        parent_text
            .iter()
            .all(|text| !text.contains("child progress")
                && !text.contains("child thinking")
                && !text.contains("child finished")),
        "child text leaked to parent: {parent_text:?}"
    );

    for (receiver, model, launch) in [
        (&mut launch_events, "model://test/child", "t1"),
        (&mut nested_events, "model://test/grandchild", "t2"),
    ] {
        let isolated = crate::test_support::drain_events(receiver);
        let expected: Vec<_> = events
            .iter()
            .filter(|event| event.context().model.as_deref() == Some(model))
            .map(|event| event.seq())
            .collect();
        assert!(!expected.is_empty());
        assert_eq!(
            isolated.iter().map(|event| event.seq()).collect::<Vec<_>>(),
            expected
        );
        assert!(isolated
            .iter()
            .all(|event| event.corr_id().launch() == Some(launch)));
    }

    let prefixed = crate::test_support::drain_events(&mut prefix_events);
    let expected: Vec<_> = events
        .iter()
        .filter(|event| {
            matches!(
                event.context().model.as_deref(),
                Some("model://test/child" | "model://test/grandchild")
            )
        })
        .map(|event| event.seq())
        .collect();
    assert!(!expected.is_empty());
    assert_eq!(
        prefixed.iter().map(|event| event.seq()).collect::<Vec<_>>(),
        expected
    );
    assert_eq!(
        prefixed
            .iter()
            .filter_map(|event| event.corr_id().task().map(str::to_owned))
            .collect::<HashSet<_>>(),
        tasks
    );
}
