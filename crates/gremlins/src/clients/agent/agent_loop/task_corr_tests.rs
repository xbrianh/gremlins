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
        .with_tool("stage-tool")
        .with_attempt(3);
    let (_guard, mut events) = crate::events::subscribe_run(&run);
    let (_prefix_guard, mut prefix_events) = crate::events::init_bus()
        .subscribe(crate::events::SubscriberRegistration::lossless(
            stage.clone().with_task("2"),
        ))
        .unwrap();

    let parent = named_mock(
        "stage-model",
        [
            scripted_turn([read_call("read", &file)]),
            scripted_turn([task_call("delegate", "Scout", "child work")]),
            finished_turn("done", "stage finished"),
        ],
    );
    let child = named_mock(
        "child-model",
        [
            scripted_turn([
                Event::text("child progress"),
                task_call("delegate", "Implement", "grandchild work"),
            ]),
            finished_turn("done", "child finished"),
        ],
    );
    let grandchild = named_mock(
        "grandchild-model",
        [
            scripted_turn([Event::text("grandchild progress"), read_call("read", &file)]),
            finished_turn("done", "grandchild finished"),
        ],
    );
    let child_model = child.clone().erase();
    let grandchild_model = grandchild.clone().erase();
    let selector = TaskModelSelector::new(
        HashMap::from([
            (TaskKind::Scout, "child".into()),
            (TaskKind::Implement, "grandchild".into()),
        ]),
        sync_factory(move |spec| {
            Ok(TaskModel {
                model: if spec == "child" {
                    child_model.clone()
                } else {
                    grandchild_model.clone()
                },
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
    runtime.cwd = Some(dir.path().to_owned());
    runtime.event_payload_id = run;
    runtime.route.corr_id = stage.clone();
    runtime.route.context.model = Some("stage-model".into());
    runtime.task_fn = Some(super::super::task::make_task_runner(
        model.clone(),
        selector,
        None,
        cancel.clone(),
        runtime.clone(),
        5.0,
        2,
        0,
        None,
        None,
        None,
        false,
    ));
    let mut raw = None;
    let mut captured = None;
    tokio::time::timeout(
        Duration::from_secs(10),
        run_agent_loop_core(
            false,
            None,
            &model,
            "delegate",
            None,
            &runtime,
            &tools::tool_definitions(None, false, ToolMode::Full),
            &cancel,
            &loop_opts(None),
            "[plan]",
            3,
            5.0,
            &mut raw,
            &mut captured,
            false,
            None,
            0,
            0,
            InteractiveSession::unattached(),
            crate::conversation::new_blank_conversation("hi", false, None),
            true,
            "",
            "",
            "",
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
    // Learn generated identities from progress payloads, independently of routing.
    let task_id_for_model = |model: &str| {
        let ids: HashSet<_> = events
            .iter()
            .filter(|event| event.context().model.as_deref() == Some(model))
            .filter_map(|event| match event.kind() {
                EventKind::TaskProgress { chain, .. } => Some(chain.clone()),
                _ => None,
            })
            .collect();
        assert_eq!(ids.len(), 1, "one task identity for {model}");
        ids.into_iter().next().unwrap()
    };
    let child_id = task_id_for_model("child-model");
    let grandchild_id = task_id_for_model("grandchild-model");
    let tasks = HashSet::from([child_id.clone(), grandchild_id.clone()]);
    assert_eq!(tasks.len(), 2);
    assert!(child_id.starts_with("2."), "{child_id}");
    assert!(
        grandchild_id.starts_with(&format!("{child_id}.1.")),
        "{grandchild_id}"
    );
    for id in &tasks {
        for segment in id.split('.').skip(1).step_by(2) {
            assert_eq!(segment.len(), 4);
            assert!(segment
                .bytes()
                .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b)));
        }
    }

    let mut stage_count = 0;
    let mut tool_tasks = HashSet::new();
    let mut progress_tasks = HashSet::new();
    let mut log_tasks = HashSet::new();
    for event in &events {
        let corr = event.corr_id();
        let expected_corr = match event.context().model.as_deref() {
            Some("stage-model") => {
                stage_count += 1;
                stage.clone()
            }
            Some("child-model") => stage.clone().with_task(&child_id),
            Some("grandchild-model") => stage.clone().with_task(&grandchild_id),
            model => panic!("unexpected originating model {model:?}: {event:?}"),
        };
        assert_eq!(corr, &expected_corr, "{event:?}");
        match event.kind() {
            EventKind::ToolResult { id, .. } | EventKind::ToolOutputChunk { id, .. } => {
                if let Some(task) = corr.task() {
                    assert!(id.starts_with(&format!("{task}.")), "{id}");
                    tool_tasks.insert(task.to_owned());
                }
            }
            EventKind::TaskProgress { chain, .. } => {
                assert_eq!(Some(chain.as_str()), corr.task());
                progress_tasks.insert(chain.clone());
            }
            EventKind::LogLine { line } => {
                assert!(!line.contains("[task"), "{line}");
                if let Some(task) = corr.task() {
                    log_tasks.insert(task.to_owned());
                }
            }
            _ => {}
        }
    }
    assert!(stage_count > 0);
    assert_eq!(tool_tasks, tasks);
    assert_eq!(progress_tasks, tasks);
    assert_eq!(log_tasks, tasks);

    let prefixed = crate::test_support::drain_events(&mut prefix_events);
    let expected: Vec<_> = events
        .iter()
        .filter(|event| {
            matches!(
                event.context().model.as_deref(),
                Some("child-model" | "grandchild-model")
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
