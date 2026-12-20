use crate::clients::agent::scripted::{finished_turn, scripted_turn, LoopFixture};
use crate::config::{Hooks, StopHook, ToolHooks};
use crate::events::{subscribe_run, EventKind, LogLevel};
use crate::test_support::drain_events;
use rig_core::test_utils::MockStreamEvent;
use serde_json::json;

fn fixture(id: &str, budget: usize, command: &str) -> LoopFixture {
    let mut fixture = LoopFixture::new().identified(id);
    fixture.ctx.reminder_budget = budget;
    fixture.ctx.params.output_corr_id =
        fixture.ctx.params.output_corr_id.clone().with_stage("chat");
    fixture.ctx.params.tool_hooks = Some(ToolHooks {
        failure_policy: crate::config::HookFailurePolicy::Warn,
        project_root: fixture.path.clone(),
        settings: Hooks {
            stop: vec![StopHook {
                command: command.into(),
            }],
            ..Default::default()
        },
    });
    fixture
}

#[tokio::test]
async fn stop_hook_rejects_done_with_reason_and_receives_only_documented_fields() {
    let mut fixture = fixture(
        "stop-retries-done",
        1,
        "cat > stop-input.json; if [ ! -f checked ]; then touch checked; echo 'Review the remaining changes' >&2; exit 2; fi",
    );
    let run = fixture
        .run(
            "Finish the changes",
            [
                finished_turn("first", "draft"),
                finished_turn("second", "finished"),
            ],
        )
        .await;
    assert_eq!(run.summary.as_deref(), Some("finished"));
    fixture.assert_request_count(2, "a blocked Done gives the agent another turn");
    fixture.assert_request_text(1, "Review the remaining changes");
    let input: serde_json::Value = serde_json::from_str(
        &std::fs::read_to_string(fixture.path.join("stop-input.json")).unwrap(),
    )
    .unwrap();
    assert_eq!(
        input,
        json!({
            "hook_event_name": "stop",
            "cwd": fixture.path,
            "run_id": "stop-retries-done",
            "stage": "chat",
        })
    );
}

#[tokio::test]
async fn stop_hook_text_only_retries_end_normally_at_budget_exhaustion_with_warning() {
    let budget = 2;
    let id = "stop-text-budget";
    let mut fixture = fixture(
        id,
        budget,
        "cat >/dev/null; echo run >> stop-runs; echo 'Still needs review' >&2; exit 2",
    );
    let (_subscription, mut rx) = subscribe_run(id);
    let run = fixture
        .run(
            "Finish the changes",
            (0..=budget).map(|_| scripted_turn([MockStreamEvent::text("Finished reviewing")])),
        )
        .await;
    assert_eq!(run.text_result.as_deref(), Some("Finished reviewing"));
    fixture.assert_request_count(budget + 1, "stop retries use the shared reminder budget");
    fixture.assert_request_text(1, "Still needs review");
    assert_eq!(
        std::fs::read_to_string(fixture.path.join("stop-runs"))
            .unwrap()
            .lines()
            .count(),
        budget + 1,
    );
    assert!(drain_events(&mut rx).iter().any(|event| matches!(
        event.kind(),
        EventKind::LogLine { level: LogLevel::Warn, line, .. }
            if line.contains("Still needs review") && line.contains("budget")
    )));
}
