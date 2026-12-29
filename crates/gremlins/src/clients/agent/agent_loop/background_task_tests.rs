use super::*;
use crate::clients::agent::scripted::{
    finished_turn, named_mock, read_call, reply_turn, request_tool_results, scripted_turn,
    task_selector, LoopFixture, Scripted, ScriptedModel, Step,
};
use crate::clients::tools::{JobTable, NoticeReceipts, TaskJobs};
use crate::config::{Hook, HookFailurePolicy, Hooks, ToolHooks};
use crate::events::{subscribe_run, EventKind, TaskOutcome};
use crate::stage_spec::done_check::{DoneCheck, DoneVerdict};
use crate::task_kind::TaskKind;
use crate::test_support::{drain_events, within, EnvGuard};
use rig_core::test_utils::MockStreamEvent as Event;
use serde_json::json;
use std::sync::Mutex;
use tokio::sync::Notify;

fn gated_child(events: Vec<Event>) -> (ScriptedModel, Arc<Notify>, Arc<Notify>) {
    let started = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    let mut child = named_mock("gated-scout", []);
    child.transport = Scripted::steps([vec![
        Step::Wait {
            started: started.clone(),
            release: release.clone(),
        },
        Step::Events(events),
    ]]);
    (child, started, release)
}

fn background_call() -> Event {
    Event::tool_call(
        "background-review",
        "Task",
        json!({
            "kind": "Scout", "prompt": "Review the changes", "run_in_background": true,
        }),
    )
}

#[tokio::test]
async fn background_task_job_events_keep_the_starting_stage_route() {
    let run = format!("background-stage-route-{}", uuid::Uuid::new_v4());
    let mut fixture = LoopFixture::new().identified(&run);
    let stage = "pipeline/implement";
    let corr = fixture.ctx.params.output_corr_id.clone().with_stage(stage);
    fixture.ctx.params.output_corr_id = corr.clone();
    fixture.ctx.params.task_jobs = Some(TaskJobs::for_stage());
    let (_subscription, mut events) = subscribe_run(&run);
    let child = named_mock("scout", [reply_turn("review complete", "review complete")]);
    fixture.task_models(task_selector(TaskKind::Scout, &child, None, None));
    fixture.script([
        scripted_turn([background_call()]),
        finished_turn("held-done", "review incorporated"),
        finished_turn("accepted", "review incorporated"),
    ]);
    within(
        5,
        "background stage task completes",
        fixture.spawn("Review in background"),
    )
    .await
    .unwrap()
    .unwrap();

    let events = drain_events(&mut events);
    let jobs: Vec<_> = events
        .iter()
        .filter(|event| {
            matches!(
                event.kind(),
                EventKind::JobStarted { .. } | EventKind::JobExited { .. }
            )
        })
        .collect();
    assert_eq!(jobs.len(), 2);
    assert!(matches!(jobs[0].kind(), EventKind::JobStarted { .. }));
    assert!(matches!(jobs[1].kind(), EventKind::JobExited { .. }));
    for event in jobs {
        assert_eq!(event.corr_id().stage(), Some(stage));
        assert!(event.corr_id().matches_prefix(&corr));
    }
}

#[tokio::test]
async fn background_task_allows_edit_and_holds_done_until_report_before_assessment() {
    let mut fixture = LoopFixture::new();
    fixture.ctx.params.task_jobs = Some(TaskJobs::Owned(JobTable::new()));
    let path = fixture.file("changes.txt", "before\n");
    let assessments = Arc::new(Mutex::new(Vec::new()));
    let observed = assessments.clone();
    fixture.assess(
        0,
        DoneAssessment::new(
            [],
            Some(DoneCheck::new(move |ctx| {
                observed.lock().unwrap().push(ctx.summary);
                async { DoneVerdict::Accept }
            })),
            None,
            true,
        ),
    );
    fixture.script([
        scripted_turn([background_call()]),
        scripted_turn([Event::tool_call(
            "edit",
            "Edit",
            json!({
                "file_path": path, "edits": [{"old_string": "before", "new_string": "after"}],
            }),
        )]),
        finished_turn("premature", "not yet reviewed"),
        finished_turn("accepted", "review incorporated"),
    ]);
    let (child, started, release) = gated_child(reply_turn(
        "REVIEW_REPORT: changes look correct",
        "Scout review complete",
    ));
    fixture.task_models(task_selector(TaskKind::Scout, &child, None, None));
    let mut handle = fixture.spawn("Review in background while editing");
    within(5, "background child started", started.notified()).await;
    within(
        5,
        "Edit and first Done reached while child is gated",
        async {
            while fixture.model.requests().len() < 3 {
                tokio::task::yield_now().await;
            }
            while !request_tool_results(&fixture.model.requests()[2])
                .iter()
                .any(|text| text.contains("after"))
            {
                tokio::task::yield_now().await;
            }
        },
    )
    .await;
    assert_eq!(std::fs::read_to_string(&path).unwrap(), "after\n");
    assert!(
        tokio::time::timeout(std::time::Duration::from_millis(50), &mut handle)
            .await
            .is_err(),
        "Done must wait for the gated child"
    );
    assert_eq!(fixture.model.requests().len(), 3);
    assert!(
        assessments.lock().unwrap().is_empty(),
        "held Done must not run assessment"
    );
    release.notify_one();
    let run = within(5, "second Done accepted after report", handle)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(run.summary.as_deref(), Some("review incorporated"));
    fixture.assert_request_count(4, "held Done requires a fresh model turn");
    fixture.assert_request_text(3, "Done was not accepted");
    fixture.assert_request_text(3, "REVIEW_REPORT: changes look correct");
    fixture.assert_request_text(3, "background finished: done; task=Scout");
    assert_eq!(*assessments.lock().unwrap(), ["review incorporated"]);
}

#[tokio::test(flavor = "current_thread")]
async fn turn_limit_cancels_background_worker_and_joins_cleanup_before_error() {
    let mut env = EnvGuard::lock();
    env.set("GREMLINS_AGENT_MAX_TURNS", "2");
    let run = format!("background-turn-limit-{}", uuid::Uuid::new_v4());
    let mut fixture = LoopFixture::new().identified(&run);
    let jobs = JobTable::new();
    fixture.ctx.params.task_jobs = Some(TaskJobs::Owned(jobs.clone()));
    let (_subscription, mut events) = subscribe_run(&run);
    let (child, started, _release) = gated_child(reply_turn("never released", "unused"));
    fixture.task_models(task_selector(TaskKind::Scout, &child, None, None));
    fixture.model.transport = Scripted::steps([
        vec![Step::Events(scripted_turn([background_call()]))],
        vec![
            Step::Wait {
                started: Arc::new(Notify::new()),
                release: started,
            },
            Step::Events(finished_turn("held-done", "still waiting")),
        ],
    ]);
    let result = within(
        2,
        "turn limit cancels and joins the real child before idle timeout",
        fixture.execute(
            fixture.model.clone().erase(),
            "Review in background",
            CancelToken::new(),
            loop_opts(None),
        ),
    )
    .await;
    let rows = jobs.list();
    let events = drain_events(&mut events);
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0]["state"], "stopped");
    let terminals: Vec<_> = events
        .iter()
        .filter_map(|event| match event.kind() {
            EventKind::TaskFinished { outcome } => Some(*outcome),
            _ => None,
        })
        .collect();
    assert_eq!(terminals, [TaskOutcome::Cancelled]);
    assert!(
        matches!(result, Err(ClientError::Runtime { ref message }) if message == "exceeded max turns (2)"),
        "{result:?}"
    );
    assert_eq!(child.requests().len(), 1);
    fixture.assert_request_count(2, "turn limit forbids another request");
}

async fn assert_parent_held(
    fixture: &LoopFixture,
    handle: &mut tokio::task::JoinHandle<Result<CompletedRun, ClientError>>,
) {
    within(2, "parent reaches completion attempt", async {
        while fixture.model.requests().len() < 2 {
            tokio::task::yield_now().await;
        }
    })
    .await;
    assert!(
        tokio::time::timeout(std::time::Duration::from_millis(50), handle)
            .await
            .is_err()
    );
    fixture.assert_request_count(2, "completion waits for the gated Scout");
}

#[tokio::test]
async fn held_background_text_is_history_not_the_final_answer() {
    let mut fixture = LoopFixture::new();
    fixture.nudge_budget(0);
    fixture.ctx.params.task_jobs = Some(TaskJobs::Owned(JobTable::new()));
    let (child, started, release) =
        gated_child(reply_turn("HELD_TEXT_SCOUT_REPORT", "review complete"));
    fixture.task_models(task_selector(TaskKind::Scout, &child, None, None));
    fixture.script([
        scripted_turn([background_call()]),
        scripted_turn([Event::text("BAIL: other: premature text held")]),
        scripted_turn([]),
    ]);
    let mut handle = fixture.spawn("Review in background");
    within(2, "real Scout starts", started.notified()).await;
    assert_parent_held(&fixture, &mut handle).await;
    release.notify_one();
    let run = within(2, "empty completion after Scout report", handle)
        .await
        .unwrap()
        .unwrap();
    fixture.assert_request_count(3, "held text requires a fresh completion");
    fixture.assert_request_text(2, "BAIL: other: premature text held");
    fixture.assert_request_text(2, "HELD_TEXT_SCOUT_REPORT");
    fixture.assert_request_text(2, "Done was not accepted");
    let history = format!("{:?}", run.messages().expect("completed conversation"));
    assert!(history.contains("BAIL: other: premature text held"));
    assert!(history.contains("HELD_TEXT_SCOUT_REPORT"));
    assert!(
        run.text_result.as_deref().unwrap_or_default().is_empty(),
        "rejected prose must not become the final answer: {:?}",
        run.text_result
    );
}

#[tokio::test]
async fn background_child_fatal_hook_error_is_delivered_before_another_parent_request() {
    let mut fixture = LoopFixture::new();
    fixture.ctx.params.task_jobs = Some(TaskJobs::Owned(JobTable::new()));
    let path = fixture.file("child-only.txt", "only the Scout reads this\n");
    fixture.ctx.params.tool_hooks = Some(ToolHooks {
        failure_policy: HookFailurePolicy::Fail,
        settings: Hooks {
            pre_tool_use: vec![Hook {
                command: "printf 'BACKGROUND_CHILD_FATAL_READ_MARKER\\n' >&2; exit 1".into(),
                tool: Some("Read".into()),
            }],
            ..Hooks::default()
        },
        project_root: fixture.path.clone(),
    });
    let (child, started, release) = gated_child(scripted_turn([read_call("child-read", &path)]));
    fixture.task_models(task_selector(TaskKind::Scout, &child, None, None));
    fixture.script([
        scripted_turn([background_call()]),
        finished_turn("held-done", "wait for review"),
        finished_turn("must-not-run", "spare turn"),
    ]);
    let mut handle = fixture.spawn("Review in background");
    within(2, "real Scout starts", started.notified()).await;
    assert_parent_held(&fixture, &mut handle).await;
    release.notify_one();
    let result = within(2, "fatal child hook error reaches parent", handle)
        .await
        .unwrap();
    assert!(
        matches!(result, Err(ClientError::HookFailed { ref message }) if message.contains("BACKGROUND_CHILD_FATAL_READ_MARKER")),
        "{result:?}"
    );
    fixture.assert_request_count(2, "fatal report delivery precedes the third request");
    assert_eq!(child.requests().len(), 1);
}

#[tokio::test]
async fn borrowed_tasks_deliver_midturn_report_and_accept_done_with_another_running() {
    let _env = EnvGuard::lock();
    let mut fixture = LoopFixture::new();
    let jobs = JobTable::new();
    let receipts = NoticeReceipts::default();
    fixture.ctx.params.task_jobs = Some(TaskJobs::borrowed(jobs.clone(), receipts.clone()));
    let path = fixture.file("parent-work.txt", "parent continued working\n");
    let first_started = Arc::new(Notify::new());
    let first_release = Arc::new(Notify::new());
    let second_started = Arc::new(Notify::new());
    let second_release = Arc::new(Notify::new());
    let mut child = named_mock("two-borrowed-workers", []);
    child.transport = Scripted::steps([
        vec![
            Step::Wait {
                started: first_started.clone(),
                release: first_release.clone(),
            },
            Step::Events(reply_turn(
                "MIDTURN_BORROWED_REPORT",
                "first worker finished",
            )),
        ],
        vec![
            Step::Wait {
                started: second_started.clone(),
                release: second_release,
            },
            Step::Events(reply_turn("second worker report", "second worker finished")),
        ],
    ]);
    fixture.task_models(task_selector(TaskKind::Scout, &child, None, None));
    let parent_started = Arc::new(Notify::new());
    let parent_release = Arc::new(Notify::new());
    fixture.model.transport = Scripted::steps([
        vec![Step::Events(scripted_turn([
            background_call(),
            Event::tool_call(
                "second-background-review",
                "Task",
                json!({"kind": "Scout", "prompt": "Another review", "run_in_background": true}),
            ),
        ]))],
        vec![
            Step::Wait {
                started: parent_started.clone(),
                release: parent_release.clone(),
            },
            Step::Events(scripted_turn([read_call("parent-read", &path)])),
        ],
        vec![Step::Events(finished_turn(
            "accepted",
            "borrowed work continues",
        ))],
    ]);
    let handle = fixture.spawn("Run two background reviews while continuing the turn");
    within(5, "first borrowed worker starts", first_started.notified()).await;
    within(
        5,
        "second borrowed worker starts",
        second_started.notified(),
    )
    .await;
    within(5, "parent is midturn", parent_started.notified()).await;
    first_release.notify_one();
    within(5, "first worker publishes report", jobs.wait_for_report()).await;
    assert_eq!(fixture.model.requests().len(), 2);
    parent_release.notify_one();
    let run = within(
        5,
        "Done accepts without waiting for borrowed worker",
        handle,
    )
    .await
    .unwrap()
    .unwrap();
    fixture.assert_request_count(3, "report is delivered on the next request");
    fixture.assert_request_text(2, "MIDTURN_BORROWED_REPORT");
    assert_eq!(run.summary.as_deref(), Some("borrowed work continues"));
    let rows = jobs.list();
    assert_eq!(rows.len(), 2);
    assert_eq!(
        rows.iter().filter(|row| row["state"] == "running").count(),
        1
    );
    let (pending, _) = jobs.notices();
    assert!(
        !pending.contains("MIDTURN_BORROWED_REPORT"),
        "the delivered report is consumed: {pending}"
    );
    assert!(
        pending.contains("background running; task=Scout"),
        "the other borrowed worker still publishes running notices: {pending}"
    );
    receipts.restore();
    let (restored, _) = jobs.notices();
    assert!(restored.contains("MIDTURN_BORROWED_REPORT"));
    jobs.stop_all().await;
}

#[tokio::test]
async fn stop_job_consumes_stopped_task_report_without_hiding_another_workers_report() {
    use rig_core::completion::CompletionRequest;
    use rig_core::driver::{Exchange, Model, Opening, Transport};
    use rig_core::test_utils::{MockFrame, MockScript};

    #[derive(Clone)]
    struct Parent {
        requests: Arc<Mutex<Vec<CompletionRequest>>>,
        first_started: Arc<Notify>,
        second_started: Arc<Notify>,
    }

    impl Transport<MockScript> for Parent {
        fn send(&self, request: CompletionRequest, exchange: Exchange) -> Opening<MockFrame> {
            let mut requests = self.requests.lock().unwrap();
            let turn = requests.len();
            let mut steps = Vec::new();
            let events = match turn {
                0 => scripted_turn([background_call()]),
                1 => {
                    steps.push(Step::Wait {
                        started: Arc::new(Notify::new()),
                        release: self.first_started.clone(),
                    });
                    scripted_turn([Event::tool_call(
                        "second-background-review",
                        "Task",
                        json!({"kind": "Scout", "prompt": "Another review", "run_in_background": true}),
                    )])
                }
                2 => {
                    steps.push(Step::Wait {
                        started: Arc::new(Notify::new()),
                        release: self.second_started.clone(),
                    });
                    let results = request_tool_results(&request);
                    let id = results[0]
                        .lines()
                        .find(|line| line.starts_with("task://"))
                        .unwrap();
                    scripted_turn([Event::tool_call("stop-first", "StopJob", json!({"id": id}))])
                }
                3 => finished_turn("held-done", "wait for the remaining worker"),
                4 => finished_turn("accepted", "remaining review incorporated"),
                _ => panic!("unexpected parent request"),
            };
            requests.push(request.clone());
            drop(requests);
            steps.push(Step::Events(events));
            Transport::<MockScript>::send(&Scripted::steps([steps]), request, exchange)
        }
    }

    let _env = EnvGuard::lock();
    let mut fixture = LoopFixture::new();
    fixture.ctx.params.task_jobs = Some(TaskJobs::for_stage());
    let first_started = Arc::new(Notify::new());
    let second_started = Arc::new(Notify::new());
    let second_release = Arc::new(Notify::new());
    let mut child = named_mock("two-stoppable-workers", []);
    child.transport = Scripted::steps([
        vec![Step::Wait {
            started: first_started.clone(),
            release: Arc::new(Notify::new()),
        }],
        vec![
            Step::Wait {
                started: second_started.clone(),
                release: second_release.clone(),
            },
            Step::Events(reply_turn("REMAINING_WORKER_REPORT", "second review")),
        ],
    ]);
    fixture.task_models(task_selector(TaskKind::Scout, &child, None, None));
    let parent = Parent {
        requests: Arc::default(),
        first_started,
        second_started,
    };
    let model = Model::new(MockScript::default(), parent.clone()).erase();
    let handle = fixture.spawn_cancellable(model, "Run two background reviews", CancelToken::new());
    within(
        5,
        "StopJob returns before the remaining worker finishes",
        async {
            while parent.requests.lock().unwrap().len() < 4 {
                tokio::task::yield_now().await;
            }
        },
    )
    .await;
    let results = request_tool_results(&parent.requests.lock().unwrap()[3]);
    let first_id = results[0]
        .lines()
        .find(|line| line.starts_with("task://"))
        .unwrap();
    let second_id = results[1]
        .lines()
        .find(|line| line.starts_with("task://"))
        .unwrap();
    assert_eq!(
        results[2],
        format!(
            "background task {}: stopped",
            first_id.strip_prefix("task://").unwrap()
        )
    );
    second_release.notify_one();
    let run = within(5, "Done accepts after the remaining report", handle)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        run.summary.as_deref(),
        Some("remaining review incorporated")
    );
    let requests = parent.requests.lock().unwrap();
    assert_eq!(requests.len(), 5);
    let history = format!("{:?}", requests[4].chat_history);
    assert!(history.contains("REMAINING_WORKER_REPORT"));
    assert!(history.contains(&format!(
        "background finished: done; task=Scout; {second_id}"
    )));
    assert!(!history.contains(&format!(
        "background finished: stopped; task=Scout; {first_id}"
    )));
}
