use std::sync::Arc;

use crate::clients::agent::scripted::{
    done_call, named_mock, usage, Scripted, ScriptedBackend, Step,
};
use crate::events::{subscribe_run, CorrId, EventKind};
use crate::executor::gremlin::Gremlin;
use crate::executor::supervisor::{
    rpc::ReplyWriter,
    run_registry::RunRegistry,
    session_task::{spawn_session_task, CancelMode, SessionTaskHandle},
};
use crate::test_support::{within, Sandbox};
use rig_core::test_utils::MockStreamEvent as E;
use serde_json::json;
use tokio::io::{AsyncBufReadExt, BufReader};
use tokio::sync::Notify;

fn background_task(id: &str) -> E {
    E::tool_call(
        id,
        "Task",
        json!({"kind": "Scout", "prompt": id, "run_in_background": true}),
    )
}

async fn idle(session: &SessionTaskHandle) {
    within(10, "chat cleanup must finish", async {
        while !session.is_idle_for_chat().await {
            tokio::task::yield_now().await;
        }
    })
    .await;
}

async fn prompt_tokens(session: &SessionTaskHandle, id: &str) -> u64 {
    let gremlin = session.take_gremlin(id).await.unwrap();
    gremlin.flush_accounting().await.unwrap();
    let tokens = gremlin
        .usage_ledger()
        .await
        .unwrap()
        .totals(&[CorrId::new().with_run(id)])
        .prompt_tokens
        .unwrap();
    assert!(session.reinsert_gremlin(id, gremlin).await);
    tokens
}

#[tokio::test]
#[allow(clippy::await_holding_lock)]
async fn chat_background_tasks_outlive_done_and_soft_interrupt_until_run_stop() {
    let suffix = crate::core::entropy::token_hex(8);
    let parent_spec = format!("openai/chat-jobs-parent-{suffix}");
    let child_spec = format!("openai/chat-jobs-child-{suffix}");
    let sandbox = Sandbox::with_config(Some(&format!(
        "scratchpad: {{clear-after-chat-turn: true}}\ntui-model: profile/jobs\nmodel-profiles:\n  jobs:\n    model: {parent_spec}\n    task-models:\n      Scout: {child_spec}\n"
    )));
    let first_started = Arc::new(Notify::new());
    let first_release = Arc::new(Notify::new());
    let second_started = Arc::new(Notify::new());
    let parent_waiting = Arc::new(Notify::new());
    let mut child = named_mock("chat-jobs-child", []);
    child.transport = Scripted::steps([
        vec![
            Step::Wait {
                started: first_started.clone(),
                release: first_release.clone(),
            },
            Step::Events(vec![
                E::text("LATE_SCOUT_REPORT {kind}"),
                done_call("first-worker-done", "late worker finished"),
                usage(700),
            ]),
        ],
        vec![
            Step::Wait {
                started: second_started.clone(),
                release: Arc::new(Notify::new()),
            },
            Step::Events(vec![
                done_call("never-released-worker", "unused"),
                usage(900),
            ]),
        ],
    ]);
    let mut parent = named_mock("chat-jobs-parent", []);
    parent.transport = Scripted::steps([
        vec![Step::Events(vec![
            background_task("first-review"),
            usage(10),
        ])],
        vec![Step::Events(vec![
            E::text("Parent finished before the worker"),
            done_call("first-parent-done", "parent done"),
            usage(20),
        ])],
        vec![Step::Events(vec![
            E::text("Received the late worker report"),
            done_call("wake-done", "wake done"),
            usage(30),
        ])],
        vec![Step::Events(vec![
            background_task("second-review"),
            usage(40),
        ])],
        vec![
            Step::Wait {
                started: parent_waiting.clone(),
                release: Arc::new(Notify::new()),
            },
            Step::Events(vec![
                done_call("never-released-parent", "unused"),
                usage(1000),
            ]),
        ],
    ]);
    for (spec, script) in [(&parent_spec, &parent), (&child_spec, &child)] {
        crate::clients::client::install_test_backend(
            &crate::model_uri::ModelURI::parse(spec).unwrap().to_string(),
            Arc::new(ScriptedBackend(script.clone())),
        );
    }
    let (shutdown, _) = tokio::sync::watch::channel(false);
    let registry = Arc::new(RunRegistry::new(shutdown));
    let session = spawn_session_task(
        sandbox.join("sessions"),
        format!("sess-{suffix}"),
        registry.clone(),
        None,
    );
    let id = registry.reserve_chat_id().await.unwrap();
    assert!(session.reserve_chat_run_id(id.clone()).await);
    let lock = registry.lock_inactive(&id).await.unwrap();
    let gremlin = Gremlin::init_chat(
        &id,
        &crate::model_uri::ModelURI::parse(&parent_spec).unwrap(),
        "",
        sandbox.path(),
        &Default::default(),
        Arc::new(crate::config::Config::default()),
        "test",
    )
    .await
    .unwrap();
    let scratchpad_probe = gremlin.ensure_scratchpad().unwrap().join("worker-note");
    let jobs = gremlin.command_context(None).jobs.unwrap();
    let persisted_tokens = gremlin.bind_prompt_tokens_assertion();
    super::spawn_chat_gremlin(
        gremlin,
        std::sync::Arc::new(lock),
        registry.clone(),
        session.clone(),
    )
    .await
    .unwrap();
    let (_subscription, mut events) = subscribe_run(&id);
    let (server, client) = tokio::net::UnixStream::pair().unwrap();
    let (_, output) = server.into_split();
    let writer = ReplyWriter::new(output);
    let mut replies = BufReader::new(client).lines();

    super::handle_chat(
        &json!({"text": "Start a background review", "turn": "first", "project_root": sandbox.path()}),
        &writer, &registry, &session,
    ).await;
    let reply: serde_json::Value = serde_json::from_str(
        &within(10, "first chat reply", replies.next_line())
            .await
            .unwrap()
            .unwrap(),
    )
    .unwrap();
    assert_eq!(reply["type"], "ok", "{reply}");
    within(
        10,
        "first worker reaches its gate",
        first_started.notified(),
    )
    .await;
    idle(&session).await;
    assert_eq!(jobs.list()[0]["state"], "running");
    assert_eq!(prompt_tokens(&session, &id).await, 30);
    std::fs::write(&scratchpad_probe, "shared worker state").unwrap();
    let first_events = crate::test_support::drain_events(&mut events);
    assert!(first_events
        .iter()
        .any(|event| matches!(event.kind(), EventKind::Done { .. })
            && event.corr_id().task().is_none()
            && event.corr_id().turn_token() == Some("first")));
    assert!(!first_events
        .iter()
        .any(|event| matches!(event.kind(), EventKind::JobExited { .. })));

    first_release.notify_one();
    assert!(within(10, "late worker completes", jobs.wait_for_report()).await);
    let completed = crate::test_support::drain_events(&mut events);
    let exited = completed
        .iter()
        .find(|event| {
            matches!(event.kind(),
                EventKind::JobExited { kind, state, .. } if kind == "task" && state == "done"
            )
        })
        .expect("completion publishes a task job exit");
    assert_eq!(exited.corr_id().run(), Some(id.as_str()));
    assert_eq!(exited.corr_id().turn_token(), Some("first"));
    let started = first_events
        .iter()
        .find(|event| matches!(event.kind(), EventKind::JobStarted { kind, .. } if kind == "task"))
        .expect("launch publishes a task job start");
    assert_eq!(exited.corr_id(), started.corr_id());
    assert_eq!(exited.context(), started.context());
    assert!(exited.corr_id().task().is_none());
    assert_eq!(prompt_tokens(&session, &id).await, 730);
    assert_eq!(
        parent.requests().len(),
        2,
        "job completion alone cannot start a model turn"
    );

    super::handle_chat(
        &json!({"wake": true, "turn": "wake", "project_root": sandbox.path()}),
        &writer,
        &registry,
        &session,
    )
    .await;
    let reply: serde_json::Value = serde_json::from_str(
        &within(10, "wake reply", replies.next_line())
            .await
            .unwrap()
            .unwrap(),
    )
    .unwrap();
    assert_eq!(reply["enqueued"], true, "{reply}");
    within(10, "wake reaches the scripted model", async {
        while parent.requests().len() < 3 {
            tokio::task::yield_now().await;
        }
    })
    .await;
    idle(&session).await;
    assert_eq!(parent.requests().len(), 3);
    let request = format!("{:?}", parent.requests()[2]);
    assert!(
        request.contains("background finished: done; task=Scout"),
        "{request}"
    );
    assert!(request.contains("LATE_SCOUT_REPORT {kind}"), "{request}");
    assert_eq!(prompt_tokens(&session, &id).await, 760);
    assert!(
        !scratchpad_probe.exists(),
        "finished unreported jobs must not prevent scratchpad clearing"
    );
    assert!(
        jobs.notices().0.is_empty(),
        "wake consumes the finished receipt"
    );

    super::handle_chat(
        &json!({"text": "Start another background review", "turn": "second", "project_root": sandbox.path()}),
        &writer, &registry, &session,
    ).await;
    let reply: serde_json::Value = serde_json::from_str(
        &within(10, "second chat reply", replies.next_line())
            .await
            .unwrap()
            .unwrap(),
    )
    .unwrap();
    assert_eq!(reply["type"], "ok", "{reply}");
    within(
        10,
        "second worker reaches its gate",
        second_started.notified(),
    )
    .await;
    within(
        10,
        "second parent reaches its gate",
        parent_waiting.notified(),
    )
    .await;
    session
        .cancel_chat_turn(Some("second".into()), CancelMode::Soft)
        .await;
    idle(&session).await;
    assert!(registry.contains_run(&id).await);
    assert_eq!(
        jobs.list()
            .iter()
            .filter(|row| row["state"] == "running")
            .count(),
        1,
        "soft interruption must not stop the run-owned worker"
    );
    assert_eq!(prompt_tokens(&session, &id).await, 800);
    let interrupted = crate::test_support::drain_events(&mut events);
    assert!(interrupted.iter().any(|event| matches!(event.kind(),
        EventKind::Ended { reason } if reason == "interrupted"
    ) && event.corr_id().turn_token() == Some("second")));

    assert!(within(
        10,
        "run stop joins the gated worker",
        registry.stop_run(&id)
    )
    .await
    .is_some());
    assert!(!registry.contains_run(&id).await);
    assert!(!jobs.list().iter().any(|row| row["state"] == "running"));
    assert!(jobs.list().iter().any(|row| row["state"] == "stopped"));
    persisted_tokens(800).await;
    assert_eq!(child.requests().len(), 2);
    assert_eq!(parent.requests().len(), 5);
    session.teardown(true).await;
}
