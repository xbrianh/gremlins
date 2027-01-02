use crate::events::{subscribe_run, CorrId, EventKind};

#[tokio::test]
#[allow(clippy::await_holding_lock)]
async fn soft_interrupt_before_stage_emits_interrupted_terminal() {
    use super::{CancelToken, TurnRunner, TurnRunnerCfg};
    use crate::executor::supervisor::{
        run_registry::RunRegistry, session_task::spawn_session_task,
    };
    use tokio::sync::watch;

    let sandbox = crate::test_support::Sandbox::new();
    let suffix = crate::core::entropy::token_hex(8);
    let (shutdown, _) = watch::channel(false);
    let registry = Arc::new(RunRegistry::new(shutdown));
    let model = crate::model_uri::ModelURI::parse("openai/gpt-4").unwrap();
    let gremlin = crate::executor::gremlin::Gremlin::init_chat(
        &registry.reserve_chat_id().await.unwrap(),
        &model,
        "",
        sandbox.path(),
        &Default::default(),
        std::sync::Arc::new(crate::config::Config::default()),
        "test",
    )
    .await
    .unwrap();
    let id = gremlin.id().to_string();
    let checkpoint = gremlin.turn_checkpoint();
    let session = spawn_session_task(
        sandbox.join("sessions"),
        format!("sess-{suffix}"),
        registry.clone(),
        None,
    );
    assert!(session.reserve_chat_run_id(id.clone()).await);
    let lock = registry.lock_inactive(&id).await.unwrap();
    let handle = super::super::turn::spawn_chat_gremlin(
        gremlin,
        std::sync::Arc::new(lock),
        registry.clone(),
        session.clone(),
    )
    .await
    .unwrap();
    let persistent = handle.cancel.clone();
    let turn_cancel = CancelToken::new();
    let gremlin = session.take_gremlin(&id).await.unwrap();
    let producer = registry
        .admit_chat_turn(&id, &persistent, turn_cancel.clone())
        .await
        .unwrap();
    let (_subscriber, mut events) = subscribe_run(&id);
    let mut runner = TurnRunner::new(TurnRunnerCfg {
        corr_id: CorrId::new().with_run(&id).with_turn_token("setup"),
        id,
        turn: Some("setup".into()),
        turn_cancel,
        persistent,
        registry,
        session_task: session.clone(),
        done: Arc::new(watch::channel(false).0),
        notice_receipt: None,
        producer,
    });
    runner.turn_cancel.cancel();
    runner.stop_before_stage(gremlin, checkpoint).await;
    assert!(matches!(events.try_recv().unwrap().into_kind(),
        EventKind::Ended { reason } if reason == "interrupted"));
    session.teardown(true).await;
}

use std::sync::Arc;
use std::time::Duration;

use crate::clients::agent::scripted::{
    named_mock, reply_turn, request_tool_results, scripted_turn, task_call, ScriptedBackend,
    ScriptedModel,
};
use crate::clients::backend::{Backend, RunParams};
use crate::clients::error::ClientError;
use crate::clients::interactive::InteractiveSession;
use crate::clients::protocol::CompletedRun;

#[tokio::test]
#[allow(clippy::await_holding_lock)]
async fn background_notices_follow_chat_turn_delivery_and_discard() {
    for soft_interrupt in [false, true] {
        check_background_notice_delivery(soft_interrupt).await;
    }
}

#[allow(clippy::await_holding_lock)]
async fn check_background_notice_delivery(soft_interrupt: bool) {
    use crate::clients::tools::JobTable;
    use crate::clients::tools::{AgentLoopRuntime, SandboxMode};
    use crate::events::{EventContext, EventRoute};
    use crate::executor::supervisor::{
        prompt_msg::PromptMsg, run_registry::RunRegistry, session_task::spawn_session_task,
    };

    let sandbox = crate::test_support::Sandbox::new();
    let suffix = crate::core::entropy::token_hex(8);
    let model = crate::model_uri::ModelURI::parse(&format!("openai/notices-{suffix}")).unwrap();
    let prompts = Arc::new(std::sync::Mutex::new(Vec::new()));
    let interrupt_ready = soft_interrupt.then(|| Arc::new(tokio::sync::Notify::new()));
    crate::clients::client::install_test_backend(
        &model.to_string(),
        Arc::new(NoticeBackend {
            script: named_mock("notices", (0..4).map(|_| reply_turn("ok", "done"))),
            prompts: prompts.clone(),
            interrupt_ready: interrupt_ready.clone(),
        }),
    );
    let (shutdown, _) = tokio::sync::watch::channel(false);
    let registry = Arc::new(RunRegistry::new(shutdown));
    let session = spawn_session_task(
        sandbox.join("sessions"),
        format!("sess-{suffix}"),
        registry.clone(),
        None,
    );
    let chat_id = registry.reserve_chat_id().await.unwrap();
    assert!(session.reserve_chat_run_id(chat_id.clone()).await);
    let lock = registry.lock_inactive(&chat_id).await.unwrap();
    let gremlin = crate::executor::gremlin::Gremlin::init_chat(
        &chat_id,
        &model,
        "",
        sandbox.path(),
        &Default::default(),
        std::sync::Arc::new(crate::config::Config::default()),
        "test",
    )
    .await
    .unwrap();
    let commands: JobTable = gremlin.command_context(None).jobs.unwrap();
    let runtime = AgentLoopRuntime {
        max_read_tokens: crate::config::RunLimits::default().max_read_tokens,
        max_landscape_tool_tokens: None,
        route: EventRoute::new(
            CorrId::new().with_run(gremlin.id().to_string()),
            EventContext::default(),
        ),
        command_context: crate::clients::tools::CommandContext {
            cwd: Some(sandbox.path().to_path_buf()),
            command_streams: gremlin.command_context(None).command_streams,
            jobs: Some(commands.clone()),
            extra_env: None,
            base_env: None,
            max_tool_output_bytes: crate::config::RunLimits::default().max_tool_output_bytes,
        },
        tool_hooks: None,
        sandbox: SandboxMode::AllowAll,
        policy: crate::clients::tools::ToolPolicy {
            allowed_tools: None,
            ..Default::default()
        },
        task_fn: None,
        task_jobs: None,
        turn: 0,
        id_prefix: String::new(),
        event_payload_id: String::new(),
        path_context: Default::default(),
    };
    let conversation = crate::conversation::new_blank_conversation("", false, None);
    let args = r#"{"command":"while [ ! -f release ]; do sleep 0.02; done; printf finished; exit 7","timeout":1}"#;
    let outcome = crate::clients::tools::invoke_with_conversation(
        "notice-command",
        "Bash",
        &runtime,
        args,
        &crate::clients::tools::Invocation::new(
            conversation.as_ref(),
            &crate::clients::cancel::CancelToken::new(),
        ),
    )
    .await
    .unwrap();
    assert_eq!(outcome.status, crate::events::ToolStatus::Running);
    for (name, exit) in [("midturn", 8), ("unrelated", 9)] {
        let args = serde_json::json!({
            "command": format!("while [ ! -f release-{name} ]; do sleep 0.02; done; printf {name}; exit {exit}"),
            "timeout": 1,
        });
        let outcome = crate::clients::tools::invoke_with_conversation(
            name,
            "Bash",
            &runtime,
            &args.to_string(),
            &crate::clients::tools::Invocation::new(
                conversation.as_ref(),
                &crate::clients::cancel::CancelToken::new(),
            ),
        )
        .await
        .unwrap();
        assert_eq!(outcome.status, crate::events::ToolStatus::Running);
    }
    let handle = super::super::turn::spawn_chat_gremlin(
        gremlin,
        std::sync::Arc::new(lock),
        registry.clone(),
        session.clone(),
    )
    .await
    .unwrap();

    for index in 0..6 {
        if index == 2 {
            std::fs::write(sandbox.join("release"), "").unwrap();
            let receipt = tokio::time::timeout(Duration::from_secs(10), async {
                loop {
                    let (_, receipt) = commands.notices();
                    if let Some(receipt) = receipt {
                        break receipt;
                    }
                    tokio::time::sleep(Duration::from_millis(20)).await;
                }
            })
            .await
            .unwrap();
            receipt.restore();
        }
        // Backend setup failure discards a prompt carrying a finished receipt.
        let turn_model = if index == 2 {
            crate::model_uri::ModelURI::parse(&format!("unknown/notices-{suffix}")).unwrap()
        } else {
            model.clone()
        };
        let token = format!("notice-turn-{index}");
        let (_subscription, mut events) = subscribe_run(&handle.id);
        handle
            .prompt_tx
            .send(PromptMsg {
                wake_decision: None,
                text: token.clone(),
                context: String::new(),
                turn: Some(token),
                chat_model: turn_model,
                task_models: None,
                limits: Default::default(),
                clear_scratchpad: false,
                tool_hooks: None,
                system_prompt: String::new(),
                project_root: sandbox.path().to_path_buf(),
                env: Default::default(),
                requested_skills: Vec::new(),
                all_skills: Arc::new(Vec::new()),
            })
            .await
            .unwrap();
        if index == 3 {
            if let Some(ready) = &interrupt_ready {
                use crate::executor::supervisor::session_task::CancelMode;
                tokio::time::timeout(Duration::from_secs(10), async {
                    ready.notified().await;
                    session
                        .cancel_chat_turn(Some("notice-turn-3".into()), CancelMode::Soft)
                        .await;
                })
                .await
                .expect("notice delivery must reach cancellation");
            }
        }
        tokio::time::timeout(Duration::from_secs(10), async {
            loop {
                if let crate::events::Recv::Event(event) = events.recv().await {
                    let kind = event.into_kind();
                    if matches!(kind, EventKind::Done { .. } | EventKind::Ended { .. }) {
                        if index == 3 && soft_interrupt {
                            assert!(matches!(kind, EventKind::Ended { reason } if reason == "interrupted"));
                        }
                        break;
                    }
                }
            }
            while !session.is_idle_for_chat().await {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("chat turn must terminate");
    }
    let captured = prompts.lock().unwrap().clone();
    assert_eq!(captured.len(), 5);
    for prompt in &captured[..2] {
        assert!(prompt.contains("[background running;"), "{prompt}");
        assert!(!prompt.contains("background finished"));
    }
    assert!(captured[2].contains("[background finished: exit 7;"));
    assert_eq!(
        captured[3].contains("[background finished: exit 7;"),
        !soft_interrupt,
        "{}",
        captured[3]
    );
    for exit in [8, 9] {
        assert!(!captured[2].contains(&format!("[background finished: exit {exit};")));
        assert!(
            captured[3].contains(&format!("[background finished: exit {exit};")),
            "{}",
            captured[3]
        );
    }
    assert!(!captured[4].contains("background finished"));
    assert!(commands.notices().0.is_empty());
    session.teardown(true).await;
}

#[tokio::test]
#[allow(clippy::await_holding_lock)]
async fn background_notices_follow_wake_delivery() {
    use crate::clients::tools::JobTable;
    use crate::clients::tools::{AgentLoopRuntime, SandboxMode};
    use crate::events::{EventContext, EventRoute};
    use crate::executor::supervisor::{
        rpc::ReplyWriter, run_registry::RunRegistry, session::handle_session_op,
        session_task::spawn_session_task,
    };
    use serde_json::json;
    use tokio::io::{AsyncBufReadExt, BufReader};

    let suffix = crate::core::entropy::token_hex(8);
    let model_spec = format!("openai/notices-{suffix}");
    let sandbox =
        crate::test_support::Sandbox::with_config(Some(&format!("tui-model: {model_spec}\n")));
    let model = crate::model_uri::ModelURI::parse(&model_spec).unwrap();
    let prompts = Arc::new(std::sync::Mutex::new(Vec::new()));
    crate::clients::client::install_test_backend(
        &model.to_string(),
        Arc::new(NoticeBackend {
            script: named_mock("notices", [reply_turn("ok", "done")]),
            prompts: prompts.clone(),
            interrupt_ready: None,
        }),
    );
    let (shutdown, _) = tokio::sync::watch::channel(false);
    let registry = Arc::new(RunRegistry::new(shutdown));
    let session = spawn_session_task(
        sandbox.join("sessions"),
        format!("sess-{suffix}"),
        registry.clone(),
        None,
    );
    let chat_id = registry.reserve_chat_id().await.unwrap();
    assert!(session.reserve_chat_run_id(chat_id.clone()).await);
    let lock = registry.lock_inactive(&chat_id).await.unwrap();
    let gremlin = crate::executor::gremlin::Gremlin::init_chat(
        &chat_id,
        &model,
        "",
        sandbox.path(),
        &Default::default(),
        std::sync::Arc::new(crate::config::Config::default()),
        "test",
    )
    .await
    .unwrap();
    let commands: JobTable = gremlin.command_context(None).jobs.unwrap();
    let runtime = AgentLoopRuntime {
        max_read_tokens: crate::config::RunLimits::default().max_read_tokens,
        max_landscape_tool_tokens: None,
        route: EventRoute::new(
            CorrId::new().with_run(gremlin.id().to_string()),
            EventContext::default(),
        ),
        command_context: crate::clients::tools::CommandContext {
            cwd: Some(sandbox.path().to_path_buf()),
            command_streams: gremlin.command_context(None).command_streams,
            jobs: Some(commands.clone()),
            extra_env: None,
            base_env: None,
            max_tool_output_bytes: crate::config::RunLimits::default().max_tool_output_bytes,
        },
        tool_hooks: None,
        sandbox: SandboxMode::AllowAll,
        policy: crate::clients::tools::ToolPolicy {
            allowed_tools: None,
            ..Default::default()
        },
        task_fn: None,
        task_jobs: None,
        turn: 0,
        id_prefix: String::new(),
        event_payload_id: String::new(),
        path_context: Default::default(),
    };
    let conversation = crate::conversation::new_blank_conversation("", false, None);
    let args = r#"{"command":"while [ ! -f release ]; do sleep 0.02; done; printf finished; exit 7","timeout":1}"#;
    let outcome = crate::clients::tools::invoke_with_conversation(
        "notice-command",
        "Bash",
        &runtime,
        args,
        &crate::clients::tools::Invocation::new(
            conversation.as_ref(),
            &crate::clients::cancel::CancelToken::new(),
        ),
    )
    .await
    .unwrap();
    assert_eq!(outcome.status, crate::events::ToolStatus::Running);
    let handle = super::super::turn::spawn_chat_gremlin(
        gremlin,
        std::sync::Arc::new(lock),
        registry.clone(),
        session.clone(),
    )
    .await
    .unwrap();

    let (server, client) = tokio::net::UnixStream::pair().unwrap();
    let (_, output) = server.into_split();
    let writer = ReplyWriter::new(output);
    let mut replies = BufReader::new(client).lines();

    std::fs::write(sandbox.join("release"), "").unwrap();
    let receipt = tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let (_, receipt) = commands.notices();
            if let Some(receipt) = receipt {
                break receipt;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();
    receipt.restore();

    // Model a Done already delivered to the UI with cleanup still pending.
    let (finished, done) = tokio::sync::watch::channel(false);
    let cancel = super::CancelToken::new();
    session
        .set_current_turn(crate::executor::supervisor::chat::CurrentTurn {
            id: handle.id.clone(),
            turn: Some("previous".into()),
            cancel: crate::executor::supervisor::session_task::TurnCancellation::new(
                cancel.clone(),
            ),
            done,
        })
        .await;
    let cleanup = session.clone();
    tokio::spawn(async move {
        while finished.receiver_count() < 2 {
            tokio::task::yield_now().await;
        }
        cleanup.clear_current_turn(cancel).await;
        finished.send(true).unwrap();
    });

    // One wake consumes the completion; a second wake must not create a turn.
    for index in 0..2 {
        let token = format!("notice-turn-{index}");
        let (_subscription, mut events) = subscribe_run(&handle.id);
        let request = json!({
            "turn": token,
            "req_id": index,
            "context": "NOTICE_REPOSITORY_CONTEXT",
            "project_root": sandbox.path(),
            "wake": true,
        });
        tokio::time::timeout(
            Duration::from_secs(10),
            handle_session_op(
                "chat",
                &request,
                &writer,
                &crate::executor::supervisor::SessionRegistry::default(),
                &registry,
                &session,
            ),
        )
        .await
        .expect("wake admission must finish after cleanup");
        if index == 1 {
            let parked = session
                .take_gremlin(&handle.id)
                .await
                .expect("empty wake re-parks before replying");
            assert!(session.reinsert_gremlin(&handle.id, parked).await);
        }
        {
            let line = tokio::time::timeout(Duration::from_secs(10), replies.next_line())
                .await
                .expect("chat reply must arrive")
                .unwrap()
                .unwrap();
            let reply: serde_json::Value = serde_json::from_str(&line).unwrap();
            assert_eq!(reply["type"], "ok", "{reply}");
            assert_eq!(reply["req_id"], index, "{reply}");
            if reply.get("started").is_some() {
                assert_eq!(index, 1, "{reply}");
                assert_eq!(reply["started"], false, "{reply}");
                assert!(reply.get("enqueued").is_none(), "{reply}");
            } else {
                assert_eq!(reply["enqueued"], true, "{reply}");
                assert_ne!(
                    index, 1,
                    "no-turn wake must not be acknowledged as enqueued"
                );
                assert_eq!(reply["chat_run_id"], handle.id, "{reply}");
            }
        }
        assert!(
            tokio::time::timeout(Duration::from_millis(100), replies.next_line())
                .await
                .is_err(),
            "chat request received a second reply"
        );
        if index == 1 {
            assert!(events.try_recv().is_err(), "no-turn wake emitted events");
            assert!(session.get_current_turn().await.is_none());
            assert_eq!(prompts.lock().unwrap().len(), 1);
            continue;
        }
        tokio::time::timeout(Duration::from_secs(10), async {
            loop {
                if let crate::events::Recv::Event(event) = events.recv().await {
                    if matches!(
                        event.into_kind(),
                        EventKind::Done { .. } | EventKind::Ended { .. }
                    ) {
                        break;
                    }
                }
            }
            while !session.is_idle_for_chat().await {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("chat turn must terminate");
    }
    let captured = prompts.lock().unwrap().clone();
    assert_eq!(captured.len(), 1);
    let wake_prompt = &captured[0];
    let preamble = crate::executor::supervisor::chat_system_prompt::build_chat_preamble(
        "NOTICE_REPOSITORY_CONTEXT",
        "",
    );
    assert!(wake_prompt.contains(&preamble), "{wake_prompt}");
    assert!(
        wake_prompt.contains("[background finished: exit 7;"),
        "{wake_prompt}"
    );
    assert!(!wake_prompt.contains("notice-turn-0"), "{wake_prompt}");
    assert!(
        !wake_prompt.contains("---"),
        "no synthetic operator section: {wake_prompt}"
    );
    assert!(commands.notices().0.is_empty());
    session.teardown(true).await;
}

struct NoticeBackend {
    script: ScriptedModel,
    prompts: Arc<std::sync::Mutex<Vec<String>>>,
    interrupt_ready: Option<Arc<tokio::sync::Notify>>,
}

#[async_trait::async_trait]
impl Backend for NoticeBackend {
    async fn run(
        &self,
        params: RunParams,
        interactive: InteractiveSession,
    ) -> Result<CompletedRun, ClientError> {
        self.prompts.lock().unwrap().push(params.prompt.clone());
        // Fail after prompt preparation too: the artifact and its notice
        // receipt must both be discarded, then delivered again next turn.
        if params.prompt.contains("notice-turn-3") {
            let jobs = params.task_jobs.as_ref().expect("chat shares its run jobs");
            let cwd = params.cwd.as_ref().unwrap();
            std::fs::write(cwd.join("release-midturn"), "").unwrap();
            assert!(
                tokio::time::timeout(Duration::from_secs(10), jobs.table().wait_for_report())
                    .await
                    .expect("mid-turn job finishes")
            );
            let notice = jobs
                .request_notice()?
                .expect("mid-turn delivery reserves a receipt");
            assert!(notice.contains("[background finished: exit 8;"), "{notice}");
            assert!(
                !notice.contains("[background finished: exit 7;"),
                "prompt already reserved exit 7"
            );
            // This completion was never delivered; restoring this turn's receipts
            // must neither consume it nor require it to have a receipt.
            std::fs::write(cwd.join("release-unrelated"), "").unwrap();
            tokio::time::timeout(Duration::from_secs(10), async {
                while jobs.table().has_running() {
                    tokio::task::yield_now().await;
                }
            })
            .await
            .expect("unrelated job finishes without notice delivery");
            if let Some(ready) = &self.interrupt_ready {
                ready.notify_one();
                params.cancel_token.as_ref().unwrap().cancelled().await;
                return Err(ClientError::Cancelled);
            }
            return Err(ClientError::Bail {
                reason: "discard notice turn".into(),
            });
        }
        ScriptedBackend(self.script.clone())
            .run(params, interactive)
            .await
    }

    fn model(&self) -> &str {
        "notice-test"
    }

    fn resolved_params(&self) -> Option<crate::clients::params::ResolvedParams> {
        Some(Default::default())
    }
}

#[tokio::test]
#[allow(clippy::await_holding_lock)]
async fn chat_profile_scout_model_is_used_and_reset_on_reused_and_resumed_turns() {
    use crate::clients::client::install_test_backend;
    use crate::config;
    use crate::executor::supervisor::{
        chat::handle_chat, rpc::ReplyWriter, run_registry::RunRegistry,
        session_task::spawn_session_task,
    };
    use crate::test_support::Sandbox;
    use serde_json::json;
    use tokio::io::{AsyncBufReadExt, BufReader};

    let suffix = crate::core::entropy::token_hex(8);
    let parent_spec = format!("openai/chat-parent-{suffix}");
    let scout_spec = format!("openai/chat-scout-{suffix}");
    let sandbox = Sandbox::with_config(Some(&format!(
        "tui-model: profile/chat\nmodel-profiles:\n  chat:\n    model: {parent_spec}\n    task-models:\n      Scout: {scout_spec}\n"
    )));
    let parent = named_mock(
        "chat-parent",
        [
            scripted_turn([task_call("scout-profile", "Scout", "profile scout request")]),
            reply_turn("profile complete", "done"),
            scripted_turn([task_call("scout-reused", "Scout", "reused scout request")]),
            reply_turn("inherited reused scout", "scout done"),
            reply_turn("reused complete", "done"),
            scripted_turn([task_call("scout-resumed", "Scout", "resumed scout request")]),
            reply_turn("inherited resumed scout", "scout done"),
            reply_turn("resumed complete", "done"),
        ],
    );
    let scout = named_mock(
        "profile-scout",
        [reply_turn("distinct profile scout", "scout done")],
    );
    for (spec, script) in [(&parent_spec, &parent), (&scout_spec, &scout)] {
        install_test_backend(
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
    let (server, client) = tokio::net::UnixStream::pair().unwrap();
    let (_, output) = server.into_split();
    let writer = ReplyWriter::new(output);
    let mut replies = BufReader::new(client).lines();
    let mut chat_id = None;

    for (index, expected_requests) in [2, 5, 8].into_iter().enumerate() {
        if index == 1 {
            config::write_tui_model_override(sandbox.path(), &parent_spec).unwrap();
        }
        if index == 2 {
            let handle = session.get_chat_handle().await.unwrap();
            handle.cancel.cancel();
            tokio::time::timeout(Duration::from_secs(10), async {
                while !handle.is_finished() {
                    tokio::task::yield_now().await;
                }
            })
            .await
            .unwrap();
        }
        handle_chat(
            &json!({"text": format!("turn {index}"), "turn": format!("turn-{index}"), "project_root": sandbox.path()}),
            &writer, &registry, &session,
        ).await;
        let reply: serde_json::Value =
            serde_json::from_str(&replies.next_line().await.unwrap().unwrap()).unwrap();
        assert_eq!(reply["type"], "ok", "{reply}");
        let id = reply["chat_run_id"].as_str().unwrap().to_string();
        assert_eq!(
            chat_id.get_or_insert(id.clone()),
            &id,
            "chat identity must survive reuse and resume"
        );
        tokio::time::timeout(Duration::from_secs(10), async {
            loop {
                if parent.requests().len() >= expected_requests && session.is_idle_for_chat().await
                {
                    break;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("scripted chat turn must finish");
        assert_eq!(parent.requests().len(), expected_requests);
        assert_eq!(
            scout.requests().len(),
            1,
            "profile Scout must not leak into subsequent raw-model turns"
        );
    }
    let requests = parent.requests();
    for (index, marker) in [
        (1, "distinct profile scout"),
        (4, "inherited reused scout"),
        (7, "inherited resumed scout"),
    ] {
        assert!(
            request_tool_results(&requests[index])
                .iter()
                .any(|result| result.contains(marker)),
            "missing child result {marker}"
        );
    }
    assert!(format!("{:?}", scout.requests()[0]).contains("profile scout request"));
    session.teardown(true).await;
}

#[tokio::test]
#[allow(clippy::await_holding_lock)]
async fn chat_reloads_tool_output_limit_on_next_turn_without_recreating_gremlin() {
    use crate::clients::agent::scripted::read_call;
    use crate::clients::client::install_test_backend;
    use crate::executor::supervisor::{
        chat::handle_chat, rpc::ReplyWriter, run_registry::RunRegistry,
        session_task::spawn_session_task,
    };
    use crate::test_support::Sandbox;
    use serde_json::json;
    use tokio::io::{AsyncBufReadExt, BufReader};

    let suffix = crate::core::entropy::token_hex(8);
    let spec = format!("openai/chat-limits-{suffix}");
    let settings = |cap| format!("tui-model: {spec}\nmax-tool-output-bytes: {cap}\n");
    let sandbox = Sandbox::with_config(Some(&settings(256)));
    let payload = format!("cap-probe-{}", "x".repeat(1024));
    let path = sandbox.join("probe.txt");
    std::fs::write(&path, &payload).unwrap();
    let script = named_mock(
        "chat-limits",
        [
            scripted_turn([read_call("read-small", &path)]),
            reply_turn("small complete", "done"),
            scripted_turn([read_call("read-large", &path)]),
            reply_turn("large complete", "done"),
        ],
    );
    install_test_backend(
        &crate::model_uri::ModelURI::parse(&spec)
            .unwrap()
            .to_string(),
        Arc::new(ScriptedBackend(script.clone())),
    );
    let (shutdown, _) = tokio::sync::watch::channel(false);
    let registry = Arc::new(RunRegistry::new(shutdown));
    let session = spawn_session_task(
        sandbox.join("sessions"),
        format!("sess-{suffix}"),
        registry.clone(),
        None,
    );
    let (server, client) = tokio::net::UnixStream::pair().unwrap();
    let (_, output) = server.into_split();
    let writer = ReplyWriter::new(output);
    let mut replies = BufReader::new(client).lines();
    let mut chat_id = None;
    for (index, cap) in [256, 4096].into_iter().enumerate() {
        // Only the request handler may reload configuration; keep the same live task.
        std::fs::write(sandbox.join("config/settings.yaml"), settings(cap)).unwrap();
        handle_chat(
            &json!({"text": "Read probe.txt with Read", "turn": format!("limit-{index}"), "project_root": sandbox.path()}),
            &writer, &registry, &session,
        ).await;
        let reply: serde_json::Value =
            serde_json::from_str(&replies.next_line().await.unwrap().unwrap()).unwrap();
        assert_eq!(reply["type"], "ok", "{reply}");
        let id = reply["chat_run_id"].as_str().unwrap().to_owned();
        assert_eq!(chat_id.get_or_insert(id.clone()), &id);
        tokio::time::timeout(Duration::from_secs(10), async {
            while script.requests().len() < (index + 1) * 2 || !session.is_idle_for_chat().await {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("scripted chat turn must finish");
    }
    let requests = script.requests();
    assert_eq!(requests.len(), 4);
    let small = request_tool_results(&requests[1])
        .pop()
        .expect("first turn must receive the Read result");
    let large = request_tool_results(&requests[3])
        .pop()
        .expect("second turn must receive the Read result");
    assert!(small.contains("Read limit of 256 bytes"), "{small}");
    assert!(small.contains("Nothing was read."), "{small}");
    assert!(!small.contains("cap-probe-"), "{small}");
    assert_eq!(large, format!("1|{payload}"));
    session.teardown(true).await;
}

#[tokio::test]
#[allow(clippy::await_holding_lock)]
async fn chat_scratchpad_persists_until_next_request_enables_clearing() {
    use crate::clients::agent::scripted::bash_call;
    use crate::clients::client::install_test_backend;
    use crate::executor::supervisor::{
        chat::handle_chat, rpc::ReplyWriter, run_registry::RunRegistry,
        session_task::spawn_session_task,
    };
    use crate::test_support::Sandbox;
    use serde_json::json;
    use tokio::io::{AsyncBufReadExt, BufReader};

    let suffix = crate::core::entropy::token_hex(8);
    let spec = format!("openai/chat-scratchpad-{suffix}");
    let settings = format!("tui-model: {spec}\n");
    let sandbox = Sandbox::with_config(Some(&settings));
    let probe = "if test -f \"$GREMLINS_SCRATCHPAD/note\"; then cat \"$GREMLINS_SCRATCHPAD/note\"; else echo scratchpad-note-missing; fi";
    let script = named_mock(
        "chat-scratchpad",
        [
            scripted_turn([bash_call(
                "write-note",
                "printf scratchpad-distinctive-memory > \"$GREMLINS_SCRATCHPAD/note\"",
            )]),
            reply_turn("Stored the note.", "done"),
            scripted_turn([bash_call("read-note", probe)]),
            reply_turn("Read the note.", "done"),
            scripted_turn([bash_call("probe-cleared-note", probe)]),
            reply_turn("Checked the cleared note.", "done"),
        ],
    );
    install_test_backend(
        &crate::model_uri::ModelURI::parse(&spec)
            .unwrap()
            .to_string(),
        Arc::new(ScriptedBackend(script.clone())),
    );
    let (shutdown, _) = tokio::sync::watch::channel(false);
    let registry = Arc::new(RunRegistry::new(shutdown));
    let session = spawn_session_task(
        sandbox.join("sessions"),
        format!("sess-{suffix}"),
        registry.clone(),
        None,
    );
    let (server, client) = tokio::net::UnixStream::pair().unwrap();
    let (_, output) = server.into_split();
    let writer = ReplyWriter::new(output);
    let mut replies = BufReader::new(client).lines();
    let mut chat_id = None;
    for index in 0..3 {
        if index == 2 {
            std::fs::write(
                sandbox.join("config/settings.yaml"),
                format!("{settings}scratchpad: {{clear-after-chat-turn: true}}\n"),
            )
            .unwrap();
        }
        handle_chat(
            &json!({"text": "Use the scratchpad note", "turn": format!("scratchpad-{index}"), "project_root": sandbox.path()}),
            &writer, &registry, &session,
        ).await;
        let reply: serde_json::Value =
            serde_json::from_str(&replies.next_line().await.unwrap().unwrap()).unwrap();
        assert_eq!(reply["type"], "ok", "{reply}");
        let id = reply["chat_run_id"].as_str().unwrap().to_owned();
        assert_eq!(chat_id.get_or_insert(id.clone()), &id);
        tokio::time::timeout(Duration::from_secs(10), async {
            while script.requests().len() < (index + 1) * 2 || !session.is_idle_for_chat().await {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("scripted chat turn must finish");
        if index > 0 {
            let requests = script.requests();
            let results = request_tool_results(&requests[(index + 1) * 2 - 1]);
            let latest = results.last().expect("probe must return a Bash result");
            if index == 1 {
                assert!(latest.contains("scratchpad-distinctive-memory"), "{latest}");
            } else {
                assert!(latest.contains("scratchpad-note-missing"), "{latest}");
                assert!(
                    !latest.contains("scratchpad-distinctive-memory"),
                    "{latest}"
                );
            }
        }
    }
    session.teardown(true).await;
}

#[tokio::test]
#[allow(clippy::await_holding_lock)]
async fn chat_worker_inherits_user_and_project_hooks_in_requested_root() {
    use crate::clients::agent::scripted::write_call;
    use crate::clients::client::install_test_backend;
    use crate::executor::supervisor::{
        chat::handle_chat, rpc::ReplyWriter, run_registry::RunRegistry,
        session_task::spawn_session_task,
    };
    use crate::test_support::Sandbox;
    use serde_json::json;
    use tokio::io::{AsyncBufReadExt, BufReader};

    let suffix = crate::core::entropy::token_hex(8);
    let spec = format!("openai/chat-worker-hooks-{suffix}");
    let sandbox = Sandbox::with_config(Some(&format!("tui-model: {spec}\n")));
    // The requested project differs from both the sandbox and the process cwd.
    let project = sandbox.join("request-project");
    std::fs::create_dir_all(project.join(".gremlins")).unwrap();
    let project = project.canonicalize().unwrap();
    let trace = sandbox.join("hook-trace.txt");
    let hook_command = |label: &str| {
        serde_json::to_string(&format!(
            "printf '%s:%s\\n' '{label}' \"$(pwd -P)\" >> '{}'",
            trace.display()
        ))
        .unwrap()
    };
    let hooks = |source: &str| {
        format!(
            "hooks:\n  pre-tool-use:\n    - tool: Write\n      command: {}\n  post-tool-use:\n    - tool: Write\n      command: {}\n",
            hook_command(&format!("{source}-pre")),
            hook_command(&format!("{source}-post")),
        )
    };
    std::fs::write(
        sandbox.join("config/settings.yaml"),
        format!("tui-model: {spec}\n{}", hooks("user")),
    )
    .unwrap();
    std::fs::write(
        project.join(".gremlins/settings.yaml"),
        format!(
            "{}  stop:\n    - command: {}\n",
            hooks("project"),
            hook_command("parent-stop")
        ),
    )
    .unwrap();

    let parent_file = project.join("parent-output.txt");
    let child_file = project.join("worker-output.txt");
    // Write-only matching excludes the parent's Task and both Done calls.
    let script = named_mock(
        "chat-worker-hooks",
        [
            scripted_turn([write_call("parent-write", &parent_file, "parent succeeded")]),
            scripted_turn([task_call("worker", "Implement", "Write worker-output.txt")]),
            scripted_turn([write_call("worker-write", &child_file, "worker succeeded")]),
            reply_turn("worker finished", "worker done"),
            reply_turn("parent finished", "parent done"),
        ],
    );
    install_test_backend(
        &crate::model_uri::ModelURI::parse(&spec)
            .unwrap()
            .to_string(),
        Arc::new(ScriptedBackend(script.clone())),
    );
    let (shutdown, _) = tokio::sync::watch::channel(false);
    let registry = Arc::new(RunRegistry::new(shutdown));
    let session = spawn_session_task(
        sandbox.join("sessions"),
        format!("sess-{suffix}"),
        registry.clone(),
        None,
    );
    let (server, client) = tokio::net::UnixStream::pair().unwrap();
    let (_, output) = server.into_split();
    let writer = ReplyWriter::new(output);
    let mut replies = BufReader::new(client).lines();
    handle_chat(
        &json!({"text": "Write parent-output.txt, then delegate worker-output.txt to an Implement task", "turn": "hooks", "project_root": project}),
        &writer,
        &registry,
        &session,
    )
    .await;
    let reply: serde_json::Value =
        serde_json::from_str(&replies.next_line().await.unwrap().unwrap()).unwrap();
    assert_eq!(reply["type"], "ok", "{reply}");
    tokio::time::timeout(Duration::from_secs(10), async {
        while script.requests().len() < 5 || !session.is_idle_for_chat().await {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("chat and its Implement task must finish");
    assert_eq!(script.requests().len(), 5);
    assert_eq!(
        std::fs::read_to_string(&parent_file).unwrap(),
        "parent succeeded"
    );
    assert_eq!(
        std::fs::read_to_string(&child_file).unwrap(),
        "worker succeeded"
    );
    let mut expected_trace: String = ["user-pre", "project-pre", "user-post", "project-post"]
        .into_iter()
        .cycle()
        .take(8)
        .map(|label| format!("{label}:{}\n", project.display()))
        .collect();
    expected_trace.push_str(&format!("parent-stop:{}\n", project.display()));
    assert_eq!(
        std::fs::read_to_string(&trace).unwrap(),
        expected_trace,
        "tool hooks merge user before project for chat and Implement; stop runs once for the chat agent only"
    );
    assert!(
        request_tool_results(&script.requests()[4])
            .iter()
            .any(|result| result.contains("worker finished")),
        "parent must receive the Implement task's successful reply"
    );
    session.teardown(true).await;
}

#[tokio::test]
#[allow(clippy::await_holding_lock)]
async fn chat_turn_uses_request_projects_tui_model() {
    use crate::executor::supervisor::{
        chat::handle_chat, rpc::ReplyWriter, run_registry::RunRegistry,
        session_task::spawn_session_task,
    };
    use serde_json::json;
    use tokio::io::{AsyncBufReadExt, BufReader};

    let suffix = crate::core::entropy::token_hex(8);
    let spec = format!("openai/project-chat-{suffix}");
    let sandbox = crate::test_support::Sandbox::with_config(Some("tui-model: openai/user-chat\n"));
    let project = sandbox.join("request-project");
    std::fs::create_dir_all(project.join(".gremlins")).unwrap();
    std::fs::write(
        project.join(".gremlins/settings.yaml"),
        format!("tui-model: {spec}\n"),
    )
    .unwrap();
    let script = named_mock("project-chat", [reply_turn("project reply", "done")]);
    crate::clients::client::install_test_backend(
        &crate::model_uri::ModelURI::parse(&spec)
            .unwrap()
            .to_string(),
        Arc::new(ScriptedBackend(script.clone())),
    );
    let (shutdown, _) = tokio::sync::watch::channel(false);
    let registry = Arc::new(RunRegistry::new(shutdown));
    let session = spawn_session_task(
        sandbox.join("sessions"),
        format!("sess-{suffix}"),
        registry.clone(),
        None,
    );
    let (server, client) = tokio::net::UnixStream::pair().unwrap();
    let (_, output) = server.into_split();
    let writer = ReplyWriter::new(output);
    let mut replies = BufReader::new(client).lines();
    handle_chat(
        &json!({"text": "Hello", "turn": "project", "project_root": project}),
        &writer,
        &registry,
        &session,
    )
    .await;
    let reply: serde_json::Value =
        serde_json::from_str(&replies.next_line().await.unwrap().unwrap()).unwrap();
    assert_eq!(reply["type"], "ok", "{reply}");
    tokio::time::timeout(Duration::from_secs(10), async {
        while script.requests().is_empty() || !session.is_idle_for_chat().await {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("project chat turn did not finish");
    assert_eq!(script.requests().len(), 1);
    assert_eq!(
        session.get_chat_model().await.unwrap().as_deref(),
        Some(
            crate::model_uri::ModelURI::parse(&spec)
                .unwrap()
                .to_string()
                .as_str()
        )
    );
    session.teardown(true).await;
}

#[tokio::test]
#[allow(clippy::await_holding_lock)]
async fn discarded_submission_restores_compaction_observation_for_next_prompt() {
    use crate::clients::agent::scripted::{done_call, read_call, usage};
    use crate::clients::client::install_test_backend;
    use crate::executor::supervisor::{
        chat::handle_chat, rpc::ReplyWriter, run_registry::RunRegistry,
        session_task::spawn_session_task,
    };
    use crate::test_support::Sandbox;
    use rig_core::test_utils::MockStreamEvent as E;
    use serde_json::json;
    use tokio::io::{AsyncBufReadExt, BufReader};

    struct DiscardFirstSubmission {
        model: String,
        script: ScriptedModel,
        submissions: std::sync::atomic::AtomicUsize,
    }

    #[async_trait::async_trait]
    impl Backend for DiscardFirstSubmission {
        async fn run(
            &self,
            params: RunParams,
            interactive: InteractiveSession,
        ) -> Result<CompletedRun, ClientError> {
            let result = ScriptedBackend(self.script.clone())
                .run(params, interactive)
                .await;
            if self
                .submissions
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed)
                == 0
            {
                result?;
                Err(ClientError::Bail {
                    reason: "discard first submission".into(),
                })
            } else {
                result
            }
        }

        fn name(&self) -> &'static str {
            "openai"
        }

        fn model(&self) -> &str {
            &self.model
        }

        fn build_model(
            &self,
            _spec: &str,
        ) -> Option<rig_core::driver::DynModel<rig_core::operation::Completion>> {
            Some(self.script.clone().erase())
        }
        fn resolved_params(&self) -> Option<crate::clients::params::ResolvedParams> {
            Some(Default::default())
        }
    }

    let suffix = crate::core::entropy::token_hex(8);
    let spec = format!("openai/discard-compaction-{suffix}");
    let sandbox = Sandbox::with_config(Some(&format!(
        "tui-model: {spec}\ncompaction:\n  chat-threshold-tokens: 10\n"
    )));
    let path = sandbox.join("probe.txt");
    std::fs::write(&path, "retained tool history").unwrap();
    let script = named_mock(
        "discard-compaction",
        [
            vec![read_call("discard-read", &path), usage(5)],
            vec![
                E::text("discarded answer"),
                done_call("discard-done", "discarded"),
                usage(100),
            ],
            vec![read_call("kept-read-1", &path), usage(5)],
            vec![read_call("kept-read-2", &path), usage(100)],
            vec![E::text("retained-compaction-summary"), usage(5)],
            vec![
                E::text("complete answer"),
                done_call("kept-done", "complete"),
                usage(5),
            ],
        ],
    );
    install_test_backend(
        &crate::model_uri::ModelURI::parse(&spec)
            .unwrap()
            .to_string(),
        Arc::new(DiscardFirstSubmission {
            model: format!("discard-compaction-{suffix}"),
            script: script.clone(),
            submissions: std::sync::atomic::AtomicUsize::new(0),
        }),
    );
    let (shutdown, _) = tokio::sync::watch::channel(false);
    let registry = Arc::new(RunRegistry::new(shutdown));
    let session = spawn_session_task(
        sandbox.join("sessions"),
        format!("sess-{suffix}"),
        registry.clone(),
        None,
    );
    let (server, client) = tokio::net::UnixStream::pair().unwrap();
    let (_, output) = server.into_split();
    let writer = ReplyWriter::new(output);
    let mut replies = BufReader::new(client).lines();
    let mut chat_id = None;
    for (index, expected_requests) in [2, 6].into_iter().enumerate() {
        handle_chat(
            &json!({"text": format!("submission-{index}"), "turn": format!("discard-{index}"), "project_root": sandbox.path(), "env": {}}),
            &writer, &registry, &session,
        ).await;
        let reply: serde_json::Value =
            serde_json::from_str(&replies.next_line().await.unwrap().unwrap()).unwrap();
        assert_eq!(reply["type"], "ok", "{reply}");
        let id = reply["chat_run_id"].as_str().unwrap().to_owned();
        assert_eq!(chat_id.get_or_insert(id.clone()), &id);
        tokio::time::timeout(Duration::from_secs(10), async {
            while script.requests().len() < expected_requests || !session.is_idle_for_chat().await {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("submission must finish");
        assert_eq!(script.requests().len(), expected_requests);
    }
    let requests = script.requests();
    assert!(format!("{:?}", requests[2]).contains("submission-1"));
    assert!(!format!("{:?}", requests[2]).contains("retained-compaction-summary"));
    assert!(format!("{:?}", requests[5]).contains("retained-compaction-summary"));
    session.teardown(true).await;
}

#[tokio::test]
#[allow(clippy::await_holding_lock)]
async fn default_chat_text_answer_completes_once() {
    use crate::clients::client::install_test_backend;
    use crate::executor::supervisor::{
        chat::handle_chat, rpc::ReplyWriter, run_registry::RunRegistry,
        session_task::spawn_session_task,
    };
    use crate::test_support::Sandbox;
    use rig_core::test_utils::MockStreamEvent;
    use serde_json::json;
    use tokio::io::{AsyncBufReadExt, BufReader};

    let suffix = crate::core::entropy::token_hex(8);
    let spec = format!("openai/text-chat-{suffix}");
    let sandbox = Sandbox::with_config(Some(&format!("tui-model: {spec}\n")));
    let script = named_mock(
        "text-chat",
        [scripted_turn([MockStreamEvent::text(
            "The complete answer",
        )])],
    );
    install_test_backend(
        &crate::model_uri::ModelURI::parse(&spec)
            .unwrap()
            .to_string(),
        Arc::new(ScriptedBackend(script.clone())),
    );
    let (shutdown, _) = tokio::sync::watch::channel(false);
    let registry = Arc::new(RunRegistry::new(shutdown));
    let session = spawn_session_task(
        sandbox.join("sessions"),
        format!("sess-{suffix}"),
        registry.clone(),
        None,
    );
    let (_subscription, mut events) = crate::events::subscribe_all();
    let (server, client) = tokio::net::UnixStream::pair().unwrap();
    let (_, output) = server.into_split();
    let writer = ReplyWriter::new(output);
    let mut replies = BufReader::new(client).lines();
    handle_chat(
        &json!({"text": "hello", "turn": "text-only", "project_root": sandbox.path()}),
        &writer,
        &registry,
        &session,
    )
    .await;
    let reply: serde_json::Value =
        serde_json::from_str(&replies.next_line().await.unwrap().unwrap()).unwrap();
    assert_eq!(reply["type"], "ok", "{reply}");
    let id = reply["chat_run_id"].as_str().unwrap();
    tokio::time::timeout(Duration::from_secs(10), async {
        while script.requests().is_empty() || !session.is_idle_for_chat().await {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("text-only chat must complete");
    let events: Vec<_> = crate::test_support::drain_events(&mut events)
        .into_iter()
        .filter(|event| event.corr_id().run() == Some(id))
        .collect();
    let completed: Vec<_> = events
        .iter()
        .filter_map(|event| match event.kind() {
            EventKind::Done { text, summary } => Some((text.as_str(), summary.as_str())),
            _ => None,
        })
        .collect();
    assert_eq!(completed, vec![("The complete answer", "")]);
    assert!(!events
        .iter()
        .any(|event| matches!(event.kind(), EventKind::Ended { .. })));
    assert_eq!(script.requests().len(), 1);
    session.teardown(true).await;
}

#[tokio::test]
#[allow(clippy::await_holding_lock)]
async fn cancelled_turn_discard_failure_emits_failed_terminal() {
    use super::{CancelToken, TurnRunner, TurnRunnerCfg};
    use crate::executor::gremlin::{obstruct, Gremlin};
    use crate::executor::stage_boundary::StageInvocation;
    use crate::executor::supervisor::{
        chat::CurrentTurn,
        run_registry::RunRegistry,
        session_task::{spawn_session_task, CancelMode, TurnCancellation},
    };
    use gremlins_state::StoredObject;
    use tokio::sync::watch;

    struct CancelBackend;
    #[async_trait::async_trait]
    impl Backend for CancelBackend {
        async fn run(
            &self,
            params: RunParams,
            _interactive: InteractiveSession,
        ) -> Result<CompletedRun, ClientError> {
            params.cancel_token.as_ref().unwrap().cancel();
            Err(ClientError::Cancelled)
        }

        fn model(&self) -> &str {
            "discard-failure"
        }

        fn resolved_params(&self) -> Option<crate::clients::params::ResolvedParams> {
            Some(Default::default())
        }
    }

    let sandbox = crate::test_support::Sandbox::new();
    let suffix = crate::core::entropy::token_hex(8);
    let model = crate::model_uri::ModelURI::parse(&format!("openai/discard-{suffix}")).unwrap();
    crate::clients::client::install_test_backend(&model.to_string(), Arc::new(CancelBackend));
    let (shutdown, _) = watch::channel(false);
    let registry = Arc::new(RunRegistry::new(shutdown));
    let id = registry.reserve_chat_id().await.unwrap();
    let lock = registry.lock_inactive(&id).await.unwrap();
    let mut gremlin = Gremlin::init_chat(
        &id,
        &model,
        "",
        sandbox.path(),
        &Default::default(),
        Arc::new(crate::config::Config::default()),
        "test",
    )
    .await
    .unwrap();
    gremlin
        .set_pending_with_hooks("Partial turn", &model, "", None, None, Vec::new())
        .unwrap();
    let stage = gremlin.next_stage().await.unwrap();
    let session = spawn_session_task(
        sandbox.join("sessions"),
        format!("sess-{suffix}"),
        registry.clone(),
        None,
    );
    assert!(session.reserve_chat_run_id(id.clone()).await);
    let handle = super::super::turn::spawn_chat_gremlin(
        gremlin,
        std::sync::Arc::new(lock),
        registry.clone(),
        session.clone(),
    )
    .await
    .unwrap();
    let persistent = handle.cancel.clone();
    let mut gremlin = session.take_gremlin(&id).await.unwrap();
    let turn_cancel = CancelToken::new();
    gremlin.attach_cancel_token(turn_cancel.clone());
    let producer = registry
        .admit_chat_turn(&id, &persistent, turn_cancel.clone())
        .await
        .unwrap();
    let (done, finished) = watch::channel(false);
    assert!(
        session
            .set_current_turn(CurrentTurn {
                id: id.clone(),
                turn: Some("discard".into()),
                cancel: TurnCancellation::new(turn_cancel.clone()),
                done: finished.clone(),
            })
            .await
    );
    session
        .cancel_chat_turn(Some("discard".into()), CancelMode::Hard)
        .await;
    let invocation =
        StageInvocation::new_with_model(&gremlin, stage.name(), &stage, Some("discard"), None)
            .await;
    let client = gremlin.resolve_agent_client(&stage).await;
    let mut runner = TurnRunner::new(TurnRunnerCfg {
        id: id.clone(),
        turn: Some("discard".into()),
        turn_cancel,
        persistent,
        registry: registry.clone(),
        session_task: session.clone(),
        corr_id: invocation.corr_id(),
        done: Arc::new(done),
        notice_receipt: None,
        producer,
    });
    let obstruction = Arc::new(std::sync::Mutex::new(None));
    let blocked = obstruction.clone();
    let obstructed_id = id.clone();
    runner.before_accounting_flush = Some(Box::new(move || {
        Box::pin(async move {
            let uri = gremlins_state::Uri::parse(
                &crate::executor::chat_conversation::conversation_uri(1),
            )
            .unwrap();
            let guard = obstruct(&obstructed_id, StoredObject::Artifact(&uri)).await;
            *blocked.lock().unwrap() = Some(guard);
        })
    }));
    let (_subscription, mut events) = subscribe_run(&id);
    tokio::time::timeout(
        Duration::from_secs(10),
        runner.run(stage, gremlin, invocation, Some(client)),
    )
    .await
    .expect("cancelled turn cleanup must finish");
    assert!(*finished.borrow());
    let events = crate::test_support::drain_events(&mut events);
    let failures: Vec<_> = events
        .iter()
        .filter_map(|event| match event.kind() {
            EventKind::Error { message, .. } => Some(message.as_str()),
            _ => None,
        })
        .collect();
    assert_eq!(failures.len(), 1, "{events:?}");
    assert!(
        failures[0].starts_with("cancelled; failed to discard partial turn: "),
        "{}",
        failures[0]
    );
    let terminals: Vec<_> = events
        .iter()
        .filter_map(|event| match event.kind() {
            EventKind::Ended { reason } => Some(reason.as_str()),
            _ => None,
        })
        .collect();
    assert_eq!(terminals, failures);
    assert!(!events
        .iter()
        .any(|event| matches!(event.kind(), EventKind::Done { .. })));
    drop(obstruction.lock().unwrap().take());
    session.teardown(true).await;
}

#[tokio::test]
#[allow(clippy::await_holding_lock)]
async fn accounting_failure_after_done_keeps_completed_turn() {
    use super::{CancelToken, TurnRunner, TurnRunnerCfg};
    use crate::executor::gremlin::{obstruct, Gremlin};
    use crate::executor::stage_boundary::StageInvocation;
    use crate::executor::supervisor::{
        run_registry::RunRegistry, session_task::spawn_session_task,
    };
    use gremlins_state::StoredObject;
    use tokio::sync::watch;

    let sandbox = crate::test_support::Sandbox::new();
    let suffix = crate::core::entropy::token_hex(8);
    let model =
        crate::model_uri::ModelURI::parse(&format!("openai/flush-after-done-{suffix}")).unwrap();
    crate::clients::client::install_test_backend(
        &model.to_string(),
        Arc::new(ScriptedBackend(named_mock(
            "flush-after-done",
            [reply_turn("Delivered answer", "done")],
        ))),
    );
    let (shutdown, _) = watch::channel(false);
    let registry = Arc::new(RunRegistry::new(shutdown));
    let id = registry.reserve_chat_id().await.unwrap();
    let lock = registry.lock_inactive(&id).await.unwrap();
    let mut gremlin = Gremlin::init_chat(
        &id,
        &model,
        "",
        sandbox.path(),
        &Default::default(),
        Arc::new(crate::config::Config::default()),
        "test",
    )
    .await
    .unwrap();
    gremlin
        .set_pending_with_hooks("Keep this conversation", &model, "", None, None, Vec::new())
        .unwrap();
    let stage = gremlin.next_stage().await.unwrap();
    let session = spawn_session_task(
        sandbox.join("sessions"),
        format!("sess-{suffix}"),
        registry.clone(),
        None,
    );
    assert!(session.reserve_chat_run_id(id.clone()).await);
    let handle = super::super::turn::spawn_chat_gremlin(
        gremlin,
        std::sync::Arc::new(lock),
        registry.clone(),
        session.clone(),
    )
    .await
    .unwrap();
    let persistent = handle.cancel.clone();
    let mut gremlin = session.take_gremlin(&id).await.unwrap();
    let turn_cancel = CancelToken::new();
    gremlin.attach_cancel_token(turn_cancel.clone());
    let producer = registry
        .admit_chat_turn(&id, &persistent, turn_cancel.clone())
        .await
        .unwrap();
    let (done, finished) = watch::channel(false);
    let invocation =
        StageInvocation::new_with_model(&gremlin, stage.name(), &stage, Some("delivered"), None)
            .await;
    let client = gremlin.resolve_agent_client(&stage).await;
    let mut runner = TurnRunner::new(TurnRunnerCfg {
        id: id.clone(),
        turn: Some("delivered".into()),
        turn_cancel,
        persistent,
        registry: registry.clone(),
        session_task: session.clone(),
        corr_id: invocation.corr_id(),
        done: Arc::new(done),
        notice_receipt: None,
        producer,
    });
    let obstruction = Arc::new(std::sync::Mutex::new(None));
    let blocked = obstruction.clone();
    let obstructed_id = id.clone();
    runner.before_accounting_flush = Some(Box::new(move || {
        Box::pin(async move {
            let guard = obstruct(
                &obstructed_id,
                StoredObject::Blob(crate::executor::accounting::USAGE_CHECKPOINT),
            )
            .await;
            *blocked.lock().unwrap() = Some(guard);
        })
    }));
    let (_subscription, mut events) = subscribe_run(&id);
    tokio::time::timeout(
        Duration::from_secs(10),
        runner.run(stage, gremlin, invocation, Some(client)),
    )
    .await
    .expect("delivered turn cleanup must finish");
    assert!(*finished.borrow());
    let events = crate::test_support::drain_events(&mut events);
    assert_eq!(
        events
            .iter()
            .filter(|event| matches!(
                event.kind(),
                EventKind::Done { .. } | EventKind::Ended { .. }
            ))
            .count(),
        1
    );
    assert!(events.iter().any(
        |event| matches!(event.kind(), EventKind::Done { text, .. } if text == "Delivered answer")
    ));
    assert!(!events
        .iter()
        .any(|event| matches!(event.kind(), EventKind::Error { .. })));
    assert!(events.iter().any(|event| matches!(event.kind(), EventKind::SystemWarning { message, .. } if message.contains("accounting flush failed"))));
    let gremlin = session.take_gremlin(&id).await.unwrap();
    gremlin
        .assert_chat_transcript(|messages, _| {
            assert!(serde_json::to_string(&messages)
                .unwrap()
                .contains("Delivered answer"));
        })
        .await;
    assert!(session.reinsert_gremlin(&id, gremlin).await);
    drop(obstruction.lock().unwrap().take());
    session.teardown(true).await;
}
