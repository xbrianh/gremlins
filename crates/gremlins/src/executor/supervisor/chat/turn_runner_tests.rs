use crate::definition::{ChatDefinition, GremlinDefinition};
use crate::events::{emit_corr_event, subscribe_run, CorrId, EventKind, ReceiverHalf};

#[tokio::test]
async fn definition_checkpoint_restores_unexecuted_slot_and_interrupt_notice() {
    let model = crate::model_uri::ModelURI::parse("openai/gpt-4").unwrap();
    let mut definition: Box<dyn GremlinDefinition> = Box::new(ChatDefinition::new(
        "chat".into(),
        ".".into(),
        model.clone(),
        String::new(),
    ));
    definition
        .as_any_mut()
        .unwrap()
        .downcast_mut::<ChatDefinition>()
        .unwrap()
        .mark_interrupted();
    let checkpoint = definition.clone_box();
    definition
        .as_any_mut()
        .unwrap()
        .downcast_mut::<ChatDefinition>()
        .unwrap()
        .set_pending("abandoned", &model, "", None);
    assert_eq!(definition.next_stage().await.unwrap().name(), "chat-0001");
    definition = checkpoint;
    let chat = definition
        .as_any_mut()
        .unwrap()
        .downcast_mut::<ChatDefinition>()
        .unwrap();
    assert_eq!(chat.turn_count(), 0);
    assert!(chat.interrupted());
    chat.set_pending("retry", &model, "", None);
    assert_eq!(definition.next_stage().await.unwrap().name(), "chat-0001");
}

#[test]
fn bookkeeping_subscription_is_lossless_and_detached_drain_is_finite() {
    let id = format!("turn-bookkeeping-{}", crate::executor::state::token_hex(16));
    let (subscriber, mut rx) = subscribe_run(&id);
    let corr = CorrId::new().with_run(&id);
    for _ in 0..128 {
        emit_corr_event(
            &corr,
            EventKind::StreamChunk {
                text: "chunk".into(),
            },
        );
    }
    emit_corr_event(
        &corr,
        EventKind::Done {
            text: String::new(),
            summary: String::new(),
            usage: None,
        },
    );
    drop(subscriber);
    emit_corr_event(
        &corr,
        EventKind::StreamChunk {
            text: "late".into(),
        },
    );
    let pending = match &rx {
        ReceiverHalf::Lossless(rx) => rx.len(),
        _ => panic!("bookkeeping must be lossless"),
    };
    assert_eq!(pending, 129);
    let mut saw_done = false;
    for _ in 0..pending {
        saw_done |= matches!(rx.try_recv().unwrap().into_kind(), EventKind::Done { .. });
    }
    assert!(saw_done);
    assert!(rx.try_recv().is_err());
}

use std::sync::Arc;
use std::time::Duration;

use crate::clients::agent::scripted::{
    named_mock, reply_turn, request_tool_results, scripted_turn, task_call, ScriptedModel,
};
use crate::clients::backend::{Backend, RunParams};
use crate::clients::error::ClientError;
use crate::clients::interactive::InteractiveSession;
use crate::clients::protocol::CompletedRun;

struct ChatScriptBackend(ScriptedModel);

#[async_trait::async_trait]
impl Backend for ChatScriptBackend {
    async fn run(
        &self,
        params: RunParams,
        interactive: InteractiveSession,
    ) -> Result<CompletedRun, ClientError> {
        use crate::clients::agent::agent_loop::{loop_opts, run_agent_loop, RunContext};
        let prompt = params.prompt.clone();
        let cancel = params.cancel_token.clone().unwrap();
        run_agent_loop(
            self.0.clone().erase(),
            &prompt,
            RunContext::from_params(params),
            cancel,
            loop_opts(None),
            interactive,
        )
        .await
    }

    fn model(&self) -> &str {
        "chat-script"
    }

    fn resolved_params(&self) -> Option<crate::clients::params::ResolvedParams> {
        Some(Default::default())
    }

    fn build_model(
        &self,
        _: &str,
    ) -> Option<rig_core::driver::DynModel<rig_core::operation::Completion>> {
        Some(self.0.clone().erase())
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

    let suffix = crate::executor::state::token_hex(8);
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
            Arc::new(ChatScriptBackend(script.clone())),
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
            config::write_tui_model_override(&parent_spec).unwrap();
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
async fn removed_global_scout_model_is_not_restored_on_reused_chat_turn() {
    use crate::clients::client::install_test_backend;
    use crate::config;
    use crate::executor::supervisor::{
        chat::handle_chat, rpc::ReplyWriter, run_registry::RunRegistry,
        session_task::spawn_session_task,
    };
    use crate::test_support::Sandbox;
    use serde_json::json;
    use tokio::io::{AsyncBufReadExt, BufReader};

    let suffix = crate::executor::state::token_hex(8);
    let parent_spec = format!("openai/chat-parent-{suffix}");
    let scout_spec = format!("openai/chat-scout-{suffix}");
    let sandbox = Sandbox::with_config(Some(&format!(
        "tui-model: {parent_spec}\ndefault-task-models:\n  Scout: {scout_spec}\n"
    )));
    let parent = named_mock(
        "chat-parent",
        [
            scripted_turn([task_call("scout-profile", "Scout", "profile scout request")]),
            reply_turn("profile complete", "done"),
            scripted_turn([task_call("scout-reused", "Scout", "reused scout request")]),
            reply_turn("inherited reused scout", "scout done"),
            reply_turn("reused complete", "done"),
        ],
    );
    let scout = named_mock(
        "profile-scout",
        [reply_turn("distinct profile scout", "scout done")],
    );
    for (spec, script) in [(&parent_spec, &parent), (&scout_spec, &scout)] {
        install_test_backend(
            &crate::model_uri::ModelURI::parse(spec).unwrap().to_string(),
            Arc::new(ChatScriptBackend(script.clone())),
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

    for (index, expected_requests) in [2, 5].into_iter().enumerate() {
        if index == 1 {
            std::fs::write(
                sandbox.join("config/settings.yaml"),
                format!("tui-model: {parent_spec}\n"),
            )
            .unwrap();
            config::init_global().unwrap();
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
            "chat identity must survive reuse"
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
            "removed global Scout must not be restored from cached chat defaults"
        );
    }
    let requests = parent.requests();
    for (index, marker) in [(1, "distinct profile scout"), (4, "inherited reused scout")] {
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
