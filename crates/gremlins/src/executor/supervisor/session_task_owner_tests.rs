use super::super::create_chat_gremlin;
use super::*;
use crate::model_uri::ModelURI;
use std::future::Future;
use std::sync::atomic::AtomicBool;
use std::time::Duration;

struct DriverBackend {
    entered: mpsc::UnboundedSender<()>,
    release: Mutex<Option<oneshot::Receiver<()>>>,
    panic: bool,
}

#[async_trait::async_trait]
impl crate::clients::backend::Backend for DriverBackend {
    async fn run(
        &self,
        _: crate::clients::backend::RunParams,
        _: crate::clients::interactive::InteractiveSession,
    ) -> Result<crate::clients::protocol::CompletedRun, crate::clients::backend::ClientError> {
        let release = self.release.lock().unwrap().take().unwrap();
        self.entered.send(()).unwrap();
        release.await.unwrap();
        assert!(!self.panic, "scripted lost chat worker");
        Ok(serde_json::from_value(serde_json::json!({
            "exit_code": 0, "text_result": "complete"
        }))
        .unwrap())
    }

    fn model(&self) -> &str {
        "driver-race"
    }
}

async fn real_driver_race(panic: bool) {
    use crate::events::{subscribe_run, EventKind, Recv};
    use crate::executor::gremlin::GremlinView;
    use crate::executor::supervisor::{chat::spawn_chat_gremlin, prompt_msg::PromptMsg};
    use crate::test_support::within;

    let sandbox = crate::test_support::Sandbox::new();
    let (shutdown, _) = watch::channel(false);
    let registry = Arc::new(RunRegistry::new(shutdown));
    let actual = spawn_session_task(
        sandbox.path().into(),
        "sess-driver-race".into(),
        registry.clone(),
        None,
    );
    let (tx, mut rx) = mpsc::unbounded_channel();
    let session = SessionTaskHandle::new(tx);
    let (parking_tx, mut parking_rx) = mpsc::unbounded_channel();
    let (turn_tx, mut turn_rx) = mpsc::unbounded_channel();
    let (clear_tx, mut clear_rx) = mpsc::unbounded_channel();
    let target = actual.clone();
    let mailbox = tokio::spawn(async move {
        let mut initial_parking = true;
        let mut accepted_cancel = None;
        while let Some(msg) = rx.recv().await {
            match msg {
                SessionTaskMsg::AddChatId { id, respond } => {
                    let _ = respond.send(target.add_chat_id(&id).await);
                }
                SessionTaskMsg::ReinsertGremlin { .. } if !initial_parking => {
                    parking_tx
                        .send(msg)
                        .unwrap_or_else(|_| panic!("test parking receiver closed"));
                }
                SessionTaskMsg::ReinsertGremlin {
                    id,
                    gremlin,
                    respond,
                } => {
                    initial_parking = false;
                    let _ = respond.send(target.reinsert_gremlin(&id, gremlin).await);
                }
                SessionTaskMsg::ChatHandleOp {
                    op: ChatHandleOp::Set(handle),
                    respond,
                } => {
                    let reply = target.chat_handle_op(ChatHandleOp::Set(handle)).await;
                    let _ = respond.send(reply);
                }
                SessionTaskMsg::TakeGremlin { id, respond } => {
                    let _ = respond.send(target.take_gremlin(&id).await);
                }
                SessionTaskMsg::SetCurrentTurn { turn, respond } => {
                    let cancel = turn.cancel.clone();
                    let done = turn.done.clone();
                    let accepted = target.set_current_turn(turn).await;
                    if accepted {
                        accepted_cancel = Some(cancel.clone());
                        turn_tx.send((cancel, done)).unwrap();
                    }
                    let _ = respond.send(accepted);
                }
                SessionTaskMsg::ClearCurrentTurn { cancel, respond } => {
                    let matches = accepted_cancel
                        .as_ref()
                        .is_some_and(|accepted| Arc::ptr_eq(accepted, &cancel));
                    target.clear_current_turn(cancel.clone()).await;
                    if matches {
                        accepted_cancel = None;
                        clear_tx.send(cancel).unwrap();
                    }
                    let _ = respond.send(matches);
                }
                _ => panic!("unexpected real driver session operation"),
            }
        }
    });
    let id = registry.reserve_chat_id().await.unwrap();
    let model = format!(
        "model://anthropic/driver-race-{}",
        crate::executor::state::token_hex(8)
    );
    let (entered, mut entered_rx) = mpsc::unbounded_channel();
    let (release, released) = oneshot::channel();
    crate::clients::client::install_test_backend(
        &model,
        Arc::new(DriverBackend {
            entered,
            release: Mutex::new(Some(released)),
            panic,
        }),
    );
    let model = ModelURI::parse(&model).unwrap();
    let gremlin = create_chat_gremlin(
        &id,
        &model,
        "helpful",
        sandbox.path(),
        &HashMap::new(),
        Arc::new(crate::config::Config::default()),
    )
    .unwrap();
    let view = GremlinView::from(&id).unwrap();
    let (_subscriber, mut events) = subscribe_run(&id);
    let handle = within(
        10,
        "spawn real chat driver",
        spawn_chat_gremlin(gremlin, registry.clone(), session),
    )
    .await
    .unwrap();
    assert!(
        handle
            .send(PromptMsg {
                wake_decision: None,
                text: "run scripted turn".into(),
                context: String::new(),
                turn: Some("race-turn".into()),
                chat_model: model,
                task_models: None,
                limits: Default::default(),
                clear_scratchpad: false,
                tool_hooks: None,
                system_prompt: "helpful".into(),
                project_root: sandbox.path().into(),
                env: HashMap::new(),
                requested_skills: Vec::new(),
                all_skills: Arc::new(Vec::new()),
            })
            .await
    );
    within(10, "backend entered", entered_rx.recv())
        .await
        .unwrap();
    let (cancel, mut done) = within(10, "current turn installed", turn_rx.recv())
        .await
        .unwrap();
    assert!(!*done.borrow());
    assert!(!view.is_finished());
    release.send(()).unwrap();

    if !panic {
        let parking = within(10, "post-stage parking request", parking_rx.recv())
            .await
            .unwrap();
        let mut stop = Box::pin(registry.stop_run(&id));
        std::future::poll_fn(|cx| {
            assert!(
                stop.as_mut().poll(cx).is_pending(),
                "stop must wait for runner cleanup"
            );
            std::task::Poll::Ready(())
        })
        .await;
        assert!(!registry.contains_run(&id).await);
        assert!(!view.is_finished());
        assert!(!*done.borrow());
        let SessionTaskMsg::ReinsertGremlin {
            id: parked_id,
            gremlin,
            respond,
        } = parking
        else {
            unreachable!();
        };
        assert_eq!(parked_id, id);
        assert!(
            !within(
                10,
                "reject parking after removal",
                actual.reinsert_gremlin(&id, gremlin)
            )
            .await
        );
        respond.send(false).unwrap();
        within(10, "stop finishes after cleanup", stop).await;
    }
    within(10, "turn completion", done.wait_for(|done| *done))
        .await
        .unwrap();
    let cleared = within(10, "matching current turn clear", clear_rx.recv())
        .await
        .unwrap();
    assert!(Arc::ptr_eq(&cancel, &cleared));
    assert!(actual.get_current_turn().await.is_none());
    assert!(!registry.contains_run(&id).await);
    assert!(view.is_finished());
    assert!(actual.get_chat_gremlin_keys().await.is_empty());
    if panic {
        let mut failure = false;
        within(10, "lost worker failure and Ended", async {
            loop {
                let Recv::Event(event) = events.recv().await else {
                    panic!("event bus closed")
                };
                match event.into_kind() {
                    EventKind::Error { message, turn } => {
                        assert_eq!(turn.as_deref(), Some("race-turn"));
                        assert_eq!(message, "agent panicked");
                        failure = true;
                    }
                    EventKind::Ended { reason } => {
                        assert!(failure);
                        assert_eq!(reason, "agent panicked");
                        break;
                    }
                    EventKind::Done { .. } => panic!("lost worker cannot succeed"),
                    _ => {}
                }
            }
        })
        .await;
        assert!(parking_rx.try_recv().is_err());
    }
    actual.teardown(true).await;
    mailbox.abort();
    let _ = mailbox.await;
}

#[tokio::test]
async fn real_driver_stop_waits_for_post_stage_parking_and_matching_clear() {
    real_driver_race(false).await;
}

#[tokio::test]
async fn real_driver_lost_worker_releases_producer_before_self_stop() {
    real_driver_race(true).await;
}

#[tokio::test]
async fn teardown_releases_resources_waits_for_turn_and_reaps_owned_run() {
    use crate::executor::state::AttemptPin;

    let _sandbox = crate::test_support::Sandbox::new();
    for abort_listener in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let (shutdown, _) = watch::channel(false);
        let registry = Arc::new(RunRegistry::new(shutdown));
        let id = registry.reserve_chat_id().await.unwrap();
        let gremlin = create_chat_gremlin(
            &id,
            &ModelURI::parse("openai/echo").unwrap(),
            "helpful",
            dir.path(),
            &HashMap::new(),
            std::sync::Arc::new(crate::config::Config::default()),
        )
        .unwrap();
        let pin = AttemptPin::select(&id);
        pin.assert_worker_backing(&gremlin.state);
        let cancel = CancelToken::new();
        let gremlin = registry
            .register_chat_gremlin(id.clone(), gremlin, cancel.clone())
            .await;
        pin.assert_worker_backing(&gremlin.state);
        let mut state = SessionState::new("sess-teardown-owner".into());
        state.state_root = dir.path().into();
        state.chat_ids.insert(id.clone());
        state.reserved_chat_run_id = Some(id.clone());
        state.chat_gremlins.insert(id.clone(), gremlin);
        let (closed, closed_rx) = watch::channel(false);
        let claim = Arc::new(InputClaim {
            claim: Mutex::new(Some(registry.claim_controller(&id, "execution").unwrap())),
            closed,
        });
        state.input_claims.push(Arc::downgrade(&claim));
        let listener = tokio::spawn(std::future::pending::<()>());
        let listener_abort = listener.abort_handle();
        state.listener_task = Some(listener);
        let aux = tokio::spawn(std::future::pending::<()>());
        let aux_abort = aux.abort_handle();
        state.aux_sockets.push(aux);
        let turn_cancel = CancelToken::new();
        let (done, done_rx) = watch::channel(false);
        state.current_turn = Some(CurrentTurn {
            id: id.clone(),
            turn: None,
            cancel: turn_cancel.clone(),
            done: done_rx,
            hard: Arc::new(AtomicBool::new(false)),
        });
        // The main reader marks closure before requesting teardown on EOF.
        state.closed = !abort_listener;
        assert!(!state.torn_down);
        let job = state.take_teardown(abort_listener).unwrap();
        assert!(state.closed && state.torn_down);
        assert!(state.take_teardown(abort_listener).is_none());
        assert!(state.chat_ids.is_empty() && state.chat_gremlins.is_empty());
        assert!(state.reserved_chat_run_id.is_none() && state.current_turn.is_none());
        assert!(*closed_rx.borrow());
        assert!(claim.claim.lock().unwrap().is_none());
        assert!(registry.claim_controller(&id, "execution").is_ok());
        assert!(turn_cancel.is_cancelled());
        let teardown = tokio::spawn(complete_teardown(job, registry.clone()));
        tokio::time::timeout(Duration::from_secs(5), async {
            while !aux_abort.is_finished() {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        assert!(!teardown.is_finished());
        assert!(registry.contains_run(&id).await);
        if abort_listener {
            tokio::time::timeout(Duration::from_secs(5), async {
                while !listener_abort.is_finished() {
                    tokio::task::yield_now().await;
                }
            })
            .await
            .unwrap();
        } else {
            assert!(!listener_abort.is_finished());
            listener_abort.abort();
        }
        done.send(true).unwrap();
        tokio::time::timeout(Duration::from_secs(5), teardown)
            .await
            .unwrap()
            .unwrap();
        assert!(cancel.is_cancelled());
        assert!(!registry.contains_run(&id).await);
        pin.assert_recorded_stopped();
    }
}

#[tokio::test]
async fn nested_stage_input_requires_exact_path() {
    use crate::{
        builders::{agent::AgentBuilder, composite::SequenceBuilder},
        clients::{
            backend::{Backend, ClientError, RunParams},
            client::install_test_backend,
            execution_input::{Delivery, InputCommand},
            interactive::InteractiveSession,
            protocol::CompletedRun,
        },
        events::{emit_corr_event, EventKind},
        executor::test_harness::GremlinBuilder,
        test_support::{within, Subscription},
    };
    use serde_json::json;

    struct InputBackend;
    #[async_trait::async_trait]
    impl Backend for InputBackend {
        async fn run(
            &self,
            params: RunParams,
            mut interactive: InteractiveSession,
        ) -> Result<CompletedRun, ClientError> {
            emit_corr_event(
                &params.output_corr_id,
                EventKind::StreamChunk {
                    text: "nested agent ready".into(),
                },
            );
            let input = within(
                10,
                "nested agent receives correction",
                interactive.next_input(),
            )
            .await
            .expect("live agent input");
            let InputCommand::Correction(correction) = input else {
                panic!("expected correction");
            };
            assert_eq!(correction.request_id, "nested-correction");
            assert_eq!(correction.text, "inspect this plan");
            correction.incorporate(|_, _| {});
            Ok(serde_json::from_value(json!({"exit_code": 0, "text_result": "received"})).unwrap())
        }
        fn model(&self) -> &str {
            "nested-input-test"
        }
    }

    let model = format!(
        "model://anthropic/nested-input-{}",
        crate::executor::state::token_hex(8)
    );
    install_test_backend(&model, Arc::new(InputBackend));
    let agent = AgentBuilder::new("plan")
        .model(ModelURI::parse(&model).unwrap())
        .prompt("wait for input")
        .build()
        .unwrap();
    let nested = SequenceBuilder::new("inspect")
        .stage(agent)
        .build()
        .unwrap();
    let (_sandbox, gremlin) = GremlinBuilder::new([nested]).random_id().build();
    let mut bus = Subscription::for_run(&gremlin);
    let dir = tempfile::tempdir().unwrap();
    let (shutdown, _) = watch::channel(false);
    let registry = Arc::new(RunRegistry::new(shutdown));
    let claim = registry
        .claim_inactive_run(gremlin.id.as_str())
        .await
        .unwrap();
    let launched = registry.launch_claimed_child(claim, gremlin).await.unwrap();
    // Backend readiness follows the executor's real inbox registration.
    let events = bus
        .until(
            "nested agent ready",
            |kind| matches!(kind, EventKind::StreamChunk { text } if text == "nested agent ready"),
        )
        .await;
    let identity = events.last().unwrap().corr_id();
    assert_eq!(identity.stage(), Some("inspect.plan"));
    let run_id = identity.run().unwrap();
    let stage_run_id = identity.stage_run_id().unwrap();
    let session = spawn_session_task(
        dir.path().into(),
        "sess-nested-owner".into(),
        registry.clone(),
        None,
    );
    let request = |stage: &str| {
        json!({
            "op": "input",
            "target": format!("r:{run_id}:s:{stage}:x:{stage_run_id}"),
            "req_id": "bind"
        })
    };
    for stage in ["plan", "other.plan"] {
        let error = session.bind_input(&request(stage)).await.err().unwrap();
        assert!(
            error["message"]
                .as_str()
                .unwrap()
                .contains("execution input is unavailable"),
            "{stage}: {error}"
        );
    }
    let bound = session
        .bind_input(&request(identity.stage().unwrap()))
        .await
        .unwrap();
    let receipt = bound
        .sender
        .try_send("nested-correction".into(), "inspect this plan".into())
        .unwrap();
    assert_eq!(
        within(10, "nested correction delivered", receipt)
            .await
            .unwrap(),
        Delivery::Delivered
    );
    let (state, child) = within(10, "nested run finishes", launched.wait()).await;
    assert_eq!(state.status, "done");
    assert!(child.is_some());
    session.teardown(true).await;
    registry.stop_run(run_id).await;
}

#[tokio::test]
async fn chat_model_prefers_seeded_parked_model_then_live_fallback() {
    let _sandbox = crate::test_support::Sandbox::new();
    let dir = tempfile::tempdir().unwrap();
    let (shutdown, _) = watch::channel(false);
    let registry = Arc::new(RunRegistry::new(shutdown));
    let mut state = SessionState::new("sess-model-owner".into());
    assert_eq!(state.session_chat_model(&registry).await, None);
    let id = registry.reserve_chat_id().await.unwrap();
    let live = create_chat_gremlin(
        &id,
        &ModelURI::parse("openai/echo").unwrap(),
        "helpful",
        dir.path(),
        &HashMap::new(),
        std::sync::Arc::new(crate::config::Config::default()),
    )
    .unwrap();
    {
        let store = live.state.store_ref();
        let checkpoint = store.read_checkpoint().expect("read fixture checkpoint");
        let mut candidate = checkpoint
            .decode_object()
            .expect("decode fixture checkpoint");
        candidate.insert("model".into(), serde_json::json!("openai/live"));
        let bytes = serde_json::to_vec(&candidate).expect("serialize fixture checkpoint");
        assert_eq!(
            store
                .replace_checkpoint(checkpoint.version(), &bytes)
                .expect("replace fixture checkpoint"),
            crate::executor::state::contracts::CheckpointWrite::Applied
        );
    }
    let live = registry
        .register_chat_gremlin(id.clone(), live, CancelToken::new())
        .await;
    let parked_id = registry.reserve_chat_id().await.unwrap();
    let parked = create_chat_gremlin(
        &parked_id,
        &ModelURI::parse("openai/echo").unwrap(),
        "helpful",
        dir.path(),
        &HashMap::new(),
        std::sync::Arc::new(crate::config::Config::default()),
    )
    .unwrap();
    {
        let store = parked.state.store_ref();
        let checkpoint = store.read_checkpoint().expect("read fixture checkpoint");
        let mut candidate = checkpoint
            .decode_object()
            .expect("decode fixture checkpoint");
        candidate.insert("model".into(), serde_json::json!("openai/parked"));
        let bytes = serde_json::to_vec(&candidate).expect("serialize fixture checkpoint");
        assert_eq!(
            store
                .replace_checkpoint(checkpoint.version(), &bytes)
                .expect("replace fixture checkpoint"),
            crate::executor::state::contracts::CheckpointWrite::Applied
        );
    }
    state.chat_gremlins.insert(id.clone(), parked);
    assert_eq!(
        state.session_chat_model(&registry).await.as_deref(),
        Some("openai/parked")
    );
    {
        let store = state.chat_gremlins[&id].state.store_ref();
        let checkpoint = store.read_checkpoint().expect("read fixture checkpoint");
        let mut candidate = checkpoint
            .decode_object()
            .expect("decode fixture checkpoint");
        candidate.insert("model".into(), serde_json::json!(""));
        let bytes = serde_json::to_vec(&candidate).expect("serialize fixture checkpoint");
        assert_eq!(
            store
                .replace_checkpoint(checkpoint.version(), &bytes)
                .expect("replace fixture checkpoint"),
            crate::executor::state::contracts::CheckpointWrite::Applied
        );
    }
    assert_eq!(
        state.session_chat_model(&registry).await.as_deref(),
        Some("openai/live")
    );
    state.chat_gremlins.clear();
    let (_, done) = watch::channel(false);
    state.current_turn = Some(CurrentTurn {
        id: id.clone(),
        turn: None,
        cancel: CancelToken::new(),
        done,
        hard: Arc::new(AtomicBool::new(false)),
    });
    assert_eq!(
        state.session_chat_model(&registry).await.as_deref(),
        Some("openai/live")
    );
    {
        let store = live.state.store_ref();
        let checkpoint = store.read_checkpoint().expect("read fixture checkpoint");
        let mut candidate = checkpoint
            .decode_object()
            .expect("decode fixture checkpoint");
        candidate.insert("model".into(), serde_json::json!(""));
        let bytes = serde_json::to_vec(&candidate).expect("serialize fixture checkpoint");
        assert_eq!(
            store
                .replace_checkpoint(checkpoint.version(), &bytes)
                .expect("replace fixture checkpoint"),
            crate::executor::state::contracts::CheckpointWrite::Applied
        );
    }
    assert_eq!(state.session_chat_model(&registry).await, None);
    registry.stop_run(&id).await;
    assert_eq!(state.session_chat_model(&registry).await, None);
}

#[tokio::test]
async fn replacement_cancels_waits_and_retires_without_closing_session() {
    let _sandbox = crate::test_support::Sandbox::new();
    let dir = tempfile::tempdir().unwrap();
    let (shutdown, _) = watch::channel(false);
    let registry = Arc::new(RunRegistry::new(shutdown));
    let session = spawn_session_task(
        dir.path().into(),
        "sess-owner".into(),
        registry.clone(),
        None,
    );
    let id = registry.reserve_chat_id().await.unwrap();
    assert!(session.reserve_chat_run_id(&id).await);
    let gremlin = create_chat_gremlin(
        &id,
        &ModelURI::parse("openai/echo").unwrap(),
        "helpful",
        dir.path(),
        &HashMap::new(),
        std::sync::Arc::new(crate::config::Config::default()),
    )
    .unwrap();
    let run_cancel = CancelToken::new();
    let gremlin = registry
        .register_chat_gremlin(id.clone(), gremlin, run_cancel.clone())
        .await;
    assert!(session.reinsert_gremlin(&id, gremlin).await);
    let cancel = CancelToken::new();
    let (done, done_rx) = watch::channel(false);
    session
        .set_current_turn(CurrentTurn {
            id: id.clone(),
            turn: Some("held".into()),
            cancel: cancel.clone(),
            done: done_rx,
            hard: Arc::new(AtomicBool::new(false)),
        })
        .await;
    let replacing = session.clone();
    let replacement = tokio::spawn(async move { replacing.replace_chat().await });
    tokio::time::timeout(Duration::from_secs(5), async {
        while !cancel.is_cancelled() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    assert!(!replacement.is_finished());
    assert!(registry.contains_run(&id).await);
    assert!(session.get_chat_ids().await.is_empty());
    assert!(session.get_chat_run_id().await.is_none());
    done.send(true).unwrap();
    let new_id = tokio::time::timeout(Duration::from_secs(5), replacement)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_ne!(id, new_id);
    assert!(run_cancel.is_cancelled());
    assert!(!registry.contains_run(&id).await);
    assert!(!registry.contains_run(&new_id).await);
    assert_eq!(session.get_chat_ids().await, vec![new_id.clone()]);
    assert_eq!(session.get_chat_run_id().await, Some(new_id));
    assert!(session.get_chat_gremlin_keys().await.is_empty());
    assert!(session.get_current_turn().await.is_none());
    assert!(!session.is_closed().await);
    session.teardown(true).await;
}

#[tokio::test]
async fn replacement_rejects_closed_session_without_changing_reservation() {
    let dir = tempfile::tempdir().unwrap();
    let (shutdown, _) = watch::channel(false);
    let registry = Arc::new(RunRegistry::new(shutdown));
    let session = spawn_session_task(dir.path().into(), "sess-owner".into(), registry, None);
    assert!(session.reserve_chat_run_id("chat-old").await);
    session.mark_closed().await;
    assert!(session.replace_chat().await.is_err());
    assert_eq!(session.get_chat_run_id().await.as_deref(), Some("chat-old"));
    assert_eq!(session.get_chat_ids().await, vec!["chat-old".to_string()]);
    session.teardown(true).await;
    assert!(session.replace_chat().await.is_err());
}

#[tokio::test]
async fn replacement_commit_after_close_does_not_publish_reservation() {
    let dir = tempfile::tempdir().unwrap();
    let (shutdown, _) = watch::channel(false);
    let registry = Arc::new(RunRegistry::new(shutdown));
    let session = spawn_session_task(dir.path().into(), "sess-owner".into(), registry, None);
    assert!(session.add_chat_id("chat-old").await);
    let cancel = CancelToken::new();
    let (done, done_rx) = watch::channel(false);
    session
        .set_current_turn(CurrentTurn {
            id: "chat-old".into(),
            turn: None,
            cancel: cancel.clone(),
            done: done_rx,
            hard: Arc::new(AtomicBool::new(false)),
        })
        .await;
    let replacing = session.clone();
    let replacement = tokio::spawn(async move { replacing.replace_chat().await });
    tokio::time::timeout(Duration::from_secs(5), async {
        while !cancel.is_cancelled() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    session.mark_closed().await;
    done.send(true).unwrap();
    assert!(tokio::time::timeout(Duration::from_secs(5), replacement)
        .await
        .unwrap()
        .unwrap()
        .is_err());
    assert!(session.get_chat_run_id().await.is_none());
    assert!(session.get_chat_ids().await.is_empty());
    session.teardown(true).await;
}
