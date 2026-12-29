use super::*;
use std::sync::atomic::Ordering;
use tokio::io::{AsyncBufReadExt, BufReader};

struct WaitingBackend;

#[async_trait::async_trait]
impl crate::clients::backend::Backend for WaitingBackend {
    async fn run(
        &self,
        params: crate::clients::backend::RunParams,
        _: crate::clients::InteractiveSession,
    ) -> Result<crate::clients::protocol::CompletedRun, crate::clients::error::ClientError> {
        params.cancel_token.unwrap().cancelled().await;
        Err(crate::clients::error::ClientError::Cancelled)
    }

    fn model(&self) -> &str {
        "waiting-chat"
    }
}

#[tokio::test]
async fn concurrent_chat_messages_admit_one_and_reject_one_as_busy() {
    let spec = format!(
        "openai/chat-admission-{}",
        crate::core::entropy::token_hex(8)
    );
    let sandbox = crate::test_support::Sandbox::with_config(Some(&format!("tui-model: {spec}\n")));
    let model = ModelURI::parse(&spec).unwrap();
    crate::clients::client::install_test_backend(&model.to_string(), Arc::new(WaitingBackend));
    let (shutdown, _) = watch::channel(false);
    let registry = Arc::new(RunRegistry::new(shutdown));
    let session = super::super::session_task::spawn_session_task(
        sandbox.join("sessions"),
        "sess-concurrent-chat".into(),
        registry.clone(),
        None,
    );
    let (server, client) = tokio::net::UnixStream::pair().unwrap();
    let (_, output) = server.into_split();
    let writer = SharedWriter::new(output);
    let first =
        serde_json::json!({"text": "first", "turn": "first", "project_root": sandbox.path()});
    let second =
        serde_json::json!({"text": "second", "turn": "second", "project_root": sandbox.path()});
    crate::test_support::within(10, "concurrent chat replies", async {
        tokio::join!(
            handle_chat(&first, &writer, &registry, &session),
            handle_chat(&second, &writer, &registry, &session),
        );
    })
    .await;
    let mut replies = BufReader::new(client).lines();
    let mut admitted = 0;
    let mut busy = 0;
    for _ in 0..2 {
        let reply: Value =
            serde_json::from_str(&replies.next_line().await.unwrap().unwrap()).unwrap();
        if reply["type"] == "ok" && reply["enqueued"] == true {
            admitted += 1;
        } else if reply["type"] == "error" && reply.to_string().contains("session busy") {
            busy += 1;
        }
    }
    assert_eq!((admitted, busy), (1, 1));
    session.teardown(true).await;
}

#[tokio::test]
async fn previous_turn_cancel_leaves_next_turn_running_and_not_hard() {
    let sandbox = crate::test_support::Sandbox::new();
    let (shutdown, _) = watch::channel(false);
    let registry = Arc::new(RunRegistry::new(shutdown));
    let session = super::super::session_task::spawn_session_task(
        sandbox.join("sessions"),
        "sess-late-cancel".into(),
        registry.clone(),
        None,
    );
    let id = "chat-late-cancel";
    assert!(session.seed_existing_chat_id(id).await);
    let model = ModelURI::parse("openai/echo").unwrap();
    let worker = Gremlin::init_chat(
        id,
        &model,
        "",
        sandbox.path(),
        &HashMap::new(),
        Arc::new(config::Config::default()),
    )
    .unwrap();
    let worker = registry
        .register_chat_for_test(worker, CancelToken::new())
        .await;
    assert!(session.reinsert_gremlin(id, worker).await);
    let previous_cancel = CancelToken::new();
    let (previous_done, done) = watch::channel(false);
    assert!(
        session
            .set_current_turn(CurrentTurn {
                id: id.into(),
                turn: Some("previous".into()),
                cancel: previous_cancel.clone(),
                hard: Arc::new(AtomicBool::new(false)),
                done,
            })
            .await
    );
    let (server, client) = tokio::net::UnixStream::pair().unwrap();
    let (_, output) = server.into_split();
    let writer = SharedWriter::new(output);
    let request = serde_json::json!({"turn": "previous", "mode": "hard"});
    let cancel = handle_cancel_chat(&request, &writer, &session, &registry);
    tokio::pin!(cancel);
    // Dispatch the cancellation, then let the actor observe it before the
    // handler resumes. A snapshot-based handler would still hold the old turn.
    std::future::poll_fn(|cx| {
        use std::future::Future;
        assert!(cancel.as_mut().poll(cx).is_pending());
        std::task::Poll::Ready(())
    })
    .await;
    assert_eq!(
        session.get_current_turn().await.unwrap().turn.as_deref(),
        Some("previous")
    );
    session.clear_current_turn(previous_cancel).await;
    previous_done.send_replace(true);
    let next_cancel = CancelToken::new();
    let hard = Arc::new(AtomicBool::new(false));
    let (next_done, done) = watch::channel(false);
    assert!(
        session
            .set_current_turn(CurrentTurn {
                id: id.into(),
                turn: Some("next".into()),
                cancel: next_cancel.clone(),
                hard: hard.clone(),
                done,
            })
            .await
    );
    let mut worker = session.take_gremlin(id).await.unwrap();
    let chat = worker
        .definition
        .as_any_mut()
        .unwrap()
        .downcast_mut::<crate::definition::ChatDefinition>()
        .unwrap();
    chat.mark_interrupted_for(Some("next"));
    let checkpoint = worker.definition.clone_box();
    worker
        .definition
        .as_any_mut()
        .unwrap()
        .downcast_mut::<crate::definition::ChatDefinition>()
        .unwrap()
        .set_pending("abandoned setup", &model, "", None);
    worker.definition = checkpoint;
    assert!(session.reinsert_gremlin(id, worker).await);
    cancel.await;
    handle_cancel_chat(
        &serde_json::json!({"turn": "previous", "mode": "hard"}),
        &writer,
        &session,
        &registry,
    )
    .await;
    let mut replies = BufReader::new(client).lines();
    for _ in 0..2 {
        let reply = replies.next_line().await.unwrap().unwrap();
        assert_eq!(serde_json::from_str::<Value>(&reply).unwrap()["type"], "ok");
    }
    assert!(!next_cancel.is_cancelled());
    assert!(!hard.load(Ordering::Relaxed));
    assert_eq!(
        session.get_current_turn().await.unwrap().turn.as_deref(),
        Some("next")
    );
    let mut worker = session.take_gremlin(id).await.unwrap();
    assert!(worker
        .definition
        .as_any_mut()
        .unwrap()
        .downcast_mut::<crate::definition::ChatDefinition>()
        .unwrap()
        .interrupted());
    assert!(session.reinsert_gremlin(id, worker).await);
    handle_cancel_chat(
        &serde_json::json!({"turn": "next", "mode": "hard"}),
        &writer,
        &session,
        &registry,
    )
    .await;
    assert!(next_cancel.is_cancelled());
    assert!(hard.load(Ordering::Relaxed));
    let mut worker = session.take_gremlin(id).await.unwrap();
    let chat = worker
        .definition
        .as_any_mut()
        .unwrap()
        .downcast_mut::<crate::definition::ChatDefinition>()
        .unwrap();
    assert!(
        !chat.interrupted(),
        "matching late escalation clears the parked notice"
    );
    chat.mark_interrupted_for(Some("next"));
    assert!(session.reinsert_gremlin(id, worker).await);
    session.clear_current_turn(next_cancel).await;
    next_done.send_replace(true);
    handle_cancel_chat(
        &serde_json::json!({"turn": "previous", "mode": "hard"}),
        &writer,
        &session,
        &registry,
    )
    .await;
    let mut worker = session.take_gremlin(id).await.unwrap();
    assert!(
        worker
            .definition
            .as_any_mut()
            .unwrap()
            .downcast_mut::<crate::definition::ChatDefinition>()
            .unwrap()
            .interrupted(),
        "stale cancellation must preserve a later parked notice"
    );
    assert!(session.reinsert_gremlin(id, worker).await);
    handle_cancel_chat(
        &serde_json::json!({"mode": "hard"}),
        &writer,
        &session,
        &registry,
    )
    .await;
    let mut worker = session.take_gremlin(id).await.unwrap();
    assert!(
        !worker
            .definition
            .as_any_mut()
            .unwrap()
            .downcast_mut::<crate::definition::ChatDefinition>()
            .unwrap()
            .interrupted(),
        "tokenless hard cleanup clears the parked notice"
    );
    assert!(session.reinsert_gremlin(id, worker).await);
    session.teardown(true).await;
}
