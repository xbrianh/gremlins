use super::*;

async fn reserved_session(
    registry: &TestRegistry,
    sessions: &super::super::SessionRegistry,
) -> (serde_json::Value, SessionTaskHandle) {
    let response =
        super::super::ops::handle_create_session(&serde_json::json!({}), registry, sessions).await;
    assert_eq!(response["type"], "ok");
    let session_id = response["session_id"].as_str().unwrap();
    let session = sessions.lock().unwrap().get(session_id).unwrap().clone();
    let chat_run_id = response["chat_run_id"].as_str().unwrap();
    assert!(!chat_run_id.is_empty());
    assert_eq!(
        session.get_chat_run_id().await.as_deref(),
        Some(chat_run_id)
    );
    assert_eq!(session.get_chat_ids().await, vec![chat_run_id.to_string()]);
    (response, session)
}

#[tokio::test]
async fn closed_session_chat_setup_keeps_session_chat_reservation_until_teardown() {
    let (_sandbox, project_root, _) = sandbox_dirs(None);
    let (registry, _) = spawn_test_actor().await;
    let sessions = Default::default();
    let (response, session) = reserved_session(&registry, &sessions).await;
    let session_chat_id = response["chat_run_id"].as_str().unwrap().to_string();
    assert_eq!(
        session.get_chat_run_id().await,
        Some(session_chat_id.clone())
    );
    session.mark_closed().await;

    let result = super::super::chat::resolve_chat_handle(
        &registry,
        &session,
        &model("cmd/echo"),
        "helpful",
        &project_root,
        &HashMap::new(),
    )
    .await;
    assert!(result.is_err());
    assert_eq!(
        session.get_chat_run_id().await,
        Some(session_chat_id.clone())
    );
    assert_eq!(session.get_chat_ids().await, vec![session_chat_id.clone()]);
    assert!(!registry.contains_run(&session_chat_id).await);
    teardown_session(&session).await;
    assert!(session.get_chat_run_id().await.is_none());
    assert!(session.get_chat_ids().await.is_empty());
}

#[tokio::test]
async fn rejected_chat_spawn_does_not_commit_session_chat_reservation() {
    let (_sandbox, project_root, _) = sandbox_dirs(None);
    let (registry, _) = spawn_test_actor().await;
    let sessions = Default::default();
    let (response, session) = reserved_session(&registry, &sessions).await;
    let session_chat_id = response["chat_run_id"].as_str().unwrap().to_string();
    let gremlin = create_chat_gremlin(
        &session_chat_id,
        &model("cmd/echo"),
        "helpful",
        &project_root,
        &HashMap::new(),
    )
    .unwrap();
    session.mark_closed().await;
    assert!(super::super::chat::spawn_chat_gremlin(
        gremlin,
        Arc::clone(&registry),
        session.clone(),
    )
    .await
    .is_none());
    assert_eq!(
        session.get_chat_run_id().await,
        Some(session_chat_id.clone())
    );
    assert!(!registry.contains_run(&session_chat_id).await);
    assert!(session.get_chat_gremlin_keys().await.is_empty());
    teardown_session(&session).await;
    assert!(session.get_chat_run_id().await.is_none());
}

#[tokio::test]
async fn reserved_session_chat_identity_survives_failures_then_resolves_reuses_and_replaces() {
    let (_sandbox, project_root, _) = sandbox_dirs(None);
    let (registry, _) = spawn_test_actor().await;
    let sessions: super::super::SessionRegistry = Default::default();
    let (response, session) = reserved_session(&registry, &sessions).await;
    let session_chat_id = response["chat_run_id"].as_str().unwrap();
    assert_eq!(
        session.get_chat_ids().await,
        vec![session_chat_id.to_string()]
    );
    assert!(!registry.contains_run(session_chat_id).await);
    assert!(session.get_chat_gremlin_keys().await.is_empty());
    assert_ne!(registry.reserve_chat_id().await, session_chat_id);

    let chat_model = model("cmd/echo");
    let env = HashMap::new();
    for _ in 0..2 {
        let result = super::super::chat::resolve_chat_handle(
            &registry,
            &session,
            &model("fake/m"),
            "helpful",
            &project_root,
            &env,
        )
        .await;
        let error = match result {
            Err(error) => error,
            Ok(_) => panic!("unknown provider should fail chat setup"),
        };
        assert!(error.to_string().contains("unknown provider"));
        assert_eq!(
            session.get_chat_run_id().await.as_deref(),
            Some(session_chat_id)
        );
        assert_eq!(
            session.get_chat_ids().await,
            vec![session_chat_id.to_string()]
        );
        assert!(!registry.contains_run(session_chat_id).await);
        assert!(session.get_chat_gremlin_keys().await.is_empty());
        assert!(session.get_chat_handle().await.is_none());
    }

    let handle = super::super::chat::resolve_chat_handle(
        &registry,
        &session,
        &chat_model,
        "helpful",
        &project_root,
        &env,
    )
    .await
    .unwrap();
    assert!(!handle.id.is_empty());
    assert_eq!(handle.id, session_chat_id);
    assert!(session.get_chat_run_id().await.is_none());
    assert!(registry.contains_run(session_chat_id).await);
    assert_eq!(session.get_chat_handle().await.unwrap().id, session_chat_id);
    let reused = super::super::chat::resolve_chat_handle(
        &registry,
        &session,
        &chat_model,
        "helpful",
        &project_root,
        &env,
    )
    .await
    .unwrap();
    assert_eq!(reused.id, session_chat_id);

    registry.stop_run(session_chat_id).await;
    assert!(!registry.contains_run(session_chat_id).await);
    let fresh = super::super::chat::resolve_chat_handle(
        &registry,
        &session,
        &chat_model,
        "helpful",
        &project_root,
        &env,
    )
    .await
    .unwrap();
    assert!(!fresh.id.is_empty());
    assert_ne!(fresh.id, session_chat_id);
    assert!(registry.contains_run(&fresh.id).await);
    assert_eq!(session.get_chat_handle().await.unwrap().id, fresh.id);
    assert!(session.get_chat_run_id().await.is_none());
    teardown_session(&session).await;
    assert!(!registry.contains_run(&fresh.id).await);
    assert!(!registry.contains_run(session_chat_id).await);
    assert!(sessions.lock().unwrap().is_empty());
}

#[tokio::test]
async fn create_session_unused_session_chat_reservation_is_owned_and_torn_down() {
    let (_sandbox, _, _) = sandbox_dirs(None);
    let (registry, _) = spawn_test_actor().await;
    let sessions: super::super::SessionRegistry = Default::default();
    let mut ids = Vec::new();
    for _ in 0..2 {
        let (response, session) = reserved_session(&registry, &sessions).await;
        let id = response["chat_run_id"].as_str().unwrap().to_string();
        assert!(!id.is_empty());
        assert_eq!(session.get_chat_ids().await, vec![id.clone()]);
        teardown_session(&session).await;
        assert!(session.get_chat_ids().await.is_empty());
        assert!(session.get_chat_run_id().await.is_none());
        assert!(!registry.contains_run(&id).await);
        assert!(!crate::config::state_root()
            .join(response["socket"].as_str().unwrap())
            .exists());
        ids.push(id);
    }
    assert_ne!(ids[0], ids[1]);
    assert!(sessions.lock().unwrap().is_empty());
}

#[tokio::test]
async fn replace_chat_waits_for_active_turn_retires_parked_run_and_keeps_session() {
    let (_sandbox, project_root, _) = sandbox_dirs(None);
    let (registry, _) = spawn_test_actor().await;
    let sessions: super::super::SessionRegistry = Default::default();
    let (response, session) = reserved_session(&registry, &sessions).await;
    let handle = super::super::chat::resolve_chat_handle(
        &registry,
        &session,
        &model("cmd/echo"),
        "helpful",
        &project_root,
        &HashMap::new(),
    )
    .await
    .unwrap();
    let old_id = handle.id.clone();
    assert!(session.get_chat_gremlin_keys().await.contains(&old_id));
    let cancel = super::super::CancelToken::new();
    let (done_tx, done_rx) = watch::channel(false);
    session
        .set_current_turn(super::super::CurrentTurn {
            id: old_id.clone(),
            turn: Some("held".into()),
            cancel: cancel.clone(),
            done: done_rx,
            hard: Arc::new(AtomicBool::new(false)),
            stage_run_id: None,
        })
        .await;
    let replacing = session.clone();
    let mut replacement = tokio::spawn(async move { replacing.replace_chat().await });
    tokio::time::timeout(Duration::from_secs(5), async {
        while !cancel.is_cancelled() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    assert!(
        tokio::time::timeout(Duration::from_millis(30), &mut replacement)
            .await
            .is_err()
    );
    assert!(registry.contains_run(&old_id).await);
    assert!(session.get_chat_ids().await.is_empty());
    assert!(session.get_chat_run_id().await.is_none());
    done_tx.send(true).unwrap();
    let new_id = tokio::time::timeout(Duration::from_secs(5), replacement)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_ne!(new_id, old_id);
    assert!(!registry.contains_run(&old_id).await);
    assert!(!registry.contains_run(&new_id).await);
    assert_eq!(session.get_chat_ids().await, vec![new_id.clone()]);
    assert_eq!(session.get_chat_run_id().await, Some(new_id));
    assert!(session.get_chat_gremlin_keys().await.is_empty());
    assert!(session.get_chat_handle().await.is_none());
    assert!(!session.is_closed().await);
    assert!(sessions
        .lock()
        .unwrap()
        .contains_key(response["session_id"].as_str().unwrap()));
    assert!(crate::config::state_root()
        .join(response["socket"].as_str().unwrap())
        .exists());
    teardown_session(&session).await;
}

#[tokio::test]
async fn replace_chat_rejects_torn_down_session() {
    let (_sandbox, _, _) = sandbox_dirs(None);
    let (registry, _) = spawn_test_actor().await;
    let sessions = Default::default();
    let (_, session) = reserved_session(&registry, &sessions).await;
    teardown_session(&session).await;
    assert!(session.replace_chat().await.is_err());
    assert!(session.get_chat_ids().await.is_empty());
    assert!(session.get_chat_run_id().await.is_none());
}

async fn session_chat_frame(reader: &mut tokio::io::BufReader<tokio::net::UnixStream>) -> Value {
    tokio::time::timeout(Duration::from_secs(10), socket::read_json_line(reader))
        .await
        .expect("session_chat socket response timed out")
        .unwrap()
        .expect("session_chat socket closed")
}

#[tokio::test]
async fn announced_session_chat_execution_resolves_input_and_shares_exact_controller_claim() {
    use crate::executor::supervisor::test_provider::pending_request;
    use gremlins_magic_bus::{connection::BusSubGuard, subscribe_run, EventKind, Recv};
    use serde_json::json;
    use tokio::{io::BufReader, net::UnixStream};

    let provider = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let sandbox = Sandbox::with_providers(
        &json!({"openrouter": {
            "api-key": "test", "base-url": format!("http://{}", provider.local_addr().unwrap())
        }})
        .to_string(),
    );
    std::fs::write(
        sandbox.join("config/settings.yaml"),
        "default-model: openrouter/test-session_chat-input\n",
    )
    .unwrap();
    let (registry, _) = spawn_test_actor().await;
    let sessions = Default::default();
    let (created, session) = reserved_session(&registry, &sessions).await;
    let run_id = created["chat_run_id"].as_str().unwrap();
    let (sub, mut events) = subscribe_run(run_id);
    let _guard = BusSubGuard::new(sub);
    let path = crate::config::state_root().join(created["socket"].as_str().unwrap());
    let mut main = BufReader::new(UnixStream::connect(&path).await.unwrap());
    socket::write_json_line(
        main.get_mut(),
        &json!({"op":"chat", "session_id":created["session_id"],
            "text":"Review draft", "turn":"session_chat-input", "project_root":sandbox.path()}),
    )
    .await
    .unwrap();
    let ack = session_chat_frame(&mut main).await;
    assert_eq!(ack["type"], "ok", "{ack}");
    assert_eq!(ack["chat_run_id"], run_id);
    assert!(!ack["chat_run_id"].as_str().unwrap().is_empty());
    assert_eq!(ack["enqueued"], true, "{ack}");
    assert!(ack.get("id").is_none(), "{ack}");
    assert_eq!(session.get_chat_handle().await.unwrap().id, run_id);
    assert!(session.get_chat_run_id().await.is_none());
    let started = tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let Recv::Event(event) = events.recv().await else {
                panic!("session_chat bus closed or lagged")
            };
            if matches!(event.kind(), EventKind::TurnStarted { .. }) {
                break event;
            }
        }
    })
    .await
    .expect("session_chat turn start timed out");
    let EventKind::TurnStarted {
        stage_run_id: execution_id,
    } = started.kind()
    else {
        unreachable!()
    };
    assert!(!execution_id.is_empty());
    assert_eq!(started.corr_id().run(), Some(run_id));
    assert_eq!(
        started.corr_id().stage_run_id(),
        Some(execution_id.as_str())
    );
    assert!(started.corr_id().to_string().contains("session_chat-input"));
    // The provider request is a barrier after run_agent has bound its inbox.
    let (_, held) = pending_request(&provider).await;
    let (interactive, _, _) = registry.get_run_interactive(run_id).await.unwrap();
    let (identity, sender) = interactive
        .resolve_input(run_id, execution_id, None)
        .expect("TurnStarted identity must resolve to the running session_chat inbox");
    assert_eq!(identity.run_id, run_id);
    assert_eq!(identity.stage_run_id, *execution_id);
    assert_eq!(
        started.corr_id().stage(),
        Some(identity.stage_name.as_str())
    );
    // The bus output identity is the invocation's exact input identity.
    let (canonical, canonical_sender) = interactive
        .resolve_input(run_id, &identity.stage_run_id, Some(&identity.stage_name))
        .expect("the invocation's exact identity must resolve too");
    assert_eq!(canonical, identity);
    assert!(!canonical_sender.is_closed());
    assert!(!sender.is_closed());
    // The observation descriptor may alias the invocation identity.
    // Both exact selectors must contend for the same controller claim.
    let target = interactive.target();
    let legacy_stage_run_id = target.stage_run_id().expect("live debugger target");
    let (legacy_identity, _) = interactive
        .resolve_input(run_id, legacy_stage_run_id, None)
        .expect("legacy descriptor must resolve to the same session_chat inbox");
    assert_eq!(legacy_identity, identity);
    // TurnStarted carries no nonce; obtain it from the live input registration.
    let nonce = sender
        .nonce()
        .expect("running session_chat inbox must have a nonce");
    assert_eq!(nonce, target.nonce());

    let mut exact = BufReader::new(UnixStream::connect(&path).await.unwrap());
    socket::write_json_line(
        exact.get_mut(),
        &json!({"op":"input", "session_id":created["session_id"],
            "id":run_id, "stage_run_id":execution_id, "req_id":"exact"}),
    )
    .await
    .unwrap();
    let bound = session_chat_frame(&mut exact).await;
    assert_eq!(bound["type"], "input_bound", "{bound}");
    assert_eq!(bound["req_id"], "exact");
    assert_eq!(bound["id"], identity.run_id);
    assert_eq!(bound["stage_run_id"], identity.stage_run_id);
    assert_eq!(bound["stage"], identity.stage_name);

    let mut contender = BufReader::new(UnixStream::connect(&path).await.unwrap());
    socket::write_json_line(
        contender.get_mut(),
        &json!({"op":"input", "session_id":created["session_id"],
            "id":run_id, "stage":identity.stage_name,
            "stage_run_id":legacy_stage_run_id, "req_id":"contender"}),
    )
    .await
    .unwrap();
    let busy = session_chat_frame(&mut contender).await;
    assert_eq!(busy["type"], "error", "{busy}");
    assert_eq!(busy["req_id"], "contender");
    assert!(busy.to_string().contains("controller_busy"), "{busy}");

    socket::write_json_line(exact.get_mut(), &json!({"cmd":"detach"}))
        .await
        .unwrap();
    assert!(
        tokio::time::timeout(Duration::from_secs(10), socket::read_json_line(&mut exact))
            .await
            .unwrap()
            .unwrap()
            .is_none()
    );
    session.cancel_turn(None).await.unwrap();
    drop(held);
    teardown_session(&session).await;
    assert!(sender.is_closed());
    assert!(interactive
        .resolve_input(run_id, execution_id, None)
        .is_none());
}
