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
