use super::super::create_chat_gremlin;
use super::*;
use crate::clients::client::ModelURI;
use std::sync::atomic::AtomicBool;
use std::time::Duration;

#[tokio::test]
async fn teardown_releases_resources_waits_for_turn_and_reaps_owned_run() {
    for abort_listener in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let (shutdown, _) = watch::channel(false);
        let registry = Arc::new(RunRegistry::new(shutdown));
        let id = registry.reserve_chat_id().await;
        let gremlin = create_chat_gremlin(
            &id,
            &ModelURI::parse("cmd/echo").unwrap(),
            "helpful",
            dir.path(),
            &HashMap::new(),
        )
        .unwrap();
        let cancel = CancelToken::new();
        let gremlin = registry
            .register_chat_gremlin(id.clone(), gremlin, cancel.clone())
            .await;
        let store = registry.get_run_store(&id).await.unwrap();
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
        assert_eq!(store.read_str("status"), "stopped");
    }
}

#[tokio::test]
async fn nested_stage_input_requires_exact_path_and_session_close_releases_binding() {
    use crate::clients::execution_input::{ExecutionIdentity, InputRegistry};
    use serde_json::json;

    let dir = tempfile::tempdir().unwrap();
    let (shutdown, _) = watch::channel(false);
    let registry = Arc::new(RunRegistry::new(shutdown));
    let gremlin = create_chat_gremlin(
        "nested-owner",
        &ModelURI::parse("cmd/echo").unwrap(),
        "helpful",
        dir.path(),
        &HashMap::new(),
    )
    .unwrap();
    gremlin
        .state
        .patch(&[], json!({"kind": "pipeline"}).as_object().unwrap());
    let _gremlin = registry
        .register_chat_gremlin("nested-owner".into(), gremlin, CancelToken::new())
        .await;
    let inputs = InputRegistry::default();
    registry
        .get_run_interactive("nested-owner")
        .await
        .unwrap()
        .0
        .set_input_registry(inputs.clone());
    let (mut inbox, _revoker) = inputs.register_with_nonce(
        ExecutionIdentity {
            run_id: "nested-owner".into(),
            stage_name: "inspect.plan".into(),
            stage_run_id: "execution".into(),
        },
        Some(7),
        |_| {},
    );
    let session = spawn_session_task(
        dir.path().into(),
        "sess-nested-owner".into(),
        registry.clone(),
        None,
    );
    let request = |stage: &str| {
        json!({
            "op": "input",
            "target": format!("r:nested-owner:s:{stage}:x:execution"),
            "nonce": 7,
            "req_id": "bind"
        })
    };
    for stage in ["plan", "other.plan"] {
        let error = session.bind_input(&request(stage)).await.err().unwrap();
        assert!(
            error["message"]
                .as_str()
                .unwrap()
                .contains("no matching live input registration"),
            "{stage}: {error}"
        );
    }
    let bound = session.bind_input(&request("inspect.plan")).await.unwrap();
    assert_eq!(bound.sender.nonce(), Some(7));
    assert!(registry
        .claim_controller("nested-owner", "execution")
        .is_err());

    session.mark_closed().await;
    tokio::time::timeout(Duration::from_secs(5), bound.closed())
        .await
        .unwrap();
    assert_eq!(
        bound
            .enqueue(|_| panic!("closed binding must not dispatch"))
            .err()
            .as_deref(),
        Some("input binding is closed")
    );
    assert!(matches!(
        inbox.try_recv(),
        Err(mpsc::error::TryRecvError::Empty)
    ));
    let rebound = bind_global(&request("inspect.plan"), &registry)
        .await
        .unwrap();
    assert!(!rebound.sender.is_closed());
    drop(rebound);
    session.teardown(true).await;
    registry.stop_run("nested-owner").await;
}

#[tokio::test]
async fn chat_model_prefers_seeded_parked_model_then_live_fallback() {
    let dir = tempfile::tempdir().unwrap();
    let (shutdown, _) = watch::channel(false);
    let registry = Arc::new(RunRegistry::new(shutdown));
    let mut state = SessionState::new("sess-model-owner".into());
    assert_eq!(state.session_chat_model(&registry).await, None);
    let id = registry.reserve_chat_id().await;
    let live = create_chat_gremlin(
        &id,
        &ModelURI::parse("cmd/echo").unwrap(),
        "helpful",
        dir.path(),
        &HashMap::new(),
    )
    .unwrap();
    live.state.patch(
        &[],
        serde_json::json!({"model": "cmd/live"})
            .as_object()
            .unwrap(),
    );
    let live = registry
        .register_chat_gremlin(id.clone(), live, CancelToken::new())
        .await;
    let parked_id = registry.reserve_chat_id().await;
    let parked = create_chat_gremlin(
        &parked_id,
        &ModelURI::parse("cmd/echo").unwrap(),
        "helpful",
        dir.path(),
        &HashMap::new(),
    )
    .unwrap();
    parked.state.patch(
        &[],
        serde_json::json!({"model": "cmd/parked"})
            .as_object()
            .unwrap(),
    );
    state.chat_gremlins.insert(id.clone(), parked);
    assert_eq!(
        state.session_chat_model(&registry).await.as_deref(),
        Some("cmd/parked")
    );
    state.chat_gremlins[&id]
        .state
        .patch(&[], serde_json::json!({"model": ""}).as_object().unwrap());
    assert_eq!(
        state.session_chat_model(&registry).await.as_deref(),
        Some("cmd/live")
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
        Some("cmd/live")
    );
    live.state
        .patch(&[], serde_json::json!({"model": ""}).as_object().unwrap());
    assert_eq!(state.session_chat_model(&registry).await, None);
    registry.stop_run(&id).await;
    assert_eq!(state.session_chat_model(&registry).await, None);
}

#[tokio::test]
async fn replacement_cancels_waits_and_retires_without_closing_session() {
    let dir = tempfile::tempdir().unwrap();
    let (shutdown, _) = watch::channel(false);
    let registry = Arc::new(RunRegistry::new(shutdown));
    let session = spawn_session_task(
        dir.path().into(),
        "sess-owner".into(),
        registry.clone(),
        None,
    );
    let id = registry.reserve_chat_id().await;
    assert!(session.reserve_chat_run_id(&id).await);
    let gremlin = create_chat_gremlin(
        &id,
        &ModelURI::parse("cmd/echo").unwrap(),
        "helpful",
        dir.path(),
        &HashMap::new(),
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
    assert!(session.is_alive());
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
