#![allow(clippy::await_holding_lock)]

use super::*;
use serde_json::json;
use std::fs;

#[tokio::test]
async fn snapshot_publishes_active_revision_and_preserves_history_and_terminal_state() {
    use crate::clients::cancel::CancelToken;
    use crate::definition::{GremlinDefinition, StaticDefinition};
    use crate::executor::run::RunCompletion;
    use crate::executor::state;
    use crate::test_support::Sandbox;

    let sandbox = Sandbox::with_config(None);
    let (gremlin, source, original) = launch_fixture(&sandbox);
    let id = gremlin.id().to_string();
    gremlin.arrange_terminal_snapshot();
    let pin = state::AttemptPin::select(&id);
    gremlin.assert_attempt_pin(&pin);
    let bytes = GremlinView::from(&id).unwrap().definition_bytes().unwrap();
    let committed: Value = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(committed["stages"][0]["name"], "old");
    gremlin.install_snapshot_terminal_sentinel();
    let (tx, _rx) = tokio::sync::watch::channel(false);
    let registry = Arc::new(RunRegistry::new(tx));
    let gremlin = registry
        .register_existing_chat_for_test(
            registry.claim_inactive_run(&id).await.unwrap(),
            gremlin,
            CancelToken::new(),
        )
        .await;
    fs::write(&source, original.replace("old", "new")).unwrap();
    let assert_unchanged = gremlin.assert_materialized_unchanged();
    let response = handle_snapshot(&json!({"id": id}), &registry).await;
    assert_eq!(response["type"], "error", "{response}");
    assert_eq!(
        response["message"],
        format!("gremlin {id} is running — use `gremlins stop {id}` first")
    );
    assert_unchanged(&gremlin);
    assert_eq!(pin.definition_mirror(), bytes);
    gremlin.assert_snapshot_terminal_sentinel();
    // Simulated completion must publish a fresh marker, not reuse the sentinel.
    gremlin.remove_snapshot_terminal_sentinel();
    registry
        .handle_run_finished(id.clone(), RunCompletion::Exit(0), false)
        .await;
    gremlin.install_snapshot_terminal_sentinel();
    for (index, name) in ["new", "newer"].iter().enumerate() {
        fs::write(&source, original.replace("old", name)).unwrap();
        let expected_bytes =
            StaticDefinition::from_source_file(&source, None, &crate::config::Config::default())
                .unwrap()
                .serialize()
                .unwrap();
        let response = handle_snapshot(&json!({"id": id}), &registry).await;
        assert_eq!(response["type"], "ok", "{response}");
        assert_eq!(response["id"], id);
        assert_eq!(
            response["definition_path"],
            source.canonicalize().unwrap().display().to_string()
        );
        assert_eq!(response["bytes"], expected_bytes.len());
        gremlin.assert_refreshed_definition(index, &bytes, &expected_bytes);
        assert_eq!(pin.definition_mirror(), expected_bytes);
        gremlin.assert_snapshot_terminal_sentinel();
    }
}

#[test]
fn snapshot_rejects_stale_state_without_replacing_active_revision() {
    use crate::executor::state;
    use crate::executor::state::contracts::StateStore;

    let dir = tempfile::tempdir().unwrap();
    let store = state::prepare_snapshot_fixture(dir.path());
    store
        .begin_initialization()
        .unwrap()
        .install(&serde_json::to_vec(&json!({"status": "stopped", "attempt": 1})).unwrap())
        .unwrap();
    let store: Box<dyn StateStore + Send + Sync> = store;
    crate::executor::gremlin::publication::initialize(store.as_ref(), b"original").unwrap();
    let expected = crate::executor::gremlin::materialize_history(store.as_ref());
    {
        let store = store.as_ref();
        let checkpoint = store.read_checkpoint().expect("read fixture checkpoint");
        let mut candidate = checkpoint
            .decode_object()
            .expect("decode fixture checkpoint");
        candidate.insert("status".into(), json!("running"));
        let bytes = serde_json::to_vec(&candidate).expect("serialize fixture checkpoint");
        assert_eq!(
            store
                .replace_checkpoint(checkpoint.version(), &bytes)
                .expect("replace fixture checkpoint"),
            crate::executor::state::contracts::CheckpointWrite::Applied
        );
    }
    let changed = crate::executor::gremlin::materialize_history(store.as_ref());
    assert!(crate::executor::gremlin::publication::refresh(
        store.as_ref(),
        &expected,
        b"replacement"
    )
    .is_err());
    assert_eq!(
        crate::executor::gremlin::materialize_history(store.as_ref()),
        changed
    );
    assert_eq!(state::snapshot_alias(dir.path()).unwrap(), b"original");
    assert_eq!(
        crate::executor::state::read_definition_archive(
            store.as_ref(),
            changed["definition_revision"].as_str().unwrap(),
        )
        .unwrap(),
        b"original"
    );
    crate::executor::state::set_resume_write_failure(Some("alias"));
    let result =
        crate::executor::gremlin::publication::refresh(store.as_ref(), &changed, b"committed");
    crate::executor::state::set_resume_write_failure(None);
    result.unwrap();
    let expected = crate::executor::gremlin::materialize_history(store.as_ref());
    let checkpoint = store.read_checkpoint().unwrap();
    let before = state::snapshot_files(dir.path());
    let error =
        crate::executor::gremlin::publication::refresh(store.as_ref(), &expected, b"replacement")
            .unwrap_err();
    assert!(error.contains("conflict"), "{error}");
    assert_eq!(state::snapshot_files(dir.path()), before);
    assert_eq!(store.read_checkpoint().unwrap().bytes(), checkpoint.bytes());
    assert_eq!(
        state::snapshot_store_alias(store.as_ref()).unwrap(),
        b"original"
    );
}
