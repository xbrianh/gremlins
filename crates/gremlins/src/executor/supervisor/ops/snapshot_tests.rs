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
    let id = gremlin.id.to_string();
    {
        let store = gremlin.state.store_ref();
        let checkpoint = store.read_checkpoint().expect("read fixture checkpoint");
        let mut candidate = checkpoint
            .decode_object()
            .expect("decode fixture checkpoint");
        candidate.insert("status".into(), json!("done"));
        candidate.insert("attempt".into(), json!(1));
        candidate.insert("stage".into(), json!("old"));
        candidate.insert("metadata".into(), json!({"keep": true}));
        let bytes = serde_json::to_vec(&candidate).expect("serialize fixture checkpoint");
        assert_eq!(
            store
                .replace_checkpoint(checkpoint.version(), &bytes)
                .expect("replace fixture checkpoint"),
            crate::executor::state::contracts::CheckpointWrite::Applied
        );
    }
    let pin = state::AttemptPin::select(&id);
    pin.assert_worker_backing(&gremlin.state);
    let bytes = GremlinView::from(&id).unwrap().definition_bytes().unwrap();
    let committed: Value = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(committed["stages"][0]["name"], "old");
    let terminal_marker = b"terminal sentinel";
    gremlin.state.install_finished_sentinel(terminal_marker);
    let (tx, _rx) = tokio::sync::watch::channel(false);
    let registry = Arc::new(RunRegistry::new(tx));
    let gremlin = registry
        .register_chat_gremlin(id.clone(), gremlin, CancelToken::new())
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
    gremlin.state.assert_finished_sentinel(terminal_marker);
    // Simulated completion must publish a fresh marker, not reuse the sentinel.
    gremlin.state.remove_finished_sentinel();
    registry
        .handle_run_finished(id.clone(), RunCompletion::Exit(0), false)
        .await;
    gremlin.state.install_finished_sentinel(terminal_marker);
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
        gremlin.state.assert_finished_sentinel(terminal_marker);
    }
}

#[test]
fn snapshot_rejects_stale_state_without_replacing_active_revision() {
    use crate::executor::state::contracts::{PreparedNamespace, StateStore};
    use crate::executor::state::FileSystemStateStore;

    let dir = tempfile::tempdir().unwrap();
    let store = FileSystemStateStore::from_path(dir.path().to_path_buf());
    store
        .begin_initialization()
        .unwrap()
        .install(&serde_json::to_vec(&json!({"status": "stopped", "attempt": 1})).unwrap())
        .unwrap();
    crate::executor::gremlin::publication::initialize(&store, b"original").unwrap();
    let expected = crate::executor::gremlin::materialize_history(&store);
    {
        let store = &store;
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
    let changed = crate::executor::gremlin::materialize_history(&store);
    assert!(
        crate::executor::gremlin::publication::refresh(&store, &expected, b"replacement").is_err()
    );
    assert_eq!(
        crate::executor::gremlin::materialize_history(&store),
        changed
    );
    assert_eq!(
        fs::read(dir.path().join("definition.json")).unwrap(),
        b"original"
    );
    assert_eq!(
        crate::executor::state::read_definition_archive(
            &store,
            changed["definition_revision"].as_str().unwrap(),
        )
        .unwrap(),
        b"original"
    );
    crate::executor::state::set_resume_write_failure(Some("alias"));
    let result = crate::executor::gremlin::publication::refresh(&store, &changed, b"committed");
    crate::executor::state::set_resume_write_failure(None);
    result.unwrap();
    let expected = crate::executor::gremlin::materialize_history(&store);
    let checkpoint = store.read_checkpoint().unwrap();
    let files = || {
        fs::read_dir(dir.path())
            .unwrap()
            .map(|entry| entry.unwrap())
            .filter(|entry| entry.file_type().unwrap().is_file())
            .map(|entry| (entry.file_name(), fs::read(entry.path()).unwrap()))
            .collect::<std::collections::BTreeMap<_, _>>()
    };
    let before = files();
    let error = crate::executor::gremlin::publication::refresh(&store, &expected, b"replacement")
        .unwrap_err();
    assert!(error.contains("conflict"), "{error}");
    assert_eq!(files(), before);
    assert_eq!(store.read_checkpoint().unwrap().bytes(), checkpoint.bytes());
    assert_eq!(store.read_blob("definition.json").unwrap(), b"original");
}
