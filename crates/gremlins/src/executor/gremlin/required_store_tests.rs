//! Required opens and their logical storage consumers stay with Gremlin.

use super::artifact_reads::ArtifactReader;
use super::{discovery, history, projection, stage_errors};
use crate::executor::state::contracts::{ArtifactRead, CheckpointWrite, StateStore};
use crate::executor::state::{self, DiagnosticSlot};
use crate::test_support::with_sandbox;
use serde_json::{Map, Value};

const SEED: &str =
    r#"{"id": "gr-test", "cursor": {"name": "implement", "type": "agent", "done": false}}"#;

fn assert_checkpoint_replaced(
    store: &dyn StateStore,
    version: &crate::executor::state::contracts::CheckpointVersion,
    value: &Map<String, Value>,
) {
    assert_eq!(
        store
            .replace_checkpoint(version, &serde_json::to_vec(value).unwrap())
            .unwrap(),
        CheckpointWrite::Applied
    );
}

fn seed_test() {
    let initial = serde_json::from_str(SEED).unwrap();
    state::create("gr-test", &initial, false).unwrap();
}

fn a1_exists(store: &dyn StateStore) -> bool {
    DiagnosticSlot::new("a1").read(store).is_ok()
}

fn replace_diagnostic(store: &dyn StateStore, suffix: &str, bytes: &[u8]) {
    let slot = DiagnosticSlot::new(suffix);
    slot.delete(store).unwrap();
    assert!(slot.publish_if_absent(store, bytes).unwrap());
}

#[test]
fn record_stage_error_requires_attempt() {
    with_sandbox(None, |_| {
        seed_test();
        let store = discovery::required("gr-test").unwrap();
        let before = store.list_blobs("").unwrap();
        stage_errors::record(store.as_ref(), "other", "no attempt yet");
        assert_eq!(store.list_blobs("").unwrap(), before);

        let snapshot = store.read_checkpoint().expect("read fixture checkpoint");
        let mut candidate = snapshot.decode_object().expect("decode fixture checkpoint");
        candidate.insert("attempt".into(), Value::String("a1".into()));
        let bytes = serde_json::to_vec(&candidate).expect("encode fixture checkpoint");
        assert_eq!(
            store
                .replace_checkpoint(snapshot.version(), &bytes)
                .expect("seed fixture checkpoint"),
            CheckpointWrite::Applied
        );
        stage_errors::record(store.as_ref(), "other", "boom");
        assert!(a1_exists(store.as_ref()));
        let info = stage_errors::current(store.as_ref()).unwrap();
        assert_eq!(info.get("class").unwrap().as_str(), Some("other"));
        assert_eq!(info.get("detail").unwrap().as_str(), Some("boom"));
        assert!(info.get("ts").unwrap().as_str().unwrap().len() > 20);

        // Second write must not clobber the existing bail file.
        stage_errors::record(store.as_ref(), "security", "second");
        assert_eq!(
            stage_errors::current(store.as_ref()).unwrap().get("class"),
            Some(&Value::String("other".into()))
        );
    });
}

#[test]
fn stage_error_selection_and_strict_read_contracts() {
    let store: Box<dyn StateStore> = Box::new(state::temporary_store());
    let select = |attempt: &str| {
        let predecessor = store.read_checkpoint().unwrap().version().clone();
        assert_checkpoint_replaced(
            store.as_ref(),
            &predecessor,
            &Map::from_iter([("attempt".into(), Value::from(attempt))]),
        );
    };
    select("A");
    stage_errors::record(store.as_ref(), "other", "A detail");
    select("B");
    assert!(stage_errors::current(store.as_ref()).is_none());
    stage_errors::record(store.as_ref(), "other", "B detail");
    assert_eq!(
        stage_errors::current(store.as_ref()).unwrap()["detail"],
        "B detail"
    );
    assert_eq!(
        stage_errors::read(store.as_ref(), "A").unwrap().unwrap()["detail"],
        "A detail"
    );
    stage_errors::clear(store.as_ref(), "A").unwrap();
    stage_errors::clear(store.as_ref(), "A").unwrap();
    assert!(stage_errors::read(store.as_ref(), "A").unwrap().is_none());
    assert!(stage_errors::current(store.as_ref()).is_some());
    for corrupt in ["not json", "[]", "null", "42"] {
        replace_diagnostic(store.as_ref(), "B", corrupt.as_bytes());
        assert!(stage_errors::read(store.as_ref(), "B").is_err());
        assert!(stage_errors::current(store.as_ref()).is_none());
    }
    assert!(stage_errors::read(store.as_ref(), "../invalid").is_err());
    DiagnosticSlot::new("old")
        .publish_if_absent(store.as_ref(), br#"{"detail":"historical"}"#)
        .unwrap();
    state::delete_checkpoint(store.as_ref()).unwrap();
    assert_eq!(
        stage_errors::read(store.as_ref(), "old").unwrap().unwrap()["detail"],
        "historical"
    );
    let entries_before = store.list_blobs("").unwrap();
    stage_errors::record(store.as_ref(), "other", "no state");
    assert_eq!(store.list_blobs("").unwrap(), entries_before);
    assert!(stage_errors::current(store.as_ref()).is_none());
    assert!(stage_errors::read(store.as_ref(), "B").is_err());
    assert!(stage_errors::read(store.as_ref(), "missing")
        .unwrap()
        .is_none());
}

#[tokio::test]
async fn routine_reads_skip_history_replay() {
    let store: Box<dyn StateStore> = Box::new(state::temporary_store());
    let files = tempfile::tempdir().unwrap();
    let output = files.path().join("override.bin");
    std::fs::write(&output, b"published override").unwrap();
    let binding = output.to_str().unwrap().to_owned();
    let entry = serde_json::json!({"cursor":{"name":"earlier"},"outputs":{}});
    let mut state = serde_json::json!({
        "attempt":"current",
        "cursor":{"name":"current"},
        "published_outputs":{"artifact://out":binding}
    })
    .as_object()
    .unwrap()
    .clone();
    let snapshot = store.read_checkpoint().unwrap();
    let append = history::prepare(&mut state, &entry).unwrap();
    assert_eq!(
        store
            .replace_checkpoint_with_append(
                snapshot.version(),
                &serde_json::to_vec(&state).unwrap(),
                &append,
            )
            .unwrap(),
        CheckpointWrite::Applied
    );

    let before = history::REPLAYS.get();
    let reader = ArtifactReader::new(store.as_ref());
    assert_eq!(reader.data_uri("artifact://out").await.unwrap(), binding);
    assert_eq!(
        reader
            .bound_regular_files(&["artifact://out".into()])
            .await
            .unwrap(),
        std::collections::HashSet::from(["artifact://out".into()])
    );
    let root = store.read_checkpoint().unwrap().decode_object().unwrap();
    assert_eq!(projection::root_stage(&root), Some("current"));
    let path = store.read_checkpoint().unwrap().decode_object().unwrap();
    assert_eq!(projection::model_path(&path).as_deref(), Some("current"));
    stage_errors::record(store.as_ref(), "other", "measured bail");
    assert_eq!(
        stage_errors::current(store.as_ref()).unwrap()["detail"],
        "measured bail"
    );
    assert_eq!(history::REPLAYS.get(), before);
    assert_eq!(
        history::materialize(store.as_ref())["progress_history"],
        serde_json::json!([entry])
    );
    assert_eq!(history::REPLAYS.get(), before + 1);
}
