//! Required opens and their logical storage consumers stay with Gremlin.

use super::{discovery, stage_errors};
use crate::executor::state;
use crate::executor::state::contracts::{CheckpointWrite, StateStore};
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
    state::Namespace::capture()
        .create("gr-test-0001", &initial)
        .unwrap();
}

fn a1_exists(store: &dyn StateStore) -> bool {
    store.read_blob(&stage_errors::name("a1")).is_ok()
}

fn replace_diagnostic(store: &dyn StateStore, suffix: &str, bytes: &[u8]) {
    let name = stage_errors::name(suffix);
    store.delete_blob(&name).unwrap();
    assert!(store.publish_blob_if_absent(&name, bytes).unwrap());
}

#[test]
fn record_stage_error_requires_attempt() {
    with_sandbox(None, |_| {
        seed_test();
        let store = discovery::required("gr-test").unwrap();
        let before = store.list_blobs("").unwrap();
        stage_errors::record(store.as_ref(), "other", "no attempt yet").unwrap();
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
        stage_errors::record(store.as_ref(), "other", "boom").unwrap();
        assert!(a1_exists(store.as_ref()));
        let info = stage_errors::current(store.as_ref()).unwrap().unwrap();
        assert_eq!(info.get("class").unwrap().as_str(), Some("other"));
        assert_eq!(info.get("detail").unwrap().as_str(), Some("boom"));
        assert!(info.get("ts").unwrap().as_str().unwrap().len() > 20);

        // Second write must not clobber the existing bail file.
        stage_errors::record(store.as_ref(), "security", "second").unwrap();
        assert_eq!(
            stage_errors::current(store.as_ref())
                .unwrap()
                .unwrap()
                .get("class"),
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
    stage_errors::record(store.as_ref(), "other", "A detail").unwrap();
    select("B");
    assert!(stage_errors::current(store.as_ref()).unwrap().is_none());
    stage_errors::record(store.as_ref(), "other", "B detail").unwrap();
    assert_eq!(
        stage_errors::current(store.as_ref()).unwrap().unwrap()["detail"],
        "B detail"
    );
    assert_eq!(
        stage_errors::read(store.as_ref(), "A").unwrap().unwrap()["detail"],
        "A detail"
    );
    stage_errors::clear(store.as_ref(), "A").unwrap();
    stage_errors::clear(store.as_ref(), "A").unwrap();
    assert!(stage_errors::read(store.as_ref(), "A").unwrap().is_none());
    assert!(stage_errors::current(store.as_ref()).unwrap().is_some());
    for corrupt in ["not json", "[]", "null", "42"] {
        replace_diagnostic(store.as_ref(), "B", corrupt.as_bytes());
        assert!(stage_errors::read(store.as_ref(), "B").is_err());
        assert!(stage_errors::current(store.as_ref()).is_err());
    }
    assert!(stage_errors::read(store.as_ref(), "../invalid").is_err());
    store
        .publish_blob_if_absent(&stage_errors::name("old"), br#"{"detail":"historical"}"#)
        .unwrap();
    state::delete_checkpoint(store.as_ref()).unwrap();
    assert_eq!(
        stage_errors::read(store.as_ref(), "old").unwrap().unwrap()["detail"],
        "historical"
    );
    assert!(stage_errors::current(store.as_ref()).is_err());
    assert!(stage_errors::read(store.as_ref(), "B").is_err());
    assert!(stage_errors::read(store.as_ref(), "missing")
        .unwrap()
        .is_none());
}

#[tokio::test]
async fn bail_record_storage_failure_fails_the_run() {
    use crate::builders::agent::AgentBuilder;
    use crate::executor::state::StoredObject;
    use crate::executor::test_harness::GremlinBuilder;
    use crate::executor::RunError;
    use crate::model_uri::ModelURI;
    use std::sync::{Arc, Mutex};

    let model = ModelURI::parse("openai/obstructed-bail-record").unwrap();
    // A nested stage obstructs a missing parent; a flat occupied destination
    // would correctly make publish-if-absent return Ok(false), not an error.
    let stage = AgentBuilder::new("review/writer")
        .model(model.clone())
        .prompt("review the work")
        .build()
        .unwrap();
    let (_sandbox, gremlin) = GremlinBuilder::new([stage]).build();
    let store = Arc::clone(&gremlin.state);
    let key = discovery::fixture_attempt_key(gremlin.id().as_str());
    let obstruction = Arc::new(Mutex::new(None));
    let retained = Arc::clone(&obstruction);
    crate::clients::client::install_test_backend(
        &model.to_string(),
        Arc::new(crate::test_support::ClosureBackend::new(
            "obstructed-bail-record",
            move |_| {
                let checkpoint = store.read_checkpoint().unwrap().decode_object().unwrap();
                let attempt = checkpoint["attempt"].as_str().unwrap();
                *retained.lock().unwrap() = Some(state::obstruct(
                    &key,
                    StoredObject::Blob(&stage_errors::name(attempt)),
                ));
                Ok(serde_json::from_value(serde_json::json!({
                    "exit_code": 0,
                    "text_result": "BAIL: other: work needs revision"
                }))
                .unwrap())
            },
        )),
    );

    let outcome = gremlin.run(None).await.into_outcome();
    drop(obstruction.lock().unwrap().take());
    let error = outcome.unwrap_err();
    let terminal = error.to_string();
    let RunError::Finalization { primary, secondary } = error else {
        panic!("expected bail and storage errors, got {terminal}");
    };
    assert!(matches!(*primary, RunError::Bail { .. }));
    assert!(matches!(*secondary, RunError::State(_)));
    assert!(terminal.contains("work needs revision"), "{terminal}");
    assert!(terminal.contains(&secondary.to_string()), "{terminal}");
}
