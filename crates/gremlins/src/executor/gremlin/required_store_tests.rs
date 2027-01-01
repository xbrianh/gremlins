//! Required opens and their logical storage consumers stay with Gremlin.

use super::{discovery, stage_errors};
use crate::test_support::Sandbox;
use gremlins_state::contracts::{CheckpointWrite, StateStore};
use serde_json::{Map, Value};

const SEED: &str =
    r#"{"id": "gr-test", "cursor": {"name": "implement", "type": "agent", "done": false}}"#;

async fn assert_checkpoint_replaced(
    store: &dyn StateStore,
    version: &gremlins_state::contracts::CheckpointVersion,
    value: &Map<String, Value>,
) {
    assert_eq!(
        store
            .replace_checkpoint(
                version.clone(),
                serde_json::to_vec(value).unwrap(),
                &super::checkpoint_summary(value)
            )
            .await
            .unwrap(),
        CheckpointWrite::Applied
    );
}

async fn seed_test() {
    let initial = serde_json::from_str(SEED).unwrap();
    crate::executor::gremlin::namespace()
        .create(
            "gr-test-0001",
            &initial,
            &crate::executor::gremlin::checkpoint_summary(&initial),
            &[],
        )
        .await
        .unwrap();
}

async fn a1_exists(store: &dyn StateStore) -> bool {
    store.read_blob(&stage_errors::name("a1")).await.is_ok()
}

async fn replace_diagnostic(store: &dyn StateStore, suffix: &str, bytes: &[u8]) {
    let name = stage_errors::name(suffix);
    store.delete_blob(&name).await.unwrap();
    assert!(store
        .publish_blob_if_absent(&name, bytes.to_vec())
        .await
        .unwrap());
}

#[tokio::test]
async fn record_stage_error_requires_attempt() {
    {
        let _sandbox = Sandbox::new();
        seed_test().await;
        let store = discovery::required("gr-test").await.unwrap();
        let before = store.list_blobs("").await.unwrap();
        stage_errors::record(store.as_ref(), "other", "no attempt yet")
            .await
            .unwrap();
        assert_eq!(store.list_blobs("").await.unwrap(), before);

        let snapshot = store
            .read_checkpoint()
            .await
            .expect("read fixture checkpoint");
        let mut candidate = snapshot.decode_object().expect("decode fixture checkpoint");
        candidate.insert("attempt".into(), Value::String("a1".into()));
        let bytes = serde_json::to_vec(&candidate).expect("encode fixture checkpoint");
        assert_eq!(
            store
                .replace_checkpoint(
                    snapshot.version().clone(),
                    bytes.to_vec(),
                    &crate::executor::gremlin::checkpoint_summary(&candidate)
                )
                .await
                .expect("seed fixture checkpoint"),
            CheckpointWrite::Applied
        );
        stage_errors::record(store.as_ref(), "other", "boom")
            .await
            .unwrap();
        assert!(a1_exists(store.as_ref()).await);
        let info = stage_errors::current(store.as_ref())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(info.get("class").unwrap().as_str(), Some("other"));
        assert_eq!(info.get("detail").unwrap().as_str(), Some("boom"));
        assert!(info.get("ts").unwrap().as_str().unwrap().len() > 20);

        // Second write must not clobber the existing bail file.
        stage_errors::record(store.as_ref(), "security", "second")
            .await
            .unwrap();
        assert_eq!(
            stage_errors::current(store.as_ref())
                .await
                .unwrap()
                .unwrap()
                .get("class"),
            Some(&Value::String("other".into()))
        );
    }
}

#[tokio::test]
async fn stage_error_selection_and_strict_read_contracts() {
    let store: Box<dyn StateStore> = Box::new(gremlins_state::temporary_store());
    let select = async |attempt: &str| {
        let predecessor = store.read_checkpoint().await.unwrap().version().clone();
        assert_checkpoint_replaced(
            store.as_ref(),
            &predecessor,
            &Map::from_iter([("attempt".into(), Value::from(attempt))]),
        )
        .await;
    };
    select("A").await;
    stage_errors::record(store.as_ref(), "other", "A detail")
        .await
        .unwrap();
    select("B").await;
    assert!(stage_errors::current(store.as_ref())
        .await
        .unwrap()
        .is_none());
    stage_errors::record(store.as_ref(), "other", "B detail")
        .await
        .unwrap();
    assert_eq!(
        stage_errors::current(store.as_ref())
            .await
            .unwrap()
            .unwrap()["detail"],
        "B detail"
    );
    assert_eq!(
        stage_errors::read(store.as_ref(), "A")
            .await
            .unwrap()
            .unwrap()["detail"],
        "A detail"
    );
    stage_errors::clear(store.as_ref(), "A").await.unwrap();
    stage_errors::clear(store.as_ref(), "A").await.unwrap();
    assert!(stage_errors::read(store.as_ref(), "A")
        .await
        .unwrap()
        .is_none());
    assert!(stage_errors::current(store.as_ref())
        .await
        .unwrap()
        .is_some());
    for corrupt in ["not json", "[]", "null", "42"] {
        replace_diagnostic(store.as_ref(), "B", corrupt.as_bytes()).await;
        assert!(stage_errors::read(store.as_ref(), "B").await.is_err());
        assert!(stage_errors::current(store.as_ref()).await.is_err());
    }
    assert!(stage_errors::read(store.as_ref(), "../invalid")
        .await
        .is_err());
    store
        .publish_blob_if_absent(
            &stage_errors::name("old"),
            br#"{"detail":"historical"}"#.to_vec(),
        )
        .await
        .unwrap();
    gremlins_state::delete_checkpoint(store.as_ref())
        .await
        .unwrap();
    assert_eq!(
        stage_errors::read(store.as_ref(), "old")
            .await
            .unwrap()
            .unwrap()["detail"],
        "historical"
    );
    assert!(stage_errors::current(store.as_ref()).await.is_err());
    assert!(stage_errors::read(store.as_ref(), "B").await.is_err());
    assert!(stage_errors::read(store.as_ref(), "missing")
        .await
        .unwrap()
        .is_none());
}

#[tokio::test]
async fn bail_record_storage_failure_fails_the_run() {
    use crate::builders::agent::AgentBuilder;
    use crate::executor::test_harness::GremlinBuilder;
    use crate::executor::RunError;
    use crate::model_uri::ModelURI;
    use gremlins_state::StoredObject;
    use std::sync::Arc;

    let model = ModelURI::parse("openai/obstructed-bail-record").unwrap();
    // A nested stage obstructs a missing parent; a flat occupied destination
    // would correctly make publish-if-absent return Ok(false), not an error.
    let stage = AgentBuilder::new("review/writer")
        .model(model.clone())
        .prompt("review the work")
        .build()
        .unwrap();
    let (_sandbox, gremlin) = GremlinBuilder::new([stage]).build().await;
    let store = Arc::clone(&gremlin.state);
    let key = discovery::fixture_attempt_key(gremlin.id().as_str()).await;
    let started = Arc::new(tokio::sync::Notify::new());
    let backend_started = started.clone();
    let (release, wait) = std::sync::mpsc::sync_channel(0);
    let wait = std::sync::Mutex::new(wait);
    crate::clients::client::install_test_backend(
        &model.to_string(),
        Arc::new(crate::test_support::ClosureBackend::new(
            "obstructed-bail-record",
            move |_| {
                backend_started.notify_one();
                wait.lock().unwrap().recv().unwrap();
                Ok(serde_json::from_value(serde_json::json!({
                    "exit_code": 0,
                    "text_result": "BAIL: other: work needs revision"
                }))
                .unwrap())
            },
        )),
    );

    let obstruct = async {
        started.notified().await;
        let checkpoint = store
            .read_checkpoint()
            .await
            .unwrap()
            .decode_object()
            .unwrap();
        let attempt = checkpoint["attempt"].as_str().unwrap();
        let obstruction = gremlins_state::obstruct(
            &gremlins_state::RawAttempt::new(crate::config::state_root(), &key),
            StoredObject::Blob(&stage_errors::name(attempt)),
        );
        release.send(()).unwrap();
        obstruction
    };
    let (completion, obstruction) = tokio::join!(gremlin.run(None), obstruct);
    let outcome = completion.into_outcome();
    drop(obstruction);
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
