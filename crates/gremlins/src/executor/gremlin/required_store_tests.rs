//! Required opens and their logical storage consumers stay with Gremlin.

use super::artifact_reads::ArtifactReader;
use super::{discovery, history, projection, stage_errors};
use crate::executor::state::contracts::{ArtifactRead, CheckpointWrite, StateStore};
use crate::executor::state::{required_store_fixture as physical, DiagnosticSlot};
use crate::test_support::{with_sandbox, Sandbox};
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

fn seeded_attempt(
    sandbox: &Sandbox,
) -> (physical::TestEvidence, Box<dyn StateStore + Send + Sync>) {
    let evidence = physical::seed_test(sandbox, SEED.as_bytes());
    let store = discovery::required("gr-test").unwrap();
    let snapshot = store.read_checkpoint().expect("read attempt checkpoint");
    let mut candidate = snapshot.decode_object().expect("decode attempt checkpoint");
    candidate.insert("attempt".into(), Value::String("a1".into()));
    let bytes = serde_json::to_vec(&candidate).expect("encode attempt checkpoint");
    assert_eq!(
        store
            .replace_checkpoint(snapshot.version(), &bytes)
            .expect("seed attempt checkpoint"),
        CheckpointWrite::Applied
    );
    (evidence, store)
}

#[test]
fn opened_store_reads_replaced_cursor() {
    with_sandbox(None, |sandbox| {
        physical::seed_test(sandbox, SEED.as_bytes());
        let store = discovery::required("gr-test").unwrap();
        let snapshot = store.read_checkpoint().expect("read fixture checkpoint");
        let mut candidate = snapshot.decode_object().expect("decode fixture checkpoint");
        assert_eq!(
            candidate.get("cursor"),
            Some(&serde_json::json!({"name": "implement", "type": "agent", "done": false}))
        );
        candidate.insert(
            "cursor".into(),
            serde_json::json!({"name": "review", "type": "agent", "done": false}),
        );
        let bytes = serde_json::to_vec(&candidate).expect("encode fixture checkpoint");
        assert_eq!(
            store
                .replace_checkpoint(snapshot.version(), &bytes)
                .expect("seed fixture checkpoint"),
            CheckpointWrite::Applied
        );
        let fresh = store.read_checkpoint().expect("read updated checkpoint");
        let updated = fresh.decode_object().expect("decode updated checkpoint");
        assert_eq!(
            updated.get("cursor"),
            Some(&serde_json::json!({"name": "review", "type": "agent", "done": false}))
        );
    });
}

#[test]
fn record_stage_error_requires_attempt() {
    with_sandbox(None, |sandbox| {
        let evidence = physical::seed_test(sandbox, SEED.as_bytes());
        let store = discovery::required("gr-test").unwrap();
        stage_errors::record(store.as_ref(), "other", "no attempt yet");
        evidence.assert_no_bail_entries();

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
        assert!(evidence.a1_exists());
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
fn record_stage_error_is_first_writer_wins_under_concurrency() {
    // Many threads race to write the same bail file; exactly one payload
    // must win and no temporary files may be left behind.
    with_sandbox(None, |sandbox| {
        let (evidence, store) = seeded_attempt(sandbox);

        let handles: Vec<_> = (0..16)
            .map(|i| {
                std::thread::spawn(move || {
                    let store = discovery::required("gr-test").unwrap();
                    stage_errors::record(store.as_ref(), "other", &format!("writer-{i}"));
                })
            })
            .collect();
        for h in handles {
            h.join().unwrap();
        }

        assert!(evidence.a1_exists());
        // The file is valid JSON with a single winner's detail.
        let info = stage_errors::current(store.as_ref()).unwrap();
        assert_eq!(info.get("class").unwrap().as_str(), Some("other"));
        let detail = info.get("detail").unwrap().as_str().unwrap();
        assert!(
            detail.starts_with("writer-"),
            "unexpected detail {detail:?}"
        );

        // No leftover temp files.
        evidence.assert_no_blob_leftovers();
    });
}

#[test]
fn stage_error_selection_and_strict_read_contracts() {
    let (store, evidence) = physical::strict_store();
    store
        .begin_initialization()
        .unwrap()
        .install(b"{}")
        .unwrap();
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
        evidence.damage_b(corrupt.as_bytes());
        assert!(stage_errors::read(store.as_ref(), "B").is_err());
        assert!(stage_errors::current(store.as_ref()).is_none());
    }
    evidence.replace_b_with_directory();
    assert!(stage_errors::read(store.as_ref(), "B").is_err());
    assert!(stage_errors::read(store.as_ref(), "../invalid").is_err());
    DiagnosticSlot::new("old")
        .publish_if_absent(store.as_ref(), br#"{"detail":"historical"}"#)
        .unwrap();
    evidence.delete_checkpoint();
    assert_eq!(
        stage_errors::read(store.as_ref(), "old").unwrap().unwrap()["detail"],
        "historical"
    );
    let entries_before = evidence.entries();
    stage_errors::record(store.as_ref(), "other", "no state");
    assert_eq!(evidence.entries(), entries_before);
    assert!(stage_errors::current(store.as_ref()).is_none());
    assert!(stage_errors::read(store.as_ref(), "B").is_err());
    assert!(stage_errors::read(store.as_ref(), "missing")
        .unwrap()
        .is_none());
}

#[test]
fn stage_error_keeps_non_string_values() {
    with_sandbox(None, |sandbox| {
        let (evidence, store) = seeded_attempt(sandbox);
        evidence.damage_a1(
            br#"{"class": "other", "detail": "boom", "count": 3, "nested": {"k": [1, null]}}"#,
        );
        let info = stage_errors::current(store.as_ref()).unwrap();
        assert_eq!(info.get("count"), Some(&Value::from(3)));
        assert_eq!(
            info.get("nested"),
            Some(&serde_json::json!({"k": [1, null]}))
        );

        evidence.damage_a1(b"[1, 2]");
        assert!(stage_errors::current(store.as_ref()).is_none());
    });
}

#[test]
fn open_reads_existing_attempt() {
    with_sandbox(None, |sandbox| {
        let evidence = physical::seed_existing(
            sandbox,
            br#"{"id": "existing", "cursor": {"name": "done", "type": "done", "done": true}}"#,
        );
        let store = discovery::required("existing").unwrap();
        let checkpoint = store
            .read_checkpoint()
            .expect("read existing checkpoint")
            .decode_object()
            .expect("decode existing checkpoint");
        assert_eq!(
            checkpoint.get("cursor"),
            Some(&serde_json::json!({"name": "done", "type": "done", "done": true}))
        );
        evidence.assert_display(&store.state_uri_display());
    });
}

#[test]
fn clear_stage_error_removes_bail_file() {
    with_sandbox(None, |sandbox| {
        let (evidence, store) = seeded_attempt(sandbox);
        stage_errors::record(store.as_ref(), "other", "boom");
        assert!(evidence.a1_exists());
        stage_errors::clear(store.as_ref(), "a1").unwrap();
        assert!(!evidence.a1_exists());
    });
}

#[tokio::test]
async fn routine_reads_skip_history_replay() {
    let (store, _evidence, binding) = physical::routine_store(b"published override");
    let entry = serde_json::json!({"cursor":{"name":"earlier"},"outputs":{}});
    let mut state = serde_json::json!({
        "attempt":"current",
        "cursor":{"name":"current"},
        "published_outputs":{"artifact://out":binding}
    })
    .as_object()
    .unwrap()
    .clone();
    store
        .begin_initialization()
        .unwrap()
        .install(&serde_json::to_vec(&Map::new()).unwrap())
        .unwrap();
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

#[tokio::test]
async fn registered_store_bail_and_virtual_open() {
    let (store, pending) = physical::unregistered_store();
    let snapshot = store.read_checkpoint().expect("read bail checkpoint");
    let mut candidate = snapshot.decode_object().expect("decode bail checkpoint");
    candidate.insert("attempt".into(), Value::from("current"));
    let bytes = serde_json::to_vec(&candidate).expect("encode bail checkpoint");
    assert_eq!(
        store
            .replace_checkpoint(snapshot.version(), &bytes)
            .expect("seed bail checkpoint"),
        CheckpointWrite::Applied
    );
    stage_errors::record(store.as_ref(), "other", "structured bail");
    assert_eq!(
        stage_errors::current(store.as_ref()).unwrap()["detail"],
        "structured bail"
    );
    assert_eq!(
        stage_errors::read(store.as_ref(), "current")
            .unwrap()
            .unwrap()["detail"],
        "structured bail"
    );
    assert!(stage_errors::read(store.as_ref(), "historical")
        .unwrap()
        .is_none());
    DiagnosticSlot::new("historical")
        .publish_if_absent(store.as_ref(), br#"{"detail":"old"}"#)
        .unwrap();
    assert_eq!(
        stage_errors::read(store.as_ref(), "historical")
            .unwrap()
            .unwrap()["detail"],
        "old"
    );
    stage_errors::clear(store.as_ref(), "historical").unwrap();
    stage_errors::clear(store.as_ref(), "historical").unwrap();
    assert!(stage_errors::read(store.as_ref(), "historical")
        .unwrap()
        .is_none());
    let _registration = pending.register();
    let opened = discovery::required("virtual:only").unwrap();
    assert_eq!(
        stage_errors::current(opened.as_ref()).unwrap()["detail"],
        "structured bail"
    );
}
