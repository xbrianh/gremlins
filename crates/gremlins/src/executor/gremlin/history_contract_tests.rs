use super::{
    history::{
        materialize as materialize_history, prepare as prepare_history_append, read_planning_state,
    },
    publication,
};
use crate::executor::state::{
    self,
    contracts::{CheckpointWrite, StateStore},
    history_contract_fixture::{self as physical, FaultCase, FaultFixture},
};
use serde_json::{json, Map, Value};

#[test]
fn full_trees_suppress_failed_replay_without_changing_checkpoints() {
    let (filesystem, _disk) = physical::initialized(b"{}");
    let memory = state::directoryless_store();
    for boundary in [serde_json::json!("invalid"), serde_json::json!(10)] {
        let state = Map::from_iter([
            ("progress_history_bytes".into(), boundary),
            ("progress_history".into(), serde_json::json!([])),
            ("progress_history_complete".into(), Value::Bool(true)),
            ("unrelated".into(), serde_json::json!("preserved")),
        ]);
        for store in [filesystem.as_ref(), &memory as &dyn StateStore] {
            let predecessor = store.read_checkpoint().unwrap().version().clone();
            assert_eq!(
                store
                    .replace_checkpoint(&predecessor, &serde_json::to_vec(&state).unwrap())
                    .unwrap(),
                CheckpointWrite::Applied
            );
            let before = store.read_checkpoint().unwrap();
            assert!(read_planning_state(store).is_err());
            let tree = materialize_history(store);
            assert!(!tree.contains_key("progress_history_bytes"));
            assert!(!tree.contains_key("progress_history"));
            assert!(!tree.contains_key("progress_history_complete"));
            assert_eq!(tree["unrelated"], serde_json::json!("preserved"));
            assert!(publication::resume(
                store,
                &tree,
                &Map::from_iter([("edited".into(), Value::Bool(true))]),
                None,
                &Map::new(),
            )
            .is_err());
            assert_eq!(store.read_checkpoint().unwrap().bytes(), before.bytes());
        }
    }
}

#[test]
fn zero_history_boundary_preserves_inline_history_and_conditional_publication() {
    let (filesystem, _disk) = physical::initialized(b"{}");
    let memory = state::directoryless_store();
    let inline = serde_json::json!([{"cursor":{"name":"inline"},"outputs":{}}]);
    for complete in [false, true] {
        for store in [filesystem.as_ref(), &memory as &dyn StateStore] {
            let state = Map::from_iter([
                ("progress_history_bytes".into(), Value::from(0)),
                ("progress_history".into(), inline.clone()),
                ("progress_history_complete".into(), Value::Bool(complete)),
                ("unrelated".into(), Value::from("preserved")),
            ]);
            let predecessor = store.read_checkpoint().unwrap().version().clone();
            assert_eq!(
                store
                    .replace_checkpoint(&predecessor, &serde_json::to_vec(&state).unwrap())
                    .unwrap(),
                CheckpointWrite::Applied
            );
            physical::assert_journal_missing(store);
            let before = store.read_checkpoint().unwrap();
            let expected = read_planning_state(store).unwrap();
            assert_eq!(materialize_history(store), expected);
            assert!(!expected.contains_key("progress_history_bytes"));
            assert_eq!(expected["progress_history"], inline);
            assert_eq!(expected["progress_history_complete"], complete);
            assert_eq!(expected["unrelated"], "preserved");
            assert_eq!(store.read_checkpoint().unwrap().bytes(), before.bytes());
            publication::resume(
                store,
                &expected,
                &Map::from_iter([("edited".into(), Value::Bool(true))]),
                None,
                &Map::new(),
            )
            .unwrap();
            let raw = store.read_checkpoint().unwrap().decode_object().unwrap();
            assert_eq!(raw["progress_history_bytes"], 0);
            assert_eq!(raw["progress_history"], inline);
            assert_eq!(raw["progress_history_complete"], complete);
            assert_eq!(raw["edited"], true);
            let tree = materialize_history(store);
            assert!(!tree.contains_key("progress_history_bytes"));
            assert_eq!(tree["progress_history"], inline);
            assert_eq!(tree["progress_history_complete"], complete);
            assert_eq!(tree["unrelated"], "preserved");
            assert_eq!(tree["edited"], true);
            physical::assert_journal_absent(store);
        }
    }
}

async fn checkpoint_append_scenario(store: &dyn StateStore, sibling: &dyn StateStore) {
    physical::assert_reservations(store).await;
    let first = store.read_checkpoint().unwrap();
    let stale = sibling.read_checkpoint().unwrap();
    assert_eq!(first.bytes(), stale.bytes());
    let winner = serde_json::json!({"cursor":{"name":"winner"},"outputs":{}});
    let loser = serde_json::json!({"cursor":{"name":"loser"},"outputs":{}});
    let mut proposed = first.decode_object().unwrap();
    let append = prepare_history_append(&mut proposed, &winner).unwrap();
    let mut winner_bytes = serde_json::to_vec(&proposed).unwrap();
    winner_bytes.push(b'\n');
    assert_eq!(
        store
            .replace_checkpoint_with_append(first.version(), &winner_bytes, &append)
            .unwrap(),
        CheckpointWrite::Applied
    );
    let journal_bytes = physical::journal_bytes(sibling);
    assert_eq!(journal_bytes, append.suffix());
    let mut competing = stale.decode_object().unwrap();
    let losing_append = prepare_history_append(&mut competing, &loser).unwrap();
    assert_ne!(append.suffix(), losing_append.suffix());
    assert_eq!(
        sibling
            .replace_checkpoint_with_append(
                stale.version(),
                &serde_json::to_vec(&competing).unwrap(),
                &losing_append
            )
            .unwrap(),
        CheckpointWrite::Conflict
    );
    assert_eq!(store.read_checkpoint().unwrap().bytes(), winner_bytes);
    assert_eq!(physical::journal_bytes(store), journal_bytes);

    let fresh = sibling.read_checkpoint().unwrap();
    let next = serde_json::json!({"cursor":{"name":"next"},"outputs":{}});
    let mut proposed = fresh.decode_object().unwrap();
    let append = prepare_history_append(&mut proposed, &next).unwrap();
    assert_eq!(append.committed_bytes(), journal_bytes.len() as u64);
    let next_bytes = serde_json::to_vec(&proposed).unwrap();
    assert_eq!(
        sibling
            .replace_checkpoint_with_append(fresh.version(), &next_bytes, &append)
            .unwrap(),
        CheckpointWrite::Applied
    );
    {
        let observation = sibling.observe_checkpoint().unwrap();
        assert_eq!(observation.checkpoint().bytes(), next_bytes);
        assert_eq!(
            observation
                .read_prefix(append.stream(), append.committed_bytes())
                .unwrap(),
            journal_bytes
        );
    }
    let mut expected_journal = journal_bytes;
    expected_journal.extend_from_slice(append.suffix());
    assert_eq!(physical::journal_bytes(store), expected_journal);
    let raw = store.read_checkpoint().unwrap().decode_object().unwrap();
    assert!(!raw.contains_key("progress_history"));
    assert_eq!(raw["progress_history_bytes"], expected_journal.len() as u64);
    let expected = read_planning_state(store).unwrap();
    assert_eq!(materialize_history(store), expected);
    assert_eq!(
        expected["progress_history"],
        serde_json::json!([winner, next])
    );
    publication::resume(
        sibling,
        &expected,
        &Map::from_iter([("edited".into(), Value::Bool(true))]),
        None,
        &Map::new(),
    )
    .unwrap();
    let raw = store.read_checkpoint().unwrap().decode_object().unwrap();
    assert_eq!(raw["edited"], true);
    assert_eq!(raw["progress_history_bytes"], expected_journal.len() as u64);
    assert!(!raw.contains_key("progress_history"));
    let tree = materialize_history(store);
    assert_eq!(tree["edited"], true);
    assert!(!tree.contains_key("progress_history_bytes"));
    assert_eq!(tree["progress_history"], expected["progress_history"]);
    assert_eq!(physical::journal_bytes(store), expected_journal);
    physical::assert_full_stream(store, &expected_journal);

    let current = store.read_checkpoint().unwrap();
    let mut short = current.decode_object().unwrap();
    short.insert(
        "progress_history_bytes".into(),
        (expected_journal.len() as u64 + 1).into(),
    );
    assert_eq!(
        store
            .replace_checkpoint(current.version(), &serde_json::to_vec(&short).unwrap())
            .unwrap(),
        CheckpointWrite::Applied
    );
    let before = sibling.read_checkpoint().unwrap();
    let mut proposed = before.decode_object().unwrap();
    let append = prepare_history_append(&mut proposed, &loser).unwrap();
    assert!(sibling
        .replace_checkpoint_with_append(
            before.version(),
            &serde_json::to_vec(&proposed).unwrap(),
            &append
        )
        .is_err());
    assert_eq!(store.read_checkpoint().unwrap().bytes(), before.bytes());
    assert_eq!(physical::journal_bytes(store), expected_journal);
}

#[tokio::test]
async fn checkpoint_append_contract_filesystem_and_memory() {
    let (store, sibling, _disk) = physical::shared(b"{}");
    checkpoint_append_scenario(store.as_ref(), sibling.as_ref()).await;
    let memory = state::directoryless_store();
    checkpoint_append_scenario(&memory, &memory.clone()).await;
}

#[test]
fn ignores_and_replaces_uncommitted_suffix() {
    for fault in [
        FaultCase::DuringAppend,
        FaultCase::AfterAppendDirectorySync,
        FaultCase::BeforeRename,
        FaultCase::BeforeDirectorySync,
    ] {
        let fixture = FaultFixture::new(b"{}");
        let store = fixture.store();
        let initial = store.read_checkpoint().unwrap();
        let mut candidate = Map::new();
        let first = json!({"cursor":{"name":"first"},"outputs":{}});
        let predecessor = prepare_history_append(&mut candidate, &first).unwrap();
        assert_eq!(
            store
                .replace_checkpoint_with_append(
                    initial.version(),
                    &serde_json::to_vec(&candidate).unwrap(),
                    &predecessor,
                )
                .unwrap(),
            CheckpointWrite::Applied
        );
        let old = store.read_checkpoint().unwrap();
        let prefix = fixture.direct_journal();
        assert!(!prefix.is_empty());
        let entry = json!({"cursor":{"name":"failed-successor"},"outputs":{}});
        let append = prepare_history_append(&mut candidate, &entry).unwrap();
        let replacement = serde_json::to_vec(&candidate).unwrap();
        assert!(fixture
            .fail_append(fault, old.version(), &replacement, &append)
            .is_err());
        let (store, disk) = fixture.reopen();
        let raw = physical::journal_bytes(store.as_ref());
        assert!(raw.starts_with(&prefix));
        let suffix = &raw[prefix.len()..];
        if fault == FaultCase::DuringAppend {
            assert!(!suffix.is_empty());
            assert!(suffix.len() < append.suffix().len());
            assert!(append.suffix().starts_with(suffix));
        } else {
            assert_eq!(suffix, append.suffix());
        }
        let visible = store.read_checkpoint().unwrap();
        let replayed = read_planning_state(store.as_ref()).unwrap();
        if fault == FaultCase::BeforeDirectorySync {
            assert_eq!(visible.bytes(), replacement);
            let state = read_planning_state(store.as_ref()).unwrap();
            assert_eq!(state["progress_history"], json!([first, entry]));
        } else {
            assert_eq!(visible.bytes(), old.bytes());
            assert_eq!(replayed["progress_history"], json!([first]));
            // Retry with different bytes, so neither partial nor full failed
            // suffix can accidentally satisfy the assertion.
            candidate = old.decode_object().unwrap();
            let retry = json!({"cursor":{"name":"retry"},"outputs":{}});
            let retry_append = prepare_history_append(&mut candidate, &retry).unwrap();
            let retry_replacement = serde_json::to_vec(&candidate).unwrap();
            assert_eq!(
                store
                    .replace_checkpoint_with_append(
                        old.version(),
                        &retry_replacement,
                        &retry_append
                    )
                    .unwrap(),
                CheckpointWrite::Applied
            );
            assert_eq!(
                disk.direct_journal(),
                [prefix.as_slice(), retry_append.suffix()].concat()
            );
            let recovered = read_planning_state(store.as_ref()).unwrap();
            assert_eq!(recovered["progress_history"], json!([first, retry]));
        }
        let before = disk.direct_journal();
        assert_eq!(
            store
                .replace_checkpoint_with_append(old.version(), &replacement, &append)
                .unwrap(),
            CheckpointWrite::Conflict
        );
        assert_eq!(disk.direct_journal(), before);
    }
}

#[test]
fn publication_history_does_not_grow_state_checkpoint() {
    let mut state = Map::new();
    let (store, _disk) = physical::initialized(&serde_json::to_vec(&state).unwrap());
    for iteration in 0..1000 {
        let snapshot = store.read_checkpoint().unwrap();
        let append = prepare_history_append(&mut state, &json!({"cursor":{"name":"loop","iteration":iteration},"outputs":{format!("artifact://{iteration}"):"binding"}})).unwrap();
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
    }
    assert!(serde_json::to_vec(&state).unwrap().len() < 100);
    state = read_planning_state(store.as_ref()).unwrap();
    assert_eq!(state["progress_history"].as_array().unwrap().len(), 1000);
}
