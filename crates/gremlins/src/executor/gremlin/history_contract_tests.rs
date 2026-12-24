use super::{
    history::{
        materialize as materialize_history, prepare as prepare_history_append, read_planning_state,
    },
    publication,
};
use crate::executor::state::{
    contracts::{CheckpointWrite, StateStore},
    temporary_store,
};
use serde_json::{json, Map, Value};

#[test]
fn full_trees_suppress_failed_replay_without_changing_checkpoints() {
    let filesystem = temporary_store();
    for boundary in [serde_json::json!("invalid"), serde_json::json!(10)] {
        let state = Map::from_iter([
            ("progress_history_bytes".into(), boundary),
            ("progress_history".into(), serde_json::json!([])),
            ("progress_history_complete".into(), Value::Bool(true)),
            ("unrelated".into(), serde_json::json!("preserved")),
        ]);
        {
            let store: &dyn StateStore = &filesystem;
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
    let filesystem = temporary_store();
    let inline = serde_json::json!([{"cursor":{"name":"inline"},"outputs":{}}]);
    for complete in [false, true] {
        {
            let store: &dyn StateStore = &filesystem;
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
        }
    }
}

#[test]
fn appended_history_replays_and_survives_resume() {
    let store = temporary_store();
    let winner = json!({"cursor":{"name":"winner"},"outputs":{}});
    let next = json!({"cursor":{"name":"next"},"outputs":{}});
    let mut committed = 0;
    for entry in [&winner, &next] {
        let current = store.read_checkpoint().unwrap();
        let mut proposed = current.decode_object().unwrap();
        let append = prepare_history_append(&mut proposed, entry).unwrap();
        assert_eq!(append.committed_bytes(), committed);
        committed += append.suffix().len() as u64;
        assert_eq!(
            store
                .replace_checkpoint_with_append(
                    current.version(),
                    &serde_json::to_vec(&proposed).unwrap(),
                    &append
                )
                .unwrap(),
            CheckpointWrite::Applied
        );
    }
    let raw = store.read_checkpoint().unwrap().decode_object().unwrap();
    assert!(!raw.contains_key("progress_history"));
    assert_eq!(raw["progress_history_bytes"], committed);
    let expected = read_planning_state(&store).unwrap();
    assert_eq!(materialize_history(&store), expected);
    assert_eq!(expected["progress_history"], json!([winner, next]));
    publication::resume(
        &store,
        &expected,
        &Map::from_iter([("edited".into(), Value::Bool(true))]),
        None,
        &Map::new(),
    )
    .unwrap();
    let raw = store.read_checkpoint().unwrap().decode_object().unwrap();
    assert_eq!(raw["edited"], true);
    assert_eq!(raw["progress_history_bytes"], committed);
    assert!(!raw.contains_key("progress_history"));
    let tree = materialize_history(&store);
    assert_eq!(tree["edited"], true);
    assert!(!tree.contains_key("progress_history_bytes"));
    assert_eq!(tree["progress_history"], expected["progress_history"]);
}

#[test]
fn publication_history_does_not_grow_state_checkpoint() {
    let mut state = Map::new();
    let store = temporary_store();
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
    state = read_planning_state(&store).unwrap();
    assert_eq!(state["progress_history"].as_array().unwrap().len(), 1000);
}
