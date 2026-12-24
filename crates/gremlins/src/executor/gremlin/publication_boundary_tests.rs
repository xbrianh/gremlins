use super::publication_boundary_fixture::{read_definition, registered_store};
use super::{discovery, materialize_history};
use crate::executor::state;
use serde_json::{json, Map};
use std::sync::{Arc, Barrier};

#[test]
fn readers_resolve_committed_revisions_during_publication() {
    let sandbox = tempfile::tempdir().unwrap();
    let (id, store, _registration) =
        registered_store(&sandbox.path().join(".gremlins/boundary.gremlin.md"));
    let state = discovery::required(&id).unwrap();
    let original = state
        .as_ref()
        .read_checkpoint()
        .unwrap()
        .decode_object()
        .unwrap();
    let predecessor = original["definition_revision"].as_str().unwrap().to_owned();
    let original_bytes = read_definition(state.as_ref());
    let barrier = Arc::new(Barrier::new(2));
    let writer_barrier = barrier.clone();
    let writer = store.clone();
    let thread = std::thread::spawn(move || {
        writer_barrier.wait();
        for index in 0..100 {
            let expected = materialize_history(writer.as_ref());
            let bytes = format!("snapshot {index}");
            let fields = json!({"snapshot_number": index})
                .as_object()
                .unwrap()
                .clone();
            super::publication::resume(
                writer.as_ref(),
                &expected,
                &fields,
                Some(bytes.as_bytes()),
                &Map::new(),
            )
            .unwrap();
            std::thread::yield_now();
        }
    });
    barrier.wait();
    // Resolve the revision selected by each captured metadata snapshot, not a
    // mutable alias that can legitimately advance between two separate reads.
    for _ in 0..200 {
        let snapshot = state
            .as_ref()
            .read_checkpoint()
            .unwrap()
            .decode_object()
            .unwrap();
        let revision = snapshot["definition_revision"].as_str().unwrap();
        let bytes =
            crate::executor::state::read_definition_archive(state.as_ref(), revision).unwrap();
        match snapshot.get("snapshot_number") {
            Some(index) => assert_eq!(
                bytes,
                format!("snapshot {}", index.as_u64().unwrap()).as_bytes()
            ),
            None => assert_eq!(bytes, original_bytes),
        }
        std::thread::yield_now();
    }
    thread.join().unwrap();
    assert_eq!(
        crate::executor::state::read_definition_archive(state.as_ref(), &predecessor).unwrap(),
        original_bytes
    );
    assert_eq!(
        materialize_history(state.as_ref())["definition_history"]
            .as_array()
            .unwrap()
            .len(),
        101
    );
}

#[test]
fn competition_and_failed_successor_retain_predecessors() {
    let sandbox = tempfile::tempdir().unwrap();
    let (id, store, _registration) =
        registered_store(&sandbox.path().join(".gremlins/boundary.gremlin.md"));
    let state = discovery::required(&id).unwrap();
    let initial = materialize_history(state.as_ref());
    let initial_revision = initial["definition_revision"].as_str().unwrap().to_owned();
    let initial_bytes = read_definition(state.as_ref());
    let barrier = Arc::new(Barrier::new(3));
    let writers: Vec<_> = (0..2)
        .map(|index| {
            let store = store.clone();
            let expected = initial.clone();
            let barrier = barrier.clone();
            std::thread::spawn(move || {
                barrier.wait();
                super::publication::resume(
                    store.as_ref(),
                    &expected,
                    &Map::new(),
                    Some(format!("winner {index}").as_bytes()),
                    &Map::new(),
                )
            })
        })
        .collect();
    barrier.wait();
    let outcomes: Vec<_> = writers
        .into_iter()
        .map(|writer| writer.join().unwrap())
        .collect();
    assert_eq!(outcomes.iter().filter(|result| result.is_ok()).count(), 1);
    assert!(outcomes
        .iter()
        .filter_map(|result| result.as_ref().err())
        .all(|error| error.contains("conflict")));
    let committed = materialize_history(state.as_ref());
    let history = committed["definition_history"].as_array().unwrap();
    assert_eq!(history.len(), 2);
    assert_eq!(history[1]["predecessor"], initial_revision);
    let winner = read_definition(state.as_ref());
    let reset = state::scoped_resume_write_failure(Some("metadata"));
    let failure = super::publication::resume(
        store.as_ref(),
        &committed,
        &Map::new(),
        Some(b"uncommitted successor"),
        &Map::new(),
    );
    drop(reset);
    assert!(failure.is_err());
    let reopened = discovery::required(&id).unwrap();
    assert_eq!(materialize_history(reopened.as_ref()), committed);
    assert_eq!(read_definition(reopened.as_ref()), winner);
    assert_eq!(
        crate::executor::state::read_definition_archive(reopened.as_ref(), &initial_revision)
            .unwrap(),
        initial_bytes
    );
    assert_eq!(
        crate::executor::state::read_definition_archive(
            reopened.as_ref(),
            committed["definition_revision"].as_str().unwrap(),
        )
        .unwrap(),
        winner
    );
}
