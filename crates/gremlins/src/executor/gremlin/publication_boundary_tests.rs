use super::publication_boundary_fixture::{read_definition, registered_memory};
use super::{
    discovery, materialize_history, prepare_history_append, prepare_rewind_destination,
    read_planning_state, ArtifactReader, Gremlin, ResumeModelInput, FINISHED_SLOT,
};
use crate::executor::state;
use crate::executor::supervisor::run_registry::RunRegistry;
use serde_json::{json, Map};
use state::contracts::{ArtifactRead, CheckpointWrite};
use state::publication_boundary_fixture as physical;
use state::read_definition_archive;
use std::sync::{Arc, Barrier};

#[test]
fn memory_readers_resolve_committed_revisions_during_publication() {
    let sandbox = tempfile::tempdir().unwrap();
    let (id, memory, _registration) =
        registered_memory(&sandbox.path().join(".gremlins/boundary.gremlin.md"));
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
    let writer = memory.clone();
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
fn memory_competition_and_failed_successor_retain_predecessors() {
    let sandbox = tempfile::tempdir().unwrap();
    let (id, memory, _registration) =
        registered_memory(&sandbox.path().join(".gremlins/boundary.gremlin.md"));
    let state = discovery::required(&id).unwrap();
    let initial = materialize_history(state.as_ref());
    let initial_revision = initial["definition_revision"].as_str().unwrap().to_owned();
    let initial_bytes = read_definition(state.as_ref());
    let barrier = Arc::new(Barrier::new(3));
    let writers: Vec<_> = (0..2)
        .map(|index| {
            let memory = memory.clone();
            let expected = initial.clone();
            let barrier = barrier.clone();
            std::thread::spawn(move || {
                barrier.wait();
                super::publication::resume(
                    memory.as_ref(),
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
        memory.as_ref(),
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

#[test]
fn claimed_memory_rewind_publishes_complete_successors_without_rebinding_old_handles() {
    use crate::artifacts::uri::Uri;
    use std::future::Future;
    use std::task::Poll;

    crate::test_support::with_sandbox(None, |sandbox| {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
            .block_on(async {
                let (id, memory, _registration) =
                    registered_memory(&sandbox.join("project/.gremlins/boundary.gremlin.md"));
                let predecessor = discovery::required(&id).unwrap();
                let source = predecessor.as_ref();
                let input = "artifact://input.bin";
                let output = "artifact://work-output.bin";
                let input_bytes = b"\0\xffretained\x80input";
                let input_binding =
                    super::publish_bytes(source, &Uri::parse(input).unwrap(), input_bytes)
                        .await
                        .unwrap();
                let output_binding =
                    super::publish_bytes(source, &Uri::parse(output).unwrap(), b"discarded output")
                        .await
                        .unwrap();
                let source_checkpoint = source.read_checkpoint().unwrap();
                let mut initial = source_checkpoint.decode_object().unwrap();
                initial.insert("progress_history_complete".into(), json!(true));
                initial.insert("progress_history".into(), json!([]));
                assert_eq!(
                    source
                        .replace_checkpoint(
                            source_checkpoint.version(),
                            &serde_json::to_vec(&initial).unwrap()
                        )
                        .unwrap(),
                    crate::executor::state::contracts::CheckpointWrite::Applied
                );
                let checkpoint = source.read_checkpoint().unwrap();
                let mut recorded = checkpoint.decode_object().unwrap();
                let entry =
                    json!({"cursor": recorded["cursor"], "outputs": {output: output_binding}});
                let append = prepare_history_append(&mut recorded, &entry).unwrap();
                assert_eq!(
                    source
                        .replace_checkpoint_with_append(
                            checkpoint.version(),
                            &serde_json::to_vec(&recorded).unwrap(),
                            &append,
                        )
                        .unwrap(),
                    CheckpointWrite::Applied
                );
                let log = b"predecessor log\n";
                let usage = b"{\"usage\":17}\n";
                let helper = b"#!/bin/sh\nprintf helper\n";
                physical::seed_companions(source, log, usage, helper, b"do not inherit");
                let expected = read_planning_state(source).unwrap();
                assert_eq!(expected["progress_history"], json!([entry]));
                let original_checkpoint = source.read_checkpoint().unwrap();
                let original_bindings = ArtifactReader::new(source).read_bindings().await.unwrap();
                let original_definition = read_definition(predecessor.as_ref());
                let original_revision = expected["definition_revision"].as_str().unwrap();
                let reservation = source.reserve_checkpoint_writer().await.unwrap();
                let (shutdown, _receiver) = tokio::sync::watch::channel(false);
                let registry = Arc::new(RunRegistry::new(shutdown));
                let claim = registry.claim_inactive_run(&id).await.unwrap();

                let (destination, requested) =
                    prepare_rewind_destination(&expected, &expected, None).unwrap();
                let mut changed_entry = expected.clone();
                changed_entry["progress_history"][0]["outputs"][output] = json!("changed binding");
                let conflict = super::publish_rewind(
                    source,
                    &changed_entry,
                    &[input.into()],
                    &destination,
                    &requested,
                )
                .await
                .unwrap_err();
                assert!(conflict.to_string().contains("conflict"));
                assert_eq!(
                    discovery::required(&id)
                        .unwrap()
                        .as_ref()
                        .read_checkpoint()
                        .unwrap()
                        .bytes(),
                    original_checkpoint.bytes()
                );

                let reset = state::scoped_resume_write_failure(Some("metadata"));
                let failed = Gremlin::prepare_resume_claimed(
                    &claim,
                    Some("work".into()),
                    ResumeModelInput::Selection("openai/true".into()),
                )
                .await;
                drop(reset);
                let error = match failed {
                    Err(error) => error,
                    Ok(_) => panic!("fault did not reject fork"),
                };
                assert!(error.contains("failed to fork state"), "{error}");
                assert!(error.contains("metadata"), "{error}");
                let reopened = discovery::required(&id).unwrap();
                assert_eq!(
                    reopened.as_ref().read_checkpoint().unwrap().bytes(),
                    original_checkpoint.bytes()
                );
                assert_eq!(
                    ArtifactReader::new(reopened.as_ref())
                        .read_bindings()
                        .await
                        .unwrap(),
                    original_bindings
                );
                assert_eq!(read_definition(reopened.as_ref()), original_definition);
                assert_eq!(FINISHED_SLOT.read(reopened.as_ref()).unwrap(), b"original");

                let (worker, stage, _) = Gremlin::prepare_resume_claimed(
                    &claim,
                    Some("work".into()),
                    ResumeModelInput::Selection("openai/true".into()),
                )
                .await
                .unwrap();
                assert_eq!(stage, "work");
                let selected_successor = discovery::required(&id).unwrap();
                let successor = selected_successor.as_ref();
                let selected = read_planning_state(successor).unwrap();
                assert_eq!(selected["status"], "running");
                assert_eq!(selected["stage"], "work");
                let revision = selected["definition_revision"].as_str().unwrap();
                assert_ne!(revision, original_revision);
                let definition = read_definition(successor);
                worker.assert_selected_successor(&definition);
                assert_eq!(
                    read_definition_archive(successor, revision).unwrap(),
                    definition
                );
                assert_eq!(state::snapshot_store_alias(successor).unwrap(), definition);
                assert_eq!(
                    read_definition_archive(successor, original_revision).unwrap(),
                    original_definition
                );
                assert_eq!(
                    ArtifactReader::new(successor)
                        .data_uri(input)
                        .await
                        .unwrap(),
                    input_binding
                );
                assert_eq!(
                    ArtifactReader::new(successor)
                        .read_bound_bytes(input)
                        .await
                        .unwrap(),
                    input_bytes
                );
                assert!(ArtifactReader::new(successor)
                    .data_uri(output)
                    .await
                    .is_err());
                physical::assert_inherited_companions(successor, log, usage, helper);
                assert!(!FINISHED_SLOT.try_exists(successor).unwrap());
                physical::assert_rewind_exclusions(successor);
                physical::assert_successor_probe(successor, b"selected backing");
                let fresh = discovery::required(&id).unwrap();
                physical::assert_successor_probe(fresh.as_ref(), b"selected backing");
                let fresh = discovery::optional(&id).unwrap().unwrap();
                physical::assert_successor_probe(fresh.as_ref(), b"selected backing");
                physical::assert_successor_probe_absent(source);
                assert_eq!(
                    source.read_checkpoint().unwrap().bytes(),
                    original_checkpoint.bytes()
                );
                assert_eq!(
                    ArtifactReader::new(source).read_bindings().await.unwrap(),
                    original_bindings
                );
                assert_eq!(read_definition(predecessor.as_ref()), original_definition);
                assert_eq!(FINISHED_SLOT.read(source).unwrap(), b"original");
                let mut old_drain = std::pin::pin!(source.drain_writers());
                let mut new_drain = std::pin::pin!(successor.drain_writers());
                let waker = futures::task::noop_waker();
                let mut context = std::task::Context::from_waker(&waker);
                assert!(matches!(
                    old_drain.as_mut().poll(&mut context),
                    Poll::Pending
                ));
                assert!(matches!(
                    new_drain.as_mut().poll(&mut context),
                    Poll::Ready(())
                ));
                drop(reservation);
                old_drain.await;
                let conflict = super::publish_rewind(
                    source,
                    &expected,
                    &[input.into()],
                    &destination,
                    &requested,
                )
                .await
                .unwrap_err();
                assert!(conflict.to_string().contains("conflict"));
                assert_eq!(
                    discovery::required(&id)
                        .unwrap()
                        .as_ref()
                        .read_checkpoint()
                        .unwrap()
                        .bytes(),
                    successor.read_checkpoint().unwrap().bytes()
                );

                let (encoded, inherited) =
                    prepare_rewind_destination(&selected, &selected, None).unwrap();
                let mut padded = b" \n\t".to_vec();
                padded.extend_from_slice(&encoded);
                padded.extend_from_slice(b"\n \t");
                let next = super::publish_rewind(
                    successor,
                    &selected,
                    &[input.into()],
                    &padded,
                    &inherited,
                )
                .await
                .unwrap();
                let fresh = discovery::required(&id).unwrap();
                let exact = fresh.as_ref().read_checkpoint().unwrap();
                assert_eq!(exact.bytes(), padded);
                assert_eq!(next.read_checkpoint().unwrap().bytes(), padded);
                physical::assert_successor_probe_absent(fresh.as_ref());
                assert_eq!(
                    read_definition_archive(next.as_ref(), original_revision).unwrap(),
                    original_definition
                );
                assert_eq!(
                    read_definition_archive(next.as_ref(), revision).unwrap(),
                    definition
                );
                assert_eq!(
                    state::snapshot_store_alias(next.as_ref()).unwrap(),
                    definition
                );
                let mut edited = exact.decode_object().unwrap();
                edited.insert("ordinary_edit".into(), json!("visible"));
                assert_eq!(
                    next.replace_checkpoint(exact.version(), &serde_json::to_vec(&edited).unwrap())
                        .unwrap(),
                    CheckpointWrite::Applied
                );
                assert_eq!(
                    discovery::optional(&id)
                        .unwrap()
                        .unwrap()
                        .read_checkpoint()
                        .unwrap()
                        .decode_object()
                        .unwrap(),
                    edited
                );
                drop(claim);
                drop(memory);
            });
    });
}
