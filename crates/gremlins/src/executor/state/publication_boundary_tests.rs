//! Publication-boundary coverage using the directoryless backend.
use super::contracts::ArtifactRead;
use super::*;
use crate::executor::gremlin::ArtifactReader;
use crate::executor::gremlin::{materialize_history, prepare_history_append, read_planning_state};
use crate::executor::state::contracts::{StateStore, FINISHED_MARKER};
use crate::executor::supervisor::{handle_resume, run_registry::RunRegistry};
use serde_json::json;

fn initialize_resume_definition(store: &dyn StateStore, source: &std::path::Path) {
    let bytes = serde_json::to_vec(&json!({
        "default_model": "openai/true",
        "stages": [{"name": "work", "type": "agent", "prompt": ["Do not dispatch."]}]
    }))
    .unwrap();
    crate::executor::gremlin::publication::initialize(store, &bytes).unwrap();
    let definition =
        crate::definition::r#static::StaticDefinition::deserialize_owned(&bytes).unwrap();
    let stage = definition.convert_stage(definition.stages()[0].clone());
    let predecessor = store.read_checkpoint().unwrap();
    let mut initial = materialize_history(store);
    initial.insert("definition_path".into(), json!(source));
    initial.insert(
        "cursor".into(),
        crate::executor::gremlin::cursor_frame(&stage),
    );
    assert_eq!(
        store
            .replace_checkpoint(
                predecessor.version(),
                &serde_json::to_vec(&initial).unwrap()
            )
            .unwrap(),
        crate::executor::state::contracts::CheckpointWrite::Applied
    );
}

fn registered_memory(source: &std::path::Path) -> (String, MemoryStore, Registration) {
    let id = format!("gr-boundary-{}", secure_token_hex(8).unwrap());
    let memory = MemoryStore::default();
    let predecessor = memory.read_checkpoint().unwrap();
    assert_eq!(
        memory
            .replace_checkpoint(
                predecessor.version(),
                &serde_json::to_vec(
                    json!({
                        "id": id, "kind": "boundary", "status": "stopped",
                        "stage": "work", "attempt": "original", "stage_inputs": {},
                        "ended_at": "original-end", "exit_code": 17,
                        "model": "openai/true", "model_override": "openai/true",
                        "model_selection_profile": ""
                    })
                    .as_object()
                    .unwrap()
                )
                .unwrap()
            )
            .unwrap(),
        crate::executor::state::contracts::CheckpointWrite::Applied
    );
    let registration = register_memory(&id, &memory);
    let state = crate::executor::gremlin::discovery::required_for_fixture(&id).unwrap();
    initialize_resume_definition(state.as_ref(), source);
    memory
        .publish_blob_if_absent("finished", b"original")
        .unwrap();
    (id, memory, registration)
}

struct ResetFailure;
impl Drop for ResetFailure {
    fn drop(&mut self) {
        set_resume_write_failure(None);
    }
}

// A current-thread runtime keeps the thread-local publication fault on the
// thread executing handle_resume. No provider or worker should be reached.
#[test]
fn handle_resume_memory_invalid_profile_and_publication_failure_do_not_dispatch() {
    crate::test_support::with_sandbox(None, |sandbox| {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
            .block_on(async {
                let (id, memory, _registration) =
                    registered_memory(&sandbox.join("project/.gremlins/boundary.gremlin.md"));
                let state = crate::executor::gremlin::discovery::required_for_fixture(&id).unwrap();
                let probe = format!("backing-probe-{}", secure_token_hex(8).unwrap());
                let payload = b"live directoryless backing\n";
                assert!(memory.publish_blob_if_absent(&probe, payload).unwrap());
                let read = state.as_ref().read_blob(&probe);
                memory.delete_blob(&probe).unwrap();
                assert_eq!(read.expect("read live memory backing probe"), payload);

                match std::fs::read_dir(crate::config::state_root()) {
                    Ok(entries) => {
                        for entry in entries {
                            let name = entry.expect("read state root entry").file_name();
                            let name = name.as_encoded_bytes();
                            let padded_attempt =
                                name.strip_prefix(id.as_bytes()).is_some_and(|suffix| {
                                    suffix.len() == 5
                                        && suffix[0] == b'-'
                                        && suffix[1..].iter().all(u8::is_ascii_digit)
                                });
                            assert!(
                                name != id.as_bytes() && !padded_attempt,
                                "directoryless run has a physical state entry"
                            );
                        }
                    }
                    Err(error) => assert_eq!(error.kind(), std::io::ErrorKind::NotFound),
                }
                let original = materialize_history(state.as_ref());
                let definition = read_definition(state.as_ref());
                let revision = original["definition_revision"].as_str().unwrap();
                let (shutdown, _receiver) = tokio::sync::watch::channel(false);
                let registry = Arc::new(RunRegistry::new(shutdown));
                for (model, fault, message) in [
                    ("profile/nonexistent-boundary-profile", None, "profile"),
                    (
                        "openai/true",
                        Some("snapshot"),
                        "failed to publish resume state",
                    ),
                    (
                        "openai/true",
                        Some("metadata"),
                        "failed to publish resume state",
                    ),
                    (
                        "openai/true",
                        Some("terminal-marker"),
                        "failed to publish resume state",
                    ),
                ] {
                    set_resume_write_failure(fault);
                    let reset = ResetFailure;
                    let response =
                        handle_resume(&json!({"id": id, "model": model}), &registry).await;
                    drop(reset);
                    assert_eq!(response["type"], "error", "{response}");
                    assert!(response.to_string().contains(message), "{response}");
                    assert!(
                        !registry.contains_run(&id).await,
                        "failure dispatched a worker"
                    );
                    tokio::task::yield_now().await;
                    assert!(!registry.contains_run(&id).await);
                    let reopened =
                        crate::executor::gremlin::discovery::required_for_fixture(&id).unwrap();
                    assert_eq!(materialize_history(reopened.as_ref()), original);
                    assert_eq!(read_definition(reopened.as_ref()), definition);
                    assert_eq!(
                        crate::executor::state::read_definition_archive(
                            reopened.as_ref(),
                            revision
                        )
                        .unwrap(),
                        definition
                    );
                    assert_eq!(memory.read_blob("finished").unwrap(), b"original");
                }
            });
    });
}

#[test]
fn handle_resume_memory_missing_or_corrupt_cursor_does_not_dispatch() {
    crate::test_support::with_sandbox(None, |sandbox| {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
            .block_on(async {
                for cursor in [
                    None,
                    Some(json!({"name": "unknown", "type": "agent", "done": false})),
                    Some(json!({"name": "work", "type": "exec", "done": false})),
                ] {
                    let (id, memory, _registration) =
                        registered_memory(&sandbox.join("project/.gremlins/boundary.gremlin.md"));
                    {
                        let predecessor = memory.read_checkpoint().unwrap();
                        let mut state = materialize_history(&memory);
                        match cursor {
                            Some(cursor) => {
                                state.insert("cursor".into(), cursor);
                            }
                            None => {
                                state.remove("cursor");
                            }
                        }
                        assert_eq!(
                            memory
                                .replace_checkpoint(
                                    predecessor.version(),
                                    &serde_json::to_vec(&state).unwrap()
                                )
                                .unwrap(),
                            crate::executor::state::contracts::CheckpointWrite::Applied
                        );
                    }
                    let state =
                        crate::executor::gremlin::discovery::required_for_fixture(&id).unwrap();
                    let original = materialize_history(state.as_ref());
                    let definition = read_definition(state.as_ref());
                    let revision = original["definition_revision"].as_str().unwrap();
                    let (shutdown, _receiver) = tokio::sync::watch::channel(false);
                    let registry = Arc::new(RunRegistry::new(shutdown));
                    let response =
                        handle_resume(&json!({"id": id, "model": "openai/true"}), &registry).await;
                    assert_eq!(response["type"], "error", "{response}");
                    assert!(response.to_string().contains("cursor"), "{response}");
                    assert!(
                        !registry.contains_run(&id).await,
                        "rejection dispatched a worker"
                    );
                    tokio::task::yield_now().await;
                    assert!(!registry.contains_run(&id).await);
                    let reopened =
                        crate::executor::gremlin::discovery::required_for_fixture(&id).unwrap();
                    assert_eq!(materialize_history(reopened.as_ref()), original);
                    assert_eq!(read_definition(reopened.as_ref()), definition);
                    assert_eq!(
                        crate::executor::state::read_definition_archive(
                            reopened.as_ref(),
                            revision
                        )
                        .unwrap(),
                        definition
                    );
                    assert_eq!(memory.read_blob("finished").unwrap(), b"original");
                }
            });
    });
}

#[test]
fn handle_resume_filesystem_postcommit_failures_do_not_dispatch() {
    crate::test_support::with_sandbox(None, |sandbox| {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
            .block_on(async {
                for fault in [
                    "commit-sync",
                    "terminal-marker",
                    "terminal-marker-sync",
                    "journal-commit",
                ] {
                    let id = format!("gr-commit-sync-{}", secure_token_hex(8).unwrap());
                    let initial = json!({
                        "id": id, "kind": "boundary", "status": "stopped",
                        "stage": "work", "attempt": 1, "stage_inputs": {},
                        "ended_at": "original-end", "exit_code": 17,
                        "model": "openai/true", "model_override": "openai/true",
                        "model_selection_profile": "",
                        "progress_history_complete": true, "progress_history": []
                    });
                    let store =
                        FileSystemStateStore::create(&id, initial.as_object().unwrap(), false)
                            .unwrap();
                    initialize_resume_definition(
                        &store,
                        &sandbox.join("project/.gremlins/boundary.gremlin.md"),
                    );
                    std::fs::write(store.root_dir().join("finished"), b"original").unwrap();
                    let original = materialize_history(&store);
                    let (shutdown, _receiver) = tokio::sync::watch::channel(false);
                    let registry = Arc::new(RunRegistry::new(shutdown));
                    set_resume_write_failure(Some(fault));
                    let reset = ResetFailure;
                    let response =
                        handle_resume(&json!({"id": id, "model": "openai/true"}), &registry).await;
                    drop(reset);
                    assert_eq!(response["type"], "error", "{response}");
                    let message = if fault == "commit-sync" {
                        "indeterminate"
                    } else {
                        "committed"
                    };
                    assert!(response.to_string().contains(message), "{response}");
                    assert!(store
                        .root_dir()
                        .join(".resume-model-recovery.json")
                        .exists());
                    assert!(
                        !registry.contains_run(&id).await,
                        "failed publication dispatched a worker"
                    );
                    tokio::task::yield_now().await;
                    assert!(!registry.contains_run(&id).await);
                    // Recovery preserves the selected revision without dispatching work.
                    let reopened =
                        crate::executor::gremlin::discovery::required_for_fixture(&id).unwrap();
                    assert_eq!(
                        Gremlin::recover_checkpoint(reopened.as_ref()).unwrap(),
                        CheckpointRecovery::Recovered
                    );
                    let committed = reopened
                        .as_ref()
                        .read_checkpoint()
                        .unwrap()
                        .decode_object()
                        .unwrap();
                    assert_ne!(
                        committed["definition_revision"],
                        original["definition_revision"]
                    );
                    let revision = committed["definition_revision"].as_str().unwrap();
                    assert_eq!(
                        read_definition(reopened.as_ref()),
                        crate::executor::state::read_definition_archive(
                            reopened.as_ref(),
                            revision
                        )
                        .unwrap()
                    );
                    assert!(!reopened
                        .as_ref()
                        .try_exists(FINISHED_MARKER)
                        .expect("look up finished marker"));
                    assert!(!registry.contains_run(&id).await);
                }
            });
    });
}

#[test]
fn memory_readers_resolve_committed_revisions_during_publication() {
    let sandbox = tempfile::tempdir().unwrap();
    let (id, memory, _registration) =
        registered_memory(&sandbox.path().join(".gremlins/boundary.gremlin.md"));
    let state = crate::executor::gremlin::discovery::required_for_fixture(&id).unwrap();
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
            let expected = materialize_history(&writer);
            let bytes = format!("snapshot {index}");
            let fields = json!({"snapshot_number": index})
                .as_object()
                .unwrap()
                .clone();
            crate::executor::gremlin::publication::resume(
                &writer,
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
    let state = crate::executor::gremlin::discovery::required_for_fixture(&id).unwrap();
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
                crate::executor::gremlin::publication::resume(
                    &memory,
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
    set_resume_write_failure(Some("metadata"));
    let reset = ResetFailure;
    let failure = crate::executor::gremlin::publication::resume(
        &memory,
        &committed,
        &Map::new(),
        Some(b"uncommitted successor"),
        &Map::new(),
    );
    drop(reset);
    assert!(failure.is_err());
    let reopened = crate::executor::gremlin::discovery::required_for_fixture(&id).unwrap();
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
    use crate::executor::gremlin::{Gremlin, ResumeModelInput};
    use crate::executor::state::contracts::{CheckpointWrite, RUN_LOG_BLOB, TOKEN_USAGE_JSONL};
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
                let predecessor =
                    crate::executor::gremlin::discovery::required_for_fixture(&id).unwrap();
                let source = predecessor.as_ref();
                let input = "artifact://input.bin";
                let output = "artifact://work-output.bin";
                let input_bytes = b"\0\xffretained\x80input";
                let input_binding = crate::executor::gremlin::publish_bytes(
                    source,
                    &Uri::parse(input).unwrap(),
                    input_bytes,
                )
                .await
                .unwrap();
                let output_binding = crate::executor::gremlin::publish_bytes(
                    source,
                    &Uri::parse(output).unwrap(),
                    b"discarded output",
                )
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
                let journal = history::journal_name(history::JOURNAL_SLOT).unwrap();
                let companions = [
                    (RUN_LOG_BLOB, b"predecessor log\n".as_slice()),
                    (TOKEN_USAGE_JSONL, b"{\"usage\":17}\n".as_slice()),
                    ("bin/helper", b"#!/bin/sh\nprintf helper\n".as_slice()),
                ];
                for (name, bytes) in companions {
                    assert!(source.publish_blob_if_absent(name, bytes).unwrap());
                }
                assert!(source
                    .publish_blob_if_absent("unrelated", b"do not inherit")
                    .unwrap());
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
                let conflict = crate::executor::gremlin::publish_rewind(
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
                    crate::executor::gremlin::discovery::required_for_fixture(&id)
                        .unwrap()
                        .as_ref()
                        .read_checkpoint()
                        .unwrap()
                        .bytes(),
                    original_checkpoint.bytes()
                );

                set_resume_write_failure(Some("metadata"));
                let reset = ResetFailure;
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
                let reopened =
                    crate::executor::gremlin::discovery::required_for_fixture(&id).unwrap();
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
                assert_eq!(
                    reopened.as_ref().read_blob("finished").unwrap(),
                    b"original"
                );

                let (worker, stage, _) = Gremlin::prepare_resume_claimed(
                    &claim,
                    Some("work".into()),
                    ResumeModelInput::Selection("openai/true".into()),
                )
                .await
                .unwrap();
                assert_eq!(stage, "work");
                let selected_successor =
                    crate::executor::gremlin::discovery::required_for_fixture(&id).unwrap();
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
                assert_eq!(successor.read_blob("definition.json").unwrap(), definition);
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
                for (name, bytes) in companions {
                    assert_eq!(successor.read_blob(name).unwrap(), bytes);
                }
                for absent in ["finished", journal, "unrelated"] {
                    assert!(!successor.try_exists(absent).unwrap(), "{absent}");
                }
                assert_eq!(
                    successor.read_blob("successor-only").unwrap(),
                    b"selected backing"
                );
                let fresh = crate::executor::gremlin::discovery::required_for_fixture(&id).unwrap();
                assert_eq!(
                    fresh.as_ref().read_blob("successor-only").unwrap(),
                    b"selected backing"
                );
                let fresh = crate::executor::gremlin::discovery::optional_for_fixture(&id)
                    .unwrap()
                    .unwrap();
                assert_eq!(
                    fresh.read_blob("successor-only").unwrap(),
                    b"selected backing"
                );
                assert!(!source.try_exists("successor-only").unwrap());
                assert_eq!(
                    source.read_checkpoint().unwrap().bytes(),
                    original_checkpoint.bytes()
                );
                assert_eq!(
                    ArtifactReader::new(source).read_bindings().await.unwrap(),
                    original_bindings
                );
                assert_eq!(read_definition(predecessor.as_ref()), original_definition);
                assert_eq!(source.read_blob("finished").unwrap(), b"original");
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
                let conflict = crate::executor::gremlin::publish_rewind(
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
                    crate::executor::gremlin::discovery::required_for_fixture(&id)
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
                let next = crate::executor::gremlin::publish_rewind(
                    successor,
                    &selected,
                    &[input.into()],
                    &padded,
                    &inherited,
                )
                .await
                .unwrap();
                let fresh = crate::executor::gremlin::discovery::required_for_fixture(&id).unwrap();
                let exact = fresh.as_ref().read_checkpoint().unwrap();
                assert_eq!(exact.bytes(), padded);
                assert_eq!(next.read_checkpoint().unwrap().bytes(), padded);
                assert!(!fresh.as_ref().try_exists("successor-only").unwrap());
                assert_eq!(
                    read_definition_archive(next.as_ref(), original_revision).unwrap(),
                    original_definition
                );
                assert_eq!(
                    read_definition_archive(next.as_ref(), revision).unwrap(),
                    definition
                );
                assert_eq!(next.read_blob("definition.json").unwrap(), definition);
                let mut edited = exact.decode_object().unwrap();
                edited.insert("ordinary_edit".into(), json!("visible"));
                assert_eq!(
                    next.replace_checkpoint(exact.version(), &serde_json::to_vec(&edited).unwrap())
                        .unwrap(),
                    CheckpointWrite::Applied
                );
                assert_eq!(
                    crate::executor::gremlin::discovery::optional_for_fixture(&id)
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
