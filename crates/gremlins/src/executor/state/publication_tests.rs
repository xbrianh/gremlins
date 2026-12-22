use super::memory_store::MemoryStore;
use super::*;
use crate::executor::gremlin::prepare_rewind_destination;
use crate::executor::state::contracts::{CheckpointRecovery, StateStore};

#[path = "publication_boundary_tests.rs"]
mod boundary;
#[path = "stream_tests.rs"]
mod stream_tests;
use std::sync::Barrier;

fn read_definition(state: &StateData) -> Vec<u8> {
    crate::executor::gremlin::definition_bytes_from_store(state.store_ref()).unwrap()
}

struct Registration(String);
impl Drop for Registration {
    fn drop(&mut self) {
        StateData::unregister_backend_resolver(&self.0);
    }
}

#[tokio::test]
async fn recorded_rewind_retains_directoryless_child_binding() {
    use crate::artifacts::uri::Uri;
    use crate::builders::composite::{ParallelBuilder, SequenceBuilder};
    use crate::executor::rewind::plan;
    use crate::executor::test_harness::exec;
    use serde_json::json;

    let id = format!("rewind-memory-{}", secure_token_hex(8).unwrap());
    let child = MemoryStore::default();
    let keep = "artifact://retained.bin";
    let binding = child
        .write_bound_bytes(&Uri::parse(keep).unwrap(), b"\0\xff\x80saved")
        .await
        .unwrap();
    let prefix = json!({"name":"branch", "type":"sequence", "done":false,
        "iteration":1, "child_index":0,
        "child":{"name":"prefix", "type":"exec", "done":true}});
    let history = json!([{"cursor":prefix, "outputs":{keep:binding}}]);
    let snapshot = json!({
        "id":id,
        "cursor":{"name":"branch", "type":"sequence", "done":true,
            "iteration":1, "child_index":1},
        "progress_history_complete":true, "progress_history":history
    });
    child.write_state(snapshot.as_object().unwrap()).unwrap();
    let backend = child.clone();
    let resolver_id = id.clone();
    StateData::register_backend_resolver(&id, move |candidate| {
        (candidate == resolver_id)
            .then(|| Ok(Box::new(backend.clone()) as Box<dyn StateStore + Send + Sync>))
    });
    let _registration = Registration(id.clone());
    let stages = vec![ParallelBuilder::new("group")
        .stage(
            SequenceBuilder::new("branch")
                .stage(exec("prefix", "true"))
                .stage(exec("leaf", "true"))
                .build()
                .unwrap(),
        )
        .build()
        .unwrap()];
    let parent = MemoryStore::default();
    let state = json!({
        "cursor":{"name":"group", "type":"parallel", "done":false,
            "branches":{"branch":{"name":"branch", "type":"branch",
                "done":true, "cursor_run_id":id}}},
        "progress_history_complete":true, "progress_history":[]
    });
    let rewind = plan(
        &parent,
        &stages,
        state.as_object().unwrap(),
        "group.branch.leaf",
    )
    .await
    .unwrap();
    let seed = &rewind.cursor["branches"]["branch"]["rewind_seed"];
    assert_eq!(seed["cursor"]["child"]["name"], "leaf");
    assert_eq!(seed["keys"], json!([keep]));
    assert_eq!(
        seed["source_snapshot"],
        json!({
            "bindings":{keep:binding}, "history":history
        })
    );
}

#[test]
fn memory_marker_invalidation_is_atomic_with_conditional_commit() {
    for definition in [None, Some(b"successor".as_slice())] {
        let memory = MemoryStore::default();
        crate::executor::gremlin::publication::initialize(&memory, b"initial").unwrap();
        memory
            .publish_blob_if_absent("finished", b"original")
            .unwrap();
        let expected = memory.state_tree();
        set_resume_write_failure(Some("terminal-marker"));
        let result = crate::executor::gremlin::publication::resume(
            &memory,
            &expected,
            &Map::new(),
            definition,
            &Map::new(),
        );
        set_resume_write_failure(None);
        assert!(result.unwrap_err().contains("terminal-marker"));
        assert_eq!(memory.state_tree(), expected);
        assert!(memory.exists("finished"));
        crate::executor::gremlin::publication::resume(
            &memory,
            &expected,
            &Map::new(),
            definition,
            &Map::new(),
        )
        .unwrap();
        assert!(!memory.exists("finished"));
    }
}

#[test]
fn publication_contract_for_filesystem_and_memory() {
    for filesystem in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let id = format!("publication-contract-{}", secure_token_hex(8).unwrap());
        let resolver_id = id.clone();
        let memory = MemoryStore::default();
        if filesystem {
            std::fs::write(dir.path().join("state.json"), "{}").unwrap();
            let root = dir.path().to_path_buf();
            StateData::register_backend_resolver(&id, move |candidate| {
                (candidate == resolver_id).then(|| {
                    Ok(Box::new(FileSystemStateStore::from_path(root.clone()))
                        as Box<dyn StateStore + Send + Sync>)
                })
            });
        } else {
            let backend = memory.clone();
            StateData::register_backend_resolver(&id, move |candidate| {
                (candidate == resolver_id)
                    .then(|| Ok(Box::new(backend.clone()) as Box<dyn StateStore + Send + Sync>))
            });
        }
        let _registration = Registration(id.clone());
        let state = StateData::open(&id).unwrap();
        if filesystem {
            std::fs::write(dir.path().join("finished"), b"original").unwrap();
        } else {
            memory
                .publish_blob_if_absent("finished", b"original")
                .unwrap();
        }
        crate::executor::gremlin::publication::initialize(state.store_ref(), b"initial snapshot")
            .unwrap();
        assert!(
            state.exists("finished"),
            "initialization must retain marker"
        );
        let before_refresh = state.state_tree();
        crate::executor::gremlin::publication::refresh(
            state.store_ref(),
            &before_refresh,
            b"refreshed snapshot",
        )
        .unwrap();
        assert!(state.exists("finished"), "refresh must retain marker");
        assert_eq!(read_definition(&state), b"refreshed snapshot");
        let initial = state.state_tree();
        for fault in ["snapshot", "metadata"] {
            set_resume_write_failure(Some(fault));
            let result = crate::executor::gremlin::publication::resume(
                state.store_ref(),
                &initial,
                &Map::new(),
                Some(b"failed snapshot"),
                &Map::new(),
            );
            set_resume_write_failure(None);
            assert!(result.is_err(), "{filesystem}: {fault}");
            drop(state.store_handle());
            let restarted = StateData::open(&id).unwrap();
            assert_eq!(restarted.state_tree(), initial);
            assert_eq!(read_definition(&restarted), b"refreshed snapshot");
            assert!(restarted.exists("finished"));
        }
        let barrier = Arc::new(Barrier::new(3));
        let writers: Vec<_> = (0..2)
            .map(|index| {
                let store = state.store_handle();
                let expected = initial.clone();
                let barrier = barrier.clone();
                std::thread::spawn(move || {
                    barrier.wait();
                    crate::executor::gremlin::publication::resume(
                        store.as_ref(),
                        &expected,
                        &Map::new(),
                        Some(format!("winner {index}").as_bytes()),
                        &Map::new(),
                    )
                    .is_ok()
                })
            })
            .collect();
        barrier.wait();
        assert_eq!(
            writers
                .into_iter()
                .map(|thread| usize::from(thread.join().unwrap()))
                .sum::<usize>(),
            1
        );
        assert!(
            !state.exists("finished"),
            "successful resume retained marker"
        );
        let committed = state.state_tree();
        let revision = committed["definition_revision"].as_str().unwrap();
        let bytes =
            crate::executor::state::read_definition_archive(state.store_ref(), revision).unwrap();
        // The mutable compatibility alias is deliberately stale on restart.
        if filesystem {
            std::fs::write(dir.path().join("definition.json"), b"stale alias").unwrap();
        } else {
            memory.delete_blob("definition.json").unwrap();
            memory
                .publish_blob_if_absent("definition.json", b"stale alias")
                .unwrap();
        }
        drop(state);
        let restarted = StateData::open(&id).unwrap();
        assert_eq!(restarted.state_tree(), committed);
        assert_eq!(read_definition(&restarted), bytes);
        assert_eq!(
            restarted.store_handle().recover_checkpoint().unwrap(),
            CheckpointRecovery::Clean
        );
        assert_eq!(restarted.state_tree(), committed);
    }
}

#[test]
fn snapshot_metadata_contract_for_filesystem_and_memory() {
    let legacy = b" \n{\"default_model\":\"openai/parent\"} \n";
    let selection = serde_json::json!({
        "requested": "profile/snapshot", "model": "openai/resolved"
    });
    let valid = serde_json::to_vec(&serde_json::json!({
        "default_model": "openai/resolved", "resolved_model_selection": selection
    }))
    .unwrap();
    let mut valid_entries = Vec::new();
    for filesystem in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let initial = serde_json::json!({
            "attempt": 1, "model_override": "profile/parent"
        })
        .as_object()
        .unwrap()
        .clone();
        let memory = MemoryStore::default();
        let store: Box<dyn StateStore + Send + Sync> = if filesystem {
            std::fs::write(
                dir.path().join("state.json"),
                serde_json::to_vec(&initial).unwrap(),
            )
            .unwrap();
            Box::new(FileSystemStateStore::from_path(dir.path().to_path_buf()))
        } else {
            memory.write_state(&initial).unwrap();
            Box::new(memory)
        };
        crate::executor::gremlin::publication::initialize(store.as_ref(), legacy).unwrap();
        let initial = store.state_tree();
        let fields = serde_json::json!({
            "attempt": 2, "model_override": "profile/child"
        })
        .as_object()
        .unwrap()
        .clone();
        let malformed = b"\xff{not a snapshot\n";
        crate::executor::gremlin::publication::resume(
            store.as_ref(),
            &initial,
            &fields,
            Some(malformed),
            &Map::new(),
        )
        .unwrap();
        let imported = store.state_tree();
        let history = imported["definition_history"].as_array().unwrap();
        assert_eq!(history.len(), 2);
        assert_eq!(history[0]["attempt"], 1);
        assert_eq!(history[0]["requested_selection"], "profile/parent");
        assert_eq!(history[0]["resolved_selection"], "openai/parent");
        assert_eq!(history[0]["predecessor"], Value::Null);
        assert_eq!(history[1]["attempt"], 2);
        assert_eq!(history[1]["requested_selection"], "profile/child");
        assert_eq!(history[1]["predecessor"], history[0]["id"]);
        assert!(history[1].get("resolved_selection").is_none());
        for (entry, bytes) in history
            .iter()
            .zip([legacy.as_slice(), malformed.as_slice()])
        {
            assert!(entry["timestamp"]
                .as_str()
                .is_some_and(|value| !value.is_empty()));
            assert_eq!(
                crate::executor::state::read_definition_archive(
                    store.as_ref(),
                    entry["id"].as_str().unwrap(),
                )
                .unwrap(),
                bytes
            );
        }
        let metadata = serde_json::json!({"reason": "contract"})
            .as_object()
            .unwrap()
            .clone();
        crate::executor::gremlin::publication::resume(
            store.as_ref(),
            &imported,
            &Map::new(),
            Some(&valid),
            &metadata,
        )
        .unwrap();
        let committed = store.state_tree();
        let mut entry = committed["definition_history"][2]
            .as_object()
            .unwrap()
            .clone();
        assert_eq!(entry["requested_selection"], "profile/snapshot");
        assert_eq!(entry["resolved_selection"], selection);
        assert_eq!(entry["reason"], "contract");
        assert_eq!(entry["attempt"], 2);
        assert_eq!(entry["predecessor"], history[1]["id"]);
        assert_eq!(
            crate::executor::state::read_definition_archive(
                store.as_ref(),
                entry["id"].as_str().unwrap(),
            )
            .unwrap(),
            valid
        );
        for generated in ["id", "predecessor", "timestamp"] {
            entry.remove(generated);
        }
        valid_entries.push(entry);
    }
    assert_eq!(valid_entries[0], valid_entries[1]);
}

#[test]
fn ordinary_and_rewind_publications_conflict_in_both_orders() {
    use std::os::unix::fs::PermissionsExt;

    crate::test_support::with_sandbox(None, |_| {
        tokio::runtime::Runtime::new().unwrap().block_on(async {
            for rewind_first in [false, true] {
                let id = format!("publication-order-{rewind_first}");
                let initial = serde_json::json!({"id": id, "attempt": 1});
                let store =
                    FileSystemStateStore::create(&id, initial.as_object().unwrap(), false).unwrap();
                crate::executor::gremlin::publication::initialize(&store, b"A").unwrap();
                let expected = store.state_tree();
                let mut child_fields = expected.clone();
                child_fields.insert("attempt".into(), Value::from(2));
                let (destination, companions) =
                    prepare_rewind_destination(&expected, &child_fields, Some(b"B")).unwrap();
                if rewind_first {
                    std::fs::remove_file(store.root_dir().join("definition.json")).unwrap();
                    let child = store
                        .fork_to_stage_conditional(&expected, &[], &destination, &companions)
                        .await
                        .unwrap();
                    assert_eq!(store.state_tree(), expected);
                    let result = crate::executor::gremlin::publication::resume(
                        &store,
                        &expected,
                        &Map::new(),
                        Some(b"C"),
                        &Map::new(),
                    );
                    assert!(result.unwrap_err().contains("newer attempt"));
                    assert_eq!(store.state_tree(), expected);
                    let child_state = child.state_tree();
                    assert_eq!(child_state["attempt"], 2);
                    assert_eq!(
                        crate::executor::state::read_definition_archive(
                            child.as_ref(),
                            child_state["definition_revision"].as_str().unwrap(),
                        )
                        .unwrap(),
                        b"B"
                    );
                    assert_eq!(child.read_blob("definition.json").unwrap(), b"B");
                    for name in ["definition.json", "state.json"] {
                        let metadata =
                            std::fs::metadata(attempt_dir_path(&id, 2).join(name)).unwrap();
                        assert_eq!(metadata.permissions().mode() & 0o077, 0, "{name}");
                    }
                    assert_eq!(
                        child_state["definition_history"].as_array().unwrap().len(),
                        2
                    );
                    assert_eq!(
                        child_state["definition_history"][0],
                        expected["definition_history"][0]
                    );
                    assert_eq!(child_state["definition_history"][1]["attempt"], 2);
                    assert_eq!(
                        child_state["definition_history"][1]["id"],
                        child_state["definition_revision"]
                    );
                    assert_eq!(
                        child_state["definition_history"][1]["predecessor"],
                        expected["definition_revision"]
                    );
                    assert_eq!(
                        crate::executor::state::read_definition_archive(
                            child.as_ref(),
                            expected["definition_revision"].as_str().unwrap(),
                        )
                        .unwrap(),
                        b"A"
                    );
                } else {
                    crate::executor::gremlin::publication::resume(
                        &store,
                        &expected,
                        &Map::new(),
                        Some(b"C"),
                        &Map::new(),
                    )
                    .unwrap();
                    let committed = store.state_tree();
                    let result = store
                        .fork_to_stage_conditional(&expected, &[], &destination, &companions)
                        .await;
                    assert!(result.unwrap_err().to_string().contains("conflict"));
                    assert_eq!(store.state_tree(), committed);
                    assert!(!attempt_dir_path(&id, 2).exists());
                }
            }
        });
    });
}

#[test]
fn filesystem_stage_fork_copies_local_aliases_but_preserves_external_siblings() {
    use crate::artifacts::uri::Uri;

    crate::test_support::with_sandbox(None, |_| {
        tokio::runtime::Runtime::new().unwrap().block_on(async {
            let id = "publication-aliased-fork";
            let initial = serde_json::json!({"id": id, "attempt": 1});
            let store =
                FileSystemStateStore::create(id, initial.as_object().unwrap(), false).unwrap();
            crate::executor::gremlin::publication::initialize(&store, b"committed").unwrap();
            let uri = Uri::parse("artifact://nested/payload.bin").unwrap();
            let key = uri.to_string();
            let alias_key = "artifact://alias";
            let external_key = "artifact://external";
            let original = b"\0\xffinherited\x80bytes";
            let source_binding = store.write_bound_bytes(&uri, original).await.unwrap();
            let root = std::fs::canonicalize(store.root_dir()).unwrap();
            // Keep the dot in the opaque binding, before the artifacts component.
            let alias_binding = format!("{}/./artifacts/nested/payload.bin", root.display());
            assert_eq!(
                std::fs::canonicalize(&alias_binding).unwrap(),
                std::fs::canonicalize(&source_binding).unwrap()
            );
            store.commit(alias_key, &alias_binding).await.unwrap();

            let external = root.join("artifacts-sibling/external.bin");
            std::fs::create_dir_all(external.parent().unwrap()).unwrap();
            let external_bytes = b"external\0\xfe";
            std::fs::write(&external, external_bytes).unwrap();
            let external_binding = std::fs::canonicalize(&external)
                .unwrap()
                .to_str()
                .unwrap()
                .to_owned();
            store.commit(external_key, &external_binding).await.unwrap();

            let expected = read_planning_state(&store).unwrap();
            let mut child_fields = expected.clone();
            child_fields.insert("attempt".into(), Value::from(2));
            let (destination, companions) =
                prepare_rewind_destination(&expected, &child_fields, None).unwrap();
            let keys = vec![key.clone(), alias_key.into(), external_key.into()];
            let child = store
                .fork_to_stage_conditional(&expected, &keys, &destination, &companions)
                .await
                .unwrap();

            // Mutate only after promotion so retained aliases must be independent.
            store
                .write_bound_bytes(&uri, b"changed source")
                .await
                .unwrap();
            for local_key in [&key[..], alias_key] {
                assert_eq!(child.read_bound_bytes(local_key).await.unwrap(), original);
            }
            let destination_binding = child.data_uri(&key).await.unwrap();
            assert_eq!(
                child.data_uri(alias_key).await.unwrap(),
                destination_binding
            );
            assert_eq!(
                child.data_uri(external_key).await.unwrap(),
                external_binding
            );
            assert_eq!(
                child.read_bound_bytes(external_key).await.unwrap(),
                external_bytes
            );
        });
    });
}

#[test]
fn filesystem_stage_fork_rejects_stale_plans() {
    crate::test_support::with_sandbox(None, |_| {
        tokio::runtime::Runtime::new().unwrap().block_on(async {
            let id = "publication-stale-fork";
            let mut initial = Map::new();
            initial.insert("id".into(), Value::String(id.into()));
            let store = FileSystemStateStore::create(id, &initial, false).unwrap();
            crate::executor::gremlin::publication::initialize(&store, b"committed").unwrap();
            let expected = read_planning_state(&store).unwrap();
            let mut changed = expected.clone();
            changed.insert("status".into(), Value::String("changed".into()));
            store.write_state(&changed).unwrap();
            let (destination, companions) =
                prepare_rewind_destination(&expected, &expected, None).unwrap();
            let result = store
                .fork_to_stage_conditional(&expected, &[], &destination, &companions)
                .await;
            assert!(result.unwrap_err().to_string().contains("conflict"));
            assert_eq!(store.state_tree(), changed);
            assert!(!attempt_dir_path(id, 2).exists());

            let mut unreadable = changed.clone();
            unreadable.insert("progress_history_bytes".into(), Value::from(10));
            store.write_state(&unreadable).unwrap();
            let before = store.read_checkpoint().unwrap();
            let suppressed = store.state_tree();
            assert!(!suppressed.contains_key("progress_history"));
            let planning_error = read_planning_state(&store).unwrap_err();
            let (destination, companions) =
                prepare_rewind_destination(&suppressed, &suppressed, None).unwrap();
            let error = store
                .fork_to_stage_conditional(&suppressed, &[], &destination, &companions)
                .await
                .unwrap_err();
            assert_eq!(error.to_string(), planning_error.to_string());
            assert_eq!(store.read_checkpoint().unwrap().bytes(), before.bytes());
            assert_eq!(
                FileSystemStateStore::open(id).unwrap().root_dir(),
                store.root_dir()
            );
            assert!(!attempt_dir_path(id, 2).exists());

            store.write_state(&changed).unwrap();
            let (destination, companions) =
                prepare_rewind_destination(&changed, &changed, None).unwrap();
            store
                .fork_to_stage_conditional(&changed, &[], &destination, &companions)
                .await
                .unwrap();
            // Even unchanged parent state cannot publish a second successor.
            let result = store
                .fork_to_stage_conditional(&changed, &[], &destination, &companions)
                .await;
            assert!(result.unwrap_err().to_string().contains("conflict"));
        });
    });
}

#[test]
fn alias_only_resume_and_fork_require_a_committed_predecessor() {
    crate::test_support::with_sandbox(None, |_| {
        tokio::runtime::Runtime::new().unwrap().block_on(async {
            let fields = serde_json::json!({"id": "gr-uncommitted", "attempt": 1})
                .as_object()
                .unwrap()
                .clone();
            let store = FileSystemStateStore::create("gr-uncommitted", &fields, false).unwrap();
            std::fs::write(store.root_dir().join("definition.json"), b"uncommitted").unwrap();
            let expected = store.state_tree();
            let state_before = std::fs::read(store.state_file()).unwrap();
            let entries = || {
                std::fs::read_dir(store.root_dir().parent().unwrap())
                    .unwrap()
                    .count()
            };
            let before = entries();
            for replacement in [None, Some(b"replacement".as_slice())] {
                assert!(crate::executor::gremlin::publication::resume(
                    &store,
                    &expected,
                    &Map::new(),
                    replacement,
                    &Map::new()
                )
                .is_err());
                let (destination, companions) =
                    prepare_rewind_destination(&expected, &expected, replacement).unwrap();
                assert!(store
                    .fork_to_stage_conditional(&expected, &[], &destination, &companions)
                    .await
                    .is_err());
                assert_eq!(entries(), before);
                assert_eq!(std::fs::read(store.state_file()).unwrap(), state_before);
                assert_eq!(
                    std::fs::read(store.root_dir().join("definition.json")).unwrap(),
                    b"uncommitted"
                );
            }
            std::fs::remove_file(store.root_dir().join("definition.json")).unwrap();
            crate::executor::gremlin::publication::initialize(&store, b"committed").unwrap();
            let committed = store.state_tree();
            for revision in [
                Value::Null,
                Value::from(42),
                Value::from("missing"),
                Value::from(""),
            ] {
                let mut invalid = committed.clone();
                invalid.insert("definition_revision".into(), revision);
                store.write_state(&invalid).unwrap();
                let state_before = std::fs::read(store.state_file()).unwrap();
                let prepared = prepare_rewind_destination(&invalid, &invalid, Some(b"replacement"));
                if invalid["definition_revision"].is_string() {
                    let (destination, companions) = prepared.unwrap();
                    assert!(store
                        .fork_to_stage_conditional(&invalid, &[], &destination, &companions)
                        .await
                        .is_err());
                } else {
                    assert_eq!(
                        prepared.unwrap_err(),
                        "invalid definition_revision: expected a string"
                    );
                }
                assert_eq!(entries(), before);
                assert_eq!(std::fs::read(store.state_file()).unwrap(), state_before);
                assert_eq!(
                    std::fs::read(store.root_dir().join("definition.json")).unwrap(),
                    b"committed"
                );
            }
        });
    });
}
