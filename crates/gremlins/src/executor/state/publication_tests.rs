use super::backend::{register_memory, Registration};
use super::contracts::ArtifactRead;
use super::memory_store::MemoryStore;
use super::*;
use crate::executor::gremlin::{
    materialize_history, prepare_history_append, prepare_rewind_destination, publish_rewind,
    read_planning_state,
};
use crate::executor::gremlin::{ArtifactReader, Gremlin};
use crate::executor::state::contracts::{
    BindingSelection, CheckpointRecovery, StateStore, FINISHED_MARKER,
};

#[path = "publication_boundary_tests.rs"]
mod boundary;
#[path = "stream_tests.rs"]
mod stream_tests;
use std::sync::Barrier;

fn read_definition(store: &dyn StateStore) -> Vec<u8> {
    crate::executor::gremlin::definition_bytes_from_store(store).unwrap()
}

#[test]
fn control_stop_updates_only_the_selected_orphan_checkpoint() {
    use crate::executor::supervisor::{handle_stop, run_registry::RunRegistry};
    use serde_json::json;

    crate::test_support::with_sandbox(None, |_| {
        tokio::runtime::Runtime::new().unwrap().block_on(async {
            for filesystem in [false, true] {
                let id = format!("orphan-stop-{}", secure_token_hex(8).unwrap());
                let initial = json!({
                    "id": id, "status": "running", "attempt": 3,
                    "stage": "worker-progress", "cost": 99,
                    "progress": {"completed": ["prepare"], "current": "work"}
                });
                let disk =
                    FileSystemStateStore::create(&id, initial.as_object().unwrap(), false).unwrap();
                let disk_before = disk.read_checkpoint().unwrap();
                let memory = MemoryStore::default();
                assert_checkpoint_replaced(
                    &memory,
                    memory.read_checkpoint().unwrap().version(),
                    initial.as_object().unwrap(),
                );
                let _registration = (!filesystem).then(|| register_memory(&id, &memory));
                let selected: &dyn StateStore = if filesystem { &disk } else { &memory };
                let (shutdown, _) = tokio::sync::watch::channel(false);
                let registry = Arc::new(RunRegistry::new(shutdown));
                let request = json!({"id": id});

                assert_eq!(
                    handle_stop(&request, &registry).await,
                    json!({"type": "ok", "id": id, "status": "stopped",
                        "message": "orphaned gremlin marked stopped"})
                );
                let stopped = selected.read_checkpoint().unwrap();
                let mut expected = initial.as_object().unwrap().clone();
                let stopped_object = stopped.decode_object().unwrap();
                let ended_at = stopped_object["ended_at"].as_str().unwrap();
                assert!(!ended_at.is_empty());
                expected.insert("status".into(), json!("stopped"));
                expected.insert("ended_at".into(), json!(ended_at));
                assert_eq!(stopped_object, expected);
                if !filesystem {
                    assert_eq!(disk.read_checkpoint().unwrap().bytes(), disk_before.bytes());
                }

                assert_eq!(
                    handle_stop(&request, &registry).await,
                    json!({"type": "ok", "id": id, "status": "stopped",
                        "message": "already terminal"})
                );
                assert_eq!(selected.read_checkpoint().unwrap().bytes(), stopped.bytes());
                if !filesystem {
                    assert_eq!(disk.read_checkpoint().unwrap().bytes(), disk_before.bytes());
                }
            }
        });
    });
}

#[test]
fn rewind_selects_bindings_from_protected_source_outputs() {
    crate::test_support::with_sandbox(None, |_| {
        tokio::runtime::Runtime::new().unwrap().block_on(async {
            for filesystem in [false, true] {
                let id = format!("rewind-bindings-{}", secure_token_hex(8).unwrap());
                let initial = serde_json::json!({
                    "id": id, "progress_history_complete": true, "progress_history": []
                });
                let disk =
                    FileSystemStateStore::create(&id, initial.as_object().unwrap(), false).unwrap();
                let memory = MemoryStore::default();
                assert_checkpoint_replaced(
                    &memory,
                    memory.read_checkpoint().unwrap().version(),
                    initial.as_object().unwrap(),
                );
                let store: &dyn StateStore = if filesystem { &disk } else { &memory };
                for (key, binding) in [
                    ("override", "opaque:base-override"),
                    ("removed", "opaque:base-removed"),
                    ("ignored", "opaque:base-ignored"),
                    ("plain", "opaque:base-plain"),
                ] {
                    crate::executor::gremlin::bind(store, key, binding)
                        .await
                        .unwrap();
                }
                let before = store.read_checkpoint().unwrap();
                let mut source = initial.as_object().unwrap().clone();
                source.insert(
                    "published_outputs".into(),
                    serde_json::json!({
                        "override": "opaque:supplied", "empty": "", "removed": null,
                        "ignored": {"not": "a binding"}, "unrequested": "opaque:unrequested"
                    }),
                );
                assert_checkpoint_replaced(store, before.version(), &source);
                let expected = read_planning_state(store).unwrap();
                let mut planned = expected.clone();
                planned.remove("published_outputs");
                let (checkpoint, companions) =
                    prepare_rewind_destination(&expected, &planned, None).unwrap();
                let keys = [
                    "override", "empty", "removed", "ignored", "plain", "plain", "missing",
                ]
                .map(String::from);
                let successor = publish_rewind(store, &expected, &keys, &checkpoint, &companions)
                    .await
                    .unwrap();
                assert_eq!(
                    ArtifactReader::new(successor.as_ref())
                        .read_bindings()
                        .await
                        .unwrap(),
                    std::collections::HashMap::from([
                        ("override".into(), "opaque:supplied".into()),
                        ("empty".into(), "".into()),
                        ("ignored".into(), "opaque:base-ignored".into()),
                        ("plain".into(), "opaque:base-plain".into()),
                    ]),
                    "filesystem={filesystem}"
                );
            }
        });
    });
}

#[tokio::test]
async fn memory_namespace_resolves_base_bindings_at_publication() {
    let memory = MemoryStore::default();
    crate::executor::gremlin::bind(&memory, "supplied", "opaque:physical")
        .await
        .unwrap();
    let selections = [
        BindingSelection::Base { key: "late".into() },
        BindingSelection::Supplied {
            key: "supplied".into(),
            binding: "opaque:selected".into(),
        },
    ];
    let namespace = Gremlin::acquire_namespace(&memory).await.unwrap();
    let checkpoint = namespace.read_checkpoint().unwrap();
    let predecessor = Gremlin::select_predecessor(&checkpoint.decode_object().unwrap()).unwrap();
    crate::executor::gremlin::bind(&memory, "late", "opaque:late-insertion")
        .await
        .unwrap();
    assert_eq!(
        memory.read_checkpoint().unwrap().bytes(),
        checkpoint.bytes()
    );
    let successor = Gremlin::publish_successor(
        namespace
            .begin_successor(
                &selections,
                b"{}",
                &contracts::NamespaceCompanions::new(predecessor, None, Vec::new()),
            )
            .unwrap(),
    )
    .await
    .unwrap();
    assert_eq!(
        ArtifactReader::new(successor.as_ref())
            .read_bindings()
            .await
            .unwrap(),
        std::collections::HashMap::from([
            ("late".into(), "opaque:late-insertion".into()),
            ("supplied".into(), "opaque:selected".into()),
        ])
    );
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
    let binding = crate::executor::gremlin::publish_bytes(
        &child,
        &Uri::parse(keep).unwrap(),
        b"\0\xff\x80saved",
    )
    .await
    .unwrap();
    let predecessor = child.read_checkpoint().unwrap();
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
    assert_eq!(
        child
            .replace_checkpoint(
                predecessor.version(),
                &serde_json::to_vec(snapshot.as_object().unwrap()).unwrap()
            )
            .unwrap(),
        crate::executor::state::contracts::CheckpointWrite::Applied
    );
    let _registration = register_memory(&id, &child);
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
        &ArtifactReader::new(&parent),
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
        let expected = materialize_history(&memory);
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
        assert_eq!(materialize_history(&memory), expected);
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
        let _registration = if filesystem {
            std::fs::write(dir.path().join("state.json"), "{}").unwrap();
            let root = dir.path().to_path_buf();
            backend::register(&id, move |candidate| {
                (candidate == resolver_id).then(|| {
                    Ok(Some(backend::RegisteredStore::Filesystem(
                        FileSystemStateStore::from_path(root.clone()),
                    )))
                })
            })
        } else {
            register_memory(&id, &memory)
        };
        let state: Arc<dyn StateStore + Send + Sync> =
            Arc::from(crate::executor::gremlin::discovery::required_for_fixture(&id).unwrap());
        if filesystem {
            std::fs::write(dir.path().join("finished"), b"original").unwrap();
        } else {
            memory
                .publish_blob_if_absent("finished", b"original")
                .unwrap();
        }
        let snapshot = state.read_checkpoint().unwrap();
        let (_, predecessor) = Gremlin::decode_live_predecessor(&snapshot).unwrap();
        let checkpoint = b" \n{ }\n";
        let replacement = contracts::DurableCheckpointReplacement::new(
            predecessor,
            checkpoint.to_vec(),
            None,
            None,
        );
        assert_eq!(
            Gremlin::publish_durable(state.begin_durable_replacement(&replacement).unwrap())
                .unwrap(),
            contracts::CheckpointWrite::Applied,
        );
        assert_eq!(state.read_checkpoint().unwrap().bytes(), checkpoint);
        assert_eq!(state.read_blob("state.json").unwrap(), checkpoint);
        crate::executor::gremlin::publication::initialize(state.as_ref(), b"initial snapshot")
            .unwrap();
        assert!(
            state
                .as_ref()
                .try_exists(FINISHED_MARKER)
                .expect("look up finished marker"),
            "initialization must retain marker"
        );
        let before_refresh = materialize_history(state.as_ref());
        crate::executor::gremlin::publication::refresh(
            state.as_ref(),
            &before_refresh,
            b"refreshed snapshot",
        )
        .unwrap();
        assert!(
            state
                .as_ref()
                .try_exists(FINISHED_MARKER)
                .expect("look up finished marker"),
            "refresh must retain marker"
        );
        assert_eq!(read_definition(state.as_ref()), b"refreshed snapshot");
        let initial = materialize_history(state.as_ref());
        for fault in ["snapshot", "metadata"] {
            set_resume_write_failure(Some(fault));
            let result = crate::executor::gremlin::publication::resume(
                state.as_ref(),
                &initial,
                &Map::new(),
                Some(b"failed snapshot"),
                &Map::new(),
            );
            set_resume_write_failure(None);
            assert!(result.is_err(), "{filesystem}: {fault}");
            let restarted = crate::executor::gremlin::discovery::required_for_fixture(&id).unwrap();
            assert_eq!(materialize_history(restarted.as_ref()), initial);
            assert_eq!(read_definition(restarted.as_ref()), b"refreshed snapshot");
            assert!(restarted
                .as_ref()
                .try_exists(FINISHED_MARKER)
                .expect("look up finished marker"));
        }
        let barrier = Arc::new(Barrier::new(3));
        let writers: Vec<_> = (0..2)
            .map(|index| {
                let store = Arc::clone(&state);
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
            !state
                .as_ref()
                .try_exists(FINISHED_MARKER)
                .expect("look up finished marker"),
            "successful resume retained marker"
        );
        let committed = materialize_history(state.as_ref());
        let revision = committed["definition_revision"].as_str().unwrap();
        let bytes =
            crate::executor::state::read_definition_archive(state.as_ref(), revision).unwrap();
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
        let restarted = crate::executor::gremlin::discovery::required_for_fixture(&id).unwrap();
        assert_eq!(materialize_history(restarted.as_ref()), committed);
        assert_eq!(read_definition(restarted.as_ref()), bytes);
        assert_eq!(
            Gremlin::recover_checkpoint(restarted.as_ref()).unwrap(),
            CheckpointRecovery::Clean
        );
        assert_eq!(materialize_history(restarted.as_ref()), committed);

        let snapshot = restarted.read_checkpoint().unwrap();
        let mut seeded = snapshot.decode_object().unwrap();
        seeded.insert(
            "definition_revision".into(),
            Value::String("missing-predecessor".into()),
        );
        assert_checkpoint_replaced(restarted.as_ref(), snapshot.version(), &seeded);
        let baseline = restarted.read_checkpoint().unwrap();
        let expected = read_planning_state(restarted.as_ref()).unwrap();
        let fields =
            Map::from_iter([("definition_revision".into(), Value::String(revision.into()))]);
        assert!(crate::executor::gremlin::publication::resume(
            restarted.as_ref(),
            &expected,
            &fields,
            Some(b"replacement hiding the missing predecessor"),
            &Map::new(),
        )
        .is_err());
        assert_eq!(
            restarted.read_checkpoint().unwrap().bytes(),
            baseline.bytes()
        );
        assert_eq!(
            restarted.read_blob("definition.json").unwrap(),
            b"stale alias"
        );
        assert_eq!(
            read_definition_archive(restarted.as_ref(), revision).unwrap(),
            bytes,
        );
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
            let predecessor = memory.read_checkpoint().unwrap();
            assert_eq!(
                memory
                    .replace_checkpoint(
                        predecessor.version(),
                        &serde_json::to_vec(&initial).unwrap()
                    )
                    .unwrap(),
                crate::executor::state::contracts::CheckpointWrite::Applied
            );
            Box::new(memory)
        };
        crate::executor::gremlin::publication::initialize(store.as_ref(), legacy).unwrap();
        let initial = materialize_history(store.as_ref());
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
        let imported = materialize_history(store.as_ref());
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
        let committed = materialize_history(store.as_ref());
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
                let sibling = super::attempt_dir_path(&id, 9);
                std::fs::create_dir_all(&sibling).unwrap();
                std::fs::write(
                    sibling.join("state.json"),
                    serde_json::to_vec(&serde_json::json!({
                        "id": "different-publication-id", "attempt": 9
                    }))
                    .unwrap(),
                )
                .unwrap();
                crate::executor::gremlin::publication::initialize(&store, b"A").unwrap();
                let expected = materialize_history(&store);
                let mut child_fields = expected.clone();
                child_fields.insert("attempt".into(), Value::from(2));
                let (destination, companions) =
                    prepare_rewind_destination(&expected, &child_fields, Some(b"B")).unwrap();
                if rewind_first {
                    std::fs::remove_file(store.root_dir().join("definition.json")).unwrap();
                    let child = publish_rewind(&store, &expected, &[], &destination, &companions)
                        .await
                        .unwrap();
                    assert_eq!(materialize_history(&store), expected);
                    let result = crate::executor::gremlin::publication::resume(
                        &store,
                        &expected,
                        &Map::new(),
                        Some(b"C"),
                        &Map::new(),
                    );
                    assert!(result.unwrap_err().contains("newer attempt"));
                    assert_eq!(materialize_history(&store), expected);
                    let child_state = materialize_history(child.as_ref());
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
                    let committed = materialize_history(&store);
                    let result =
                        publish_rewind(&store, &expected, &[], &destination, &companions).await;
                    assert!(result.unwrap_err().to_string().contains("conflict"));
                    assert_eq!(materialize_history(&store), committed);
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
            let source_binding = crate::executor::gremlin::publish_bytes(&store, &uri, original)
                .await
                .unwrap();
            let root = std::fs::canonicalize(store.root_dir()).unwrap();
            // Keep the dot in the opaque binding, before the artifacts component.
            let alias_binding = format!("{}/./artifacts/nested/payload.bin", root.display());
            assert_eq!(
                std::fs::canonicalize(&alias_binding).unwrap(),
                std::fs::canonicalize(&source_binding).unwrap()
            );
            crate::executor::gremlin::bind(&store, alias_key, &alias_binding)
                .await
                .unwrap();

            let external = root.join("artifacts-sibling/external.bin");
            std::fs::create_dir_all(external.parent().unwrap()).unwrap();
            let external_bytes = b"external\0\xfe";
            std::fs::write(&external, external_bytes).unwrap();
            let external_binding = std::fs::canonicalize(&external)
                .unwrap()
                .to_str()
                .unwrap()
                .to_owned();
            crate::executor::gremlin::bind(&store, external_key, &external_binding)
                .await
                .unwrap();

            let expected = read_planning_state(&store).unwrap();
            let mut child_fields = expected.clone();
            child_fields.insert("attempt".into(), Value::from(2));
            let (destination, companions) =
                prepare_rewind_destination(&expected, &child_fields, None).unwrap();
            let keys = vec![key.clone(), alias_key.into(), external_key.into()];
            let child = publish_rewind(&store, &expected, &keys, &destination, &companions)
                .await
                .unwrap();

            // Mutate only after promotion so retained aliases must be independent.
            crate::executor::gremlin::publish_bytes(&store, &uri, b"changed source")
                .await
                .unwrap();
            for local_key in [&key[..], alias_key] {
                assert_eq!(
                    ArtifactReader::new(child.as_ref())
                        .read_bound_bytes(local_key)
                        .await
                        .unwrap(),
                    original
                );
            }
            let destination_binding = ArtifactReader::new(child.as_ref())
                .data_uri(&key)
                .await
                .unwrap();
            assert_eq!(
                ArtifactReader::new(child.as_ref())
                    .data_uri(alias_key)
                    .await
                    .unwrap(),
                destination_binding
            );
            assert_eq!(
                ArtifactReader::new(child.as_ref())
                    .data_uri(external_key)
                    .await
                    .unwrap(),
                external_binding
            );
            assert_eq!(
                ArtifactReader::new(child.as_ref())
                    .read_bound_bytes(external_key)
                    .await
                    .unwrap(),
                external_bytes
            );
        });
    });
}

fn install_history_bytes(store: &dyn StateStore, checkpoint: &[u8], offset: u64, bytes: &[u8]) {
    use super::contracts::CheckpointAppend;

    let current = store.read_checkpoint().unwrap();
    let append = CheckpointAppend::new(history::JOURNAL_SLOT, offset, bytes.to_vec());
    store
        .replace_checkpoint_with_append(current.version(), checkpoint, &append)
        .unwrap();
}

async fn initialize_readable_history(store: &dyn StateStore) -> Map<String, Value> {
    crate::executor::gremlin::publication::initialize(store, b"committed").unwrap();
    let predecessor = store.read_checkpoint().unwrap();
    let expected = read_planning_state(store).unwrap();
    let mut unreadable = expected.clone();
    unreadable.insert("progress_history_bytes".into(), Value::from(10));
    assert_eq!(
        store
            .replace_checkpoint(
                predecessor.version(),
                &serde_json::to_vec(&unreadable).unwrap()
            )
            .unwrap(),
        crate::executor::state::contracts::CheckpointWrite::Applied
    );
    let before = store.read_checkpoint().unwrap();
    let suppressed = materialize_history(store);
    assert!(!suppressed.contains_key("progress_history"));
    let planning_error = read_planning_state(store).unwrap_err();
    let (destination, companions) =
        prepare_rewind_destination(&suppressed, &suppressed, None).unwrap();
    let error = publish_rewind(store, &suppressed, &[], &destination, &companions)
        .await
        .unwrap_err();
    assert_eq!(error.to_string(), planning_error.to_string());
    assert_eq!(store.read_checkpoint().unwrap().bytes(), before.bytes());
    assert_eq!(
        store
            .replace_checkpoint(before.version(), &serde_json::to_vec(&expected).unwrap())
            .unwrap(),
        crate::executor::state::contracts::CheckpointWrite::Applied
    );
    expected
}

struct CommittedHistory {
    raw: Vec<u8>,
    original: Vec<u8>,
    changed: Vec<u8>,
    changed_entry: Value,
    end: u64,
    expected: Map<String, Value>,
    padded: Vec<u8>,
}

impl CommittedHistory {
    const IGNORED: &[u8] = b"ignored incomplete suffix";

    async fn setup(store: &dyn StateStore, starting: Map<String, Value>) -> Self {
        use serde_json::json;

        let entry = json!({"cursor":{"name":"work", "type":"exec", "done":true},
            "outputs":{"artifact://result":"original"}});
        let mut changed_entry = entry.clone();
        changed_entry["outputs"]["artifact://result"] = json!("modified");
        let mut changed_map = starting.clone();
        let mut recorded = starting;
        let append = prepare_history_append(&mut recorded, &entry).unwrap();
        let changed_append = prepare_history_append(&mut changed_map, &changed_entry).unwrap();
        assert_eq!(append.committed_bytes(), 0);
        assert_eq!(changed_append.committed_bytes(), 0);
        assert_eq!(append.suffix().len(), changed_append.suffix().len());
        let raw = serde_json::to_vec(&recorded).unwrap();
        let end = append.checked_end().unwrap();
        install_history_bytes(store, &raw, 0, append.suffix());
        install_history_bytes(store, &raw, end, Self::IGNORED);
        let expected = read_planning_state(store).unwrap();
        assert_eq!(expected["progress_history"], json!([entry]));
        assert!(!expected.contains_key("progress_history_bytes"));
        let (destination, _) = prepare_rewind_destination(&expected, &expected, None).unwrap();
        let mut padded = b" \n\t".to_vec();
        padded.extend_from_slice(&destination);
        padded.extend_from_slice(b"\n \t");
        let fixture = Self {
            raw,
            original: append.suffix().to_vec(),
            changed: changed_append.suffix().to_vec(),
            changed_entry,
            end,
            expected,
            padded,
        };
        fixture.verify_original(store).await;
        fixture
    }

    fn assert_observation(&self, locked: &mut dyn contracts::LockedNamespace, prefix: &[u8]) {
        assert_eq!(locked.read_checkpoint().unwrap().bytes(), self.raw);
        assert_eq!(
            locked.read_prefix(history::JOURNAL_SLOT, self.end).unwrap(),
            prefix
        );
    }

    async fn verify_original(&self, store: &dyn StateStore) {
        let mut locked = Gremlin::acquire_namespace(store).await.unwrap();
        self.assert_observation(locked.as_mut(), &self.original);
        let mut full = self.original.clone();
        full.extend_from_slice(Self::IGNORED);
        assert_eq!(
            locked
                .read_prefix(history::JOURNAL_SLOT, self.end + Self::IGNORED.len() as u64)
                .unwrap(),
            full
        );
    }

    async fn verify_changed(&self, store: &dyn StateStore) {
        let mut locked = Gremlin::acquire_namespace(store).await.unwrap();
        self.assert_observation(locked.as_mut(), &self.changed);
    }

    async fn reject_stale_plan(&self, store: &dyn StateStore) {
        let (_, companions) =
            prepare_rewind_destination(&self.expected, &self.expected, None).unwrap();
        let error = publish_rewind(store, &self.expected, &[], &self.padded, &companions)
            .await
            .unwrap_err();
        assert!(error.to_string().contains("conflict"));
        assert_eq!(store.read_checkpoint().unwrap().bytes(), self.raw);
    }

    async fn restore_and_publish(&self, store: &dyn StateStore) {
        install_history_bytes(store, &self.raw, 0, &self.original);
        install_history_bytes(store, &self.raw, self.end, Self::IGNORED);
        self.verify_original(store).await;
        let (_, companions) =
            prepare_rewind_destination(&self.expected, &self.expected, None).unwrap();
        let successor = publish_rewind(store, &self.expected, &[], &self.padded, &companions)
            .await
            .unwrap();
        assert_eq!(successor.read_checkpoint().unwrap().bytes(), self.padded);
        assert_eq!(store.read_checkpoint().unwrap().bytes(), self.raw);
        self.reject_stale_plan(store).await;
        assert_eq!(successor.read_checkpoint().unwrap().bytes(), self.padded);
    }
}

#[test]
fn committed_history_publication_rejects_stale_observations() {
    crate::test_support::with_sandbox(None, |_| {
        tokio::runtime::Runtime::new().unwrap().block_on(async {
            let id = "publication-stale-fork";
            let initial = serde_json::json!({"id": id});
            let filesystem_initial = serde_json::json!({
                "id": id, "progress_history_complete": true, "progress_history": []
            });
            let filesystem =
                FileSystemStateStore::create(id, filesystem_initial.as_object().unwrap(), false)
                    .unwrap();
            let clean = initialize_readable_history(&filesystem).await;
            assert_eq!(
                unit_fixture::fixture_disk_store(id).unwrap().root_dir(),
                attempt_dir_path(id, 1)
            );
            assert!(!attempt_dir_path(id, 2).exists());
            let fixture = CommittedHistory::setup(&filesystem, clean).await;
            let mut locked = Gremlin::acquire_namespace(&filesystem).await.unwrap();
            fixture.assert_observation(locked.as_mut(), &fixture.original);
            drop(locked);
            install_history_bytes(&filesystem, &fixture.raw, 0, &fixture.changed);
            fixture.verify_changed(&filesystem).await;
            fixture.reject_stale_plan(&filesystem).await;
            assert!(!attempt_dir_path(id, 2).exists());
            fixture.restore_and_publish(&filesystem).await;
            assert_eq!(
                unit_fixture::fixture_disk_store(id).unwrap().root_dir(),
                attempt_dir_path(id, 2)
            );
            let memory = MemoryStore::default();
            let predecessor = memory.read_checkpoint().unwrap();
            assert_eq!(
                memory
                    .replace_checkpoint(
                        predecessor.version(),
                        &serde_json::to_vec(initial.as_object().unwrap()).unwrap()
                    )
                    .unwrap(),
                crate::executor::state::contracts::CheckpointWrite::Applied
            );
            let _registration = register_memory(id, &memory);
            let clean = initialize_readable_history(&memory).await;
            let fixture = CommittedHistory::setup(&memory, clean).await;
            let (_, companions) =
                prepare_rewind_destination(&fixture.expected, &fixture.expected, None).unwrap();
            let mut locked = Gremlin::acquire_namespace(&memory).await.unwrap();
            fixture.assert_observation(locked.as_mut(), &fixture.original);
            install_history_bytes(&memory, &fixture.raw, 0, &fixture.changed);
            assert_eq!(memory.read_checkpoint().unwrap().bytes(), fixture.raw);
            let error = Gremlin::publish_successor(
                locked
                    .begin_successor(&[], &fixture.padded, &companions)
                    .unwrap(),
            )
            .await
            .unwrap_err();
            assert!(error.to_string().contains("conflict"));
            fixture.verify_changed(&memory).await;
            let fresh = crate::executor::gremlin::discovery::required_for_fixture(id).unwrap();
            assert_eq!(
                fresh.as_ref().read_checkpoint().unwrap().bytes(),
                fixture.raw
            );
            assert_eq!(
                read_planning_state(fresh.as_ref()).unwrap()["progress_history"][0],
                fixture.changed_entry
            );
            fixture.reject_stale_plan(&memory).await;
            fixture.restore_and_publish(&memory).await;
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
            let memory = MemoryStore::default();
            assert_checkpoint_replaced(
                &memory,
                memory.read_checkpoint().unwrap().version(),
                &fields,
            );
            memory
                .publish_blob_if_absent("definition.json", b"uncommitted")
                .unwrap();
            let entries = || {
                std::fs::read_dir(store.root_dir().parent().unwrap())
                    .unwrap()
                    .count()
            };
            let before = entries();
            for filesystem in [false, true] {
                let selected: &dyn StateStore = if filesystem { &store } else { &memory };
                let expected = materialize_history(selected);
                let state_before = selected.read_checkpoint().unwrap().bytes().to_vec();
                let alias_before = selected.read_blob("definition.json").unwrap();
                for replacement in [None, Some(b"replacement".as_slice())] {
                    for fork in [false, true] {
                        if fork {
                            let (destination, companions) =
                                prepare_rewind_destination(&expected, &expected, replacement)
                                    .unwrap();
                            let error =
                                publish_rewind(selected, &expected, &[], &destination, &companions)
                                    .await
                                    .unwrap_err();
                            assert_eq!(
                                error.to_string(),
                                "saved definition has no committed revision"
                            );
                        } else {
                            let error = crate::executor::gremlin::publication::resume(
                                selected,
                                &expected,
                                &Map::new(),
                                replacement,
                                &Map::new(),
                            )
                            .unwrap_err();
                            assert_eq!(error, "saved definition has no committed revision");
                        }
                        assert_eq!(selected.read_checkpoint().unwrap().bytes(), state_before);
                        assert_eq!(selected.read_blob("definition.json").unwrap(), alias_before);
                        if filesystem {
                            assert_eq!(entries(), before);
                        } else {
                            let fresh = memory.fresh_opener()().unwrap();
                            assert_eq!(fresh.read_checkpoint().unwrap().bytes(), state_before);
                            assert_eq!(fresh.read_blob("definition.json").unwrap(), alias_before);
                            let namespace = Gremlin::acquire_namespace(&fresh).await.unwrap();
                            assert_eq!(namespace.read_checkpoint().unwrap().bytes(), state_before);
                            drop(namespace);
                            let namespace = Gremlin::acquire_namespace(&memory).await.unwrap();
                            assert_eq!(namespace.read_checkpoint().unwrap().bytes(), state_before);
                            drop(namespace);
                        }
                    }
                }
            }
            std::fs::remove_file(store.root_dir().join("definition.json")).unwrap();
            crate::executor::gremlin::publication::initialize(&store, b"committed").unwrap();
            let committed = materialize_history(&store);
            for revision in [
                Value::Null,
                Value::from(42),
                Value::from("missing"),
                Value::from(""),
            ] {
                let predecessor = store.read_checkpoint().unwrap();
                let mut invalid = committed.clone();
                invalid.insert("definition_revision".into(), revision);
                assert_eq!(
                    store
                        .replace_checkpoint(
                            predecessor.version(),
                            &serde_json::to_vec(&invalid).unwrap()
                        )
                        .unwrap(),
                    crate::executor::state::contracts::CheckpointWrite::Applied
                );
                let state_before = std::fs::read(store.state_file()).unwrap();
                let prepared = prepare_rewind_destination(&invalid, &invalid, Some(b"replacement"));
                if invalid["definition_revision"].is_string() {
                    let (destination, companions) = prepared.unwrap();
                    assert!(
                        publish_rewind(&store, &invalid, &[], &destination, &companions)
                            .await
                            .is_err()
                    );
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

#[test]
fn namespace_deletion_requires_fresh_evidence_for_both_stores() {
    crate::test_support::with_sandbox(None, |_| {
        for filesystem in [false, true] {
            let id = format!("deletion-contract-{}", secure_token_hex(8).unwrap());
            let initial = serde_json::json!({"id":id});
            let disk =
                FileSystemStateStore::create(&id, initial.as_object().unwrap(), false).unwrap();
            let memory = MemoryStore::default();
            assert_checkpoint_replaced(
                &memory,
                memory.read_checkpoint().unwrap().version(),
                initial.as_object().unwrap(),
            );
            let _registration = (!filesystem).then(|| register_memory(&id, &memory));
            let store: &dyn StateStore = if filesystem { &disk } else { &memory };
            drop(store.deletion_candidates().next().unwrap().unwrap());
            assert!(
                crate::executor::gremlin::discovery::optional_for_fixture(&id)
                    .unwrap()
                    .is_some()
            );
            let stale = store.deletion_candidates().next().unwrap().unwrap();
            let opening = open_candidates(&id).next().unwrap().unwrap();
            let pending = filesystem.then(|| {
                match open_candidates(&id)
                    .next()
                    .unwrap()
                    .unwrap()
                    .prepare_handoff()
                    .unwrap()
                {
                    super::OpeningHandoff::Capture(base, capture) => {
                        assert!(base.is_empty());
                        (base, capture)
                    }
                    super::OpeningHandoff::Ready(_) => panic!("disk opening must capture roots"),
                }
            });
            let before = store.read_checkpoint().unwrap();
            let changed = serde_json::json!({"id":id,"changed":true});
            assert_checkpoint_replaced(store, before.version(), changed.as_object().unwrap());
            assert!(stale.remove().is_err());
            assert!(opening.prepare_handoff().is_err());
            if let Some((base, capture)) = pending {
                assert!(capture.finish(base).is_err());
            }
            assert!(
                crate::executor::gremlin::discovery::optional_for_fixture(&id)
                    .unwrap()
                    .is_some()
            );
            let fresh = store.deletion_candidates().next().unwrap().unwrap();
            fresh.remove().unwrap();
            assert!(
                crate::executor::gremlin::discovery::optional_for_fixture(&id)
                    .unwrap()
                    .is_none()
            );
            assert!(crate::executor::gremlin::discovery::required_for_fixture(&id).is_err());
            assert!(open_candidates(&id).next().is_none());
            if !filesystem {
                assert!(
                    disk.state_file().is_file(),
                    "owned absence must not fall back to disk"
                );
                drop(_registration);
                let requested = id.clone();
                let invocations = Arc::new(std::sync::atomic::AtomicUsize::new(0));
                let observed = invocations.clone();
                let _failure = super::backend::register(&id, move |candidate| {
                    (candidate == requested).then(|| {
                        observed.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                        Err(contracts::StateError::Other(
                            "owned backing unavailable".into(),
                        ))
                    })
                });
                assert!(crate::executor::gremlin::discovery::optional_for_fixture(&id).is_err());
                assert!(crate::executor::gremlin::discovery::required_for_fixture(&id).is_err());
                let mut candidates = open_candidates(&id);
                assert!(candidates.next().unwrap().is_err());
                assert!(candidates.next().is_none());
                assert_eq!(invocations.load(std::sync::atomic::Ordering::Relaxed), 3);
                assert!(disk.state_file().is_file());
            }
        }
    });
}

#[tokio::test]
async fn memory_deletion_cannot_unlink_a_promoted_successor() {
    let memory = MemoryStore::default();
    let candidate = memory.deletion_candidates().next().unwrap().unwrap();
    let opening = memory.opening_candidate().unwrap();
    let namespace = Gremlin::acquire_namespace(&memory).await.unwrap();
    let checkpoint = namespace.read_checkpoint().unwrap();
    let predecessor = Gremlin::select_predecessor(&checkpoint.decode_object().unwrap()).unwrap();
    let successor = Gremlin::publish_successor(
        namespace
            .begin_successor(
                &[],
                b"{}",
                &contracts::NamespaceCompanions::new(predecessor, None, Vec::new()),
            )
            .unwrap(),
    )
    .await
    .unwrap();
    assert!(candidate.remove().is_err());
    assert!(
        opening.into_store().is_err(),
        "equal bytes cannot authorize a successor"
    );
    assert!(memory.opening_candidate().is_err());
    assert!(Gremlin::acquire_namespace(&memory).await.is_err());
    let snapshot = memory.read_checkpoint().unwrap();
    let (_, predecessor) = Gremlin::decode_live_predecessor(&snapshot).unwrap();
    let replacement =
        contracts::DurableCheckpointReplacement::new(predecessor, b"{}".to_vec(), None, None);
    assert_eq!(
        Gremlin::publish_durable(memory.begin_durable_replacement(&replacement).unwrap()).unwrap(),
        contracts::CheckpointWrite::Conflict,
    );
    let reopened = memory.fresh_opener()().unwrap();
    let successor_bytes = successor.read_checkpoint().unwrap().bytes().to_vec();
    assert_eq!(successor_bytes, reopened.read_checkpoint().unwrap().bytes());
    successor
        .deletion_candidates()
        .next()
        .unwrap()
        .unwrap()
        .remove()
        .unwrap();
    assert!(memory.fresh_opener()().is_none());
    assert!(Gremlin::acquire_namespace(&reopened).await.is_err());
    assert!(reopened.opening_candidate().is_err());
    assert_eq!(reopened.read_checkpoint().unwrap().bytes(), successor_bytes);
}
