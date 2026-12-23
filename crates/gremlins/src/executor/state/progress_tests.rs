//! Physical progress and publication scenarios across storage backends.
use super::contracts::ArtifactRead;
use super::contracts::{live_test_lease, PreparedNamespace, StateError, StateStore};
use super::durable::acquire_lock;
use super::filesystem::FileSystemStateStore;
use crate::artifacts::uri::Uri;
use crate::executor::checkout::Checkout;
use crate::executor::gremlin::ArtifactReader;
use crate::executor::gremlin::OUTPUTS;
use crate::executor::gremlin::{
    commit_completion, commit_entry, materialize_history, publish_outputs, publish_sync,
    PublicationBatch,
};
use serde_json::{json, Map};
use std::path::Path;
use std::sync::Arc;

fn store(root: &Path) -> FileSystemStateStore {
    std::fs::create_dir_all(root).unwrap();
    let store = FileSystemStateStore::from_path(root.to_owned());
    store
        .begin_initialization()
        .unwrap()
        .install(&serde_json::to_vec(&Map::<String, serde_json::Value>::new()).unwrap())
        .unwrap();
    store
}

#[test]
fn cursor_stage_changes_persist_timestamps() {
    let temp = tempfile::tempdir().unwrap();
    let main = store(temp.path());
    commit_entry(
        &main,
        &[],
        json!({"name":"pipeline","type":"sequence","done":false}),
    )
    .unwrap();
    assert!(!materialize_history(&main)["stage_updated_at"]
        .as_str()
        .unwrap()
        .is_empty());

    let child_path = ["child".into()];
    let child = json!({"name":"work","type":"exec","done":false});
    let predecessor = main.read_checkpoint().unwrap();
    let mut snapshot = materialize_history(&main);
    snapshot.insert("stage_updated_at".into(), json!("previous"));
    assert_eq!(
        main.replace_checkpoint(
            predecessor.version(),
            &serde_json::to_vec(&snapshot).unwrap()
        )
        .unwrap(),
        crate::executor::state::contracts::CheckpointWrite::Applied
    );
    commit_entry(&main, &child_path, child.clone()).unwrap();
    let reopened = FileSystemStateStore::from_path(main.root_dir().to_owned());
    let timestamp = materialize_history(&reopened)["stage_updated_at"].clone();
    assert_ne!(timestamp, "previous");
    assert!(!timestamp.as_str().unwrap().is_empty());

    let predecessor = main.read_checkpoint().unwrap();
    let mut snapshot = materialize_history(&main);
    snapshot.insert("stage_updated_at".into(), json!("unchanged"));
    assert_eq!(
        main.replace_checkpoint(
            predecessor.version(),
            &serde_json::to_vec(&snapshot).unwrap()
        )
        .unwrap(),
        crate::executor::state::contracts::CheckpointWrite::Applied
    );
    commit_entry(&main, &child_path, child).unwrap();
    assert_eq!(materialize_history(&main)["stage_updated_at"], "unchanged");
    commit_completion(&main, &child_path).unwrap();
    assert_ne!(
        materialize_history(&reopened)["stage_updated_at"],
        "unchanged"
    );

    let predecessor = main.read_checkpoint().unwrap();
    let mut snapshot = materialize_history(&main);
    snapshot.insert("stage_updated_at".into(), json!("completed"));
    assert_eq!(
        main.replace_checkpoint(
            predecessor.version(),
            &serde_json::to_vec(&snapshot).unwrap()
        )
        .unwrap(),
        crate::executor::state::contracts::CheckpointWrite::Applied
    );
    commit_completion(&main, &[]).unwrap();
    assert_eq!(
        materialize_history(&reopened)["stage_updated_at"],
        "completed"
    );
}

#[test]
fn history_retains_completed_nested_iteration_and_repeat_enters() {
    let temp = tempfile::tempdir().unwrap();
    let main = store(temp.path());
    let prior = json!({"cursor":{"name":"prior"},"outputs":{}});
    let predecessor = main.read_checkpoint().unwrap();
    let mut state = Map::new();
    state.insert("progress_history".into(), json!([prior.clone()]));
    assert_eq!(
        main.replace_checkpoint(predecessor.version(), &serde_json::to_vec(&state).unwrap())
            .unwrap(),
        crate::executor::state::contracts::CheckpointWrite::Applied
    );
    let root = json!({"name":"outer","type":"sequence","iteration":3,
        "child_index":0,"scope":"outer~3","child":{
            "name":"inner","type":"sequence","iteration":7,
            "child_index":2,"scope":"outer~3/inner~7","done":false}});
    commit_entry(&main, &[], root.clone()).unwrap();
    let mut updated = root["child"].clone();
    updated["iteration"] = json!(8);
    updated["scope"] = json!("outer~3/inner~8");
    commit_entry(&main, &["child".into()], updated.clone()).unwrap();
    commit_entry(&main, &["child".into()], updated).unwrap();
    commit_completion(&main, &["child".into()]).unwrap();
    commit_completion(&main, &[]).unwrap();

    let reopened = FileSystemStateStore::from_path(main.root_dir().to_owned());
    let snapshot = materialize_history(&reopened);
    let history = snapshot["progress_history"].as_array().unwrap();
    assert_eq!(history.len(), 3);
    assert_eq!(history[0], prior);
    assert_eq!(
        history[1]["cursor"],
        json!({
            "name":"outer","type":"sequence","iteration":3,"child_index":0,
            "child":{"name":"inner","type":"sequence","iteration":8,
                "child_index":2,"done":false}
        })
    );
    assert_eq!(history[1]["cursor"]["child"]["iteration"], 8);
    assert!(history[1]["cursor"]["child"].get("scope").is_none());
    assert_eq!(history[2]["cursor"]["iteration"], 3);
    assert!(history.iter().all(|entry| entry["outputs"] == json!({})));
    assert_eq!(snapshot["cursor"]["done"], true);
    assert!(snapshot["cursor"].get("child").is_none());
}

#[tokio::test]
async fn branch_publication_handles_primary_and_alias_collisions_and_is_idempotent() {
    let temp = tempfile::tempdir().unwrap();
    let main = store(&temp.path().join("main"));
    let local = store(&temp.path().join("local"));
    let path = vec!["branches".into(), "child".into()];
    commit_entry(
        &main,
        &[],
        json!({"type":"parallel","branches":{
            "child":{"type":"branch","done":false}
        }}),
    )
    .unwrap();
    crate::executor::gremlin::bind(&main, "artifact://existing", "https://old-alias")
        .await
        .unwrap();
    crate::executor::gremlin::bind(&main, "artifact://child/skipped", "https://old-primary")
        .await
        .unwrap();
    let mut outputs = Vec::new();
    for key in ["fresh", "existing", "skipped"] {
        crate::executor::gremlin::publish_bytes(
            &local,
            &Uri::parse(&format!("artifact://{key}")).unwrap(),
            key.as_bytes(),
        )
        .await
        .unwrap();
        let key = format!("artifact://{key}");
        let source = ArtifactReader::new(&local).data_uri(&key).await.unwrap();
        let primary = match key.as_str() {
            "artifact://fresh" => "artifact://selected/result",
            "artifact://existing" => "artifact://child/existing",
            "artifact://skipped" => "artifact://child/skipped",
            _ => unreachable!(),
        };
        outputs.push((primary.to_owned(), key, source));
    }
    publish_outputs(&main, PublicationBatch::Branch(outputs), &path, None)
        .await
        .unwrap();
    let snapshot = materialize_history(&main);
    assert_eq!(snapshot["cursor"]["branches"]["child"]["done"], true);
    assert_eq!(snapshot[OUTPUTS].as_object().unwrap().len(), 3);
    let history = snapshot["progress_history"].as_array().unwrap();
    assert_eq!(history.len(), 2);
    assert_eq!(history[1]["outputs"], snapshot[OUTPUTS]);
    assert_eq!(history[1]["cursor"]["branches"]["child"]["done"], false);
    assert!(history[1]["outputs"].get("artifact://skipped").is_none());
    assert!(history[1]["outputs"]
        .get("artifact://child/skipped")
        .is_none());
    assert_eq!(
        super::contracts::ArtifactRead::content(
            &ArtifactReader::new(&main),
            "artifact://fresh",
            None
        )
        .await
        .unwrap(),
        "fresh"
    );
    assert_eq!(
        super::contracts::ArtifactRead::content(
            &ArtifactReader::new(&main),
            "artifact://selected/result",
            None
        )
        .await
        .unwrap(),
        "fresh"
    );
    assert_eq!(
        ArtifactReader::new(&main)
            .data_uri("artifact://existing")
            .await
            .unwrap(),
        "https://old-alias"
    );
    assert_eq!(
        super::contracts::ArtifactRead::content(
            &ArtifactReader::new(&main),
            "artifact://child/existing",
            None
        )
        .await
        .unwrap(),
        "existing"
    );
    assert!(ArtifactReader::new(&main)
        .data_uri("artifact://skipped")
        .await
        .is_err());
    assert_eq!(
        ArtifactReader::new(&main)
            .data_uri("artifact://child/skipped")
            .await
            .unwrap(),
        "https://old-primary"
    );
    std::fs::remove_dir_all(local.root_dir()).unwrap();
    publish_outputs(&main, PublicationBatch::Branch(vec![]), &path, None)
        .await
        .unwrap();
    assert_eq!(materialize_history(&main), snapshot);
    let reopened = FileSystemStateStore::from_path(main.root_dir().to_owned());
    assert_eq!(
        super::contracts::ArtifactRead::content(
            &ArtifactReader::new(&reopened),
            "artifact://selected/result",
            None
        )
        .await
        .unwrap(),
        "fresh"
    );
}

#[test]
fn staging_precedes_locks_and_commit_rechecks_collisions_and_done() {
    for (branch, done) in [(false, false), (true, false), (true, true)] {
        let temp = tempfile::tempdir().unwrap();
        let main = store(&temp.path().join("main"));
        commit_entry(&main, &[], json!({"type":"branch","done":false})).unwrap();
        let source = temp.path().join("source");
        std::fs::write(&source, "staged output").unwrap();
        let lock = acquire_lock(&main.registry_path()).unwrap();
        let root = main.root_dir().to_owned();
        let worker = std::thread::spawn(move || {
            let (lease, _owner) = live_test_lease();
            let source = source.to_string_lossy().into_owned();
            let outputs = if branch {
                PublicationBatch::Branch(vec![(
                    "artifact://branch/key".into(),
                    "artifact://key".into(),
                    source,
                )])
            } else {
                PublicationBatch::ResolvedPrimitive(vec![("artifact://key".into(), source)])
            };
            publish_sync(
                &lease,
                &FileSystemStateStore::from_path(root),
                outputs,
                &[],
                None,
            )
        });
        // Holding the registry lock must not prevent artifact staging.
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
        loop {
            let staged = std::fs::read_dir(main.artifact_dir())
                .into_iter()
                .flatten()
                .filter_map(Result::ok)
                .any(|entry| {
                    std::fs::read(entry.path().join("0"))
                        .is_ok_and(|bytes| bytes == b"staged output")
                });
            if staged {
                break;
            }
            assert!(
                std::time::Instant::now() < deadline,
                "staging waited for registry lock"
            );
            std::thread::sleep(std::time::Duration::from_millis(5));
        }
        if done {
            commit_entry(&main, &[], json!({"type":"branch","done":true})).unwrap();
        } else {
            let key = if branch {
                "artifact://branch/key"
            } else {
                "artifact://key"
            };
            // Simulate a registry writer committing while staging was in flight.
            std::fs::write(
                main.registry_path(),
                serde_json::to_vec(&json!({key: "https://winner"})).unwrap(),
            )
            .unwrap();
        }
        let before = materialize_history(&main);
        drop(lock);
        let result = worker.join().unwrap();
        if !branch {
            assert!(result.is_err());
            assert_eq!(materialize_history(&main), before);
        } else {
            result.unwrap();
            let snapshot = materialize_history(&main);
            assert_eq!(snapshot["cursor"]["done"], true);
            assert!(snapshot
                .get(OUTPUTS)
                .is_none_or(|outputs| outputs.as_object().unwrap().is_empty()));
        }
    }
}

#[tokio::test]
async fn branch_copy_failure_preserves_outputs_and_completion() {
    let temp = tempfile::tempdir().unwrap();
    let main = store(&temp.path().join("main"));
    commit_entry(&main, &[], json!({"type":"branch","done":false})).unwrap();
    let before = materialize_history(&main);
    assert!(publish_outputs(
        &main,
        PublicationBatch::Branch(vec![(
            "artifact://branch/missing".into(),
            "artifact://missing".into(),
            temp.path().join("absent").to_str().unwrap().to_owned(),
        )]),
        &[],
        None
    )
    .await
    .is_err());
    assert_eq!(materialize_history(&main), before);
    assert!(ArtifactReader::new(&main).keys().await.is_empty());
}

#[tokio::test]
async fn dropped_registry_write_is_drained_without_committing() {
    let temp = tempfile::tempdir().unwrap();
    let main = store(temp.path());
    let lock = acquire_lock(&main.registry_path()).unwrap();
    let mut write = Box::pin(crate::executor::gremlin::bind(
        &main,
        "artifact://key",
        "https://output",
    ));
    assert!(futures::poll!(&mut write).is_pending());
    let mut drain = Box::pin(main.drain_writers());
    assert!(futures::poll!(&mut drain).is_pending());
    drop(write);
    drop(lock);
    drain.await;
    assert!(ArtifactReader::new(&main)
        .data_uri("artifact://key")
        .await
        .is_err());
}

#[tokio::test]
async fn cancelled_empty_publication_preserves_cursor_after_lock_wait() {
    let temp = tempfile::tempdir().unwrap();
    let main = Arc::new(store(&temp.path().join("main")));
    commit_entry(main.as_ref(), &[], json!({"type":"exec","done":false})).unwrap();
    let before = materialize_history(main.as_ref());
    let lock = acquire_lock(&main.registry_path()).unwrap();
    let cancellation = crate::clients::CancelToken::new();
    let task = {
        let main = main.clone();
        let cancellation = cancellation.clone();
        tokio::spawn(async move {
            publish_outputs(
                main.as_ref(),
                PublicationBatch::ResolvedPrimitive(vec![]),
                &[],
                Some(cancellation),
            )
            .await
        })
    };
    // The single runtime thread must remain free while publication waits.
    tokio::time::sleep(std::time::Duration::from_millis(30)).await;
    cancellation.cancel();
    drop(lock);
    assert!(task.await.unwrap().is_err());
    assert_eq!(materialize_history(main.as_ref()), before);
    assert_eq!(std::fs::read_dir(main.artifact_dir()).unwrap().count(), 0);
}

#[tokio::test]
async fn renamed_checkpoint_retains_payload_when_checkpoint_cannot_be_read() {
    use super::durable::{with_replace_probe, ReplaceFault};

    let temp = tempfile::tempdir().unwrap();
    let main = store(&temp.path().join("main"));
    commit_entry(&main, &[], json!({"type":"exec","done":false})).unwrap();
    let source = temp.path().join("source");
    std::fs::write(&source, "published bytes").unwrap();
    let checkpoint = main.state_file();
    let moved = temp.path().join("renamed-checkpoint");
    let (lease, _owner) = live_test_lease();
    let result = with_replace_probe(
        Box::new({
            let checkpoint = checkpoint.clone();
            let moved = moved.clone();
            move |path, point| {
                if path == checkpoint && point == ReplaceFault::BeforeDirectorySync {
                    std::fs::rename(path, &moved)?;
                    return Err(StateError::Other(
                        "checkpoint unavailable after rename".into(),
                    ));
                }
                Ok(())
            }
        }),
        || {
            publish_sync(
                &lease,
                &main,
                PublicationBatch::ResolvedPrimitive(vec![(
                    "artifact://result".into(),
                    source.to_string_lossy().into_owned(),
                )]),
                &[],
                None,
            )
        },
    );
    assert!(result.is_err());
    std::fs::rename(moved, checkpoint).unwrap();
    assert_eq!(
        super::contracts::ArtifactRead::content(
            &ArtifactReader::new(&main),
            "artifact://result",
            None
        )
        .await
        .unwrap(),
        "published bytes"
    );
}

#[tokio::test]
async fn copy_failure_cleans_staged_files_and_preserves_snapshot() {
    let temp = tempfile::tempdir().unwrap();
    let main = store(&temp.path().join("main"));
    commit_entry(&main, &[], json!({"type":"exec","done":false})).unwrap();
    let before = materialize_history(&main);
    assert!(publish_outputs(
        &main,
        PublicationBatch::ResolvedPrimitive(vec![(
            "artifact://missing".into(),
            temp.path().join("absent").to_str().unwrap().to_owned(),
        )]),
        &[],
        None
    )
    .await
    .is_err());
    assert_eq!(materialize_history(&main), before);
    assert_eq!(std::fs::read_dir(main.artifact_dir()).unwrap().count(), 0);
}

#[tokio::test]
async fn duplicate_rejects_entire_publication_and_preserves_cursor() {
    for memory in [false, true] {
        let temp = tempfile::tempdir().unwrap();
        let main: Box<dyn StateStore> = if memory {
            Box::new(super::memory_store::MemoryStore::default())
        } else {
            Box::new(store(&temp.path().join("main")))
        };
        commit_entry(
            main.as_ref(),
            &[],
            json!({"name":"leaf", "type":"exec", "done":false}),
        )
        .unwrap();
        crate::executor::gremlin::bind(main.as_ref(), "artifact://duplicate", "https://old")
            .await
            .unwrap();
        let before = materialize_history(main.as_ref());
        assert!(publish_outputs(
            main.as_ref(),
            PublicationBatch::ResolvedPrimitive(vec![
                ("artifact://fresh".into(), "https://fresh".into()),
                ("artifact://duplicate".into(), "https://new".into()),
            ]),
            &[],
            None,
        )
        .await
        .is_err());
        assert!(ArtifactReader::new(main.as_ref())
            .data_uri("artifact://fresh")
            .await
            .is_err());
        assert_eq!(materialize_history(main.as_ref()), before);
    }
}

#[tokio::test]
async fn input_only_checkout_advances_without_republishing_input() {
    let temp = tempfile::tempdir().unwrap();
    let main = store(&temp.path().join("main"));
    let input = "artifact://plan.md";
    let original =
        crate::executor::gremlin::publish_bytes(&main, &Uri::parse(input).unwrap(), b"plan")
            .await
            .unwrap();
    commit_entry(
        &main,
        &[],
        json!({"name":"read", "type":"exec", "done":false}),
    )
    .unwrap();
    let checkout = Checkout::new(&ArtifactReader::new(&main), &[input.into()])
        .await
        .unwrap();
    assert_eq!(
        super::contracts::ArtifactRead::content(&checkout, input, None)
            .await
            .unwrap(),
        "plan"
    );
    publish_outputs(
        &main,
        PublicationBatch::Primitive(vec![], checkout),
        &[],
        None,
    )
    .await
    .unwrap();
    let snapshot = materialize_history(&main);
    assert_eq!(snapshot["cursor"]["done"], true);
    assert_eq!(snapshot[OUTPUTS], json!({}));
    assert_eq!(
        ArtifactReader::new(&main).data_uri(input).await.unwrap(),
        original
    );
}

#[tokio::test]
async fn publication_ignores_permitted_but_unproduced_checkout_keys() {
    let temp = tempfile::tempdir().unwrap();
    let main = store(&temp.path().join("main"));
    commit_entry(
        &main,
        &[],
        json!({"name":"leaf", "type":"agent", "done":false}),
    )
    .unwrap();
    let keys = vec!["artifact://produced".into(), "artifact://optional".into()];
    let mut checkout = Checkout::new(&ArtifactReader::new(&main), &keys)
        .await
        .unwrap();
    assert!(checkout.keys().await.is_empty());
    let path = checkout
        .path_for_uri(&Uri::parse(&keys[0]).unwrap())
        .await
        .unwrap();
    std::fs::write(&path, b"output").unwrap();
    checkout.commit(&keys[0], &path).await.unwrap();
    assert_eq!(checkout.keys().await, keys[..1]);
    let outputs = vec![(
        keys[0].clone(),
        super::contracts::ArtifactRead::data_uri(&checkout, &keys[0])
            .await
            .unwrap(),
    )];
    publish_outputs(
        &main,
        PublicationBatch::Primitive(outputs, checkout),
        &[],
        None,
    )
    .await
    .unwrap();
    assert_eq!(
        super::contracts::ArtifactRead::content(&ArtifactReader::new(&main), &keys[0], None)
            .await
            .unwrap(),
        "output"
    );
    assert!(ArtifactReader::new(&main).data_uri(&keys[1]).await.is_err());
    assert_eq!(materialize_history(&main)["cursor"]["done"], true);
}

#[tokio::test]
async fn all_outputs_and_sequence_advance_share_a_snapshot() {
    let temp = tempfile::tempdir().unwrap();
    let main = store(&temp.path().join("main"));
    let local = store(&temp.path().join("local"));
    commit_entry(
        &main,
        &[],
        json!({"name":"repeat", "type":"sequence", "iteration":2,
        "child_index":1,"child":{"name":"leaf","type":"agent","done":false}}),
    )
    .unwrap();
    let mut outputs = Vec::new();
    for key in ["artifact://one", "artifact://two"] {
        crate::executor::gremlin::publish_bytes(&local, &Uri::parse(key).unwrap(), key.as_bytes())
            .await
            .unwrap();
        outputs.push((
            key.to_owned(),
            ArtifactReader::new(&local).data_uri(key).await.unwrap(),
        ));
    }
    let publishing_cursor = materialize_history(&main)["cursor"].clone();
    publish_outputs(
        &main,
        PublicationBatch::ResolvedPrimitive(outputs),
        &["child".into()],
        None,
    )
    .await
    .unwrap();
    let snapshot = materialize_history(&main);
    assert_eq!(snapshot["cursor"]["child_index"], 2);
    assert_eq!(snapshot["cursor"]["iteration"], 2);
    assert!(snapshot["cursor"].get("child").is_none());
    assert_eq!(snapshot[OUTPUTS].as_object().unwrap().len(), 2);
    let history = snapshot["progress_history"].as_array().unwrap();
    assert_eq!(history.len(), 2);
    assert_eq!(history[1]["cursor"], publishing_cursor);
    assert_eq!(history[1]["outputs"], snapshot[OUTPUTS]);
    for key in ["artifact://one", "artifact://two"] {
        let destination = history[1]["outputs"][key].as_str().unwrap();
        assert_eq!(
            destination,
            ArtifactReader::new(&main).data_uri(key).await.unwrap()
        );
        assert_eq!(std::fs::read_to_string(destination).unwrap(), key);
    }
    for key in ["artifact://one", "artifact://two"] {
        assert_eq!(
            super::contracts::ArtifactRead::content(&ArtifactReader::new(&main), key, None)
                .await
                .unwrap(),
            key
        );
    }
    let reopened = FileSystemStateStore::from_path(main.root_dir().to_owned());
    assert_eq!(ArtifactReader::new(&reopened).keys().await.len(), 2);
    assert_eq!(materialize_history(&reopened), snapshot);
    publish_outputs(
        &main,
        PublicationBatch::ResolvedPrimitive(vec![]),
        &[],
        None,
    )
    .await
    .unwrap();
    let completed = materialize_history(&main);
    assert_eq!(completed["cursor"]["done"], true);
    assert_eq!(
        completed["progress_history"][2]["cursor"],
        snapshot["cursor"]
    );
    assert_eq!(completed["progress_history"][2]["outputs"], json!({}));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn independent_branches_complete_without_lost_updates() {
    for memory in [false, true] {
        let temp = tempfile::tempdir().unwrap();
        let main: Arc<dyn StateStore> = if memory {
            Arc::new(super::memory_store::MemoryStore::default())
        } else {
            Arc::new(store(&temp.path().join("main")))
        };
        commit_entry(
            main.as_ref(),
            &[],
            json!({"name":"fanout","type":"parallel","branches":{
        "left":{"name":"left","type":"exec","done":false},
        "right":{"name":"right","type":"agent","done":false}}}),
        )
        .unwrap();
        let mut tasks = Vec::new();
        for name in ["left", "right"] {
            let main = main.clone();
            tasks.push(tokio::spawn(async move {
                publish_outputs(
                    main.as_ref(),
                    PublicationBatch::ResolvedPrimitive(vec![(
                        format!("artifact://{name}"),
                        format!("https://{name}"),
                    )]),
                    &["branches".into(), name.into()],
                    None,
                )
                .await
                .unwrap();
            }));
        }
        for task in tasks {
            task.await.unwrap();
        }
        let snapshot = materialize_history(main.as_ref());
        assert_eq!(snapshot["cursor"]["branches"]["left"]["done"], true);
        assert_eq!(snapshot["cursor"]["branches"]["right"]["done"], true);
        assert_eq!(ArtifactReader::new(main.as_ref()).keys().await.len(), 2);

        let history = snapshot["progress_history"].as_array().unwrap();
        for name in ["left", "right"] {
            assert!(history
                .iter()
                .any(|entry| entry["outputs"].get(format!("artifact://{name}")).is_some()));
        }
    }
}
#[tokio::test]
async fn memory_branch_retains_binary_payload_and_empty_retry_is_unchanged() {
    let main = super::memory_store::MemoryStore::default();
    commit_entry(
        &main,
        &[],
        json!({"name":"binary","type":"branch","done":false}),
    )
    .unwrap();
    let temp = tempfile::tempdir().unwrap();
    let source = temp.path().join("binary");
    std::fs::write(&source, [0x00, 0xFF, 0x41, 0x25]).unwrap();
    publish_outputs(
        &main,
        PublicationBatch::Branch(vec![(
            "artifact://binary/result".into(),
            "artifact://result".into(),
            source.to_string_lossy().into_owned(),
        )]),
        &[],
        None,
    )
    .await
    .unwrap();
    std::fs::remove_file(source).unwrap();
    let expected = "data:application/octet-stream,%00%FF%41%25";
    assert_eq!(
        ArtifactReader::new(&main)
            .data_uri("artifact://binary/result")
            .await
            .unwrap(),
        expected
    );
    assert_eq!(
        ArtifactReader::new(&main)
            .data_uri("artifact://result")
            .await
            .unwrap(),
        expected
    );
    for key in ["artifact://binary/result", "artifact://result"] {
        assert!(
            super::contracts::ArtifactRead::content(&ArtifactReader::new(&main), key, None)
                .await
                .is_err()
        );
        assert_eq!(
            ArtifactReader::new(&main)
                .read_bound_bytes(key)
                .await
                .unwrap(),
            [0x00, 0xFF, 0x41, 0x25]
        );
    }
    let before = main.read_checkpoint().unwrap();
    publish_outputs(&main, PublicationBatch::Branch(vec![]), &[], None)
        .await
        .unwrap();
    assert_eq!(main.read_checkpoint().unwrap().bytes(), before.bytes());
    assert_eq!(
        materialize_history(&main)["progress_history"]
            .as_array()
            .unwrap()
            .len(),
        2
    );
}
