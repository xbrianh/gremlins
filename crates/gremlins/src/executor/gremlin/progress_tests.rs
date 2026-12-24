//! Cursor transitions and output publication on real backings.

use super::artifact_reads::{ArtifactReader, OUTPUTS};
use super::binding_edits::{bind, publish_bytes};
use super::history::materialize as materialize_history;
use super::progress::{commit_completion, commit_entry, publish_outputs, PublicationBatch};
use crate::artifacts::uri::Uri;
use crate::executor::checkout::Checkout;
use crate::executor::state;
use crate::executor::state::contracts::{ArtifactRead, StateStore};
use crate::executor::state::progress_fixture::Owner;
use serde_json::{json, Map};
use std::sync::Arc;

fn empty() -> Vec<u8> {
    serde_json::to_vec(&Map::<String, serde_json::Value>::new()).unwrap()
}

#[test]
fn cursor_stage_changes_persist_timestamps() {
    let owner = Owner::new();
    let (main, physical) = owner.root(&empty());
    commit_entry(
        main.as_ref(),
        &[],
        json!({"name":"pipeline","type":"sequence","done":false}),
    )
    .unwrap();
    assert!(!materialize_history(main.as_ref())["stage_updated_at"]
        .as_str()
        .unwrap()
        .is_empty());

    let child_path = ["child".into()];
    let child = json!({"name":"work","type":"exec","done":false});
    let predecessor = main.read_checkpoint().unwrap();
    let mut snapshot = materialize_history(main.as_ref());
    snapshot.insert("stage_updated_at".into(), json!("previous"));
    assert_eq!(
        main.replace_checkpoint(
            predecessor.version(),
            &serde_json::to_vec(&snapshot).unwrap()
        )
        .unwrap(),
        crate::executor::state::contracts::CheckpointWrite::Applied
    );
    commit_entry(main.as_ref(), &child_path, child.clone()).unwrap();
    let reopened = physical.reopen();
    let timestamp = materialize_history(reopened.as_ref())["stage_updated_at"].clone();
    assert_ne!(timestamp, "previous");
    assert!(!timestamp.as_str().unwrap().is_empty());

    let predecessor = main.read_checkpoint().unwrap();
    let mut snapshot = materialize_history(main.as_ref());
    snapshot.insert("stage_updated_at".into(), json!("unchanged"));
    assert_eq!(
        main.replace_checkpoint(
            predecessor.version(),
            &serde_json::to_vec(&snapshot).unwrap()
        )
        .unwrap(),
        crate::executor::state::contracts::CheckpointWrite::Applied
    );
    commit_entry(main.as_ref(), &child_path, child).unwrap();
    assert_eq!(
        materialize_history(main.as_ref())["stage_updated_at"],
        "unchanged"
    );
    commit_completion(main.as_ref(), &child_path).unwrap();
    assert_ne!(
        materialize_history(reopened.as_ref())["stage_updated_at"],
        "unchanged"
    );

    let predecessor = main.read_checkpoint().unwrap();
    let mut snapshot = materialize_history(main.as_ref());
    snapshot.insert("stage_updated_at".into(), json!("completed"));
    assert_eq!(
        main.replace_checkpoint(
            predecessor.version(),
            &serde_json::to_vec(&snapshot).unwrap()
        )
        .unwrap(),
        crate::executor::state::contracts::CheckpointWrite::Applied
    );
    commit_completion(main.as_ref(), &[]).unwrap();
    assert_eq!(
        materialize_history(reopened.as_ref())["stage_updated_at"],
        "completed"
    );
}

#[test]
fn history_retains_completed_nested_iteration_and_repeat_enters() {
    let owner = Owner::new();
    let (main, physical) = owner.root(&empty());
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
    commit_entry(main.as_ref(), &[], root.clone()).unwrap();
    let mut updated = root["child"].clone();
    updated["iteration"] = json!(8);
    updated["scope"] = json!("outer~3/inner~8");
    commit_entry(main.as_ref(), &["child".into()], updated.clone()).unwrap();
    commit_entry(main.as_ref(), &["child".into()], updated).unwrap();
    commit_completion(main.as_ref(), &["child".into()]).unwrap();
    commit_completion(main.as_ref(), &[]).unwrap();

    let reopened = physical.reopen();
    let snapshot = materialize_history(reopened.as_ref());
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
    let owner = Owner::new();
    let (main, physical, local, local_physical) = owner.main_and_local(&empty());
    let path = vec!["branches".into(), "child".into()];
    commit_entry(
        main.as_ref(),
        &[],
        json!({"type":"parallel","branches":{
            "child":{"type":"branch","done":false}
        }}),
    )
    .unwrap();
    bind(main.as_ref(), "artifact://existing", "https://old-alias")
        .await
        .unwrap();
    bind(
        main.as_ref(),
        "artifact://child/skipped",
        "https://old-primary",
    )
    .await
    .unwrap();
    let mut outputs = Vec::new();
    for key in ["fresh", "existing", "skipped"] {
        publish_bytes(
            local.as_ref(),
            &Uri::parse(&format!("artifact://{key}")).unwrap(),
            key.as_bytes(),
        )
        .await
        .unwrap();
        let key = format!("artifact://{key}");
        let source = ArtifactReader::new(local.as_ref())
            .data_uri(&key)
            .await
            .unwrap();
        let primary = match key.as_str() {
            "artifact://fresh" => "artifact://selected/result",
            "artifact://existing" => "artifact://child/existing",
            "artifact://skipped" => "artifact://child/skipped",
            _ => unreachable!(),
        };
        outputs.push((primary.to_owned(), key, source));
    }
    publish_outputs(
        main.as_ref(),
        PublicationBatch::Branch(outputs),
        &path,
        None,
    )
    .await
    .unwrap();
    let snapshot = materialize_history(main.as_ref());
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
        ArtifactRead::content(
            &ArtifactReader::new(main.as_ref()),
            "artifact://fresh",
            None
        )
        .await
        .unwrap(),
        "fresh"
    );
    assert_eq!(
        ArtifactRead::content(
            &ArtifactReader::new(main.as_ref()),
            "artifact://selected/result",
            None
        )
        .await
        .unwrap(),
        "fresh"
    );
    assert_eq!(
        ArtifactReader::new(main.as_ref())
            .data_uri("artifact://existing")
            .await
            .unwrap(),
        "https://old-alias"
    );
    assert_eq!(
        ArtifactRead::content(
            &ArtifactReader::new(main.as_ref()),
            "artifact://child/existing",
            None
        )
        .await
        .unwrap(),
        "existing"
    );
    assert!(ArtifactReader::new(main.as_ref())
        .data_uri("artifact://skipped")
        .await
        .is_err());
    assert_eq!(
        ArtifactReader::new(main.as_ref())
            .data_uri("artifact://child/skipped")
            .await
            .unwrap(),
        "https://old-primary"
    );
    local_physical.remove_local();
    publish_outputs(main.as_ref(), PublicationBatch::Branch(vec![]), &path, None)
        .await
        .unwrap();
    assert_eq!(materialize_history(main.as_ref()), snapshot);
    let reopened = physical.reopen();
    assert_eq!(
        ArtifactRead::content(
            &ArtifactReader::new(reopened.as_ref()),
            "artifact://selected/result",
            None
        )
        .await
        .unwrap(),
        "fresh"
    );
}

#[tokio::test]
async fn branch_copy_failure_preserves_outputs_and_completion() {
    let owner = Owner::new();
    let (main, _physical) = owner.main(&empty());
    commit_entry(main.as_ref(), &[], json!({"type":"branch","done":false})).unwrap();
    let before = materialize_history(main.as_ref());
    assert!(publish_outputs(
        main.as_ref(),
        PublicationBatch::Branch(vec![(
            "artifact://branch/missing".into(),
            "artifact://missing".into(),
            owner.absent_binding(),
        )]),
        &[],
        None
    )
    .await
    .is_err());
    assert_eq!(materialize_history(main.as_ref()), before);
    assert!(ArtifactReader::new(main.as_ref()).keys().await.is_empty());
}

#[tokio::test]
async fn copy_failure_cleans_staged_files_and_preserves_snapshot() {
    let owner = Owner::new();
    let (main, physical) = owner.main(&empty());
    commit_entry(main.as_ref(), &[], json!({"type":"exec","done":false})).unwrap();
    let before = materialize_history(main.as_ref());
    assert!(publish_outputs(
        main.as_ref(),
        PublicationBatch::ResolvedPrimitive(vec![(
            "artifact://missing".into(),
            owner.absent_binding(),
        )]),
        &[],
        None
    )
    .await
    .is_err());
    assert_eq!(materialize_history(main.as_ref()), before);
    physical.assert_artifacts_empty();
}

#[tokio::test]
async fn duplicate_rejects_entire_publication_and_preserves_cursor() {
    for memory in [false, true] {
        let owner = Owner::new();
        let main: Box<dyn StateStore> = if memory {
            Box::new(state::directoryless_store())
        } else {
            owner.main(&empty()).0
        };
        commit_entry(
            main.as_ref(),
            &[],
            json!({"name":"leaf", "type":"exec", "done":false}),
        )
        .unwrap();
        bind(main.as_ref(), "artifact://duplicate", "https://old")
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
    let owner = Owner::new();
    let (main, _physical) = owner.main(&empty());
    let input = "artifact://plan.md";
    let original = publish_bytes(main.as_ref(), &Uri::parse(input).unwrap(), b"plan")
        .await
        .unwrap();
    commit_entry(
        main.as_ref(),
        &[],
        json!({"name":"read", "type":"exec", "done":false}),
    )
    .unwrap();
    let checkout = Checkout::new(&ArtifactReader::new(main.as_ref()), &[input.into()])
        .await
        .unwrap();
    assert_eq!(
        ArtifactRead::content(&checkout, input, None).await.unwrap(),
        "plan"
    );
    publish_outputs(
        main.as_ref(),
        PublicationBatch::Primitive(vec![], checkout),
        &[],
        None,
    )
    .await
    .unwrap();
    let snapshot = materialize_history(main.as_ref());
    assert_eq!(snapshot["cursor"]["done"], true);
    assert_eq!(snapshot[OUTPUTS], json!({}));
    assert_eq!(
        ArtifactReader::new(main.as_ref())
            .data_uri(input)
            .await
            .unwrap(),
        original
    );
}

#[tokio::test]
async fn publication_ignores_permitted_but_unproduced_checkout_keys() {
    let owner = Owner::new();
    let (main, _physical) = owner.main(&empty());
    commit_entry(
        main.as_ref(),
        &[],
        json!({"name":"leaf", "type":"agent", "done":false}),
    )
    .unwrap();
    let keys = vec!["artifact://produced".into(), "artifact://optional".into()];
    let mut checkout = Checkout::new(&ArtifactReader::new(main.as_ref()), &keys)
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
        ArtifactRead::data_uri(&checkout, &keys[0]).await.unwrap(),
    )];
    publish_outputs(
        main.as_ref(),
        PublicationBatch::Primitive(outputs, checkout),
        &[],
        None,
    )
    .await
    .unwrap();
    assert_eq!(
        ArtifactRead::content(&ArtifactReader::new(main.as_ref()), &keys[0], None)
            .await
            .unwrap(),
        "output"
    );
    assert!(ArtifactReader::new(main.as_ref())
        .data_uri(&keys[1])
        .await
        .is_err());
    assert_eq!(materialize_history(main.as_ref())["cursor"]["done"], true);
}

#[tokio::test]
async fn all_outputs_and_sequence_advance_share_a_snapshot() {
    let owner = Owner::new();
    let (main, physical, local, _local_physical) = owner.main_and_local(&empty());
    commit_entry(
        main.as_ref(),
        &[],
        json!({"name":"repeat", "type":"sequence", "iteration":2,
        "child_index":1,"child":{"name":"leaf","type":"agent","done":false}}),
    )
    .unwrap();
    let mut outputs = Vec::new();
    for key in ["artifact://one", "artifact://two"] {
        publish_bytes(local.as_ref(), &Uri::parse(key).unwrap(), key.as_bytes())
            .await
            .unwrap();
        outputs.push((
            key.to_owned(),
            ArtifactReader::new(local.as_ref())
                .data_uri(key)
                .await
                .unwrap(),
        ));
    }
    let publishing_cursor = materialize_history(main.as_ref())["cursor"].clone();
    publish_outputs(
        main.as_ref(),
        PublicationBatch::ResolvedPrimitive(outputs),
        &["child".into()],
        None,
    )
    .await
    .unwrap();
    let snapshot = materialize_history(main.as_ref());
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
            ArtifactReader::new(main.as_ref())
                .data_uri(key)
                .await
                .unwrap()
        );
        match key {
            "artifact://one" => physical.assert_first_payload(destination, key),
            "artifact://two" => physical.assert_second_payload(destination, key),
            _ => unreachable!(),
        }
    }
    for key in ["artifact://one", "artifact://two"] {
        assert_eq!(
            ArtifactRead::content(&ArtifactReader::new(main.as_ref()), key, None)
                .await
                .unwrap(),
            key
        );
    }
    let reopened = physical.reopen();
    assert_eq!(ArtifactReader::new(reopened.as_ref()).keys().await.len(), 2);
    assert_eq!(materialize_history(reopened.as_ref()), snapshot);
    publish_outputs(
        main.as_ref(),
        PublicationBatch::ResolvedPrimitive(vec![]),
        &[],
        None,
    )
    .await
    .unwrap();
    let completed = materialize_history(main.as_ref());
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
        let owner = Owner::new();
        let main: Arc<dyn StateStore> = if memory {
            Arc::new(state::directoryless_store())
        } else {
            Arc::from(owner.main(&empty()).0)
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
    let main = Box::new(state::directoryless_store());
    commit_entry(
        main.as_ref(),
        &[],
        json!({"name":"binary","type":"branch","done":false}),
    )
    .unwrap();
    let temp = tempfile::tempdir().unwrap();
    let source = temp.path().join("binary");
    std::fs::write(&source, [0x00, 0xFF, 0x41, 0x25]).unwrap();
    publish_outputs(
        main.as_ref(),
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
        ArtifactReader::new(main.as_ref())
            .data_uri("artifact://binary/result")
            .await
            .unwrap(),
        expected
    );
    assert_eq!(
        ArtifactReader::new(main.as_ref())
            .data_uri("artifact://result")
            .await
            .unwrap(),
        expected
    );
    for key in ["artifact://binary/result", "artifact://result"] {
        assert!(
            ArtifactRead::content(&ArtifactReader::new(main.as_ref()), key, None)
                .await
                .is_err()
        );
        assert_eq!(
            ArtifactReader::new(main.as_ref())
                .read_bound_bytes(key)
                .await
                .unwrap(),
            [0x00, 0xFF, 0x41, 0x25]
        );
    }
    let before = main.read_checkpoint().unwrap();
    publish_outputs(main.as_ref(), PublicationBatch::Branch(vec![]), &[], None)
        .await
        .unwrap();
    assert_eq!(main.read_checkpoint().unwrap().bytes(), before.bytes());
    assert_eq!(
        materialize_history(main.as_ref())["progress_history"]
            .as_array()
            .unwrap()
            .len(),
        2
    );
}
