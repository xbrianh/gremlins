//! Cursor transitions and output publication on real backings.

use super::artifact_reads::{ArtifactReader, ARTIFACTS};
use super::binding_edits::publish_bytes;
use super::history::materialize as materialize_history;
use super::progress::{commit_completion, commit_entry, publish_outputs, PublicationBatch};
use crate::executor::checkout::Checkout;
use gremlins_state::contracts::{ArtifactRead, StateStore};
use gremlins_state::temporary_store;
use gremlins_state::Uri;
use serde_json::{json, Map};
use std::sync::Arc;

#[tokio::test]
async fn cursor_stage_changes_persist_timestamps() {
    let main: Box<dyn StateStore> = Box::new(temporary_store());
    commit_entry(
        main.as_ref(),
        &[],
        json!({"name":"pipeline","type":"sequence","done":false}),
    )
    .await
    .unwrap();
    assert!(
        !materialize_history(main.as_ref()).await.unwrap()["stage_updated_at"]
            .as_str()
            .unwrap()
            .is_empty()
    );

    let child_path = ["child".into()];
    let child = json!({"name":"work","type":"exec","done":false});
    let predecessor = main.read_checkpoint().await.unwrap();
    let mut snapshot = materialize_history(main.as_ref()).await.unwrap();
    snapshot.insert("stage_updated_at".into(), json!("previous"));
    assert_eq!(
        main.replace_checkpoint(
            predecessor.version().clone(),
            serde_json::to_vec(&snapshot).unwrap(),
            &crate::executor::gremlin::checkpoint_summary(&snapshot)
        )
        .await
        .unwrap(),
        gremlins_state::contracts::CheckpointWrite::Applied
    );
    commit_entry(main.as_ref(), &child_path, child.clone())
        .await
        .unwrap();
    let timestamp = materialize_history(main.as_ref()).await.unwrap()["stage_updated_at"].clone();
    assert_ne!(timestamp, "previous");
    assert!(!timestamp.as_str().unwrap().is_empty());

    let predecessor = main.read_checkpoint().await.unwrap();
    let mut snapshot = materialize_history(main.as_ref()).await.unwrap();
    snapshot.insert("stage_updated_at".into(), json!("unchanged"));
    assert_eq!(
        main.replace_checkpoint(
            predecessor.version().clone(),
            serde_json::to_vec(&snapshot).unwrap(),
            &crate::executor::gremlin::checkpoint_summary(&snapshot)
        )
        .await
        .unwrap(),
        gremlins_state::contracts::CheckpointWrite::Applied
    );
    commit_entry(main.as_ref(), &child_path, child)
        .await
        .unwrap();
    assert_eq!(
        materialize_history(main.as_ref()).await.unwrap()["stage_updated_at"],
        "unchanged"
    );
    commit_completion(main.as_ref(), &child_path).await.unwrap();
    assert_ne!(
        materialize_history(main.as_ref()).await.unwrap()["stage_updated_at"],
        "unchanged"
    );

    let predecessor = main.read_checkpoint().await.unwrap();
    let mut snapshot = materialize_history(main.as_ref()).await.unwrap();
    snapshot.insert("stage_updated_at".into(), json!("completed"));
    assert_eq!(
        main.replace_checkpoint(
            predecessor.version().clone(),
            serde_json::to_vec(&snapshot).unwrap(),
            &crate::executor::gremlin::checkpoint_summary(&snapshot)
        )
        .await
        .unwrap(),
        gremlins_state::contracts::CheckpointWrite::Applied
    );
    commit_completion(main.as_ref(), &[]).await.unwrap();
    assert_eq!(
        materialize_history(main.as_ref()).await.unwrap()["stage_updated_at"],
        "completed"
    );
}

#[tokio::test]
async fn history_retains_completed_nested_iteration_and_repeat_enters() {
    let main: Box<dyn StateStore> = Box::new(temporary_store());
    let prior = json!({"cursor":{"name":"prior"},"outputs":[]});
    let predecessor = main.read_checkpoint().await.unwrap();
    let mut state = Map::new();
    state.insert("progress_history".into(), json!([prior.clone()]));
    assert_eq!(
        main.replace_checkpoint(
            predecessor.version().clone(),
            serde_json::to_vec(&state).unwrap(),
            &crate::executor::gremlin::checkpoint_summary(&state)
        )
        .await
        .unwrap(),
        gremlins_state::contracts::CheckpointWrite::Applied
    );
    let root = json!({"name":"outer","type":"sequence","iteration":3,
        "child_index":0,"scope":"outer~3","child":{
            "name":"inner","type":"sequence","iteration":7,
            "child_index":2,"scope":"outer~3/inner~7","done":false}});
    commit_entry(main.as_ref(), &[], root.clone())
        .await
        .unwrap();
    let mut updated = root["child"].clone();
    updated["iteration"] = json!(8);
    updated["scope"] = json!("outer~3/inner~8");
    commit_entry(main.as_ref(), &["child".into()], updated.clone())
        .await
        .unwrap();
    commit_entry(main.as_ref(), &["child".into()], updated)
        .await
        .unwrap();
    commit_completion(main.as_ref(), &["child".into()])
        .await
        .unwrap();
    commit_completion(main.as_ref(), &[]).await.unwrap();

    let snapshot = materialize_history(main.as_ref()).await.unwrap();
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
    assert!(history.iter().all(|entry| entry["outputs"] == json!([])));
    assert_eq!(snapshot["cursor"]["done"], true);
    assert!(snapshot["cursor"].get("child").is_none());
}

#[tokio::test]
async fn branch_publication_handles_primary_and_alias_collisions_and_is_idempotent() {
    let main: Box<dyn StateStore> = Box::new(temporary_store());
    let local: Box<dyn StateStore> = Box::new(temporary_store());
    let path = vec!["branches".into(), "child".into()];
    commit_entry(
        main.as_ref(),
        &[],
        json!({"type":"parallel","branches":{
            "child":{"type":"branch","done":false}
        }}),
    )
    .await
    .unwrap();
    publish_bytes(
        main.as_ref(),
        &Uri::parse("artifact://existing").unwrap(),
        b"old-alias",
    )
    .await
    .unwrap();
    publish_bytes(
        main.as_ref(),
        &Uri::parse("artifact://child/skipped").unwrap(),
        b"old-primary",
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
            .read_bound_bytes(&key)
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
    let snapshot = materialize_history(main.as_ref()).await.unwrap();
    assert_eq!(snapshot["cursor"]["branches"]["child"]["done"], true);
    assert_eq!(snapshot[ARTIFACTS].as_array().unwrap().len(), 5);
    let history = snapshot["progress_history"].as_array().unwrap();
    assert_eq!(history.len(), 2);
    assert_eq!(history[1]["outputs"].as_array().unwrap().len(), 3);
    assert_eq!(history[1]["cursor"]["branches"]["child"]["done"], false);
    assert!(!history[1]["outputs"]
        .as_array()
        .unwrap()
        .contains(&json!("artifact://skipped")));
    assert!(!history[1]["outputs"]
        .as_array()
        .unwrap()
        .contains(&json!("artifact://child/skipped")));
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
            .content("artifact://existing", None)
            .await
            .unwrap(),
        "old-alias"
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
    assert!(!ArtifactReader::new(main.as_ref())
        .contains("artifact://skipped")
        .await
        .unwrap());
    assert_eq!(
        ArtifactReader::new(main.as_ref())
            .content("artifact://child/skipped", None)
            .await
            .unwrap(),
        "old-primary"
    );
    drop(local);
    publish_outputs(main.as_ref(), PublicationBatch::Branch(vec![]), &path, None)
        .await
        .unwrap();
    assert_eq!(materialize_history(main.as_ref()).await.unwrap(), snapshot);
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
}

#[tokio::test]
async fn duplicate_rejects_entire_publication_and_preserves_cursor() {
    {
        let main: Box<dyn StateStore> = Box::new(temporary_store());
        commit_entry(
            main.as_ref(),
            &[],
            json!({"name":"leaf", "type":"exec", "done":false}),
        )
        .await
        .unwrap();
        publish_bytes(
            main.as_ref(),
            &Uri::parse("artifact://duplicate").unwrap(),
            b"old",
        )
        .await
        .unwrap();
        let keys = vec!["artifact://fresh".into(), "artifact://duplicate".into()];
        let mut checkout = Checkout::new(&ArtifactReader::new(main.as_ref()), &keys)
            .await
            .unwrap();
        let mut outputs = Vec::new();
        for key in &keys {
            let path = checkout
                .path_for_uri(&Uri::parse(key).unwrap())
                .await
                .unwrap();
            std::fs::write(&path, b"new").unwrap();
            checkout.commit(key, &path).await.unwrap();
            outputs.push((key.clone(), checkout.localized_file(key).await.unwrap()));
        }
        let before = materialize_history(main.as_ref()).await.unwrap();
        let error = publish_outputs(
            main.as_ref(),
            PublicationBatch::Primitive {
                outputs,
                _checkout: checkout,
            },
            &[],
            None,
        )
        .await
        .unwrap_err();
        assert_eq!(
            error.to_string(),
            "duplicate artifact: \"artifact://duplicate\""
        );
        assert!(!ArtifactReader::new(main.as_ref())
            .contains("artifact://fresh")
            .await
            .unwrap());
        assert_eq!(materialize_history(main.as_ref()).await.unwrap(), before);
    }
}

#[tokio::test]
async fn publication_ignores_permitted_but_unproduced_checkout_keys() {
    let main: Box<dyn StateStore> = Box::new(temporary_store());
    commit_entry(
        main.as_ref(),
        &[],
        json!({"name":"leaf", "type":"agent", "done":false}),
    )
    .await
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
        checkout.localized_file(&keys[0]).await.unwrap(),
    )];
    publish_outputs(
        main.as_ref(),
        PublicationBatch::Primitive {
            outputs,
            _checkout: checkout,
        },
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
    assert!(!ArtifactReader::new(main.as_ref())
        .contains(&keys[1])
        .await
        .unwrap());
    assert_eq!(
        materialize_history(main.as_ref()).await.unwrap()["cursor"]["done"],
        true
    );
}

#[tokio::test]
async fn all_outputs_and_sequence_advance_share_a_snapshot() {
    let main: Box<dyn StateStore> = Box::new(temporary_store());
    commit_entry(
        main.as_ref(),
        &[],
        json!({"name":"repeat", "type":"sequence", "iteration":2,
        "child_index":1,"child":{"name":"leaf","type":"agent","done":false}}),
    )
    .await
    .unwrap();
    let keys = vec!["artifact://one".into(), "artifact://two".into()];
    let mut checkout = Checkout::new(&ArtifactReader::new(main.as_ref()), &keys)
        .await
        .unwrap();
    let mut outputs = Vec::new();
    for key in &keys {
        let path = checkout
            .path_for_uri(&Uri::parse(key).unwrap())
            .await
            .unwrap();
        std::fs::write(&path, key).unwrap();
        checkout.commit(key, &path).await.unwrap();
        outputs.push((key.clone(), checkout.localized_file(key).await.unwrap()));
    }

    let publishing_cursor = materialize_history(main.as_ref()).await.unwrap()["cursor"].clone();
    publish_outputs(
        main.as_ref(),
        PublicationBatch::Primitive {
            outputs,
            _checkout: checkout,
        },
        &["child".into()],
        None,
    )
    .await
    .unwrap();
    let snapshot = materialize_history(main.as_ref()).await.unwrap();
    assert_eq!(snapshot["cursor"]["child_index"], 2);
    assert_eq!(snapshot["cursor"]["iteration"], 2);
    assert!(snapshot["cursor"].get("child").is_none());
    assert_eq!(snapshot[ARTIFACTS].as_array().unwrap().len(), 2);
    let history = snapshot["progress_history"].as_array().unwrap();
    assert_eq!(history.len(), 2);
    assert_eq!(history[1]["cursor"], publishing_cursor);
    assert_eq!(history[1]["outputs"].as_array().unwrap().len(), 2);
    for key in ["artifact://one", "artifact://two"] {
        assert_eq!(
            ArtifactRead::content(&ArtifactReader::new(main.as_ref()), key, None)
                .await
                .unwrap(),
            key
        );
    }
    let checkout = Checkout::new(&ArtifactReader::new(main.as_ref()), &[])
        .await
        .unwrap();
    publish_outputs(
        main.as_ref(),
        PublicationBatch::Primitive {
            outputs: vec![],
            _checkout: checkout,
        },
        &[],
        None,
    )
    .await
    .unwrap();
    let completed = materialize_history(main.as_ref()).await.unwrap();
    assert_eq!(completed["cursor"]["done"], true);
    assert_eq!(
        completed["progress_history"][2]["cursor"],
        snapshot["cursor"]
    );
    assert_eq!(completed["progress_history"][2]["outputs"], json!([]));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn independent_branches_complete_without_lost_updates() {
    {
        let main: Arc<dyn StateStore> = Arc::new(temporary_store());
        commit_entry(
            main.as_ref(),
            &[],
            json!({"name":"fanout","type":"parallel","branches":{
        "left":{"name":"left","type":"exec","done":false},
        "right":{"name":"right","type":"agent","done":false}}}),
        )
        .await
        .unwrap();
        let mut tasks = Vec::new();
        for name in ["left", "right"] {
            let main = main.clone();
            tasks.push(tokio::spawn(async move {
                let key = format!("artifact://{name}");
                let mut checkout = Checkout::new(
                    &ArtifactReader::new(main.as_ref()),
                    std::slice::from_ref(&key),
                )
                .await
                .unwrap();
                let path = checkout
                    .path_for_uri(&Uri::parse(&key).unwrap())
                    .await
                    .unwrap();
                std::fs::write(&path, name).unwrap();
                checkout.commit(&key, &path).await.unwrap();
                let outputs = vec![(key.clone(), checkout.localized_file(&key).await.unwrap())];
                publish_outputs(
                    main.as_ref(),
                    PublicationBatch::Primitive {
                        outputs,
                        _checkout: checkout,
                    },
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
        let snapshot = materialize_history(main.as_ref()).await.unwrap();
        assert_eq!(snapshot["cursor"]["branches"]["left"]["done"], true);
        assert_eq!(snapshot["cursor"]["branches"]["right"]["done"], true);
        assert_eq!(
            ArtifactReader::new(main.as_ref())
                .keys()
                .await
                .unwrap()
                .len(),
            2
        );

        let history = snapshot["progress_history"].as_array().unwrap();
        for name in ["left", "right"] {
            assert!(history.iter().any(|entry| {
                entry["outputs"]
                    .as_array()
                    .unwrap()
                    .contains(&json!(format!("artifact://{name}")))
            }));
        }
    }
}
