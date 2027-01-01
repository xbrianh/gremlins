//! Logical scenarios independently reopening selected disk successors.
use serde_json::{Map, Value};

use super::{discovery, materialize_history, ArtifactReader, ACTIVE_INVOCATIONS};
use crate::test_support::with_sandbox;
use gremlins_state::contracts::{self, ArtifactRead, CheckpointWrite, StateStore};
use gremlins_state::Uri;

async fn blob_image(store: &dyn StateStore) -> Vec<(String, Vec<u8>)> {
    let mut names = store.list_blobs("").await.unwrap();
    names.sort();
    let mut image = Vec::new();
    for name in names {
        let bytes = store.read_blob(&name).await.unwrap();
        image.push((name, bytes));
    }
    image
}

async fn selected_attempt(id: &str) -> Box<dyn StateStore + Send + Sync> {
    crate::executor::gremlin::open_attempt(&discovery::fixture_attempt_key(id).await).await
}

#[test]
fn failed_self_copy_preserves_source_through_state_store() {
    with_sandbox(None, |_| {
        tokio::runtime::Runtime::new().unwrap().block_on(async {
            let id = "gr-self-fork";
            let initial = [("id".into(), Value::String(id.into()))]
                .into_iter()
                .collect();
            let store: Box<dyn StateStore + Send + Sync> =
                crate::executor::gremlin::persistent_fixture(id, &initial).await;
            super::snapshot::save(store.as_ref(), b"original definition")
                .await
                .unwrap();
            let uri = Uri::new("artifact".into(), "kept".into());
            super::publish_bytes(store.as_ref(), &uri, b"preserved")
                .await
                .unwrap();
            let snapshot = store
                .read_checkpoint()
                .await
                .expect("read terminal checkpoint");
            let mut candidate = snapshot
                .decode_object()
                .expect("decode terminal checkpoint");
            candidate.insert("status".into(), Value::from("done"));
            candidate.insert("exit_code".into(), Value::from(0));
            let bytes = serde_json::to_vec(&candidate).expect("encode terminal checkpoint");
            assert_eq!(
                store
                    .replace_checkpoint(
                        snapshot.version().clone(),
                        bytes.to_vec(),
                        &crate::executor::gremlin::checkpoint_summary(&candidate)
                    )
                    .await
                    .expect("seed terminal checkpoint"),
                CheckpointWrite::Applied
            );
            store
                .as_ref()
                .update_labels(&[crate::executor::gremlin::finished_label()], &[])
                .await
                .unwrap();
            let before = materialize_history(store.as_ref()).await.unwrap();
            let blobs = blob_image(store.as_ref()).await;

            super::prepare_binding_namespace(store.as_ref(), &discovery::first_key(id))
                .await
                .unwrap_err();
            assert_eq!(materialize_history(store.as_ref()).await.unwrap(), before);
            assert_eq!(blob_image(store.as_ref()).await, blobs);
            assert_eq!(
                contracts::ArtifactRead::content(
                    &ArtifactReader::new(store.as_ref()),
                    "artifact://kept",
                    None
                )
                .await
                .unwrap(),
                "preserved"
            );
            let reopened = selected_attempt(id).await;
            assert_eq!(
                materialize_history(reopened.as_ref()).await.unwrap(),
                before
            );
            assert_eq!(
                contracts::ArtifactRead::content(
                    &ArtifactReader::new(reopened.as_ref()),
                    "artifact://kept",
                    None
                )
                .await
                .unwrap(),
                "preserved"
            );
        });
    });
}

#[test]
fn successor_success_cases() {
    let (name, id, initial_stage, target_stage) = ("preserved_keys", "gr-fork", "build", "review");
    let keys = ["artifact://a".to_string()];
    with_sandbox(None, |sandbox| {
        let rt = tokio::runtime::Runtime::new().unwrap();
        let (store, source, mut prepared) = rt.block_on(async {
            let mut initial = Map::new();
            initial.insert("id".into(), Value::String(id.into()));
            initial.insert(
                "cursor".into(),
                serde_json::json!({"name": initial_stage, "type": "agent", "done": false}),
            );
            initial.insert("status".into(), Value::String("stopped".into()));
            let store = crate::executor::gremlin::namespace()
                .create(
                    &format!("{id}-0001"),
                    &initial,
                    &crate::executor::gremlin::checkpoint_summary(&initial),
                    &[],
                )
                .await
                .unwrap();

            let snapshot = store.read_checkpoint().await.expect("read fork checkpoint");
            let mut candidate = snapshot.decode_object().expect("decode fork checkpoint");
            candidate.insert(
                ACTIVE_INVOCATIONS.into(),
                serde_json::json!({
                    "parent": {"stage": "build", "stage_type": "agent"}
                }),
            );
            let bytes = serde_json::to_vec(&candidate).expect("encode fork checkpoint");
            assert_eq!(
                store
                    .replace_checkpoint(
                        snapshot.version().clone(),
                        bytes.to_vec(),
                        &crate::executor::gremlin::checkpoint_summary(&candidate)
                    )
                    .await
                    .expect("seed fork checkpoint"),
                CheckpointWrite::Applied
            );

            let uri_a = Uri::new("artifact".into(), "a".into());
            let uri_b = Uri::new("artifact".into(), "b".into());
            super::publish_bytes(store.as_ref(), &uri_a, b"A")
                .await
                .unwrap();
            super::publish_bytes(store.as_ref(), &uri_b, b"B")
                .await
                .unwrap();

            let source = materialize_history(store.as_ref()).await.unwrap();
            let mut rewind = Map::new();
            rewind.insert("id".into(), Value::String(id.into()));
            rewind.insert(
                "cursor".into(),
                serde_json::json!({"name": target_stage, "type": "agent", "done": false}),
            );
            rewind.insert("status".into(), Value::Null);
            rewind.insert(
                ACTIVE_INVOCATIONS.into(),
                source
                    .get(ACTIVE_INVOCATIONS)
                    .filter(|invocations| !invocations.is_null())
                    .expect("source must contain preserved invocations")
                    .clone(),
            );

            let prepared = super::prepare_rewind_destination(&rewind, &keys).unwrap();
            (store, source, prepared)
        });

        prepared = [b" \n\t".as_slice(), &prepared, b"\r\n "].concat();

        rt.block_on(async {
            let forked = super::publish_rewind(
                store.as_ref(),
                &format!("{id}-0002"),
                &source,
                &keys,
                &prepared,
            )
            .await
            .unwrap();

            let child = forked
                .read_checkpoint()
                .await
                .expect("read published child checkpoint")
                .decode_object()
                .expect("decode published child checkpoint");
            assert_eq!(
                child.get("cursor"),
                Some(&serde_json::json!({"name": target_stage, "type": "agent", "done": false})),
                "{name}: cursor"
            );
            let parent = store
                .read_checkpoint()
                .await
                .expect("read original parent checkpoint")
                .decode_object()
                .expect("decode original parent checkpoint");
            assert!(
                child.get("status").is_none_or(Value::is_null),
                "{name}: status"
            );
            assert!(
                child.get(ACTIVE_INVOCATIONS).is_none_or(Value::is_null),
                "{name}: child invocations"
            );
            assert_eq!(
                parent
                    .get(ACTIVE_INVOCATIONS)
                    .is_some_and(|value| !value.is_null()),
                name == "preserved_keys",
                "{name}: parent invocations"
            );
            assert_eq!(
                ArtifactReader::new(forked.as_ref()).keys().await.unwrap(),
                vec!["artifact://a".to_string()],
                "{name}: keys"
            );
            assert_eq!(
                contracts::ArtifactRead::content(
                    &ArtifactReader::new(forked.as_ref()),
                    "artifact://a",
                    None
                )
                .await
                .unwrap(),
                "A",
                "{name}: content"
            );
            assert!(
                !ArtifactReader::new(forked.as_ref())
                    .contains("artifact://b")
                    .await
                    .unwrap(),
                "{name}: excluded key"
            );
            assert_eq!(
                selected_attempt(id)
                    .await
                    .read_checkpoint()
                    .await
                    .unwrap()
                    .bytes(),
                forked.read_checkpoint().await.unwrap().bytes()
            );

            let _ = sandbox;
        });
    });
}
