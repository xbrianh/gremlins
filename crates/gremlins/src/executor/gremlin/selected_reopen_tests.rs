//! Logical scenarios independently reopening selected disk successors.
use serde_json::{Map, Value};

use super::{discovery, materialize_history, ArtifactReader, ACTIVE_INVOCATIONS, FINISHED_SLOT};
use crate::artifacts::uri::Uri;
use crate::executor::state::contracts::{self, ArtifactRead, CheckpointWrite, StateStore};
use crate::executor::state::selected_reopen_fixture as physical;
use crate::executor::state::{self, read_definition_archive, set_resume_write_failure};
use crate::test_support::with_sandbox;

#[test]
fn failed_self_copy_preserves_source_through_state_store() {
    with_sandbox(None, |_| {
        tokio::runtime::Runtime::new().unwrap().block_on(async {
            let id = "gr-self-fork";
            let initial = [("id".into(), Value::String(id.into()))]
                .into_iter()
                .collect();
            let store: Box<dyn StateStore + Send + Sync> = state::persistent_fixture(id, &initial);
            super::publication::initialize(store.as_ref(), b"original definition").unwrap();
            let uri = Uri::new("artifact".into(), "kept".into());
            super::publish_bytes(store.as_ref(), &uri, b"preserved")
                .await
                .unwrap();
            let snapshot = store.read_checkpoint().expect("read terminal checkpoint");
            let mut candidate = snapshot
                .decode_object()
                .expect("decode terminal checkpoint");
            candidate.insert("status".into(), Value::from("done"));
            candidate.insert("exit_code".into(), Value::from(0));
            let bytes = serde_json::to_vec(&candidate).expect("encode terminal checkpoint");
            assert_eq!(
                store
                    .replace_checkpoint(snapshot.version(), &bytes)
                    .expect("seed terminal checkpoint"),
                CheckpointWrite::Applied
            );
            assert!(FINISHED_SLOT
                .publish_if_absent(store.as_ref(), b"")
                .unwrap());
            let before = materialize_history(store.as_ref());
            let blobs = physical::blob_image(store.as_ref());

            super::prepare_binding_namespace(store.as_ref(), id)
                .await
                .unwrap_err();
            assert_eq!(materialize_history(store.as_ref()), before);
            physical::assert_blob_image(store.as_ref(), &blobs);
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
            let reopened: Box<dyn StateStore + Send + Sync> =
                discovery::fixture_attempt_location(id)
                    .into_store()
                    .unwrap();
            assert_eq!(materialize_history(reopened.as_ref()), before);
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
    let cases = [
        ("preserved_keys", "gr-fork", "build", "review"),
        ("non_hyphenated_id", "mygremlin", "first", "second"),
    ];
    for (name, id, initial_stage, target_stage) in cases {
        with_sandbox(None, |sandbox| {
            let rt = tokio::runtime::Runtime::new().unwrap();
            let (store, creator, source, mut prepared, companions) = rt.block_on(async {
                let mut initial = Map::new();
                initial.insert("id".into(), Value::String(id.into()));
                initial.insert(
                    "cursor".into(),
                    serde_json::json!({"name": initial_stage, "type": "agent", "done": false}),
                );
                initial.insert("status".into(), Value::String("stopped".into()));
                let (store, creator) = physical::Creator::create(id, &initial);

                if name == "preserved_keys" {
                    let snapshot = store.read_checkpoint().expect("read fork checkpoint");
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
                            .replace_checkpoint(snapshot.version(), &bytes)
                            .expect("seed fork checkpoint"),
                        CheckpointWrite::Applied
                    );
                }

                let uri_a = Uri::new("artifact".into(), "a".into());
                let uri_b = Uri::new("artifact".into(), "b".into());
                super::publish_bytes(store.as_ref(), &uri_a, b"A")
                    .await
                    .unwrap();
                super::publish_bytes(store.as_ref(), &uri_b, b"B")
                    .await
                    .unwrap();

                let source = materialize_history(store.as_ref());
                let mut rewind = Map::new();
                rewind.insert("id".into(), Value::String(id.into()));
                rewind.insert(
                    "cursor".into(),
                    serde_json::json!({"name": target_stage, "type": "agent", "done": false}),
                );
                rewind.insert("status".into(), Value::Null);
                if name == "preserved_keys" {
                    rewind.insert(
                        ACTIVE_INVOCATIONS.into(),
                        source
                            .get(ACTIVE_INVOCATIONS)
                            .filter(|invocations| !invocations.is_null())
                            .expect("source must contain preserved invocations")
                            .clone(),
                    );
                }

                let (prepared, companions) =
                    super::prepare_rewind_destination(&source, &rewind, None).unwrap();
                (store, creator, source, prepared, companions)
            });

            if name == "preserved_keys" {
                prepared = [b" \n\t".as_slice(), &prepared, b"\r\n "].concat();
                let before = creator.siblings();
                let result = physical::fail_hidden_checkpoint_sync(&prepared, || {
                    rt.block_on(super::publish_rewind(
                        store.as_ref(),
                        &source,
                        &["artifact://a".to_string()],
                        &prepared,
                        &companions,
                    ))
                });
                let error = result.expect_err("hidden checkpoint sync must fail");
                assert!(error
                    .to_string()
                    .contains("injected hidden checkpoint directory sync failure"));
                let reopened = creator.selected_original(discovery::fixture_attempt_location(id));
                assert_eq!(materialize_history(reopened.as_ref()), source);
                creator.assert_siblings(&before);
            }

            rt.block_on(async {
                let forked = super::publish_rewind(
                    store.as_ref(),
                    &source,
                    &["artifact://a".to_string()],
                    &prepared,
                    &companions,
                )
                .await
                .unwrap();

                if name == "preserved_keys" {
                    assert_eq!(forked.read_checkpoint().unwrap().bytes(), prepared);
                }
                creator.assert_second_display(&forked.state_uri_display(), id);
                let child = forked
                    .read_checkpoint()
                    .expect("read published child checkpoint")
                    .decode_object()
                    .expect("decode published child checkpoint");
                assert_eq!(
                    child.get("cursor"),
                    Some(
                        &serde_json::json!({"name": target_stage, "type": "agent", "done": false})
                    ),
                    "{name}: cursor"
                );
                let parent = store
                    .read_checkpoint()
                    .expect("read original parent checkpoint")
                    .decode_object()
                    .expect("decode original parent checkpoint");
                assert!(
                    child.get("status").is_none_or(Value::is_null),
                    "{name}: status"
                );
                assert!(
                    child.get("parallel_attempts").is_none_or(Value::is_null),
                    "{name}: parallel attempts"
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
                    ArtifactReader::new(forked.as_ref()).keys().await,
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
                    ArtifactReader::new(forked.as_ref())
                        .data_uri("artifact://b")
                        .await
                        .is_err(),
                    "{name}: excluded key"
                );
                creator.assert_selected_second(discovery::fixture_attempt_location(id), id);

                let _ = sandbox;
            });
        });
    }
}

#[test]
fn successor_replaces_definition_without_changing_parent() {
    with_sandbox(None, |_| {
        tokio::runtime::Runtime::new().unwrap().block_on(async {
            let mut initial = Map::new();
            initial.insert("id".into(), Value::String("gr-definition".into()));
            let (store, creator) = physical::Creator::create("gr-definition", &initial);
            let original = b"{\"name\":\"parent\"}";
            let replacement = b"{\"name\":\"replacement\"}";
            let log_bytes = b"\0\xfflog\x80bytes";
            let usage_bytes = b"\xfeusage\0rows\n\x81";
            physical::seed_companions(store.as_ref(), log_bytes, usage_bytes);
            super::publication::initialize(store.as_ref(), original).unwrap();
            let uri = Uri::new("artifact".into(), "kept".into());
            super::publish_bytes(store.as_ref(), &uri, b"preserved")
                .await
                .unwrap();
            let source = materialize_history(store.as_ref());
            let rewind = source.clone();

            let (prepared, companions) =
                super::prepare_rewind_destination(&source, &rewind, Some(replacement)).unwrap();
            let forked = super::publish_rewind(
                store.as_ref(),
                &source,
                &["artifact://kept".to_string()],
                &prepared,
                &companions,
            )
            .await
            .unwrap();
            let bytes = state::snapshot_store_alias(forked.as_ref()).unwrap();
            assert_eq!(bytes, replacement);
            physical::assert_companions(forked.as_ref(), log_bytes, usage_bytes);
            let replaced = materialize_history(forked.as_ref());
            assert_eq!(
                read_definition_archive(
                    forked.as_ref(),
                    replaced["definition_revision"].as_str().unwrap(),
                )
                .unwrap(),
                replacement
            );
            let history = replaced["definition_history"].as_array().unwrap();
            let source_history = source["definition_history"].as_array().unwrap();
            assert_eq!(history.len(), source_history.len() + 1);
            assert_eq!(&history[..source_history.len()], source_history.as_slice());
            assert_eq!(
                history.last().unwrap()["predecessor"],
                source["definition_revision"]
            );
            assert_eq!(
                history.last().unwrap()["id"],
                replaced["definition_revision"]
            );
            creator.assert_alias(original);
            assert_eq!(
                contracts::ArtifactRead::content(
                    &ArtifactReader::new(forked.as_ref()),
                    "artifact://kept",
                    None
                )
                .await
                .unwrap(),
                "preserved"
            );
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
            creator.assert_raw_checkpoint(&source);

            let successor_source = materialize_history(forked.as_ref());
            let rewind = successor_source.clone();
            let (prepared, companions) =
                super::prepare_rewind_destination(&successor_source, &rewind, None).unwrap();
            let copied = super::publish_rewind(
                forked.as_ref(),
                &successor_source,
                &[],
                &prepared,
                &companions,
            )
            .await
            .unwrap();
            let bytes = state::snapshot_store_alias(copied.as_ref()).unwrap();
            assert_eq!(bytes, replacement);
            physical::assert_companions(copied.as_ref(), log_bytes, usage_bytes);
            let inherited = materialize_history(copied.as_ref());
            assert_eq!(
                inherited["definition_revision"],
                replaced["definition_revision"]
            );
            assert_eq!(
                inherited["definition_history"],
                replaced["definition_history"]
            );
            assert_eq!(
                read_definition_archive(
                    copied.as_ref(),
                    inherited["definition_revision"].as_str().unwrap(),
                )
                .unwrap(),
                replacement
            );
        });
    });
}

#[test]
fn successor_discovery_ignores_populated_staging_metadata() {
    with_sandbox(None, |_| {
        let id = "-demo";
        let mut initial = Map::new();
        initial.insert("id".into(), Value::String(id.into()));
        let mut source = initial.clone();
        source.insert("progress_history_complete".into(), Value::Bool(true));
        source.insert("progress_history".into(), serde_json::json!([]));
        let (store, creator) = physical::Creator::create(id, &source);
        let _staging = creator.staging(&serde_json::to_vec(&initial).unwrap());
        let selected = discovery::catalogue();
        assert_eq!(selected.len(), 1);
        assert_eq!(selected[0].id, id);
        assert_eq!(selected[0].snapshot, materialize_history(store.as_ref()));
        creator.assert_selected_original(discovery::fixture_attempt_location(id));
    });
}

#[test]
fn successor_definition_write_failure_preserves_loadable_parent() {
    with_sandbox(None, |_| {
        tokio::runtime::Runtime::new().unwrap().block_on(async {
            let id = "gr-definition-failure";
            let mut initial = Map::new();
            initial.insert("id".into(), Value::String(id.into()));
            initial.insert("stage".into(), Value::String("build".into()));
            initial.insert("status".into(), Value::String("stopped".into()));
            let (store, creator) = physical::Creator::create(id, &initial);
            let original = b"{\"name\":\"parent\"}";
            super::publication::initialize(store.as_ref(), original).unwrap();
            let uri = Uri::new("artifact".into(), "kept".into());
            super::publish_bytes(store.as_ref(), &uri, b"preserved")
                .await
                .unwrap();
            let source = materialize_history(store.as_ref());
            let bytes_before = creator.checkpoint_and_registry();
            let before = creator.siblings();
            let mut rewind = source.clone();
            rewind.insert("stage".into(), Value::String("review".into()));
            for fault in ["fork-definition", "alias"] {
                let (prepared, companions) =
                    super::prepare_rewind_destination(&source, &rewind, Some(b"replacement"))
                        .unwrap();
                set_resume_write_failure(Some(fault));
                let result = super::publish_rewind(
                    store.as_ref(),
                    &source,
                    &["artifact://kept".to_string()],
                    &prepared,
                    &companions,
                )
                .await;
                set_resume_write_failure(None);
                assert!(
                    result
                        .unwrap_err()
                        .to_string()
                        .contains(&format!("injected resume {fault} write failure")),
                    "{fault}"
                );
                creator.assert_second_absent(id);
                creator.assert_siblings(&before);
                let selected = discovery::catalogue();
                assert_eq!(selected.len(), 1);
                assert_eq!(selected[0].id, id);
                assert_eq!(selected[0].snapshot, source);
                let (reopened, selected) = creator.selected_preserved(
                    discovery::fixture_attempt_location(id),
                    &bytes_before,
                    original,
                );
                assert_eq!(
                    read_definition_archive(
                        reopened.as_ref(),
                        source["definition_revision"].as_str().unwrap(),
                    )
                    .unwrap(),
                    original
                );
                selected.assert_raw_checkpoint(&source);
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
            }
        });
    });
}

#[test]
fn successor_failure_leaves_no_visible_attempt_or_temporary_directory() {
    with_sandbox(None, |_| {
        tokio::runtime::Runtime::new().unwrap().block_on(async {
            let mut initial = Map::new();
            initial.insert("id".into(), Value::String("gr-failure".into()));
            let (store, creator) = physical::Creator::create("gr-failure", &initial);
            let source = materialize_history(store.as_ref());
            let rewind = source.clone();
            creator.obstruct_log();
            let before = creator.siblings();
            let (prepared, companions) =
                super::prepare_rewind_destination(&source, &rewind, Some(b"replacement")).unwrap();
            assert!(
                super::publish_rewind(store.as_ref(), &source, &[], &prepared, &companions)
                    .await
                    .is_err()
            );
            creator.assert_second_absent("gr-failure");
            creator.assert_siblings(&before);
            creator.assert_alias_absent();
            creator.assert_selected_original(discovery::fixture_attempt_location("gr-failure"));
        });
    });
}

#[test]
fn successor_rejects_exhausted_attempts_without_changing_parent() {
    with_sandbox(None, |_| {
        tokio::runtime::Runtime::new().unwrap().block_on(async {
            let id = "gr-exhausted";
            let mut initial = Map::new();
            initial.insert("id".into(), Value::String(id.into()));
            initial.insert("stage".into(), Value::String("build".into()));
            let (store, creator) =
                physical::Creator::exhausted(id, &serde_json::to_vec(&initial).unwrap());
            super::publication::initialize(store.as_ref(), b"original").unwrap();
            let uri = Uri::new("artifact".into(), "kept".into());
            super::publish_bytes(store.as_ref(), &uri, b"preserved")
                .await
                .unwrap();
            let bytes_before = creator.checkpoint_and_registry();
            let before = creator.siblings();
            let source = materialize_history(store.as_ref());
            let mut rewind = source.clone();
            rewind.insert("stage".into(), Value::String("review".into()));
            let keys = ["artifact://kept".to_string()];

            let cases = [
                ("inherited", None),
                ("replacement", Some(b"replacement".as_slice())),
            ];
            for (name, definition) in cases {
                let (prepared, companions) =
                    super::prepare_rewind_destination(&source, &rewind, definition).unwrap();
                let result =
                    super::publish_rewind(store.as_ref(), &source, &keys, &prepared, &companions)
                        .await;
                let error = result.unwrap_err();
                let error = error.downcast_ref::<std::io::Error>().unwrap();
                assert_eq!(error.kind(), std::io::ErrorKind::InvalidInput, "{name}");
                assert!(error.to_string().contains("exhausted at 9999"), "{name}");
                creator.assert_exhausted_successor_absent(id);
                creator.assert_siblings(&before);
                creator.assert_checkpoint_and_registry(&bytes_before);
                creator.assert_alias(b"original");
                assert_eq!(
                    contracts::ArtifactRead::content(
                        &ArtifactReader::new(store.as_ref()),
                        "artifact://kept",
                        None
                    )
                    .await
                    .unwrap(),
                    "preserved",
                    "{name}"
                );
                creator.assert_selected_original(discovery::fixture_attempt_location(id));
            }
        });
    });
}
