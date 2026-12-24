use super::{
    materialize_history, prepare_rewind_destination, publication, publish_rewind, Gremlin,
};
use crate::executor::state::contracts::{CheckpointWrite, StateStore};
use crate::executor::state::{self, predecessor_contract_fixture as physical};
use serde_json::{Map, Value};

#[test]
fn rewind_publishes_a_private_child_with_its_definition_history() {
    crate::test_support::with_sandbox(None, |_| {
        tokio::runtime::Runtime::new().unwrap().block_on(async {
            let (store, evidence) = physical::rewind_source(|id| {
                serde_json::json!({"id": id, "attempt": 1})
                    .as_object()
                    .unwrap()
                    .clone()
            });
            publication::initialize(store.as_ref(), b"A").unwrap();
            let expected = materialize_history(store.as_ref());
            let mut child_fields = expected.clone();
            child_fields.insert("attempt".into(), Value::from(2));
            let (destination, companions) =
                prepare_rewind_destination(&expected, &child_fields, Some(b"B")).unwrap();
            evidence.remove_original_alias();
            let child = publish_rewind(store.as_ref(), &expected, &[], &destination, &companions)
                .await
                .unwrap();
            assert_eq!(materialize_history(store.as_ref()), expected);
            let child_state = materialize_history(child.as_ref());
            assert_eq!(child_state["attempt"], 2);
            assert_eq!(
                state::read_definition_archive(
                    child.as_ref(),
                    child_state["definition_revision"].as_str().unwrap(),
                )
                .unwrap(),
                b"B"
            );
            assert_eq!(state::snapshot_store_alias(child.as_ref()).unwrap(), b"B");
            evidence.assert_second_private();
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
                state::read_definition_archive(
                    child.as_ref(),
                    expected["definition_revision"].as_str().unwrap(),
                )
                .unwrap(),
                b"A"
            );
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
            let (store, memory, evidence) = physical::alias_only(&fields, b"uncommitted");
            let before = evidence.parent_entries();
            for filesystem in [false, true] {
                let selected: &dyn StateStore = if filesystem {
                    store.as_ref()
                } else {
                    memory.as_ref()
                };
                let expected = materialize_history(selected);
                let state_before = selected.read_checkpoint().unwrap().bytes().to_vec();
                let alias_before = state::snapshot_store_alias(selected).unwrap();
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
                            let error = publication::resume(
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
                        assert_eq!(state::snapshot_store_alias(selected).unwrap(), alias_before);
                        if filesystem {
                            assert_eq!(evidence.parent_entries(), before);
                            evidence.assert_disk_bytes(&state_before, &alias_before);
                        } else {
                            let fresh = evidence.fresh_memory();
                            assert_eq!(fresh.read_checkpoint().unwrap().bytes(), state_before);
                            assert_eq!(
                                state::snapshot_store_alias(fresh.as_ref()).unwrap(),
                                alias_before
                            );
                            let namespace =
                                Gremlin::acquire_namespace(fresh.as_ref()).await.unwrap();
                            assert_eq!(namespace.read_checkpoint().unwrap().bytes(), state_before);
                            drop(namespace);
                            let namespace =
                                Gremlin::acquire_namespace(memory.as_ref()).await.unwrap();
                            assert_eq!(namespace.read_checkpoint().unwrap().bytes(), state_before);
                            drop(namespace);
                        }
                    }
                }
            }
            evidence.remove_alias();
            publication::initialize(store.as_ref(), b"committed").unwrap();
            let committed = materialize_history(store.as_ref());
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
                    CheckpointWrite::Applied
                );
                let state_before = evidence.checkpoint_bytes();
                let prepared = prepare_rewind_destination(&invalid, &invalid, Some(b"replacement"));
                if invalid["definition_revision"].is_string() {
                    let (destination, companions) = prepared.unwrap();
                    assert!(publish_rewind(
                        store.as_ref(),
                        &invalid,
                        &[],
                        &destination,
                        &companions
                    )
                    .await
                    .is_err());
                } else {
                    assert_eq!(
                        prepared.unwrap_err(),
                        "invalid definition_revision: expected a string"
                    );
                }
                assert_eq!(evidence.parent_entries(), before);
                evidence.assert_disk_bytes(&state_before, b"committed");
            }
        });
    });
}
