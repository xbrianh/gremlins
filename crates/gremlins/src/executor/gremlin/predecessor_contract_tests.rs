use super::{materialize_history, prepare_rewind_destination, publication, publish_rewind};
use crate::executor::state;
use crate::executor::state::contracts::{CheckpointWrite, StateStore};
use serde_json::{Map, Value};

fn selected_checkpoint(id: &str) -> Vec<u8> {
    let selected = super::discovery::fixture_attempt_location(id)
        .into_store()
        .unwrap();
    selected.read_checkpoint().unwrap().bytes().to_vec()
}

#[test]
fn rewind_publishes_a_private_child_with_its_definition_history() {
    crate::test_support::with_sandbox(None, |_| {
        tokio::runtime::Runtime::new().unwrap().block_on(async {
            let id = "publication-rewind";
            let fields = serde_json::json!({"id": id, "attempt": 1});
            let store = state::create(id, fields.as_object().unwrap(), false).unwrap();
            publication::initialize(store.as_ref(), b"A").unwrap();
            let expected = materialize_history(store.as_ref());
            let mut child_fields = expected.clone();
            child_fields.insert("attempt".into(), Value::from(2));
            let (destination, companions) =
                prepare_rewind_destination(&expected, &child_fields, Some(b"B")).unwrap();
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
            assert_eq!(child.as_ref().read_blob("definition.json").unwrap(), b"B");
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
            let store = state::create("gr-uncommitted", &fields, false).unwrap();
            assert!(store
                .publish_blob_if_absent("definition.json", b"uncommitted")
                .unwrap());
            {
                let selected: &dyn StateStore = store.as_ref();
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
                        assert_eq!(selected.read_blob("definition.json").unwrap(), alias_before);
                        assert_eq!(selected_checkpoint("gr-uncommitted"), state_before);
                    }
                }
            }
            store.delete_blob("definition.json").unwrap();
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
                let state_before = store.read_checkpoint().unwrap().bytes().to_vec();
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
                assert_eq!(selected_checkpoint("gr-uncommitted"), state_before);
                assert_eq!(store.read_checkpoint().unwrap().bytes(), state_before);
                assert_eq!(
                    store.as_ref().read_blob("definition.json").unwrap(),
                    b"committed"
                );
            }
        });
    });
}
