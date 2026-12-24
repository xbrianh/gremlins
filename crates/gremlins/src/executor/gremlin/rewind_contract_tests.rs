use super::{prepare_rewind_destination, publish_rewind, read_planning_state, ArtifactReader};
use crate::executor::state::{
    self,
    contracts::{CheckpointWrite, StateStore},
};

#[test]
fn rewind_selects_bindings_from_protected_source_outputs() {
    crate::test_support::with_sandbox(None, |_| {
        tokio::runtime::Runtime::new().unwrap().block_on(async {
            {
                let id = "rewind-bindings";
                let initial = serde_json::json!({
                    "id": id, "progress_history_complete": true, "progress_history": []
                });
                let disk = state::create(id, initial.as_object().unwrap(), false).unwrap();
                let store: &dyn StateStore = disk.as_ref();
                for (key, binding) in [
                    ("override", "opaque:base-override"),
                    ("removed", "opaque:base-removed"),
                    ("ignored", "opaque:base-ignored"),
                    ("plain", "opaque:base-plain"),
                ] {
                    super::bind(store, key, binding).await.unwrap();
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
                assert_eq!(
                    store
                        .replace_checkpoint(before.version(), &serde_json::to_vec(&source).unwrap())
                        .unwrap(),
                    CheckpointWrite::Applied
                );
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
                );
            }
        });
    });
}

#[tokio::test]
async fn recorded_rewind_retains_registered_child_binding() {
    use crate::artifacts::uri::Uri;
    use crate::builders::composite::{ParallelBuilder, SequenceBuilder};
    use crate::executor::rewind::plan;
    use crate::executor::test_harness::exec;
    use serde_json::json;

    let id = format!(
        "rewind-registered-{}",
        crate::core::entropy::secure_token_hex(8).unwrap()
    );
    let (child, _registration) = state::registered_temporary_store(&id);
    let keep = "artifact://retained.bin";
    let binding = super::publish_bytes(
        child.as_ref(),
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
    let parent = state::temporary_store();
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
