use super::ArtifactReader;
use crate::executor::state;

#[tokio::test]
async fn recorded_rewind_retains_published_child_artifact() {
    use crate::builders::composite::{ParallelBuilder, SequenceBuilder};
    use crate::executor::rewind::plan;
    use crate::executor::state::Uri;
    use crate::executor::test_harness::exec;
    use serde_json::json;

    let _sandbox = crate::test_support::Sandbox::new();
    let id = format!(
        "rewind-registered-{}",
        crate::core::entropy::secure_token_hex(8).unwrap()
    );
    let child = crate::executor::gremlin::persistent_fixture(&id, &serde_json::Map::new()).await;
    let keep = "artifact://retained.bin";
    super::publish_bytes(
        child.as_ref(),
        &Uri::parse(keep).unwrap(),
        b"\0\xff\x80saved",
    )
    .await
    .unwrap();
    let predecessor = child.read_checkpoint().await.unwrap();
    let prefix = json!({"name":"branch", "type":"sequence", "done":false,
        "iteration":1, "child_index":0,
        "child":{"name":"prefix", "type":"exec", "done":true}});
    let history = json!([{"cursor":prefix, "outputs":[keep]}]);
    let snapshot = json!({
        "id":id, "artifacts":[keep],
        "cursor":{"name":"branch", "type":"sequence", "done":true,
            "iteration":1, "child_index":1},
        "progress_history_complete":true, "progress_history":history
    });
    assert_eq!(
        child
            .replace_checkpoint(
                predecessor.version().clone(),
                serde_json::to_vec(snapshot.as_object().unwrap())
                    .unwrap()
                    .to_vec()
            )
            .await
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
            "source":id, "history":history
        })
    );
}
