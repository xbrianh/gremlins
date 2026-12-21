use super::*;
use crate::builders::composite::{ParallelBuilder, SequenceBuilder};
use crate::executor::gremlin::GremlinView;
use crate::executor::state::progress::cursor_frame;
use crate::executor::test_harness::{exec, GremlinBuilder};
use serde_json::json;

#[test]
fn rejects_ambiguous_or_malformed_seeds() {
    let valid = json!({"name":"branch", "type":"branch", "done":false,
        "rewind_seed":{"cursor":{"name":"branch", "type":"sequence", "done":false}, "keys":[]}});
    assert!(rewind_seed(Some(&valid), "branch").unwrap().is_some());
    for field in ["cursor_run_id", "done", "rewind_seed"] {
        let mut invalid = valid.clone();
        invalid[field] = match field {
            "cursor_run_id" => json!("old.child"),
            "done" => json!(true),
            _ => json!({"cursor":null, "keys":[]}),
        };
        assert!(rewind_seed(Some(&invalid), "branch").is_err());
    }
}

#[tokio::test]
async fn nested_seeds_skip_prefixes_and_done_branches_but_rerun_fresh_siblings() {
    let leaf = SequenceBuilder::new("leaf")
        .stage(exec("prefix", "exit 91"))
        .stage(exec("target", "true"))
        .build()
        .unwrap();
    let inner = ParallelBuilder::new("inner")
        .stage(leaf)
        .stage(exec("already_done", "exit 92"))
        .stage(exec("fresh", "true"))
        .build()
        .unwrap();
    let branch = SequenceBuilder::new("branch").stage(inner).build().unwrap();
    let program = ParallelBuilder::new("outer").stage(branch).build().unwrap();
    let (_sandbox, mut parent) = GremlinBuilder::new([program]).build();
    let stage = parent.definition.next_stage().await.unwrap();
    let mut frame = cursor_frame(&stage);
    frame["branches"] = json!({"branch":{"name":"branch", "type":"branch", "done":false,
    "rewind_seed":{"keys":[], "cursor":{
        "name":"branch", "type":"sequence", "done":false, "child_index":0, "iteration":1,
        "child": {"name":"inner", "type":"parallel", "done":false,
        "branches":{
            "already_done":{"name":"already_done", "type":"branch", "done":true},
            "leaf":{"name":"leaf", "type":"branch", "done":false,
                "rewind_seed":{"keys":[], "cursor":{
                    "name":"leaf", "type":"sequence", "done":false,
                    "child_index":1, "iteration":1
                }}}
        }
    }}}}});
    parent.state.store_ref().cursor_enter(&[], frame).unwrap();
    run_parallel(&stage, &mut parent, "", &[], None, None)
        .await
        .unwrap();
}

#[tokio::test]
async fn retains_only_selected_source_artifacts_without_mutating_source() {
    let (_sandbox, parent) = GremlinBuilder::new([exec("target", "true")]).build();
    let source = parent
        .fork(
            &format!("{}.old", parent.id),
            parent.id.as_str(),
            "group",
            "target",
            None,
            parent.definition.clone_box(),
            None,
        )
        .await
        .unwrap();
    let keep = "artifact://keep.txt";
    let drop = "artifact://drop.txt";
    for key in [keep, drop] {
        source
            .state
            .write_into_registry(&crate::artifacts::uri::Uri::parse(key).unwrap(), "source")
            .await
            .unwrap();
    }
    let before = source.state.state_tree();
    let source_dir = source.state.state_dir().to_owned();
    let mut child = parent
        .fork(
            &format!("{}.new", parent.id),
            parent.id.as_str(),
            "group",
            "target",
            None,
            parent.definition.clone_box(),
            None,
        )
        .await
        .unwrap();
    let child_id = child.id.to_string();
    let mut definition = child.definition.clone_box();
    let stage = definition.next_stage().await.unwrap();
    let seeded_cursor = cursor_frame(&stage);
    let seed = RewindSeed {
        cursor: seeded_cursor.clone(),
        keys: vec![keep.into()],
        source_snapshot: Some(RewindSource {
            attempt: source.state.state_dir(),
            bindings: [(keep.to_owned(), source.state.data_uri(keep).await.unwrap())].into(),
            history: json!([]),
        }),
    };
    // An independent rewind publishes a newer attempt under the same ID after
    // planning. Dispatch must still use the original pinned bindings.
    let newer = source
        .state
        .store_ref()
        .fork_to_stage_conditional(&before, &[], &before, None)
        .await
        .unwrap();
    newer
        .write_into_registry(
            &crate::artifacts::uri::Uri::parse(keep).unwrap(),
            "new attempt",
        )
        .await
        .unwrap();
    seed_rewind_child(&mut child, seed).await.unwrap();
    assert_eq!(child.state.keys().await, vec![keep.to_owned()]);
    assert_eq!(child.state.content(keep, None).await.unwrap(), "source");
    assert_eq!(child.state.read_str("id"), child_id);
    assert_eq!(child.state.read_field("cursor"), Some(seeded_cursor));
    assert_eq!(source.state.state_tree(), before);
    assert_eq!(source.state.state_dir(), source_dir);
    let latest = GremlinView::from(source.id.as_str()).unwrap();
    assert_eq!(latest.content(keep, None).await.unwrap(), "new attempt");
    child
        .state
        .write_into_registry(&crate::artifacts::uri::Uri::parse(keep).unwrap(), "changed")
        .await
        .unwrap();
    assert_eq!(source.state.content(keep, None).await.unwrap(), "source");
}
