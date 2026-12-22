use super::*;
use crate::builders::composite::{ParallelBuilder, SequenceBuilder};
use crate::executor::gremlin::GremlinView;
use crate::executor::state::contracts::StateStore;
use crate::executor::state::progress::cursor_frame;
use crate::executor::state::AttemptPin;
use crate::executor::test_harness::{exec, GremlinBuilder};
use serde_json::json;

#[test]
fn rejects_ambiguous_or_malformed_seeds() {
    let valid = json!({"name":"branch", "type":"branch", "done":false,
        "rewind_seed":{"cursor":{"name":"branch", "type":"sequence", "done":false}, "keys":[]}});
    assert!(RewindSeed::parse(Some(&valid), "branch").unwrap().is_some());
    for field in ["cursor_run_id", "done", "rewind_seed"] {
        let mut invalid = valid.clone();
        invalid[field] = match field {
            "cursor_run_id" => json!("old.child"),
            "done" => json!(true),
            _ => json!({"cursor":null, "keys":[]}),
        };
        assert!(RewindSeed::parse(Some(&invalid), "branch").is_err());
    }
    let mut invalid = valid;
    invalid["rewind_seed"]["keys"] = json!(["a", "a"]);
    invalid["rewind_seed"]["source_snapshot"] = json!({
        "attempt": "/source/attempts/1",
        "history": [],
        "bindings": {"a": "/source/a", "b": "/source/b"},
    });
    assert!(RewindSeed::parse(Some(&invalid), "branch").is_err());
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
    parent.enter_cursor(&[], frame).unwrap();
    run_parallel(&stage, &mut parent, "", &[], None, None)
        .await
        .unwrap();
}

#[tokio::test]
async fn claimed_nonhistorical_rewind_retains_only_selected_binary_artifact() {
    let (_sandbox, parent) = GremlinBuilder::new([exec("target", "true")]).build();
    let child_id = format!("{}.new", parent.id);
    let registry = parent.runtime_config.registry.as_ref().unwrap();
    let claim = registry.claim_inactive_run(&child_id).await.unwrap();
    let mut child = parent
        .fork(
            &child_id,
            parent.id.as_str(),
            "group",
            "target",
            None,
            parent.definition.clone_box(),
            None,
        )
        .await
        .unwrap();
    let keep = "artifact://keep.bin";
    let drop = "artifact://drop.txt";
    let bytes = [0x00, 0xff, 0x80, 0x41, 0x0a];
    let source = tempfile::NamedTempFile::new().unwrap();
    std::fs::write(source.path(), bytes).unwrap();
    child
        .state
        .store_ref()
        .copy_into_registry(
            &crate::artifacts::uri::Uri::parse(keep).unwrap(),
            source.path(),
        )
        .await
        .unwrap();
    child
        .state
        .store_ref()
        .write_bound_bytes(
            &crate::artifacts::uri::Uri::parse(drop).unwrap(),
            b"unselected",
        )
        .await
        .unwrap();
    std::mem::drop(source);
    let mut definition = child.definition.clone_box();
    let stage = definition.next_stage().await.unwrap();
    let seeded_cursor = cursor_frame(&stage);
    let frame = json!({
        "name": "target", "type": "branch", "done": false,
        "rewind_seed": {
            "cursor": seeded_cursor,
            "keys": [keep],
        },
    });
    let seed = RewindSeed::parse(Some(&frame), "target").unwrap().unwrap();
    child
        .admit_fresh_child_claimed(&claim, "outer/group", Some(&seed))
        .unwrap();
    let child = child
        .prepare_rewind_child(seed, &claim)
        .await
        .unwrap_or_else(|(_, error)| panic!("{error}"));
    // The retained checkout has been dropped when preparation returns.
    assert_eq!(child.state.keys().await, vec![keep.to_owned()]);
    assert_eq!(
        child
            .state
            .store_ref()
            .read_bound_bytes(keep)
            .await
            .unwrap(),
        bytes
    );
    assert_eq!(child.state.read_field("cursor"), Some(seeded_cursor));
    std::mem::drop(claim);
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
            .store_ref()
            .write_bound_bytes(&crate::artifacts::uri::Uri::parse(key).unwrap(), b"source")
            .await
            .unwrap();
    }
    let inline = "artifact://inline.bin";
    let inline_bytes = [0x00, 0xff, 0x80, 0x41, 0x0a];
    let inline_store = crate::executor::state::directoryless_store();
    let inline_binding = inline_store
        .write_bound_bytes(
            &crate::artifacts::uri::Uri::parse(inline).unwrap(),
            &inline_bytes,
        )
        .await
        .unwrap();
    let before = source.state.state_tree();
    let source_dir = source.state.state_dir().to_owned();
    let child_id = format!("{}.new", parent.id);
    let registry = parent.runtime_config.registry.as_ref().unwrap();
    let claim = registry.claim_inactive_run(&child_id).await.unwrap();
    let mut child = parent
        .fork(
            &child_id,
            parent.id.as_str(),
            "group",
            "target",
            None,
            parent.definition.clone_box(),
            None,
        )
        .await
        .unwrap();
    let child_attempt = AttemptPin::select(&child_id);
    let mut definition = child.definition.clone_box();
    let stage = definition.next_stage().await.unwrap();
    let seeded_cursor = cursor_frame(&stage);
    let frame = json!({
        "name": "target", "type": "branch", "done": false,
        "rewind_seed": {
            "cursor": seeded_cursor,
            "keys": [keep, inline],
            "source_snapshot": {
                "attempt": source.state.state_dir(),
                "bindings": {
                    keep: source.state.data_uri(keep).await.unwrap(),
                    inline: inline_binding,
                },
                "history": [],
            },
        },
    });
    let seed = RewindSeed::parse(Some(&frame), "target").unwrap().unwrap();
    // An independent rewind publishes a newer attempt under the same ID after
    // planning. Dispatch must still use the original pinned bindings.
    let (prepared, payload) =
        crate::executor::gremlin::prepare_rewind_destination(&before, &before, None).unwrap();
    let newer = source
        .state
        .store_ref()
        .fork_to_stage_conditional(&before, &[], &prepared, payload.as_ref())
        .await
        .unwrap();
    newer
        .write_bound_bytes(
            &crate::artifacts::uri::Uri::parse(keep).unwrap(),
            b"new attempt",
        )
        .await
        .unwrap();
    let before_admission = child.state.store_ref().read_checkpoint().unwrap();
    let other_claim = registry
        .claim_inactive_run(&format!("{}.other", parent.id))
        .await
        .unwrap();
    assert!(child
        .admit_fresh_child_claimed(&other_claim, "outer/group", Some(&seed))
        .is_err());
    assert_eq!(
        child.state.store_ref().read_checkpoint().unwrap().bytes(),
        before_admission.bytes()
    );
    child
        .admit_fresh_child_claimed(&claim, "outer/group", Some(&seed))
        .unwrap();
    let admitted = child
        .state
        .store_ref()
        .read_checkpoint()
        .unwrap()
        .decode_object()
        .unwrap();
    let mut expected = before_admission.decode_object().unwrap();
    expected.insert("parallel_admitted".into(), json!(false));
    expected.insert("model_stage_prefix".into(), json!("outer/group"));
    assert_eq!(admitted, expected);
    let child = child
        .prepare_rewind_child(seed, &claim)
        .await
        .unwrap_or_else(|(_, error)| panic!("{error}"));
    assert_ne!(AttemptPin::select(&child_id), child_attempt);
    let mut child_keys = child.state.keys().await;
    child_keys.sort();
    assert_eq!(child_keys, vec![inline.to_owned(), keep.to_owned()]);
    assert_eq!(
        child
            .state
            .store_ref()
            .read_bound_bytes(inline)
            .await
            .unwrap(),
        inline_bytes
    );
    assert_eq!(child.state.content(keep, None).await.unwrap(), "source");
    assert_eq!(child.state.read_str("id"), child_id);
    assert_eq!(child.state.read_field("cursor"), Some(seeded_cursor));
    assert_eq!(source.state.state_tree(), before);
    assert_eq!(source.state.state_dir(), source_dir);
    let latest = GremlinView::from(source.id.as_str()).unwrap();
    assert_eq!(latest.content(keep, None).await.unwrap(), "new attempt");
    child
        .state
        .store_ref()
        .write_bound_bytes(
            &crate::artifacts::uri::Uri::parse(keep).unwrap(),
            b"changed",
        )
        .await
        .unwrap();
    let selected = GremlinView::from(&child_id).unwrap();
    assert_eq!(selected.content(keep, None).await.unwrap(), "changed");
    assert_eq!(source.state.content(keep, None).await.unwrap(), "source");
    assert_eq!(latest.content(keep, None).await.unwrap(), "new attempt");
    assert_eq!(source.state.state_tree(), before);
    std::mem::drop(claim);
}
