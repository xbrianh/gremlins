use super::*;
use crate::builders::composite::{ParallelBuilder, SequenceBuilder};
use crate::executor::gremlin::cursor_frame;
use crate::executor::gremlin::GremlinView;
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
    let child_id = format!("{}.new", parent.id());
    let registry = parent.runtime_config.registry.as_ref().unwrap();
    let claim = registry.claim_inactive_run(&child_id).await.unwrap();
    let mut child = parent
        .fork_with_context(
            &claim,
            parent.id().as_str(),
            "group",
            "target",
            None,
            parent.definition.clone_box(),
            None,
            parent.enclosing_task_models.as_ref(),
        )
        .await
        .unwrap();
    let keep = "artifact://keep.bin";
    child.arrange_nonhistorical_binary_rewind().await;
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
    child.assert_registered_inputs(&[keep]).await;
    child.assert_rewind_binary_checkout_retained().await;
    assert_eq!(child.saved_cursor().unwrap(), seeded_cursor);
    drop(child);
    std::mem::drop(claim);
}

#[tokio::test]
async fn retains_only_selected_source_artifacts_without_mutating_source() {
    let (_sandbox, parent) = GremlinBuilder::new([exec("target", "true")]).build();
    let registry = parent.runtime_config.registry.as_ref().unwrap();
    let source_claim = registry
        .claim_inactive_run(&format!("{}.old", parent.id()))
        .await
        .unwrap();
    let source = parent
        .fork_with_context(
            &source_claim,
            parent.id().as_str(),
            "group",
            "target",
            None,
            parent.definition.clone_box(),
            None,
            parent.enclosing_task_models.as_ref(),
        )
        .await
        .unwrap();
    let keep = "artifact://keep.txt";
    let keep_binding = source.arrange_selected_rewind_source().await;
    let inline = "artifact://inline.bin";
    let inline_bytes = [0x00, 0xff, 0x80, 0x41, 0x0a];
    let inline_store = crate::executor::state::directoryless_store();
    let inline_binding = crate::executor::gremlin::publish_bytes(
        &inline_store,
        &crate::artifacts::uri::Uri::parse(inline).unwrap(),
        &inline_bytes,
    )
    .await
    .unwrap();
    let competing_rewind = source.competing_rewind(keep);
    let child_id = format!("{}.new", parent.id());
    let claim = registry.claim_inactive_run(&child_id).await.unwrap();
    let mut child = parent
        .fork_with_context(
            &claim,
            parent.id().as_str(),
            "group",
            "target",
            None,
            parent.definition.clone_box(),
            None,
            parent.enclosing_task_models.as_ref(),
        )
        .await
        .unwrap();
    let child_attempt = AttemptPin::select(&child_id);
    let mut definition = child.definition.clone_box();
    let stage = definition.next_stage().await.unwrap();
    let seeded_cursor = cursor_frame(&stage);
    source.assert_artifact_binding(keep, &keep_binding).await;
    let frame = json!({
        "name": "target", "type": "branch", "done": false,
        "rewind_seed": {
            "cursor": seeded_cursor,
            "keys": [keep, inline],
            "source_snapshot": {
                "bindings": {
                    keep: keep_binding,
                    inline: inline_binding,
                },
                "history": [],
            },
        },
    });
    let seed = RewindSeed::parse(Some(&frame), "target").unwrap().unwrap();
    // An independent rewind publishes a newer attempt under the same ID after
    // planning. Dispatch must still use the original pinned bindings.
    let assert_source_unchanged = competing_rewind.await;
    let (assert_rejected, assert_admitted) = child.assert_rewind_admission_checkpoint();
    let other_claim = registry
        .claim_inactive_run(&format!("{}.other", parent.id()))
        .await
        .unwrap();
    assert!(child
        .admit_fresh_child_claimed(&other_claim, "outer/group", Some(&seed))
        .is_err());
    assert_rejected(&child);
    child
        .admit_fresh_child_claimed(&claim, "outer/group", Some(&seed))
        .unwrap();
    assert_admitted(&child);
    let child = child
        .prepare_rewind_child(seed, &claim)
        .await
        .unwrap_or_else(|(_, error)| panic!("{error}"));
    assert_ne!(AttemptPin::select(&child_id), child_attempt);
    child.assert_registered_inputs(&[inline, keep]).await;
    child
        .assert_rewind_inline_successor_retained(&child_id)
        .await;
    child.assert_artifact_text(keep, "source").await;
    assert_eq!(child.saved_cursor().unwrap(), seeded_cursor);
    assert_source_unchanged(&source);
    let latest = GremlinView::from(source.id().as_str()).unwrap();
    assert_eq!(latest.content(keep, None).await.unwrap(), "new attempt");
    child.mutate_selected_rewind_child().await;
    let selected = GremlinView::from(&child_id).unwrap();
    assert_eq!(selected.content(keep, None).await.unwrap(), "changed");
    source.assert_artifact_text(keep, "source").await;
    assert_eq!(latest.content(keep, None).await.unwrap(), "new attempt");
    assert_source_unchanged(&source);
    drop(child);
    std::mem::drop(claim);
    drop(source);
    drop(source_claim);
}

#[tokio::test]
async fn cancelled_preparation_excludes_child_until_physical_copy_finishes() {
    use crate::executor::state::PreparationCopyBarrier;
    use std::time::Duration;

    for retained in [false, true] {
        let branch_name = if retained { "rewind" } else { "staging" };
        let program = ParallelBuilder::new("group")
            .stage(exec(branch_name, "exit 93"))
            .build()
            .unwrap();
        let (_sandbox, mut parent) = GremlinBuilder::new([program]).random_id().build();
        parent.arrange_nonhistorical_binary_rewind().await;
        let stage = parent.definition.next_stage().await.unwrap();
        let ExecutorStage::Parallel { children, .. } = &stage else {
            unreachable!()
        };
        parent.enter_cursor(&[], cursor_frame(&stage)).unwrap();
        let seed = if retained {
            let mut definition = children[0].clone_box();
            let target = definition.next_stage().await.unwrap();
            let frame = json!({
                "name": branch_name, "type": "branch", "done": false,
                "rewind_seed": {
                    "cursor": cursor_frame(&target),
                    "keys": ["artifact://keep.bin"],
                },
            });
            RewindSeed::parse(Some(&frame), branch_name).unwrap()
        } else {
            None
        };
        let registry = parent.runtime_config.registry.clone().unwrap();
        let id = child_id(parent.id().as_str(), "group", 1, branch_name);
        let other_id = format!("{}.unrelated", parent.id());
        let barrier = if retained {
            PreparationCopyBarrier::arm_retained_copy(&id)
        } else {
            PreparationCopyBarrier::arm_staging(&id)
        };
        let group = ParallelGroup {
            name: "group",
            cursor_path: &[],
            usage_scope: "group",
            model: None,
            task_models: None,
            fork: None,
            registry: registry.clone(),
        };
        let pending =
            std::collections::VecDeque::from([(children[0].as_ref(), Either::Left(seed))]);
        let mut scheduler = Box::pin(group.schedule_pending(&mut parent, pending, 1, 1, true));
        tokio::time::timeout(Duration::from_secs(10), async {
            tokio::select! {
                biased;
                _ = barrier.entered() => {},
                result = &mut scheduler => panic!("scheduler finished before the physical copy barrier: {}", result.err().map(|e| e.to_string()).unwrap_or_default()),
            }
        })
        .await
        .expect("preparation reached physical copy");
        // Drop the owning future, not just a pinned reference or cancellation token.
        drop(scheduler);
        let mut waiting = Box::pin(registry.claim_inactive_run(&id));
        assert!(futures::poll!(&mut waiting).is_pending());
        let unrelated = tokio::time::timeout(
            Duration::from_secs(10),
            registry.claim_inactive_run(&other_id),
        )
        .await
        .expect("unrelated ID is not excluded")
        .unwrap();
        assert!(!registry.contains_run(&id).await);
        barrier.release();
        let reclaimed = tokio::time::timeout(Duration::from_secs(10), &mut waiting)
            .await
            .expect("physical copy releases the original waiting claimant")
            .expect("cancelled preparation never launches the child");
        barrier.assert_binary_copy_completed();
        assert!(!registry.contains_run(&id).await);
        drop(reclaimed);
        drop(unrelated);
    }
}
