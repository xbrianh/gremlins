//! Resume real supervised programs, including descendant and queued branches.
use super::*;
use crate::builders::artifacts::output;
use crate::builders::composite::{ParallelBuilder, SequenceBuilder};
use crate::builders::exec::ExecBuilder;
use crate::definition::StageSpec;
use crate::executor::gremlin::GremlinView;
use crate::executor::supervisor::run_registry::StoppedRun;
use crate::executor::test_harness::{exec, GremlinBuilder};
use std::path::Path;
use std::time::Duration;

fn count(root: &Path, name: &str) -> usize {
    std::fs::read_to_string(root.join(name))
        .unwrap_or_default()
        .lines()
        .count()
}

fn counted(root: &Path, name: &str) -> StageSpec {
    exec(
        name,
        &format!("echo run >> '{}'", root.join(name).display()),
    )
}

async fn until<F: std::future::Future<Output = bool>>(mut predicate: impl FnMut() -> F) {
    tokio::time::timeout(Duration::from_secs(20), async {
        while !predicate().await {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("resume fixture did not reach durable barrier");
}

async fn regression(nested: bool) {
    let (sandbox, seed) = GremlinBuilder::new([]).random_id().build().await;
    let root = sandbox.path();
    let review = ExecBuilder::new("review")
        .cmd(format!(
            "echo run >> '{}'; printf approved > {{approval}}",
            root.join("review").display()
        ))
        .output("approval", output("artifact://{loop_iter}/approved.txt"))
        .build()
        .unwrap();
    let implementation = SequenceBuilder::new("implementation")
        .skip_if_exists("artifact://{loop_iter}/approved.txt")
        .stage(counted(root, "must_not_implement"))
        .build()
        .unwrap();
    let done = ExecBuilder::new("done")
        .cmd(format!(
            "echo run >> '{}'; printf stable-done > {{result}}",
            root.join("done").display()
        ))
        .output(
            "result",
            output("artifact://workspace{cwd}/{loop_iter}/done.txt"),
        )
        .build()
        .unwrap();
    let leaf = ExecBuilder::new("leaf")
        .interpolate("approval", "content(\"artifact://1~rounds~1/approved.txt\")?")
        .cmd(format!(
            "test {{approval}} = approved || exit 23; echo run >> '{0}/leaf'; if test $(wc -l < '{0}/leaf') -ge 2; then while test ! -f '{0}/release'; do sleep 0.02; done; fi; printf stable-leaf > {{result}}", root.display()))
        .output("result", output("artifact://workspace{cwd}/{loop_iter}/leaf.txt"))
        .build().unwrap();
    let pending = if nested {
        ParallelBuilder::new("inner")
            .stage(counted(root, "inner_done"))
            .stage(leaf)
            .build()
            .unwrap()
    } else {
        leaf
    };
    let slow = SequenceBuilder::new("slow")
        .stage(counted(root, "prefix"))
        .stage(pending)
        .stage(counted(root, "branch_tail"))
        .build()
        .unwrap();
    let mut fanout = ParallelBuilder::new("fanout").stage(done).stage(slow);
    if !nested {
        fanout = fanout.max_concurrent(1).stage(counted(root, "queued"));
    }
    let rounds = SequenceBuilder::new("rounds")
        .max_iterations(2)
        .stage(counted(root, "round_start"))
        .stage(review)
        .stage(implementation)
        .stage(fanout.build().unwrap())
        .stage(counted(root, "round_tail"))
        .build()
        .unwrap();
    let program = SequenceBuilder::new("outer")
        .stage(counted(root, "before"))
        .stage(rounds)
        .stage(counted(root, "parent_tail"))
        .build()
        .unwrap();
    let definition = GremlinBuilder::new([program, counted(root, "top_tail")]).into_definition();
    // Fork gives the parent the same durable definition/context snapshot as its children.
    let id = format!("{}.program", seed.id());
    let registry = seed.runtime_config.registry.clone().unwrap();
    let lock = registry.lock_inactive(&id).await.unwrap();
    let mut parent = seed
        .fork_with_context(
            &id,
            seed.id().as_str(),
            "fixture",
            "program",
            None,
            definition,
        )
        .await
        .unwrap();
    parent.cancel_token = Some(crate::clients::CancelToken::new());
    let (launched, stop) = registry.launch_child(Arc::new(lock), parent).await;
    let done_id = child_id(&id, "fanout", 2, "done");
    let slow_id = child_id(&id, "fanout", 2, "slow");
    until(|| async {
        assert_eq!(launched.current_status().status, "running");
        count(root, "leaf") == 2
            && match GremlinView::from(&done_id).await {
                Ok(view) => view.is_finished().await.unwrap(),
                Err(_) => false,
            }
            && (!nested
                || match GremlinView::from(&child_id(&slow_id, "inner", 1, "inner_done")).await {
                    Ok(view) => view.is_finished().await.unwrap(),
                    Err(_) => false,
                })
    })
    .await;
    stop.stop_and_reap().await;
    if nested {
        let leaf_id = child_id(&slow_id, "inner", 1, "leaf");
        if let Some(StoppedRun::Published { model } | StoppedRun::PublicationFailed { model, .. }) =
            registry.stop_run(&leaf_id).await
        {
            supervisor::lifecycle::reap_client_for(&leaf_id, &model);
        }
    }
    if let Some(StoppedRun::Published { model } | StoppedRun::PublicationFailed { model, .. }) =
        registry.stop_run(&slow_id).await
    {
        supervisor::lifecycle::reap_client_for(&slow_id, &model);
    }
    let (stopped, _payload) = tokio::time::timeout(Duration::from_secs(20), launched.wait())
        .await
        .expect("stopped parent did not complete")
        .unwrap();
    assert_eq!(stopped.status, "stopped");

    let slow_lock = registry.lock_inactive(&slow_id).await.unwrap();
    let lock = registry.lock_inactive(&id).await.unwrap();
    let mut reopened = Gremlin::open(&slow_id).await.unwrap();
    reopened.init_runtime(None).await.unwrap();
    assert_eq!(reopened.loop_iter, "1~rounds~2");
    drop(reopened);
    drop(slow_lock);
    if !nested {
        assert!(GremlinView::from(&child_id(&id, "fanout", 2, "queued"))
            .await
            .is_err());
    }
    for (name, expected) in [
        ("before", 1),
        ("round_start", 2),
        ("review", 2),
        ("done", 2),
        ("prefix", 2),
        ("leaf", 2),
        ("branch_tail", 1),
        ("round_tail", 1),
        ("parent_tail", 0),
        ("top_tail", 0),
        ("must_not_implement", 0),
    ] {
        assert_eq!(count(root, name), expected, "before resume: {name}");
    }
    let mut resumed = Gremlin::open(&id).await.unwrap();
    let artifact_key = async |ordinal: u64, name: &str| {
        let branch = if name == "done" { "done" } else { "slow" };
        let mut branch_id = child_id(&id, "fanout", ordinal, branch);
        if nested && name == "leaf" {
            branch_id = child_id(&branch_id, "inner", 1, "leaf");
        }
        let child = GremlinView::from(&branch_id).await.unwrap().status_view();
        format!(
            "artifact://workspace{}/1~rounds~{ordinal}/{name}.txt",
            child.workdir.display()
        )
    };
    let parent_view = GremlinView::from(&id).await.unwrap();
    for (name, expected) in [("done", "stable-done"), ("leaf", "stable-leaf")] {
        assert_eq!(
            parent_view
                .content(&artifact_key(1, name).await, None)
                .await
                .unwrap(),
            expected
        );
    }
    std::fs::write(root.join("release"), "go").unwrap();
    resumed.init_runtime(None).await.unwrap();
    resumed.admit_relaunch().await.unwrap();
    resumed.cancel_token = Some(crate::clients::CancelToken::new());
    resumed.runtime_config.registry = Some(registry.clone());
    let (launched, _) = registry.launch_child(Arc::new(lock), resumed).await;
    let (terminal, finished) = tokio::time::timeout(Duration::from_secs(20), launched.wait())
        .await
        .expect("resumed parent did not complete")
        .unwrap();
    assert_eq!(terminal.status, "done");
    assert!(finished.is_some(), "completed parent result");
    assert!(parent_view.is_finished().await.unwrap());
    assert_eq!(parent_view.exit_code().await.unwrap(), Some(0));
    for (name, expected) in [
        ("before", 1),
        ("round_start", 2),
        ("review", 2),
        ("done", 2),
        ("prefix", 2),
        ("leaf", 3),
        ("branch_tail", 2),
        ("round_tail", 2),
        ("parent_tail", 1),
        ("top_tail", 1),
        ("must_not_implement", 0),
    ] {
        assert_eq!(count(root, name), expected, "after resume: {name}");
    }
    if nested {
        assert_eq!(count(root, "inner_done"), 2);
    } else {
        assert_eq!(count(root, "queued"), 2);
    }
    for (key, expected) in [
        ("artifact://1~rounds~1/approved.txt", "approved"),
        ("artifact://1~rounds~2/approved.txt", "approved"),
    ] {
        assert_eq!(parent_view.content(key, None).await.unwrap(), expected);
    }
    for ordinal in [1, 2] {
        for (name, expected) in [("done", "stable-done"), ("leaf", "stable-leaf")] {
            assert_eq!(
                parent_view
                    .content(&artifact_key(ordinal, name).await, None)
                    .await
                    .unwrap(),
                expected
            );
        }
    }
}

#[tokio::test]
async fn round_two_nested_fanout_resumes_only_pending_leaf() {
    regression(true).await;
}

#[tokio::test]
async fn round_two_bounded_fanout_resumes_pending_and_unstarted_branches() {
    regression(false).await;
}
