//! Resume real supervised programs, including descendant and queued branches.
use super::*;
use crate::builders::artifacts::output;
use crate::builders::composite::{ParallelBuilder, SequenceBuilder};
use crate::builders::exec::ExecBuilder;
use crate::definition::StageSpec;
use crate::executor::gremlin::GremlinView;
use crate::executor::state::{
    assert_saved_child_index, assert_saved_cursor_presence, assert_saved_loop, committed_revision,
    inner_done_published, outer_done_published, stopped_parallel_frame,
};
use crate::executor::test_harness::{exec, GremlinBuilder};
use serde_json::Value;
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

async fn until(mut predicate: impl FnMut() -> bool) {
    tokio::time::timeout(Duration::from_secs(20), async {
        while !predicate() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("resume fixture did not reach durable barrier");
}

async fn regression(nested: bool) {
    let (sandbox, seed) = GremlinBuilder::new([]).random_id().build();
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
        .output("result", output("artifact://{cwd}/{loop_iter}/done.txt"))
        .build()
        .unwrap();
    let leaf = ExecBuilder::new("leaf")
        .interpolate("approval", "content(\"artifact://1~rounds~1/approved.txt\")?")
        .cmd(format!(
            "test {{approval}} = approved || exit 23; echo run >> '{0}/leaf'; if test $(wc -l < '{0}/leaf') -ge 2; then while test ! -f '{0}/release'; do sleep 0.02; done; fi; printf stable-leaf > {{result}}", root.display()))
        .output("result", output("artifact://{cwd}/{loop_iter}/leaf.txt"))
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
    let definition = GremlinBuilder::new([program, counted(root, "top_tail")])
        .at(seed.state.state_dir(), None, root.to_owned())
        .definition;
    // Fork gives the parent the same durable definition/context snapshot as its children.
    let id = format!("{}.program", seed.id);
    let mut parent = seed
        .fork(
            &id,
            seed.id.as_str(),
            "fixture",
            "program",
            None,
            definition,
            None,
        )
        .await
        .unwrap();
    parent.cancel_token = Some(crate::clients::CancelToken::new());
    let registry = seed.runtime_config.registry.clone().unwrap();
    let claim = registry
        .claim_inactive_run(parent.id.as_str())
        .await
        .unwrap();
    let launched = registry.launch_claimed_child(claim, parent).await.unwrap();
    until(|| {
        assert_eq!(launched.current_status().status, "running");
        count(root, "leaf") == 2
            && outer_done_published(&id)
            && (!nested || inner_done_published(&format!("{id}.fanout.2.slow")))
    })
    .await;
    registry.stop_and_reap(&id).await;
    if nested {
        registry
            .stop_and_reap(&format!("{id}.fanout.2.slow.inner.1.leaf"))
            .await;
    }
    registry.stop_and_reap(&format!("{id}.fanout.2.slow")).await;
    let (stopped, _payload) = tokio::time::timeout(Duration::from_secs(20), launched.wait())
        .await
        .expect("stopped parent did not complete");
    assert_eq!(stopped.status, "stopped");

    let before = stopped_parallel_frame(&id);
    let slow_id = before.assert_round_children(
        2,
        &format!("{id}.fanout.2.slow"),
        &format!("{id}.fanout.2.done"),
    );
    assert_saved_child_index(&slow_id, 1);
    let slow_claim = registry.claim_inactive_run(&slow_id).await.unwrap();
    let claim = registry.claim_inactive_run(&id).await.unwrap();
    let extra = Gremlin::open_claimed(&slow_claim).unwrap();
    match extra.recover_resume_claimed(&claim) {
        Ok(_) => panic!("recovery accepted another run's claim"),
        Err(error) => assert!(matches!(
            error.into_child_error(),
            RunError::Message(message) if message == format!(
                "resume recovery claim identity mismatch: worker {slow_id}, claim {id}"
            )
        )),
    }
    let mut reopened = Gremlin::open_claimed(&slow_claim).unwrap();
    reopened.init_runtime(None).await.unwrap();
    assert_eq!(reopened.loop_iter, "1~rounds~2");
    drop(reopened);
    drop(slow_claim);
    if !nested {
        before.assert_queued_unadmitted();
        assert!(GremlinView::from(&format!("{id}.fanout.2.queued")).is_err());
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
    let mut resumed = Gremlin::open_claimed(&claim).unwrap();
    before.assert_worker_cursor(&resumed.state);
    let artifact_key = |ordinal: usize, name: &str| {
        let branch = if name == "done" { "done" } else { "slow" };
        let mut child_id = format!("{id}.fanout.{ordinal}.{branch}");
        if nested && name == "leaf" {
            child_id.push_str(".inner.1.leaf");
        }
        let child = GremlinView::from(&child_id).unwrap().status_view();
        format!(
            "artifact://{}/1~rounds~{ordinal}/{name}.txt",
            child.workdir.display()
        )
    };
    let parent_view = GremlinView::from(&id).unwrap();
    for (name, expected) in [("done", "stable-done"), ("leaf", "stable-leaf")] {
        assert_eq!(
            parent_view
                .content(&artifact_key(1, name), None)
                .await
                .unwrap(),
            expected
        );
    }
    std::fs::write(root.join("release"), "go").unwrap();
    resumed.definition_path = Some(resumed.state.state_dir().join("definition.json"));
    let selection = crate::definition::ResolvedModelSelection {
        requested: "replacement".into(),
        default_model: "openai/true".into(),
        stage_models_exact: [(
            "outer/rounds/fanout/slow/inner/leaf".into(),
            "openai/parallel-resume-rejected".into(),
        )]
        .into(),
        stage_models_prefix: Default::default(),
        task_models: Some([("Scout".into(), "openai/parallel-resume-rejected".into())].into()),
    };
    let completed_id = format!("{id}.fanout.2.done");
    let completed_revision = committed_revision(&completed_id);
    let pinned = resumed.state.state_tree();
    let original = resumed.pinned_definition_bytes(&pinned).unwrap();
    let original_override = resumed.model_override.clone();
    let other_claim = registry.claim_inactive_run(&slow_id).await.unwrap();
    assert!(resumed
        .apply_selection_claimed(&other_claim, &selection)
        .is_err());
    assert_eq!(resumed.state.state_tree(), pinned);
    assert_eq!(resumed.model_override, original_override);
    drop(other_claim);
    resumed.apply_selection_claimed(&claim, &selection).unwrap();
    assert_eq!(resumed.pinned_definition_bytes(&pinned).unwrap(), original);
    let live =
        crate::executor::gremlin::definition_bytes_from_store(resumed.state.store_ref()).unwrap();
    assert_ne!(live, original);
    let committed: serde_json::Value = serde_json::from_slice(&live).unwrap();
    assert_eq!(
        committed["resolved_model_selection"],
        serde_json::json!(selection)
    );
    resumed.init_runtime(None).await.unwrap();
    resumed.admit_relaunch_claimed(&claim).unwrap();
    resumed.cancel_token = Some(crate::clients::CancelToken::new());
    resumed.runtime_config.registry = Some(registry.clone());
    let launched = registry.launch_claimed_child(claim, resumed).await.unwrap();
    let (terminal, finished) = tokio::time::timeout(Duration::from_secs(20), launched.wait())
        .await
        .expect("resumed parent did not complete");
    assert_eq!(terminal.status, "done");
    let finished = finished.expect("completed parent result");
    assert!(parent_view.is_finished());
    assert_eq!(parent_view.exit_code(), Some(0));
    assert_eq!(committed_revision(&completed_id), completed_revision);
    let descendant = if nested {
        format!("{slow_id}.inner.1.leaf")
    } else {
        format!("{id}.fanout.2.queued")
    };
    for run_id in [&slow_id, &descendant] {
        let child = GremlinView::from(run_id).unwrap();
        let snapshot: Value = serde_json::from_slice(&child.definition_bytes().unwrap()).unwrap();
        assert_eq!(
            snapshot["resolved_model_selection"],
            serde_json::json!(selection)
        );
    }
    assert_eq!(parent_view.exit_code(), Some(0));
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
    for ordinal in [1, 2] {
        assert_saved_loop(
            &format!("{id}.fanout.{ordinal}.slow"),
            &format!("1~rounds~{ordinal}"),
        );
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
                    .content(&artifact_key(ordinal, name), None)
                    .await
                    .unwrap(),
                expected
            );
        }
    }
    assert!(finished.terminal_cursor_done());
}

#[tokio::test]
async fn round_two_nested_fanout_resumes_only_pending_leaf() {
    regression(true).await;
}

#[tokio::test]
async fn round_two_bounded_fanout_resumes_pending_and_unstarted_branches() {
    regression(false).await;
}

#[tokio::test]
async fn admitted_child_retries_bootstrap_in_original_workspace() {
    let files = tempfile::tempdir().unwrap();
    let root = files.path();
    let group = ParallelBuilder::new("group")
        .stage(counted(root, "leaf"))
        .build()
        .unwrap();
    let (_sandbox, mut parent) = GremlinBuilder::new([group])
        .bootstrap(crate::schemas::bootstrap::Bootstrap {
            cmds: vec![format!(
                "echo run >> '{0}/bootstrap'; test -f '{0}/release'",
                root.display()
            )],
            ..Default::default()
        })
        .build();
    let stage = parent.definition.next_stage().await.unwrap();
    parent
        .enter_cursor(&[], crate::executor::state::progress::cursor_frame(&stage))
        .unwrap();
    assert!(run_parallel(&stage, &mut parent, "", &[], None, None)
        .await
        .is_err());
    let branch = parent.state.read_field("cursor").unwrap()["branches"]["leaf"].clone();
    let child_id = branch["cursor_run_id"].as_str().unwrap();
    assert_saved_cursor_presence(child_id, false);
    let attempt_dir = GremlinView::from(child_id)
        .unwrap()
        .status_view()
        .state_dir
        .display()
        .to_string();
    assert_eq!(count(root, "leaf"), 0);
    std::fs::write(root.join("release"), "go").unwrap();
    run_parallel(&stage, &mut parent, "", &[], None, None)
        .await
        .unwrap();
    assert_eq!(count(root, "bootstrap"), 2);
    assert_eq!(count(root, "leaf"), 1);
    assert_eq!(
        GremlinView::from(child_id)
            .unwrap()
            .status_view()
            .state_dir
            .display()
            .to_string(),
        attempt_dir
    );
}

#[tokio::test]
async fn resumed_parallel_child_keeps_the_resumes_settings() {
    use crate::builders::agent::AgentBuilder;
    use crate::config;

    let (sandbox, seed) = GremlinBuilder::new([]).random_id().build();
    let root = sandbox.path();
    let branch = SequenceBuilder::new("branch")
        .stage(exec(
            "gate",
            &format!("test -f '{}'", root.join("release").display()),
        ))
        .stage(
            AgentBuilder::new("review")
                .prompt("Review the change.")
                .build()
                .unwrap(),
        )
        .build()
        .unwrap();
    let group = ParallelBuilder::new("group").stage(branch).build().unwrap();
    let definition = GremlinBuilder::new([group])
        .model("openai/parallel-resume-rejected")
        .at(seed.state.state_dir(), None, root.to_owned())
        .definition;
    let id = format!("{}.program", seed.id);
    let mut parent = seed
        .fork(
            &id,
            seed.id.as_str(),
            "fixture",
            "program",
            None,
            definition,
            None,
        )
        .await
        .unwrap();
    let stage = parent.definition.next_stage().await.unwrap();
    parent
        .enter_cursor(&[], crate::executor::state::progress::cursor_frame(&stage))
        .unwrap();
    assert!(run_parallel(&stage, &mut parent, "", &[], None, None)
        .await
        .is_err());
    let branch = parent.state.read_field("cursor").unwrap()["branches"]["branch"].clone();
    let child_id = branch["cursor_run_id"].as_str().unwrap();
    assert_saved_cursor_presence(child_id, true);

    for (spec, succeeds) in [
        ("openai/parallel-resume-selected", true),
        ("openai/parallel-resume-rejected", false),
    ] {
        let model = crate::model_uri::ModelURI::parse(spec).unwrap();
        crate::clients::client::install_test_backend(
            &model.to_string(),
            std::sync::Arc::new(crate::test_support::ClosureBackend::new(spec, move |_| {
                if !succeeds {
                    return Err(crate::clients::error::ClientError::Runtime {
                        message: "rejected resume model".into(),
                    });
                }
                Ok(serde_json::from_value(serde_json::json!({})).unwrap())
            })),
        );
    }
    let settings_path = root.join("config/settings.yaml");
    std::fs::create_dir_all(settings_path.parent().unwrap()).unwrap();
    std::fs::write(
        &settings_path,
        "default-model-by-stage:\n  review: openai/parallel-resume-selected\n",
    )
    .unwrap();
    let resume_settings = config::init_global().unwrap();
    drop(parent);
    let registry = seed.runtime_config.registry.clone().unwrap();
    let claim = registry.claim_inactive_run(&id).await.unwrap();
    let mut resumed = Gremlin::open_claimed(&claim).unwrap();
    resumed.install_config(resume_settings);
    resumed.definition_path = Some(resumed.state.state_dir().join("definition.json"));
    resumed.init_runtime(None).await.unwrap();
    resumed.runtime_config.registry = seed.runtime_config.registry.clone();

    // A different handler replaces the daemon's settings before child restore.
    std::fs::write(
        &settings_path,
        "default-model-by-stage:\n  review: openai/parallel-resume-rejected\n",
    )
    .unwrap();
    config::init_global().unwrap();
    std::fs::write(root.join("release"), "go").unwrap();
    run_parallel(&stage, &mut resumed, "", &[], None, None)
        .await
        .unwrap();
    assert_eq!(GremlinView::from(child_id).unwrap().exit_code(), Some(0));
    config::clear_global();
}
