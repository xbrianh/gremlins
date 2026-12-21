//! Resume real supervised programs, including descendant and queued branches.
use super::*;
use crate::builders::artifacts::output;
use crate::builders::composite::{ParallelBuilder, SequenceBuilder};
use crate::builders::exec::ExecBuilder;
use crate::definition::StageSpec;
use crate::executor::gremlin::GremlinView;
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

fn cursor(id: &str) -> Value {
    Gremlin::from(id)
        .unwrap()
        .state
        .read_field("cursor")
        .unwrap()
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
        .claim_child_preparation(parent.id.as_str())
        .await
        .unwrap();
    let launched = registry.launch_claimed_child(claim, parent).await.unwrap();
    until(|| {
        assert_eq!(launched.state_rx.borrow().status, "running");
        count(root, "leaf") == 2 && {
            let frame = cursor(&id);
            frame["child"]["child"]["branches"]["done"]["done"] == true
                && (!nested
                    || cursor(&format!("{id}.fanout.2.slow"))["child"]["branches"]["inner_done"]
                        ["done"]
                        == true)
        }
    })
    .await;
    registry.stop_and_reap(&id).await;
    if nested {
        registry
            .stop_and_reap(&format!("{id}.fanout.2.slow.inner.1.leaf"))
            .await;
    }
    registry.stop_and_reap(&format!("{id}.fanout.2.slow")).await;
    drop(launched);

    let before = cursor(&id);
    assert_eq!(before["child"]["iteration"], 2);
    let branches = &before["child"]["child"]["branches"];
    let slow_id = branches["slow"]["cursor_run_id"]
        .as_str()
        .unwrap()
        .to_owned();
    assert_eq!(slow_id, format!("{id}.fanout.2.slow"));
    assert_eq!(
        branches["done"]["cursor_run_id"],
        format!("{id}.fanout.2.done")
    );
    assert_eq!(cursor(&slow_id)["child_index"], 1);
    let mut reopened = Gremlin::from(&slow_id).unwrap();
    reopened.init_runtime(None).await.unwrap();
    assert_eq!(reopened.loop_iter, "1~rounds~2");
    if !nested {
        assert_eq!(branches["queued"]["done"], false);
        assert!(branches["queued"].get("cursor_run_id").is_none());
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
    let mut resumed = Gremlin::from(&id).unwrap();
    assert_eq!(resumed.state.read_field("cursor"), Some(before));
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
    let revision = |id: &str| {
        Gremlin::from(id)
            .unwrap()
            .state
            .read_str("definition_revision")
    };
    let completed_revision = revision(&completed_id);
    propagate_selection(&mut resumed, &selection).unwrap();
    resumed.init_runtime(None).await.unwrap();
    resumed.state.clear_finished().unwrap();
    resumed.cancel_token = Some(crate::clients::CancelToken::new());
    resumed.runtime_config.registry = Some(registry.clone());
    let claim = registry
        .claim_child_preparation(resumed.id.as_str())
        .await
        .unwrap();
    let finished = tokio::time::timeout(
        Duration::from_secs(20),
        registry
            .launch_claimed_child(claim, resumed)
            .await
            .unwrap()
            .gremlin_rx,
    )
    .await
    .unwrap()
    .unwrap();
    until(|| parent_view.exit_code() == Some(0)).await;
    assert_eq!(revision(&completed_id), completed_revision);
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
        let child = Gremlin::from(&format!("{id}.fanout.{ordinal}.slow")).unwrap();
        assert_eq!(
            child.state.read_str("parallel_loop_iter"),
            format!("1~rounds~{ordinal}")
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
    assert_eq!(finished.state.read_field("cursor").unwrap()["done"], true);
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
        .state
        .store_ref()
        .cursor_enter(&[], crate::executor::state::progress::cursor_frame(&stage))
        .unwrap();
    assert!(run_parallel(&stage, &mut parent, "", &[], None, None)
        .await
        .is_err());
    let branch = parent.state.read_field("cursor").unwrap()["branches"]["leaf"].clone();
    let child_id = branch["cursor_run_id"].as_str().unwrap();
    assert!(Gremlin::from(child_id)
        .unwrap()
        .state
        .read_field("cursor")
        .is_none());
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
        .state
        .store_ref()
        .cursor_enter(&[], crate::executor::state::progress::cursor_frame(&stage))
        .unwrap();
    assert!(run_parallel(&stage, &mut parent, "", &[], None, None)
        .await
        .is_err());
    let branch = parent.state.read_field("cursor").unwrap()["branches"]["branch"].clone();
    let child_id = branch["cursor_run_id"].as_str().unwrap();
    assert!(Gremlin::from(child_id)
        .unwrap()
        .state
        .read_field("cursor")
        .is_some());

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
    let mut resumed = Gremlin::from(&id).unwrap();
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
