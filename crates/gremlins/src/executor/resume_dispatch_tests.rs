//! Ordinary dispatch resumes durable structural positions, not whole composites.
use super::{
    gremlin::Gremlin,
    run::{run_stage, validate_resume_cursor},
    state::progress::cursor_frame,
    test_harness::{exec, GremlinBuilder},
};
use crate::{
    builders::{
        artifacts::{content, output},
        composite::SequenceBuilder,
        exec::ExecBuilder,
    },
    clients::CancelToken,
    definition::{ExecutorStage, GremlinDefinition, StageSpec},
};
use serde_json::{json, Value};
use std::{path::Path, time::Duration};

fn snapshot(dir: &Path) -> Value {
    serde_json::from_slice(&std::fs::read(dir.join("state.json")).unwrap()).unwrap()
}

async fn next(gremlin: &mut Gremlin) -> ExecutorStage {
    gremlin.definition.next_stage().await.unwrap()
}

fn reopen(gremlin: &Gremlin, stages: Vec<StageSpec>, root: &Path) -> Gremlin {
    let mut resumed =
        GremlinBuilder::new(stages).at(gremlin.state.state_dir(), None, root.to_path_buf());
    resumed.resume_cursor = snapshot(&resumed.state.state_dir()).get("cursor").cloned();
    resumed
}

fn count(root: &Path, name: &str) -> usize {
    std::fs::read_to_string(root.join(name))
        .unwrap_or_default()
        .lines()
        .count()
}

fn counted(root: &Path, name: &str) -> StageSpec {
    exec(name, &format!("echo run >> {}", root.join(name).display()))
}

async fn interrupt(stage: &ExecutorStage, gremlin: &mut Gremlin, root: &Path, target: usize) {
    let token = CancelToken::new();
    gremlin.cancel_token = Some(token.clone());
    let execution = run_stage(stage, gremlin);
    tokio::pin!(execution);
    tokio::select! {
        result = &mut execution => panic!("completed before interruption: {result:?}"),
        () = async {
            tokio::time::timeout(Duration::from_secs(15), async {
                while count(root, "leaf") < target {
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            }).await.expect("leaf must reach barrier");
        } => {}
    }
    std::fs::write(root.join("release"), "").unwrap();
    token.cancel();
    assert!(tokio::time::timeout(Duration::from_secs(15), execution)
        .await
        .unwrap()
        .is_err());
    std::fs::remove_file(root.join("release")).unwrap();
}

#[tokio::test]
async fn nested_repeat_resumes_later_iteration_twice_without_replaying_committed_work() {
    let (sandbox, seed) = GremlinBuilder::new([]).build();
    let root = sandbox.path();
    let leaf = ExecBuilder::new("leaf")
        .cmd(format!("echo start >> {}/first_command", root.display()))
        .cmd(format!(
            "test ! -e {{result}} || exit 23; printf partial-uncommitted > {{result}}; echo run >> {0}/leaf; if test $(wc -l < {0}/leaf) -ge 2; then while test ! -f {0}/release; do sleep 0.02; done; fi; printf stable > {{result}}", root.display()
        ))
        .output("result", output("artifact://{loop_iter}/result.txt"))
        .build().unwrap();
    let inner = SequenceBuilder::new("inner")
        .max_iterations(3)
        .stage(counted(root, "first"))
        .stage(leaf)
        .stage(counted(root, "after"))
        .build()
        .unwrap();
    let outer = SequenceBuilder::new("outer")
        .stage(counted(root, "before"))
        .stage(inner)
        .stage(counted(root, "parent_after"))
        .build()
        .unwrap();
    let stages = vec![outer, counted(root, "top_after")];
    let mut gremlin = reopen(&seed, stages.clone(), root);
    let stage = next(&mut gremlin).await;
    interrupt(&stage, &mut gremlin, root, 2).await;
    let cursor = snapshot(&gremlin.state.state_dir())["cursor"].clone();
    assert_eq!(cursor["child_index"], 1);
    assert_eq!(cursor["child"]["iteration"], 2);
    assert_eq!(cursor["child"]["child_index"], 1);
    assert_eq!(cursor["child"]["child"]["name"], "leaf");
    validate_resume_cursor(&stages, &cursor).unwrap();
    let keys_before = gremlin.state.store_ref().keys().await;
    assert_eq!(keys_before, vec!["artifact://1~inner~1/result.txt"]);
    assert!(
        !gremlin
            .state
            .store_ref()
            .is_registered("artifact://1~inner~2/result.txt")
            .await
    );
    assert_eq!(count(root, "before"), 1);
    assert_eq!(count(root, "first"), 2);
    assert_eq!(count(root, "after"), 1);
    assert_eq!(count(root, "parent_after"), 0);
    assert_eq!(count(root, "top_after"), 0);

    let mut resumed = reopen(&gremlin, stages.clone(), root);
    let stage = next(&mut resumed).await;
    interrupt(&stage, &mut resumed, root, 3).await;
    assert_eq!(snapshot(&resumed.state.state_dir())["cursor"], cursor);
    assert_eq!(resumed.state.store_ref().keys().await, keys_before);
    assert!(
        !resumed
            .state
            .store_ref()
            .is_registered("artifact://1~inner~2/result.txt")
            .await
    );
    assert_eq!(count(root, "first"), 2);
    assert_eq!(count(root, "before"), 1);

    std::fs::write(root.join("release"), "").unwrap();
    let mut final_run = reopen(&resumed, stages.clone(), root);
    let stage = next(&mut final_run).await;
    run_stage(&stage, &mut final_run).await.unwrap();
    let sibling = next(&mut final_run).await;
    run_stage(&sibling, &mut final_run).await.unwrap();
    for (name, expected) in [
        ("before", 1),
        ("first", 3),
        ("leaf", 5),
        ("first_command", 5),
        ("after", 3),
        ("parent_after", 1),
        ("top_after", 1),
    ] {
        assert_eq!(count(root, name), expected, "{name}");
    }
    let mut keys = final_run.state.store_ref().keys().await;
    keys.sort();
    assert_eq!(
        keys,
        vec![
            "artifact://1~inner~1/result.txt",
            "artifact://1~inner~2/result.txt",
            "artifact://1~inner~3/result.txt",
        ]
    );
    for key in &keys {
        assert_eq!(
            final_run
                .state
                .store_ref()
                .content(key, None)
                .await
                .unwrap(),
            "stable"
        );
    }
    assert_eq!(
        snapshot(&final_run.state.state_dir())["cursor"]["done"],
        true
    );
}

#[tokio::test]
async fn reopening_between_top_stages_retains_completed_root_without_replaying_it() {
    let (sandbox, seed) = GremlinBuilder::new([]).build();
    let root = sandbox.path();
    let stages = vec![
        SequenceBuilder::new("first_root")
            .stage(counted(root, "first_child"))
            .build()
            .unwrap(),
        counted(root, "second_root"),
    ];
    let mut gremlin = reopen(&seed, stages.clone(), root);
    let stage = next(&mut gremlin).await;
    run_stage(&stage, &mut gremlin).await.unwrap();
    let completed = snapshot(&gremlin.state.state_dir())["cursor"].clone();
    assert_eq!(completed["name"], "first_root");
    assert_eq!(completed["done"], true);
    validate_resume_cursor(&stages, &completed).unwrap();
    assert_eq!(count(root, "first_child"), 1);
    assert_eq!(count(root, "second_root"), 0);

    let mut resumed = reopen(&gremlin, stages, root);
    assert_eq!(resumed.resume_cursor.as_ref(), Some(&completed));
    assert_eq!(resumed.run(None).await.unwrap(), 0);
    assert_eq!(count(root, "first_child"), 1);
    assert_eq!(count(root, "second_root"), 1);
    let terminal = snapshot(&resumed.state.state_dir());
    assert_eq!(terminal["cursor"]["name"], "second_root");
    assert_eq!(terminal["cursor"]["done"], true);
    assert_eq!(resumed.status_view().stage, "second_root");
}

#[tokio::test]
async fn committed_last_child_boundary_finishes_parent_without_replaying_child() {
    let (sandbox, gremlin) = GremlinBuilder::new([]).build();
    let root = sandbox.path();
    let child = ExecBuilder::new("child")
        .cmd(format!(
            "echo run >> {}; printf committed > {{result}}",
            root.join("child").display()
        ))
        .output("result", output("artifact://committed.txt"))
        .build()
        .unwrap();
    let parent = SequenceBuilder::new("parent")
        .stage(child.clone())
        .build()
        .unwrap();
    let stages = vec![parent, counted(root, "sibling")];
    // Execute the real primitive publication, then install its enclosing boundary.
    let mut child_run =
        GremlinBuilder::new([child]).at(gremlin.state.state_dir(), None, root.to_path_buf());
    let child_stage = next(&mut child_run).await;
    run_stage(&child_stage, &mut child_run).await.unwrap();
    let boundary =
        json!({"name":"parent", "type":"sequence", "done":false, "iteration":1, "child_index":1});
    gremlin
        .state
        .store_ref()
        .cursor_enter(&[], boundary.clone())
        .unwrap();
    validate_resume_cursor(&stages, &boundary).unwrap();
    let mut resumed = reopen(&gremlin, stages, root);
    let parent = next(&mut resumed).await;
    run_stage(&parent, &mut resumed).await.unwrap();
    let sibling = next(&mut resumed).await;
    run_stage(&sibling, &mut resumed).await.unwrap();
    assert_eq!(count(root, "child"), 1);
    assert_eq!(count(root, "sibling"), 1);
    assert!(
        resumed
            .state
            .store_ref()
            .is_registered("artifact://committed.txt")
            .await
    );
    assert_eq!(snapshot(&resumed.state.state_dir())["cursor"]["done"], true);
}

#[tokio::test]
async fn fresh_sequence_honors_guard_but_saved_position_continues() {
    let (sandbox, gremlin) = GremlinBuilder::new([]).build();
    let root = sandbox.path();
    gremlin
        .state
        .write_into_registry(
            &crate::artifacts::uri::Uri::parse("artifact://guard.txt").unwrap(),
            "present",
        )
        .await
        .unwrap();
    let stages = vec![SequenceBuilder::new("guarded")
        .skip_if_exists("artifact://guard.txt")
        .stage(counted(root, "child"))
        .build()
        .unwrap()];
    let mut fresh = reopen(&gremlin, stages.clone(), root);
    let stage = next(&mut fresh).await;
    run_stage(&stage, &mut fresh).await.unwrap();
    assert_eq!(count(root, "child"), 0);
    assert_eq!(snapshot(&fresh.state.state_dir())["cursor"]["done"], true);

    fresh
        .state
        .store_ref()
        .cursor_enter(
            &[],
            json!({
                "name":"guarded", "type":"sequence", "done":false,
                "iteration":1, "child_index":0,
                "child":{"name":"child", "type":"exec", "done":false}
            }),
        )
        .unwrap();
    let mut resumed = reopen(&fresh, stages, root);
    let stage = next(&mut resumed).await;
    run_stage(&stage, &mut resumed).await.unwrap();
    assert_eq!(count(root, "child"), 1);
    assert_eq!(snapshot(&resumed.state.state_dir())["cursor"]["done"], true);
}

async fn guard_at_fresh_cursor_frame_skips_but_pending_child_continues(iterations: u32) {
    let (sandbox, seed) = GremlinBuilder::new([]).build();
    let root = sandbox.path();
    seed.state
        .write_into_registry(
            &crate::artifacts::uri::Uri::parse("artifact://guard.txt").unwrap(),
            "present",
        )
        .await
        .unwrap();
    let stages = vec![SequenceBuilder::new("guarded")
        .max_iterations(iterations)
        .skip_if_exists("artifact://guard.txt")
        .stage(counted(root, "child"))
        .build()
        .unwrap()];
    let mut fresh = reopen(&seed, stages.clone(), root);
    let stage = next(&mut fresh).await;
    let frame = cursor_frame(&stage);
    // Stop after entry is durable, before the guard has been evaluated.
    fresh
        .state
        .store_ref()
        .cursor_enter(&[], frame.clone())
        .unwrap();
    let mut resumed = reopen(&fresh, stages.clone(), root);
    let stage = next(&mut resumed).await;
    run_stage(&stage, &mut resumed).await.unwrap();
    assert_eq!(count(root, "child"), 0);
    assert_eq!(snapshot(&resumed.state.state_dir())["cursor"]["done"], true);

    let mut pending = frame;
    pending["child"] = json!({"name":"child", "type":"exec", "done":false});
    validate_resume_cursor(&stages, &pending).unwrap();
    resumed
        .state
        .store_ref()
        .cursor_enter(&[], pending)
        .unwrap();
    let mut resumed = reopen(&resumed, stages, root);
    let stage = next(&mut resumed).await;
    run_stage(&stage, &mut resumed).await.unwrap();
    // The pending body runs once; the repeat's post-body guard then stops it.
    assert_eq!(count(root, "child"), 1);
    assert_eq!(snapshot(&resumed.state.state_dir())["cursor"]["done"], true);
}

#[tokio::test]
async fn once_only_guards_distinguish_fresh_entered_and_admitted_frames() {
    use crate::builders::{agent::AgentBuilder, composite::ParallelBuilder};
    use crate::events::EventKind;
    use crate::test_support::Subscription;

    let guard = "artifact://guard.txt";
    for kind in ["agent", "exec", "parallel"] {
        for (exists, admission, runs) in [
            (false, "fresh", true),
            (true, "fresh", false),
            (true, "entered", false),
            (true, "admitted", true),
            (true, "branches", true),
        ] {
            if admission == "branches" && kind != "parallel" {
                continue;
            }
            let stage = match kind {
                "agent" => AgentBuilder::new("guarded")
                    .prompt("hello")
                    .skip_if_exists(guard)
                    .build()
                    .unwrap(),
                "exec" => ExecBuilder::new("guarded")
                    .cmd("true")
                    .skip_if_exists(guard)
                    .build()
                    .unwrap(),
                _ => ParallelBuilder::new("guarded")
                    .skip_if_exists(guard)
                    .stage(exec("child", "true"))
                    .build()
                    .unwrap(),
            };
            let (_sandbox, mut gremlin) = GremlinBuilder::new([stage]).random_id().build();
            if exists {
                gremlin
                    .state
                    .write_into_registry(
                        &crate::artifacts::uri::Uri::parse(guard).unwrap(),
                        "present",
                    )
                    .await
                    .unwrap();
            }
            let stage = next(&mut gremlin).await;
            if admission != "fresh" {
                let mut frame = cursor_frame(&stage);
                frame["admitted"] = (admission == "admitted").into();
                if admission == "branches" {
                    frame["branches"] =
                        json!({"child": {"name": "child", "type": "branch", "done": false}});
                }
                gremlin
                    .state
                    .store_ref()
                    .cursor_enter(&[], frame.clone())
                    .unwrap();
                gremlin.resume_cursor = Some(frame);
            }
            let mut subscription = Subscription::for_run(&gremlin);
            run_stage(&stage, &mut gremlin).await.unwrap();
            let events = subscription.drain();
            let has_log = |text: &str| {
                events.iter().any(
                    |event| matches!(event.kind(), EventKind::LogLine { line, .. } if line == text),
                )
            };
            assert_eq!(
                has_log("skipped (artifact exists)"),
                !runs,
                "{kind}: {admission:?}"
            );
            match kind {
                "agent" => assert_eq!(has_log("agent: preparing"), runs),
                "exec" => assert_eq!(has_log("exec: preparing"), runs),
                _ => assert_eq!(
                    snapshot(&gremlin.state.state_dir())["cursor"]["branches"]["child"]["done"]
                        == true,
                    runs
                ),
            }
            assert_eq!(snapshot(&gremlin.state.state_dir())["cursor"]["done"], true);
        }
    }
}

#[tokio::test]
async fn single_sequence_fresh_cursor_frame_still_checks_guard() {
    guard_at_fresh_cursor_frame_skips_but_pending_child_continues(1).await;
}

#[tokio::test]
async fn repeat_sequence_fresh_cursor_frame_still_checks_guard() {
    guard_at_fresh_cursor_frame_skips_but_pending_child_continues(3).await;
}

#[test]
fn invalid_resume_cursors_are_rejected_before_dispatch() {
    let leaf = exec("leaf", "true");
    let inner = SequenceBuilder::new("inner")
        .max_iterations(2)
        .stage(leaf)
        .build()
        .unwrap();
    let stages = vec![SequenceBuilder::new("outer").stage(inner).build().unwrap()];
    let valid = json!({"name":"outer", "type":"sequence", "done":false, "iteration":1, "child_index":0,
        "child":{"name":"inner", "type":"sequence", "done":false, "iteration":2, "child_index":0,
            "child":{"name":"leaf", "type":"exec", "done":false}}});
    validate_resume_cursor(&stages, &valid).unwrap();
    for (pointer, value) in [
        ("/name", json!("unknown")),
        ("/type", json!("exec")),
        ("/done", json!(true)),
        ("/iteration", json!(0)),
        ("/iteration", json!(2)),
        ("/child_index", json!(2)),
        ("/child_index", json!(1)),
        ("/child/name", json!("wrong")),
        ("/child/iteration", json!(3)),
        ("/child/child_index", json!(-1)),
        ("/child/child/type", json!("agent")),
        ("/child/child/done", json!(true)),
    ] {
        let mut invalid = valid.clone();
        *invalid.pointer_mut(pointer).unwrap() = value;
        assert!(
            validate_resume_cursor(&stages, &invalid).is_err(),
            "{invalid}"
        );
    }
    let mut unexpected_child = valid.clone();
    unexpected_child["child"]["child"]["child"] = json!({});
    assert!(validate_resume_cursor(&stages, &unexpected_child).is_err());
    let mut missing_iteration = valid;
    missing_iteration
        .as_object_mut()
        .unwrap()
        .remove("iteration");
    assert!(validate_resume_cursor(&stages, &missing_iteration).is_err());
}

#[tokio::test]
async fn missing_required_input_fails_before_command_and_can_resume_after_binding() {
    let (sandbox, seed) = GremlinBuilder::new([]).build();
    let root = sandbox.path();
    let stage = ExecBuilder::new("consumer")
        .cmd(format!(
            "echo run >> {}; printf '%s' {{input}} > {{result}}",
            root.join("consumer").display()
        ))
        .interpolate("input", content("artifact://required.txt"))
        .output("result", output("artifact://result.txt"))
        .build()
        .unwrap();
    let stages = vec![SequenceBuilder::new("parent")
        .stage(counted(root, "before"))
        .stage(stage)
        .stage(counted(root, "after"))
        .build()
        .unwrap()];
    let mut gremlin = reopen(&seed, stages.clone(), root);
    let stage = next(&mut gremlin).await;
    assert!(run_stage(&stage, &mut gremlin).await.is_err());
    assert_eq!(count(root, "consumer"), 0);
    assert_eq!(count(root, "before"), 1);
    assert_eq!(count(root, "after"), 0);
    let cursor = snapshot(&gremlin.state.state_dir())["cursor"].clone();
    assert_eq!(cursor["child_index"], 1);
    assert_eq!(cursor["child"]["name"], "consumer");
    assert!(
        !gremlin
            .state
            .store_ref()
            .is_registered("artifact://result.txt")
            .await
    );
    let mut still_missing = reopen(&gremlin, stages.clone(), root);
    let stage = next(&mut still_missing).await;
    assert!(run_stage(&stage, &mut still_missing).await.is_err());
    assert_eq!(count(root, "before"), 1);
    assert_eq!(count(root, "consumer"), 0);
    assert_eq!(count(root, "after"), 0);
    assert_eq!(snapshot(&still_missing.state.state_dir())["cursor"], cursor);
    assert_eq!(still_missing.resume_cursor.as_ref(), Some(&cursor));
    assert!(
        !still_missing
            .state
            .store_ref()
            .is_registered("artifact://result.txt")
            .await
    );
    still_missing
        .state
        .write_into_registry(
            &crate::artifacts::uri::Uri::parse("artifact://required.txt").unwrap(),
            "provided",
        )
        .await
        .unwrap();
    let mut resumed = reopen(&still_missing, stages, root);
    let stage = next(&mut resumed).await;
    run_stage(&stage, &mut resumed).await.unwrap();
    assert_eq!(count(root, "before"), 1);
    assert_eq!(count(root, "consumer"), 1);
    assert_eq!(count(root, "after"), 1);
    assert!(
        resumed
            .state
            .store_ref()
            .is_registered("artifact://result.txt")
            .await
    );
    assert_eq!(snapshot(&resumed.state.state_dir())["cursor"]["done"], true);
}
