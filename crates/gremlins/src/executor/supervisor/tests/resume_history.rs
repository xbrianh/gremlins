//! End-to-end command dispatch and immutable selection history across restarts.
#![allow(clippy::await_holding_lock)]

use super::resume_context::{drained, launch, source};
use super::test_registry;
use crate::executor::gremlin::Attempt;
use crate::executor::gremlin::GremlinView;
use crate::executor::supervisor::handle_resume;
use crate::test_support::Sandbox;
use serde_json::{json, Value};
use std::collections::BTreeMap;
use std::fs;

async fn log_text(id: &str) -> String {
    let view = GremlinView::from(id).await.unwrap();
    let text = String::from_utf8(
        view.open_log()
            .await
            .unwrap()
            .unwrap()
            .chunk(0..u64::MAX)
            .await
            .unwrap()
            .bytes,
    )
    .unwrap();
    text
}

async fn assert_done(id: &str) {
    assert_eq!(
        GremlinView::from(id).await.unwrap().status_view().status,
        "done",
        "{}",
        log_text(id).await
    );
}

async fn assert_not_done(id: &str) {
    assert_ne!(
        GremlinView::from(id).await.unwrap().status_view().status,
        "done",
        "{}",
        log_text(id).await
    );
}

async fn run(id: &str) {
    let (registry, _shutdown) = test_registry().await;
    let response = handle_resume(&json!({"id": id}), &registry).await;
    assert_eq!(response["type"], "ok", "{response}");
    drained(&registry, id).await;
    assert_done(id).await;
}

fn recorded_exec(sandbox: &Sandbox, name: &str, guarded: bool) -> Value {
    let guard = if guarded {
        format!("test -f {} || exit 1; ", sandbox.join("ready").display())
    } else {
        String::new()
    };
    json!({"name": name, "type": "exec",
    "interpolation": {"outputs": {"result": format!("artifact://{{loop_iter}}/{name}.txt")}},
    "options": {"cmds": [format!(
        "{guard}echo {name} >> {}; cat {} > {{result}}",
        sandbox.join("executed").display(), sandbox.join("generation").display()
    )]}})
}

async fn artifact_snapshot(id: &str) -> BTreeMap<String, String> {
    let view = GremlinView::from(id).await.unwrap();
    let mut result = BTreeMap::new();
    for key in view.artifact_keys().await.unwrap() {
        result.insert(key.clone(), view.content(&key, None).await.unwrap());
    }
    result
}

#[tokio::test]
async fn nested_repeat_rewind_uses_latest_recorded_iteration() {
    nested_rewind(true, false).await;
}

#[tokio::test]
async fn nested_parallel_rewind_seeds_sequence_without_mutating_source_child() {
    nested_rewind(true, true).await;
}

#[tokio::test]
async fn composite_target_restarts_body_then_ordinary_resume_continues_it() {
    let sandbox = Sandbox::new();
    fs::write(sandbox.join("ready"), "ready").unwrap();
    fs::write(sandbox.join("generation"), "original").unwrap();
    let path = source(
        &sandbox,
        json!({"default_model": "openai/true", "stages": [
            {"name": "outer", "type": "sequence", "body": [
                recorded_exec(&sandbox, "before", false),
                {"name": "inner", "type": "sequence", "body": [
                    recorded_exec(&sandbox, "first", false),
                    recorded_exec(&sandbox, "gate", true),
                    recorded_exec(&sandbox, "last", false)]},
                recorded_exec(&sandbox, "after", false)]},
            recorded_exec(&sandbox, "outside", false)]}),
    );
    let source_before = fs::read(&path).unwrap();
    let (registry, shutdown) = test_registry().await;
    let id = launch(&registry, &path, None).await;
    drop(shutdown);
    let parent = Attempt::select(&id).await;
    assert_done(&id).await;
    let parent_before = parent.tree_snapshot().await;
    let initial_log = fs::read_to_string(sandbox.join("executed")).unwrap();
    fs::remove_file(sandbox.join("ready")).unwrap();
    fs::write(sandbox.join("generation"), "regenerated").unwrap();

    let (registry, shutdown) = test_registry().await;
    let response = handle_resume(&json!({"id": id, "stage": "outer.inner"}), &registry).await;
    assert_eq!(response["type"], "ok", "{response}");
    drained(&registry, &id).await;
    drop(shutdown);
    let fork = Attempt::select(&id).await;
    assert_ne!(fork, parent);
    assert_not_done(&id).await;
    assert_eq!(parent.tree_snapshot().await, parent_before);
    assert_eq!(fs::read(&path).unwrap(), source_before);
    assert_eq!(
        fs::read_to_string(sandbox.join("executed")).unwrap(),
        format!("{initial_log}first\n")
    );
    let retained = artifact_snapshot(&id).await;
    assert_eq!(retained["artifact://1/before.txt"], "original");
    assert_eq!(retained["artifact://1/first.txt"], "regenerated");
    for name in ["gate", "last", "after", "outside"] {
        assert!(!retained
            .keys()
            .any(|key| key.ends_with(&format!("/{name}.txt"))));
    }

    fs::write(sandbox.join("ready"), "ready").unwrap();
    run(&id).await;
    assert_eq!(Attempt::select(&id).await, fork);
    assert_eq!(
        fs::read_to_string(sandbox.join("executed")).unwrap(),
        format!("{initial_log}first\ngate\nlast\nafter\noutside\n")
    );
    let completed = artifact_snapshot(&id).await;
    for (key, value) in retained {
        assert_eq!(completed[&key], value);
    }
    for name in ["gate", "last", "after", "outside"] {
        assert_eq!(
            completed[&format!("artifact://1/{name}.txt")],
            "regenerated"
        );
    }
    assert_eq!(parent.tree_snapshot().await, parent_before);
    assert_eq!(fs::read(&path).unwrap(), source_before);
}

#[tokio::test]
async fn rewind_rejects_invalid_existing_cursor_and_slash_target_without_side_effects() {
    let sandbox = Sandbox::new();
    fs::write(sandbox.join("generation"), "original").unwrap();
    let path = source(
        &sandbox,
        json!({"default_model": "openai/true", "stages": [
            {"name": "outer", "type": "sequence", "body": [
                {"name": "inner", "type": "sequence", "body": [
                    recorded_exec(&sandbox, "target", false)
                ]}
            ]}
        ]}),
    );
    let (registry, shutdown) = test_registry().await;
    let id = launch(&registry, &path, None).await;
    drop(shutdown);
    let original = Attempt::select(&id).await;
    let cases = original.rejection_fixture().await;
    assert_done(&id).await;
    assert_eq!(
        fs::read_to_string(sandbox.join("executed")).unwrap(),
        "target\n"
    );

    for (case, target) in [
        (0, "outer.inner.target"),
        (1, "outer.inner.target"),
        (2, "outer/inner/target"),
    ] {
        match case {
            0 => cases.missing_cursor().await,
            1 => cases.malformed_cursor().await,
            2 => cases.original_cursor().await,
            _ => unreachable!(),
        }
        let before = original.root_snapshot().await;
        let executed = fs::read(sandbox.join("executed")).unwrap();
        let (registry, shutdown) = test_registry().await;
        let response = handle_resume(&json!({"id": id, "stage": target}), &registry).await;
        assert_eq!(response["type"], "error", "{response}");
        assert!(
            !registry.contains_run(&id).await,
            "rejected rewind launched a worker"
        );
        assert_eq!(Attempt::select(&id).await, original);
        assert_eq!(original.root_snapshot().await, before);
        assert_eq!(fs::read(sandbox.join("executed")).unwrap(), executed);
        drop(shutdown);
    }
}

async fn nested_rewind(repeat: bool, parallel: bool) {
    let sandbox = Sandbox::new();
    fs::write(sandbox.join("ready"), "ready").unwrap();
    fs::write(sandbox.join("generation"), "original").unwrap();
    let inner = json!({"name": "inner", "type": "sequence",
        "max-iterations": if repeat { 2 } else { 1 },
        "body": [recorded_exec(&sandbox, "earlier", false),
            recorded_exec(&sandbox, "target", true), recorded_exec(&sandbox, "later", false)]});
    let middle = if parallel {
        json!({"name": "fanout", "type": "parallel", "body": [
            {"name": "branch", "type": "sequence", "body": [inner]},
            recorded_exec(&sandbox, "sibling", false)]})
    } else {
        inner
    };
    let path = source(
        &sandbox,
        json!({"default_model": "openai/true", "stages": [
        {"name": "outer", "type": "sequence", "body": [
            recorded_exec(&sandbox, "before", false), middle,
            recorded_exec(&sandbox, "after", false)]},
        recorded_exec(&sandbox, "outside", false)]}),
    );
    let (registry, shutdown) = test_registry().await;
    let id = launch(&registry, &path, None).await;
    drop(shutdown);
    let parent = Attempt::select(&id).await;
    assert_done(&id).await;
    let original = artifact_snapshot(&id).await;
    let source_child = parallel.then(|| format!("{id}.fanout.1.branch"));
    let source_pin = match source_child.as_deref() {
        Some(child) => Some(Attempt::select(child).await),
        None => None,
    };
    let child_before = match source_pin.as_ref() {
        Some(pin) => Some(pin.tree_snapshot().await),
        None => None,
    };
    let parent_before = parent.tree_snapshot().await;
    let source_before = fs::read(&path).unwrap();
    let first_log = fs::read_to_string(sandbox.join("executed")).unwrap();
    fs::remove_file(sandbox.join("ready")).unwrap();
    fs::write(sandbox.join("generation"), "regenerated").unwrap();
    let target = if parallel {
        "outer.fanout.branch.inner.target"
    } else {
        "outer.inner.target"
    };
    let (registry, shutdown) = test_registry().await;
    let response = handle_resume(&json!({"id": id, "stage": target}), &registry).await;
    assert_eq!(response["type"], "ok", "{response}");
    drained(&registry, &id).await;
    drop(shutdown);
    let fork = Attempt::select(&id).await;
    assert_ne!(fork, parent);
    assert_eq!(parent.tree_snapshot().await, parent_before);
    assert_not_done(&id).await;
    assert_eq!(fs::read(&path).unwrap(), source_before);
    if let Some(child) = &source_child {
        let pin = source_pin.as_ref().unwrap();
        assert_eq!(&Attempt::select(child).await, pin);
        assert_eq!(&pin.tree_snapshot().await, child_before.as_ref().unwrap());
    }
    let fork_log = log_text(&id).await;
    assert!(
        !fork_log.contains("duplicate producer"),
        "nested rewind replayed retained work instead of reaching {target}"
    );
    let retained = artifact_snapshot(&id).await;
    assert!(retained.keys().any(|key| key.ends_with("/before.txt")));
    if parallel {
        let child_id = fork.recorded_branch_child_id().await;
        assert_ne!(Some(child_id.as_str()), source_child.as_deref());
        let child_outputs = artifact_snapshot(&child_id).await;
        assert_eq!(
            child_outputs["artifact://1~inner~2/earlier.txt"],
            "original"
        );
        for name in ["target", "later"] {
            assert!(!child_outputs.contains_key(&format!("artifact://1~inner~2/{name}.txt")));
            assert_eq!(
                child_outputs[&format!("artifact://1~inner~1/{name}.txt")],
                "original"
            );
        }
    } else {
        let scope = if repeat { "1~inner~2" } else { "1" };
        assert_eq!(
            retained[&format!("artifact://{scope}/earlier.txt")],
            "original"
        );
        for name in ["target", "later"] {
            assert!(!retained.contains_key(&format!("artifact://{scope}/{name}.txt")));
        }
        if repeat {
            for name in ["earlier", "target", "later"] {
                let key = format!("artifact://1~inner~1/{name}.txt");
                assert_eq!(retained[&key], original[&key]);
            }
        }
    }
    for name in ["after", "outside"] {
        assert!(!retained
            .keys()
            .any(|key| key.ends_with(&format!("/{name}.txt"))));
    }
    fs::write(sandbox.join("ready"), "ready").unwrap();
    run(&id).await;
    assert_eq!(Attempt::select(&id).await, fork);
    let final_log = fs::read_to_string(sandbox.join("executed")).unwrap();
    let suffix = final_log.strip_prefix(&first_log).unwrap();
    let rerun: Vec<_> = suffix.lines().filter(|name| *name != "sibling").collect();
    assert_eq!(rerun, ["target", "later", "after", "outside"]);
    let regenerated = artifact_snapshot(&id).await;
    for (key, value) in &retained {
        assert_eq!(regenerated.get(key), Some(value), "retained {key}");
    }
    assert!(regenerated
        .iter()
        .any(|(key, value)| key.ends_with("/target.txt") && value == "regenerated"));
    assert!(regenerated
        .iter()
        .any(|(key, value)| key.ends_with("/later.txt") && value == "regenerated"));
    assert_eq!(parent.tree_snapshot().await, parent_before);
    assert_eq!(fs::read(&path).unwrap(), source_before);
    if let Some(child) = source_child {
        let pin = source_pin.unwrap();
        assert_eq!(Attempt::select(&child).await, pin);
        assert_eq!(pin.tree_snapshot().await, child_before.unwrap());
    }
}
