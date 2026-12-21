//! End-to-end command dispatch and immutable selection history across restarts.
#![allow(clippy::await_holding_lock)]

use super::resume_context::{drained, launch, source};
use super::spawn_test_actor;
use crate::config;
use crate::executor::gremlin::GremlinView;
use crate::executor::state;
use crate::executor::state::AttemptPin;
use crate::executor::supervisor::handle_resume;
use crate::test_support::Sandbox;
use serde_json::{json, Value};
use std::collections::BTreeMap;
use std::fs;
use std::io::Read;
use std::path::Path;

fn model(log: &Path, label: &str) -> String {
    use std::io::Write;
    let identity = format!(
        "resume-history-{}-{label}",
        log.parent().unwrap().file_name().unwrap().to_string_lossy()
    );
    let spec = format!("model://openai/{identity}");
    let log = log.to_owned();
    let label = label.to_owned();
    crate::clients::client::install_test_backend(
        &spec,
        std::sync::Arc::new(crate::test_support::ClosureBackend::new(
            identity,
            move |_| {
                let mut file = fs::OpenOptions::new()
                    .create(true)
                    .append(true)
                    .open(&log)
                    .unwrap();
                writeln!(file, "{label}").unwrap();
                Ok(serde_json::from_value(json!({"exit_code": 0, "text_result": "done"})).unwrap())
            },
        )),
    );
    spec
}

fn settings(sandbox: &Sandbox, log: &Path, edited: bool) {
    let label = if edited { "edited" } else { "B" };
    fs::create_dir_all(sandbox.join("config")).unwrap();
    fs::write(
        sandbox.join("config/settings.yaml"),
        serde_json::to_vec(&json!({
            "model-profiles": {
                "A": {"model": model(log, "A")},
                "B": {"model": model(log, label), "model-by-stage": {
                    "enclosing/prefix-exact": model(log, &format!("{label}-exact")),
                    "enclosing/pre*": model(log, &format!("{label}-short")),
                    "enclosing/prefix*": model(log, &format!("{label}-long"))
                }},
                "C": {"model": model(log, "C")}
            }
        }))
        .unwrap(),
    )
    .unwrap();
    config::init_global().unwrap();
}

fn rewind(pin: &AttemptPin) {
    let definition = crate::definition::StaticDefinition::from_expanded_bytes(
        &pin.definition_mirror(),
        None,
        Some("openai/true"),
    )
    .unwrap();
    let stage = definition
        .stages()
        .iter()
        .find(|stage| stage.name() == "gate")
        .unwrap()
        .clone();
    pin.stop_at_gate(state::progress::cursor_frame(
        &definition.convert_stage(stage),
    ));
}

fn log_text(id: &str) -> String {
    let view = GremlinView::from(id).unwrap();
    let mut text = String::new();
    view.open_log().unwrap().read_to_string(&mut text).unwrap();
    text
}

fn assert_done(id: &str) {
    assert_eq!(
        GremlinView::from(id).unwrap().status_view().status,
        "done",
        "{}",
        log_text(id)
    );
}

fn assert_not_done(id: &str) {
    assert_ne!(
        GremlinView::from(id).unwrap().status_view().status,
        "done",
        "{}",
        log_text(id)
    );
}

async fn run(id: &str, selection: Option<&str>, stage: Option<&str>) {
    // A fresh actor models daemon restart; no previous live handle survives.
    let (registry, _shutdown) = spawn_test_actor().await;
    let mut request = json!({"id": id});
    if let Some(selection) = selection {
        request["model"] = json!(selection);
    }
    if let Some(stage) = stage {
        request["stage"] = json!(stage);
    }
    let response = handle_resume(&request, &registry).await;
    assert_eq!(response["type"], "ok", "{response}");
    drained(&registry, id).await;
    assert_done(id);
}

#[tokio::test]
async fn ordinary_resume_dispatch_preserves_revision_chain() {
    profile_history(false).await;
}

#[tokio::test]
async fn rewind_resume_dispatch_preserves_revision_chain_and_parent() {
    profile_history(true).await;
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
    let view = GremlinView::from(id).unwrap();
    let mut result = BTreeMap::new();
    for key in view.artifact_keys().await {
        result.insert(key.clone(), view.content(&key, None).await.unwrap());
    }
    result
}

#[tokio::test]
async fn nested_sequence_rewind_preserves_earlier_outputs_and_parent() {
    nested_rewind(false, false).await;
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
    let (registry, shutdown) = spawn_test_actor().await;
    let id = launch(&registry, &path, None).await;
    drop(shutdown);
    let parent = AttemptPin::select(&id);
    assert_done(&id);
    let parent_before = parent.tree_snapshot();
    let initial_log = fs::read_to_string(sandbox.join("executed")).unwrap();
    fs::remove_file(sandbox.join("ready")).unwrap();
    fs::write(sandbox.join("generation"), "regenerated").unwrap();

    let (registry, shutdown) = spawn_test_actor().await;
    let response = handle_resume(&json!({"id": id, "stage": "outer.inner"}), &registry).await;
    assert_eq!(response["type"], "ok", "{response}");
    drained(&registry, &id).await;
    drop(shutdown);
    let fork = AttemptPin::select(&id);
    assert_ne!(fork, parent);
    assert_not_done(&id);
    assert_eq!(parent.tree_snapshot(), parent_before);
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
    run(&id, None, None).await;
    assert_eq!(AttemptPin::select(&id), fork);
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
    assert_eq!(parent.tree_snapshot(), parent_before);
    assert_eq!(fs::read(&path).unwrap(), source_before);
}

#[tokio::test]
async fn ordinary_nested_resume_targets_profile_model_from_cursor() {
    let sandbox = Sandbox::new();
    let log = sandbox.join("dispatch.log");
    settings(&sandbox, &log, false);
    fs::create_dir_all(sandbox.join("project/.gremlins")).unwrap();
    fs::write(sandbox.join("project/.gremlins/Finish."), "Finish.").unwrap();
    let path = source(
        &sandbox,
        json!({"default_model": model(&log, "wrong-default"), "stages": [
            {"name": "enclosing", "type": "sequence", "body": [
                {"name": "gate", "type": "exec", "options": {"cmds": [format!("test -f {}", sandbox.join("ready").display())]}},
                {"name": "prefix-exact", "type": "agent", "model": model(&log, "wrong-pinned"), "prompt": ["Finish."]}
            ]}
        ]}),
    );
    let source_before = fs::read(&path).unwrap();
    let (registry, shutdown) = spawn_test_actor().await;
    let id = launch(&registry, &path, Some("profile/B")).await;
    drop(shutdown);
    let original = AttemptPin::select(&id);
    let (registry, shutdown) = spawn_test_actor().await;
    let response = handle_resume(&json!({"id": id, "model": "profile/B"}), &registry).await;
    assert_eq!(response["type"], "ok", "{response}");
    drained(&registry, &id).await;
    drop(shutdown);
    assert_eq!(AttemptPin::select(&id), original);
    assert_not_done(&id);
    original.seed_misleading_hints_at_gate();
    let definition_before = original.definition_mirror();
    settings(&sandbox, &log, true);
    fs::write(sandbox.join("ready"), "ready").unwrap();
    run(&id, None, None).await;
    assert_eq!(AttemptPin::select(&id), original);
    assert_eq!(fs::read_to_string(log).unwrap(), "B-exact\n");
    assert_eq!(original.definition_mirror(), definition_before);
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
    let (registry, shutdown) = spawn_test_actor().await;
    let id = launch(&registry, &path, None).await;
    drop(shutdown);
    let original = AttemptPin::select(&id);
    let cases = original.rejection_fixture();
    assert_done(&id);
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
            0 => cases.missing_cursor(),
            1 => cases.malformed_cursor(),
            2 => cases.original_cursor(),
            _ => unreachable!(),
        }
        let before = original.root_snapshot();
        let executed = fs::read(sandbox.join("executed")).unwrap();
        let (registry, shutdown) = spawn_test_actor().await;
        let response = handle_resume(&json!({"id": id, "stage": target}), &registry).await;
        assert_eq!(response["type"], "error", "{response}");
        assert!(
            !registry.contains_run(&id).await,
            "rejected rewind launched a worker"
        );
        assert_eq!(AttemptPin::select(&id), original);
        assert_eq!(original.root_snapshot(), before);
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
    let (registry, shutdown) = spawn_test_actor().await;
    let id = launch(&registry, &path, None).await;
    drop(shutdown);
    let parent = AttemptPin::select(&id);
    assert_done(&id);
    let original = artifact_snapshot(&id).await;
    let source_child = parallel.then(|| format!("{id}.fanout.1.branch"));
    let source_pin = source_child.as_deref().map(AttemptPin::select);
    let child_before = source_pin.as_ref().map(AttemptPin::tree_snapshot);
    let parent_before = parent.tree_snapshot();
    let source_before = fs::read(&path).unwrap();
    let first_log = fs::read_to_string(sandbox.join("executed")).unwrap();
    fs::remove_file(sandbox.join("ready")).unwrap();
    fs::write(sandbox.join("generation"), "regenerated").unwrap();
    let target = if parallel {
        "outer.fanout.branch.inner.target"
    } else {
        "outer.inner.target"
    };
    let (registry, shutdown) = spawn_test_actor().await;
    let response = handle_resume(&json!({"id": id, "stage": target}), &registry).await;
    assert_eq!(response["type"], "ok", "{response}");
    drained(&registry, &id).await;
    drop(shutdown);
    let fork = AttemptPin::select(&id);
    assert_ne!(fork, parent);
    assert_eq!(parent.tree_snapshot(), parent_before);
    assert_not_done(&id);
    assert_eq!(fs::read(&path).unwrap(), source_before);
    if let Some(child) = &source_child {
        let pin = source_pin.as_ref().unwrap();
        assert_eq!(&AttemptPin::select(child), pin);
        assert_eq!(&pin.tree_snapshot(), child_before.as_ref().unwrap());
    }
    let fork_log = log_text(&id);
    assert!(
        !fork_log.contains("duplicate producer"),
        "nested rewind replayed retained work instead of reaching {target}"
    );
    let retained = artifact_snapshot(&id).await;
    assert!(retained.keys().any(|key| key.ends_with("/before.txt")));
    if parallel {
        let child_id = fork.recorded_branch_child_id();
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
    run(&id, None, None).await;
    assert_eq!(AttemptPin::select(&id), fork);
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
    assert_eq!(parent.tree_snapshot(), parent_before);
    assert_eq!(fs::read(&path).unwrap(), source_before);
    if let Some(child) = source_child {
        let pin = source_pin.unwrap();
        assert_eq!(AttemptPin::select(&child), pin);
        assert_eq!(pin.tree_snapshot(), child_before.unwrap());
    }
}

async fn profile_history(fork_c: bool) {
    let sandbox = Sandbox::new();
    let log = sandbox.join("dispatch.log");
    let gate = sandbox.join("ready");
    settings(&sandbox, &log, false);
    let agent = |name: &str| json!({"name": name, "type": "agent", "model": model(&log, "old-stage"), "prompt": ["Finish."]});
    fs::create_dir_all(sandbox.join("project/.gremlins")).unwrap();
    fs::write(sandbox.join("project/.gremlins/Finish."), "Finish.").unwrap();
    let path = source(
        &sandbox,
        json!({"default_model": model(&log, "old-default"), "stages": [
            {"name": "gate", "type": "exec", "options": {"cmds": [format!("test -f {}", gate.display())]}},
            {"name": "enclosing", "type": "sequence", "model": model(&log, "old-enclosing"), "body": [
                agent("prefix-exact"), agent("prefix-leaf"), agent("pre-leaf"), agent("unmatched")
            ]}
        ]}),
    );
    let (registry, shutdown) = spawn_test_actor().await;
    let id = launch(&registry, &path, Some("profile/A")).await;
    drop(shutdown);
    let original = AttemptPin::select(&id);
    let a = original.definition_mirror();
    fs::write(&gate, "ready").unwrap();
    run(&id, Some("profile/B"), None).await;
    assert_eq!(AttemptPin::select(&id), original);
    let b = original.definition_mirror();
    original.assert_history(&[&a, &b]);
    original.seed_acceptance_history();
    let expected = "B-exact\nB-long\nB-short\nB\n";
    assert_eq!(fs::read_to_string(&log).unwrap(), expected);

    settings(&sandbox, &log, true);
    rewind(&original);
    run(&id, None, None).await;
    assert_eq!(AttemptPin::select(&id), original);
    assert_eq!(original.definition_mirror(), b);
    fs::write(sandbox.join("config/settings.yaml"), "{}\n").unwrap();
    config::init_global().unwrap();
    rewind(&original);
    run(&id, None, None).await;
    assert_eq!(AttemptPin::select(&id), original);
    assert_eq!(original.definition_mirror(), b);
    assert_eq!(fs::read_to_string(&log).unwrap(), expected.repeat(3));

    settings(&sandbox, &log, false);
    rewind(&original);
    let parent_state = original.record_snapshot();
    run(&id, Some("profile/C"), fork_c.then_some("gate")).await;
    let fork = AttemptPin::select(&id);
    if fork_c {
        assert_ne!(fork, original);
        assert_eq!(original.record_snapshot(), parent_state);
        assert_eq!(original.definition_mirror(), b);
        original.assert_history(&[&a, &b]);
    } else {
        assert_eq!(fork, original);
    }
    original.assert_acceptance_history();
    let c = fork.definition_mirror();
    let selected: Value = serde_json::from_slice(&c).unwrap();
    assert_eq!(
        selected["resolved_model_selection"]["requested"],
        "profile/C"
    );
    fork.assert_history(&[&a, &b, &c]);
    assert_eq!(
        fs::read_to_string(&log).unwrap(),
        format!("{}{}", expected.repeat(3), "C\n".repeat(4))
    );

    fs::write(sandbox.join("config/settings.yaml"), "{}\n").unwrap();
    config::init_global().unwrap();
    rewind(&fork);
    run(&id, None, None).await;
    assert_eq!(AttemptPin::select(&id), fork);
    assert_eq!(fork.definition_mirror(), c);
    fork.assert_history(&[&a, &b, &c]);
    assert_eq!(
        fs::read_to_string(&log).unwrap(),
        format!("{}{}", expected.repeat(3), "C\n".repeat(8))
    );
    original.assert_acceptance_history();
    if fork_c {
        assert_eq!(original.record_snapshot(), parent_state);
        assert_eq!(original.definition_mirror(), b);
        original.assert_history(&[&a, &b]);
    }

    rewind(&fork);
    let concrete = model(&log, "concrete");
    run(&id, Some(&concrete), None).await;
    assert_eq!(AttemptPin::select(&id), fork);
    let snapshot = fork.definition_mirror();
    rewind(&fork);
    run(&id, None, None).await;
    assert_eq!(AttemptPin::select(&id), fork);
    assert_eq!(fork.definition_mirror(), snapshot);
    assert!(fs::read_to_string(&log)
        .unwrap()
        .ends_with(&"concrete\n".repeat(8)));
}
