//! End-to-end command dispatch and immutable selection history across restarts.
#![allow(clippy::await_holding_lock)]

use super::resume_context::{drained, launch, read_json, source, stopped};
use super::spawn_test_actor;
use crate::config;
use crate::executor::gremlin::Gremlin;
use crate::executor::state;
use crate::executor::supervisor::handle_resume;
use crate::test_support::Sandbox;
use serde_json::{json, Value};
use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};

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

fn rewind(dir: &Path) {
    stopped(dir);
    let mut data = read_json(dir.join("state.json"));
    data["stage"] = json!("gate");
    data["cursor"] = super::resume_context::initial_cursor(dir, "gate");
    state::write_state(dir, data.as_object().unwrap()).unwrap();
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
    let dir = Gremlin::from(id).unwrap().state.state_dir();
    let data = read_json(dir.join("state.json"));
    assert_eq!(
        data["status"],
        "done",
        "{}",
        fs::read_to_string(dir.join("log")).unwrap()
    );
}

fn assert_history(dir: &Path, snapshots: &[&[u8]]) {
    let data = read_json(dir.join("state.json"));
    let history = data["definition_history"].as_array().unwrap();
    assert_eq!(history.len(), snapshots.len());
    let state = Gremlin::from(data["id"].as_str().unwrap()).unwrap().state;
    for (index, (entry, expected)) in history.iter().zip(snapshots).enumerate() {
        assert_eq!(
            state
                .read_definition_revision(entry["id"].as_str().unwrap())
                .unwrap(),
            *expected
        );
        if index == 0 {
            assert!(entry["predecessor"].is_null());
        } else {
            assert_eq!(entry["predecessor"], history[index - 1]["id"]);
        }
    }
    assert_eq!(data["definition_revision"], history.last().unwrap()["id"]);
}

#[tokio::test]
async fn ordinary_resume_dispatch_preserves_revision_chain() {
    profile_history(false).await;
}

#[tokio::test]
async fn rewind_resume_dispatch_preserves_revision_chain_and_parent() {
    profile_history(true).await;
}

fn tree_bytes(dir: &Path) -> BTreeMap<PathBuf, Vec<u8>> {
    fn collect(root: &Path, dir: &Path, files: &mut BTreeMap<PathBuf, Vec<u8>>) {
        for entry in fs::read_dir(dir).unwrap() {
            let path = entry.unwrap().path();
            if path.is_dir() {
                collect(root, &path, files);
            } else {
                files.insert(
                    path.strip_prefix(root).unwrap().to_owned(),
                    fs::read(path).unwrap(),
                );
            }
        }
    }
    let mut files = BTreeMap::new();
    collect(dir, dir, &mut files);
    files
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
    let worker = Gremlin::from(id).unwrap();
    let mut result = BTreeMap::new();
    for key in worker.state.keys().await {
        result.insert(key.clone(), worker.state.content(&key, None).await.unwrap());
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
    let parent_dir = Gremlin::from(&id).unwrap().state.state_dir();
    assert_eq!(read_json(parent_dir.join("state.json"))["status"], "done");
    let parent_before = tree_bytes(&parent_dir);
    let initial_log = fs::read_to_string(sandbox.join("executed")).unwrap();
    fs::remove_file(sandbox.join("ready")).unwrap();
    fs::write(sandbox.join("generation"), "regenerated").unwrap();

    let (registry, shutdown) = spawn_test_actor().await;
    let response = handle_resume(&json!({"id": id, "stage": "outer.inner"}), &registry).await;
    assert_eq!(response["type"], "ok", "{response}");
    drained(&registry, &id).await;
    drop(shutdown);
    let fork_dir = Gremlin::from(&id).unwrap().state.state_dir();
    assert_ne!(fork_dir, parent_dir);
    assert_ne!(read_json(fork_dir.join("state.json"))["status"], "done");
    assert_eq!(tree_bytes(&parent_dir), parent_before);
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
    assert_eq!(Gremlin::from(&id).unwrap().state.state_dir(), fork_dir);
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
    assert_eq!(tree_bytes(&parent_dir), parent_before);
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
    let dir = Gremlin::from(&id).unwrap().state.state_dir();
    let (registry, shutdown) = spawn_test_actor().await;
    let response = handle_resume(&json!({"id": id, "model": "profile/B"}), &registry).await;
    assert_eq!(response["type"], "ok", "{response}");
    drained(&registry, &id).await;
    drop(shutdown);
    let mut data = read_json(dir.join("state.json"));
    assert_eq!(data["cursor"]["child"]["name"], "gate");
    assert_ne!(data["status"], "done");
    data["stage"] = json!("wrong-stage");
    data["sub_stage"] = json!("wrong-leaf");
    data["model_stage_path"] = json!("wrong/path");
    data["active_sequence"] = json!(["wrong-sequence"]);
    state::write_state(&dir, data.as_object().unwrap()).unwrap();
    let definition_before = fs::read(dir.join("definition.json")).unwrap();
    settings(&sandbox, &log, true);
    fs::write(sandbox.join("ready"), "ready").unwrap();
    run(&id, None, None).await;
    assert_eq!(Gremlin::from(&id).unwrap().state.state_dir(), dir);
    assert_eq!(fs::read_to_string(log).unwrap(), "B-exact\n");
    assert_eq!(
        fs::read(dir.join("definition.json")).unwrap(),
        definition_before
    );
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
    let dir = Gremlin::from(&id).unwrap().state.state_dir();
    let original = read_json(dir.join("state.json"));
    assert_eq!(original["status"], "done");
    assert_eq!(
        fs::read_to_string(sandbox.join("executed")).unwrap(),
        "target\n"
    );

    for (cursor, target) in [
        (None, "outer.inner.target"),
        (Some(json!({"malformed": true})), "outer.inner.target"),
        (Some(original["cursor"].clone()), "outer/inner/target"),
    ] {
        let mut data = original.clone();
        match cursor {
            Some(cursor) => data["cursor"] = cursor,
            None => {
                data.as_object_mut().unwrap().remove("cursor");
            }
        }
        state::write_state(&dir, data.as_object().unwrap()).unwrap();
        let before = tree_bytes(dir.parent().unwrap());
        let executed = fs::read(sandbox.join("executed")).unwrap();
        let (registry, shutdown) = spawn_test_actor().await;
        let response = handle_resume(&json!({"id": id, "stage": target}), &registry).await;
        assert_eq!(response["type"], "error", "{response}");
        assert!(
            !registry.contains_run(&id).await,
            "rejected rewind launched a worker"
        );
        assert_eq!(Gremlin::from(&id).unwrap().state.state_dir(), dir);
        assert_eq!(tree_bytes(dir.parent().unwrap()), before);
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
    let parent_dir = Gremlin::from(&id).unwrap().state.state_dir();
    assert_eq!(read_json(parent_dir.join("state.json"))["status"], "done");
    let original = artifact_snapshot(&id).await;
    let source_child = parallel.then(|| format!("{id}.fanout.1.branch"));
    let child_before = source_child
        .as_ref()
        .map(|child| tree_bytes(&Gremlin::from(child).unwrap().state.state_dir()));
    let parent_before = tree_bytes(&parent_dir);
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
    let fork_dir = Gremlin::from(&id).unwrap().state.state_dir();
    assert_ne!(fork_dir, parent_dir);
    assert_eq!(tree_bytes(&parent_dir), parent_before);
    let fork_state = read_json(fork_dir.join("state.json"));
    assert_ne!(
        fork_state["status"], "done",
        "guard must stop target publication"
    );
    if let Some(child) = &source_child {
        assert_eq!(
            &tree_bytes(&Gremlin::from(child).unwrap().state.state_dir()),
            child_before.as_ref().unwrap()
        );
    }
    let fork_log = fs::read_to_string(fork_dir.join("log")).unwrap();
    assert!(
        !fork_log.contains("duplicate producer"),
        "nested rewind replayed retained work instead of reaching {target}"
    );
    let retained = artifact_snapshot(&id).await;
    assert!(retained.keys().any(|key| key.ends_with("/before.txt")));
    if parallel {
        let child_id = fork_state["cursor"]["child"]["branches"]["branch"]["cursor_run_id"]
            .as_str()
            .expect("rewind must launch a new seeded child");
        assert_ne!(Some(child_id), source_child.as_deref());
        let child_outputs = artifact_snapshot(child_id).await;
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
    assert_eq!(tree_bytes(&parent_dir), parent_before);
    if let Some(child) = source_child {
        assert_eq!(
            tree_bytes(&Gremlin::from(&child).unwrap().state.state_dir()),
            child_before.unwrap()
        );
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
    let dir = Gremlin::from(&id).unwrap().state.state_dir();
    let a = fs::read(dir.join("definition.json")).unwrap();
    fs::write(&gate, "ready").unwrap();
    run(&id, Some("profile/B"), None).await;
    let b = fs::read(dir.join("definition.json")).unwrap();
    assert_history(&dir, &[&a, &b]);
    let history = dir.join("artifacts/acceptance-history");
    fs::write(&history, b"historical bytes\n\0").unwrap();
    let expected = "B-exact\nB-long\nB-short\nB\n";
    assert_eq!(fs::read_to_string(&log).unwrap(), expected);

    settings(&sandbox, &log, true);
    rewind(&dir);
    run(&id, None, None).await;
    assert_eq!(fs::read(dir.join("definition.json")).unwrap(), b);
    fs::write(sandbox.join("config/settings.yaml"), "{}\n").unwrap();
    config::init_global().unwrap();
    rewind(&dir);
    run(&id, None, None).await;
    assert_eq!(fs::read(dir.join("definition.json")).unwrap(), b);
    assert_eq!(fs::read_to_string(&log).unwrap(), expected.repeat(3));

    settings(&sandbox, &log, false);
    rewind(&dir);
    let parent_state = fs::read(dir.join("state.json")).unwrap();
    run(&id, Some("profile/C"), fork_c.then_some("gate")).await;
    let fork = Gremlin::from(&id).unwrap().state.state_dir();
    if fork_c {
        assert_ne!(fork, dir);
        assert_eq!(fs::read(dir.join("state.json")).unwrap(), parent_state);
        assert_eq!(fs::read(dir.join("definition.json")).unwrap(), b);
        assert_history(&dir, &[&a, &b]);
    } else {
        assert_eq!(fork, dir);
    }
    assert_eq!(fs::read(&history).unwrap(), b"historical bytes\n\0");
    let c = fs::read(fork.join("definition.json")).unwrap();
    let selected: Value = serde_json::from_slice(&c).unwrap();
    assert_eq!(
        selected["resolved_model_selection"]["requested"],
        "profile/C"
    );
    assert_history(&fork, &[&a, &b, &c]);
    assert_eq!(
        fs::read_to_string(&log).unwrap(),
        format!("{}{}", expected.repeat(3), "C\n".repeat(4))
    );

    fs::write(sandbox.join("config/settings.yaml"), "{}\n").unwrap();
    config::init_global().unwrap();
    rewind(&fork);
    run(&id, None, None).await;
    assert_eq!(fs::read(fork.join("definition.json")).unwrap(), c);
    assert_history(&fork, &[&a, &b, &c]);
    assert_eq!(
        fs::read_to_string(&log).unwrap(),
        format!("{}{}", expected.repeat(3), "C\n".repeat(8))
    );
    assert_eq!(fs::read(&history).unwrap(), b"historical bytes\n\0");
    if fork_c {
        assert_eq!(fs::read(dir.join("state.json")).unwrap(), parent_state);
        assert_eq!(fs::read(dir.join("definition.json")).unwrap(), b);
    }

    rewind(&fork);
    let concrete = model(&log, "concrete");
    run(&id, Some(&concrete), None).await;
    let snapshot = fs::read(fork.join("definition.json")).unwrap();
    rewind(&fork);
    run(&id, None, None).await;
    assert_eq!(fs::read(fork.join("definition.json")).unwrap(), snapshot);
    assert!(fs::read_to_string(&log)
        .unwrap()
        .ends_with(&"concrete\n".repeat(8)));
}
