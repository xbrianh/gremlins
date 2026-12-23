//! Persisted child programs retain scope and selection context across resume.
#![allow(clippy::await_holding_lock)]

use super::{spawn_test_actor, TestRegistry};
use crate::clients::agent::scripted::{named_mock, reply_turn, ScriptedBackend};
use crate::clients::client::install_test_backend;
use crate::definition::ExecutorStage;
use crate::executor::gremlin::Gremlin;
use crate::executor::state::{self, AttemptPin, ResumeFixture};
use crate::executor::supervisor::{handle_launch, handle_resume};
use crate::test_support::Sandbox;
use serde_json::{json, Value};
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

pub(super) fn source(sandbox: &Sandbox, program: Value) -> PathBuf {
    let path = sandbox.join("project/.gremlins/context.json");
    fs::create_dir_all(path.parent().unwrap()).unwrap();
    fs::write(&path, serde_json::to_vec(&program).unwrap()).unwrap();
    path
}

pub(super) async fn drained(registry: &TestRegistry, id: &str) {
    tokio::time::timeout(Duration::from_secs(10), async {
        while registry.contains_run(id).await {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("worker did not finish");
}

pub(super) async fn launch(registry: &TestRegistry, path: &Path, model: Option<&str>) -> String {
    let mut request =
        json!({"definition": path, "project_root": path.parent().unwrap().parent().unwrap()});
    if let Some(model) = model {
        request["model"] = json!(model);
    }
    let response = handle_launch(&request, registry).await;
    assert_eq!(response["type"], "ok", "{response}");
    let id = response["id"].as_str().unwrap().to_owned();
    drained(registry, &id).await;
    id
}

async fn resume(registry: &TestRegistry, id: &str, model: Option<&str>) {
    let mut request = json!({"id": id});
    if let Some(model) = model {
        request["model"] = json!(model);
    }
    let response = handle_resume(&request, registry).await;
    assert_eq!(response["type"], "ok", "{response}");
    drained(registry, id).await;
}

pub(super) fn initialize_fixture(fixture: &ResumeFixture) {
    let (bytes, store) = fixture.take_initial_publication();
    crate::executor::gremlin::publication::initialize(store.as_ref(), &bytes).unwrap();
    drop(store);
}

pub(super) fn initial_cursor(fixture: &ResumeFixture, name: &str) -> Value {
    let definition = crate::definition::StaticDefinition::from_expanded_bytes(
        &fixture.read_alias().unwrap(),
        None,
        Some("openai/true"),
    )
    .unwrap();
    let stage = definition
        .stages()
        .iter()
        .find(|stage| stage.name() == name)
        .unwrap()
        .clone();
    crate::executor::gremlin::cursor_frame(&definition.convert_stage(stage))
}

#[tokio::test]
#[allow(clippy::await_holding_lock)]
async fn project_settings_are_isolated_and_reloaded_before_resume() {
    let sandbox = Sandbox::with_config(Some("default-model: openai/true\n"));
    let suffix = state::token_hex(8);
    let specs: Vec<_> = ["first", "second", "updated"]
        .into_iter()
        .map(|name| format!("openai/project-{name}-{suffix}"))
        .collect();
    let scripts: Vec<_> = specs
        .iter()
        .map(|spec| {
            let script = named_mock(spec, [reply_turn("ok", "done")]);
            install_test_backend(
                &crate::model_uri::ModelURI::parse(spec).unwrap().to_string(),
                Arc::new(ScriptedBackend(script.clone())),
            );
            script
        })
        .collect();
    let (registry, _shutdown) = spawn_test_actor().await;
    let mut runs = Vec::new();
    for (name, spec) in ["first", "second"].into_iter().zip(&specs) {
        let overlay = sandbox.join(format!("{name}/.gremlins"));
        fs::create_dir_all(&overlay).unwrap();
        fs::write(
            overlay.join("settings.yaml"),
            format!("default-model-by-stage:\n  run: {spec}\n"),
        )
        .unwrap();
        let path = overlay.join("project.json");
        fs::write(
            &path,
            serde_json::to_vec(&json!({"stages": [
                {"name": "run", "type": "agent", "prompt": ["Say ok"]}
            ]}))
            .unwrap(),
        )
        .unwrap();
        let id = launch(&registry, &path, None).await;
        let user_config = crate::config::global_config().unwrap();
        assert_eq!(user_config.default_model(), Some("openai/true"));
        assert!(!user_config.default_model_by_stage().0.contains_key("run"));
        let pin = AttemptPin::select(&id);
        runs.push((id, pin, overlay));
    }
    assert_eq!(scripts[0].requests().len(), 1);
    assert_eq!(scripts[1].requests().len(), 1);
    let (id, launch_pin, overlay) = &runs[0];
    fs::write(
        overlay.join("settings.yaml"),
        format!("default-model-by-stage:\n  run: {}\n", specs[2]),
    )
    .unwrap();
    let response = handle_resume(&json!({"id": id, "stage": "run"}), &registry).await;
    assert_eq!(response["type"], "ok", "{response}");
    drained(&registry, id).await;
    assert_eq!(scripts[2].requests().len(), 1);
    let current_pin = AttemptPin::select(id);
    fs::write(overlay.join("settings.yaml"), "paths: {}\n").unwrap();
    let launch_before = launch_pin.record_snapshot();
    let current_before = current_pin.record_snapshot();
    let response = handle_resume(&json!({"id": id, "stage": "run"}), &registry).await;
    assert_eq!(response["type"], "error", "{response}");
    assert_eq!(AttemptPin::select(id), current_pin);
    assert_eq!(launch_pin.record_snapshot(), launch_before);
    assert_eq!(current_pin.record_snapshot(), current_before);
}

async fn child_context(explicit: bool) {
    let sandbox = Sandbox::new();
    let mut enclosing = json!({
        "name": "enclosing", "type": "sequence",
        "task-models": {"Scout": "openai/enclosing-scout"},
        "body": [{"name": "fanout", "type": "parallel",
            "task-models": {"Implement": "openai/parallel-implement"},
            "body": [
                {"name": "branch", "type": "exec", "options": {"cmds": ["false"]}},
                {"name": "sibling", "type": "exec", "options": {"cmds": ["false"]}}
            ]}]
    });
    if explicit {
        enclosing["model"] = json!("openai/enclosing");
    }
    let path = source(
        &sandbox,
        json!({
            "default_model": "openai/true",
            "default_task_models": {"Scout": "openai/default-scout"},
            "stages": [enclosing,
                {"name": "outside", "type": "exec", "options": {"cmds": ["true"]}}]
        }),
    );
    let (registry, _shutdown) = spawn_test_actor().await;
    let parent_id = launch(&registry, &path, None).await;
    let child_id = format!("{parent_id}.fanout.1.branch");
    let sibling_id = format!("{parent_id}.fanout.1.sibling");
    let parent = AttemptPin::select(&parent_id);
    let sibling = AttemptPin::select(&sibling_id);
    let branch_pin = AttemptPin::select(&child_id);
    let parent_before = (parent.record_snapshot(), parent.definition_mirror());
    let sibling_before = (sibling.record_snapshot(), sibling.definition_mirror());
    let before: Value = serde_json::from_slice(&branch_pin.definition_mirror()).unwrap();
    assert_eq!(before["stages"].as_array().unwrap().len(), 1);
    assert_eq!(before["stages"][0]["name"], "branch");
    let context =
        branch_pin.enclosing_values("openai/enclosing-scout", "openai/parallel-implement");
    branch_pin.set_stopped();
    resume(&registry, &child_id, Some("openai/replacement")).await;
    assert_eq!(AttemptPin::select(&child_id), branch_pin);
    let mut expected = before;
    expected["default_model"] = json!("openai/replacement");
    expected["resolved_model_selection"] = json!({
        "requested": "openai/replacement", "default_model": "openai/replacement",
        "stage_models_exact": {}, "stage_models_prefix": {}, "task_models": null
    });
    let snapshot = branch_pin.definition_mirror();
    assert_eq!(
        serde_json::from_slice::<Value>(&snapshot).unwrap(),
        expected
    );
    branch_pin.set_stopped();
    resume(&registry, &child_id, None).await;
    assert_eq!(AttemptPin::select(&child_id), branch_pin);
    assert_eq!(branch_pin.definition_mirror(), snapshot);
    assert_eq!(
        branch_pin.enclosing_values("openai/enclosing-scout", "openai/parallel-implement"),
        context
    );
    let claim = registry.claim_inactive_run(&child_id).await.unwrap();
    let mut worker = Gremlin::open_claimed(&claim).unwrap();
    assert_eq!(worker.model_override.as_deref(), Some("openai/replacement"));
    assert_eq!(
        worker.enclosing_model.as_ref().map(ToString::to_string),
        explicit.then(|| "model://openai/enclosing".to_owned())
    );
    assert_eq!(
        worker.enclosing_task_models.as_ref().unwrap()["Scout"],
        "openai/enclosing-scout"
    );
    assert_eq!(
        worker.enclosing_task_models.as_ref().unwrap()["Implement"],
        "openai/parallel-implement"
    );
    worker.init_runtime(None).await.unwrap();
    let branch = worker.definition.next_stage().await.unwrap();
    assert_eq!(branch.name(), "branch");
    let selected = worker
        .resolve_client(&branch, worker.enclosing_model.as_ref())
        .unwrap();
    assert_eq!(selected.to_string(), "model://openai/replacement");
    assert!(matches!(
        worker.definition.next_stage().await.unwrap(),
        ExecutorStage::Done
    ));
    assert_eq!(
        (parent.record_snapshot(), parent.definition_mirror()),
        parent_before
    );
    assert_eq!(
        (sibling.record_snapshot(), sibling.definition_mirror()),
        sibling_before
    );
    drop(worker);
    drop(claim);
}

#[tokio::test]
async fn resume_parallel_child_preserves_explicit_enclosing_model_and_task_context() {
    child_context(true).await;
}

#[tokio::test]
async fn resume_parallel_child_replaces_fallback_without_expanding_branch_scope() {
    child_context(false).await;
}

#[tokio::test]
async fn resume_model_replaces_launch_profile_stage_rules_on_flagless_reload() {
    let sandbox = Sandbox::with_config(Some(
        r#"
model-profiles:
  launch:
    model: openai/true
    model-by-stage:
      mapped: openai/launch-mapped
      'prefix*': openai/launch-prefix
  replacement:
    model: openai/replacement
    model-by-stage:
      mapped: openai/unwanted
"#,
    ));
    let path = source(
        &sandbox,
        json!({"default_model": "openai/true", "stages": [
            {"name": "mapped", "type": "exec", "options": {"cmds": ["false"]}},
            {"name": "prefix-leaf", "type": "exec", "options": {"cmds": ["true"]}},
            {"name": "fallback", "type": "exec", "options": {"cmds": ["true"]}},
            {"name": "explicit", "type": "exec", "model": "openai/explicit", "options": {"cmds": ["true"]}}
        ]}),
    );
    let (registry, _shutdown) = spawn_test_actor().await;
    let id = launch(&registry, &path, Some("profile/launch")).await;
    let pin = AttemptPin::select(&id);
    // Missing selection derives from the override; empty selection does not.
    pin.seed_selection_profile(None);
    let claim = registry.claim_inactive_run(&id).await.unwrap();
    let mut legacy_worker = Gremlin::open_claimed(&claim).unwrap();
    legacy_worker.install_config(crate::config::init_global().unwrap());
    assert_eq!(
        legacy_worker.runtime_config.profile_stage_models_exact["mapped"],
        "openai/launch-mapped"
    );
    drop(legacy_worker);
    drop(claim);
    pin.seed_selection_profile(Some(""));
    let claim = registry.claim_inactive_run(&id).await.unwrap();
    let mut empty_worker = Gremlin::open_claimed(&claim).unwrap();
    empty_worker.install_config(crate::config::init_global().unwrap());
    assert!(!empty_worker
        .runtime_config
        .profile_stage_models_exact
        .contains_key("mapped"));
    drop(empty_worker);
    drop(claim);
    pin.seed_selection_profile(Some("profile/launch"));
    pin.set_stopped();
    resume(&registry, &id, Some("profile/replacement")).await;
    assert_eq!(AttemptPin::select(&id), pin);
    pin.assert_null_selection_profile();
    let claim = registry.claim_inactive_run(&id).await.unwrap();
    let mut flagged = Gremlin::open_claimed(&claim).unwrap();
    flagged.install_config(crate::config::init_global().unwrap());
    flagged.init_runtime(None).await.unwrap();
    for expected in [
        "openai/unwanted",
        "openai/replacement",
        "openai/replacement",
        "openai/replacement",
    ] {
        let stage = flagged.definition.next_stage().await.unwrap();
        flagged
            .enter_cursor(&[], crate::executor::gremlin::cursor_frame(&stage))
            .unwrap();
        assert_eq!(
            flagged.resolve_client(&stage, None).unwrap().to_string(),
            crate::model_uri::ModelURI::parse(expected)
                .unwrap()
                .to_string()
        );
    }
    drop(flagged);
    drop(claim);
    let snapshot = pin.definition_mirror();
    pin.set_stopped();
    resume(&registry, &id, None).await;
    assert_eq!(AttemptPin::select(&id), pin);
    assert_eq!(pin.definition_mirror(), snapshot);
    let claim = registry.claim_inactive_run(&id).await.unwrap();
    let mut worker = Gremlin::open_claimed(&claim).unwrap();
    worker.install_config(crate::config::init_global().unwrap());
    assert_eq!(worker.model_override.as_deref(), Some("openai/replacement"));
    worker.init_runtime(None).await.unwrap();
    for expected in [
        "openai/unwanted",
        "openai/replacement",
        "openai/replacement",
        "openai/replacement",
    ] {
        let stage = worker.definition.next_stage().await.unwrap();
        worker
            .enter_cursor(&[], crate::executor::gremlin::cursor_frame(&stage))
            .unwrap();
        assert_eq!(
            worker.resolve_client(&stage, None).unwrap().to_string(),
            crate::model_uri::ModelURI::parse(expected)
                .unwrap()
                .to_string()
        );
    }
    drop(worker);
    drop(claim);
}
