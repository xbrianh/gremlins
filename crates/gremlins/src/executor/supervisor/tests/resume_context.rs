//! Persisted child programs retain scope and selection context across resume.
#![allow(clippy::await_holding_lock)]

use super::{spawn_test_actor, TestRegistry};
use crate::clients::agent::scripted::{named_mock, reply_turn, ScriptedBackend};
use crate::clients::client::install_test_backend;
use crate::executor::gremlin::Attempt;
use crate::executor::state;
use crate::executor::supervisor::{handle_launch, handle_resume};
use crate::executor::test_harness::ResumeFixture;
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

pub(super) fn initial_cursor(fixture: &ResumeFixture, name: &str) -> Value {
    let definition = crate::definition::StaticDefinition::from_expanded_bytes(
        &fixture.read_definition().unwrap(),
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
        let pin = Attempt::select(&id);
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
    let current_pin = Attempt::select(id);
    fs::write(overlay.join("settings.yaml"), "paths: {}\n").unwrap();
    let launch_before = launch_pin.record_snapshot();
    let current_before = current_pin.record_snapshot();
    let response = handle_resume(&json!({"id": id, "stage": "run"}), &registry).await;
    assert_eq!(response["type"], "error", "{response}");
    assert_eq!(Attempt::select(id), current_pin);
    assert_eq!(launch_pin.record_snapshot(), launch_before);
    assert_eq!(current_pin.record_snapshot(), current_before);
}
