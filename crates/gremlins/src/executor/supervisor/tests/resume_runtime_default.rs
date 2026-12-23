//! Resume must accept snapshots whose default comes only from runtime config.
#![allow(clippy::await_holding_lock)]

use super::{spawn_test_actor, TestRegistry};
use crate::config;
use crate::executor::gremlin::Gremlin;
use crate::executor::state::marker_fixture;
use crate::executor::state::{self, AttemptPin};
use crate::executor::supervisor::handle_resume;
use crate::test_support::Sandbox;
use serde_json::{json, Value};
use std::fs;
use std::path::{Path, PathBuf};
use std::time::Duration;

const ID: &str = "gr-resume-runtime-default";
const CONFIGURED: &str = "model://openai/true";
const REPLACEMENT: &str = "model://openai/replacement";

fn read_json(path: impl AsRef<Path>) -> Value {
    serde_json::from_slice(&fs::read(path).unwrap()).unwrap()
}

fn seed(sandbox: &Sandbox) -> PathBuf {
    let project = sandbox.join("project");
    fs::create_dir_all(project.join(".gremlins")).unwrap();
    let source = project.join(".gremlins/demo.json");
    fs::write(&source, "not a definition").unwrap();
    let dir = sandbox.join(format!("state/{ID}-0001"));
    fs::create_dir_all(dir.join("artifacts")).unwrap();
    fs::write(
        dir.join("definition.json"),
        serde_json::to_vec(&json!({
            "default_task_models": { "Scout": "openai/original-scout" },
            "stages": [
                { "name": "pinned", "type": "exec", "model": "openai/true",
                  "options": { "cmds": ["true"] } },
                { "name": "run", "type": "exec", "options": { "cmds": ["true"] } }
            ]
        }))
        .unwrap(),
    )
    .unwrap();
    state::write_state(
        &dir,
        json!({
            "id": ID, "kind": "demo", "project_root": project,
            "definition_path": source, "workdir": "", "status": "stopped",
            "stage": "run", "attempt": "original", "stage_inputs": {},
            "cursor": super::resume_context::initial_cursor(&dir, "run"),
            "progress_history_complete": true,
            "metadata": { "acceptance": "keep" }
        })
        .as_object()
        .unwrap(),
    )
    .unwrap();
    let alias = dir.join("definition.json");
    let bytes = fs::read(&alias).unwrap();
    fs::remove_file(&alias).unwrap();
    crate::executor::gremlin::publication::initialize(
        &state::FileSystemStateStore::from_path(dir.clone()),
        &bytes,
    )
    .unwrap();
    crate::executor::gremlin::Gremlin::commit_fixture_entry(
        ID,
        super::resume_context::initial_cursor(&dir, "run"),
    )
    .unwrap();
    marker_fixture::write_finished_bytes(&dir, b"original").unwrap();
    dir
}

async fn drained(registry: &TestRegistry) {
    tokio::time::timeout(Duration::from_secs(10), async {
        while registry.contains_run(ID).await {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("resumed worker did not finish");
}

async fn assert_runtime_default_replaced(stage: Option<&str>) {
    let sandbox = Sandbox::with_config(Some("default-model: openai/true\n"));
    let settings = config::init_global().unwrap();
    let parent = seed(&sandbox);
    let parent_pin = AttemptPin::select(ID);
    assert!(read_json(parent.join("definition.json"))
        .get("default_model")
        .is_none());
    assert!(read_json(parent.join("state.json"))
        .get("model_override")
        .is_none());

    let (registry, _shutdown) = spawn_test_actor().await;
    let claim = registry.claim_inactive_run(ID).await.unwrap();
    let mut original = Gremlin::open_claimed(&claim).unwrap();
    original.install_config(settings);
    assert!(original.model_override.is_none());
    original.init_runtime(None).await.unwrap();
    assert_eq!(
        original
            .definition
            .default_model()
            .expect("initialized runtime must have a default model")
            .to_string(),
        CONFIGURED
    );
    assert_eq!(original.status_view().model, CONFIGURED);
    drop(original);
    drop(claim);
    let parent_state = fs::read(parent.join("state.json")).unwrap();
    let parent_definition = fs::read(parent.join("definition.json")).unwrap();
    assert!(read_json(parent.join("definition.json"))
        .get("default_model")
        .is_none());
    assert!(read_json(parent.join("state.json"))
        .get("model_override")
        .is_none());

    let mut request = json!({ "id": ID, "model": REPLACEMENT });
    if let Some(stage) = stage {
        request["stage"] = json!(stage);
    }
    let response = handle_resume(&request, &registry).await;
    assert_eq!(response["type"], "ok", "{response}");
    drained(&registry).await;

    let claim = registry.claim_inactive_run(ID).await.unwrap();
    let mut worker = Gremlin::open_claimed(&claim).unwrap();
    let pin = AttemptPin::select(ID);
    worker.assert_attempt_pin(&pin);
    pin.assert_model_selection(REPLACEMENT, REPLACEMENT, &json!({"acceptance":"keep"}));
    pin.assert_done();
    let mut expected: Value = serde_json::from_slice(&parent_definition).unwrap();
    expected["default_model"] = json!(REPLACEMENT);
    expected["resolved_model_selection"] = json!({
        "requested": REPLACEMENT,
        "default_model": REPLACEMENT,
        "stage_models_exact": {},
        "stage_models_prefix": {},
        "task_models": null
    });
    assert_eq!(
        serde_json::from_slice::<Value>(&pin.definition_mirror()).unwrap(),
        expected
    );
    assert_eq!(worker.model_override.as_deref(), Some(REPLACEMENT));
    worker.init_runtime(None).await.unwrap();
    assert_eq!(
        worker
            .definition
            .default_model()
            .expect("resumed worker must have a default model")
            .to_string(),
        REPLACEMENT
    );
    let pinned = worker.definition.next_stage().await.unwrap();
    assert_eq!(pinned.model().unwrap().to_string(), CONFIGURED);
    assert_eq!(
        worker.resolve_client(&pinned, None).unwrap().to_string(),
        REPLACEMENT
    );
    let unpinned = worker.definition.next_stage().await.unwrap();
    assert_eq!(unpinned.name(), "run");
    assert!(unpinned.model().is_none());
    assert_eq!(
        worker.resolve_client(&unpinned, None).unwrap().to_string(),
        REPLACEMENT
    );

    let attempts = fs::read_dir(sandbox.join("state")).unwrap().count();
    if stage.is_some() {
        assert_ne!(pin, parent_pin);
        assert_eq!(attempts, 2);
        assert_eq!(fs::read(parent.join("state.json")).unwrap(), parent_state);
        assert_eq!(
            fs::read(parent.join("definition.json")).unwrap(),
            parent_definition
        );
        assert_eq!(
            String::from_utf8(marker_fixture::read_finished_bytes(&parent).unwrap()).unwrap(),
            "original"
        );
    } else {
        assert_eq!(pin, parent_pin);
        assert_eq!(attempts, 1, "ordinary resume must not fork");
    }
    drop(worker);
    drop(claim);
}

#[tokio::test]
async fn resume_model_replaces_runtime_config_default_without_snapshot_or_state_override() {
    assert_runtime_default_replaced(None).await;
}

#[tokio::test]
async fn resume_stage_model_replaces_runtime_config_default_and_preserves_parent() {
    assert_runtime_default_replaced(Some("run")).await;
}
