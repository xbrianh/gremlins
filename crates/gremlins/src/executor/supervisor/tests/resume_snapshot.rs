//! Resume reuses the run's definition snapshot.
#![allow(clippy::await_holding_lock)]

use super::{test_registry, TestRegistry};
use crate::definition::StaticDefinition;
use crate::executor::gremlin::Attempt;
use crate::executor::gremlin::Gremlin;
use crate::executor::supervisor::handle_resume;
use crate::executor::test_harness::ResumeFixture;
use crate::test_support::Sandbox;
use serde_json::{json, Value};
use std::fs;
use std::path::Path;
use std::time::Duration;

const ID: &str = "gr-resume-snapshot";
const SOURCE: &str = r#"{
  "default_model": "openai/true",
  "default_task_models": { "Scout": "openai/original-scout" },
  "stages": [
    { "name": "pinned", "type": "exec", "model": "openai/true", "options": { "cmds": ["true"] },
      "task-models": { "Implement": "openai/original-implement" } },
    { "name": "run", "type": "exec", "options": { "cmds": ["true"] } }
  ]
}"#;

async fn seed(sandbox: &Sandbox) -> ResumeFixture {
    let project = sandbox.join("project");
    fs::create_dir_all(project.join(".gremlins")).unwrap();
    let source = project.join(".gremlins/demo.json");
    fs::write(&source, SOURCE).unwrap();
    let definition =
        StaticDefinition::from_source_file(&source, None, &crate::config::Config::default())
            .unwrap();
    let dir = ResumeFixture::new(sandbox, ID).await;
    dir.write_definition(&serde_json::to_vec(&definition.to_expanded_json()).unwrap())
        .await
        .unwrap();
    dir.write_checkpoint(
        json!({
            "id": ID, "kind": "demo", "project_root": project,
            "definition_path": source, "workdir": "", "status": "stopped",
            "stage": "run", "attempt": "original",
            "cursor": super::resume_context::initial_cursor(&dir, "run").await,
            "progress_history_complete": true,
            "stage_inputs": {}, "metadata": { "acceptance": "keep" }
        })
        .as_object()
        .unwrap(),
    )
    .await
    .unwrap();
    crate::executor::gremlin::Gremlin::commit_fixture_entry(
        ID,
        super::resume_context::initial_cursor(&dir, "run").await,
    )
    .await
    .unwrap();
    dir.write_finished(b"original").await.unwrap();
    dir
}

async fn seeded_attempt() -> (Sandbox, ResumeFixture) {
    let sandbox = Sandbox::new();
    let dir = seed(&sandbox).await;
    (sandbox, dir)
}

async fn rejected_response(registry: &TestRegistry, request: &Value) -> Value {
    let response = handle_resume(request, registry).await;
    assert_eq!(response["type"], "error", "{request}: {response}");
    assert!(
        !registry.contains_run(ID).await,
        "failed resume launched a worker"
    );
    response
}

struct AttemptBytes {
    state: Vec<u8>,
    definition: Vec<u8>,
}

impl AttemptBytes {
    async fn read(dir: &ResumeFixture) -> Self {
        Self {
            state: dir.read_checkpoint().await,
            definition: dir.read_definition().await.unwrap(),
        }
    }
    async fn assert_unchanged(&self, dir: &ResumeFixture) {
        assert_eq!(dir.read_checkpoint().await, self.state);
        assert_eq!(dir.read_definition().await.unwrap(), self.definition);
    }
}

async fn drained_run(registry: &TestRegistry, id: &str) {
    tokio::time::timeout(Duration::from_secs(10), async {
        while registry.contains_run(id).await {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("resumed worker did not finish");
}

async fn resume_with(registry: &TestRegistry, request: Value) {
    let response = handle_resume(&request, registry).await;
    assert_eq!(response["type"], "ok", "{response}");
    assert_eq!(response["id"], request["id"]);
    assert_eq!(response["requested_stage"], request["stage"]);
    drained_run(registry, request["id"].as_str().unwrap()).await;
}

fn write_json(path: impl AsRef<Path>, value: &impl serde::Serialize) {
    fs::write(path, serde_json::to_vec(value).unwrap()).unwrap();
}

async fn definition(dir: &ResumeFixture) -> Value {
    serde_json::from_slice(&dir.read_definition().await.unwrap()).unwrap()
}

#[tokio::test]
async fn handle_resume_waits_for_id_lock() {
    let (_sandbox, _dir) = seeded_attempt().await;
    let (registry, _shutdown) = test_registry().await;
    let request = json!({"id": ID});
    let lock = registry.acquire_id_lock(ID).await;
    let resume = handle_resume(&request, &registry);
    tokio::pin!(resume);
    assert!(futures::poll!(&mut resume).is_pending());
    drop(lock);
    let response = resume.await;
    assert_eq!(response["type"], "ok", "{response}");
    assert_eq!(response["id"], ID);
    drained_run(&registry, ID).await;
}

#[tokio::test]
async fn stage_resume_validates_the_snapshot() {
    let (_sandbox, dir) = seeded_attempt().await;
    let mut snapshot = definition(&dir).await;
    snapshot.as_object_mut().unwrap().remove("default_model");
    dir.write_definition(&serde_json::to_vec(&snapshot).unwrap())
        .await
        .unwrap();
    let before = AttemptBytes::read(&dir).await;
    let attempts = dir.attempts().await;
    let (registry, _shutdown) = test_registry().await;
    rejected_response(&registry, &json!({"id": ID, "stage": "run"})).await;
    before.assert_unchanged(&dir).await;
    assert_eq!(dir.attempts().await, attempts);
    assert_eq!(dir.read_finished().await.unwrap(), b"original");
}

#[tokio::test]
async fn resume_corrupt_bail_record_does_not_publish_or_dispatch() {
    let (_sandbox, dir) = seeded_attempt().await;
    let before: Value = serde_json::from_slice(&dir.read_checkpoint().await).unwrap();
    let attempt = before["attempt"].as_str().unwrap();
    dir.write_diagnostic(attempt, b"corrupt").await.unwrap();
    let (registry, _shutdown) = test_registry().await;
    let response = rejected_response(&registry, &json!({"id": ID})).await;
    assert!(response.to_string().contains("failed to read bail record"));
    assert_eq!(
        serde_json::from_slice::<Value>(&dir.read_checkpoint().await).unwrap(),
        before
    );
}

fn assert_inherited_input_validation(snapshot: &Value) {
    let mut missing_inputs = snapshot.clone();
    let fields = missing_inputs.as_object_mut().unwrap();
    fields.remove("inherited_artifact_inputs");
    // The explicit input list must not weaken validation of unrelated consumers.
    let mut unknown = snapshot.clone();
    unknown["stages"][0]["interpolation"]["inputs"]["diff"] =
        json!("content(\"artifact://never-produced.txt\")");
    for (invalid, missing) in [
        (missing_inputs, "diff.txt"),
        (unknown, "never-produced.txt"),
    ] {
        let bytes = serde_json::to_vec(&invalid).unwrap();
        let error = StaticDefinition::from_expanded_bytes(&bytes).unwrap_err();
        assert!(error.to_string().contains(missing), "{missing}: {error}");
    }
}

async fn launched_inherited_branch(sandbox: &Sandbox) -> (TestRegistry, String) {
    use crate::executor::supervisor::handle_launch;

    let path = sandbox.join("project/.gremlins/inherited.json");
    fs::create_dir_all(path.parent().unwrap()).unwrap();
    write_json(
        &path,
        &json!({
            "default_model": "openai/true",
            "stages": [
                {"name": "produce", "type": "exec",
                 "interpolation": {"outputs": {"diff": "artifact://diff.txt"}},
                 "options": {"cmds": ["printf 'prior diff' > {diff}"]}},
                {"name": "fanout", "type": "parallel", "body": [
                    {"name": "branch", "type": "exec",
                     "interpolation": {"inputs": {"diff": "content(\"artifact://diff.txt\")"}},
                     "options": {"cmds": ["test \"{diff}\" = 'prior diff' && test -f resume-ready"]}}
                ]}
            ]
        }),
    );
    let (registry, _shutdown) = test_registry().await;
    let response = handle_launch(
        &json!({"definition": path, "project_root": sandbox.join("project")}),
        &registry,
    )
    .await;
    assert_eq!(response["type"], "ok", "{response}");
    let parent_id = response["id"].as_str().unwrap();
    drained_run(&registry, parent_id).await;

    (registry, format!("{parent_id}.fanout.1.branch"))
}

#[tokio::test]
async fn resume_parallel_branch_preserves_actual_inherited_artifact_inputs() {
    let sandbox = Sandbox::new();
    let (registry, child_id) = launched_inherited_branch(&sandbox).await;
    let lock = registry.lock_inactive(&child_id).await.unwrap();
    let mut child = Gremlin::open(&child_id).await.unwrap();
    let original = Attempt::select(&child_id).await;
    child.assert_attempt(&original).await;
    let snapshot: Value = serde_json::from_slice(&original.read_definition().await).unwrap();
    assert_eq!(snapshot["stages"].as_array().unwrap().len(), 1);
    assert_eq!(snapshot["stages"][0]["name"], "branch");
    let inputs = snapshot["inherited_artifact_inputs"]
        .as_array()
        .expect("child snapshot must declare its actual inherited inputs");
    assert!(inputs.contains(&json!("artifact://diff.txt")));
    child
        .assert_artifact_text("artifact://diff.txt", "prior diff")
        .await;
    let initialized = child.init_runtime(None).await;
    initialized.expect("branch snapshot must reopen without the producer stage");

    assert_inherited_input_validation(&snapshot);

    drop(child);
    drop(lock);

    original.arrange_branch_resume_ready().await;
    resume_with(&registry, json!({"id": child_id})).await;
    let _lock = registry.lock_inactive(&child_id).await.unwrap();
    let reopened = Gremlin::open(&child_id).await.unwrap();
    let selected = Attempt::select(&child_id).await;
    assert_eq!(selected, original);
    reopened.assert_attempt(&selected).await;
    assert_eq!(reopened.status_view().await.unwrap().status, "done");
    reopened
        .assert_artifact_text("artifact://diff.txt", "prior diff")
        .await;
}

#[tokio::test]
async fn ordinary_resume_cannot_certify_incomplete_publication_history_for_rewind() {
    let (_sandbox, dir) = seeded_attempt().await;
    let mut recorded: Value = serde_json::from_slice(&dir.read_checkpoint().await).unwrap();
    recorded
        .as_object_mut()
        .unwrap()
        .remove("progress_history_complete");
    dir.overwrite_checkpoint(&serde_json::to_vec(&recorded).unwrap())
        .await
        .unwrap();

    let (registry, _shutdown) = test_registry().await;
    resume_with(&registry, json!({"id": ID})).await;
    assert_eq!(dir.attempts().await.len(), 1);
    assert!(
        serde_json::from_slice::<Value>(&dir.read_checkpoint().await)
            .unwrap()
            .get("progress_history_complete")
            .is_none()
    );
    Attempt::select(ID)
        .await
        .assert_nonempty_materialized_history()
        .await;

    let before = AttemptBytes::read(&dir).await;
    let attempts = dir.attempts().await;
    let response = rejected_response(&registry, &json!({"id": ID, "stage": "run"})).await;
    assert!(response["message"]
        .as_str()
        .unwrap()
        .contains("publication provenance"));
    before.assert_unchanged(&dir).await;
    assert_eq!(dir.attempts().await, attempts);
}
