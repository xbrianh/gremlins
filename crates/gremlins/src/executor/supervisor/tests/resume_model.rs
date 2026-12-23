//! Resume model overrides must change the persisted program, not just a live handle.
#![allow(clippy::await_holding_lock)]

use super::{spawn_test_actor, TestRegistry};
use crate::config;
use crate::definition::{ExecutorStage, GremlinDefinition, StaticDefinition};
use crate::executor::gremlin::Gremlin;
use crate::executor::state::{self, AttemptPin, ResumeFixture};
use crate::executor::supervisor::handle_resume;
use crate::test_support::Sandbox;
use serde_json::{json, Value};
use std::fs;
use std::path::Path;
use std::time::Duration;

type WriteFailure = Option<&'static str>;

const ID: &str = "gr-resume-model";
const SOURCE: &str = r#"{
  "default_model": "openai/true",
  "default_task_models": { "Scout": "openai/original-scout" },
  "stages": [
    { "name": "pinned", "type": "exec", "model": "openai/true", "options": { "cmds": ["true"] },
      "task-models": { "Implement": "openai/original-implement" } },
    { "name": "run", "type": "exec", "options": { "cmds": ["true"] } }
  ]
}"#;

const REPLACEMENT: &str = "openai/replacement";

const REPLACEMENT_PROFILE: &str = r#"
model-profiles:
  replacement:
    model: '  openai/replacement?temperature=0.2,reasoning_effort=high  '
    task-models:
      Scout: openai/replacement-scout
    model-by-stage:
      pinned: openai/replacement-stage
      'pin*': openai/replacement-prefix
"#;

fn selected_revision(fixture: &ResumeFixture) -> String {
    let store = fixture.open_history();
    let state = crate::executor::gremlin::materialize_history(store.as_ref());
    drop(store);
    state["definition_revision"].as_str().unwrap().to_owned()
}

fn seed(sandbox: &Sandbox) -> ResumeFixture {
    let project = sandbox.join("project");
    fs::create_dir_all(project.join(".gremlins")).unwrap();
    let source = project.join(".gremlins/demo.json");
    fs::write(&source, SOURCE).unwrap();
    let definition =
        StaticDefinition::from_source_file(&source, None, &crate::config::Config::default())
            .unwrap();
    let dir = ResumeFixture::new(sandbox.path(), ID);
    dir.write_alias(&definition.serialize().unwrap()).unwrap();
    dir.write_checkpoint(
        json!({
            "id": ID, "kind": "demo", "project_root": project,
            "definition_path": source, "workdir": "", "status": "stopped",
            "stage": "run", "attempt": "original", "model_override": "openai/true",
            "cursor": super::resume_context::initial_cursor(&dir, "run"),
            "progress_history_complete": true,
            "stage_inputs": {}, "metadata": { "acceptance": "keep" }
        })
        .as_object()
        .unwrap(),
    )
    .unwrap();
    super::resume_context::initialize_fixture(&dir);
    crate::executor::gremlin::Gremlin::commit_fixture_entry(
        ID,
        super::resume_context::initial_cursor(&dir, "run"),
    )
    .unwrap();
    dir.write_finished(b"original").unwrap();
    dir
}

fn seeded_attempt() -> (Sandbox, ResumeFixture) {
    let sandbox = Sandbox::new();
    let dir = seed(&sandbox);
    (sandbox, dir)
}

fn request(model: &str, stage: Option<&str>) -> Value {
    let mut request = json!({"id": ID, "model": model});
    if let Some(stage) = stage {
        request["stage"] = json!(stage);
    }
    request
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

async fn rejected(registry: &TestRegistry, request: &Value, failure: WriteFailure) {
    state::set_resume_write_failure(failure);
    rejected_response(registry, request).await;
    state::set_resume_write_failure(None);
}

fn settings(sandbox: &Sandbox, source: &str) {
    fs::create_dir_all(sandbox.join("config")).unwrap();
    fs::write(sandbox.join("config/settings.yaml"), source).unwrap();
}

fn patch(dir: &ResumeFixture, change: impl FnOnce(&mut Value)) {
    let mut data: Value = serde_json::from_slice(&dir.read_checkpoint()).unwrap();
    change(&mut data);
    dir.write_checkpoint(data.as_object().unwrap()).unwrap();
}

fn corrupt_source(sandbox: &Sandbox) {
    let source = sandbox.join("project/.gremlins/demo.json");
    fs::write(source, "not a definition").unwrap();
}

struct AttemptBytes {
    state: Vec<u8>,
    definition: Vec<u8>,
}
impl AttemptBytes {
    fn read(dir: &ResumeFixture) -> Self {
        Self {
            state: dir.read_checkpoint(),
            definition: dir.read_alias().unwrap(),
        }
    }
    fn assert_unchanged(&self, dir: &ResumeFixture) {
        assert_eq!(dir.read_checkpoint(), self.state);
        assert_eq!(dir.read_alias().unwrap(), self.definition);
    }
}

fn canonical(model: &str) -> String {
    let uri = crate::model_uri::ModelURI::parse(model).unwrap();
    uri.to_string()
}

fn assert_state_field(dir: &ResumeFixture, field: &str, expected: impl Into<Value>) {
    let state: Value = serde_json::from_slice(&dir.read_checkpoint()).unwrap();
    assert_eq!(state[field], expected.into());
}

fn assert_persisted_models(dir: &ResumeFixture, model: &str) {
    assert_state_field(dir, "model", canonical(model));
    assert_state_field(dir, "model_override", model);
}

fn assert_override(worker: &Gremlin, model: &str) {
    assert_eq!(worker.model_override.as_deref(), Some(model));
}

async fn initialize_worker(worker: &mut Gremlin, model: &str) {
    assert_override(worker, model);
    worker.init_runtime(None).await.unwrap();
    assert_default_model(worker, model);
}

async fn resume_with(registry: &TestRegistry, request: Value) {
    let response = handle_resume(&request, registry).await;
    assert_eq!(response["type"], "ok", "{response}");
    assert_eq!(response["id"], request["id"]);
    assert_eq!(response["requested_stage"], request["stage"]);
    drained_run(registry, request["id"].as_str().unwrap()).await;
}

#[tokio::test]
async fn handle_resume_waits_for_id_claim() {
    let (_sandbox, _dir) = seeded_attempt();
    let (registry, _shutdown) = spawn_test_actor().await;
    let request = request(REPLACEMENT, None);
    let claim = registry.acquire_id_lock(ID).await;
    let resume = handle_resume(&request, &registry);
    tokio::pin!(resume);
    assert!(futures::poll!(&mut resume).is_pending());
    drop(claim);
    let response = resume.await;
    assert_eq!(response["type"], "ok", "{response}");
    assert_eq!(response["id"], ID);
    drained_run(&registry, ID).await;
}

async fn resumed(request: Value) -> TestRegistry {
    let (registry, _shutdown) = spawn_test_actor().await;
    resume_with(&registry, request).await;
    registry
}

fn write_json(path: impl AsRef<Path>, value: &impl serde::Serialize) {
    fs::write(path, serde_json::to_vec(value).unwrap()).unwrap();
}

fn definition(dir: &ResumeFixture) -> Value {
    serde_json::from_slice(&dir.read_alias().unwrap()).unwrap()
}

fn selected_definition(mut snapshot: Value, requested: &str, concrete: &str) -> Value {
    snapshot["default_model"] = json!(concrete);
    snapshot["resolved_model_selection"] = json!({
        "requested": requested,
        "default_model": concrete,
        "stage_models_exact": {},
        "stage_models_prefix": {},
        "task_models": null
    });
    snapshot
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

async fn reject_models(dir: &ResumeFixture, model: &str, failure: WriteFailure) {
    for stage in [None, Some("run")] {
        reject_attempt(dir, request(model, stage), failure).await;
    }
}

async fn reject_attempt(dir: &ResumeFixture, request: Value, failure: WriteFailure) {
    let original = failure.map(|_| AttemptPin::select(ID));
    let before_state = dir.read_checkpoint();
    let before_definition = dir.read_alias().ok();
    let before_inode = dir.alias_inode();
    let before_entries = dir.entries();
    let (registry, _shutdown) = spawn_test_actor().await;
    rejected(&registry, &request, failure).await;
    assert_eq!(dir.read_checkpoint(), before_state);
    assert_eq!(dir.read_alias().ok(), before_definition);
    if failure == Some("metadata") {
        assert_eq!(
            dir.alias_inode(),
            before_inode,
            "precommit metadata failure must leave the alias inode intact"
        );
    }
    let actual = dir.entries();
    assert_eq!(actual, before_entries, "unexpected attempt publication");
    assert_eq!(dir.read_finished().unwrap(), b"original");
    if failure.is_some() {
        let claim = registry.claim_inactive_run(ID).await.unwrap();
        let mut worker = Gremlin::open_claimed(&claim).unwrap();
        initialize_worker(&mut worker, "openai/true").await;
        let selected = AttemptPin::select(ID);
        assert_eq!(selected, original.unwrap(), "original must remain latest");
        worker.assert_attempt_pin(&selected);
        assert_eq!(worker.status_view().status, "stopped");
        assert_selection_resolves(&mut worker, "openai/true").await;
    }
}

fn assert_default_model(worker: &Gremlin, model: &str) {
    let actual = worker
        .definition
        .default_model()
        .expect("resumed worker must have a default model")
        .to_string();
    assert_eq!(actual, canonical(model));
}

async fn pinned_stage(worker: &mut Gremlin) -> ExecutorStage {
    let pinned = worker.definition.next_stage().await.unwrap();
    assert_eq!(pinned.model().unwrap().to_string(), "model://openai/true");
    pinned
}

async fn unpinned_stage(worker: &mut Gremlin, concrete: &str) -> ExecutorStage {
    let stage = worker.definition.next_stage().await.unwrap();
    assert!(stage.model().is_none());
    assert_eq!(resolved(worker, &stage), canonical(concrete));
    stage
}

fn resolved(worker: &Gremlin, stage: &ExecutorStage) -> String {
    worker
        .enter_cursor(&[], crate::executor::gremlin::cursor_frame(stage))
        .unwrap();
    worker.resolve_client(stage, None).unwrap().to_string()
}

async fn assert_selection_resolves(worker: &mut Gremlin, concrete: &str) {
    let pinned = pinned_stage(worker).await;
    let selection = worker.runtime_config.resolved_model_selection.as_ref();
    let model = selection
        .map(|selection| selection.model_for_stage("pinned"))
        .unwrap_or("openai/true");
    assert_eq!(resolved(worker, &pinned), canonical(model));
    let stage = unpinned_stage(worker, concrete).await;
    assert_eq!(stage.name(), "run");
}

async fn retry_unchanged(dir: &ResumeFixture, registry: &TestRegistry, concrete: &str) {
    let snapshot = dir.read_alias().unwrap();
    let original_inode = dir.alias_inode().unwrap();
    let recovery_pending = dir.journal_exists();
    let cursor = super::resume_context::initial_cursor(dir, "run");
    patch(dir, |data| {
        data["status"] = json!("stopped");
        data["cursor"] = cursor;
    });
    resume_with(registry, json!({"id": ID})).await;
    assert_eq!(dir.read_alias().unwrap(), snapshot);
    let resumed_inode = dir.alias_inode().unwrap();
    assert_eq!(
        resumed_inode != original_inode,
        recovery_pending,
        "only committed recovery must replace the alias"
    );
    assert!(!dir.journal_exists());
    assert_state_field(dir, "model_override", concrete);
    let claim = registry.claim_inactive_run(ID).await.unwrap();
    let mut worker = Gremlin::open_claimed(&claim).unwrap();
    initialize_worker(&mut worker, concrete).await;
    assert_selection_resolves(&mut worker, concrete).await;
    assert_eq!(dir.entries().len(), 1, "flagless resume must not fork");
}

#[tokio::test]
async fn resume_model_persists_and_normal_worker_load_ignores_changed_source() {
    let (sandbox, dir) = seeded_attempt();
    let before = definition(&dir);
    corrupt_source(&sandbox);
    let registry = resumed(request(REPLACEMENT, None)).await;
    let expected = selected_definition(before, REPLACEMENT, REPLACEMENT);
    assert_eq!(definition(&dir), expected);
    let claim = registry.claim_inactive_run(ID).await.unwrap();
    let mut worker = Gremlin::open_claimed(&claim).unwrap();
    initialize_worker(&mut worker, REPLACEMENT).await;
    assert_eq!(worker.status_view().status, "done");
    assert_state_field(&dir, "metadata", json!({"acceptance": "keep"}));
    assert_eq!(dir.entries().len(), 1, "ordinary resume must not fork");
    assert_selection_resolves(&mut worker, REPLACEMENT).await;
    drop(worker);
    drop(claim);

    settings(&sandbox, "default-model: openai/false\n");
    config::init_global().unwrap();
    retry_unchanged(&dir, &registry, REPLACEMENT).await;
}

#[tokio::test]
async fn resume_padded_raw_model_persists_trimmed_without_losing_internal_spaces() {
    let (_sandbox, dir) = seeded_attempt();
    let registry = resumed(request(" \topenai/replacement \n", None)).await;
    assert_persisted_models(&dir, REPLACEMENT);
    assert_eq!(definition(&dir)["default_model"], REPLACEMENT);
    let claim = registry.claim_inactive_run(ID).await.unwrap();
    let mut worker = Gremlin::open_claimed(&claim).unwrap();
    initialize_worker(&mut worker, REPLACEMENT).await;
    assert_selection_resolves(&mut worker, REPLACEMENT).await;
    drop(worker);
    drop(claim);
    retry_unchanged(&dir, &registry, REPLACEMENT).await;
}

async fn assert_expanded_json_resume_before_runtime_failure(stage: Option<&str>) {
    let (sandbox, parent) = seeded_attempt();
    // Reuse the same stages and mappings, but exercise default-less expanded JSON.
    let mut before: Value = serde_json::from_str(SOURCE).unwrap();
    before.as_object_mut().unwrap().remove("default_model");
    before["bootstrap"] = json!({"env": "exit 37"});
    before["stages"][0]["options"]["extra"] = json!("keep pinned options");
    let snapshot = serde_json::to_vec(&before).unwrap();
    StaticDefinition::from_expanded_bytes(&snapshot, Some("openai/true"), None)
        .expect("old override must make the default-less baked snapshot valid");
    parent
        .write_archive(&selected_revision(&parent), &snapshot)
        .unwrap();
    parent.write_alias(&snapshot).unwrap();
    patch(&parent, |data| data["model"] = json!("openai/true"));
    corrupt_source(&sandbox);
    let original = AttemptBytes::read(&parent);
    let expected = selected_definition(before, REPLACEMENT, REPLACEMENT);
    let parent_pin = AttemptPin::select(ID);

    let registry = resumed(request(REPLACEMENT, stage)).await;

    let claim = registry.claim_inactive_run(ID).await.unwrap();
    let mut worker = Gremlin::open_claimed(&claim).unwrap();
    let resumed = AttemptPin::select(ID);
    worker.assert_attempt_pin(&resumed);
    resumed.assert_model_selection(REPLACEMENT, REPLACEMENT, &json!({"acceptance": "keep"}));
    assert_eq!(
        serde_json::from_slice::<Value>(&resumed.definition_mirror()).unwrap(),
        expected
    );
    assert!(
        worker.init_runtime(None).await.is_err(),
        "bootstrap.env must prevent successful runtime initialization"
    );
    if stage.is_some() {
        assert_ne!(resumed, parent_pin);
        assert_eq!(parent.entries().len(), 2);
        original.assert_unchanged(&parent);
        assert_eq!(parent.read_finished().unwrap(), b"original");
    } else {
        assert_eq!(resumed, parent_pin);
        assert_eq!(parent.entries().len(), 1);
    }
}

#[tokio::test]
async fn resume_expanded_json_without_default_model_persists_both_models_before_runtime_failure() {
    assert_expanded_json_resume_before_runtime_failure(None).await;
}

#[tokio::test]
async fn resume_stage_expanded_json_without_default_model_preserves_parent_before_runtime_failure()
{
    assert_expanded_json_resume_before_runtime_failure(Some("run")).await;
}

#[tokio::test]
async fn resume_profile_persists_options_and_full_task_and_stage_mappings() {
    let sandbox = Sandbox::with_config(Some("default-model: openai/true\n"));
    config::init_global().unwrap();
    settings(&sandbox, REPLACEMENT_PROFILE);
    let dir = seed(&sandbox);
    let mut expected = definition(&dir);
    let concrete = "openai/replacement?temperature=0.2,reasoning_effort=high";
    let registry = resumed(request("profile/replacement", None)).await;
    expected = selected_definition(expected, "profile/replacement", concrete);
    let selection = &mut expected["resolved_model_selection"];
    selection["stage_models_exact"] = json!({"pinned": "openai/replacement-stage"});
    selection["stage_models_prefix"] = json!({"pin": "openai/replacement-prefix"});
    selection["task_models"] = json!({"Scout": "openai/replacement-scout"});
    assert_eq!(definition(&dir), expected);
    assert_persisted_models(&dir, concrete);
    settings(
        &sandbox,
        "model-profiles:\n  replacement:\n    model: openai/false\n",
    );
    config::init_global().unwrap();
    retry_unchanged(&dir, &registry, concrete).await;
    let claim = registry.claim_inactive_run(ID).await.unwrap();
    let mut worker = Gremlin::open_claimed(&claim).unwrap();
    initialize_worker(&mut worker, concrete).await;
    let pinned = pinned_stage(&mut worker).await;
    assert_eq!(
        resolved(&worker, &pinned),
        canonical("openai/replacement-stage")
    );
    let selection = worker.runtime_config.resolved_model_selection.as_ref();
    let tasks = selection.unwrap().task_models.as_ref().unwrap();
    assert_eq!(tasks["Scout"], "openai/replacement-scout");
    let tasks = pinned.task_models().unwrap();
    assert_eq!(tasks["Implement"], "openai/original-implement");
    assert_eq!(definition(&dir), expected);
    unpinned_stage(&mut worker, concrete).await;
}

#[tokio::test]
async fn resume_stage_model_changes_only_fork_and_preserves_parent_bytes() {
    let (_sandbox, parent) = seeded_attempt();
    let original = AttemptBytes::read(&parent);
    let parent_pin = AttemptPin::select(ID);
    let registry = resumed(request("openai/fork", Some("run"))).await;
    original.assert_unchanged(&parent);
    assert!(parent.finished_exists());
    let claim = registry.claim_inactive_run(ID).await.unwrap();
    let mut worker = Gremlin::open_claimed(&claim).unwrap();
    initialize_worker(&mut worker, "openai/fork").await;
    let resumed = AttemptPin::select(ID);
    worker.assert_attempt_pin(&resumed);
    assert_ne!(resumed, parent_pin);
    let expected = selected_definition(definition(&parent), "openai/fork", "openai/fork");
    assert_eq!(
        serde_json::from_slice::<Value>(&resumed.definition_mirror()).unwrap(),
        expected
    );

    assert_eq!(parent.entries().len(), 2);
}

#[tokio::test]
async fn resume_invalid_models_and_unknown_stages_are_side_effect_free() {
    let (_sandbox, dir) = seeded_attempt();
    for model in [
        "",
        "not-a-model",
        "profile/missing",
        "model:/openai/oops",
        "openai/test?bad key=x",
    ] {
        reject_models(&dir, model, None).await;
    }
    let invalid = request("openai/new", Some("missing"));
    reject_attempt(&dir, invalid, None).await;
}

#[tokio::test]
async fn resume_unknown_provider_is_rejected_before_mutation() {
    let (_sandbox, dir) = seeded_attempt();
    for model in ["bogus/model", "model://bogus/model"] {
        assert!(crate::model_uri::ModelURI::parse(model).is_ok());
        reject_models(&dir, model, None).await;
    }
}

#[tokio::test]
async fn resume_ineligible_states_do_not_change_model_or_publish_attempt() {
    let (_sandbox, dir) = seeded_attempt();
    for status in ["running", "done", "starting", "unknown"] {
        patch(&dir, |data| data["status"] = json!(status));
        let invalid = request("openai/new", None);
        reject_attempt(&dir, invalid, None).await;
    }
    patch(&dir, |data| {
        data["status"] = json!("stopped");
        data["stage"] = json!("starting");
        data.as_object_mut().unwrap().remove("cursor");
    });
    let invalid = request("openai/new", None);
    reject_attempt(&dir, invalid, None).await;
}

#[tokio::test(flavor = "current_thread")]
async fn resume_model_state_write_failure_does_not_replace_snapshot_or_start_worker() {
    let (_sandbox, dir) = seeded_attempt();
    reject_models(&dir, "openai/new", Some("metadata")).await;
    // Ordinary resume journal cleanup happens after durable checkpoint publication.
    let (registry, _shutdown) = spawn_test_actor().await;
    state::set_resume_write_failure(Some("journal-removal"));
    resume_with(&registry, request("openai/new", None)).await;
    state::set_resume_write_failure(None);
    let committed = dir.read_alias().unwrap();
    assert_state_field(&dir, "model_override", "openai/new");
    let selection = &definition(&dir)["resolved_model_selection"];
    assert_eq!(selection["requested"], "openai/new");
    assert!(dir.journal_exists());
    retry_unchanged(&dir, &registry, "openai/new").await;
    assert!(!dir.journal_exists());
    assert_eq!(dir.read_alias().unwrap(), committed);
}

#[tokio::test]
async fn resume_model_missing_or_corrupt_snapshot_never_launches_or_forks() {
    let (_sandbox, dir) = seeded_attempt();
    for bytes in [
        None,
        Some(b"not json".as_slice()),
        Some(b"{stages: false}".as_slice()),
    ] {
        match bytes {
            Some(bytes) => dir.write_archive(&selected_revision(&dir), bytes).unwrap(),
            None => dir.remove_archive(&selected_revision(&dir)).unwrap(),
        }
        reject_models(&dir, "openai/new", None).await;
    }
}

#[tokio::test]
async fn flagless_stage_resume_keeps_defaultless_snapshot_validation() {
    let (_sandbox, dir) = seeded_attempt();
    let mut snapshot = definition(&dir);
    snapshot.as_object_mut().unwrap().remove("default_model");
    dir.write_archive(
        &selected_revision(&dir),
        &serde_json::to_vec(&snapshot).unwrap(),
    )
    .unwrap();
    // A persisted override must not change the legacy stage-validation path.
    let request = json!({"id": ID, "stage": "run"});
    reject_attempt(&dir, request, None).await;
}

#[tokio::test]
async fn resume_without_model_reloads_settings_without_changing_saved_model_or_snapshot() {
    let (sandbox, dir) = seeded_attempt();
    let before = dir.read_alias().unwrap();
    let original_inode = dir.alias_inode().unwrap();
    settings(&sandbox, "default-model: openai/changed-default\n");
    config::clear_global();
    let registry = resumed(json!({"id": ID})).await;
    assert_eq!(
        config::get_global().unwrap().default_model(),
        Some("openai/changed-default")
    );
    assert_eq!(dir.read_alias().unwrap(), before);
    assert_eq!(dir.alias_inode().unwrap(), original_inode);
    let claim = registry.claim_inactive_run(ID).await.unwrap();
    let worker = Gremlin::open_claimed(&claim).unwrap();
    assert_override(&worker, "openai/true");
}

#[tokio::test(flavor = "current_thread")]
async fn resume_snapshot_publication_failure_preserves_original_loadable_attempt() {
    let (_sandbox, dir) = seeded_attempt();
    let request = request("openai/new", None);
    reject_attempt(&dir, request, Some("snapshot")).await;
}

#[tokio::test(flavor = "current_thread")]
async fn resume_persistent_snapshot_replacement_failure_allows_flagless_retry() {
    let (_sandbox, dir) = seeded_attempt();
    let original = AttemptBytes::read(&dir);
    let (registry, _shutdown) = spawn_test_actor().await;
    // This restriction applies to publication and recovery, and stays in force
    // through the flagless retry. Metadata writes remain available.
    state::set_resume_write_failure(Some("snapshot"));
    rejected_response(&registry, &request(REPLACEMENT, None)).await;
    original.assert_unchanged(&dir);
    assert!(!dir.journal_exists());
    resume_with(&registry, json!({"id": ID})).await;
    state::set_resume_write_failure(None);
    assert_eq!(dir.read_alias().unwrap(), original.definition);
    let claim = registry.claim_inactive_run(ID).await.unwrap();
    let mut worker = Gremlin::open_claimed(&claim).unwrap();
    initialize_worker(&mut worker, "openai/true").await;
}

#[tokio::test(flavor = "current_thread")]
async fn resume_fork_definition_write_failure_never_publishes_or_launches() {
    let (_sandbox, dir) = seeded_attempt();
    let request = request(REPLACEMENT, Some("run"));
    reject_attempt(&dir, request, Some("fork-definition")).await;
}

#[tokio::test]
async fn resume_completed_run_with_explicit_stage_and_model_is_eligible() {
    let (_sandbox, dir) = seeded_attempt();
    patch(&dir, |data| data["status"] = json!("done"));
    let before = dir.read_checkpoint();
    let registry = resumed(request("openai/completed", Some("run"))).await;
    assert_eq!(dir.read_checkpoint(), before);
    let claim = registry.claim_inactive_run(ID).await.unwrap();
    let worker = Gremlin::open_claimed(&claim).unwrap();
    assert_override(&worker, "openai/completed");
}

#[tokio::test]
async fn resume_model_configuration_failure_is_side_effect_free() {
    let (sandbox, dir) = seeded_attempt();
    settings(&sandbox, "model-profiles: [broken");
    config::clear_global();
    reject_models(&dir, "profile/replacement", None).await;
}

#[tokio::test]
async fn resume_corrupt_bail_record_does_not_publish_or_dispatch() {
    let (_sandbox, dir) = seeded_attempt();
    let before: Value = serde_json::from_slice(&dir.read_checkpoint()).unwrap();
    let attempt = before["attempt"].as_str().unwrap();
    dir.write_diagnostic(attempt, b"corrupt").unwrap();
    let (registry, _shutdown) = spawn_test_actor().await;
    let response = rejected_response(&registry, &json!({"id": ID})).await;
    assert!(response.to_string().contains("failed to read bail record"));
    assert_eq!(
        serde_json::from_slice::<Value>(&dir.read_checkpoint()).unwrap(),
        before
    );
}

#[tokio::test]
async fn resume_bailed_run_can_replace_default_model() {
    let (_sandbox, dir) = seeded_attempt();
    patch(&dir, |data| data["status"] = Value::Null);
    let (registry, _shutdown) = spawn_test_actor().await;
    let claim = registry.claim_inactive_run(ID).await.unwrap();
    let worker = Gremlin::open_claimed(&claim).unwrap();
    worker.record_stage_error("other", "acceptance bail");
    drop(worker);
    drop(claim);
    resume_with(&registry, request("openai/recovered", None)).await;
    let claim = registry.claim_inactive_run(ID).await.unwrap();
    let worker = Gremlin::open_claimed(&claim).unwrap();
    assert_override(&worker, "openai/recovered");
    assert_eq!(definition(&dir)["default_model"], "openai/recovered");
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
        let error = StaticDefinition::from_expanded_bytes(&bytes, None, None).unwrap_err();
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
    let (registry, _shutdown) = spawn_test_actor().await;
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
    let claim = registry.claim_inactive_run(&child_id).await.unwrap();
    let mut child = Gremlin::open_claimed(&claim).unwrap();
    let original = AttemptPin::select(&child_id);
    child.assert_attempt_pin(&original);
    let snapshot: Value = serde_json::from_slice(&original.definition_mirror()).unwrap();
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
    drop(claim);

    original.arrange_branch_resume_ready();
    resume_with(&registry, json!({"id": child_id, "model": REPLACEMENT})).await;
    let claim = registry.claim_inactive_run(&child_id).await.unwrap();
    let mut reopened = Gremlin::open_claimed(&claim).unwrap();
    let selected = AttemptPin::select(&child_id);
    assert_eq!(selected, original);
    reopened.assert_attempt_pin(&selected);
    assert_eq!(reopened.status_view().status, "done");
    reopened.init_runtime(None).await.unwrap();
    assert_default_model(&reopened, REPLACEMENT);
    reopened
        .assert_artifact_text("artifact://diff.txt", "prior diff")
        .await;
}

#[tokio::test]
async fn ordinary_resume_cannot_certify_incomplete_publication_history_for_rewind() {
    let (_sandbox, dir) = seeded_attempt();
    let mut recorded: Value = serde_json::from_slice(&dir.read_checkpoint()).unwrap();
    recorded
        .as_object_mut()
        .unwrap()
        .remove("progress_history_complete");
    dir.overwrite_checkpoint(&serde_json::to_vec(&recorded).unwrap())
        .unwrap();

    let (registry, _shutdown) = spawn_test_actor().await;
    resume_with(&registry, json!({"id": ID})).await;
    assert_eq!(dir.entries(), dir.singleton_entries());
    assert!(serde_json::from_slice::<Value>(&dir.read_checkpoint())
        .unwrap()
        .get("progress_history_complete")
        .is_none());
    AttemptPin::select(ID).assert_nonempty_materialized_history();

    let before = AttemptBytes::read(&dir);
    let attempts = dir.entries();
    let response = rejected_response(&registry, &json!({"id": ID, "stage": "run"})).await;
    assert!(response["message"]
        .as_str()
        .unwrap()
        .contains("publication provenance"));
    before.assert_unchanged(&dir);
    assert_eq!(dir.entries(), attempts);
}
