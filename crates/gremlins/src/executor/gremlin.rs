//! The gremlin handle: identity, environment, workspace, and state.
//!
//! A [`Gremlin`] is the runtime handle for one run — the thing the run loop
//! drives a stage tree through. It owns the resolved [`GremlinDefinition`] and
//! keeps its selected backing private. It is the single place where a gremlin's
//! environment is assembled.
//!
//! External callers launch fresh runs through [`Gremlin::init`], inspect
//! persisted runs through `GremlinView::from(id)` without a claim, and prepare
//! isolated land checkouts through [`LandPreparation::open`]. Executor callers
//! reopen a writable worker through `Gremlin::open_claimed(&claim)`, holding a
//! registry-issued `InactiveRunClaim` for that exact inactive run; the claim
//! supplies the ID. Reopening does not set up the runtime or change recovery
//! semantics. Internal child construction borrows a registry-issued destination
//! claim and derives all setup identity from it. The caller retains that claim
//! through preparation and hands it with the worker to the issuing registry.
//!
//! Definition loading, registry construction, and environment resolution are
//! deferred to [`Gremlin::init_runtime`], which [`Gremlin::run`] calls before
//! driving a stage.
//!
//! The environment rules are the subtle part and live in [`resolve_env`]: the
//! `GREMLIN*` system variables for the run ID, project root and workdir are
//! seeded into the base environment *before* any `bootstrap.env` script is
//! sourced (so the script can read them, e.g. to point `VIRTUAL_ENV` at the
//! workspace), then re-asserted
//! on top afterwards — a script can shape the environment but can never
//! redirect the harness's own paths.

const ACTIVE_INVOCATIONS: &str = "active_invocations";
const FINISHED_SLOT: MarkerSlot = MarkerSlot::SLOT_0;
const CLOSED_SLOT: MarkerSlot = MarkerSlot::SLOT_1;

mod artifact_reads;
pub(in crate::executor) use artifact_reads::optional_content;
#[cfg(not(test))]
pub(in crate::executor) use artifact_reads::ArtifactReader;
#[cfg(test)]
pub(crate) use artifact_reads::ArtifactReader;
#[cfg(test)]
pub(in crate::executor) use artifact_reads::{merge_outputs, OUTPUTS};
mod binding_edits;
#[cfg(not(test))]
pub(in crate::executor) use binding_edits::publish_bytes;
#[cfg(test)]
pub(crate) use binding_edits::publish_bytes;
#[cfg(test)]
use binding_edits::publish_captured_binding;
#[cfg(test)]
pub(in crate::executor) use binding_edits::{bind, prepare_binding_namespace, publish_file};
#[cfg(not(test))]
use binding_edits::{prepare_binding_namespace, publish_captured_binding, publish_file};
mod bootstrap_outputs;
mod conversations;
pub(in crate::executor) use conversations::pipeline_conversation_uri;
#[cfg(test)]
mod accounting_fixtures;
#[cfg(test)]
#[path = "accounting_support_tests.rs"]
pub(crate) mod accounting_test_support;
#[cfg(test)]
mod agent_fixtures;
#[cfg(test)]
mod chatgpt_fixture;
#[cfg(test)]
pub(in crate::executor) mod log_policy_fixture;
#[cfg(test)]
pub(crate) use chatgpt_fixture::ChatGptOutputObserver;
mod compaction;
mod definition_read;
mod history;
#[cfg(test)]
mod parallel_run_fixtures;
#[cfg(test)]
mod selected_history_tests;
#[cfg(test)]
mod selected_reopen_tests;
#[cfg(test)]
mod selected_root_tests;
#[cfg(test)]
pub(in crate::executor) use parallel_run_fixtures::{
    assert_saved_child_index, assert_saved_cursor_presence, assert_saved_loop,
    assert_terminal_cursor, committed_revision, inner_done_published, outer_done_published,
    remove_checkpoint, remove_cursor, remove_parallel_loop_iter, set_invalid_cursor_type,
    set_numeric_parallel_loop_iter, stopped_parallel_frame, write_invalid_checkpoint_json,
    write_invalid_definition_archive_json,
};
#[cfg(test)]
mod orphan_stop_contract_fixture;
#[cfg(test)]
mod pin_fixtures;
#[cfg(test)]
mod publication_boundary_fixture;
#[cfg(test)]
mod publication_boundary_tests;
#[cfg(test)]
pub(in crate::executor) use orphan_stop_contract_fixture::OrphanStopScenario;
#[cfg(test)]
mod deletion_contract_tests;
#[cfg(test)]
mod predecessor_contract_tests;
#[cfg(test)]
mod publication_contract_tests;
#[cfg(test)]
mod rewind_contract_tests;
#[cfg(test)]
pub(in crate::executor) use publication_boundary_fixture::{
    prepare_cursor_memory_boundary, prepare_disk_boundary, prepare_live_memory_boundary,
    BoundaryCursorCase,
};
mod primitives;
#[cfg(test)]
mod run_fixtures;
#[cfg(test)]
pub(in crate::executor) use history::{
    materialize as materialize_history, prepare as prepare_history_append, read_planning_state,
    REPLAYS as history_replays,
};
mod invocations;
pub(in crate::executor) use invocations::InvocationRegistration;
mod fork;
mod land;
mod launch;
pub(in crate::executor) use launch::{PreparedChat, PreparedPipeline, ReadyPipeline};
mod orphan_stop;
pub(in crate::executor) use orphan_stop::PersistedStop;
mod progress;
mod projection;
#[cfg(test)]
mod supervisor_fixtures;
#[cfg(test)]
pub(crate) mod test_harness;
pub(in crate::executor) use progress::{
    branch_cursor_frame, branch_cursor_path, cursor_frame, sequence_cursor_path,
};
#[cfg(test)]
pub(in crate::executor) use progress::{
    commit_completion, commit_entry, publish_outputs, publish_sync, PublicationBatch,
};
#[cfg(not(test))]
mod publication;
#[cfg(test)]
pub(in crate::executor) mod publication;
mod resume;
#[cfg(test)]
pub(in crate::executor) use resume::{prepare_rewind_destination, publish_rewind};
mod runtime;
mod scratchpad;
#[cfg(test)]
#[path = "script_tests.rs"]
mod script_tests;
mod scripts;
mod stage_errors;
#[cfg(test)]
pub(in crate::executor) use stage_errors::{
    clear as stage_error_clear, current as stage_error_current, read as stage_error_read,
    record as stage_error_record,
};
#[cfg(not(any(test, feature = "store-test-support")))]
mod discovery;
#[cfg(any(test, feature = "store-test-support"))]
pub(in crate::executor::ownership) mod discovery;
pub(in crate::executor) use discovery::{protected_source_id, protected_winner};
pub use discovery::{ChatAttemptSummary, ChatPrefetchReader};
mod status;
mod view;
mod worker_mutations;
mod workspace;
pub use crate::executor::accounting::UsageLedger;
pub use crate::usage::RunUsage;
pub(crate) use definition_read::definition_bytes_from_store;
pub use definition_read::{DefinitionReadError, DefinitionSnapshotError};
pub use land::{LandPreparation, LandPrepared};
pub(in crate::executor) use resume::{ResumeModelInput, RewindSeed};
pub use status::{list_runs, ActiveInvocation, GremlinStatus, RunListing};
pub use view::GremlinView;
pub(in crate::executor) use workspace::{ChildResult, TerminalCursorObservation};

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use indexmap::IndexMap;
use serde_json::{Map, Value};

use crate::artifacts::uri::Uri;
use crate::clients::cancel::CancelToken;
use crate::clients::execution_input::InputRegistry;
use crate::clients::interactive::{InteractiveSession, InteractiveSessionFactory};
use crate::config;
use crate::core::env_file;
use crate::definition::{
    ExecutorStage, GremlinDefinition, ResolvedModelSelection, StaticDefinition,
};
use crate::executor::accounting::AccountingError;
use crate::executor::chat_conversation::{
    chat_turn_from_stage_name, clear_chat_turn_artifact, finalize_chat_conversation_turn,
};
use crate::executor::run::RunCompletion;
use crate::executor::state;
use crate::executor::state::contracts::{
    ArtifactRead, CheckpointSnapshot, CheckpointWrite, MarkerSlot, StateError, StateStore,
};
use crate::executor::str_field;
use crate::executor::supervisor::run_registry::InactiveRunClaim;
use crate::executor::RunError;
use crate::model_uri::ModelURI;
use crate::schemas::bootstrap::Bootstrap;

fn raw_checkpoint(store: &dyn StateStore) -> Map<String, Value> {
    store
        .read_checkpoint()
        .and_then(|snapshot| snapshot.decode_object())
        .unwrap_or_default()
}

fn confirmed_checkpoint(
    id: &GremlinId,
    snapshot: &CheckpointSnapshot,
) -> Result<Map<String, Value>, String> {
    struct Object;
    impl<'de> serde::de::Visitor<'de> for Object {
        type Value = Map<String, Value>;
        fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.write_str("a checkpoint object with one identity field")
        }
        fn visit_map<A: serde::de::MapAccess<'de>>(
            self,
            mut source: A,
        ) -> Result<Self::Value, A::Error> {
            let mut object = Map::new();
            while let Some((key, value)) = source.next_entry::<String, Value>()? {
                if key == "id" && object.contains_key(&key) {
                    return Err(serde::de::Error::custom("duplicate checkpoint identity"));
                }
                object.insert(key, value);
            }
            Ok(object)
        }
    }
    use serde::de::Deserializer;
    let mut decoder = serde_json::Deserializer::from_slice(snapshot.bytes());
    let object = (&mut decoder)
        .deserialize_map(Object)
        .map_err(|e| e.to_string())?;
    decoder.end().map_err(|e| e.to_string())?;
    match object.get("id").and_then(Value::as_str) {
        Some(recorded) if !recorded.is_empty() && recorded == id.as_str() => Ok(object),
        _ => Err("checkpoint does not unambiguously identify the requested gremlin".into()),
    }
}

type ConfirmedStore = (Box<dyn StateStore + Send + Sync>, Map<String, Value>);

fn confirmed_store(id: &GremlinId) -> Result<ConfirmedStore, RunError> {
    for candidate in state::open_candidates(id.as_str()) {
        let candidate = match candidate {
            Ok(candidate) => candidate,
            Err(error) => {
                log::warn!("gremlin {id}: unsafe purge observation: {error}");
                continue;
            }
        };
        match confirmed_checkpoint(id, candidate.checkpoint()) {
            Ok(raw) => {
                let selection_changed = |error| {
                    log::warn!("gremlin {id}: purge selection changed before handoff: {error}");
                    RunError::from(error)
                };
                let store = match candidate.prepare_handoff().map_err(selection_changed)? {
                    state::OpeningHandoff::Capture(mut base, capture) => {
                        artifact_reads::merge_outputs(&raw, &mut base);
                        capture.finish(base).map_err(selection_changed)?
                    }
                    #[cfg(test)]
                    state::OpeningHandoff::Ready(store) => store,
                };
                return Ok((store, raw));
            }
            Err(error) => log::warn!("gremlin {id}: retained ambiguous namespace: {error}"),
        }
    }
    log::warn!("gremlin {id}: no confirmed namespace for purge");
    Err(RunError::Message(format!(
        "no state directory for {:?}",
        id.as_str()
    )))
}

#[cfg(test)]
pub(in crate::executor::ownership) fn confirmed_store_for_fixture(
    id: &str,
) -> Result<Box<dyn StateStore + Send + Sync>, RunError> {
    let id = validate_gremlin_id(id).map_err(RunError::Message)?;
    confirmed_store(&id).map(|(store, _)| store)
}

fn scalar_string(value: Option<&Value>) -> String {
    match value {
        Some(Value::String(value)) => value.clone(),
        Some(Value::Number(value)) if value.as_f64() != Some(0.0) => value.to_string(),
        Some(Value::Bool(true)) => "True".into(),
        _ => String::new(),
    }
}

fn recorded_parent_id(store: &dyn StateStore) -> String {
    scalar_string(raw_checkpoint(store).get("parent_id"))
}

#[cfg(test)]
pub(in crate::executor) fn assert_current_projection(store: &dyn StateStore) {
    let root = store.read_checkpoint().unwrap().decode_object().unwrap();
    assert_eq!(projection::root_stage(&root), Some("current"));
    let path = store.read_checkpoint().unwrap().decode_object().unwrap();
    assert_eq!(projection::model_path(&path).as_deref(), Some("current"));
}

fn definition_snapshot_from_store(
    store: &dyn StateStore,
) -> Result<StaticDefinition, DefinitionSnapshotError> {
    let bytes = definition_bytes_from_store(store).map_err(DefinitionSnapshotError::Read)?;
    StaticDefinition::deserialize_owned(&bytes).map_err(DefinitionSnapshotError::Parse)
}

/// Configuration knobs for [`Gremlin::init`].
///
/// The default (all fields false/empty) gives persistent, resumable storage
/// under the standard `config` roots — the same behaviour as before this
/// struct existed.
#[derive(Debug, Clone, Default)]
pub struct GremlinConfig {
    /// When `true`, state and workspace are both backed by
    /// [`tempfile::TempDir`]s. Direct execution transfers their ownership to its
    /// [`DirectRunResult`]; they vanish when that result is dropped or consumed.
    /// An unexecuted worker releases them on drop. The runtime operates
    /// identically regardless of backing.
    pub ephemeral: bool,
    /// Additional filesystem roots to expose to the agent's tools
    /// sandbox beyond the worktree and artifact directory.
    /// Programmatic-only — not settable from a definition.
    pub extra_sandbox_roots: Vec<PathBuf>,
}

/// Private enum for workspace storage: persistent path or temp dir.
enum WorkDir {
    Persistent(PathBuf),
    Temp(tempfile::TempDir),
}

impl WorkDir {
    fn path(&self) -> &Path {
        match self {
            WorkDir::Persistent(p) => p.as_path(),
            WorkDir::Temp(t) => t.path(),
        }
    }
}

/// Allocate run-local temporary storage without persisting its location.
fn scratchpad(id: &GremlinId, ephemeral: bool) -> std::io::Result<WorkDir> {
    if ephemeral {
        tempfile::TempDir::new().map(WorkDir::Temp)
    } else {
        Ok(WorkDir::Persistent(
            config::work_root().join("scratchpads").join(id.as_str()),
        ))
    }
}

/// A validated gremlin id.
///
/// Each dot-separated segment is `[A-Za-z0-9_-]+`, with spelling preserved.
/// Validation proves logical syntax only, not ownership or permission.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct GremlinId(String);

impl GremlinId {
    pub fn as_str(&self) -> &str {
        &self.0
    }

    pub fn into_string(self) -> String {
        self.0
    }
}

impl std::ops::Deref for GremlinId {
    type Target = str;

    fn deref(&self) -> &str {
        &self.0
    }
}

impl std::fmt::Display for GremlinId {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

/// Validate `id` as a gremlin identifier and return it typed.
///
/// The `.` character separates hierarchy levels (e.g. `parent.child`).
/// Each dot-separated component must be non-empty and match `[A-Za-z0-9_-]+`.
/// Leading, trailing, and consecutive dots are rejected, as are colons and
/// the empty string.
pub fn validate_gremlin_id(id: &str) -> Result<GremlinId, String> {
    check_gremlin_id(id)
        .map_err(|e| format!("gremlin_id contains illegal characters: {id:?}: {e}"))?;
    Ok(GremlinId(id.to_string()))
}

fn check_gremlin_id(id: &str) -> Result<(), StateError> {
    if id
        .split(gremlins_magic_bus::HIERARCHY_SEPARATOR)
        .all(|segment| {
            !segment.is_empty()
                && segment
                    .bytes()
                    .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'-'))
        })
    {
        Ok(())
    } else {
        Err(StateError::Other(format!("invalid gremlin id {id:?}")))
    }
}

#[cfg(feature = "store-test-support")]
pub(crate) fn check_fixture_gremlin_id(id: &str) -> Result<(), StateError> {
    check_gremlin_id(id)
}

/// Run-owned settings and environment needed by the run loop.
/// Populated once at construction time so multiple `Gremlin::run()`
/// invocations can coexist in one process without reading global state.
#[derive(Clone)]
pub(crate) struct RuntimeConfig {
    /// The settings loaded by the handler that started or resumed this run.
    pub(crate) settings: Arc<config::Config>,
    pub limits: config::RunLimits,
    pub(crate) clear_scratchpad: bool,
    /// Explicit resume replacement, already resolved and independent of config.
    pub resolved_model_selection: Option<ResolvedModelSelection>,
    /// Exact-match stage→client mappings from config.
    pub stage_models_exact: HashMap<String, String>,
    /// Prefix-match stage→client mappings from config.
    pub stage_models_prefix: HashMap<String, String>,
    /// Exact-match stage→client mappings from the selected default model
    /// profile's `model-by-stage`, if any.
    pub profile_stage_models_exact: HashMap<String, String>,
    /// Prefix-match stage→client mappings from the selected default model
    /// profile's `model-by-stage`, if any.
    pub profile_stage_models_prefix: HashMap<String, String>,
    /// The default model from settings.yaml, if any.
    pub default_model: Option<String>,
    /// The default task-models from settings.yaml, if any.
    pub default_task_models: Option<IndexMap<String, String>>,
    /// The base process environment captured at startup, before any
    /// bootstrap or system vars are layered on.
    pub base_process_env: HashMap<String, String>,
    /// Shared registry for claimed child launches and agent-loop coordination.
    /// Child cleanup uses launch-bound `ChildStop`, not an ID-only registry lookup.
    pub registry: Option<Arc<crate::executor::supervisor::run_registry::RunRegistry>>,
}

impl Default for RuntimeConfig {
    fn default() -> Self {
        let settings: Arc<config::Config> = Arc::default();
        let clear_scratchpad = settings.clear_scratchpad_after_pipeline_stage();
        Self {
            settings,
            limits: config::RunLimits::default(),
            clear_scratchpad,
            resolved_model_selection: None,
            stage_models_exact: HashMap::new(),
            stage_models_prefix: HashMap::new(),
            profile_stage_models_exact: HashMap::new(),
            profile_stage_models_prefix: HashMap::new(),
            default_model: None,
            default_task_models: None,
            base_process_env: HashMap::new(),
            registry: None,
        }
    }
}

impl RuntimeConfig {
    /// Metadata only; never installed as a replacement dispatch selection.
    fn launch_model_selection(
        &self,
        definition: &StaticDefinition,
        model_override: Option<&str>,
    ) -> Value {
        let cfg = &self.settings;
        let fallback = definition.default_model.as_ref().map(ToString::to_string);
        let requested = model_override
            .filter(|value| !value.is_empty())
            .or(self.default_model.as_deref())
            .or(fallback.as_deref());
        let profile = requested
            .and_then(config::profile_name)
            .and_then(|name| cfg.model_profiles().get(name));
        let mut exact = self.stage_models_exact.clone();
        exact.extend(self.profile_stage_models_exact.clone());
        let mut prefix = self.stage_models_prefix.clone();
        prefix.extend(self.profile_stage_models_prefix.clone());
        let tasks = config::merge_task_models_runtime(
            definition.default_task_models.as_ref(),
            None,
            profile.and_then(|profile| profile.task_models.as_ref()),
        )
        .map(|models| {
            models
                .into_iter()
                .map(|(key, model)| {
                    let resolved = config::resolve_model_reference(&model, cfg)
                        .ok()
                        .unwrap_or(model);
                    (key, resolved)
                })
                .collect::<IndexMap<_, _>>()
        });
        serde_json::json!({
            "requested": requested,
            "default_model": fallback,
            "stage_models_exact": exact,
            "stage_models_prefix": prefix,
            "task_models": tasks,
            // Keep layer boundaries: a profile prefix beats a global exact.
            "profile_stage_models_exact": self.profile_stage_models_exact,
            "profile_stage_models_prefix": self.profile_stage_models_prefix,
            "global_stage_models_exact": self.stage_models_exact,
            "global_stage_models_prefix": self.stage_models_prefix,
        })
    }

    /// Snapshot config and environment, merging CLI profile stage mappings
    /// over the global default profile without changing dispatch precedence.
    pub(crate) fn snapshot(cfg: Arc<config::Config>, model_override: Option<&str>) -> Self {
        let mut runtime = Self {
            base_process_env: std::env::vars().collect(),
            ..Self::default()
        };
        runtime.apply_settings(cfg, model_override);
        runtime
    }

    fn apply_settings(&mut self, cfg: Arc<config::Config>, model_override: Option<&str>) {
        let (stage_exact, stage_prefix) = cfg.default_model_by_stage();
        let (stage_exact, stage_prefix) = (stage_exact.clone(), stage_prefix.clone());
        let (profile_exact, profile_prefix) = cfg.profile_model_by_stage();
        let mut profile_stage_exact = profile_exact.clone();
        let mut profile_stage_prefix = profile_prefix.clone();

        if let Some(profile_name) = model_override.and_then(config::profile_name) {
            if let Some(map) = cfg.model_by_stage_for_profile(profile_name) {
                let (exact, prefix) = config::parse_stage_models(Some(map));
                profile_stage_exact.extend(exact);
                profile_stage_prefix.extend(prefix);
            }
        }

        self.limits = cfg.limits().clone();
        self.clear_scratchpad = cfg.clear_scratchpad_after_pipeline_stage();
        self.default_model = cfg.default_model().map(String::from);
        self.default_task_models = cfg.default_task_models().cloned();
        self.settings = cfg;
        self.stage_models_exact = stage_exact;
        self.stage_models_prefix = stage_prefix;
        self.profile_stage_models_exact = profile_stage_exact;
        self.profile_stage_models_prefix = profile_stage_prefix;
    }
}

/// The writable runtime handle for one gremlin run.
pub struct Gremlin {
    id: GremlinId,
    /// Where the definition source lives, resolved at construction time but not
    /// read until [`Gremlin::init_runtime`]. `None` means no definition could be
    /// located — a handle that reaches `init_runtime` without one is an error.
    pub definition_path: Option<PathBuf>,
    /// The CLI `--model` value this run was launched with, replayed when the
    /// definition is finally loaded.
    pub model_override: Option<String>,
    pub definition: Box<dyn GremlinDefinition>,
    workdir: Option<WorkDir>,
    scratchpad: WorkDir,
    pub project_root: PathBuf,
    state: Arc<dyn StateStore + Send + Sync>,
    pub env: HashMap<String, String>,
    pub(crate) scripts: Option<Arc<tempfile::TempDir>>,
    pub loop_iter: String,
    /// The CLI/source values this run was launched with, keyed by source name.
    ///
    /// Bootstrap's argument bindings read from here: a source key that is
    /// absent or empty is an optional source with nothing to bind.
    pub stage_inputs: HashMap<String, String>,
    pub(crate) runtime_config: RuntimeConfig,
    /// Dispatch mirror of the durable cursor, loaded by `init_runtime` on ordinary
    /// resume (or seeded by tests). Consumed when advancing to fresh children or
    /// completing stages; retained on errors. The state store remains authoritative.
    pub(crate) resume_cursor: Option<serde_json::Value>,
    /// Supervisor-owned cancel token. When set, the run loop passes it to the
    /// backend so `gremlins stop` cancels in-flight agent loops.
    pub(crate) cancel_token: Option<Arc<CancelToken>>,
    pub(crate) background_commands: Option<crate::clients::tools::BackgroundCommands>,
    /// Installed by the supervisor for this run only (never inherited by forks).
    pub(crate) interactive_sessions: Option<InteractiveSessionFactory>,
    /// Terminal authority has been transferred to registered membership.
    pub(crate) is_daemon_run: bool,
    /// Execution-scoped input endpoints shared with parallel children.
    pub(crate) execution_inputs: InputRegistry,
    /// Clean commands inherited from the pipeline definition. Forked children
    /// carry a copy so that workspace teardown (e.g. git worktree remove)
    /// runs even though the child's own definition (a StageSpec) has none.
    pub(crate) clean_cmds: Vec<String>,
    /// Task-client overrides inherited from an enclosing composite stage
    /// (sequence or parallel). Set during fork; used by run_stage_scoped
    /// when no explicit enclosing_task_models is passed.
    pub(crate) enclosing_task_models: Option<IndexMap<String, String>>,
    /// Explicit model inherited from an enclosing composite stage when this
    /// gremlin was forked for a parallel child. Consulted by
    /// `run_stage_scoped` before profile `model-by-stage` resolution so a
    /// parallel group's `model:` (or its outer composite's `model:`) keeps
    /// beating the selected profile's stage map.
    pub(crate) enclosing_model: Option<ModelURI>,
    pub(crate) session_access: crate::clients::tools::runtime::SessionAccess,
    /// Additional sandbox roots carried forward from [`GremlinConfig`].
    /// Threaded through [`Gremlin::cwd_extra_sandbox_roots`] →
    /// [`crate::clients::backend::RunParams::extra_sandbox_roots`] →
    /// the agent-loop sandbox assembly.
    pub(crate) extra_sandbox_roots: Vec<PathBuf>,
    /// A definition holding native (non-serializable) stage functions, kept
    /// alive in process until [`Gremlin::init_runtime`] installs it.
    pub(crate) native_definition: Option<StaticDefinition>,
    /// Shared with registered completion so abort cannot drop queued native usage.
    pub(crate) accounting:
        Arc<std::sync::OnceLock<Arc<crate::executor::accounting::AccountingCollector>>>,
    pub(crate) run_log: Option<crate::executor::run_log::RunLog>,
}

/// Completed direct execution, retaining its exact backing and temporary resources.
/// Artifact reads observe that backing at call time, not a frozen output snapshot.
#[must_use]
pub struct DirectRunResult {
    store: Arc<dyn StateStore + Send + Sync>,
    // Ownership keeps temporary resources alive; they are deliberately not exposed.
    _workdir: Option<WorkDir>,
    _scratchpad: WorkDir,
    _scripts: Option<Arc<tempfile::TempDir>>,
    outcome: Result<i32, RunError>,
}

impl DirectRunResult {
    pub fn outcome(&self) -> &Result<i32, RunError> {
        &self.outcome
    }

    pub fn into_outcome(self) -> Result<i32, RunError> {
        self.outcome
    }
}

#[cfg(test)]
mod result_assertions {
    use super::*;
    use crate::executor::state::contracts::ArtifactRead;

    impl DirectRunResult {
        pub(crate) async fn assert_artifact_registered(&self, key: &str, expected: bool) {
            assert_eq!(
                ArtifactRead::data_uri(&ArtifactReader::new(self.store.as_ref()), key)
                    .await
                    .is_ok(),
                expected,
                "artifact: {key}"
            );
        }

        pub(in crate::executor) async fn assert_committed_file(&self, key: &str) {
            let committed = ArtifactRead::data_uri(&ArtifactReader::new(self.store.as_ref()), key)
                .await
                .unwrap();
            assert!(
                Path::new(&committed).is_file(),
                "committed artifact is not a file"
            );
        }

        pub(crate) async fn assert_checkout_differs(&self, key: &str, original: &Path) {
            let committed = ArtifactRead::data_uri(&ArtifactReader::new(self.store.as_ref()), key)
                .await
                .unwrap();
            assert_ne!(committed, original.to_string_lossy());
        }
    }
}

#[cfg(test)]
fn materialized_equality(baseline: Map<String, Value>) -> impl Fn(&Gremlin) + 'static {
    move |worker| assert_eq!(history::materialize(worker.state.as_ref()), baseline)
}

#[cfg(test)]
impl Gremlin {
    fn edit_fixture_checkpoint(&self, values: &[(&str, Value)], removals: &[&str]) {
        let store = self.state.as_ref();
        let checkpoint = store.read_checkpoint().expect("read fixture checkpoint");
        let mut candidate = checkpoint
            .decode_object()
            .expect("decode fixture checkpoint");
        assert_eq!(candidate["id"].as_str(), Some(self.id().as_str()));
        for key in removals {
            candidate.remove(*key);
        }
        for (key, value) in values {
            candidate.insert((*key).into(), value.clone());
        }
        let bytes = serde_json::to_vec(&candidate).expect("encode fixture checkpoint");
        assert_eq!(
            store
                .replace_checkpoint(checkpoint.version(), &bytes)
                .expect("replace fixture checkpoint"),
            CheckpointWrite::Applied
        );
    }

    pub(in crate::executor) async fn assert_chat_transcript(
        &self,
        assertion: impl FnOnce(
            &[rig_core::completion::Message],
            &[crate::clients::conversation::RetainedContent],
        ),
    ) {
        self.assert_chat_transcript_with_context(|messages, _, retained| {
            assertion(messages, retained);
        })
        .await;
    }

    async fn assert_chat_transcript_with_context(
        &self,
        assertion: impl FnOnce(
            &[rig_core::completion::Message],
            Option<&crate::clients::compaction::ResolvedRequestContext>,
            &[crate::clients::conversation::RetainedContent],
        ),
    ) {
        let (messages, context, retained) =
            crate::executor::chat_conversation::read_chat_conversation_with_context(
                &ArtifactReader::new(self.state.as_ref()),
                None,
            )
            .await;
        assertion(&messages, context.as_ref(), &retained);
    }

    fn assert_selected_successor(&self, expected_definition: &[u8]) {
        use futures::FutureExt;

        let store = self.state.as_ref();
        assert_eq!(
            definition_bytes_from_store(store).unwrap(),
            expected_definition
        );
        assert!(store.drain_writers().now_or_never().is_some());
        state::publication_boundary_fixture::publish_successor_probe(store, b"selected backing");
    }

    pub(in crate::executor) fn assert_materialized_unchanged(&self) -> impl Fn(&Self) + 'static {
        materialized_equality(history::materialize(self.state.as_ref()))
    }

    pub(in crate::executor) fn assert_materialized_recovery_unchanged(
        &self,
    ) -> impl Fn(&Self) + 'static {
        let mut baseline = history::materialize(self.state.as_ref());
        baseline.remove("progress_history");
        move |worker| {
            let mut recovered = history::materialize(worker.state.as_ref());
            recovered.remove("progress_history");
            assert_eq!(recovered, baseline);
        }
    }

    pub(in crate::executor) fn competing_rewind<'a>(
        &'a self,
        keep: &'a str,
    ) -> impl std::future::Future<Output = impl Fn(&Self) + 'static> + 'a {
        let baseline = history::materialize(self.state.as_ref());
        async move {
            let (prepared, companions) =
                prepare_rewind_destination(&baseline, &baseline, None).unwrap();
            let successor =
                publish_rewind(self.state.as_ref(), &baseline, &[], &prepared, &companions)
                    .await
                    .unwrap();
            publish_bytes(
                successor.as_ref(),
                &Uri::parse(keep).unwrap(),
                b"new attempt",
            )
            .await
            .unwrap();
            materialized_equality(baseline)
        }
    }

    pub(in crate::executor) async fn assert_artifact_registered(&self, key: &str, expected: bool) {
        assert_eq!(
            super::state::contracts::ArtifactRead::data_uri(
                &ArtifactReader::new(self.state.as_ref()),
                key
            )
            .await
            .is_ok(),
            expected,
            "artifact: {key}"
        );
    }

    pub(in crate::executor) async fn assert_artifact_binding(&self, key: &str, expected: &str) {
        let actual = super::state::contracts::ArtifactRead::data_uri(
            &ArtifactReader::new(self.state.as_ref()),
            key,
        )
        .await
        .unwrap();
        assert_eq!(actual, expected, "artifact: {key}");
    }

    pub(in crate::executor) async fn assert_artifact_text(&self, uri: &str, expected: &str) {
        let actual = super::state::contracts::ArtifactRead::content(
            &ArtifactReader::new(self.state.as_ref()),
            uri,
            None,
        )
        .await
        .unwrap();
        assert_eq!(actual, expected, "artifact: {uri}");
    }

    pub(in crate::executor) async fn saved_chat_conversation(&self, turn: usize) -> String {
        let uri = crate::executor::chat_conversation::conversation_uri(turn);
        super::state::contracts::ArtifactRead::content(
            &ArtifactReader::new(self.state.as_ref()),
            &uri,
            None,
        )
        .await
        .unwrap()
    }
}

impl DirectRunResult {
    /// Read the same live artifact backing retained from execution.
    pub async fn content(
        &self,
        uri_str: &str,
        json_path: Option<&str>,
    ) -> Result<String, Box<dyn std::error::Error>> {
        super::state::contracts::ArtifactRead::content(
            &ArtifactReader::new(self.store.as_ref()),
            uri_str,
            json_path,
        )
        .await
    }
}

pub(in crate::executor) struct TerminalFinish {
    pub(in crate::executor) publication: Result<(), StateError>,
    direct: DirectFinish,
}

struct DirectFinish {
    accounting: Result<(), RunError>,
    close: Result<(), StateError>,
}

impl TerminalFinish {
    fn into_direct(self) -> Result<(), RunError> {
        let DirectFinish { accounting, close } = self.direct;
        if let Err(error) = self.publication {
            let mut error = RunError::TerminalPublication(Box::new(error.into()));
            if let Err(close) = close {
                error = RunError::from(close).with_finalization(error);
            }
            if let Err(accounting) = accounting {
                error = accounting.with_finalization(error);
            }
            return Err(error);
        }
        accounting.and(close.map_err(RunError::from))
    }
}

enum TerminalMode {
    Registered(crate::executor::run_log::RunLog),
    Direct {
        run_log: Option<crate::executor::run_log::RunLog>,
        accounting_result: Result<(), RunError>,
    },
}

/// Exact turn cleanup retained outside the stage task when the worker is lost.
pub(in crate::executor) struct ChatTurnCleanup {
    turn: Option<usize>,
    id: GremlinId,
    store: Arc<dyn StateStore + Send + Sync>,
    accounting: Arc<std::sync::OnceLock<Arc<crate::executor::accounting::AccountingCollector>>>,
}

impl ChatTurnCleanup {
    pub(in crate::executor) async fn flush_accounting(&self) -> Result<(), AccountingError> {
        match self.accounting.get() {
            Some(collector) => collector.flush().await,
            None => Ok(()),
        }
    }

    pub(in crate::executor) fn report_run_error(&self, detail: &str) {
        Gremlin::record_run_error(self.id.as_str(), &self.store, detail);
    }

    pub(in crate::executor) async fn finalize_replacement(&self) {
        if let Some(turn) = self.turn {
            if let Err(error) = finalize_chat_conversation_turn(self.store.as_ref(), turn).await {
                log::warn!("chat: failed to reclaim superseded conversation payloads: {error}");
            }
        }
    }

    pub(in crate::executor) async fn discard_artifact(&self) {
        if let Some(turn) = self.turn {
            clear_chat_turn_artifact(self.store.as_ref(), turn).await;
        }
    }
}

/// Terminal authority retained by membership even when abort destroys the worker.
pub(in crate::executor) struct TerminalOwner {
    id: GremlinId,
    store: Arc<dyn StateStore + Send + Sync>,
    accounting: Arc<std::sync::OnceLock<Arc<crate::executor::accounting::AccountingCollector>>>,
    mode: TerminalMode,
}

fn recorded_model_label(store: &dyn StateStore) -> Option<String> {
    let model = scalar_string(raw_checkpoint(store).get("model"));
    (!model.is_empty()).then_some(model)
}

impl Gremlin {
    /// Borrow this worker's fixed identity, not authority to open a run.
    pub fn id(&self) -> &GremlinId {
        &self.id
    }

    pub(in crate::executor) async fn effective_chat_model(
        session_key: &str,
        parked: Option<&Self>,
        registry: &crate::executor::supervisor::run_registry::RunRegistry,
    ) -> Option<String> {
        if let Some(model) = parked.and_then(|worker| recorded_model_label(worker.state.as_ref())) {
            return Some(model);
        }
        let model = registry
            .get_run_view(session_key)
            .await?
            .status_view()
            .ok()?
            .model;
        (!model.is_empty()).then_some(model)
    }
}

impl TerminalOwner {
    /// Retain the exact registered attempt without accessing its backing.
    pub(in crate::executor) fn capture(&self) -> view::RegisteredObservation {
        view::RegisteredObservation::capture(self.id.clone(), Arc::clone(&self.store))
    }

    /// Read the recorded definition label without status projection or history replay.
    pub(in crate::executor) fn definition_name(&self) -> String {
        status::definition_name(
            &self
                .store
                .read_checkpoint()
                .and_then(|snapshot| snapshot.decode_object())
                .unwrap_or_default(),
        )
    }

    pub(in crate::executor) fn persist_log_level(
        &self,
        level: crate::events::RunLogLevel,
    ) -> Result<(), StateError> {
        loop {
            let snapshot = self.store.read_checkpoint()?;
            let mut tree = snapshot.decode_object()?;
            tree.insert("log_level".into(), Value::String(level.to_string()));
            let bytes = serde_json::to_vec(&tree)?;
            match self.store.replace_checkpoint(snapshot.version(), &bytes)? {
                CheckpointWrite::Applied => return Ok(()),
                CheckpointWrite::Conflict => continue,
            }
        }
    }

    /// Capture the recorded model after stop's producer and accounting barriers.
    pub(in crate::executor) fn recorded_model(&self) -> String {
        recorded_model_label(self.store.as_ref()).unwrap_or_default()
    }

    pub(in crate::executor) fn record_error(&self, detail: &str) {
        Gremlin::record_run_error(self.id.as_str(), &self.store, detail);
    }

    /// Stop calls this only after joining all admitted producers and commands.
    pub(in crate::executor) async fn flush_accounting(&self) {
        if let Some(collector) = self.accounting.get() {
            if let Err(error) = collector.flush().await {
                self.record_error(&format!("accounting flush failed: {error}"));
            }
        }
    }

    /// Consume authority after all producers have stopped. Publication is the last write.
    pub(in crate::executor) async fn finish(self, mut exit_code: i32) -> TerminalFinish {
        self.store.drain_writers().await;
        drop(self.accounting);
        let run_log = match &self.mode {
            TerminalMode::Registered(log) => Some(log),
            TerminalMode::Direct { run_log, .. } => run_log.as_ref(),
        };
        let close_result = match run_log {
            Some(log) => log.close().await,
            None => Ok(()),
        };
        let direct = match self.mode {
            TerminalMode::Registered(_) => {
                if let Err(error) = close_result {
                    log::error!("failed to close run log for {}: {error}", self.id);
                }
                crate::events::remove_run_log_level(self.id.as_str());
                DirectFinish {
                    accounting: Ok(()),
                    close: Ok(()),
                }
            }
            TerminalMode::Direct {
                accounting_result, ..
            } => {
                if let Err(error) = &close_result {
                    if accounting_result.is_ok() {
                        stage_errors::record(
                            self.store.as_ref(),
                            "other",
                            &format!("run log close failed: {error}"),
                        );
                    }
                    exit_code = 1;
                }
                DirectFinish {
                    accounting: accounting_result,
                    close: close_result,
                }
            }
        };
        TerminalFinish {
            publication: Gremlin::publish_terminal_state(
                self.id.as_str(),
                self.store.as_ref(),
                exit_code,
            ),
            direct,
        }
    }
}

impl Gremlin {
    pub(in crate::executor) async fn invalidate_chat_turn(&self, stage_name: &str) {
        if let Some(turn) = chat_turn_from_stage_name(stage_name) {
            clear_chat_turn_artifact(self.state.as_ref(), turn).await;
        }
    }

    pub(in crate::executor) fn bind_chat_turn_cleanup(&self, stage_name: &str) -> ChatTurnCleanup {
        ChatTurnCleanup {
            turn: chat_turn_from_stage_name(stage_name),
            id: self.id.clone(),
            store: self.state.clone(),
            accounting: Arc::clone(&self.accounting),
        }
    }

    /// Decode the launching worker's saved policy; absent or invalid means no override.
    pub(in crate::executor) fn persisted_log_level(&self) -> Option<crate::events::RunLogLevel> {
        let checkpoint = self
            .state
            .as_ref()
            .read_checkpoint()
            .and_then(|snapshot| snapshot.decode_object())
            .ok()?;
        let value = checkpoint.get("log_level").filter(|value| !value.is_null());
        crate::events::RunLogLevel::from_json(value).ok().flatten()
    }

    /// Transfer once, after channel setup and before dispatch or parking.
    pub(in crate::executor) fn transfer_registered_completion(&mut self) -> TerminalOwner {
        assert!(
            !self.is_daemon_run,
            "registered completion already transferred"
        );
        assert!(
            self.interactive_sessions.is_some(),
            "registered channels not installed"
        );
        let run_log = self
            .run_log
            .as_ref()
            .expect("registered run log not installed")
            .clone();
        self.is_daemon_run = true;
        TerminalOwner {
            id: self.id.clone(),
            store: self.state.clone(),
            accounting: Arc::clone(&self.accounting),
            mode: TerminalMode::Registered(run_log),
        }
    }

    pub(in crate::executor) fn record_stage_error(&self, class: &str, detail: &str) {
        stage_errors::record(self.state.as_ref(), class, detail);
    }

    pub(in crate::executor) fn report_run_error(&self, detail: &str) {
        Self::record_run_error(self.id.as_str(), &self.state, detail);
    }

    /// Persist the first stage error and emit one correlated line per report.
    fn record_run_error(id: &str, store: &Arc<dyn StateStore + Send + Sync>, detail: &str) {
        stage_errors::record(store.as_ref(), "other", detail);
        crate::events::emit_corr_event(
            &crate::events::CorrId::new().with_run(id),
            crate::events::EventKind::log_line(
                crate::events::LogLevel::Error,
                format!("error: {detail}"),
            ),
        );
    }

    pub(in crate::executor) fn publish_setup_failure(&self) -> Result<(), StateError> {
        assert!(
            !self.is_daemon_run,
            "terminal authority already transferred"
        );
        Self::publish_terminal_state(self.id.as_str(), self.state.as_ref(), 1)
    }

    /// Consume a direct worker after the worker cut and retain only artifact backing.
    pub(in crate::executor) async fn finish(
        mut self,
        outcome: Result<RunCompletion, RunError>,
        exit_code: i32,
        accounting_result: Result<(), RunError>,
    ) -> DirectRunResult {
        assert!(
            !self.is_daemon_run,
            "terminal authority already transferred"
        );
        let owner = TerminalOwner {
            id: self.id.clone(),
            store: self.state.clone(),
            accounting: std::mem::take(&mut self.accounting),
            mode: TerminalMode::Direct {
                run_log: self.run_log.take(),
                accounting_result,
            },
        };
        let finish = owner.finish(exit_code).await.into_direct();
        let outcome = Self::complete_run(outcome, finish);
        self.into_direct_result(outcome)
    }

    /// Preparation failures close their resources without publishing a terminal marker.
    pub(in crate::executor) async fn finish_early(mut self, error: RunError) -> DirectRunResult {
        assert!(
            !self.is_daemon_run,
            "terminal authority already transferred"
        );
        self.state.as_ref().drain_writers().await;
        drop(std::mem::take(&mut self.accounting));
        let error = match self.run_log.take() {
            Some(log) => match log.close().await {
                Ok(()) => error,
                Err(close) => error.with_finalization(close.into()),
            },
            None => error,
        };
        self.into_direct_result(Err(error))
    }

    #[cfg(test)]
    pub(in crate::executor) async fn retire_fixture(&mut self) {
        assert!(!self.is_daemon_run, "cannot retire a registered fixture");
        self.state.as_ref().drain_writers().await;
        drop(std::mem::take(&mut self.accounting));
        if let Some(log) = self.run_log.take() {
            log.close().await.expect("fixture log must close");
        }
    }

    fn into_direct_result(self, outcome: Result<RunCompletion, RunError>) -> DirectRunResult {
        DirectRunResult {
            store: self.state.clone(),
            _workdir: self.workdir,
            _scratchpad: self.scratchpad,
            _scripts: self.scripts,
            outcome: outcome.map(RunCompletion::exit_code),
        }
    }

    /// Call only after all run-owned writers have been drained and closed.
    fn publish_terminal_state(
        id: &str,
        store: &dyn StateStore,
        exit_code: i32,
    ) -> Result<(), StateError> {
        let snapshot = store
            .read_checkpoint()
            .map_err(|error| StateError::Other(format!("terminal state patch read: {error}")))?;
        Self::commit_terminal_state(id, store, exit_code, snapshot)
    }

    fn commit_terminal_state(
        id: &str,
        store: &dyn StateStore,
        exit_code: i32,
        mut snapshot: CheckpointSnapshot,
    ) -> Result<(), StateError> {
        let mut candidate = snapshot
            .decode_object()
            .map_err(|error| StateError::Other(format!("terminal state patch decode: {error}")))?;
        let observations = [
            "attempt",
            "status",
            "exit_code",
            "ended_at",
            ACTIVE_INVOCATIONS,
        ]
        .map(|key| (key, candidate.get(key).cloned()));
        let ended_at = state::now_stamp();
        loop {
            if candidate.get("id").and_then(Value::as_str) != Some(id)
                || observations
                    .iter()
                    .any(|(key, value)| candidate.get(*key) != value.as_ref())
            {
                return Err(StateError::Other(
                    "terminal conflict: owning identity or terminal fields changed".into(),
                ));
            }
            if FINISHED_SLOT.try_exists(store).map_err(|error| {
                StateError::Other(format!("terminal publication preflight: {error}"))
            })? {
                return Err(StateError::Other(
                    "terminal publication preflight: finished marker already exists".into(),
                ));
            }
            candidate.remove(ACTIVE_INVOCATIONS);
            candidate.insert(
                "status".into(),
                if exit_code == 0 { "done" } else { "stopped" }.into(),
            );
            candidate.insert("exit_code".into(), exit_code.into());
            candidate.insert("ended_at".into(), ended_at.clone().into());
            let bytes = serde_json::to_vec(&candidate).map_err(|error| {
                StateError::Other(format!("terminal state patch serialize: {error}"))
            })?;
            match store
                .replace_checkpoint(snapshot.version(), &bytes)
                .map_err(|error| {
                    StateError::Other(format!("terminal state patch replace: {error}"))
                })? {
                CheckpointWrite::Applied => break,
                CheckpointWrite::Conflict => {
                    snapshot = store.read_checkpoint().map_err(|error| {
                        StateError::Other(format!("terminal state patch read: {error}"))
                    })?;
                    candidate = snapshot.decode_object().map_err(|error| {
                        StateError::Other(format!("terminal state patch decode: {error}"))
                    })?;
                }
            }
        }
        let published = FINISHED_SLOT
            .publish_if_absent(store, b"")
            .map_err(|error| StateError::Other(format!("terminal marker publication: {error}")))?;
        if !published {
            return Err(StateError::Other(
                "terminal marker publication: finished marker collision".into(),
            ));
        }
        Ok(())
    }

    /// Refresh the recorded source while retaining inactive-run authority through publication.
    pub(in crate::executor) fn snapshot_claimed(
        claim: InactiveRunClaim,
    ) -> Result<(PathBuf, usize), String> {
        let id = claim.id();
        let gremlin = Self::open_claimed(&claim).map_err(|e| format!("gremlin {id}: {e}"))?;
        let expected = history::read_planning_state(gremlin.state.as_ref())
            .map_err(|error| format!("gremlin {id}: failed to read planning state: {error}"))?;
        let status = expected.get("status").and_then(Value::as_str).unwrap_or("");
        if status != "done" && status != "stopped" {
            return Err(format!(
                "gremlin {id}: status is {status:?} — snapshot requires done or stopped"
            ));
        }
        let definition_path = gremlin
            .definition_path
            .as_ref()
            .ok_or_else(|| format!("gremlin {id}: no definition path recorded in state"))?;
        let cfg = config::Config::load_for_overlay(&StaticDefinition::overlay_for(definition_path))
            .map_err(|error| error.to_string())?;
        let definition = StaticDefinition::from_source_file(
            definition_path,
            gremlin.model_override.as_deref(),
            &cfg,
        )
        .map_err(|e| {
            format!(
                "gremlin {id}: failed to load definition from {}: {e}",
                definition_path.display()
            )
        })?;
        let bytes = definition
            .serialize()
            .map_err(|e| format!("gremlin {id}: failed to serialize definition: {e}"))?;
        publication::refresh(gremlin.state.as_ref(), &expected, &bytes)
            .map_err(|e| format!("gremlin {id}: failed to publish snapshot: {e}"))?;
        let result = (definition_path.clone(), bytes.len());
        drop(gremlin);
        drop(claim);
        Ok(result)
    }

    /// Bind an input as a project file or verbatim text, never resolving it from process cwd.
    pub(in crate::executor) async fn bind_argument(
        &self,
        source_key: &str,
        uri_str: &str,
    ) -> Result<(), RunError> {
        let value = match self.stage_inputs.get(source_key) {
            Some(value) if !value.is_empty() => value,
            _ => return Ok(()),
        };
        let uri = Uri::parse(uri_str).map_err(|error| RunError::BootstrapFailed {
            exit_code: 1,
            stderr: error.to_string(),
        })?;

        let direct = Path::new(value);
        let from_project = (!self.project_root.as_os_str().is_empty())
            .then(|| self.project_root.join(value))
            .filter(|path| path.is_file());
        let store = self.state.as_ref();
        let bound = if direct.is_absolute() && direct.is_file() {
            publish_file(store, &uri, direct).await
        } else if let Some(path) = from_project {
            publish_file(store, &uri, &path).await
        } else {
            publish_bytes(store, &uri, value.as_bytes()).await
        };
        bound
            .map_err(|error| RunError::BootstrapFailed {
                exit_code: 1,
                stderr: error.to_string(),
            })
            .map(|_| ())
    }

    /// Publish to persisted terminal backing while retaining registry authority.
    pub(in crate::executor) async fn put_claimed_artifact(
        claim: InactiveRunClaim,
        artifact: &str,
        content: &str,
    ) -> Result<String, String> {
        let id = claim.id();
        let state = discovery::required(id).map_err(|e| format!("gremlin {id}: {e}"))?;
        let status = scalar_string(raw_checkpoint(state.as_ref()).get("status"));
        if status != "done" && status != "stopped" {
            return Err(format!(
                "gremlin {id}: status is {status:?} — artifact writes require done or stopped"
            ));
        }
        if artifact.is_empty() {
            return Err("missing 'artifact' field".to_owned());
        }
        let uri =
            Uri::parse(artifact).map_err(|e| format!("invalid artifact URI {artifact:?}: {e}"))?;
        let result = publish_bytes(state.as_ref(), &uri, content.as_bytes())
            .await
            .map_err(|e| format!("failed to write artifact {artifact:?}: {e}"));
        drop(claim);
        result
    }

    pub(crate) fn ensure_scratchpad(&self) -> std::io::Result<PathBuf> {
        scratchpad::ensure(&self.scratchpad)?;
        Ok(self.scratchpad.path().to_path_buf())
    }

    pub(crate) fn clear_scratchpad(&self) -> std::io::Result<()> {
        scratchpad::clear(&self.scratchpad)
    }

    /// Build command resources at the executor boundary, before entering client code.
    pub(crate) fn command_context(
        &self,
        extra_env: Option<std::collections::HashMap<String, String>>,
    ) -> crate::clients::tools::CommandContext {
        crate::clients::tools::CommandContext {
            cwd: Some(self.cwd()),
            base_env: Some(self.env.clone()),
            extra_env,
            command_streams: Some(crate::clients::tools::command_streams::CommandStreams::new(
                crate::executor::state::ToolStreams::new(self.state.clone()),
            )),
            background_commands: self.background_commands.clone(),
            max_tool_output_bytes: self.runtime_config.limits.max_tool_output_bytes,
        }
    }
}

fn is_finished(store: &dyn StateStore) -> bool {
    FINISHED_SLOT.exists(store)
}

fn stored_exit_code(store: &dyn StateStore) -> Option<i64> {
    let checkpoint = store
        .read_checkpoint()
        .and_then(|snapshot| snapshot.decode_object())
        .ok()?;
    checkpoint.get("exit_code").and_then(Value::as_i64)
}

fn exit_code(store: &dyn StateStore) -> Option<i32> {
    stored_exit_code(store).and_then(|code| i32::try_from(code).ok())
}

fn usage_ledger(store: &dyn StateStore) -> Result<UsageLedger, AccountingError> {
    crate::executor::accounting::journal::NativeJournal::snapshot(store)
        .map(|journal| UsageLedger::new(journal.into_records()))
}

impl Gremlin {
    fn checkpoint_is_chat(checkpoint: &Map<String, Value>) -> bool {
        checkpoint.get("kind").and_then(Value::as_str) == Some("chat")
    }

    fn is_chat_for_claimed_resume(&self) -> bool {
        let checkpoint = self
            .state
            .as_ref()
            .read_checkpoint()
            .and_then(|snapshot| snapshot.decode_object())
            .unwrap_or_default();
        Self::checkpoint_is_chat(&checkpoint)
    }

    /// Read metadata without loading the definition or initializing the runtime.
    pub fn status_view(&self) -> GremlinStatus {
        let mut view = GremlinStatus::persisted(
            self.id.as_str(),
            &raw_checkpoint(self.state.as_ref()),
            self.state.as_ref(),
        );
        view.project_root = self.project_root.clone();
        view.workdir = self
            .workdir
            .as_ref()
            .map(|w| w.path().to_path_buf())
            .unwrap_or_default();
        view.bail_info = stage_errors::current(self.state.as_ref());
        view
    }

    pub(in crate::executor) fn observed_usage(&self) -> RunUsage {
        RunUsage::from_tree(&raw_checkpoint(self.state.as_ref()))
    }

    /// Read native accounting without recovery, projection writes, or runtime initialization.
    /// Accounting errors retain typed request conflicts and underlying storage failures.
    pub fn usage_ledger(&self) -> Result<UsageLedger, AccountingError> {
        usage_ledger(self.state.as_ref())
    }

    /// Parse the saved definition without initializing or advancing the runtime.
    pub fn definition_snapshot(&self) -> Result<StaticDefinition, DefinitionSnapshotError> {
        definition_snapshot_from_store(self.state.as_ref())
    }

    /// True once the finished marker exists. By the finished-marker guarantee,
    /// the log is complete and `exit_code()` is set when this returns true.
    /// Performs an uncached stat on every call.
    pub fn is_finished(&self) -> bool {
        is_finished(self.state.as_ref())
    }

    /// The run's recorded exit code, if any (the same field status/info read).
    pub fn exit_code(&self) -> Option<i32> {
        exit_code(self.state.as_ref())
    }

    /// Successful recovery requires publication, not merely terminal fields.
    pub(in crate::executor) fn has_published_success(&self) -> bool {
        self.exit_code() == Some(0)
            && FINISHED_SLOT
                .read(self.state.as_ref())
                .is_ok_and(|marker| marker.is_empty())
    }

    pub(in crate::executor) fn install_registered_run_log(
        &mut self,
    ) -> crate::executor::run_log::RunLog {
        let subscription = crate::events::subscribe_run(self.id.as_str());
        let log = crate::executor::run_log::RunLog::start(
            self.state.clone(),
            self.id.to_string(),
            Some(subscription),
        );
        self.run_log = Some(log.clone());
        log
    }

    pub(crate) fn ensure_run_log(&mut self) -> crate::executor::run_log::RunLog {
        self.run_log
            .get_or_insert_with(|| {
                crate::executor::run_log::RunLog::start(
                    self.state.clone(),
                    self.id.as_str().to_owned(),
                    None,
                )
            })
            .clone()
    }

    pub(crate) fn ensure_accounting(
        &mut self,
    ) -> Result<
        Arc<crate::executor::accounting::AccountingCollector>,
        super::state::contracts::StateError,
    > {
        if let Some(collector) = self.accounting.get() {
            return Ok(collector.clone());
        }
        let log = self.ensure_run_log();
        let collector = crate::executor::accounting::AccountingCollector::start(
            self.id.as_str(),
            self.state.clone(),
            log,
        )?;
        let _ = self.accounting.set(collector.clone());
        Ok(collector)
    }

    pub(crate) async fn flush_accounting(&self) -> Result<(), AccountingError> {
        if let Some(collector) = self.accounting.get() {
            collector.flush().await?;
        }
        Ok(())
    }

    /// Bind a pipeline session to the stage run ID.
    pub(crate) fn next_pipeline_interactive_session(
        &mut self,
        stage_run_id: &str,
    ) -> InteractiveSession {
        self.interactive_sessions
            .as_mut()
            .map_or_else(InteractiveSession::unattached, |sessions| {
                sessions.next_session_for_stage(stage_run_id, self.cancel_token.as_deref())
            })
    }

    /// Admit relaunch on this retained backing under exact inactive-run authority.
    pub(in crate::executor) fn admit_relaunch_claimed(
        &mut self,
        claim: &InactiveRunClaim,
    ) -> Result<(), RunError> {
        if claim.id() != self.id.as_str() {
            return Err(RunError::Message(format!(
                "relaunch claim identity mismatch: worker {}, claim {}",
                self.id,
                claim.id()
            )));
        }
        FINISHED_SLOT
            .delete(self.state.as_ref())
            .map_err(RunError::State)
    }

    /// Reopen the exact inactive run authorized by a borrowed registry claim.
    /// The caller retains the claim through preparation and publication or registration.
    /// Reconstruct a writable handle for executor operations
    /// such as cleanup and recovery, without loading the definition, building
    /// the client, or resolving the environment.
    ///
    /// Read-only callers use [`GremlinView::from`] instead.
    ///
    /// Opening validates the state directory but does not require a loadable
    /// definition snapshot. The definition is loaded later, by
    /// [`Gremlin::init_runtime`], where a missing or unloadable snapshot becomes
    /// a hard error.
    pub(in crate::executor) fn open_claimed(claim: &InactiveRunClaim) -> Result<Gremlin, RunError> {
        let (_, store, raw) = view::open_run_state(claim.id())?;
        let stage_inputs = raw_checkpoint(store.as_ref()).remove("stage_inputs");
        Self::assemble_claimed(claim, store, raw, stage_inputs)
    }

    fn open_confirmed_claimed(claim: &InactiveRunClaim) -> Result<Gremlin, RunError> {
        let requested = validate_gremlin_id(claim.id()).map_err(RunError::Message)?;
        let (store, raw) = confirmed_store(&requested)?;
        let stage_inputs = raw.get("stage_inputs").cloned();
        let mut gremlin = Self::assemble_claimed(claim, store, raw.clone(), stage_inputs)?;
        let attachment = gremlin
            .pinned_definition_bytes(&raw)
            .map_err(RunError::from)
            .and_then(|bytes| gremlin.attach_clean_bytes(&bytes));
        if let Err(error) = attachment {
            log::warn!(
                "gremlin {requested}: could not load definition for clean commands: {error}"
            );
        }
        if !gremlin.definition.clean_cmds().is_empty() {
            match scripts::materialize_confirmed_scripts(gremlin.state.as_ref()) {
                Ok(scripts) => gremlin.scripts = Some(scripts),
                Err(error) => {
                    log::warn!("gremlin {requested}: could not load cleanup scripts: {error}");
                    gremlin.definition = Box::new(StaticDefinition::stub());
                }
            }
        }
        Ok(gremlin)
    }

    fn assemble_claimed(
        claim: &InactiveRunClaim,
        store: Box<dyn StateStore + Send + Sync>,
        raw: Map<String, Value>,
        stage_inputs: Option<Value>,
    ) -> Result<Gremlin, RunError> {
        let gremlin_id = validate_gremlin_id(claim.id()).map_err(RunError::Message)?;
        let selected_store = Arc::<dyn StateStore + Send + Sync>::from(store);
        let project_root = view::project_root_from_tree(&raw);
        let recorded_path = str_field(&raw, "definition_path");
        let workdir = str_field(&raw, "workdir");

        let workdir: Option<WorkDir> =
            (!workdir.is_empty()).then(|| WorkDir::Persistent(PathBuf::from(&workdir)));

        // Runtime loading uses the run's snapshot, never a definition discovered
        // by name. An explicit snapshot refresh still reads the recorded source path.
        let definition_path = (!recorded_path.is_empty())
            .then(|| PathBuf::from(&recorded_path))
            .map(|path| path.canonicalize().unwrap_or(path));

        // `stage_inputs` is what this worker's `bind_argument` resolves against.
        let stage_inputs: HashMap<String, String> = stage_inputs
            .and_then(|value| match value {
                Value::Object(map) => Some(
                    map.into_iter()
                        .map(|(key, value)| (key, value.as_str().unwrap_or("").to_string()))
                        .collect(),
                ),
                _ => None,
            })
            .unwrap_or_default();

        // The stub keeps the resolved path so `definition.path` still names
        // the definition the run used, even though its stages are not loaded.
        let mut stub = StaticDefinition::stub();
        if let Some(path) = &definition_path {
            stub.path = path.clone();
        }
        let definition: Box<dyn GremlinDefinition> = Box::new(stub);

        // Restore the CLI model override if one was recorded at launch.
        let model_override = {
            let mo = str_field(&raw, "model_override");
            if mo.is_empty() {
                None
            } else {
                Some(mo.to_string())
            }
        };

        let runtime_config = RuntimeConfig {
            base_process_env: std::env::vars().collect(),
            ..RuntimeConfig::default()
        };
        let enclosing_model = raw
            .get("enclosing_model")
            .and_then(Value::as_str)
            .filter(|value| !value.is_empty())
            .map(ModelURI::parse)
            .transpose()
            .map_err(RunError::Message)?;
        let enclosing_task_models = raw
            .get("enclosing_task_models")
            .filter(|value| !value.is_null())
            .map(|value| serde_json::from_value(value.clone()))
            .transpose()
            .map_err(|e| RunError::Message(format!("invalid enclosing task models: {e}")))?;

        let scratchpad = scratchpad(&gremlin_id, false).map_err(|error| {
            RunError::Message(format!("failed to allocate scratchpad: {error}"))
        })?;
        Ok(Gremlin {
            scratchpad,
            id: gremlin_id,
            definition_path,
            model_override,
            definition,
            workdir,
            project_root,
            state: selected_store,
            env: HashMap::new(),
            scripts: None,
            loop_iter: "1".to_string(),
            stage_inputs,
            runtime_config,
            cancel_token: None,
            background_commands: None,
            interactive_sessions: None,
            is_daemon_run: false,
            execution_inputs: InputRegistry::default(),
            clean_cmds: Vec::new(),
            enclosing_task_models,
            enclosing_model,
            session_access: Default::default(),
            extra_sandbox_roots: Vec::new(),
            native_definition: None,
            accounting: Default::default(),
            run_log: None,
            resume_cursor: None,
        })
    }

    /// Install the settings selected by the handler reopening this run.
    pub(crate) fn install_config(&mut self, config: Arc<config::Config>) {
        let selection_profile = self
            .state
            .as_ref()
            .read_checkpoint()
            .and_then(|snapshot| snapshot.decode_object())
            .ok()
            .and_then(|mut checkpoint| checkpoint.remove("model_selection_profile"))
            .filter(|value| !value.is_null())
            .map(|value| value.as_str().unwrap_or("").to_owned())
            .unwrap_or_else(|| self.model_override.clone().unwrap_or_default());
        self.runtime_config
            .apply_settings(config, Some(&selection_profile));
    }

    /// Load only the clean commands from the run's hermetic `definition.json`
    /// snapshot, so teardown can run them without a full runtime init.
    ///
    /// This is the teardown-only counterpart to [`Gremlin::init_runtime`]: it
    /// reads the same name-validated snapshot blob through the state store and
    /// parses it with [`StaticDefinition::from_expanded_bytes`] without a model
    /// override. Teardown never uses the model, and this path performs no
    /// profile resolution and reads no settings.yaml. No
    /// bootstrap env sourcing, no client build, and no stage traversal happen
    /// here.
    ///
    /// The handle's recorded [`Gremlin::definition_path`] is used only as the
    /// display path for the clean-commands-only definition installed on
    /// success. A missing or unparseable snapshot is an error; the caller
    /// keeps the handle's previous (stub) definition and decides whether to
    /// continue teardown without clean commands.
    fn attach_clean_cmds(&mut self) -> Result<(), RunError> {
        let bytes = self.live_worker_definition_bytes("definition snapshot not found")?;
        self.attach_clean_bytes(&bytes)
    }

    fn attach_clean_bytes(&mut self, bytes: &[u8]) -> Result<(), RunError> {
        let definition = StaticDefinition::from_expanded_bytes(bytes, None, None)
            .map_err(|error| RunError::Message(error.to_string()))?;

        let clean_cmds = definition.clean_cmds().to_vec();
        if !clean_cmds.is_empty() {
            let display_path = self
                .definition_path
                .clone()
                .unwrap_or_else(|| self.definition.path().to_path_buf());
            self.definition = Box::new(StaticDefinition::with_clean_cmds(display_path, clean_cmds));
        }

        Ok(())
    }

    /// Borrow the worker-owned workspace path, or `None` when no workspace is owned.
    ///
    /// This does not select an execution directory or transfer directory ownership.
    pub fn workdir(&self) -> Option<&Path> {
        self.workdir.as_ref().map(WorkDir::path)
    }

    /// The directory commands run in: the workspace, else the project root, else
    /// the CWD.
    pub fn cwd(&self) -> PathBuf {
        if let Some(workdir) = &self.workdir {
            return workdir.path().to_path_buf();
        }
        if !self.project_root.as_os_str().is_empty() {
            return self.project_root.clone();
        }
        std::env::current_dir().unwrap_or_else(|_| PathBuf::from("."))
    }

    /// The framework substitution variables for a stage.
    pub fn framework_subs(&self, stage_name: &str) -> HashMap<String, String> {
        let mut subs = framework_subs(
            stage_name,
            &self.cwd().to_string_lossy(),
            self.definition
                .default_model()
                .map(ModelURI::model)
                .unwrap_or(""),
        );
        subs.insert(
            "kind".to_string(),
            scalar_string(raw_checkpoint(self.state.as_ref()).get("kind")),
        );
        subs
    }
}

/// The worktree of `definition_path`'s project.
///
/// Walks up from the definition path looking for the nearest ancestor
/// `.gremlins` directory; the parent of that directory is the project root.
/// Falls back to the definition's own parent when no overlay is found.
fn project_root_for(definition_path: &Path) -> PathBuf {
    let canonical = definition_path
        .canonicalize()
        .unwrap_or_else(|_| definition_path.to_path_buf());
    let mut current = canonical.parent();
    while let Some(directory) = current {
        if directory
            .file_name()
            .is_some_and(|name| name == config::overlay_dirname())
        {
            if let Some(parent) = directory.parent() {
                return parent.to_path_buf();
            }
            break;
        }
        current = directory.parent();
    }
    canonical
        .parent()
        .map(Path::to_path_buf)
        .unwrap_or_else(|| PathBuf::from("."))
}

/// Register each stage input that is not a bootstrap source as an artifact.
///
/// An empty value is skipped, matching the Python initializer this replaces: a
/// stage input the operator left blank is indistinguishable from one they never
/// supplied, and registering it would create an empty artifact that a later
/// `skip_if_exists` check would read as satisfied. Failures are logged and
/// skipped too — a stage input that cannot be written is worth complaining
/// about, but it must not abort a launch, because the stage that wanted the
/// artifact will report it precisely.
async fn register_stage_inputs(
    state: &dyn StateStore,
    bootstrap: &Bootstrap,
    stage_inputs: &HashMap<String, String>,
) {
    let source_keys: Vec<String> = bootstrap
        .source
        .as_ref()
        .map(|source| source.all_sources())
        .unwrap_or_default();
    for (key, value) in stage_inputs {
        if value.is_empty() || source_keys.iter().any(|source| source == key) {
            continue;
        }
        let uri_str = format!("artifact://{key}");
        if ArtifactReader::new(state).data_uri(&uri_str).await.is_ok() {
            continue;
        }
        match Uri::parse(&uri_str) {
            Ok(uri) => {
                if let Err(error) = publish_bytes(state, &uri, value.as_bytes()).await {
                    log::warn!("launch: could not register stage input {key:?}: {error}");
                }
            }
            Err(error) => log::warn!("launch: invalid stage input URI {uri_str:?}: {error}"),
        }
    }
}

/// A fork's identity field: the caller's value when non-empty, else the
/// parent's.
fn inherit(value: &str, parent: &Map<String, Value>, field: &str) -> String {
    if value.is_empty() {
        str_field(parent, field)
    } else {
        value.to_string()
    }
}

/// The bootstrap environment script, or `None` when it is absent or blank.
fn bootstrap_script(bootstrap: &Bootstrap) -> Option<&str> {
    let script = bootstrap.env.trim();
    if script.is_empty() {
        None
    } else {
        Some(script)
    }
}

/// Runtime-owned substitution vars. Stages must not assemble these themselves.
pub fn framework_subs(stage_name: &str, cwd: &str, model: &str) -> HashMap<String, String> {
    HashMap::from([
        ("name".to_string(), stage_name.to_string()),
        ("model".to_string(), model.to_string()),
        ("cwd".to_string(), cwd.to_string()),
    ])
}

/// Harness-owned system variables for the run ID, project root and workdir.
///
/// These are both *seeded into* the base the bootstrap script is sourced
/// against and *re-asserted* on top of the result, so the script can read
/// them but can never override them.
pub fn system_env(
    gremlin_id: &str,
    project_root: &Path,
    workdir: Option<&Path>,
    bin: &Path,
) -> HashMap<String, String> {
    let workdir_path = workdir
        .map(|path| path.to_string_lossy().into_owned())
        .unwrap_or_default();

    let mut vars = HashMap::new();
    vars.insert("GREMLINS_GREMLIN_ID".to_string(), gremlin_id.to_string());
    vars.insert(
        "GREMLINS_PROJECT_ROOT".to_string(),
        project_root.to_string_lossy().into_owned(),
    );
    vars.insert("GREMLIN_WORKDIR".to_string(), workdir_path);
    vars.insert(
        "GREMLINS_BIN".to_string(),
        bin.to_string_lossy().into_owned(),
    );
    vars
}

/// Resolve the process environment a gremlin's stages and bootstrap inherit.
///
/// The system variables are seeded into the base *before* the bootstrap script
/// is sourced, so the script can read them (e.g. to place `VIRTUAL_ENV` in the
/// worktree). Use declared artifact bindings for file exchange and the worktree
/// for disposable installs.
///
/// The source values (`stage_inputs`) are also seeded as `GREMLINS_SOURCE_<KEY>`
/// variables, with non-alphanumeric characters replaced by underscores, so a
/// bootstrap script can read launch parameters without depending on artifact
/// files that `launch_cmds` hasn't created yet.
pub(crate) fn resolve_env(
    bootstrap_env: Option<&str>,
    gremlin_id: &str,
    project_root: &Path,
    workdir: Option<&Path>,
    base_env: &HashMap<String, String>,
    stage_inputs: &HashMap<String, String>,
    bin: &Path,
) -> Result<HashMap<String, String>, RunError> {
    let system = system_env(gremlin_id, project_root, workdir, bin);

    let mut base: HashMap<String, String> = base_env.clone();
    base.extend(system.clone());

    // Inject source values so the bootstrap env script can read launch
    // parameters directly (e.g. GREMLINS_SOURCE_TARGET) instead of
    // depending on artifacts that launch_cmds hasn't written yet.
    for (key, value) in stage_inputs {
        let var_name = format!(
            "GREMLINS_SOURCE_{}",
            key.to_ascii_uppercase()
                .chars()
                .map(|c| if c.is_alphanumeric() || c == '_' {
                    c
                } else {
                    '_'
                })
                .collect::<String>()
        );
        base.insert(var_name, value.clone());
    }

    let mut env = match bootstrap_env {
        Some(script) if !script.trim().is_empty() => {
            env_file::source_env_string(script, &base, Some(project_root)).map_err(|error| {
                RunError::BootstrapFailed {
                    exit_code: 1,
                    stderr: error.to_string(),
                }
            })?
        }
        _ => base,
    };

    // Re-assert the system variables on top of whatever the script produced.
    env.extend(system);
    Ok(env)
}

#[cfg(test)]
mod tests {
    async fn init_stub(gremlin: &mut Gremlin) {
        assert!(gremlin.definition.is_stub());
        gremlin.init_runtime(None).await.unwrap();
    }

    fn workspace_path(gremlin: &Gremlin) -> PathBuf {
        gremlin.workdir().expect("a workspace").to_path_buf()
    }

    use super::*;
    use crate::executor::supervisor::run_registry::RunRegistry;
    use crate::executor::test_harness::GremlinBuilder;

    use crate::test_support::{EnvGuard, GitSandbox, Sandbox};

    // Sandbox guards may span awaits: these tests use current-thread runtimes.

    #[tokio::test]
    async fn open_log_and_finished_read_the_store() {
        use crate::executor::state::contracts::AppendSlot;
        use std::io::{Read, Seek, SeekFrom};

        let _sandbox = Sandbox::new();
        let mut gremlin = crate::executor::test_harness::log_reader();
        let view = GremlinView::from("gr-log-reader").unwrap();
        assert_eq!(view.id().as_str(), "gr-log-reader");
        assert!(matches!(view.open_log(), Err(StateError::Io(error))
            if error.kind() == std::io::ErrorKind::NotFound));
        let mut writer = AppendSlot::SLOT_0
            .append(gremlin.state.as_ref())
            .await
            .unwrap();
        writer.write(b"first\nsecond\n").await.unwrap();
        writer.flush().await.unwrap();
        let mut reader = view.open_log().unwrap();
        let mut text = String::new();
        reader.read_to_string(&mut text).unwrap();
        assert_eq!(text, "first\nsecond\n");
        assert_eq!(reader.seek(SeekFrom::End(0)).unwrap(), 13);
        writer.write(b"third\n").await.unwrap();
        writer.close().await.unwrap();
        text.clear();
        reader.read_to_string(&mut text).unwrap();
        assert_eq!(text, "third\n");
        assert_eq!(reader.seek(SeekFrom::End(0)).unwrap(), 19);

        assert!(!view.is_finished());
        assert_eq!(view.exit_code(), None);
        Gremlin::publish_terminal_state(gremlin.id().as_str(), gremlin.state.as_ref(), 17).unwrap();
        assert!(view.is_finished());
        assert_eq!(view.exit_code(), Some(17));
        let other = GremlinBuilder::new([]).stub().id("gr-other-reader").at(
            config::state_root().join("gr-other-reader-0001"),
            config::project_root(),
        );
        let (shutdown_tx, _shutdown_rx) = tokio::sync::watch::channel(false);
        let registry = Arc::new(RunRegistry::new(shutdown_tx));
        let other_claim = registry
            .claim_inactive_run(other.id().as_str())
            .await
            .unwrap();
        assert!(gremlin.admit_relaunch_claimed(&other_claim).is_err());
        assert!(
            view.is_finished(),
            "a different run's claim must preserve completion"
        );
        let claim = registry
            .claim_inactive_run(gremlin.id().as_str())
            .await
            .unwrap();
        gremlin.admit_relaunch_claimed(&claim).unwrap();
        assert!(!view.is_finished(), "finished checks must not be cached");
    }

    #[test]
    fn recorded_model_labels_match_across_backings() {
        fn scenario(store: &dyn StateStore) {
            for (value, expected) in [
                (serde_json::json!(true), Some("True")),
                (serde_json::json!(-7), Some("-7")),
                (serde_json::json!(0), None),
            ] {
                let snapshot = store.read_checkpoint().unwrap();
                let mut tree = snapshot.decode_object().unwrap();
                tree.insert("model".into(), value);
                assert_eq!(
                    store
                        .replace_checkpoint(snapshot.version(), &serde_json::to_vec(&tree).unwrap())
                        .unwrap(),
                    CheckpointWrite::Applied,
                );
                assert_eq!(recorded_model_label(store).as_deref(), expected);
            }
        }

        let _sandbox = Sandbox::new();
        let filesystem = state::create("gr-model-labels", &Map::new(), false).unwrap();
        let directoryless = state::directoryless_store();
        scenario(filesystem.as_ref());
        scenario(&directoryless);
    }

    fn seed_terminal_identity(store: &dyn StateStore) {
        let snapshot = store.read_checkpoint().unwrap();
        let mut tree = snapshot.decode_object().unwrap();
        tree.insert("id".into(), "gr-terminal-test".into());
        assert_eq!(
            store
                .replace_checkpoint(snapshot.version(), &serde_json::to_vec(&tree).unwrap())
                .unwrap(),
            CheckpointWrite::Applied
        );
    }

    #[test]
    fn terminal_publication_clears_invocations_and_marks_finished() {
        fn assert_terminal_state(
            store: &dyn state::contracts::StateStore,
            exit_code: i32,
            status: &str,
        ) {
            seed_terminal_identity(store);
            {
                let snapshot = store.read_checkpoint().expect("read fixture checkpoint");
                let mut candidate = snapshot.decode_object().expect("decode fixture checkpoint");
                candidate.insert(
                    ACTIVE_INVOCATIONS.into(),
                    serde_json::json!({"running": {"stage": "build", "stage_type": "agent"}}),
                );
                let bytes = serde_json::to_vec(&candidate).expect("serialize fixture checkpoint");
                assert_eq!(
                    store
                        .replace_checkpoint(snapshot.version(), &bytes)
                        .expect("replace fixture checkpoint"),
                    crate::executor::state::contracts::CheckpointWrite::Applied,
                );
            }
            Gremlin::publish_terminal_state("gr-terminal-test", store, exit_code).unwrap();
            let checkpoint = store
                .read_checkpoint()
                .expect("read terminal checkpoint")
                .decode_object()
                .expect("decode terminal checkpoint");
            assert!(checkpoint
                .get(ACTIVE_INVOCATIONS)
                .is_none_or(Value::is_null));
            assert!(FINISHED_SLOT.exists(store));
            let raw = history::materialize(store);
            assert_eq!(raw["status"], status);
            assert_eq!(raw["exit_code"], exit_code);
            assert!(raw["ended_at"].is_string());
            Gremlin::publish_terminal_state("gr-terminal-test", store, exit_code + 1).unwrap_err();
            assert_eq!(history::materialize(store), raw);
        }

        for (exit_code, status) in [(0, "done"), (3, "stopped")] {
            let _sandbox = Sandbox::new();
            let data = state::create("gr-terminal-test", &Map::new(), false).unwrap();
            assert_terminal_state(data.as_ref(), exit_code, status);
            let memory = state::directoryless_store();
            assert_terminal_state(&memory, exit_code, status);
        }
    }

    #[test]
    fn terminal_publication_merges_siblings_but_preserves_competing_winners() {
        enum ConcurrentEdit {
            Sibling,
            Identity,
            Attempt,
            Finish,
        }

        fn exercise(store: &dyn StateStore) {
            for edit in [
                ConcurrentEdit::Sibling,
                ConcurrentEdit::Identity,
                ConcurrentEdit::Attempt,
                ConcurrentEdit::Finish,
            ] {
                let snapshot = store.read_checkpoint().unwrap();
                let seed = serde_json::json!({
                    "id": "gr-terminal-test",
                    "sibling": {"before": true},
                    "history_boundary": {"opaque": [1, 2, 3]}
                });
                assert_eq!(
                    store
                        .replace_checkpoint(snapshot.version(), &serde_json::to_vec(&seed).unwrap())
                        .unwrap(),
                    CheckpointWrite::Applied
                );
                let first = store.read_checkpoint().unwrap();
                let mut winner = first.decode_object().unwrap();
                match edit {
                    ConcurrentEdit::Sibling => {
                        winner["sibling"]["concurrent"] = true.into();
                    }
                    ConcurrentEdit::Identity => {
                        winner.insert("id".into(), "gr-other".into());
                    }
                    ConcurrentEdit::Attempt => {
                        winner.insert("attempt".into(), 2.into());
                    }
                    ConcurrentEdit::Finish => {
                        winner.insert("status".into(), "done".into());
                        winner.insert("exit_code".into(), 0.into());
                        winner.insert("ended_at".into(), "competing finish".into());
                    }
                }
                let bytes = serde_json::to_vec(&winner).unwrap();
                assert_eq!(
                    store.replace_checkpoint(first.version(), &bytes).unwrap(),
                    CheckpointWrite::Applied
                );
                let result = Gremlin::commit_terminal_state("gr-terminal-test", store, 0, first);
                if !matches!(edit, ConcurrentEdit::Sibling) {
                    assert!(result.is_err());
                    assert_eq!(store.read_checkpoint().unwrap().bytes(), bytes);
                    assert!(!FINISHED_SLOT.try_exists(store).unwrap());
                } else {
                    result.unwrap();
                    let committed = store.read_checkpoint().unwrap().decode_object().unwrap();
                    assert_eq!(committed["sibling"], winner["sibling"]);
                    assert_eq!(committed["history_boundary"], winner["history_boundary"]);
                    assert_eq!(committed["status"], "done");
                    assert!(FINISHED_SLOT.try_exists(store).unwrap());
                    FINISHED_SLOT.delete(store).unwrap();
                }
            }
        }
        let _sandbox = Sandbox::new();
        let data = state::create("gr-terminal-test", &Map::new(), false).unwrap();
        exercise(data.as_ref());
        let memory = state::directoryless_store();
        exercise(&memory);
    }

    #[test]
    fn finished_marker_is_last_write() {
        let _sandbox = Sandbox::new();
        let data = state::create("gr-terminal-test", &Map::new(), false).unwrap();
        seed_terminal_identity(data.as_ref());
        let attempt = state::AttemptPin::select("gr-terminal-test");
        attempt.assert_worker_backing(data.as_ref());
        Gremlin::publish_terminal_state("gr-terminal-test", data.as_ref(), 0).unwrap();
        attempt.assert_finished_marker_mtime_is_last();
        let raw = history::materialize(data.as_ref());
        assert_eq!(raw["status"], "done");
        assert_eq!(raw["exit_code"], 0);
        assert!(raw["ended_at"].is_string());
    }

    #[test]
    fn view_from_reports_invalid_state_details() {
        let _sandbox = Sandbox::new();
        use state::InvalidStateCase::{Array, BrokenJson, EmptyObject};
        for (case, expected) in [
            (BrokenJson, "invalid run state JSON"),
            (Array, "run state must be a JSON object"),
            (EmptyObject, "run state must be a non-empty JSON object"),
        ] {
            let _fixture = state::invalid_state_fixture(case);
            let error = match GremlinView::from("gr-invalid-state") {
                Ok(_) => panic!("invalid state was accepted"),
                Err(error) => error.to_string(),
            };
            assert!(error.contains(expected), "{error}");
            assert!(error.contains("gr-invalid-state"), "{error}");
        }
    }

    // --- id validation ---

    #[test]
    fn gremlin_id_cases() {
        let cases: [(&str, &[&str], bool); 6] = [
            (
                "accepts_safe_ids",
                &["abc", "a-b_c9", "A1", "a.b", "_", "a-0001"],
                true,
            ),
            (
                "rejects_traversal_and_junk",
                &[
                    "", ".", "..", "a..b", "a/b", "a\\b", "a b", ".a", "a.", "a=b", "é", "a\nb",
                ],
                false,
            ),
            (
                "accepts_hierarchical_ids",
                &[
                    "parent.child",
                    "a.b.c",
                    "plan.build",
                    "x.x.x.x",
                    "parent.group.child",
                    "P.C",
                    "parent.0001",
                ],
                true,
            ),
            (
                "rejects_colon_at_boundaries_or_doubled",
                &[
                    ":bad", "bad:", "a::b", ":", "a:b::c", ":a", "a:", "a.:b", "a:.b",
                ],
                false,
            ),
            (
                "rejects_colon_with_dotdot",
                &["a:..:b", "..:a", "a:.."],
                false,
            ),
            ("rejects_colon_ids", &["P:C", "a:b:c", "a.b:c"], false),
        ];
        for (name, ids, accepted) in cases {
            for &id in ids {
                if accepted {
                    let validated =
                        validate_gremlin_id(id).unwrap_or_else(|e| panic!("{name}: {id:?}: {e}"));
                    assert_eq!(validated.as_str(), id, "{name}: {id:?}");
                } else {
                    let error = validate_gremlin_id(id).expect_err(&format!("{name}: {id:?}"));
                    assert_eq!(
                        error,
                        format!("gremlin_id contains illegal characters: {id:?}: invalid gremlin id {id:?}"),
                        "{name}: {id:?}"
                    );
                }
            }
            if name == "rejects_traversal_and_junk" {
                let id = validate_gremlin_id("a-b_c9").unwrap_or_else(|e| panic!("{name}: {e}"));
                assert_eq!(&*id, "a-b_c9", "{name}: deref");
                assert_eq!(id.to_string(), "a-b_c9", "{name}: display");
                assert_eq!(id.as_str(), "a-b_c9", "{name}: as_str");
                assert_eq!(id.into_string(), "a-b_c9", "{name}: into_string");
            }
        }
    }

    // --- environment resolution ---

    /// The absolute path of `env`, so a bootstrap script that replaces `PATH`
    /// can still reach the binary `source_env_string` uses to read the
    /// environment back.
    fn env_binary() -> String {
        let path = std::env::var("PATH").unwrap_or_default();
        for dir in std::env::split_paths(&path) {
            let candidate = dir.join("env");
            if let Ok(meta) = std::fs::metadata(&candidate) {
                if meta.is_file() && executable(&meta) {
                    return candidate.to_string_lossy().into_owned();
                }
            }
        }
        "env".to_string()
    }

    /// True when at least one execute bit is set — the OS will try.
    #[cfg(unix)]
    fn executable(meta: &std::fs::Metadata) -> bool {
        use std::os::unix::fs::PermissionsExt;
        meta.permissions().mode() & 0o111 != 0
    }

    /// On non-Unix `is_file()` is the best proxy we have.
    #[cfg(not(unix))]
    fn executable(_meta: &std::fs::Metadata) -> bool {
        true
    }

    #[test]
    fn resolve_env_cases() {
        let _guard = EnvGuard::lock();
        // Pin `env` before the script replaces PATH; the loader uses `env -0`.
        let sourced_script = format!(
            "export GREMLINS_TEST_SOURCED=yes\nexport GREMLINS_BIN=/hijacked\nexport PATH=/custom\nhash -p {} env\n",
            env_binary(),
        );
        let cases = [
            ("injects_system_vars", None),
            (
                "sources_and_keeps_system_vars",
                Some(sourced_script.as_str()),
            ),
            (
                "lets_the_script_read_system_vars",
                Some(
                    "export VIRTUAL_ENV=\"${GREMLIN_WORKDIR}/.venv\"\n\
                       export GREMLIN_WORKDIR=/hijacked\n",
                ),
            ),
            ("reports_bootstrap_failure", Some("exit 3")),
            ("injects_source_vars", None),
        ];

        for (name, script) in cases {
            let fails = name == "reports_bootstrap_failure";
            let has_workdir = name == "lets_the_script_read_system_vars";
            let dir = tempfile::tempdir().unwrap();
            let project_root = if fails {
                dir.path().to_path_buf()
            } else {
                dir.path().join("project")
            };
            if script.is_some() && !fails {
                std::fs::create_dir_all(&project_root).unwrap();
            }
            let workdir = dir.path().join("wd");
            let base_env: HashMap<String, String> = std::env::vars().collect();
            let stage_inputs = if name == "injects_source_vars" {
                HashMap::from([
                    ("target".to_string(), "src/main.rs".to_string()),
                    ("drag-model".to_string(), "openai/gpt-4o".to_string()),
                    ("estimates-per-survey".to_string(), "5".to_string()),
                ])
            } else {
                HashMap::new()
            };
            let result = resolve_env(
                script,
                "gr-test",
                &project_root,
                has_workdir.then_some(workdir.as_path()),
                &base_env,
                &stage_inputs,
                Path::new("/saved/bin"),
            );
            if fails {
                assert!(
                    matches!(result, Err(RunError::BootstrapFailed { .. })),
                    "{name}: unexpected {result:?}"
                );
                continue;
            }
            let env = result.unwrap_or_else(|error| panic!("{name}: unexpected {error:?}"));
            match name {
                "injects_system_vars" | "sources_and_keeps_system_vars" => {
                    for (key, expected) in [
                        ("GREMLINS_GREMLIN_ID", "gr-test".into()),
                        ("GREMLINS_PROJECT_ROOT", project_root.to_string_lossy()),
                        ("GREMLIN_WORKDIR", "".into()),
                        ("GREMLINS_BIN", "/saved/bin".into()),
                    ] {
                        assert_eq!(env[key], expected, "{name}: {key}");
                    }
                    if name == "sources_and_keeps_system_vars" {
                        assert_eq!(env["GREMLINS_TEST_SOURCED"], "yes", "{name}");
                        assert_eq!(env["PATH"], "/custom", "{name}");
                    }
                }
                "lets_the_script_read_system_vars" => {
                    assert_eq!(
                        env["VIRTUAL_ENV"],
                        format!("{}/.venv", workdir.display()),
                        "{name}"
                    );
                    assert_eq!(env["GREMLIN_WORKDIR"], workdir.to_string_lossy(), "{name}");
                }
                "injects_source_vars" => {
                    assert_eq!(env["GREMLINS_SOURCE_TARGET"], "src/main.rs", "{name}");
                    assert_eq!(env["GREMLINS_SOURCE_DRAG_MODEL"], "openai/gpt-4o", "{name}");
                    assert_eq!(env["GREMLINS_SOURCE_ESTIMATES_PER_SURVEY"], "5", "{name}");
                }
                _ => unreachable!("{name}"),
            }
        }
    }

    // --- framework substitutions ---

    #[test]
    fn framework_subs_carries_the_three_vars() {
        let subs = framework_subs("plan", "/w", "xai/grok-4");
        assert_eq!(subs.len(), 3);
        assert_eq!(subs["name"], "plan");
        assert_eq!(subs["cwd"], "/w");
        assert_eq!(subs["model"], "xai/grok-4");
    }

    // --- lifecycle ---

    macro_rules! git_fixture {
        () => {{
            let fixture = GitSandbox::new();
            if fixture.is_skipped() {
                eprintln!("git is unavailable; skipping {}", module_path!());
                return;
            }
            fixture
        }};
        ($ephemeral:expr) => {{
            let fixture = git_fixture!();
            let gremlin = init_git_gremlin(&fixture, $ephemeral);
            (fixture, gremlin)
        }};
    }

    fn load_definition(fx: &GitSandbox) -> StaticDefinition {
        StaticDefinition::from_source_file(fx.definition_path(), None, &config::Config::default())
            .unwrap()
    }

    fn init_definition(
        fx: &GitSandbox,
        id: &str,
        definition: &StaticDefinition,
        ephemeral: bool,
    ) -> Result<Gremlin, RunError> {
        Gremlin::init(
            id,
            fx.definition_path(),
            definition,
            &HashMap::new(),
            None,
            &GremlinConfig {
                ephemeral,
                ..Default::default()
            },
            Arc::new(config::Config::default()),
        )
    }

    fn init_git_gremlin(fx: &GitSandbox, ephemeral: bool) -> Gremlin {
        init_definition(fx, "gr-test", &load_definition(fx), ephemeral).unwrap()
    }

    async fn fork_child(
        parent: &Gremlin,
        claim: &InactiveRunClaim,
        definition: StaticDefinition,
    ) -> Gremlin {
        fork_grouped_child(parent, claim, "", "", "", definition).await
    }

    async fn fork_grouped_child(
        parent: &Gremlin,
        claim: &InactiveRunClaim,
        parent_id: &str,
        group: &str,
        key: &str,
        definition: StaticDefinition,
    ) -> Gremlin {
        parent
            .fork_with_context(
                claim,
                parent_id,
                group,
                key,
                None,
                Box::new(definition),
                None,
                parent.enclosing_task_models.as_ref(),
            )
            .await
            .unwrap()
    }

    fn definition_snapshot(gremlin: &Gremlin) -> Value {
        serde_json::from_slice(&definition_bytes_from_store(gremlin.state.as_ref()).unwrap())
            .unwrap()
    }

    fn assert_definition(gremlin: &Gremlin, name: &str) {
        assert_eq!(gremlin.definition.name(), name);
        assert_eq!(
            gremlin.definition.default_model().unwrap().to_string(),
            "model://openai/true"
        );
    }

    async fn assert_resumed_stage(gremlin: &mut Gremlin, check_type: bool) {
        assert_definition(gremlin, "definition");
        let stage = gremlin.definition.next_stage().await.unwrap();
        assert_eq!(stage.name(), "run");
        if check_type {
            assert_eq!(stage.stage_type(), "exec");
        }
        assert_done(gremlin).await;
    }

    async fn assert_done(gremlin: &mut Gremlin) {
        assert!(matches!(
            gremlin.definition.next_stage().await.unwrap(),
            crate::definition::ExecutorStage::Done
        ));
    }

    fn first_child_checkpoint(root: &Path, child_id: &str) -> Value {
        let text = state::first_child_checkpoint_text(root, child_id);
        serde_json::from_str(&text).unwrap_or_else(|e| panic!("{child_id}: {e}"))
    }

    #[tokio::test]
    async fn create_creates_state_and_workspace() {
        let (_fx, mut gremlin) = git_fixture!(false);

        let workdir = workspace_path(&gremlin);
        assert!(workdir.is_dir(), "{workdir:?}");

        assert!(state::checkpoint_entry_present(gremlin.state.as_ref()));
        let raw = gremlin
            .state
            .as_ref()
            .read_checkpoint()
            .unwrap()
            .decode_object()
            .unwrap();
        assert_eq!(raw["id"], gremlin.id().as_str());
        assert_eq!(raw["status"], "running");
        assert_eq!(raw["pid"].as_i64().unwrap(), std::process::id() as i64);
        assert!(raw["definition_path"]
            .as_str()
            .unwrap()
            .ends_with("demo.json"));
        // Construction is cheap: the model label is blank until the run
        // loads the definition, and nothing has been parsed yet.
        assert_eq!(raw["model"], "");
        assert!(gremlin.definition.is_stub());
        assert!(gremlin.env.is_empty());

        // The workspace is on record, and the returned handle agrees with
        // what was persisted.
        assert_eq!(raw["workdir"].as_str().unwrap(), workdir.to_string_lossy());

        // Lazy init is what fills in the runtime fields.
        gremlin.init_runtime(None).await.unwrap();
        assert_eq!(gremlin.definition.name(), "demo");
        assert_eq!(gremlin.env["GREMLINS_GREMLIN_ID"], gremlin.id().as_str());
        assert!(gremlin
            .status_view()
            .artifact_dir()
            .display()
            .to_string()
            .ends_with("artifacts"));
        let raw = gremlin
            .state
            .as_ref()
            .read_checkpoint()
            .unwrap()
            .decode_object()
            .unwrap();
        assert_eq!(raw["model"], "model://openai/true");

        // Idempotent: a second call is a no-op, not a re-parse.
        let path_before = gremlin.definition.path().to_path_buf();
        gremlin.init_runtime(None).await.unwrap();
        assert_eq!(gremlin.definition.path(), path_before);
    }

    #[tokio::test]
    async fn create_then_claimed_open_roundtrips() {
        let (_fx, mut launched) = git_fixture!(false);
        let id = launched.id().to_string();
        let scratchpad = launched.scratchpad.path().to_path_buf();
        let state_display = launched.status_view().state_dir.display().to_string();
        let project_root = launched.project_root.clone();
        let workdir = workspace_path(&launched);
        let definition_path = launched.definition_path.clone();
        launched.init_runtime(None).await.unwrap();
        let definition_name = launched.definition.name().to_string();
        drop(launched);

        let (shutdown_tx, _shutdown_rx) = tokio::sync::watch::channel(false);
        let registry = Arc::new(RunRegistry::new(shutdown_tx));
        let claim = registry.claim_inactive_run(&id).await.unwrap();
        let mut opened = Gremlin::open_claimed(&claim).unwrap();
        assert_eq!(opened.id().as_str(), id);
        assert_eq!(opened.scratchpad.path(), scratchpad);
        assert_eq!(
            opened.status_view().state_dir.display().to_string(),
            state_display
        );
        assert_eq!(opened.project_root, project_root);
        assert_eq!(workspace_path(&opened), workdir);
        assert_eq!(opened.definition_path, definition_path);

        opened.init_runtime(None).await.unwrap();
        assert_eq!(opened.definition.name(), definition_name);
        assert_eq!(opened.env["GREMLINS_GREMLIN_ID"], id);
    }

    #[tokio::test]
    async fn claimed_removal_purges_without_running() {
        const CHILD: &str = "GREMLINS_PURGE_WARNINGS_CHILD";
        if std::env::var_os(CHILD).is_none() {
            let output = std::process::Command::new(std::env::current_exe().unwrap())
                .args([
                    "--exact",
                    "executor::ownership::gremlin::tests::claimed_removal_purges_without_running",
                    "--nocapture",
                ])
                .env(CHILD, "1")
                .output()
                .unwrap();
            assert!(
                output.status.success(),
                "purge child failed: {}",
                String::from_utf8_lossy(&output.stderr)
            );
            return;
        }
        struct Warnings(std::sync::atomic::AtomicUsize);
        impl log::Log for Warnings {
            fn enabled(&self, metadata: &log::Metadata<'_>) -> bool {
                metadata.level() == log::Level::Warn
            }
            fn log(&self, record: &log::Record<'_>) {
                if self.enabled(record.metadata())
                    && record
                        .target()
                        .starts_with("gremlins::executor::ownership::gremlin")
                {
                    self.0.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                }
            }
            fn flush(&self) {}
        }
        static WARNINGS: Warnings = Warnings(std::sync::atomic::AtomicUsize::new(0));
        log::set_logger(&WARNINGS).unwrap();
        log::set_max_level(log::LevelFilter::Warn);
        let fx = git_fixture!();
        let created = init_definition(&fx, "gr-purge1234", &load_definition(&fx), false).unwrap();
        let id = created.id().to_string();
        let workdir = workspace_path(&created);
        let scratchpad = created.ensure_scratchpad().unwrap();
        let attempt = state::AttemptPin::select(&id);
        attempt.assert_worker_backing(created.state.as_ref());
        let family = attempt.mixed_purge_family(&id);
        assert!(created.definition.is_stub());
        drop(created);

        // Claim the inactive run and purge it without initializing a worker.
        let (shutdown_tx, _shutdown_rx) = tokio::sync::watch::channel(false);
        let registry = Arc::new(RunRegistry::new(shutdown_tx));
        registry.remove_run(&id, true).await.unwrap();

        attempt.assert_removed();
        family.assert_confirmed_only_removed();
        assert!(WARNINGS.0.load(std::sync::atomic::Ordering::Relaxed) > 0);
        assert!(!workdir.exists(), "workspace should be gone");
        assert!(!scratchpad.exists(), "scratchpad should be gone");
    }

    #[tokio::test]
    #[allow(clippy::await_holding_lock)]
    async fn claimed_open_then_run_triggers_lazy_init() {
        let (fx, launched) = git_fixture!(false);
        let id = launched.id().to_string();
        let assert_revision_retained = definition_read::assert_launch_revision_retained(&launched);
        let attempt = state::AttemptPin::select(&id);
        attempt.assert_worker_backing(launched.state.as_ref());
        // The compatibility blob and source are not authoritative after commit.
        attempt.remove_definition_mirror();
        std::fs::write(fx.definition_path(), "invalid source").unwrap();
        drop(launched);

        let (shutdown_tx, _shutdown_rx) = tokio::sync::watch::channel(false);
        let registry = Arc::new(RunRegistry::new(shutdown_tx));
        let claim = registry.claim_inactive_run(&id).await.unwrap();
        let handle = Gremlin::open_claimed(&claim).unwrap();
        assert!(handle.definition.is_stub());

        // Run consumes the lazy worker; inspect its retained snapshot privately.
        let result = handle.run(None).await;
        assert!(matches!(result.outcome(), Ok(0)));
        let definition = definition_snapshot_from_store(result.store.as_ref()).unwrap();
        assert_eq!(definition.name(), "demo");
        assert_revision_retained(&result);
    }

    #[tokio::test]
    async fn claimed_child_removal_keeps_cleanup_without_parent_land_actions() {
        let fx = GitSandbox::with_definition(
            r#"{
                "default_model": "openai/true",
                "stages": [],
                "land": {
                    "land_cmds": ["touch parent-land-ran"],
                    "clean_cmds": ["\"$GREMLINS_BIN/cleanup\" > \"$GREMLINS_PROJECT_ROOT/child-clean-ran\""]
                }
            }"#,
        );
        if fx.is_skipped() {
            return;
        }
        let bin = StaticDefinition::overlay_for(fx.definition_path()).join("bin");
        std::fs::create_dir_all(&bin).unwrap();
        std::fs::write(
            bin.join("cleanup"),
            "#!/bin/sh\nprintf 'ancestor script\\n'\n",
        )
        .unwrap();
        let definition = load_definition(&fx);
        let parent = init_definition(&fx, "gr-clean-parent", &definition, false).unwrap();
        let branch = definition.clone_with_stages(Vec::new());
        assert!(branch.land.is_none());
        let (shutdown_tx, _shutdown_rx) = tokio::sync::watch::channel(false);
        let registry = Arc::new(RunRegistry::new(shutdown_tx));
        let claim = registry.claim_inactive_run("gr-clean-child").await.unwrap();
        let child = fork_grouped_child(&parent, &claim, parent.id().as_str(), "", "", branch).await;
        let snapshot = definition_snapshot(&child);
        assert!(snapshot["land"].get("land_cmds").is_none());
        assert_eq!(snapshot["land"]["clean_cmds"].as_array().unwrap().len(), 1);
        let id = child.id().to_string();
        drop(child);
        drop(claim);

        registry.remove_run(&id, true).await.unwrap();
        assert_eq!(
            std::fs::read_to_string(fx.repo_path().join("child-clean-ran")).unwrap(),
            "ancestor script\n"
        );
        assert!(!fx.repo_path().join("parent-land-ran").exists());
    }

    #[tokio::test]
    async fn fork_copies_artifacts_and_seeds_child_state() {
        let (fx, parent) = git_fixture!(false);

        let store = parent.state.as_ref();
        let checkpoint = store.read_checkpoint().unwrap();
        let mut candidate = checkpoint.decode_object().unwrap();
        candidate.remove("definition_args");
        candidate.insert("metadata".into(), Value::Null);
        candidate.insert(
            ACTIVE_INVOCATIONS.into(),
            serde_json::json!({"running": {"stage": "build", "stage_type": "agent"}}),
        );
        assert_eq!(
            store
                .replace_checkpoint(
                    checkpoint.version(),
                    &serde_json::to_vec(&candidate).unwrap()
                )
                .unwrap(),
            CheckpointWrite::Applied,
        );

        let parent_note = Uri::parse("artifact://note.txt").unwrap();
        publish_bytes(parent.state.as_ref(), &parent_note, b"hello")
            .await
            .unwrap();

        let child_provider: Box<dyn GremlinDefinition> = Box::new(load_definition(&fx));
        let model = ModelURI::parse("openai/true").unwrap();
        let task_models = IndexMap::from([("review".to_string(), "openai/true".to_string())]);
        let (shutdown_tx, _shutdown_rx) = tokio::sync::watch::channel(false);
        let registry = Arc::new(RunRegistry::new(shutdown_tx));
        let claim = registry.claim_inactive_run("gr-child").await.unwrap();
        let child = parent
            .fork_with_context(
                &claim,
                "",
                "",
                "",
                None,
                child_provider,
                Some(&model),
                Some(&task_models),
            )
            .await
            .unwrap();
        assert_ne!(child.scratchpad.path(), parent.scratchpad.path());
        state::assert_definition_mirror_present(child.state.as_ref(), true);
        assert_eq!(child.enclosing_model.as_ref(), Some(&model));
        assert_eq!(child.enclosing_task_models.as_ref(), Some(&task_models));

        let child_artifact_display = child.status_view().artifact_dir().display().to_string();
        assert_ne!(
            child_artifact_display,
            parent.status_view().artifact_dir().display().to_string()
        );
        assert!(child_artifact_display.ends_with("artifacts"));
        child
            .assert_artifact_text("artifact://note.txt", "hello")
            .await;

        let raw = history::materialize(child.state.as_ref());
        assert_eq!(raw.get("definition_args"), Some(&serde_json::json!([])));
        assert_eq!(raw.get("metadata"), Some(&Value::Null));
        assert_eq!(raw["id"], "gr-child");
        assert_eq!(raw["status"], "running");
        assert_eq!(raw["enclosing_model"], "model://openai/true");
        assert_eq!(raw["enclosing_task_models"]["review"], "openai/true");
        assert!(raw.get(ACTIVE_INVOCATIONS).is_none());
        assert_eq!(raw["progress_history_complete"], true);
        assert_eq!(raw["progress_history"], serde_json::json!([]));
        assert!(raw["pid"].is_null());
        assert!(raw.get("token_usage").is_none());

        let parent_workdir = workspace_path(&parent);
        let child_workdir = workspace_path(&child);
        assert_ne!(child_workdir, parent_workdir);
        assert!(child_workdir.is_dir(), "{child_workdir:?}");

        // The child's own workspace is on record, never the parent's.
        assert_eq!(
            raw["workdir"].as_str().unwrap(),
            child_workdir.to_string_lossy()
        );

        assert_eq!(child.env, parent.env);
    }

    #[tokio::test]
    async fn fork_keeps_parent_id_unless_one_is_given() {
        let (fx, parent) = git_fixture!(false);

        // Mirrors the reference implementation: an empty argument falls
        // back to whatever the parent state carries (usually the parent's
        // own parent, or nothing at all), never to the parent's own id.
        let (shutdown_tx, _shutdown_rx) = tokio::sync::watch::channel(false);
        let registry = Arc::new(RunRegistry::new(shutdown_tx));
        let claim_a = registry.claim_inactive_run("gr-a").await.unwrap();
        let claim_b = registry.claim_inactive_run("gr-b").await.unwrap();
        let _child_a = fork_child(&parent, &claim_a, load_definition(&fx)).await;
        let _child_b = fork_grouped_child(
            &parent,
            &claim_b,
            "gr-root",
            "group",
            "key",
            load_definition(&fx),
        )
        .await;

        for (child_id, expected) in [("gr-a", ""), ("gr-b", "gr-root")] {
            let raw = first_child_checkpoint(&fx.join(""), child_id);
            assert_eq!(raw["parent_id"], expected, "{child_id}");
        }

        let grouped = first_child_checkpoint(&fx.join(""), "gr-b");
        assert_eq!(grouped["group_name"], "group");
        assert_eq!(grouped["child_key"], "key");
    }

    // --- cleanup ---

    struct CleanupFixture {
        _sandbox: tempfile::TempDir,
        state: state::CleanupFixture,
        workdir: PathBuf,
        gremlin: Gremlin,
    }

    impl CleanupFixture {
        fn new(id: &str, workspace: Option<&str>) -> Self {
            let sandbox = tempfile::tempdir().unwrap();
            let state = state::CleanupFixture::new(sandbox.path(), id);
            let workdir = sandbox.path().join(workspace.unwrap_or("unused"));
            if workspace.is_some() {
                std::fs::create_dir_all(&workdir).unwrap();
            }
            let gremlin = GremlinBuilder::new([]).stub().id(id).cleanup(
                &state,
                workspace.map(|_| WorkDir::Persistent(workdir.clone())),
            );
            Self {
                _sandbox: sandbox,
                state,
                workdir,
                gremlin,
            }
        }
    }

    #[tokio::test]
    async fn clean_true_removes_everything() {
        let fx = CleanupFixture::new("gr-clean", Some("workspace"));
        std::fs::write(fx.workdir.join("file"), "data").unwrap();
        fx.gremlin.clean(true).await;

        assert!(!fx.state.exists(), "state dir should be gone");
        assert!(!fx.workdir.exists(), "workspace should be gone");
    }

    #[tokio::test]
    async fn clean_false_leaves_state_dir_with_closed_marker() {
        let fx = CleanupFixture::new("gr-clean-keep", Some("workspace-keep"));
        fx.gremlin.clean(false).await;

        assert!(!fx.workdir.exists(), "workspace should be gone");
        assert!(fx.state.is_dir(), "state dir should remain");
        assert!(fx.state.closed_is_file(), "closed marker should be present");
    }

    #[tokio::test]
    async fn clean_succeeds_without_a_workspace() {
        let fx = CleanupFixture::new("gr-clean-nowt", None);
        fx.gremlin.clean(true).await;
        assert!(!fx.state.exists());
    }

    #[tokio::test]
    async fn clean_falls_back_to_rmtree_outside_a_git_repo() {
        let mut fx = CleanupFixture::new("gr-clean-nogit", Some("workspace-nogit"));
        let workdir = fx.workdir;
        std::fs::write(workdir.join("file"), "data").unwrap();
        fx.gremlin.project_root = fx._sandbox.path().join("not-a-repo");
        std::fs::create_dir_all(&fx.gremlin.project_root).unwrap();
        fx.gremlin.clean(true).await;

        assert!(!workdir.exists(), "rmtree fallback should remove it");
    }

    // --- hermetic snapshot resume ---

    /// A minimal self-contained definition JSON that an executor test can write
    /// directly into a state directory.
    const HERMETIC_DEFINITION: &str = r#"{"default_model": "openai/true", "stages": [{"name": "run", "type": "exec", "options": {"cmds": ["echo hello"]}}]}"#;

    struct ResumeFixture {
        sandbox: Sandbox,
        id: String,
        state: state::ResumeFixture,
        project_root: PathBuf,
        workdir: PathBuf,
    }

    impl ResumeFixture {
        fn new(id: &str) -> Self {
            let sandbox = Sandbox::new();
            let state = state::ResumeFixture::new(sandbox.path(), id);
            let project_root = sandbox.join("project");
            let workdir = sandbox.join("workspace");
            for path in [project_root.clone(), workdir.clone()] {
                std::fs::create_dir_all(path).unwrap();
            }
            Self {
                sandbox,
                id: id.into(),
                state,
                project_root,
                workdir,
            }
        }

        fn write_state(&self, source: impl serde::Serialize, finished: bool) {
            let state = serde_json::json!({
                "id": self.id, "kind": "demo", "project_root": self.project_root,
                "definition_path": source, "workdir": self.workdir,
                "status": if finished { "finished" } else { "running" }, "pid": null,
                "exit_code": if finished { Some(0) } else { None }, "model": "", "attempt": "0001",
            });
            self.state
                .overwrite_checkpoint(serde_json::to_string_pretty(&state).unwrap().as_bytes())
                .unwrap();
            if let Some((bytes, store)) = self.state.take_optional_initial_publication() {
                publication::initialize(store.as_ref(), &bytes).unwrap();
            }
        }

        fn hermetic(id: &str, body: &str) -> Self {
            let mut fx = Self::new(id);
            fx.workdir = PathBuf::new();
            fx.state.write_alias(body.as_bytes()).unwrap();
            fx.write_state(fx.state.alias_source(), false);
            fx
        }
    }

    #[tokio::test]
    #[allow(clippy::await_holding_lock)]
    async fn claimed_open_with_hermetic_snapshot_loads_saved_definition() {
        let fx = ResumeFixture::hermetic("gr-hermetic", HERMETIC_DEFINITION);
        assert!(fx.state.alias_is_file());

        let (shutdown_tx, _shutdown_rx) = tokio::sync::watch::channel(false);
        let registry = Arc::new(RunRegistry::new(shutdown_tx));
        let claim = registry.claim_inactive_run(&fx.id).await.unwrap();
        let mut gremlin = Gremlin::open_claimed(&claim).unwrap();
        assert_eq!(gremlin.project_root, fx.project_root);
        init_stub(&mut gremlin).await;

        // project_root came from state.json, not from a walk.
        assert_eq!(gremlin.project_root, fx.project_root);
        assert_resumed_stage(&mut gremlin, true).await;
    }

    // --- clean_cmds execution ---

    #[tokio::test]
    #[allow(clippy::await_holding_lock)]
    async fn claimed_open_runs_clean_cmds_before_teardown() {
        let fx = ResumeFixture::new("gr-clean-cmds");

        // A marker file that the clean command will create.
        let marker = fx.sandbox.join("clean-ran");

        // Write a hermetic definition with clean_cmds.
        let definition_json = format!(
            r#"{{"default_model": "openai/true", "stages": [], "land": {{"land_cmds": ["echo land"], "clean_cmds": ["touch {marker_path}"]}}}}"#,
            marker_path = marker.display(),
        );
        fx.state.write_alias(definition_json.as_bytes()).unwrap();

        fx.write_state(fx.state.alias_source(), true);

        let (shutdown_tx, _shutdown_rx) = tokio::sync::watch::channel(false);
        let registry = Arc::new(RunRegistry::new(shutdown_tx));
        let claim = registry.claim_inactive_run(&fx.id).await.unwrap();
        let mut gremlin = Gremlin::open_claimed(&claim).unwrap();
        init_stub(&mut gremlin).await;
        assert!(!gremlin.definition.is_stub());
        assert_eq!(gremlin.definition.clean_cmds().len(), 1);

        gremlin.clean(true).await;

        // The clean command must have run before teardown.
        assert!(
            marker.exists(),
            "clean_cmds should have run and created the marker"
        );
        assert!(
            !fx.state.exists(),
            "state dir should be gone after clean(true)"
        );
    }

    #[tokio::test]
    #[allow(clippy::await_holding_lock)]
    async fn claimed_open_attach_clean_cmds_snapshot_cases() {
        let cases = [
            (
                "loads_snapshot_without_source_definition",
                "gr-attach-clean",
                None,
            ),
            (
                "missing_snapshot_reports_error_and_clean_continues",
                "gr-attach-missing",
                Some("definition snapshot not found"),
            ),
            (
                "malformed_snapshot_reports_error_and_clean_continues",
                "gr-attach-malformed",
                Some("JSON parse error in definition JSON"),
            ),
        ];

        for (name, id, expected_error) in cases {
            let fx = ResumeFixture::new(id);
            let ResumeFixture {
                state,
                workdir,
                project_root,
                ..
            } = &fx;

            // Only the hermetic snapshot is available, not the recorded source.
            let source_definition = project_root.join("since-deleted.json");
            let marker = fx.sandbox.join("clean-ran");
            let bootstrap_ran = fx.sandbox.join("bootstrap-ran");

            // Launch snapshots contain the default model; cleanup needs no settings.
            let definition_json = format!(
                r#"{{"default_model": "openai/true", "stages": [{{"name": "run", "type": "exec", "options": {{"cmds": ["echo hello"]}}}}], "land": {{"clean_cmds": ["touch {marker_path}"]}}, "bootstrap": {{"env": "touch {bootstrap_path}\n"}}}}"#,
                marker_path = marker.display(),
                bootstrap_path = bootstrap_ran.display(),
            );
            match expected_error {
                None => state.write_alias(definition_json.as_bytes()).unwrap(),
                Some("definition snapshot not found") => {}
                Some(_) => state.write_alias(b"\xff\xfe").unwrap(),
            }

            let recorded_source = if expected_error.is_none() {
                source_definition.as_path()
            } else {
                Path::new("")
            };
            fx.write_state(recorded_source, true);

            let (shutdown_tx, _shutdown_rx) = tokio::sync::watch::channel(false);
            let registry = Arc::new(RunRegistry::new(shutdown_tx));
            let claim = registry.claim_inactive_run(&fx.id).await.unwrap();
            let mut gremlin = Gremlin::open_claimed(&claim).unwrap();
            assert!(
                gremlin.definition.is_stub(),
                "{name}: initial definition should be a stub"
            );
            assert!(
                !source_definition.exists(),
                "{name}: source definition should be absent"
            );

            if let Some(expected_error) = expected_error {
                let error = gremlin.attach_clean_cmds().expect_err(name);
                assert!(
                    error.to_string().contains(expected_error),
                    "{name}: error should name {expected_error}: {error}"
                );
                assert!(
                    gremlin.definition.is_stub(),
                    "{name}: failed attach should keep the stub"
                );
            } else {
                gremlin.attach_clean_cmds().expect(name);
                assert_eq!(gremlin.definition.clean_cmds().len(), 1, "{name}");
                assert_eq!(
                    gremlin.definition.path(),
                    source_definition.as_path(),
                    "{name}: clean-only definition should keep the recorded source path as its display path"
                );
            }

            gremlin.clean(true).await;

            if expected_error.is_none() {
                assert!(marker.exists(), "{name}: snapshot clean command must run");
            }
            for (exists, label) in [
                (bootstrap_ran.exists(), "bootstrap.env must not run"),
                (state.exists(), "state teardown must continue"),
                (workdir.exists(), "workspace teardown must continue"),
            ] {
                assert!(!exists, "{name}: {label}");
            }
        }
    }

    #[tokio::test]
    async fn clean_skips_cmds_for_stub_definition() {
        let fx = CleanupFixture::new("gr-clean-stub", Some("workspace"));
        assert!(fx.gremlin.definition.is_stub());
        fx.gremlin.clean(true).await;

        assert!(!fx.state.exists(), "state dir should be gone");
    }
    #[tokio::test]
    async fn ephemeral_init_uses_temp_dirs() {
        let (_fx, gremlin) = git_fixture!(true);

        // State and workspace are temp-backed.
        assert!(
            state::checkpoint_entry_present(gremlin.state.as_ref()),
            "state dir exists"
        );
        let workdir = workspace_path(&gremlin);

        assert!(workdir.exists(), "workdir exists");

        // No files under config roots.
        for (root, label) in [
            (config::state_root(), "state"),
            (config::work_root(), "workdir"),
        ] {
            assert!(
                !root.join(gremlin.id().as_str()).exists(),
                "no {label} under config root"
            );
        }

        // A live temporary run is not discoverable through persisted state.
        assert!(GremlinView::from(gremlin.id().as_str()).is_err());

        // Drop the gremlin — TempDirs clean up.
        drop(gremlin);
        assert!(!workdir.exists(), "workdir cleaned on drop");
    }

    fn nested_definition(with_check: bool) -> StaticDefinition {
        use crate::builders::{AgentBuilder, DefinitionBuilder, DoneVerdict, SequenceBuilder};
        use crate::model_uri::ModelURI;
        let mut agent = AgentBuilder::new("inner").prompt("hi");
        if with_check {
            agent = agent.done_check(|_| async { DoneVerdict::Accept });
        }
        let seq = SequenceBuilder::new("outer")
            .stage(agent.build().unwrap())
            .build()
            .unwrap();
        DefinitionBuilder::new("nested", ModelURI::parse("openai/true").unwrap())
            .stage(seq)
            .build()
            .unwrap()
    }

    async fn native_check(gremlin: &mut Gremlin) -> crate::builders::DoneCheck {
        use crate::definition::ExecutorStage;
        let ExecutorStage::Sequence(seq) = gremlin.definition.next_stage().await.unwrap() else {
            panic!("expected sequence");
        };
        let ExecutorStage::Agent { stage, .. } = &seq.stages[0] else {
            panic!("expected agent");
        };
        stage
            .done_check
            .clone()
            .expect("live callable must be retained")
    }

    #[tokio::test]
    async fn native_check_in_nested_stage_rejects_serialization_and_persistent_launch() {
        let fx = git_fixture!();
        let definition = nested_definition(true);
        assert_eq!(definition.native_check_stage(), Some("inner"));
        let err = definition.serialize().unwrap_err().to_string();
        assert!(err.contains("inner"), "{err}");

        let err = init_definition(&fx, "gr-native", &definition, false)
            .err()
            .expect("persistent launch must fail")
            .to_string();
        assert!(err.contains("inner") && err.contains("ephemeral"), "{err}");
    }

    #[tokio::test]
    async fn native_check_survives_ephemeral_init_runtime_and_plain_definition_round_trips() {
        let fx = git_fixture!();
        let mut gremlin =
            init_definition(&fx, "gr-native-ok", &nested_definition(true), true).unwrap();
        state::assert_definition_mirror_present(gremlin.state.as_ref(), false);
        gremlin.init_runtime(None).await.unwrap();
        native_check(&mut gremlin).await;

        let plain = nested_definition(false);
        let bytes = plain.serialize().unwrap();
        let reloaded = StaticDefinition::deserialize_owned(&bytes).unwrap();
        assert_eq!(reloaded.native_check_stage(), None);
        assert_eq!(reloaded.stage_names(), plain.stage_names());
    }

    #[tokio::test]
    async fn ephemeral_fork_executes_native_check() {
        use crate::builders::{DoneContext, DoneVerdict};

        let fx = git_fixture!();
        let mut parent =
            init_definition(&fx, "gr-native-parent", &nested_definition(true), true).unwrap();
        parent.init_runtime(None).await.unwrap();
        let (shutdown_tx, _shutdown_rx) = tokio::sync::watch::channel(false);
        let registry = Arc::new(RunRegistry::new(shutdown_tx));
        let claim = registry
            .claim_inactive_run("gr-native-child")
            .await
            .unwrap();
        let mut child = fork_grouped_child(
            &parent,
            &claim,
            "gr-native-parent",
            "group",
            "key",
            nested_definition(true),
        )
        .await;
        state::assert_definition_mirror_present(child.state.as_ref(), false);
        child.init_runtime(None).await.unwrap();
        let verdict = native_check(&mut child)
            .await
            .call(DoneContext {
                summary: "done".to_string(),
                transcript: vec![],
                cwd: workspace_path(&child),
                outputs: Vec::new(),
                cancel: CancelToken::new(),
            })
            .await;
        assert_eq!(verdict, DoneVerdict::Accept);
    }

    #[tokio::test]
    async fn ephemeral_fork_propagates_temp_backing() {
        let (fx, parent) = git_fixture!(true);

        let (shutdown_tx, _shutdown_rx) = tokio::sync::watch::channel(false);
        let registry = Arc::new(RunRegistry::new(shutdown_tx));
        let claim = registry.claim_inactive_run("gr-child").await.unwrap();
        let child = fork_child(&parent, &claim, load_definition(&fx)).await;

        // Child state dir is temp-backed (not under config::state_root).
        let child_state_display = child.status_view().state_dir.display().to_string();
        assert!(
            !child_state_display.starts_with(&config::state_root().to_string_lossy().into_owned()),
            "child state is temp-backed"
        );

        // Child workdir is temp-backed.
        let child_workdir = workspace_path(&child);
        assert!(
            !child_workdir.starts_with(config::work_root()),
            "child workdir is temp-backed"
        );

        let parent_scratchpad = parent.ensure_scratchpad().unwrap();
        let child_scratchpad = child.ensure_scratchpad().unwrap();
        assert!(!child_scratchpad.starts_with(config::work_root()));

        // Drop parent and child — all TempDirs clean up.
        drop(child);
        drop(parent);
        assert!(!child_workdir.exists(), "child workdir cleaned on drop");
        assert!(!child_scratchpad.exists());
        assert!(!parent_scratchpad.exists());
    }

    #[tokio::test]
    async fn ephemeral_clean_removes_confirmed_state_before_last_owner_drops() {
        let (_fx, gremlin) = git_fixture!(true);
        let backing = gremlin.state.clone();
        assert!(state::checkpoint_entry_present(backing.as_ref()));
        gremlin.clean(true).await;
        assert!(!state::checkpoint_entry_present(backing.as_ref()));
    }

    #[tokio::test]
    async fn launch_profile_audit_does_not_activate_replacement_dispatch() {
        let sandbox = Sandbox::with_config(Some(
            r#"
 default-model: profile/base
 default-model-by-stage:
   fallback: openai/global
 default-task-models:
   Scout: profile/task
 model-profiles:
   task:
     model: openrouter/test-task
   base:
     model: openai/base
     model-by-stage:
       inherited: openai/inherited
   launch:
     model: openai/launch
     model-by-stage:
       plan: openai/profile-plan
       review*: openai/profile-review
     task-models:
       Implement: profile/task
 "#,
        ));
        let settings = Arc::new(config::Config::load().unwrap());
        let path = sandbox.join("demo.json");
        std::fs::write(
            &path,
            r#"{
            "name": "demo",
            "stages": [{"type": "agent", "name": "plan", "model": "openai/pinned", "prompt": ["test prompt"]}]
        }"#,
        )
        .unwrap();
        let definition =
            StaticDefinition::from_source_file(&path, Some("profile/launch"), &settings).unwrap();
        let mut gremlin = Gremlin::init(
            "audit",
            &path,
            &definition,
            &HashMap::new(),
            Some("profile/launch"),
            &GremlinConfig::default(),
            settings,
        )
        .unwrap();
        let state = gremlin
            .state
            .as_ref()
            .read_checkpoint()
            .unwrap()
            .decode_object()
            .unwrap();
        let audit = &state["definition_history"][0];
        assert_eq!(audit["requested_selection"], "profile/launch");
        let selection = &audit["resolved_selection"];
        assert_eq!(
            selection["default_model"],
            definition.default_model.as_ref().unwrap().to_string()
        );
        for (map, key, expected) in [
            ("stage_models_exact", "plan", "openai/profile-plan"),
            ("stage_models_exact", "inherited", "openai/inherited"),
            ("stage_models_exact", "fallback", "openai/global"),
            ("stage_models_prefix", "review", "openai/profile-review"),
            ("task_models", "Scout", "openrouter/test-task"),
            ("task_models", "Implement", "openrouter/test-task"),
        ] {
            assert_eq!(selection[map][key], expected, "{map}.{key}");
        }
        let snapshot = definition_snapshot(&gremlin);
        assert!(snapshot.get("resolved_model_selection").is_none());
        gremlin.init_runtime(None).await.unwrap();
        assert!(gremlin.runtime_config.resolved_model_selection.is_none());
        let stage = gremlin.definition.next_stage().await.unwrap();
        let client = gremlin.resolve_client(&stage, None).unwrap();
        assert_eq!(client.model(), "pinned");
        let mut unpinned = stage;
        if let crate::definition::ExecutorStage::Agent { model, .. } = &mut unpinned {
            *model = None;
        }
        let enclosing = ModelURI::parse("openai/enclosing").unwrap();
        let client = gremlin.resolve_client(&unpinned, Some(&enclosing)).unwrap();
        assert_eq!(client.model(), "enclosing");
        let client = gremlin.resolve_client(&unpinned, None).unwrap();
        assert_eq!(client.model(), "profile-plan");
    }

    // --- RuntimeConfig::snapshot model-override merge ---

    #[test]
    fn snapshot_profile_model_override_merges_stage_models() {
        let _sandbox = Sandbox::with_config(Some(
            r#"default-model: "profile/deep"
model-profiles:
  deep:
    model: openai/deep
    model-by-stage:
      plan: openai/deep-plan
      review: openai/deep-review
  drag:
    model: openai/drag
    model-by-stage:
      plan: openai/drag-plan
      compile: openai/drag-compile
"#,
        ));
        let settings = Arc::new(config::Config::load().unwrap());

        for (selection, expected) in [
            (
                Some("profile/drag"),
                vec![
                    ("plan", "openai/drag-plan"),
                    ("compile", "openai/drag-compile"),
                    ("review", "openai/deep-review"),
                ],
            ),
            (
                Some("opernouter/anthropic/claude-sonnet-4"),
                vec![
                    ("plan", "openai/deep-plan"),
                    ("review", "openai/deep-review"),
                ],
            ),
            (
                None,
                vec![
                    ("plan", "openai/deep-plan"),
                    ("review", "openai/deep-review"),
                ],
            ),
        ] {
            let config = RuntimeConfig::snapshot(settings.clone(), selection);
            for (stage, model) in expected {
                assert_eq!(
                    config.profile_stage_models_exact.get(stage).unwrap(),
                    model,
                    "selection {selection:?}, stage {stage}"
                );
            }
            if selection != Some("profile/drag") {
                assert!(!config.profile_stage_models_exact.contains_key("compile"));
            }
        }
    }
}
