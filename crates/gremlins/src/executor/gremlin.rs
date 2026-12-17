//! The gremlin handle: identity, environment, workspace, and state.
//!
//! A [`Gremlin`] is the runtime handle for one run — the thing the run loop
//! drives a stage tree through. It owns the resolved [`GremlinDefinition`], the
//! [`StateData`] handle, and it is the single
//! place where a gremlin's environment is assembled.
//!
//! Three constructors cover the lifecycles the Python executor had:
//! [`Gremlin::init`] starts a fresh run in its own workspace directory,
//! [`Gremlin::from`] reconstructs a handle from a persisted state directory
//! (for status checks, cleanup, and recovery), and [`Gremlin::fork`] spins off
//! a child that inherits the parent's artifacts, environment, and — optionally
//! — a fresh workspace.
//!
//! Construction is cheap on purpose. `create` and `from` populate only the
//! path and identity fields; the definition, the artifact registry, the
//! client, and the resolved environment are deferred to
//! [`Gremlin::init_runtime`], which [`Gremlin::run`] calls before it drives a
//! single stage. A caller that only wants a handle — to read metadata, or to
//! `clean` — never pays for the runtime.
//!
//! The environment rules are the subtle part and live in [`resolve_env`]: the
//! five `GREMLIN*` system variables are seeded into the base environment
//! *before* any `bootstrap.env` script is sourced (so the script can read
//! them, e.g. to point `VIRTUAL_ENV` at the workspace), then re-asserted
//! on top afterwards — a script can shape the environment but can never
//! redirect the harness's own paths.

mod definition_read;
mod fork;
mod launch;
mod runtime;
mod status;
mod workspace;
pub use super::accounting::UsageLedger;
pub use crate::usage::RunUsage;
pub(crate) use definition_read::definition_bytes_from_store;
pub use definition_read::{DefinitionReadError, DefinitionSnapshotError};
pub use status::{list_runs, ActiveInvocation, GremlinStatus, RunListing};

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use indexmap::IndexMap;
use serde_json::{Map, Value};

use crate::artifacts::uri::Uri;
use crate::clients::cancel::CancelToken;
use crate::clients::client::{Client, ModelURI};
use crate::clients::execution_input::InputRegistry;
use crate::clients::interactive::{InteractiveSession, InteractiveSessionFactory};
use crate::config;
use crate::core::env_file;
use crate::core::proc::{run_logged_commands, sanitize_log_filename};
use crate::definition::{
    ExecutorStage, GremlinDefinition, ResolvedModelSelection, StaticDefinition,
};
use crate::executor::state::contracts::{
    BlobMode, GremlinBlobReader, StateError, StateStore, FINISHED_MARKER, RUN_LOG_BLOB,
};
use crate::executor::state::{self, StateData};
use crate::executor::str_field;
use crate::executor::vars;
use crate::executor::RunError;
use crate::schemas::bootstrap::Bootstrap;

/// Configuration knobs for [`Gremlin::init`].
///
/// The default (all fields false/empty) gives persistent, resumable storage
/// under the standard `config` roots — the same behaviour as before this
/// struct existed.
#[derive(Debug, Clone, Default)]
pub struct GremlinConfig {
    /// When `true`, state and workspace are both backed by
    /// [`tempfile::TempDir`]s that vanish when the gremlin is dropped.
    /// The runtime operates identically regardless of backing.
    pub ephemeral: bool,
    /// Additional filesystem roots to expose to the agent's tools
    /// sandbox beyond the worktree and artifact directory.
    /// Programmatic-only — not settable from a definition.
    pub extra_sandbox_roots: Vec<PathBuf>,
}

/// Private enum for workspace storage: persistent path or temp dir.
pub enum WorkDir {
    Persistent(PathBuf),
    Temp(tempfile::TempDir),
}

impl WorkDir {
    pub fn path(&self) -> &Path {
        match self {
            WorkDir::Persistent(p) => p.as_path(),
            WorkDir::Temp(t) => t.path(),
        }
    }
}

/// State keys that describe *this* run's live execution and must never leak
/// into a forked child, which starts its own from scratch.
pub(crate) const FORK_TRANSIENT: [&str; 15] = [
    "workdir",
    "parallel_attempts",
    "active_invocations",
    "active_children",
    "token_usage",
    "total_cost_usd",
    "stage",
    "stage_updated_at",
    "sub_stage",
    "active_sequence",
    "ended_at",
    "status",
    "pid",
    "pid_recorded_at",
    "exit_code",
];

/// A validated gremlin id.
///
/// The only way to obtain one is [`validate_gremlin_id`], so a `GremlinId` in
/// hand is proof that the value is safe for use as a path component without
/// encoding: each dot-separated component is `[A-Za-z0-9_-]+`. The string is
/// never empty, never starts or ends with `.`, and never contains `..` or `:`.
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
    state::validate_gremlin_id_format(id)
        .map_err(|e| format!("gremlin_id contains illegal characters: {id:?}: {e}"))?;
    Ok(GremlinId(id.to_string()))
}

/// Snapshot of process-global configuration needed by the run loop.
/// Populated once at construction time so multiple `Gremlin::run()`
/// invocations can coexist in one process without reading global state.
#[derive(Clone, Default)]
pub(crate) struct RuntimeConfig {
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
    /// The run registry: `launch_child` / `stop_child` and the agent loop
    /// reach through this to register/stop runs without a global lock.
    pub registry: Option<Arc<crate::executor::supervisor::run_registry::RunRegistry>>,
}

impl RuntimeConfig {
    /// Metadata only; never installed as a replacement dispatch selection.
    fn launch_model_selection(
        &self,
        definition: &StaticDefinition,
        model_override: Option<&str>,
    ) -> Value {
        let cfg = config::get_global();
        let fallback = definition.default_model.to_string();
        let requested = model_override
            .filter(|value| !value.is_empty())
            .or(self.default_model.as_deref())
            .unwrap_or(&fallback);
        let profile = cfg.as_ref().and_then(|cfg| {
            config::profile_name(requested).and_then(|name| cfg.model_profiles().get(name))
        });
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
                    let resolved = cfg
                        .as_ref()
                        .and_then(|cfg| config::resolve_model_reference(&model, cfg).ok())
                        .unwrap_or(model);
                    (key, resolved)
                })
                .collect::<IndexMap<_, _>>()
        });
        serde_json::json!({
            "requested": requested,
            "default_model": definition.default_model.to_string(),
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
    pub(crate) fn snapshot(model_override: Option<&str>) -> Self {
        let cfg = config::get_global();
        let (stage_exact, stage_prefix) = cfg
            .as_ref()
            .map(|c| c.default_model_by_stage())
            .map(|(e, p)| (e.clone(), p.clone()))
            .unwrap_or_default();

        // Start with the global default profile's model-by-stage (if any).
        let (mut profile_stage_exact, mut profile_stage_prefix) = cfg
            .as_ref()
            .map(|c| c.profile_model_by_stage())
            .map(|(e, p)| (e.clone(), p.clone()))
            .unwrap_or_default();

        // If the CLI override is `profile/<name>`, merge that profile's
        // model-by-stage on top (override wins on conflict).
        if let Some(raw) = model_override {
            if let Some(profile_name) = config::profile_name(raw) {
                if let Some(cfg) = cfg.as_ref() {
                    if let Some(map) = cfg.model_by_stage_for_profile(profile_name) {
                        let (ov_exact, ov_prefix) = config::parse_stage_models(Some(map));
                        profile_stage_exact.extend(ov_exact);
                        profile_stage_prefix.extend(ov_prefix);
                    }
                }
            }
        }

        let default_model = cfg
            .as_ref()
            .and_then(|c| c.default_model().map(String::from));
        let default_task_models = cfg.as_ref().and_then(|c| c.default_task_models().cloned());
        let base_process_env: HashMap<String, String> = std::env::vars().collect();
        Self {
            resolved_model_selection: None,
            stage_models_exact: stage_exact,
            stage_models_prefix: stage_prefix,
            profile_stage_models_exact: profile_stage_exact,
            profile_stage_models_prefix: profile_stage_prefix,
            default_model,
            default_task_models,
            base_process_env,
            registry: None,
        }
    }
}

/// One gremlin run, reconstructed from its state directory.
pub struct Gremlin {
    pub id: GremlinId,
    /// Where the definition source lives, resolved at construction time but not
    /// read until [`Gremlin::init_runtime`]. `None` means no definition could be
    /// located — a handle that reaches `init_runtime` without one is an error.
    pub definition_path: Option<PathBuf>,
    /// The CLI `--model` value this run was launched with, replayed when the
    /// definition is finally loaded.
    pub model_override: Option<String>,
    pub definition: Box<dyn GremlinDefinition>,
    pub workdir: Option<WorkDir>,
    pub project_root: PathBuf,
    pub(crate) state: StateData,
    pub env: HashMap<String, String>,
    pub client: Client,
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
    /// Installed by the supervisor for this run only (never inherited by forks).
    pub(crate) interactive_sessions: Option<InteractiveSessionFactory>,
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
    /// Skills discovered at turn start (skills session).
    pub(crate) discovered_skills: Option<Arc<Vec<crate::skills::LoadedSkill>>>,
    /// Additional sandbox roots carried forward from [`GremlinConfig`].
    /// Threaded through [`Gremlin::cwd_extra_sandbox_roots`] →
    /// [`crate::clients::backend::RunParams::extra_sandbox_roots`] →
    /// the agent-loop sandbox assembly.
    pub(crate) extra_sandbox_roots: Vec<PathBuf>,
    /// A definition holding native (non-serializable) stage functions, kept
    /// alive in process until [`Gremlin::init_runtime`] installs it.
    pub(crate) native_definition: Option<StaticDefinition>,
    /// Shared with the supervisor so abort cannot drop queued native usage.
    pub(crate) accounting: Arc<std::sync::OnceLock<Arc<super::accounting::AccountingCollector>>>,
}

impl Gremlin {
    /// Read metadata without loading the definition or initializing the runtime.
    pub fn status_view(&self) -> GremlinStatus {
        let mut view = GremlinStatus::from_tree(
            self.id.as_str(),
            &self.state.state_tree(),
            self.state.state_dir(),
        );
        view.project_root = self.project_root.clone();
        view.workdir = self
            .workdir
            .as_ref()
            .map(|w| w.path().to_path_buf())
            .unwrap_or_default();
        view.bail_info = self.state.stage_error();
        view
    }

    /// Read native accounting without recovery, projection writes, or runtime initialization.
    pub fn usage_ledger(&self) -> Result<UsageLedger, StateError> {
        super::state::read_usage_records(&self.state.state_dir()).map(UsageLedger::new)
    }

    /// Read active stage invocations without initializing the runtime.
    pub fn active_invocations(&self) -> Vec<ActiveInvocation> {
        status::active_invocations(&self.state.state_tree(), &self.state.state_dir())
    }

    /// Read the committed definition. Only runs without a revision use the legacy alias.
    pub fn definition_bytes(&self) -> Result<Vec<u8>, DefinitionReadError> {
        definition_bytes_from_store(self.state.store_ref())
    }

    /// Parse the saved definition without initializing or advancing the runtime.
    pub fn definition_snapshot(&self) -> Result<StaticDefinition, DefinitionSnapshotError> {
        let bytes = self
            .definition_bytes()
            .map_err(DefinitionSnapshotError::Read)?;
        StaticDefinition::deserialize_owned(&bytes).map_err(DefinitionSnapshotError::Parse)
    }

    /// Persisted parallel-group tries keyed by `/`-joined structural path,
    /// each carrying the local `group` name and its child-id `ordinal`.
    pub fn parallel_tries(&self) -> Option<serde_json::Value> {
        self.state.read_field("parallel_tries")
    }

    /// Read artifact content, optionally selecting a JSON path.
    pub async fn content(
        &self,
        uri_str: &str,
        json_path: Option<&str>,
    ) -> Result<String, Box<dyn std::error::Error>> {
        self.state.content(uri_str, json_path).await
    }

    /// Resolve a land exec block against this run's artifacts without initializing
    /// its runtime or exposing its backing state store.
    pub async fn prepare_land_exec(
        &self,
        exec: &crate::definition::Exec,
    ) -> Result<super::exec_runner::ExecPrepared, super::exec_runner::ExecError> {
        super::exec_runner::prepare_exec(
            exec,
            self.state.store_ref(),
            self.state.store_ref(),
            "",
            &HashMap::new(),
        )
        .await
    }

    /// Open the run log (append-only, newline-terminated lines) for reading.
    /// Returns `NotFound` if the run has not logged yet.
    pub fn open_log(&self) -> Result<GremlinBlobReader, StateError> {
        self.state
            .store_handle()
            .open(RUN_LOG_BLOB, BlobMode::Read)
            .map(GremlinBlobReader)
    }

    /// True once the finished marker exists. By the finished-marker guarantee,
    /// the log is complete and `exit_code()` is set when this returns true.
    /// Performs an uncached stat on every call.
    pub fn is_finished(&self) -> bool {
        self.state.store_handle().exists(FINISHED_MARKER)
    }

    /// The run's recorded exit code, if any (the same field status/info read).
    pub fn exit_code(&self) -> Option<i32> {
        self.state
            .read_field("exit_code")
            .and_then(|value| value.as_i64())
            .and_then(|code| i32::try_from(code).ok())
    }

    /// Adapt a live executor to the model resolution inputs.
    pub(crate) fn resolve_client(
        &self,
        stage: &ExecutorStage,
        enclosing_model: Option<&ModelURI>,
    ) -> Result<Client, RunError> {
        super::model_resolution::resolve_client_with_context(
            stage,
            &self.runtime_config,
            self.state.store_ref(),
            self.definition.default_model(),
            enclosing_model,
            &self.client,
        )
    }

    pub(crate) fn ensure_accounting(
        &self,
    ) -> Result<Arc<super::accounting::AccountingCollector>, super::state::contracts::StateError>
    {
        if let Some(collector) = self.accounting.get() {
            return Ok(collector.clone());
        }
        let collector = super::accounting::AccountingCollector::start(
            self.id.as_str(),
            self.state.store_handle(),
        )?;
        let _ = self.accounting.set(collector.clone());
        Ok(collector)
    }

    pub(crate) async fn flush_accounting(&self) -> Result<(), super::state::contracts::StateError> {
        if let Some(collector) = self.accounting.get() {
            collector.flush().await?;
        }
        Ok(())
    }

    #[allow(dead_code)]
    pub(crate) fn next_interactive_session(&mut self) -> InteractiveSession {
        self.next_interactive_session_with_commands(true)
            .expect("default interactive capability must match")
    }

    /// Mint the next interactive session after resolving the backend's command
    /// capability, so the published slot never advertises stale capabilities.
    pub(crate) fn next_interactive_session_with_commands(
        &mut self,
        accepts_commands: bool,
    ) -> Result<InteractiveSession, String> {
        self.interactive_sessions.as_mut().map_or_else(
            || Ok(InteractiveSession::unattached()),
            |sessions| {
                sessions
                    .next_session_with_commands(accepts_commands, self.cancel_token.as_deref())
                    .map_err(str::to_owned)
            },
        )
    }

    /// Bind a pipeline session to the stage run ID with resolved capabilities.
    pub(crate) fn next_pipeline_interactive_session(
        &mut self,
        stage_run_id: &str,
        accepts_commands: bool,
    ) -> Result<InteractiveSession, String> {
        self.interactive_sessions.as_mut().map_or_else(
            || Ok(InteractiveSession::unattached()),
            |sessions| {
                sessions
                    .next_session_for_stage(
                        stage_run_id,
                        accepts_commands,
                        self.cancel_token.as_deref(),
                    )
                    .map_err(str::to_owned)
            },
        )
    }

    /// Mint the next interactive session eagerly and return its stage_run_id.
    ///
    /// Chat turns call this at turn start to announce the stage run identity
    /// before `run_agent` asks for the session via
    /// [`Self::next_interactive_session`], which then hands back the prepared
    /// session instead of minting another one.
    #[allow(dead_code)]
    pub(crate) fn prepare_interactive_session(&mut self) -> Option<String> {
        self.prepare_interactive_session_with_commands(true)
    }

    /// Prepare and publish a chat execution with its command capability fixed.
    pub(crate) fn prepare_interactive_session_with_commands(
        &mut self,
        accepts_commands: bool,
    ) -> Option<String> {
        self.interactive_sessions.as_mut().map(|sessions| {
            sessions.prepare_next_with_commands(accepts_commands, self.cancel_token.as_deref())
        })
    }

    /// Capture the execution prepared on this gremlin, even if its run ID is reused.
    #[cfg(test)]
    pub(crate) fn prepare_interactive_target_with_commands(
        &mut self,
        accepts_commands: bool,
    ) -> Option<crate::clients::interactive::DebugTarget> {
        self.interactive_sessions.as_mut().map(|sessions| {
            sessions.prepare_target_with_commands(accepts_commands, self.cancel_token.as_deref())
        })
    }

    /// Drop an eagerly prepared interactive session when turn setup aborts
    /// before the stage runner consumes it. The session drop revokes the
    /// published stage run identity and wakes any observers of that execution.
    pub(crate) fn discard_prepared_interactive_session(&mut self) {
        if let Some(sessions) = self.interactive_sessions.as_mut() {
            sessions.discard_prepared();
        }
    }

    /// Reconstruct a handle from a persisted state directory, without touching
    /// the definition, the client, or the environment.
    ///
    /// This is the cheap read: it resolves the paths a caller needs to inspect
    /// a run — its workspace, its project, its definition — and nothing more. A
    /// caller that only wants to read metadata, or to `clean` the run up,
    /// never pays for a definition parse, a client build, or a bootstrap `source`.
    ///
    /// `from` is deliberately lenient about a missing or unloadable snapshot —
    /// status checks must still work — but strict about the state directory itself.
    /// The definition is loaded later, by [`Gremlin::init_runtime`], where a
    /// missing snapshot becomes a hard error.
    pub fn from(id: &str) -> Result<Gremlin, RunError> {
        let gremlin_id = validate_gremlin_id(id).map_err(RunError::Message)?;
        let state_data = StateData::open(gremlin_id.as_str())?;
        let raw = state_data.state_tree();
        if raw.is_empty() {
            let blob = state_data
                .store_ref()
                .open("state.json", state::contracts::BlobMode::Read)
                .map_err(|error| {
                    RunError::Message(format!("failed to read run state for {id:?}: {error}"))
                })?;
            let value: Value = serde_json::from_reader(blob).map_err(|error| {
                RunError::Message(format!("invalid run state JSON for {id:?}: {error}"))
            })?;
            let detail = if value.is_object() {
                "run state must be a non-empty JSON object"
            } else {
                "run state must be a JSON object"
            };
            return Err(RunError::Message(format!("{detail} for {id:?}")));
        }

        let project_root = {
            let from_state = str_field(&raw, "project_root");
            if from_state.is_empty() {
                config::project_root()
            } else {
                PathBuf::from(from_state)
            }
        };
        let recorded_path = str_field(&raw, "definition_path");
        let workdir = str_field(&raw, "workdir");

        let workdir: Option<WorkDir> =
            (!workdir.is_empty()).then(|| WorkDir::Persistent(PathBuf::from(&workdir)));

        // Runtime loading uses the run's snapshot, never a definition discovered
        // by name. An explicit snapshot refresh still reads the recorded source path.
        let definition_path = (!recorded_path.is_empty())
            .then(|| PathBuf::from(&recorded_path))
            .map(|path| path.canonicalize().unwrap_or(path));

        // `stage_inputs` is what bootstrap's `bind_argument` resolves against;
        // an absent or null field is an empty map, exactly as the Python
        // `state_json.get("stage_inputs") or {}` read it.
        let stage_inputs: HashMap<String, String> = state_data
            .read_field("stage_inputs")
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

        // Snapshot the runtime config before gremlin_id is moved.
        let selection_profile = raw
            .get("model_selection_profile")
            .map(|value| value.as_str().unwrap_or(""))
            .unwrap_or_else(|| model_override.as_deref().unwrap_or(""));
        let runtime_config = RuntimeConfig::snapshot(Some(selection_profile));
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

        Ok(Gremlin {
            id: gremlin_id,
            definition_path,
            model_override,
            definition,
            workdir,
            project_root,
            state: state_data,
            env: HashMap::new(),
            client: Client::parse("cmd/true").expect("'cmd/true' is always a valid model spec"),
            loop_iter: "1".to_string(),
            stage_inputs,
            runtime_config,
            cancel_token: None,
            interactive_sessions: None,
            is_daemon_run: false,
            execution_inputs: InputRegistry::default(),
            clean_cmds: Vec::new(),
            enclosing_task_models,
            enclosing_model,
            discovered_skills: None,
            extra_sandbox_roots: Vec::new(),
            native_definition: None,
            accounting: Default::default(),
            resume_cursor: None,
        })
    }

    /// Load only the clean commands from the run's hermetic `definition.json`
    /// snapshot, so teardown can run them without a full runtime init.
    ///
    /// This is the teardown-only counterpart to [`Gremlin::init_runtime`]: it
    /// reads the same name-validated snapshot blob through the state store and
    /// parses it with [`StaticDefinition::from_expanded_bytes`]. A no-op model
    /// fallback is supplied only so an expanded snapshot that omits
    /// `default_model` still parses: teardown never uses the model, and this
    /// path performs no profile resolution and reads no settings.yaml. No
    /// bootstrap env sourcing, no client build, and no stage traversal happen
    /// here.
    ///
    /// The handle's recorded [`Gremlin::definition_path`] is used only as the
    /// display path for the clean-commands-only definition installed on
    /// success. A missing or unparseable snapshot is an error; the caller
    /// keeps the handle's previous (stub) definition and decides whether to
    /// continue teardown without clean commands.
    pub fn attach_clean_cmds(&mut self) -> Result<(), RunError> {
        if self.state.read_field("definition_revision").is_none() {
            return Err(RunError::Message(format!(
                "gremlin {}: definition snapshot not found",
                self.id
            )));
        }

        let bytes = {
            let mut blob = self
                .state
                .open_blob("definition.json", state::contracts::BlobMode::Read)
                .map_err(|error| RunError::Message(error.to_string()))?;
            let mut bytes = Vec::new();
            use std::io::Read;
            blob.read_to_end(&mut bytes)
                .map_err(|error| RunError::Message(error.to_string()))?;
            bytes
        };

        let definition = StaticDefinition::from_expanded_bytes(&bytes, Some("cmd/true"), None)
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
            self.client.model(),
        );
        subs.insert("kind".to_string(), self.state.read_str("kind"));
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
        if state.is_registered(&uri_str).await {
            continue;
        }
        match Uri::parse(&uri_str) {
            Ok(uri) => {
                if let Err(error) = state.write_into_registry(&uri, value).await {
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

/// The five harness-owned system variables, built from a gremlin's paths.
///
/// These are both *seeded into* the base the bootstrap script is sourced
/// against and *re-asserted* on top of the result, so the script can read
/// them but can never override them.
pub fn system_env(
    gremlin_id: &str,
    project_root: &Path,
    workdir: Option<&Path>,
    state_dir: &Path,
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
        "GREMLINS_STATE_DIR".to_string(),
        state_dir.to_string_lossy().into_owned(),
    );
    vars
}

/// Resolve the process environment a gremlin's stages and bootstrap inherit.
///
/// The system variables are seeded into the base *before* the bootstrap script
/// is sourced, so the script can read them (e.g. to point `VIRTUAL_ENV` at the
/// The source values (`stage_inputs`) are also seeded as `GREMLINS_SOURCE_<KEY>`
/// variables, with non-alphanumeric characters replaced by underscores, so a
/// bootstrap script can read launch parameters without depending on artifact
/// files that `launch_cmds` hasn't created yet.
#[allow(clippy::too_many_arguments)]
pub(crate) fn resolve_env(
    bootstrap_env: Option<&str>,
    gremlin_id: &str,
    project_root: &Path,
    workdir: Option<&Path>,
    state_dir: &Path,
    base_env: &HashMap<String, String>,
    stage_inputs: &HashMap<String, String>,
) -> Result<HashMap<String, String>, RunError> {
    let system = system_env(gremlin_id, project_root, workdir, state_dir);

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
        gremlin
            .workdir
            .as_ref()
            .expect("a workspace")
            .path()
            .to_path_buf()
    }

    use super::*;
    use crate::executor::test_harness::GremlinBuilder;

    use crate::executor::state::FileSystemStateStore;
    use crate::test_support::{EnvGuard, GitSandbox, Sandbox};

    // Sandbox guards may span awaits: these tests use current-thread runtimes.

    #[test]
    fn open_log_and_finished_read_the_store() {
        use std::io::Read;

        let dir = tempfile::tempdir().unwrap();
        let gremlin = GremlinBuilder::new([]).stub().id("gr-log-reader").at(
            dir.path().to_path_buf(),
            None,
            dir.path().to_path_buf(),
        );
        assert!(matches!(gremlin.open_log(), Err(StateError::Io(error))
            if error.kind() == std::io::ErrorKind::NotFound));
        gremlin
            .state
            .store_handle()
            .open(RUN_LOG_BLOB, BlobMode::Write)
            .unwrap()
            .write_all(b"first\nsecond\n")
            .unwrap();
        let mut reader = gremlin.open_log().unwrap();
        let mut text = String::new();
        reader.read_to_string(&mut text).unwrap();
        assert_eq!(text, "first\nsecond\n");

        gremlin.state.write_state(&Map::new()).unwrap();
        assert!(!gremlin.is_finished());
        assert_eq!(gremlin.exit_code(), None);
        gremlin.state.write_terminal_state(17);
        assert!(gremlin.is_finished());
        assert_eq!(gremlin.exit_code(), Some(17));
        gremlin.state.store_handle().clear_finished().unwrap();
        assert!(!gremlin.is_finished(), "finished checks must not be cached");
    }

    #[tokio::test]
    async fn aborting_prepared_chat_turn_ends_only_that_execution() {
        let (_sandbox, mut gremlin) = GremlinBuilder::new([]).stub().id("gr-prepared").build();
        let (sessions, handle) = crate::clients::interactive::InteractiveSessionFactory::for_chat();
        gremlin.interactive_sessions = Some(sessions);
        let stage_run_id = gremlin
            .prepare_interactive_session_with_commands(true)
            .unwrap();
        let target = handle.target();
        assert_eq!(handle.target().stage_run_id(), Some(stage_run_id.as_str()));

        gremlin.discard_prepared_interactive_session();
        assert!(target.end_signal().is_ended());
        assert_eq!(handle.target().stage_run_id(), Some(stage_run_id.as_str()));
    }

    #[test]
    fn from_reports_invalid_state_details() {
        let _sandbox = Sandbox::new();
        let state_dir = config::state_root().join("gr-invalid-state-0001");
        std::fs::create_dir_all(&state_dir).unwrap();

        // Attempt discovery requires valid JSON with a matching id; bypass it
        // so malformed blobs reach Gremlin::from's state validation.
        struct ResolverGuard;
        impl Drop for ResolverGuard {
            fn drop(&mut self) {
                StateData::unregister_backend_resolver("from_reports_invalid_state_details");
            }
        }
        let _resolver = ResolverGuard;
        let backend_dir = state_dir.clone();
        StateData::register_backend_resolver("from_reports_invalid_state_details", move |id| {
            (id == "gr-invalid-state").then(|| {
                Ok(
                    Box::new(FileSystemStateStore::from_path(backend_dir.clone()))
                        as Box<dyn state::contracts::StateStore + Send + Sync>,
                )
            })
        });

        for (contents, expected) in [
            ("{broken", "invalid run state JSON"),
            ("[]", "run state must be a JSON object"),
            ("{}", "run state must be a non-empty JSON object"),
        ] {
            std::fs::write(state_dir.join("state.json"), contents).unwrap();
            let error = match Gremlin::from("gr-invalid-state") {
                Ok(_) => panic!("invalid state was accepted"),
                Err(error) => error.to_string(),
            };
            assert!(error.contains(expected), "{error}");
            assert!(error.contains("gr-invalid-state"), "{error}");
        }
    }

    #[test]
    fn gremlin_is_send_sync() {
        fn assert_send<T: Send>() {}
        fn assert_sync<T: Sync>() {}
        assert_send::<Gremlin>();
        assert_sync::<Gremlin>();
    }

    // --- id validation ---

    #[test]
    fn gremlin_id_cases() {
        let cases: [(&str, &[&str], bool); 7] = [
            ("accepts_safe_ids", &["abc", "a-b_c9", "A1", "a.b"], true),
            (
                "rejects_traversal_and_junk",
                &["", "..", "a..b", "a/b", "a b", ".a", "a."],
                false,
            ),
            (
                "accepts_hierarchical_ids",
                &["parent.child", "a.b.c", "plan.build", "x.x.x.x"],
                true,
            ),
            (
                "rejects_colon_at_boundaries_or_doubled",
                &[":bad", "bad:", "a::b", ":", "a:b::c"],
                false,
            ),
            (
                "rejects_colon_with_dotdot",
                &["a:..:b", "..:a", "a:.."],
                false,
            ),
            ("rejects_empty_component", &[".a", "a..b", "a."], false),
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
                    assert!(
                        error.contains(&format!("{id:?}")),
                        "{name}: message should name the id {id:?}: {error}"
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
            "export GREMLINS_TEST_SOURCED=yes\nexport PATH=/custom\nhash -p {} env\n",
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
            let state_dir = dir.path().join("state");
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
                &state_dir,
                &base_env,
                &stage_inputs,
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
                        ("GREMLINS_STATE_DIR", state_dir.to_string_lossy()),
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
        StaticDefinition::from_source_file(fx.definition_path(), None, None).unwrap()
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
        )
    }

    fn init_git_gremlin(fx: &GitSandbox, ephemeral: bool) -> Gremlin {
        init_definition(fx, "gr-test", &load_definition(fx), ephemeral).unwrap()
    }

    async fn fork_child(parent: &Gremlin, id: &str, definition: StaticDefinition) -> Gremlin {
        fork_grouped_child(parent, id, "", "", "", definition).await
    }

    async fn fork_grouped_child(
        parent: &Gremlin,
        id: &str,
        parent_id: &str,
        group: &str,
        key: &str,
        definition: StaticDefinition,
    ) -> Gremlin {
        parent
            .fork(id, parent_id, group, key, None, Box::new(definition), None)
            .await
            .unwrap()
    }

    fn definition_snapshot(gremlin: &Gremlin) -> Value {
        serde_json::from_reader(
            gremlin
                .state
                .open_blob("definition.json", BlobMode::Read)
                .unwrap(),
        )
        .unwrap()
    }

    fn assert_definition(gremlin: &Gremlin, name: &str) {
        assert_eq!(gremlin.definition.name(), name);
        assert_eq!(gremlin.definition.default_model().to_string(), "cmd/true");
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

    fn read_state(path: &Path) -> Value {
        let text = std::fs::read_to_string(path).unwrap_or_else(|e| panic!("{path:?}: {e}"));
        serde_json::from_str(&text).unwrap_or_else(|e| panic!("{path:?}: {e}"))
    }

    #[tokio::test]
    async fn create_creates_state_and_workspace() {
        let (_fx, mut gremlin) = git_fixture!(false);

        let workdir = workspace_path(&gremlin);
        assert!(workdir.is_dir(), "{workdir:?}");

        assert!(gremlin.state.exists("state.json"));
        let raw = gremlin.state.state_tree();
        assert_eq!(raw["id"], gremlin.id.as_str());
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
        assert_eq!(gremlin.env["GREMLINS_GREMLIN_ID"], gremlin.id.as_str());
        assert!(gremlin.state.artifact_uri_display().ends_with("artifacts"));
        let raw = gremlin.state.state_tree();
        assert_eq!(raw["model"], "cmd/true");

        // Idempotent: a second call is a no-op, not a re-parse.
        let path_before = gremlin.definition.path().to_path_buf();
        gremlin.init_runtime(None).await.unwrap();
        assert_eq!(gremlin.definition.path(), path_before);
    }

    #[tokio::test]
    async fn create_then_from_roundtrips() {
        let (_fx, mut launched) = git_fixture!(false);
        let id = launched.id.to_string();
        let mut opened = Gremlin::from(&id).unwrap();

        assert_eq!(opened.id, launched.id);
        assert_eq!(
            opened.state.state_uri_display(),
            launched.state.state_uri_display()
        );
        assert_eq!(opened.project_root, launched.project_root);
        assert_eq!(
            opened.workdir.as_ref().map(|w| w.path()),
            launched.workdir.as_ref().map(|w| w.path())
        );
        assert_eq!(opened.definition_path, launched.definition_path);

        launched.init_runtime(None).await.unwrap();
        opened.init_runtime(None).await.unwrap();
        assert_eq!(opened.definition.name(), launched.definition.name());
        assert_eq!(opened.env["GREMLINS_GREMLIN_ID"], id);
    }

    #[tokio::test]
    async fn from_then_clean_needs_no_run() {
        let (fx, created) = git_fixture!(false);
        let id = created.id.to_string();
        let workdir = workspace_path(&created);
        drop(created);

        // A handle reconstructed purely for cleanup: no `run`, so the
        // definition was never loaded, and `clean` must not need it.
        let handle = Gremlin::from(&id).unwrap();
        assert!(handle.definition.is_stub());
        handle.clean(true).await;

        assert!(!fx.join("state").join(&id).exists());
        assert!(!workdir.exists(), "workspace should be gone");
    }

    #[tokio::test]
    #[allow(clippy::await_holding_lock)]
    async fn clean_preserves_state_dir_with_closed_marker() {
        let (_fx, created) = git_fixture!(false);
        let id = created.id.to_string();
        let workdir = workspace_path(&created);
        let state_dir = created.state.state_dir();
        drop(created);

        // clean(false) preserves the state directory with a closed marker.
        let handle = Gremlin::from(&id).unwrap();
        handle.clean(false).await;

        // State dir still exists with a closed marker.
        assert!(state_dir.is_dir(), "state directory should be preserved");
        assert!(
            state_dir.join("closed").is_file(),
            "closed marker should exist"
        );
        // Workspace is removed.
        assert!(!workdir.exists(), "workspace should be removed");
    }

    #[tokio::test]
    #[allow(clippy::await_holding_lock)]
    async fn from_then_run_triggers_lazy_init() {
        let (fx, launched) = git_fixture!(false);
        let id = launched.id.to_string();
        let revision = launched.state.read_field("definition_revision").unwrap();
        // The compatibility blob and source are not authoritative after commit.
        std::fs::remove_file(launched.state.state_dir().join("definition.json")).unwrap();
        std::fs::write(fx.definition_path(), "invalid source").unwrap();
        drop(launched);

        let mut handle = Gremlin::from(&id).unwrap();
        assert!(handle.definition.is_stub());

        // The resume path: reconstruct cheaply, then drive the run. The
        // definition must have been loaded by the time `run` returns.
        assert_eq!(handle.run(None).await.unwrap(), 0);
        assert_eq!(handle.definition.name(), "demo");
        assert_eq!(
            handle.state.read_field("definition_revision"),
            Some(revision)
        );
        assert_eq!(
            handle
                .state
                .read_field("definition_history")
                .unwrap()
                .as_array()
                .unwrap()
                .len(),
            1
        );
    }

    #[tokio::test]
    async fn reopened_child_keeps_cleanup_without_parent_land_actions() {
        let fx = GitSandbox::with_definition(
            r#"{
                "default_model": "cmd/true",
                "stages": [],
                "land": {
                    "land_cmds": ["touch parent-land-ran"],
                    "clean_cmds": ["touch \"$GREMLINS_PROJECT_ROOT/child-clean-ran\""]
                }
            }"#,
        );
        if fx.is_skipped() {
            return;
        }
        let definition = load_definition(&fx);
        let parent = init_definition(&fx, "gr-clean-parent", &definition, false).unwrap();
        let branch = definition.clone_with_stages(Vec::new());
        assert!(branch.land.is_none());
        let child = fork_child(&parent, "gr-clean-child", branch).await;
        let snapshot = definition_snapshot(&child);
        assert!(snapshot["land"].get("land_cmds").is_none());
        assert_eq!(snapshot["land"]["clean_cmds"].as_array().unwrap().len(), 1);
        drop(child);

        let mut reopened = Gremlin::from("gr-clean-child").unwrap();
        reopened.attach_clean_cmds().unwrap();
        reopened.clean(true).await;
        assert!(fx.repo_path().join("child-clean-ran").exists());
        assert!(!fx.repo_path().join("parent-land-ran").exists());
    }

    #[tokio::test]
    async fn fork_copies_artifacts_and_seeds_child_state() {
        let (fx, parent) = git_fixture!(false);

        let parent_note = Uri::parse("artifact://note.txt").unwrap();
        parent
            .state
            .write_into_registry(&parent_note, "hello")
            .await
            .unwrap();

        let child_provider: Box<dyn GremlinDefinition> = Box::new(load_definition(&fx));
        let model = ModelURI::parse("cmd/true").unwrap();
        let task_models = IndexMap::from([("review".to_string(), "cmd/true".to_string())]);
        let child = parent
            .fork_with_context(
                "gr-child",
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
        assert!(child.state.exists("definition.json"));
        assert_eq!(child.enclosing_model.as_ref(), Some(&model));
        assert_eq!(child.enclosing_task_models.as_ref(), Some(&task_models));

        assert_ne!(
            child.state.artifact_uri_display(),
            parent.state.artifact_uri_display()
        );
        assert!(child.state.artifact_uri_display().ends_with("artifacts"));
        assert_eq!(
            child
                .state
                .content("artifact://note.txt", None)
                .await
                .unwrap(),
            "hello"
        );

        let raw = child.state.state_tree();
        assert_eq!(raw["id"], "gr-child");
        assert_eq!(raw["status"], "running");
        assert_eq!(raw["enclosing_model"], "cmd/true");
        assert_eq!(raw["enclosing_task_models"]["review"], "cmd/true");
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
        fork_child(&parent, "gr-a", load_definition(&fx)).await;
        fork_grouped_child(
            &parent,
            "gr-b",
            "gr-root",
            "group",
            "key",
            load_definition(&fx),
        )
        .await;

        for (child_id, expected) in [("gr-a", ""), ("gr-b", "gr-root")] {
            let raw = read_state(
                &fx.join("state")
                    .join(format!("{child_id}-0001"))
                    .join("state.json"),
            );
            assert_eq!(raw["parent_id"], expected, "{child_id}");
        }

        let grouped = read_state(&fx.join("state").join("gr-b-0001").join("state.json"));
        assert_eq!(grouped["group_name"], "group");
        assert_eq!(grouped["child_key"], "key");
    }

    // --- cleanup ---

    struct CleanupFixture {
        _sandbox: tempfile::TempDir,
        state_dir: PathBuf,
        workdir: PathBuf,
        gremlin: Gremlin,
    }

    impl CleanupFixture {
        fn new(id: &str, workspace: Option<&str>, state: bool) -> Self {
            let sandbox = tempfile::tempdir().unwrap();
            let state_dir = sandbox.path().join("state").join(id);
            let workdir = sandbox.path().join(workspace.unwrap_or("unused"));
            std::fs::create_dir_all(state_dir.join("artifacts")).unwrap();
            if state {
                std::fs::write(state_dir.join("state.json"), "{}").unwrap();
            }
            if workspace.is_some() {
                std::fs::create_dir_all(&workdir).unwrap();
            }
            let gremlin = GremlinBuilder::new([]).stub().id(id).at(
                state_dir.clone(),
                workspace.map(|_| WorkDir::Persistent(workdir.clone())),
                PathBuf::new(),
            );
            Self {
                _sandbox: sandbox,
                state_dir,
                workdir,
                gremlin,
            }
        }
    }

    #[tokio::test]
    async fn clean_true_removes_everything() {
        let fx = CleanupFixture::new("gr-clean", Some("workspace"), true);
        std::fs::write(fx.workdir.join("file"), "data").unwrap();
        fx.gremlin.clean(true).await;

        assert!(!fx.state_dir.exists(), "state dir should be gone");
        assert!(!fx.workdir.exists(), "workspace should be gone");
    }

    #[tokio::test]
    async fn clean_false_leaves_state_dir_with_closed_marker() {
        let fx = CleanupFixture::new("gr-clean-keep", Some("workspace-keep"), true);
        fx.gremlin.clean(false).await;

        assert!(!fx.workdir.exists(), "workspace should be gone");
        assert!(fx.state_dir.is_dir(), "state dir should remain");
        assert!(
            fx.state_dir.join("closed").is_file(),
            "closed marker should be present"
        );
    }

    #[tokio::test]
    async fn clean_succeeds_without_a_workspace() {
        let fx = CleanupFixture::new("gr-clean-nowt", None, false);
        fx.gremlin.clean(true).await;
        let state_dir = fx.state_dir;

        assert!(!state_dir.exists());
    }

    #[tokio::test]
    async fn clean_falls_back_to_rmtree_outside_a_git_repo() {
        let mut fx = CleanupFixture::new("gr-clean-nogit", Some("workspace-nogit"), false);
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
    const HERMETIC_DEFINITION: &str = r#"{"default_model": "cmd/true", "stages": [{"name": "run", "type": "exec", "options": {"cmds": ["echo hello"]}}]}"#;

    struct ResumeFixture {
        sandbox: Sandbox,
        id: String,
        state_dir: PathBuf,
        project_root: PathBuf,
        workdir: PathBuf,
    }

    impl ResumeFixture {
        fn new(id: &str) -> Self {
            let sandbox = Sandbox::new();
            let state_dir = sandbox.join("state").join(format!("{id}-0001"));
            let project_root = sandbox.join("project");
            let workdir = sandbox.join("workspace");
            for path in [
                state_dir.join("artifacts"),
                project_root.clone(),
                workdir.clone(),
            ] {
                std::fs::create_dir_all(path).unwrap();
            }
            Self {
                sandbox,
                id: id.into(),
                state_dir,
                project_root,
                workdir,
            }
        }

        fn open(&self) -> Gremlin {
            Gremlin::from(&self.id).unwrap()
        }

        fn write_state(&self, source: &Path, finished: bool) {
            let state = serde_json::json!({
                "id": self.id, "kind": "demo", "project_root": self.project_root,
                "definition_path": source, "workdir": self.workdir,
                "status": if finished { "finished" } else { "running" }, "pid": null,
                "exit_code": if finished { Some(0) } else { None }, "model": "", "attempt": "0001",
            });
            std::fs::write(
                self.state_dir.join("state.json"),
                serde_json::to_string_pretty(&state).unwrap(),
            )
            .unwrap();
            let alias = self.state_dir.join("definition.json");
            if let Ok(bytes) = std::fs::read(&alias) {
                std::fs::remove_file(&alias).unwrap();
                FileSystemStateStore::from_path(self.state_dir.clone())
                    .initialize_definition(&bytes)
                    .unwrap();
            }
        }

        fn hermetic(id: &str, body: &str) -> Self {
            let mut fx = Self::new(id);
            fx.workdir = PathBuf::new();
            let path = fx.state_dir.join("definition.json");
            std::fs::write(&path, body).unwrap();
            fx.write_state(&path, false);
            fx
        }
    }

    #[tokio::test]
    #[allow(clippy::await_holding_lock)]
    async fn from_with_hermetic_snapshot_loads_saved_definition() {
        let fx = ResumeFixture::hermetic("gr-hermetic", HERMETIC_DEFINITION);
        assert!(fx.state_dir.join("definition.json").is_file());

        let mut gremlin = fx.open();
        assert_eq!(gremlin.project_root, fx.project_root);
        init_stub(&mut gremlin).await;

        // project_root came from state.json, not from a walk.
        assert_eq!(gremlin.project_root, fx.project_root);
        assert_resumed_stage(&mut gremlin, true).await;
    }

    // --- clean_cmds execution ---

    #[tokio::test]
    #[allow(clippy::await_holding_lock)]
    async fn clean_runs_clean_cmds_before_teardown() {
        let fx = ResumeFixture::new("gr-clean-cmds");
        let state_dir = &fx.state_dir;

        // A marker file that the clean command will create.
        let marker = fx.sandbox.join("clean-ran");

        // Write a hermetic definition with clean_cmds.
        let definition_json = format!(
            r#"{{"default_model": "cmd/true", "stages": [], "land": {{"land_cmds": ["echo land"], "clean_cmds": ["touch {marker_path}"]}}}}"#,
            marker_path = marker.display(),
        );
        let definition_path = state_dir.join("definition.json");
        std::fs::write(&definition_path, &definition_json).unwrap();

        fx.write_state(&definition_path, true);

        let mut gremlin = fx.open();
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
            !state_dir.exists(),
            "state dir should be gone after clean(true)"
        );
    }

    #[tokio::test]
    #[allow(clippy::await_holding_lock)]
    async fn attach_clean_cmds_snapshot_cases() {
        let cases = [
            (
                "loads_snapshot_without_default_model",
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
                state_dir,
                workdir,
                project_root,
                ..
            } = &fx;

            // Only the hermetic snapshot is available, not the recorded source.
            let source_definition = project_root.join("since-deleted.json");
            let marker = fx.sandbox.join("clean-ran");
            let bootstrap_ran = fx.sandbox.join("bootstrap-ran");

            // Clean-only parsing must not require a default model or settings.
            let definition_json = format!(
                r#"{{"stages": [{{"name": "run", "type": "exec", "options": {{"cmds": ["echo hello"]}}}}], "land": {{"clean_cmds": ["touch {marker_path}"]}}, "bootstrap": {{"env": "touch {bootstrap_path}\n"}}}}"#,
                marker_path = marker.display(),
                bootstrap_path = bootstrap_ran.display(),
            );
            match expected_error {
                None => {
                    std::fs::write(state_dir.join("definition.json"), &definition_json).unwrap()
                }
                Some("definition snapshot not found") => {}
                Some(_) => std::fs::write(state_dir.join("definition.json"), b"\xff\xfe").unwrap(),
            }

            let recorded_source = if expected_error.is_none() {
                source_definition.as_path()
            } else {
                Path::new("")
            };
            fx.write_state(recorded_source, true);

            let mut gremlin = fx.open();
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
            for (path, label) in [
                (&bootstrap_ran, "bootstrap.env must not run"),
                (state_dir, "state teardown must continue"),
                (workdir, "workspace teardown must continue"),
            ] {
                assert!(!path.exists(), "{name}: {label}: {}", path.display());
            }
        }
    }

    #[tokio::test]
    async fn clean_skips_cmds_for_stub_definition() {
        let fx = CleanupFixture::new("gr-clean-stub", Some("workspace"), true);
        assert!(fx.gremlin.definition.is_stub());
        fx.gremlin.clean(true).await;

        assert!(!fx.state_dir.exists(), "state dir should be gone");
    }
    #[tokio::test]
    async fn ephemeral_init_uses_temp_dirs() {
        let (_fx, gremlin) = git_fixture!(true);

        // State and workspace are temp-backed.
        assert!(gremlin.state.exists("state.json"), "state dir exists");
        let workdir = workspace_path(&gremlin);

        assert!(workdir.exists(), "workdir exists");

        // No files under config roots.
        for (root, label) in [
            (config::state_root(), "state"),
            (config::work_root(), "workdir"),
        ] {
            assert!(
                !root.join(gremlin.id.as_str()).exists(),
                "no {label} under config root"
            );
        }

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
        DefinitionBuilder::new("nested", ModelURI::parse("cmd/true").unwrap())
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
        assert!(!gremlin.state.exists("definition.json"));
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
        let mut child = fork_grouped_child(
            &parent,
            "gr-native-child",
            "gr-native-parent",
            "group",
            "key",
            nested_definition(true),
        )
        .await;
        assert!(!child.state.exists("definition.json"));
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

        let child = fork_child(&parent, "gr-child", load_definition(&fx)).await;

        // Child state dir is temp-backed (not under config::state_root).
        let child_state_display = child.state.state_uri_display();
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

        // Drop parent and child — all TempDirs clean up.
        drop(child);
        drop(parent);
        assert!(!child_workdir.exists(), "child workdir cleaned on drop");
    }

    #[test]
    fn ephemeral_from_is_rejected() {
        // An ephemeral gremlin leaves nothing under config::state_root(),
        // so Gremlin::from() naturally returns an error.
        let result = Gremlin::from("ephemeral-nonexistent");
        assert!(result.is_err(), "from() should fail for ephemeral gremlin");
    }

    #[tokio::test]
    async fn ephemeral_clean_is_noop() {
        let (_fx, gremlin) = git_fixture!(true);

        // clean() on an ephemeral gremlin is harmless — TempDir destructor
        // handles actual cleanup.
        gremlin.clean(true).await;
    }

    #[tokio::test]
    async fn launch_profile_audit_does_not_activate_replacement_dispatch() {
        let sandbox = Sandbox::with_config(Some(
            r#"
 default-model: profile/base
 default-model-by-stage:
   fallback: cmd/global
 default-task-models:
   Scout: profile/task
 model-profiles:
   task:
     model: openrouter/test-task
   base:
     model: cmd/base
     model-by-stage:
       inherited: cmd/inherited
   launch:
     model: cmd/launch
     model-by-stage:
       plan: cmd/profile-plan
       review*: cmd/profile-review
     task-models:
       Implement: profile/task
 "#,
        ));
        config::init_global().unwrap();
        let path = sandbox.join("demo.json");
        std::fs::write(
            &path,
            r#"{
            "name": "demo",
            "stages": [{"type": "agent", "name": "plan", "model": "cmd/pinned", "prompt": ["test prompt"]}]
        }"#,
        )
        .unwrap();
        let definition =
            StaticDefinition::from_source_file(&path, Some("profile/launch"), Some("profile/base"))
                .unwrap();
        let mut gremlin = Gremlin::init(
            "audit",
            &path,
            &definition,
            &HashMap::new(),
            Some("profile/launch"),
            &GremlinConfig::default(),
        )
        .unwrap();
        let state = gremlin.state.state_tree();
        let audit = &state["definition_history"][0];
        assert_eq!(audit["requested_selection"], "profile/launch");
        let selection = &audit["resolved_selection"];
        assert_eq!(
            selection["default_model"],
            definition.default_model.to_string()
        );
        for (map, key, expected) in [
            ("stage_models_exact", "plan", "cmd/profile-plan"),
            ("stage_models_exact", "inherited", "cmd/inherited"),
            ("stage_models_exact", "fallback", "cmd/global"),
            ("stage_models_prefix", "review", "cmd/profile-review"),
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
        let enclosing = ModelURI::parse("cmd/enclosing").unwrap();
        let client = gremlin.resolve_client(&unpinned, Some(&enclosing)).unwrap();
        assert_eq!(client.model(), "enclosing");
        let client = gremlin.resolve_client(&unpinned, None).unwrap();
        assert_eq!(client.model(), "profile-plan");
        config::clear_global();
    }

    // --- RuntimeConfig::snapshot model-override merge ---

    #[test]
    fn snapshot_profile_model_override_merges_stage_models() {
        let _sandbox = Sandbox::with_config(Some(
            r#"default-model: "profile/deep"
model-profiles:
  deep:
    model: cmd/deep
    model-by-stage:
      plan: cmd/deep-plan
      review: cmd/deep-review
  drag:
    model: cmd/drag
    model-by-stage:
      plan: cmd/drag-plan
      compile: cmd/drag-compile
"#,
        ));
        config::init_global().unwrap();

        for (selection, expected) in [
            (
                Some("profile/drag"),
                vec![
                    ("plan", "cmd/drag-plan"),
                    ("compile", "cmd/drag-compile"),
                    ("review", "cmd/deep-review"),
                ],
            ),
            (
                Some("opernouter/anthropic/claude-sonnet-4"),
                vec![("plan", "cmd/deep-plan"), ("review", "cmd/deep-review")],
            ),
            (
                None,
                vec![("plan", "cmd/deep-plan"), ("review", "cmd/deep-review")],
            ),
        ] {
            let config = RuntimeConfig::snapshot(selection);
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

        config::clear_global();
    }
}
