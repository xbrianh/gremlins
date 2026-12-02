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
//! path and identity fields; the definition YAML, the artifact registry, the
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
mod status;
pub(crate) use definition_read::definition_bytes_from_store;
pub use definition_read::DefinitionReadError;
pub use status::{list_runs, ActiveInvocation, GremlinStatus, RunListing, RunUsage};

use std::collections::HashMap;
use std::io::Write;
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
use crate::core::proc::{run_logged_commands, sanitize_log_filename};
use crate::core::{discovery, env_file};
use crate::definition::{
    ExecutorStage, GremlinDefinition, ResolvedModelSelection, StaticDefinition,
};
use crate::executor::state::{
    self, BlobMode, GremlinBlobReader, StateData, StateError, StateStore, FINISHED_MARKER,
    RUN_LOG_BLOB,
};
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
    /// Programmatic-only — not settable from YAML.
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
    "subprocess_cost_usd",
    "total_cost_usd",
    "stage",
    "stage_updated_at",
    "sub_stage",
    "active_sequence",
    "ended_at",
    "status",
    "pid",
    "exit_code",
];

/// A validated gremlin id.
///
/// The only way to obtain one is [`validate_gremlin_id`], so a `GremlinId` in
/// hand is proof that the value is safe for use as a path component after
/// applying [`state::state_safe_id`] (which encodes `:` as `=` for filesystem
/// safety on macOS): each colon-separated component is `[A-Za-z0-9_-]+`, the
/// string is never empty, never contains `..`, never starts or ends with `:`,
/// and never contains `::`.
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
/// The `:` character separates hierarchy levels (e.g. `parent:child`).
/// `:` may NOT appear at the start, at the end, or consecutively (`::`).
/// Each colon-separated component must be non-empty and match
/// `[A-Za-z0-9_-]+`. `..` is rejected anywhere in the full string.
/// The empty string is rejected too.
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
    /// Where the definition YAML lives, resolved at construction time but not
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
    /// Bootstrap's `bind_artifact` DSL reads from here: a source key that is
    /// absent or empty is an optional source with nothing to bind.
    pub stage_inputs: HashMap<String, String>,
    pub(crate) runtime_config: RuntimeConfig,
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

    /// Read active stage invocations without initializing the runtime.
    pub fn active_invocations(&self) -> Vec<ActiveInvocation> {
        status::active_invocations(&self.state.state_tree(), &self.state.state_dir())
    }

    /// Read the committed definition. Only runs without a revision use the legacy alias.
    pub fn definition_bytes(&self) -> Result<Vec<u8>, DefinitionReadError> {
        definition_bytes_from_store(self.state.store_ref())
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
    ) -> Result<Arc<super::accounting::AccountingCollector>, super::state::StateError> {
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

    pub(crate) async fn flush_accounting(&self) -> Result<(), super::state::StateError> {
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

    /// Start a fresh run: generate an id, reserve the state directory, create
    /// a workspace directory, write `state.json` and a hermetic `definition.json`,
    /// and return a handle ready for [`Gremlin::run`].
    ///
    /// This is the single library-owned creation path — the CLI calls it and
    /// then spawns the child; nothing else is needed to bootstrap a gremlin.
    ///
    /// `definition_name` seeds the generated id (`<name>-<4-hex>`).
    /// `definition` is the already-loaded [`GremlinDefinition`] (the CLI parses
    /// it for arg validation); it is serialized into the hermetic snapshot but
    /// the handle itself carries only a stub — [`Gremlin::init_runtime`] loads
    /// the real definition when [`Gremlin::run`] is called.
    pub fn init(
        definition_name: &str,
        definition_path: &Path,
        _definition: &StaticDefinition,
        stage_inputs: &HashMap<String, String>,
        model_override: Option<&str>,
        config: &GremlinConfig,
    ) -> Result<Gremlin, RunError> {
        // Validate definition_name as a safe gremlin-id component before
        // touching the filesystem. The hex suffix only adds alphanumeric
        // chars, so a valid name guarantees a valid candidate.
        validate_gremlin_id(definition_name).map_err(RunError::Message)?;

        // A native function cannot be persisted: only an in-process
        // (ephemeral) run may carry one, and it keeps the live definition.
        let native_stage = _definition.native_check_stage();
        if let (Some(stage), false) = (native_stage, config.ephemeral) {
            return Err(RunError::Message(format!(
                "stage {stage:?} has a native done check and cannot be launched from a persisted definition; use an ephemeral run"
            )));
        }

        // 1. Generate a gremlin id with collision-avoidance.
        let gremlin_id = if config.ephemeral {
            // Ephemeral: use a large random token (16 hex chars) plus an
            // in-process uniqueness check — no filesystem reservation.
            static SEEN: std::sync::Mutex<Option<std::collections::HashSet<String>>> =
                std::sync::Mutex::new(None);
            loop {
                let hex = state::token_hex(8);
                let candidate = format!("{definition_name}-{hex}");
                let mut seen = SEEN.lock().unwrap();
                let set = seen.get_or_insert_with(std::collections::HashSet::new);
                if set.insert(candidate.clone()) {
                    break GremlinId(candidate);
                }
            }
        } else {
            loop {
                let hex = state::token_hex(2);
                let candidate = format!("{definition_name}-{hex}");
                // Reject candidates whose legacy (non-padded) directory
                // already exists so that a new run never reuses a stale id.
                let legacy = config::state_root().join(&candidate);
                if legacy.is_dir() {
                    continue;
                }
                match std::fs::create_dir(state::attempt_dir_path(&candidate, 1)) {
                    Ok(()) => break GremlinId(candidate),
                    Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => continue,
                    Err(e) => {
                        return Err(RunError::Message(format!(
                            "failed to create state dir: {e}"
                        )))
                    }
                }
            }
        };

        let definition_path = definition_path
            .canonicalize()
            .unwrap_or_else(|_| definition_path.to_path_buf());

        let project_root = project_root_for(&definition_path);

        // 2. Create the workdir.
        let workdir = if config.ephemeral {
            let temp = tempfile::TempDir::new()
                .map_err(|e| RunError::Message(format!("failed to create temp workdir: {e}")))?;
            WorkDir::Temp(temp)
        } else {
            let path = config::work_root().join(gremlin_id.as_str());
            std::fs::create_dir_all(&path).map_err(|e| {
                RunError::Message(format!("failed to create workdir {}: {e}", path.display()))
            })?;
            WorkDir::Persistent(path)
        };
        let workdir_str = workdir.path().to_string_lossy().into_owned();

        // 3. Build initial state and create StateData (which writes state.json).
        let definition_path_str = definition_path.to_string_lossy().into_owned();

        let inputs: Map<String, Value> = stage_inputs
            .iter()
            .map(|(key, value)| (key.clone(), Value::String(value.clone())))
            .collect();

        let mut initial = Map::new();
        initial.insert("id".to_string(), Value::String(gremlin_id.to_string()));
        if !initial.contains_key("kind") {
            initial.insert("kind".to_string(), Value::String(String::new()));
        }
        initial.insert(
            "project_root".to_string(),
            Value::String(project_root.to_string_lossy().into_owned()),
        );
        initial.insert("workdir".to_string(), Value::String(workdir_str.clone()));
        initial.insert("status".to_string(), Value::String("running".to_string()));
        if !initial.contains_key("started_at") {
            initial.insert("started_at".to_string(), Value::String(state::now_stamp()));
        }
        if !initial.contains_key("description") {
            initial.insert("description".to_string(), Value::String(String::new()));
        }
        if !initial.contains_key("parent_id") {
            initial.insert("parent_id".to_string(), Value::String(String::new()));
        }
        if !initial.contains_key("definition_args") {
            initial.insert("definition_args".to_string(), Value::Array(Vec::new()));
        }
        initial.insert("model".to_string(), Value::String(String::new()));
        initial.insert(
            "model_override".to_string(),
            Value::String(model_override.unwrap_or("").to_string()),
        );
        initial.insert(
            "model_selection_profile".to_string(),
            Value::String(model_override.unwrap_or("").to_string()),
        );
        initial.insert(
            "definition_path".to_string(),
            Value::String(definition_path_str.clone()),
        );
        initial.insert("stage".to_string(), Value::String("starting".to_string()));
        initial.insert("pid".to_string(), Value::from(std::process::id() as i64));
        initial.insert("stage_inputs".to_string(), Value::Object(inputs));
        if !initial.contains_key("attempt") {
            initial.insert("attempt".to_string(), Value::String(String::new()));
        }
        if !initial.contains_key("group_name") {
            initial.insert("group_name".to_string(), Value::String(String::new()));
        }
        if !initial.contains_key("child_key") {
            initial.insert("child_key".to_string(), Value::String(String::new()));
        }
        initial.insert("exit_code".to_string(), Value::Null);
        if !initial.contains_key("metadata") {
            initial.insert("metadata".to_string(), Value::Object(Map::new()));
        }

        let state = match StateData::new(gremlin_id.as_str(), &initial, config.ephemeral) {
            Ok(s) => s,
            Err(error) => {
                return Err(RunError::Message(format!(
                    "failed to create state: {error}"
                )));
            }
        };

        let runtime_config = RuntimeConfig::snapshot(model_override);

        // Write the hermetic definition.json snapshot now, before we
        // return the handle, so the spawned child always sees the
        // definition as it was at launch time — no TOCTTOU window.
        if native_stage.is_none() {
            let mut snapshot = _definition.to_expanded_json();
            // Audit only: resolved_model_selection would activate resume's
            // replacement dispatch and override explicit stage/call-site pins.
            snapshot["launch_model_selection"] =
                runtime_config.launch_model_selection(_definition, model_override);
            let yaml_bytes = serde_json::to_vec(&snapshot)
                .map_err(|e| RunError::Message(format!("failed to serialize definition: {e}")))?;
            state.initialize_definition(&yaml_bytes).map_err(|e| {
                RunError::Message(format!("failed to write hermetic definition: {e}"))
            })?;
        }

        // Point the stub at the source path: `init_runtime` reads the hermetic
        // snapshot through the store and falls back to the source only when no
        // snapshot blob exists.
        let mut stub = StaticDefinition::stub();
        stub.path = definition_path.clone();
        let stub: Box<dyn GremlinDefinition> = Box::new(stub);

        let gremlin = Gremlin {
            id: gremlin_id,
            definition_path: Some(definition_path),
            model_override: model_override.map(String::from),
            definition: stub,
            workdir: Some(workdir),
            project_root: project_root.to_path_buf(),
            state,
            env: HashMap::new(),
            client: Client::parse("cmd/true").expect("'cmd/true' is always a valid model spec"),
            loop_iter: "1".to_string(),
            stage_inputs: stage_inputs.clone(),
            runtime_config,
            cancel_token: None,
            interactive_sessions: None,
            is_daemon_run: false,
            execution_inputs: InputRegistry::default(),
            clean_cmds: Vec::new(),
            enclosing_task_models: None,
            enclosing_model: None,
            discovered_skills: None,
            extra_sandbox_roots: config.extra_sandbox_roots.clone(),
            native_definition: native_stage.map(|_| _definition.clone()),
            accounting: Default::default(),
        };

        // 5. Create an empty log file.
        gremlin
            .state
            .open_blob(RUN_LOG_BLOB, state::BlobMode::Write)
            .map_err(|e| RunError::Message(format!("failed to create log: {e}")))?;

        Ok(gremlin)
    }

    /// Reconstruct a handle from a persisted state directory, without touching
    /// the definition, the client, or the environment.
    ///
    /// This is the cheap read: it resolves the paths a caller needs to inspect
    /// a run — its workspace, its project, its definition — and nothing more. A
    /// caller that only wants to read metadata, or to `clean` the run up,
    /// never pays for a YAML parse, a client build, or a bootstrap `source`.
    ///
    /// `from` is deliberately lenient about a missing or unloadable definition —
    /// status checks must still work on a run whose definition has since been
    /// deleted — but strict about the state directory itself. The definition is
    /// loaded later, by [`Gremlin::init_runtime`], which is also where a
    /// missing definition becomes a hard error.
    pub fn from(id: &str) -> Result<Gremlin, RunError> {
        let gremlin_id = validate_gremlin_id(id).map_err(RunError::Message)?;
        let state_data = StateData::open(gremlin_id.as_str())?;
        let raw = state_data.state_tree();
        if raw.is_empty() {
            let blob = state_data
                .store_ref()
                .open("state.json", state::BlobMode::Read)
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

        let kind = str_field(&raw, "kind");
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

        // `definition_path` records the *source* path the run was launched
        // from (or the kind-resolved path): the hermetic `definition.json`
        // snapshot is loaded through the store by `init_runtime`, not read by
        // filesystem path here. Prefer the exact recorded source path, and
        // only resolve by kind when no path was recorded, so a same-named
        // project definition added or changed since launch does not replace
        // the path the run actually used.
        let definition_path = (!recorded_path.is_empty())
            .then(|| PathBuf::from(&recorded_path))
            .or_else(|| {
                (!kind.is_empty())
                    .then(|| resolve_definition_in_project(&kind, &project_root))
                    .flatten()
            })
            // Canonicalise so a caller comparing the handle's path to a resolved
            // one (the way `definition.path` is read) sees the same string.
            .map(|path| path.canonicalize().unwrap_or(path));

        // `stage_inputs` is what bootstrap's `bind_artifact` resolves against;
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
        })
    }

    /// Load the definition, build the registry, create the client, and resolve the
    /// environment — everything a handle needs before it can run a stage.
    ///
    /// Deferred out of the constructors so that a handle which is only read (or
    /// only cleaned up) never pays for it. Idempotent: a run loop that is
    /// re-entered, or a forked child whose parent already did the work, finds a
    /// loaded definition and returns immediately.
    ///
    /// The stub definition is the "not initialized yet" marker, so every
    /// fallible step runs into locals first and `self` is only mutated once
    /// they have all succeeded. An initialization that fails partway leaves the
    /// handle a stub, and a retry — `resume` re-entering the run loop after a
    /// transient bootstrap failure — starts the whole sequence over instead of
    /// finding a half-built runtime it believes is finished.
    pub async fn init_runtime(&mut self, resume_from: Option<&str>) -> Result<(), RunError> {
        // Apply goto before checking is_stub — a resume must position the
        // cursor even when the definition is already loaded (e.g. test
        // helpers that pre-seed a real definition).
        if let Some(name) = resume_from {
            self.definition.goto(name);
        }

        if !self.definition.is_stub() {
            if let Some(definition) = self
                .definition
                .as_any_mut()
                .and_then(|value| value.downcast_mut::<StaticDefinition>())
            {
                self.runtime_config.resolved_model_selection =
                    definition.resolved_model_selection.clone();
            }
            return Ok(());
        }
        let Some(definition_path) = self.definition_path.clone() else {
            return Err(RunError::Message(format!(
                "gremlin {}: no definition path to load",
                self.id
            )));
        };

        let native = self.native_definition.clone();
        let mut definition = if let Some(live) = &native {
            live.reload_keeping_native_checks(
                self.model_override.as_deref(),
                self.runtime_config.default_model.as_deref(),
            )
            .map_err(|error| RunError::Message(error.to_string()))?
        } else if self.state.read_field("definition_revision").is_some()
            || self.state.exists("definition.json")
        {
            // Read the hermetic snapshot through the store's name-validated
            // blob path, then parse the already-expanded bytes directly.
            let bytes = {
                let mut blob = self
                    .state
                    .open_blob("definition.json", state::BlobMode::Read)
                    .map_err(|error| RunError::Message(error.to_string()))?;
                let mut bytes = Vec::new();
                use std::io::Read;
                blob.read_to_end(&mut bytes)
                    .map_err(|error| RunError::Message(error.to_string()))?;
                bytes
            };
            StaticDefinition::from_expanded_bytes(
                &bytes,
                self.model_override.as_deref(),
                self.runtime_config.default_model.as_deref(),
            )
            .map_err(|error| RunError::Message(error.to_string()))?
        } else {
            StaticDefinition::from_json5_file(
                &definition_path,
                self.model_override.as_deref(),
                self.runtime_config.default_model.as_deref(),
            )
            .map_err(|error| RunError::Message(error.to_string()))?
        };

        // Persist the loaded definition's path so `definition.path()` still
        // names the definition this run used, even when it was loaded from the
        // hermetic snapshot blob.
        definition.path = definition_path.clone();
        self.runtime_config.resolved_model_selection = definition.resolved_model_selection.clone();

        // Preserve legacy snapshot fallback without publishing a new revision.
        if native.is_none()
            && self.state.read_field("definition_revision").is_none()
            && !self.state.exists("definition.json")
        {
            let yaml_bytes = definition
                .serialize()
                .map_err(|e| RunError::Message(format!("failed to serialize definition: {e}")))?;
            let mut blob = self
                .state
                .open_blob("definition.json", state::BlobMode::Write)
                .map_err(|e| RunError::Message(format!("failed to snapshot definition: {e}")))?;
            blob.write_all(&yaml_bytes)
                .map_err(|e| RunError::Message(format!("failed to snapshot definition: {e}")))?;
        }

        // An unusable client must not abort a run: the state directory, the
        // workspace and the artifacts all have to exist before any stage can
        // run, and failing here would leave the operator with no run at all to
        // debug. `cmd/true` is the harness's own no-op client, so a bad spec
        // degrades to a run that does nothing rather than one that never starts,
        // while the definition's
        // declared `default_model` stays on record in `state.json`.
        let client = Client::from_uri(definition.default_model.clone()).unwrap_or_else(|_| {
            Client::parse("cmd/true").expect("'cmd/true' is always a valid model spec")
        });

        register_stage_inputs(
            self.state.store_ref(),
            &definition.bootstrap,
            &self.stage_inputs,
        )
        .await;

        let state_dir = self.state.state_dir();
        let env = resolve_env(
            bootstrap_script(&definition.bootstrap),
            self.id.as_str(),
            &self.project_root,
            self.workdir.as_ref().map(|w| w.path()),
            &state_dir,
            &self.runtime_config.base_process_env,
            &self.stage_inputs,
        )?;

        // Nothing below this line can fail, so this is the commit point.
        let default_model = definition.default_model.to_string();
        if let Some(name) = resume_from {
            definition.goto(name);
        }
        self.definition = Box::new(definition);
        self.native_definition = None;
        self.client = client;

        // Populate clean commands from the definition if not already set
        // (forked children inherit them from the parent).
        if self.clean_cmds.is_empty() {
            let cmds = self.definition.clean_cmds();
            if !cmds.is_empty() {
                self.clean_cmds = cmds.to_vec();
            }
        }

        // The Python launcher sources bootstrap.env before the workspace
        // exists, so GREMLIN_WORKDIR (and any variable the script
        // derives from it) is absent. resolve_env produces the correct map now
        // that the workspace is real.
        self.env = env;

        // The model label is only knowable once the definition is loaded; the
        // initial write left it blank and this is the patch that fills it in.
        let mut fields = Map::new();
        fields.insert("model".to_string(), Value::String(default_model));
        self.state.patch(&[], &fields);

        Ok(())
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
        if self.state.read_field("definition_revision").is_none()
            && !self.state.exists("definition.json")
        {
            return Err(RunError::Message(format!(
                "gremlin {}: definition snapshot not found",
                self.id
            )));
        }

        let bytes = {
            let mut blob = self
                .state
                .open_blob("definition.json", state::BlobMode::Read)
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

    /// Fork a child gremlin: copy artifacts, create a workspace, and seed a
    /// fresh `state.json` carrying the child's identity.
    ///
    /// `child_definition_path` is the branch's hermetic `definition.json`; pass
    /// `None` to inherit the parent's persisted `definition_path`.
    ///
    /// When `effective_model` is `Some`, the child's provider is mutated via
    /// [`GremlinDefinition::with_model`] so `default_model()` reflects
    /// the override, and the child also stores it as its inherited
    /// `enclosing_model` so it is consulted before profile
    /// `model-by-stage` resolution during dispatch.
    ///
    /// Fork creates the child state directory, copies artifacts, seeds the
    /// registry, and writes an initial state.json. It does **not** populate
    /// the child workspace — call [`run_fork_cmds`] afterwards.
    #[allow(clippy::too_many_arguments)]
    pub async fn fork(
        &self,
        child_id: &str,
        parent_id: &str,
        group_name: &str,
        child_key: &str,
        child_definition_path: Option<&Path>,
        child_provider: Box<dyn GremlinDefinition>,
        effective_model: Option<&ModelURI>,
    ) -> Result<Gremlin, RunError> {
        self.fork_with_context(
            child_id,
            parent_id,
            group_name,
            child_key,
            child_definition_path,
            child_provider,
            effective_model,
            self.enclosing_task_models.as_ref(),
        )
        .await
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn fork_with_context(
        &self,
        child_id: &str,
        parent_id: &str,
        group_name: &str,
        child_key: &str,
        child_definition_path: Option<&Path>,
        child_provider: Box<dyn GremlinDefinition>,
        effective_model: Option<&ModelURI>,
        enclosing_task_models: Option<&IndexMap<String, String>>,
    ) -> Result<Gremlin, RunError> {
        log::debug!(
            "fork: child_id={child_id}, parent_id={parent_id}, group_name={group_name}, child_key={child_key}"
        );
        let child_gremlin_id = validate_gremlin_id(child_id).map_err(RunError::Message)?;

        // Reject child IDs whose state_safe_id form would collide with the
        // parent's attempt directory naming scheme (<parent_id>-NNNN). This
        // guard is belt-and-suspenders now that state_safe_id reversibly
        // encodes `:` as `=`: a hierarchical child like `parent:0001`
        // encodes to `parent=0001`, not `parent-0001`. Still, a literal
        // `parent-0001` and the safe form of `parent:0001` would NOT collide
        // on disk, so this guard only catches accidental `-` vs `:` confusion
        // in the id string itself.
        if !parent_id.is_empty() {
            let parent_prefix = format!("{parent_id}-");
            if let Some(suffix) = child_id.strip_prefix(&parent_prefix) {
                if suffix.len() == 4 && suffix.bytes().all(|b| b.is_ascii_digit()) {
                    return Err(RunError::Message(format!(
                        "child id {child_id:?} conflicts with parent {parent_id:?} attempt naming",
                    )));
                }
            }
        }

        // Allow effective_model mutation via with_model.
        let mut child_provider = child_provider;

        let effective_model = if let Some(selection) = &self.runtime_config.resolved_model_selection
        {
            let definition = child_provider
                .as_any_mut()
                .and_then(|value| value.downcast_mut::<StaticDefinition>())
                .ok_or_else(|| {
                    RunError::Message(
                        "cannot apply resolved model selection to unsupported child definition; expected StaticDefinition".into(),
                    )
                })?;
            definition
                .apply_resolved_model_selection(selection.clone())
                .map_err(|error| RunError::Message(error.to_string()))?;
            None
        } else {
            effective_model
        };
        let client = if let Some(model_spec) = effective_model {
            let client = Client::from_uri(model_spec.clone()).map_err(|e| {
                RunError::Message(format!("invalid model spec '{model_spec}': {e}"))
            })?;
            child_provider.with_model(model_spec);
            client
        } else {
            self.client.clone()
        };

        // Give each fork a fresh workdir so fork commands never see
        // stale state from a prior run (e.g. leftover git worktree
        // metadata after a bail and cleanup).
        // Use state_safe_id so `:` in hierarchical ids doesn't break
        // filesystem paths (macOS maps `:` to `/` at the POSIX layer).
        let child_workdir = match &self.workdir {
            Some(WorkDir::Temp(_)) => {
                let temp = tempfile::TempDir::new().map_err(|e| {
                    RunError::Message(format!("failed to create temp child workdir: {e}"))
                })?;
                WorkDir::Temp(temp)
            }
            _ => {
                let path = config::work_root().join(format!(
                    "{}-{}",
                    state::state_safe_id(child_gremlin_id.as_str()),
                    state::token_hex(4)
                ));
                std::fs::create_dir_all(&path).map_err(|e| {
                    RunError::Message(format!(
                        "failed to create child workdir {}: {e}",
                        path.display()
                    ))
                })?;
                WorkDir::Persistent(path)
            }
        };
        let child_workdir_str = child_workdir.path().to_string_lossy().into_owned();

        // fork creates the child state directory, copies artifacts, seeds the
        // registry, and writes an initial state.json with the child id.
        let forked_store = self
            .state
            .fork(child_gremlin_id.as_str())
            .await
            .map_err(|error| RunError::Message(error.to_string()))?;

        let parent = self.state.state_tree();
        let mut child = Map::new();
        for name in state::field_names() {
            if FORK_TRANSIENT.contains(&name) {
                continue;
            }
            if let Some(value) = parent.get(name) {
                child.insert(name.to_string(), value.clone());
            } else if let Some(default) = state::default_for(name) {
                child.insert(name.to_string(), default);
            }
        }

        child.insert(
            "id".to_string(),
            Value::String(child_gremlin_id.to_string()),
        );
        child.insert(
            "parent_id".to_string(),
            Value::String(inherit(parent_id, &parent, "parent_id")),
        );
        child.insert(
            "group_name".to_string(),
            Value::String(inherit(group_name, &parent, "group_name")),
        );
        child.insert(
            "child_key".to_string(),
            Value::String(inherit(child_key, &parent, "child_key")),
        );
        child.insert(
            "definition_path".to_string(),
            Value::String(match child_definition_path {
                Some(path) => path.to_string_lossy().into_owned(),
                None => str_field(&parent, "definition_path"),
            }),
        );
        // Always write the child's own workspace path.
        child.insert("workdir".to_string(), Value::String(child_workdir_str));

        child.insert("status".to_string(), Value::String("running".to_string()));
        child.insert("pid".to_string(), Value::Null);
        child.insert("exit_code".to_string(), Value::Null);

        // ID-based resume must retain the child's enclosing selection context:
        // replacing its fallback must not erase composite/task-model precedence.
        child.insert(
            "model_selection_profile".into(),
            parent
                .get("model_selection_profile")
                .cloned()
                .unwrap_or_else(|| Value::String(str_field(&parent, "model_override"))),
        );
        child.insert(
            "enclosing_model".into(),
            effective_model
                .map(|model| Value::String(model.to_string()))
                .unwrap_or(Value::Null),
        );
        child.insert(
            "enclosing_task_models".into(),
            serde_json::to_value(enclosing_task_models)
                .map_err(|e| RunError::Message(e.to_string()))?,
        );

        let child_state = StateData::from_store(Some(child_id.to_string()), forked_store);
        child_state
            .write_state(&child)
            .map_err(|e| RunError::Message(format!("failed to write child state: {e}")))?;
        // A resumable child needs its branch-local program, not the parent's
        // snapshot: otherwise --model could reload stages outside this branch.
        // Ephemeral/native children retain their live provider instead.
        if matches!(&child_workdir, WorkDir::Persistent(_)) {
            let snapshot = child_provider.serialize().map_err(|e| {
                RunError::Message(format!("failed to serialize child definition: {e}"))
            })?;
            let mut expanded: Value =
                serde_json::from_slice(&snapshot).map_err(|e| RunError::Message(e.to_string()))?;
            let mut inherited_inputs = child_state.keys().await;
            inherited_inputs.sort();
            expanded["inherited_artifact_inputs"] = serde_json::to_value(inherited_inputs)
                .map_err(|e| RunError::Message(e.to_string()))?;
            let snapshot =
                serde_json::to_vec(&expanded).map_err(|e| RunError::Message(e.to_string()))?;
            child_state
                .initialize_definition(&snapshot)
                .map_err(RunError::Message)?;
        }
        child_state
            .open_blob(RUN_LOG_BLOB, state::BlobMode::Write)
            .map_err(|e| RunError::Message(format!("failed to create child log: {e}")))?;

        log::debug!(
            "fork: child {child_id} ready (provider={}, model={} — shares client with parent {parent_id})",
            client.provider(),
            client.model(),
        );

        Ok(Gremlin {
            id: child_gremlin_id,
            definition_path: child_definition_path
                .map(Path::to_path_buf)
                .or_else(|| self.definition_path.clone()),
            model_override: self.model_override.clone(),
            definition: child_provider,
            workdir: Some(child_workdir),
            project_root: self.project_root.clone(),
            state: child_state,
            env: self.env.clone(),
            client,
            loop_iter: "1".to_string(),
            // A child inherits the parent's source values: its bootstrap binds
            // the same inputs the parent launched with.
            stage_inputs: self.stage_inputs.clone(),
            runtime_config: self.runtime_config.clone(),
            cancel_token: self.cancel_token.clone(),
            interactive_sessions: None,
            is_daemon_run: false,
            execution_inputs: self.execution_inputs.clone(),
            clean_cmds: self.clean_cmds.clone(),
            enclosing_task_models: enclosing_task_models.cloned(),
            enclosing_model: effective_model.cloned(),
            discovered_skills: None,
            extra_sandbox_roots: self.extra_sandbox_roots.clone(),
            native_definition: None,
            accounting: Default::default(),
        })
    }

    /// Run fork commands against a child workspace that was already created
    /// (by [`fork`]) but not yet populated.
    ///
    /// The child workspace directory must already exist (empty); that is the
    /// harness's responsibility.
    ///
    /// `fork_cmds` controls how the workspace is populated:
    /// - `None` (default): `cp -r` the parent's workspace into the child's.
    /// - `Some([])`: do nothing — leave the child workspace empty.
    /// - `Some(cmds)`: run each command with `{var}` substitution (same engine
    ///   as bootstrap's `launch_cmds`), with additional vars `{child_key}`,
    ///   `{child_name}`, `{child_id}`, `{parent_id}`, `{group_name}`, and env
    ///   vars `GREMLIN_WORKDIR` (parent) and `GREMLIN_FORK_WORKDIR` (child).
    pub async fn run_fork_cmds(
        &self,
        child_id: &str,
        child_key: &str,
        parent_id: &str,
        group_name: &str,
        child_workdir: &Path,
        fork_cmds: Option<&[String]>,
    ) -> Result<(), RunError> {
        let child_workdir = child_workdir.to_path_buf();

        match fork_cmds {
            None => {
                // Default: copy parent workspace contents.
                let parent_workdir = self
                    .workdir
                    .as_ref()
                    .map(|w| w.path().to_string_lossy().into_owned())
                    .unwrap_or_default();
                if !parent_workdir.is_empty() {
                    let status = std::process::Command::new("cp")
                        .arg("-r")
                        .arg(format!("{}/.", parent_workdir))
                        .arg(child_workdir.to_string_lossy().as_ref())
                        .status()
                        .map_err(|e| {
                            RunError::Message(format!("failed to run cp for fork: {e}"))
                        })?;
                    if !status.success() {
                        return Err(RunError::Message(format!(
                            "cp failed with exit code {}",
                            status.code().unwrap_or(-1)
                        )));
                    }
                }
            }
            Some([]) => {
                // Do nothing — leave the child workspace empty.
            }
            Some(cmds) => {
                let parent_workdir = self
                    .workdir
                    .as_ref()
                    .map(|w| w.path().to_string_lossy().into_owned())
                    .unwrap_or_default();
                let child_workdir_str = child_workdir.to_string_lossy().into_owned();
                let fork_cwd = self
                    .workdir
                    .as_ref()
                    .map(|w| w.path().to_path_buf())
                    .unwrap_or_else(|| self.project_root.clone());

                // Build env and substitution_env with GREMLINS_<KEY> entries
                // so {key} tokens resolve via ${} references in the child
                // shell — the same pattern exec stages use.
                let fork_vars: [(&str, &str); 5] = [
                    ("child_key", child_key),
                    ("child_name", child_key),
                    ("child_id", child_id),
                    ("parent_id", parent_id),
                    ("group_name", group_name),
                ];

                let mut env: HashMap<String, String> = self.env.clone();
                env.insert("GREMLIN_WORKDIR".to_string(), parent_workdir);
                env.insert(
                    "GREMLIN_FORK_WORKDIR".to_string(),
                    child_workdir_str.clone(),
                );

                let mut substitution_env: HashMap<String, String> = HashMap::new();
                for (key, value) in &fork_vars {
                    let env_key = format!("GREMLINS_{}", key.to_uppercase());
                    env.insert(env_key.clone(), value.to_string());
                    substitution_env.insert(env_key, value.to_string());
                }

                // {cwd} from the old substitute_bootstrap_vars — child workspace.
                {
                    let cwd_key = "GREMLINS_CWD".to_string();
                    env.insert(cwd_key.clone(), child_workdir_str.clone());
                    substitution_env.insert(cwd_key, child_workdir_str.clone());
                }

                // Replace {key} with ${GREMLINS_KEY} — values travel through
                // the environment, never inline in the shell command.
                let substituted_cmds: Vec<String> = cmds
                    .iter()
                    .map(|cmd| {
                        let mut s = cmd.clone();
                        for (key, _) in &fork_vars {
                            let env_key = format!("GREMLINS_{}", key.to_uppercase());
                            s = s.replace(&format!("{{{key}}}"), &format!("${{{env_key}}}"));
                        }
                        s = s.replace("{cwd}", "${GREMLINS_CWD}");
                        s
                    })
                    .collect();

                let log_name = format!("fork-{child_key}");
                let safe_name = sanitize_log_filename(child_key);
                let blob_name = format!("command_logs/fork-{safe_name}.log");
                let log_writer = self
                    .state
                    .open_blob(&blob_name, BlobMode::Append)
                    .ok()
                    .map(|b| b as Box<dyn std::io::Write + Send>);
                let result = run_logged_commands(
                    &log_name,
                    &substituted_cmds,
                    &fork_cwd,
                    &env,
                    &substitution_env,
                    None,
                    log_writer,
                    None,
                )
                .await;

                match result {
                    Ok(r) if r.rc == 0 => {}
                    Ok(r) => {
                        let detail = if !r.stderr.is_empty() {
                            &r.stderr
                        } else {
                            &r.output
                        };
                        return Err(RunError::Message(format!(
                            "fork command(s) failed with exit code {}: {}",
                            r.rc,
                            crate::core::text::truncate_tail(detail, 500),
                        )));
                    }
                    Err(e) => {
                        return Err(RunError::Message(format!("fork command(s) failed: {e}",)));
                    }
                }
            }
        }
        Ok(())
    }

    /// Remove every filesystem asset this gremlin owns: its workspace and —
    /// when `remove_state_dir` is set — its state directory.
    ///
    /// Before removing anything, runs `clean_cmds` from the definition (if
    /// loaded and non-empty). Clean commands are best-effort: a non-zero exit
    /// logs a warning and teardown continues.
    ///
    /// Best-effort and never-raising: a removal that fails is logged at `warn`
    /// and the rest of the cleanup proceeds. Consuming `self` is the point —
    /// the handle points at paths that no longer exist, so any use after a
    /// `clean` is a compile error rather than a silent read of a dead run.
    ///
    /// Two ordering rules carry the meaning. The `closed` marker is touched
    /// *first*, so fleet viewers (`liveness_of_state_file`) see the gremlin as
    /// closed even if filesystem removal fails part-way. The state directory
    /// is removed *last*, so a partial cleanup never strands a workspace
    /// that nothing can trace back to a gremlin: if
    /// `state.json` is gone, every other asset is already gone.
    pub async fn clean(self, remove_state_dir: bool) {
        // Mark closed before touching anything: a run that vanished without a
        // marker reads as a crash, not an intentional cleanup.
        if let Err(error) = self.state.open_blob("closed", state::BlobMode::Write) {
            log::warn!("clean: could not touch closed marker: {error}");
        }

        // Run clean commands before removing workspace.
        // Forked children inherit the pipeline's clean commands; their own
        // definition (a StageSpec) has none.
        // CLI rm / clean paths load commands into the definition but not
        // the clean_cmds cache — fall back when the cache is empty.
        if !self.clean_cmds.is_empty() {
            self.run_clean_cmds(&self.clean_cmds).await;
        } else {
            let cmds = self.definition.clean_cmds();
            if !cmds.is_empty() {
                self.run_clean_cmds(cmds).await;
            }
        }

        self.clean_workspace();

        if remove_state_dir {
            self.state.clean();
        }
    }

    /// Run clean commands with `{key}` interpolation against artifact contents.
    /// Best-effort: failures are logged and teardown continues.
    async fn run_clean_cmds(&self, cmds: &[String]) {
        // Resolve {key} → artifact content for each bare placeholder found.
        let mut subst_vars: HashMap<String, String> = HashMap::new();
        for cmd in cmds {
            let bytes = cmd.as_bytes();
            let mut i = 0;
            while i < bytes.len() {
                if bytes[i] != b'{' {
                    i += 1;
                    continue;
                }
                // Skip ${...} — shell variables pass through unchanged.
                if i > 0 && bytes[i - 1] == b'$' {
                    i += 1;
                    continue;
                }
                let start = i;
                i += 1;
                while i < bytes.len() && bytes[i] != b'}' {
                    i += 1;
                }
                if i >= bytes.len() {
                    break; // unclosed brace — stop scanning this command
                }
                let key = &cmd[start + 1..i];
                i += 1; // skip '}'
                if subst_vars.contains_key(key) {
                    continue;
                }
                let uri_str = format!("artifact://{key}");
                match self.state.content(&uri_str, None).await {
                    Ok(content) => {
                        let trimmed = content.trim_end_matches('\n').to_string();
                        subst_vars.insert(key.to_string(), trimmed);
                    }
                    Err(_) => {
                        // Unknown key — leave as-is.
                    }
                }
            }
        }

        // Convert {key} → ${GREMLINS_KEY} using env-backed substitution.
        // Values travel through the environment, never inline in the shell
        // command, so injection payloads like $(...) are not executed.
        let mut substitution_env: HashMap<String, String> = HashMap::new();
        let mut key_to_env: HashMap<String, String> = HashMap::new();
        let mut used_names: HashMap<String, u32> = HashMap::new();
        let empty_subs = HashMap::new();
        let substituted: Vec<String> = cmds
            .iter()
            .map(|cmd| {
                vars::substitute_vars_to_env(
                    cmd,
                    &empty_subs,
                    &subst_vars,
                    &empty_subs,
                    &mut substitution_env,
                    &mut key_to_env,
                    &mut used_names,
                )
            })
            .collect();

        // Build env with system vars.
        let state_dir = self.state.state_dir();
        let system = system_env(
            self.id.as_str(),
            &self.project_root,
            self.workdir.as_ref().map(|w| w.path()),
            &state_dir,
        );
        let mut env: HashMap<String, String> = if self.env.is_empty() {
            self.runtime_config.base_process_env.clone()
        } else {
            self.env.clone()
        };
        env.extend(system);

        let log_name = "clean";
        let log_writer = self
            .state
            .open_blob("command_logs/clean.log", state::BlobMode::Append)
            .ok()
            .map(|b| b as Box<dyn std::io::Write + Send>);
        let result = run_logged_commands(
            log_name,
            &substituted,
            &self.project_root,
            &env,
            &substitution_env,
            None,
            log_writer,
            None,
        )
        .await;

        match result {
            Ok(r) if r.rc == 0 => {
                log::info!("clean: commands completed successfully");
            }
            Ok(r) => {
                let detail = if !r.stderr.is_empty() {
                    &r.stderr
                } else {
                    &r.output
                };
                log::warn!(
                    "clean: commands exited with {} (continuing teardown): {}",
                    r.rc,
                    crate::core::text::truncate_tail(detail, 500),
                );
            }
            Err(e) => {
                log::warn!("clean: commands failed (continuing teardown): {e}");
            }
        }
    }

    /// Remove the workspace, best-effort.
    fn clean_workspace(&self) {
        let Some(workdir) = &self.workdir else {
            return;
        };
        let path = workdir.path();
        if path.exists() {
            if let Err(error) = std::fs::remove_dir_all(path) {
                log::warn!(
                    "clean: could not remove workspace {}: {error}",
                    path.display()
                );
            }
        }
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

/// Resolve a definition kind against `project_root`, ignoring the process-wide
/// overlay override.
///
/// Discovery threads the project root through its `base_dir` argument, but it
/// would otherwise read `GREMLINS_OVERLAY_DIR` from the process environment,
/// and a running gremlin exports that variable as its own overlay path. Naming
/// the project's own overlay explicitly is what lets `status` look inside the
/// project the state file names rather than the overlay of whoever asked —
/// without the process-global env ever being cleared, and so without a lock.
fn resolve_definition_in_project(kind: &str, project_root: &Path) -> Option<PathBuf> {
    let overlay = config::overlay_dir_without_env(project_root);
    discovery::resolve_definition_path_in(kind, Some(&overlay), project_root.to_path_buf()).ok()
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
    use super::*;

    use crate::executor::state::FileSystemStateStore;
    use crate::test_support::{EnvGuard, GitSandbox, Sandbox};

    #[test]
    fn open_log_and_finished_read_the_store() {
        use std::io::Read;

        let dir = tempfile::tempdir().unwrap();
        let gremlin = test_gremlin(
            "gr-log-reader",
            dir.path().to_path_buf(),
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
        let sandbox = tempfile::tempdir().unwrap();
        let state_dir = sandbox.path().join("state");
        std::fs::create_dir_all(&state_dir).unwrap();
        let mut gremlin = test_gremlin(
            "gr-prepared",
            state_dir.clone(),
            state_dir,
            None,
            sandbox.path().to_path_buf(),
        );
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
                        as Box<dyn state::StateStore + Send + Sync>,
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
    fn gremlin_id_accepts_safe_ids() {
        for id in ["abc", "a-b_c9", "A1"] {
            let validated = validate_gremlin_id(id).unwrap_or_else(|e| panic!("{id}: {e}"));
            assert_eq!(validated.as_str(), id);
        }
    }

    #[test]
    fn gremlin_id_rejects_traversal_and_junk() {
        for id in ["", "..", "a..b", "a/b", "a b", "a.b"] {
            let error = validate_gremlin_id(id).expect_err(id);
            assert!(
                error.contains(&format!("{id:?}")),
                "message should name the id: {error}"
            );
        }

        let id = validate_gremlin_id("a-b_c9").unwrap();
        assert_eq!(&*id, "a-b_c9");
        assert_eq!(id.to_string(), "a-b_c9");
        assert_eq!(id.as_str(), "a-b_c9");
        assert_eq!(id.into_string(), "a-b_c9");
    }

    #[test]
    fn gremlin_id_accepts_hierarchical_ids() {
        // Colon-separated components.
        for id in ["parent:child", "a:b:c", "plan:build", "x:x:x:x"] {
            let validated = validate_gremlin_id(id).unwrap_or_else(|e| panic!("{id}: {e}"));
            assert_eq!(validated.as_str(), id);
        }
    }

    #[test]
    fn gremlin_id_rejects_colon_at_boundaries_or_doubled() {
        for id in [":bad", "bad:", "a::b", ":", "a:b::c"] {
            let error = validate_gremlin_id(id).expect_err(id);
            assert!(
                error.contains(&format!("{id:?}")),
                "message should name the id: {error}"
            );
        }
    }

    #[test]
    fn gremlin_id_rejects_colon_with_dotdot() {
        // `..` in any component is rejected.
        for id in ["a:..:b", "..:a", "a:.."] {
            let error = validate_gremlin_id(id).expect_err(id);
            assert!(
                error.contains(&format!("{id:?}")),
                "message should name the id: {error}"
            );
        }
    }

    #[test]
    fn gremlin_id_rejects_empty_component() {
        for id in [":a", "a::b", "a:"] {
            let error = validate_gremlin_id(id).expect_err(id);
            assert!(
                error.contains(&format!("{id:?}")),
                "message should name the id: {error}"
            );
        }
    }

    // --- environment resolution ---

    #[test]
    fn resolve_env_injects_system_vars() {
        let _guard = EnvGuard::lock();
        let dir = tempfile::tempdir().unwrap();
        let project_root = dir.path().join("project");
        let state_dir = dir.path().join("state");

        let base_env: HashMap<String, String> = std::env::vars().collect();
        let env = resolve_env(
            None,
            "gr-test",
            &project_root,
            None,
            &state_dir,
            &base_env,
            &HashMap::new(),
        )
        .unwrap();

        assert_eq!(env["GREMLINS_GREMLIN_ID"], "gr-test");
        assert_eq!(env["GREMLINS_PROJECT_ROOT"], project_root.to_string_lossy());
        assert_eq!(env["GREMLIN_WORKDIR"], "");
        assert_eq!(env["GREMLINS_STATE_DIR"], state_dir.to_string_lossy());
    }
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
    fn resolve_env_sources_and_keeps_system_vars() {
        let _guard = EnvGuard::lock();
        let dir = tempfile::tempdir().unwrap();
        let project_root = dir.path().join("project");
        std::fs::create_dir_all(&project_root).unwrap();

        // The script replaces `PATH`, so it pins `env`'s location first: the
        // loader reads the resulting environment back with `env -0`.
        let script = format!(
            "export GREMLINS_TEST_SOURCED=yes\nexport PATH=/custom\nhash -p {} env\n",
            env_binary(),
        );
        let state_dir = dir.path().join("state");
        let base_env: HashMap<String, String> = std::env::vars().collect();
        let env = resolve_env(
            Some(&script),
            "gr-test",
            &project_root,
            None,
            &state_dir,
            &base_env,
            &HashMap::new(),
        )
        .unwrap();

        assert_eq!(env["GREMLINS_TEST_SOURCED"], "yes");
        // The sourced map replaces the base, so the script's PATH is what wins.
        assert_eq!(env["PATH"], "/custom");
        assert_eq!(env["GREMLINS_GREMLIN_ID"], "gr-test");
        assert_eq!(env["GREMLINS_PROJECT_ROOT"], project_root.to_string_lossy());
        assert_eq!(env["GREMLIN_WORKDIR"], "");
        assert_eq!(env["GREMLINS_STATE_DIR"], state_dir.to_string_lossy());
    }

    #[test]
    fn resolve_env_lets_the_script_read_system_vars() {
        let _guard = EnvGuard::lock();
        let dir = tempfile::tempdir().unwrap();
        let project_root = dir.path().join("project");
        let workdir = dir.path().join("wd");
        std::fs::create_dir_all(&project_root).unwrap();

        // The script derives VIRTUAL_ENV from the workspace path — the shape the
        // bundled definitions use — then tries to redirect a system variable.
        let script = "export VIRTUAL_ENV=\"${GREMLIN_WORKDIR}/.venv\"\n\
                       export GREMLIN_WORKDIR=/hijacked\n";
        let state_dir = dir.path().join("state");
        let base_env: HashMap<String, String> = std::env::vars().collect();
        let env = resolve_env(
            Some(script),
            "gr-test",
            &project_root,
            Some(&workdir),
            &state_dir,
            &base_env,
            &HashMap::new(),
        )
        .unwrap();

        assert_eq!(env["VIRTUAL_ENV"], format!("{}/.venv", workdir.display()));
        // The script can read the system variables but cannot override them.
        assert_eq!(env["GREMLIN_WORKDIR"], workdir.to_string_lossy());
    }

    #[test]
    fn resolve_env_reports_bootstrap_failure() {
        let dir = tempfile::tempdir().unwrap();

        let state_dir = dir.path().join("state");
        let base_env: HashMap<String, String> = std::env::vars().collect();
        let error = resolve_env(
            Some("exit 3"),
            "gr-test",
            dir.path(),
            None,
            &state_dir,
            &base_env,
            &HashMap::new(),
        )
        .unwrap_err();
        assert!(
            matches!(error, RunError::BootstrapFailed { .. }),
            "unexpected {error:?}"
        );
    }

    #[test]
    fn resolve_env_injects_source_vars() {
        let _guard = EnvGuard::lock();
        let dir = tempfile::tempdir().unwrap();
        let project_root = dir.path().join("project");
        let state_dir = dir.path().join("state");

        let base_env: HashMap<String, String> = std::env::vars().collect();
        let stage_inputs: HashMap<String, String> = HashMap::from([
            ("target".to_string(), "src/main.rs".to_string()),
            ("drag-model".to_string(), "openai/gpt-4o".to_string()),
            ("estimates-per-survey".to_string(), "5".to_string()),
        ]);
        let env = resolve_env(
            None,
            "gr-test",
            &project_root,
            None,
            &state_dir,
            &base_env,
            &stage_inputs,
        )
        .unwrap();

        assert_eq!(env["GREMLINS_SOURCE_TARGET"], "src/main.rs");
        assert_eq!(env["GREMLINS_SOURCE_DRAG_MODEL"], "openai/gpt-4o");
        assert_eq!(env["GREMLINS_SOURCE_ESTIMATES_PER_SURVEY"], "5");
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

    fn read_state(path: &Path) -> Value {
        let text = std::fs::read_to_string(path).unwrap_or_else(|e| panic!("{path:?}: {e}"));
        serde_json::from_str(&text).unwrap_or_else(|e| panic!("{path:?}: {e}"))
    }

    #[tokio::test]
    async fn create_creates_state_and_workspace() {
        let fx = GitSandbox::new();
        if fx.is_skipped() {
            eprintln!("git is unavailable; skipping create_creates_state_and_workspace");
            return;
        }

        let definition =
            StaticDefinition::from_json5_file(fx.definition_path(), None, None).unwrap();
        let mut gremlin = Gremlin::init(
            "gr-test",
            fx.definition_path(),
            &definition,
            &HashMap::new(),
            None,
            &GremlinConfig::default(),
        )
        .unwrap();

        let workdir = gremlin
            .workdir
            .as_ref()
            .map(|w| w.path().to_path_buf())
            .expect("a workspace");
        assert!(workdir.is_dir(), "{workdir:?}");

        assert!(gremlin.state.exists("state.json"));
        let raw = gremlin.state.state_tree();
        assert_eq!(raw["id"], gremlin.id.as_str());
        assert_eq!(raw["status"], "running");
        assert_eq!(raw["pid"].as_i64().unwrap(), std::process::id() as i64);
        assert!(raw["definition_path"]
            .as_str()
            .unwrap()
            .ends_with("demo.json5"));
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
        let fx = GitSandbox::new();
        if fx.is_skipped() {
            eprintln!("git is unavailable; skipping create_then_from_roundtrips");
            return;
        }

        let definition =
            StaticDefinition::from_json5_file(fx.definition_path(), None, None).unwrap();
        let mut launched = Gremlin::init(
            "gr-test",
            fx.definition_path(),
            &definition,
            &HashMap::new(),
            None,
            &GremlinConfig::default(),
        )
        .unwrap();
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
        let fx = GitSandbox::new();
        if fx.is_skipped() {
            eprintln!("git is unavailable; skipping from_then_clean_needs_no_run");
            return;
        }

        let definition =
            StaticDefinition::from_json5_file(fx.definition_path(), None, None).unwrap();
        let created = Gremlin::init(
            "gr-test",
            fx.definition_path(),
            &definition,
            &HashMap::new(),
            None,
            &GremlinConfig::default(),
        )
        .unwrap();
        let id = created.id.to_string();
        let workdir = created
            .workdir
            .as_ref()
            .map(|w| w.path().to_path_buf())
            .unwrap();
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
        let fx = GitSandbox::new();
        if fx.is_skipped() {
            eprintln!("git is unavailable; skipping clean_preserves_state_dir_with_closed_marker");
            return;
        }

        let definition =
            StaticDefinition::from_json5_file(fx.definition_path(), None, None).unwrap();
        let created = Gremlin::init(
            "gr-test",
            fx.definition_path(),
            &definition,
            &HashMap::new(),
            None,
            &GremlinConfig::default(),
        )
        .unwrap();
        let id = created.id.to_string();
        let workdir = created
            .workdir
            .as_ref()
            .map(|w| w.path().to_path_buf())
            .unwrap();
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
    // The env guard holds a plain mutex across the run's awaits; safe because
    // `#[tokio::test]` drives a current-thread runtime, so no other task can be
    // scheduled on this thread while the lock is held.
    #[allow(clippy::await_holding_lock)]
    async fn from_then_run_triggers_lazy_init() {
        let fx = GitSandbox::new();
        if fx.is_skipped() {
            eprintln!("git is unavailable; skipping from_then_run_triggers_lazy_init");
            return;
        }

        let definition =
            StaticDefinition::from_json5_file(fx.definition_path(), None, None).unwrap();
        let launched = Gremlin::init(
            "gr-test",
            fx.definition_path(),
            &definition,
            &HashMap::new(),
            None,
            &GremlinConfig::default(),
        )
        .unwrap();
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
                default_model: "cmd/true",
                stages: [],
                land: {
                    land_cmds: ["touch parent-land-ran"],
                    clean_cmds: ["touch \"$GREMLINS_PROJECT_ROOT/child-clean-ran\""]
                }
            }"#,
        );
        if fx.is_skipped() {
            return;
        }
        let definition =
            StaticDefinition::from_json5_file(fx.definition_path(), None, None).unwrap();
        let parent = Gremlin::init(
            "gr-clean-parent",
            fx.definition_path(),
            &definition,
            &HashMap::new(),
            None,
            &GremlinConfig::default(),
        )
        .unwrap();
        let branch = definition.clone_with_stages(Vec::new());
        assert!(branch.land.is_none());
        let child = parent
            .fork("gr-clean-child", "", "", "", None, Box::new(branch), None)
            .await
            .unwrap();
        let snapshot: Value = serde_json::from_reader(
            child
                .state
                .open_blob("definition.json", BlobMode::Read)
                .unwrap(),
        )
        .unwrap();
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
        let fx = GitSandbox::new();
        if fx.is_skipped() {
            eprintln!("git is unavailable; skipping fork_copies_artifacts_and_seeds_child_state");
            return;
        }

        let definition =
            StaticDefinition::from_json5_file(fx.definition_path(), None, None).unwrap();
        let parent = Gremlin::init(
            "gr-test",
            fx.definition_path(),
            &definition,
            &HashMap::new(),
            None,
            &GremlinConfig::default(),
        )
        .unwrap();

        let parent_note = Uri::parse("artifact://note.txt").unwrap();
        parent
            .state
            .write_into_registry(&parent_note, "hello")
            .await
            .unwrap();

        let child_def =
            StaticDefinition::from_json5_file(fx.definition_path(), None, None).unwrap();
        let child_provider: Box<dyn GremlinDefinition> = Box::new(child_def);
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

        let parent_workdir = parent
            .workdir
            .as_ref()
            .map(|w| w.path().to_path_buf())
            .unwrap();
        let child_workdir = child
            .workdir
            .as_ref()
            .map(|w| w.path().to_path_buf())
            .expect("child workspace");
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
        let fx = GitSandbox::new();
        if fx.is_skipped() {
            eprintln!("git is unavailable; skipping fork_keeps_parent_id_unless_one_is_given");
            return;
        }

        let definition =
            StaticDefinition::from_json5_file(fx.definition_path(), None, None).unwrap();
        let parent = Gremlin::init(
            "gr-test",
            fx.definition_path(),
            &definition,
            &HashMap::new(),
            None,
            &GremlinConfig::default(),
        )
        .unwrap();

        // Mirrors the reference implementation: an empty argument falls
        // back to whatever the parent state carries (usually the parent's
        // own parent, or nothing at all), never to the parent's own id.
        let child_def_a =
            StaticDefinition::from_json5_file(fx.definition_path(), None, None).unwrap();
        let child_provider_a: Box<dyn GremlinDefinition> = Box::new(child_def_a);
        parent
            .fork("gr-a", "", "", "", None, child_provider_a, None)
            .await
            .unwrap();
        let child_def_b =
            StaticDefinition::from_json5_file(fx.definition_path(), None, None).unwrap();
        let child_provider_b: Box<dyn GremlinDefinition> = Box::new(child_def_b);
        parent
            .fork(
                "gr-b",
                "gr-root",
                "group",
                "key",
                None,
                child_provider_b,
                None,
            )
            .await
            .unwrap();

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

    #[test]
    fn resolve_definition_in_project_ignores_the_overlay_override() {
        let mut env = EnvGuard::lock();
        let project = tempfile::tempdir().unwrap();
        let overlay = project.path().join(config::overlay_dirname());
        std::fs::create_dir_all(&overlay).unwrap();
        std::fs::write(
            overlay.join("demo.json5"),
            r#"{ default_model: "cmd/true", stages: [] }"#,
        )
        .unwrap();

        // A running gremlin exports its own overlay path; `open` still has to
        // find the definition inside the project the state file names.
        env.set("GREMLINS_OVERLAY_DIR", "/nonexistent/overlay");
        let found = resolve_definition_in_project("demo", project.path());
        let missing = resolve_definition_in_project("nope", project.path());

        assert!(found.is_some_and(|path| path.ends_with("demo.json5")));
        assert!(missing.is_none());
    }

    // --- cleanup ---

    /// A hand-built gremlin whose paths point wherever the test wants.
    ///
    /// `clean` only reads `id`, `state_dir`, `workdir` and
    /// `project_root`, so a full `launch` would just be git fixture noise for
    /// the cases that are not about launch at all.
    fn test_gremlin(
        id: &str,
        state_dir: PathBuf,
        _artifact_dir: PathBuf,
        workdir: Option<PathBuf>,
        project_root: PathBuf,
    ) -> Gremlin {
        Gremlin {
            id: validate_gremlin_id(id).unwrap(),
            definition_path: None,
            model_override: None,
            definition: Box::new(StaticDefinition::stub()),
            workdir: workdir.map(WorkDir::Persistent),
            project_root,
            state: StateData::from_store(
                Some(id.to_string()),
                Box::new(FileSystemStateStore::from_path(state_dir)),
            ),
            env: HashMap::new(),
            client: Client::parse("cmd/true").unwrap(),
            loop_iter: "1".to_string(),
            stage_inputs: HashMap::new(),
            runtime_config: RuntimeConfig::default(),
            cancel_token: None,
            interactive_sessions: None,
            is_daemon_run: false,
            execution_inputs: InputRegistry::default(),
            clean_cmds: Vec::new(),
            enclosing_task_models: None,
            enclosing_model: None,
            discovered_skills: None,
            extra_sandbox_roots: Vec::new(),
            native_definition: None,
            accounting: Default::default(),
        }
    }

    #[tokio::test]
    async fn clean_true_removes_everything() {
        let sandbox = tempfile::tempdir().unwrap();
        let id = "gr-clean";
        let state_dir = sandbox.path().join("state").join(id);
        let artifact_dir = state_dir.join("artifacts");
        let workdir = sandbox.path().join("workspace");
        std::fs::create_dir_all(&artifact_dir).unwrap();
        std::fs::create_dir_all(&state_dir).unwrap();
        std::fs::write(state_dir.join("state.json"), "{}").unwrap();
        std::fs::create_dir_all(&workdir).unwrap();
        std::fs::write(workdir.join("file"), "data").unwrap();

        test_gremlin(
            id,
            state_dir.clone(),
            artifact_dir.clone(),
            Some(workdir.clone()),
            PathBuf::new(),
        )
        .clean(true)
        .await;

        assert!(!state_dir.exists(), "state dir should be gone");
        assert!(!workdir.exists(), "workspace should be gone");
    }

    #[tokio::test]
    async fn clean_false_leaves_state_dir_with_closed_marker() {
        let sandbox = tempfile::tempdir().unwrap();
        let id = "gr-clean-keep";
        let state_dir = sandbox.path().join("state").join(id);
        let artifact_dir = state_dir.join("artifacts");
        let workdir = sandbox.path().join("workspace-keep");
        std::fs::create_dir_all(&artifact_dir).unwrap();
        std::fs::create_dir_all(&state_dir).unwrap();
        std::fs::write(state_dir.join("state.json"), "{}").unwrap();
        std::fs::create_dir_all(&workdir).unwrap();

        test_gremlin(
            id,
            state_dir.clone(),
            artifact_dir.clone(),
            Some(workdir.clone()),
            PathBuf::new(),
        )
        .clean(false)
        .await;

        assert!(!workdir.exists(), "workspace should be gone");
        assert!(state_dir.is_dir(), "state dir should remain");
        assert!(
            state_dir.join("closed").is_file(),
            "closed marker should be present"
        );
    }

    #[tokio::test]
    async fn clean_succeeds_without_a_workspace() {
        let sandbox = tempfile::tempdir().unwrap();
        let id = "gr-clean-nowt";
        let state_dir = sandbox.path().join("state").join(id);
        let artifact_dir = state_dir.join("artifacts");
        std::fs::create_dir_all(&state_dir).unwrap();
        std::fs::create_dir_all(&artifact_dir).unwrap();

        test_gremlin(id, state_dir.clone(), artifact_dir, None, PathBuf::new())
            .clean(true)
            .await;

        assert!(!state_dir.exists());
    }

    #[tokio::test]
    async fn clean_falls_back_to_rmtree_outside_a_git_repo() {
        let sandbox = tempfile::tempdir().unwrap();
        let id = "gr-clean-nogit";
        let state_dir = sandbox.path().join("state").join(id);
        let artifact_dir = state_dir.join("artifacts");
        std::fs::create_dir_all(&state_dir).unwrap();
        std::fs::create_dir_all(&artifact_dir).unwrap();

        // A workspace directory that is not a git repository: the
        // rmtree fallback is what actually deletes the directory.
        let workdir = sandbox.path().join("workspace-nogit");
        std::fs::create_dir_all(&workdir).unwrap();
        std::fs::write(workdir.join("file"), "data").unwrap();
        let project_root = sandbox.path().join("not-a-repo");
        std::fs::create_dir_all(&project_root).unwrap();

        test_gremlin(
            id,
            state_dir,
            artifact_dir,
            Some(workdir.clone()),
            project_root,
        )
        .clean(true)
        .await;

        assert!(!workdir.exists(), "rmtree fallback should remove it");
    }

    // --- hermetic snapshot resume ---

    /// A minimal expanded definition YAML that an executor test can write
    /// directly into a state directory.
    const HERMETIC_DEFINITION: &str = r#"{"__gremlins_expanded__": true, "default_model": "cmd/true", "stages": [{"name": "run", "type": "exec", "options": {"cmds": ["echo hello"]}}]}"#;

    /// Same definition without the sentinel — the direct-load path must
    /// tolerate its absence.
    const HERMETIC_DEFINITION_NO_SENTINEL: &str = r#"{"default_model": "cmd/true", "stages": [{"name": "run", "type": "exec", "options": {"cmds": ["echo hello"]}}]}"#;

    fn write_hermetic_state(sandbox: &Path, id: &str, definition_body: &str) -> (PathBuf, PathBuf) {
        let state_dir = sandbox.join("state").join(format!("{id}-0001"));
        std::fs::create_dir_all(&state_dir).unwrap();

        let project_root = sandbox.join("project");
        std::fs::create_dir_all(&project_root).unwrap();

        let definition_path = state_dir.join("definition.json");
        std::fs::write(&definition_path, definition_body).unwrap();

        let state_json = serde_json::json!({
            "id": id,
            "kind": "demo",
            "project_root": project_root.to_string_lossy(),
            "definition_path": definition_path.to_string_lossy(),
            "workdir": "",
            "status": "running",
            "pid": null,
            "exit_code": null,
            "model": "",
            "attempt": "0001",
        });
        std::fs::write(
            state_dir.join("state.json"),
            serde_json::to_string_pretty(&state_json).unwrap(),
        )
        .unwrap();

        (state_dir, project_root)
    }

    #[tokio::test]
    // The env guard holds a plain mutex across the run's awaits; safe because
    // `#[tokio::test]` drives a current-thread runtime, so no other task can be
    // scheduled on this thread while the lock is held.
    #[allow(clippy::await_holding_lock)]
    async fn from_with_hermetic_snapshot_loads_via_expanded_path() {
        let mut env = EnvGuard::lock();
        let sandbox = tempfile::tempdir().unwrap();
        env.set("GREMLINS_SANDBOX_ROOT", sandbox.path());

        let (state_dir, project_root) =
            write_hermetic_state(sandbox.path(), "gr-hermetic", HERMETIC_DEFINITION);
        assert!(state_dir.join("definition.json").is_file());

        let mut gremlin = Gremlin::from("gr-hermetic").unwrap();
        assert_eq!(gremlin.project_root, project_root);
        assert!(gremlin.definition.is_stub());

        gremlin.init_runtime(None).await.unwrap();

        assert_eq!(gremlin.definition.name(), "definition");
        assert_eq!(gremlin.definition.default_model().to_string(), "cmd/true");
        // project_root came from state.json, not from a walk.
        assert_eq!(gremlin.project_root, project_root);

        // Verify stages via next_stage.
        let stage = gremlin.definition.next_stage().await.unwrap();
        assert_eq!(stage.name(), "run");
        assert_eq!(stage.stage_type(), "exec");
        assert!(matches!(
            gremlin.definition.next_stage().await.unwrap(),
            crate::definition::ExecutorStage::Done
        ));
    }

    #[tokio::test]
    #[allow(clippy::await_holding_lock)]
    async fn from_with_hermetic_snapshot_without_sentinel_still_loads() {
        let mut env = EnvGuard::lock();
        let sandbox = tempfile::tempdir().unwrap();
        env.set("GREMLINS_SANDBOX_ROOT", sandbox.path());

        let (state_dir, _project_root) = write_hermetic_state(
            sandbox.path(),
            "gr-hermetic-nosent",
            HERMETIC_DEFINITION_NO_SENTINEL,
        );
        assert!(state_dir.join("definition.json").is_file());

        let mut gremlin = Gremlin::from("gr-hermetic-nosent").unwrap();

        gremlin.init_runtime(None).await.unwrap();

        assert_eq!(gremlin.definition.name(), "definition");
        assert_eq!(gremlin.definition.default_model().to_string(), "cmd/true");
        let stage = gremlin.definition.next_stage().await.unwrap();
        assert_eq!(stage.name(), "run");
        assert!(matches!(
            gremlin.definition.next_stage().await.unwrap(),
            crate::definition::ExecutorStage::Done
        ));
    }

    #[tokio::test]
    #[allow(clippy::await_holding_lock)]
    async fn from_without_hermetic_snapshot_falls_back_to_kind() {
        let fx = GitSandbox::new();
        if fx.is_skipped() {
            eprintln!(
                "git is unavailable; skipping from_without_hermetic_snapshot_falls_back_to_kind"
            );
            return;
        }

        // Manually create a state directory without a definition.json so
        // `from` falls back to resolving by kind.
        let state_dir = fx.join("state").join("gr-noherm-0001");
        std::fs::create_dir_all(&state_dir).unwrap();
        let project_root = fx.repo_path();
        let state_json = serde_json::json!({
            "id": "gr-noherm",
            "kind": "demo",
            "project_root": project_root.to_string_lossy(),
            "definition_path": fx.definition_path().to_string_lossy(),
            "workdir": "",
            "status": "running",
            "pid": null,
            "exit_code": null,
            "model": "",
            "attempt": "0001",
        });
        std::fs::write(
            state_dir.join("state.json"),
            serde_json::to_string_pretty(&state_json).unwrap(),
        )
        .unwrap();

        let mut gremlin = Gremlin::from("gr-noherm").unwrap();
        assert!(gremlin.definition.is_stub());

        gremlin.init_runtime(None).await.unwrap();

        assert_eq!(gremlin.definition.name(), "demo");
        assert_eq!(gremlin.definition.default_model().to_string(), "cmd/true");
        // Verify no stages via next_stage.
        assert!(matches!(
            gremlin.definition.next_stage().await.unwrap(),
            crate::definition::ExecutorStage::Done
        ));
    }

    // --- clean_cmds execution ---

    #[tokio::test]
    // The env guard holds a plain mutex across the run's awaits; safe because
    // `#[tokio::test]` drives a current-thread runtime, so no other task can be
    // scheduled on this thread while the lock is held.
    #[allow(clippy::await_holding_lock)]
    async fn clean_runs_clean_cmds_before_teardown() {
        let mut env = EnvGuard::lock();
        let sandbox = tempfile::tempdir().unwrap();
        env.set("GREMLINS_SANDBOX_ROOT", sandbox.path());
        let id = "gr-clean-cmds";
        let state_dir = sandbox.path().join("state").join(format!("{id}-0001"));
        let artifact_dir = state_dir.join("artifacts");
        let workdir = sandbox.path().join("workspace");
        let project_root = sandbox.path().join("project");

        std::fs::create_dir_all(&artifact_dir).unwrap();
        std::fs::create_dir_all(&state_dir).unwrap();
        std::fs::create_dir_all(&workdir).unwrap();
        std::fs::create_dir_all(&project_root).unwrap();

        // A marker file that the clean command will create.
        let marker = sandbox.path().join("clean-ran");

        // Write a hermetic definition with clean_cmds.
        let definition_json = format!(
            r#"{{"__gremlins_expanded__": true, "default_model": "cmd/true", "stages": [], "land": {{"land_cmds": ["echo land"], "clean_cmds": ["touch {marker_path}"]}}}}"#,
            marker_path = marker.display(),
        );
        let definition_path = state_dir.join("definition.json");
        std::fs::write(&definition_path, &definition_json).unwrap();

        let state_json = serde_json::json!({
            "id": id,
            "kind": "demo",
            "project_root": project_root.to_string_lossy(),
            "definition_path": definition_path.to_string_lossy(),
            "workdir": workdir.to_string_lossy(),
            "status": "finished",
            "pid": null,
            "exit_code": 0,
            "model": "",
            "attempt": "0001",
        });
        std::fs::write(
            state_dir.join("state.json"),
            serde_json::to_string_pretty(&state_json).unwrap(),
        )
        .unwrap();

        let mut gremlin = Gremlin::from(id).unwrap();
        assert!(gremlin.definition.is_stub());
        gremlin.init_runtime(None).await.unwrap();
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
    // The env guard holds a plain mutex across the run's awaits; safe because
    // `#[tokio::test]` drives a current-thread runtime, so no other task can be
    // scheduled on this thread while the lock is held.
    #[allow(clippy::await_holding_lock)]
    async fn attach_clean_cmds_loads_snapshot_without_default_model() {
        let mut env = EnvGuard::lock();
        let sandbox = tempfile::tempdir().unwrap();
        env.set("GREMLINS_SANDBOX_ROOT", sandbox.path());

        let id = "gr-attach-clean";
        let state_dir = sandbox.path().join("state").join(format!("{id}-0001"));
        let artifact_dir = state_dir.join("artifacts");
        let workdir = sandbox.path().join("workspace");
        let project_root = sandbox.path().join("project");

        std::fs::create_dir_all(&artifact_dir).unwrap();
        std::fs::create_dir_all(&state_dir).unwrap();
        std::fs::create_dir_all(&workdir).unwrap();
        std::fs::create_dir_all(&project_root).unwrap();

        // The source definition no longer exists at the recorded path; only the
        // hermetic snapshot in the state directory is available.
        let source_definition = project_root.join("since-deleted.json5");
        let marker = sandbox.path().join("clean-ran");
        let bootstrap_ran = sandbox.path().join("bootstrap-ran");

        // Deliberately no `default_model`: attach_clean_cmds only needs the
        // clean commands, so expanded parsing must not require settings.yaml or
        // a profile-bearing model spec.
        let definition_json = format!(
            r#"{{"__gremlins_expanded__": true, "stages": [{{"name": "run", "type": "exec", "options": {{"cmds": ["echo hello"]}}}}], "land": {{"clean_cmds": ["touch {marker_path}"]}}, "bootstrap": {{"env": "touch {bootstrap_path}\n"}}}}"#,
            marker_path = marker.display(),
            bootstrap_path = bootstrap_ran.display(),
        );
        std::fs::write(state_dir.join("definition.json"), &definition_json).unwrap();

        std::fs::write(
            state_dir.join("state.json"),
            serde_json::to_string_pretty(&serde_json::json!({
                "id": id,
                "kind": "demo",
                "project_root": project_root.to_string_lossy(),
                "definition_path": source_definition.to_string_lossy(),
                "workdir": workdir.to_string_lossy(),
                "status": "finished",
                "pid": null,
                "exit_code": 0,
                "model": "",
                "attempt": "0001",
            }))
            .unwrap(),
        )
        .unwrap();

        let mut gremlin = Gremlin::from(id).unwrap();
        assert!(gremlin.definition.is_stub());
        assert!(!source_definition.exists());

        gremlin.attach_clean_cmds().unwrap();
        assert_eq!(gremlin.definition.clean_cmds().len(), 1);
        assert_eq!(
            gremlin.definition.path(),
            source_definition.as_path(),
            "clean-only definition should keep the recorded source path as its display path"
        );

        gremlin.clean(true).await;

        assert!(
            marker.exists(),
            "clean_cmds from the snapshot should have run before teardown"
        );
        assert!(
            !bootstrap_ran.exists(),
            "attach_clean_cmds must not source bootstrap.env"
        );
        assert!(
            !state_dir.exists(),
            "state dir should be gone after clean(true)"
        );
        assert!(
            !workdir.exists(),
            "workspace should be gone after clean(true)"
        );
    }

    #[tokio::test]
    // The env guard is held across awaits; safe on the current-thread runtime.
    #[allow(clippy::await_holding_lock)]
    async fn attach_clean_cmds_missing_snapshot_reports_error_and_clean_continues() {
        let mut env = EnvGuard::lock();
        let sandbox = tempfile::tempdir().unwrap();
        env.set("GREMLINS_SANDBOX_ROOT", sandbox.path());

        let id = "gr-attach-missing";
        let state_dir = sandbox.path().join("state").join(format!("{id}-0001"));
        let workdir = sandbox.path().join("workspace");
        let project_root = sandbox.path().join("project");

        std::fs::create_dir_all(&state_dir).unwrap();
        std::fs::create_dir_all(&workdir).unwrap();
        std::fs::create_dir_all(&project_root).unwrap();

        std::fs::write(
            state_dir.join("state.json"),
            serde_json::to_string_pretty(&serde_json::json!({
                "id": id,
                "kind": "demo",
                "project_root": project_root.to_string_lossy(),
                "definition_path": "",
                "workdir": workdir.to_string_lossy(),
                "status": "finished",
                "pid": null,
                "exit_code": 0,
                "model": "",
                "attempt": "0001",
            }))
            .unwrap(),
        )
        .unwrap();

        let mut gremlin = Gremlin::from(id).unwrap();
        let error = gremlin.attach_clean_cmds().unwrap_err();
        assert!(
            error.to_string().contains("definition snapshot not found"),
            "error should name the missing snapshot: {error}"
        );
        assert!(gremlin.definition.is_stub());

        gremlin.clean(true).await;

        assert!(
            !state_dir.exists(),
            "teardown must continue without clean commands"
        );
        assert!(!workdir.exists(), "workspace should still be removed");
    }

    #[tokio::test]
    // The env guard is held across awaits; safe on the current-thread runtime.
    #[allow(clippy::await_holding_lock)]
    async fn attach_clean_cmds_malformed_snapshot_reports_error_and_clean_continues() {
        let mut env = EnvGuard::lock();
        let sandbox = tempfile::tempdir().unwrap();
        env.set("GREMLINS_SANDBOX_ROOT", sandbox.path());

        let id = "gr-attach-malformed";
        let state_dir = sandbox.path().join("state").join(format!("{id}-0001"));
        let workdir = sandbox.path().join("workspace");
        let project_root = sandbox.path().join("project");

        std::fs::create_dir_all(&state_dir).unwrap();
        std::fs::create_dir_all(&workdir).unwrap();
        std::fs::create_dir_all(&project_root).unwrap();

        std::fs::write(state_dir.join("definition.json"), b"\xff\xfe").unwrap();

        std::fs::write(
            state_dir.join("state.json"),
            serde_json::to_string_pretty(&serde_json::json!({
                "id": id,
                "kind": "demo",
                "project_root": project_root.to_string_lossy(),
                "definition_path": "",
                "workdir": workdir.to_string_lossy(),
                "status": "finished",
                "pid": null,
                "exit_code": 0,
                "model": "",
                "attempt": "0001",
            }))
            .unwrap(),
        )
        .unwrap();

        let mut gremlin = Gremlin::from(id).unwrap();
        let error = gremlin.attach_clean_cmds().unwrap_err();
        assert!(
            error
                .to_string()
                .contains("failed to parse definition JSON"),
            "error should name the parse failure: {error}"
        );
        assert!(gremlin.definition.is_stub());

        gremlin.clean(true).await;

        assert!(
            !state_dir.exists(),
            "teardown must continue without clean commands"
        );
        assert!(!workdir.exists(), "workspace should still be removed");
    }
    #[tokio::test]
    async fn clean_skips_cmds_for_stub_definition() {
        let sandbox = tempfile::tempdir().unwrap();
        let id = "gr-clean-stub";
        let state_dir = sandbox.path().join("state").join(id);
        let artifact_dir = state_dir.join("artifacts");
        let workdir = sandbox.path().join("workspace");

        std::fs::create_dir_all(&artifact_dir).unwrap();
        std::fs::create_dir_all(&state_dir).unwrap();
        std::fs::write(state_dir.join("state.json"), "{}").unwrap();
        std::fs::create_dir_all(&workdir).unwrap();

        // A stub definition — clean_cmds must be skipped silently.
        let gremlin = test_gremlin(
            id,
            state_dir.clone(),
            artifact_dir.clone(),
            Some(workdir.clone()),
            PathBuf::new(),
        );
        assert!(gremlin.definition.is_stub());
        gremlin.clean(true).await;

        assert!(!state_dir.exists(), "state dir should be gone");
    }
    #[tokio::test]
    async fn ephemeral_init_uses_temp_dirs() {
        let fx = GitSandbox::new();
        if fx.is_skipped() {
            eprintln!("git is unavailable; skipping ephemeral_init_uses_temp_dirs");
            return;
        }

        let definition =
            StaticDefinition::from_json5_file(fx.definition_path(), None, None).unwrap();
        let cfg = GremlinConfig {
            ephemeral: true,
            ..Default::default()
        };
        let gremlin = Gremlin::init(
            "gr-test",
            fx.definition_path(),
            &definition,
            &HashMap::new(),
            None,
            &cfg,
        )
        .unwrap();

        // State and workspace are temp-backed.
        assert!(gremlin.state.exists("state.json"), "state dir exists");
        let workdir = gremlin.workdir.as_ref().unwrap().path().to_path_buf();

        assert!(workdir.exists(), "workdir exists");

        // No files under config roots.
        let config_state = config::state_root();
        let config_work = config::work_root();
        assert!(
            !config_state.join(gremlin.id.as_str()).exists(),
            "no state under config root"
        );
        assert!(
            !config_work.join(gremlin.id.as_str()).exists(),
            "no workdir under config root"
        );

        // Drop the gremlin — TempDirs clean up.
        let workdir2 = workdir.clone();
        drop(gremlin);
        assert!(!workdir2.exists(), "workdir cleaned on drop");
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

    #[tokio::test]
    async fn native_check_in_nested_stage_rejects_serialization_and_persistent_launch() {
        let fx = GitSandbox::new();
        if fx.is_skipped() {
            return;
        }
        let definition = nested_definition(true);
        assert_eq!(definition.native_check_stage(), Some("inner"));
        let err = definition.serialize().unwrap_err().to_string();
        assert!(err.contains("inner"), "{err}");

        let err = Gremlin::init(
            "gr-native",
            fx.definition_path(),
            &definition,
            &HashMap::new(),
            None,
            &GremlinConfig::default(),
        )
        .err()
        .expect("persistent launch must fail")
        .to_string();
        assert!(err.contains("inner") && err.contains("ephemeral"), "{err}");
    }

    #[tokio::test]
    async fn native_check_survives_ephemeral_init_runtime_and_plain_definition_round_trips() {
        let fx = GitSandbox::new();
        if fx.is_skipped() {
            return;
        }
        let cfg = GremlinConfig {
            ephemeral: true,
            ..Default::default()
        };
        let mut gremlin = Gremlin::init(
            "gr-native-ok",
            fx.definition_path(),
            &nested_definition(true),
            &HashMap::new(),
            None,
            &cfg,
        )
        .unwrap();
        assert!(!gremlin.state.exists("definition.json"));
        gremlin.init_runtime(None).await.unwrap();
        use crate::definition::ExecutorStage;
        let ExecutorStage::Sequence(seq) = gremlin.definition.next_stage().await.unwrap() else {
            panic!("expected sequence");
        };
        let ExecutorStage::Agent { stage, .. } = &seq.stages[0] else {
            panic!("expected agent");
        };
        assert!(stage.done_check.is_some(), "live callable must be retained");

        let plain = nested_definition(false);
        let bytes = plain.serialize().unwrap();
        let reloaded = StaticDefinition::deserialize_owned(&bytes).unwrap();
        assert_eq!(reloaded.native_check_stage(), None);
        assert_eq!(reloaded.stage_names(), plain.stage_names());
    }

    #[tokio::test]
    async fn ephemeral_fork_executes_native_check() {
        use crate::builders::{DoneContext, DoneVerdict};
        use crate::definition::ExecutorStage;

        let fx = GitSandbox::new();
        if fx.is_skipped() {
            return;
        }
        let mut parent = Gremlin::init(
            "gr-native-parent",
            fx.definition_path(),
            &nested_definition(true),
            &HashMap::new(),
            None,
            &GremlinConfig {
                ephemeral: true,
                ..Default::default()
            },
        )
        .unwrap();
        parent.init_runtime(None).await.unwrap();
        let mut child = parent
            .fork_with_context(
                "gr-native-child",
                "gr-native-parent",
                "group",
                "key",
                None,
                Box::new(nested_definition(true)),
                None,
                None,
            )
            .await
            .unwrap();
        assert!(!child.state.exists("definition.json"));
        child.init_runtime(None).await.unwrap();
        let ExecutorStage::Sequence(seq) = child.definition.next_stage().await.unwrap() else {
            panic!("expected sequence");
        };
        let ExecutorStage::Agent { stage, .. } = &seq.stages[0] else {
            panic!("expected agent");
        };
        let verdict = stage
            .done_check
            .as_ref()
            .expect("fork must retain the live callable")
            .call(DoneContext {
                summary: "done".to_string(),
                cwd: child.workdir.as_ref().unwrap().path().to_path_buf(),
                outputs: Vec::new(),
                cancel: CancelToken::new(),
            })
            .await;
        assert_eq!(verdict, DoneVerdict::Accept);
    }

    #[tokio::test]
    async fn ephemeral_fork_propagates_temp_backing() {
        let fx = GitSandbox::new();
        if fx.is_skipped() {
            eprintln!("git is unavailable; skipping ephemeral_fork_propagates_temp_backing");
            return;
        }

        let definition =
            StaticDefinition::from_json5_file(fx.definition_path(), None, None).unwrap();
        let cfg = GremlinConfig {
            ephemeral: true,
            ..Default::default()
        };
        let parent = Gremlin::init(
            "gr-test",
            fx.definition_path(),
            &definition,
            &HashMap::new(),
            None,
            &cfg,
        )
        .unwrap();

        let child_def =
            StaticDefinition::from_json5_file(fx.definition_path(), None, None).unwrap();
        let child_provider: Box<dyn GremlinDefinition> = Box::new(child_def);
        let child = parent
            .fork("gr-child", "", "", "", None, child_provider, None)
            .await
            .unwrap();

        // Child state dir is temp-backed (not under config::state_root).
        let child_state_display = child.state.state_uri_display();
        assert!(
            !child_state_display.starts_with(&config::state_root().to_string_lossy().into_owned()),
            "child state is temp-backed"
        );

        // Child workdir is temp-backed.
        let child_workdir = child.workdir.as_ref().unwrap().path().to_path_buf();
        assert!(
            !child_workdir.starts_with(config::work_root()),
            "child workdir is temp-backed"
        );

        // Drop parent and child — all TempDirs clean up.
        let child_workdir2 = child_workdir.clone();
        drop(child);
        drop(parent);
        assert!(!child_workdir2.exists(), "child workdir cleaned on drop");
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
        let fx = GitSandbox::new();
        if fx.is_skipped() {
            eprintln!("git is unavailable; skipping ephemeral_clean_is_noop");
            return;
        }

        let definition =
            StaticDefinition::from_json5_file(fx.definition_path(), None, None).unwrap();
        let cfg = GremlinConfig {
            ephemeral: true,
            ..Default::default()
        };
        let gremlin = Gremlin::init(
            "gr-test",
            fx.definition_path(),
            &definition,
            &HashMap::new(),
            None,
            &cfg,
        )
        .unwrap();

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
        std::fs::write(sandbox.join("test"), "test prompt").unwrap();
        let path = sandbox.join("demo.json5");
        std::fs::write(
            &path,
            r#"{
            name: 'demo',
            stages: [{type: 'agent', name: 'plan', model: 'cmd/pinned', prompt: 'test'}]
        }"#,
        )
        .unwrap();
        let definition =
            StaticDefinition::from_json5_file(&path, Some("profile/launch"), Some("profile/base"))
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
        assert_eq!(selection["stage_models_exact"]["plan"], "cmd/profile-plan");
        assert_eq!(
            selection["stage_models_exact"]["inherited"],
            "cmd/inherited"
        );
        assert_eq!(selection["stage_models_exact"]["fallback"], "cmd/global");
        assert_eq!(
            selection["stage_models_prefix"]["review"],
            "cmd/profile-review"
        );
        assert_eq!(selection["task_models"]["Scout"], "openrouter/test-task");
        assert_eq!(
            selection["task_models"]["Implement"],
            "openrouter/test-task"
        );
        let snapshot = read_state(&gremlin.state.state_dir().join("definition.json"));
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

        // With a profile override, profile_stage maps get the override's
        // entries merged on top of the default profile's entries.
        let rc = RuntimeConfig::snapshot(Some("profile/drag"));
        assert_eq!(
            rc.profile_stage_models_exact.get("plan").unwrap(),
            "cmd/drag-plan"
        );
        assert_eq!(
            rc.profile_stage_models_exact.get("compile").unwrap(),
            "cmd/drag-compile"
        );
        // "review" is in the global default profile ("deep") but not in "drag",
        // so it should survive.
        assert_eq!(
            rc.profile_stage_models_exact.get("review").unwrap(),
            "cmd/deep-review"
        );

        // With a concrete model string (not profile/...), profile_stage maps
        // are unchanged — only the global default profile's entries exist.
        let rc2 = RuntimeConfig::snapshot(Some("opernouter/anthropic/claude-sonnet-4"));
        assert_eq!(
            rc2.profile_stage_models_exact.get("plan").unwrap(),
            "cmd/deep-plan"
        );
        assert_eq!(
            rc2.profile_stage_models_exact.get("review").unwrap(),
            "cmd/deep-review"
        );
        assert!(!rc2.profile_stage_models_exact.contains_key("compile"));

        // With None, profile_stage maps just hold the global default profile.
        let rc3 = RuntimeConfig::snapshot(None);
        assert_eq!(
            rc3.profile_stage_models_exact.get("plan").unwrap(),
            "cmd/deep-plan"
        );
        assert_eq!(
            rc3.profile_stage_models_exact.get("review").unwrap(),
            "cmd/deep-review"
        );
        assert!(!rc3.profile_stage_models_exact.contains_key("compile"));

        config::clear_global();
    }
}
