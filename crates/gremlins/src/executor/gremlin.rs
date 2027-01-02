#![allow(clippy::disallowed_types)]

//! The gremlin handle: identity, environment, workspace, and state.
//!
//! A [`Gremlin`] is the runtime handle for one run — the thing the run loop
//! drives a stage tree through. It owns the resolved [`GremlinDefinition`] and
//! keeps its selected backing private. It is the single place where a gremlin's
//! environment is assembled.
//!
//! External callers launch fresh runs through [`Gremlin::init`], inspect
//! persisted runs through `GremlinView::from(id)`, and prepare isolated land
//! checkouts through [`LandPreparation::open`]. Executor callers reopen a
//! writable worker through `Gremlin::open(id)` while holding the registry's ID
//! lock for that inactive run. Reopening does not set up the runtime or change
//! recovery semantics. Holding a `Gremlin` is the only mutation capability; the
//! ID lock only keeps two of them from existing for one run.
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

fn namespace() -> gremlins_state::Namespace {
    gremlins_state::Namespace::new(crate::config::state_root())
}

#[cfg(test)]
mod artifact_contract_tests;
mod artifact_reads;
pub(in crate::executor) use artifact_reads::optional_content;
pub(in crate::executor) use artifact_reads::{decode_artifact_content, ArtifactReader};
mod binding_edits;
#[cfg(test)]
use binding_edits::prepare_binding_namespace;
pub(in crate::executor) use binding_edits::publish_bytes;
#[cfg(test)]
use binding_edits::publish_file;
#[cfg(not(test))]
use binding_edits::{prepare_binding_namespace, publish_file};
mod bootstrap_outputs;
mod checkpoint_edit;

/// The listing projection written alongside every checkpoint.
pub(crate) fn checkpoint_summary(tree: &Map<String, Value>) -> Map<String, Value> {
    let mut summary: Map<String, Value> = [
        "id",
        "status",
        "started_at",
        "ended_at",
        "project_root",
        "project",
        "finished",
        "closed",
        "pid",
        "pid_recorded_at",
        "token_usage",
        "usage_revision",
    ]
    .into_iter()
    .filter_map(|key| tree.get(key).map(|value| (key.into(), value.clone())))
    .collect();
    if let Some(stage) = projection::root_stage(tree) {
        summary.insert("root_stage".into(), stage.into());
    }
    if let Some(command) = tree
        .get("metadata")
        .and_then(|value| value.get("cli"))
        .and_then(|value| value.get("launch_cmd"))
    {
        summary.insert("launch_cmd".into(), command.clone());
    }
    summary
}

mod definition;
mod definition_loading;
pub(in crate::executor) use definition::TurnCheckpoint;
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
mod history;
#[cfg(test)]
mod history_contract_tests;
#[cfg(test)]
mod parallel_run_fixtures;
#[cfg(test)]
mod selected_history_tests;
#[cfg(test)]
mod selected_reopen_tests;
#[cfg(test)]
pub(in crate::executor) use parallel_run_fixtures::write_invalid_checkpoint_json;
#[cfg(test)]
mod attempt_fixtures;
#[cfg(test)]
pub(in crate::executor) use attempt_fixtures::Attempt;

/// Obstruct `object` of the attempt Gremlin would open for `id`, until the guard drops.
#[cfg(test)]
pub(in crate::executor) async fn obstruct(
    id: &str,
    object: gremlins_state::StoredObject<'_>,
) -> gremlins_state::Obstruction {
    let attempt = gremlins_state::RawAttempt::new(
        crate::config::state_root(),
        &discovery::fixture_attempt_key(id).await,
    );
    gremlins_state::obstruct(&attempt, object)
}

/// Fail checkpoint writes of the attempt Gremlin would open for `id`, until the guard drops.
#[cfg(test)]
pub(in crate::executor) async fn block_checkpoint_writes(id: &str) -> impl Drop {
    let attempt = gremlins_state::RawAttempt::new(
        crate::config::state_root(),
        &discovery::fixture_attempt_key(id).await,
    );
    gremlins_state::block_checkpoint_writes(&attempt)
}
mod primitives;
#[cfg(test)]
mod rewind_contract_tests;
#[cfg(test)]
mod run_fixtures;
#[cfg(test)]
pub(in crate::executor) use history::materialize as materialize_history;
#[cfg(test)]
use history::{prepare as prepare_history_append, read_planning_state};
mod invocations;
use invocations::InvocationCleanup;
pub(in crate::executor) use invocations::InvocationRegistration;
mod fork;
mod land;
mod launch;
pub(in crate::executor) use launch::{PreparedPipeline, ReadyPipeline};
mod orphan_stop;
pub(in crate::executor) use orphan_stop::PersistedStop;
mod progress;
pub use progress::ParallelTry;
mod projection;
#[cfg(test)]
mod supervisor_fixtures;
#[cfg(test)]
pub(crate) mod test_harness;
#[cfg(test)]
use progress::commit_entry;
pub(in crate::executor) use progress::{
    branch_cursor_frame, branch_cursor_path, cursor_frame, sequence_cursor_path,
};
#[cfg(test)]
mod progress_tests;
mod resume;
pub(in crate::executor) mod snapshot;
#[cfg(test)]
pub(in crate::executor) use resume::{prepare_rewind_destination, publish_rewind};
mod discovery;
#[cfg(any(test, feature = "store-test-support"))]
mod namespace_fixtures;
#[cfg(test)]
mod required_store_tests;
mod runtime;
mod scratchpad;
#[cfg(test)]
#[path = "script_tests.rs"]
mod script_tests;
mod scripts;
mod stage_errors;
#[cfg(test)]
pub(in crate::executor) use namespace_fixtures::open_attempt;
#[cfg(feature = "store-test-support")]
pub(crate) use namespace_fixtures::persist_compact_usage_listing;
#[cfg(test)]
pub(in crate::executor) use namespace_fixtures::persistent_fixture;
#[cfg(feature = "store-test-support")]
mod store_fixtures;
pub use discovery::{ChatAttemptSummary, ChatPrefetchReader};
mod status;
mod view;
mod worker_mutations;
mod workspace;
pub use crate::executor::accounting::UsageLedger;
pub use crate::usage::RunUsage;
pub use land::{LandPreparation, LandPrepared};
pub(in crate::executor) use resume::RewindSeed;
pub use snapshot::DefinitionSnapshotError;
pub use status::{
    list_fleet_statuses, list_runs, ActiveInvocation, GremlinStatus, RunListing, RunListingStatus,
};
pub use view::GremlinView;
pub(in crate::executor) use workspace::ChildResult;

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use serde_json::{Map, Value};

use crate::clients::cancel::CancelToken;
use crate::clients::execution_input::InputRegistry;
use crate::clients::interactive::{InteractiveSession, InteractiveSessionFactory};
use crate::config;
use crate::core::env_file;
use crate::definition::{ExecutorStage, GremlinDefinition, StaticDefinition};
use crate::executor::accounting::AccountingError;
use crate::executor::chat_conversation::{
    chat_turn_from_stage_name, clear_chat_turn_artifact, finalize_chat_conversation_turn,
};
use crate::executor::run::RunCompletion;
use crate::executor::RunError;
use crate::model_uri::ModelURI;
use crate::schemas::bootstrap::Bootstrap;
#[cfg(test)]
use gremlins_state::contracts::CheckpointWrite;
use gremlins_state::contracts::{ArtifactRead, StateError, StateStore};
use gremlins_state::Uri;

async fn strict_checkpoint(store: &dyn StateStore) -> Result<Map<String, Value>, StateError> {
    store.read_checkpoint().await?.decode_object()
}

fn str_field(map: &Map<String, Value>, field: &str) -> String {
    map.get(field)
        .and_then(Value::as_str)
        .unwrap_or("")
        .to_owned()
}

fn scalar_string(value: Option<&Value>) -> String {
    match value {
        Some(Value::String(value)) => value.clone(),
        _ => String::new(),
    }
}

async fn recorded_parent_id(store: &dyn StateStore) -> Result<String, StateError> {
    Ok(scalar_string(
        strict_checkpoint(store).await?.get("parent_id"),
    ))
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

/// Run-owned settings and environment needed by the run loop.
/// Populated once at construction time so multiple `Gremlin::run()`
/// invocations can coexist in one process without reading global state.
#[derive(Clone)]
pub(crate) struct RuntimeConfig {
    /// The settings loaded by the handler that started or resumed this run.
    pub(crate) settings: Arc<config::Config>,
    pub limits: config::RunLimits,
    pub(crate) clear_scratchpad: bool,
    /// The base process environment captured at startup, before any
    /// bootstrap or system vars are layered on.
    pub base_process_env: HashMap<String, String>,
    /// Shared registry for child launches and agent-loop coordination.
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
            base_process_env: HashMap::new(),
            registry: None,
        }
    }
}

impl RuntimeConfig {
    /// Snapshot settings and the process environment for a run.
    pub(crate) fn snapshot(cfg: Arc<config::Config>) -> Self {
        let mut runtime = Self {
            base_process_env: std::env::vars().collect(),
            ..Self::default()
        };
        runtime.apply_settings(cfg);
        runtime
    }

    fn apply_settings(&mut self, cfg: Arc<config::Config>) {
        self.limits = cfg.limits().clone();
        self.clear_scratchpad = cfg.clear_scratchpad_after_pipeline_stage();
        self.settings = cfg;
    }
}

/// The writable runtime handle for one gremlin run.
pub struct Gremlin {
    id: GremlinId,
    /// Where the definition source lives, resolved at construction time but not
    /// read until [`Gremlin::init_runtime`]. `None` means no definition could be
    /// located — a handle that reaches `init_runtime` without one is an error.
    pub(in crate::executor) definition_path: Option<PathBuf>,
    definition: Box<dyn GremlinDefinition>,
    workdir: Option<WorkDir>,
    scratchpad: WorkDir,
    pub(in crate::executor) project_root: PathBuf,
    state: Arc<dyn StateStore + Send + Sync>,
    invocation_cleanup: InvocationCleanup,
    location: (gremlins_state::Namespace, String),
    pub(in crate::executor) env: HashMap<String, String>,
    pub(in crate::executor) scripts: Option<Arc<tempfile::TempDir>>,
    pub(in crate::executor) loop_iter: String,
    /// The CLI/source values this run was launched with, keyed by source name.
    ///
    /// Bootstrap's argument bindings read from here: a source key that is
    /// absent or empty is an optional source with nothing to bind.
    pub(in crate::executor) stage_inputs: HashMap<String, String>,
    pub(in crate::executor) runtime_config: RuntimeConfig,
    /// Dispatch mirror of the durable cursor, loaded by `init_runtime` on ordinary
    /// resume (or seeded by tests). Consumed when advancing to fresh children or
    /// completing stages; retained on errors. The state store remains authoritative.
    pub(in crate::executor) resume_cursor: Option<serde_json::Value>,
    /// Supervisor-owned cancel token. When set, the run loop passes it to the
    /// backend so `gremlins stop` cancels in-flight agent loops.
    pub(in crate::executor) cancel_token: Option<Arc<CancelToken>>,
    jobs: Option<crate::clients::tools::JobTable>,
    turn_notice_receipts: crate::clients::tools::NoticeReceipts,
    /// Installed by the supervisor for this run only (never inherited by forks).
    pub(in crate::executor) interactive_sessions: Option<InteractiveSessionFactory>,
    /// Terminal authority has been transferred to registered membership.
    pub(in crate::executor) is_daemon_run: bool,
    /// Execution-scoped input endpoints shared with parallel children.
    pub(in crate::executor) execution_inputs: InputRegistry,
    /// Clean commands inherited from the pipeline definition. Forked children
    /// carry a copy so that workspace teardown (e.g. git worktree remove)
    /// runs even though the child's own definition (a StageSpec) has none.
    pub(in crate::executor) clean_cmds: Vec<String>,
    pub(in crate::executor) session_access: crate::clients::tools::SessionAccess,
    /// Additional sandbox roots carried forward from [`GremlinConfig`].
    /// Threaded through [`Gremlin::cwd_extra_sandbox_roots`] →
    /// [`crate::clients::backend::RunParams::extra_sandbox_roots`] →
    /// the agent-loop sandbox assembly.
    pub(in crate::executor) extra_sandbox_roots: Vec<PathBuf>,
    /// A definition holding native (non-serializable) stage functions, kept
    /// alive in process until [`Gremlin::init_runtime`] installs it.
    pub(in crate::executor) native_definition: Option<StaticDefinition>,
    /// Shared with registered completion so abort cannot drop queued native usage.
    pub(in crate::executor) accounting:
        Arc<std::sync::OnceLock<Arc<crate::executor::accounting::AccountingCollector>>>,
    pub(in crate::executor) run_log: Option<crate::executor::run_log::RunLog>,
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
    use gremlins_state::contracts::ArtifactRead;

    impl DirectRunResult {
        pub(crate) async fn assert_artifact_registered(&self, key: &str, expected: bool) {
            assert_eq!(
                ArtifactRead::contains(&ArtifactReader::new(self.store.as_ref()), key)
                    .await
                    .unwrap(),
                expected,
                "artifact: {key}"
            );
        }

        pub(crate) async fn assert_committed_file(&self, key: &str) {
            ArtifactReader::new(self.store.as_ref())
                .read_bound_bytes(key)
                .await
                .expect("committed artifact payload");
        }
    }
}

#[cfg(test)]
fn materialized_equality(
    baseline: Map<String, Value>,
) -> impl Fn(&Gremlin) -> std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send>> + 'static
{
    move |worker| {
        let store = worker.state.clone();
        let baseline = baseline.clone();
        Box::pin(async move {
            assert_eq!(
                history::materialize(store.as_ref()).await.unwrap(),
                baseline
            );
        })
    }
}

#[cfg(test)]
impl Gremlin {
    async fn edit_fixture_checkpoint(&self, values: &[(&str, Value)], removals: &[&str]) {
        let store = self.state.as_ref();
        let checkpoint = store
            .read_checkpoint()
            .await
            .expect("read fixture checkpoint");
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
                .replace_checkpoint(
                    checkpoint.version().clone(),
                    bytes.to_vec(),
                    &crate::executor::gremlin::checkpoint_summary(&candidate)
                )
                .await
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
            .await
            .unwrap();
        assertion(&messages, context.as_ref(), &retained);
    }

    pub(in crate::executor) async fn assert_materialized_unchanged(
        &self,
    ) -> impl Fn(&Self) -> std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send>> + 'static
    {
        materialized_equality(history::materialize(self.state.as_ref()).await.unwrap())
    }

    pub(in crate::executor) async fn assert_artifact_registered(&self, key: &str, expected: bool) {
        assert_eq!(
            gremlins_state::contracts::ArtifactRead::contains(
                &ArtifactReader::new(self.state.as_ref()),
                key
            )
            .await
            .unwrap(),
            expected,
            "artifact: {key}"
        );
    }

    pub(in crate::executor) async fn assert_artifact_text(&self, uri: &str, expected: &str) {
        let actual = gremlins_state::contracts::ArtifactRead::content(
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
        gremlins_state::contracts::ArtifactRead::content(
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
        gremlins_state::contracts::ArtifactRead::content(
            &ArtifactReader::new(self.store.as_ref()),
            uri_str,
            json_path,
        )
        .await
    }
}

pub(in crate::executor) struct TerminalFinish {
    publication: Result<i32, RunError>,
    accounting: Result<(), RunError>,
    close: Result<(), RunError>,
}

impl TerminalFinish {
    pub(in crate::executor) fn into_registered(
        self,
    ) -> (Result<(), RunError>, Result<i32, RunError>) {
        (self.close, self.publication)
    }

    fn into_direct(self) -> Result<(), RunError> {
        let Self {
            accounting,
            close,
            publication,
        } = self;
        if let Err(mut error) = publication {
            if let Err(close) = close {
                error = close.with_finalization(error);
            }
            if let Err(accounting) = accounting {
                error = accounting.with_finalization(error);
            }
            return Err(error);
        }
        match (accounting, close) {
            (Err(accounting), Err(close)) => Err(accounting.with_finalization(close)),
            (Err(error), Ok(())) => Err(error),
            (Ok(()), close) => close,
        }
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
    invocation_cleanup: InvocationCleanup,
    turn: Option<usize>,
    id: GremlinId,
    store: Arc<dyn StateStore + Send + Sync>,
    accounting: Arc<std::sync::OnceLock<Arc<crate::executor::accounting::AccountingCollector>>>,
}

impl ChatTurnCleanup {
    pub(in crate::executor) async fn drain_invocations(&self) {
        self.invocation_cleanup.drain().await;
    }
    pub(in crate::executor) async fn flush_accounting(&self) -> Result<(), AccountingError> {
        match self.accounting.get() {
            Some(collector) => collector.flush().await,
            None => Ok(()),
        }
    }

    pub(in crate::executor) async fn report_run_error(
        &self,
        detail: &str,
    ) -> Result<(), StateError> {
        Gremlin::record_run_error(self.id.as_str(), &self.store, detail).await
    }

    pub(in crate::executor) async fn finalize_replacement(&self) {
        if let Some(turn) = self.turn {
            if let Err(error) = finalize_chat_conversation_turn(self.store.as_ref(), turn).await {
                log::warn!("chat: failed to reclaim superseded conversation payloads: {error}");
            }
        }
    }

    pub(in crate::executor) async fn discard_artifact(
        &self,
    ) -> Result<(), Box<dyn std::error::Error>> {
        if let Some(turn) = self.turn {
            clear_chat_turn_artifact(self.store.as_ref(), turn).await?;
        }
        Ok(())
    }
}

/// Terminal authority retained by membership even when abort destroys the worker.
pub(in crate::executor) struct TerminalOwner {
    id: GremlinId,
    store: Arc<dyn StateStore + Send + Sync>,
    accounting: Arc<std::sync::OnceLock<Arc<crate::executor::accounting::AccountingCollector>>>,
    invocation_cleanup: InvocationCleanup,
    mode: TerminalMode,
    jobs: Option<crate::clients::tools::JobTable>,
}

async fn recorded_model_label(store: &dyn StateStore) -> Result<Option<String>, StateError> {
    let model = scalar_string(strict_checkpoint(store).await?.get("model"));
    Ok((!model.is_empty()).then_some(model))
}

impl Gremlin {
    pub(in crate::executor) async fn occupied_chat_ids(
    ) -> std::io::Result<std::collections::HashSet<String>> {
        discovery::occupied_ids("chat-").await
    }
    /// Borrow this worker's fixed identity, not authority to open a run.
    pub fn id(&self) -> &GremlinId {
        &self.id
    }

    pub(in crate::executor) async fn recorded_model_label(
        &self,
    ) -> Result<Option<String>, StateError> {
        recorded_model_label(self.state.as_ref()).await
    }
}

fn terminal_error(step: &str, error: StateError) -> StateError {
    StateError::Other(format!("{step}: {error}"))
}

impl TerminalOwner {
    pub(in crate::executor) async fn stop_jobs(&self) {
        if let Some(commands) = &self.jobs {
            commands.stop_all().await;
        }
    }

    pub(in crate::executor) fn list_jobs(&self) -> Vec<Value> {
        self.jobs
            .as_ref()
            .map(|commands| commands.list())
            .unwrap_or_default()
    }

    pub(in crate::executor) fn job_output(
        &self,
        prefix: &str,
    ) -> Option<impl std::future::Future<Output = Result<String, String>> + Send + 'static> {
        let commands = self.jobs.clone()?;
        let prefix = prefix.to_owned();
        Some(async move { commands.output(&prefix).await })
    }

    pub(in crate::executor) fn stop_job(
        &self,
        prefix: &str,
    ) -> Option<impl std::future::Future<Output = Result<String, String>> + Send + 'static> {
        let commands = self.jobs.clone()?;
        let prefix = prefix.to_owned();
        Some(async move { commands.stop(&prefix).await })
    }

    /// Retain the exact registered attempt without accessing its backing.
    pub(in crate::executor) fn capture(&self) -> view::RegisteredObservation {
        view::RegisteredObservation::capture(self.id.clone(), Arc::clone(&self.store))
    }

    pub(in crate::executor) async fn persist_log_level(
        &self,
        level: crate::events::RunLogLevel,
    ) -> Result<(), StateError> {
        checkpoint_edit::edit_checkpoint(self.store.as_ref(), |tree| {
            tree.insert("log_level".into(), Value::String(level.to_string()));
            Ok::<_, StateError>(checkpoint_edit::Change::Write(()))
        })
        .await
    }

    /// Capture the recorded model after stop's producer and accounting barriers.
    pub(in crate::executor) async fn recorded_model(&self) -> Result<Option<String>, StateError> {
        recorded_model_label(self.store.as_ref()).await
    }

    pub(in crate::executor) async fn record_error(&self, detail: &str) -> Result<(), StateError> {
        Gremlin::record_run_error(self.id.as_str(), &self.store, detail).await
    }

    /// Stop calls this only after joining all admitted producers and commands.
    pub(in crate::executor) async fn flush_accounting(&self) -> Result<(), RunError> {
        self.invocation_cleanup.drain().await;
        if let Some(collector) = self.accounting.get() {
            if let Err(error) = collector.flush().await {
                let recording = self
                    .record_error(&format!("accounting flush failed: {error}"))
                    .await;
                let error = RunError::from(error);
                return Err(match recording {
                    Ok(()) => error,
                    Err(recording) => error.with_finalization(recording.into()),
                });
            }
        }
        Ok(())
    }

    /// Consume authority after all producers have stopped. Publication is the last write.
    pub(in crate::executor) async fn finish(self, mut exit_code: i32) -> TerminalFinish {
        self.invocation_cleanup.drain().await;
        self.store.drain_writers().await;
        if let Some(collector) = self.accounting.get() {
            collector.close().await;
        }
        let run_log = match &self.mode {
            TerminalMode::Registered(log) => Some(log),
            TerminalMode::Direct { run_log, .. } => run_log.as_ref(),
        };
        let close = match run_log {
            Some(log) => log.close().await.map_err(RunError::from),
            None => Ok(()),
        };
        let close = match close {
            Ok(()) => Ok(()),
            Err(close) => {
                exit_code = 1;
                Err(
                    match stage_errors::record(
                        self.store.as_ref(),
                        "other",
                        &format!("run log close failed: {close}"),
                    )
                    .await
                    {
                        Ok(()) => close,
                        Err(recording) => close.with_finalization(recording.into()),
                    },
                )
            }
        };
        let publication =
            Gremlin::publish_terminal_state(self.id.as_str(), self.store.as_ref(), exit_code)
                .await
                .map(|()| exit_code)
                .map_err(|error| RunError::TerminalPublication(Box::new(error.into())));
        let accounting = match self.mode {
            TerminalMode::Registered(_) => {
                crate::events::remove_run_log_level(self.id.as_str());
                Ok(())
            }
            TerminalMode::Direct {
                accounting_result, ..
            } => accounting_result,
        };
        TerminalFinish {
            publication,
            accounting,
            close,
        }
    }
}

impl Gremlin {
    pub(in crate::executor) async fn invalidate_chat_turn(
        &self,
        stage_name: &str,
    ) -> Result<(), Box<dyn std::error::Error>> {
        if let Some(turn) = chat_turn_from_stage_name(stage_name) {
            clear_chat_turn_artifact(self.state.as_ref(), turn).await?;
        }
        Ok(())
    }

    pub(in crate::executor) fn bind_chat_turn_cleanup(&self, stage_name: &str) -> ChatTurnCleanup {
        ChatTurnCleanup {
            turn: chat_turn_from_stage_name(stage_name),
            id: self.id.clone(),
            store: self.state.clone(),
            invocation_cleanup: self.invocation_cleanup.clone(),
            accounting: Arc::clone(&self.accounting),
        }
    }

    /// Decode the launching worker's saved policy; absent or invalid means no override.
    pub(in crate::executor) async fn persisted_log_level(
        &self,
    ) -> Option<crate::events::RunLogLevel> {
        let checkpoint = self
            .state
            .as_ref()
            .read_checkpoint()
            .await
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
            invocation_cleanup: self.invocation_cleanup.clone(),
            accounting: Arc::clone(&self.accounting),
            mode: TerminalMode::Registered(run_log),
            jobs: self.jobs.clone(),
        }
    }

    /// Read the recorded definition label without status projection or history replay.
    pub(in crate::executor) async fn definition_name(&self) -> Result<String, StateError> {
        Ok(status::definition_name(
            &strict_checkpoint(self.state.as_ref()).await?,
        ))
    }

    pub(in crate::executor) fn emit_run_error(id: &str, detail: &str) {
        Self::emit_error(id, format!("error: {detail}"));
    }

    pub(in crate::executor) fn emit_recording_error(id: &str, detail: &str) {
        Self::emit_error(id, format!("error: failed to record stage error: {detail}"));
    }

    fn emit_error(id: &str, message: String) {
        crate::events::emit_corr_event(
            &crate::events::CorrId::new().with_run(id),
            crate::events::EventKind::log_line(crate::events::LogLevel::Error, message),
        );
    }

    pub(in crate::executor) async fn record_stage_error(
        &self,
        class: &str,
        detail: &str,
    ) -> Result<(), StateError> {
        stage_errors::record(self.state.as_ref(), class, detail).await
    }

    pub(in crate::executor) async fn report_run_error(
        &self,
        detail: &str,
    ) -> Result<(), StateError> {
        Self::record_run_error(self.id.as_str(), &self.state, detail).await
    }

    /// Report the error and any recording failure on the run's correlation ID.
    async fn record_run_error(
        id: &str,
        store: &Arc<dyn StateStore + Send + Sync>,
        detail: &str,
    ) -> Result<(), StateError> {
        Self::emit_run_error(id, detail);
        let recording = stage_errors::record(store.as_ref(), "other", detail).await;
        if let Err(error) = &recording {
            Self::emit_recording_error(id, &error.to_string());
        }
        recording
    }

    pub(in crate::executor) async fn publish_setup_failure(&self) -> Result<(), StateError> {
        assert!(
            !self.is_daemon_run,
            "terminal authority already transferred"
        );
        Self::publish_terminal_state(self.id.as_str(), self.state.as_ref(), 1).await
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
            invocation_cleanup: self.invocation_cleanup.clone(),
            accounting: std::mem::take(&mut self.accounting),
            jobs: None,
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
        self.invocation_cleanup.drain().await;
        self.state.as_ref().drain_writers().await;
        if let Some(collector) = std::mem::take(&mut self.accounting).get() {
            collector.close().await;
        }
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
        self.invocation_cleanup.drain().await;
        self.state.as_ref().drain_writers().await;
        if let Some(collector) = std::mem::take(&mut self.accounting).get() {
            collector.close().await;
        }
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
    async fn publish_terminal_state(
        id: &str,
        store: &dyn StateStore,
        exit_code: i32,
    ) -> Result<(), StateError> {
        let ended_at = crate::core::clock::now_stamp();
        let published = checkpoint_edit::edit_checkpoint(store, |tree| {
            if tree.get("finished").and_then(Value::as_bool) == Some(true) {
                return Ok(checkpoint_edit::Change::Keep(false));
            }
            tree.insert("finished".into(), true.into());
            tree.remove(ACTIVE_INVOCATIONS);
            tree.insert(
                "status".into(),
                if exit_code == 0 { "done" } else { "stopped" }.into(),
            );
            tree.insert("exit_code".into(), exit_code.into());
            tree.insert("ended_at".into(), ended_at.clone().into());
            Ok::<_, StateError>(checkpoint_edit::Change::Write(true))
        })
        .await
        .map_err(|error| terminal_error("terminal state patch", error))?;
        if !published {
            return Err(StateError::Other(format!(
                "terminal publication preflight: run {id} already has a finished marker"
            )));
        }
        Ok(())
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

    /// Publish to a finished run's persisted backing. The caller holds its ID lock.
    pub(in crate::executor) async fn put_finished_artifact(
        id: &str,
        artifact: &str,
        content: &str,
    ) -> Result<(), String> {
        let state = discovery::required(id)
            .await
            .map_err(|e| format!("gremlin {id}: {e}"))?;
        let checkpoint = strict_checkpoint(state.as_ref())
            .await
            .map_err(|e| e.to_string())?;
        let status = scalar_string(checkpoint.get("status"));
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
        publish_bytes(state.as_ref(), &uri, content.as_bytes())
            .await
            .map_err(|e| format!("failed to write artifact {artifact:?}: {e}"))
    }

    pub(crate) fn ensure_scratchpad(&self) -> std::io::Result<PathBuf> {
        scratchpad::ensure(&self.scratchpad)?;
        Ok(self.scratchpad.path().to_path_buf())
    }

    pub(crate) fn clear_scratchpad_if_idle(&self) -> std::io::Result<()> {
        if !self.runtime_config.clear_scratchpad
            || self.jobs.as_ref().is_some_and(|jobs| jobs.has_running())
        {
            return Ok(());
        }
        scratchpad::clear(&self.scratchpad)
    }

    pub(in crate::executor) fn configure_chat_turn(
        &mut self,
        project_root: PathBuf,
        env: HashMap<String, String>,
        session_access: crate::clients::tools::SessionAccess,
        limits: config::RunLimits,
        clear_scratchpad: bool,
    ) {
        self.project_root = project_root;
        self.env = env;
        self.session_access = session_access;
        self.runtime_config.limits = limits;
        self.runtime_config.clear_scratchpad = clear_scratchpad;
    }

    pub(in crate::executor) fn attach_cancel_token(&mut self, token: Arc<CancelToken>) {
        self.cancel_token = Some(token);
    }

    pub(in crate::executor) fn detach_cancel_token(&mut self) {
        self.cancel_token = None;
    }

    pub(in crate::executor) fn bind_registry(
        &mut self,
        registry: Arc<crate::executor::supervisor::run_registry::RunRegistry>,
    ) {
        self.runtime_config.registry = Some(registry);
    }

    pub(in crate::executor) fn registration_cancel_token(&self) -> Arc<CancelToken> {
        self.cancel_token.clone().unwrap_or_else(CancelToken::new)
    }

    pub(in crate::executor) fn bind_turn_notice_receipts(
        &mut self,
        receipts: crate::clients::tools::NoticeReceipts,
    ) {
        self.turn_notice_receipts = receipts;
    }

    pub(in crate::executor) fn chat_task_jobs(&self) -> Option<crate::clients::tools::TaskJobs> {
        use crate::clients::tools::TaskJobs;
        self.jobs
            .clone()
            .map(|table| TaskJobs::borrowed(table, self.turn_notice_receipts.clone()))
    }

    pub(in crate::executor) fn collect_chat_notices(
        &self,
    ) -> (String, Option<crate::clients::tools::NoticeReceipt>) {
        self.jobs
            .as_ref()
            .map(|commands| commands.notices())
            .unwrap_or_default()
    }

    pub(in crate::executor) fn attach_interactive_sessions(
        &mut self,
        sessions: InteractiveSessionFactory,
    ) {
        sessions.bind_inputs(self.execution_inputs.clone());
        self.interactive_sessions = Some(sessions);
    }

    pub(in crate::executor) fn chat_command_context(
        &self,
    ) -> crate::clients::tools::CommandContext {
        self.command_context(Some(self.env.clone()))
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
            command_streams: Some(crate::clients::tools::CommandStreams::new(
                crate::executor::tool_streams::ToolStreams::new(self.state.clone()),
            )),
            jobs: self.jobs.clone(),
            max_tool_output_bytes: self.runtime_config.limits.max_tool_output_bytes,
        }
    }
}

async fn is_finished(store: &dyn StateStore) -> Result<bool, StateError> {
    Ok(strict_checkpoint(store)
        .await?
        .get("finished")
        .and_then(Value::as_bool)
        == Some(true))
}

async fn stored_exit_code(store: &dyn StateStore) -> Result<Option<i64>, StateError> {
    Ok(checkpoint_exit_code(&strict_checkpoint(store).await?))
}

fn checkpoint_exit_code(checkpoint: &Map<String, Value>) -> Option<i64> {
    checkpoint.get("exit_code").and_then(Value::as_i64)
}

async fn exit_code(store: &dyn StateStore) -> Result<Option<i32>, StateError> {
    Ok(stored_exit_code(store)
        .await?
        .and_then(|code| i32::try_from(code).ok()))
}

async fn usage_ledger(
    store: Arc<dyn StateStore + Send + Sync>,
) -> Result<UsageLedger, AccountingError> {
    crate::executor::accounting::journal::NativeJournal::snapshot(store)
        .await
        .map(|journal| journal.into_ledger())
}

impl Gremlin {
    fn checkpoint_is_chat(checkpoint: &Map<String, Value>) -> bool {
        checkpoint.get("kind").and_then(Value::as_str) == Some("chat")
    }

    async fn is_chat_for_resume(&self) -> Result<bool, StateError> {
        let checkpoint = strict_checkpoint(self.state.as_ref()).await?;
        Ok(Self::checkpoint_is_chat(&checkpoint))
    }

    /// Read metadata without loading the definition or initializing the runtime.
    pub async fn status_view(&self) -> Result<GremlinStatus, StateError> {
        GremlinStatus::persisted(
            self.id.as_str(),
            &strict_checkpoint(self.state.as_ref()).await?,
            self.state.as_ref(),
        )
        .await
    }

    pub(in crate::executor) async fn observed_usage(&self) -> Result<RunUsage, StateError> {
        Ok(RunUsage::from_tree(
            &strict_checkpoint(self.state.as_ref()).await?,
        ))
    }

    /// Read native accounting without recovery, projection writes, or runtime initialization.
    /// Accounting errors retain typed request conflicts and underlying storage failures.
    pub async fn usage_ledger(&self) -> Result<UsageLedger, AccountingError> {
        usage_ledger(self.state.clone()).await
    }

    /// Parse the saved definition without initializing or advancing the runtime.
    pub async fn definition_snapshot(&self) -> Result<StaticDefinition, DefinitionSnapshotError> {
        snapshot::load(self.state.as_ref()).await
    }

    /// True once the checkpoint records `finished: true`. By the completion guarantee,
    /// the log is complete and `exit_code().await` is set when this returns true.
    /// Performs an uncached lookup on every call and returns lookup errors.
    pub async fn is_finished(&self) -> Result<bool, StateError> {
        is_finished(self.state.as_ref()).await
    }

    /// The run's recorded exit code, if any (the same field status/info read).
    pub async fn exit_code(&self) -> Result<Option<i32>, StateError> {
        exit_code(self.state.as_ref()).await
    }

    /// Successful recovery requires publication, not merely terminal fields.
    pub(in crate::executor) async fn has_published_success(&self) -> Result<bool, StateError> {
        let checkpoint = strict_checkpoint(self.state.as_ref()).await?;
        Ok(
            checkpoint.get("finished").and_then(Value::as_bool) == Some(true)
                && checkpoint_exit_code(&checkpoint) == Some(0),
        )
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
        gremlins_state::contracts::StateError,
    > {
        if let Some(collector) = self.accounting.get() {
            return Ok(collector.clone());
        }
        let log = self.ensure_run_log();
        let collector = crate::executor::accounting::AccountingCollector::start(
            self.id.as_str(),
            self.state.clone(),
            log,
            checkpoint_summary,
        );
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

    /// Admit relaunch on this retained backing.
    pub(in crate::executor) async fn admit_relaunch(&mut self) -> Result<(), RunError> {
        checkpoint_edit::edit_checkpoint(self.state.as_ref(), |tree| {
            tree.remove("finished");
            Ok::<_, StateError>(checkpoint_edit::Change::Write(()))
        })
        .await
        .map_err(RunError::State)
    }

    /// Reopen an inactive run. The caller holds its ID lock through preparation
    /// and publication or registration. Reconstruct a writable handle for executor operations
    /// such as cleanup and recovery, without loading the definition, building
    /// the client, or resolving the environment.
    ///
    /// Read-only callers use [`GremlinView::from`] instead.
    ///
    /// Opening validates the state directory but does not require a loadable
    /// definition snapshot. The definition is loaded later, by
    /// [`Gremlin::init_runtime`], where a missing or unloadable snapshot becomes
    /// a hard error.
    pub(in crate::executor) async fn open(id: &str) -> Result<Gremlin, RunError> {
        let (_, store, location, raw) = view::open_run_state(id).await?;
        let stage_inputs = raw.get("stage_inputs").cloned();
        Self::assemble_reopened(id, store, location, raw, stage_inputs)
    }

    /// Reopen a recorded child in this run's namespace under the child's ID lock.
    pub(in crate::executor) async fn open_child(&self, id: &str) -> Result<Gremlin, RunError> {
        Self::open_in(&self.location.0, id).await
    }

    async fn open_in(namespace: &gremlins_state::Namespace, id: &str) -> Result<Self, RunError> {
        let (store, key) = discovery::required_in(namespace, id).await?;
        let raw = strict_checkpoint(store.as_ref()).await?;
        let stage_inputs = raw.get("stage_inputs").cloned();
        Self::assemble_reopened(id, store, (namespace.clone(), key), raw, stage_inputs)
    }

    async fn related_store(&self, id: &str) -> Result<Box<dyn StateStore + Send + Sync>, RunError> {
        discovery::required_in(&self.location.0, id)
            .await
            .map(|(store, _)| store)
    }

    async fn materialize_scripts_in(
        state: &dyn StateStore,
        namespace: &gremlins_state::Namespace,
    ) -> Result<Arc<tempfile::TempDir>, RunError> {
        scripts::materialize_scripts_with(state, |id| async move {
            discovery::required_in(namespace, &id)
                .await
                .map(|(store, _)| store)
        })
        .await
    }

    async fn open_confirmed(id: &str) -> Result<Gremlin, RunError> {
        let requested = validate_gremlin_id(id).map_err(RunError::Message)?;
        let (store, location, raw) = discovery::confirmed_store(&requested).await?;
        let stage_inputs = raw.get("stage_inputs").cloned();
        let mut gremlin = Self::assemble_reopened(id, store, location, raw.clone(), stage_inputs)?;
        let attachment = snapshot::read(gremlin.state.as_ref())
            .await
            .map_err(RunError::from)
            .and_then(|bytes| gremlin.attach_clean_bytes(&bytes));
        if let Err(error) = attachment {
            log::warn!(
                "gremlin {requested}: could not load definition for clean commands: {error}"
            );
        }
        if !gremlin.clean_cmds().is_empty() {
            match gremlin.materialize_scripts().await {
                Ok(scripts) => gremlin.scripts = Some(scripts),
                Err(error) => {
                    log::warn!("gremlin {requested}: could not load cleanup scripts: {error}");
                    gremlin.definition = Box::new(StaticDefinition::stub());
                }
            }
        }
        Ok(gremlin)
    }

    fn assemble_reopened(
        id: &str,
        store: Box<dyn StateStore + Send + Sync>,
        location: (gremlins_state::Namespace, String),
        raw: Map<String, Value>,
        stage_inputs: Option<Value>,
    ) -> Result<Gremlin, RunError> {
        let gremlin_id = validate_gremlin_id(id).map_err(RunError::Message)?;
        let selected_store = Arc::<dyn StateStore + Send + Sync>::from(store);
        let project_root = status::project_root(&raw);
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
        let definition = Box::new(stub);

        let runtime_config = RuntimeConfig {
            base_process_env: std::env::vars().collect(),
            ..RuntimeConfig::default()
        };

        let scratchpad = scratchpad(&gremlin_id, false).map_err(|error| {
            RunError::Message(format!("failed to allocate scratchpad: {error}"))
        })?;
        Ok(Gremlin {
            scratchpad,
            id: gremlin_id,
            definition_path,
            definition,
            workdir,
            project_root,
            state: selected_store,
            invocation_cleanup: Default::default(),
            location,
            env: HashMap::new(),
            scripts: None,
            loop_iter: "1".to_string(),
            stage_inputs,
            runtime_config,
            cancel_token: None,
            jobs: None,
            turn_notice_receipts: Default::default(),
            interactive_sessions: None,
            is_daemon_run: false,
            execution_inputs: InputRegistry::default(),
            clean_cmds: Vec::new(),
            session_access: Default::default(),
            extra_sandbox_roots: Vec::new(),
            native_definition: None,
            accounting: Default::default(),
            run_log: None,
            resume_cursor: None,
        })
    }

    pub(crate) fn install_config(&mut self, config: Arc<config::Config>) {
        self.runtime_config.apply_settings(config);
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
    async fn attach_clean_cmds(&mut self) -> Result<(), RunError> {
        let bytes = self.read_snapshot().await?;
        self.attach_clean_bytes(&bytes)
    }

    fn attach_clean_bytes(&mut self, bytes: &[u8]) -> Result<(), RunError> {
        let definition = StaticDefinition::from_expanded_bytes(bytes)
            .map_err(|error| RunError::Message(error.to_string()))?;

        let clean_cmds = definition.clean_cmds().to_vec();
        if !clean_cmds.is_empty() {
            let display_path = self
                .definition_path
                .clone()
                .unwrap_or_else(|| self.path().to_path_buf());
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
    pub async fn framework_subs(
        &self,
        stage_name: &str,
    ) -> Result<HashMap<String, String>, StateError> {
        let mut subs = framework_subs(
            stage_name,
            &self.cwd().to_string_lossy(),
            self.default_model().map(ModelURI::model).unwrap_or(""),
        );
        subs.insert(
            "kind".to_string(),
            scalar_string(strict_checkpoint(self.state.as_ref()).await?.get("kind")),
        );
        Ok(subs)
    }
}

/// The worktree of `definition_path`'s project.
///
/// Walks up from the definition path looking for the nearest ancestor
/// `.gremlins` directory; the parent of that directory is the project root.
/// Falls back to the definition's own parent when no overlay is found.
fn project_root_for(definition_path: &Path) -> PathBuf {
    let mut current = definition_path.parent();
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
    definition_path
        .parent()
        .map(Path::to_path_buf)
        .unwrap_or_else(|| PathBuf::from("."))
}

/// Register each stage input that is not a bootstrap source as an artifact.
///
/// An empty value is skipped, matching the Python initializer this replaces: a
/// stage input the operator left blank is indistinguishable from one they never
/// supplied, and registering it would create an empty artifact that a later
/// `skip_if_exists` check would read as satisfied. Payload write failures are
/// logged; checkpoint read, validation and publication failures fail launch.
async fn register_stage_inputs(
    state: &dyn StateStore,
    bootstrap: &Bootstrap,
    stage_inputs: &HashMap<String, String>,
) -> Result<(), RunError> {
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
        if ArtifactReader::new(state)
            .contains(&uri_str)
            .await
            .map_err(|error| RunError::Message(error.to_string()))?
        {
            continue;
        }
        match Uri::parse(&uri_str) {
            Ok(uri) => {
                binding_edits::publish_stage_input(state, &uri, value.as_bytes())
                    .await
                    .map_err(|error| RunError::Message(error.to_string()))?;
            }
            Err(error) => log::warn!("launch: invalid stage input URI {uri_str:?}: {error}"),
        }
    }
    Ok(())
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
    fn workspace_path(gremlin: &Gremlin) -> PathBuf {
        gremlin.workdir().expect("a workspace").to_path_buf()
    }

    use super::*;
    use crate::executor::supervisor::run_registry::RunRegistry;
    use crate::executor::test_harness::GremlinBuilder;

    use crate::test_support::{EnvGuard, GitSandbox, Sandbox};

    // Sandbox guards may span awaits: these tests use current-thread runtimes.

    #[tokio::test]
    async fn run_log_close_failure_publishes_failure_in_both_modes() {
        use crate::events::{CorrId, EventKind};

        for registered in [true, false] {
            let (_sandbox, mut gremlin) = GremlinBuilder::new([]).random_id().build().await;
            let id = gremlin.id().clone();
            gremlin.install_registered_run_log();
            let _fault = obstruct(
                id.as_str(),
                gremlins_state::StoredObject::Blob(crate::executor::run_log::RUN_LOG),
            )
            .await;
            crate::events::emit_corr_event(
                &CorrId::new().with_run(id.as_str()),
                EventKind::info("pending display record"),
            );
            if registered {
                let (sessions, _handle) = InteractiveSessionFactory::new();
                gremlin.interactive_sessions = Some(sessions);
                let finish = gremlin.transfer_registered_completion().finish(0).await;
                assert_eq!(finish.publication.unwrap(), 1);
            } else {
                let result = gremlin.finish(Ok(RunCompletion::Exit(0)), 0, Ok(())).await;
                assert!(result.into_outcome().is_err());
            }
            let status = GremlinView::from(id.as_str()).await.unwrap().status_view();
            assert_eq!(status.status, "stopped", "registered={registered}");
            assert_eq!(
                status.common_json()["exit_code"],
                1,
                "registered={registered}"
            );
            let error = status.bail_info.unwrap();
            assert!(
                error["detail"]
                    .as_str()
                    .unwrap()
                    .contains("run log close failed"),
                "registered={registered}: {error:?}"
            );
        }
    }

    #[tokio::test]
    async fn repeating_sequence_cancels_during_interval() {
        use crate::builders::SequenceBuilder;
        use crate::events::EventKind;
        use crate::executor::test_harness::exec;
        use crate::test_support::Subscription;

        let stage = SequenceBuilder::new("poll")
            .max_iterations(2)
            .interval(60.0)
            .stage(exec("tick", "true"))
            .build()
            .unwrap();
        let (_sandbox, mut gremlin) = GremlinBuilder::new([stage])
            .land(None)
            .random_id()
            .build()
            .await;
        let cancel = CancelToken::new();
        gremlin.cancel_token = Some(cancel.clone());
        let mut events = Subscription::for_run(&gremlin);
        let cancellation = async {
            events
                .until("first iteration finished", |kind| {
                    matches!(kind, EventKind::StageBoundary { active: false, .. })
                })
                .await;
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
            cancel.cancel();
        };
        let run = async {
            tokio::time::timeout(std::time::Duration::from_secs(2), gremlin.run(None))
                .await
                .expect("cancellation must interrupt the 60-second interval")
                .into_outcome()
        };
        let (outcome, ()) = tokio::join!(run, cancellation);
        assert!(matches!(outcome, Err(RunError::Cancelled)));
    }

    #[tokio::test]
    async fn open_log_and_finished_read_the_store() {
        let sandbox = Sandbox::new();
        let mut gremlin = super::test_harness::log_reader(&sandbox).await;
        let view = GremlinView::from("gr-log-reader").await.unwrap();
        assert_eq!(view.id().as_str(), "gr-log-reader");
        assert!(view.open_log().await.unwrap().is_none());
        let mut writer = gremlin
            .state
            .as_ref()
            .append_stream(crate::executor::run_log::RUN_LOG)
            .await
            .unwrap();
        writer.write(b"first\nsecond\n").await.unwrap();
        writer.flush().await.unwrap();
        let reader = view.open_log().await.unwrap().unwrap();
        let chunk = reader.chunk(0..u64::MAX).await.unwrap();
        assert_eq!(String::from_utf8(chunk.bytes).unwrap(), "first\nsecond\n");
        assert_eq!(chunk.len, 13);
        writer.write(b"third\n").await.unwrap();
        writer.close().await.unwrap();
        let chunk = reader.chunk(13..u64::MAX).await.unwrap();
        assert_eq!(String::from_utf8(chunk.bytes).unwrap(), "third\n");
        assert_eq!(chunk.len, 19);

        assert!(!view.is_finished().await.unwrap());
        assert_eq!(view.exit_code().await.unwrap(), None);
        Gremlin::publish_terminal_state(gremlin.id().as_str(), gremlin.state.as_ref(), 17)
            .await
            .unwrap();
        assert!(view.is_finished().await.unwrap());
        assert_eq!(view.exit_code().await.unwrap(), Some(17));
        let finished = strict_checkpoint(gremlin.state.as_ref()).await.unwrap();
        assert_eq!(finished["finished"], true);
        assert_eq!(
            gremlin.state.read_checkpoint_summary().await.unwrap()["finished"],
            true
        );
        let error =
            Gremlin::publish_terminal_state(gremlin.id().as_str(), gremlin.state.as_ref(), 0)
                .await
                .unwrap_err();
        assert_eq!(
            error.to_string(),
            format!(
                "terminal publication preflight: run {} already has a finished marker",
                gremlin.id()
            )
        );
        assert_eq!(
            strict_checkpoint(gremlin.state.as_ref()).await.unwrap(),
            finished
        );
        gremlin.admit_relaunch().await.unwrap();
        assert!(!strict_checkpoint(gremlin.state.as_ref())
            .await
            .unwrap()
            .contains_key("finished"));
        assert!(
            !view.is_finished().await.unwrap(),
            "finished checks must not be cached"
        );
    }

    #[tokio::test]
    async fn run_decisions_fail_on_an_unreadable_checkpoint() {
        for operation in ["conversation", "runtime"] {
            let _sandbox = Sandbox::new();
            let id = "gr-invalid-state";
            let mut checkpoint = serde_json::json!({"id": id, "status": "done"});
            if operation == "conversation" {
                checkpoint["kind"] = serde_json::json!("chat");
            }
            let store = persistent_fixture(id, checkpoint.as_object().unwrap()).await;
            if operation == "runtime" {
                snapshot::save(store.as_ref(), HERMETIC_DEFINITION.as_bytes())
                    .await
                    .unwrap();
            }
            let mut reopened = Gremlin::open(id).await.unwrap();
            if operation == "runtime" {
                reopened.init_runtime(None).await.unwrap();
            }
            let _obstruction = obstruct(id, gremlins_state::StoredObject::Checkpoint).await;
            assert!(matches!(
                store.read_checkpoint().await,
                Err(StateError::Io(_))
            ));
            match operation {
                "conversation" => assert!(matches!(
                    reopened.begin_agent_conversation("chat-turn-1").await,
                    Err(RunError::State(StateError::Io(_)))
                )),
                "runtime" => assert!(matches!(
                    reopened.init_runtime(None).await,
                    Err(RunError::State(StateError::Io(_)))
                )),
                _ => unreachable!(),
            }
        }
    }

    #[tokio::test]
    async fn views_surface_checkpoint_decode_errors() {
        let _sandbox = Sandbox::new();
        use crate::executor::store_fixtures::InvalidStateCase::{Array, BrokenJson};

        for case in [BrokenJson, Array] {
            let _fixture = crate::executor::store_fixtures::invalid_state_fixture(case);
            assert!(matches!(
                GremlinView::persisted("gr-invalid-state").await,
                Err(RunError::State(StateError::Json(_)))
            ));
            assert!(matches!(
                GremlinView::from("gr-invalid-state").await,
                Err(RunError::State(StateError::Json(_)))
            ));
        }
    }

    #[tokio::test]
    async fn view_from_ignores_unidentified_checkpoints() {
        let _sandbox = Sandbox::new();
        let _fixture = crate::executor::store_fixtures::invalid_state_fixture(
            crate::executor::store_fixtures::InvalidStateCase::EmptyObject,
        );
        assert!(GremlinView::persisted("gr-invalid-state")
            .await
            .unwrap()
            .is_none());
        assert!(matches!(
            GremlinView::from("gr-invalid-state").await,
            Err(RunError::NotFound(_))
        ));
    }

    // --- id validation ---

    #[test]
    fn gremlin_id_cases() {
        let cases: [(&str, &[&str], bool); 3] = [
            (
                "accepts_safe_ids",
                &["abc", "a-b_c9", "A1", "a.b", "_", "a-0001"],
                true,
            ),
            (
                "rejects_traversal_and_junk",
                &[
                    "", ".", "..", "a..b", "a/b", "a\\b", "a b", ".a", "a.", "a=b", "é", "a\nb",
                    "P:C",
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
        ];
        for (name, ids, accepted) in cases {
            for &id in ids {
                if accepted {
                    validate_gremlin_id(id).unwrap_or_else(|e| panic!("{name}: {id:?}: {e}"));
                } else {
                    let error = validate_gremlin_id(id).expect_err(&format!("{name}: {id:?}"));
                    assert_eq!(
                        error,
                        format!("gremlin_id contains illegal characters: {id:?}: invalid gremlin id {id:?}"),
                        "{name}: {id:?}"
                    );
                }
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
            let gremlin = init_git_gremlin(&fixture, $ephemeral).await;
            (fixture, gremlin)
        }};
    }

    fn load_definition(fx: &GitSandbox) -> StaticDefinition {
        StaticDefinition::from_source_file(fx.definition_path(), None, &config::Config::default())
            .unwrap()
    }

    async fn init_definition(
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
            "test",
        )
        .await
    }

    async fn init_git_gremlin(fx: &GitSandbox, ephemeral: bool) -> Gremlin {
        init_definition(fx, "gr-test", &load_definition(fx), ephemeral)
            .await
            .unwrap()
    }

    async fn fork_child(parent: &Gremlin, child_id: &str, definition: StaticDefinition) -> Gremlin {
        fork_grouped_child(parent, child_id, "", "", "", definition).await
    }

    async fn fork_grouped_child(
        parent: &Gremlin,
        child_id: &str,
        parent_id: &str,
        group: &str,
        key: &str,
        definition: StaticDefinition,
    ) -> Gremlin {
        parent
            .fork_with_context(child_id, parent_id, group, key, None, Box::new(definition))
            .await
            .unwrap()
    }

    async fn definition_snapshot(gremlin: &Gremlin) -> Value {
        serde_json::from_slice(&snapshot::read(gremlin.state.as_ref()).await.unwrap()).unwrap()
    }

    async fn first_child_checkpoint(_root: &Path, child_id: &str) -> Value {
        let store = discovery::required(child_id)
            .await
            .unwrap_or_else(|e| panic!("{child_id}: {e}"));
        Value::Object(
            store
                .read_checkpoint()
                .await
                .unwrap()
                .decode_object()
                .unwrap(),
        )
    }

    #[tokio::test]
    async fn create_creates_state_and_workspace() {
        let (_fx, mut gremlin) = git_fixture!(false);

        let workdir = workspace_path(&gremlin);
        assert!(workdir.is_dir(), "{workdir:?}");

        assert!(
            gremlins_state::checkpoint_entry_present(gremlin.state.as_ref())
                .await
                .unwrap()
        );
        let raw = gremlin
            .state
            .as_ref()
            .read_checkpoint()
            .await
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
        assert!(gremlin.is_stub());
        assert!(gremlin.env.is_empty());

        // The workspace is on record, and the returned handle agrees with
        // what was persisted.
        assert_eq!(raw["workdir"].as_str().unwrap(), workdir.to_string_lossy());

        // Lazy init is what fills in the runtime fields.
        gremlin.init_runtime(None).await.unwrap();
        assert_eq!(gremlin.name(), "demo");
        assert_eq!(gremlin.env["GREMLINS_GREMLIN_ID"], gremlin.id().as_str());
        assert!(gremlin
            .status_view()
            .await
            .unwrap()
            .artifact_dir()
            .display()
            .to_string()
            .ends_with("artifacts"));
        let raw = gremlin
            .state
            .as_ref()
            .read_checkpoint()
            .await
            .unwrap()
            .decode_object()
            .unwrap();
        assert_eq!(raw["model"], "model://openai/true");

        // Idempotent: a second call is a no-op, not a re-parse.
        let path_before = gremlin.path().to_path_buf();
        gremlin.init_runtime(None).await.unwrap();
        assert_eq!(gremlin.path(), path_before);
    }

    #[tokio::test]
    async fn create_then_reopen_roundtrips() {
        let (_fx, mut launched) = git_fixture!(false);
        let id = launched.id().to_string();
        let scratchpad = launched.scratchpad.path().to_path_buf();
        let state_display = launched
            .status_view()
            .await
            .unwrap()
            .state_dir
            .display()
            .to_string();
        let project_root = launched.project_root.clone();
        let workdir = workspace_path(&launched);
        let definition_path = launched.definition_path.clone();
        launched.init_runtime(None).await.unwrap();
        let definition_name = launched.name().to_string();
        drop(launched);

        let mut opened = Gremlin::open(&id).await.unwrap();
        assert_eq!(opened.id().as_str(), id);
        assert_eq!(opened.scratchpad.path(), scratchpad);
        assert_eq!(
            opened
                .status_view()
                .await
                .unwrap()
                .state_dir
                .display()
                .to_string(),
            state_display
        );
        assert_eq!(opened.project_root, project_root);
        assert_eq!(workspace_path(&opened), workdir);
        assert_eq!(opened.definition_path, definition_path);

        opened.init_runtime(None).await.unwrap();
        assert_eq!(opened.name(), definition_name);
        assert_eq!(opened.env["GREMLINS_GREMLIN_ID"], id);
    }

    #[tokio::test]
    async fn removal_purges_without_running() {
        const CHILD: &str = "GREMLINS_PURGE_WARNINGS_CHILD";
        if std::env::var_os(CHILD).is_none() {
            let output = std::process::Command::new(std::env::current_exe().unwrap())
                .args([
                    "--exact",
                    "executor::gremlin::tests::removal_purges_without_running",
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
                    && record.target().starts_with("gremlins::executor::gremlin")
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
        let created = init_definition(&fx, "gr-purge1234", &load_definition(&fx), false)
            .await
            .unwrap();
        let id = created.id().to_string();
        let workdir = workspace_path(&created);
        let scratchpad = created.ensure_scratchpad().unwrap();
        let attempt = super::Attempt::select(&id).await;
        attempt.assert_worker_backing(created.state.as_ref()).await;
        let checkpoint = attempt.record_bytes().await;
        let repeated_requested = format!(
            r#"{{"id":"foreign",{}"#,
            String::from_utf8(checkpoint.clone())
                .unwrap()
                .trim_start_matches('{')
        );
        let confirmed = [2, 3]
            .map(|number| crate::executor::store_fixtures::seed_attempt(&id, number, &checkpoint));
        let ambiguous: [(u32, &[u8]); 4] = [
            (4, b"{malformed"),
            (5, b"{}"),
            (6, br#"{"id":"another-run"}"#),
            (7, repeated_requested.as_bytes()),
        ];
        let mut retained = Vec::new();
        for (number, bytes) in ambiguous {
            let key = crate::executor::store_fixtures::seed_attempt(&id, number, bytes);
            let blobs = open_attempt(&key).await.list_blobs("").await.unwrap();
            retained.push((key, blobs));
        }
        let decoy = format!("{id}-prefix");
        let decoy_key = crate::executor::store_fixtures::seed_attempt(&decoy, 1, &checkpoint);
        assert!(created.is_stub());
        drop(created);

        // Purge the inactive run without initializing a worker.
        let (shutdown_tx, _shutdown_rx) = tokio::sync::watch::channel(false);
        let registry = Arc::new(RunRegistry::new(shutdown_tx));
        registry.remove_run(&id, true).await.unwrap();

        assert!(GremlinView::from(&id).await.is_err());
        attempt.assert_removed().await;
        let namespace = namespace();
        let remaining = discovery::attempt_keys(&namespace, &id).await.unwrap();
        assert!(confirmed.iter().all(|key| !remaining.contains(key)));
        for (key, blobs) in retained {
            assert!(remaining.contains(&key), "ambiguous attempt {key} removed");
            assert_eq!(
                open_attempt(&key).await.list_blobs("").await.unwrap(),
                blobs
            );
        }
        assert_eq!(
            discovery::attempt_keys(&namespace, &decoy).await.unwrap(),
            [decoy_key]
        );
        assert!(WARNINGS.0.load(std::sync::atomic::Ordering::Relaxed) > 0);
        assert!(!workdir.exists(), "workspace should be gone");
        assert!(!scratchpad.exists(), "scratchpad should be gone");
    }

    #[tokio::test]
    #[allow(clippy::await_holding_lock)]
    async fn reopen_then_run_triggers_lazy_init() {
        let (fx, launched) = git_fixture!(false);
        let id = launched.id().to_string();
        super::Attempt::select(&id)
            .await
            .assert_worker_backing(launched.state.as_ref())
            .await;
        // The snapshot, not the source file, defines the run.
        std::fs::write(fx.definition_path(), "invalid source").unwrap();
        drop(launched);

        let handle = Gremlin::open(&id).await.unwrap();
        assert!(handle.is_stub());

        // Run consumes the lazy worker; inspect its retained snapshot privately.
        let result = handle.run(None).await;
        assert!(matches!(result.outcome(), Ok(0)));
        let definition = snapshot::load(result.store.as_ref()).await.unwrap();
        assert_eq!(definition.name(), "demo");
    }

    #[tokio::test]
    async fn child_removal_keeps_cleanup_without_parent_land_actions() {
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
        let parent = init_definition(&fx, "gr-clean-parent", &definition, false)
            .await
            .unwrap();
        let branch = definition.clone_with_stages(Vec::new());
        assert!(branch.land.is_none());
        let (shutdown_tx, _shutdown_rx) = tokio::sync::watch::channel(false);
        let registry = Arc::new(RunRegistry::new(shutdown_tx));
        let child = fork_grouped_child(
            &parent,
            "gr-clean-child",
            parent.id().as_str(),
            "",
            "",
            branch,
        )
        .await;
        let snapshot = definition_snapshot(&child).await;
        assert!(snapshot["land"].get("land_cmds").is_none());
        assert_eq!(snapshot["land"]["clean_cmds"].as_array().unwrap().len(), 1);
        let id = child.id().to_string();
        drop(child);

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
        let checkpoint = store.read_checkpoint().await.unwrap();
        let mut candidate = checkpoint.decode_object().unwrap();
        candidate.insert("finished".into(), true.into());
        candidate.insert("closed".into(), true.into());
        candidate.remove("definition_args");
        candidate.insert("metadata".into(), Value::Null);
        candidate.insert(
            ACTIVE_INVOCATIONS.into(),
            serde_json::json!({"running": {"stage": "build", "stage_type": "agent"}}),
        );
        assert_eq!(
            store
                .replace_checkpoint(
                    checkpoint.version().clone(),
                    serde_json::to_vec(&candidate).unwrap(),
                    &crate::executor::gremlin::checkpoint_summary(&candidate)
                )
                .await
                .unwrap(),
            CheckpointWrite::Applied,
        );

        let parent_note = Uri::parse("artifact://note.txt").unwrap();
        publish_bytes(parent.state.as_ref(), &parent_note, b"hello")
            .await
            .unwrap();

        let child_provider: Box<dyn GremlinDefinition> = Box::new(load_definition(&fx));
        let child = parent
            .fork_with_context("gr-child", "", "", "", None, child_provider)
            .await
            .unwrap();
        let checkpoint = strict_checkpoint(child.state.as_ref()).await.unwrap();
        assert_eq!(checkpoint["project"], "test");
        assert!(!checkpoint.contains_key("finished"));
        assert!(!checkpoint.contains_key("closed"));
        assert_ne!(child.scratchpad.path(), parent.scratchpad.path());
        assert!(child
            .state
            .exists(snapshot::DEFINITION)
            .await
            .expect("look up editable definition mirror entry"));

        let child_artifact_display = child
            .status_view()
            .await
            .unwrap()
            .artifact_dir()
            .display()
            .to_string();
        assert_ne!(
            child_artifact_display,
            parent
                .status_view()
                .await
                .unwrap()
                .artifact_dir()
                .display()
                .to_string()
        );
        assert!(child_artifact_display.ends_with("artifacts"));
        child
            .assert_artifact_text("artifact://note.txt", "hello")
            .await;

        let raw = history::materialize(child.state.as_ref()).await.unwrap();
        assert_eq!(raw.get("definition_args"), Some(&serde_json::json!([])));
        assert_eq!(raw.get("metadata"), Some(&Value::Null));
        assert_eq!(raw["id"], "gr-child");
        assert_eq!(raw["status"], "running");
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
    async fn fork_retry_preserves_child_closure() {
        let (fx, parent) = git_fixture!(false);
        let child = fork_child(&parent, "gr-child", load_definition(&fx)).await;
        child.clean(false).await;

        let replacement = fork_child(&parent, "gr-child", load_definition(&fx)).await;
        let checkpoint = strict_checkpoint(replacement.state.as_ref()).await.unwrap();
        assert_eq!(checkpoint["closed"], true);
        assert!(!checkpoint.contains_key("finished"));
        assert_eq!(
            replacement.state.read_checkpoint_summary().await.unwrap()["closed"],
            true
        );
    }

    #[tokio::test]
    async fn fork_keeps_parent_id_unless_one_is_given() {
        let (fx, parent) = git_fixture!(false);

        // Mirrors the reference implementation: an empty argument falls
        // back to whatever the parent state carries (usually the parent's
        // own parent, or nothing at all), never to the parent's own id.
        let _child_a = fork_child(&parent, "gr-a", load_definition(&fx)).await;
        let _child_b = fork_grouped_child(
            &parent,
            "gr-b",
            "gr-root",
            "group",
            "key",
            load_definition(&fx),
        )
        .await;

        for (child_id, expected) in [("gr-a", ""), ("gr-b", "gr-root")] {
            let raw = first_child_checkpoint(&fx.join(""), child_id).await;
            assert_eq!(raw["parent_id"], expected, "{child_id}");
        }

        let grouped = first_child_checkpoint(&fx.join(""), "gr-b").await;
        assert_eq!(grouped["group_name"], "group");
        assert_eq!(grouped["child_key"], "key");
    }

    // --- cleanup ---

    struct CleanupFixture {
        _sandbox: Sandbox,
        state: Box<dyn StateStore + Send + Sync>,
        workdir: PathBuf,
        gremlin: Gremlin,
    }

    impl CleanupFixture {
        async fn new(id: &str, workspace: Option<&str>) -> Self {
            let sandbox = Sandbox::new();
            let initial = serde_json::json!({"id": id});
            let state = namespace()
                .create(
                    &format!("{id}-0001"),
                    initial.as_object().unwrap(),
                    &checkpoint_summary(initial.as_object().unwrap()),
                )
                .await
                .unwrap();
            let workdir = sandbox.path().join(workspace.unwrap_or("unused"));
            if workspace.is_some() {
                std::fs::create_dir_all(&workdir).unwrap();
            }
            let gremlin = GremlinBuilder::new([]).stub().id(id).cleanup(
                discovery::required_location(id).await.unwrap(),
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

    async fn state_exists(state: &dyn StateStore) -> bool {
        state.read_checkpoint().await.is_ok()
    }

    #[tokio::test]
    async fn clean_true_removes_everything() {
        let fx = CleanupFixture::new("gr-clean", Some("workspace")).await;
        std::fs::write(fx.workdir.join("file"), "data").unwrap();
        fx.gremlin.clean(true).await;

        assert!(
            !state_exists(fx.state.as_ref()).await,
            "state dir should be gone"
        );
        assert!(!fx.workdir.exists(), "workspace should be gone");
    }

    #[tokio::test]
    async fn clean_false_leaves_state_dir_with_closed_marker() {
        let fx = CleanupFixture::new("gr-clean-keep", Some("workspace-keep")).await;
        fx.gremlin.clean(false).await;

        assert!(!fx.workdir.exists(), "workspace should be gone");
        assert!(state_exists(fx.state.as_ref()).await, "state should remain");
        assert_eq!(
            strict_checkpoint(fx.state.as_ref()).await.unwrap()["closed"],
            true
        );
        assert!(!list_runs(None)
            .await
            .unwrap()
            .iter()
            .any(|entry| entry.id() == "gr-clean-keep"));
    }

    #[tokio::test]
    async fn clean_succeeds_without_a_workspace() {
        let fx = CleanupFixture::new("gr-clean-nowt", None).await;
        fx.gremlin.clean(true).await;
        assert!(!state_exists(fx.state.as_ref()).await);
    }

    // --- hermetic snapshot resume ---

    /// A minimal self-contained definition JSON that an executor test can write
    /// directly into a state directory.
    const HERMETIC_DEFINITION: &str = r#"{"name": "definition", "default_model": "openai/true", "stages": [{"name": "run", "type": "exec", "options": {"cmds": ["echo hello"]}}]}"#;

    struct ResumeFixture {
        sandbox: Sandbox,
        id: String,
        state: super::test_harness::ResumeFixture,
        project_root: PathBuf,
        workdir: PathBuf,
    }

    impl ResumeFixture {
        async fn new(id: &str) -> Self {
            let sandbox = Sandbox::new();
            let state = super::test_harness::ResumeFixture::new(&sandbox, id).await;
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

        async fn write_state(&self, source: impl serde::Serialize, finished: bool) {
            let state = serde_json::json!({
                "id": self.id, "kind": "demo", "project_root": self.project_root,
                "definition_path": source, "workdir": self.workdir,
                "status": if finished { "finished" } else { "running" }, "pid": null,
                "exit_code": if finished { Some(0) } else { None }, "model": "", "attempt": "0001",
            });
            self.state
                .overwrite_checkpoint(serde_json::to_string_pretty(&state).unwrap().as_bytes())
                .await
                .unwrap();
        }
    }

    // --- clean_cmds execution ---

    #[tokio::test]
    #[allow(clippy::await_holding_lock)]
    async fn reopen_attach_clean_cmds_snapshot_cases() {
        let cases = [
            (
                "loads_snapshot_without_source_definition",
                "gr-attach-clean",
                None,
            ),
            (
                "missing_snapshot_reports_error_and_clean_continues",
                "gr-attach-missing",
                Some("failed to read definition snapshot"),
            ),
            (
                "malformed_snapshot_reports_error_and_clean_continues",
                "gr-attach-malformed",
                Some("JSON parse error in definition JSON"),
            ),
        ];

        for (name, id, expected_error) in cases {
            let fx = ResumeFixture::new(id).await;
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
                None => state
                    .write_definition(definition_json.as_bytes())
                    .await
                    .unwrap(),
                Some("failed to read definition snapshot") => {}
                Some(_) => state.write_definition(b"\xff\xfe").await.unwrap(),
            }

            let recorded_source = if expected_error.is_none() {
                source_definition.as_path()
            } else {
                Path::new("")
            };
            fx.write_state(recorded_source, true).await;

            let mut gremlin = Gremlin::open(&fx.id).await.unwrap();
            assert!(
                gremlin.is_stub(),
                "{name}: initial definition should be a stub"
            );
            assert!(
                !source_definition.exists(),
                "{name}: source definition should be absent"
            );

            if let Some(expected_error) = expected_error {
                let error = gremlin.attach_clean_cmds().await.expect_err(name);
                assert!(
                    error.to_string().contains(expected_error),
                    "{name}: error should name {expected_error}: {error}"
                );
                assert!(
                    gremlin.is_stub(),
                    "{name}: failed attach should keep the stub"
                );
            } else {
                gremlin.attach_clean_cmds().await.expect(name);
                assert_eq!(gremlin.clean_cmds().len(), 1, "{name}");
                assert_eq!(
                    gremlin.path(),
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
                (state.exists().await, "state teardown must continue"),
                (workdir.exists(), "workspace teardown must continue"),
            ] {
                assert!(!exists, "{name}: {label}");
            }
        }
    }

    #[tokio::test]
    async fn ephemeral_init_uses_temp_dirs() {
        let (_fx, gremlin) = git_fixture!(true);

        // State and workspace are temp-backed.
        assert!(
            gremlins_state::checkpoint_entry_present(gremlin.state.as_ref())
                .await
                .unwrap(),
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
        assert!(GremlinView::from(gremlin.id().as_str()).await.is_err());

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
        let ExecutorStage::Sequence(seq) = gremlin.next_stage().await.unwrap() else {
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
        let err = init_definition(&fx, "gr-native", &definition, false)
            .await
            .err()
            .expect("persistent launch must fail")
            .to_string();
        assert!(err.contains("inner") && err.contains("ephemeral"), "{err}");
    }

    #[tokio::test]
    async fn native_check_survives_ephemeral_init_runtime_and_plain_definition_round_trips() {
        let fx = git_fixture!();
        let mut gremlin = init_definition(&fx, "gr-native-ok", &nested_definition(true), true)
            .await
            .unwrap();
        assert!(!gremlin
            .state
            .exists(snapshot::DEFINITION)
            .await
            .expect("look up editable definition mirror entry"));
        gremlin.init_runtime(None).await.unwrap();
        native_check(&mut gremlin).await;
    }

    #[tokio::test]
    async fn ephemeral_fork_executes_native_check() {
        use crate::builders::{DoneContext, DoneVerdict};

        let fx = git_fixture!();
        let mut parent = init_definition(&fx, "gr-native-parent", &nested_definition(true), true)
            .await
            .unwrap();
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
        assert!(!child
            .state
            .exists(snapshot::DEFINITION)
            .await
            .expect("look up editable definition mirror entry"));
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
    async fn ephemeral_fork_keeps_temporary_workspaces() {
        let (fx, parent) = git_fixture!(true);

        let child = fork_child(&parent, "gr-child", load_definition(&fx)).await;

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
}
