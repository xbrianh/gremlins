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

#[cfg(test)]
mod artifact_contract_tests;
mod artifact_reads;
pub(in crate::executor) use artifact_reads::optional_content;
#[cfg(not(test))]
pub(in crate::executor) use artifact_reads::ArtifactReader;
#[cfg(test)]
pub(crate) use artifact_reads::ArtifactReader;
mod binding_edits;
#[cfg(test)]
use binding_edits::prepare_binding_namespace;
#[cfg(not(test))]
pub(in crate::executor) use binding_edits::publish_bytes;
#[cfg(test)]
pub(crate) use binding_edits::publish_bytes;
#[cfg(test)]
use binding_edits::publish_file;
#[cfg(not(test))]
use binding_edits::{prepare_binding_namespace, publish_file};
mod bootstrap_outputs;
mod checkpoint_edit;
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
pub(in crate::executor) use parallel_run_fixtures::{
    assert_saved_child_index, assert_saved_loop, assert_terminal_cursor, inner_done_published,
    outer_done_published, stopped_parallel_frame, write_invalid_checkpoint_json,
};
#[cfg(test)]
mod attempt_fixtures;
#[cfg(test)]
pub(in crate::executor) use attempt_fixtures::Attempt;

/// Obstruct `object` of the attempt Gremlin would open for `id`, until the guard drops.
#[cfg(test)]
pub(in crate::executor) fn obstruct(id: &str, object: state::StoredObject) -> state::Obstruction {
    state::obstruct(id, discovery::fixture_attempt(id).as_deref(), object)
}

/// Fail checkpoint writes of the attempt Gremlin would open for `id`, until the guard drops.
#[cfg(test)]
pub(in crate::executor) fn block_checkpoint_writes(id: &str) -> impl Drop {
    state::block_checkpoint_writes(id, discovery::fixture_attempt(id).as_deref())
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
pub(in crate::executor) use invocations::InvocationRegistration;
mod fork;
mod land;
mod launch;
pub(in crate::executor) use launch::{PreparedPipeline, ReadyPipeline};
mod orphan_stop;
pub(in crate::executor) use orphan_stop::PersistedStop;
mod progress;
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
#[cfg(test)]
mod required_store_tests;
mod runtime;
mod scratchpad;
#[cfg(test)]
#[path = "script_tests.rs"]
mod script_tests;
mod scripts;
mod stage_errors;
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
pub use status::{list_runs, ActiveInvocation, GremlinStatus, RunListing};
pub use view::GremlinView;
pub(in crate::executor) use workspace::{ChildResult, TerminalCursorObservation};

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use serde_json::{Map, Value};

use crate::artifacts::uri::Uri;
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
use crate::executor::state;
use crate::executor::state::contracts::{
    ArtifactRead, CheckpointSnapshot, CheckpointWrite, MarkerSlot, StateError, StateStore,
};
use crate::executor::str_field;
use crate::executor::RunError;
use crate::model_uri::ModelURI;
use crate::schemas::bootstrap::Bootstrap;

fn strict_checkpoint(store: &dyn StateStore) -> Result<Map<String, Value>, StateError> {
    store.read_checkpoint()?.decode_object()
}

/// Read for status display, returning an empty map when the checkpoint can't be read.
fn status_checkpoint(store: &dyn StateStore) -> Map<String, Value> {
    strict_checkpoint(store).unwrap_or_default()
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

fn discard_failed_initial_checkpoint(
    id: &GremlinId,
    store: &dyn StateStore,
    initial: &Map<String, Value>,
) {
    let mut matches = Vec::new();
    for candidate in store.deletion_candidates() {
        let candidate = match candidate {
            Ok(candidate) => candidate,
            Err(error) => {
                log::warn!("gremlin {id}: could not observe failed creation: {error}");
                continue;
            }
        };
        match confirmed_checkpoint(id, candidate.checkpoint()) {
            Ok(object) if &object == initial => matches.push(candidate),
            Ok(_) => {}
            Err(error) => log::warn!("gremlin {id}: retained unconfirmed creation: {error}"),
        }
    }
    if matches.len() == 1 {
        if let Err(error) = matches.pop().unwrap().remove() {
            log::warn!("gremlin {id}: could not remove failed creation: {error}");
        }
    } else if matches.len() > 1 {
        log::warn!("gremlin {id}: retained ambiguous failed creation");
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
                let store = candidate.into_store();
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

fn scalar_string(value: Option<&Value>) -> String {
    match value {
        Some(Value::String(value)) => value.clone(),
        _ => String::new(),
    }
}

fn recorded_parent_id(store: &dyn StateStore) -> Result<String, StateError> {
    Ok(scalar_string(strict_checkpoint(store)?.get("parent_id")))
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
    background_commands: Option<crate::clients::tools::BackgroundCommands>,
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
    use crate::executor::state::contracts::ArtifactRead;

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
fn materialized_equality(baseline: Map<String, Value>) -> impl Fn(&Gremlin) + 'static {
    move |worker| {
        assert_eq!(
            history::materialize(worker.state.as_ref()).unwrap(),
            baseline
        )
    }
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
            .await
            .unwrap();
        assertion(&messages, context.as_ref(), &retained);
    }

    pub(in crate::executor) fn assert_materialized_unchanged(&self) -> impl Fn(&Self) + 'static {
        materialized_equality(history::materialize(self.state.as_ref()).unwrap())
    }

    pub(in crate::executor) fn assert_materialized_recovery_unchanged(
        &self,
    ) -> impl Fn(&Self) + 'static {
        let mut baseline = history::materialize(self.state.as_ref()).unwrap();
        baseline.remove("progress_history");
        move |worker| {
            let mut recovered = history::materialize(worker.state.as_ref()).unwrap();
            recovered.remove("progress_history");
            assert_eq!(recovered, baseline);
        }
    }

    pub(in crate::executor) async fn assert_artifact_registered(&self, key: &str, expected: bool) {
        assert_eq!(
            super::state::contracts::ArtifactRead::contains(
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
    pub(in crate::executor) publication: Result<i32, StateError>,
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
        match (accounting, close) {
            (Err(accounting), Err(close)) => {
                Err(accounting.with_finalization(RunError::from(close)))
            }
            (Err(error), Ok(())) => Err(error),
            (Ok(()), close) => close.map_err(RunError::from),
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
    background_commands: Option<crate::clients::tools::BackgroundCommands>,
}

fn recorded_model_label(store: &dyn StateStore) -> Result<Option<String>, StateError> {
    let model = scalar_string(strict_checkpoint(store)?.get("model"));
    Ok((!model.is_empty()).then_some(model))
}

impl Gremlin {
    /// Borrow this worker's fixed identity, not authority to open a run.
    pub fn id(&self) -> &GremlinId {
        &self.id
    }

    pub(in crate::executor) fn recorded_model_label(&self) -> Result<Option<String>, StateError> {
        recorded_model_label(self.state.as_ref())
    }
}

fn terminal_error(step: &str, error: StateError) -> StateError {
    StateError::Other(format!("{step}: {error}"))
}

impl TerminalOwner {
    pub(in crate::executor) async fn stop_background_commands(&self) {
        if let Some(commands) = &self.background_commands {
            commands.stop_all().await;
        }
    }

    pub(in crate::executor) fn list_background_commands(&self) -> Vec<Value> {
        self.background_commands
            .as_ref()
            .map(|commands| commands.list())
            .unwrap_or_default()
    }

    pub(in crate::executor) fn background_output(
        &self,
        prefix: &str,
    ) -> Option<impl std::future::Future<Output = Result<String, String>> + Send + 'static> {
        let commands = self.background_commands.clone()?;
        let prefix = prefix.to_owned();
        Some(async move { commands.output(&prefix).await })
    }

    pub(in crate::executor) fn stop_background_command(
        &self,
        prefix: &str,
    ) -> Option<impl std::future::Future<Output = Result<String, String>> + Send + 'static> {
        let commands = self.background_commands.clone()?;
        let prefix = prefix.to_owned();
        Some(async move { commands.stop(&prefix).await })
    }

    /// Retain the exact registered attempt without accessing its backing.
    pub(in crate::executor) fn capture(&self) -> view::RegisteredObservation {
        view::RegisteredObservation::capture(self.id.clone(), Arc::clone(&self.store))
    }

    /// Read the recorded definition label without status projection or history replay.
    pub(in crate::executor) fn definition_name(&self) -> String {
        status::definition_name(&status_checkpoint(self.store.as_ref()))
    }

    pub(in crate::executor) fn persist_log_level(
        &self,
        level: crate::events::RunLogLevel,
    ) -> Result<(), StateError> {
        checkpoint_edit::edit_checkpoint(self.store.as_ref(), |tree| {
            tree.insert("log_level".into(), Value::String(level.to_string()));
            Ok::<_, StateError>(checkpoint_edit::Change::Write(()))
        })
    }

    /// Capture the recorded model after stop's producer and accounting barriers.
    pub(in crate::executor) fn recorded_model(&self) -> Result<Option<String>, StateError> {
        recorded_model_label(self.store.as_ref())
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
        if let Some(collector) = self.accounting.get() {
            collector.close().await;
        }
        let run_log = match &self.mode {
            TerminalMode::Registered(log) => Some(log),
            TerminalMode::Direct { run_log, .. } => run_log.as_ref(),
        };
        let close_result = match run_log {
            Some(log) => log.close().await,
            None => Ok(()),
        };
        if let Err(error) = &close_result {
            stage_errors::record(
                self.store.as_ref(),
                "other",
                &format!("run log close failed: {error}"),
            );
            exit_code = 1;
        }
        let direct = match self.mode {
            TerminalMode::Registered(_) => {
                crate::events::remove_run_log_level(self.id.as_str());
                DirectFinish {
                    accounting: Ok(()),
                    close: Ok(()),
                }
            }
            TerminalMode::Direct {
                accounting_result, ..
            } => DirectFinish {
                accounting: accounting_result,
                close: close_result,
            },
        };
        TerminalFinish {
            publication: Gremlin::publish_terminal_state(
                self.id.as_str(),
                self.store.as_ref(),
                exit_code,
            )
            .map(|()| exit_code),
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
            background_commands: self.background_commands.clone(),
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
            background_commands: None,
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
    fn publish_terminal_state(
        id: &str,
        store: &dyn StateStore,
        exit_code: i32,
    ) -> Result<(), StateError> {
        if MarkerSlot::FINISHED
            .try_exists(store)
            .map_err(|error| terminal_error("terminal publication preflight", error))?
        {
            return Err(StateError::Other(format!(
                "terminal publication preflight: run {id} already has a finished marker"
            )));
        }
        let ended_at = crate::core::clock::now_stamp();
        checkpoint_edit::edit_checkpoint(store, |tree| {
            tree.remove(ACTIVE_INVOCATIONS);
            tree.insert(
                "status".into(),
                if exit_code == 0 { "done" } else { "stopped" }.into(),
            );
            tree.insert("exit_code".into(), exit_code.into());
            tree.insert("ended_at".into(), ended_at.clone().into());
            Ok::<_, StateError>(checkpoint_edit::Change::Write(()))
        })
        .map_err(|error| terminal_error("terminal state patch", error))?;
        let published = MarkerSlot::FINISHED
            .publish_if_absent(store, b"")
            .map_err(|error| terminal_error("terminal marker publication", error))?;
        if !published {
            return Err(StateError::Other(
                "terminal marker publication: finished marker collision".into(),
            ));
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
        let state = discovery::required(id).map_err(|e| format!("gremlin {id}: {e}"))?;
        let checkpoint = strict_checkpoint(state.as_ref()).map_err(|e| e.to_string())?;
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

    pub(crate) fn clear_scratchpad(&self) -> std::io::Result<()> {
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

    pub(in crate::executor) fn collect_chat_notices(
        &self,
    ) -> (String, Option<crate::clients::tools::NoticeReceipt>) {
        self.background_commands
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
                crate::executor::state::ToolStreams::new(self.state.clone()),
            )),
            background_commands: self.background_commands.clone(),
            max_tool_output_bytes: self.runtime_config.limits.max_tool_output_bytes,
        }
    }
}

fn is_finished(store: &dyn StateStore) -> bool {
    MarkerSlot::FINISHED.exists(store)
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
        .map(|journal| journal.into_ledger())
}

impl Gremlin {
    fn checkpoint_is_chat(checkpoint: &Map<String, Value>) -> bool {
        checkpoint.get("kind").and_then(Value::as_str) == Some("chat")
    }

    fn is_chat_for_resume(&self) -> Result<bool, StateError> {
        let checkpoint = strict_checkpoint(self.state.as_ref())?;
        Ok(Self::checkpoint_is_chat(&checkpoint))
    }

    /// Read metadata without loading the definition or initializing the runtime.
    pub fn status_view(&self) -> GremlinStatus {
        let mut view = GremlinStatus::persisted(
            self.id.as_str(),
            &status_checkpoint(self.state.as_ref()),
            self.state.as_ref(),
        );
        view.workdir = self.workdir().map(Path::to_path_buf).unwrap_or_default();
        view.bail_info = stage_errors::current(self.state.as_ref());
        view
    }

    pub(in crate::executor) fn observed_usage(&self) -> RunUsage {
        RunUsage::from_tree(&status_checkpoint(self.state.as_ref()))
    }

    /// Read native accounting without recovery, projection writes, or runtime initialization.
    /// Accounting errors retain typed request conflicts and underlying storage failures.
    pub fn usage_ledger(&self) -> Result<UsageLedger, AccountingError> {
        usage_ledger(self.state.as_ref())
    }

    /// Parse the saved definition without initializing or advancing the runtime.
    pub fn definition_snapshot(&self) -> Result<StaticDefinition, DefinitionSnapshotError> {
        snapshot::load(self.state.as_ref())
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
            && MarkerSlot::FINISHED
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
    pub(in crate::executor) fn admit_relaunch(&mut self) -> Result<(), RunError> {
        MarkerSlot::FINISHED
            .delete(self.state.as_ref())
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
    pub(in crate::executor) fn open(id: &str) -> Result<Gremlin, RunError> {
        let (_, store, raw) = view::open_run_state(id)?;
        let stage_inputs = raw.get("stage_inputs").cloned();
        Self::assemble_reopened(id, store, raw, stage_inputs)
    }

    fn open_confirmed(id: &str) -> Result<Gremlin, RunError> {
        let requested = validate_gremlin_id(id).map_err(RunError::Message)?;
        let (store, raw) = confirmed_store(&requested)?;
        let stage_inputs = raw.get("stage_inputs").cloned();
        let mut gremlin = Self::assemble_reopened(id, store, raw.clone(), stage_inputs)?;
        let attachment = snapshot::read(gremlin.state.as_ref())
            .map_err(RunError::from)
            .and_then(|bytes| gremlin.attach_clean_bytes(&bytes));
        if let Err(error) = attachment {
            log::warn!(
                "gremlin {requested}: could not load definition for clean commands: {error}"
            );
        }
        if !gremlin.clean_cmds().is_empty() {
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

    fn assemble_reopened(
        id: &str,
        store: Box<dyn StateStore + Send + Sync>,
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
        let definition: Box<dyn GremlinDefinition> = Box::new(stub);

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
    fn attach_clean_cmds(&mut self) -> Result<(), RunError> {
        let bytes = self.read_snapshot()?;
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
    pub fn framework_subs(&self, stage_name: &str) -> Result<HashMap<String, String>, StateError> {
        let mut subs = framework_subs(
            stage_name,
            &self.cwd().to_string_lossy(),
            self.default_model().map(ModelURI::model).unwrap_or(""),
        );
        subs.insert(
            "kind".to_string(),
            scalar_string(strict_checkpoint(self.state.as_ref())?.get("kind")),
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
    async fn init_stub(gremlin: &mut Gremlin) {
        assert!(gremlin.is_stub());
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
    async fn run_log_close_failure_publishes_failure_in_both_modes() {
        use crate::events::{CorrId, EventKind};

        for registered in [true, false] {
            let (_sandbox, mut gremlin) = GremlinBuilder::new([]).random_id().build();
            let id = gremlin.id().clone();
            gremlin.install_registered_run_log();
            let _fault = obstruct(id.as_str(), state::StoredObject::Log);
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
            let status = GremlinView::from(id.as_str()).unwrap().status_view();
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
        let (_sandbox, mut gremlin) = GremlinBuilder::new([stage]).land(None).random_id().build();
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
        use crate::executor::state::contracts::AppendSlot;
        use std::io::{Read, Seek, SeekFrom};

        let sandbox = Sandbox::new();
        let mut gremlin = super::test_harness::log_reader(&sandbox);
        let view = GremlinView::from("gr-log-reader").unwrap();
        assert_eq!(view.id().as_str(), "gr-log-reader");
        assert!(view.open_log().unwrap().is_none());
        let mut writer = AppendSlot::RUN_LOG
            .append(gremlin.state.as_ref())
            .await
            .unwrap();
        writer.write(b"first\nsecond\n").await.unwrap();
        writer.flush().await.unwrap();
        let mut reader = view.open_log().unwrap().unwrap();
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
        gremlin.admit_relaunch().unwrap();
        assert!(!view.is_finished(), "finished checks must not be cached");
    }

    #[tokio::test]
    async fn run_decisions_fail_on_an_unreadable_checkpoint() {
        for operation in ["artifact", "conversation", "runtime", "stop"] {
            let _sandbox = Sandbox::new();
            let id = "gr-invalid-state";
            let _fixture = state::invalid_state_fixture(state::InvalidStateCase::EmptyObject);
            let store = discovery::required(id).unwrap();
            let snapshot = store.read_checkpoint().unwrap();
            let mut checkpoint = serde_json::json!({"id": id, "status": "done"});
            if operation == "conversation" {
                checkpoint["kind"] = serde_json::json!("chat");
            }
            assert_eq!(
                store
                    .replace_checkpoint(
                        snapshot.version(),
                        &serde_json::to_vec(&checkpoint).unwrap()
                    )
                    .unwrap(),
                CheckpointWrite::Applied,
            );
            if operation == "runtime" {
                snapshot::save(store.as_ref(), HERMETIC_DEFINITION.as_bytes()).unwrap();
            }
            let mut reopened = Gremlin::open(id).unwrap();
            if operation == "runtime" {
                reopened.init_runtime(None).await.unwrap();
            }
            let _obstruction = obstruct(id, state::StoredObject::Checkpoint);
            let underlying = store
                .read_checkpoint()
                .expect_err("checkpoint must be obstructed")
                .to_string();
            match operation {
                "artifact" => assert_eq!(
                    Gremlin::put_finished_artifact(id, "artifact://result", "output")
                        .await
                        .unwrap_err()
                        .to_string(),
                    underlying,
                ),
                "conversation" => assert!(matches!(
                    reopened.begin_agent_conversation("chat-turn-1").await,
                    Err(RunError::State(StateError::Io(_)))
                )),
                "runtime" => assert!(matches!(
                    reopened.init_runtime(None).await,
                    Err(RunError::State(StateError::Io(_)))
                )),
                "stop" => match Gremlin::stop_orphan(id) {
                    PersistedStop::UpdateFailed(message) => assert_eq!(message, underlying),
                    _ => panic!("stop accepted an unreadable checkpoint"),
                },
                _ => unreachable!(),
            }
        }
    }

    #[test]
    fn view_from_reports_invalid_state_details() {
        let _sandbox = Sandbox::new();
        use state::InvalidStateCase::{Array, BrokenJson, EmptyObject};
        for case in [BrokenJson, Array] {
            let _fixture = state::invalid_state_fixture(case);
            assert!(matches!(
                GremlinView::from("gr-invalid-state"),
                Err(RunError::State(StateError::Json(_)))
            ));
        }
        let _fixture = state::invalid_state_fixture(EmptyObject);
        let error = match GremlinView::from("gr-invalid-state") {
            Ok(_) => panic!("empty state was accepted"),
            Err(error) => error.to_string(),
        };
        assert!(
            error.contains("run state must be a non-empty JSON object"),
            "{error}"
        );
        assert!(error.contains("gr-invalid-state"), "{error}");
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

    fn definition_snapshot(gremlin: &Gremlin) -> Value {
        serde_json::from_slice(&snapshot::read(gremlin.state.as_ref()).unwrap()).unwrap()
    }

    fn assert_definition(gremlin: &Gremlin, name: &str) {
        assert_eq!(gremlin.name(), name);
        assert_eq!(
            gremlin.default_model().unwrap().to_string(),
            "model://openai/true"
        );
    }

    async fn assert_resumed_stage(gremlin: &mut Gremlin, check_type: bool) {
        assert_definition(gremlin, "definition");
        let stage = gremlin.next_stage().await.unwrap();
        assert_eq!(stage.name(), "run");
        if check_type {
            assert_eq!(stage.stage_type(), "exec");
        }
        assert_done(gremlin).await;
    }

    async fn assert_done(gremlin: &mut Gremlin) {
        assert!(matches!(
            gremlin.next_stage().await.unwrap(),
            crate::definition::ExecutorStage::Done
        ));
    }

    fn first_child_checkpoint(_root: &Path, child_id: &str) -> Value {
        let store = discovery::required(child_id).unwrap_or_else(|e| panic!("{child_id}: {e}"));
        Value::Object(store.read_checkpoint().unwrap().decode_object().unwrap())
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
        let path_before = gremlin.path().to_path_buf();
        gremlin.init_runtime(None).await.unwrap();
        assert_eq!(gremlin.path(), path_before);
    }

    #[tokio::test]
    async fn create_then_reopen_roundtrips() {
        let (_fx, mut launched) = git_fixture!(false);
        let id = launched.id().to_string();
        let scratchpad = launched.scratchpad.path().to_path_buf();
        let state_display = launched.status_view().state_dir.display().to_string();
        let project_root = launched.project_root.clone();
        let workdir = workspace_path(&launched);
        let definition_path = launched.definition_path.clone();
        launched.init_runtime(None).await.unwrap();
        let definition_name = launched.name().to_string();
        drop(launched);

        let mut opened = Gremlin::open(&id).unwrap();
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
                    "executor::ownership::gremlin::tests::removal_purges_without_running",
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
        let attempt = super::Attempt::select(&id);
        attempt.assert_worker_backing(created.state.as_ref());
        let checkpoint = attempt.record_bytes();
        let repeated_requested = format!(r#"{{"id":"foreign","id":"{id}"}}"#);
        let confirmed = [2, 3].map(|number| state::seed_attempt(&id, number, &checkpoint));
        let ambiguous: [(u32, &[u8]); 4] = [
            (4, b"{malformed"),
            (5, b"{}"),
            (6, br#"{"id":"another-run"}"#),
            (7, repeated_requested.as_bytes()),
        ];
        let retained: Vec<_> = ambiguous
            .into_iter()
            .map(|(number, bytes)| {
                let key = state::seed_attempt(&id, number, bytes);
                let blobs = state::open_attempt(&id, &key).list_blobs("").unwrap();
                (key, blobs)
            })
            .collect();
        let decoy = format!("{id}-prefix");
        let decoy_key = state::seed_attempt(&decoy, 1, &checkpoint);
        assert!(created.is_stub());
        drop(created);

        // Purge the inactive run without initializing a worker.
        let (shutdown_tx, _shutdown_rx) = tokio::sync::watch::channel(false);
        let registry = Arc::new(RunRegistry::new(shutdown_tx));
        registry.remove_run(&id, true).await.unwrap();

        attempt.assert_removed();
        let remaining = state::attempt_keys(&id);
        assert!(confirmed.iter().all(|key| !remaining.contains(key)));
        for (key, blobs) in retained {
            assert!(remaining.contains(&key), "ambiguous attempt {key} removed");
            assert_eq!(
                state::open_attempt(&id, &key).list_blobs("").unwrap(),
                blobs
            );
        }
        assert_eq!(state::attempt_keys(&decoy), [decoy_key]);
        assert!(WARNINGS.0.load(std::sync::atomic::Ordering::Relaxed) > 0);
        assert!(!workdir.exists(), "workspace should be gone");
        assert!(!scratchpad.exists(), "scratchpad should be gone");
    }

    #[tokio::test]
    #[allow(clippy::await_holding_lock)]
    async fn reopen_then_run_triggers_lazy_init() {
        let (fx, launched) = git_fixture!(false);
        let id = launched.id().to_string();
        super::Attempt::select(&id).assert_worker_backing(launched.state.as_ref());
        // The snapshot, not the source file, defines the run.
        std::fs::write(fx.definition_path(), "invalid source").unwrap();
        drop(launched);

        let handle = Gremlin::open(&id).unwrap();
        assert!(handle.is_stub());

        // Run consumes the lazy worker; inspect its retained snapshot privately.
        let result = handle.run(None).await;
        assert!(matches!(result.outcome(), Ok(0)));
        let definition = snapshot::load(result.store.as_ref()).unwrap();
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
        let parent = init_definition(&fx, "gr-clean-parent", &definition, false).unwrap();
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
        let snapshot = definition_snapshot(&child);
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
        let child = parent
            .fork_with_context("gr-child", "", "", "", None, child_provider)
            .await
            .unwrap();
        assert_ne!(child.scratchpad.path(), parent.scratchpad.path());
        state::assert_definition_mirror_present(child.state.as_ref(), true);

        let child_artifact_display = child.status_view().artifact_dir().display().to_string();
        assert_ne!(
            child_artifact_display,
            parent.status_view().artifact_dir().display().to_string()
        );
        assert!(child_artifact_display.ends_with("artifacts"));
        child
            .assert_artifact_text("artifact://note.txt", "hello")
            .await;

        let raw = history::materialize(child.state.as_ref()).unwrap();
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
            let raw = first_child_checkpoint(&fx.join(""), child_id);
            assert_eq!(raw["parent_id"], expected, "{child_id}");
        }

        let grouped = first_child_checkpoint(&fx.join(""), "gr-b");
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
        fn new(id: &str, workspace: Option<&str>) -> Self {
            let sandbox = Sandbox::new();
            let initial = serde_json::json!({"id": id});
            let state = state::create(id, initial.as_object().unwrap(), false).unwrap();
            let workdir = sandbox.path().join(workspace.unwrap_or("unused"));
            if workspace.is_some() {
                std::fs::create_dir_all(&workdir).unwrap();
            }
            let gremlin = GremlinBuilder::new([]).stub().id(id).cleanup(
                discovery::required(id).unwrap(),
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

    fn state_exists(state: &dyn StateStore) -> bool {
        state.read_checkpoint().is_ok()
    }

    #[tokio::test]
    async fn clean_true_removes_everything() {
        let fx = CleanupFixture::new("gr-clean", Some("workspace"));
        std::fs::write(fx.workdir.join("file"), "data").unwrap();
        fx.gremlin.clean(true).await;

        assert!(!state_exists(fx.state.as_ref()), "state dir should be gone");
        assert!(!fx.workdir.exists(), "workspace should be gone");
    }

    #[tokio::test]
    async fn clean_false_leaves_state_dir_with_closed_marker() {
        let fx = CleanupFixture::new("gr-clean-keep", Some("workspace-keep"));
        fx.gremlin.clean(false).await;

        assert!(!fx.workdir.exists(), "workspace should be gone");
        assert!(state_exists(fx.state.as_ref()), "state should remain");
        assert!(
            MarkerSlot::CLOSED.exists(fx.state.as_ref()),
            "closed marker should be present"
        );
    }

    #[tokio::test]
    async fn clean_succeeds_without_a_workspace() {
        let fx = CleanupFixture::new("gr-clean-nowt", None);
        fx.gremlin.clean(true).await;
        assert!(!state_exists(fx.state.as_ref()));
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
        fn new(id: &str) -> Self {
            let sandbox = Sandbox::new();
            let state = super::test_harness::ResumeFixture::new(&sandbox, id);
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
        }

        fn hermetic(id: &str, body: &str) -> Self {
            let mut fx = Self::new(id);
            fx.workdir = PathBuf::new();
            fx.state.write_definition(body.as_bytes()).unwrap();
            fx.write_state(fx.project_root.join("since-deleted.json"), false);
            fx
        }
    }

    #[tokio::test]
    #[allow(clippy::await_holding_lock)]
    async fn reopen_with_hermetic_snapshot_loads_saved_definition() {
        let fx = ResumeFixture::hermetic("gr-hermetic", HERMETIC_DEFINITION);
        assert!(fx.state.read_definition().is_ok());

        let mut gremlin = Gremlin::open(&fx.id).unwrap();
        assert_eq!(gremlin.project_root, fx.project_root);
        init_stub(&mut gremlin).await;

        // project_root came from state.json, not from a walk.
        assert_eq!(gremlin.project_root, fx.project_root);
        assert_resumed_stage(&mut gremlin, true).await;
    }

    // --- clean_cmds execution ---

    #[tokio::test]
    #[allow(clippy::await_holding_lock)]
    async fn reopen_runs_clean_cmds_before_teardown() {
        let fx = ResumeFixture::new("gr-clean-cmds");

        // A marker file that the clean command will create.
        let marker = fx.sandbox.join("clean-ran");

        // Write a hermetic definition with clean_cmds.
        let definition_json = format!(
            r#"{{"name": "definition", "default_model": "openai/true", "stages": [], "land": {{"land_cmds": ["echo land"], "clean_cmds": ["touch {marker_path}"]}}}}"#,
            marker_path = marker.display(),
        );
        fx.state
            .write_definition(definition_json.as_bytes())
            .unwrap();

        fx.write_state(fx.project_root.join("since-deleted.json"), true);

        let mut gremlin = Gremlin::open(&fx.id).unwrap();
        init_stub(&mut gremlin).await;
        assert!(!gremlin.is_stub());
        assert_eq!(gremlin.clean_cmds().len(), 1);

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
                None => state.write_definition(definition_json.as_bytes()).unwrap(),
                Some("failed to read definition snapshot") => {}
                Some(_) => state.write_definition(b"\xff\xfe").unwrap(),
            }

            let recorded_source = if expected_error.is_none() {
                source_definition.as_path()
            } else {
                Path::new("")
            };
            fx.write_state(recorded_source, true);

            let mut gremlin = Gremlin::open(&fx.id).unwrap();
            assert!(
                gremlin.is_stub(),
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
                    gremlin.is_stub(),
                    "{name}: failed attach should keep the stub"
                );
            } else {
                gremlin.attach_clean_cmds().expect(name);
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
                (state.exists(), "state teardown must continue"),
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
        let reloaded = StaticDefinition::from_expanded_bytes(&bytes).unwrap();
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

        let child = fork_child(&parent, "gr-child", load_definition(&fx)).await;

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
}
