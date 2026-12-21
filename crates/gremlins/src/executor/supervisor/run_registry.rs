//! Lock-protected run registry + atomic connection counter.
//!
//! Replaces the single-threaded actor (`actor.rs`). All run-map, connection,
//! id-lock, and chat-id state lives in a shared `RunRegistry` behind
//! `Arc<tokio::sync::RwLock<..>>` plus an `AtomicUsize` connection counter.
//!
//! Operations that spawn tasks (launch) take `&Arc<Self>` so they can clone the
//! Arc into spawned tasks. Read-only ops take `&self`.

use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, OnceLock};

use tokio::sync::{oneshot, watch, RwLock};

use serde_json::{Map, Value};

use crate::clients::cancel::CancelToken;
use crate::clients::interactive::InteractiveHandle;
use crate::executor::accounting::AccountingCollector;
use crate::executor::gremlin::{
    validate_gremlin_id, ChildResult, Gremlin, GremlinStatus, GremlinView, ResumeModelInput,
};
use crate::executor::run::RunCompletion;
use crate::executor::run_log::RunLog;
use crate::executor::state;
use crate::executor::str_field;
use crate::executor::RunError;

use super::lifecycle::reap_client_for;
use super::lifecycle::{run_gremlin_task, setup_gremlin_channels};
#[cfg(test)]
use super::pending_scope::PendingScopeGuard;
use super::pending_scope::PendingScopes;
use crate::events::{emit_corr_event, CorrId, EventKind};

fn persisted_chat_ids(root: &std::path::Path) -> std::io::Result<HashSet<String>> {
    let mut ids = HashSet::new();
    let entries = match std::fs::read_dir(root) {
        Ok(entries) => entries,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(ids),
        Err(error) => return Err(error),
    };
    for entry in entries {
        let entry = entry?;
        let name = entry.file_name();
        let Some((id, suffix)) = name.to_str().and_then(|name| name.rsplit_once('-')) else {
            continue;
        };
        if !id.starts_with("chat-")
            || suffix.len() != 4
            || !suffix.bytes().all(|b| b.is_ascii_digit())
        {
            continue;
        }
        // Follow links as the previous directory check did, but preserve errors.
        let metadata = std::fs::metadata(entry.path())?;
        if metadata.is_dir() {
            ids.insert(id.to_owned());
        }
    }
    Ok(ids)
}

#[cfg(test)]
#[path = "launch_wait_tests.rs"]
mod launch_wait_tests;

// ── RunHandle / RunState ────────────────────────────────────────────────

#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum LaunchOutcome {
    Success,
    Failure,
    Bail,
    Stopped,
}

impl LaunchOutcome {
    fn completed(completion: RunCompletion) -> Self {
        match completion {
            RunCompletion::Bail => Self::Bail,
            RunCompletion::Exit(0) => Self::Success,
            RunCompletion::Exit(_) => Self::Failure,
        }
    }
}

pub(crate) struct RunHandle {
    /// First launch outcome only; never transferred to a resumed attempt.
    launch_outcome: Option<oneshot::Sender<LaunchOutcome>>,
    pub cancel: Arc<CancelToken>,
    pub background_commands: Option<crate::clients::tools::BackgroundCommands>,
    pub task: Option<tokio::task::JoinHandle<()>>,
    pub aborted: Arc<AtomicBool>,
    pub accounting: Arc<OnceLock<Arc<AccountingCollector>>>,
    producer_done: Vec<oneshot::Receiver<()>>,
    #[allow(dead_code)]
    pub state_tx: watch::Sender<RunState>,
    /// Interactive handle (supervisor → agent loop).
    pub interactive: InteractiveHandle,
    /// State store handle for live state inspection, including runs in a
    /// TempDir (ephemeral runs) rather than under config::state_root().
    pub store: Arc<dyn state::contracts::StateStore + Send + Sync>,
    /// Owns the run log and subscriber so finish and stop paths can drain them.
    pub run_log: Option<RunLog>,
}

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub(crate) struct RunState {
    pub id: String,
    pub status: String,
    pub stage: String,
    pub started_at: String,
}

// ── Re-exports ──────────────────────────────────────────────────────────

/// Writer-side backing retained for run lifecycle operations.
pub(crate) type StoreHandle = Arc<dyn state::contracts::StateStore + Send + Sync>;

/// Terminal publication result for a run that was live and has been cleaned up.
#[derive(Debug)]
pub(crate) enum StoppedRun {
    Published,
    PublicationFailed(String),
}

// ── LaunchResult ──────────────────────────────────────────────────────

/// Child observations become available only after registry terminal cleanup.
pub(crate) struct LaunchResult {
    state_rx: watch::Receiver<RunState>,
    child_rx: oneshot::Receiver<ChildResult>,
}

impl LaunchResult {
    pub(crate) fn current_status(&self) -> RunState {
        self.state_rx.borrow().clone()
    }

    pub(in crate::executor) async fn wait(mut self) -> (RunState, Option<ChildResult>) {
        loop {
            let state = self.current_status();
            if state.status == "done" || state.status == "stopped" {
                break;
            }
            if self.state_rx.changed().await.is_err() {
                break;
            }
        }
        let state = self.current_status();
        (state, self.child_rx.await.ok())
    }
}

type ControllerOwners = Arc<Mutex<HashMap<(String, String), Arc<()>>>>;

#[derive(Default)]
struct ControllerClaims {
    owners: ControllerOwners,
}

/// Exclusive controller ownership for one exact execution.
pub(crate) struct ControllerClaim {
    owners: ControllerOwners,
    key: (String, String),
    token: Arc<()>,
}

impl ControllerClaims {
    fn claim(&self, run_id: &str, stage_run_id: &str) -> Result<ControllerClaim, &'static str> {
        let key = (run_id.to_owned(), stage_run_id.to_owned());
        let mut owners = self.owners.lock().unwrap_or_else(|e| e.into_inner());
        if owners.contains_key(&key) {
            return Err("controller_busy");
        }
        let token = Arc::new(());
        owners.insert(key.clone(), token.clone());
        Ok(ControllerClaim {
            owners: self.owners.clone(),
            key,
            token,
        })
    }
}

impl Drop for ControllerClaim {
    fn drop(&mut self) {
        let mut owners = self.owners.lock().unwrap_or_else(|e| e.into_inner());
        if owners
            .get(&self.key)
            .is_some_and(|token| Arc::ptr_eq(token, &self.token))
        {
            owners.remove(&self.key);
        }
    }
}

/// Serialization for one exact registry key. Only the registry can issue it.
pub(in crate::executor) struct RunIdClaim {
    id: String,
    _guard: tokio::sync::OwnedMutexGuard<()>,
}

/// Inactive-run authority after membership was checked under exact-ID serialization.
pub(in crate::executor) struct InactiveRunClaim {
    claim: RunIdClaim,
    registry: Arc<RunRegistry>,
}

impl InactiveRunClaim {
    pub(in crate::executor) fn id(&self) -> &str {
        &self.claim.id
    }
}

/// Pins live membership while a session parks its chat worker.
/// Keep this lease only through the synchronous session mutation, never teardown.
pub(super) struct LiveMembership<'a> {
    _guard: tokio::sync::RwLockReadGuard<'a, HashMap<String, RunHandle>>,
}

// ── RunRegistry ─────────────────────────────────────────────────────────

/// Shared registry owning the run map, connection counter, per-id locks, and
/// chat-id sequence.
pub(crate) struct RunRegistry {
    /// Live runs (the old `RUN_MAP`). Guarded by a `RwLock`.
    runs: RwLock<HashMap<String, RunHandle>>,
    /// Open control/session connections (the old `CONNECTION_COUNT`).
    connection_count: AtomicUsize,
    /// Prompts the accept loop to recheck idle state; repeated sends notify again.
    shutdown_tx: watch::Sender<bool>,
    /// Per-id async mutexes that serialize `rm`/`resume`/`snapshot`.
    id_locks: RwLock<HashMap<String, Arc<tokio::sync::Mutex<()>>>>,
    /// Monotonic counter for `chat-{seq:04x}` ids.
    chat_seq: RwLock<usize>,
    /// Live pending-output scopes (in memory only, never serialized).
    pending_scopes: PendingScopes,
    controller_claims: ControllerClaims,
}

/// Pure helper shared with `state_view`: extract a human-readable definition
/// name from a state tree.
pub(crate) fn definition_name_from_tree(tree: &Map<String, Value>) -> String {
    tree.get("definition_path")
        .and_then(|v| v.as_str())
        .and_then(|s| crate::core::discovery::definition_display_name(std::path::Path::new(s)))
        .unwrap_or_else(|| str_field(tree, "kind"))
}

impl RunRegistry {
    /// Create a new registry.
    pub(crate) fn new(shutdown_tx: watch::Sender<bool>) -> Self {
        Self {
            runs: RwLock::new(HashMap::new()),
            connection_count: AtomicUsize::new(0),
            shutdown_tx,
            id_locks: RwLock::new(HashMap::new()),
            chat_seq: RwLock::new(0),
            pending_scopes: PendingScopes::default(),
            controller_claims: ControllerClaims::default(),
        }
    }

    pub(crate) fn claim_controller(
        &self,
        run_id: &str,
        stage_run_id: &str,
    ) -> Result<ControllerClaim, &'static str> {
        self.controller_claims.claim(run_id, stage_run_id)
    }

    /// Shared pending-output capability, without access to run management.
    pub(crate) fn pending_scopes(&self) -> PendingScopes {
        self.pending_scopes.clone()
    }

    /// Test-only wrapper for opening a scope through the registry.
    /// Production producers use the narrow `PendingScopes` capability.
    /// `checkout_root` and `outputs` must come from executor-side preparation,
    /// never from a socket request. Destinations are resolved paths beneath
    /// that checkout (not URI-derived paths). Keep the guard with the producer
    /// invocation; dropping it on any exit, including cancellation, revokes it.
    #[cfg(test)]
    pub(crate) fn open_pending_scope(
        &self,
        run_id: &str,
        checkout_root: std::path::PathBuf,
        outputs: impl IntoIterator<Item = (String, std::path::PathBuf)>,
    ) -> std::io::Result<PendingScopeGuard> {
        self.pending_scopes.open(run_id, checkout_root, outputs)
    }

    /// Missing URIs among a live scope's declared outputs.
    pub(crate) fn missing_in_scope(
        &self,
        run_id: &str,
        token: &str,
        uris: &[String],
    ) -> Result<Vec<String>, String> {
        self.pending_scopes.missing(run_id, token, uris)
    }

    // ── Connection counter ──────────────────────────────────────────────

    /// Test-only: acquire the runs write lock. Exists so the idle-shutdown
    /// invariant test can simulate write contention.
    #[cfg(test)]
    pub(crate) async fn lock_runs_for_test(
        &self,
    ) -> tokio::sync::RwLockWriteGuard<'_, HashMap<String, RunHandle>> {
        self.runs.write().await
    }

    /// Increment the connection count (called from `ConnectionGuard`).
    pub(crate) fn connection_up(&self) {
        self.connection_count.fetch_add(1, Ordering::Relaxed);
    }

    /// Decrement the connection count; may trigger idle shutdown.
    pub(crate) fn connection_down(self: &Arc<Self>) {
        let prev = self.connection_count.fetch_sub(1, Ordering::Relaxed);
        if prev == 1 {
            self.check_idle();
        }
    }

    /// Recheck liveness when the accept loop receives an idle notification.
    pub(super) async fn is_idle(&self) -> bool {
        let runs = self.runs.read().await;
        self.connection_count.load(Ordering::Relaxed) == 0 && runs.is_empty()
    }

    /// Check for idle shutdown: fire when connection count is zero and run map
    /// is empty. When the runs lock is temporarily unavailable (held by a
    /// concurrent write), a fallback task is spawned to retry so one
    /// contended check cannot strand a live-but-idle daemon.
    pub(crate) fn check_idle(self: &Arc<Self>) {
        if self.connection_count.load(Ordering::Relaxed) == 0 {
            if let Ok(runs) = self.runs.try_read() {
                if runs.is_empty() {
                    let _ = self.shutdown_tx.send(true);
                }
                return;
            }
            // Write lock held; spawn a retry that awaits the read lock.
            let this = Arc::clone(self);
            tokio::spawn(async move {
                if this.connection_count.load(Ordering::Relaxed) != 0 {
                    return;
                }
                if this.runs.read().await.is_empty() {
                    let _ = this.shutdown_tx.send(true);
                }
            });
        }
    }

    // ── Run map — read ops ──────────────────────────────────────────────

    pub(crate) async fn contains_run(&self, id: &str) -> bool {
        self.runs.read().await.contains_key(id)
    }

    pub(crate) async fn get_run_view(
        &self,
        id: &str,
    ) -> Option<GremlinView<Result<GremlinStatus, RunError>>> {
        let store = {
            let runs = self.runs.read().await;
            runs.get(id).map(|handle| handle.store.clone())
        }?;
        Some(GremlinView::registered(id, store))
    }

    pub(crate) async fn get_run_background_commands(
        &self,
        id: &str,
    ) -> Option<crate::clients::tools::BackgroundCommands> {
        self.runs
            .read()
            .await
            .get(id)
            .and_then(|run| run.background_commands.clone())
    }

    pub(crate) async fn get_run_interactive(
        &self,
        id: &str,
    ) -> Option<(InteractiveHandle, StoreHandle, watch::Receiver<RunState>)> {
        self.runs.read().await.get(id).map(|run| {
            (
                run.interactive.clone(),
                run.store.clone(),
                run.state_tx.subscribe(),
            )
        })
    }

    /// Restore only the turn that still owns this registration's cancel token.
    pub(super) async fn restore_chat_turn_cancel(
        &self,
        id: &str,
        turn: &Arc<CancelToken>,
        persistent: Arc<CancelToken>,
    ) -> bool {
        let mut runs = self.runs.write().await;
        let Some(handle) = runs.get_mut(id) else {
            return false;
        };
        if !Arc::ptr_eq(&handle.cancel, turn) {
            return false;
        }
        handle.cancel = persistent;
        true
    }

    pub(super) async fn live_membership(&self, id: &str) -> Option<LiveMembership<'_>> {
        let guard = self.runs.read().await;
        guard
            .contains_key(id)
            .then_some(LiveMembership { _guard: guard })
    }

    // ── Id locks ────────────────────────────────────────────────────────

    /// Acquire the per-id lock. The registry lock is released before the caller
    /// awaits the mutex guard, so no deadlock.
    pub(in crate::executor) async fn acquire_id_lock(&self, id: &str) -> RunIdClaim {
        let (id, lock) = {
            let mut locks = self.id_locks.write().await;
            let entry = locks.entry(id.to_string());
            let key = entry.key().clone();
            let lock = entry.or_insert_with(|| Arc::new(tokio::sync::Mutex::new(())));
            (key, lock.clone())
        };
        let guard = lock.lock_owned().await;
        RunIdClaim { id, _guard: guard }
    }

    /// Publish only after excluding registered runs under the exact ID claim.
    pub(crate) async fn put_artifact(
        self: &Arc<Self>,
        id: &str,
        artifact: &str,
        content: &str,
    ) -> Result<String, String> {
        let claim = self.claim_inactive_run(id).await.map_err(|()| {
            format!("gremlin {id} is running — cannot write artifacts to an active gremlin")
        })?;
        Gremlin::put_claimed_artifact(claim, artifact, content).await
    }

    /// Refresh only the inactive run identified by the registry-issued claim.
    pub(crate) async fn snapshot_run(
        self: &Arc<Self>,
        id: &str,
    ) -> Result<(std::path::PathBuf, usize), String> {
        let claim = self
            .claim_inactive_run(id)
            .await
            .map_err(|()| format!("gremlin {id} is running — use `gremlins stop {id}` first"))?;
        Gremlin::snapshot_claimed(claim)
    }

    /// Publish and register a resume under one exact-ID inactive claim.
    pub(super) async fn resume_run(
        self: &Arc<Self>,
        id: &str,
        requested_stage: Option<String>,
        model: ResumeModelInput,
    ) -> Result<String, String> {
        let claim = self
            .claim_inactive_run(id)
            .await
            .map_err(|()| format!("gremlin {id} is already running"))?;
        let (gremlin, resume_stage, definition_name) =
            Gremlin::prepare_resume_claimed(&claim, requested_stage, model).await?;
        self.launch_run(gremlin, resume_stage.clone(), None, definition_name, true)
            .await;
        drop(claim);
        Ok(resume_stage)
    }

    /// Check membership only while holding serialization for the claimed identity.
    pub(in crate::executor) async fn claim_inactive_run(
        self: &Arc<Self>,
        id: &str,
    ) -> Result<InactiveRunClaim, ()> {
        let claim = self.acquire_id_lock(id).await;
        if self.contains_run(&claim.id).await {
            return Err(());
        }
        Ok(InactiveRunClaim {
            claim,
            registry: Arc::clone(self),
        })
    }

    /// Retain removal authority through teardown and its lifecycle notification.
    pub(crate) async fn remove_run(self: &Arc<Self>, id: &str, purge: bool) -> Result<(), String> {
        let claim = self
            .claim_inactive_run(id)
            .await
            .map_err(|()| format!("gremlin {id} is running — use `gremlins stop {id}` first"))?;
        Gremlin::remove_claimed(&claim, purge).await?;
        emit_corr_event(
            &CorrId::new().with_run(claim.id()),
            EventKind::RunRemoved {},
        );
        Ok(())
    }

    // ── Chat ids ────────────────────────────────────────────────────────

    /// Allocate a unique `chat-{seq:04x}` id absent from live runs and disk.
    /// The monotonic sequence reserves identity only; no run or disk state is
    /// created. Callers track session ownership through `chat_ids`.
    pub(crate) async fn reserve_chat_id(&self) -> Result<String, String> {
        let persisted =
            tokio::task::spawn_blocking(|| persisted_chat_ids(&crate::config::state_root()))
                .await
                .map_err(|error| format!("chat ID scan task failed: {error}"))?
                .map_err(|error| format!("chat ID scan failed: {error}"))?;
        loop {
            let candidate = {
                let mut seq = self.chat_seq.write().await;
                *seq = seq.checked_add(1).ok_or("chat ID sequence exhausted")?;
                format!("chat-{:04x}", *seq)
            };
            let exists = self.runs.read().await.contains_key(&candidate);
            if !exists && !persisted.contains(&candidate) && validate_gremlin_id(&candidate).is_ok()
            {
                return Ok(candidate);
            }
        }
    }

    /// Admit before spawning: token identity, producer exclusion and token swap
    /// share the stop lock. Retain the returned sender through all turn cleanup;
    /// a stage task must also retain a clone until it exits, including panic/abort.
    pub(super) async fn admit_chat_turn(
        &self,
        id: &str,
        persistent: &Arc<CancelToken>,
        turn: Arc<CancelToken>,
    ) -> Option<Arc<oneshot::Sender<()>>> {
        let mut runs = self.runs.write().await;
        let handle = runs.get_mut(id)?;
        if !Arc::ptr_eq(&handle.cancel, persistent) || has_active_producers(handle) {
            return None;
        }
        handle.producer_done.clear();
        let (done, receiver) = oneshot::channel();
        handle.producer_done.push(receiver);
        handle.cancel = turn;
        Some(Arc::new(done))
    }

    /// Check membership before parsing, holding `runs` through the change.
    /// Lock order: `runs` -> events `LEVELS`; never acquire them in reverse.
    pub(crate) async fn apply_run_log_level(
        &self,
        id: &str,
        parse_level: impl FnOnce() -> Result<Option<crate::events::RunLogLevel>, String>,
    ) -> Result<
        (
            crate::events::RunLogLevel,
            Option<crate::events::RunLogLevel>,
        ),
        String,
    > {
        let runs = self.runs.write().await;
        let handle = runs
            .get(id)
            .ok_or_else(|| format!("gremlin {id} is not running"))?;
        let requested = parse_level()?;
        let previous = crate::events::run_log_level(id);
        if let Some(level) = requested {
            handle
                .store
                .try_patch(
                    &[],
                    &serde_json::Map::from_iter([(
                        "log_level".to_string(),
                        serde_json::json!(level.to_string()),
                    )]),
                )
                .map_err(|error| format!("failed to persist log level for {id}: {error}"))?;
            crate::events::set_run_log_level(id, level);
        }
        Ok((previous, requested))
    }

    // ── Stop ────────────────────────────────────────────────────────────

    /// Remove membership, cancel/join tasks and admitted turns, stop commands,
    /// flush accounting, drain writers/logs, then publish terminal state.
    /// Returns `None` when the id was not live.
    pub(crate) async fn stop_run(&self, id: &str) -> Option<StoppedRun> {
        // Completion callbacks also acquire the map lock. Never join while holding it.
        let mut handle = self.runs.write().await.remove(id)?;
        handle.aborted.store(true, Ordering::Relaxed);
        handle.cancel.cancel();
        if let Some(task) = handle.task.take() {
            task.abort();
            if let Err(error) = task.await {
                if !error.is_cancelled() {
                    super::lifecycle::record_run_error(id, &handle.store, &error.to_string());
                }
            }
        }
        // Admitted chat turns retain this barrier through runner cleanup and
        // stage exit. Never await them under the map lock.
        for producer in handle.producer_done.drain(..) {
            let _ = producer.await;
        }
        if let Some(commands) = &handle.background_commands {
            commands.stop_all().await;
        }
        if let Some(collector) = handle.accounting.get() {
            if let Err(error) = collector.flush().await {
                super::lifecycle::record_run_error(
                    id,
                    &handle.store,
                    &format!("accounting flush failed: {error}"),
                );
            }
        }
        handle.store.drain_writers().await;
        close_run_log(&mut handle, id).await;
        let publication = Gremlin::publish_terminal_state(handle.store.as_ref(), 1);
        let _ = handle.state_tx.send(terminal_state(id, "stopped"));
        if let Some(tx) = handle.launch_outcome.take() {
            let _ = tx.send(if publication.is_ok() {
                LaunchOutcome::Stopped
            } else {
                LaunchOutcome::Failure
            });
        }

        Some(match publication {
            Ok(()) => StoppedRun::Published,
            Err(error) => {
                let diagnostic = terminal_publication_failure(id, &error);
                StoppedRun::PublicationFailed(diagnostic)
            }
        })
    }

    /// Stop a child run and run the full reap path: terminal state, store write,
    /// and backend resource cleanup. A no-op when the id was not live.
    pub(crate) async fn stop_and_reap(self: &Arc<Self>, id: &str) {
        if self.stop_run(id).await.is_some() {
            reap_client_for(id);
        }
    }

    // ── Launch (require &Arc<Self> so we can clone into spawned tasks) ──

    /// Start a fresh top-level run.
    pub(crate) async fn launch_run(
        self: &Arc<Self>,
        gremlin: Gremlin,
        stage_label: String,
        resume_from: Option<String>,
        definition_name: String,
        notify_shutdown: bool,
    ) -> String {
        self.launch_run_with_outcome(
            gremlin,
            stage_label,
            resume_from,
            definition_name,
            notify_shutdown,
            None,
        )
        .await
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn launch_run_with_outcome(
        self: &Arc<Self>,
        mut gremlin: Gremlin,
        stage_label: String,
        resume_from: Option<String>,
        definition_name: String,
        notify_shutdown: bool,
        outcome: Option<oneshot::Sender<LaunchOutcome>>,
    ) -> String {
        let id = gremlin.id.to_string();
        let corr_id = CorrId::new().with_run(&id);
        let common = launch_common(self, &mut gremlin);
        let cancel = common.cancel.clone().unwrap_or_else(CancelToken::new);
        gremlin.cancel_token = Some(Arc::clone(&cancel));

        let (go_tx, go_rx) = oneshot::channel::<()>();
        let task = spawn_run_task(
            Arc::clone(self),
            id.clone(),
            Arc::clone(&common.aborted),
            gremlin,
            resume_from,
            notify_shutdown,
            go_rx,
            None,
        );

        let initial = RunState {
            id: id.clone(),
            status: "running".to_string(),
            stage: stage_label.clone(),
            started_at: state::now_stamp(),
        };
        self.insert_run_entry(
            &id,
            cancel,
            Some(task),
            common.aborted,
            common.interactive,
            common.store,
            common.accounting,
            common.run_log,
            common.background_commands,
            initial,
            outcome,
        )
        .await;

        emit_corr_event(
            &corr_id,
            EventKind::RunStarted {
                definition: definition_name,
                stage: stage_label,
            },
        );

        let _ = go_tx.send(());
        id
    }

    /// Consume preparation authority, retaining exclusion through registration.
    pub(in crate::executor) async fn launch_claimed_child(
        self: &Arc<Self>,
        claim: InactiveRunClaim,
        mut gremlin: Gremlin,
    ) -> Result<LaunchResult, crate::executor::RunError> {
        if !Arc::ptr_eq(self, &claim.registry) || gremlin.id.as_str() != claim.id() {
            return Err(crate::executor::RunError::Message(
                "child preparation authority does not match registration".into(),
            ));
        }
        let id = claim.id().to_owned();
        let corr_id = CorrId::new().with_run(&id);
        let common = launch_common(self, &mut gremlin);
        let cancel = common.cancel.clone().unwrap_or_else(CancelToken::new);
        let definition_name = definition_name_from_tree(&common.store.state_tree());

        let (go_tx, go_rx) = oneshot::channel::<()>();
        let (child_tx, child_rx) = oneshot::channel();

        let task = spawn_run_task(
            Arc::clone(self),
            id.clone(),
            Arc::clone(&common.aborted),
            gremlin,
            None,
            /* notify_shutdown */ false,
            go_rx,
            Some(child_tx),
        );

        let initial = RunState {
            id: id.clone(),
            status: "running".to_string(),
            stage: "starting".to_string(),
            started_at: state::now_stamp(),
        };
        let state_rx = self
            .insert_run_entry(
                &id,
                cancel,
                Some(task),
                common.aborted,
                common.interactive,
                common.store,
                common.accounting,
                common.run_log,
                common.background_commands,
                initial,
                None,
            )
            .await;

        emit_corr_event(
            &corr_id,
            EventKind::RunStarted {
                definition: definition_name,
                stage: "starting".to_string(),
            },
        );

        drop(claim);
        let _ = go_tx.send(());
        Ok(LaunchResult { state_rx, child_rx })
    }

    /// Re-drive only a still-registered chat, preserving its run-owned resources.
    pub(crate) async fn redrive_chat_gremlin(
        &self,
        id: String,
        gremlin: Gremlin,
        cancel: Arc<CancelToken>,
    ) -> Option<Gremlin> {
        let mut runs = self.runs.write().await;
        let handle = runs.get_mut(&id)?;
        if has_active_producers(handle) {
            return None;
        }
        handle
            .store
            .patch(&[state::contracts::ACTIVE_INVOCATIONS.into()], &Map::new());
        handle.cancel = cancel;
        Some(gremlin)
    }

    /// Register a fresh chat.
    pub(crate) async fn register_chat_gremlin(
        self: &Arc<Self>,
        id: String,
        mut gremlin: Gremlin,
        cancel: Arc<CancelToken>,
    ) -> Gremlin {
        let corr_id = CorrId::new().with_run(&id);
        {
            let mut runs = self.runs.write().await;
            let common = launch_common(self, &mut gremlin);
            insert_run_entry_inner(
                &mut runs,
                id.clone(),
                cancel,
                None,
                common.aborted,
                common.interactive,
                common.store,
                common.accounting,
                common.run_log,
                common.background_commands,
                RunState {
                    id: id.clone(),
                    status: "running".to_string(),
                    stage: "chat".to_string(),
                    started_at: state::now_stamp(),
                },
            );
        }

        emit_corr_event(
            &corr_id,
            EventKind::RunStarted {
                definition: "chat".to_string(),
                stage: "chat".to_string(),
            },
        );

        gremlin
    }

    // ── Run completion (self-cleanup, called from spawned run tasks) ────

    /// Drain logs and persist terminal state before removing the run, then
    /// publish completion and check idle shutdown.
    pub(super) async fn handle_run_finished(
        self: &Arc<Self>,
        id: String,
        completion: RunCompletion,
        notify_shutdown: bool,
    ) {
        let result = completion.exit_code();
        let corr_id = CorrId::new().with_run(&id);
        let mut runs = self.runs.write().await;
        let Some(handle) = runs.get_mut(&id) else {
            // A stop won the race; it already published the terminal state.
            return;
        };

        // Keep liveness and terminal persistence behind the same map lock.
        // Observers must not resume a run while its completion writes are pending.
        handle.store.drain_writers().await;
        close_run_log(handle, &id).await;
        let publication = Gremlin::publish_terminal_state(handle.store.as_ref(), result);
        let outcome = if publication.is_ok() {
            LaunchOutcome::completed(completion)
        } else {
            LaunchOutcome::Failure
        };
        if let Some(tx) = handle.launch_outcome.take() {
            let _ = tx.send(outcome);
        }
        let handle = runs.remove(&id).expect("completed run remains registered");
        drop(runs);
        let _ = handle.state_tx.send(terminal_state(
            &id,
            if publication.is_ok() && result == 0 {
                "done"
            } else {
                "stopped"
            },
        ));

        match publication {
            Err(error) => {
                terminal_publication_failure(&id, &error);
            }
            Ok(()) => {
                let event = if result == 0 {
                    EventKind::RunCompleted { exit_code: 0 }
                } else {
                    EventKind::RunFailed {
                        exit_code: result,
                        error: None,
                    }
                };
                emit_corr_event(&corr_id, event);
            }
        }

        if notify_shutdown {
            self.check_idle();
        }
    }

    // ── Private helpers ─────────────────────────────────────────────────

    #[allow(clippy::too_many_arguments)]
    async fn insert_run_entry(
        &self,
        id: &str,
        cancel: Arc<CancelToken>,
        task: Option<tokio::task::JoinHandle<()>>,
        aborted: Arc<AtomicBool>,
        interactive: InteractiveHandle,
        store: StoreHandle,
        accounting: Arc<OnceLock<Arc<AccountingCollector>>>,
        run_log: Option<RunLog>,
        background_commands: Option<crate::clients::tools::BackgroundCommands>,
        initial_state: RunState,
        outcome: Option<oneshot::Sender<LaunchOutcome>>,
    ) -> watch::Receiver<RunState> {
        let mut runs = self.runs.write().await;
        let rx = insert_run_entry_inner(
            &mut runs,
            id.to_string(),
            cancel,
            task,
            aborted,
            interactive,
            store,
            accounting,
            run_log,
            background_commands,
            initial_state,
        );
        runs.get_mut(id).expect("registered launch").launch_outcome = outcome;
        rx
    }
}

/// Shared setup extracted from the three launch methods
/// (`launch_run`, `launch_claimed_child`, `register_chat_gremlin`).
struct LaunchCommon {
    cancel: Option<Arc<CancelToken>>,
    aborted: Arc<AtomicBool>,
    interactive: InteractiveHandle,
    store: StoreHandle,
    accounting: Arc<OnceLock<Arc<AccountingCollector>>>,
    run_log: Option<RunLog>,
    background_commands: Option<crate::clients::tools::BackgroundCommands>,
}

fn terminal_publication_failure(id: &str, error: &impl std::fmt::Display) -> String {
    let diagnostic = format!("failed to publish terminal state for gremlin {id}: {error}");
    log::error!("{diagnostic}");
    emit_corr_event(
        &CorrId::new().with_run(id),
        EventKind::RunFailed {
            exit_code: 1,
            error: Some(diagnostic.clone()),
        },
    );
    diagnostic
}

fn has_active_producers(handle: &mut RunHandle) -> bool {
    handle.producer_done.iter_mut().any(|receiver| {
        matches!(
            receiver.try_recv(),
            Err(oneshot::error::TryRecvError::Empty)
        )
    })
}

async fn close_run_log(handle: &mut RunHandle, id: &str) {
    if let Some(run_log) = handle.run_log.take() {
        if let Err(error) = run_log.close().await {
            log::error!("failed to close run log for {id}: {error}");
        }
    }
    crate::events::remove_run_log_level(id);
}

fn apply_persisted_log_level(gremlin: &Gremlin) {
    let value = gremlin.state.store_handle().read_field("log_level");
    let level = crate::events::RunLogLevel::from_json(value.as_ref())
        .ok()
        .flatten();
    if let Some(level) = level {
        crate::events::set_run_log_level(&gremlin.id, level);
    } else {
        crate::events::remove_run_log_level(&gremlin.id);
    }
}

fn launch_common(registry: &Arc<RunRegistry>, gremlin: &mut Gremlin) -> LaunchCommon {
    apply_persisted_log_level(gremlin);
    gremlin.runtime_config.registry = Some(Arc::clone(registry));
    let (interactive, run_log) = setup_gremlin_channels(gremlin);
    let store = gremlin.state.store_handle();
    let accounting = Arc::clone(&gremlin.accounting);
    let cancel = gremlin.cancel_token.clone();
    let aborted = Arc::new(AtomicBool::new(false));
    LaunchCommon {
        cancel,
        aborted,
        interactive,
        store,
        accounting,
        run_log: Some(run_log),
        background_commands: gremlin.background_commands.clone(),
    }
}

/// Spawn the task that owns a run's `Gremlin`, drives it to completion, and
/// reports the outcome back to the registry.
///
/// Extracted from `launch_run` / `launch_claimed_child` into a plain (non-async)
/// function on purpose: the task body awaits [`run_gremlin_task`], which can
/// transitively re-enter the registry through the parallel executor's
/// `launch_claimed_child`. Inlining the `tokio::spawn` inside an `async fn` makes that
/// recursion part of the enclosing opaque future's type, which rustc rejects
/// as a cycle (E0391) and cannot prove `Send`. Building the future in a
/// separate non-async frame keeps the cycle out of the registry's own
/// signature.
#[allow(clippy::too_many_arguments)]
fn spawn_run_task(
    registry: Arc<RunRegistry>,
    id: String,
    aborted: Arc<AtomicBool>,
    gremlin: Gremlin,
    resume_from: Option<String>,
    notify_shutdown: bool,
    go_rx: oneshot::Receiver<()>,
    child_tx: Option<oneshot::Sender<ChildResult>>,
) -> tokio::task::JoinHandle<()> {
    let fut: std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send>> =
        Box::pin(async move {
            if go_rx.await.is_err() {
                return;
            }
            let (mut result, gremlin) = run_gremlin_task(gremlin, resume_from.as_deref()).await;
            if let Some(tx) = child_tx {
                match std::panic::catch_unwind(std::panic::AssertUnwindSafe(move || {
                    gremlin.into_child_result()
                })) {
                    Ok(child_result) => {
                        let _ = tx.send(child_result);
                    }
                    Err(_) => {
                        drop(tx);
                        result = RunCompletion::Exit(1);
                    }
                }
            }
            if !aborted.load(Ordering::Relaxed) {
                registry
                    .handle_run_finished(id, result, notify_shutdown)
                    .await;
            }
        });
    tokio::spawn(fut)
}

/// Terminal `RunState` for a run that left the map.
fn terminal_state(id: &str, status: &str) -> RunState {
    RunState {
        id: id.to_string(),
        status: status.to_string(),
        stage: String::new(),
        started_at: String::new(),
    }
}

/// Shared run-map insertion.
#[allow(clippy::too_many_arguments)]
fn insert_run_entry_inner(
    runs: &mut HashMap<String, RunHandle>,
    id: String,
    cancel: Arc<CancelToken>,
    task: Option<tokio::task::JoinHandle<()>>,
    aborted: Arc<AtomicBool>,
    interactive: InteractiveHandle,
    store: StoreHandle,
    accounting: Arc<OnceLock<Arc<AccountingCollector>>>,
    run_log: Option<RunLog>,
    background_commands: Option<crate::clients::tools::BackgroundCommands>,
    initial_state: RunState,
) -> watch::Receiver<RunState> {
    let (state_tx, state_rx) = watch::channel(initial_state);
    runs.insert(
        id,
        RunHandle {
            launch_outcome: None,
            cancel,
            task,
            aborted,
            state_tx,
            interactive,
            store,
            accounting,
            producer_done: Vec::new(),
            background_commands,
            run_log,
        },
    );
    state_rx
}

#[cfg(test)]
mod chat_id_scan_tests {
    use super::*;

    #[test]
    fn scan_collects_only_chat_attempt_directories() {
        let root = tempfile::tempdir().unwrap();
        for name in ["chat-0001-0001", "chat-0001-0002", "chat-000a-9999"] {
            std::fs::create_dir(root.path().join(name)).unwrap();
        }
        for name in ["other-0001", "chat-0002-001", "chat-0003-abcd"] {
            std::fs::create_dir(root.path().join(name)).unwrap();
        }
        std::fs::write(root.path().join("chat-0004-0001"), b"").unwrap();
        assert_eq!(
            persisted_chat_ids(root.path()).unwrap(),
            HashSet::from(["chat-0001".to_string(), "chat-000a".to_string()])
        );
    }

    #[test]
    fn missing_root_is_empty_but_other_root_errors_propagate() {
        let root = tempfile::tempdir().unwrap();
        assert!(persisted_chat_ids(&root.path().join("missing"))
            .unwrap()
            .is_empty());
        let file = root.path().join("file");
        std::fs::write(&file, b"").unwrap();
        assert!(persisted_chat_ids(&file).is_err());
    }

    #[cfg(unix)]
    #[test]
    fn entry_metadata_errors_propagate() {
        use std::os::unix::fs::symlink;
        let root = tempfile::tempdir().unwrap();
        let link = root.path().join("chat-0001-0001");
        symlink("missing", &link).unwrap();
        assert!(persisted_chat_ids(root.path()).is_err());
        std::fs::remove_file(&link).unwrap();
        symlink("chat-0001-0001", &link).unwrap();
        assert!(persisted_chat_ids(root.path()).is_err());
    }
}

#[cfg(test)]
mod controller_claim_tests {
    use super::*;
    use std::sync::Barrier;

    #[test]
    fn simultaneous_claims_have_exactly_one_winner() {
        let (tx, _) = watch::channel(false);
        let registry = Arc::new(RunRegistry::new(tx));
        let start = Arc::new(Barrier::new(16));
        let finish = Arc::new(Barrier::new(16));
        let workers: Vec<_> = (0..16)
            .map(|_| {
                let registry = registry.clone();
                let start = start.clone();
                let finish = finish.clone();
                std::thread::spawn(move || {
                    start.wait();
                    let claim = registry.claim_controller("run", "stage");
                    let won = claim.is_ok();
                    if !won {
                        assert_eq!(claim.err(), Some("controller_busy"));
                    }
                    finish.wait();
                    won
                })
            })
            .collect();
        assert_eq!(
            workers
                .into_iter()
                .filter_map(|w| w.join().ok())
                .filter(|won| *won)
                .count(),
            1
        );
        assert!(registry.claim_controller("run", "stage").is_ok());
    }

    #[test]
    fn claims_are_exact_and_release_on_unwind() {
        let claims = ControllerClaims::default();
        let first = claims.claim("run", "stage").unwrap();
        let successor = claims.claim("run", "next").unwrap();
        let other_run = claims.claim("other", "stage").unwrap();
        assert!(claims.claim("run", "stage").is_err());
        drop(first);
        assert!(claims.claim("run", "stage").is_ok());
        drop((successor, other_run));
        let _ = std::panic::catch_unwind(|| {
            let _claim = claims.claim("run", "stage").unwrap();
            panic!("cancel controller");
        });
        assert!(claims.claim("run", "stage").is_ok());
    }

    #[test]
    fn stale_guard_cannot_release_replacement() {
        let claims = ControllerClaims::default();
        let stale = claims.claim("run", "stage").unwrap();
        claims.owners.lock().unwrap().remove(&stale.key);
        let replacement = claims.claim("run", "stage").unwrap();
        drop(stale);
        assert_eq!(claims.claim("run", "stage").err(), Some("controller_busy"));
        drop(replacement);
        assert!(claims.claim("run", "stage").is_ok());
    }
}

#[cfg(test)]
mod lifecycle_event_tests {
    use super::*;

    #[tokio::test]
    async fn chat_launch_and_finish_preserve_run_identity_and_terminal_payload() {
        let _sandbox = crate::test_support::Sandbox::new();
        for result in [0, 7, -1] {
            let root = tempfile::tempdir().unwrap();
            let model = crate::model_uri::ModelURI::parse("openai/echo").unwrap();
            let gremlin = super::super::chat::create_chat_gremlin(
                &format!("lifecycle-events-{result}"),
                &model,
                "helpful",
                root.path(),
                &HashMap::new(),
                std::sync::Arc::new(crate::config::Config::default()),
            )
            .unwrap();
            let id = gremlin.id.to_string();
            let corr_id = CorrId::new().with_run(&id);
            let (subscription, mut events) = crate::events::subscribe_run(&id);
            let (shutdown_tx, _) = watch::channel(false);
            let registry = Arc::new(RunRegistry::new(shutdown_tx));
            let _gremlin = registry
                .register_chat_gremlin(id.clone(), gremlin, CancelToken::new())
                .await;
            registry
                .handle_run_finished(id.clone(), RunCompletion::Exit(result), false)
                .await;

            drop(subscription);
            let mut started = 0;
            let mut finished = 0;
            while let crate::events::Recv::Event(event) =
                tokio::time::timeout(std::time::Duration::from_secs(5), events.recv())
                    .await
                    .expect("lifecycle event stream did not close")
            {
                assert_eq!(event.context(), &crate::events::EventContext::default());
                // Check the terminal variant against the requested result, not just its exit code.
                match event.kind() {
                    EventKind::RunStarted { definition, stage } => {
                        assert_eq!(event.corr_id(), &corr_id);
                        assert_eq!(definition, "chat");
                        assert_eq!(stage, "chat");
                        started += 1;
                    }
                    EventKind::RunCompleted { exit_code } => {
                        assert_eq!(event.corr_id(), &corr_id);
                        assert_eq!(result, 0);
                        assert_eq!(*exit_code, result);
                        finished += 1;
                    }
                    EventKind::RunFailed { exit_code, error } => {
                        assert_eq!(event.corr_id(), &corr_id);
                        assert_ne!(result, 0);
                        assert_eq!(*exit_code, result);
                        assert!(error.is_none());
                        finished += 1;
                    }
                    _ => {}
                }
            }
            assert_eq!(started, 1);
            assert_eq!(finished, 1);
        }
    }
}

#[cfg(test)]
mod accounting_barrier_tests {
    use super::*;

    #[tokio::test]
    async fn stop_waits_for_external_chat_producer_without_holding_registry_lock() {
        let _sandbox = crate::test_support::Sandbox::new();
        let root = tempfile::tempdir().unwrap();
        let model = crate::model_uri::ModelURI::parse("openai/echo").unwrap();
        let gremlin = super::super::chat::create_chat_gremlin(
            "accounting-chat-barrier",
            &model,
            "helpful",
            root.path(),
            &HashMap::new(),
            std::sync::Arc::new(crate::config::Config::default()),
        )
        .unwrap();
        let (shutdown, _) = watch::channel(false);
        let registry = Arc::new(RunRegistry::new(shutdown));
        let id = gremlin.id.to_string();
        let cancel = CancelToken::new();
        let _gremlin = registry
            .register_chat_gremlin(id.clone(), gremlin, cancel.clone())
            .await;
        let mut state = registry
            .runs
            .read()
            .await
            .get(&id)
            .unwrap()
            .state_tx
            .subscribe();
        let turn = CancelToken::new();
        let done_tx = registry
            .admit_chat_turn(&id, &cancel, turn.clone())
            .await
            .unwrap();
        assert!(
            !registry
                .restore_chat_turn_cancel(&id, &CancelToken::new(), cancel.clone())
                .await
        );
        assert!(
            registry
                .restore_chat_turn_cancel(&id, &turn, cancel.clone())
                .await
        );
        // Restoring the token cannot admit another turn before cleanup exits.
        assert!(registry
            .admit_chat_turn(&id, &cancel, CancelToken::new())
            .await
            .is_none());
        drop(done_tx);
        let done_tx = registry
            .admit_chat_turn(&id, &cancel, turn.clone())
            .await
            .unwrap();
        let last_done_tx = done_tx.clone();
        let stopping = {
            let registry = registry.clone();
            let id = id.clone();
            tokio::spawn(async move { registry.stop_run(&id).await })
        };
        turn.cancelled().await;
        assert!(!stopping.is_finished());
        assert_eq!(state.borrow().status, "running");
        // Also proves stop released its map lock before awaiting the producer.
        assert!(!registry.contains_run(&id).await);
        assert!(registry
            .admit_chat_turn(&id, &cancel, CancelToken::new())
            .await
            .is_none());
        drop(done_tx);
        assert!(!stopping.is_finished());
        assert_eq!(state.borrow().status, "running");
        drop(last_done_tx); // panic/abort releases the barrier by sender destruction.
        tokio::time::timeout(std::time::Duration::from_secs(2), stopping)
            .await
            .unwrap()
            .unwrap();
        state.changed().await.unwrap();
        assert_eq!(state.borrow().status, "stopped");
    }

    #[tokio::test]
    async fn stop_drains_aborted_branch_publication_before_finished_marker() {
        let sandbox = crate::test_support::Sandbox::new();
        let gremlin = super::super::chat::create_chat_gremlin(
            "marker-blocking-branch",
            &crate::model_uri::ModelURI::parse("openai/true").unwrap(),
            "helpful",
            sandbox.path(),
            &Default::default(),
            std::sync::Arc::new(crate::config::Config::default()),
        )
        .unwrap();
        let id = gremlin.id.to_string();
        let root = gremlin.state.state_dir();
        let store = gremlin.state.store_handle();
        store
            .cursor_enter(&[], serde_json::json!({"type":"branch","done":false}))
            .unwrap();
        let lock = crate::executor::state::acquire_lock(&root.join("registry.json")).unwrap();
        let (shutdown, _) = watch::channel(false);
        let registry = Arc::new(RunRegistry::new(shutdown));
        let cancel = crate::clients::CancelToken::new();
        let _gremlin = registry
            .register_chat_gremlin(id.clone(), gremlin, cancel.clone())
            .await;
        let task = {
            let store = store.clone();
            tokio::spawn(async move {
                let local = crate::executor::state::FileSystemStateStore::create(
                    "local",
                    &Map::new(),
                    true,
                )
                .unwrap();
                local
                    .commit("artifact://out", "https://output")
                    .await
                    .unwrap();
                store
                    .publish_branch_outputs(&local, &[], "branch")
                    .await
                    .unwrap();
            })
        };
        registry.runs.write().await.get_mut(&id).unwrap().task = Some(task);
        tokio::time::timeout(std::time::Duration::from_secs(5), async {
            while !std::fs::read_dir(root.join("artifacts"))
                .unwrap()
                .flatten()
                .any(|e| e.file_name().to_string_lossy().starts_with("publication-"))
            {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        let stopping = registry.stop_run(&id);
        tokio::pin!(stopping);
        assert!(futures::poll!(&mut stopping).is_pending());
        assert!(cancel.is_cancelled());
        // Cancellation during staging can finish immediately. If the worker
        // already reached flock, stop must wait until it can unwind.
        let stopped =
            tokio::time::timeout(std::time::Duration::from_millis(50), &mut stopping).await;
        if stopped.is_err() {
            assert!(!root.join("finished").exists());
        }
        // Check cleanup while the lock is still held if stop finished early.
        let has_staging = || {
            std::fs::read_dir(root.join("artifacts"))
                .unwrap()
                .flatten()
                .any(|e| e.file_name().to_string_lossy().starts_with("publication-"))
        };
        if stopped.is_ok() {
            assert!(!has_staging());
        }
        drop(lock);
        if stopped.is_err() {
            stopping.await.unwrap();
        }
        assert!(root.join("finished").exists());
        assert_eq!(store.state_tree()["cursor"]["done"], false);
        assert!(!store.is_registered("artifact://branch/out").await);
        assert!(!has_staging());
    }
    #[tokio::test]
    async fn stop_joins_producer_before_publishing_terminal() {
        let _sandbox = crate::test_support::Sandbox::new();
        struct OnDrop(Arc<AtomicBool>);
        impl Drop for OnDrop {
            fn drop(&mut self) {
                self.0.store(true, Ordering::SeqCst);
            }
        }

        let root = tempfile::tempdir().unwrap();
        let model = crate::model_uri::ModelURI::parse("openai/echo").unwrap();
        let gremlin = super::super::chat::create_chat_gremlin(
            "accounting-stop-barrier",
            &model,
            "helpful",
            root.path(),
            &HashMap::new(),
            std::sync::Arc::new(crate::config::Config::default()),
        )
        .unwrap();
        let (shutdown, _) = watch::channel(false);
        let registry = Arc::new(RunRegistry::new(shutdown));
        let id = gremlin.id.to_string();
        let _gremlin = registry
            .register_chat_gremlin(id.clone(), gremlin, CancelToken::new())
            .await;
        let dropped = Arc::new(AtomicBool::new(false));
        let guard = OnDrop(dropped.clone());
        let task = tokio::spawn(async move {
            let _guard = guard;
            std::future::pending::<()>().await;
        });
        let mut state = {
            let mut runs = registry.runs.write().await;
            let handle = runs.get_mut(&id).unwrap();
            handle.task = Some(task);
            handle.state_tx.subscribe()
        };
        tokio::time::timeout(std::time::Duration::from_secs(2), registry.stop_run(&id))
            .await
            .unwrap()
            .unwrap();
        assert!(dropped.load(Ordering::SeqCst));
        state.changed().await.unwrap();
        assert_eq!(state.borrow().status, "stopped");
        assert!(!registry.contains_run(&id).await);
    }
}
