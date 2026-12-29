//! Lock-protected run registry with connection and stop-work liveness.
//!
//! Replaces the single-threaded actor (`actor.rs`). All run-map, connection,
//! id-lock, and chat-id state lives in a shared `RunRegistry` behind
//! `Arc<tokio::sync::RwLock<..>>` plus atomic liveness counters.
//!
//! Operations that spawn tasks (launch and stop) take `&Arc<Self>` to clone the
//! Arc into spawned tasks. Read-only ops take `&self`.

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use tokio::sync::{oneshot, watch, RwLock};

use crate::clients::cancel::CancelToken;
use crate::clients::interactive::InteractiveHandle;
use crate::executor::gremlin::{
    validate_gremlin_id, ChildResult, Gremlin, GremlinStatus, GremlinView, PersistedStop,
    ReadyPipeline, TerminalOwner,
};
use crate::executor::run::RunCompletion;
use crate::executor::state;
use crate::executor::RunError;

use super::lifecycle::reap_client_for;
use super::lifecycle::{run_gremlin_task, setup_gremlin_channels};
#[cfg(test)]
use super::pending_scope::PendingScopeGuard;
use super::pending_scope::PendingScopes;
use crate::events::{emit_corr_event, CorrId, EventKind};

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

#[derive(Clone, Copy)]
enum RunKind {
    Chat,
    NonChat,
}

pub(crate) struct RunHandle {
    kind: RunKind,
    /// First launch outcome only; never transferred to a resumed attempt.
    launch_outcome: Option<oneshot::Sender<LaunchOutcome>>,
    pub cancel: Arc<CancelToken>,
    pub background_commands: Option<crate::clients::tools::BackgroundCommands>,
    pub task: Option<tokio::task::JoinHandle<()>>,
    pub aborted: Arc<AtomicBool>,
    producer_done: Vec<oneshot::Receiver<()>>,
    #[allow(dead_code)]
    pub state_tx: watch::Sender<RunState>,
    /// Interactive handle (supervisor → agent loop).
    interactive: InteractiveHandle,
    /// Exclusive authority for registered terminal completion.
    owner: TerminalOwner,
}

/// Live input capability classified by its registration.
pub(super) enum LiveInput {
    Chat(InteractiveHandle),
    NonChat(InteractiveHandle),
}

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub(crate) struct RunState {
    pub id: String,
    pub status: String,
    pub stage: String,
    pub started_at: String,
}

// ── Stop result ─────────────────────────────────────────────────────────

/// Terminal publication result and exact recorded model after live-run cleanup.
#[derive(Debug)]
pub(crate) enum StoppedRun {
    Published { model: String },
    PublicationFailed { model: String, message: String },
    ModelReadFailed { message: String },
}

pub(super) enum ControlStop {
    Live(StoppedRun),
    Persisted(PersistedStop),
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

/// Exclusion for one run ID, held by whoever is about to open or register a
/// writable `Gremlin` for that ID. See "Run-ID exclusion" in the executor AGENTS.md.
pub(in crate::executor) type IdLock = tokio::sync::OwnedMutexGuard<()>;

/// Pins live membership while a session parks its chat worker.
/// Keep this lease only through the synchronous session mutation, never teardown.
pub(super) struct LiveMembership<'a> {
    _guard: tokio::sync::RwLockReadGuard<'a, HashMap<String, RunHandle>>,
}

enum ObservedStop {
    Absent,
    LostRace,
    Live(StoppedRun),
}

#[derive(Clone, Copy)]
enum StopEffects {
    Plain,
    Child,
    Retirement,
    Control,
}

impl StopEffects {
    fn complete(self, id: &str, stopped: &StoppedRun) {
        let model = match stopped {
            StoppedRun::Published { model } | StoppedRun::PublicationFailed { model, .. } => model,
            StoppedRun::ModelReadFailed { .. } => return,
        };
        if !matches!(self, Self::Plain) {
            reap_client_for(id, model);
        }
        if matches!(self, Self::Control | Self::Retirement)
            && matches!(stopped, StoppedRun::Published { .. })
        {
            emit_corr_event(&CorrId::new().with_run(id), EventKind::RunStopped {});
        }
    }
}

struct StopWork {
    registry: Arc<RunRegistry>,
}

impl Drop for StopWork {
    fn drop(&mut self) {
        self.registry.in_flight_stops.fetch_sub(1, Ordering::SeqCst);
        self.registry.check_idle();
    }
}

// ── RunRegistry ─────────────────────────────────────────────────────────

/// Shared registry owning the run map, connection counter, per-id locks, and
/// chat-id sequence.
pub(crate) struct RunRegistry {
    /// Live runs (the old `RUN_MAP`). Guarded by a `RwLock`.
    runs: RwLock<HashMap<String, RunHandle>>,
    /// Open control/session connections (the old `CONNECTION_COUNT`).
    connection_count: AtomicUsize,
    in_flight_stops: AtomicUsize,
    /// Prompts the accept loop to recheck idle state; repeated sends notify again.
    shutdown_tx: watch::Sender<bool>,
    /// Per-run-ID mutexes; the only exclusion between writers of one run.
    id_locks: RwLock<HashMap<String, Arc<tokio::sync::Mutex<()>>>>,
    /// Monotonic counter for `chat-{seq:04x}` ids.
    chat_seq: RwLock<usize>,
    /// Live pending-output scopes (in memory only, never serialized).
    pending_scopes: PendingScopes,
    controller_claims: ControllerClaims,
}

impl RunRegistry {
    /// Create a new registry.
    pub(crate) fn new(shutdown_tx: watch::Sender<bool>) -> Self {
        Self {
            runs: RwLock::new(HashMap::new()),
            connection_count: AtomicUsize::new(0),
            in_flight_stops: AtomicUsize::new(0),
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
        self.idle_with_runs(&runs)
    }

    /// Notify idle only without connections, registrations or stop work.
    /// Retry map contention so a single missed check cannot strand the daemon.
    pub(crate) fn check_idle(self: &Arc<Self>) {
        if self.connection_count.load(Ordering::Relaxed) == 0 {
            if let Ok(runs) = self.runs.try_read() {
                if self.idle_with_runs(&runs) {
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
                let runs = this.runs.read().await;
                if this.idle_with_runs(&runs) {
                    let _ = this.shutdown_tx.send(true);
                }
            });
        }
    }

    fn idle_with_runs(&self, runs: &HashMap<String, RunHandle>) -> bool {
        self.connection_count.load(Ordering::Relaxed) == 0
            && runs.is_empty()
            && self.in_flight_stops.load(Ordering::SeqCst) == 0
    }

    // ── Run map — read ops ──────────────────────────────────────────────

    pub(crate) async fn contains_run(&self, id: &str) -> bool {
        self.runs.read().await.contains_key(id)
    }

    pub(crate) async fn get_run_view(
        &self,
        id: &str,
    ) -> Option<GremlinView<Result<GremlinStatus, RunError>>> {
        let observation = {
            let runs = self.runs.read().await;
            runs.get(id).map(|handle| handle.owner.capture())
        }?;
        Some(observation.project())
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

    pub(super) async fn get_live_input(&self, id: &str) -> Option<LiveInput> {
        let runs = self.runs.read().await;
        let run = runs.get(id)?;
        let interactive = run.interactive.clone();
        Some(match run.kind {
            RunKind::Chat => LiveInput::Chat(interactive),
            RunKind::NonChat => LiveInput::NonChat(interactive),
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
    pub(in crate::executor) async fn acquire_id_lock(&self, id: &str) -> IdLock {
        let lock = {
            let mut locks = self.id_locks.write().await;
            locks
                .entry(id.to_string())
                .or_insert_with(|| Arc::new(tokio::sync::Mutex::new(())))
                .clone()
        };
        lock.lock_owned().await
    }

    /// Lock `id` and require that no live registration exists for it.
    pub(in crate::executor) async fn lock_inactive(&self, id: &str) -> Option<IdLock> {
        let lock = self.acquire_id_lock(id).await;
        (!self.contains_run(id).await).then_some(lock)
    }

    async fn lock_for_mutation(
        &self,
        id: &str,
        live_error: impl FnOnce() -> String,
    ) -> Result<IdLock, String> {
        self.lock_inactive(id).await.ok_or_else(live_error)
    }

    pub(crate) async fn put_artifact(
        self: &Arc<Self>,
        id: &str,
        artifact: &str,
        content: &str,
    ) -> Result<(), String> {
        let _lock = self
            .lock_for_mutation(id, || {
                format!("gremlin {id} is running — cannot write artifacts to an active gremlin")
            })
            .await?;
        Gremlin::put_finished_artifact(id, artifact, content).await
    }

    /// Publish and register a resume while holding the run's ID lock.
    pub(super) async fn resume_run(
        self: &Arc<Self>,
        id: &str,
        requested_stage: Option<String>,
    ) -> Result<String, String> {
        let lock = self
            .lock_for_mutation(id, || format!("gremlin {id} is already running"))
            .await?;
        let (gremlin, resume_stage, definition_name) =
            Gremlin::prepare_resume(id, requested_stage).await?;
        self.launch_locked(
            lock,
            gremlin,
            resume_stage.clone(),
            None,
            definition_name,
            true,
            None,
        )
        .await?;
        Ok(resume_stage)
    }

    pub(crate) async fn remove_run(self: &Arc<Self>, id: &str, purge: bool) -> Result<(), String> {
        let _lock = self
            .lock_for_mutation(id, || {
                format!("gremlin {id} is running — use `gremlins stop {id}` first")
            })
            .await?;
        Gremlin::remove(id, purge).await?;
        emit_corr_event(&CorrId::new().with_run(id), EventKind::RunRemoved {});
        Ok(())
    }

    // ── Chat ids ────────────────────────────────────────────────────────

    /// Allocate a unique `chat-{seq:04x}` id absent from live runs and disk.
    /// The monotonic sequence reserves identity only; no run or disk state is
    /// created. Sessions own the returned ID through their `chat_ids`.
    pub(super) async fn reserve_chat_id(&self) -> Result<String, String> {
        let persisted = tokio::task::spawn_blocking(|| state::occupied_families("chat-"))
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
                .owner
                .persist_log_level(level)
                .map_err(|error| format!("failed to persist log level for {id}: {error}"))?;
            crate::events::set_run_log_level(id, level);
        }
        Ok((previous, requested))
    }

    // ── Stop ────────────────────────────────────────────────────────────

    /// Stop a live run, or record a stop on a persisted run nobody is running.
    pub(super) async fn stop_for_control(self: &Arc<Self>, id: &str) -> ControlStop {
        let lock = self.acquire_id_lock(id).await;
        match self.take_stop(id, lock, None, StopEffects::Control).await {
            Ok(task) => ControlStop::Live(task.await.expect("registry stop cleanup task failed")),
            Err(lock) => {
                let stopped = Gremlin::stop_orphan(id);
                drop(lock);
                ControlStop::Persisted(stopped)
            }
        }
    }

    /// Remove membership, cancel/join tasks and admitted turns, stop commands,
    /// flush accounting, drain writers/logs, then publish terminal state.
    /// Returns `None` on initial absence or if the observed registration lost a race.
    pub(crate) async fn stop_run(self: &Arc<Self>, id: &str) -> Option<StoppedRun> {
        match self.stop_observed(id, StopEffects::Plain).await {
            ObservedStop::Live(stopped) => Some(stopped),
            ObservedStop::Absent | ObservedStop::LostRace => None,
        }
    }

    async fn stop_observed(self: &Arc<Self>, id: &str, effects: StopEffects) -> ObservedStop {
        let identity = {
            let runs = self.runs.read().await;
            runs.get(id).map(|handle| handle.aborted.clone())
        };
        let Some(identity) = identity else {
            return ObservedStop::Absent;
        };
        self.stop_registration(id, &identity, effects).await
    }

    async fn stop_registration(
        self: &Arc<Self>,
        id: &str,
        identity: &Arc<AtomicBool>,
        effects: StopEffects,
    ) -> ObservedStop {
        let lock = self.acquire_id_lock(id).await;
        match self.take_stop(id, lock, Some(identity), effects).await {
            Ok(task) => ObservedStop::Live(task.await.expect("registry stop cleanup task failed")),
            Err(_) => ObservedStop::LostRace,
        }
    }

    /// Removal, work admission, cancellation and task transfer have no intervening await.
    /// The ID lock is held until terminal publication finishes.
    async fn take_stop(
        self: &Arc<Self>,
        id: &str,
        lock: IdLock,
        identity: Option<&Arc<AtomicBool>>,
        effects: StopEffects,
    ) -> Result<tokio::task::JoinHandle<StoppedRun>, IdLock> {
        let mut runs = self.runs.write().await;
        let matches = runs.get(id).is_some_and(|handle| {
            identity.is_none_or(|identity| Arc::ptr_eq(identity, &handle.aborted))
        });
        if !matches {
            return Err(lock);
        }
        let handle = runs.remove(id).expect("observed registration");
        self.in_flight_stops.fetch_add(1, Ordering::SeqCst);
        let work = StopWork {
            registry: self.clone(),
        };
        drop(runs);
        handle.aborted.store(true, Ordering::Relaxed);
        handle.cancel.cancel();
        if let Some(task) = &handle.task {
            task.abort();
        }
        let id = id.to_owned();
        Ok(tokio::spawn(async move {
            let stopped = Self::finish_stop(&id, handle).await;
            effects.complete(&id, &stopped);
            drop(lock);
            drop(work);
            stopped
        }))
    }

    async fn finish_stop(id: &str, mut handle: RunHandle) -> StoppedRun {
        if let Some(task) = handle.task.take() {
            if let Err(error) = task.await {
                if !error.is_cancelled() {
                    handle.owner.record_error(&error.to_string());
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
        handle.owner.flush_accounting().await;
        let model = handle.owner.recorded_model();
        let publication = handle.owner.finish(1).await.publication.map(|_| ());
        let _ = handle.state_tx.send(terminal_state(id, "stopped"));
        if let Some(tx) = handle.launch_outcome.take() {
            let _ = tx.send(if publication.is_ok() {
                LaunchOutcome::Stopped
            } else {
                LaunchOutcome::Failure
            });
        }

        let publication = publication.map_err(|error| terminal_publication_failure(id, &error));
        match model {
            Ok(model) => {
                let model = model.unwrap_or_default();
                match publication {
                    Ok(()) => StoppedRun::Published { model },
                    Err(message) => StoppedRun::PublicationFailed { model, message },
                }
            }
            Err(error) => {
                let diagnostic = format!("failed to read model for stopped gremlin {id}: {error}");
                log::error!("{diagnostic}");
                let message = match publication {
                    Ok(()) => diagnostic,
                    Err(publication) => format!("{publication}; {diagnostic}"),
                };
                StoppedRun::ModelReadFailed { message }
            }
        }
    }

    /// Retirement alone may inspect an initially absent run, under its ID lock.
    pub(super) async fn stop_for_retirement(self: &Arc<Self>, id: &str) {
        if !matches!(
            self.stop_observed(id, StopEffects::Retirement).await,
            ObservedStop::Absent
        ) {
            return;
        }
        if let Some(_lock) = self.lock_inactive(id).await {
            if let Ok(view) = GremlinView::from(id) {
                reap_client_for(id, &view.status_view().model);
            }
        }
    }

    // ── Launch (require &Arc<Self> so we can clone into spawned tasks) ──

    #[allow(clippy::too_many_arguments)]
    pub(super) async fn launch_ready_with_outcome(
        self: &Arc<Self>,
        ready: ReadyPipeline,
        stage_label: String,
        resume_from: Option<String>,
        definition_name: String,
        notify_shutdown: bool,
        outcome: Option<oneshot::Sender<LaunchOutcome>>,
    ) -> Result<String, String> {
        let (gremlin, lock) = ready.into_parts();
        self.launch_locked(
            lock,
            gremlin,
            stage_label,
            resume_from,
            definition_name,
            notify_shutdown,
            outcome,
        )
        .await
    }

    /// Register a top-level run, releasing its ID lock once it is live.
    #[allow(clippy::too_many_arguments)]
    pub(in crate::executor) async fn launch_locked(
        self: &Arc<Self>,
        lock: IdLock,
        mut gremlin: Gremlin,
        stage_label: String,
        resume_from: Option<String>,
        definition_name: String,
        notify_shutdown: bool,
        outcome: Option<oneshot::Sender<LaunchOutcome>>,
    ) -> Result<String, String> {
        let mut runs = self.runs.write().await;
        let id = gremlin.id().to_string();
        if runs.contains_key(&id) {
            return Err(format!("gremlin {id} is already running"));
        }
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
            started_at: crate::core::clock::now_stamp(),
        };
        insert_run_entry_inner(
            &mut runs,
            id.clone(),
            cancel,
            Some(task),
            common.aborted,
            common.interactive,
            common.owner,
            common.background_commands,
            RunKind::NonChat,
            initial,
        );
        runs.get_mut(&id).expect("registered launch").launch_outcome = outcome;
        drop(runs);

        emit_corr_event(
            &corr_id,
            EventKind::RunStarted {
                definition: definition_name,
                stage: stage_label,
            },
        );

        drop(lock);
        let _ = go_tx.send(());
        Ok(id)
    }

    /// Register a parallel child, releasing its ID lock once it is live.
    /// The lock is shared with the child's preparation so detached storage work
    /// that outlives a cancelled preparation still excludes the ID.
    pub(in crate::executor) async fn launch_child(
        self: &Arc<Self>,
        lock: Arc<IdLock>,
        mut gremlin: Gremlin,
    ) -> (LaunchResult, ChildStop) {
        let id = gremlin.id().to_string();
        let corr_id = CorrId::new().with_run(&id);
        let mut runs = self.runs.write().await;
        let common = launch_common(self, &mut gremlin);
        let stop = ChildStop {
            registry: Arc::clone(self),
            id: id.clone(),
            identity: Arc::clone(&common.aborted),
        };
        let cancel = common.cancel.clone().unwrap_or_else(CancelToken::new);
        let definition_name = common.owner.definition_name();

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
            started_at: crate::core::clock::now_stamp(),
        };
        let state_rx = insert_run_entry_inner(
            &mut runs,
            id.clone(),
            cancel,
            Some(task),
            common.aborted,
            common.interactive,
            common.owner,
            common.background_commands,
            RunKind::NonChat,
            initial,
        );
        drop(runs);

        emit_corr_event(
            &corr_id,
            EventKind::RunStarted {
                definition: definition_name,
                stage: "starting".to_string(),
            },
        );

        drop(lock);
        let _ = go_tx.send(());
        (LaunchResult { state_rx, child_rx }, stop)
    }

    /// Re-drive only a still-registered chat, preserving its run-owned resources.
    pub(super) async fn redrive_chat_gremlin(
        &self,
        id: &str,
        gremlin: Gremlin,
        cancel: Arc<CancelToken>,
    ) -> Option<Gremlin> {
        if gremlin.id().as_str() != id {
            return None;
        }
        let mut runs = self.runs.write().await;
        let handle = runs.get_mut(id)?;
        if has_active_producers(handle) {
            return None;
        }
        handle.owner.clear_stale_active_invocations();
        handle.cancel = cancel;
        Some(gremlin)
    }

    /// Register a fresh chat. The caller holds the chat's ID lock.
    /// Membership stays pinned while the session parks the returned worker.
    pub(super) async fn register_chat(
        self: &Arc<Self>,
        mut gremlin: Gremlin,
        cancel: Arc<CancelToken>,
    ) -> Option<(Gremlin, LiveMembership<'_>)> {
        let id = gremlin.id().to_string();
        let mut runs = self.runs.write().await;
        if runs.contains_key(&id) {
            return None;
        }
        Self::insert_chat(self, &mut runs, &id, &mut gremlin, cancel);
        let membership = LiveMembership {
            _guard: tokio::sync::RwLockWriteGuard::downgrade(runs),
        };
        Some((gremlin, membership))
    }

    fn insert_chat(
        registry: &Arc<Self>,
        runs: &mut HashMap<String, RunHandle>,
        id: &str,
        gremlin: &mut Gremlin,
        cancel: Arc<CancelToken>,
    ) {
        gremlin.clear_stale_active_invocations();
        let common = launch_common(registry, gremlin);
        insert_run_entry_inner(
            runs,
            id.to_owned(),
            cancel,
            None,
            common.aborted,
            common.interactive,
            common.owner,
            common.background_commands,
            RunKind::Chat,
            RunState {
                id: id.to_owned(),
                status: "running".into(),
                stage: "chat".into(),
                started_at: crate::core::clock::now_stamp(),
            },
        );
        emit_corr_event(
            &CorrId::new().with_run(id),
            EventKind::RunStarted {
                definition: "chat".into(),
                stage: "chat".into(),
            },
        );
    }

    #[cfg(test)]
    pub(in crate::executor) async fn register_chat_for_test(
        self: &Arc<Self>,
        gremlin: Gremlin,
        cancel: Arc<CancelToken>,
    ) -> Gremlin {
        let _lock = self.acquire_id_lock(gremlin.id().as_str()).await;
        let (gremlin, membership) = self
            .register_chat(gremlin, cancel)
            .await
            .expect("fixture chat is not yet registered");
        drop(membership);
        gremlin
    }

    #[cfg(test)]
    pub(super) async fn register_pipeline_input_for_test(
        self: &Arc<Self>,
        mut gremlin: Gremlin,
        cancel: Arc<CancelToken>,
    ) -> Gremlin {
        let id = gremlin.id().to_string();
        let _lock = self.acquire_id_lock(&id).await;
        let mut runs = self.runs.write().await;
        assert!(!runs.contains_key(&id), "fixture run is not yet registered");
        let common = launch_common(self, &mut gremlin);
        insert_run_entry_inner(
            &mut runs,
            id.clone(),
            cancel,
            None,
            common.aborted,
            common.interactive,
            common.owner,
            common.background_commands,
            RunKind::NonChat,
            RunState {
                id,
                status: "running".into(),
                stage: "build".into(),
                started_at: crate::core::clock::now_stamp(),
            },
        );
        gremlin
    }

    // ── Run completion (self-cleanup, called from spawned run tasks) ────

    /// Remove the winning run and persist terminal state under the map lock,
    /// then publish completion and check idle shutdown.
    pub(super) async fn handle_run_finished(
        self: &Arc<Self>,
        id: String,
        completion: RunCompletion,
        notify_shutdown: bool,
    ) {
        let corr_id = CorrId::new().with_run(&id);
        let mut runs = self.runs.write().await;
        let Some(mut handle) = runs.remove(&id) else {
            // A stop won the race and owns pending terminal publication.
            return;
        };

        // Keep liveness and terminal persistence behind the same map lock.
        // Observers must not resume a run while its completion writes are pending.
        let publication = handle
            .owner
            .finish(completion.exit_code())
            .await
            .publication;
        let outcome = match &publication {
            Ok(code) if *code == completion.exit_code() => LaunchOutcome::completed(completion),
            _ => LaunchOutcome::Failure,
        };
        if let Some(tx) = handle.launch_outcome.take() {
            let _ = tx.send(outcome);
        }
        drop(runs);
        let _ = handle.state_tx.send(terminal_state(
            &id,
            if matches!(publication, Ok(0)) {
                "done"
            } else {
                "stopped"
            },
        ));

        match publication {
            Err(error) => {
                terminal_publication_failure(&id, &error);
            }
            Ok(0) => emit_corr_event(&corr_id, EventKind::RunCompleted { exit_code: 0 }),
            Ok(code) => emit_corr_event(
                &corr_id,
                EventKind::RunFailed {
                    exit_code: code,
                    error: None,
                },
            ),
        }

        if notify_shutdown {
            self.check_idle();
        }
    }
}

/// Launch-bound stop authority, independent of child result observation.
pub(in crate::executor) struct ChildStop {
    registry: Arc<RunRegistry>,
    id: String,
    identity: Arc<AtomicBool>,
}

impl ChildStop {
    pub(in crate::executor) async fn stop_and_reap(&self) {
        let matches = {
            let runs = self.registry.runs.read().await;
            runs.get(&self.id)
                .is_some_and(|handle| Arc::ptr_eq(&self.identity, &handle.aborted))
        };
        if matches {
            self.registry
                .stop_registration(&self.id, &self.identity, StopEffects::Child)
                .await;
        }
    }
}

/// Shared synchronous setup under the registration map guard.
/// Subscription and terminal transfer precede membership, unlock, event and go.
/// Extracted from the three launch methods
/// (`launch_locked`, `launch_child`, `register_chat`).
struct LaunchCommon {
    cancel: Option<Arc<CancelToken>>,
    aborted: Arc<AtomicBool>,
    interactive: InteractiveHandle,
    owner: TerminalOwner,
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

fn apply_persisted_log_level(gremlin: &Gremlin) {
    let level = gremlin.persisted_log_level();
    if let Some(level) = level {
        crate::events::set_run_log_level(gremlin.id(), level);
    } else {
        crate::events::remove_run_log_level(gremlin.id());
    }
}

fn launch_common(registry: &Arc<RunRegistry>, gremlin: &mut Gremlin) -> LaunchCommon {
    apply_persisted_log_level(gremlin);
    gremlin.runtime_config.registry = Some(Arc::clone(registry));
    let (interactive, _) = setup_gremlin_channels(gremlin);
    let owner = gremlin.transfer_registered_completion();
    let cancel = gremlin.cancel_token.clone();
    let aborted = Arc::new(AtomicBool::new(false));
    LaunchCommon {
        cancel,
        aborted,
        interactive,
        owner,
        background_commands: gremlin.background_commands.clone(),
    }
}

/// Spawn the task that owns a run's `Gremlin`, drives it to completion, and
/// reports the outcome back to the registry.
///
/// Extracted from top-level launch / `launch_child` into a plain (non-async)
/// function on purpose: the task body awaits [`run_gremlin_task`], which can
/// transitively re-enter the registry through the parallel executor's
/// `launch_child`. Inlining the `tokio::spawn` inside an `async fn` makes that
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
    owner: TerminalOwner,
    background_commands: Option<crate::clients::tools::BackgroundCommands>,
    kind: RunKind,
    initial_state: RunState,
) -> watch::Receiver<RunState> {
    let (state_tx, state_rx) = watch::channel(initial_state);
    runs.insert(
        id,
        RunHandle {
            kind,
            launch_outcome: None,
            cancel,
            task,
            aborted,
            state_tx,
            interactive,
            owner,
            producer_done: Vec::new(),
            background_commands,
        },
    );
    state_rx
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
        for (result, close_fails) in [(0, false), (7, false), (-1, false), (0, true)] {
            let root = tempfile::tempdir().unwrap();
            let model = crate::model_uri::ModelURI::parse("openai/echo").unwrap();
            let (shutdown, _) = watch::channel(false);
            let registry = Arc::new(RunRegistry::new(shutdown));
            let chat_id = registry.reserve_chat_id().await.unwrap();
            let gremlin = crate::executor::gremlin::Gremlin::init_chat(
                &chat_id,
                &model,
                "helpful",
                root.path(),
                &HashMap::new(),
                std::sync::Arc::new(crate::config::Config::default()),
            )
            .unwrap();
            let id = gremlin.id().to_string();
            let corr_id = CorrId::new().with_run(&id);
            let (subscription, mut events) = crate::events::subscribe_run(&id);
            let _gremlin = registry
                .register_chat_for_test(gremlin, CancelToken::new())
                .await;
            let (receipt_tx, receipt_rx) = oneshot::channel();
            let state = {
                let mut runs = registry.runs.write().await;
                let handle = runs.get_mut(&id).unwrap();
                handle.launch_outcome = Some(receipt_tx);
                handle.state_tx.subscribe()
            };
            let _fault = close_fails.then(|| {
                crate::executor::gremlin::obstruct(&id, crate::executor::state::StoredObject::Log)
            });
            if close_fails {
                emit_corr_event(&corr_id, EventKind::info("pending display record"));
            }
            registry
                .handle_run_finished(id.clone(), RunCompletion::Exit(result), false)
                .await;

            let published_code = if close_fails { 1 } else { result };
            let outcome = receipt_rx.await.unwrap();
            assert_eq!(
                outcome,
                if published_code == 0 {
                    LaunchOutcome::Success
                } else {
                    LaunchOutcome::Failure
                }
            );
            assert_eq!(
                state.borrow().status,
                if published_code == 0 {
                    "done"
                } else {
                    "stopped"
                }
            );
            assert_eq!(
                GremlinView::from(id.as_str()).unwrap().exit_code(),
                Some(published_code)
            );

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
                        assert_eq!(published_code, 0);
                        assert_eq!(*exit_code, published_code);
                        finished += 1;
                    }
                    EventKind::RunFailed { exit_code, error } => {
                        assert_eq!(event.corr_id(), &corr_id);
                        assert_ne!(published_code, 0);
                        assert_eq!(*exit_code, published_code);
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
        let (shutdown, _) = watch::channel(false);
        let registry = Arc::new(RunRegistry::new(shutdown));
        let chat_id = registry.reserve_chat_id().await.unwrap();
        let gremlin = crate::executor::gremlin::Gremlin::init_chat(
            &chat_id,
            &model,
            "helpful",
            root.path(),
            &HashMap::new(),
            std::sync::Arc::new(crate::config::Config::default()),
        )
        .unwrap();
        let id = gremlin.id().to_string();
        let cancel = CancelToken::new();
        let gremlin = registry
            .register_chat_for_test(gremlin, cancel.clone())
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
        let inactive = registry.lock_inactive(&id);
        tokio::pin!(inactive);
        assert!(futures::poll!(&mut inactive).is_pending());
        drop(done_tx);
        assert!(!stopping.is_finished());
        assert_eq!(state.borrow().status, "running");
        let updated_model = "openai/late-stop-model";
        gremlin.save_model_label(updated_model.into());
        drop(last_done_tx); // panic/abort releases the barrier by sender destruction.
        let stopped = tokio::time::timeout(std::time::Duration::from_secs(2), stopping)
            .await
            .unwrap()
            .unwrap();
        assert!(matches!(stopped, Some(StoppedRun::Published { model }) if model == updated_model));
        state.changed().await.unwrap();
        assert_eq!(state.borrow().status, "stopped");
        let lock = tokio::time::timeout(std::time::Duration::from_secs(2), inactive)
            .await
            .unwrap()
            .unwrap();
        drop(lock);
    }

    #[tokio::test]
    async fn delayed_child_stop_cannot_take_a_replacement_launch() {
        use crate::executor::test_harness::{exec, GremlinBuilder};
        use std::time::Duration;
        use tokio::io::AsyncWriteExt;

        let (sandbox_a, worker_a) = GremlinBuilder::new([]).random_id().build();
        let id = worker_a.id().to_string();
        let registry = worker_a.runtime_config.registry.clone().unwrap();
        let lock = registry.lock_inactive(&id).await.unwrap();
        let (launched_a, stop_a) = registry.launch_child(Arc::new(lock), worker_a).await;
        let (status, child) = tokio::time::timeout(Duration::from_secs(10), launched_a.wait())
            .await
            .unwrap();
        assert_eq!(status.status, "done");
        assert!(child.unwrap().assessment().is_ok());
        drop(sandbox_a);

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let command =
            format!("bash -c 'exec 3<>/dev/tcp/127.0.0.1/{port} && IFS= read -r -t 30 line <&3'");
        let (_sandbox_b, worker_b) = GremlinBuilder::new([exec("barrier", &command)])
            .id(&id)
            .build();
        let lock = registry.lock_inactive(&id).await.unwrap();
        let (launched_b, _) = registry.launch_child(Arc::new(lock), worker_b).await;
        let mut readiness = tokio::time::timeout(Duration::from_secs(10), listener.accept()).await;
        drop(listener);
        let stopped = tokio::time::timeout(Duration::from_secs(2), stop_a.stop_and_reap()).await;
        let registered =
            tokio::time::timeout(Duration::from_secs(2), registry.contains_run(&id)).await;
        // Release before asserting, including when a bounded observation failed.
        let release = if let Ok(Ok((stream, _))) = &mut readiness {
            Some(tokio::time::timeout(Duration::from_secs(2), stream.write_all(b"\n")).await)
        } else {
            None
        };
        let readiness = readiness.map(|accepted| accepted.map(|_| ()));
        let result_b = tokio::time::timeout(Duration::from_secs(10), launched_b.wait()).await;
        readiness.unwrap().unwrap();
        release.unwrap().unwrap().unwrap();
        stopped.unwrap();
        assert!(registered.unwrap());
        let (status, child) = result_b.unwrap();
        assert_eq!(status.status, "done");
        assert!(child.unwrap().assessment().is_ok());
    }

    #[tokio::test]
    async fn queued_stop_cannot_take_a_replacement_registration() {
        let sandbox = crate::test_support::Sandbox::new();
        let model = crate::model_uri::ModelURI::parse("openai/echo").unwrap();
        let (shutdown, _) = watch::channel(false);
        let registry = Arc::new(RunRegistry::new(shutdown));
        let chat_id = registry.reserve_chat_id().await.unwrap();
        let worker_a = Gremlin::init_chat(
            &chat_id,
            &model,
            "helpful",
            sandbox.path(),
            &HashMap::new(),
            Arc::new(crate::config::Config::default()),
        )
        .unwrap();
        let id = worker_a.id().to_string();
        let cancel_a = CancelToken::new();
        let worker_a = registry
            .register_chat_for_test(worker_a, cancel_a.clone())
            .await;
        let gate = registry.acquire_id_lock(&id).await;
        let stopping = registry.stop_run(&id);
        tokio::pin!(stopping);
        assert!(futures::poll!(&mut stopping).is_pending());
        registry
            .handle_run_finished(id.clone(), RunCompletion::Exit(0), false)
            .await;
        drop(worker_a);
        assert!(!registry.contains_run(&id).await);
        let worker_b = Gremlin::open(&id).unwrap();
        assert_eq!(worker_b.id().as_str(), id);
        let cancel_b = CancelToken::new();
        let mut worker_b = worker_b;
        {
            let mut runs = registry.runs.write().await;
            assert!(!runs.contains_key(&id));
            RunRegistry::insert_chat(&registry, &mut runs, &id, &mut worker_b, cancel_b.clone());
        }
        drop(gate);
        assert!(
            tokio::time::timeout(std::time::Duration::from_secs(2), stopping)
                .await
                .unwrap()
                .is_none()
        );
        assert!(registry.contains_run(&id).await);
        assert!(!cancel_a.is_cancelled());
        assert!(!cancel_b.is_cancelled());
        registry
            .handle_run_finished(id.clone(), RunCompletion::Exit(0), false)
            .await;
        drop(worker_b);
    }

    #[tokio::test]
    async fn stop_publication_failure_preserves_model_read_errors_and_resolves_observers() {
        use crate::executor::gremlin::{block_checkpoint_writes, obstruct};
        use crate::executor::state::StoredObject;

        let _sandbox = crate::test_support::Sandbox::new();
        for unreadable in [false, true] {
            let root = tempfile::tempdir().unwrap();
            let model = crate::model_uri::ModelURI::parse("openai/echo").unwrap();
            let (shutdown, _) = watch::channel(false);
            let registry = Arc::new(RunRegistry::new(shutdown));
            let id = registry.reserve_chat_id().await.unwrap();
            let worker = Gremlin::init_chat(
                &id,
                &model,
                "helpful",
                root.path(),
                &HashMap::new(),
                Arc::new(crate::config::Config::default()),
            )
            .unwrap();
            worker.save_model_label("openai/known-stop-model".into());
            let _worker = registry
                .register_chat_for_test(worker, CancelToken::new())
                .await;
            let (receipt_tx, receipt_rx) = oneshot::channel();
            let mut state = {
                let mut runs = registry.runs.write().await;
                let handle = runs.get_mut(&id).unwrap();
                handle.launch_outcome = Some(receipt_tx);
                handle.state_tx.subscribe()
            };
            let (subscription, mut events) = crate::events::subscribe_run(&id);
            let _read_block = unreadable.then(|| obstruct(&id, StoredObject::Checkpoint));
            let _write_block = (!unreadable).then(|| block_checkpoint_writes(&id));
            let stopped = tokio::time::timeout(
                std::time::Duration::from_secs(5),
                registry.stop_for_control(&id),
            )
            .await
            .unwrap();
            let message = match stopped {
                ControlStop::Live(StoppedRun::ModelReadFailed { message }) if unreadable => message,
                ControlStop::Live(StoppedRun::PublicationFailed { model, message })
                    if !unreadable =>
                {
                    assert_eq!(model, "openai/known-stop-model");
                    message
                }
                ControlStop::Live(other) => panic!("unexpected stop: {other:?}"),
                ControlStop::Persisted(_) => panic!("live stop selected persisted state"),
            };
            assert!(
                message.starts_with("failed to publish terminal state"),
                "{message}"
            );
            assert_eq!(message.contains("; failed to read model"), unreadable);
            assert!(matches!(receipt_rx.await.unwrap(), LaunchOutcome::Failure));
            state.changed().await.unwrap();
            assert_eq!(state.borrow().status, "stopped");
            assert!(!registry.contains_run(&id).await);
            assert!(registry.lock_inactive(&id).await.is_some());
            drop(subscription);
            let mut failures = 0;
            while let crate::events::Recv::Event(event) =
                tokio::time::timeout(std::time::Duration::from_secs(5), events.recv())
                    .await
                    .unwrap()
            {
                match event.kind() {
                    EventKind::RunFailed {
                        error: Some(error), ..
                    } => {
                        assert!(message.starts_with(error));
                        failures += 1;
                    }
                    EventKind::RunStopped {} => panic!("failed stop emitted success"),
                    _ => {}
                }
            }
            assert_eq!(failures, 1);
        }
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
        let (shutdown, _) = watch::channel(false);
        let registry = Arc::new(RunRegistry::new(shutdown));
        let chat_id = registry.reserve_chat_id().await.unwrap();
        let gremlin = crate::executor::gremlin::Gremlin::init_chat(
            &chat_id,
            &model,
            "helpful",
            root.path(),
            &HashMap::new(),
            std::sync::Arc::new(crate::config::Config::default()),
        )
        .unwrap();
        let id = gremlin.id().to_string();
        let _gremlin = registry
            .register_chat_for_test(gremlin, CancelToken::new())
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
