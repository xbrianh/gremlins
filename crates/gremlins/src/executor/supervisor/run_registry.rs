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
use std::sync::{Arc, Mutex, Weak};

use tokio::sync::{oneshot, watch, RwLock};

use crate::clients::cancel::CancelToken;
use crate::clients::interactive::InteractiveHandle;
use crate::executor::gremlin::{
    validate_gremlin_id, ChildResult, Gremlin, GremlinStatus, GremlinView, PersistedStop,
    PreparedChat, ReadyPipeline, ResumeModelInput, TerminalOwner,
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

#[cfg(test)]
mod allocation_tests;

mod allocation;
use allocation::{Allocations, Hold, Scan};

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
    producer_done: Vec<oneshot::Receiver<()>>,
    #[allow(dead_code)]
    pub state_tx: watch::Sender<RunState>,
    /// Interactive handle (supervisor → agent loop).
    interactive: InteractiveHandle,
    /// Exclusive authority for registered terminal completion.
    owner: TerminalOwner,
}

/// Live input capability classified from its own registered backing.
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
}

/// Control observes the outcome but cannot extract the retained ID authority.
pub(super) struct GuardedControlStop {
    _claim: RunIdClaim,
    outcome: ControlStop,
}

pub(super) enum ControlStop {
    Live(StoppedRun),
    Persisted(PersistedStop),
}

impl GuardedControlStop {
    pub(super) fn outcome(&self) -> &ControlStop {
        &self.outcome
    }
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

#[derive(Default)]
struct ChildGeneration {
    current: Mutex<Weak<()>>,
}

struct IdGate {
    mutex: Arc<tokio::sync::Mutex<ChildGeneration>>,
    busy: watch::Sender<bool>,
}

impl Default for IdGate {
    fn default() -> Self {
        Self {
            mutex: Arc::new(tokio::sync::Mutex::new(ChildGeneration::default())),
            busy: watch::channel(false).0,
        }
    }
}

struct IdGuardHold {
    // Field order releases exclusion before the outer gate pin.
    guard: tokio::sync::OwnedMutexGuard<ChildGeneration>,
    gate: Arc<IdGate>,
}

impl std::ops::Deref for IdGuardHold {
    type Target = ChildGeneration;

    fn deref(&self) -> &Self::Target {
        &self.guard
    }
}

type IdGuard = Arc<IdGuardHold>;

/// Serialization for one exact registry key. Only the registry can issue it.
pub(in crate::executor) struct RunIdClaim {
    id: String,
    guard: IdGuard,
}

/// Terminal workspace authority, bound to its issuing registry and original gate.
pub(in crate::executor) struct ChildWorkspaceTicket {
    identity: Arc<()>,
    id: String,
    registry: Arc<RunRegistry>,
    gate: Arc<IdGate>,
}

impl ChildWorkspaceTicket {
    pub(in crate::executor) fn assert_worker_id(&self, id: &str) {
        assert_eq!(
            self.id, id,
            "child workspace authority does not match worker"
        );
    }

    pub(in crate::executor) async fn lease(&self) -> Option<ChildWorkspaceLease> {
        let guard = self.gate.mutex.clone().lock_owned().await;
        let current = guard
            .current
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .ptr_eq(&Arc::downgrade(&self.identity));
        if !current {
            return None;
        }
        let live = self.registry.runs.read().await.contains_key(&self.id);
        if live {
            return None;
        }
        self.gate.busy.send_replace(true);
        Some(ChildWorkspaceLease {
            guard: Arc::new(IdGuardHold {
                guard,
                gate: self.gate.clone(),
            }),
        })
    }
}

/// Exclusion for one protected workspace operation, not mutation authority.
pub(in crate::executor) struct ChildWorkspaceLease {
    guard: IdGuard,
}

impl Drop for ChildWorkspaceLease {
    fn drop(&mut self) {
        self.guard.gate.busy.send_replace(false);
    }
}

struct WorkspaceUse<F> {
    future: std::pin::Pin<Box<F>>,
    // Destroy command futures and their captures before releasing exclusion.
    _lease: ChildWorkspaceLease,
}

impl<F: std::future::Future> std::future::Future for WorkspaceUse<F> {
    type Output = F::Output;

    fn poll(
        self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Self::Output> {
        self.get_mut().future.as_mut().poll(cx)
    }
}

impl ChildWorkspaceLease {
    pub(in crate::executor) fn scope<F: std::future::Future>(
        self,
        future: F,
    ) -> impl std::future::Future<Output = F::Output> {
        state::contracts::storage_work_scope(
            self.guard.clone(),
            WorkspaceUse {
                future: Box::pin(future),
                _lease: self,
            },
        )
    }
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

    pub(in crate::executor) fn retire_workspace_authority(&self) {
        *self
            .claim
            .guard
            .current
            .lock()
            .unwrap_or_else(|error| error.into_inner()) = Weak::new();
    }

    pub(in crate::executor) fn issue_child_workspace_ticket(&self) -> ChildWorkspaceTicket {
        let identity = Arc::new(());
        *self
            .claim
            .guard
            .current
            .lock()
            .unwrap_or_else(|error| error.into_inner()) = Arc::downgrade(&identity);
        ChildWorkspaceTicket {
            identity,
            id: self.claim.id.clone(),
            registry: self.registry.clone(),
            gate: self.claim.guard.gate.clone(),
        }
    }

    /// Retain exclusion for submitted preparation work, without sharing authority.
    /// The original gate unlocks only after this claim and every work hold are gone.
    pub(in crate::executor) async fn scope_preparation<F: std::future::Future>(
        &self,
        preparation: F,
    ) -> F::Output {
        state::contracts::storage_work_scope(self.claim.guard.clone(), preparation).await
    }
}

/// Fresh pipeline authority: the original inactive gate and allocation lifetime.
pub(in crate::executor) struct PipelineClaim {
    inactive: InactiveRunClaim,
    allocation: Arc<Hold>,
}

impl PipelineClaim {
    pub(in crate::executor) fn id(&self) -> &str {
        self.inactive.id()
    }

    pub(in crate::executor) fn retire_workspace_authority(&self) {
        self.inactive.retire_workspace_authority();
    }

    pub(in crate::executor) async fn scope_preparation<F: std::future::Future>(
        &self,
        preparation: F,
    ) -> F::Output {
        state::contracts::storage_work_scope(
            self.allocation.clone(),
            self.inactive.scope_preparation(preparation),
        )
        .await
    }
}

/// Only registry admission may unpack a ready pipeline.
pub(in crate::executor) struct RegistryPipelineAuthority {
    _private: (),
}

/// Issued identity only; allocation neither opens nor claims a run.
pub(super) struct ChatReservation {
    id: String,
    issuer: Arc<()>,
    allocation: Arc<Hold>,
}

impl ChatReservation {
    pub(super) fn id(&self) -> &str {
        &self.id
    }
}

/// One non-shareable launch selection. The session retains only its weak peer.
pub(super) struct ChatAttempt {
    id: String,
    issuer: Arc<()>,
    live: Arc<AtomicBool>,
    _allocation: Arc<Hold>,
}

impl ChatAttempt {
    pub(super) fn id(&self) -> &str {
        &self.id
    }
    fn is_live(&self) -> bool {
        self.live.load(Ordering::SeqCst)
    }
}

pub(super) struct ChatRevocation {
    id: String,
    live: Weak<AtomicBool>,
}

impl ChatRevocation {
    pub(super) fn id(&self) -> &str {
        &self.id
    }
    pub(super) fn is_live(&self) -> bool {
        self.live
            .upgrade()
            .is_some_and(|live| live.load(Ordering::SeqCst))
    }
    fn matches_attempt(&self, attempt: &ChatAttempt) -> bool {
        self.live.ptr_eq(&Arc::downgrade(&attempt.live))
    }
}

impl Drop for ChatRevocation {
    fn drop(&mut self) {
        if let Some(live) = self.live.upgrade() {
            live.store(false, Ordering::SeqCst);
        }
    }
}

/// Chat-specific construction authority retaining exact inactive exclusion.
pub(in crate::executor) struct ClaimedChatAttempt {
    attempt: ChatAttempt,
    claim: InactiveRunClaim,
}

impl ClaimedChatAttempt {
    pub(in crate::executor) fn id(&self) -> &str {
        self.claim.id()
    }
    #[cfg(test)]
    pub(in crate::executor) fn into_fixture_claim(self) -> InactiveRunClaim {
        self.claim
    }

    pub(in crate::executor) fn retire_workspace_authority(&self) {
        self.claim.retire_workspace_authority();
    }

    pub(in crate::executor) fn is_authorized(&self) -> bool {
        self.attempt.is_live() && self.attempt.id == self.claim.id()
    }
}

/// Only registry insertion can unpack a prepared worker and its authority.
pub(in crate::executor) struct RegistryChatAuthority {
    _private: (),
}

pub(super) struct ChatParkingLease<'a> {
    _membership: LiveMembership<'a>,
    _claim: ClaimedChatAttempt,
}

/// Sole, single-use cleanup authority for a rejected or undelivered redrive.
/// RedrivenChat carries pinning identity only, never stop authority.
pub(super) struct ChatRegistrationTicket {
    registry: Arc<RunRegistry>,
    id: String,
    identity: Arc<AtomicBool>,
}

impl ChatRegistrationTicket {
    pub(super) async fn stop(self) {
        self.registry
            .stop_registration(&self.id, &self.identity, StopEffects::Plain)
            .await;
    }
}

pub(super) struct RedrivenChat {
    gremlin: Gremlin,
    issuer: Arc<()>,
    identity: Arc<AtomicBool>,
}

impl RedrivenChat {
    pub(super) fn id(&self) -> &str {
        self.gremlin.id().as_str()
    }
}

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
    /// Per-id async mutexes that serialize `rm`/`resume`/`snapshot`.
    id_locks: RwLock<HashMap<String, Arc<IdGate>>>,
    /// Monotonic counter for `chat-{seq:04x}` ids.
    chat_seq: RwLock<usize>,
    chat_issuer: Arc<()>,
    allocations: Arc<Allocations>,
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
            chat_issuer: Arc::new(()),
            allocations: Arc::new(Allocations::default()),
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
        let (interactive, observation) = {
            let runs = self.runs.read().await;
            runs.get(id)
                .map(|run| (run.interactive.clone(), run.owner.capture()))
        }?;
        let status = observation.project().status_view();
        Some(if status.is_ok_and(|status| status.kind == "chat") {
            LiveInput::Chat(interactive)
        } else {
            LiveInput::NonChat(interactive)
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
    async fn id_gate(&self, id: &str) -> (String, Arc<IdGate>) {
        {
            let mut locks = self.id_locks.write().await;
            if locks.len() == locks.capacity() && !locks.contains_key(id) {
                // Tickets, waiters, guards and submitted work all pin the original gate.
                // Only map-only gates are disposable.
                locks.retain(|_, gate| Arc::strong_count(gate) > 1);
                let remaining = locks.len();
                if remaining > locks.capacity() / 2 {
                    locks.reserve(remaining);
                }
            }
            let entry = locks.entry(id.to_string());
            let key = entry.key().clone();
            let lock = entry.or_insert_with(|| Arc::new(IdGate::default()));
            (key, lock.clone())
        }
    }

    pub(in crate::executor) async fn acquire_id_lock(&self, id: &str) -> RunIdClaim {
        let (id, gate) = self.id_gate(id).await;
        let guard = gate.mutex.clone().lock_owned().await;
        RunIdClaim {
            id,
            guard: Arc::new(IdGuardHold { guard, gate }),
        }
    }

    async fn acquire_mutation_lock(&self, id: &str) -> Result<RunIdClaim, String> {
        let (id, gate) = self.id_gate(id).await;
        let mut busy = gate.busy.subscribe();
        let conflict = || format!("gremlin {id} is busy with child workspace commands");
        if *busy.borrow() {
            return Err(conflict());
        }
        let lock = gate.mutex.clone().lock_owned();
        tokio::pin!(lock);
        let guard = tokio::select! {
            biased;
            _ = busy.changed() => return Err(conflict()),
            guard = &mut lock => guard,
        };
        // Even a coalesced true -> false transition means this request overlapped.
        if busy
            .has_changed()
            .expect("pinned gate retains watch sender")
            || *busy.borrow()
        {
            return Err(conflict());
        }
        Ok(RunIdClaim {
            id,
            guard: Arc::new(IdGuardHold { guard, gate }),
        })
    }

    async fn claim_inactive_mutation(
        self: &Arc<Self>,
        id: &str,
        live_error: impl FnOnce() -> String,
    ) -> Result<InactiveRunClaim, String> {
        let claim = self.acquire_mutation_lock(id).await?;
        self.inactive_under_claim(claim)
            .await
            .map_err(|()| live_error())
    }

    /// Publish only after excluding registered runs under the exact ID claim.
    pub(crate) async fn put_artifact(
        self: &Arc<Self>,
        id: &str,
        artifact: &str,
        content: &str,
    ) -> Result<String, String> {
        let claim = self
            .claim_inactive_mutation(id, || {
                format!("gremlin {id} is running — cannot write artifacts to an active gremlin")
            })
            .await?;
        Gremlin::put_claimed_artifact(claim, artifact, content).await
    }

    /// Refresh only the inactive run identified by the registry-issued claim.
    pub(crate) async fn snapshot_run(
        self: &Arc<Self>,
        id: &str,
    ) -> Result<(std::path::PathBuf, usize), String> {
        let claim = self
            .claim_inactive_mutation(id, || {
                format!("gremlin {id} is running — use `gremlins stop {id}` first")
            })
            .await?;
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
            .claim_inactive_mutation(id, || format!("gremlin {id} is already running"))
            .await?;
        let (gremlin, resume_stage, definition_name) =
            Gremlin::prepare_resume_claimed(&claim, requested_stage, model).await?;
        self.launch_checked(
            claim,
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

    /// Check membership only while holding serialization for the claimed identity.
    pub(in crate::executor) async fn claim_inactive_run(
        self: &Arc<Self>,
        id: &str,
    ) -> Result<InactiveRunClaim, ()> {
        let claim = self.acquire_id_lock(id).await;
        self.inactive_under_claim(claim).await
    }

    async fn inactive_under_claim(
        self: &Arc<Self>,
        claim: RunIdClaim,
    ) -> Result<InactiveRunClaim, ()> {
        if self.contains_run(&claim.id).await {
            return Err(());
        }
        Ok(InactiveRunClaim {
            claim,
            registry: Arc::clone(self),
        })
    }

    /// Reserve the exact candidate only after obtaining its original inactive claim.
    pub(in crate::executor) async fn claim_pipeline_candidate(
        self: &Arc<Self>,
        id: &str,
    ) -> Result<PipelineClaim, ()> {
        if self.allocations.contains(id) {
            return Err(());
        }
        let inactive = self.claim_inactive_run(id).await?;
        let allocation = self.allocations.pipeline(inactive.id()).ok_or(())?;
        Ok(PipelineClaim {
            inactive,
            allocation,
        })
    }

    #[cfg(test)]
    pub(in crate::executor) fn adopt_pipeline_claim_for_test(
        self: &Arc<Self>,
        inactive: InactiveRunClaim,
    ) -> Result<PipelineClaim, ()> {
        if !Arc::ptr_eq(self, &inactive.registry) {
            return Err(());
        }
        let allocation = self.allocations.pipeline(inactive.id()).ok_or(())?;
        Ok(PipelineClaim {
            inactive,
            allocation,
        })
    }

    /// Retain removal authority through teardown and its lifecycle notification.
    pub(crate) async fn remove_run(self: &Arc<Self>, id: &str, purge: bool) -> Result<(), String> {
        let claim = self
            .claim_inactive_mutation(id, || {
                format!("gremlin {id} is running — use `gremlins stop {id}` first")
            })
            .await?;
        Gremlin::remove_claimed(&claim, purge).await?;
        emit_corr_event(
            &CorrId::new().with_run(claim.id()),
            EventKind::RunRemoved {},
        );
        Ok(())
    }

    // ── Chat ids ────────────────────────────────────────────────────────

    /// Subscribe before submitting the one physical occupancy scan.
    async fn scan_chat_ids(&self) -> Result<(Scan, std::collections::HashSet<String>), String> {
        let scan = self.allocations.scan();
        let persisted = tokio::task::spawn_blocking(|| state::occupied_families("chat-"))
            .await
            .map_err(|error| format!("chat ID scan task failed: {error}"))?
            .map_err(|error| format!("chat ID scan failed: {error}"))?;
        Ok((scan, persisted))
    }

    /// Keep the scan subscribed through skips and awaits until allocation is installed.
    async fn select_chat_id(
        &self,
        scan: Scan,
        persisted: std::collections::HashSet<String>,
    ) -> Result<ChatReservation, String> {
        loop {
            let candidate = {
                let mut seq = self.chat_seq.write().await;
                *seq = seq.checked_add(1).ok_or("chat ID sequence exhausted")?;
                format!("chat-{:04x}", *seq)
            };
            let runs = self.runs.read().await;
            if runs.contains_key(&candidate)
                || persisted.contains(&candidate)
                || validate_gremlin_id(&candidate).is_err()
            {
                continue;
            }
            if let Some(allocation) = scan.select(&candidate) {
                return Ok(ChatReservation {
                    id: candidate,
                    issuer: self.chat_issuer.clone(),
                    allocation,
                });
            }
        }
    }

    /// Allocate identity without a gate, disk entry or live membership.
    pub(super) async fn reserve_chat_id(&self) -> Result<ChatReservation, String> {
        let (scan, persisted) = self.scan_chat_ids().await?;
        self.select_chat_id(scan, persisted).await
    }

    pub(super) fn owns_chat_reservation(&self, reservation: &ChatReservation) -> bool {
        Arc::ptr_eq(&self.chat_issuer, &reservation.issuer)
    }

    pub(super) fn bind_chat_attempt(
        &self,
        reservation: &ChatReservation,
        _authority: super::session_task::ChatSessionAuthority,
    ) -> Option<(ChatAttempt, ChatRevocation)> {
        if !self.owns_chat_reservation(reservation) {
            return None;
        }
        let live = Arc::new(AtomicBool::new(true));
        let revocation = ChatRevocation {
            id: reservation.id.clone(),
            live: Arc::downgrade(&live),
        };
        Some((
            ChatAttempt {
                id: reservation.id.clone(),
                issuer: reservation.issuer.clone(),
                _allocation: reservation.allocation.clone(),
                live,
            },
            revocation,
        ))
    }

    pub(super) async fn claim_chat_attempt(
        self: &Arc<Self>,
        attempt: ChatAttempt,
    ) -> Result<ClaimedChatAttempt, ()> {
        if !Arc::ptr_eq(&self.chat_issuer, &attempt.issuer) || !attempt.is_live() {
            return Err(());
        }
        let claim = self.claim_inactive_run(attempt.id()).await?;
        if !attempt.is_live() {
            return Err(());
        }
        Ok(ClaimedChatAttempt { attempt, claim })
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

    /// Serialize live cleanup or an inactive persisted edit through control's reply.
    pub(super) async fn stop_for_control(
        self: &Arc<Self>,
        id: &str,
    ) -> Result<GuardedControlStop, String> {
        let claim = self.acquire_mutation_lock(id).await?;
        let (claim, outcome) = match self.take_stop(claim, None, StopEffects::Control).await {
            Ok(task) => {
                let (stopped, claim) = task.await.expect("registry stop cleanup task failed");
                (
                    claim.expect("control stop retains its gate"),
                    ControlStop::Live(stopped),
                )
            }
            Err(claim) => {
                let inactive = InactiveRunClaim {
                    claim,
                    registry: Arc::clone(self),
                };
                let stopped = Gremlin::stop_orphan_claimed(&inactive);
                (inactive.claim, ControlStop::Persisted(stopped))
            }
        };
        Ok(GuardedControlStop {
            _claim: claim,
            outcome,
        })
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
        let claim = self.acquire_id_lock(id).await;
        match self.take_stop(claim, Some(identity), effects).await {
            Ok(task) => {
                let (stopped, _) = task.await.expect("registry stop cleanup task failed");
                ObservedStop::Live(stopped)
            }
            Err(_) => ObservedStop::LostRace,
        }
    }

    /// Removal, work admission, cancellation and task transfer have no intervening await.
    async fn take_stop(
        self: &Arc<Self>,
        claim: RunIdClaim,
        identity: Option<&Arc<AtomicBool>>,
        effects: StopEffects,
    ) -> Result<tokio::task::JoinHandle<(StoppedRun, Option<RunIdClaim>)>, RunIdClaim> {
        let mut runs = self.runs.write().await;
        let matches = runs.get(&claim.id).is_some_and(|handle| {
            identity.is_none_or(|identity| Arc::ptr_eq(identity, &handle.aborted))
        });
        if !matches {
            return Err(claim);
        }
        let handle = runs.remove(&claim.id).expect("observed registration");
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
        Ok(tokio::spawn(async move {
            let stopped = Self::finish_stop(&claim.id, handle).await;
            effects.complete(&claim.id, &stopped);
            let retained = match effects {
                StopEffects::Control => Some(claim),
                _ => {
                    drop(claim);
                    None
                }
            };
            drop(work);
            (stopped, retained)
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
        let publication = handle.owner.finish(1).await.publication;
        let _ = handle.state_tx.send(terminal_state(id, "stopped"));
        if let Some(tx) = handle.launch_outcome.take() {
            let _ = tx.send(if publication.is_ok() {
                LaunchOutcome::Stopped
            } else {
                LaunchOutcome::Failure
            });
        }

        match publication {
            Ok(()) => StoppedRun::Published { model },
            Err(error) => {
                let diagnostic = terminal_publication_failure(id, &error);
                StoppedRun::PublicationFailed {
                    model,
                    message: diagnostic,
                }
            }
        }
    }

    /// Retirement alone may inspect an initially absent run, under its ID gate.
    pub(super) async fn stop_for_retirement(self: &Arc<Self>, id: &str) {
        if !matches!(
            self.stop_observed(id, StopEffects::Retirement).await,
            ObservedStop::Absent
        ) {
            return;
        }
        let claim = self.acquire_id_lock(id).await;
        if !self.contains_run(id).await {
            if let Ok(view) = GremlinView::from(id) {
                reap_client_for(id, &view.status_view().model);
            }
        }
        drop(claim);
    }

    // ── Launch (require &Arc<Self> so we can clone into spawned tasks) ──

    /// Consume readiness while retaining the whole preparation until the map is held.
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
        let runs = self.runs.write().await;
        let (gremlin, claim) = ready.unpack(RegistryPipelineAuthority { _private: () });
        self.insert_top_level(
            runs,
            claim.inactive,
            Some(claim.allocation),
            gremlin,
            stage_label,
            resume_from,
            definition_name,
            notify_shutdown,
            outcome,
        )
    }

    #[allow(clippy::too_many_arguments)]
    async fn launch_checked(
        self: &Arc<Self>,
        claim: InactiveRunClaim,
        gremlin: Gremlin,
        stage_label: String,
        resume_from: Option<String>,
        definition_name: String,
        notify_shutdown: bool,
        outcome: Option<oneshot::Sender<LaunchOutcome>>,
    ) -> Result<String, String> {
        let runs = self.runs.write().await;
        self.insert_top_level(
            runs,
            claim,
            None,
            gremlin,
            stage_label,
            resume_from,
            definition_name,
            notify_shutdown,
            outcome,
        )
    }

    #[cfg(test)]
    #[allow(clippy::too_many_arguments)]
    pub(in crate::executor) async fn launch_fixture(
        self: &Arc<Self>,
        claim: InactiveRunClaim,
        gremlin: Gremlin,
        stage_label: String,
        resume_from: Option<String>,
        definition_name: String,
        notify_shutdown: bool,
        outcome: Option<oneshot::Sender<LaunchOutcome>>,
    ) -> Result<String, String> {
        self.launch_checked(
            claim,
            gremlin,
            stage_label,
            resume_from,
            definition_name,
            notify_shutdown,
            outcome,
        )
        .await
    }

    #[allow(clippy::too_many_arguments)]
    fn insert_top_level(
        self: &Arc<Self>,
        mut runs: tokio::sync::RwLockWriteGuard<'_, HashMap<String, RunHandle>>,
        claim: InactiveRunClaim,
        allocation: Option<Arc<Hold>>,
        mut gremlin: Gremlin,
        stage_label: String,
        resume_from: Option<String>,
        definition_name: String,
        notify_shutdown: bool,
        outcome: Option<oneshot::Sender<LaunchOutcome>>,
    ) -> Result<String, String> {
        if !Arc::ptr_eq(self, &claim.registry) || gremlin.id().as_str() != claim.id() {
            return Err("pipeline preparation authority does not match registration".into());
        }
        let id = claim.id().to_owned();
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
            started_at: state::now_stamp(),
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

        drop(allocation);
        drop(claim);
        let _ = go_tx.send(());
        Ok(id)
    }

    /// Consume preparation authority, retaining exclusion through registration.
    pub(in crate::executor) async fn launch_claimed_child(
        self: &Arc<Self>,
        claim: InactiveRunClaim,
        mut gremlin: Gremlin,
    ) -> Result<(LaunchResult, ChildStop), crate::executor::RunError> {
        if !Arc::ptr_eq(self, &claim.registry) || gremlin.id().as_str() != claim.id() {
            return Err(crate::executor::RunError::Message(
                "child preparation authority does not match registration".into(),
            ));
        }
        let id = claim.id().to_owned();
        let corr_id = CorrId::new().with_run(&id);
        let mut runs = self.runs.write().await;
        let workspace_ticket = claim.issue_child_workspace_ticket();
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
            Some((child_tx, workspace_ticket)),
        );

        let initial = RunState {
            id: id.clone(),
            status: "running".to_string(),
            stage: "starting".to_string(),
            started_at: state::now_stamp(),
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

        drop(claim);
        let _ = go_tx.send(());
        Ok((LaunchResult { state_rx, child_rx }, stop))
    }

    /// Re-drive only a still-registered chat, preserving its run-owned resources.
    pub(super) async fn redrive_chat_gremlin(
        self: &Arc<Self>,
        id: String,
        gremlin: Gremlin,
        cancel: Arc<CancelToken>,
    ) -> Option<(RedrivenChat, ChatRegistrationTicket)> {
        if gremlin.id().as_str() != id {
            return None;
        }
        let mut runs = self.runs.write().await;
        let handle = runs.get_mut(&id)?;
        if has_active_producers(handle) {
            return None;
        }
        handle.owner.clear_stale_active_invocations();
        handle.cancel = cancel;
        let ticket = ChatRegistrationTicket {
            registry: self.clone(),
            id,
            identity: handle.aborted.clone(),
        };
        let redriven = RedrivenChat {
            gremlin,
            issuer: self.chat_issuer.clone(),
            identity: handle.aborted.clone(),
        };
        Some((redriven, ticket))
    }

    pub(super) async fn pin_redriven_chat(
        &self,
        redriven: RedrivenChat,
    ) -> Option<(Gremlin, LiveMembership<'_>)> {
        if !Arc::ptr_eq(&self.chat_issuer, &redriven.issuer) {
            return None;
        }
        let guard = self.runs.read().await;
        let handle = guard.get(redriven.id())?;
        if !Arc::ptr_eq(&handle.aborted, &redriven.identity) {
            return None;
        }
        Some((redriven.gremlin, LiveMembership { _guard: guard }))
    }

    pub(super) async fn register_prepared_chat(
        self: &Arc<Self>,
        prepared: PreparedChat,
        cancel: Arc<CancelToken>,
        pending: &ChatRevocation,
        _authority: super::session_task::ChatSessionAuthority,
    ) -> Option<(Gremlin, ChatParkingLease<'_>)> {
        let (mut gremlin, claimed) = prepared.unpack(RegistryChatAuthority { _private: () });
        if !pending.matches_attempt(&claimed.attempt)
            || !Arc::ptr_eq(self, &claimed.claim.registry)
            || !Arc::ptr_eq(&self.chat_issuer, &claimed.attempt.issuer)
            || !claimed.is_authorized()
            || gremlin.id().as_str() != claimed.id()
        {
            return None;
        }
        let id = claimed.id().to_owned();
        let mut runs = self.runs.write().await;
        if runs.contains_key(&id) || !claimed.is_authorized() {
            return None;
        }
        Self::insert_chat(self, &mut runs, &id, &mut gremlin, cancel);
        let membership = LiveMembership {
            _guard: tokio::sync::RwLockWriteGuard::downgrade(runs),
        };
        Some((
            gremlin,
            ChatParkingLease {
                _membership: membership,
                _claim: claimed,
            },
        ))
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
            RunState {
                id: id.to_owned(),
                status: "running".into(),
                stage: "chat".into(),
                started_at: state::now_stamp(),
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

    /// Existing-worker fixtures must prove matching inactive exclusion.
    #[cfg(test)]
    pub(in crate::executor) async fn register_existing_chat_for_test(
        self: &Arc<Self>,
        claim: InactiveRunClaim,
        mut gremlin: Gremlin,
        cancel: Arc<CancelToken>,
    ) -> Gremlin {
        assert!(Arc::ptr_eq(self, &claim.registry));
        assert_eq!(claim.id(), gremlin.id().as_str());
        let mut runs = self.runs.write().await;
        assert!(!runs.contains_key(claim.id()));
        Self::insert_chat(self, &mut runs, claim.id(), &mut gremlin, cancel);
        drop(runs);
        drop(claim);
        gremlin
    }

    #[cfg(test)]
    pub(in crate::executor) async fn claim_new_chat_for_test(
        self: &Arc<Self>,
    ) -> ClaimedChatAttempt {
        let reservation = self.reserve_chat_id().await.unwrap();
        self.claim_chat_reservation_for_test(reservation).await
    }

    /// Non-driver fixture admission consumes a genuine unadvertised allocation.
    #[cfg(test)]
    pub(super) async fn claim_chat_reservation_for_test(
        self: &Arc<Self>,
        reservation: ChatReservation,
    ) -> ClaimedChatAttempt {
        assert!(self.owns_chat_reservation(&reservation));
        let attempt = ChatAttempt {
            id: reservation.id,
            issuer: reservation.issuer,
            _allocation: reservation.allocation,
            live: Arc::new(AtomicBool::new(true)),
        };
        self.claim_chat_attempt(attempt).await.unwrap()
    }

    #[cfg(test)]
    pub(in crate::executor) async fn register_prepared_chat_for_test(
        self: &Arc<Self>,
        prepared: PreparedChat,
        cancel: Arc<CancelToken>,
    ) -> Gremlin {
        let (gremlin, claimed) = prepared.unpack(RegistryChatAuthority { _private: () });
        assert!(claimed.is_authorized());
        self.register_existing_chat_for_test(claimed.claim, gremlin, cancel)
            .await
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
        let result = completion.exit_code();
        let corr_id = CorrId::new().with_run(&id);
        let mut runs = self.runs.write().await;
        let Some(mut handle) = runs.remove(&id) else {
            // A stop won the race and owns pending terminal publication.
            return;
        };

        // Keep liveness and terminal persistence behind the same map lock.
        // Observers must not resume a run while its completion writes are pending.
        let publication = handle.owner.finish(result).await.publication;
        let outcome = if publication.is_ok() {
            LaunchOutcome::completed(completion)
        } else {
            LaunchOutcome::Failure
        };
        if let Some(tx) = handle.launch_outcome.take() {
            let _ = tx.send(outcome);
        }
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
/// (`insert_top_level`, `launch_claimed_child`, `register_prepared_chat`).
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
/// Extracted from top-level launch / `launch_claimed_child` into a plain (non-async)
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
    child_tx: Option<(oneshot::Sender<ChildResult>, ChildWorkspaceTicket)>,
) -> tokio::task::JoinHandle<()> {
    let fut: std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send>> =
        Box::pin(async move {
            if go_rx.await.is_err() {
                return;
            }
            let (mut result, gremlin) = run_gremlin_task(gremlin, resume_from.as_deref()).await;
            if let Some((tx, ticket)) = child_tx {
                match std::panic::catch_unwind(std::panic::AssertUnwindSafe(move || {
                    gremlin.into_child_result(ticket)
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
            owner,
            producer_done: Vec::new(),
            background_commands,
        },
    );
    state_rx
}

#[cfg(test)]
mod workspace_admission_tests {
    use super::*;

    #[tokio::test]
    async fn queued_mutation_rejects_child_workspace_operation() {
        let (shutdown, _) = watch::channel(false);
        let registry = Arc::new(RunRegistry::new(shutdown));
        let claim = registry.claim_inactive_run("child").await.unwrap();
        let ticket = claim.issue_child_workspace_ticket();
        let lease = ticket.lease();
        tokio::pin!(lease);
        assert!(futures::poll!(&mut lease).is_pending());
        let mutation = registry.snapshot_run("child");
        tokio::pin!(mutation);
        assert!(futures::poll!(&mut mutation).is_pending());

        drop(claim);
        let lease = lease.await.expect("current inactive child");
        let rejected = futures::poll!(&mut mutation);
        assert!(matches!(rejected, std::task::Poll::Ready(Err(error))
            if error == "gremlin child is busy with child workspace commands"));
        drop(lease);

        let admitted = registry
            .claim_inactive_mutation("child", || "live".to_owned())
            .await;
        assert!(admitted.is_ok());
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
            let (shutdown, _) = watch::channel(false);
            let registry = Arc::new(RunRegistry::new(shutdown));
            let reservation = registry.reserve_chat_id().await.unwrap();
            let claimed = registry.claim_chat_reservation_for_test(reservation).await;
            let gremlin = crate::executor::gremlin::Gremlin::init_chat(
                claimed,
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
                .register_prepared_chat_for_test(gremlin, CancelToken::new())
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
        let (shutdown, _) = watch::channel(false);
        let registry = Arc::new(RunRegistry::new(shutdown));
        let reservation = registry.reserve_chat_id().await.unwrap();
        let claimed = registry.claim_chat_reservation_for_test(reservation).await;
        let gremlin = crate::executor::gremlin::Gremlin::init_chat(
            claimed,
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
            .register_prepared_chat_for_test(gremlin, cancel.clone())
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
        let inactive = registry.claim_inactive_run(&id);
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
        let claim = tokio::time::timeout(std::time::Duration::from_secs(2), inactive)
            .await
            .unwrap()
            .unwrap();
        drop(claim);
    }

    #[tokio::test]
    async fn delayed_child_stop_cannot_take_a_replacement_launch() {
        use crate::executor::test_harness::{exec, GremlinBuilder};
        use std::time::Duration;
        use tokio::io::AsyncWriteExt;

        let (sandbox_a, worker_a) = GremlinBuilder::new([]).random_id().build();
        let id = worker_a.id().to_string();
        let registry = worker_a.runtime_config.registry.clone().unwrap();
        let claim = registry.claim_inactive_run(&id).await.unwrap();
        let (launched_a, stop_a) = registry
            .launch_claimed_child(claim, worker_a)
            .await
            .unwrap();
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
        let claim = registry.claim_inactive_run(&id).await.unwrap();
        let (launched_b, _) = registry
            .launch_claimed_child(claim, worker_b)
            .await
            .unwrap();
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
        let reservation = registry.reserve_chat_id().await.unwrap();
        let claimed = registry.claim_chat_reservation_for_test(reservation).await;
        let worker_a = Gremlin::init_chat(
            claimed,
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
            .register_prepared_chat_for_test(worker_a, cancel_a.clone())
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
        let claim = InactiveRunClaim {
            claim: gate,
            registry: registry.clone(),
        };
        let worker_b = Gremlin::open_claimed(&claim).unwrap();
        assert_eq!(worker_b.id().as_str(), id);
        let cancel_b = CancelToken::new();
        let mut worker_b = worker_b;
        {
            let mut runs = registry.runs.write().await;
            assert!(!runs.contains_key(&id));
            RunRegistry::insert_chat(&registry, &mut runs, &id, &mut worker_b, cancel_b.clone());
        }
        drop(claim);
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
    async fn stop_drains_aborted_branch_publication_before_finished_marker() {
        let sandbox = crate::test_support::Sandbox::new();
        let (shutdown, _) = watch::channel(false);
        let registry = Arc::new(RunRegistry::new(shutdown));
        let reservation = registry.reserve_chat_id().await.unwrap();
        let claimed = registry.claim_chat_reservation_for_test(reservation).await;
        let gremlin = crate::executor::gremlin::Gremlin::init_chat(
            claimed,
            &crate::model_uri::ModelURI::parse("openai/true").unwrap(),
            "helpful",
            sandbox.path(),
            &Default::default(),
            std::sync::Arc::new(crate::config::Config::default()),
        )
        .unwrap();
        let id = gremlin.id().to_string();
        let pin = crate::executor::state::AttemptPin::select(&id);
        gremlin.worker().assert_attempt_pin(&pin);
        let publication = gremlin.worker().bind_aborted_branch_publication();
        let assert_unpublished = gremlin.worker().bind_aborted_branch_assertion();
        gremlin
            .worker()
            .enter_cursor(&[], serde_json::json!({"type":"branch","done":false}))
            .unwrap();
        let lock = pin.lock_registry();
        let cancel = crate::clients::CancelToken::new();
        let _gremlin = registry
            .register_prepared_chat_for_test(gremlin, cancel.clone())
            .await;
        let task = tokio::spawn(publication);
        registry.runs.write().await.get_mut(&id).unwrap().task = Some(task);
        tokio::time::timeout(std::time::Duration::from_secs(5), async {
            while !pin.has_publication_staging() {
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
            assert!(!pin.has_finished_marker());
        }
        // Check cleanup while the lock is still held if stop finished early.
        if stopped.is_ok() {
            assert!(!pin.has_publication_staging());
        }
        drop(lock);
        if stopped.is_err() {
            stopping.await.unwrap();
        }
        assert!(pin.has_finished_marker());
        assert_unpublished.await;
        assert!(!pin.has_publication_staging());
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
        let reservation = registry.reserve_chat_id().await.unwrap();
        let claimed = registry.claim_chat_reservation_for_test(reservation).await;
        let gremlin = crate::executor::gremlin::Gremlin::init_chat(
            claimed,
            &model,
            "helpful",
            root.path(),
            &HashMap::new(),
            std::sync::Arc::new(crate::config::Config::default()),
        )
        .unwrap();
        let id = gremlin.id().to_string();
        let _gremlin = registry
            .register_prepared_chat_for_test(gremlin, CancelToken::new())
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
