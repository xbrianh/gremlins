//! Per-session task that owns session-scoped state and serializes transitions.
//!
//! Each [`SessionTaskHandle`] sends requests through a [`SessionTaskMsg`] mailbox
//! to the task that owns parked chat gremlins, turn admission, input bindings,
//! listener and auxiliary socket tasks, and teardown. Run operations consult the
//! shared [`RunRegistry`] through its async methods.

#[cfg(test)]
#[path = "session_task_owner_tests.rs"]
mod owner_tests;

use std::collections::{HashMap, HashSet};
use std::future::Future;
use std::path::PathBuf;
use std::sync::{Arc, Mutex, Weak};

use serde_json::Value;

use tokio::sync::{mpsc, oneshot, watch};
use tokio::task::JoinHandle;

use crate::clients::cancel::CancelToken;
use crate::executor::gremlin::{validate_gremlin_id, Gremlin};
use crate::executor::socket;

use super::chat::CurrentTurn;
use super::chat_handle::{ChatGremlinHandle, ChatSubmission};
use super::input_wire::{Command, Descriptor};
use super::run_registry::{LiveInput, RunRegistry};

use super::SessionRegistry;
use crate::clients::execution_input::{InputControl, InputSender, Receipt};

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum CancelMode {
    Soft,
    Hard,
}

pub(super) enum TurnOutcome {
    InterruptedStage,
    RestoredCheckpoint,
    Complete,
}

/// Cancellation disposition is owned and updated only by the session actor.
pub(crate) struct TurnCancellation {
    token: Arc<CancelToken>,
    disposition: TurnDisposition,
}

enum TurnDisposition {
    Pending(CancelMode),
    Finalized(CancelMode),
}

impl TurnCancellation {
    pub(crate) fn new(token: Arc<CancelToken>) -> Self {
        Self {
            token,
            disposition: TurnDisposition::Pending(CancelMode::Soft),
        }
    }

    fn token(&self) -> &Arc<CancelToken> {
        &self.token
    }

    fn finalize(&mut self) -> CancelMode {
        let mode = match self.disposition {
            TurnDisposition::Pending(mode) | TurnDisposition::Finalized(mode) => mode,
        };
        self.disposition = TurnDisposition::Finalized(mode);
        mode
    }

    fn cancel(&mut self, mode: CancelMode) {
        if let TurnDisposition::Pending(current) = &mut self.disposition {
            if mode == CancelMode::Hard {
                *current = mode;
            }
            self.token.cancel();
        }
    }
}

/// Exact input capability that can be closed by its session.
pub(crate) struct BoundInput {
    sender: InputSender,
    binding: Arc<InputBinding>,
}

struct InputBinding {
    open: Mutex<bool>,
    closed: watch::Sender<bool>,
}

impl InputBinding {
    fn close(&self) {
        *self.open.lock().unwrap_or_else(|e| e.into_inner()) = false;
        self.closed.send_replace(true);
    }
}

impl BoundInput {
    /// Serialize submission with session closure: a closed binding cannot send.
    pub(super) fn enqueue(&self, command: Command<'_>) -> Result<Receipt, String> {
        let open = self.binding.open.lock().unwrap_or_else(|e| e.into_inner());
        if !*open {
            return Err("input binding is closed".into());
        }
        let (req_id, control) = match command {
            Command::Message { req_id, text } => {
                return self
                    .sender
                    .try_send(req_id.to_owned(), text.to_owned())
                    .map_err(|error| error.to_string());
            }
            Command::Pause { req_id } => (req_id, InputControl::Pause),
            Command::Step { req_id } => (req_id, InputControl::Step),
            Command::Resume { req_id } => (req_id, InputControl::Resume),
            Command::Bail { req_id, reason } => {
                (req_id, InputControl::Bail(reason.map(str::to_owned)))
            }
        };
        self.sender
            .try_control(req_id.to_owned(), control)
            .map_err(|error| error.to_string())
    }

    /// Completes when the execution revokes its input sender.
    pub(crate) async fn revoked(&self) {
        self.sender.closed().await;
    }

    pub(crate) fn close(&self) {
        self.binding.close();
    }

    /// Completes when the binding closes, including session closure.
    pub(crate) async fn closed(&self) {
        let mut closed = self.binding.closed.subscribe();
        let _ = closed.wait_for(|closed| *closed).await;
    }
}

#[derive(Debug)]
pub(super) enum BindInputError {
    Message(String),
    NotOwned(String),
}

/// Resolve global input without granting authority over session chat runs.
pub(super) async fn bind_global(
    descriptor: Descriptor,
    registry: &Arc<RunRegistry>,
) -> Result<BoundInput, BindInputError> {
    resolve_input(descriptor, registry, None).await
}

async fn resolve_input(
    descriptor: Descriptor,
    registry: &Arc<RunRegistry>,
    chat_ids: Option<&HashSet<String>>,
) -> Result<BoundInput, BindInputError> {
    let error = |message: &str| BindInputError::Message(message.to_owned());
    let run_id = descriptor.run_id();
    let stage_run_id = descriptor.stage_run_id();
    let stage = descriptor.stage();
    let live_input = registry
        .get_live_input(run_id)
        .await
        .ok_or_else(|| error("run is not live"))?;
    let interactive = match live_input {
        LiveInput::Chat(_) if !chat_ids.is_some_and(|ids| ids.contains(run_id)) => {
            return Err(BindInputError::NotOwned(run_id.to_owned()));
        }
        LiveInput::Chat(interactive) | LiveInput::NonChat(interactive) => interactive,
    };
    let (_, sender) = interactive
        .resolve_input(run_id, stage_run_id, stage)
        .ok_or_else(|| {
            let target = interactive.target();
            let message = if target.stage_run_id() == Some(stage_run_id)
                && !target.end_signal().is_ended()
            {
                "execution input is unavailable: input registration is not ready (execution may be preparing)"
            } else {
                "execution input is unavailable or stale: no matching live input registration (execution may be preparing)"
            };
            error(message)
        })?;
    if descriptor
        .nonce
        .is_some_and(|nonce| sender.nonce() != Some(nonce))
    {
        return Err(error("execution has been replaced; target is stale"));
    }
    // Best-effort pre-check only; revocation can still race the subsequent send,
    // whose rejection remains authoritative.
    if sender.is_closed() {
        return Err(error("execution input is revoked"));
    }
    let (closed, _) = watch::channel(false);
    Ok(BoundInput {
        sender,
        binding: Arc::new(InputBinding {
            open: Mutex::new(true),
            closed,
        }),
    })
}

// ---------------------------------------------------------------------------
// SessionState
// ---------------------------------------------------------------------------

/// Everything the session task knows about one client session.
///
/// The task is the only writer, so no lock is needed around this state.
struct SessionState {
    session_id: String,
    /// Task that owns the session's `UnixListener`, stashed so teardown can
    /// stop accepting new connections before the socket is unlinked.
    listener_task: Option<JoinHandle<()>>,
    /// Chat gremlins parked in the session, keyed by gremlin id. A gremlin is
    /// moved out while a turn runs and re-inserted when the turn finishes.
    chat_gremlins: HashMap<String, Gremlin>,
    /// Gremlin ids owned by this session. Kept separate from `chat_gremlins`
    /// because an in-flight turn temporarily removes its gremlin from the map
    /// without relinquishing ownership.
    chat_ids: HashSet<String>,
    /// Reserved identity for the next fresh session chat, owned through `chat_ids`.
    /// Concurrent fresh launches share it and serialize on its ID lock.
    reserved_chat_run_id: Option<String>,
    /// The in-flight chat turn, if any.
    current_turn: Option<CurrentTurn>,
    retiring_turn: Option<CurrentTurn>,
    /// Auxiliary socket tasks (log follow, debug) opened on the session
    /// socket. Aborted when the session dies.
    aux_sockets: Vec<JoinHandle<()>>,
    /// Set when the main socket reached EOF/error; rejects newly-arriving aux
    /// connections. Distinct from `torn_down`.
    closed: bool,
    /// Set when teardown has begun. Makes teardown idempotent.
    torn_down: bool,
    input_bindings: Vec<Weak<InputBinding>>,
    retirement_done: Option<watch::Receiver<bool>>,
    chat_admission: Option<watch::Receiver<()>>,
    queued_chat_admission: Option<watch::Sender<()>>,
    /// The session's persistent chat-gremlin task handle, if one has been
    /// spawned. Dropped on teardown, which closes the prompt channel and lets
    /// the task exit.
    chat_handle: Option<ChatGremlinHandle>,
    /// State root used to unlink the session socket after teardown.
    state_root: PathBuf,
}

impl SessionState {
    fn new(session_id: String) -> Self {
        Self {
            session_id,
            listener_task: None,
            chat_gremlins: HashMap::new(),
            chat_ids: HashSet::new(),
            reserved_chat_run_id: None,
            current_turn: None,
            retiring_turn: None,
            aux_sockets: Vec::new(),
            closed: false,
            torn_down: false,
            input_bindings: Vec::new(),
            retirement_done: None,
            chat_admission: None,
            queued_chat_admission: None,
            chat_handle: None,
            state_root: PathBuf::new(),
        }
    }

    fn owns_active_chat(&self, id: &str) -> bool {
        !self.closed
            && !self.torn_down
            && self.retirement_done.is_none()
            && self.chat_ids.contains(id)
    }

    fn can_launch_chat(&self) -> bool {
        !self.closed && !self.torn_down && self.retirement_done.is_none()
    }

    /// Register and park a fresh chat. The launcher holds its ID lock.
    async fn commit_fresh_chat(
        &mut self,
        registry: &Arc<RunRegistry>,
        gremlin: Gremlin,
        handle: ChatGremlinHandle,
    ) -> bool {
        let id = gremlin.id().to_string();
        if self.reserved_chat_run_id.as_deref() != Some(id.as_str())
            || !self.owns_active_chat(&id)
            || handle.id != id
            || self.chat_gremlins.contains_key(&id)
        {
            return false;
        }
        let Some((gremlin, membership)) =
            registry.register_chat(gremlin, handle.cancel.clone()).await
        else {
            return false;
        };
        self.chat_gremlins.insert(id, gremlin);
        self.reserved_chat_run_id = None;
        self.chat_handle = Some(handle);
        drop(membership);
        true
    }

    fn close_input_bindings(&mut self) {
        for binding in self
            .input_bindings
            .drain(..)
            .filter_map(|binding| binding.upgrade())
        {
            binding.close();
        }
    }

    /// True when the session is open, with no turn, pending admission or chat
    /// retirement. A live driver must have its gremlin parked; otherwise a
    /// fresh driver can be created.
    fn is_idle_for_chat(&self) -> bool {
        self.can_admit_chat()
            && self.chat_handle.as_ref().is_none_or(|handle| {
                handle.is_finished() || self.chat_gremlins.contains_key(&handle.id)
            })
    }

    /// Match and record cancellation without releasing turn admission.
    fn cancel_chat_turn(
        &mut self,
        id: Option<&str>,
        token: Option<&str>,
        mode: CancelMode,
    ) -> Option<watch::Receiver<bool>> {
        if let Some(current) = self.current_turn.as_mut().or(self.retiring_turn.as_mut()) {
            if !id.is_none_or(|id| id == current.id)
                || !token.is_none_or(|token| Some(token) == current.turn.as_deref())
            {
                return None;
            }
            current.cancel.cancel(mode);
            return Some(current.done.clone());
        }
        if mode == CancelMode::Hard {
            for (worker_id, gremlin) in &mut self.chat_gremlins {
                if self.chat_ids.contains(worker_id) && id.is_none_or(|id| id == worker_id) {
                    gremlin.clear_interrupted_for(token);
                }
            }
        }
        None
    }

    fn clean_chat_admission(&mut self) {
        if self
            .chat_handle
            .as_ref()
            .is_some_and(|handle| handle.is_finished())
        {
            self.queued_chat_admission = None;
        }
    }

    fn can_admit_chat(&self) -> bool {
        self.can_launch_chat()
            && self.current_turn.is_none()
            && self
                .chat_admission
                .as_ref()
                .is_none_or(|pending| pending.has_changed().is_err())
    }

    fn reserve_chat_admission(&mut self) -> watch::Sender<()> {
        let (sender, receiver) = watch::channel(());
        self.chat_admission = Some(receiver);
        sender
    }

    fn submit_chat(&mut self, id: &str, submission: ChatSubmission) -> bool {
        if !self.owns_active_chat(id) || self.current_turn.is_some() {
            return false;
        }
        let Some(handle) = self.chat_handle.as_ref() else {
            return false;
        };
        if handle.id != id || !handle.matches_submission(&submission) {
            return false;
        }
        if handle.submission_closed() {
            self.chat_handle = None;
            self.queued_chat_admission = None;
            return false;
        }
        if !self.chat_gremlins.contains_key(id) {
            return false;
        }
        let accepted = handle.try_submit(submission);
        if !accepted && handle.submission_closed() {
            self.chat_handle = None;
            self.queued_chat_admission = None;
        }
        accepted
    }

    fn begin_compact(&mut self) -> Result<(Gremlin, watch::Sender<()>), String> {
        let id = self
            .chat_handle
            .as_ref()
            .map(|handle| handle.id.clone())
            .or_else(|| self.chat_ids.iter().next().cloned())
            .ok_or_else(|| "no active chat session to compact".to_string())?;
        self.clean_chat_admission();
        if !self.can_admit_chat() {
            return Err("cannot compact while a chat turn is active".into());
        }
        let gremlin = self
            .chat_gremlins
            .remove(&id)
            .ok_or_else(|| "active chat gremlin not found".to_string())?;
        let admission = self.reserve_chat_admission();
        Ok((gremlin, admission))
    }

    fn retire_chat(&mut self, id: &str) -> Option<Option<watch::Receiver<bool>>> {
        if !self.chat_ids.remove(id) {
            return None;
        }
        if self.reserved_chat_run_id.as_deref() == Some(id) {
            self.reserved_chat_run_id = None;
        }
        self.chat_gremlins.remove(id);
        if self
            .chat_handle
            .as_ref()
            .is_some_and(|handle| handle.id == id)
        {
            self.queued_chat_admission = None;
            if let Some(handle) = self.chat_handle.take() {
                handle.cancel.cancel();
            }
        }
        Some(self.cancel_turn(Some(id)))
    }

    fn cancel_turn(&mut self, id: Option<&str>) -> Option<watch::Receiver<bool>> {
        let cur = self.current_turn.as_mut()?;
        if let Some(id) = id {
            if cur.id != id {
                return None;
            }
        }
        cur.cancel.cancel(CancelMode::Soft);
        Some(cur.done.clone())
    }

    /// Take everything a teardown needs out of the session. Idempotent: a
    /// session already torn down yields `None`.
    fn take_teardown(&mut self, abort_listener: bool) -> Option<TeardownJob> {
        if self.torn_down {
            return None;
        }
        self.torn_down = true;
        self.closed = true;
        self.close_input_bindings();

        let retirement = self.take_chat_retirement();
        let aux_sockets = std::mem::take(&mut self.aux_sockets);
        let mut listener_task = self.listener_task.take();
        if !abort_listener {
            // The listener is already exiting on its own; just drop the handle.
            listener_task = None;
        }

        Some(TeardownJob {
            session_id: self.session_id.clone(),
            state_root: self.state_root.clone(),
            listener_task,
            aux_sockets,
            retirement,
        })
    }

    fn take_chat_retirement(&mut self) -> ChatRetirement {
        self.queued_chat_admission = None;
        if let Some(handle) = self.chat_handle.take() {
            handle.cancel.cancel();
        }
        let turn_done = self.cancel_turn(None);
        if let Some(turn) = self.current_turn.take() {
            self.retiring_turn = Some(turn);
        }
        self.reserved_chat_run_id = None;
        ChatRetirement {
            chat_ids: self.chat_ids.drain().collect(),
            chat_gremlins: std::mem::take(&mut self.chat_gremlins),
            turn_done,
            previous_done: self.retirement_done.take(),
        }
    }

    /// Resolve the model in use by a session's chat gremlin — parked first,
    /// then live in the run map (an in-flight turn parks its gremlin outside
    /// the session).
    async fn session_chat_model(
        &self,
        registry: &Arc<RunRegistry>,
    ) -> Result<Option<String>, crate::executor::RunError> {
        let Some(id) = self
            .chat_gremlins
            .keys()
            .next()
            .cloned()
            .or_else(|| self.current_turn.as_ref().map(|turn| turn.id.clone()))
        else {
            return Ok(None);
        };
        if let Some(worker) = self.chat_gremlins.get(&id) {
            if let Some(model) = worker.recorded_model_label().await? {
                return Ok(Some(model));
            }
        }
        let Some(view) = registry.get_run_view(&id).await else {
            return Ok(None);
        };
        let model = view.status_view()?.model;
        Ok((!model.is_empty()).then_some(model))
    }
}

impl Drop for SessionState {
    fn drop(&mut self) {
        self.close_input_bindings();
    }
}

/// The fields of a session's in-flight turn that callers outside the task
/// need. Deliberately a snapshot: `CurrentTurn` itself stays task-owned.
pub(crate) struct TurnSnapshot {
    #[cfg(test)]
    pub turn: Option<String>,
    pub done: watch::Receiver<bool>,
}

/// Work extracted by `Teardown` and finished by a task spawned from the
/// session loop, so the loop stays responsive while a turn drains.
pub(crate) struct TeardownJob {
    pub(crate) session_id: String,
    pub(crate) state_root: PathBuf,
    pub(crate) listener_task: Option<JoinHandle<()>>,
    pub(crate) aux_sockets: Vec<JoinHandle<()>>,
    retirement: ChatRetirement,
}

struct ChatRetirement {
    previous_done: Option<watch::Receiver<bool>>,
    pub(crate) chat_ids: Vec<String>,
    pub(crate) chat_gremlins: HashMap<String, Gremlin>,
    pub(crate) turn_done: Option<watch::Receiver<bool>>,
}

// ---------------------------------------------------------------------------
// Chat-handle operations
// ---------------------------------------------------------------------------

/// Operation on a session's chat-gremlin handle.
pub(super) enum ChatHandleOp {
    /// Clear a stale handle.
    Clear,
    /// Fetch a clone without removing.
    Get,
    /// Stop the persistent task and its installed turn, then take the handle.
    Take,
}

/// Reply from a [`ChatHandleOp`].
pub(super) enum ChatHandleReply {
    ClearAck,
    Get(Option<ChatGremlinHandle>),
    Take(Option<ChatGremlinHandle>),
}

/// The reply a [`ChatHandleOp`] yields when the session task is gone.
fn chat_handle_default(op: &ChatHandleOp) -> ChatHandleReply {
    match op {
        ChatHandleOp::Clear => ChatHandleReply::ClearAck,
        ChatHandleOp::Get => ChatHandleReply::Get(None),
        ChatHandleOp::Take => ChatHandleReply::Take(None),
    }
}

// ---------------------------------------------------------------------------
// Messages
// ---------------------------------------------------------------------------

/// One request or notification for a session task.
///
/// Variants that need a reply carry a `oneshot::Sender`. The enum is large on
/// purpose: `ReinsertGremlin` moves a whole [`Gremlin`] back into the session.
#[allow(clippy::large_enum_variant)]
pub(super) enum SessionTaskMsg {
    ReplaceChat {
        sender: mpsc::UnboundedSender<SessionTaskMsg>,
        respond: oneshot::Sender<Result<String, String>>,
    },
    CompleteReplacement {
        result: Result<String, String>,
        respond: oneshot::Sender<Result<String, String>>,
    },
    /// Move a parked gremlin out of the session (a turn is starting).
    TakeGremlin {
        id: String,
        respond: oneshot::Sender<Option<Gremlin>>,
    },
    TakeTurnGremlin {
        id: String,
        cancel: Arc<CancelToken>,
        respond: oneshot::Sender<Option<Gremlin>>,
    },
    BeginCompact {
        respond: oneshot::Sender<Result<(Gremlin, watch::Sender<()>), String>>,
    },
    /// Re-insert a finished turn's gremlin if the session still owns it and
    /// the run-map entry is still live. `false` means the gremlin was dropped.
    ReinsertGremlin {
        id: String,
        gremlin: Gremlin,
        respond: oneshot::Sender<bool>,
    },
    GetCurrentTurn {
        respond: oneshot::Sender<Option<TurnSnapshot>>,
    },
    SetCurrentTurn {
        turn: CurrentTurn,
        respond: oneshot::Sender<bool>,
    },
    /// Clear `current_turn` if it still points at `cancel` (Arc identity).
    ClearCurrentTurn {
        cancel: Arc<CancelToken>,
        respond: oneshot::Sender<()>,
    },
    FinalizeTurn {
        outcome: TurnOutcome,
        cancel: Arc<CancelToken>,
        respond: oneshot::Sender<Option<CancelMode>>,
    },
    /// Match identity, record the mode and cancel in one transition.
    CancelTurn {
        id: Option<String>,
        turn: Option<String>,
        mode: CancelMode,
        respond: oneshot::Sender<Option<watch::Receiver<bool>>>,
    },
    RetireChat {
        id: String,
        respond: oneshot::Sender<Option<Option<watch::Receiver<bool>>>>,
    },
    SubmitChat {
        id: String,
        submission: ChatSubmission,
        admission: watch::Sender<()>,
        respond: oneshot::Sender<bool>,
    },
    AdmitChat {
        respond: oneshot::Sender<Option<watch::Sender<()>>>,
    },
    BindInput {
        descriptor: Descriptor,
        respond: oneshot::Sender<Result<BoundInput, BindInputError>>,
    },
    IsClosed {
        respond: oneshot::Sender<bool>,
    },
    /// Check whether the session is idle for a new session chat prompt.
    #[cfg(test)]
    IsIdleForChat {
        respond: oneshot::Sender<bool>,
    },
    /// Mark the session closed and cancel the in-flight turn.
    MarkClosed {
        respond: oneshot::Sender<()>,
    },
    ReserveChatRunId {
        id: String,
        respond: oneshot::Sender<bool>,
    },
    /// The reserved fresh-chat ID, or `Err` when the session cannot launch.
    ChatLaunchId {
        respond: oneshot::Sender<Result<Option<String>, ()>>,
    },
    CommitFreshChat {
        gremlin: Gremlin,
        handle: ChatGremlinHandle,
        respond: oneshot::Sender<bool>,
    },
    ParkRedrivenChat {
        gremlin: Gremlin,
        handle: ChatGremlinHandle,
        respond: oneshot::Sender<bool>,
    },
    GetChatRunId {
        respond: oneshot::Sender<Option<String>>,
    },
    RemoveChatId {
        id: String,
        respond: oneshot::Sender<bool>,
    },
    #[cfg(test)]
    GetChatIds {
        respond: oneshot::Sender<Vec<String>>,
    },
    GetChatGremlinKeys {
        respond: oneshot::Sender<Vec<String>>,
    },
    /// Observe, clear, or stop the persistent task through its owner.
    ChatHandleOp {
        op: ChatHandleOp,
        respond: oneshot::Sender<ChatHandleReply>,
    },
    /// Start teardown; mailbox closure acknowledges the completed drain.
    Teardown {
        sender: mpsc::UnboundedSender<SessionTaskMsg>,
        abort_listener: bool,
    },
    FinishTeardown,
    SetListenerTask {
        task: JoinHandle<()>,
        respond: oneshot::Sender<()>,
    },
    PushAuxSocket {
        task: JoinHandle<()>,
        respond: oneshot::Sender<()>,
    },
    /// The model of the session's chat gremlin, live or parked.
    GetChatModel {
        respond: oneshot::Sender<Result<Option<String>, String>>,
    },
}

// ---------------------------------------------------------------------------
// SessionTaskHandle
// ---------------------------------------------------------------------------

/// Lightweight sender for a session task's mailbox.
///
/// Every method is fail-safe: if the task is gone (its mailbox closed), the
/// call returns the "session is gone" answer rather than panicking, so callers
/// never have to distinguish "no such session" from "session task died".
#[derive(Clone)]
pub(crate) struct SessionTaskHandle {
    tx: mpsc::UnboundedSender<SessionTaskMsg>,
}

impl SessionTaskHandle {
    pub(crate) async fn replace_chat(&self) -> Result<String, String> {
        let (respond, receive) = oneshot::channel();
        self.tx
            .send(SessionTaskMsg::ReplaceChat {
                sender: self.tx.clone(),
                respond,
            })
            .map_err(|_| "session is closed".to_string())?;
        receive
            .await
            .unwrap_or_else(|_| Err("session is closed".to_string()))
    }

    fn new(tx: mpsc::UnboundedSender<SessionTaskMsg>) -> Self {
        Self { tx }
    }

    /// Move a parked gremlin out of the session. `None` if the session is
    /// gone or owns no gremlin by that id.
    pub(crate) async fn take_gremlin(&self, id: &str) -> Option<Gremlin> {
        let (respond, rx) = oneshot::channel();
        if self
            .tx
            .send(SessionTaskMsg::TakeGremlin {
                id: id.to_string(),
                respond,
            })
            .is_err()
        {
            return None;
        }
        rx.await.unwrap_or(None)
    }

    pub(crate) async fn take_turn_gremlin(
        &self,
        id: &str,
        cancel: Arc<CancelToken>,
    ) -> Option<Gremlin> {
        let (respond, receive) = oneshot::channel();
        self.tx
            .send(SessionTaskMsg::TakeTurnGremlin {
                id: id.to_string(),
                cancel,
                respond,
            })
            .ok()?;
        receive.await.ok().flatten()
    }

    async fn begin_compact(&self) -> Result<(Gremlin, watch::Sender<()>), String> {
        let (respond, receive) = oneshot::channel();
        self.tx
            .send(SessionTaskMsg::BeginCompact { respond })
            .map_err(|_| "no active chat session to compact".to_string())?;
        receive
            .await
            .unwrap_or_else(|_| Err("no active chat session to compact".into()))
    }

    pub(crate) async fn compact_chat<F, Fut>(&self, operation: F) -> Value
    where
        F: FnOnce(Gremlin) -> Fut + Send + 'static,
        Fut: Future<Output = (Gremlin, Value)> + Send + 'static,
    {
        let session = self.clone();
        tokio::spawn(async move {
            let (gremlin, admission) = match session.begin_compact().await {
                Ok(started) => started,
                Err(error) => return super::error_response(&error),
            };
            let id = gremlin.id().to_string();
            let (gremlin, response) = operation(gremlin).await;
            session.reinsert_gremlin(&id, gremlin).await;
            drop(admission);
            response
        })
        .await
        .expect("chat compaction task failed")
    }

    /// Re-insert a finished turn's gremlin. `false` if the session is gone or
    /// no longer owns the id.
    pub(crate) async fn reinsert_gremlin(&self, id: &str, gremlin: Gremlin) -> bool {
        let (respond, rx) = oneshot::channel();
        if self
            .tx
            .send(SessionTaskMsg::ReinsertGremlin {
                id: id.to_string(),
                gremlin,
                respond,
            })
            .is_err()
        {
            return false;
        }
        rx.await.unwrap_or(false)
    }

    pub(crate) async fn get_current_turn(&self) -> Option<TurnSnapshot> {
        let (respond, rx) = oneshot::channel();
        if self
            .tx
            .send(SessionTaskMsg::GetCurrentTurn { respond })
            .is_err()
        {
            return None;
        }
        rx.await.unwrap_or(None)
    }

    /// Install a turn only while the session is open, owns its id, and is idle.
    pub(crate) async fn set_current_turn(&self, turn: CurrentTurn) -> bool {
        let (respond, rx) = oneshot::channel();
        if self
            .tx
            .send(SessionTaskMsg::SetCurrentTurn { turn, respond })
            .is_err()
        {
            return false;
        }
        rx.await.unwrap_or(false)
    }

    pub(crate) async fn clear_current_turn(&self, cancel: Arc<CancelToken>) {
        let (respond, receive) = oneshot::channel();
        if self
            .tx
            .send(SessionTaskMsg::ClearCurrentTurn { cancel, respond })
            .is_ok()
        {
            let _ = receive.await;
        }
    }

    pub(super) async fn finalize_turn(
        &self,
        cancel: Arc<CancelToken>,
        outcome: TurnOutcome,
    ) -> Option<CancelMode> {
        let (respond, receive) = oneshot::channel();
        self.tx
            .send(SessionTaskMsg::FinalizeTurn {
                cancel,
                outcome,
                respond,
            })
            .ok()?;
        receive.await.ok().flatten()
    }

    /// Cancel the current turn, optionally filtered to `id`. Returns the
    /// turn's `done` receiver so the caller can wait for completion.
    #[cfg(test)]
    pub(crate) async fn cancel_turn(&self, id: Option<&str>) -> Option<watch::Receiver<bool>> {
        let (respond, rx) = oneshot::channel();
        if self
            .tx
            .send(SessionTaskMsg::CancelTurn {
                id: id.map(str::to_string),
                turn: None,
                mode: CancelMode::Soft,
                respond,
            })
            .is_err()
        {
            return None;
        }
        rx.await.unwrap_or(None)
    }

    pub(crate) async fn cancel_chat_turn(&self, turn: Option<String>, mode: CancelMode) {
        let (respond, rx) = oneshot::channel();
        let _ = self.tx.send(SessionTaskMsg::CancelTurn {
            id: None,
            turn,
            mode,
            respond,
        });
        let _ = rx.await;
    }

    pub(crate) async fn retire_chat(&self, id: &str) -> Option<Option<watch::Receiver<bool>>> {
        let (respond, receive) = oneshot::channel();
        self.tx
            .send(SessionTaskMsg::RetireChat {
                id: id.to_string(),
                respond,
            })
            .ok()?;
        receive.await.ok().flatten()
    }

    pub(crate) async fn submit_chat(
        &self,
        id: &str,
        admission: watch::Sender<()>,
        submission: ChatSubmission,
    ) -> bool {
        let (respond, receive) = oneshot::channel();
        if self
            .tx
            .send(SessionTaskMsg::SubmitChat {
                id: id.to_string(),
                submission,
                admission,
                respond,
            })
            .is_err()
        {
            return false;
        }
        receive.await.unwrap_or(false)
    }

    pub(crate) async fn admit_chat(&self) -> Option<watch::Sender<()>> {
        let (respond, receive) = oneshot::channel();
        self.tx.send(SessionTaskMsg::AdmitChat { respond }).ok()?;
        receive.await.ok().flatten()
    }

    pub(super) async fn bind_input(
        &self,
        descriptor: Descriptor,
    ) -> Result<BoundInput, BindInputError> {
        let (respond, receive) = oneshot::channel();
        self.tx
            .send(SessionTaskMsg::BindInput {
                descriptor,
                respond,
            })
            .map_err(|_| BindInputError::Message("session is closed".into()))?;
        receive
            .await
            .unwrap_or_else(|_| Err(BindInputError::Message("session is closed".into())))
    }

    /// `true` when the session is gone or has been marked closed.
    pub(crate) async fn is_closed(&self) -> bool {
        let (respond, rx) = oneshot::channel();
        if self.tx.send(SessionTaskMsg::IsClosed { respond }).is_err() {
            return true;
        }
        rx.await.unwrap_or(true)
    }

    pub(crate) async fn mark_closed(&self) {
        let (respond, rx) = oneshot::channel();
        if self
            .tx
            .send(SessionTaskMsg::MarkClosed { respond })
            .is_err()
        {
            return;
        }
        let _ = rx.await;
    }

    pub(super) async fn reserve_chat_run_id(&self, id: String) -> bool {
        let (respond, rx) = oneshot::channel();
        if self
            .tx
            .send(SessionTaskMsg::ReserveChatRunId { id, respond })
            .is_err()
        {
            return false;
        }
        rx.await.unwrap_or(false)
    }

    /// Read the reservation without consuming it; successful parking commits it.
    pub(crate) async fn get_chat_run_id(&self) -> Option<String> {
        let (respond, rx) = oneshot::channel();
        self.tx
            .send(SessionTaskMsg::GetChatRunId { respond })
            .ok()?;
        rx.await.ok().flatten()
    }

    pub(crate) async fn remove_chat_id(&self, id: &str) -> bool {
        let (respond, rx) = oneshot::channel();
        if self
            .tx
            .send(SessionTaskMsg::RemoveChatId {
                id: id.to_string(),
                respond,
            })
            .is_err()
        {
            return false;
        }
        rx.await.unwrap_or(false)
    }

    #[cfg(test)]
    pub(crate) async fn get_chat_ids(&self) -> Vec<String> {
        let (respond, rx) = oneshot::channel();
        if self
            .tx
            .send(SessionTaskMsg::GetChatIds { respond })
            .is_err()
        {
            return Vec::new();
        }
        rx.await.unwrap_or_default()
    }

    pub(crate) async fn get_chat_gremlin_keys(&self) -> Vec<String> {
        let (respond, rx) = oneshot::channel();
        if self
            .tx
            .send(SessionTaskMsg::GetChatGremlinKeys { respond })
            .is_err()
        {
            return Vec::new();
        }
        rx.await.unwrap_or_default()
    }

    async fn chat_handle_op(&self, op: ChatHandleOp) -> ChatHandleReply {
        let default = chat_handle_default(&op);
        let (respond, rx) = oneshot::channel();
        if self
            .tx
            .send(SessionTaskMsg::ChatHandleOp { op, respond })
            .is_err()
        {
            return default;
        }
        rx.await.unwrap_or(default)
    }

    pub(super) async fn clear_chat_handle(&self) {
        let _ = self.chat_handle_op(ChatHandleOp::Clear).await;
    }

    pub(super) async fn chat_launch_id(&self) -> Result<Option<String>, ()> {
        let (respond, rx) = oneshot::channel();
        self.tx
            .send(SessionTaskMsg::ChatLaunchId { respond })
            .map_err(|_| ())?;
        rx.await.unwrap_or(Err(()))
    }

    pub(super) fn commit_fresh_chat(
        &self,
        gremlin: Gremlin,
        handle: ChatGremlinHandle,
    ) -> Option<oneshot::Receiver<bool>> {
        let (respond, rx) = oneshot::channel();
        self.tx
            .send(SessionTaskMsg::CommitFreshChat {
                gremlin,
                handle,
                respond,
            })
            .ok()?;
        Some(rx)
    }

    pub(super) async fn park_redriven_chat(
        &self,
        gremlin: Gremlin,
        handle: ChatGremlinHandle,
    ) -> bool {
        let (respond, rx) = oneshot::channel();
        if self
            .tx
            .send(SessionTaskMsg::ParkRedrivenChat {
                gremlin,
                handle,
                respond,
            })
            .is_err()
        {
            return false;
        }
        rx.await.unwrap_or(false)
    }

    /// Stop the session's chat task and turn together, returning its handle.
    pub(crate) async fn take_chat_handle(&self) -> Option<ChatGremlinHandle> {
        match self.chat_handle_op(ChatHandleOp::Take).await {
            ChatHandleReply::Take(handle) => handle,
            _ => None,
        }
    }

    /// Fetch a clone of the session's chat-gremlin handle, without removing it.
    pub(crate) async fn get_chat_handle(&self) -> Option<ChatGremlinHandle> {
        match self.chat_handle_op(ChatHandleOp::Get).await {
            ChatHandleReply::Get(handle) => handle,
            _ => None,
        }
    }

    pub(crate) async fn teardown(&self, abort_listener: bool) {
        let _ = self.tx.send(SessionTaskMsg::Teardown {
            sender: self.tx.clone(),
            abort_listener,
        });
        self.tx.closed().await;
    }

    /// Stash the listener task. Aborts it if the session task is already gone
    /// (no one left to own the handle).
    pub(crate) async fn set_listener_task(&self, task: JoinHandle<()>) {
        let (respond, rx) = oneshot::channel();
        if let Err(err) = self
            .tx
            .send(SessionTaskMsg::SetListenerTask { task, respond })
        {
            if let SessionTaskMsg::SetListenerTask { task, .. } = err.0 {
                task.abort();
            }
            return;
        }
        let _ = rx.await;
    }

    /// Stash an aux socket task. Aborts it if the session task is gone.
    pub(crate) async fn push_aux_socket(&self, task: JoinHandle<()>) {
        let (respond, rx) = oneshot::channel();
        if let Err(err) = self
            .tx
            .send(SessionTaskMsg::PushAuxSocket { task, respond })
        {
            if let SessionTaskMsg::PushAuxSocket { task, .. } = err.0 {
                task.abort();
            }
            return;
        }
        let _ = rx.await;
    }

    pub(crate) async fn get_chat_model(&self) -> Result<Option<String>, String> {
        let (respond, rx) = oneshot::channel();
        if self
            .tx
            .send(SessionTaskMsg::GetChatModel { respond })
            .is_err()
        {
            return Ok(None);
        }
        rx.await.unwrap_or(Ok(None))
    }

    /// Whether the session can admit a prompt: it is open, with no in-flight
    /// turn, pending admission or chat retirement, and any live driver has
    /// its gremlin parked.
    #[cfg(test)]
    pub(crate) async fn is_idle_for_chat(&self) -> bool {
        let (respond, rx) = oneshot::channel();
        if self
            .tx
            .send(SessionTaskMsg::IsIdleForChat { respond })
            .is_err()
        {
            return false;
        }
        rx.await.unwrap_or(false)
    }
}

// ---------------------------------------------------------------------------
// Spawn / loop
// ---------------------------------------------------------------------------

/// Spawn a session task and return its mailbox handle.
pub(crate) fn spawn_session_task(
    state_root: PathBuf,
    session_id: String,
    registry: Arc<RunRegistry>,
    sessions: Option<SessionRegistry>,
) -> SessionTaskHandle {
    let (tx, msg_rx) = mpsc::unbounded_channel();
    tokio::spawn(async move {
        run_session_task(msg_rx, state_root, session_id, registry, sessions).await;
    });
    SessionTaskHandle::new(tx)
}

/// The session loop: process one message at a time, forever (or until
/// teardown).
async fn run_session_task(
    mut msg_rx: mpsc::UnboundedReceiver<SessionTaskMsg>,
    state_root: PathBuf,
    session_id: String,
    registry: Arc<RunRegistry>,
    sessions: Option<SessionRegistry>,
) {
    let mut state = SessionState::new(session_id.clone());
    state.state_root = state_root;

    while let Some(msg) = msg_rx.recv().await {
        match msg {
            SessionTaskMsg::ReplaceChat { sender, respond } => {
                if state.closed || state.torn_down || state.retirement_done.is_some() {
                    let _ = respond.send(Err("session is closed or replacing chat".to_string()));
                    continue;
                }
                let retirement = state.take_chat_retirement();
                let (done_tx, done_rx) = watch::channel(false);
                state.retirement_done = Some(done_rx);
                let registry = Arc::clone(&registry);
                tokio::spawn(async move {
                    complete_chat_retirement(retirement, &registry).await;
                    let result = registry.reserve_chat_id().await;
                    let _ = done_tx.send(true);
                    let _ = sender.send(SessionTaskMsg::CompleteReplacement { result, respond });
                });
            }
            SessionTaskMsg::CompleteReplacement { result, respond } => {
                state.retirement_done = None;
                let result = if state.closed || state.torn_down {
                    Err("session is closed".to_string())
                } else {
                    result.inspect(|id| {
                        state.chat_ids.insert(id.clone());
                        state.reserved_chat_run_id = Some(id.clone());
                    })
                };
                let _ = respond.send(result);
            }
            SessionTaskMsg::TakeGremlin { id, respond } => {
                let gremlin = if state.queued_chat_admission.is_none() {
                    state.chat_gremlins.remove(&id)
                } else {
                    None
                };
                let _ = respond.send(gremlin);
            }
            SessionTaskMsg::TakeTurnGremlin {
                id,
                cancel,
                respond,
            } => {
                let matching = state.owns_active_chat(&id)
                    && state.chat_handle.as_ref().is_some_and(|handle| {
                        handle.id == id && Arc::ptr_eq(&handle.cancel, &cancel)
                    });
                let gremlin = if matching {
                    state.chat_gremlins.remove(&id)
                } else {
                    None
                };
                if gremlin.is_some() {
                    state.queued_chat_admission = None;
                }
                let _ = respond.send(gremlin);
            }
            SessionTaskMsg::BeginCompact { respond } => {
                let result = state.begin_compact();
                let _ = respond.send(result);
            }

            SessionTaskMsg::ReinsertGremlin {
                id,
                gremlin,
                respond,
            } => {
                let membership = registry.live_membership(&id).await;
                // Pin registry membership through the synchronous parking commit.
                let reinserted = if membership.is_some()
                    && state.owns_active_chat(&id)
                    && gremlin.id().as_str() == id
                    && !state.chat_gremlins.contains_key(&id)
                {
                    state.chat_gremlins.insert(id, gremlin);
                    true
                } else {
                    false
                };
                drop(membership);
                let _ = respond.send(reinserted);
            }

            SessionTaskMsg::GetCurrentTurn { respond } => {
                let turn = state.current_turn.as_ref().map(|cur| TurnSnapshot {
                    #[cfg(test)]
                    turn: cur.turn.clone(),
                    done: cur.done.clone(),
                });
                let _ = respond.send(turn);
            }

            SessionTaskMsg::SetCurrentTurn { turn, respond } => {
                let accepted = state.owns_active_chat(&turn.id) && state.current_turn.is_none();
                if accepted {
                    state.current_turn = Some(turn);
                }
                let _ = respond.send(accepted);
            }

            SessionTaskMsg::ClearCurrentTurn { cancel, respond } => {
                let _ = [&mut state.current_turn, &mut state.retiring_turn]
                    .into_iter()
                    .find(|turn| {
                        turn.as_ref()
                            .is_some_and(|turn| Arc::ptr_eq(turn.cancel.token(), &cancel))
                    })
                    .and_then(Option::take);
                let _ = respond.send(());
            }

            SessionTaskMsg::FinalizeTurn {
                cancel,
                outcome,
                respond,
            } => {
                let mode = state
                    .current_turn
                    .iter_mut()
                    .chain(state.retiring_turn.iter_mut())
                    .find(|turn| Arc::ptr_eq(turn.cancel.token(), &cancel))
                    .map(|turn| {
                        let already_finalized =
                            matches!(turn.cancel.disposition, TurnDisposition::Finalized(_));
                        let mode = turn.cancel.finalize();
                        if !already_finalized {
                            if let Some(worker) = state.chat_gremlins.get_mut(&turn.id) {
                                match mode {
                                    CancelMode::Hard => worker.clear_interrupted(),
                                    CancelMode::Soft
                                        if matches!(outcome, TurnOutcome::InterruptedStage) =>
                                    {
                                        worker.mark_interrupted_for(turn.turn.as_deref())
                                    }
                                    CancelMode::Soft => {}
                                }
                            }
                        }
                        mode
                    });
                let _ = respond.send(mode);
            }
            SessionTaskMsg::CancelTurn {
                id,
                turn,
                mode,
                respond,
            } => {
                let done = state.cancel_chat_turn(id.as_deref(), turn.as_deref(), mode);
                let _ = respond.send(done);
            }
            SessionTaskMsg::RetireChat { id, respond } => {
                let result = state.retire_chat(&id);
                let _ = respond.send(result);
            }
            SessionTaskMsg::SubmitChat {
                id,
                submission,
                admission,
                respond,
            } => {
                let accepted = state.submit_chat(&id, submission);
                if accepted {
                    state.queued_chat_admission = Some(admission);
                } else {
                    drop(admission);
                }
                let _ = respond.send(accepted);
            }
            SessionTaskMsg::AdmitChat { respond } => {
                state.clean_chat_admission();
                let admission = state
                    .is_idle_for_chat()
                    .then(|| state.reserve_chat_admission());
                let _ = respond.send(admission);
            }

            SessionTaskMsg::BindInput {
                descriptor,
                respond,
            } => {
                let result = if state.closed || state.torn_down {
                    Err(BindInputError::Message("session is closed".into()))
                } else {
                    resolve_input(descriptor, &registry, Some(&state.chat_ids)).await
                };
                if let Ok(bound) = &result {
                    state
                        .input_bindings
                        .retain(|binding| binding.strong_count() != 0);
                    state.input_bindings.push(Arc::downgrade(&bound.binding));
                }
                let _ = respond.send(result);
            }

            SessionTaskMsg::IsClosed { respond } => {
                let _ = respond.send(state.closed);
            }

            #[cfg(test)]
            SessionTaskMsg::IsIdleForChat { respond } => {
                let _ = respond.send(state.is_idle_for_chat());
            }

            SessionTaskMsg::MarkClosed { respond } => {
                state.closed = true;
                state.close_input_bindings();
                if let Some(cur) = &mut state.current_turn {
                    cur.cancel.cancel(CancelMode::Soft);
                }
                let _ = respond.send(());
            }

            SessionTaskMsg::ReserveChatRunId { id, respond } => {
                let accepted = state.can_launch_chat() && state.reserved_chat_run_id.is_none();
                if accepted {
                    state.chat_ids.insert(id.clone());
                    state.reserved_chat_run_id = Some(id);
                }
                let _ = respond.send(accepted);
            }
            SessionTaskMsg::ChatLaunchId { respond } => {
                let id = state
                    .can_launch_chat()
                    .then(|| state.reserved_chat_run_id.clone())
                    .ok_or(());
                let _ = respond.send(id);
            }
            SessionTaskMsg::CommitFreshChat {
                gremlin,
                handle,
                respond,
            } => {
                let accepted = state.commit_fresh_chat(&registry, gremlin, handle).await;
                let _ = respond.send(accepted);
            }
            SessionTaskMsg::ParkRedrivenChat {
                gremlin,
                handle,
                respond,
            } => {
                let id = gremlin.id().to_string();
                let membership = registry.live_membership(&id).await;
                // Pin registry membership through the synchronous parking commit.
                let accepted = membership.is_some()
                    && state.owns_active_chat(&id)
                    && handle.id == id
                    && !state.chat_gremlins.contains_key(&id);
                if accepted {
                    state.chat_gremlins.insert(id, gremlin);
                    state.chat_handle = Some(handle);
                }
                drop(membership);
                let _ = respond.send(accepted);
            }

            SessionTaskMsg::GetChatRunId { respond } => {
                let _ = respond.send(state.reserved_chat_run_id.clone());
            }

            SessionTaskMsg::RemoveChatId { id, respond } => {
                if state.reserved_chat_run_id.as_deref() == Some(id.as_str()) {
                    state.reserved_chat_run_id = None;
                }
                let _ = respond.send(state.chat_ids.remove(&id));
            }

            #[cfg(test)]
            SessionTaskMsg::GetChatIds { respond } => {
                let ids = state.chat_ids.iter().cloned().collect();
                let _ = respond.send(ids);
            }

            SessionTaskMsg::GetChatGremlinKeys { respond } => {
                let keys = state.chat_gremlins.keys().cloned().collect();
                let _ = respond.send(keys);
            }

            SessionTaskMsg::ChatHandleOp { op, respond } => {
                let reply = match op {
                    ChatHandleOp::Clear => {
                        state.queued_chat_admission = None;
                        state.chat_handle = None;
                        ChatHandleReply::ClearAck
                    }
                    ChatHandleOp::Get => ChatHandleReply::Get(state.chat_handle.clone()),
                    ChatHandleOp::Take => {
                        state.queued_chat_admission = None;
                        let handle = state.chat_handle.take();
                        if let Some(handle) = &handle {
                            handle.cancel.cancel();
                            state.cancel_turn(Some(&handle.id));
                        }
                        ChatHandleReply::Take(handle)
                    }
                };
                let _ = respond.send(reply);
            }

            SessionTaskMsg::Teardown {
                sender,
                abort_listener,
            } => {
                let Some(job) = state.take_teardown(abort_listener) else {
                    continue;
                };
                // Deregister before the drain so control-socket cross-session
                // ops stop routing to a session that is already tearing down.
                if let Some(sessions) = &sessions {
                    sessions
                        .lock()
                        .unwrap_or_else(|e| e.into_inner())
                        .remove(&session_id);
                }
                let registry = Arc::clone(&registry);
                tokio::spawn(async move {
                    complete_teardown(job, registry).await;
                    let _ = sender.send(SessionTaskMsg::FinishTeardown);
                });
            }

            SessionTaskMsg::FinishTeardown => break,
            SessionTaskMsg::SetListenerTask { task, respond } => {
                if state.torn_down {
                    task.abort();
                } else {
                    state.listener_task = Some(task);
                }
                let _ = respond.send(());
            }

            SessionTaskMsg::PushAuxSocket { task, respond } => {
                if !state.closed {
                    state.aux_sockets.retain(|task| !task.is_finished());
                    state.aux_sockets.push(task);
                } else {
                    task.abort();
                }
                let _ = respond.send(());
            }

            SessionTaskMsg::GetChatModel { respond } => {
                let model = state
                    .session_chat_model(&registry)
                    .await
                    .map_err(|error| error.to_string());
                let _ = respond.send(model);
            }
        }
    }
}

/// Finish a teardown outside the session loop.
///
/// Stop the listener before unlinking its socket, and abort and join auxiliary
/// sockets so their connection guards run. Wait for cancelled chat work before
/// retiring runs, and retain parked workers until terminal effects settle.
async fn complete_teardown(job: TeardownJob, registry: Arc<RunRegistry>) {
    if let Some(listener_task) = job.listener_task {
        listener_task.abort();
    }

    for aux in job.aux_sockets {
        aux.abort();
        let _ = aux.await;
    }

    complete_chat_retirement(job.retirement, &registry).await;
    socket::unlink_session_socket(&job.state_root, &job.session_id);
    log::debug!("session_task: {} torn down", job.session_id);
}

async fn complete_chat_retirement(job: ChatRetirement, registry: &Arc<RunRegistry>) {
    if let Some(mut done) = job.previous_done {
        let _ = done.wait_for(|v| *v).await;
    }
    if let Some(mut done) = job.turn_done {
        let _ = done.wait_for(|v| *v).await;
    }

    for id in &job.chat_ids {
        if validate_gremlin_id(id).is_err() {
            continue;
        }
        registry.stop_for_retirement(id).await;
    }

    // Retain parked workers until every retirement's terminal effects settle.
    drop(job.chat_gremlins);
}

#[cfg(test)]
mod retirement_tests {
    use super::*;

    #[tokio::test]
    async fn missing_run_retirement_preserves_finished_state() {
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
            "test",
        )
        .await
        .unwrap();
        let id = gremlin.id().to_string();
        let gremlin = registry
            .register_chat_for_test(gremlin, CancelToken::new())
            .await;
        registry
            .handle_run_finished(
                id.clone(),
                crate::executor::run::RunCompletion::Exit(0),
                false,
            )
            .await;
        let assert_finished = gremlin.assert_materialized_unchanged().await;
        complete_chat_retirement(
            ChatRetirement {
                previous_done: None,
                chat_ids: vec![id.clone()],
                chat_gremlins: HashMap::new(),
                turn_done: None,
            },
            &registry,
        )
        .await;
        assert_finished(&gremlin).await;
        assert!(!registry.contains_run(&id).await);
    }
}
