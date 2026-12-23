//! Per-session mini-actor that owns all session-scoped state.
//!
//! The supervisor used to keep every session in a `sessions` map inside
//! `ActorState`. This module splits that state out into its own task: one
//! [`SessionTaskHandle`] per session, talking to a [`SessionTaskMsg`] mailbox.
//! Session-scoped operations no longer contend with the run map, and the
//! session's state lives and dies with its task.
//!
//! The task's mailbox carries the same request shapes the old actor handled
//! (`SessionTakeGremlin`, `SessionCancelTurn`, ...). The only cross-task
//! dependency is the run map, which now lives in the shared [`RunRegistry`]:
//! operations
//! that must consult it (`ReinsertGremlin`, `GetChatModel`, teardown) do so via
//! the registry's async methods.

#[cfg(test)]
#[path = "session_task_owner_tests.rs"]
mod owner_tests;

use std::collections::{HashMap, HashSet};
use std::path::PathBuf;
use std::sync::atomic::Ordering;
use std::sync::{Arc, Mutex, Weak};

use serde_json::Value;

use tokio::sync::{mpsc, oneshot, watch};
use tokio::task::JoinHandle;

use crate::clients::cancel::CancelToken;
use crate::executor::gremlin::{validate_gremlin_id, Gremlin, PreparedChat};
use crate::executor::socket;

use super::chat::CurrentTurn;
use super::chat_handle::ChatGremlinHandle;
use super::input_rules;
use super::run_registry::{
    ChatAttempt, ChatReservation, ChatRevocation, ControllerClaim, LiveInput, RedrivenChat,
    RunRegistry,
};

use super::SessionRegistry;
use crate::clients::execution_input::InputSender;

/// Proof that session-owned launch state authorized a registry transition.
/// Only this module constructs it; it carries no transferable session state.
pub(super) struct ChatSessionAuthority {
    _private: (),
}

/// Exact input capability whose controller claim can be released by its session.
pub(crate) struct BoundInput {
    pub(crate) sender: InputSender,
    claim: Arc<InputClaim>,
}

struct InputClaim {
    claim: Mutex<Option<ControllerClaim>>,
    closed: watch::Sender<bool>,
}

impl InputClaim {
    fn release(&self) {
        self.claim.lock().unwrap_or_else(|e| e.into_inner()).take();
        self.closed.send_replace(true);
    }
}

impl BoundInput {
    /// Serialize submission with session release: a retired capability cannot send.
    pub(crate) fn enqueue(
        &self,
        send: impl FnOnce(&InputSender) -> Result<crate::clients::execution_input::Receipt, String>,
    ) -> Result<crate::clients::execution_input::Receipt, String> {
        let claim = self.claim.claim.lock().unwrap_or_else(|e| e.into_inner());
        if claim.is_none() {
            return Err("input binding is closed".into());
        }
        send(&self.sender)
    }

    pub(crate) fn release_claim(&self) {
        self.claim.release();
    }

    /// Completes when ownership is released, including session closure.
    pub(crate) async fn closed(&self) {
        let mut closed = self.claim.closed.subscribe();
        let _ = closed.wait_for(|closed| *closed).await;
    }
}

/// Resolve global input without granting authority over session chat runs.
pub(super) async fn bind_global(
    request: &Value,
    registry: &Arc<RunRegistry>,
) -> Result<BoundInput, Value> {
    resolve_input(request, registry, None).await
}

async fn resolve_input(
    request: &Value,
    registry: &Arc<RunRegistry>,
    chat_ids: Option<&HashSet<String>>,
) -> Result<BoundInput, Value> {
    let error = |message: &str| input_rules::error(request, message);
    let descriptor = input_rules::descriptor(request).map_err(|message| error(&message))?;
    let run_id = descriptor.run_id();
    let stage_run_id = descriptor.stage_run_id();
    let stage = descriptor.stage();
    let live_input = registry
        .get_live_input(run_id)
        .await
        .ok_or_else(|| error("run is not live"))?;
    let interactive = match live_input {
        LiveInput::Chat(_) if !chat_ids.is_some_and(|ids| ids.contains(run_id)) => {
            let message = if request.get("op").and_then(Value::as_str) == Some("chat") {
                format!("target {run_id}: not owned by this session")
            } else {
                "chat input requires its owning session".into()
            };
            return Err(error(&message));
        }
        LiveInput::Chat(interactive) | LiveInput::NonChat(interactive) => interactive,
    };
    let (identity, sender) = interactive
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
    let claim = registry
        .claim_controller(&identity.run_id, &identity.stage_run_id)
        .map_err(error)?;
    // Best-effort pre-check only; revocation can still race the subsequent send,
    // whose rejection remains authoritative.
    if sender.is_closed() {
        return Err(error("execution input is revoked"));
    }
    let (closed, _) = watch::channel(false);
    Ok(BoundInput {
        sender,
        claim: Arc::new(InputClaim {
            claim: Mutex::new(Some(claim)),
            closed,
        }),
    })
}

// ---------------------------------------------------------------------------
// SessionState
// ---------------------------------------------------------------------------

/// Everything the session task knows about one client session.
///
/// This is the owned counterpart of the old `ClientSession` (which was shared
/// behind an `Arc<tokio::sync::Mutex<..>>`); the task is the only writer, so
/// no lock is needed around it.
pub(crate) struct SessionState {
    #[allow(dead_code)]
    pub session_id: String,
    /// Task that owns the session's `UnixListener`, stashed so teardown can
    /// stop accepting new connections before the socket is unlinked.
    pub listener_task: Option<JoinHandle<()>>,
    /// Chat gremlins parked in the session, keyed by gremlin id. A gremlin is
    /// moved out while a turn runs and re-inserted when the turn finishes.
    pub chat_gremlins: HashMap<String, Gremlin>,
    /// Gremlin ids owned by this session. Kept separate from `chat_gremlins`
    /// because an in-flight turn temporarily removes its gremlin from the map
    /// without relinquishing ownership.
    pub chat_ids: HashSet<String>,
    /// Reserved identity for the first fresh session chat, owned through `chat_ids`.
    reserved_chat_run_id: Option<ChatReservation>,
    pending_chat: Option<ChatRevocation>,
    /// The in-flight chat turn, if any.
    pub current_turn: Option<CurrentTurn>,
    /// Auxiliary socket tasks (log follow, debug) opened on the session
    /// socket. Aborted when the session dies.
    pub aux_sockets: Vec<JoinHandle<()>>,
    /// Set when the main socket reached EOF/error; rejects newly-arriving aux
    /// connections. Distinct from `torn_down`.
    pub closed: bool,
    /// Set when teardown has begun. Makes teardown idempotent.
    pub torn_down: bool,
    input_claims: Vec<Weak<InputClaim>>,
    retirement_done: Option<watch::Receiver<bool>>,
    /// The session's persistent chat-gremlin task handle, if one has been
    /// spawned. Dropped on teardown, which closes the prompt channel and lets
    /// the task exit.
    pub chat_handle: Option<ChatGremlinHandle>,
    /// State root, used to unlink the session socket on teardown. Owned by the
    /// session task because teardown is now session-local.
    pub state_root: PathBuf,
}

impl SessionState {
    fn new(session_id: String) -> Self {
        Self {
            session_id,
            listener_task: None,
            chat_gremlins: HashMap::new(),
            chat_ids: HashSet::new(),
            reserved_chat_run_id: None,
            pending_chat: None,
            current_turn: None,
            aux_sockets: Vec::new(),
            closed: false,
            torn_down: false,
            input_claims: Vec::new(),
            retirement_done: None,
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

    fn select_chat_attempt(&mut self, registry: &RunRegistry) -> Result<Option<ChatAttempt>, ()> {
        if !self.can_launch_chat()
            || self
                .pending_chat
                .as_ref()
                .is_some_and(ChatRevocation::is_live)
        {
            return Err(());
        }
        self.pending_chat = None;
        let Some(reservation) = self.reserved_chat_run_id.as_ref() else {
            return Ok(None);
        };
        if !self.chat_ids.contains(reservation.id()) {
            return Err(());
        }
        let (attempt, revocation) = registry
            .bind_chat_attempt(reservation, ChatSessionAuthority { _private: () })
            .ok_or(())?;
        self.pending_chat = Some(revocation);
        Ok(Some(attempt))
    }

    fn bind_chat_attempt(
        &mut self,
        registry: &RunRegistry,
        reservation: ChatReservation,
    ) -> Result<ChatAttempt, ()> {
        if !self.can_launch_chat()
            || self.reserved_chat_run_id.is_some()
            || self
                .pending_chat
                .as_ref()
                .is_some_and(ChatRevocation::is_live)
        {
            return Err(());
        }
        let (attempt, revocation) = registry
            .bind_chat_attempt(&reservation, ChatSessionAuthority { _private: () })
            .ok_or(())?;
        self.pending_chat = Some(revocation);
        Ok(attempt)
    }

    async fn commit_fresh_chat(
        &mut self,
        registry: &Arc<RunRegistry>,
        prepared: PreparedChat,
        handle: ChatGremlinHandle,
    ) -> bool {
        let id = prepared.id().to_owned();
        let Some(pending) = self.pending_chat.as_ref() else {
            return false;
        };
        let owns_advertisement = self
            .reserved_chat_run_id
            .as_ref()
            .is_none_or(|reservation| reservation.id() == id && self.chat_ids.contains(&id));
        if !owns_advertisement
            || !self.can_launch_chat()
            || handle.id != id
            || self.chat_gremlins.contains_key(&id)
        {
            return false;
        }
        let Some((gremlin, lease)) = registry
            .register_prepared_chat(
                prepared,
                handle.cancel.clone(),
                pending,
                ChatSessionAuthority { _private: () },
            )
            .await
        else {
            return false;
        };
        self.chat_ids.insert(id.clone());
        self.chat_gremlins.insert(id, gremlin);
        self.reserved_chat_run_id = None;
        self.pending_chat = None;
        self.chat_handle = Some(handle);
        drop(lease);
        true
    }

    fn release_input_claims(&mut self) {
        for claim in self
            .input_claims
            .drain(..)
            .filter_map(|claim| claim.upgrade())
        {
            claim.release();
        }
    }

    /// True when the session can accept a new session chat prompt:
    /// no turn is in-flight. A fresh gremlin can be created if
    /// none is parked yet (first prompt).
    fn is_idle_for_chat(&self) -> bool {
        self.current_turn.is_none() && self.retirement_done.is_none()
    }

    /// Cancel the current turn, optionally filtered to `id`. Returns the
    /// turn's `done` receiver so the caller can wait for completion.
    fn cancel_turn(&self, id: Option<&str>) -> Option<watch::Receiver<bool>> {
        let cur = self.current_turn.as_ref()?;
        if let Some(id) = id {
            if cur.id != id {
                return None;
            }
        }
        if !cur.cancel.is_cancelled() {
            cur.cancel.cancel();
        }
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
        self.release_input_claims();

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
        if let Some(handle) = self.chat_handle.take() {
            handle.cancel.cancel();
        }
        let turn_done = self.cancel_turn(None);
        self.current_turn = None;
        self.pending_chat = None;
        ChatRetirement {
            reservation: self.reserved_chat_run_id.take(),
            chat_ids: self.chat_ids.drain().collect(),
            chat_gremlins: std::mem::take(&mut self.chat_gremlins),
            turn_done,
            previous_done: self.retirement_done.take(),
        }
    }

    /// Resolve the model in use by a session's chat gremlin — parked first,
    /// then live in the run map (an in-flight turn parks its gremlin outside
    /// the session).
    async fn session_chat_model(&self, registry: &Arc<RunRegistry>) -> Option<String> {
        let id = self
            .chat_gremlins
            .keys()
            .next()
            .cloned()
            .or_else(|| self.current_turn.as_ref().map(|turn| turn.id.clone()))?;
        Gremlin::effective_chat_model(&id, self.chat_gremlins.get(&id), registry).await
    }
}

impl Drop for SessionState {
    fn drop(&mut self) {
        self.release_input_claims();
    }
}

/// The fields of a session's in-flight turn that callers outside the task
/// need. Deliberately a snapshot: `CurrentTurn` itself stays task-owned.
pub(crate) struct TurnSnapshot {
    pub id: String,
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
    reservation: Option<ChatReservation>,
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
    /// Take ownership (removes from session, leaves None).
    Take,
    /// Cancel the handle's cancel token *only if* its id matches.
    CancelIf(String),
}

/// Reply from a [`ChatHandleOp`].
pub(super) enum ChatHandleReply {
    ClearAck,
    Get(Option<ChatGremlinHandle>),
    Take(Option<ChatGremlinHandle>),
    CancelIf(bool),
}

/// The reply a [`ChatHandleOp`] yields when the session task is gone.
fn chat_handle_default(op: &ChatHandleOp) -> ChatHandleReply {
    match op {
        ChatHandleOp::Clear => ChatHandleReply::ClearAck,
        ChatHandleOp::Get => ChatHandleReply::Get(None),
        ChatHandleOp::Take => ChatHandleReply::Take(None),
        ChatHandleOp::CancelIf(_) => ChatHandleReply::CancelIf(false),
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
        result: Result<ChatReservation, String>,
        respond: oneshot::Sender<Result<String, String>>,
    },
    /// Move a parked gremlin out of the session (a turn is starting).
    TakeGremlin {
        id: String,
        respond: oneshot::Sender<Option<Gremlin>>,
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
        respond: oneshot::Sender<bool>,
    },
    /// Cancel a turn: `id` filters by gremlin id. Returns the turn's `done`
    /// receiver.
    CancelTurn {
        id: Option<String>,
        respond: oneshot::Sender<Option<watch::Receiver<bool>>>,
    },
    /// Set the hard-cancel flag on the session's current turn so the turn's
    /// event loop knows the operator hit double-Esc (hard).
    SetTurnHard {
        respond: oneshot::Sender<()>,
    },
    BindInput {
        request: Value,
        respond: oneshot::Sender<Result<BoundInput, Value>>,
    },
    IsClosed {
        respond: oneshot::Sender<bool>,
    },
    /// Check whether the session is idle for a new session chat prompt.
    IsIdleForChat {
        respond: oneshot::Sender<bool>,
    },
    /// Mark the session closed and cancel the in-flight turn.
    MarkClosed {
        respond: oneshot::Sender<()>,
    },
    ReserveChatRunId {
        reservation: ChatReservation,
        respond: oneshot::Sender<bool>,
    },
    SelectChatAttempt {
        respond: oneshot::Sender<Result<Option<ChatAttempt>, ()>>,
    },
    BindChatAttempt {
        reservation: ChatReservation,
        respond: oneshot::Sender<Result<ChatAttempt, ()>>,
    },
    CommitFreshChat {
        prepared: PreparedChat,
        handle: ChatGremlinHandle,
        respond: oneshot::Sender<bool>,
    },
    ParkRedrivenChat {
        redriven: RedrivenChat,
        handle: ChatGremlinHandle,
        respond: oneshot::Sender<bool>,
    },
    GetChatRunId {
        respond: oneshot::Sender<Option<String>>,
    },
    #[cfg(test)]
    SeedExistingChatId {
        id: String,
        respond: oneshot::Sender<bool>,
    },
    RemoveChatId {
        id: String,
        respond: oneshot::Sender<bool>,
    },
    GetChatIds {
        respond: oneshot::Sender<Vec<String>>,
    },
    GetChatGremlinKeys {
        respond: oneshot::Sender<Vec<String>>,
    },
    /// Operate on the session's persistent chat-gremlin task handle: clear,
    /// fetch a clone, take ownership, or cancel-if-id-matches (a single atomic
    /// operation: no caller-side take-then-reinsert window for an interleaved
    /// `handle_chat` to install a fresh handle).
    ChatHandleOp {
        op: ChatHandleOp,
        respond: oneshot::Sender<ChatHandleReply>,
    },
    /// Tear the session down. The reply fires once the drain has finished; the
    /// drain itself runs in a task spawned by this loop (see module docs).
    Teardown {
        abort_listener: bool,
        respond: oneshot::Sender<()>,
    },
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
        respond: oneshot::Sender<Option<String>>,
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
        let (respond, rx) = oneshot::channel();
        if self
            .tx
            .send(SessionTaskMsg::ClearCurrentTurn { cancel, respond })
            .is_err()
        {
            return;
        }
        let _ = rx.await;
    }

    /// Cancel the current turn, optionally filtered to `id`. Returns the
    /// turn's `done` receiver so the caller can wait for completion.
    pub(crate) async fn cancel_turn(&self, id: Option<&str>) -> Option<watch::Receiver<bool>> {
        let (respond, rx) = oneshot::channel();
        if self
            .tx
            .send(SessionTaskMsg::CancelTurn {
                id: id.map(str::to_string),
                respond,
            })
            .is_err()
        {
            return None;
        }
        rx.await.unwrap_or(None)
    }

    pub(crate) async fn set_turn_hard(&self) {
        let (respond, rx) = oneshot::channel();
        if self
            .tx
            .send(SessionTaskMsg::SetTurnHard { respond })
            .is_err()
        {
            return;
        }
        let _ = rx.await;
    }

    pub(crate) async fn bind_input(&self, request: &Value) -> Result<BoundInput, Value> {
        let (respond, rx) = oneshot::channel();
        self.tx
            .send(SessionTaskMsg::BindInput {
                request: request.clone(),
                respond,
            })
            .map_err(|_| input_rules::error(request, "session is closed"))?;
        rx.await
            .unwrap_or_else(|_| Err(input_rules::error(request, "session is closed")))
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

    /// Claim ownership of `id`. `false` when the session task is gone or has
    /// already been closed/torn down, so a concurrent teardown cannot race a
    /// freshly-spawned chat gremlin into a dead session.
    #[cfg(test)]
    pub(crate) async fn seed_existing_chat_id(&self, id: &str) -> bool {
        let (respond, rx) = oneshot::channel();
        if self
            .tx
            .send(SessionTaskMsg::SeedExistingChatId {
                id: id.to_string(),
                respond,
            })
            .is_err()
        {
            return false;
        }
        rx.await.unwrap_or(false)
    }

    pub(super) async fn reserve_chat_run_id(&self, reservation: ChatReservation) -> bool {
        let (respond, rx) = oneshot::channel();
        if self
            .tx
            .send(SessionTaskMsg::ReserveChatRunId {
                reservation,
                respond,
            })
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

    pub(super) async fn select_chat_attempt(&self) -> Result<Option<ChatAttempt>, ()> {
        let (respond, rx) = oneshot::channel();
        self.tx
            .send(SessionTaskMsg::SelectChatAttempt { respond })
            .map_err(|_| ())?;
        rx.await.unwrap_or(Err(()))
    }

    pub(super) async fn bind_chat_attempt(
        &self,
        reservation: ChatReservation,
    ) -> Result<ChatAttempt, ()> {
        let (respond, rx) = oneshot::channel();
        self.tx
            .send(SessionTaskMsg::BindChatAttempt {
                reservation,
                respond,
            })
            .map_err(|_| ())?;
        rx.await.unwrap_or(Err(()))
    }

    pub(super) fn commit_fresh_chat(
        &self,
        prepared: PreparedChat,
        handle: ChatGremlinHandle,
    ) -> Option<oneshot::Receiver<bool>> {
        let (respond, rx) = oneshot::channel();
        self.tx
            .send(SessionTaskMsg::CommitFreshChat {
                prepared,
                handle,
                respond,
            })
            .ok()?;
        Some(rx)
    }

    pub(super) async fn park_redriven_chat(
        &self,
        redriven: RedrivenChat,
        handle: ChatGremlinHandle,
    ) -> bool {
        let (respond, rx) = oneshot::channel();
        if self
            .tx
            .send(SessionTaskMsg::ParkRedrivenChat {
                redriven,
                handle,
                respond,
            })
            .is_err()
        {
            return false;
        }
        rx.await.unwrap_or(false)
    }

    /// Take ownership of the session's chat-gremlin handle, leaving `None`.
    pub(crate) async fn take_chat_handle(&self) -> Option<ChatGremlinHandle> {
        match self.chat_handle_op(ChatHandleOp::Take).await {
            ChatHandleReply::Take(handle) => handle,
            _ => None,
        }
    }

    /// Cancel the session's chat-gremlin handle only if its id matches.
    pub(crate) async fn cancel_chat_handle_if(&self, id: &str) -> bool {
        match self
            .chat_handle_op(ChatHandleOp::CancelIf(id.to_string()))
            .await
        {
            ChatHandleReply::CancelIf(cancelled) => cancelled,
            _ => false,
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
        let (respond, rx) = oneshot::channel();
        if self
            .tx
            .send(SessionTaskMsg::Teardown {
                abort_listener,
                respond,
            })
            .is_err()
        {
            return;
        }
        let _ = rx.await;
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

    pub(crate) async fn get_chat_model(&self) -> Option<String> {
        let (respond, rx) = oneshot::channel();
        if self
            .tx
            .send(SessionTaskMsg::GetChatModel { respond })
            .is_err()
        {
            return None;
        }
        rx.await.unwrap_or(None)
    }

    /// `true` when the session is idle (chat gremlin parked, no turn
    /// in-flight) and can accept a new session chat prompt.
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
                    result.and_then(|reservation| {
                        if !registry.owns_chat_reservation(&reservation) {
                            return Err("session is closed".to_owned());
                        }
                        let id = reservation.id().to_owned();
                        state.chat_ids.insert(id.clone());
                        state.reserved_chat_run_id = Some(reservation);
                        Ok(id)
                    })
                };
                let _ = respond.send(result);
            }
            SessionTaskMsg::TakeGremlin { id, respond } => {
                let gremlin = state.chat_gremlins.remove(&id);
                let _ = respond.send(gremlin);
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
                    id: cur.id.clone(),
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
                let matches = state
                    .current_turn
                    .as_ref()
                    .is_some_and(|cur| Arc::ptr_eq(&cur.cancel, &cancel));
                if matches {
                    state.current_turn = None;
                }
                let _ = respond.send(matches);
            }

            SessionTaskMsg::CancelTurn { id, respond } => {
                let done = state.cancel_turn(id.as_deref());
                let _ = respond.send(done);
            }

            SessionTaskMsg::SetTurnHard { respond } => {
                if let Some(ref turn) = state.current_turn {
                    turn.hard.store(true, Ordering::Relaxed);
                }
                let _ = respond.send(());
            }

            SessionTaskMsg::BindInput { request, respond } => {
                let result = if state.closed || state.torn_down {
                    Err(input_rules::error(&request, "session is closed"))
                } else {
                    resolve_input(&request, &registry, Some(&state.chat_ids)).await
                };
                if let Ok(bound) = &result {
                    state.input_claims.retain(|claim| claim.strong_count() != 0);
                    state.input_claims.push(Arc::downgrade(&bound.claim));
                }
                let _ = respond.send(result);
            }

            SessionTaskMsg::IsClosed { respond } => {
                let _ = respond.send(state.closed);
            }

            SessionTaskMsg::IsIdleForChat { respond } => {
                let _ = respond.send(state.is_idle_for_chat());
            }

            SessionTaskMsg::MarkClosed { respond } => {
                state.closed = true;
                state.pending_chat = None;
                state.release_input_claims();
                if let Some(cur) = &state.current_turn {
                    cur.cancel.cancel();
                }
                let _ = respond.send(());
            }

            SessionTaskMsg::ReserveChatRunId {
                reservation,
                respond,
            } => {
                let accepted = state.can_launch_chat()
                    && state.reserved_chat_run_id.is_none()
                    && state
                        .pending_chat
                        .as_ref()
                        .is_none_or(|pending| !pending.is_live())
                    && registry.owns_chat_reservation(&reservation);
                if accepted {
                    state.chat_ids.insert(reservation.id().to_owned());
                    state.reserved_chat_run_id = Some(reservation);
                }
                let _ = respond.send(accepted);
            }
            SessionTaskMsg::SelectChatAttempt { respond } => {
                let _ = respond.send(state.select_chat_attempt(&registry));
            }
            SessionTaskMsg::BindChatAttempt {
                reservation,
                respond,
            } => {
                let _ = respond.send(state.bind_chat_attempt(&registry, reservation));
            }
            SessionTaskMsg::CommitFreshChat {
                prepared,
                handle,
                respond,
            } => {
                let accepted = state.commit_fresh_chat(&registry, prepared, handle).await;
                let _ = respond.send(accepted);
            }
            SessionTaskMsg::ParkRedrivenChat {
                redriven,
                handle,
                respond,
            } => {
                let id = redriven.id().to_owned();
                let eligible = state.owns_active_chat(&id)
                    && handle.id == id
                    && !state.chat_gremlins.contains_key(&id);
                let accepted = if eligible {
                    if let Some((gremlin, membership)) = registry.pin_redriven_chat(redriven).await
                    {
                        state.chat_gremlins.insert(id, gremlin);
                        state.chat_handle = Some(handle);
                        drop(membership);
                        true
                    } else {
                        false
                    }
                } else {
                    false
                };
                let _ = respond.send(accepted);
            }

            SessionTaskMsg::GetChatRunId { respond } => {
                let _ = respond.send(
                    state
                        .reserved_chat_run_id
                        .as_ref()
                        .map(|reservation| reservation.id().to_owned()),
                );
            }

            #[cfg(test)]
            SessionTaskMsg::SeedExistingChatId { id, respond } => {
                let accepted = !state.torn_down && !state.closed && state.retirement_done.is_none();
                if accepted {
                    state.chat_ids.insert(id);
                }
                let _ = respond.send(accepted);
            }

            SessionTaskMsg::RemoveChatId { id, respond } => {
                let pending = state
                    .pending_chat
                    .as_ref()
                    .is_some_and(|pending| pending.id() == id);
                if pending {
                    state.pending_chat = None;
                }
                if state
                    .reserved_chat_run_id
                    .as_ref()
                    .is_some_and(|reservation| reservation.id() == id)
                {
                    state.reserved_chat_run_id = None;
                }
                let _ = respond.send(state.chat_ids.remove(&id));
            }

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
                        state.chat_handle = None;
                        ChatHandleReply::ClearAck
                    }
                    ChatHandleOp::Get => ChatHandleReply::Get(state.chat_handle.clone()),
                    ChatHandleOp::Take => ChatHandleReply::Take(state.chat_handle.take()),
                    ChatHandleOp::CancelIf(id) => {
                        let matches = state
                            .chat_handle
                            .as_ref()
                            .is_some_and(|handle| handle.id == id);
                        if matches {
                            if let Some(handle) = state.chat_handle.take() {
                                handle.cancel.cancel();
                            }
                        }
                        ChatHandleReply::CancelIf(matches)
                    }
                };
                let _ = respond.send(reply);
            }

            SessionTaskMsg::Teardown {
                abort_listener,
                respond,
            } => {
                let Some(job) = state.take_teardown(abort_listener) else {
                    let _ = respond.send(());
                    return;
                };
                // Deregister before the drain so control-socket cross-session
                // ops stop routing to a session that is already tearing down.
                if let Some(sessions) = &sessions {
                    sessions.lock().unwrap().remove(&session_id);
                }
                let registry = Arc::clone(&registry);
                tokio::spawn(async move {
                    complete_teardown(job, registry).await;
                    let _ = respond.send(());
                });
                break;
            }

            SessionTaskMsg::SetListenerTask { task, respond } => {
                state.listener_task = Some(task);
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
                let model = state.session_chat_model(&registry).await;
                let _ = respond.send(model);
            }
        }
    }
}

/// Finish a teardown outside the session loop.
///
/// Order matters and mirrors the old `teardown_session_impl`: stop the
/// listener, abort aux sockets (so their connection guards run), wait for the
/// cancelled turn to relinquish its gremlin, then reap the chat gremlins and
/// drop the parked ones.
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
    drop(job.reservation);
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
        let claim = registry.claim_new_chat_for_test().await;
        let gremlin = crate::executor::gremlin::Gremlin::init_chat(
            claim,
            &model,
            "helpful",
            root.path(),
            &HashMap::new(),
            std::sync::Arc::new(crate::config::Config::default()),
        )
        .unwrap();
        let id = gremlin.id().to_string();
        let gremlin = registry
            .register_prepared_chat_for_test(gremlin, CancelToken::new())
            .await;
        registry
            .handle_run_finished(
                id.clone(),
                crate::executor::run::RunCompletion::Exit(0),
                false,
            )
            .await;
        let assert_finished = gremlin.assert_materialized_unchanged();
        complete_chat_retirement(
            ChatRetirement {
                reservation: None,
                previous_done: None,
                chat_ids: vec![id.clone()],
                chat_gremlins: HashMap::new(),
                turn_done: None,
            },
            &registry,
        )
        .await;
        assert_finished(&gremlin);
        assert!(!registry.contains_run(&id).await);
    }
}
