//! Session-owned passive chat watch and wire-to-presentation conversion.
use super::Execution;
use super::{
    stream::{self, Opened, WatchStream},
    transport::ChatTransport,
    ChatEvent,
};
use gremlins_magic_bus::EventKind;
use serde_json::{json, Value};
use std::sync::Arc;
use tokio::{
    sync::{mpsc, watch, Mutex},
    task::JoinHandle,
};

pub(crate) const DISCONTINUITY_NOTICE: &str =
    "session_chat display history discontinuity: output may be missing";
pub(crate) const RETIRED: &str = "session_chat watch belongs to a retired session";

pub(crate) struct ChatWatch {
    transport: Arc<dyn ChatTransport>,
    state: Mutex<State>,
    acquisition: Mutex<()>,
    lifecycle: watch::Sender<(u64, bool)>,
}
struct State {
    run: String,
    confirmation_order: u64,
    display: Option<Display>,
    closed: bool,
    replay_required: bool,
}
struct Display {
    generation: u64,
    run: String,
    stream: WatchStream,
    forward: JoinHandle<()>,
}
impl Drop for Display {
    fn drop(&mut self) {
        self.forward.abort();
    }
}
impl Display {
    async fn cancel(mut self) {
        self.forward.abort();
        let _ = (&mut self.forward).await;
        self.stream.cancel().await;
    }
}
// Own the initial reader across cancellation points before WatchStream takes it.
struct Initial(Option<Opened>);
impl Drop for Initial {
    fn drop(&mut self) {
        if let Some((_, reader)) = &self.0 {
            reader.abort();
        }
    }
}
impl ChatWatch {
    pub(crate) fn new(transport: Arc<dyn ChatTransport>, run: String) -> Self {
        Self {
            transport,
            state: Mutex::new(State {
                run,
                confirmation_order: 0,
                display: None,
                closed: false,
                replay_required: false,
            }),
            acquisition: Mutex::new(()),
            lifecycle: watch::channel((0, false)).0,
        }
    }
    pub(crate) async fn run_id(&self) -> String {
        self.state.lock().await.run.clone()
    }

    pub(crate) async fn submit(&self, request: Value, generation: u64) -> Result<Value, String> {
        let identity = self.transport.state().await;
        if identity.retired || identity.generation != generation {
            return Err("session was recreated".into());
        }
        if self.lifecycle.borrow().1 {
            return Err(RETIRED.into());
        }
        if let Err(error) = self.ensure(generation, &identity.session_id).await {
            if error == RETIRED {
                return Err(error);
            }
        }
        let turn = request["turn"].as_str().map(str::to_owned);
        let mut response = self.transport.send(request, generation).await?;
        if response.value["type"] == "error" {
            return Ok(response.value);
        }
        self.confirmed_ordered(
            generation,
            &identity.session_id,
            &response.value,
            turn,
            response.order,
        )
        .await?;
        if let Some(object) = response.value.as_object_mut() {
            object.remove("__client_reply_order");
        }
        Ok(response.value)
    }
    pub(crate) async fn retire(&self) {
        // Interrupt pending network IO before waiting for its acquisition guard.
        self.lifecycle.send_modify(|lifecycle| {
            lifecycle.0 += 1;
            lifecycle.1 = true;
        });
        let _acquisition = self.acquisition.lock().await;
        let display = self.state.lock().await.display.take();
        if let Some(display) = display {
            display.cancel().await;
        }
    }
    pub(crate) async fn reset(&self, run: String) {
        let mut state = self.state.lock().await;
        if !state.closed {
            state.run = run;
            state.confirmation_order = 0;
            state.replay_required = false;
            self.lifecycle.send_modify(|state| {
                state.0 += 1;
                state.1 = false;
            });
        }
    }
    pub(crate) async fn close(&self) {
        self.lifecycle.send_modify(|lifecycle| {
            lifecycle.0 += 1;
            lifecycle.1 = true;
        });
        let _acquisition = self.acquisition.lock().await;
        let display = {
            let mut state = self.state.lock().await;
            state.closed = true;
            state.display.take()
        };
        if let Some(display) = display {
            display.cancel().await;
        }
    }
    async fn check_identity(&self, generation: u64, session: &str) -> Result<(), String> {
        let current = self.transport.state().await;
        if self.lifecycle.borrow().1
            || current.retired
            || current.generation != generation
            || current.session_id != session
        {
            return Err(RETIRED.into());
        }
        Ok(())
    }
    pub(crate) async fn ensure(&self, generation: u64, session: &str) -> Result<(), String> {
        let mut lifecycle = self.lifecycle.subscribe();
        if lifecycle.borrow().1 {
            return Err(RETIRED.into());
        }
        tokio::select! {
            biased;
            _ = lifecycle.changed() => Err(RETIRED.into()),
            result = async {
                let _acquisition = self.acquisition.lock().await;
                // Identity can change while acquisition waits for confirmation.
                let state = self.state.lock().await;
                let run = state.run.clone();
                let replay = state.replay_required;
                drop(state);
                self.prepare(generation, session, &run, replay, false).await
            } => result,
        }
    }
    #[cfg(test)]
    pub(crate) async fn confirmed(
        &self,
        generation: u64,
        session: &str,
        response: &Value,
        turn: Option<String>,
    ) -> Result<(), String> {
        self.confirmed_ordered(generation, session, response, turn, 0)
            .await
    }
    pub(crate) async fn confirmed_ordered(
        &self,
        generation: u64,
        session: &str,
        response: &Value,
        turn: Option<String>,
        order: u64,
    ) -> Result<(), String> {
        let mut lifecycle = self.lifecycle.subscribe();
        let expected_lifecycle = *lifecycle.borrow();
        if expected_lifecycle.1 {
            return Err(RETIRED.into());
        }
        tokio::select! {
            biased;
            _ = lifecycle.changed() => Err(RETIRED.into()),
            result = async {
                let _acquisition = self.acquisition.lock().await;
                self.check_identity(generation, session).await?;
                if response["session_id"].as_str().is_some_and(|id| id != session) {
                    return Err("session_chat acknowledgment belongs to a retired session".into());
                }
                if response["type"] != "ok" || response["enqueued"] != true {
                    return Err("unexpected session_chat enqueue acknowledgment".into());
                }
                let run = response["chat_run_id"].as_str().filter(|s| !s.is_empty())
                    .ok_or("session_chat enqueue acknowledgment has no run id")?.to_owned();
                {
                    let mut state = self.state.lock().await;
                    // Reject any lifecycle transition since confirmation began.
                    if state.closed || *self.lifecycle.borrow() != expected_lifecycle {
                        return Err(RETIRED.into());
                    }
                    if order != 0 && order < state.confirmation_order {
                        return Err("session_chat acknowledgment superseded by a newer reply".into());
                    }
                    state.confirmation_order = order;
                    state.run = run.clone();
                    self.transport.publish_raw(json!({"type":"session_chat_run_identity", "id":run,
                        "turn":turn, "session_id":session, "generation":generation}));
                }
                self.prepare(generation, session, &run, true, true).await
            } => result,
        }
    }
    async fn prepare(
        &self,
        generation: u64,
        session: &str,
        run: &str,
        replay: bool,
        confirmation: bool,
    ) -> Result<(), String> {
        self.check_identity(generation, session).await?;
        let old = {
            let mut state = self.state.lock().await;
            if state.display.as_ref().is_some_and(|display| {
                display.generation == generation
                    && display.run == run
                    && (confirmation || !display.forward.is_finished())
            }) {
                return Ok(());
            }
            state.display.take()
        };
        if let Some(display) = old {
            display.cancel().await;
        }
        let initial = match self
            .transport
            .open_watch(session.to_owned(), run.to_owned(), replay)
            .await
        {
            Ok(initial) => initial,
            Err(error) if !replay => {
                self.state.lock().await.replay_required = true;
                return Err(error);
            }
            Err(_) => {
                let (tx, rx) = mpsc::channel(1);
                drop(tx);
                (rx, tokio::spawn(async {}))
            }
        };
        let mut initial = Initial(Some(initial));
        self.check_identity(generation, session).await?;
        // Install spawned tasks without a cancellation point between spawn and ownership.
        let mut state = self.state.lock().await;
        if self.lifecycle.borrow().1 {
            return Err(RETIRED.into());
        }
        let weak = Arc::downgrade(&self.transport);
        let session = session.to_owned();
        let reconnect_run = run.to_owned();
        let (stream, mut rx) =
            stream::spawn(run.to_owned(), initial.0.take().unwrap(), move || {
                let weak = weak.clone();
                let session = session.clone();
                let run = reconnect_run.clone();
                async move {
                    let transport = weak.upgrade().ok_or("session client closed")?;
                    let state = transport.state().await;
                    if state.retired
                        || state.generation != generation
                        || state.session_id != session
                    {
                        return Err("session_chat watch retired".into());
                    }
                    transport.open_watch(session, run, true).await
                }
            });
        let tx = self.transport.chat_sender();
        let run = run.to_owned();
        let forward_run = run.clone();
        let forward = tokio::spawn(async move {
            while let Some(frame) = rx.recv().await {
                forward_frame(&tx, frame, &forward_run);
            }
        });
        state.replay_required = false;
        state.display = Some(Display {
            generation,
            run,
            stream,
            forward,
        });
        Ok(())
    }
}
fn forward_frame(tx: &mpsc::UnboundedSender<ChatEvent>, frame: Value, run: &str) {
    let turn = ["correlation_turn", "turn", "chat_turn"]
        .into_iter()
        .find_map(|key| frame[key].as_str().map(str::to_owned));
    let gap = matches!(frame["type"].as_str(), Some("lagged" | "history_gap"));
    if !gap && frame["type"] == "system_warning" && turn.is_none() {
        return;
    }
    if !gap && frame["run_id"].as_str() != Some(run) {
        return;
    }
    let field = |key: &str| frame[key].as_str().filter(|s| !s.trim().is_empty());
    let execution = field("run_id")
        .zip(field("stage_run_id"))
        .filter(|_| !gap && frame["stage_type"] == "agent")
        .map(|(run_id, stage_run_id)| Execution {
            run_id: run_id.to_owned(),
            stage_run_id: stage_run_id.to_owned(),
            nonce: 0,
        });
    let event = if gap {
        Some(EventKind::SystemWarning {
            turn: None,
            message: DISCONTINUITY_NOTICE.into(),
        })
    } else {
        serde_json::from_value::<EventKind>(frame).ok()
    };
    if let Some(event) = event.filter(|event| gap || event.is_chat_event()) {
        let _ = tx.send((event, if gap { None } else { turn }, execution));
    }
}

#[cfg(test)]
mod lifecycle_tests {
    use super::super::chat_integration_tests::Fixture;
    use super::*;
    use std::time::Duration;

    // Return a previously observed transport identity after /clear has reset chat.
    // Both events occur in one poll, before select can observe the lifecycle change.
    struct ResetDuringIdentityCheck {
        watch: std::sync::Mutex<std::sync::Weak<ChatWatch>>,
        raw: mpsc::UnboundedSender<Value>,
    }
    impl ChatTransport for ResetDuringIdentityCheck {
        fn state(
            &self,
        ) -> super::super::transport::BoxFuture<'_, super::super::transport::TransportState>
        {
            Box::pin(async move {
                let watch = self.watch.lock().unwrap().upgrade().unwrap();
                // Simulate the epoch changes without reentering acquisition.
                watch.lifecycle.send_modify(|lifecycle| {
                    lifecycle.0 += 1;
                    lifecycle.1 = true;
                });
                watch.reset("replacement".into()).await;
                super::super::transport::TransportState {
                    generation: 0,
                    session_id: "owner".into(),
                    retired: false,
                }
            })
        }
        fn send(
            &self,
            _: Value,
            _: u64,
        ) -> super::super::transport::BoxFuture<
            '_,
            Result<super::super::transport::ReplyEnvelope, String>,
        > {
            unreachable!()
        }
        fn open_watch(
            &self,
            _: String,
            _: String,
            _: bool,
        ) -> super::super::transport::BoxFuture<'_, Result<Opened, String>> {
            Box::pin(async { Err("unexpected watch".into()) })
        }
        fn chat_sender(&self) -> mpsc::UnboundedSender<ChatEvent> {
            mpsc::unbounded_channel().0
        }
        fn publish_raw(&self, frame: Value) {
            self.raw.send(frame).unwrap();
        }
    }

    #[tokio::test]
    async fn confirmation_cannot_commit_across_retirement_and_reset() {
        let (raw, mut frames) = mpsc::unbounded_channel();
        let transport = Arc::new(ResetDuringIdentityCheck {
            watch: std::sync::Mutex::new(std::sync::Weak::new()),
            raw,
        });
        let watch = Arc::new(ChatWatch::new(transport.clone(), "reserved".into()));
        *transport.watch.lock().unwrap() = Arc::downgrade(&watch);
        let result = watch
            .confirmed_ordered(
                0,
                "owner",
                &json!({
                    "type":"ok", "enqueued":true, "session_id":"owner", "chat_run_id":"old"
                }),
                None,
                7,
            )
            .await;
        assert_eq!(result, Err(RETIRED.into()));
        let state = watch.state.lock().await;
        assert_eq!(state.run, "replacement");
        assert_eq!(state.confirmation_order, 0);
        assert!(state.display.is_none());
        assert!(frames.try_recv().is_err());
    }

    #[tokio::test]
    async fn retirement_signals_before_locks_and_waits_for_acquisition() {
        for close in [false, true] {
            let f = Fixture::new();
            let watch = f.session.chat_watch.clone();
            let acquisition = watch.acquisition.lock().await;
            let state = watch.state.lock().await;
            let mut lifecycle = watch.lifecycle.subscribe();
            let retiring_watch = watch.clone();
            let retiring = tokio::spawn(async move {
                if close {
                    retiring_watch.close().await;
                } else {
                    retiring_watch.retire().await;
                }
            });
            tokio::time::timeout(Duration::from_secs(1), lifecycle.changed())
                .await
                .expect("retirement must signal before waiting for locks")
                .unwrap();
            assert!(lifecycle.borrow().1);
            drop(state);
            tokio::task::yield_now().await;
            assert!(!retiring.is_finished(), "retirement must drain acquisition");
            drop(acquisition);
            tokio::time::timeout(Duration::from_secs(1), retiring)
                .await
                .unwrap()
                .unwrap();
            assert!(watch.state.lock().await.display.is_none());
        }
    }

    async fn interrupts_pending_open(close: bool) {
        let mut f = Fixture::new();
        let watch = f.session.chat_watch.clone();
        let pending_watch = watch.clone();
        let pending = tokio::spawn(async move { pending_watch.ensure(0, "owner").await });
        let mut opening = f.opens.recv().await.unwrap();
        assert!(
            watch.state.try_lock().is_ok(),
            "network IO holds state lock"
        );
        tokio::time::timeout(Duration::from_secs(1), async {
            if close {
                watch.close().await;
            } else {
                watch.retire().await;
            }
            assert_eq!(pending.await.unwrap(), Err(RETIRED.to_owned()));
            opening.reply.closed().await;
        })
        .await
        .expect("lifecycle must interrupt pending acknowledgment");
        assert!(watch.state.lock().await.display.is_none());
    }
    #[tokio::test]
    async fn close_interrupts_pending_ack_without_state_lock() {
        interrupts_pending_open(true).await;
    }
    #[tokio::test]
    async fn retire_interrupts_pending_ack_without_state_lock() {
        interrupts_pending_open(false).await;
    }
    #[tokio::test]
    async fn same_run_confirmation_does_not_replay_terminal_reservation() {
        let mut f = Fixture::new();
        let watch = f.session.chat_watch.clone();
        let pending_watch = watch.clone();
        let pending = tokio::spawn(async move { pending_watch.ensure(0, "owner").await });
        let opening = f.opens.recv().await.unwrap();
        let (tx, rx) = mpsc::channel(1);
        tx.send(json!({"type":"run_completed", "run_id":"reserved"}))
            .await
            .unwrap();
        opening
            .reply
            .send(Ok((rx, tokio::spawn(async {}))))
            .unwrap();
        pending.await.unwrap().unwrap();
        tokio::time::timeout(Duration::from_secs(1), async {
            loop {
                if watch
                    .state
                    .lock()
                    .await
                    .display
                    .as_ref()
                    .unwrap()
                    .forward
                    .is_finished()
                {
                    break;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        watch
            .confirmed(
                0,
                "owner",
                &json!({"type":"ok", "enqueued":true,
            "session_id":"owner", "chat_run_id":"reserved"}),
                None,
            )
            .await
            .unwrap();
        assert!(f.opens.try_recv().is_err());
        let pending_watch = watch.clone();
        let pending = tokio::spawn(async move { pending_watch.ensure(0, "owner").await });
        f.opens.recv().await.unwrap().accept("reserved", false);
        pending.await.unwrap().unwrap();
        watch.close().await;
    }
}
