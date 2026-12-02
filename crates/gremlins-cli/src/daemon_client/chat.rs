//! Session-owned passive chat watch and wire-to-presentation conversion.
use super::{
    stream::{self, Opened, WatchStream},
    transport::SessionTransport,
    ChatEvent, SessionEvent,
};
use super::{ChatRoute, Execution};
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
    transport: Arc<dyn SessionTransport>,
    events: mpsc::Sender<SessionEvent>,
    state: Mutex<State>,
    acquisition: Mutex<()>,
    lifecycle: watch::Sender<(u64, bool)>,
}
struct State {
    epoch: u64,
    run: String,
    confirmation_order: u64,
    display: Option<Display>,
    closed: bool,
    retry_pending: bool,
}
struct Display {
    epoch: u64,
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
    pub(crate) fn new(
        transport: Arc<dyn SessionTransport>,
        run: String,
        events: mpsc::Sender<SessionEvent>,
    ) -> Self {
        Self {
            transport,
            events,
            state: Mutex::new(State {
                epoch: 0,
                run,
                confirmation_order: 0,
                display: None,
                closed: false,
                retry_pending: false,
            }),
            acquisition: Mutex::new(()),
            lifecycle: watch::channel((0, false)).0,
        }
    }
    pub(crate) async fn run_id(&self) -> String {
        self.state.lock().await.run.clone()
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
    pub(crate) async fn reset(&self, epoch: u64, run: String) {
        let mut state = self.state.lock().await;
        if !state.closed {
            state.epoch = epoch;
            state.run = run;
            state.confirmation_order = 0;
            state.retry_pending = false;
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
    async fn check_identity(&self, session: &str) -> Result<(), String> {
        let current = self.transport.state().await;
        if self.lifecycle.borrow().1 || current.retired || current.session_id != session {
            return Err(RETIRED.into());
        }
        Ok(())
    }
    pub(crate) async fn ensure(&self, epoch: u64, session: &str) -> Result<(), String> {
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
                let is_retry = state.retry_pending;
                drop(state);
                self.prepare(epoch, session, &run, is_retry, false).await
            } => result,
        }
    }
    pub(crate) async fn confirmed_ordered(
        &self,
        epoch: u64,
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
                self.check_identity(session).await?;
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
                    if state.closed || state.epoch != epoch || *self.lifecycle.borrow() != expected_lifecycle {
                        return Err(RETIRED.into());
                    }
                    if order != 0 && order < state.confirmation_order {
                        return Err("session_chat acknowledgment superseded by a newer reply".into());
                    }
                    state.confirmation_order = order;
                    state.run = run.clone();
                }
                // Queued old output may precede the identity boundary, never follow it.
                let old = {
                    let mut state = self.state.lock().await;
                    if state.display.as_ref().is_some_and(|display| display.run != run) {
                        state.display.take()
                    } else {
                        None
                    }
                };
                if let Some(display) = old {
                    display.cancel().await;
                }
                let identity = json!({"type":"session_chat_run_identity", "id":run,
                    "turn":turn, "session_id":session, "epoch":epoch});
                self.events.send(SessionEvent::Raw(identity)).await
                    .map_err(|_| "session event receiver closed".to_owned())?;
                self.prepare(epoch, session, &run, true, true).await
            } => result,
        }
    }
    async fn prepare(
        &self,
        epoch: u64,
        session: &str,
        run: &str,
        is_retry: bool,
        confirmation: bool,
    ) -> Result<(), String> {
        self.check_identity(session).await?;
        if self.state.lock().await.epoch != epoch {
            return Err(RETIRED.into());
        }
        let old = {
            let mut state = self.state.lock().await;
            if state.display.as_ref().is_some_and(|display| {
                display.epoch == epoch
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
            .open_subscription(
                session.to_owned(),
                json!({"op":"watch", "scope":"run", "id":run}),
            )
            .await
        {
            Ok(initial) => initial,
            Err(error) if !is_retry => {
                self.state.lock().await.retry_pending = true;
                return Err(error);
            }
            Err(_) => {
                let (tx, rx) = mpsc::channel(1);
                drop(tx);
                (rx, tokio::spawn(async {}))
            }
        };
        let mut initial = Initial(Some(initial));
        self.check_identity(session).await?;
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
                    if state.retired || state.session_id != session {
                        return Err("session_chat watch retired".into());
                    }
                    transport
                        .open_subscription(session, json!({"op":"watch", "scope":"run", "id":run}))
                        .await
                }
            });
        let events = self.events.clone();
        let run = run.to_owned();
        let forward_run = run.clone();
        let forward = tokio::spawn(async move {
            while let Some(frame) = rx.recv().await {
                if let Some(event) = forward_frame(frame, &forward_run) {
                    if events.send(SessionEvent::Chat(event)).await.is_err() {
                        break;
                    }
                }
            }
        });
        state.retry_pending = false;
        state.display = Some(Display {
            epoch,
            run,
            stream,
            forward,
        });
        Ok(())
    }
}
fn forward_frame(frame: Value, run: &str) -> Option<ChatEvent> {
    let turn = ["correlation_turn", "turn", "chat_turn"]
        .into_iter()
        .find_map(|key| frame[key].as_str().map(str::to_owned));
    let gap = matches!(frame["type"].as_str(), Some("lagged" | "reconnected"));
    if !gap && frame["type"] == "system_warning" && turn.is_none() {
        return None;
    }
    if !gap && frame["run_id"].as_str() != Some(run) {
        return None;
    }
    let field = |key: &str| frame[key].as_str().filter(|s| !s.trim().is_empty());
    let route = if gap {
        Some(ChatRoute::Discontinuity {
            run_id: run.to_owned(),
        })
    } else {
        field("run_id")
            .zip(field("stage_run_id"))
            .filter(|_| frame["stage_type"] == "agent")
            .map(|(run_id, stage_run_id)| {
                ChatRoute::Execution(Execution {
                    run_id: run_id.to_owned(),
                    stage_run_id: stage_run_id.to_owned(),
                    nonce: 0,
                })
            })
    };
    let event = if gap {
        Some(EventKind::SystemWarning {
            turn: None,
            message: DISCONTINUITY_NOTICE.into(),
        })
    } else {
        serde_json::from_value::<EventKind>(frame).ok()
    };
    event
        .filter(|event| gap || event.is_chat_event())
        .map(|event| (event, if gap { None } else { turn }, route))
}

#[cfg(test)]
mod tests {
    use super::super::transport::{BoxFuture, ReplyEnvelope, TransportState};
    use super::*;
    use std::sync::Mutex as StdMutex;

    #[derive(Default)]
    struct FakeTransport {
        requests: StdMutex<Vec<(String, Value)>>,
        frames: StdMutex<Option<mpsc::Sender<Value>>>,
    }

    impl SessionTransport for FakeTransport {
        fn state(&self) -> BoxFuture<'_, TransportState> {
            Box::pin(async {
                TransportState {
                    session_id: "session".into(),
                    retired: false,
                }
            })
        }
        fn send(&self, _: Value, _: u64) -> BoxFuture<'_, Result<ReplyEnvelope, String>> {
            unimplemented!()
        }
        fn request(&self, _: bool, _: Value) -> BoxFuture<'_, Result<Value, String>> {
            unimplemented!()
        }
        fn open_subscription(
            &self,
            session: String,
            request: Value,
        ) -> BoxFuture<'_, Result<Opened, String>> {
            Box::pin(async move {
                let mut requests = self.requests.lock().unwrap();
                requests.push((session, request));
                if requests.len() <= 2 {
                    return Err("first open failed".into());
                }
                let (tx, rx) = mpsc::channel(16);
                *self.frames.lock().unwrap() = Some(tx);
                Ok((rx, tokio::spawn(std::future::pending())))
            })
        }
        fn enqueue_input(
            self: Arc<Self>,
            _: Execution,
            _: Value,
        ) -> BoxFuture<'static, Result<BoxFuture<'static, Result<Value, String>>, String>> {
            unimplemented!()
        }
        fn release_input(&self, _: Execution) -> BoxFuture<'_, ()> {
            unimplemented!()
        }
        fn close(&self) -> BoxFuture<'_, ()> {
            Box::pin(async {})
        }
    }

    #[test]
    fn discontinuities_forward_without_execution_identity() {
        assert!(forward_frame(json!({"type":"history_gap"}), "run").is_none());
        for kind in ["lagged", "reconnected"] {
            let (event, turn, route) = forward_frame(json!({"type":kind}), "run").unwrap();
            assert!(
                matches!(event, EventKind::SystemWarning { turn: None, message } if message == DISCONTINUITY_NOTICE)
            );
            assert!(turn.is_none());
            assert!(matches!(route, Some(ChatRoute::Discontinuity { run_id }) if run_id == "run"));
        }
    }

    #[tokio::test]
    async fn retry_and_reconnect_are_live_only_and_report_discontinuity() {
        let transport = Arc::new(FakeTransport::default());
        let (events, mut rx) = mpsc::channel(16);
        let watch = ChatWatch::new(transport.clone(), "run".into(), events);
        assert!(watch.ensure(0, "session").await.is_err());
        watch.ensure(0, "session").await.unwrap();
        tokio::time::timeout(std::time::Duration::from_secs(3), async {
            while transport.requests.lock().unwrap().len() < 3 {
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();
        assert_eq!(transport.requests.lock().unwrap().len(), 3);
        let event = tokio::time::timeout(std::time::Duration::from_secs(3), rx.recv())
            .await
            .unwrap()
            .unwrap();
        assert!(
            matches!(event, SessionEvent::Chat((EventKind::SystemWarning { .. }, None,
            Some(ChatRoute::Discontinuity { run_id }))) if run_id == "run")
        );
        transport.frames.lock().unwrap().take();
        let event = tokio::time::timeout(std::time::Duration::from_secs(3), rx.recv())
            .await
            .unwrap()
            .unwrap();
        assert!(matches!(
            event,
            SessionEvent::Chat((_, None, Some(ChatRoute::Discontinuity { .. })))
        ));
        assert_eq!(transport.requests.lock().unwrap().len(), 4);
        for (_, request) in transport.requests.lock().unwrap().iter() {
            assert!(request.get("replay").is_none());
        }
        watch.close().await;
    }
}
