//! Session-owned passive chat watch and wire-to-presentation conversion.
use super::{
    stream::{self, Opened, WatchStream},
    transport::SessionTransport,
    ChatEvent, SessionEvent,
};
use super::{ChatContext, ChatRoute, Execution};
use gremlins::events::{CorrId, EventKind, LogLevel};
use serde_json::{json, Value};
use std::sync::Arc;
use tokio::{
    sync::{mpsc, watch, Mutex},
    task::JoinHandle,
};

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
                stream::watch_request(CorrId::new().with_run(run))?,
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
                        .open_subscription(
                            session,
                            stream::watch_request(CorrId::new().with_run(run))?,
                        )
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
pub(crate) fn forward_frame(frame: Value, run: &str) -> Option<ChatEvent> {
    if matches!(frame["type"].as_str(), Some("lagged" | "reconnected")) {
        return Some((
            EventKind::SystemWarning {
                turn: None,
                message: frame["message"].as_str()?.to_owned(),
            },
            None,
            Some(ChatRoute::Discontinuity {
                run_id: run.to_owned(),
            }),
            None,
        ));
    }
    let record = gremlins::log_record::LogRecord::from_value(&frame).ok()?;
    let corr = &record.corr_id;
    let visible_log = matches!(
        record.event,
        EventKind::LogLine {
            level: LogLevel::Warn | LogLevel::Error,
            ..
        }
    );
    if corr.run() != Some(run) || !(record.event.is_chat_event() || visible_log) {
        return None;
    }
    let turn = corr.turn_token().map(str::to_owned);
    if matches!(record.event, EventKind::SystemWarning { .. }) && turn.is_none() {
        return None;
    }
    let route = corr
        .stage_run_id()
        .filter(|_| corr.stage_type() == Some("agent"))
        .map(|invocation| {
            ChatRoute::Execution(Execution {
                run_id: run.to_owned(),
                stage_run_id: invocation.to_owned(),
                nonce: 0,
            })
        });
    let context = ChatContext::from_record(&record);
    Some((record.event, turn, route, Some(context)))
}

#[cfg(test)]
mod tests {
    use super::super::test_transport::{bounded, FakeTransport};
    use super::*;
    use gremlins::events::EventContext;
    use std::sync::{atomic::AtomicBool, Mutex as StdMutex};

    #[test]
    fn records_route_from_correlation_identity_only() {
        let frame = json!({"ts":1, "seq":2,
            "corr_id":"r:A:s:impl:x:inv:q:t1:y:agent",
            "event":{"type":"stream_chunk", "text":"hello"}});
        let (event, turn, route, context) = forward_frame(frame.clone(), "A").unwrap();
        let context = context.unwrap();
        assert_eq!(context.corr_id.to_string(), "r:A:s:impl:x:inv:q:t1:y:agent");
        assert_eq!(context.context, EventContext::default());
        assert!(matches!(event, EventKind::StreamChunk { text } if text == "hello"));
        assert_eq!(turn.as_deref(), Some("t1"));
        assert!(
            matches!(route, Some(ChatRoute::Execution(Execution { run_id, stage_run_id, .. }))
            if run_id == "A" && stage_run_id == "inv")
        );
        assert!(forward_frame(frame, "B").is_none());
        assert!(forward_frame(
            json!({"type":"stream_chunk", "text":"old", "run_id":"A"}),
            "A"
        )
        .is_none());
    }

    #[test]
    fn warning_and_error_logs_forward_with_execution_identity() {
        for level in ["warn", "error"] {
            let frame = json!({"ts":1, "seq":2,
                "corr_id":"r:A:s:chat:x:inv:q:t1:y:agent",
                "event":{"type":"log_line", "level":level,
                    "line":"done-check retry dropped: answer required"}});
            let (event, turn, route, context) = forward_frame(frame.clone(), "A").unwrap();
            assert!(matches!(event, EventKind::LogLine { level: actual, line }
                if actual == if level == "warn" { LogLevel::Warn } else { LogLevel::Error }
                    && line == "done-check retry dropped: answer required"));
            assert_eq!(turn.as_deref(), Some("t1"));
            assert!(matches!(route,
                Some(ChatRoute::Execution(Execution { run_id, stage_run_id, .. }))
                if run_id == "A" && stage_run_id == "inv"));
            assert_eq!(
                context.unwrap().corr_id.to_string(),
                "r:A:s:chat:x:inv:q:t1:y:agent"
            );
            assert!(forward_frame(frame, "B").is_none());
        }
    }

    #[test]
    fn informational_and_debug_logs_remain_filtered() {
        for level in ["info", "debug"] {
            let frame = json!({"ts":1, "seq":2,
                "corr_id":"r:A:s:chat:x:inv:q:t1:y:agent",
                "event":{"type":"log_line", "level":level, "line":"internal detail"}});
            assert!(forward_frame(frame, "A").is_none());
        }
    }

    #[test]
    fn records_preserve_model_and_task_kind() {
        let frame = json!({"ts":1, "seq":2, "corr_id":"r:A:q:t1",
            "model":"provider/model", "task_kind":"review",
            "event":{"type":"stream_chunk", "text":"hello"}});
        let (_, _, _, context) = forward_frame(frame, "A").unwrap();
        let context = context.unwrap();
        assert_eq!(context.corr_id.to_string(), "r:A:q:t1");
        assert_eq!(
            context.context,
            EventContext {
                model: Some("provider/model".into()),
                task_kind: Some("review".into()),
            }
        );
    }

    #[test]
    fn discontinuities_forward_without_execution_identity() {
        for (kind, expected) in [
            (
                "lagged",
                "display fell behind; some live events were not shown (the run is not affected)",
            ),
            (
                "reconnected",
                "watch reconnected; live events during the outage were not shown",
            ),
        ] {
            let (event, turn, route, context) =
                forward_frame(json!({"type":kind, "message":expected}), "run").unwrap();
            assert!(context.is_none());
            assert!(
                matches!(event, EventKind::SystemWarning { turn: None, message } if message == expected)
            );
            assert!(turn.is_none());
            assert!(matches!(route, Some(ChatRoute::Discontinuity { run_id }) if run_id == "run"));
        }
    }

    #[tokio::test]
    async fn retry_and_reconnect_are_live_only_and_report_discontinuity() {
        let (request_tx, _) = mpsc::unbounded_channel();
        let (opens, mut openings) = mpsc::unbounded_channel();
        let (operations, _) = mpsc::unbounded_channel();
        let transport = Arc::new(FakeTransport {
            session_id: "session",
            requests: request_tx,
            opens,
            operations,
            closed: AtomicBool::new(false),
            before_write: StdMutex::new(None),
            write_entered: tokio::sync::Notify::new(),
        });
        let requests = Arc::new(StdMutex::new(Vec::new()));
        let frames = Arc::new(StdMutex::new(None));
        let recorded = requests.clone();
        let sender = frames.clone();
        let script = tokio::spawn(async move {
            while let Some(opening) = openings.recv().await {
                let failed = {
                    let mut requests = recorded.lock().unwrap();
                    requests.push((opening.session, opening.request));
                    requests.len() <= 2
                };
                let result = if failed {
                    Err("first open failed".into())
                } else {
                    let (tx, rx) = mpsc::channel(16);
                    *sender.lock().unwrap() = Some(tx);
                    Ok((rx, tokio::spawn(std::future::pending())))
                };
                opening.reply.send(result).unwrap();
            }
        });
        let (events, mut rx) = mpsc::channel(16);
        let watch = ChatWatch::new(transport.clone(), "run".into(), events);
        assert!(watch.ensure(0, "session").await.is_err());
        watch.ensure(0, "session").await.unwrap();
        bounded(async {
            while requests.lock().unwrap().len() < 3 {
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            }
        })
        .await;
        assert_eq!(requests.lock().unwrap().len(), 3);
        let event = tokio::time::timeout(std::time::Duration::from_secs(3), rx.recv())
            .await
            .unwrap()
            .unwrap();
        assert!(
            matches!(event, SessionEvent::Chat((EventKind::SystemWarning { .. }, None,
            Some(ChatRoute::Discontinuity { run_id }), None)) if run_id == "run")
        );
        frames.lock().unwrap().take();
        let event = tokio::time::timeout(std::time::Duration::from_secs(3), rx.recv())
            .await
            .unwrap()
            .unwrap();
        assert!(matches!(
            event,
            SessionEvent::Chat((_, None, Some(ChatRoute::Discontinuity { .. }), None))
        ));
        assert_eq!(requests.lock().unwrap().len(), 4);
        watch.close().await;
        script.abort();
    }
}
