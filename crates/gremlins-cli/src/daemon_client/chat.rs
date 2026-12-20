//! Session-owned, lossless delivery of the HOME run log.
use super::{line_follower::LineFollower, ChatContext, Execution};
use super::{transport::SessionTransport, ChatEvent, SessionEvent};
use gremlins::{
    events::{EventKind, LogLevel},
    executor::{gremlin::GremlinView, state::contracts::StateError},
    log_record::LogRecord,
    StreamReader,
};
use serde_json::{json, Value};
use std::sync::Arc;
use tokio::{
    sync::{mpsc, watch, Mutex},
    task::JoinHandle,
};

pub(crate) const RETIRED: &str = "session_chat reader belongs to a retired session";

pub(crate) struct ChatReader {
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
    display: Option<RunReader>,
    closed: bool,
}
struct RunReader {
    epoch: u64,
    run: String,
    forward: JoinHandle<()>,
}
impl Drop for RunReader {
    fn drop(&mut self) {
        self.forward.abort();
    }
}
impl RunReader {
    async fn cancel(mut self) {
        self.forward.abort();
        let _ = (&mut self.forward).await;
    }
}
impl ChatReader {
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
            }),
            acquisition: Mutex::new(()),
            lifecycle: watch::channel((0, false)).0,
        }
    }
    pub(crate) async fn run_id(&self) -> String {
        self.state.lock().await.run.clone()
    }

    pub(crate) async fn retire(&self) {
        // Interrupt pending acquisition before waiting for its guard.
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
                drop(state);
                self.prepare(epoch, session, &run).await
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
                self.prepare(epoch, session, &run).await
            } => result,
        }
    }
    async fn prepare(&self, epoch: u64, session: &str, run: &str) -> Result<(), String> {
        self.check_identity(session).await?;
        if self.state.lock().await.epoch != epoch {
            return Err(RETIRED.into());
        }
        let old = {
            let mut state = self.state.lock().await;
            if state.display.as_ref().is_some_and(|display| {
                display.epoch == epoch && display.run == run && !display.forward.is_finished()
            }) {
                return Ok(());
            }
            state.display.take()
        };
        if let Some(display) = old {
            display.cancel().await;
        }
        let mut state = self.state.lock().await;
        if self.lifecycle.borrow().1 {
            return Err(RETIRED.into());
        }
        let events = self.events.clone();
        let run = run.to_owned();
        let forward = tokio::spawn(follow_log(run.clone(), events));
        state.display = Some(RunReader {
            epoch,
            run,
            forward,
        });
        Ok(())
    }
}
// Each blocking read owns the follower until it returns. Cancelling the async task
// discards that result, so even a remote store cannot delay an identity boundary.
async fn follow_log(run: String, events: mpsc::Sender<SessionEvent>) {
    const INTERVAL: std::time::Duration = std::time::Duration::from_millis(50);
    let mut follower: Option<LineFollower<StreamReader>> = None;
    let mut warned = false;
    loop {
        let read_run = run.clone();
        let result = tokio::task::spawn_blocking(move || {
            if follower.is_none() {
                // The reserved run and its log may not exist until enqueue runs.
                if let Ok(gremlin) = GremlinView::from(read_run.as_str()) {
                    match gremlin.open_log() {
                        Ok(blob) => follower = Some(LineFollower::new(blob)),
                        Err(StateError::Io(error))
                            if error.kind() == std::io::ErrorKind::NotFound => {}
                        Err(error) => return (follower, Vec::new(), Err(error.to_string())),
                    }
                }
            }
            let mut records = Vec::new();
            let mut outcome = Ok(None);
            if let Some(reader) = follower.as_mut() {
                for _ in 0..128 {
                    match reader.next_line() {
                        Ok(Some((offset, bytes))) => {
                            let record = std::str::from_utf8(&bytes)
                                .map_err(|error| error.to_string())
                                .and_then(|line| {
                                    LogRecord::decode(line).map_err(|error| error.to_string())
                                });
                            match record {
                                Ok(record) => records.push(record),
                                Err(error) => log::warn!(
                                    "chat log {} at byte {}: {}",
                                    read_run,
                                    offset,
                                    error
                                ),
                            }
                            outcome = Ok(Some(true));
                        }
                        Ok(None) => {
                            outcome = Ok(Some(false));
                            break;
                        }
                        Err(error) => {
                            outcome = Err(error.to_string());
                            break;
                        }
                    }
                }
            }
            (follower, records, outcome)
        })
        .await;
        let Ok((next, records, outcome)) = result else {
            return;
        };
        follower = next;
        for record in records {
            if let Some(event) = forward_record(record, &run) {
                if events.send(SessionEvent::Chat(event)).await.is_err() {
                    return;
                }
            }
        }
        match outcome {
            Ok(Some(more)) => {
                warned = false;
                if more {
                    continue;
                }
            }
            Ok(None) => {}
            Err(error) => {
                if !warned {
                    log::warn!("chat log {}: {}", run, error);
                }
                warned = true;
            }
        }
        tokio::time::sleep(INTERVAL).await;
    }
}

fn forward_record(record: LogRecord, run: &str) -> Option<ChatEvent> {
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
        .map(|invocation| Execution {
            run_id: run.to_owned(),
            stage_run_id: invocation.to_owned(),
            nonce: 0,
        });
    let context = ChatContext::from_record(&record);
    Some((record.event, turn, route, Some(context)))
}

#[cfg(test)]
mod tests {
    use super::*;
    use gremlins::events::EventContext;

    #[test]
    fn records_route_from_correlation_identity_only() {
        let frame = json!({"ts":1, "seq":2,
            "corr_id":"r:A:s:impl:x:inv:q:t1:y:agent",
            "event":{"type":"stream_chunk", "text":"hello"}});
        let (event, turn, route, context) =
            forward_record(LogRecord::from_value(&frame).unwrap(), "A").unwrap();
        let context = context.unwrap();
        assert_eq!(context.corr_id.to_string(), "r:A:s:impl:x:inv:q:t1:y:agent");
        assert_eq!(context.context, EventContext::default());
        assert!(matches!(event, EventKind::StreamChunk { text } if text == "hello"));
        assert_eq!(turn.as_deref(), Some("t1"));
        assert!(matches!(route, Some(Execution { run_id, stage_run_id, .. })
            if run_id == "A" && stage_run_id == "inv"));
        assert!(forward_record(LogRecord::from_value(&frame).unwrap(), "B").is_none());
    }

    #[test]
    fn warning_and_error_logs_forward_with_execution_identity() {
        for level in ["warn", "error"] {
            let frame = json!({"ts":1, "seq":2,
                "corr_id":"r:A:s:chat:x:inv:q:t1:y:agent",
                "event":{"type":"log_line", "level":level,
                    "line":"done-check retry dropped: answer required"}});
            let (event, turn, route, context) =
                forward_record(LogRecord::from_value(&frame).unwrap(), "A").unwrap();
            assert!(matches!(event, EventKind::LogLine { level: actual, line }
                if actual == if level == "warn" { LogLevel::Warn } else { LogLevel::Error }
                    && line == "done-check retry dropped: answer required"));
            assert_eq!(turn.as_deref(), Some("t1"));
            assert!(matches!(route,
                Some(Execution { run_id, stage_run_id, .. })
                if run_id == "A" && stage_run_id == "inv"));
            assert_eq!(
                context.unwrap().corr_id.to_string(),
                "r:A:s:chat:x:inv:q:t1:y:agent"
            );
            assert!(forward_record(LogRecord::from_value(&frame).unwrap(), "B").is_none());
        }
    }

    #[test]
    fn informational_and_debug_logs_remain_filtered() {
        for level in ["info", "debug"] {
            let frame = json!({"ts":1, "seq":2,
                "corr_id":"r:A:s:chat:x:inv:q:t1:y:agent",
                "event":{"type":"log_line", "level":level, "line":"internal detail"}});
            assert!(forward_record(LogRecord::from_value(&frame).unwrap(), "A").is_none());
        }
    }

    #[test]
    fn records_preserve_model_and_task_kind() {
        let frame = json!({"ts":1, "seq":2, "corr_id":"r:A:q:t1",
            "model":"provider/model", "task_kind":"review",
            "event":{"type":"stream_chunk", "text":"hello"}});
        let (_, _, _, context) =
            forward_record(LogRecord::from_value(&frame).unwrap(), "A").unwrap();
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
}
