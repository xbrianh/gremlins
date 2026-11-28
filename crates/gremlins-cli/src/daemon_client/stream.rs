//! Replayable watch transport. The opener owns connection setup and replay requests.
use std::{future::Future, pin::Pin, time::Duration};

use serde_json::{json, Value};
use tokio::{
    sync::{mpsc, oneshot},
    task::JoinHandle,
};

pub(crate) type Opened = (mpsc::Receiver<Value>, JoinHandle<()>);
const CAPACITY: usize = 256;
const RETRY: Duration = Duration::from_millis(100);

pub(crate) struct WatchStream {
    task: Option<JoinHandle<()>>,
    cancel: Option<oneshot::Sender<()>>,
}

impl WatchStream {
    /// Stop the watch and abort and join its owned socket reader.
    pub async fn cancel(&mut self) {
        if let Some(task) = self.task.as_mut() {
            if let Some(cancel) = self.cancel.take() {
                let _ = cancel.send(());
            }
            let _ = task.await;
            self.task.take();
        }
    }
}

impl Drop for WatchStream {
    fn drop(&mut self) {
        if let Some(task) = &self.task {
            task.abort();
        }
    }
}

// Dropping a JoinHandle alone detaches the socket reader, including when the
// outer watch task is aborted while waiting for another frame.
struct Connection(Opened);

impl Drop for Connection {
    fn drop(&mut self) {
        self.0 .1.abort();
    }
}

type Opening = Pin<Box<dyn Future<Output = Result<Opened, String>> + Send>>;
enum State {
    Connected(Connection),
    Opening(Opening),
    Done,
}

enum Event {
    Frame(Option<Value>),
    Opened(Result<Opened, String>),
}

impl State {
    async fn close(&mut self) {
        if let Self::Connected(mut connection) = std::mem::replace(self, Self::Done) {
            connection.0 .1.abort();
            let _ = (&mut connection.0 .1).await;
        }
    }

    async fn next(&mut self) -> Event {
        match self {
            Self::Connected(connection) => Event::Frame(connection.0 .0.recv().await),
            Self::Opening(opening) => Event::Opened(opening.await),
            Self::Done => std::future::pending().await,
        }
    }
}

/// Start with an already successful subscription. Every subsequent opener call
/// must return a fresh subscription including its replay. Only successfully
/// enqueued sequence numbers advance the replay cursor; unsequenced frames are
/// never content-deduplicated, except repeated daemon history-gap notices.
/// No execution/input requests are made here.
pub(crate) fn spawn<F, Fut>(
    run: String,
    initial: Opened,
    opener: F,
) -> (WatchStream, mpsc::Receiver<Value>)
where
    F: FnMut() -> Fut + Send + 'static,
    Fut: Future<Output = Result<Opened, String>> + Send + 'static,
{
    let identity = run.clone();
    spawn_with_terminal(run, initial, opener, move |frame| {
        is_terminal(&identity, frame)
    })
}

/// General replay stream for run, stage, log, or chat subscriptions. The opener
/// captures the subscription selector and performs only passive replay setup.
/// The terminal predicate must enforce that selector's identity. Using a
/// predicate keeps wire-specific terminal semantics outside the replay engine.
pub(crate) fn spawn_with_terminal<F, Fut, T>(
    identity: String,
    initial: Opened,
    mut opener: F,
    terminal: T,
) -> (WatchStream, mpsc::Receiver<Value>)
where
    F: FnMut() -> Fut + Send + 'static,
    Fut: Future<Output = Result<Opened, String>> + Send + 'static,
    T: Fn(&Value) -> bool + Send + 'static,
{
    let run = identity;
    let (tx, rx) = mpsc::channel(CAPACITY);
    let (cancel_tx, mut cancel_rx) = oneshot::channel();
    // Install ownership before spawning so even immediate cancellation aborts
    // the initial reader.
    let initial = Connection(initial);
    let task = tokio::spawn(async move {
        let mut state = State::Connected(initial);
        let mut cursor = None;
        let mut log_offset = None;
        let mut gap = None;
        let mut pending_history_gap = None;
        let mut last_history_gap = None;
        let mut pending_terminal = None;
        let mut failures = 0u32;
        let mut warned = false;
        let mut recovering = false;
        loop {
            if matches!(state, State::Done)
                && gap.is_none()
                && pending_history_gap.is_none()
                && pending_terminal.is_none()
            {
                break;
            }
            tokio::select! {
                biased;
                _ = &mut cancel_rx => break,
                _ = tx.closed() => break,
                permit = tx.reserve(), if gap.is_some() || pending_history_gap.is_some() || pending_terminal.is_some() => {
                    let Ok(permit) = permit else { break };
                    permit.send(gap.take().or_else(|| pending_history_gap.take()).or_else(|| pending_terminal.take()).unwrap());
                }
                event = state.next() => match event {
                    Event::Frame(Some(frame)) => {
                        // Sequences are daemon-global: filtered watches legitimately skip
                        // numbers. Only the daemon can identify missing retained history.
                        if frame["type"] == "history_gap" {
                            if last_history_gap.as_ref() != Some(&frame) {
                                last_history_gap = Some(frame.clone());
                                pending_history_gap = Some(frame);
                            }
                            continue;
                        }
                        let terminal = terminal(&frame);
                        let offset = (frame["type"] == "log_line")
                            .then(|| frame["offset"].as_u64()).flatten();
                        // Offsets identify individual log lines sharing one event sequence.
                        // Legacy lines without offsets still use sequence deduplication.
                        let sequence = if offset.is_some() { None } else { frame["sequence"].as_u64() };
                        if offset.zip(log_offset).is_some_and(|(next, last)| next <= last)
                            || sequence.zip(cursor).is_some_and(|(seq, last)| seq <= last) {
                            continue;
                        }
                        {
                            // Replay checkpoints and duplicate history do not prove recovery.
                            if frame["type"] != "replay_checkpoint" {
                                failures = 0;
                                warned = false;
                                recovering = false;
                            }
                            // Never let new output overtake a pending gap. Keep only
                            // the gap and (if encountered) one terminal outside the queue.
                            let sent = if gap.is_some() || pending_history_gap.is_some() {
                                Err(mpsc::error::TrySendError::Full(frame))
                            } else {
                                tx.try_send(frame)
                            };
                            match sent {
                                Ok(()) => {
                                    if let Some(sequence) = sequence {
                                        cursor = Some(sequence);
                                    }
                                    if let Some(offset) = offset {
                                        log_offset = Some(offset);
                                    }
                                }
                                Err(mpsc::error::TrySendError::Full(frame)) => {
                                    if terminal {
                                        pending_terminal = Some(frame);
                                    }
                                    gap.get_or_insert_with(|| json!({
                                        "type":"lagged", "id":run,
                                        "message":"watch output overflow: frames were dropped"
                                    }));
                                }
                                Err(mpsc::error::TrySendError::Closed(_)) => break,
                            }
                        }
                        if terminal {
                            state.close().await;
                        }
                    }
                    Event::Opened(Ok(opened)) => {
                        state = State::Connected(Connection(opened));
                    }
                    event => {
                        let error = match event {
                            Event::Opened(Err(error)) => Some(error),
                            _ if recovering => Some("reader closed before recovery".into()),
                            _ => None,
                        };
                        if let Some(error) = error {
                            failures = failures.saturating_add(1);
                            if !warned {
                                warned = true;
                                gap.get_or_insert_with(|| json!({
                                    "type":"history_gap", "id":run,
                                    "message":format!("watch transport disconnected; retrying: {error}")
                                }));
                            }
                        }
                        recovering = true;
                        state.close().await;
                        state = reopening(failures, opener());
                    }
                }
            }
        }
        state.close().await;
    });
    (
        WatchStream {
            task: Some(task),
            cancel: Some(cancel_tx),
        },
        rx,
    )
}

fn reopening<Fut>(failures: u32, opening: Fut) -> State
where
    Fut: Future<Output = Result<Opened, String>> + Send + 'static,
{
    let delay = (RETRY * (1u32 << failures.min(6))).min(Duration::from_secs(5));
    State::Opening(Box::pin(async move {
        tokio::time::sleep(delay).await;
        opening.await
    }))
}

/// Construct only selectors accepted by the passive watch protocol.
pub(crate) fn watch_request(
    id: String,
    stage: Option<String>,
    stage_run_id: Option<String>,
) -> Result<Value, String> {
    if id.is_empty() || stage.as_deref() == Some("") || stage_run_id.as_deref() == Some("") {
        return Err("watch selectors must not be empty".into());
    }
    let mut request = json!({"op":"watch", "scope":"run", "id":id, "replay":true});
    if let Some(stage) = stage {
        request["stage"] = json!(stage);
    }
    if let Some(stage_run_id) = stage_run_id {
        request["stage_run_id"] = json!(stage_run_id);
    }
    Ok(request)
}

pub(crate) fn subscription_terminal(request: &Value, frame: &Value) -> bool {
    let Some(run) = request["id"].as_str() else {
        return false;
    };
    if frame["run_id"].as_str().or_else(|| frame["id"].as_str()) != Some(run) {
        return false;
    }
    if request["op"] == "log" {
        return frame["type"] == "log_completed";
    }
    if is_terminal(run, frame) {
        return true;
    }
    // Name-only stage subscriptions follow retries; exact invocations end once.
    let Some(invocation) = request["stage_run_id"].as_str() else {
        return false;
    };
    frame["type"] == "stage_boundary"
        && frame["active"].as_bool() == Some(false)
        && frame["id"].as_str() == Some(run)
        && frame["stage_run_id"] == invocation
        && request["stage"]
            .as_str()
            .is_none_or(|stage| frame["stage"] == stage)
        && frame["correlation_stage"]
            .as_str()
            .is_none_or(|stage| Some(stage) == frame["stage"].as_str())
}

fn is_terminal(run: &str, frame: &Value) -> bool {
    let terminal = match frame["type"].as_str() {
        Some("run_completed" | "run_failed" | "run_stopped" | "run_removed") => true,
        Some("ended") => ["correlation_turn", "turn", "chat_turn"]
            .iter()
            .all(|key| frame[*key].is_null()),
        _ => false,
    };
    terminal && frame["run_id"].as_str().or_else(|| frame["id"].as_str()) == Some(run)
}

#[cfg(test)]
#[path = "stream_tests.rs"]
mod tests;
