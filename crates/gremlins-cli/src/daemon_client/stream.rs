//! Passive watch transport. The opener owns connection setup.
use std::{collections::VecDeque, future::Future, pin::Pin, sync::Arc, time::Duration};

use gremlins::events::CorrId;
use serde_json::{json, Value};
use std::str::FromStr;
use tokio::{
    sync::{mpsc, oneshot},
    task::JoinHandle,
};

use super::transport::SessionTransport;

pub(crate) type Opened = (mpsc::Receiver<Result<Value, String>>, JoinHandle<()>);
pub(crate) type OpenResult = Result<Opened, OpenError>;

#[derive(Debug)]
pub(crate) enum OpenError {
    NotRunning(String),
    Other(String),
}

impl OpenError {
    pub(crate) fn into_message(self) -> String {
        match self {
            Self::NotRunning(message) | Self::Other(message) => message,
        }
    }
}

impl From<String> for OpenError {
    fn from(message: String) -> Self {
        Self::Other(message)
    }
}

impl From<&str> for OpenError {
    fn from(message: &str) -> Self {
        Self::Other(message.into())
    }
}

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

type Opening = Pin<Box<dyn Future<Output = OpenResult> + Send>>;
enum State {
    Connected(Connection),
    Opening(Opening),
    Done,
}

enum Event {
    Frame(Option<Result<Value, String>>),
    Opened(OpenResult),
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

fn notice(kind: &str, run: &str, message: &str) -> Value {
    json!({"type":kind, "id":run, "message":message})
}

struct Outbox {
    held: VecDeque<Value>,
    overflow: Option<Value>,
    gap_pending: bool,
    tx: mpsc::Sender<Value>,
    run: String,
}

impl Outbox {
    fn new(tx: mpsc::Sender<Value>, run: String) -> Self {
        Self {
            held: VecDeque::new(),
            overflow: None,
            gap_pending: false,
            tx,
            run,
        }
    }

    fn is_empty(&self) -> bool {
        self.held.is_empty()
    }

    fn push_notice(&mut self, kind: &str, message: &str) {
        self.held.push_back(notice(kind, &self.run, message));
    }

    fn enqueue_or_hold(&mut self, mut frame: Value) -> Result<(), ()> {
        self.overflow = None;
        // Frames cannot overtake held notices or lag.
        if self.is_empty() {
            match self.tx.try_send(frame) {
                Ok(()) => return Ok(()),
                Err(mpsc::error::TrySendError::Closed(_)) => return Err(()),
                Err(mpsc::error::TrySendError::Full(value)) => frame = value,
            }
        }
        self.overflow = Some(frame);
        if !self.gap_pending {
            self.push_notice(
                "lagged",
                "display fell behind; some live events were not shown (the run is not affected)",
            );
            self.gap_pending = true;
        }
        Ok(())
    }

    fn pop_for_send(&mut self) -> Option<Value> {
        let frame = self.held.pop_front()?;
        if frame["type"] == "lagged" {
            self.gap_pending = false;
        }
        Some(frame)
    }
}

pub(super) async fn open(
    transport: Arc<dyn SessionTransport>,
    request: Value,
) -> Result<(WatchStream, mpsc::Receiver<Value>), String> {
    let identity = request_corr(&request)
        .and_then(|corr| corr.run().map(str::to_owned))
        .unwrap_or_default();
    open_with_identity(transport, request, identity).await
}

pub(super) async fn open_with_identity(
    transport: Arc<dyn SessionTransport>,
    request: Value,
    identity: String,
) -> Result<(WatchStream, mpsc::Receiver<Value>), String> {
    let initial = transport
        .open_subscription(request.clone())
        .await
        .map_err(OpenError::into_message)?;
    Ok(spawn(identity, initial, move || {
        let transport = transport.clone();
        let request = request.clone();
        async move { transport.open_subscription(request).await }
    }))
}

/// Passive watch stream; only daemon announcements end a subscription.
pub(crate) fn spawn<F, Fut>(
    identity: String,
    initial: Opened,
    mut opener: F,
) -> (WatchStream, mpsc::Receiver<Value>)
where
    F: FnMut() -> Fut + Send + 'static,
    Fut: Future<Output = OpenResult> + Send + 'static,
{
    let (tx, rx) = mpsc::channel(CAPACITY);
    let (cancel_tx, mut cancel_rx) = oneshot::channel();
    // Install ownership before spawning so even immediate cancellation aborts
    // the initial reader.
    let initial = Connection(initial);
    let task = tokio::spawn(async move {
        let mut state = State::Connected(initial);
        let mut outbox = Outbox::new(tx.clone(), identity);
        let mut draining_reopen = false;
        let mut failures = 0u32;
        let mut last_notice: Option<String> = None;
        loop {
            if matches!(state, State::Done) && outbox.is_empty() {
                break;
            }
            if outbox.is_empty() {
                draining_reopen = false;
            }
            tokio::select! {
                biased;
                _ = &mut cancel_rx => break,
                _ = tx.closed() => break,
                permit = tx.reserve(), if !outbox.is_empty() => {
                    let Ok(permit) = permit else { break };
                    permit.send(outbox.pop_for_send().unwrap());
                }
                event = state.next(), if !draining_reopen => match event {
                    Event::Frame(Some(Ok(frame))) => {
                        if frame["type"] == "watch_ended" {
                            if let Some(last) = outbox.overflow.take() {
                                outbox.held.push_back(last);
                            }
                            state.close().await;
                            continue;
                        }
                        failures = 0;
                        last_notice = None;
                        if outbox.enqueue_or_hold(frame).is_err() {
                            break;
                        }
                    }
                    Event::Opened(Err(OpenError::NotRunning(_))) => {
                        outbox.push_notice(
                            "watch_ended",
                            "run ended while disconnected; live events during the outage were not shown",
                        );
                        state.close().await;
                        state = State::Done;
                    }
                    Event::Opened(Ok(opened)) => {
                        // Drain the old loss notice and reconnect notices before reading
                        // again. This bounds control buffering and separates outage gaps.
                        draining_reopen = true;
                        outbox.push_notice(
                            "reconnected",
                            "watch reconnected; live events during the outage were not shown",
                        );
                        state = State::Connected(Connection(opened));
                    }
                    event => {
                        outbox.overflow = None;
                        if matches!(event, Event::Opened(Err(_))) || last_notice.is_some() {
                            failures = failures.saturating_add(1);
                        }
                        let candidate = match event {
                            Event::Frame(Some(Err(error))) => Some(error),
                            Event::Opened(Err(error)) if last_notice.is_none() => {
                                Some(error.into_message())
                            }
                            Event::Frame(None) if last_notice.is_none() => {
                                Some("reader closed before recovery".into())
                            }
                            _ => None,
                        };
                        if let Some(error) = candidate {
                            if last_notice.as_ref() != Some(&error) {
                                outbox.push_notice(
                                    "reconnecting",
                                    &format!("watch transport disconnected; retrying: {error}"),
                                );
                                last_notice = Some(error);
                            }
                        }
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
    Fut: Future<Output = OpenResult> + Send + 'static,
{
    let delay = (RETRY * (1u32 << failures.min(6))).min(Duration::from_secs(5));
    State::Opening(Box::pin(async move {
        tokio::time::sleep(delay).await;
        opening.await
    }))
}

pub(crate) fn watch_selector(
    run: impl Into<String>,
    stage: Option<&str>,
    stage_run_id: Option<&str>,
) -> CorrId {
    let mut corr = CorrId::new().with_run(run);
    if let Some(stage) = stage {
        corr = corr.with_stage(stage);
    }
    if let Some(invocation) = stage_run_id {
        corr = corr.with_stage_run_id(invocation);
    }
    corr
}

pub(crate) fn request_corr(request: &Value) -> Option<CorrId> {
    CorrId::from_str(request.get("corr")?.as_str()?).ok()
}

/// Construct only selectors accepted by the passive watch protocol.
pub(crate) fn watch_request(corr: CorrId) -> Result<Value, String> {
    corr.run().ok_or("watch corr must include a run")?;
    if [
        corr.run(),
        corr.stage(),
        corr.task(),
        corr.tool(),
        corr.stage_run_id(),
        corr.turn_token(),
        corr.stage_type(),
    ]
    .into_iter()
    .flatten()
    .any(str::is_empty)
    {
        return Err("watch selectors must not be empty".into());
    }
    Ok(json!({"op":"watch", "corr":corr.to_string()}))
}

#[cfg(test)]
#[path = "stream_tests.rs"]
mod tests;
