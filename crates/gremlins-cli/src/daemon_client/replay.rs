use super::{
    replay_reader::{key, Reader},
    stream,
    transport::SessionTransport,
    SessionEvent,
};
use gremlins::{events::CorrId, executor::gremlin::GremlinView, log_record::LogRecord};
use serde_json::{json, Value};
use std::{collections::VecDeque, future::Future, sync::Arc, time::Duration};
use tokio::sync::mpsc;

#[cfg(test)]
#[path = "replay_notice_tests.rs"]
mod notice_tests;

fn send_frame(
    id: u64,
    events: &mpsc::Sender<SessionEvent>,
    frames: Vec<Value>,
) -> impl Future<Output = ()> + Send + 'static {
    let events = events.clone();
    async move {
        debug_assert!(!frames.is_empty(), "empty subscription batch");
        if !frames.is_empty() {
            let _ = events.send(SessionEvent::Subscription { id, frames }).await;
        }
    }
}

struct Replay<'a> {
    id: u64,
    events: &'a mpsc::Sender<SessionEvent>,
    rx: mpsc::Receiver<Value>,
    held: VecDeque<Value>,
    history: Vec<Value>,
    ended: bool,
}
impl<'a> Replay<'a> {
    fn new(id: u64, events: &'a mpsc::Sender<SessionEvent>, rx: mpsc::Receiver<Value>) -> Self {
        Self {
            id,
            events,
            rx,
            held: VecDeque::new(),
            history: Vec::new(),
            ended: false,
        }
    }

    fn send(&self, frame: Value) -> impl Future<Output = ()> + Send + 'static {
        send_frame(self.id, self.events, vec![frame])
    }

    async fn error(&self, error: String) {
        self.send(json!({"type":"error", "message":error})).await;
    }

    async fn receive(&mut self, frame: Option<Value>) {
        match frame {
            Some(frame) if LogRecord::from_value(&frame).is_ok() => self.held.push_back(frame),
            Some(frame) => self.send(frame).await,
            None => self.ended = true,
        }
    }

    // Only records wait behind disk work or history; control frames bypass it.
    async fn during<T>(&mut self, work: impl Future<Output = T>) -> T {
        tokio::pin!(work);
        loop {
            tokio::select! {
                result = &mut work => return result,
                frame = self.rx.recv(), if !self.ended => self.receive(frame).await,
            }
        }
    }

    fn history(&mut self, records: Vec<LogRecord>) {
        self.history.extend(
            records
                .into_iter()
                .map(|record| serde_json::to_value(record).unwrap()),
        );
    }

    async fn flush_history(&mut self) {
        if !self.history.is_empty() {
            let frames = std::mem::take(&mut self.history);
            self.during(send_frame(self.id, self.events, frames)).await;
        }
    }

    async fn queued_boundary(&mut self, reader: &Reader) -> Option<Value> {
        // Only inspect the queue present now; a busy producer cannot defer history.
        for _ in 0..self.rx.len() {
            match self.rx.try_recv() {
                Ok(frame) => self.receive(Some(frame)).await,
                Err(_) => break,
            }
        }
        while let Some(frame) = self.held.pop_front() {
            if let Ok(record) = LogRecord::from_value(&frame) {
                if !reader.contains(&record) {
                    return Some(frame);
                }
            }
        }
        None
    }

    async fn await_boundary(&mut self, reader: &Reader) -> Option<Value> {
        loop {
            if let Some(frame) = self.held.pop_front() {
                if let Ok(record) = LogRecord::from_value(&frame) {
                    if !reader.contains(&record) {
                        return Some(frame);
                    }
                }
                continue;
            }
            if self.ended {
                return None;
            }
            let frame = self.rx.recv().await;
            self.receive(frame).await;
        }
    }

    async fn catch_up(
        &mut self,
        reader: &mut Reader,
        gremlin: &GremlinView,
        boundary: &mut Option<Value>,
    ) -> Result<(), String> {
        loop {
            let (mut records, eof) = self.during(reader.read()).await?;
            // Inspect arrivals against the previous cut, before these disk records
            // become overlap. The first new raw frame owns the live boundary.
            if boundary.is_none() {
                *boundary = self.queued_boundary(reader).await;
            }
            let boundary_key = boundary
                .as_ref()
                .and_then(|frame| LogRecord::from_value(frame).ok())
                .map(|record| key(&record));
            let end = records
                .iter()
                .position(|record| boundary_key.as_ref() == Some(&key(record)));
            if let Some(end) = end {
                records.truncate(end);
            }
            reader.remember(&records);
            self.history(records);
            // Drain available history, but never wait for disk writes after wire closure.
            if end.is_some()
                || (eof
                    && (self.ended
                        || boundary.is_none()
                        || gremlin
                            .is_finished()
                            .await
                            .map_err(|error| error.to_string())?))
            {
                return Ok(());
            }
            if eof {
                self.during(tokio::time::sleep(Duration::from_millis(25)))
                    .await;
            }
        }
    }

    async fn pass_through(&mut self, boundary: Option<Value>) {
        // After F, even identical keys and opaque fields belong to the live stream.
        // Boundary, held records, and already queued live frames intentionally share
        // a batch: their delivery order is unchanged, with no extra redraw.
        let mut frames: Vec<_> = boundary.into_iter().chain(self.held.drain(..)).collect();
        for _ in 0..self.rx.len() {
            if let Ok(frame) = self.rx.try_recv() {
                frames.push(frame);
            }
        }
        if !frames.is_empty() {
            send_frame(self.id, self.events, frames).await;
        }
        while !self.ended {
            match self.rx.recv().await {
                Some(frame) => {
                    let mut frames = vec![frame];
                    for _ in 0..self.rx.len() {
                        if let Ok(frame) = self.rx.try_recv() {
                            frames.push(frame);
                        }
                    }
                    send_frame(self.id, self.events, frames).await;
                }
                None => self.ended = true,
            }
        }
    }

    async fn forward(&mut self, reader: &mut Reader, gremlin: &GremlinView) -> Result<(), String> {
        let mut boundary = self.queued_boundary(reader).await;
        let result = self.catch_up(reader, gremlin, &mut boundary).await;
        self.flush_history().await;
        result?;
        if boundary.is_none() {
            // Publish an idle wire's finite disk cut before waiting for live data.
            boundary = self.await_boundary(reader).await;
            if boundary.is_some() {
                let result = self.catch_up(reader, gremlin, &mut boundary).await;
                self.flush_history().await;
                result?;
            }
        }
        self.pass_through(boundary).await;
        Ok(())
    }

    async fn live(&mut self, gremlin: &GremlinView, corr: CorrId, n: usize) -> Result<(), String> {
        // Preserve controls already queued by alternate transports before scanning.
        for _ in 0..self.rx.len() {
            if let Ok(frame) = self.rx.try_recv() {
                self.receive(Some(frame)).await;
            }
        }
        let source = GremlinView::from(gremlin.id().as_str())
            .await
            .map_err(|e| e.to_string())?;
        let (mut reader, tail) = self.during(Reader::open(source, corr, n)).await?;
        self.history(tail);
        self.forward(&mut reader, gremlin).await
    }
}

// This short-lived handshake result moves directly into run; keep the view inline.
#[allow(clippy::large_enum_variant)]
enum Source {
    Finished(Reader, Vec<LogRecord>),
    Live(GremlinView, stream::WatchStream, mpsc::Receiver<Value>),
}

impl Source {
    async fn open(
        corr: &CorrId,
        n: usize,
        transport: Arc<dyn SessionTransport>,
        closed: bool,
    ) -> Result<Self, String> {
        if closed {
            return Err("session closed".to_owned());
        }
        let request = stream::watch_request(corr.clone())?;
        let gremlin = GremlinView::from(corr.run().ok_or("watch corr must include a run")?)
            .await
            .map_err(|e| e.to_string())?;
        if gremlin
            .is_finished()
            .await
            .map_err(|error| error.to_string())?
        {
            let (reader, tail) = Reader::open(gremlin, corr.clone(), n).await?;
            return Ok(Self::Finished(reader, tail));
        }
        let (watch, rx) =
            stream::open_with_identity(transport, request, gremlin.id().to_string()).await?;
        Ok(Self::Live(gremlin, watch, rx))
    }
}

pub(super) async fn run(
    identity: (u64, Value),
    corr: CorrId,
    n: usize,
    transport: Arc<dyn SessionTransport>,
    events: mpsc::Sender<SessionEvent>,
    closed: bool,
) {
    let (id, tag) = identity;
    let opened = Source::open(&corr, n, transport, closed).await;
    let result = opened.as_ref().map(|_| ()).map_err(Clone::clone);
    let _ = events
        .send(SessionEvent::SubscriptionOpened { id, tag, result })
        .await;
    let Ok(source) = opened else {
        return;
    };
    match source {
        Source::Finished(reader, tail) => {
            let frames: Vec<_> = tail
                .into_iter()
                .map(|record| serde_json::to_value(record).unwrap())
                .collect();
            if !frames.is_empty() {
                send_frame(id, &events, frames).await;
            }
            drop(reader);
        }
        Source::Live(gremlin, mut watch, rx) => {
            let mut replay = Replay::new(id, &events, rx);
            if let Err(error) = replay.live(&gremlin, corr, n).await {
                replay.error(error).await;
            }
            watch.cancel().await;
        }
    }
    let _ = events
        .send(SessionEvent::SubscriptionCompleted { id })
        .await;
}
