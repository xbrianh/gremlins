use super::line_follower::LineFollower;
use gremlins::{
    events::CorrId, executor::gremlin::GremlinView, log_record::LogRecord, StreamReader,
};
use std::{
    collections::{HashSet, VecDeque},
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc,
    },
};
use tokio::sync::{mpsc, oneshot};

pub(super) type Key = (u64, u64, String);
pub(super) fn key(record: &LogRecord) -> Key {
    (record.seq, record.ts, record.corr_id.to_string())
}

const CHUNK_BYTES: u64 = 64 * 1024;
type Batch = Result<(Vec<LogRecord>, bool), String>;
type Snapshot = Result<(Vec<LogRecord>, HashSet<Key>), String>;

pub(super) struct Reader {
    requests: mpsc::Sender<(oneshot::Sender<Batch>, Option<StreamReader>)>,
    gremlin: Option<GremlinView>,
    cancelled: Arc<AtomicBool>,
    keys: HashSet<Key>,
    _worker: tokio::task::JoinHandle<()>,
}

impl Drop for Reader {
    fn drop(&mut self) {
        self.cancelled.store(true, Ordering::Relaxed);
        self._worker.abort();
    }
}

impl Reader {
    pub(super) async fn open(
        gremlin: GremlinView,
        corr: CorrId,
        n: usize,
    ) -> Result<(Reader, Vec<LogRecord>), String> {
        #[cfg(test)]
        if let Ok(Some(source)) = SCRIPTED.try_with(|source| source.borrow_mut().take()) {
            return Ok(source);
        }
        let (requests, receiver) = mpsc::channel(1);
        let (ready, snapshot) = oneshot::channel();
        let cancelled = Arc::new(AtomicBool::new(false));
        let stop = cancelled.clone();
        let blob = gremlin
            .open_log()
            .await
            .map_err(|error| error.to_string())?;
        let gremlin = blob.is_none().then_some(gremlin);
        let worker = tokio::spawn(async move {
            Worker {
                corr,
                follower: blob.map(LineFollower::new),
                cut: None,
                cancelled: stop,
            }
            .run(n, ready, receiver)
            .await;
        });
        // Construct before awaiting so cancellation of open also stops the scan.
        let mut reader = Reader {
            requests,
            gremlin,
            cancelled,
            keys: HashSet::new(),
            _worker: worker,
        };
        let (tail, keys) = snapshot
            .await
            .map_err(|_| "log reader stopped".to_owned())??;
        reader.keys = keys;
        Ok((reader, tail))
    }

    pub(super) async fn read(&mut self) -> Batch {
        let (reply, result) = oneshot::channel();
        let blob = match &self.gremlin {
            Some(view) => view.open_log().await.map_err(|error| error.to_string())?,
            None => None,
        };
        let opened = blob.is_some();
        self.requests
            .send((reply, blob))
            .await
            .map_err(|_| "log reader stopped".to_owned())?;
        if opened {
            self.gremlin = None;
        }
        let (records, eof) = result
            .await
            .map_err(|_| "log reader stopped".to_owned())??;
        Ok((records, eof))
    }

    pub(super) fn remember(&mut self, records: &[LogRecord]) {
        self.keys.extend(records.iter().map(key));
    }

    pub(super) fn contains(&self, record: &LogRecord) -> bool {
        self.keys.contains(&key(record))
    }
}

struct Worker {
    corr: CorrId,
    follower: Option<LineFollower<StreamReader>>,
    cancelled: Arc<AtomicBool>,
    cut: Option<u64>,
}

impl Worker {
    async fn run(
        mut self,
        n: usize,
        ready: oneshot::Sender<Snapshot>,
        mut requests: mpsc::Receiver<(oneshot::Sender<Batch>, Option<StreamReader>)>,
    ) {
        let snapshot = self.snapshot(n).await;
        let failed = snapshot.is_err();
        if ready.send(snapshot).is_err() || failed {
            return;
        }
        while let Some((reply, blob)) = requests.recv().await {
            if self.follower.is_none() {
                self.follower = blob.map(LineFollower::new);
            }
            if self.cancelled.load(Ordering::Relaxed) {
                return;
            }
            let _ = reply.send(self.read().await);
        }
    }

    async fn snapshot(&mut self, n: usize) -> Snapshot {
        let mut keys = HashSet::new();
        let mut tail = VecDeque::new();
        let Some(follower) = self.follower.as_mut() else {
            return Ok((Vec::new(), keys));
        };
        let end = follower.end_position().await.map_err(|e| e.to_string())?;
        loop {
            if self.cancelled.load(Ordering::Relaxed) {
                return Err("log reader cancelled".to_owned());
            }
            let (lines, eof) = follower
                .read_chunk(CHUNK_BYTES, end)
                .await
                .map_err(|e| e.to_string())?;
            for record in matching(lines, &self.corr) {
                keys.insert(key(&record));
                if n > 0 {
                    if tail.len() == n {
                        tail.pop_front();
                    }
                    tail.push_back(record);
                }
            }
            if eof {
                return Ok((tail.into_iter().collect(), keys));
            }
        }
    }

    async fn read(&mut self) -> Batch {
        let Some(follower) = self.follower.as_mut() else {
            return Ok((Vec::new(), true));
        };
        // Keep one finite disk cut across chunks, even while writers append.
        let end = match self.cut {
            Some(end) => end,
            None => follower.end_position().await.map_err(|e| e.to_string())?,
        };
        let (lines, eof) = follower
            .read_chunk(CHUNK_BYTES, end)
            .await
            .map_err(|e| e.to_string())?;
        self.cut = (!eof).then_some(end);
        Ok((matching(lines, &self.corr).collect(), eof))
    }
}

fn matching(lines: Vec<String>, corr: &CorrId) -> impl Iterator<Item = LogRecord> + '_ {
    lines
        .into_iter()
        .filter_map(|line| LogRecord::decode(&line).ok())
        .filter(|record| record.corr_id.matches_prefix(corr))
}

#[cfg(test)]
tokio::task_local! {
    static SCRIPTED: std::cell::RefCell<Option<(Reader, Vec<LogRecord>)>>;
}

#[cfg(test)]
pub(super) fn scripted_reader(
    tail: &[LogRecord],
) -> (Reader, mpsc::Receiver<oneshot::Sender<Batch>>) {
    let (requests, receiver) = mpsc::channel(1);
    let reader = Reader {
        requests,
        gremlin: None,
        cancelled: Arc::new(AtomicBool::new(false)),
        keys: tail.iter().map(key).collect(),
        _worker: tokio::spawn(std::future::pending()),
    };
    let (sender, replies) = mpsc::channel(1);
    let mut receiver = receiver;
    tokio::spawn(async move {
        while let Some((reply, _)) = receiver.recv().await {
            if sender.send(reply).await.is_err() {
                break;
            }
        }
    });
    (reader, replies)
}

/// Scope a deterministic disk reader to a single production replay task.
#[cfg(test)]
pub(super) async fn with_scripted<T>(
    tail: Vec<LogRecord>,
    reads: Vec<Batch>,
    work: impl std::future::Future<Output = T>,
) -> T {
    let (requests, mut receiver) =
        mpsc::channel::<(oneshot::Sender<Batch>, Option<StreamReader>)>(1);
    let keys = tail.iter().map(key).collect();
    let worker = tokio::spawn(async move {
        for batch in reads {
            let Some((reply, _)) = receiver.recv().await else {
                return;
            };
            let _ = reply.send(batch);
        }
    });
    let reader = Reader {
        requests,
        gremlin: None,
        cancelled: Arc::new(AtomicBool::new(false)),
        keys,
        _worker: worker,
    };
    SCRIPTED
        .scope(std::cell::RefCell::new(Some((reader, tail))), work)
        .await
}
