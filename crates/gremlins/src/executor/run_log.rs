//! Single owner of the run log stream, shared by display and accounting.

use std::sync::{Arc, Mutex};

use tokio::sync::{mpsc, oneshot, watch};

use super::state::contracts::{AppendSlot, StateError, StateStore, StreamWriter};
use crate::events::{EventKind, ReceiverHalf, Recv, Subscriber};

type Outcome = Result<(), Arc<StateError>>;
type Subscription = (Subscriber<EventKind>, ReceiverHalf<EventKind>);

enum Command {
    Append(Vec<u8>, oneshot::Sender<Outcome>),
    Close,
}

#[derive(Clone)]
pub(crate) struct RunLog {
    inner: Arc<Inner>,
}

struct Inner {
    sender: Mutex<Option<mpsc::UnboundedSender<Command>>>,
    done: watch::Receiver<Option<Outcome>>,
}

impl RunLog {
    pub(crate) fn start(
        store: Arc<dyn StateStore>,
        run_id: String,
        subscription: Option<Subscription>,
    ) -> Self {
        let (sender, receiver) = mpsc::unbounded_channel();
        let (done, completed) = watch::channel(None);
        tokio::spawn(async move {
            let result = serve(store, run_id, subscription, receiver)
                .await
                .map_err(Arc::new);
            done.send_replace(Some(result));
        });
        Self {
            inner: Arc::new(Inner {
                sender: Mutex::new(Some(sender)),
                done: completed,
            }),
        }
    }

    pub(crate) async fn durable_append(&self, bytes: Vec<u8>) -> Result<(), StateError> {
        let (reply, response) = oneshot::channel();
        {
            let guard = self.inner.sender.lock().unwrap();
            let sender = guard
                .as_ref()
                .ok_or_else(|| StateError::Other("run log is closed".into()))?;
            sender
                .send(Command::Append(bytes, reply))
                .map_err(|_| StateError::Other("run log worker stopped".into()))?;
        }
        response
            .await
            .map_err(|_| StateError::Other("run log worker stopped".into()))?
            .map_err(StateError::Shared)
    }

    pub(crate) async fn close(&self) -> Result<(), StateError> {
        if let Some(sender) = self.inner.sender.lock().unwrap().take() {
            let _ = sender.send(Command::Close);
        }
        let mut done = self.inner.done.clone();
        loop {
            if let Some(result) = done.borrow().clone() {
                return result.map_err(StateError::Shared);
            }
            done.changed()
                .await
                .map_err(|_| StateError::Other("run log worker stopped".into()))?;
        }
    }
}

async fn open(store: &Arc<dyn StateStore>) -> Result<(Box<dyn StreamWriter>, bool), StateError> {
    let writer = AppendSlot::SLOT_0.append(store.as_ref()).await?;
    let store = store.clone();
    let tail = tokio::task::spawn_blocking(move || {
        let len = AppendSlot::SLOT_0.read(store.as_ref(), 0..0)?.len;
        AppendSlot::SLOT_0.read(store.as_ref(), len.saturating_sub(1)..len)
    })
    .await
    .map_err(|e| StateError::Other(e.to_string()))??;
    Ok((writer, !tail.bytes.is_empty() && tail.bytes != b"\n"))
}

struct DisplayBatch {
    bytes: Vec<u8>,
    start: Option<u64>,
}

async fn visible_len(store: &Arc<dyn StateStore>) -> Result<u64, StateError> {
    let store = store.clone();
    tokio::task::spawn_blocking(move || {
        AppendSlot::SLOT_0.read(store.as_ref(), 0..0).map(|c| c.len)
    })
    .await
    .map_err(|e| StateError::Other(e.to_string()))?
}

async fn write_display(
    store: &Arc<dyn StateStore>,
    writer: &mut Option<Box<dyn StreamWriter>>,
    batch: &mut DisplayBatch,
) -> Result<(), StateError> {
    let offset = if let Some(start) = batch.start {
        // A failed write may have published any prefix, even before returning an error.
        // Reopen without sealing: these bytes belong to the batch we still own.
        *writer = Some(AppendSlot::SLOT_0.append(store.as_ref()).await?);
        visible_len(store).await?.saturating_sub(start) as usize
    } else {
        if writer.is_none() {
            let (opened, torn) = open(store).await?;
            *writer = Some(opened);
            if torn {
                writer.as_mut().unwrap().write(b"!\n").await?;
                writer.as_mut().unwrap().flush().await?;
            }
        }
        batch.start = Some(visible_len(store).await?);
        0
    };
    let writer = writer.as_mut().unwrap();
    writer
        .write(&batch.bytes[offset.min(batch.bytes.len())..])
        .await?;
    writer.flush().await
}

async fn serve(
    store: Arc<dyn StateStore>,
    run_id: String,
    subscription: Option<Subscription>,
    mut commands: mpsc::UnboundedReceiver<Command>,
) -> Result<(), StateError> {
    let mut writer = None;
    let (mut subscriber, mut events) = match subscription {
        Some((sub, rx)) => (Some(sub), Some(rx)),
        None => (None, None),
    };
    let mut logged_failure = false;
    let mut closing = false;
    let mut kept: Option<DisplayBatch> = None;
    let mut retry_at = tokio::time::Instant::now();
    loop {
        let mut queued = Vec::new();
        let mut display = Vec::new();
        tokio::select! {
            biased;
            command = commands.recv() => match command {
                Some(command) => queued.push(command),
                None => closing = true,
            },
            _ = tokio::time::sleep_until(retry_at), if kept.is_some() => {},
            event = async { events.as_mut().unwrap().recv().await }, if events.is_some() && kept.is_none() => {
                match event {
                    Recv::Event(event) => display.push(event),
                    Recv::Closed => events = None,
                    Recv::Lagged(_) => {},
                }
            }
        }
        for _ in 0..commands.len() {
            if let Ok(command) = commands.try_recv() {
                queued.push(command);
            }
        }
        closing |= commands.is_closed() || queued.iter().any(|c| matches!(c, Command::Close));
        if closing {
            drop(subscriber.take());
        }
        let mut attempted_kept_on_close = closing && kept.is_some();
        let mut result = Ok(());
        if let Some(batch) = kept.as_mut() {
            result = write_display(&store, &mut writer, batch)
                .await
                .map_err(Arc::new);
            if result.is_ok() {
                kept = None;
            }
        }
        // While a batch is retained, later display events stay in the lossless subscription.
        if kept.is_none() {
            if let Some(receiver) = events.as_mut() {
                let pending = match receiver {
                    ReceiverHalf::Lossless(rx) => rx.len(),
                    ReceiverHalf::Backpressured(rx) => rx.len(),
                    ReceiverHalf::LagTolerant(rx) => rx.len(),
                };
                let mut remaining = pending;
                while closing || remaining > 0 {
                    match receiver.try_recv() {
                        Ok(event) => {
                            display.push(event);
                            remaining = remaining.saturating_sub(1);
                        }
                        Err(gremlins_magic_bus::TryRecvError::Lagged(_)) => continue,
                        Err(_) => break,
                    }
                }
            }
        }
        // Durable appends never become part of a retained display batch.
        let mut bytes = Vec::new();
        let mut replies = Vec::new();
        for command in queued {
            if let Command::Append(line, reply) = command {
                bytes.extend(line);
                replies.push(reply);
            }
        }
        if result.is_ok() && !bytes.is_empty() {
            result = write_durable(&store, &mut writer, &bytes)
                .await
                .map_err(Arc::new);
        }
        for reply in replies {
            let _ = reply.send(result.clone());
        }
        if let Err(error) = &result {
            drop(writer.take());
            if !logged_failure {
                log::warn!("run log {run_id}: {error}");
                logged_failure = true;
            }
        }
        let mut bytes = Vec::new();
        for event in display {
            if event.kind().is_usage()
                || matches!(event.kind(), EventKind::ToolOutputChunk { text, .. } if text.is_empty())
            {
                continue;
            }
            if let Some(record) = crate::log_record::LogRecord::for_run(&event, &run_id) {
                match record.encode_line() {
                    Ok(line) => bytes.extend(line.as_bytes()),
                    Err(error) => log::warn!("run log {run_id}: {error}"),
                }
            }
        }
        if !bytes.is_empty() {
            let batch = kept.insert(DisplayBatch { bytes, start: None });
            attempted_kept_on_close = false;
            result = write_display(&store, &mut writer, batch)
                .await
                .map_err(Arc::new);
            if result.is_ok() {
                kept = None;
            }
        }
        if let Err(error) = &result {
            drop(writer.take());
            if !logged_failure {
                log::warn!("run log {run_id}: {error}");
            }
            logged_failure = true;
        } else {
            logged_failure = false;
        }
        retry_at = tokio::time::Instant::now() + std::time::Duration::from_millis(100);
        if closing && commands.is_empty() {
            if let Some(mut batch) = kept {
                let final_result = if attempted_kept_on_close {
                    result.map_err(StateError::Shared)
                } else {
                    write_display(&store, &mut writer, &mut batch).await
                };
                if let Err(error) = final_result {
                    log::warn!("run log {run_id}: closing with unwritten display records: {error}");
                    drop(writer.take());
                }
            }
            break;
        }
    }
    if let Some(writer) = writer {
        writer.close().await?;
    }
    Ok(())
}

async fn write_durable(
    store: &Arc<dyn StateStore>,
    writer: &mut Option<Box<dyn StreamWriter>>,
    bytes: &[u8],
) -> Result<(), StateError> {
    let mut seal = false;
    if writer.is_none() {
        let (opened, torn) = open(store).await?;
        *writer = Some(opened);
        seal = torn;
    }
    let writer = writer.as_mut().unwrap();
    if seal {
        // A newline alone would commit a previously unterminated usage record.
        writer.write(b"!\n").await?;
    }
    writer.write(bytes).await?;
    writer.sync().await
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::events::{Bus, CorrId, DispatchEvent, SubscriberRegistration};
    use crate::executor::accounting::journal::NativeJournal;
    use crate::executor::state::contracts::AppendSlot;
    use crate::executor::state::FileSystemStateStore;
    use crate::log_record::{encode_usage_line, LogRecord};

    fn usage(request: usize, tokens: u64) -> DispatchEvent<EventKind> {
        DispatchEvent::new(
            CorrId::new()
                .with_run("batch")
                .with_stage("agent")
                .with_stage_run_id("execution"),
            EventKind::ModelCallUsage {
                usage: serde_json::from_value(serde_json::json!({
                    "request_id": format!("request-{request}"), "provider": "test",
                    "model": "test", "agent_id": "agent", "request_kind": "",
                    "reported": true, "completed": true, "raw": {},
                    "usage": {"prompt_tokens": tokens, "turns": 1}
                }))
                .unwrap(),
            },
        )
    }

    #[tokio::test]
    async fn partial_display_write_retries_without_losing_or_repeating_records() {
        use crate::executor::state::memory_store::MemoryStore;

        let store = Arc::new(MemoryStore::default());
        let bus = Bus::new();
        let subscription = bus
            .subscribe(SubscriberRegistration::lossless(
                CorrId::new().with_run("batch"),
            ))
            .unwrap();
        let log = RunLog::start(store.clone(), "batch".into(), Some(subscription));
        store.fail_stream_write_after(23);
        let kinds = vec![
            EventKind::info("first"),
            EventKind::info("second"),
            EventKind::Done {
                text: "finished".into(),
                summary: "done".into(),
            },
        ];
        for kind in &kinds {
            bus.emit(DispatchEvent::new(
                CorrId::new().with_run("batch"),
                kind.clone(),
            ));
        }
        tokio::time::timeout(std::time::Duration::from_secs(5), async {
            loop {
                if AppendSlot::SLOT_0
                    .read(store.as_ref(), 0..u64::MAX)
                    .is_ok_and(|chunk| chunk.bytes.len() == 23)
                {
                    break;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        assert!(log
            .durable_append(b"outage-append\n".to_vec())
            .await
            .is_err());
        store.resume_stream_writes();
        let bytes = tokio::time::timeout(std::time::Duration::from_secs(5), async {
            loop {
                let bytes = AppendSlot::SLOT_0
                    .read(store.as_ref(), 0..u64::MAX)
                    .unwrap()
                    .bytes;
                if bytes.iter().filter(|byte| **byte == b'\n').count() == kinds.len() {
                    break bytes;
                }
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();
        log.close().await.unwrap();
        let records: Vec<LogRecord> = bytes
            .split(|byte| *byte == b'\n')
            .filter(|line| !line.is_empty())
            .map(|line| serde_json::from_slice(line).unwrap())
            .collect();
        assert_eq!(records.len(), kinds.len());
        for (record, expected) in records.iter().zip(kinds) {
            assert_eq!(
                serde_json::to_value(&record.event).unwrap(),
                serde_json::to_value(expected).unwrap()
            );
        }
        assert_eq!(
            AppendSlot::SLOT_0
                .read(store.as_ref(), 0..u64::MAX)
                .unwrap()
                .bytes,
            bytes
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn bus_events_and_concurrent_durable_lines_are_readable_and_complete_once() {
        let dir = tempfile::tempdir().unwrap();
        let store = Arc::new(FileSystemStateStore::from_path(dir.path().to_path_buf()));
        let bus = Arc::new(Bus::new());
        let subscription = bus
            .subscribe(SubscriberRegistration::lossless(
                CorrId::new().with_run("batch"),
            ))
            .unwrap();
        let log = RunLog::start(store.clone(), "batch".into(), Some(subscription));
        let producer = {
            let bus = bus.clone();
            tokio::spawn(async move {
                for n in 0..1000 {
                    bus.emit(DispatchEvent::new(
                        CorrId::new().with_run("batch"),
                        EventKind::info(format!("display-{n}")),
                    ));
                    if n % 10 == 0 {
                        tokio::task::yield_now().await;
                    }
                }
            })
        };
        let mut tasks = Vec::new();
        for n in 0..16 {
            let log = log.clone();
            let store = store.clone();
            let bus = bus.clone();
            tasks.push(tokio::spawn(async move {
                let event = usage(n, 7);
                let line = encode_usage_line(&event).unwrap().into_bytes();
                log.durable_append(line.clone()).await.unwrap();
                let bytes = AppendSlot::SLOT_0
                    .read(store.as_ref(), 0..u64::MAX)
                    .unwrap()
                    .bytes;
                assert_eq!(
                    bytes
                        .windows(line.len())
                        .filter(|window| *window == line)
                        .count(),
                    1
                );
                bus.emit(event); // Usage display delivery must not persist a duplicate.
            }));
        }
        producer.await.unwrap();
        for task in tasks {
            task.await.unwrap();
        }
        let other = log.clone();
        let (a, b) = tokio::join!(log.close(), other.close());
        a.unwrap();
        b.unwrap();
        assert!(log.durable_append(b"late\n".to_vec()).await.is_err());
        let bytes = AppendSlot::SLOT_0
            .read(store.as_ref(), 0..u64::MAX)
            .unwrap()
            .bytes;
        assert_eq!(bytes.last(), Some(&b'\n'));
        let records: Vec<LogRecord> = bytes
            .split(|b| *b == b'\n')
            .filter(|line| !line.is_empty())
            .map(|line| serde_json::from_slice(line).unwrap())
            .collect();
        assert_eq!(records.len(), 1016);
        let mut displays: Vec<_> = records
            .iter()
            .filter_map(|record| match &record.event {
                EventKind::LogLine { line, .. } => Some(line.clone()),
                _ => None,
            })
            .collect();
        displays.sort();
        let mut expected: Vec<_> = (0..1000).map(|n| format!("display-{n}")).collect();
        expected.sort();
        assert_eq!(displays, expected);
        let journal = NativeJournal::load(store.clone()).await.unwrap();
        assert_eq!(journal.revision(), 16);
        let ledger = crate::executor::accounting::UsageLedger::new(journal.into_records());
        assert_eq!(
            ledger.totals(&[crate::events::CorrId::new()]).prompt_tokens,
            Some(112)
        );
        AppendSlot::SLOT_0
            .append(store.as_ref())
            .await
            .unwrap()
            .close()
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn lazy_worker_drains_and_finishes_when_last_handle_drops_with_active_bus() {
        let dir = tempfile::tempdir().unwrap();
        let store = Arc::new(FileSystemStateStore::from_path(dir.path().to_path_buf()));
        let bus = Bus::new();
        let subscription = bus
            .subscribe(SubscriberRegistration::lossless(
                CorrId::new().with_run("batch"),
            ))
            .unwrap();
        let log = RunLog::start(store.clone(), "batch".into(), Some(subscription));
        assert!(!crate::executor::state::accounting_fixture::log_exists(
            dir.path()
        ));
        let seed = encode_usage_line(&usage(0, 7)).unwrap().into_bytes();
        log.durable_append(seed.clone()).await.unwrap();
        let event =
            DispatchEvent::new(CorrId::new().with_run("batch"), EventKind::info("accepted"));
        let mut expected_event = LogRecord::decode(&LogRecord::encode(&event).unwrap()).unwrap();
        expected_event.seq = 1; // The first event emitted on this bus.
        let event_line = format!("{}\n", serde_json::to_string(&expected_event).unwrap());
        bus.emit(event);
        drop(log);
        let writer = tokio::time::timeout(std::time::Duration::from_secs(5), async {
            loop {
                match AppendSlot::SLOT_0.append(store.as_ref()).await {
                    Ok(writer) => break writer,
                    Err(StateError::Io(error))
                        if error.kind() == std::io::ErrorKind::WouldBlock =>
                    {
                        tokio::task::yield_now().await;
                    }
                    Err(error) => panic!("unexpected writer error: {error}"),
                }
            }
        })
        .await
        .expect("run log worker did not release its writer");
        writer.close().await.unwrap();
        let bytes = AppendSlot::SLOT_0
            .read(store.as_ref(), 0..u64::MAX)
            .unwrap()
            .bytes;
        assert_eq!(bytes, [seed.as_slice(), event_line.as_bytes()].concat());
        drop(bus);
    }

    #[tokio::test]
    async fn complete_unterminated_usage_tail_is_sealed_and_only_new_usage_is_counted() {
        let dir = tempfile::tempdir().unwrap();
        let store = Arc::new(FileSystemStateStore::from_path(dir.path().to_path_buf()));
        let mut tail = encode_usage_line(&usage(0, 999)).unwrap().into_bytes();
        assert_eq!(tail.pop(), Some(b'\n'));
        let mut seed = AppendSlot::SLOT_0.append(store.as_ref()).await.unwrap();
        seed.write(&tail).await.unwrap();
        seed.close().await.unwrap();
        assert_eq!(
            NativeJournal::load(store.clone()).await.unwrap().revision(),
            0
        );
        let log = RunLog::start(store.clone(), "batch".into(), None);
        let line = encode_usage_line(&usage(1, 7)).unwrap().into_bytes();
        log.durable_append(line.clone()).await.unwrap();
        log.close().await.unwrap();
        let bytes = AppendSlot::SLOT_0
            .read(store.as_ref(), 0..u64::MAX)
            .unwrap()
            .bytes;
        assert_eq!(bytes, [tail, b"!\n".to_vec(), line].concat());
        let journal = NativeJournal::load(store).await.unwrap();
        assert_eq!(journal.revision(), 1);
        let records = journal.into_records();
        assert_eq!(records[0].usage.request_id, "request-1");
        let ledger = crate::executor::accounting::UsageLedger::new(records);
        assert_eq!(
            ledger.totals(&[crate::events::CorrId::new()]).prompt_tokens,
            Some(7)
        );
    }
}
