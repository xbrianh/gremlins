//! Durable request accounting attributed by run-scoped CorrIds.
//! Start before backend execution, then await `flush` after it returns (including errors).
use std::collections::VecDeque;
use std::sync::{Arc, Mutex};

use futures::FutureExt;

use crate::events::{CorrId, DispatchEvent, EventKind, Recv, Subscriber};

use super::run_log::RunLog;
use gremlins_state::contracts::{StateError, StateStore};

pub(super) mod journal;
#[cfg(any(test, feature = "store-test-support"))]
pub(in crate::executor) use journal::USAGE_CHECKPOINT;
pub(in crate::executor) use journal::USAGE_ROWS;
mod ledger;
pub(super) mod projection;
pub use ledger::UsageLedger;

pub use crate::usage_record::UsageRecord;

use self::journal::NativeJournal;

type Summary =
    fn(&serde_json::Map<String, serde_json::Value>) -> serde_json::Map<String, serde_json::Value>;

type AccountingEvent = DispatchEvent<EventKind>;
type Store = Arc<dyn StateStore + Send + Sync>;

enum Pending {
    Prepare(Box<AccountingEvent>),
    Append { line: Vec<u8>, request: String },
}

struct Accounting {
    run: String,
    store: Store,
    summary: Summary,
    log: RunLog,
    journal: Option<NativeJournal>,
    kept: VecDeque<Pending>,
    notifications: usize,
    failure: Option<Arc<AccountingError>>,
}

impl Accounting {
    fn new(run: String, store: Store, log: RunLog, summary: Summary) -> Self {
        Self {
            run,
            store,
            summary,
            log,
            journal: None,
            kept: VecDeque::new(),
            notifications: 0,
            failure: None,
        }
    }

    fn fail(
        &mut self,
        error: AccountingError,
        pending: Option<Pending>,
    ) -> Result<(), AccountingError> {
        self.journal = None;
        if matches!(error, AccountingError::Storage(_)) {
            if let Some(pending) = pending {
                self.kept.push_front(pending);
            }
            Err(error)
        } else {
            self.failure.get_or_insert_with(|| Arc::new(error));
            Ok(())
        }
    }

    fn result(&self, result: Result<(), AccountingError>) -> Result<(), AccountingError> {
        self.failure
            .as_ref()
            .map_or(result, |error| Err(AccountingError::Shared(error.clone())))
    }

    async fn receive(&mut self, event: AccountingEvent) -> Result<(), AccountingError> {
        if event.kind().model_call_usage().is_none()
            || !event
                .corr_id()
                .run()
                .is_some_and(|source| CorrId::is_self_or_descendant(source, &self.run))
        {
            return Ok(());
        }
        let pending = Pending::Prepare(Box::new(event));
        if !self.kept.is_empty() {
            self.kept.push_back(pending);
            return Ok(());
        }
        self.capture(pending).await
    }

    async fn retry(&mut self) -> Result<(), AccountingError> {
        while let Some(pending) = self.kept.pop_front() {
            self.capture(pending).await?;
        }
        Ok(())
    }

    async fn journal(&mut self) -> Result<&mut NativeJournal, AccountingError> {
        if self.journal.is_none() {
            self.journal = Some(NativeJournal::load(self.store.clone()).await?);
        }
        Ok(self.journal.as_mut().unwrap())
    }

    async fn checkpoint(&mut self) -> Result<(), AccountingError> {
        self.project(true, None).await
    }

    async fn project(
        &mut self,
        checkpoint: bool,
        request: Option<&str>,
    ) -> Result<(), AccountingError> {
        let store = self.store.clone();
        let summary = self.summary;
        let result = self.journal().await;
        let result = match result {
            Ok(journal) => {
                journal
                    .project_with_outcome(store, checkpoint, request, summary)
                    .await
            }
            Err(error) => return self.fail(error, None),
        };
        match result {
            Ok(usage) => {
                for _ in 0..std::mem::take(&mut self.notifications) {
                    crate::events::emit_usage_committed(&CorrId::new().with_run(&self.run), usage);
                }
                Ok(())
            }
            Err(journal::ProjectionError::Fold(error)) => self.fail(error, None),
            Err(journal::ProjectionError::Publish(error)) => {
                if matches!(error, AccountingError::Storage(_)) {
                    Err(error)
                } else {
                    self.failure.get_or_insert_with(|| Arc::new(error));
                    Ok(())
                }
            }
        }
    }

    async fn capture(&mut self, mut pending: Pending) -> Result<(), AccountingError> {
        match self.advance(&mut pending).await {
            Ok(request) => {
                self.notifications += 1;
                // Derived writes must never hold up the durable append queue.
                let _ = self.project(false, request.as_deref()).await;
                Ok(())
            }
            Err(error) => self.fail(error, Some(pending)),
        }
    }

    async fn advance(&mut self, pending: &mut Pending) -> Result<Option<String>, AccountingError> {
        let store = self.store.clone();
        loop {
            match &mut *pending {
                Pending::Prepare(event) => {
                    let (record, line) =
                        self.journal().await?.prepare(store.clone(), event).await?;
                    let Some(line) = line else { return Ok(None) };
                    *pending = Pending::Append {
                        line,
                        request: record.usage.request_id,
                    };
                }
                Pending::Append { line, request } => {
                    // Retry the exact prepared bytes even after an uncertain append.
                    self.log.durable_append(line.clone()).await?;
                    return Ok(Some(std::mem::take(request)));
                }
            }
        }
    }
}

/// Native usage validation, codec, and retained storage failures.
#[derive(Debug, thiserror::Error)]
pub enum AccountingError {
    #[error("conflicting duplicate native usage request: {request_id}")]
    RequestConflict { request_id: String },
    #[error(transparent)]
    Storage(#[from] StateError),
    #[error(transparent)]
    Shared(Arc<AccountingError>),
    #[error("json error: {0}")]
    Json(#[from] serde_json::Error),
    #[error("{0}")]
    Other(String),
}

impl AccountingError {
    pub(super) fn accounting_conflict_request_id(&self) -> Option<&str> {
        match self {
            Self::RequestConflict { request_id } => Some(request_id),
            Self::Shared(error) => error.accounting_conflict_request_id(),
            _ => None,
        }
    }
}

enum Command {
    Flush(tokio::sync::oneshot::Sender<Result<(), AccountingError>>),
    Close,
}

/// A run-owned lossless subscription and its joined accounting task.
pub struct AccountingCollector {
    commands: tokio::sync::mpsc::UnboundedSender<Command>,
    subscriber: Mutex<Option<Subscriber<EventKind>>>,
    task: tokio::sync::Mutex<Option<tokio::task::JoinHandle<()>>>,
}

impl AccountingCollector {
    pub(crate) fn start(
        run_id: &str,
        store: Arc<dyn StateStore + Send + Sync>,
        log: RunLog,
        summary: Summary,
    ) -> Arc<Self> {
        let (subscriber, mut receiver) = crate::events::subscribe_run(run_id);
        let (commands, mut requests) = tokio::sync::mpsc::unbounded_channel();
        let run_id = run_id.to_owned();
        let task = tokio::spawn(async move {
            let mut accounting = Accounting::new(run_id, store, log, summary);
            let mut subscribed = true;
            loop {
                tokio::select! {
                    request = requests.recv() => {
                        let Some(Command::Flush(reply)) = request else { break };
                        let _ = accounting.retry().await;
                        // Producers have returned before this barrier. Drain everything
                        // already queued, not just events selected before the command.
                        // A cooperative yield is not proof that the queue is empty.
                        while subscribed {
                            match tokio::task::unconstrained(receiver.recv()).now_or_never() {
                                Some(Recv::Event(event)) => {
                                    let _ = accounting.receive(event).await;
                                }
                                None => break,
                                Some(_) => subscription_failed(&mut subscribed, &mut accounting),
                            }
                        }
                        let mut result = accounting.retry().await;
                        if result.is_ok() {
                            result = accounting.checkpoint().await;
                        }
                        let result = accounting.result(result);
                        let _ = reply.send(result);
                    }
                    event = receiver.recv(), if subscribed => {
                        match event {
                            Recv::Event(event) => {
                                let _ = accounting.receive(event).await;
                            }
                            _ => subscription_failed(&mut subscribed, &mut accounting),
                        }
                    }
                }
            }
        });
        Arc::new(Self {
            commands,
            subscriber: Mutex::new(Some(subscriber)),
            task: tokio::sync::Mutex::new(Some(task)),
        })
    }

    pub(crate) async fn close(&self) {
        let mut task = self.task.lock().await;
        let _ = self.commands.send(Command::Close);
        self.subscriber.lock().unwrap().take();
        if let Some(handle) = task.as_mut() {
            if let Err(error) = handle.await {
                log::error!("accounting collector task failed: {error}");
            }
        }
        task.take();
    }

    pub async fn flush(&self) -> Result<(), AccountingError> {
        let (tx, rx) = tokio::sync::oneshot::channel();
        self.commands
            .send(Command::Flush(tx))
            .map_err(|_| AccountingError::Other("accounting collector stopped".into()))?;
        rx.await
            .map_err(|_| AccountingError::Other("accounting barrier lost".into()))?
    }
}

fn subscription_failed(subscribed: &mut bool, accounting: &mut Accounting) {
    *subscribed = false;
    let _ = accounting.fail(
        AccountingError::Other("native accounting subscription closed or lagged".into()),
        None,
    );
}

#[cfg(test)]
#[tokio::test]
async fn subscription_failure_survives_barriers() {
    let run = uuid::Uuid::new_v4().to_string();
    let store = Arc::new(gremlins_state::temporary_store());
    let log = RunLog::start(store.clone(), run.clone(), None);
    let collector =
        AccountingCollector::start(&run, store, log.clone(), |_| serde_json::Map::new());
    collector.subscriber.lock().unwrap().take();
    let AccountingError::Shared(first) = collector.flush().await.unwrap_err() else {
        panic!("subscription failure must retain its shared cause");
    };
    assert!(first.to_string().contains("subscription closed or lagged"));
    let AccountingError::Shared(second) = collector.flush().await.unwrap_err() else {
        panic!("later barriers must retain the shared failure");
    };
    assert!(Arc::ptr_eq(&first, &second));
    collector.close().await;
    log.close().await.unwrap();
}

#[cfg(test)]
pub(super) mod event_fixture;

#[cfg(test)]
#[path = "accounting_tests.rs"]
mod tests;
