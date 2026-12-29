//! Durable request accounting attributed by run-scoped CorrIds.
//! Start before backend execution, then await `flush` after it returns (including errors).
use std::sync::{Arc, Mutex};

use futures::FutureExt;

use crate::events::{CorrId, DispatchEvent, EventKind, Recv, Subscriber};

use self::journal::NativeJournal;
use super::run_log::RunLog;
use super::state::contracts::{StateError, StateStore};

pub(super) mod journal;
#[cfg(any(test, feature = "store-test-support"))]
pub(in crate::executor) use journal::USAGE_CHECKPOINT;
pub(in crate::executor) use journal::USAGE_ROWS;
mod ledger;
pub(super) mod projection;
pub use ledger::UsageLedger;

pub use crate::usage_record::UsageRecord;

type AccountingEvent = DispatchEvent<EventKind>;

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
    ) -> Arc<Self> {
        let (subscriber, mut receiver) = crate::events::subscribe_run(run_id);
        let (commands, mut requests) = tokio::sync::mpsc::unbounded_channel();
        let run_id = run_id.to_owned();
        let task = tokio::spawn(async move {
            let mut failure: Option<Arc<AccountingError>> = None;
            let mut journal = None;
            let mut subscribed = true;
            // Readable failed bytes are not durable until a later append syncs the log.
            let mut unresolved_append = false;
            loop {
                tokio::select! {
                    request = requests.recv() => {
                        let Some(Command::Flush(reply)) = request else { break };
                        // Producers have returned before this barrier. Drain everything
                        // already queued, not just events selected before the command.
                        // A cooperative yield is not proof that the queue is empty.
                        while subscribed {
                            match tokio::task::unconstrained(receiver.recv()).now_or_never() {
                                Some(Recv::Event(event)) => {
                                    let result = capture(&run_id, &store, &log, &event, &mut journal, &mut unresolved_append).await;
                                    remember_failure(result, &mut journal, &mut failure);
                                }
                                None => break,
                                Some(_) => subscription_failed(&mut subscribed, &mut failure),
                            }
                        }
                        if subscribed && !unresolved_append {
                            let result = checkpoint(&store, &mut journal).await;
                            remember_failure(result, &mut journal, &mut failure);
                        }
                        let result = failure.as_ref().map_or(Ok(()), |e| Err(AccountingError::Shared(e.clone())));
                        let _ = reply.send(result);
                    }
                    event = receiver.recv(), if subscribed => {
                        match event {
                            Recv::Event(event) => {
                                let result = capture(&run_id, &store, &log, &event, &mut journal, &mut unresolved_append).await;
                                remember_failure(result, &mut journal, &mut failure);
                            }
                            _ => subscription_failed(&mut subscribed, &mut failure),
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

fn subscription_failed(subscribed: &mut bool, failure: &mut Option<Arc<AccountingError>>) {
    *subscribed = false;
    failure.get_or_insert_with(|| {
        Arc::new(AccountingError::Other(
            "native accounting subscription closed or lagged".into(),
        ))
    });
}

fn remember_failure(
    result: Result<(), AccountingError>,
    journal: &mut Option<NativeJournal>,
    failure: &mut Option<Arc<AccountingError>>,
) {
    if let Err(error) = result {
        *journal = None;
        failure.get_or_insert_with(|| Arc::new(error));
    }
}

async fn load_journal<'a>(
    store: &Arc<dyn StateStore + Send + Sync>,
    journal: &'a mut Option<NativeJournal>,
) -> Result<&'a mut NativeJournal, AccountingError> {
    if journal.is_none() {
        *journal = Some(NativeJournal::load(store.clone()).await?);
    }
    Ok(journal.as_mut().unwrap())
}

async fn checkpoint(
    store: &Arc<dyn StateStore + Send + Sync>,
    journal: &mut Option<NativeJournal>,
) -> Result<(), AccountingError> {
    load_journal(store, journal)
        .await?
        .project(store.clone(), true, None)
        .await?;
    Ok(())
}

async fn capture(
    run: &str,
    store: &Arc<dyn StateStore + Send + Sync>,
    log: &RunLog,
    event: &AccountingEvent,
    journal: &mut Option<NativeJournal>,
    unresolved_append: &mut bool,
) -> Result<(), AccountingError> {
    if !event
        .corr_id()
        .run()
        .is_some_and(|source| CorrId::is_self_or_descendant(source, run))
    {
        return Ok(());
    }
    if event.kind().model_call_usage().is_none() {
        return Ok(());
    }
    let journal = load_journal(store, journal).await?;
    let (record, line) = journal.prepare(store.clone(), event).await?;
    let accepted = line.is_some();
    if let Some(line) = line {
        if let Err(error) = log.durable_append(line).await {
            *unresolved_append = true;
            return Err(error.into());
        }
        *unresolved_append = false;
    } else if *unresolved_append {
        return Ok(());
    }
    let usage = journal
        .project(
            store.clone(),
            false,
            accepted.then_some(record.usage.request_id.as_str()),
        )
        .await?;
    crate::events::emit_usage_committed(&CorrId::new().with_run(run), usage);
    Ok(())
}

#[cfg(test)]
#[tokio::test]
async fn subscription_failure_survives_barriers() {
    let run = uuid::Uuid::new_v4().to_string();
    let store = Arc::new(crate::executor::state::temporary_store());
    let log = RunLog::start(store.clone(), run.clone(), None);
    let collector = AccountingCollector::start(&run, store, log.clone());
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
