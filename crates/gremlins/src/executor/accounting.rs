//! Durable request accounting attributed by run-scoped CorrIds.
//! Start before backend execution, then await `flush` after it returns (including errors).
use std::collections::HashMap;
use std::sync::{Arc, Mutex, OnceLock, Weak};

use crate::events::{CorrId, DispatchEvent, EventKind, Recv, Subscriber};

use self::journal::NativeJournal;
use self::projection::validate_identity;
use super::run_log::RunLog;
use super::state::contracts::{StateError, StateStore};

pub(super) mod journal;
mod ledger;
pub(super) mod projection;
pub use ledger::UsageLedger;

pub use crate::usage_record::UsageRecord;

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

type Registry = Mutex<HashMap<String, Weak<AccountingCollector>>>;
fn registry() -> &'static Registry {
    static REGISTRY: OnceLock<Registry> = OnceLock::new();
    REGISTRY.get_or_init(Default::default)
}

/// One lossless subscription per exact run. The task does not own this handle;
/// dropping the last handle unsubscribes. Keep it for the whole run if possible.
pub struct AccountingCollector {
    commands: tokio::sync::mpsc::UnboundedSender<
        tokio::sync::oneshot::Sender<Result<(), AccountingError>>,
    >,
    _subscriber: Subscriber<EventKind>,
}

impl AccountingCollector {
    pub(crate) fn start(
        run_id: &str,
        store: Arc<dyn StateStore + Send + Sync>,
        log: RunLog,
    ) -> Result<Arc<Self>, StateError> {
        let mut registry = registry().lock().unwrap();
        registry.retain(|_, collector| collector.strong_count() > 0);
        if let Some(existing) = registry.get(run_id).and_then(Weak::upgrade) {
            return Ok(existing);
        }
        let (subscriber, mut receiver) = crate::events::subscribe_run(run_id);
        let (commands, mut requests) = tokio::sync::mpsc::unbounded_channel::<
            tokio::sync::oneshot::Sender<Result<(), AccountingError>>,
        >();
        let handle = Arc::new(Self {
            commands,
            _subscriber: subscriber,
        });
        registry.insert(run_id.to_owned(), Arc::downgrade(&handle));
        let run_id = run_id.to_owned();
        tokio::spawn(async move {
            let mut failure: Option<Arc<AccountingError>> = None;
            let mut journal = None;
            // Readable failed bytes are not durable until a later append syncs the log.
            let mut unresolved_append = false;
            loop {
                tokio::select! {
                    request = requests.recv() => {
                        let Some(reply) = request else { break };
                        // Producers have returned before this barrier. Drain everything
                        // already queued, not just events selected before the command.
                        while let Ok(event) = receiver.try_recv() {
                            let result = capture(&run_id, &store, &log, &event, &mut journal, &mut unresolved_append).await;
                            remember_failure(result, &mut journal, &mut failure);
                        }
                        if !unresolved_append {
                            let result = checkpoint(&store, &mut journal).await;
                            remember_failure(result, &mut journal, &mut failure);
                        }
                        let result = failure.as_ref().map_or(Ok(()), |e| Err(AccountingError::Shared(e.clone())));
                        let _ = reply.send(result);
                    }
                    event = receiver.recv() => {
                        match event {
                            Recv::Event(event) => {
                                let result = capture(&run_id, &store, &log, &event, &mut journal, &mut unresolved_append).await;
                                remember_failure(result, &mut journal, &mut failure);
                            }
                            _ => { failure.get_or_insert_with(|| Arc::new(AccountingError::Other("native accounting subscription closed or lagged".into()))); break; }
                        }
                    }
                }
            }
        });
        Ok(handle)
    }

    pub async fn flush(&self) -> Result<(), AccountingError> {
        let (tx, rx) = tokio::sync::oneshot::channel();
        self.commands
            .send(tx)
            .map_err(|_| AccountingError::Other("accounting collector stopped".into()))?;
        rx.await
            .map_err(|_| AccountingError::Other("accounting barrier lost".into()))?
    }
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
    event: &DispatchEvent<EventKind>,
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
    let Some(usage) = event.kind().model_call_usage() else {
        return Ok(());
    };
    validate_identity(event.corr_id())?;
    let record = UsageRecord {
        corr_id: event.corr_id().clone(),
        usage: usage.clone(),
    };
    let line = crate::log_record::encode_usage_line(event)
        .map_err(|error| AccountingError::Other(error.to_string()))?;
    let journal = load_journal(store, journal).await?;
    let accepted = journal
        .prepare(store.clone(), &record, line.as_bytes())
        .await?;
    if accepted {
        if let Err(error) = log.durable_append(line.into_bytes()).await {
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
pub(super) mod event_fixture;

#[cfg(test)]
#[path = "accounting_tests.rs"]
mod tests;
