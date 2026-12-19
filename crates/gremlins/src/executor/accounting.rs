//! Durable request and reported-aggregate accounting attributed by run-scoped CorrIds.
//! Start before backend execution, then await `flush` after it returns (including errors).
use std::collections::HashMap;
use std::sync::{Arc, Mutex, OnceLock, Weak};

use crate::events::{
    CorrId, DispatchEvent, EventKind, ModelCallUsage, Recv, Subscriber, UsageStats,
};

use super::run_log::RunLog;
use super::state::contracts::{StateError, StateStore};
use super::state::usage_journal::NativeJournal;

use super::state::usage_projection::validate_identity;

mod ledger;
pub use ledger::UsageLedger;

pub use crate::usage_record::{UsageRecord, UsageRecordKind};

impl ModelCallUsage {
    /// Build a stage aggregate without inventing absent token counters.
    /// Failed runs journal an empty, unreported row to commit failure accounting.
    #[allow(dead_code)]
    pub(crate) fn stage_aggregate(
        stage_run_id: &str,
        provider: &str,
        model: &str,
        agent: &str,
        completed: bool,
        usage: &UsageStats,
        cost_usd: Option<f64>,
    ) -> Option<Self> {
        let empty = UsageStats::default();
        let (usage, cost_usd) = if completed {
            (usage, cost_usd)
        } else {
            (&empty, None)
        };
        let reported = [
            usage.prompt_tokens,
            usage.completion_tokens,
            usage.cached_input_tokens,
            usage.cache_creation_input_tokens,
            usage.reasoning_tokens,
        ]
        .iter()
        .any(|tokens| tokens.is_some());
        let cost_usd = cost_usd.filter(|cost| cost.is_finite() && *cost >= 0.0);
        if completed && !reported && usage.turns == 0 && cost_usd.is_none() {
            return None;
        }
        Some(Self {
            request_id: format!("{stage_run_id}:aggregate"),
            request_kind: "stage_aggregate".into(),
            provider: provider.into(),
            model: model.into(),
            agent_id: agent.into(),
            reported,
            completed,
            cost_usd,
            raw: serde_json::Value::Null,
            usage: usage.clone(),
        })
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
    commands:
        tokio::sync::mpsc::UnboundedSender<tokio::sync::oneshot::Sender<Result<(), StateError>>>,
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
            tokio::sync::oneshot::Sender<Result<(), StateError>>,
        >();
        let handle = Arc::new(Self {
            commands,
            _subscriber: subscriber,
        });
        registry.insert(run_id.to_owned(), Arc::downgrade(&handle));
        let run_id = run_id.to_owned();
        tokio::spawn(async move {
            let mut failure: Option<Arc<StateError>> = None;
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
                        let result = failure.as_ref().map_or(Ok(()), |e| Err(StateError::Shared(e.clone())));
                        let _ = reply.send(result);
                    }
                    event = receiver.recv() => {
                        match event {
                            Recv::Event(event) => {
                                let result = capture(&run_id, &store, &log, &event, &mut journal, &mut unresolved_append).await;
                                remember_failure(result, &mut journal, &mut failure);
                            }
                            _ => { failure.get_or_insert_with(|| Arc::new(StateError::Other("native accounting subscription closed or lagged".into()))); break; }
                        }
                    }
                }
            }
        });
        Ok(handle)
    }

    pub async fn flush(&self) -> Result<(), StateError> {
        let (tx, rx) = tokio::sync::oneshot::channel();
        self.commands
            .send(tx)
            .map_err(|_| StateError::Other("accounting collector stopped".into()))?;
        rx.await
            .map_err(|_| StateError::Other("accounting barrier lost".into()))?
    }
}

fn remember_failure(
    result: Result<(), StateError>,
    journal: &mut Option<NativeJournal>,
    failure: &mut Option<Arc<StateError>>,
) {
    if let Err(error) = result {
        *journal = None;
        failure.get_or_insert_with(|| Arc::new(error));
    }
}

async fn load_journal<'a>(
    store: &Arc<dyn StateStore + Send + Sync>,
    journal: &'a mut Option<NativeJournal>,
) -> Result<&'a mut NativeJournal, StateError> {
    if journal.is_none() {
        *journal = Some(NativeJournal::load(store.clone()).await?);
    }
    Ok(journal.as_mut().unwrap())
}

async fn checkpoint(
    store: &Arc<dyn StateStore + Send + Sync>,
    journal: &mut Option<NativeJournal>,
) -> Result<(), StateError> {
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
) -> Result<(), StateError> {
    if !event
        .corr_id()
        .run()
        .is_some_and(|source| CorrId::is_self_or_descendant(source, run))
    {
        return Ok(());
    }
    let Some((kind, usage)) = event.kind().usage_record_parts() else {
        return Ok(());
    };
    validate_identity(event.corr_id())?;
    let record = UsageRecord {
        kind,
        corr_id: event.corr_id().clone(),
        usage: usage.clone(),
    };
    let line = crate::log_record::encode_usage_line(event)
        .map_err(|error| StateError::Other(error.to_string()))?;
    let journal = load_journal(store, journal).await?;
    let accepted = journal
        .prepare(store.clone(), &record, line.as_bytes())
        .await?;
    if accepted {
        if let Err(error) = log.durable_append(line.into_bytes()).await {
            *unresolved_append = true;
            return Err(error);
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
#[path = "accounting_tests.rs"]
mod tests;
