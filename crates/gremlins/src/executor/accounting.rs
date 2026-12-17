//! Durable request and reported-aggregate accounting attributed by run-scoped CorrIds.
//! Start before backend execution, then await `flush` after it returns (including errors).
use std::collections::HashMap;
use std::sync::{Arc, Mutex, OnceLock, Weak};

use crate::events::{
    CorrId, DispatchEvent, EventKind, ModelCallUsage, Recv, Subscriber, UsageStats,
};

use super::state::contracts::{StateError, StateStore};

use super::state::usage_projection::validate_identity;

mod ledger;
pub use ledger::UsageLedger;

pub use crate::usage_record::{UsageRecord, UsageRecordKind};

impl ModelCallUsage {
    /// Build a stage aggregate without inventing absent token counters.
    /// Failed runs journal an empty, unreported row to commit failure accounting.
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
    pub fn start(
        run_id: &str,
        store: Arc<dyn StateStore + Send + Sync>,
    ) -> Result<Arc<Self>, StateError> {
        let mut registry = registry().lock().unwrap();
        registry.retain(|_, collector| collector.strong_count() > 0);
        if let Some(existing) = registry.get(run_id).and_then(Weak::upgrade) {
            return Ok(existing);
        }
        store.validate_native_accounting()?;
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
            recover(store.clone(), &mut failure).await;
            loop {
                tokio::select! {
                    request = requests.recv() => {
                        let Some(reply) = request else { break };
                        // Producers have returned before this barrier. Drain everything
                        // already queued, not just events selected before the command.
                        while let Ok(event) = receiver.try_recv() {
                            capture_blocking(&run_id, &store, event, &mut failure).await;
                        }
                        recover(store.clone(), &mut failure).await;
                        let result = failure.as_ref().map_or(Ok(()), |e| Err(StateError::Shared(e.clone())));
                        let _ = reply.send(result);
                    }
                    event = receiver.recv() => {
                        match event {
                            Recv::Event(event) => capture_blocking(&run_id, &store, event, &mut failure).await,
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

async fn recover(store: Arc<dyn StateStore + Send + Sync>, failure: &mut Option<Arc<StateError>>) {
    let result = tokio::task::spawn_blocking(move || store.recover_native_accounting()).await;
    match result {
        Ok(Ok(())) => {}
        Ok(Err(error)) => {
            failure.get_or_insert_with(|| Arc::new(error));
        }
        Err(error) => {
            failure.get_or_insert_with(|| Arc::new(StateError::Other(error.to_string())));
        }
    }
}

async fn capture_blocking(
    run: &str,
    store: &Arc<dyn StateStore + Send + Sync>,
    event: DispatchEvent<EventKind>,
    failure: &mut Option<Arc<StateError>>,
) {
    if !event.kind().is_usage() {
        return;
    }
    let run = run.to_owned();
    let store = store.clone();
    match tokio::task::spawn_blocking(move || {
        let mut failure = None;
        capture(&run, &*store, &event, &mut failure);
        failure
    })
    .await
    {
        Ok(Some(error)) => {
            failure.get_or_insert(error);
        }
        Err(error) => {
            failure.get_or_insert_with(|| Arc::new(StateError::Other(error.to_string())));
        }
        Ok(None) => {}
    }
}

fn capture(
    run: &str,
    store: &dyn StateStore,
    event: &DispatchEvent<EventKind>,
    failure: &mut Option<Arc<StateError>>,
) {
    if !event
        .corr_id()
        .run()
        .is_some_and(|source| CorrId::is_self_or_descendant(source, run))
    {
        return;
    }
    let Some((kind, usage)) = event.kind().usage_record_parts() else {
        return;
    };
    let result = (|| {
        validate_identity(event.corr_id())?;
        let record = UsageRecord {
            kind,
            corr_id: event.corr_id().clone(),
            usage: usage.clone(),
        };
        let line = crate::log_record::encode_usage_line(event)
            .map_err(|error| StateError::Other(error.to_string()))?;
        store.native_accounting_event(&record, line.as_bytes())
    })();
    match result {
        Ok(usage) => crate::events::emit_usage_committed(&CorrId::new().with_run(run), usage),
        Err(error) => {
            failure.get_or_insert_with(|| Arc::new(error));
        }
    }
}

#[cfg(test)]
#[path = "accounting_tests.rs"]
mod tests;
