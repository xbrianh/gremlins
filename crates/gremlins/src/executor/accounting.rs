//! Durable request and reported-aggregate accounting attributed by run-scoped CorrIds.
//! Start before backend execution, then await `flush` after it returns (including errors).
use std::collections::{BTreeMap, HashMap};
use std::sync::{Arc, Mutex, OnceLock, Weak};

use serde::{Deserialize, Serialize};

use crate::events::{
    CorrId, DispatchEvent, EventKind, ModelCallUsage, Recv, Subscriber, UsageStats,
};

use super::state::{StateError, StateStore};

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum UsageRecordKind {
    #[default]
    Request,
    ReportedAggregate,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct UsageRecord {
    #[serde(default)]
    pub kind: UsageRecordKind,
    #[serde(with = "corr_serde")]
    pub corr_id: CorrId,
    pub stage_path: String,
    pub usage: ModelCallUsage,
}

impl ModelCallUsage {
    /// Build a stage's reported aggregate without inventing absent token counters.
    pub(crate) fn stage_aggregate(
        stage_run_id: &str,
        provider: &str,
        model: &str,
        agent: &str,
        completed: bool,
        usage: &UsageStats,
    ) -> Option<Self> {
        let reported = [
            usage.prompt_tokens,
            usage.completion_tokens,
            usage.cached_input_tokens,
            usage.cache_creation_input_tokens,
            usage.reasoning_tokens,
        ]
        .iter()
        .any(|tokens| tokens.is_some());
        if !reported && usage.turns == 0 {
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
            raw: serde_json::Value::Null,
            usage: usage.clone(),
        })
    }
}

impl EventKind {
    fn usage_record_parts(&self) -> Option<(UsageRecordKind, &ModelCallUsage)> {
        match self {
            Self::ModelCallUsage { usage } => Some((UsageRecordKind::Request, usage)),
            Self::ReportedAggregate { usage } => Some((UsageRecordKind::ReportedAggregate, usage)),
            _ => None,
        }
    }
}

mod corr_serde {
    use super::*;
    pub(super) fn serialize<S: serde::Serializer>(
        corr: &CorrId,
        serializer: S,
    ) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(&corr.to_string())
    }
    pub(super) fn deserialize<'de, D: serde::Deserializer<'de>>(
        deserializer: D,
    ) -> Result<CorrId, D::Error> {
        String::deserialize(deserializer)?
            .parse()
            .map_err(serde::de::Error::custom)
    }
}

/// Only reported tokens contribute; requests normalize turns, aggregates preserve them.
pub(crate) fn counters(record: &UsageRecord) -> Result<BTreeMap<String, u64>, StateError> {
    let mut counters = BTreeMap::new();
    if record.usage.reported {
        let value = serde_json::to_value(&record.usage.usage)?;
        counters.extend(
            value
                .as_object()
                .unwrap()
                .iter()
                .filter(|(key, _)| key.as_str() != "turns")
                .filter_map(|(k, v)| v.as_u64().map(|n| (k.clone(), n))),
        );
    }
    counters.insert(
        "turns".into(),
        match record.kind {
            UsageRecordKind::Request => {
                u64::from(record.usage.completed && record.usage.usage.turns > 0)
            }
            UsageRecordKind::ReportedAggregate => record.usage.usage.turns as u64,
        },
    );
    Ok(counters)
}

pub(crate) fn add(
    total: &mut BTreeMap<String, u64>,
    values: BTreeMap<String, u64>,
) -> Result<(), StateError> {
    for (key, value) in values {
        let entry = total.entry(key).or_default();
        *entry = entry
            .checked_add(value)
            .ok_or_else(|| StateError::Other("native usage counter overflow".into()))?;
    }
    Ok(())
}

#[derive(Default)]
struct StagePaths {
    state: Mutex<StagePathState>,
}

#[derive(Default)]
struct StagePathState {
    aggregates: HashMap<(String, String), String>,
    descendants: HashMap<String, String>,
}

impl StagePaths {
    fn register_aggregate(&self, source: &str, stage_run_id: &str, path: &str) {
        self.state.lock().unwrap().aggregates.insert(
            (source.to_owned(), stage_run_id.to_owned()),
            path.to_owned(),
        );
    }

    fn register_descendant(
        &self,
        child: &str,
        scope: &str,
        parent_prefix_lookup: impl FnOnce(&HashMap<String, String>) -> Option<String>,
    ) {
        let mut state = self.state.lock().unwrap();
        let Some(prefix) = parent_prefix_lookup(&state.descendants) else {
            return;
        };
        state.descendants.insert(
            child.to_owned(),
            super::stage_boundary::stage_key(&prefix, scope),
        );
    }

    #[cfg(test)]
    fn descendant_scope(&self, run: &str) -> Option<String> {
        self.state.lock().unwrap().descendants.get(run).cloned()
    }

    /// Validate invocation identity before resolving its accounting projection path.
    fn resolve(
        &self,
        collector_run: &str,
        corr: &CorrId,
        kind: UsageRecordKind,
    ) -> Result<String, StateError> {
        let stage = corr
            .stage()
            .ok_or_else(|| StateError::Other("usage missing s: (stage) segment".into()))?;
        let stage_run_id = corr
            .stage_run_id()
            .ok_or_else(|| StateError::Other("usage missing x: (stage_run_id) segment".into()))?;
        // A missing run becomes a scope error below rather than an unwrap panic.
        let source = corr.run().unwrap_or_default();
        if source == collector_run && kind == UsageRecordKind::Request {
            return Ok(stage.replace(gremlins_magic_bus::HIERARCHY_SEPARATOR, "/"));
        }
        let state = self.state.lock().unwrap();
        // Overrides change only aggregate projection, never invocation attribution.
        let path = (kind == UsageRecordKind::ReportedAggregate)
            .then(|| {
                state
                    .aggregates
                    .get(&(source.to_owned(), stage_run_id.to_owned()))
            })
            .flatten()
            .cloned()
            .unwrap_or_else(|| stage.replace(gremlins_magic_bus::HIERARCHY_SEPARATOR, "/"));
        if source == collector_run {
            return Ok(path);
        }
        let prefix = state.descendants.get(source).ok_or_else(|| {
            StateError::Other(format!(
                "missing accounting scope for descendant run {source}"
            ))
        })?;
        Ok(super::stage_boundary::stage_key(prefix, &path))
    }
}
type Registry = Mutex<HashMap<String, Weak<AccountingCollector>>>;
fn registry() -> &'static Registry {
    static REGISTRY: OnceLock<Registry> = OnceLock::new();
    REGISTRY.get_or_init(Default::default)
}

/// Both callbacks run under the registry lock: keep them brief and never re-enter
/// the registry or perform blocking work beyond the short path-state updates.
fn for_each_live_collector(filter: impl Fn(&str) -> bool, mut f: impl FnMut(&AccountingCollector)) {
    for (run, collector) in registry().lock().unwrap().iter() {
        if filter(run) {
            if let Some(collector) = collector.upgrade() {
                f(&collector);
            }
        }
    }
}

/// One lossless subscription per exact run. The task does not own this handle;
/// dropping the last handle unsubscribes. Keep it for the whole run if possible.
pub struct AccountingCollector {
    run_id: String,
    commands:
        tokio::sync::mpsc::UnboundedSender<tokio::sync::oneshot::Sender<Result<(), StateError>>>,
    _subscriber: Subscriber<EventKind>,
    paths: Arc<StagePaths>,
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
        let paths = Arc::new(StagePaths::default());
        let handle = Arc::new(Self {
            run_id: run_id.to_owned(),
            commands,
            _subscriber: subscriber,
            paths: paths.clone(),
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
                            capture_blocking(&run_id, &store, &paths, event, &mut failure).await;
                        }
                        recover(store.clone(), &mut failure).await;
                        let result = failure.as_ref().map_or(Ok(()), |e| Err(StateError::Shared(e.clone())));
                        let _ = reply.send(result);
                    }
                    event = receiver.recv() => {
                        match event {
                            Recv::Event(event) => capture_blocking(&run_id, &store, &paths, event, &mut failure).await,
                            _ => { failure.get_or_insert_with(|| Arc::new(StateError::Other("native accounting subscription closed or lagged".into()))); break; }
                        }
                    }
                }
            }
        });
        Ok(handle)
    }

    /// Register the executor's legacy projection path without changing event attribution.
    /// Capture still requires both s: and x: on the invocation CorrId.
    pub(crate) fn register_aggregate_stage_path(&self, stage_run_id: &str, path: String) {
        self.paths
            .register_aggregate(&self.run_id, stage_run_id, &path);
        // Ancestors project this source run using the same local override.
        for_each_live_collector(
            |run| run != self.run_id && CorrId::is_self_or_descendant(&self.run_id, run),
            |collector| {
                collector
                    .paths
                    .register_aggregate(&self.run_id, stage_run_id, &path)
            },
        );
    }

    /// Register structural scope before launch in every live ancestor collector.
    /// Re-launches repeat this registration using resume-stable executor scopes.
    pub(crate) fn register_child_run(parent: &str, child: &str, scope: &str) {
        for_each_live_collector(
            |run| CorrId::is_self_or_descendant(parent, run),
            |collector| {
                collector.paths.register_descendant(child, scope, |paths| {
                    if parent == collector.run_id {
                        Some(String::new())
                    } else {
                        paths.get(parent).cloned()
                    }
                });
            },
        );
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
    let result = tokio::task::spawn_blocking(move || store.native_accounting(None)).await;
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
    paths: &Arc<StagePaths>,
    event: DispatchEvent<EventKind>,
    failure: &mut Option<Arc<StateError>>,
) {
    if !matches!(
        event.kind(),
        EventKind::ModelCallUsage { .. } | EventKind::ReportedAggregate { .. }
    ) {
        return;
    }
    let run = run.to_owned();
    let store = store.clone();
    let paths = paths.clone();
    match tokio::task::spawn_blocking(move || {
        let mut failure = None;
        capture(&run, &*store, &paths, &event, &mut failure);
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
    paths: &StagePaths,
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
        let path = paths.resolve(run, event.corr_id(), kind)?;
        store.native_accounting(Some(&UsageRecord {
            kind,
            corr_id: event.corr_id().clone(),
            stage_path: path,
            usage: usage.clone(),
        }))
    })();
    match result {
        Ok(()) => crate::events::emit_usage_committed(&CorrId::new().with_run(run)),
        Err(error) => {
            failure.get_or_insert_with(|| Arc::new(error));
        }
    }
}

#[cfg(test)]
#[path = "accounting_tests.rs"]
mod tests;
