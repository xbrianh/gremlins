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
    aggregate_stage_paths: Arc<Mutex<HashMap<String, String>>>,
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
        let aggregate_stage_paths = Arc::new(Mutex::new(HashMap::new()));
        let handle = Arc::new(Self {
            commands,
            _subscriber: subscriber,
            aggregate_stage_paths: aggregate_stage_paths.clone(),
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
                            capture_blocking(&run_id, &store, &aggregate_stage_paths, event, &mut failure).await;
                        }
                        recover(store.clone(), &mut failure).await;
                        let result = failure.as_ref().map_or(Ok(()), |e| Err(StateError::Shared(e.clone())));
                        let _ = reply.send(result);
                    }
                    event = receiver.recv() => {
                        match event {
                            Recv::Event(event) => capture_blocking(&run_id, &store, &aggregate_stage_paths, event, &mut failure).await,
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
        self.aggregate_stage_paths
            .lock()
            .unwrap()
            .insert(stage_run_id.to_owned(), path);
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
    aggregate_stage_paths: &Arc<Mutex<HashMap<String, String>>>,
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
    let aggregate_stage_paths = aggregate_stage_paths.clone();
    match tokio::task::spawn_blocking(move || {
        let mut failure = None;
        capture(&run, &*store, &aggregate_stage_paths, &event, &mut failure);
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

/// Validate invocation identity before resolving its accounting projection path.
fn accounting_stage_path(
    corr: &CorrId,
    kind: UsageRecordKind,
    aggregate_stage_paths: &Mutex<HashMap<String, String>>,
) -> Result<String, StateError> {
    let stage = corr
        .stage()
        .ok_or_else(|| StateError::Other("usage missing s: (stage) segment".into()))?;
    let stage_run_id = corr
        .stage_run_id()
        .ok_or_else(|| StateError::Other("usage missing x: (stage_run_id) segment".into()))?;
    // Aggregate backends retain the executor's legacy projection path, which can
    // differ from the invocation CorrId's stage hierarchy. Registration changes
    // only that projection, never attribution or the required s:/x: identity.
    // Request records always derive their path from the validated CorrId.
    let path = if kind == UsageRecordKind::ReportedAggregate {
        aggregate_stage_paths
            .lock()
            .unwrap()
            .get(stage_run_id)
            .cloned()
    } else {
        None
    };
    Ok(path.unwrap_or_else(|| stage.replace(gremlins_magic_bus::HIERARCHY_SEPARATOR, "/")))
}

fn capture(
    run: &str,
    store: &dyn StateStore,
    aggregate_stage_paths: &Mutex<HashMap<String, String>>,
    event: &DispatchEvent<EventKind>,
    failure: &mut Option<Arc<StateError>>,
) {
    if event.corr_id().run() != Some(run) {
        return;
    }
    let Some((kind, usage)) = event.kind().usage_record_parts() else {
        return;
    };
    let result = (|| {
        let path = accounting_stage_path(event.corr_id(), kind, aggregate_stage_paths)?;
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
mod tests {
    use super::super::state::FileSystemStateStore;
    use super::*;
    use crate::events::emit_corr_event;
    use serde_json::{json, Value};
    use std::path::Path;

    fn seed(initial: Value) -> (tempfile::TempDir, FileSystemStateStore) {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join("state.json"), initial.to_string()).unwrap();
        let store = FileSystemStateStore::from_path(dir.path().to_path_buf());
        (dir, store)
    }

    fn read_json(dir: &Path, name: &str) -> Value {
        serde_json::from_slice(&std::fs::read(dir.join(name)).unwrap()).unwrap()
    }

    fn totals(dir: &Path) -> Value {
        read_json(dir, "state.json")["token_usage"].clone()
    }

    fn checkpoint_records(dir: &Path) -> usize {
        read_json(dir, "native_accounting.json")["records"]
            .as_array()
            .unwrap()
            .len()
    }

    fn rows(dir: &Path) -> Vec<Value> {
        std::fs::read_to_string(dir.join("token_usage.jsonl"))
            .unwrap()
            .lines()
            .map(|line| serde_json::from_str(line).unwrap())
            .collect()
    }

    fn record(run: &str, execution: &str, request: &str, tokens: u64) -> UsageRecord {
        UsageRecord {
            kind: UsageRecordKind::Request,
            corr_id: CorrId::new()
                .with_run(run)
                .with_stage("pipeline.agent")
                .with_stage_run_id(execution)
                .with_turn(1),
            stage_path: "pipeline/agent".into(),
            usage: serde_json::from_value(json!({
                "request_id": request, "provider": "test", "model": "test",
                "agent_id": "agent", "request_kind": "", "reported": true,
                "completed": true, "raw": {},
                "usage": {"prompt_tokens": tokens, "turns": 1}
            }))
            .unwrap(),
        }
    }

    fn aggregate_usage(value: Value, completed: bool) -> Option<ModelCallUsage> {
        let usage: UsageStats = serde_json::from_value(value).unwrap();
        ModelCallUsage::stage_aggregate(
            "execution",
            "provider",
            "model",
            "agent",
            completed,
            &usage,
        )
    }

    #[test]
    fn stage_aggregate_omits_empty_usage() {
        for completed in [false, true] {
            assert!(aggregate_usage(json!({"turns": 0}), completed).is_none());
        }
    }

    #[test]
    fn stage_aggregate_preserves_turns_without_reporting_tokens() {
        for completed in [false, true] {
            let aggregate = aggregate_usage(json!({"turns": 7}), completed).unwrap();
            assert!(!aggregate.reported);
            assert_eq!(aggregate.completed, completed);
            assert_eq!(
                serde_json::to_value(&aggregate.usage).unwrap(),
                json!({"turns": 7})
            );
            let mut record = record("aggregate-turns", "execution", "unused", 0);
            record.kind = UsageRecordKind::ReportedAggregate;
            record.usage = aggregate;
            assert_eq!(
                counters(&record).unwrap(),
                BTreeMap::from([("turns".into(), 7)])
            );
        }
    }

    #[test]
    fn stage_aggregate_reports_each_present_token_including_zero() {
        for field in [
            "prompt_tokens",
            "completion_tokens",
            "cached_input_tokens",
            "cache_creation_input_tokens",
            "reasoning_tokens",
        ] {
            for tokens in [0, 19] {
                let mut usage = json!({"turns": 0});
                usage[field] = json!(tokens);
                let aggregate = aggregate_usage(usage.clone(), false).unwrap();
                assert!(aggregate.reported, "{field}={tokens}");
                assert_eq!(serde_json::to_value(aggregate.usage).unwrap(), usage);
            }
        }
    }

    #[test]
    fn stage_aggregate_preserves_metadata_completion_and_usage() {
        let usage: UsageStats = serde_json::from_value(json!({
            "prompt_tokens": 11,
            "completion_tokens": 12,
            "cached_input_tokens": 0,
            "cache_creation_input_tokens": 14,
            "reasoning_tokens": 15,
            "turns": 6
        }))
        .unwrap();
        for completed in [false, true] {
            let aggregate = ModelCallUsage::stage_aggregate(
                "stage-run",
                "backend",
                "model-name",
                "agent-name",
                completed,
                &usage,
            )
            .unwrap();
            assert_eq!(aggregate.request_id, "stage-run:aggregate");
            assert_eq!(aggregate.request_kind, "stage_aggregate");
            assert_eq!(aggregate.provider, "backend");
            assert_eq!(aggregate.model, "model-name");
            assert_eq!(aggregate.agent_id, "agent-name");
            assert_eq!(aggregate.completed, completed);
            assert!(aggregate.reported);
            assert!(aggregate.raw.is_null());
            assert_eq!(
                serde_json::to_value(aggregate.usage).unwrap(),
                serde_json::to_value(&usage).unwrap()
            );
        }
    }

    #[test]
    fn accounting_path_override_only_applies_to_valid_aggregate_identity() {
        let paths = Mutex::new(HashMap::from([("execution".into(), "legacy/path".into())]));
        let corr = CorrId::new()
            .with_run("path-test")
            .with_stage("pipeline.agent")
            .with_stage_run_id("execution");
        assert_eq!(
            accounting_stage_path(&corr, UsageRecordKind::ReportedAggregate, &paths).unwrap(),
            "legacy/path"
        );
        assert_eq!(
            accounting_stage_path(&corr, UsageRecordKind::Request, &paths).unwrap(),
            "pipeline/agent"
        );
        for kind in [UsageRecordKind::Request, UsageRecordKind::ReportedAggregate] {
            assert!(accounting_stage_path(
                &CorrId::new().with_stage_run_id("execution"),
                kind,
                &paths,
            )
            .is_err());
            assert!(accounting_stage_path(
                &CorrId::new().with_stage("pipeline.agent"),
                kind,
                &paths,
            )
            .is_err());
        }
        let unregistered = CorrId::new()
            .with_stage("pipeline.agent")
            .with_stage_run_id("other-execution");
        assert_eq!(
            accounting_stage_path(&unregistered, UsageRecordKind::ReportedAggregate, &paths)
                .unwrap(),
            "pipeline/agent"
        );
    }

    #[test]
    fn legacy_record_defaults_to_request_and_aggregate_preserves_turns() {
        let request = record("legacy-kind", "execution", "request", 7);
        let mut value = serde_json::to_value(&request).unwrap();
        value.as_object_mut().unwrap().remove("kind");
        let mut restored: UsageRecord = serde_json::from_value(value).unwrap();
        assert_eq!(restored.kind, UsageRecordKind::Request);
        restored.usage.usage.turns = 12;
        assert_eq!(counters(&restored).unwrap()["turns"], 1);
        restored.kind = UsageRecordKind::ReportedAggregate;
        assert_eq!(counters(&restored).unwrap()["turns"], 12);
        assert_eq!(counters(&restored).unwrap()["prompt_tokens"], 7);
        let restored: UsageRecord =
            serde_json::from_value(serde_json::to_value(restored).unwrap()).unwrap();
        assert_eq!(restored.kind, UsageRecordKind::ReportedAggregate);
    }

    #[tokio::test]
    async fn aggregate_duplicate_conflict_and_projection_ordering() {
        let run = "aggregate-dedup-order";
        let (dir, store) = seed(json!({"cmd": "keep"}));
        let collector = AccountingCollector::start(run, Arc::new(store)).unwrap();
        let (_subscriber, mut receiver) = crate::events::subscribe_run(run);
        let mut aggregate = record(run, "e1", "e1:aggregate", 17);
        aggregate.corr_id = CorrId::new()
            .with_run(run)
            .with_stage("outer.cmd")
            .with_stage_run_id("e1");
        aggregate.usage.usage.turns = 2;
        for _ in 0..2 {
            emit_corr_event(
                &aggregate.corr_id,
                EventKind::ReportedAggregate {
                    usage: aggregate.usage.clone(),
                },
            );
            let source = match receiver.recv().await {
                Recv::Event(event) => event,
                other => panic!("{other:?}"),
            };
            let committed =
                tokio::time::timeout(std::time::Duration::from_secs(5), receiver.recv())
                    .await
                    .unwrap();
            let Recv::Event(committed) = committed else {
                panic!("missing commit")
            };
            assert!(matches!(committed.kind(), EventKind::UsageCommitted {}));
            assert!(committed.seq() > source.seq());
            assert_eq!(totals(dir.path()), json!({"prompt_tokens": 17, "turns": 2}));
            let projected = rows(dir.path());
            assert_eq!(projected.len(), 1);
            assert_eq!(projected[0]["turns"], 2);
            assert_eq!(projected[0]["prompt_tokens"], 17);
            assert_eq!(projected[0]["run_id"], run);
            assert_eq!(projected[0]["stage_run_id"], "e1");
            assert_eq!(projected[0]["stage"], "outer.cmd");
        }
        collector.flush().await.unwrap();
        assert!(receiver.try_recv().is_err());
        assert_eq!(checkpoint_records(dir.path()), 1);
        assert_eq!(
            read_json(dir.path(), "native_accounting.json")["records"][0]["kind"],
            "reported_aggregate"
        );
        aggregate.usage.usage.prompt_tokens = Some(18);
        emit_corr_event(
            &aggregate.corr_id,
            EventKind::ReportedAggregate {
                usage: aggregate.usage,
            },
        );
        for _ in 0..2 {
            assert!(collector
                .flush()
                .await
                .unwrap_err()
                .to_string()
                .contains("conflicting duplicate"));
        }
        while let Ok(event) = receiver.try_recv() {
            assert!(!matches!(event.kind(), EventKind::UsageCommitted {}));
        }
        assert_eq!(totals(dir.path()), json!({"prompt_tokens": 17, "turns": 2}));
        assert_eq!(read_json(dir.path(), "state.json")["cmd"], "keep");
    }

    #[test]
    fn record_kind_conflicts_do_not_charge_again() {
        let (dir, store) = seed(json!({}));
        let first = record("kind-conflict", "execution", "shared-id", 5);
        store.native_accounting(Some(&first)).unwrap();
        let mut aggregate = first.clone();
        aggregate.kind = UsageRecordKind::ReportedAggregate;
        assert!(store
            .native_accounting(Some(&aggregate))
            .unwrap_err()
            .to_string()
            .contains("conflicting duplicate"));
        assert_eq!(totals(dir.path()), json!({"prompt_tokens": 5, "turns": 1}));
    }

    #[tokio::test]
    async fn aggregate_missing_execution_fails_without_commit() {
        let run = "aggregate-missing-execution";
        let (dir, store) = seed(json!({}));
        let collector = AccountingCollector::start(run, Arc::new(store)).unwrap();
        let (_subscriber, mut receiver) = crate::events::subscribe_run(run);
        emit_corr_event(
            &CorrId::new().with_run(run).with_stage("agent"),
            EventKind::ReportedAggregate {
                usage: record(run, "execution", "aggregate", 7).usage,
            },
        );
        for _ in 0..2 {
            assert!(collector
                .flush()
                .await
                .unwrap_err()
                .to_string()
                .contains("x:"));
        }
        assert!(totals(dir.path()).is_null());
        assert!(!dir.path().join("native_accounting.jsonl").exists());
        while let Ok(event) = receiver.try_recv() {
            assert!(!matches!(event.kind(), EventKind::UsageCommitted {}));
        }
    }

    #[derive(Debug)]
    struct LegacyStore;

    macro_rules! unused_store_methods {
        ($(fn $name:ident(&self $(, $arg:ident: $ty:ty)*) $(-> $result:ty)?;)*) => {
            $(fn $name(&self $(, $arg: $ty)*) $(-> $result)? {
                $(let _ = $arg;)*
                panic!("legacy recovery must not call {}", stringify!($name));
            })*
        };
    }

    #[async_trait::async_trait]
    impl StateStore for LegacyStore {
        unused_store_methods! {
            fn state_tree(&self) -> serde_json::Map<String, Value>;
            fn write_state(&self, data: &serde_json::Map<String, Value>) -> Result<(), super::super::state::StateError>;
            fn open(&self, name: &str, mode: super::super::state::BlobMode) -> Result<Box<dyn super::super::state::StateBlob>, super::super::state::StateError>;
            fn exists(&self, name: &str) -> bool;
            fn clear_stage_error(&self, attempt: &str);
            fn read_str(&self, field: &str) -> String;
            fn read_field(&self, field: &str) -> Option<Value>;
            fn get_field(&self, field: &str) -> Option<Value>;
            fn stage_error(&self) -> Option<serde_json::Map<String, Value>>;
            fn patch(&self, delete: &[String], fields: &serde_json::Map<String, Value>);
            fn patch_map_entry(&self, key: &str, entry_id: &str, value: Option<Value>);
            fn record_stage_error(&self, class: &str, detail: &str);
            fn accumulate_token_usage(&self, usage: &HashMap<String, i64>);
            fn write_terminal_state(&self, exit_code: i32);
            fn add_subprocess_cost(&self, amount: f64);
            fn as_any(&self) -> Option<&dyn std::any::Any>;
        }

        async fn data_uri(&self, _: &str) -> Result<String, super::super::state::MissingArtifact> {
            unreachable!()
        }
        async fn content(
            &self,
            _: &str,
            _: Option<&str>,
        ) -> Result<String, Box<dyn std::error::Error>> {
            unreachable!()
        }
        async fn is_registered(&self, _: &str) -> bool {
            unreachable!()
        }
        async fn path_for_uri(
            &self,
            _: &crate::artifacts::uri::Uri,
        ) -> Result<String, Box<dyn std::error::Error>> {
            unreachable!()
        }
        async fn commit(&self, _: &str, _: &str) -> Result<(), Box<dyn std::error::Error>> {
            unreachable!()
        }
        async fn write_into_registry(
            &self,
            _: &crate::artifacts::uri::Uri,
            _: &str,
        ) -> Result<String, Box<dyn std::error::Error>> {
            unreachable!()
        }
        async fn keys(&self) -> Vec<String> {
            unreachable!()
        }
        async fn fork(
            &self,
            _: &str,
        ) -> Result<Box<dyn StateStore + Send + Sync>, Box<dyn std::error::Error>> {
            unreachable!()
        }
    }

    #[tokio::test]
    async fn collector_is_shared_by_exact_run_until_last_owner_drops() {
        let (_dir, store) = seed(json!({}));
        let store = Arc::new(store);
        let run = "accounting-owned.child";
        let first = AccountingCollector::start(run, store.clone()).unwrap();
        let second = AccountingCollector::start(run, store.clone()).unwrap();
        assert!(Arc::ptr_eq(&first, &second));
        let weak = Arc::downgrade(&first);
        let commands = first.commands.clone();
        drop(first);
        second.flush().await.unwrap();
        assert!(weak.upgrade().is_some());
        drop(second);
        assert!(weak.upgrade().is_none());
        // The task must not retain the subscription owner. Dropping the last
        // owner closes the subscription even while a command sender survives.
        tokio::time::timeout(std::time::Duration::from_secs(2), commands.closed())
            .await
            .unwrap();
        let replacement = AccountingCollector::start(run, store).unwrap();
        replacement.flush().await.unwrap();
    }

    #[tokio::test]
    async fn default_store_recovery_is_noop_but_native_writes_are_unsupported() {
        let store = Arc::new(LegacyStore);
        store.native_accounting(None).unwrap();
        assert!(store.validate_native_accounting().is_err());
        assert!(store
            .native_accounting(Some(&record("legacy", "execution", "request", 3)))
            .is_err());
        let mut failure = None;
        recover(store, &mut failure).await;
        assert!(failure.is_none());
    }

    #[tokio::test]
    async fn recovery_without_native_journal_preserves_legacy_files() {
        let initial = json!({"cmd": "legacy", "token_usage": {"prompt_tokens": 7}});
        let (dir, store) = seed(initial.clone());
        let legacy = "{\"stage\":\"cmd\",\"prompt_tokens\":7}\n";
        std::fs::write(dir.path().join("token_usage.jsonl"), legacy).unwrap();
        let collector = AccountingCollector::start("no-native-journal", Arc::new(store)).unwrap();
        collector.flush().await.unwrap();
        assert_eq!(read_json(dir.path(), "state.json"), initial);
        assert_eq!(
            std::fs::read_to_string(dir.path().join("token_usage.jsonl")).unwrap(),
            legacy
        );
        assert!(!dir.path().join("native_accounting.json").exists());
        assert!(!dir.path().join("native_accounting.jsonl").exists());
    }

    #[tokio::test]
    async fn first_aggregate_commit_preserves_legacy_baseline_across_projection_loss() {
        let run = "aggregate-legacy-recovery";
        let (dir, store) = seed(json!({
            "cmd": "keep",
            "token_usage": {"prompt_tokens": 40, "turns": 3}
        }));
        let legacy_row = json!({"stage": "legacy.cmd", "prompt_tokens": 40, "turns": 3});
        std::fs::write(
            dir.path().join("token_usage.jsonl"),
            format!("{legacy_row}\n"),
        )
        .unwrap();
        assert!(!dir.path().join("native_accounting.json").exists());
        assert!(!dir.path().join("native_accounting.jsonl").exists());

        let collector = AccountingCollector::start(run, Arc::new(store)).unwrap();
        let mut aggregate = record(run, "execution", "execution:aggregate", 17);
        aggregate.usage.usage.turns = 2;
        emit_corr_event(
            &aggregate.corr_id,
            EventKind::ReportedAggregate {
                usage: aggregate.usage,
            },
        );
        collector.flush().await.unwrap();
        drop(collector);

        let expected_totals = json!({"prompt_tokens": 57, "turns": 5});
        let expected_rows = vec![
            legacy_row,
            json!({
                "stage": "pipeline.agent", "run_id": run,
                "stage_run_id": "execution", "prompt_tokens": 17, "turns": 2
            }),
        ];
        assert_eq!(totals(dir.path()), expected_totals);
        assert_eq!(rows(dir.path()), expected_rows);
        assert_eq!(checkpoint_records(dir.path()), 1);
        assert_eq!(
            read_json(dir.path(), "native_accounting.json")["records"][0]["kind"],
            "reported_aggregate"
        );

        for _ in 0..2 {
            let mut state = read_json(dir.path(), "state.json");
            state.as_object_mut().unwrap().remove("token_usage");
            std::fs::write(dir.path().join("state.json"), state.to_string()).unwrap();
            std::fs::remove_file(dir.path().join("token_usage.jsonl")).unwrap();

            let reopened = FileSystemStateStore::from_path(dir.path().to_path_buf());
            for _ in 0..2 {
                reopened.native_accounting(None).unwrap();
                assert_eq!(totals(dir.path()), expected_totals);
                assert_eq!(rows(dir.path()), expected_rows);
                assert_eq!(checkpoint_records(dir.path()), 1);
                assert_eq!(read_json(dir.path(), "state.json")["cmd"], "keep");
            }
        }
    }

    #[tokio::test]
    async fn scoped_stage_append_is_preserved_by_native_recovery() {
        use super::super::state::BlobMode;
        use std::io::{Read, Write};
        let (_dir, store) = seed(json!({}));
        let checkout = store.checkout_registry(&[]).await.unwrap();
        let scoped = checkout.store;
        scoped
            .open("state.json", BlobMode::Write)
            .unwrap()
            .write_all(b"{}")
            .unwrap();
        scoped
            .native_accounting(Some(&record("scoped", "execution", "first", 3)))
            .unwrap();
        let command = HashMap::from([("prompt_tokens".into(), 6)]);
        scoped.accumulate_token_usage(&command);
        scoped
            .append_stage_usage("{\"stage\":\"cmd\",\"prompt_tokens\":6}")
            .unwrap();
        scoped
            .native_accounting(Some(&record("scoped", "execution", "next", 2)))
            .unwrap();
        scoped.native_accounting(None).unwrap();
        assert_eq!(
            scoped.read_field("token_usage"),
            Some(json!({"prompt_tokens": 11, "turns": 2}))
        );
        let mut projected = String::new();
        scoped
            .open("token_usage.jsonl", BlobMode::Read)
            .unwrap()
            .read_to_string(&mut projected)
            .unwrap();
        let projected: Vec<Value> = projected
            .lines()
            .map(|line| serde_json::from_str(line).unwrap())
            .collect();
        assert_eq!(projected.len(), 2);
        assert!(projected
            .iter()
            .any(|row| row["stage"] == "cmd" && row["prompt_tokens"] == 6));
        assert!(projected
            .iter()
            .any(|row| row["stage_run_id"] == "execution" && row["prompt_tokens"] == 5));
    }

    fn wal_line(entry: &UsageRecord) -> Vec<u8> {
        let mut bytes = serde_json::to_vec(entry).unwrap();
        bytes.push(b'\n');
        bytes
    }

    #[test]
    fn recovery_replays_complete_wal_ahead_of_both_projections() {
        for partial_tail in [false, true] {
            let (dir, store) = seed(json!({"token_usage": {"prompt_tokens": 40}, "cmd": "keep"}));
            let legacy = "{\"stage\":\"cmd\",\"prompt_tokens\":40}\n";
            std::fs::write(dir.path().join("token_usage.jsonl"), legacy).unwrap();
            std::fs::write(
                dir.path().join("native_accounting.json"),
                json!({
                    "baseline": {"prompt_tokens": 40}, "legacy_rows": legacy, "records": []
                })
                .to_string(),
            )
            .unwrap();
            let pending = record("wal-recovery", "execution", "pending", 9);
            let complete = wal_line(&pending);
            let mut interrupted = complete.clone();
            if partial_tail {
                interrupted.extend_from_slice(b"{\"usage\":");
            }
            std::fs::write(dir.path().join("native_accounting.jsonl"), interrupted).unwrap();
            store.native_accounting(None).unwrap();
            assert_eq!(totals(dir.path()), json!({"prompt_tokens": 49, "turns": 1}));
            assert_eq!(read_json(dir.path(), "state.json")["cmd"], "keep");
            assert_eq!(
                std::fs::read(dir.path().join("native_accounting.jsonl")).unwrap(),
                complete
            );
            assert_eq!(rows(dir.path()).len(), 2);
            assert_eq!(rows(dir.path())[1]["prompt_tokens"], 9);
            store.native_accounting(Some(&pending)).unwrap();
            store
                .native_accounting(Some(&record("wal-recovery", "execution", "next", 3)))
                .unwrap();
            store.native_accounting(None).unwrap();
            assert_eq!(totals(dir.path()), json!({"prompt_tokens": 52, "turns": 2}));
            assert_eq!(rows(dir.path()).len(), 2);
            assert_eq!(checkpoint_records(dir.path()), 2);
        }
    }

    #[test]
    fn recovery_discards_entire_partial_wal_tail_before_next_append() {
        let (dir, store) = seed(json!({}));
        std::fs::write(
            dir.path().join("native_accounting.json"),
            json!({
                "baseline": {}, "legacy_rows": "", "records": []
            })
            .to_string(),
        )
        .unwrap();
        let pending = record("partial", "execution", "pending", 9);
        let mut partial = wal_line(&pending);
        partial.pop();
        std::fs::write(dir.path().join("native_accounting.jsonl"), partial).unwrap();
        store.native_accounting(None).unwrap();
        assert_eq!(
            std::fs::metadata(dir.path().join("native_accounting.jsonl"))
                .unwrap()
                .len(),
            0
        );
        assert_eq!(totals(dir.path()), json!({}));
        store.native_accounting(Some(&pending)).unwrap();
        assert_eq!(
            std::fs::read(dir.path().join("native_accounting.jsonl")).unwrap(),
            wal_line(&pending)
        );
        assert_eq!(rows(dir.path())[0]["prompt_tokens"], 9);
    }

    #[test]
    fn malformed_complete_wal_line_does_not_rewrite_projections() {
        let (dir, store) = seed(json!({"cmd": "keep"}));
        store
            .native_accounting(Some(&record("malformed", "execution", "first", 3)))
            .unwrap();
        let files = ["state.json", "native_accounting.json", "token_usage.jsonl"];
        let before = files.map(|name| std::fs::read(dir.path().join(name)).unwrap());
        let mut wal = std::fs::read(dir.path().join("native_accounting.jsonl")).unwrap();
        wal.extend_from_slice(b"not-json\n");
        std::fs::write(dir.path().join("native_accounting.jsonl"), &wal).unwrap();
        assert!(store.native_accounting(None).is_err());
        for (name, bytes) in files.iter().zip(before) {
            assert_eq!(std::fs::read(dir.path().join(name)).unwrap(), bytes);
        }
        assert_eq!(
            std::fs::read(dir.path().join("native_accounting.jsonl")).unwrap(),
            wal
        );
    }

    #[test]
    fn corruption_invalidates_warm_cache() {
        for (case, run, file, check_length) in [
            (
                "same_length_corrupt_wal_edit_invalidates_warm_cache",
                "warm-wal",
                "native_accounting.jsonl",
                true,
            ),
            (
                "corrupt_checkpoint_invalidates_warm_cache",
                "warm-checkpoint",
                "native_accounting.json",
                false,
            ),
        ] {
            let (dir, store) = seed(json!({}));
            store
                .native_accounting(Some(&record(run, "execution", "first", 3)))
                .unwrap();
            store.native_accounting(None).unwrap();
            let path = dir.path().join(file);
            let mut bytes = std::fs::read(&path).unwrap();
            let len = bytes.len();
            bytes[0] = b'!';
            std::fs::write(&path, &bytes).unwrap();
            if check_length {
                assert_eq!(
                    std::fs::metadata(&path).unwrap().len(),
                    len as u64,
                    "{case}"
                );
            }
            assert!(store.native_accounting(None).is_err(), "{case}");
            assert_eq!(std::fs::read(path).unwrap(), bytes, "{case}");
        }
    }

    #[test]
    fn outer_usage_keeps_failed_attempts_and_excludes_tasks_and_other_runs() {
        let (_dir, store) = seed(json!({}));
        let mut failed = record("session_chat", "outer", "failed", 3);
        failed.usage.agent_id.clear();
        failed.usage.completed = false;
        failed.usage.usage.turns = 0;
        let mut completed = record("session_chat", "outer", "completed", 7);
        completed.usage.agent_id.clear();
        let task = record("session_chat", "task", "task", 100);
        let mut foreign = record("other", "outer", "foreign", 100);
        foreign.usage.agent_id.clear();
        for record in [failed, completed, task, foreign] {
            store.native_accounting(Some(&record)).unwrap();
        }
        let usage = store.outer_conversational_usage("session_chat").unwrap();
        assert_eq!(usage.prompt_tokens, Some(10));
        assert_eq!(usage.turns, 1);
    }

    #[test]
    fn durable_dedup_survives_store_reopen() {
        let (dir, store) = seed(json!({"token_usage": {"prompt_tokens": 7}}));
        let first = record("dedup", "execution", "request-1", 11);
        store.native_accounting(Some(&first)).unwrap();
        let before = std::fs::read(dir.path().join("token_usage.jsonl")).unwrap();
        drop(store);
        let reopened = FileSystemStateStore::from_path(dir.path().to_path_buf());
        reopened.native_accounting(Some(&first)).unwrap();
        reopened.native_accounting(None).unwrap();
        assert_eq!(totals(dir.path())["prompt_tokens"], 18);
        assert_eq!(
            std::fs::read(dir.path().join("token_usage.jsonl")).unwrap(),
            before
        );
        assert_eq!(checkpoint_records(dir.path()), 1);
        // Another request in the same model turn is not a duplicate.
        let second = record("dedup", "execution", "request-2", 3);
        reopened.native_accounting(Some(&second)).unwrap();
        assert_eq!(totals(dir.path())["prompt_tokens"], 21);
        assert_eq!(rows(dir.path()).len(), 1);
    }

    #[test]
    fn request_id_conflicts_across_envelopes_without_charging_again() {
        let (dir, store) = seed(json!({}));
        let first = record("run", "execution", "unique-request", 11);
        store.native_accounting(Some(&first)).unwrap();
        drop(store);
        let store = FileSystemStateStore::from_path(dir.path().to_path_buf());
        let files = [
            "state.json",
            "native_accounting.json",
            "token_usage.jsonl",
            "native_accounting.jsonl",
        ];
        let before = files.map(|name| std::fs::read(dir.path().join(name)).unwrap());
        let mut changed_path = first.clone();
        changed_path.stage_path = "other/agent".into();
        for conflict in [
            record("other-run", "execution", "unique-request", 11),
            record("run", "other-execution", "unique-request", 11),
            record("run", "execution", "unique-request", 12),
            changed_path,
        ] {
            let error = store.native_accounting(Some(&conflict)).unwrap_err();
            assert!(error.to_string().contains("conflicting duplicate"));
            for (name, bytes) in files.iter().zip(&before) {
                assert_eq!(std::fs::read(dir.path().join(name)).unwrap(), *bytes);
            }
        }
        store.native_accounting(Some(&first)).unwrap();
        assert_eq!(totals(dir.path())["prompt_tokens"], 11);
    }

    #[test]
    fn completed_unreported_request_counts_turn_without_inventing_tokens() {
        let (dir, store) = seed(json!({}));
        let mut entry = record("unreported", "execution", "request", 100);
        entry.usage.reported = false;
        entry.usage.usage.turns = 42;
        store.native_accounting(Some(&entry)).unwrap();
        assert_eq!(totals(dir.path()), json!({"turns": 1}));
        assert!(rows(dir.path())[0].get("prompt_tokens").is_none());
        let mut failed = record("unreported", "execution", "failed", 3);
        failed.usage.completed = false;
        failed.usage.usage.turns = 99;
        store.native_accounting(Some(&failed)).unwrap();
        let mut unreported_failure = record("unreported", "execution", "unreported-failure", 100);
        unreported_failure.usage.reported = false;
        unreported_failure.usage.completed = false;
        unreported_failure.usage.usage.turns = 99;
        store.native_accounting(Some(&unreported_failure)).unwrap();
        drop(store);
        let store = FileSystemStateStore::from_path(dir.path().to_path_buf());
        store.native_accounting(Some(&entry)).unwrap();
        assert_eq!(totals(dir.path()), json!({"prompt_tokens": 3, "turns": 1}));
        let rows = rows(dir.path());
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0]["turns"], 1);
        assert_eq!(rows[0]["prompt_tokens"], 3);
    }

    #[test]
    fn interrupted_projection_duplicate_then_next_request_fresh_and_legacy() {
        for baseline in [0, 40] {
            let (dir, store) = seed(json!({"token_usage": {"prompt_tokens": baseline}}));
            let legacy = if baseline == 0 {
                String::new()
            } else {
                format!("{{\"stage\":\"legacy\",\"prompt_tokens\":{baseline}}}\n")
            };
            std::fs::write(dir.path().join("token_usage.jsonl"), &legacy).unwrap();
            let first = record("interrupted", "execution", "first", 9);
            std::fs::write(
                dir.path().join("native_accounting.json"),
                json!({
                    "baseline": {"prompt_tokens": baseline},
                    "legacy_rows": legacy, "records": [first.clone()]
                })
                .to_string(),
            )
            .unwrap();
            // Replay the duplicate directly, with neither projection committed.
            store.native_accounting(Some(&first)).unwrap();
            store
                .native_accounting(Some(&record("interrupted", "execution", "next", 3)))
                .unwrap();
            store.native_accounting(None).unwrap();
            let summary = read_json(dir.path(), "state.json");
            assert_eq!(
                summary["token_usage"],
                json!({"prompt_tokens": baseline + 12, "turns": 2})
            );
            let projected = rows(dir.path());
            assert_eq!(projected.len(), if baseline == 0 { 1 } else { 2 });
            let native = projected
                .iter()
                .find(|row| row["stage_run_id"] == "execution")
                .unwrap();
            assert_eq!(native["run_id"], "interrupted");
            assert_eq!(native["prompt_tokens"], 12);
            assert_eq!(native["turns"], 2);
        }
    }

    #[test]
    fn imported_native_rows_survive_local_projection() {
        let (dir, store) = seed(json!({"token_usage": {"prompt_tokens": 17}}));
        let imported = concat!(
            "{\"run_id\":\"foreign\",\"stage_run_id\":\"execution\",\"stage\":\"pipeline.agent\",\"prompt_tokens\":10}\n",
            "{\"run_id\":\"local\",\"stage_run_id\":\"imported\",\"stage\":\"pipeline.agent\",\"prompt_tokens\":7}\n"
        );
        std::fs::write(dir.path().join("token_usage.jsonl"), imported).unwrap();
        let first = record("local", "execution", "first", 3);
        store.native_accounting(Some(&first)).unwrap();
        store.native_accounting(Some(&first)).unwrap();
        store
            .native_accounting(Some(&record("local", "execution", "next", 2)))
            .unwrap();
        store.native_accounting(None).unwrap();
        assert!(
            std::fs::read_to_string(dir.path().join("token_usage.jsonl"))
                .unwrap()
                .starts_with(imported)
        );
        let projected = rows(dir.path());
        assert_eq!(projected.len(), 3);
        assert_eq!(projected[2]["prompt_tokens"], 5);
        assert_eq!(totals(dir.path())["prompt_tokens"], 22);
    }

    #[tokio::test]
    async fn corr_id_alone_attributes_nested_usage() {
        let run = "accounting-corr-only";
        let (dir, store) = seed(json!({}));
        let collector = AccountingCollector::start(run, Arc::new(store)).unwrap();
        let (_subscriber, mut receiver) = crate::events::subscribe_run(run);
        let usage = record(run, "e1", "request", 7).usage;
        let corr = format!("r:{run}:s:outer.inner:x:e1")
            .parse::<CorrId>()
            .unwrap();
        emit_corr_event(&corr, EventKind::ModelCallUsage { usage });
        collector.flush().await.unwrap();

        let projected = rows(dir.path());
        assert_eq!(projected.len(), 1);
        assert_eq!(projected[0]["stage"], "outer.inner");
        assert_eq!(totals(dir.path()), json!({"prompt_tokens": 7, "turns": 1}));
        let journal = read_json(dir.path(), "native_accounting.json");
        assert_eq!(journal["records"][0]["stage_path"], "outer/inner");
        let source = receiver.try_recv().unwrap();
        let committed = receiver.try_recv().unwrap();
        assert!(matches!(source.kind(), EventKind::ModelCallUsage { .. }));
        assert!(matches!(committed.kind(), EventKind::UsageCommitted {}));
        assert!(committed.seq() > source.seq());
        assert!(receiver.try_recv().is_err());
    }

    #[tokio::test]
    async fn missing_corr_segments_fail_stickily_without_committing() {
        for (suffix, missing) in [("x:e1", "s:"), ("s:a", "x:")] {
            let run = format!("accounting-missing-{}", missing.trim_end_matches(':'));
            let (dir, store) = seed(json!({}));
            let collector = AccountingCollector::start(&run, Arc::new(store)).unwrap();
            let (_subscriber, mut receiver) = crate::events::subscribe_run(&run);
            let corr = format!("r:{run}:{suffix}").parse::<CorrId>().unwrap();
            emit_corr_event(
                &corr,
                EventKind::ModelCallUsage {
                    usage: record(&run, "e1", "request", 7).usage,
                },
            );
            for _ in 0..2 {
                let error = collector.flush().await.unwrap_err().to_string();
                assert!(error.contains(missing), "{error}");
            }
            let rows_path = dir.path().join("token_usage.jsonl");
            assert!(!rows_path.exists() || std::fs::read_to_string(rows_path).unwrap().is_empty());
            assert!(totals(dir.path()).is_null());
            while let Ok(event) = receiver.try_recv() {
                assert!(!matches!(event.kind(), EventKind::UsageCommitted {}));
            }
        }
    }

    #[tokio::test]
    async fn committed_notification_follows_durable_projection_and_not_recovery() {
        let run = "accounting-commit-order";
        let (dir, store) = seed(json!({}));
        let (_subscriber, mut receiver) = crate::events::subscribe_run(run);
        let collector = AccountingCollector::start(run, Arc::new(store)).unwrap();

        collector.flush().await.unwrap();
        assert!(receiver.try_recv().is_err());

        let record = record(run, "execution", "request", 5);
        emit_corr_event(
            &record.corr_id,
            EventKind::ModelCallUsage {
                usage: record.usage,
            },
        );
        let source = match receiver.recv().await {
            Recv::Event(event) => event,
            other => panic!("expected usage, got {other:?}"),
        };
        let committed = tokio::time::timeout(std::time::Duration::from_secs(5), receiver.recv())
            .await
            .unwrap();
        let Recv::Event(committed) = committed else {
            panic!("missing commit event")
        };
        assert!(matches!(committed.kind(), EventKind::UsageCommitted {}));
        assert_eq!(committed.corr_id(), &CorrId::new().with_run(run));
        assert!(committed.seq() > source.seq());
        assert_eq!(totals(dir.path())["prompt_tokens"], 5);
        collector.flush().await.unwrap();
        collector.flush().await.unwrap();
        assert!(receiver.try_recv().is_err());
    }

    #[tokio::test]
    async fn task_usage_commits_while_parent_is_waiting_without_flush() {
        let run = "accounting-task-parent-waiting";
        let (dir, store) = seed(json!({}));
        let _collector = AccountingCollector::start(run, Arc::new(store)).unwrap();

        let (_subscriber, mut receiver) = crate::events::subscribe_run(run);
        let (release, waiting) = tokio::sync::oneshot::channel::<()>();
        let parent = tokio::spawn(async move { waiting.await.unwrap() });
        let mut task = record(run, "parent", "task-request", 11);
        task.corr_id = task.corr_id.with_task("child");
        emit_corr_event(
            &task.corr_id,
            EventKind::ModelCallUsage { usage: task.usage },
        );
        tokio::time::timeout(std::time::Duration::from_secs(5), async {
            loop {
                if let Recv::Event(event) = receiver.recv().await {
                    if matches!(event.kind(), EventKind::UsageCommitted {}) {
                        assert_eq!(event.corr_id(), &CorrId::new().with_run(run));
                        break;
                    }
                }
            }
        })
        .await
        .unwrap();
        assert!(!parent.is_finished());
        assert_eq!(totals(dir.path())["prompt_tokens"], 11);
        release.send(()).unwrap();
        parent.await.unwrap();
    }

    #[tokio::test]
    async fn accounting_write_failure_is_visible_and_sticky_at_flush() {
        let (dir, store) = seed(json!({}));
        let collector =
            AccountingCollector::start("accounting-write-failure", Arc::new(store)).unwrap();

        collector.flush().await.unwrap();
        let (_subscriber, mut receiver) = crate::events::subscribe_run("accounting-write-failure");
        let journal = dir.path().join("native_accounting.json");
        if journal.exists() {
            std::fs::remove_file(&journal).unwrap();
        }
        std::fs::create_dir(&journal).unwrap();
        let event = record("accounting-write-failure", "execution", "request", 5);
        emit_corr_event(
            &event.corr_id,
            EventKind::ModelCallUsage { usage: event.usage },
        );
        assert!(collector.flush().await.is_err());
        std::fs::remove_dir(&journal).unwrap();
        assert!(collector.flush().await.is_err());
        while let Ok(event) = receiver.try_recv() {
            assert!(!matches!(event.kind(), EventKind::UsageCommitted {}));
        }
    }

    #[tokio::test]
    async fn corrupt_journal_failure_is_visible_at_barrier() {
        let (dir, store) = seed(json!({"cmd": "unchanged"}));
        std::fs::write(dir.path().join("native_accounting.json"), b"not-json").unwrap();
        let collector =
            AccountingCollector::start("accounting-corrupt-start", Arc::new(store)).unwrap();
        assert!(collector.flush().await.is_err());
        assert_eq!(
            read_json(dir.path(), "state.json"),
            json!({"cmd": "unchanged"})
        );
    }

    #[tokio::test]
    async fn interleaved_executions_keep_paths_and_preserve_cmd_state() {
        let initial = json!({"cmd": ["sh", "-c", "echo hello"], "stage": "cmd", "attempt": 3});
        let (dir, store) = seed(initial.clone());
        let store = Arc::new(store);
        let collector =
            AccountingCollector::start("accounting-interleaving", store.clone()).unwrap();
        for (execution, request, tokens) in [
            ("left", "left-request", 2),
            ("right", "right-request", 3),
            ("left", "next-request", 5),
            ("left-again", "repeated-path-request", 11),
        ] {
            let mut event = record("accounting-interleaving", execution, request, tokens);
            event.corr_id = event.corr_id.with_stage(if execution == "right" {
                "parallel.right.agent"
            } else {
                "parallel.left.agent"
            });
            emit_corr_event(
                &event.corr_id,
                EventKind::ModelCallUsage { usage: event.usage },
            );
        }
        // A child run is not part of the exact run's accounting.
        let (prefix_subscriber, mut prefix_receiver) =
            crate::events::subscribe_run("accounting-interleaving");
        let foreign = record("accounting-interleaving.child", "left", "foreign", 100);
        emit_corr_event(
            &foreign.corr_id,
            EventKind::ModelCallUsage {
                usage: foreign.usage,
            },
        );
        // The bus delivers dot descendants; accounting must reject exact-ID mismatch.
        assert_eq!(
            prefix_receiver.try_recv().unwrap().corr_id().run(),
            Some("accounting-interleaving.child")
        );
        drop(prefix_subscriber);
        collector.flush().await.unwrap();
        let summary = read_json(dir.path(), "state.json");
        assert_eq!(
            summary["token_usage"],
            json!({"prompt_tokens": 21, "turns": 4})
        );
        for key in ["cmd", "stage", "attempt"] {
            assert_eq!(summary[key], initial[key]);
        }
        let journal = read_json(dir.path(), "native_accounting.json");
        let records = journal["records"].as_array().unwrap();
        assert_eq!(records.len(), 4);
        for entry in records {
            let entry: UsageRecord = serde_json::from_value(entry.clone()).unwrap();
            let expected = if entry.corr_id.stage_run_id() != Some("right") {
                "parallel/left/agent"
            } else {
                "parallel/right/agent"
            };
            assert_eq!(entry.stage_path, expected);
        }
        let projected = rows(dir.path());
        assert_eq!(projected.len(), 3);
        for (execution, path, tokens, turns) in [
            ("left", "parallel/left/agent", 7, 2),
            ("right", "parallel/right/agent", 3, 1),
            ("left-again", "parallel/left/agent", 11, 1),
        ] {
            let row = projected
                .iter()
                .find(|row| row["stage_run_id"] == execution)
                .unwrap();
            assert_eq!(row["stage"], path.replace('/', "."));
            assert_eq!(row["prompt_tokens"], tokens);
            assert_eq!(row["turns"], turns);
        }
    }
    #[tokio::test]
    async fn compaction_then_agent_turn_persists_one_turn_and_both_requests() {
        use crate::clients::backends::anthropic::capture_compaction;
        use crate::clients::request_usage::RequestUsage;
        use crate::executor::accounting_test_support::{accounting_run, read_json, usage_rows};
        use rig_core::completion::Usage;

        let (dir, run, collector) = accounting_run();
        let corr = CorrId::new()
            .with_run(run)
            .with_stage("pipeline.agent")
            .with_stage_run_id("stage-instance");

        let route = crate::events::EventRoute::new(corr, crate::events::EventContext::default());
        let mut compaction = RequestUsage::new(&route, "anthropic", "model", "agent");
        compaction.mark_compaction();
        capture_compaction(
            &mut compaction,
            &json!({
                "usage": {"iterations": [{"type": "compaction",
                    "input_tokens": 100, "output_tokens": 20,
                    "cache_read_input_tokens": 40, "cache_creation_input_tokens": 10}]}
            }),
            true,
        );
        drop(compaction);
        let mut usage = Usage::default();
        usage.input_tokens = Some(30);
        usage.output_tokens = Some(5);
        let mut agent = RequestUsage::new(&route, "provider", "model", "agent");
        agent.capture_usage(&usage, &json!({}), true, true);
        drop(agent);
        collector.flush().await.unwrap();

        let run = read_json(dir.path(), "state.json");
        let execution = usage_rows(dir.path()).remove(0);
        for summary in [&run["token_usage"], &execution] {
            assert_eq!(summary["turns"], 1);
            assert_eq!(summary["prompt_tokens"], 180);
            assert_eq!(summary["completion_tokens"], 25);
            assert_eq!(summary["cached_input_tokens"], 40);
            assert_eq!(summary["cache_creation_input_tokens"], 10);
        }
        let journal = read_json(dir.path(), "native_accounting.json");
        let records = journal["records"].as_array().unwrap();
        assert_eq!(records.len(), 2);
        assert_ne!(
            records[0]["usage"]["request_id"],
            records[1]["usage"]["request_id"]
        );
        for record in records {
            assert_eq!(record["usage"]["completed"], true);
            assert_eq!(record["usage"]["reported"], true);
        }
    }
}
