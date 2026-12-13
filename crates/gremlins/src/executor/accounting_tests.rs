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
    read_json(dir, "usage_checkpoint.json")["records"]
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

trait AccountingEventFixture: StateStore {
    fn account_event(
        &self,
        entry: &UsageRecord,
    ) -> Result<super::super::gremlin::RunUsage, super::super::state::StateError> {
        self.native_accounting_event(entry, &log_line(entry))
    }
}

impl<T: StateStore + ?Sized> AccountingEventFixture for T {}

fn aggregate_usage(value: Value, completed: bool) -> Option<ModelCallUsage> {
    let usage: UsageStats = serde_json::from_value(value).unwrap();
    ModelCallUsage::stage_aggregate(
        "execution",
        "provider",
        "model",
        "agent",
        completed,
        &usage,
        None,
    )
}

#[test]
fn cost_overflow_preserves_accepted_accounting_and_recovery() {
    let (dir, store) = seed(json!({}));
    let mut first = record("cost-run", "first", "first:aggregate", 10);
    first.kind = UsageRecordKind::ReportedAggregate;
    first.usage.cost_usd = Some(1e308);
    store.account_event(&first).unwrap();
    // A duplicate must be deduplicated before attempting to sum its cost.
    store.account_event(&first).unwrap();
    let state = read_json(dir.path(), "state.json");
    assert_eq!(state["total_cost_usd"], 1e308);
    let checkpoint = std::fs::read(dir.path().join("usage_checkpoint.json")).unwrap();
    let log = std::fs::read(dir.path().join("log")).unwrap();
    let usage_rows = std::fs::read(dir.path().join("token_usage.jsonl")).unwrap();

    let mut second = record("cost-run", "second", "second:aggregate", 20);
    second.kind = UsageRecordKind::ReportedAggregate;
    second.usage.cost_usd = Some(1e308);
    let error = store.account_event(&second).unwrap_err();
    assert!(
        matches!(error, super::super::state::StateError::Other(ref message)
        if message == "native usage cost overflow")
    );
    assert_eq!(read_json(dir.path(), "state.json"), state);
    assert_eq!(
        std::fs::read(dir.path().join("usage_checkpoint.json")).unwrap(),
        checkpoint
    );
    assert_eq!(std::fs::read(dir.path().join("log")).unwrap(), log);
    assert_eq!(
        std::fs::read(dir.path().join("token_usage.jsonl")).unwrap(),
        usage_rows
    );

    // The rejected request remains available for a valid retry.
    second.usage.cost_usd = Some(0.0);
    store.account_event(&second).unwrap();
    assert_eq!(totals(dir.path())["prompt_tokens"], 30);
    drop(store);
    let reopened = FileSystemStateStore::from_path(dir.path().to_path_buf());
    reopened.recover_native_accounting().unwrap();
    assert_eq!(read_json(dir.path(), "state.json")["total_cost_usd"], 1e308);
    assert_eq!(checkpoint_records(dir.path()), 2);
}

#[test]
fn cost_projection_replays_log_and_never_writes_zero() {
    for cost in [0.0, 0.5] {
        let (dir, store) = seed(json!({"total_cost_usd": 99.0}));
        store.recover_native_accounting().unwrap();
        let mut entry = record("cost-run", "execution", "execution:aggregate", 0);
        entry.kind = UsageRecordKind::ReportedAggregate;
        entry.usage = ModelCallUsage::stage_aggregate(
            "execution",
            "cmd",
            "model",
            "agent",
            true,
            &serde_json::from_value(json!({"turns": 0})).unwrap(),
            Some(cost),
        )
        .unwrap();
        // Recover an accepted event beyond the last checkpoint, not its cached projection.
        std::fs::write(dir.path().join("log"), log_line(&entry)).unwrap();
        drop(store);
        let reopened = FileSystemStateStore::from_path(dir.path().to_path_buf());
        for _ in 0..2 {
            reopened.recover_native_accounting().unwrap();
            let state = read_json(dir.path(), "state.json");
            if cost == 0.0 {
                assert!(state.get("total_cost_usd").is_none());
            } else {
                assert_eq!(state["total_cost_usd"], cost);
            }
        }
    }
    let native = record("native", "execution", "request", 10);
    assert_eq!(native.usage.cost_usd, None);
    assert!(serde_json::to_value(native.usage)
        .unwrap()
        .get("cost_usd")
        .is_none());
}

#[tokio::test]
async fn descendant_usage_is_journaled_and_committed_without_setup() {
    let run = "gr-no-setup";
    let nested = "gr-no-setup.group.1.scout.inner.1.worker";
    let (dir, store) = seed(json!({}));
    let collector = AccountingCollector::start(run, Arc::new(store)).unwrap();
    let (_subscriber, mut receiver) = crate::events::subscribe_run(run);
    let request = record(nested, "execution", "nested-request", 10);
    emit_corr_event(
        &request.corr_id,
        EventKind::ModelCallUsage {
            usage: request.usage,
        },
    );
    collector.flush().await.unwrap();
    let source = receiver.try_recv().unwrap();
    let committed = receiver.try_recv().unwrap();
    assert!(matches!(source.kind(), EventKind::ModelCallUsage { .. }));
    assert_committed_snapshot(committed.kind(), dir.path());
    assert_eq!(committed.corr_id(), &CorrId::new().with_run(run));
    assert!(committed.seq() > source.seq());
    assert_eq!(totals(dir.path()), json!({"prompt_tokens": 10, "turns": 1}));
    let projected = rows(dir.path());
    assert_eq!(projected.len(), 1);
    assert_eq!(projected[0]["run_id"], nested);
    assert_eq!(projected[0]["stage"], "pipeline.agent");
    let journal = read_json(dir.path(), "usage_checkpoint.json");
    assert_eq!(checkpoint_records(dir.path()), 1);
    assert_eq!(journal["records"][0]["stage_path"], "pipeline/agent");
    let log = read_json(dir.path(), "log");
    assert_eq!(log["accounting_stage_path"], "pipeline/agent");
}

#[tokio::test]
async fn descendant_capture_is_live_isolated_and_resume_stable() {
    let run = "gr-a";
    let child = "gr-a.group.1.scout";
    let nested = "gr-a.group.1.scout.inner.1.worker";
    let (dir, store) = seed(json!({}));
    let (child_dir, child_store) = seed(json!({}));
    let collector = AccountingCollector::start(run, Arc::new(store)).unwrap();
    let own = AccountingCollector::start(child, Arc::new(child_store)).unwrap();
    let (_subscriber, mut receiver) = crate::events::subscribe_run(run);
    let request = record(child, "execution", "child-request", 10);
    emit_corr_event(
        &request.corr_id,
        EventKind::ModelCallUsage {
            usage: request.usage.clone(),
        },
    );
    // A durable parent commit is observable before the producer returns or joins.
    tokio::time::timeout(std::time::Duration::from_secs(5), async {
        loop {
            if let Recv::Event(event) = receiver.recv().await {
                if event.corr_id().run() == Some(run)
                    && matches!(event.kind(), EventKind::UsageCommitted { .. })
                {
                    assert_committed_snapshot(event.kind(), dir.path());
                    break;
                }
            }
        }
    })
    .await
    .unwrap();
    assert_eq!(totals(dir.path())["prompt_tokens"], 10);
    own.flush().await.unwrap();
    assert_eq!(totals(child_dir.path())["prompt_tokens"], 10);
    let unrelated = record("gr-ab", "unrelated", "unrelated-request", 99);
    emit_corr_event(
        &unrelated.corr_id,
        EventKind::ModelCallUsage {
            usage: unrelated.usage,
        },
    );
    let grandchild = record(nested, "grandchild-execution", "grandchild-request", 20);
    emit_corr_event(
        &grandchild.corr_id,
        EventKind::ReportedAggregate {
            usage: grandchild.usage.clone(),
        },
    );
    collector.flush().await.unwrap();
    own.flush().await.unwrap();
    assert_eq!(totals(dir.path())["prompt_tokens"], 30);
    let projected = rows(dir.path());
    assert_eq!(projected.len(), 2);
    let child_row = projected.iter().find(|row| row["run_id"] == child).unwrap();
    assert_eq!(child_row["stage"], "pipeline.agent");
    assert_eq!(child_row["stage_run_id"], "execution");
    let nested_row = projected
        .iter()
        .find(|row| row["run_id"] == nested)
        .unwrap();
    assert_eq!(nested_row["stage"], "pipeline.agent");
    assert_eq!(nested_row["stage_run_id"], "grandchild-execution");
    assert_eq!(checkpoint_records(dir.path()), 2);
    let logged: Vec<Value> = std::fs::read_to_string(dir.path().join("log"))
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    for (source, path) in [(child, "pipeline/agent"), (nested, "pipeline/agent")] {
        let entry = logged
            .iter()
            .find(|entry| {
                entry["corr_id"].as_str().unwrap().contains(source)
                    && entry["accounting_stage_path"] == path
            })
            .unwrap();
        assert!(entry["ts"].as_u64().unwrap() > 0);
        assert!(entry["seq"].as_u64().is_some());
    }
    drop(collector);
    let resumed = AccountingCollector::start(
        run,
        Arc::new(FileSystemStateStore::from_path(dir.path().to_path_buf())),
    )
    .unwrap();
    emit_corr_event(
        &request.corr_id,
        EventKind::ModelCallUsage {
            usage: request.usage,
        },
    );
    emit_corr_event(
        &grandchild.corr_id,
        EventKind::ReportedAggregate {
            usage: grandchild.usage,
        },
    );
    resumed.flush().await.unwrap();
    assert_eq!(totals(dir.path())["prompt_tokens"], 30);
    assert_eq!(checkpoint_records(dir.path()), 2);
    assert_eq!(rows(dir.path()), projected);
}

#[tokio::test]
async fn aggregate_overrides_are_isolated_by_source_run() {
    let run = "aggregate-path-isolation";
    let (dir, store) = seed(json!({}));
    let (_left_dir, left_store) = seed(json!({}));
    let (_right_dir, right_store) = seed(json!({}));
    let parent = AccountingCollector::start(run, Arc::new(store)).unwrap();
    let left_run = format!("{run}.group.1.left");
    let right_run = format!("{run}.group.1.right");
    let left = AccountingCollector::start(&left_run, Arc::new(left_store)).unwrap();
    let right = AccountingCollector::start(&right_run, Arc::new(right_store)).unwrap();
    // All three runs deliberately reuse the same execution identity.
    parent.register_aggregate_stage_path("execution", "parent".into());
    left.register_aggregate_stage_path("execution", "left".into());
    right.register_aggregate_stage_path("execution", "right".into());
    for (source, request) in [(run, "parent"), (&left_run, "left"), (&right_run, "right")] {
        let usage = record(source, "execution", request, 10);
        emit_corr_event(
            &usage.corr_id,
            EventKind::ReportedAggregate { usage: usage.usage },
        );
    }
    parent.flush().await.unwrap();
    left.flush().await.unwrap();
    right.flush().await.unwrap();
    assert_eq!(totals(dir.path())["prompt_tokens"], 30);
    let projected = rows(dir.path());
    for (source, path) in [
        (run, "parent"),
        (left_run.as_str(), "left"),
        (right_run.as_str(), "right"),
    ] {
        let row = projected
            .iter()
            .find(|row| row["run_id"] == source)
            .unwrap();
        assert_eq!(row["stage"], path);
        assert_eq!(row["stage_run_id"], "execution");
    }
    // Child collectors must not capture their ancestor's usage.
    assert_eq!(checkpoint_records(_left_dir.path()), 1);
    assert_eq!(checkpoint_records(_right_dir.path()), 1);
}

#[test]
fn stage_aggregate_omits_empty_usage() {
    assert!(aggregate_usage(json!({"turns": 0}), true).is_none());
    let failed = aggregate_usage(json!({"turns": 0}), false).unwrap();
    assert!(!failed.reported);
    assert!(!failed.completed);
    assert_eq!(
        serde_json::to_value(failed.usage).unwrap(),
        json!({"turns": 0})
    );
}

#[test]
fn stage_aggregate_preserves_turns_without_reporting_tokens() {
    for completed in [false, true] {
        let aggregate = aggregate_usage(json!({"turns": 7}), completed).unwrap();
        assert!(!aggregate.reported);
        assert_eq!(aggregate.completed, completed);
        assert_eq!(
            serde_json::to_value(&aggregate.usage).unwrap(),
            json!({"turns": if completed { 7 } else { 0 }})
        );
        let mut record = record("aggregate-turns", "execution", "unused", 0);
        record.kind = UsageRecordKind::ReportedAggregate;
        record.usage = aggregate;
        assert_eq!(
            counters(&record).unwrap(),
            BTreeMap::from([("turns".into(), if completed { 7 } else { 0 })])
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
            let aggregate = aggregate_usage(usage.clone(), true).unwrap();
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
            None,
        )
        .unwrap();
        assert_eq!(aggregate.request_id, "stage-run:aggregate");
        assert_eq!(aggregate.request_kind, "stage_aggregate");
        assert_eq!(aggregate.provider, "backend");
        assert_eq!(aggregate.model, "model-name");
        assert_eq!(aggregate.agent_id, "agent-name");
        assert_eq!(aggregate.completed, completed);
        assert_eq!(aggregate.reported, completed);
        assert!(aggregate.raw.is_null());
        assert_eq!(
            serde_json::to_value(aggregate.usage).unwrap(),
            if completed {
                serde_json::to_value(&usage).unwrap()
            } else {
                json!({"turns": 0})
            }
        );
    }
}

#[test]
fn accounting_path_override_only_applies_to_valid_aggregate_identity() {
    let paths = StagePaths::default();
    paths.register_aggregate("path-test", "execution", "legacy/path");
    let corr = CorrId::new()
        .with_run("path-test")
        .with_stage("pipeline.agent")
        .with_stage_run_id("execution");
    assert_eq!(
        paths
            .resolve(&corr, UsageRecordKind::ReportedAggregate)
            .unwrap(),
        "legacy/path"
    );
    assert_eq!(
        paths.resolve(&corr, UsageRecordKind::Request).unwrap(),
        "pipeline/agent"
    );
    for kind in [UsageRecordKind::Request, UsageRecordKind::ReportedAggregate] {
        assert!(paths
            .resolve(
                &CorrId::new()
                    .with_run("path-test")
                    .with_stage_run_id("execution"),
                kind,
            )
            .is_err());
        assert!(paths
            .resolve(
                &CorrId::new()
                    .with_run("path-test")
                    .with_stage("pipeline.agent"),
                kind,
            )
            .is_err());
    }
    let unregistered = CorrId::new()
        .with_run("path-test")
        .with_stage("pipeline.agent")
        .with_stage_run_id("other-execution");
    assert_eq!(
        paths
            .resolve(&unregistered, UsageRecordKind::ReportedAggregate)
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
        let committed = tokio::time::timeout(std::time::Duration::from_secs(5), receiver.recv())
            .await
            .unwrap();
        let Recv::Event(committed) = committed else {
            panic!("missing commit")
        };
        assert_committed_snapshot(committed.kind(), dir.path());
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
        read_json(dir.path(), "usage_checkpoint.json")["records"][0]["kind"],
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
        assert!(!matches!(event.kind(), EventKind::UsageCommitted { .. }));
    }
    assert_eq!(totals(dir.path()), json!({"prompt_tokens": 17, "turns": 2}));
    assert_eq!(read_json(dir.path(), "state.json")["cmd"], "keep");
}

#[test]
fn record_kind_conflicts_do_not_charge_again() {
    let (dir, store) = seed(json!({}));
    let first = record("kind-conflict", "execution", "shared-id", 5);
    store.account_event(&first).unwrap();
    let mut aggregate = first.clone();
    aggregate.kind = UsageRecordKind::ReportedAggregate;
    assert!(store
        .account_event(&aggregate)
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
    assert_eq!(checkpoint_records(dir.path()), 0);
    assert!(!dir.path().join("log").exists());
    while let Ok(event) = receiver.try_recv() {
        assert!(!matches!(event.kind(), EventKind::UsageCommitted { .. }));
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
    store.recover_native_accounting().unwrap();
    assert!(store.validate_native_accounting().is_err());
    let entry = record("legacy", "execution", "request", 3);
    assert!(store
        .native_accounting_event(&entry, &log_line(&entry))
        .is_err());
    let mut failure = None;
    recover(store, &mut failure).await;
    assert!(failure.is_none());
}

#[test]
fn default_event_write_is_unsupported() {
    let store = LegacyStore;
    let entry = record("legacy", "execution", "request", 3);
    assert!(store
        .native_accounting_event(&entry, &log_line(&entry))
        .is_err());
}

#[test]
fn legacy_files_created_after_checkpoint_survive_accounting_and_recovery() {
    let (dir, store) = seed(json!({}));
    store.recover_native_accounting().unwrap();
    assert!(dir.path().join("usage_checkpoint.json").exists());
    let files = ["native_accounting.json", "native_accounting.jsonl"];
    for name in files {
        std::fs::write(dir.path().join(name), format!("unrelated {name}\n")).unwrap();
    }
    let before = files.map(|name| std::fs::read(dir.path().join(name)).unwrap());
    store
        .account_event(&record("keep-legacy", "execution", "first", 3))
        .unwrap();
    store.recover_native_accounting().unwrap();
    let reopened = FileSystemStateStore::from_path(dir.path().to_path_buf());
    reopened.recover_native_accounting().unwrap();
    reopened
        .account_event(&record("keep-legacy", "execution", "next", 2))
        .unwrap();
    reopened.recover_native_accounting().unwrap();
    assert_eq!(totals(dir.path()), json!({"prompt_tokens": 5, "turns": 2}));
    assert_eq!(checkpoint_records(dir.path()), 2);
    for (name, bytes) in files.iter().zip(before) {
        assert_eq!(std::fs::read(dir.path().join(name)).unwrap(), bytes);
    }
}

#[tokio::test]
async fn fresh_checkpoint_preserves_legacy_files() {
    let initial = json!({"cmd": "legacy", "token_usage": {"prompt_tokens": 7}});
    let (dir, store) = seed(initial.clone());
    let legacy = "{\"stage\":\"cmd\",\"prompt_tokens\":7}\n";
    std::fs::write(dir.path().join("token_usage.jsonl"), legacy).unwrap();
    let collector = AccountingCollector::start("no-native-journal", Arc::new(store)).unwrap();
    collector.flush().await.unwrap();
    let mut expected = initial.clone();
    expected["usage_revision"] = json!(0);
    assert_eq!(read_json(dir.path(), "state.json"), expected);
    assert_eq!(
        std::fs::read_to_string(dir.path().join("token_usage.jsonl")).unwrap(),
        legacy
    );
    let checkpoint = read_json(dir.path(), "usage_checkpoint.json");
    assert_eq!(checkpoint["baseline"], initial["token_usage"]);
    assert_eq!(checkpoint["legacy_rows"], legacy);
    assert_eq!(checkpoint["records"], json!([]));
    assert_eq!(checkpoint["log_offset"], 0);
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
        read_json(dir.path(), "usage_checkpoint.json")["records"][0]["kind"],
        "reported_aggregate"
    );

    for _ in 0..2 {
        let mut state = read_json(dir.path(), "state.json");
        state.as_object_mut().unwrap().remove("token_usage");
        std::fs::write(dir.path().join("state.json"), state.to_string()).unwrap();
        std::fs::remove_file(dir.path().join("token_usage.jsonl")).unwrap();

        let reopened = FileSystemStateStore::from_path(dir.path().to_path_buf());
        for _ in 0..2 {
            reopened.recover_native_accounting().unwrap();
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
        .account_event(&record("scoped", "execution", "first", 3))
        .unwrap();
    let command = HashMap::from([("prompt_tokens".into(), 6)]);
    scoped.accumulate_token_usage(&command);
    scoped
        .append_stage_usage("{\"stage\":\"cmd\",\"prompt_tokens\":6}")
        .unwrap();
    scoped
        .account_event(&record("scoped", "execution", "next", 2))
        .unwrap();
    scoped.recover_native_accounting().unwrap();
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

fn log_line(entry: &UsageRecord) -> Vec<u8> {
    let event = match entry.kind {
        UsageRecordKind::Request => EventKind::ModelCallUsage {
            usage: entry.usage.clone(),
        },
        UsageRecordKind::ReportedAggregate => EventKind::ReportedAggregate {
            usage: entry.usage.clone(),
        },
    };
    let dispatch = gremlins_magic_bus::DispatchEvent::new(entry.corr_id.clone(), event)
        .with_context(gremlins_magic_bus::EventContext {
            model: Some("test-model".into()),
            task_kind: Some("test-task".into()),
        });
    crate::log_record::encode_usage_line(&dispatch, &entry.stage_path)
        .unwrap()
        .into_bytes()
}

#[test]
fn recovery_derives_absent_paths_for_own_and_descendant_usage() {
    for kind in [UsageRecordKind::Request, UsageRecordKind::ReportedAggregate] {
        for source in ["parent", "parent.child"] {
            let initial = json!({"id": "parent", "cmd": "keep"});
            let (dir, store) = seed(initial.clone());
            store.recover_native_accounting().unwrap();
            let mut pending = record(source, "execution", "pending", 9);
            pending.kind = kind;
            let mut value: Value = serde_json::from_slice(&log_line(&pending)).unwrap();
            value
                .as_object_mut()
                .unwrap()
                .remove("accounting_stage_path");
            let log = format!("{value}\n");
            std::fs::write(dir.path().join("log"), &log).unwrap();
            for _ in 0..2 {
                let reopened = FileSystemStateStore::from_path(dir.path().to_path_buf());
                reopened.recover_native_accounting().unwrap();
                assert_eq!(totals(dir.path()), json!({"prompt_tokens": 9, "turns": 1}));
                assert_eq!(rows(dir.path())[0]["stage"], "pipeline.agent");
                assert_eq!(rows(dir.path())[0]["run_id"], source);
                assert_eq!(read_json(dir.path(), "state.json")["cmd"], "keep");
                assert_eq!(checkpoint_records(dir.path()), 1);
                assert_eq!(
                    read_json(dir.path(), "usage_checkpoint.json")["records"][0]["stage_path"],
                    "pipeline/agent"
                );
                assert_eq!(
                    std::fs::read_to_string(dir.path().join("log")).unwrap(),
                    log
                );
            }
        }
    }
}

#[test]
fn recovery_preserves_mixed_stored_and_derived_descendant_paths() {
    for kind in [UsageRecordKind::Request, UsageRecordKind::ReportedAggregate] {
        let (dir, store) = seed(json!({"id": "mixed-parent", "cmd": "keep"}));
        store.recover_native_accounting().unwrap();
        let mut legacy = record("mixed-parent.child", "legacy-execution", "legacy", 7);
        legacy.kind = kind;
        legacy.stage_path = "outer/legacy/pipeline/agent".into();
        let mut derived = record("mixed-parent.child", "derived-execution", "derived", 11);
        derived.kind = kind;
        let mut value: Value = serde_json::from_slice(&log_line(&derived)).unwrap();
        value
            .as_object_mut()
            .unwrap()
            .remove("accounting_stage_path");
        let mut log = log_line(&legacy);
        log.extend_from_slice(format!("{value}\n").as_bytes());
        std::fs::write(dir.path().join("log"), &log).unwrap();

        let reopened = FileSystemStateStore::from_path(dir.path().to_path_buf());
        reopened.recover_native_accounting().unwrap();
        assert_eq!(totals(dir.path()), json!({"prompt_tokens": 18, "turns": 2}));
        assert_eq!(read_json(dir.path(), "state.json")["cmd"], "keep");
        let projected = rows(dir.path());
        assert_eq!(projected.len(), 2);
        let journal = read_json(dir.path(), "usage_checkpoint.json");
        assert_eq!(checkpoint_records(dir.path()), 2);
        for (execution, path) in [
            ("legacy-execution", "outer/legacy/pipeline/agent"),
            ("derived-execution", "pipeline/agent"),
        ] {
            let row = projected
                .iter()
                .find(|row| row["stage_run_id"] == execution)
                .unwrap();
            assert_eq!(row["stage"], path.replace('/', "."));
            assert_eq!(row["run_id"], "mixed-parent.child");
            let entry = journal["records"]
                .as_array()
                .unwrap()
                .iter()
                .find(|entry| {
                    let entry: UsageRecord = serde_json::from_value((*entry).clone()).unwrap();
                    entry.corr_id.stage_run_id() == Some(execution)
                })
                .unwrap();
            assert_eq!(entry["stage_path"], path);
        }
        let files = ["state.json", "token_usage.jsonl", "usage_checkpoint.json"];
        let before = files.map(|name| std::fs::read(dir.path().join(name)).unwrap());
        FileSystemStateStore::from_path(dir.path().to_path_buf())
            .recover_native_accounting()
            .unwrap();
        for (name, bytes) in files.iter().zip(before) {
            assert_eq!(std::fs::read(dir.path().join(name)).unwrap(), bytes);
        }
        assert_eq!(std::fs::read(dir.path().join("log")).unwrap(), log);
    }
}

#[test]
fn recovered_legacy_execution_accepts_child_local_charges() {
    for kind in [UsageRecordKind::Request, UsageRecordKind::ReportedAggregate] {
        let (dir, store) = seed(json!({"id": "upgrade-parent"}));
        store.recover_native_accounting().unwrap();
        let mut legacy = record("upgrade-parent.group.1.child", "execution", "legacy", 7);
        legacy.kind = kind;
        legacy.stage_path = "outer/group/pipeline/agent".into();
        std::fs::write(dir.path().join("log"), log_line(&legacy)).unwrap();
        store.recover_native_accounting().unwrap();

        let mut next = record("upgrade-parent.group.1.child", "execution", "next", 11);
        next.kind = kind;
        store.account_event(&next).unwrap();
        store.recover_native_accounting().unwrap();
        assert_eq!(totals(dir.path()), json!({"prompt_tokens": 18, "turns": 2}));
        let projected = rows(dir.path());
        assert_eq!(projected.len(), 1);
        assert_eq!(projected[0]["stage"], "outer.group.pipeline.agent");
        assert_eq!(projected[0]["run_id"], "upgrade-parent.group.1.child");
        assert_eq!(projected[0]["prompt_tokens"], 18);
        assert_eq!(checkpoint_records(dir.path()), 2);
        for entry in read_json(dir.path(), "usage_checkpoint.json")["records"]
            .as_array()
            .unwrap()
        {
            assert_eq!(entry["stage_path"], legacy.stage_path);
        }

        let files = [
            "state.json",
            "token_usage.jsonl",
            "usage_checkpoint.json",
            "log",
        ];
        let before = files.map(|name| std::fs::read(dir.path().join(name)).unwrap());
        // Force a checkpoint reload instead of reusing the process-local journal.
        std::fs::write(dir.path().join("usage_checkpoint.json"), &before[2]).unwrap();
        let reopened = FileSystemStateStore::from_path(dir.path().to_path_buf());
        reopened.recover_native_accounting().unwrap();
        reopened.account_event(&next).unwrap();
        reopened.account_event(&legacy).unwrap();
        for (name, bytes) in files.iter().zip(&before) {
            assert_eq!(&std::fs::read(dir.path().join(name)).unwrap(), bytes);
        }

        let mut conflict = next.clone();
        conflict.usage.request_id = legacy.usage.request_id.clone();
        assert!(reopened.account_event(&conflict).is_err());
        for path in ["agent", "other/agent", "x/pipeline/agent"] {
            let mut unrelated = record("upgrade-parent.group.1.child", "execution", "bad", 19);
            unrelated.kind = kind;
            unrelated.stage_path = path.into();
            assert!(reopened.account_event(&unrelated).is_err());
        }
        for (name, bytes) in files.iter().zip(before) {
            assert_eq!(std::fs::read(dir.path().join(name)).unwrap(), bytes);
        }
    }
}

#[test]
fn empty_log_recovery_preserves_legacy_state_without_creating_rows() {
    for initial in [
        json!({"cmd": "keep"}),
        json!({"cmd": "keep", "token_usage": {"prompt_tokens": 7}}),
    ] {
        let (dir, store) = seed(initial.clone());
        std::fs::write(dir.path().join("log"), b"").unwrap();
        let mut expected = initial.clone();
        expected["usage_revision"] = json!(0);
        for _ in 0..2 {
            store.recover_native_accounting().unwrap();
            assert_eq!(read_json(dir.path(), "state.json"), expected);
            assert!(!dir.path().join("token_usage.jsonl").exists());
            assert_eq!(std::fs::read(dir.path().join("log")).unwrap(), b"");
            let checkpoint = read_json(dir.path(), "usage_checkpoint.json");
            assert_eq!(
                checkpoint["baseline"],
                initial.get("token_usage").cloned().unwrap_or(json!({}))
            );
            assert_eq!(checkpoint["records"], json!([]));
            assert_eq!(checkpoint["log_offset"], 0);
        }
    }
}

#[test]
fn baseline_only_checkpoint_restores_lost_legacy_projections() {
    let (dir, store) = seed(json!({
        "cmd": "keep", "token_usage": {"prompt_tokens": 40, "turns": 3}
    }));
    let legacy = "{\"stage\":\"cmd\",\"prompt_tokens\":40,\"turns\":3}\n";
    std::fs::write(dir.path().join("token_usage.jsonl"), legacy).unwrap();
    store.recover_native_accounting().unwrap();
    assert_eq!(checkpoint_records(dir.path()), 0);
    for _ in 0..2 {
        std::fs::remove_file(dir.path().join("token_usage.jsonl")).unwrap();
        std::fs::write(dir.path().join("state.json"), "{\"cmd\":\"keep\"}").unwrap();
        let reopened = FileSystemStateStore::from_path(dir.path().to_path_buf());
        for _ in 0..2 {
            reopened.recover_native_accounting().unwrap();
            assert_eq!(totals(dir.path()), json!({"prompt_tokens": 40, "turns": 3}));
            assert_eq!(
                std::fs::read_to_string(dir.path().join("token_usage.jsonl")).unwrap(),
                legacy
            );
            assert_eq!(read_json(dir.path(), "state.json")["cmd"], "keep");
            assert_eq!(store_snapshot(dir.path()).revision, Some(0));
            assert_eq!(checkpoint_records(dir.path()), 0);
            assert!(!dir.path().join("log").exists());
        }
    }
}

#[test]
fn missing_state_id_allows_own_usage_path_derivation() {
    for kind in [UsageRecordKind::Request, UsageRecordKind::ReportedAggregate] {
        let (dir, store) = seed(json!({"cmd": "keep"}));
        store.recover_native_accounting().unwrap();
        let mut pending = record("own-run", "execution", "pending", 9);
        pending.kind = kind;
        let mut value: Value = serde_json::from_slice(&log_line(&pending)).unwrap();
        value
            .as_object_mut()
            .unwrap()
            .remove("accounting_stage_path");
        let log = format!("{value}\n");
        std::fs::write(dir.path().join("log"), &log).unwrap();
        for _ in 0..2 {
            let reopened = FileSystemStateStore::from_path(dir.path().to_path_buf());
            reopened.recover_native_accounting().unwrap();
            assert_eq!(totals(dir.path()), json!({"prompt_tokens": 9, "turns": 1}));
            assert_eq!(rows(dir.path())[0]["stage"], "pipeline.agent");
            assert_eq!(checkpoint_records(dir.path()), 1);
            assert_eq!(
                read_json(dir.path(), "usage_checkpoint.json")["records"][0]["stage_path"],
                "pipeline/agent"
            );
            assert_eq!(
                std::fs::read_to_string(dir.path().join("log")).unwrap(),
                log
            );
        }
    }
}

#[test]
fn ordinary_log_recovery_preserves_legacy_projections() {
    for initial in [
        json!({"cmd": "keep"}),
        json!({"token_usage": {"prompt_tokens": 7}}),
    ] {
        for legacy_rows in [None, Some("{\"stage\":\"cmd\",\"prompt_tokens\":7}\n")] {
            let (dir, store) = seed(initial.clone());
            if let Some(rows) = legacy_rows {
                std::fs::write(dir.path().join("token_usage.jsonl"), rows).unwrap();
            }
            let log = "{\"event\":{\"type\":\"log\",\"message\":\"ordinary output\"}}\n";
            std::fs::write(dir.path().join("log"), log).unwrap();
            let mut expected = initial.clone();
            expected["usage_revision"] = json!(0);
            for _ in 0..2 {
                store.recover_native_accounting().unwrap();
                assert_eq!(read_json(dir.path(), "state.json"), expected);
                let rows = std::fs::read_to_string(dir.path().join("token_usage.jsonl"));
                match legacy_rows {
                    Some(expected) => assert_eq!(rows.unwrap(), expected),
                    None => assert_eq!(rows.unwrap_err().kind(), std::io::ErrorKind::NotFound),
                }
                let checkpoint = read_json(dir.path(), "usage_checkpoint.json");
                assert_eq!(checkpoint["records"], json!([]));
                assert_eq!(checkpoint["log_offset"], log.len());
                assert_eq!(
                    std::fs::read_to_string(dir.path().join("log")).unwrap(),
                    log
                );
            }
        }
    }
}

#[test]
fn recovery_replays_complete_log_ahead_of_both_projections() {
    for partial_tail in [false, true] {
        let (dir, store) = seed(json!({"token_usage": {"prompt_tokens": 40}, "cmd": "keep"}));
        let legacy = "{\"stage\":\"cmd\",\"prompt_tokens\":40}\n";
        std::fs::write(dir.path().join("token_usage.jsonl"), legacy).unwrap();
        std::fs::write(
            dir.path().join("usage_checkpoint.json"),
            json!({
                "baseline": {"prompt_tokens": 40}, "legacy_rows": legacy, "records": [], "log_offset": 0
            })
            .to_string(),
        )
        .unwrap();
        let pending = record("log-recovery", "execution", "pending", 9);
        let complete = log_line(&pending);
        let mut interrupted = complete.clone();
        if partial_tail {
            interrupted.extend_from_slice(b"{\"usage\":");
        }
        std::fs::write(dir.path().join("log"), &interrupted).unwrap();
        store.recover_native_accounting().unwrap();
        assert_eq!(totals(dir.path()), json!({"prompt_tokens": 49, "turns": 1}));
        assert_eq!(read_json(dir.path(), "state.json")["cmd"], "keep");
        assert_eq!(std::fs::read(dir.path().join("log")).unwrap(), interrupted);
        assert_eq!(rows(dir.path()).len(), 2);
        assert_eq!(rows(dir.path())[1]["prompt_tokens"], 9);
        store.account_event(&pending).unwrap();
        store
            .account_event(&record("log-recovery", "execution", "next", 3))
            .unwrap();
        store.recover_native_accounting().unwrap();
        assert_eq!(totals(dir.path()), json!({"prompt_tokens": 52, "turns": 2}));
        assert_eq!(rows(dir.path()).len(), 2);
        assert_eq!(checkpoint_records(dir.path()), 2);
    }
}

#[test]
fn recovery_counts_usage_with_repeated_event_tags_once() {
    for kind in [UsageRecordKind::Request, UsageRecordKind::ReportedAggregate] {
        let mut pending = record("repeated-tag", "execution", "pending", 9);
        pending.kind = kind;
        let tag = match kind {
            UsageRecordKind::Request => "model_call_usage",
            UsageRecordKind::ReportedAggregate => "reported_aggregate",
        };
        for preceding_tag in [tag, "stream_reset"] {
            let (dir, store) = seed(json!({}));
            store.recover_native_accounting().unwrap();
            let line = String::from_utf8(log_line(&pending)).unwrap().replace(
                &format!("\"type\":\"{tag}\""),
                &format!("\"type\":\"{preceding_tag}\",\"type\":\"{tag}\""),
            );
            std::fs::write(dir.path().join("log"), &line).unwrap();
            for _ in 0..2 {
                store.recover_native_accounting().unwrap();
                assert_eq!(totals(dir.path())["prompt_tokens"], 9);
                assert_eq!(rows(dir.path()).len(), 1);
                assert_eq!(checkpoint_records(dir.path()), 1);
                assert_eq!(
                    std::fs::read_to_string(dir.path().join("log")).unwrap(),
                    line
                );
            }
        }
    }
}

#[test]
fn recovery_ignores_torn_log_tail_without_truncation() {
    let (dir, store) = seed(json!({}));
    std::fs::write(
        dir.path().join("usage_checkpoint.json"),
        json!({
            "baseline": {}, "legacy_rows": "", "records": [], "log_offset": 0
        })
        .to_string(),
    )
    .unwrap();
    let pending = record("partial", "execution", "pending", 9);
    let mut partial = log_line(&pending);
    partial.pop();
    std::fs::write(dir.path().join("log"), &partial).unwrap();
    store.recover_native_accounting().unwrap();
    assert_eq!(std::fs::read(dir.path().join("log")).unwrap(), partial);
    assert!(totals(dir.path()).is_null());
    assert!(!dir.path().join("token_usage.jsonl").exists());
    store.account_event(&pending).unwrap();
    assert!(std::fs::read(dir.path().join("log"))
        .unwrap()
        .starts_with(&partial));
    store.recover_native_accounting().unwrap();
    assert_eq!(totals(dir.path()), json!({"prompt_tokens": 9, "turns": 1}));
    assert_eq!(rows(dir.path())[0]["prompt_tokens"], 9);
}

#[test]
fn different_append_does_not_charge_valid_unterminated_usage_tail() {
    let (dir, store) = seed(json!({}));
    store.recover_native_accounting().unwrap();
    let mut tail = log_line(&record("tail", "execution", "uncommitted", 90));
    assert_eq!(tail.pop(), Some(b'\n'));
    assert!(serde_json::from_slice::<Value>(&tail).is_ok());
    std::fs::write(dir.path().join("log"), &tail).unwrap();
    store.recover_native_accounting().unwrap();
    assert_eq!(checkpoint_records(dir.path()), 0);
    assert_eq!(std::fs::read(dir.path().join("log")).unwrap(), tail);

    store
        .account_event(&record("tail", "execution", "new", 3))
        .unwrap();
    let appended = std::fs::read(dir.path().join("log")).unwrap();
    assert!(appended.starts_with(&tail));
    for _ in 0..2 {
        let reopened = FileSystemStateStore::from_path(dir.path().to_path_buf());
        reopened.recover_native_accounting().unwrap();
        assert_eq!(totals(dir.path()), json!({"prompt_tokens": 3, "turns": 1}));
        assert_eq!(rows(dir.path()).len(), 1);
        assert_eq!(rows(dir.path())[0]["prompt_tokens"], 3);
        assert_eq!(checkpoint_records(dir.path()), 1);
        assert_eq!(
            read_json(dir.path(), "usage_checkpoint.json")["records"][0]["usage"]["request_id"],
            "new"
        );
        assert_eq!(std::fs::read(dir.path().join("log")).unwrap(), appended);
    }
}

#[test]
fn mismatched_record_and_log_event_rejected_without_disk_changes() {
    for initialized in [false, true] {
        for mismatch in ["usage", "identity", "kind", "path"] {
            let (dir, store) = seed(json!({"cmd": "keep"}));
            if initialized {
                store
                    .account_event(&record("mismatch", "execution", "first", 3))
                    .unwrap();
            }
            let entry = record("mismatch", "execution", "next", 9);
            let mut other = entry.clone();
            match mismatch {
                "usage" => other.usage.usage.prompt_tokens = Some(10),
                "identity" => other.corr_id = other.corr_id.with_run("other"),
                "kind" => other.kind = UsageRecordKind::ReportedAggregate,
                "path" => other.stage_path = "other/agent".into(),
                _ => unreachable!(),
            }
            drop(super::super::state::acquire_lock(&dir.path().join("state.json")).unwrap());
            let snapshot = || {
                let mut files: Vec<_> = std::fs::read_dir(dir.path())
                    .unwrap()
                    .map(|entry| {
                        let entry = entry.unwrap();
                        (entry.file_name(), std::fs::read(entry.path()).unwrap())
                    })
                    .collect();
                files.sort();
                files
            };
            let before = snapshot();
            assert!(
                store
                    .native_accounting_event(&entry, &log_line(&other))
                    .is_err(),
                "{mismatch}"
            );
            assert_eq!(snapshot(), before, "{mismatch}");
        }
    }
}

#[test]
fn initial_baseline_checkpoint_then_fsynced_log_recovers_before_projections() {
    use std::io::Write;
    let initial = json!({"cmd": "keep", "token_usage": {"prompt_tokens": 40, "turns": 3}});
    let (dir, store) = seed(initial.clone());
    let legacy = "{\"stage\":\"cmd\",\"prompt_tokens\":40,\"turns\":3}\n";
    std::fs::write(dir.path().join("token_usage.jsonl"), legacy).unwrap();
    store.recover_native_accounting().unwrap();
    assert_eq!(checkpoint_records(dir.path()), 0);
    let pending = record("first-append", "execution", "pending", 9);
    let log = log_line(&pending);
    let mut file = std::fs::File::create(dir.path().join("log")).unwrap();
    file.write_all(&log).unwrap();
    file.sync_all().unwrap();
    std::fs::File::open(dir.path()).unwrap().sync_all().unwrap();
    drop(file);
    let mut expected = initial.clone();
    expected["usage_revision"] = json!(0);
    assert_eq!(read_json(dir.path(), "state.json"), expected);
    assert_eq!(
        std::fs::read_to_string(dir.path().join("token_usage.jsonl")).unwrap(),
        legacy
    );
    for _ in 0..2 {
        let reopened = FileSystemStateStore::from_path(dir.path().to_path_buf());
        reopened.recover_native_accounting().unwrap();
        assert_eq!(totals(dir.path()), json!({"prompt_tokens": 49, "turns": 4}));
        assert_eq!(rows(dir.path()).len(), 2);
        assert_eq!(rows(dir.path())[0]["prompt_tokens"], 40);
        assert_eq!(rows(dir.path())[1]["prompt_tokens"], 9);
        assert_eq!(checkpoint_records(dir.path()), 1);
        assert_eq!(read_json(dir.path(), "state.json")["cmd"], "keep");
        assert_eq!(std::fs::read(dir.path().join("log")).unwrap(), log);
    }
}

#[test]
fn malformed_usage_log_record_does_not_rewrite_projections() {
    let (dir, store) = seed(json!({"cmd": "keep"}));
    store
        .account_event(&record("malformed", "execution", "first", 3))
        .unwrap();
    let files = ["state.json", "usage_checkpoint.json", "token_usage.jsonl"];
    let before = files.map(|name| std::fs::read(dir.path().join(name)).unwrap());
    let mut log = std::fs::read(dir.path().join("log")).unwrap();
    let mut malformed = record("malformed", "execution", "invalid", 9);
    malformed.usage.request_id.clear();
    log.extend_from_slice(&log_line(&malformed));
    std::fs::write(dir.path().join("log"), &log).unwrap();
    assert!(store.recover_native_accounting().is_err());
    for (name, bytes) in files.iter().zip(before) {
        assert_eq!(std::fs::read(dir.path().join(name)).unwrap(), bytes);
    }
    assert_eq!(std::fs::read(dir.path().join("log")).unwrap(), log);
}

#[test]
fn recovery_imports_old_journal_and_wal_filenames_once() {
    let (dir, store) = seed(json!({"cmd": "keep", "token_usage": {"prompt_tokens": 40}}));
    let legacy = "{\"stage\":\"legacy\",\"prompt_tokens\":40}\n";
    let first = record("old-import", "execution", "first", 9);
    let next = record("old-import", "execution", "next", 3);
    let journal =
        json!({"baseline": {"prompt_tokens": 40}, "legacy_rows": legacy, "records": [first]})
            .to_string();
    let wal = format!(
        "{}\n{}\n",
        serde_json::to_string(&first).unwrap(),
        serde_json::to_string(&next).unwrap()
    );
    std::fs::write(dir.path().join("native_accounting.json"), &journal).unwrap();
    std::fs::write(dir.path().join("native_accounting.jsonl"), &wal).unwrap();
    for _ in 0..2 {
        store.recover_native_accounting().unwrap();
        assert_eq!(totals(dir.path()), json!({"prompt_tokens": 52, "turns": 2}));
        assert_eq!(rows(dir.path()).len(), 2);
        assert_eq!(rows(dir.path())[1]["prompt_tokens"], 12);
        assert_eq!(checkpoint_records(dir.path()), 2);
        assert_eq!(read_json(dir.path(), "state.json")["cmd"], "keep");
        assert!(!dir.path().join("native_accounting.json").exists());
        assert!(!dir.path().join("native_accounting.jsonl").exists());
        let files = ["state.json", "token_usage.jsonl", "usage_checkpoint.json"];
        let before = files.map(|name| std::fs::read(dir.path().join(name)).unwrap());
        store.recover_native_accounting().unwrap();
        for (name, bytes) in files.iter().zip(before) {
            assert_eq!(std::fs::read(dir.path().join(name)).unwrap(), bytes);
        }
    }
}

#[test]
fn recovery_retries_interrupted_migration_cleanup() {
    let (dir, store) = seed(json!({}));
    store.recover_native_accounting().unwrap();
    let mut checkpoint = read_json(dir.path(), "usage_checkpoint.json");
    checkpoint["migration_cleanup"] = json!(["native_accounting.json", "native_accounting.jsonl"]);
    std::fs::write(
        dir.path().join("usage_checkpoint.json"),
        checkpoint.to_string(),
    )
    .unwrap();
    // One deletion completed before the crash; the other still needs retrying.
    std::fs::write(dir.path().join("native_accounting.jsonl"), "old journal").unwrap();
    store.recover_native_accounting().unwrap();
    assert!(!dir.path().join("native_accounting.jsonl").exists());
    assert!(read_json(dir.path(), "usage_checkpoint.json")
        .get("migration_cleanup")
        .is_none());
    std::fs::write(dir.path().join("native_accounting.jsonl"), "unrelated").unwrap();
    store.recover_native_accounting().unwrap();
    assert_eq!(
        std::fs::read_to_string(dir.path().join("native_accounting.jsonl")).unwrap(),
        "unrelated"
    );
}

#[test]
fn recovery_skips_checkpointed_log_prefix_and_invalid_json_without_rewriting_log() {
    let (dir, store) = seed(json!({}));
    let first = record("offset", "execution", "first", 3);
    store.account_event(&first).unwrap();
    let checkpoint = read_json(dir.path(), "usage_checkpoint.json");
    let mut log = std::fs::read(dir.path().join("log")).unwrap();
    assert_eq!(checkpoint["log_offset"], log.len() as u64);
    // A conflicting record before the offset must not be replayed.
    let text = String::from_utf8(log.clone()).unwrap();
    let mut prefix = text
        .replace("\"prompt_tokens\":3", "\"prompt_tokens\":4")
        .into_bytes();
    assert_ne!(prefix, log);
    assert_eq!(prefix.len(), log.len());
    prefix.extend_from_slice(b"not-json\n");
    prefix.extend_from_slice(&log_line(&record("offset", "execution", "next", 9)));
    prefix.extend_from_slice(b"{\"torn\":");
    log = prefix;
    std::fs::write(dir.path().join("log"), &log).unwrap();
    for _ in 0..2 {
        store.recover_native_accounting().unwrap();
        assert_eq!(totals(dir.path()), json!({"prompt_tokens": 12, "turns": 2}));
        assert_eq!(rows(dir.path())[0]["prompt_tokens"], 12);
        assert_eq!(checkpoint_records(dir.path()), 2);
        assert_eq!(std::fs::read(dir.path().join("log")).unwrap(), log);
    }
}

#[test]
fn crash_window_recovery_preserves_log_bytes_and_descendant_stored_path() {
    let (dir, store) = seed(json!({"cmd": "keep"}));
    store.recover_native_accounting().unwrap();
    let mut pending = record("parent.group.1.child", "execution", "pending", 9);
    pending.stage_path = "outer/group/child/pipeline/agent".into();
    let log = log_line(&pending);
    {
        use std::io::Write;
        let mut file = std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(dir.path().join("log"))
            .unwrap();
        file.write_all(&log).unwrap();
        file.sync_all().unwrap();
    }
    let checkpoint = std::fs::read(dir.path().join("usage_checkpoint.json")).unwrap();
    for _ in 0..2 {
        // Simulate a crash after projections but before advancing the checkpoint.
        std::fs::write(dir.path().join("usage_checkpoint.json"), &checkpoint).unwrap();
        let reopened = FileSystemStateStore::from_path(dir.path().to_path_buf());
        reopened.recover_native_accounting().unwrap();
        assert_eq!(totals(dir.path()), json!({"prompt_tokens": 9, "turns": 1}));
        let projected = rows(dir.path());
        assert_eq!(projected.len(), 1);
        assert_eq!(projected[0]["stage"], "outer.group.child.pipeline.agent");
        assert_eq!(projected[0]["run_id"], "parent.group.1.child");
        assert_eq!(projected[0]["prompt_tokens"], 9);
        assert_eq!(checkpoint_records(dir.path()), 1);
        assert_eq!(
            read_json(dir.path(), "usage_checkpoint.json")["records"][0]["stage_path"],
            pending.stage_path
        );
        assert_eq!(std::fs::read(dir.path().join("log")).unwrap(), log);
        let files = [
            "state.json",
            "token_usage.jsonl",
            "usage_checkpoint.json",
            "log",
        ];
        let before = files.map(|name| std::fs::read(dir.path().join(name)).unwrap());
        reopened.account_event(&pending).unwrap();
        reopened.recover_native_accounting().unwrap();
        for (name, bytes) in files.iter().zip(before) {
            assert_eq!(std::fs::read(dir.path().join(name)).unwrap(), bytes);
        }
    }
}

#[test]
fn corruption_invalidates_warm_cache() {
    for (case, run, file, check_length) in [
        (
            "same_length_corrupt_checkpoint_edit_invalidates_warm_cache",
            "warm-checkpoint-same-length",
            "usage_checkpoint.json",
            true,
        ),
        (
            "corrupt_checkpoint_invalidates_warm_cache",
            "warm-checkpoint",
            "usage_checkpoint.json",
            false,
        ),
    ] {
        let (dir, store) = seed(json!({}));
        store
            .account_event(&record(run, "execution", "first", 3))
            .unwrap();
        store.recover_native_accounting().unwrap();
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
        assert!(store.recover_native_accounting().is_err(), "{case}");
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
        store.account_event(&record).unwrap();
    }
    let usage = store.outer_conversational_usage("session_chat").unwrap();
    assert_eq!(usage.prompt_tokens, Some(10));
    assert_eq!(usage.turns, 1);
}

#[test]
fn durable_dedup_survives_store_reopen() {
    let (dir, store) = seed(json!({"token_usage": {"prompt_tokens": 7}}));
    let first = record("dedup", "execution", "request-1", 11);
    store.account_event(&first).unwrap();
    let before = std::fs::read(dir.path().join("token_usage.jsonl")).unwrap();
    drop(store);
    let reopened = FileSystemStateStore::from_path(dir.path().to_path_buf());
    reopened.account_event(&first).unwrap();
    reopened.recover_native_accounting().unwrap();
    assert_eq!(totals(dir.path())["prompt_tokens"], 18);
    assert_eq!(
        std::fs::read(dir.path().join("token_usage.jsonl")).unwrap(),
        before
    );
    assert_eq!(checkpoint_records(dir.path()), 1);
    // Another request in the same model turn is not a duplicate.
    let second = record("dedup", "execution", "request-2", 3);
    reopened.account_event(&second).unwrap();
    assert_eq!(totals(dir.path())["prompt_tokens"], 21);
    assert_eq!(rows(dir.path()).len(), 1);
}

#[test]
fn request_id_conflicts_across_envelopes_without_charging_again() {
    let (dir, store) = seed(json!({}));
    let first = record("run", "execution", "unique-request", 11);
    store.account_event(&first).unwrap();
    drop(store);
    let store = FileSystemStateStore::from_path(dir.path().to_path_buf());
    let files = [
        "state.json",
        "usage_checkpoint.json",
        "token_usage.jsonl",
        "log",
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
        let error = store.account_event(&conflict).unwrap_err();
        assert!(error.to_string().contains("conflicting duplicate"));
        for (name, bytes) in files.iter().zip(&before) {
            assert_eq!(std::fs::read(dir.path().join(name)).unwrap(), *bytes);
        }
    }
    store.account_event(&first).unwrap();
    assert_eq!(totals(dir.path())["prompt_tokens"], 11);
}

#[test]
fn completed_unreported_request_counts_turn_without_inventing_tokens() {
    let (dir, store) = seed(json!({}));
    let mut entry = record("unreported", "execution", "request", 100);
    entry.usage.reported = false;
    entry.usage.usage.turns = 42;
    store.account_event(&entry).unwrap();
    assert_eq!(totals(dir.path()), json!({"turns": 1}));
    assert!(rows(dir.path())[0].get("prompt_tokens").is_none());
    let mut failed = record("unreported", "execution", "failed", 3);
    failed.usage.completed = false;
    failed.usage.usage.turns = 99;
    store.account_event(&failed).unwrap();
    let mut unreported_failure = record("unreported", "execution", "unreported-failure", 100);
    unreported_failure.usage.reported = false;
    unreported_failure.usage.completed = false;
    unreported_failure.usage.usage.turns = 99;
    store.account_event(&unreported_failure).unwrap();
    drop(store);
    let store = FileSystemStateStore::from_path(dir.path().to_path_buf());
    store.account_event(&entry).unwrap();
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
            dir.path().join("usage_checkpoint.json"),
            json!({
                "baseline": {"prompt_tokens": baseline},
                "legacy_rows": legacy, "records": [first.clone()], "log_offset": 0
            })
            .to_string(),
        )
        .unwrap();
        // Replay the duplicate directly, with neither projection committed.
        store.account_event(&first).unwrap();
        store
            .account_event(&record("interrupted", "execution", "next", 3))
            .unwrap();
        store.recover_native_accounting().unwrap();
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
    store.account_event(&first).unwrap();
    store.account_event(&first).unwrap();
    store
        .account_event(&record("local", "execution", "next", 2))
        .unwrap();
    store.recover_native_accounting().unwrap();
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
    let journal = read_json(dir.path(), "usage_checkpoint.json");
    assert_eq!(journal["records"][0]["stage_path"], "outer/inner");
    let source = receiver.try_recv().unwrap();
    let committed = receiver.try_recv().unwrap();
    assert!(matches!(source.kind(), EventKind::ModelCallUsage { .. }));
    assert_committed_snapshot(committed.kind(), dir.path());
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
            assert!(!matches!(event.kind(), EventKind::UsageCommitted { .. }));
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
    assert_committed_snapshot(committed.kind(), dir.path());
    assert_eq!(committed.corr_id(), &CorrId::new().with_run(run));
    assert!(committed.seq() > source.seq());
    let log = std::fs::read_to_string(dir.path().join("log")).unwrap();
    let persisted = crate::log_record::LogRecord::decode(log.trim_end()).unwrap();
    assert_eq!(persisted.corr_id, *source.corr_id());
    assert_eq!(persisted.seq, source.seq());
    assert_eq!(persisted.ts, source.ts().wall_millis());
    assert_eq!(
        serde_json::to_value(&persisted.event).unwrap(),
        serde_json::to_value(source.kind()).unwrap()
    );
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
                if matches!(event.kind(), EventKind::UsageCommitted { .. }) {
                    assert_eq!(event.corr_id(), &CorrId::new().with_run(run));
                    assert_committed_snapshot(event.kind(), dir.path());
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
    let journal = dir.path().join("usage_checkpoint.json");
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
        assert!(!matches!(event.kind(), EventKind::UsageCommitted { .. }));
    }
}

#[tokio::test]
async fn corrupt_journal_failure_is_visible_at_barrier() {
    let (dir, store) = seed(json!({"cmd": "unchanged"}));
    std::fs::write(dir.path().join("usage_checkpoint.json"), b"not-json").unwrap();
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
    let collector = AccountingCollector::start("accounting-interleaving", store.clone()).unwrap();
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
    // A run sharing only a string prefix is unrelated.
    let (prefix_subscriber, mut prefix_receiver) =
        crate::events::subscribe_run("accounting-interleaving");
    let foreign = record("accounting-interleaving-other", "left", "foreign", 100);
    emit_corr_event(
        &foreign.corr_id,
        EventKind::ModelCallUsage {
            usage: foreign.usage,
        },
    );
    collector.flush().await.unwrap();
    while let Ok(event) = prefix_receiver.try_recv() {
        assert_ne!(event.corr_id().run(), Some("accounting-interleaving-other"));
    }
    drop(prefix_subscriber);
    let summary = read_json(dir.path(), "state.json");
    assert_eq!(
        summary["token_usage"],
        json!({"prompt_tokens": 21, "turns": 4})
    );
    for key in ["cmd", "stage", "attempt"] {
        assert_eq!(summary[key], initial[key]);
    }
    let journal = read_json(dir.path(), "usage_checkpoint.json");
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
    let journal = read_json(dir.path(), "usage_checkpoint.json");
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

#[test]
fn stage_paths_derives_descendant_path_without_setup_for_both_kinds() {
    let paths = StagePaths::default();
    let corr = CorrId::new()
        .with_run("scope-test.group.1.child")
        .with_stage("pipeline.agent")
        .with_stage_run_id("execution");
    for kind in [UsageRecordKind::Request, UsageRecordKind::ReportedAggregate] {
        assert_eq!(paths.resolve(&corr, kind).unwrap(), "pipeline/agent");
    }
}

#[test]
fn stage_paths_uses_own_paths_and_isolates_aggregate_sources() {
    let paths = StagePaths::default();
    let run = "paths-join";
    let left = "paths-join.group.1.left";
    let right = "paths-join.group.1.right";
    paths.register_aggregate(run, "execution", "parent");
    paths.register_aggregate(left, "execution", "legacy/left");
    paths.register_aggregate(right, "execution", "legacy/right");
    for (source, request_path, aggregate_path) in [
        (run, "pipeline/agent", "parent"),
        (left, "pipeline/agent", "legacy/left"),
        (right, "pipeline/agent", "legacy/right"),
    ] {
        let corr = CorrId::new()
            .with_run(source)
            .with_stage("pipeline.agent")
            .with_stage_run_id("execution");
        assert_eq!(
            paths.resolve(&corr, UsageRecordKind::Request).unwrap(),
            request_path
        );
        assert_eq!(
            paths
                .resolve(&corr, UsageRecordKind::ReportedAggregate)
                .unwrap(),
            aggregate_path
        );
    }
}

#[test]
fn usage_revision_tracks_unique_requests_and_duplicates_return_current_snapshot() {
    let (dir, store) = seed(json!({"token_usage": {"prompt_tokens": 7}}));
    let first = record("revision", "execution", "first", 11);
    let initial = store.account_event(&first).unwrap();
    assert_eq!(initial.revision, Some(1));
    assert_eq!(initial.prompt_tokens, Some(18));
    assert_eq!(initial.turns, Some(1));
    assert_eq!(store.account_event(&first).unwrap(), initial);

    let second = record("revision", "execution", "second", 3);
    let current = store.account_event(&second).unwrap();
    assert_eq!(current.revision, Some(2));
    assert_eq!(current.prompt_tokens, Some(21));
    assert_eq!(current.turns, Some(2));
    assert_eq!(store.account_event(&first).unwrap(), current);
    assert_eq!(read_json(dir.path(), "state.json")["usage_revision"], 2);

    let conflict = record("revision", "execution", "first", 99);
    assert!(store.account_event(&conflict).is_err());
    assert_eq!(read_json(dir.path(), "state.json")["usage_revision"], 2);
    assert_eq!(store.account_event(&first).unwrap(), current);

    let projected_bytes = std::fs::read(dir.path().join("state.json")).unwrap();
    drop(store);
    let reopened = FileSystemStateStore::from_path(dir.path().to_path_buf());
    reopened.recover_native_accounting().unwrap();
    assert_eq!(store_snapshot(dir.path()), current);
    assert_eq!(
        std::fs::read(dir.path().join("state.json")).unwrap(),
        projected_bytes
    );
    assert_eq!(reopened.account_event(&first).unwrap(), current);
}

fn store_snapshot(dir: &Path) -> super::super::gremlin::RunUsage {
    super::super::gremlin::RunUsage::from_tree(read_json(dir, "state.json").as_object().unwrap())
}

#[test]
fn usage_revision_recovers_log_ahead_and_lost_projections_without_advancing_twice() {
    let (dir, store) = seed(json!({"token_usage": {"prompt_tokens": 40}}));
    let first = record("revision-recovery", "execution", "first", 9);
    store.account_event(&first).unwrap();
    store.recover_native_accounting().unwrap();
    let second = record("revision-recovery", "execution", "second", 3);
    use std::io::Write;
    std::fs::OpenOptions::new()
        .append(true)
        .open(dir.path().join("log"))
        .unwrap()
        .write_all(&log_line(&second))
        .unwrap();
    drop(store);

    // Neither summary nor stage projection survived, but the checkpoint and log did.
    std::fs::write(dir.path().join("state.json"), "{}").unwrap();
    std::fs::remove_file(dir.path().join("token_usage.jsonl")).unwrap();
    let reopened = FileSystemStateStore::from_path(dir.path().to_path_buf());
    reopened.recover_native_accounting().unwrap();
    let recovered = store_snapshot(dir.path());
    assert_eq!(recovered.revision, Some(2));
    assert_eq!(recovered.prompt_tokens, Some(52));
    assert_eq!(recovered.turns, Some(2));
    assert_eq!(rows(dir.path())[0]["prompt_tokens"], 12);

    reopened.recover_native_accounting().unwrap();
    assert_eq!(reopened.account_event(&first).unwrap(), recovered);
    assert_eq!(reopened.account_event(&second).unwrap(), recovered);
    let third = record("revision-recovery", "execution", "third", 1);
    assert_eq!(reopened.account_event(&third).unwrap().revision, Some(3));
}

#[test]
fn usage_revision_rebuilds_unique_record_count_ignoring_checkpoint_revision() {
    let (dir, store) = seed(json!({}));
    let first = record("old-checkpoint", "execution", "first", 9);
    let second = record("old-checkpoint", "execution", "second", 3);
    store.account_event(&first).unwrap();
    store.account_event(&second).unwrap();
    store.recover_native_accounting().unwrap();
    drop(store);
    let mut checkpoint = read_json(dir.path(), "usage_checkpoint.json");
    checkpoint["revision"] = json!(99);
    // Old checkpoints may contain duplicate records; they are not generations.
    let records = checkpoint["records"].as_array_mut().unwrap();
    records.push(records[0].clone());
    std::fs::write(
        dir.path().join("usage_checkpoint.json"),
        serde_json::to_vec(&checkpoint).unwrap(),
    )
    .unwrap();
    std::fs::write(dir.path().join("state.json"), "{}").unwrap();
    let reopened = FileSystemStateStore::from_path(dir.path().to_path_buf());
    reopened.recover_native_accounting().unwrap();
    let snapshot = reopened.account_event(&first).unwrap();
    assert_eq!(snapshot.revision, Some(2));
    assert_eq!(snapshot.prompt_tokens, Some(12));
    assert_eq!(checkpoint_records(dir.path()), 2);

    assert_eq!(
        reopened
            .account_event(&record("old-checkpoint", "execution", "third", 1))
            .unwrap()
            .revision,
        Some(3)
    );
}

#[test]
fn usage_revision_is_unknown_until_baseline_only_native_recovery() {
    let initial = json!({"token_usage": {"prompt_tokens": 7, "turns": 0}});
    let (dir, _store) = seed(initial.clone());
    let mut expected = store_snapshot(dir.path());
    assert_eq!(expected.revision, None);
    assert_eq!(expected.prompt_tokens, Some(7));
    expected.revision = Some(0);
    for _ in 0..2 {
        let reopened = FileSystemStateStore::from_path(dir.path().to_path_buf());
        reopened.recover_native_accounting().unwrap();
        assert_eq!(store_snapshot(dir.path()), expected);
        assert_eq!(
            read_json(dir.path(), "state.json")["token_usage"],
            initial["token_usage"]
        );
        assert_eq!(read_json(dir.path(), "state.json")["usage_revision"], 0);

        assert_eq!(checkpoint_records(dir.path()), 0);
        assert!(!dir.path().join("token_usage.jsonl").exists());
    }
    for revision in [json!(null), json!(-1), json!("2"), json!(1.5)] {
        let tree = json!({"usage_revision": revision});
        assert_eq!(
            super::super::gremlin::RunUsage::from_tree(tree.as_object().unwrap()).revision,
            None
        );
    }
}

fn assert_committed_snapshot(event: &EventKind, dir: &Path) {
    let EventKind::UsageCommitted { revision, usage } = event else {
        panic!("expected usage commit, got {event:?}");
    };
    let projected = store_snapshot(dir);
    assert!(revision.is_some());
    assert_eq!(*revision, projected.revision);
    assert_eq!(usage.as_ref(), Some(&projected));
}

#[tokio::test]
async fn committed_payload_tracks_each_projection_and_duplicate() {
    let run = "accounting-commit-snapshots";
    let (dir, store) = seed(json!({"token_usage": {"prompt_tokens": 7}}));
    let collector = AccountingCollector::start(run, Arc::new(store)).unwrap();
    let (_subscriber, mut receiver) = crate::events::subscribe_run(run);
    for (request, tokens, revision, total) in [
        ("first", 11, 1, 18),
        ("second", 3, 2, 21),
        ("first", 11, 2, 21),
    ] {
        let entry = record(run, "execution", request, tokens);
        emit_corr_event(
            &entry.corr_id,
            EventKind::ModelCallUsage { usage: entry.usage },
        );
        tokio::time::timeout(std::time::Duration::from_secs(5), async {
            loop {
                if let Recv::Event(event) = receiver.recv().await {
                    if matches!(event.kind(), EventKind::UsageCommitted { .. }) {
                        assert_committed_snapshot(event.kind(), dir.path());
                        let projected = store_snapshot(dir.path());
                        assert_eq!(projected.revision, Some(revision));
                        assert_eq!(projected.prompt_tokens, Some(total));
                        break;
                    }
                }
            }
        })
        .await
        .unwrap();
    }
    collector.flush().await.unwrap();
    assert!(receiver.try_recv().is_err());
}
