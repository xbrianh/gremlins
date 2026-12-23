use super::super::state::FileSystemStateStore;
use super::*;
use crate::events::emit_corr_event;
use crate::executor::accounting::journal::NativeJournal;
use crate::executor::accounting::projection::projection_path;
use crate::executor::gremlin::GremlinView;
use crate::executor::run_log::RunLog;
use crate::executor::state::contracts::{
    CheckpointWrite, StateStore, RUN_LOG_BLOB, TOKEN_USAGE_JSONL,
};
use crate::executor::state::memory_store::MemoryStore;
use crate::executor::test_harness::GremlinBuilder;
use serde_json::{json, Value};
use std::path::Path;

fn memory_seed(initial: &Value) -> Arc<MemoryStore> {
    let store = Arc::new(MemoryStore::default());
    let snapshot = store.read_checkpoint().unwrap();
    assert_eq!(
        store
            .replace_checkpoint(snapshot.version(), &serde_json::to_vec(initial).unwrap())
            .unwrap(),
        CheckpointWrite::Applied
    );
    store
}

fn seed(initial: Value) -> (tempfile::TempDir, Arc<FileSystemStateStore>) {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(dir.path().join("state.json"), initial.to_string()).unwrap();
    let store = Arc::new(FileSystemStateStore::from_path(dir.path().to_path_buf()));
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
        corr_id: CorrId::new()
            .with_run(run)
            .with_stage("pipeline.agent")
            .with_stage_run_id(execution)
            .with_turn(1),
        usage: serde_json::from_value(json!({
            "request_id": request, "provider": "test", "model": "test",
            "agent_id": "agent", "request_kind": "", "reported": true,
            "completed": true, "raw": {},
            "usage": {"prompt_tokens": tokens, "turns": 1}
        }))
        .unwrap(),
    }
}

fn fixture_block_on<T: Send>(future: impl std::future::Future<Output = T> + Send) -> T {
    std::thread::scope(|scope| {
        scope
            .spawn(|| tokio::runtime::Runtime::new().unwrap().block_on(future))
            .join()
            .unwrap()
    })
}

trait AccountingEventFixture {
    fn account_event(&self, entry: &UsageRecord) -> Result<crate::usage::RunUsage, StateError>;
    fn account_line(
        &self,
        entry: &UsageRecord,
        line: &[u8],
    ) -> Result<crate::usage::RunUsage, StateError>;
    fn recover_usage(&self) -> Result<crate::usage::RunUsage, StateError>;
}

impl AccountingEventFixture for Arc<dyn StateStore + Send + Sync> {
    fn account_event(&self, entry: &UsageRecord) -> Result<crate::usage::RunUsage, StateError> {
        self.account_line(entry, &log_line(entry))
    }

    fn account_line(
        &self,
        entry: &UsageRecord,
        line: &[u8],
    ) -> Result<crate::usage::RunUsage, StateError> {
        fixture_block_on(async {
            let mut journal = NativeJournal::load(self.clone()).await?;
            let accepted = journal.prepare(self.clone(), entry, line).await?;
            if accepted {
                let log = RunLog::start(self.clone(), entry.corr_id.run().unwrap().into(), None);
                let appended = log.durable_append(line.to_vec()).await;
                let closed = log.close().await;
                appended?;
                closed?;
            }
            journal
                .project(
                    self.clone(),
                    true,
                    accepted.then_some(entry.usage.request_id.as_str()),
                )
                .await
        })
    }

    fn recover_usage(&self) -> Result<crate::usage::RunUsage, StateError> {
        fixture_block_on(async {
            NativeJournal::load(self.clone())
                .await?
                .project(self.clone(), true, None)
                .await
        })
    }
}

impl AccountingEventFixture for Arc<FileSystemStateStore> {
    fn account_event(&self, entry: &UsageRecord) -> Result<crate::usage::RunUsage, StateError> {
        let store: Arc<dyn StateStore + Send + Sync> = self.clone();
        store.account_event(entry)
    }

    fn account_line(
        &self,
        entry: &UsageRecord,
        line: &[u8],
    ) -> Result<crate::usage::RunUsage, StateError> {
        let store: Arc<dyn StateStore + Send + Sync> = self.clone();
        store.account_line(entry, line)
    }

    fn recover_usage(&self) -> Result<crate::usage::RunUsage, StateError> {
        let store: Arc<dyn StateStore + Send + Sync> = self.clone();
        store.recover_usage()
    }
}

struct LedgerFixture {
    writer: Arc<dyn StateStore + Send + Sync>,
    id: String,
    pin: super::super::state::AttemptPin,
}

impl LedgerFixture {
    fn view(&self) -> GremlinView {
        assert_eq!(super::super::state::AttemptPin::select(&self.id), self.pin);
        GremlinView::from(&self.id).unwrap()
    }

    fn tree_snapshot(&self) -> impl PartialEq + std::fmt::Debug {
        self.pin.tree_snapshot()
    }

    fn replace_summary(&self, mut initial: Value) {
        use super::super::state::contracts::CheckpointWrite;
        let checkpoint = self.writer.read_checkpoint().unwrap();
        let raw = checkpoint.decode_object().unwrap();
        assert_eq!(
            raw.get("id").and_then(Value::as_str),
            Some(self.id.as_str())
        );
        initial["id"] = json!(self.id);
        assert_eq!(
            self.writer
                .replace_checkpoint(checkpoint.version(), &serde_json::to_vec(&initial).unwrap())
                .unwrap(),
            CheckpointWrite::Applied
        );
    }

    fn usage_revision(&self) -> u64 {
        self.writer
            .read_checkpoint()
            .unwrap()
            .decode_object()
            .unwrap()["usage_revision"]
            .as_u64()
            .unwrap()
    }

    fn account_event(&self, entry: &UsageRecord) -> crate::usage::RunUsage {
        self.writer.account_event(entry).unwrap()
    }

    fn recover_usage(&self) {
        self.writer.recover_usage().unwrap();
    }

    fn log_bytes(&self) -> Vec<u8> {
        self.writer
            .read_blob(super::super::state::contracts::RUN_LOG_BLOB)
            .unwrap()
    }

    fn overwrite_log(&self, bytes: &[u8]) {
        self.pin.overwrite_accounting_log(bytes);
    }

    fn remove_log(&self) {
        self.pin.remove_accounting_log();
    }

    fn journal_checkpoint(&self) -> Value {
        serde_json::from_slice(&self.pin.accounting_checkpoint_bytes()).unwrap()
    }

    fn overwrite_journal_checkpoint(&self, bytes: &[u8]) {
        self.pin.overwrite_accounting_checkpoint(bytes);
    }

    fn remove_journal_checkpoint(&self) {
        self.pin.remove_accounting_checkpoint();
    }

    fn overwrite_rows(&self, bytes: &[u8]) {
        self.pin.overwrite_accounting_rows(bytes);
    }
}

fn with_ledger_seed(initial: Value, body: impl FnOnce(LedgerFixture)) {
    let (_sandbox, gremlin) = GremlinBuilder::new([]).random_id().build();
    let id = gremlin.id.to_string();
    let pin = super::super::state::AttemptPin::select(&id);
    let (writer, selected_pin) = super::super::state::AttemptPin::accounting_writer(&id);
    assert_eq!(pin, selected_pin);
    let fixture = LedgerFixture { writer, id, pin };
    fixture.replace_summary(initial);
    body(fixture);
}

fn ledger_files(dir: &Path) -> std::collections::BTreeMap<String, Vec<u8>> {
    std::fs::read_dir(dir)
        .unwrap()
        .map(Result::unwrap)
        .filter(|entry| entry.file_type().unwrap().is_file())
        .map(|entry| {
            (
                entry.file_name().to_string_lossy().into_owned(),
                std::fs::read(entry.path()).unwrap(),
            )
        })
        .collect()
}

#[test]
fn usage_ledger_reads_checkpoint_and_log_tail_without_writes() {
    with_ledger_seed(json!({"token_usage":{"prompt_tokens":9999}}), |fixture| {
        let first = record("run", "one", "first", 7);
        fixture.account_event(&first);
        fixture.recover_usage();
        let second = record("run", "two", "second", 11);
        let skipped = record("run", "pre-offset", "not-in-checkpoint", 1000);
        let mut bytes = log_line(&skipped);
        bytes.extend(log_line(&first));
        bytes.extend(log_line(&second));
        bytes.extend(log_line(&second));
        bytes.extend(b"not json\n{\"event\":{\"type\":\"unrelated\"}}\n");
        let tail = record("run", "three", "tail", 100);
        let tail_line = log_line(&tail);
        bytes.extend(&tail_line[..tail_line.len() - 1]);
        fixture.overwrite_log(&bytes);
        // The distinct pre-offset record is absent from the checkpoint: replaying from zero
        // would incorrectly add 1000 tokens, even with request deduplication.
        let mut checkpoint = fixture.journal_checkpoint();
        assert_eq!(checkpoint["records"].as_array().unwrap().len(), 1);
        assert_eq!(checkpoint["records"][0]["usage"]["request_id"], "first");
        checkpoint["log_offset"] = json!(log_line(&skipped).len() + log_line(&first).len());
        fixture.overwrite_journal_checkpoint(checkpoint.to_string().as_bytes());
        fixture.overwrite_rows(b"invalid projection");
        fixture.replace_summary(json!({"token_usage":"invalid summary"}));
        let before = fixture.tree_snapshot();
        let view = fixture.view();
        let ledger = view.usage_ledger().unwrap();
        assert_eq!(ledger.revision(), 2);
        let total = ledger.totals(&[CorrId::new().with_run("run")]);
        assert_eq!(total.prompt_tokens, Some(18));
        assert_eq!(total.turns, Some(2));
        assert_eq!(fixture.tree_snapshot(), before);
        fixture.overwrite_log(&[bytes, b"\n".to_vec()].concat());
        assert_eq!(view.usage_ledger().unwrap().revision(), 3);
        assert_eq!(ledger.revision(), 2, "snapshot is immutable");
    });
}

#[test]
fn usage_ledger_prefix_union_and_native_counter_semantics() {
    with_ledger_seed(json!({"status":"running"}), |fixture| {
        let mut first = record("run", "one", "first", 0);
        first.corr_id = first.corr_id.with_stage("inspect.left");
        first.usage.usage.turns = 9;
        let mut second = record("run", "two", "second", 13);
        second.corr_id = second.corr_id.with_stage("inspect.right");
        second.usage.usage.turns = 4;
        let mut failed = record("run", "three", "failed", 999);
        failed.corr_id = failed.corr_id.with_stage("inspection");
        failed.usage.reported = false;
        failed.usage.completed = false;
        let bytes: Vec<u8> = [&first, &second, &failed]
            .into_iter()
            .flat_map(log_line)
            .collect();
        fixture.overwrite_log(&bytes);
        let ledger = fixture.view().usage_ledger().unwrap();
        let prefix = CorrId::new().with_run("run").with_stage("inspect");
        let total = ledger.totals(&[prefix.clone(), first.corr_id.clone(), prefix]);
        assert_eq!(total.revision, 3);
        assert_eq!(total.prompt_tokens, Some(13));
        assert_eq!(total.completion_tokens, None);
        assert_eq!(total.turns, Some(2));
        let zero = ledger.totals(&[first.corr_id]);
        assert_eq!(zero.prompt_tokens, Some(0));
        let failed = ledger.totals(&[failed.corr_id]);
        assert_eq!(failed.prompt_tokens, None);
        assert_eq!(failed.turns, Some(0));
        for prefixes in [vec![], vec![CorrId::new().with_run("other")]] {
            assert_eq!(
                ledger.totals(&prefixes),
                crate::usage::RunUsage {
                    revision: 3,
                    ..Default::default()
                }
            );
        }
    });
}

#[test]
fn usage_ledger_stage_totals_require_exact_run_or_attached_descendant() {
    with_ledger_seed(json!({"status":"running"}), |fixture| {
        for (run, stage, tokens) in [
            ("run", "inspect", 2),
            ("run", "inspect.plan", 3),
            ("run", "inspection", 100),
            ("run.sibling", "inspect", 1000),
            ("run.attached", "unrelated", 7),
            ("run.attached.nested", "inspect", 11),
            ("run.attached-other", "inspect", 10000),
        ] {
            let mut entry = record(run, run, &format!("{run}:{stage}"), tokens);
            entry.corr_id = entry.corr_id.with_stage(stage);
            fixture.account_event(&entry);
        }
        let ledger = fixture.view().usage_ledger().unwrap();
        let direct = ledger.totals_for_stage("run", "inspect", &[]);
        assert_eq!(direct.revision, 7);
        assert_eq!(direct.prompt_tokens, Some(5));
        assert_eq!(direct.turns, Some(2));
        let attached = CorrId::new().with_run("run.attached");
        let nested = CorrId::new().with_run("run.attached.nested");
        let total =
            ledger.totals_for_stage("run", "inspect", &[attached.clone(), nested, attached]);
        assert_eq!(total.revision, 7);
        assert_eq!(total.prompt_tokens, Some(23));
        assert_eq!(total.turns, Some(4));
        assert_eq!(total.completion_tokens, None);
        // General prefix totals still include descendant runs with the same stage.
        assert_eq!(
            ledger
                .totals(&[CorrId::new().with_run("run").with_stage("inspect")])
                .prompt_tokens,
            Some(11016)
        );
    });
}

#[test]
fn usage_ledger_real_store_inspect_failures_child_and_torn_tail() {
    with_ledger_seed(json!({"status":"running"}), |fixture| {
        let mut plan = record("run", "plan", "plan-request", 7);
        plan.corr_id = plan.corr_id.with_stage("inspect.plan");
        plan.usage.usage.completion_tokens = Some(0);
        let mut reported = record("run", "investigate", "reported-failure", 11);
        reported.corr_id = reported.corr_id.with_stage("inspect.investigate");
        reported.usage.completed = false;
        let mut unreported = record("run", "investigate", "unreported-failure", 999);
        unreported.corr_id = unreported.corr_id.with_stage("inspect.investigate");
        unreported.usage.reported = false;
        unreported.usage.completed = false;
        let mut child = record("run.verify.1.left", "check", "child-request", 13);
        child.corr_id = child.corr_id.with_stage("check");
        for entry in [&plan, &reported, &unreported, &child] {
            fixture.account_event(entry);
        }

        let view = fixture.view();
        let before = fixture.tree_snapshot();
        let ledger = view.usage_ledger().unwrap();
        let revision = fixture.usage_revision();
        assert_eq!(revision, 4);
        assert_eq!(ledger.revision(), revision);
        let run = CorrId::new().with_run("run");
        let inspect = run.clone().with_stage("inspect");
        let inspected = ledger.totals(std::slice::from_ref(&inspect));
        assert_eq!(inspected.prompt_tokens, Some(18));
        assert_eq!(inspected.completion_tokens, Some(0));
        assert_eq!(inspected.turns, Some(1));
        assert_eq!(
            ledger.totals(&[plan.corr_id.clone()]).prompt_tokens,
            Some(7)
        );
        let failed = ledger.totals(&[reported.corr_id.clone()]);
        assert_eq!(failed.prompt_tokens, Some(11));
        assert_eq!(failed.turns, Some(0));
        let checked = ledger.totals(&[run.clone().with_stage("check")]);
        assert_eq!(checked.prompt_tokens, Some(13));
        assert_eq!(checked.turns, Some(1));
        let exec = ledger.totals(&[run.clone().with_stage("exec")]);
        assert_eq!(exec.prompt_tokens, None);
        assert_eq!(exec.completion_tokens, None);
        assert_eq!(exec.turns, None);
        let total = ledger.totals(std::slice::from_ref(&run));
        assert_eq!(total.prompt_tokens, Some(31));
        assert_eq!(total.completion_tokens, Some(0));
        assert_eq!(total.turns, Some(2));
        assert_eq!(
            ledger.totals(&[
                run.clone(),
                inspect,
                plan.corr_id.clone(),
                child.corr_id.clone(),
                run.clone(),
            ]),
            total
        );
        assert_eq!(fixture.tree_snapshot(), before);

        fixture.account_event(&reported);
        let duplicate_revision = fixture.usage_revision();
        assert_eq!(duplicate_revision, revision);
        let duplicate = view.usage_ledger().unwrap();
        assert_eq!(duplicate.revision(), duplicate_revision);
        assert_eq!(duplicate.totals(std::slice::from_ref(&run)), total);

        let mut bytes = fixture.log_bytes();
        let tail = log_line(&record("run", "tail", "torn-request", 100));
        bytes.extend_from_slice(&tail[..tail.len() - 1]);
        fixture.overwrite_log(&bytes);
        let before_tail_read = fixture.tree_snapshot();
        let torn = view.usage_ledger().unwrap();
        assert_eq!(torn.revision(), duplicate_revision);
        assert_eq!(torn.totals(std::slice::from_ref(&run)), total);
        assert_eq!(fixture.tree_snapshot(), before_tail_read);
        assert_eq!(fixture.log_bytes(), bytes);

        // A separate writer commits after this view was opened. The same view must
        // read the new journal revision and totals, without mutating old snapshots.
        let next = record("run", "next", "next-request", 17);
        let committed = fixture.account_event(&next);
        let before_live_read = fixture.tree_snapshot();
        let live = view.usage_ledger().unwrap();
        assert_eq!(committed.revision, revision + 1);
        assert_eq!(live.revision(), committed.revision);
        assert_eq!(live.totals(std::slice::from_ref(&run)), committed);
        assert_eq!(committed.prompt_tokens, Some(48));
        assert_eq!(committed.turns, Some(3));
        assert_eq!(ledger.revision(), revision);
        assert_eq!(ledger.totals(&[run]), total);
        assert_eq!(fixture.tree_snapshot(), before_live_read);
    });
}

#[test]
fn usage_ledger_checkpoint_only_and_log_only_agree() {
    with_ledger_seed(json!({"status":"running"}), |fixture| {
        let mut entry = record("run.child", "execution", "request", 3);
        entry.usage.usage.completion_tokens = Some(5);
        entry.usage.usage.reasoning_tokens = Some(2);
        entry.usage.usage.cached_input_tokens = Some(1);
        entry.usage.usage.cache_creation_input_tokens = Some(4);
        fixture.account_event(&entry);
        fixture.recover_usage();
        let view = fixture.view();
        let prefix = CorrId::new().with_run("run");
        let expected = view
            .usage_ledger()
            .unwrap()
            .totals(std::slice::from_ref(&prefix));
        assert_eq!(expected.prompt_tokens, Some(3));
        assert_eq!(expected.completion_tokens, Some(5));
        assert_eq!(expected.reasoning_tokens, Some(2));
        assert_eq!(expected.cached_input_tokens, Some(1));
        assert_eq!(expected.cache_creation_input_tokens, Some(4));
        let log = fixture.log_bytes();
        fixture.remove_log();
        assert_eq!(
            view.usage_ledger()
                .unwrap()
                .totals(std::slice::from_ref(&prefix)),
            expected
        );
        fixture.overwrite_log(&log);
        fixture.remove_journal_checkpoint();
        assert_eq!(view.usage_ledger().unwrap().totals(&[prefix]), expected);
        assert_eq!(
            view.usage_ledger()
                .unwrap()
                .totals(&[CorrId::new().with_run("ru")])
                .prompt_tokens,
            None
        );
        assert_eq!(
            view.usage_ledger()
                .unwrap()
                .totals(&[CorrId::new().with_stage_run_id("other")])
                .prompt_tokens,
            None
        );
    });
}

#[test]
fn usage_ledger_empty_legacy_store_ignores_derived_totals() {
    with_ledger_seed(
        json!({"usage_revision":42,"token_usage":{"prompt_tokens":900}}),
        |fixture| {
            fixture.overwrite_rows(b"legacy\n");
            let before = fixture.tree_snapshot();
            let ledger = fixture.view().usage_ledger().unwrap();
            assert_eq!(ledger.revision(), 0);
            assert_eq!(ledger.totals(&[CorrId::new()]), Default::default());
            assert_eq!(fixture.tree_snapshot(), before);
        },
    );
}

#[test]
fn usage_ledger_rejects_conflicts_malformed_records_and_corrupt_checkpoint() {
    for case in ["conflict", "malformed", "checkpoint", "overflow"] {
        with_ledger_seed(json!({"status":"running"}), |fixture| {
            let first = record("run", "one", "first", 7);
            fixture.account_event(&first);
            fixture.recover_usage();
            let offset = fixture.journal_checkpoint()["log_offset"].as_u64().unwrap() as usize;
            let mut log = vec![b' '; offset];
            match case {
                "checkpoint" => fixture.overwrite_journal_checkpoint(b"broken"),
                "malformed" => {
                    log.extend(b"{\"event\":{\"type\":\"model_call_usage\"}}\n");
                    fixture.overwrite_log(&log);
                }
                _ => {
                    let second = record(
                        "run",
                        "one",
                        if case == "conflict" {
                            "first"
                        } else {
                            "second"
                        },
                        if case == "conflict" { 8 } else { u64::MAX },
                    );
                    log.extend(log_line(&second));
                    fixture.overwrite_log(&log);
                }
            }
            let before = fixture.tree_snapshot();
            assert!(fixture.view().usage_ledger().is_err(), "{case}");
            assert_eq!(fixture.tree_snapshot(), before, "{case}");
        });
    }
}

#[test]
fn shared_execution_projects_each_corr_path_independently_of_record_order() {
    let mut expected = None;
    for reverse in [false, true] {
        let (dir, store) = seed(json!({}));
        let mut left = record("run", "shared", "left", 7);
        left.corr_id = left.corr_id.with_stage("inspect.left");
        let mut right = record("run", "shared", "right", 11);
        right.corr_id = right.corr_id.with_stage("inspect.right");
        let entries = if reverse {
            [right, left]
        } else {
            [left, right]
        };
        for entry in entries {
            store.account_event(&entry).unwrap();
        }
        let projected = rows(dir.path());
        assert_eq!(projected.len(), 2);
        for (row, stage, tokens) in [
            (&projected[0], "inspect.left", 7),
            (&projected[1], "inspect.right", 11),
        ] {
            assert_eq!(row["stage"], stage);
            assert_eq!(row["run_id"], "run");
            assert_eq!(row["stage_run_id"], "shared");
            assert_eq!(row["prompt_tokens"], tokens);
        }
        assert_eq!(totals(dir.path()), json!({"prompt_tokens": 18, "turns": 2}));
        let before = std::fs::read(dir.path().join("token_usage.jsonl")).unwrap();
        if let Some(expected) = &expected {
            assert_eq!(&before, expected);
        }
        std::fs::remove_file(dir.path().join("usage_checkpoint.json")).unwrap();
        Arc::new(FileSystemStateStore::from_path(dir.path().to_path_buf()))
            .recover_usage()
            .unwrap();
        assert_eq!(
            std::fs::read(dir.path().join("token_usage.jsonl")).unwrap(),
            before
        );
        assert_eq!(totals(dir.path()), json!({"prompt_tokens": 18, "turns": 2}));
        expected = Some(before);
    }
}

#[tokio::test]
async fn descendant_usage_is_journaled_and_committed_without_setup() {
    let run = "gr-no-setup";
    let nested = "gr-no-setup.group.1.scout.inner.1.worker";
    let (dir, store) = seed(json!({}));
    let collector = AccountingCollector::start(
        run,
        store.clone(),
        RunLog::start(store, run.to_string(), None),
    )
    .unwrap();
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
    assert!(journal["records"][0].get("stage_path").is_none());
    let log = read_json(dir.path(), "log");
    assert!(log.get("accounting_stage_path").is_none());
}

#[tokio::test]
async fn descendant_capture_is_live_isolated_and_resume_stable() {
    let run = "gr-a";
    let child = "gr-a.group.1.scout";
    let nested = "gr-a.group.1.scout.inner.1.worker";
    let (dir, store) = seed(json!({}));
    let (child_dir, child_store) = seed(json!({}));
    let collector = AccountingCollector::start(
        run,
        store.clone(),
        RunLog::start(store, run.to_string(), None),
    )
    .unwrap();
    let own = AccountingCollector::start(
        child,
        child_store.clone(),
        RunLog::start(child_store, child.to_string(), None),
    )
    .unwrap();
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
        EventKind::ModelCallUsage {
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
    for source in [child, nested] {
        let entry = logged
            .iter()
            .find(|entry| entry["corr_id"].as_str().unwrap().contains(source))
            .unwrap();
        assert!(entry.get("accounting_stage_path").is_none());
        assert!(entry["ts"].as_u64().unwrap() > 0);
        assert!(entry["seq"].as_u64().is_some());
    }
    drop(collector);
    let log = std::fs::read(dir.path().join("log")).unwrap();
    let resumed = AccountingCollector::start(
        run,
        Arc::new(FileSystemStateStore::from_path(dir.path().to_path_buf())).clone(),
        RunLog::start(
            Arc::new(FileSystemStateStore::from_path(dir.path().to_path_buf())),
            run.to_string(),
            None,
        ),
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
        EventKind::ModelCallUsage {
            usage: grandchild.usage,
        },
    );
    resumed.flush().await.unwrap();
    assert_eq!(totals(dir.path())["prompt_tokens"], 30);
    assert_eq!(checkpoint_records(dir.path()), 2);
    assert_eq!(rows(dir.path()), projected);
    assert_eq!(std::fs::read(dir.path().join("log")).unwrap(), log);
}

#[test]
fn projection_path_requires_stage_and_execution_identity() {
    assert!(projection_path(
        &CorrId::new()
            .with_run("path-test")
            .with_stage_run_id("execution"),
    )
    .is_err());
    assert!(projection_path(
        &CorrId::new()
            .with_run("path-test")
            .with_stage("pipeline.agent"),
    )
    .is_err());
    let unregistered = CorrId::new()
        .with_run("path-test")
        .with_stage("pipeline.agent")
        .with_stage_run_id("other-execution");
    assert_eq!(projection_path(&unregistered).unwrap(), "pipeline/agent");
}

#[tokio::test]
async fn collector_is_shared_by_exact_run_until_last_owner_drops() {
    let (_dir, store) = seed(json!({}));
    let run = "accounting-owned.child";
    let log = RunLog::start(store.clone(), run.to_string(), None);
    let first = AccountingCollector::start(run, store.clone(), log.clone()).unwrap();
    let second = AccountingCollector::start(run, store.clone(), log.clone()).unwrap();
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
    let replacement = AccountingCollector::start(run, store.clone(), log.clone()).unwrap();
    replacement.flush().await.unwrap();
    log.close().await.unwrap();
}

fn log_line(entry: &UsageRecord) -> Vec<u8> {
    let event = EventKind::ModelCallUsage {
        usage: entry.usage.clone(),
    };
    let dispatch = gremlins_magic_bus::DispatchEvent::new(entry.corr_id.clone(), event)
        .with_context(gremlins_magic_bus::EventContext {
            model: Some("test-model".into()),
            task_kind: Some("test-task".into()),
        });
    crate::log_record::encode_usage_line(&dispatch)
        .unwrap()
        .into_bytes()
}

#[test]
fn checkpoint_deletion_recovers_corr_derived_projections_byte_exactly() {
    let (dir, store) = seed(json!({"id": "mixed-parent", "cmd": "keep"}));
    store.recover_usage().unwrap();
    let mut pending = record("mixed-parent.child", "execution", "pending", 7);
    pending.corr_id = pending.corr_id.with_stage("inspect.plan");
    let log = log_line(&pending);
    std::fs::write(dir.path().join("log"), &log).unwrap();

    let reopened = Arc::new(FileSystemStateStore::from_path(dir.path().to_path_buf()));
    reopened.recover_usage().unwrap();
    assert_eq!(totals(dir.path()), json!({"prompt_tokens": 7, "turns": 1}));
    assert_eq!(read_json(dir.path(), "state.json")["cmd"], "keep");
    let projected = rows(dir.path());
    assert_eq!(projected.len(), 1);
    let journal = read_json(dir.path(), "usage_checkpoint.json");
    assert_eq!(checkpoint_records(dir.path()), 1);
    assert_eq!(projected[0]["stage"], "inspect.plan");
    assert_eq!(projected[0]["run_id"], "mixed-parent.child");
    assert_eq!(projection_path(&pending.corr_id).unwrap(), "inspect/plan");
    assert!(journal["records"][0].get("stage_path").is_none());
    let logged: Value = serde_json::from_slice(&log).unwrap();
    assert!(logged.get("accounting_stage_path").is_none());
    let files = ["state.json", "token_usage.jsonl", "usage_checkpoint.json"];
    let before = files.map(|name| std::fs::read(dir.path().join(name)).unwrap());
    std::fs::remove_file(dir.path().join("usage_checkpoint.json")).unwrap();
    let recovered = Arc::new(FileSystemStateStore::from_path(dir.path().to_path_buf()));
    recovered.recover_usage().unwrap();
    for (name, bytes) in files.iter().zip(before) {
        assert_eq!(std::fs::read(dir.path().join(name)).unwrap(), bytes);
    }
    assert_eq!(std::fs::read(dir.path().join("log")).unwrap(), log);
}

#[test]
fn recovery_replays_complete_log_ahead_of_both_projections() {
    for partial_tail in [false, true] {
        let (dir, store) = seed(json!({"cmd": "keep"}));
        std::fs::write(
            dir.path().join("usage_checkpoint.json"),
            json!({
                "records": [], "log_offset": 0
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
        store.recover_usage().unwrap();
        assert_eq!(totals(dir.path()), json!({"prompt_tokens": 9, "turns": 1}));
        assert_eq!(read_json(dir.path(), "state.json")["cmd"], "keep");
        assert_eq!(std::fs::read(dir.path().join("log")).unwrap(), interrupted);
        assert_eq!(rows(dir.path()).len(), 1);
        assert_eq!(rows(dir.path())[0]["prompt_tokens"], 9);
        store.account_event(&pending).unwrap();
        store
            .account_event(&record("log-recovery", "execution", "next", 3))
            .unwrap();
        store.recover_usage().unwrap();
        assert_eq!(totals(dir.path()), json!({"prompt_tokens": 12, "turns": 2}));
        assert_eq!(rows(dir.path()).len(), 1);
        assert_eq!(checkpoint_records(dir.path()), 2);
    }
}

#[test]
fn recovery_ignores_torn_log_tail_without_truncation() {
    let (dir, store) = seed(json!({}));
    std::fs::write(
        dir.path().join("usage_checkpoint.json"),
        json!({
            "records": [], "log_offset": 0
        })
        .to_string(),
    )
    .unwrap();
    let pending = record("partial", "execution", "pending", 9);
    let mut partial = log_line(&pending);
    partial.pop();
    std::fs::write(dir.path().join("log"), &partial).unwrap();
    store.recover_usage().unwrap();
    assert_eq!(std::fs::read(dir.path().join("log")).unwrap(), partial);
    store.account_event(&pending).unwrap();
    assert!(std::fs::read(dir.path().join("log"))
        .unwrap()
        .starts_with(&partial));
    store.recover_usage().unwrap();
    assert_eq!(totals(dir.path()), json!({"prompt_tokens": 9, "turns": 1}));
    assert_eq!(rows(dir.path())[0]["prompt_tokens"], 9);
}

#[test]
fn different_append_does_not_charge_valid_unterminated_usage_tail() {
    let (dir, store) = seed(json!({}));
    store.recover_usage().unwrap();
    let mut tail = log_line(&record("tail", "execution", "uncommitted", 90));
    assert_eq!(tail.pop(), Some(b'\n'));
    assert!(serde_json::from_slice::<Value>(&tail).is_ok());
    std::fs::write(dir.path().join("log"), &tail).unwrap();
    store.recover_usage().unwrap();
    assert_eq!(checkpoint_records(dir.path()), 0);
    assert_eq!(std::fs::read(dir.path().join("log")).unwrap(), tail);

    store
        .account_event(&record("tail", "execution", "new", 3))
        .unwrap();
    let appended = std::fs::read(dir.path().join("log")).unwrap();
    assert!(appended.starts_with(&tail));
    for _ in 0..2 {
        let reopened = Arc::new(FileSystemStateStore::from_path(dir.path().to_path_buf()));
        reopened.recover_usage().unwrap();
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
        for mismatch in ["usage", "identity", "stage"] {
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
                "stage" => other.corr_id = other.corr_id.with_stage("other.agent"),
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
                store.account_line(&entry, &log_line(&other)).is_err(),
                "{mismatch}"
            );
            assert_eq!(snapshot(), before, "{mismatch}");
        }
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
    assert!(store.recover_usage().is_err());
    for (name, bytes) in files.iter().zip(before) {
        assert_eq!(std::fs::read(dir.path().join(name)).unwrap(), bytes);
    }
    assert_eq!(std::fs::read(dir.path().join("log")).unwrap(), log);
}

#[test]
fn recovery_preserves_usage_after_loss_of_a_flushed_display_tail() {
    let (dir, store) = seed(json!({}));
    let first = record("offset", "execution", "first", 3);
    store.account_event(&first).unwrap();
    let prefix = std::fs::read(dir.path().join("log")).unwrap();
    fixture_block_on(async {
        let mut stream = store.append_stream("log").await.unwrap();
        // This display-only tail is visible, but has not crossed a sync barrier.
        stream
            .write(format!("{}\n", "display".repeat(200)).as_bytes())
            .await
            .unwrap();
        stream.flush().await.unwrap();
        let mut journal = NativeJournal::load(store.clone()).await.unwrap();
        journal.project(store.clone(), true, None).await.unwrap();
        stream.close().await.unwrap();
    });
    // Model a crash losing only the unsynced display tail.
    std::fs::write(dir.path().join("log"), &prefix).unwrap();
    let second = record("offset", "execution", "next", 9);
    let mut log = prefix;
    log.extend_from_slice(&log_line(&second));
    std::fs::write(dir.path().join("log"), log).unwrap();
    drop(store);
    for _ in 0..2 {
        let reopened = Arc::new(FileSystemStateStore::from_path(dir.path().to_path_buf()));
        reopened.recover_usage().unwrap();
        assert_eq!(totals(dir.path()), json!({"prompt_tokens": 12, "turns": 2}));
        assert_eq!(checkpoint_records(dir.path()), 2);
        let checkpoint = read_json(dir.path(), "usage_checkpoint.json");
        let requests: Vec<_> = checkpoint["records"]
            .as_array()
            .unwrap()
            .iter()
            .map(|record| record["usage"]["request_id"].as_str().unwrap())
            .collect();
        assert_eq!(requests, ["first", "next"]);
    }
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
        store.recover_usage().unwrap();
        assert_eq!(totals(dir.path()), json!({"prompt_tokens": 12, "turns": 2}));
        assert_eq!(rows(dir.path())[0]["prompt_tokens"], 12);
        assert_eq!(checkpoint_records(dir.path()), 2);
        assert_eq!(std::fs::read(dir.path().join("log")).unwrap(), log);
    }
}

#[test]
fn crash_window_recovery_preserves_log_bytes_and_descendant_corr_path() {
    let (dir, store) = seed(json!({"cmd": "keep"}));
    store.recover_usage().unwrap();
    let mut pending = record("parent.group.1.child", "execution", "pending", 9);
    pending.corr_id = pending.corr_id.with_stage("inspect.plan");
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
        let reopened = Arc::new(FileSystemStateStore::from_path(dir.path().to_path_buf()));
        reopened.recover_usage().unwrap();
        assert_eq!(totals(dir.path()), json!({"prompt_tokens": 9, "turns": 1}));
        let projected = rows(dir.path());
        assert_eq!(projected.len(), 1);
        assert_eq!(projected[0]["stage"], "inspect.plan");
        assert_eq!(projected[0]["run_id"], "parent.group.1.child");
        assert_eq!(projected[0]["prompt_tokens"], 9);
        assert_eq!(checkpoint_records(dir.path()), 1);
        assert!(read_json(dir.path(), "usage_checkpoint.json")["records"][0]
            .get("stage_path")
            .is_none());
        assert_eq!(projection_path(&pending.corr_id).unwrap(), "inspect/plan");
        assert_eq!(std::fs::read(dir.path().join("log")).unwrap(), log);
        let files = [
            "state.json",
            "token_usage.jsonl",
            "usage_checkpoint.json",
            "log",
        ];
        let before = files.map(|name| std::fs::read(dir.path().join(name)).unwrap());
        reopened.account_event(&pending).unwrap();
        reopened.recover_usage().unwrap();
        for (name, bytes) in files.iter().zip(before) {
            assert_eq!(std::fs::read(dir.path().join(name)).unwrap(), bytes);
        }
    }
}

#[test]
fn outer_usage_keeps_failed_attempts_and_excludes_tasks_and_other_runs() {
    with_ledger_seed(json!({}), |fixture| {
        let mut failed = record("session_chat", "outer", "failed", 3);
        failed.usage.agent_id.clear();
        failed.usage.completed = false;
        failed.usage.usage.turns = 0;
        let mut completed = record("session_chat", "outer", "completed", 7);
        completed.usage.agent_id.clear();
        let mut task = record("session_chat", "task", "task", 100);
        task.corr_id = task.corr_id.with_task("child");
        let mut foreign = record("other", "outer", "foreign", 100);
        foreign.usage.agent_id.clear();
        let mut compaction = record("session_chat", "outer", "compact", 200);
        compaction.usage.request_kind = "compaction".into();
        let child = record("session_chat.child", "outer", "child", 300);
        let expected = vec![failed.usage.clone(), completed.usage.clone()];
        for record in [failed, completed, task, foreign, compaction, child] {
            fixture.account_event(&record);
        }
        let ledger = fixture.view().usage_ledger().unwrap();
        let history = ledger.conversational_records("session_chat");
        assert_eq!(
            serde_json::to_value(&history).unwrap(),
            serde_json::to_value(expected).unwrap()
        );
        assert_eq!(
            history
                .iter()
                .filter_map(|record| record.usage.prompt_tokens)
                .sum::<u64>(),
            10
        );
        assert_eq!(
            history
                .iter()
                .map(|record| record.usage.turns)
                .sum::<usize>(),
            1
        );
        assert!(ledger.conversational_records("missing").is_empty());
    });
}

#[test]
fn durable_dedup_survives_store_reopen() {
    let (dir, store) = seed(json!({}));
    let first = record("dedup", "execution", "request-1", 11);
    store.account_event(&first).unwrap();
    let before = std::fs::read(dir.path().join("token_usage.jsonl")).unwrap();
    drop(store);
    let reopened = Arc::new(FileSystemStateStore::from_path(dir.path().to_path_buf()));
    reopened.account_event(&first).unwrap();
    reopened.recover_usage().unwrap();
    assert_eq!(totals(dir.path())["prompt_tokens"], 11);
    assert_eq!(
        std::fs::read(dir.path().join("token_usage.jsonl")).unwrap(),
        before
    );
    assert_eq!(checkpoint_records(dir.path()), 1);
    // Another request in the same model turn is not a duplicate.
    let second = record("dedup", "execution", "request-2", 3);
    reopened.account_event(&second).unwrap();
    assert_eq!(totals(dir.path())["prompt_tokens"], 14);
    assert_eq!(rows(dir.path()).len(), 1);
}

#[test]
fn request_id_conflicts_across_envelopes_without_charging_again() {
    let (dir, store) = seed(json!({}));
    let first = record("run", "execution", "unique-request", 11);
    store.account_event(&first).unwrap();
    drop(store);
    let store = Arc::new(FileSystemStateStore::from_path(dir.path().to_path_buf()));
    let files = [
        "state.json",
        "usage_checkpoint.json",
        "token_usage.jsonl",
        "log",
    ];
    let before = files.map(|name| std::fs::read(dir.path().join(name)).unwrap());
    let mut changed_path = first.clone();
    changed_path.corr_id = changed_path.corr_id.with_stage("other.agent");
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
    let store = Arc::new(FileSystemStateStore::from_path(dir.path().to_path_buf()));
    store.account_event(&entry).unwrap();
    assert_eq!(totals(dir.path()), json!({"prompt_tokens": 3, "turns": 1}));
    let rows = rows(dir.path());
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0]["turns"], 1);
    assert_eq!(rows[0]["prompt_tokens"], 3);
}

#[test]
fn interrupted_projection_duplicate_then_next_request_fresh_and_legacy() {
    let (dir, store) = seed(json!({}));
    let first = record("interrupted", "execution", "first", 9);
    std::fs::write(
        dir.path().join("usage_checkpoint.json"),
        json!({
            "records": [first.clone()], "log_offset": 0
        })
        .to_string(),
    )
    .unwrap();
    // Replay the duplicate directly, with neither projection committed.
    store.account_event(&first).unwrap();
    store
        .account_event(&record("interrupted", "execution", "next", 3))
        .unwrap();
    store.recover_usage().unwrap();
    let summary = read_json(dir.path(), "state.json");
    assert_eq!(
        summary["token_usage"],
        json!({"prompt_tokens": 12, "turns": 2})
    );
    let projected = rows(dir.path());
    assert_eq!(projected.len(), 1);
    let native = projected
        .iter()
        .find(|row| row["stage_run_id"] == "execution")
        .unwrap();
    assert_eq!(native["run_id"], "interrupted");
    assert_eq!(native["prompt_tokens"], 12);
    assert_eq!(native["turns"], 2);
}

#[tokio::test]
async fn corr_id_alone_attributes_nested_usage() {
    let run = "accounting-corr-only";
    let (dir, store) = seed(json!({}));
    let collector = AccountingCollector::start(
        run,
        store.clone(),
        RunLog::start(store, run.to_string(), None),
    )
    .unwrap();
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
    assert!(journal["records"][0].get("stage_path").is_none());
    assert_eq!(projection_path(&corr).unwrap(), "outer/inner");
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
        let collector = AccountingCollector::start(
            &run,
            store.clone(),
            RunLog::start(store, run.to_string(), None),
        )
        .unwrap();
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
    let collector = AccountingCollector::start(
        run,
        store.clone(),
        RunLog::start(store, run.to_string(), None),
    )
    .unwrap();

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
    let _collector = AccountingCollector::start(
        run,
        store.clone(),
        RunLog::start(store, run.to_string(), None),
    )
    .unwrap();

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
    let collector = AccountingCollector::start(
        "accounting-write-failure",
        store.clone(),
        RunLog::start(store, "accounting-write-failure".to_string(), None),
    )
    .unwrap();

    collector.flush().await.unwrap();
    let (_subscriber, mut receiver) = crate::events::subscribe_run("accounting-write-failure");
    let journal = dir.path().join("token_usage.jsonl");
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
    let collector = AccountingCollector::start(
        "accounting-corrupt-start",
        store.clone(),
        RunLog::start(store, "accounting-corrupt-start".to_string(), None),
    )
    .unwrap();
    assert!(collector.flush().await.is_err());
    assert_eq!(
        read_json(dir.path(), "state.json"),
        json!({"cmd": "unchanged"})
    );
}

#[tokio::test]
async fn interleaved_executions_keep_paths_and_preserve_cmd_state() {
    let initial = json!({"cmd": ["sh", "-c", "echo hello"], "stage": "cmd", "attempt": 3});
    let store = memory_seed(&initial);
    let mut competing = initial.as_object().unwrap().clone();
    competing.insert("cmd".into(), json!(["sh", "-c", "echo concurrent"]));
    let (_subscriber, mut commits) = crate::events::subscribe_run("accounting-interleaving");
    let collector = AccountingCollector::start(
        "accounting-interleaving",
        store.clone(),
        RunLog::start(store.clone(), "accounting-interleaving".to_string(), None),
    )
    .unwrap();
    store.compete_on_next_replacement(competing);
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
    let summary = store.read_checkpoint().unwrap().decode_object().unwrap();
    assert_eq!(
        summary["token_usage"],
        json!({"prompt_tokens": 21, "turns": 4})
    );
    for key in ["cmd", "stage", "attempt"] {
        let expected = if key == "cmd" {
            json!(["sh", "-c", "echo concurrent"])
        } else {
            initial[key].clone()
        };
        assert_eq!(summary[key], expected);
    }
    assert_eq!(summary["usage_revision"], 4);
    // The stale sibling snapshot retries publication, not the durable append or
    // request acceptance. Exactly four requests produce four notifications.
    let notifications = std::iter::from_fn(|| commits.try_recv().ok())
        .filter(|event| matches!(event.kind(), EventKind::UsageCommitted { .. }))
        .count();
    assert_eq!(notifications, 4);
    let log = String::from_utf8(store.read_blob(RUN_LOG_BLOB).unwrap()).unwrap();
    assert_eq!(log.lines().count(), 4);
    assert_eq!(store.replacement_attempts(), Some(6));
    let journal: Value =
        serde_json::from_slice(&store.read_blob("usage_checkpoint.json").unwrap()).unwrap();
    let records = journal["records"].as_array().unwrap();
    assert_eq!(records.len(), 4);
    for entry in records {
        assert!(entry.get("stage_path").is_none());
        let entry: UsageRecord = serde_json::from_value(entry.clone()).unwrap();
        let expected = if entry.corr_id.stage_run_id() != Some("right") {
            "parallel/left/agent"
        } else {
            "parallel/right/agent"
        };
        assert_eq!(projection_path(&entry.corr_id).unwrap(), expected);
    }
    let projected: Vec<Value> = String::from_utf8(store.read_blob(TOKEN_USAGE_JSONL).unwrap())
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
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
async fn guarded_changes_and_uncertain_errors_do_not_retry_projection() {
    let seed = json!({"cmd": "keep"});
    for competing in [
        Some(json!({"cmd": "keep", "token_usage": {"prompt_tokens": 99}})),
        Some(json!({"cmd": "keep", "usage_revision": null})),
        None,
    ] {
        let store = memory_seed(&seed);
        let entry = record("publication-failure", "execution", "request", 7);
        let line = log_line(&entry);
        let mut journal = NativeJournal::load(store.clone()).await.unwrap();
        assert!(journal.prepare(store.clone(), &entry, &line).await.unwrap());
        let log = RunLog::start(store.clone(), "publication-failure".into(), None);
        log.durable_append(line.clone()).await.unwrap();
        log.close().await.unwrap();
        if let Some(checkpoint) = &competing {
            store.compete_on_next_replacement(checkpoint.as_object().unwrap().clone());
        } else {
            store.fail_after_next_replacement();
        }
        let error = journal
            .project(store.clone(), true, Some("request"))
            .await
            .unwrap_err();
        assert!(!error.to_string().is_empty());
        assert_eq!(store.replacement_attempts(), Some(1));
        assert_eq!(store.read_blob(RUN_LOG_BLOB).unwrap(), line);
        let state = store.read_checkpoint().unwrap().decode_object().unwrap();
        assert_eq!(state["cmd"], "keep");
        if let Some(checkpoint) = competing {
            assert_eq!(state, *checkpoint.as_object().unwrap());
            assert!(!store.try_exists(TOKEN_USAGE_JSONL).unwrap());
            assert!(!store.try_exists("usage_checkpoint.json").unwrap());
        } else {
            assert_eq!(state["usage_revision"], 1);
            assert_eq!(
                state["token_usage"],
                json!({"prompt_tokens": 7, "turns": 1})
            );
            let checkpoint: Value =
                serde_json::from_slice(&store.read_blob("usage_checkpoint.json").unwrap()).unwrap();
            assert_eq!(checkpoint["records"], json!([entry]));
            assert_eq!(checkpoint["log_offset"], line.len());
            let rows = String::from_utf8(store.read_blob(TOKEN_USAGE_JSONL).unwrap()).unwrap();
            let rows: Vec<Value> = rows
                .lines()
                .map(|line| serde_json::from_str(line).unwrap())
                .collect();
            assert_eq!(rows.len(), 1);
            assert_eq!(rows[0]["prompt_tokens"], 7);
            assert_eq!(rows[0]["turns"], 1);
        }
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
fn projection_path_derives_descendant_path_without_setup() {
    let corr = CorrId::new()
        .with_run("scope-test.group.1.child")
        .with_stage("inspect.plan")
        .with_stage_run_id("execution");
    assert_eq!(projection_path(&corr).unwrap(), "inspect/plan");
}

#[test]
fn usage_revision_tracks_unique_requests_and_duplicates_return_current_snapshot() {
    let (dir, store) = seed(json!({}));
    let first = record("revision", "execution", "first", 11);
    let initial = store.account_event(&first).unwrap();
    assert_eq!(initial.revision, 1);
    assert_eq!(initial.prompt_tokens, Some(11));
    assert_eq!(initial.turns, Some(1));
    assert_eq!(store.account_event(&first).unwrap(), initial);

    let second = record("revision", "execution", "second", 3);
    let current = store.account_event(&second).unwrap();
    assert_eq!(current.revision, 2);
    assert_eq!(current.prompt_tokens, Some(14));
    assert_eq!(current.turns, Some(2));
    assert_eq!(store.account_event(&first).unwrap(), current);
    assert_eq!(read_json(dir.path(), "state.json")["usage_revision"], 2);

    let conflict = record("revision", "execution", "first", 99);
    assert!(store.account_event(&conflict).is_err());
    assert_eq!(read_json(dir.path(), "state.json")["usage_revision"], 2);
    assert_eq!(store.account_event(&first).unwrap(), current);

    let projected_bytes = std::fs::read(dir.path().join("state.json")).unwrap();
    drop(store);
    let reopened = Arc::new(FileSystemStateStore::from_path(dir.path().to_path_buf()));
    reopened.recover_usage().unwrap();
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
    for checkpoint in [false, true] {
        let (dir, store) = seed(json!({}));
        let first = record("revision-recovery", "execution", "first", 9);
        store.account_event(&first).unwrap();
        store.recover_usage().unwrap();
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
        // Interrupt publication after its optional checkpoint, before rows and state.
        std::fs::create_dir(dir.path().join("token_usage.jsonl")).unwrap();
        let orphans = ["state", "usage_checkpoint", "token_usage"].map(|stem| {
            let path = dir
                .path()
                .join(format!("{stem}.0123456789abcdef01234567.tmp"));
            std::fs::write(&path, b"orphan").unwrap();
            path
        });
        let reopened = Arc::new(FileSystemStateStore::from_path(dir.path().to_path_buf()));
        let log_before = std::fs::read(dir.path().join("log")).unwrap();
        let checkpoint_before = std::fs::read(dir.path().join("usage_checkpoint.json")).unwrap();
        fixture_block_on(async {
            assert!(NativeJournal::load(reopened.clone())
                .await
                .unwrap()
                .project(reopened.clone(), checkpoint, None)
                .await
                .is_err());
        });
        assert_eq!(read_json(dir.path(), "state.json"), json!({}));
        assert!(dir.path().join("token_usage.jsonl").is_dir());
        assert_eq!(std::fs::read(dir.path().join("log")).unwrap(), log_before);
        if checkpoint {
            let published = read_json(dir.path(), "usage_checkpoint.json");
            assert_eq!(published["records"], json!([first.clone(), second.clone()]));
            assert_ne!(
                std::fs::read(dir.path().join("usage_checkpoint.json")).unwrap(),
                checkpoint_before
            );
        } else {
            // Omitted replacement must not reformat or advance the checkpoint blob.
            assert_eq!(
                std::fs::read(dir.path().join("usage_checkpoint.json")).unwrap(),
                checkpoint_before
            );
        }
        for orphan in &orphans {
            assert!(!orphan.exists(), "orphan not cleaned: {orphan:?}");
        }

        std::fs::remove_dir(dir.path().join("token_usage.jsonl")).unwrap();
        reopened.recover_usage().unwrap();
        assert_eq!(std::fs::read(dir.path().join("log")).unwrap(), log_before);
        for name in ledger_files(dir.path()).keys() {
            assert!(
                !name.contains(".tmp"),
                "temporary publication file leaked: {name}"
            );
        }
        let recovered = store_snapshot(dir.path());
        assert_eq!(recovered.revision, 2);
        assert_eq!(recovered.prompt_tokens, Some(12));
        assert_eq!(recovered.turns, Some(2));
        let projected = rows(dir.path());
        assert_eq!(projected.len(), 1);
        assert_eq!(projected[0]["prompt_tokens"], 12);
        assert_eq!(projected[0]["turns"], 2);

        let recovered_files = ledger_files(dir.path());
        reopened.recover_usage().unwrap();
        assert_eq!(reopened.account_event(&first).unwrap(), recovered);
        assert_eq!(reopened.account_event(&second).unwrap(), recovered);
        assert_eq!(ledger_files(dir.path()), recovered_files);
        let third = record("revision-recovery", "execution", "third", 1);
        assert_eq!(reopened.account_event(&third).unwrap().revision, 3);
    }
}

fn assert_committed_snapshot(event: &EventKind, dir: &Path) {
    let EventKind::UsageCommitted { revision, usage } = event else {
        panic!("expected usage commit, got {event:?}");
    };
    let projected = store_snapshot(dir);
    assert_eq!(*revision, projected.revision);
    assert_eq!(usage, &projected);
}

#[tokio::test]
async fn committed_payload_tracks_each_projection_and_duplicate() {
    let run = "accounting-commit-snapshots";
    let (dir, store) = seed(json!({}));
    let collector = AccountingCollector::start(
        run,
        store.clone(),
        RunLog::start(store, run.to_string(), None),
    )
    .unwrap();
    let (_subscriber, mut receiver) = crate::events::subscribe_run(run);
    for (request, tokens, revision, total) in [
        ("first", 11, 1, 11),
        ("second", 3, 2, 14),
        ("first", 11, 2, 14),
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
                        assert_eq!(projected.revision, revision);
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
