//! Disk fixtures and projection assertions for accounting tests.
use super::GremlinView;
use super::ACTIVE_INVOCATIONS;
use crate::executor::accounting::event_fixture::AccountingEventFixture;
use crate::executor::accounting::{AccountingCollector, UsageRecord};
use crate::executor::run_log::RunLog;
use crate::executor::state::accounting_fixture as physical;
use crate::executor::state::contracts::{
    AppendSlot, CheckpointWrite, MarkerSlot, ReservedBlob, StateStore,
};
use crate::executor::test_harness::GremlinBuilder;
use serde_json::{json, Value};
use std::path::Path;
use std::sync::Arc;

pub(crate) fn records(dir: &Path) -> Vec<UsageRecord> {
    parse_records(
        &physical::disk_log_bytes(dir)
            .and_then(|bytes| String::from_utf8(bytes).map_err(std::io::Error::other))
            .unwrap_or_default(),
    )
}

fn parse_records(input: &str) -> Vec<UsageRecord> {
    input
        .lines()
        .filter_map(|line| {
            let record = crate::log_record::decode_usage_line(line.as_bytes()).unwrap()?;
            Some(UsageRecord {
                corr_id: record.corr_id,
                usage: record.usage,
            })
        })
        .collect()
}

pub(crate) fn accounting_run() -> (tempfile::TempDir, String, Arc<AccountingCollector>) {
    let dir = tempfile::tempdir().unwrap();
    physical::overwrite_summary(&dir, b"{}").unwrap();
    let run = uuid::Uuid::new_v4().to_string();
    let store = physical::open_disk(&dir);
    let collector = AccountingCollector::start(
        &run,
        store.clone(),
        RunLog::start(store.clone(), run.clone(), None),
    )
    .unwrap();
    (dir, run, collector)
}

pub(crate) fn read_summary(dir: &Path) -> Value {
    serde_json::from_slice(&physical::read_summary_bytes(dir).unwrap()).unwrap()
}

pub(crate) fn usage_rows(dir: &Path) -> Vec<Value> {
    parse_usage_rows(&String::from_utf8(physical::disk_rows_bytes(dir).unwrap()).unwrap())
}

fn parse_usage_rows(input: &str) -> Vec<Value> {
    input
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect()
}

pub(in crate::executor) async fn finished_accounting(id: &str) -> (Vec<UsageRecord>, Vec<Value>) {
    let (store, _) = checked_writer(id);
    let writer = AppendSlot::SLOT_0.append(store.as_ref()).await.unwrap();
    writer.close().await.unwrap();
    let log = String::from_utf8(physical::log_bytes(store.as_ref()).unwrap()).unwrap();
    let rows = String::from_utf8(ReservedBlob::SLOT_1.read(store.as_ref()).unwrap()).unwrap();
    (parse_records(&log), parse_usage_rows(&rows))
}

pub(in crate::executor) struct PinnedAccounting {
    store: Arc<dyn StateStore + Send + Sync>,
    pin: crate::executor::state::AttemptPin,
}

impl PinnedAccounting {
    pub(in crate::executor) fn open(id: &str) -> Self {
        let (store, pin) = checked_writer(id);
        let fixture = Self { store, pin };
        assert_eq!(fixture.checkpoint()["id"].as_str(), Some(id));
        fixture
    }

    fn checkpoint(&self) -> Value {
        Value::Object(
            self.store
                .read_checkpoint()
                .expect("read accounting checkpoint")
                .decode_object()
                .expect("decode accounting checkpoint"),
        )
    }

    fn log_text(&self) -> String {
        String::from_utf8(physical::log_bytes(self.store.as_ref()).expect("read accounting log"))
            .expect("UTF-8 accounting log")
    }

    pub(in crate::executor) fn prompt_tokens(&self) -> Value {
        self.checkpoint()["token_usage"]["prompt_tokens"].clone()
    }

    pub(in crate::executor) fn token_usage(&self) -> Value {
        self.checkpoint()["token_usage"].clone()
    }

    /// Capture the checkpoint now; interrupt its later projection without changing the log or journal.
    pub(in crate::executor) fn arrange_projection_interruption(&self) -> impl FnOnce() + '_ {
        let original = self
            .store
            .read_checkpoint()
            .expect("capture accounting checkpoint before projection")
            .bytes()
            .to_vec();
        move || {
            let current = self
                .store
                .read_checkpoint()
                .expect("read accounting checkpoint before interruption");
            assert_eq!(
                self.store
                    .replace_checkpoint(current.version(), &original)
                    .expect("restore original accounting checkpoint bytes"),
                CheckpointWrite::Applied,
                "accounting checkpoint restoration must apply"
            );
            assert!(
                physical::rows_present(self.store.as_ref())
                    .expect("look up accounting rows before interruption"),
                "accounting rows must exist before interruption"
            );
            physical::delete_rows(self.store.as_ref())
                .expect("delete interrupted accounting rows projection");
        }
    }

    pub(in crate::executor) fn records(&self) -> Vec<UsageRecord> {
        parse_records(&self.log_text())
    }

    pub(in crate::executor) fn rows(&self) -> Vec<Value> {
        let text = String::from_utf8(
            ReservedBlob::SLOT_1
                .read(self.store.as_ref())
                .expect("read accounting rows"),
        )
        .expect("UTF-8 accounting rows");
        parse_usage_rows(&text)
    }

    pub(in crate::executor) fn log_records(&self) -> Vec<crate::log_record::LogRecord> {
        self.log_text()
            .lines()
            .map(|line| crate::log_record::LogRecord::decode(line).expect("decode full log record"))
            .collect()
    }

    pub(in crate::executor) async fn wait_for_projection(
        &self,
        case: &str,
        count: usize,
        turns: u64,
    ) {
        poll_projection(case, self.store.as_ref(), count, turns).await;
    }

    pub(in crate::executor) fn corrupt_journal(&self) {
        self.pin.corrupt_accounting_checkpoint();
    }

    pub(in crate::executor) fn obstruct_journal_checkpoint(&self) {
        self.pin.obstruct_accounting_checkpoint();
    }

    pub(in crate::executor) fn assert_startup_failure_cleanup(&self) {
        let checkpoint = self.checkpoint();
        assert!(!checkpoint
            .as_object()
            .expect("run checkpoint object")
            .contains_key(ACTIVE_INVOCATIONS));
        assert!(!MarkerSlot::SLOT_0
            .try_exists(self.store.as_ref())
            .expect("look up finished marker after startup failure"));
    }

    pub(in crate::executor) fn obstruct_log(&self) {
        self.pin.obstruct_accounting_log();
    }
}

pub(crate) async fn wait_for_projection(
    case: &str,
    dir: &tempfile::TempDir,
    count: usize,
    turns: u64,
) {
    let store = physical::open_disk(dir);
    poll_projection(case, store.as_ref(), count, turns).await;
}

async fn poll_projection(case: &str, store: &dyn StateStore, count: usize, turns: u64) {
    // WAL appends precede projections; observe both without a flush barrier.
    tokio::time::timeout(std::time::Duration::from_secs(5), async {
        loop {
            let state = store
                .read_checkpoint()
                .ok()
                .and_then(|snapshot| snapshot.decode_object().ok())
                .map(Value::Object);
            let log = physical::log_bytes(store)
                .ok()
                .and_then(|bytes| String::from_utf8(bytes).ok());
            let records = log.as_deref().map(parse_records);
            let rows = ReservedBlob::SLOT_1
                .read(store)
                .ok()
                .and_then(|bytes| String::from_utf8(bytes).ok())
                .and_then(|text| {
                    text.lines()
                        .map(serde_json::from_str::<Value>)
                        .collect::<Result<Vec<_>, _>>()
                        .ok()
                });
            if records
                .as_ref()
                .is_some_and(|records| records.len() == count)
                && state
                    .as_ref()
                    .and_then(|s| s["token_usage"]["turns"].as_u64())
                    == Some(turns)
                && rows
                    .as_ref()
                    .is_some_and(|rows| rows.len() == 1 && rows[0]["turns"].as_u64() == Some(turns))
            {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap_or_else(|error| {
        panic!("{case}: live accounting must persist while the model/Task is blocked: {error:?}")
    });
}

pub(crate) fn assert_totals(case: &str, totals: &Value, expected: [u64; 4]) {
    for (field, expected) in [
        "prompt_tokens",
        "completion_tokens",
        "cached_input_tokens",
        "turns",
    ]
    .into_iter()
    .zip(expected)
    {
        assert_eq!(totals[field], expected, "{case}: {field}");
    }
}

pub(crate) fn log_text(dir: &Path) -> String {
    String::from_utf8(physical::disk_log_bytes(dir).expect("read complete persisted log"))
        .expect("UTF-8 persisted log")
}

fn checked_writer(
    id: &str,
) -> (
    Arc<dyn StateStore + Send + Sync>,
    crate::executor::state::AttemptPin,
) {
    let (writer, pin) = super::discovery::fixture_attempt_location(id).into_accounting_writer();
    assert_eq!(
        pin.strict_checkpoint_object()
            .get("id")
            .and_then(Value::as_str),
        Some(id)
    );
    (writer, pin)
}

pub(in crate::executor) struct LedgerFixture {
    writer: Arc<dyn StateStore + Send + Sync>,
    id: String,
    pin: crate::executor::state::AttemptPin,
}

impl LedgerFixture {
    pub(in crate::executor) fn view(&self) -> GremlinView {
        assert_eq!(
            crate::executor::state::AttemptPin::select(&self.id),
            self.pin
        );
        GremlinView::from(&self.id).unwrap()
    }

    pub(in crate::executor) fn tree_snapshot(&self) -> impl PartialEq + std::fmt::Debug {
        self.pin.tree_snapshot()
    }

    pub(in crate::executor) fn arrange_invalid_usage_summary(&self) {
        self.replace_summary(json!({"token_usage":"invalid summary"}));
    }

    fn replace_summary(&self, mut initial: Value) {
        use crate::executor::state::contracts::CheckpointWrite;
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

    pub(in crate::executor) fn usage_revision(&self) -> u64 {
        self.writer
            .read_checkpoint()
            .unwrap()
            .decode_object()
            .unwrap()["usage_revision"]
            .as_u64()
            .unwrap()
    }

    pub(in crate::executor) fn account_event(&self, entry: &UsageRecord) -> crate::usage::RunUsage {
        self.writer.account_event(entry).unwrap()
    }

    pub(in crate::executor) fn recover_usage(&self) {
        self.writer.recover_usage().unwrap();
    }

    pub(in crate::executor) fn log_bytes(&self) -> Vec<u8> {
        physical::log_bytes(self.writer.as_ref()).unwrap()
    }

    pub(in crate::executor) fn overwrite_log(&self, bytes: &[u8]) {
        self.pin.overwrite_accounting_log(bytes);
    }

    pub(in crate::executor) fn remove_log(&self) {
        self.pin.remove_accounting_log();
    }

    pub(in crate::executor) fn journal_checkpoint(&self) -> Value {
        serde_json::from_slice(&self.pin.accounting_checkpoint_bytes()).unwrap()
    }

    pub(in crate::executor) fn overwrite_journal_checkpoint(&self, bytes: &[u8]) {
        self.pin.overwrite_accounting_checkpoint(bytes);
    }

    pub(in crate::executor) fn remove_journal_checkpoint(&self) {
        self.pin.remove_accounting_checkpoint();
    }

    pub(in crate::executor) fn overwrite_rows(&self, bytes: &[u8]) {
        self.pin.overwrite_accounting_rows(bytes);
    }
}

pub(in crate::executor) fn with_ledger_seed(initial: Value, body: impl FnOnce(LedgerFixture)) {
    let (_sandbox, gremlin) = GremlinBuilder::new([]).random_id().build();
    let id = gremlin.id().to_string();
    let pin = crate::executor::state::AttemptPin::select(&id);
    let (writer, selected_pin) = checked_writer(&id);
    assert_eq!(pin, selected_pin);
    let fixture = LedgerFixture { writer, id, pin };
    fixture.replace_summary(initial);
    body(fixture);
}
