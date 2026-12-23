//! Disk fixtures and projection assertions for accounting tests.
use super::accounting::{AccountingCollector, UsageRecord};
use super::gremlin::TEST_ACTIVE_INVOCATIONS as ACTIVE_INVOCATIONS;
use super::run_log::RunLog;
use super::state::accounting_fixture as physical;
use super::state::contracts::{AppendSlot, CheckpointWrite, MarkerSlot, ReservedBlob, StateStore};
use super::state::FileSystemStateStore;
use serde_json::Value;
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
    std::fs::write(dir.path().join("state.json"), "{}").unwrap();
    let run = uuid::Uuid::new_v4().to_string();
    let store: Arc<dyn StateStore + Send + Sync> =
        Arc::new(FileSystemStateStore::from_path(dir.path().to_owned()));
    let collector = AccountingCollector::start(
        &run,
        store.clone(),
        RunLog::start(store.clone(), run.clone(), None),
    )
    .unwrap();
    (dir, run, collector)
}

pub(crate) fn read_json(dir: &Path, name: &str) -> Value {
    serde_json::from_slice(&std::fs::read(dir.join(name)).unwrap()).unwrap()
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

pub(super) async fn finished_accounting(id: &str) -> (Vec<UsageRecord>, Vec<Value>) {
    let (store, _) = super::state::AttemptPin::accounting_writer(id);
    let writer = AppendSlot::SLOT_0.append(store.as_ref()).await.unwrap();
    writer.close().await.unwrap();
    let log = String::from_utf8(physical::log_bytes(store.as_ref()).unwrap()).unwrap();
    let rows = String::from_utf8(ReservedBlob::SLOT_1.read(store.as_ref()).unwrap()).unwrap();
    (parse_records(&log), parse_usage_rows(&rows))
}

pub(super) struct PinnedAccounting {
    store: Arc<dyn StateStore + Send + Sync>,
    pin: super::state::AttemptPin,
}

impl PinnedAccounting {
    pub(super) fn open(id: &str) -> Self {
        let (store, pin) = super::state::AttemptPin::accounting_writer(id);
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

    pub(super) fn prompt_tokens(&self) -> Value {
        self.checkpoint()["token_usage"]["prompt_tokens"].clone()
    }

    pub(super) fn token_usage(&self) -> Value {
        self.checkpoint()["token_usage"].clone()
    }

    /// Capture the checkpoint now; interrupt its later projection without changing the log or journal.
    pub(super) fn arrange_projection_interruption(&self) -> impl FnOnce() + '_ {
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

    pub(super) fn records(&self) -> Vec<UsageRecord> {
        parse_records(&self.log_text())
    }

    pub(super) fn rows(&self) -> Vec<Value> {
        let text = String::from_utf8(
            ReservedBlob::SLOT_1
                .read(self.store.as_ref())
                .expect("read accounting rows"),
        )
        .expect("UTF-8 accounting rows");
        parse_usage_rows(&text)
    }

    pub(super) fn log_records(&self) -> Vec<crate::log_record::LogRecord> {
        self.log_text()
            .lines()
            .map(|line| crate::log_record::LogRecord::decode(line).expect("decode full log record"))
            .collect()
    }

    pub(super) async fn wait_for_projection(&self, case: &str, count: usize, turns: u64) {
        poll_projection(case, self.store.as_ref(), count, turns).await;
    }

    pub(super) fn corrupt_journal(&self) {
        self.pin.corrupt_accounting_checkpoint();
    }

    pub(super) fn obstruct_journal_checkpoint(&self) {
        self.pin.obstruct_accounting_checkpoint();
    }

    pub(super) fn assert_startup_failure_cleanup(&self) {
        let checkpoint = self.checkpoint();
        assert!(!checkpoint
            .as_object()
            .expect("run checkpoint object")
            .contains_key(ACTIVE_INVOCATIONS));
        assert!(!MarkerSlot::SLOT_0
            .try_exists(self.store.as_ref())
            .expect("look up finished marker after startup failure"));
    }

    pub(super) fn obstruct_log(&self) {
        self.pin.obstruct_accounting_log();
    }
}

pub(crate) async fn wait_for_projection(case: &str, dir: &Path, count: usize, turns: u64) {
    let store = FileSystemStateStore::from_path(dir.to_owned());
    poll_projection(case, &store, count, turns).await;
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
