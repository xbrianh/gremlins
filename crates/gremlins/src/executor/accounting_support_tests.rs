//! Disk fixtures and projection assertions for accounting tests.
use super::accounting::{AccountingCollector, UsageRecord};
use super::run_log::RunLog;
use super::state::contracts::{
    CheckpointWrite, StateStore, ACTIVE_INVOCATIONS, FINISHED_MARKER, RUN_LOG_BLOB,
    TOKEN_USAGE_JSONL,
};
use super::state::FileSystemStateStore;
use serde_json::Value;
use std::path::Path;
use std::sync::Arc;

pub(crate) fn records(dir: &Path) -> Vec<UsageRecord> {
    parse_records(&std::fs::read_to_string(dir.join("log")).unwrap_or_default())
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
    parse_usage_rows(&std::fs::read_to_string(dir.join("token_usage.jsonl")).unwrap())
}

fn parse_usage_rows(input: &str) -> Vec<Value> {
    input
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect()
}

pub(super) async fn finished_accounting(id: &str) -> (Vec<UsageRecord>, Vec<Value>) {
    let store = FileSystemStateStore::open(id).unwrap();
    let writer = store.append_stream(RUN_LOG_BLOB).await.unwrap();
    writer.close().await.unwrap();
    let log = String::from_utf8(store.read_blob(RUN_LOG_BLOB).unwrap()).unwrap();
    let rows = String::from_utf8(store.read_blob(TOKEN_USAGE_JSONL).unwrap()).unwrap();
    (parse_records(&log), parse_usage_rows(&rows))
}

fn checkpoint_token_usage(store: &dyn StateStore) -> serde_json::Map<String, Value> {
    let mut checkpoint = store
        .read_checkpoint()
        .expect("read accounting checkpoint")
        .decode_object()
        .expect("decode accounting checkpoint");
    match checkpoint.remove("token_usage") {
        Some(Value::Object(usage)) => usage,
        _ => panic!("accounting checkpoint must contain a token_usage object"),
    }
}

pub(super) fn assert_no_chat_balances(worker: &super::gremlin::Gremlin) {
    let checkpoint = worker
        .state
        .store_ref()
        .read_checkpoint()
        .expect("read worker accounting checkpoint")
        .decode_object()
        .expect("decode worker accounting checkpoint");
    for field in [
        "session_chat_starting_usage",
        "session_chat_cmd_usage",
        "session_chat_outer_usage",
    ] {
        assert!(
            checkpoint.get(field).is_none_or(Value::is_null),
            "unexpected {field}"
        );
    }
}

pub(super) fn assert_persisted_tokens(
    worker: &super::gremlin::Gremlin,
    prompt_tokens: u64,
    completion_tokens: u64,
) {
    let usage = checkpoint_token_usage(worker.state.store_ref());
    let prompt = usage
        .get("prompt_tokens")
        .expect("accounting checkpoint must contain prompt tokens");
    let completion = usage
        .get("completion_tokens")
        .expect("accounting checkpoint must contain completion tokens");
    assert_eq!(
        prompt,
        &Value::from(prompt_tokens),
        "persisted prompt tokens"
    );
    assert_eq!(
        completion,
        &Value::from(completion_tokens),
        "persisted completion tokens"
    );
}

pub(super) fn bind_prompt_tokens_assertion(
    worker: &super::gremlin::Gremlin,
) -> impl FnOnce(u64) + 'static {
    let store = worker.state.store_handle();
    move |expected| {
        let usage = checkpoint_token_usage(store.as_ref());
        let actual = usage
            .get("prompt_tokens")
            .expect("accounting checkpoint must contain prompt tokens");
        assert_eq!(actual, &Value::from(expected), "persisted prompt tokens");
    }
}

pub(super) struct PinnedAccounting {
    store: FileSystemStateStore,
}

impl PinnedAccounting {
    pub(super) fn open(id: &str) -> Self {
        let fixture = Self {
            store: FileSystemStateStore::open(id).expect("select accounting attempt"),
        };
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
        String::from_utf8(
            self.store
                .read_blob(RUN_LOG_BLOB)
                .expect("read accounting log"),
        )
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
                self.store
                    .try_exists(TOKEN_USAGE_JSONL)
                    .expect("look up accounting rows before interruption"),
                "accounting rows must exist before interruption"
            );
            self.store
                .delete_blob(TOKEN_USAGE_JSONL)
                .expect("delete interrupted accounting rows projection");
        }
    }

    pub(super) fn records(&self) -> Vec<UsageRecord> {
        parse_records(&self.log_text())
    }

    pub(super) fn rows(&self) -> Vec<Value> {
        let text = String::from_utf8(
            self.store
                .read_blob(TOKEN_USAGE_JSONL)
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
        poll_projection(case, &self.store, count, turns).await;
    }

    pub(super) fn corrupt_journal(&self) {
        self.store.corrupt_accounting_checkpoint();
    }

    pub(super) fn obstruct_journal_checkpoint(&self) {
        self.store.obstruct_accounting_checkpoint();
    }

    pub(super) fn assert_startup_failure_cleanup(&self) {
        let checkpoint = self.checkpoint();
        assert!(!checkpoint
            .as_object()
            .expect("run checkpoint object")
            .contains_key(ACTIVE_INVOCATIONS));
        assert!(!self
            .store
            .try_exists(FINISHED_MARKER)
            .expect("look up finished marker after startup failure"));
    }

    pub(super) fn obstruct_log(&self) {
        self.store.obstruct_accounting_log();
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
            let log = store
                .read_blob(RUN_LOG_BLOB)
                .ok()
                .and_then(|bytes| String::from_utf8(bytes).ok());
            let records = log.as_deref().map(parse_records);
            let rows = store
                .read_blob(TOKEN_USAGE_JSONL)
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
