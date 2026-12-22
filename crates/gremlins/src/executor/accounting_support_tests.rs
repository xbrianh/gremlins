//! Disk fixtures and projection assertions for accounting tests.
use super::accounting::{AccountingCollector, UsageRecord};
use super::run_log::RunLog;
use super::state::contracts::{StateStore, RUN_LOG_BLOB, TOKEN_USAGE_JSONL};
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

pub(crate) async fn wait_for_projection(case: &str, dir: &Path, count: usize, turns: u64) {
    // WAL appends precede projections; observe both without a flush barrier.
    tokio::time::timeout(std::time::Duration::from_secs(5), async {
        loop {
            let state = std::fs::read(dir.join("state.json"))
                .ok()
                .and_then(|bytes| serde_json::from_slice::<Value>(&bytes).ok());
            let rows = std::fs::read_to_string(dir.join("token_usage.jsonl"))
                .ok()
                .and_then(|text| {
                    text.lines()
                        .map(serde_json::from_str::<Value>)
                        .collect::<Result<Vec<_>, _>>()
                        .ok()
                });
            if records(dir).len() == count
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
