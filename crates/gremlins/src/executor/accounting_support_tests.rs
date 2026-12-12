//! Disk fixtures and projection assertions for accounting tests.
use super::accounting::{AccountingCollector, UsageRecord};
use super::state::{FileSystemStateStore, StateStore};
use serde_json::Value;
use std::collections::HashMap;
use std::path::Path;
use std::sync::Arc;

/// Persist a single stage's token usage as a JSONL line in the state directory.
/// Each line is a JSON object with a `"stage"` key using dot-separated paths
/// and the token usage fields.
pub(crate) fn emit_stage_token_usage(
    store: &dyn StateStore,
    stage_path: &str,
    usage: &HashMap<String, i64>,
) {
    if usage.is_empty() {
        return;
    }
    let mut line = serde_json::Map::new();
    let dotted = stage_path.replace('/', ".");
    line.insert("stage".to_string(), serde_json::Value::String(dotted));
    for (k, v) in usage {
        if k == "stage" {
            log::warn!("emit_stage_token_usage: usage key 'stage' is reserved — skipping");
            continue;
        }
        line.insert(k.clone(), serde_json::Value::from(*v));
    }
    let json = match serde_json::to_string(&line) {
        Ok(s) => s,
        Err(e) => {
            log::warn!("emit_stage_token_usage: serialize error for {stage_path}: {e}");
            return;
        }
    };
    if let Err(error) = store.append_stage_usage(&json) {
        log::warn!("emit_stage_token_usage: append failed: {error}");
    }
}

pub(crate) fn records(dir: &Path) -> Vec<UsageRecord> {
    std::fs::read_to_string(dir.join("log"))
        .unwrap_or_default()
        .lines()
        .filter_map(|line| {
            let record = crate::log_record::decode_usage_line(line.as_bytes()).unwrap()?;
            let stage_path = record
                .stage_path
                .unwrap_or_else(|| record.corr_id.stage().unwrap().replace('.', "/"));
            Some(UsageRecord {
                kind: record.kind,
                corr_id: record.corr_id,
                stage_path,
                usage: record.usage,
            })
        })
        .collect()
}

pub(crate) fn accounting_run() -> (tempfile::TempDir, String, Arc<AccountingCollector>) {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(dir.path().join("state.json"), "{}").unwrap();
    let run = uuid::Uuid::new_v4().to_string();
    let collector = AccountingCollector::start(
        &run,
        Arc::new(FileSystemStateStore::from_path(dir.path().to_owned())),
    )
    .unwrap();
    (dir, run, collector)
}

pub(crate) fn read_json(dir: &Path, name: &str) -> Value {
    serde_json::from_slice(&std::fs::read(dir.join(name)).unwrap()).unwrap()
}

pub(crate) fn usage_rows(dir: &Path) -> Vec<Value> {
    std::fs::read_to_string(dir.join("token_usage.jsonl"))
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect()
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
