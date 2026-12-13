//! Native usage journal recovery, append barriers, and derived projections.

use std::collections::{BTreeMap, HashMap};
use std::fs::File;
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};

use serde_json::{Map, Value};

use super::super::accounting::{add, counters, UsageRecord};
use super::{
    acquire_lock, durable_replace, read_json_map, StateError, RUN_LOG_BLOB, TOKEN_USAGE_JSONL,
};
use crate::usage::RunUsage;

pub(crate) const USAGE_CHECKPOINT: &str = "usage_checkpoint.json";
const USAGE_CHECKPOINT_TEMP_PREFIX: &str = "usage_checkpoint.";

#[derive(Clone, serde::Serialize, serde::Deserialize)]
pub(super) struct NativeJournal {
    pub(super) log_offset: u64,
    pub(super) records: Vec<UsageRecord>,
    #[serde(skip)]
    index: HashMap<String, usize>,
    #[serde(skip)]
    totals: BTreeMap<String, u64>,
    #[serde(skip)]
    cost_usd: Option<f64>,
    #[serde(skip)]
    stages: BTreeMap<(String, String), (String, BTreeMap<String, u64>)>,
}

impl NativeJournal {
    fn index_record(&mut self, record: &UsageRecord) -> Result<bool, StateError> {
        let key = (
            record.corr_id.run().unwrap_or_default().into(),
            record.corr_id.stage_run_id().unwrap_or_default().into(),
        );
        if let Some(index) = self.index.get(&record.usage.request_id) {
            if serde_json::to_value(&self.records[*index])? != serde_json::to_value(record)? {
                return Err(StateError::AccountingConflict {
                    request_id: record.usage.request_id.clone(),
                });
            }
            return Ok(false);
        }
        let cost_usd = match record.usage.cost_usd {
            Some(cost) => {
                let total = self.cost_usd.unwrap_or_default() + cost;
                if !total.is_finite() {
                    return Err(StateError::Other("native usage cost overflow".into()));
                }
                Some(total)
            }
            None => self.cost_usd,
        };
        let values = counters(record)?;
        let stage = self
            .stages
            .entry(key)
            .or_insert_with(|| (record.stage_path.clone(), Default::default()));
        if stage.0 != record.stage_path {
            return Err(StateError::Other("inconsistent native stage path".into()));
        }
        add(&mut stage.1, values.clone())?;
        add(&mut self.totals, values)?;
        self.cost_usd = cost_usd;
        self.index
            .insert(record.usage.request_id.clone(), self.records.len());
        self.records.push(record.clone());
        Ok(true)
    }

    fn revision(&self) -> Result<u64, StateError> {
        u64::try_from(self.records.len())
            .map_err(|_| StateError::Other("native usage revision overflow".into()))
    }

    fn projected_cost(&self) -> Option<f64> {
        self.cost_usd.filter(|cost| *cost > 0.0)
    }

    fn fold_log(&mut self, path: &Path) -> Result<(), StateError> {
        let (records, offset) = fold_log_from(path, self.log_offset)?;
        for record in records {
            self.index_record(&record)?;
        }
        self.log_offset = offset;
        Ok(())
    }
}

#[derive(PartialEq, Eq)]
struct NativeFileStamp {
    len: u64,
    inode: u64,
    modified: (i64, i64),
    changed: (i64, i64),
}

fn native_file_stamp(path: &Path) -> Result<Option<NativeFileStamp>, StateError> {
    use std::os::unix::fs::MetadataExt;
    match std::fs::metadata(path) {
        Ok(meta) => Ok(Some(NativeFileStamp {
            len: meta.len(),
            inode: meta.ino(),
            modified: (meta.mtime(), meta.mtime_nsec()),
            changed: (meta.ctime(), meta.ctime_nsec()),
        })),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(error) => Err(error.into()),
    }
}

type NativeCache = HashMap<
    PathBuf,
    (
        (Option<NativeFileStamp>, Option<NativeFileStamp>),
        NativeJournal,
    ),
>;
fn native_cache() -> &'static std::sync::Mutex<NativeCache> {
    static CACHE: std::sync::OnceLock<std::sync::Mutex<NativeCache>> = std::sync::OnceLock::new();
    CACHE.get_or_init(Default::default)
}

// Called only while the state flock excludes all accounting writers.
pub(super) fn cleanup_accounting_temps(root: &Path) -> Result<(), StateError> {
    for entry in std::fs::read_dir(root)? {
        let entry = entry?;
        let name = entry.file_name();
        let name = name.to_string_lossy();
        let owned = ["state.", USAGE_CHECKPOINT_TEMP_PREFIX, "token_usage."]
            .iter()
            .any(|prefix| name.starts_with(prefix));
        let random = name.rsplit('.').nth(1).unwrap_or_default();
        if owned
            && name.ends_with(".tmp")
            && random.len() == 24
            && random.bytes().all(|b| b.is_ascii_hexdigit())
        {
            std::fs::remove_file(entry.path())?;
        }
    }
    Ok(())
}

/// Load the checkpoint and rebuild the journal's transient indexes.
fn load_checkpoint(root: &Path) -> Result<NativeJournal, StateError> {
    let journal_path = root.join(USAGE_CHECKPOINT);
    let mut journal: NativeJournal = match std::fs::read(&journal_path) {
        Ok(bytes) => serde_json::from_slice(&bytes)?,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => NativeJournal {
            log_offset: 0,
            records: Vec::new(),
            index: Default::default(),
            totals: Default::default(),
            cost_usd: None,
            stages: Default::default(),
        },
        Err(e) => return Err(e.into()),
    };
    // Reindex checkpoint records before folding log records through the same
    // deduplication path, so revision counts only unique accepted records.
    let records = std::mem::take(&mut journal.records);
    for record in records {
        journal.index_record(&record)?;
    }
    Ok(journal)
}

/// Fold complete lines only; the returned offset never includes an unfinished tail.
fn fold_log_from(path: &Path, offset: u64) -> Result<(Vec<UsageRecord>, u64), StateError> {
    let mut file = match File::open(path) {
        Ok(file) => file,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok((Vec::new(), offset)),
        Err(e) => return Err(e.into()),
    };
    file.seek(SeekFrom::Start(offset))?;
    let mut bytes = Vec::new();
    file.read_to_end(&mut bytes)?;
    let complete = bytes.iter().rposition(|b| *b == b'\n').map_or(0, |i| i + 1);
    let mut records = Vec::new();
    for line in bytes[..complete].split(|b| *b == b'\n') {
        let Some(parts) = crate::log_record::decode_usage_line(line)? else {
            continue;
        };
        if parts.usage.request_id.is_empty()
            || parts.corr_id.run().is_none()
            || parts.corr_id.stage_run_id().is_none()
            || parts.corr_id.stage().is_none()
            || parts.stage_path.is_none()
        {
            return Err(StateError::Other("invalid usage log identity".into()));
        }
        let stage_path = parts.stage_path.unwrap();
        records.push(UsageRecord {
            kind: parts.kind,
            corr_id: parts.corr_id,
            stage_path,
            usage: parts.usage,
        });
    }
    Ok((records, offset + complete as u64))
}

fn validate_usage_line(record: &UsageRecord, line: Option<&[u8]>) -> Result<(), StateError> {
    let line = line.ok_or_else(|| StateError::Other("native usage missing log event".into()))?;
    if !line.ends_with(b"\n") || line[..line.len() - 1].contains(&b'\n') {
        return Err(StateError::Other(
            "native usage requires one complete log line".into(),
        ));
    }
    let parts = crate::log_record::decode_usage_line(line)?
        .ok_or_else(|| StateError::Other("native usage event kind mismatch".into()))?;
    if parts.kind != record.kind {
        return Err(StateError::Other("native usage event kind mismatch".into()));
    }
    if parts.corr_id != record.corr_id
        || serde_json::to_value(&parts.usage)? != serde_json::to_value(&record.usage)?
        || parts.stage_path.as_deref() != Some(record.stage_path.as_str())
    {
        return Err(StateError::Other(
            "native usage event payload mismatch".into(),
        ));
    }
    Ok(())
}

/// Seal an unaccepted tail and append the event in one write, then sync both file and directory.
fn append_usage_line(root: &Path, line: &[u8]) -> Result<(), StateError> {
    let mut log = std::fs::OpenOptions::new()
        .create(true)
        .read(true)
        .append(true)
        .open(root.join(RUN_LOG_BLOB))?;
    let mut bytes = Vec::new();
    if log.metadata()?.len() > 0 {
        log.seek(SeekFrom::End(-1))?;
        let mut last = [0];
        log.read_exact(&mut last)?;
        if last[0] != b'\n' {
            // Even valid JSON without its terminator was never an accepted record.
            bytes.extend_from_slice(b"!\n");
        }
    }
    bytes.extend_from_slice(line);
    let written = log.write(&bytes)?;
    if written != bytes.len() {
        return Err(std::io::Error::new(
            std::io::ErrorKind::WriteZero,
            "partial native log append",
        )
        .into());
    }
    log.sync_all()?;
    File::open(root)?.sync_all()?;
    Ok(())
}

fn apply_cost(state: &mut Map<String, Value>, cost: Option<f64>) -> Result<bool, StateError> {
    match cost {
        Some(cost) => {
            let value = serde_json::to_value(cost)?;
            Ok(state.insert("total_cost_usd".into(), value.clone()) != Some(value))
        }
        None => Ok(state.remove("total_cost_usd").is_some()),
    }
}

fn stamp_revision(
    state: &mut Map<String, Value>,
    journal: &NativeJournal,
) -> Result<bool, StateError> {
    let revision = Value::from(journal.revision()?);
    Ok(state.insert("usage_revision".into(), revision.clone()) != Some(revision))
}

fn project(
    sf: &Path,
    state: &mut Map<String, Value>,
    journal: &NativeJournal,
    checkpoint: bool,
) -> Result<(), StateError> {
    let root = sf.parent().unwrap();
    let mut rows = String::new();
    for ((run, execution), (path, usage)) in &journal.stages {
        let mut row = serde_json::to_value(usage)?.as_object().unwrap().clone();
        row.insert("stage".into(), Value::String(path.replace('/', ".")));
        row.insert("run_id".into(), Value::String(run.clone()));
        row.insert("stage_run_id".into(), Value::String(execution.clone()));
        rows.push_str(&serde_json::to_string(&row)?);
        rows.push('\n');
    }
    // Journal first: either derived write can fail; the next call recomputes both.
    // The run log is authoritative between checkpoint barriers.
    if checkpoint {
        durable_replace(&root.join(USAGE_CHECKPOINT), &serde_json::to_vec(journal)?)?;
    }
    durable_replace(&root.join(TOKEN_USAGE_JSONL), rows.as_bytes())?;
    apply_cost(state, journal.projected_cost())?;
    state.insert("token_usage".into(), serde_json::to_value(&journal.totals)?);
    stamp_revision(state, journal)?;
    durable_replace(sf, &serde_json::to_vec(state)?)?;
    Ok(())
}

pub(super) fn persist_native_accounting(
    sf: &Path,
    record: Option<&UsageRecord>,
    line: Option<&[u8]>,
) -> Result<RunUsage, StateError> {
    if let Some(record) = record {
        validate_usage_line(record, line)?;
    }
    let _lock = acquire_lock(sf)?;
    let mut state = read_json_map(sf)?;
    let root = sf.parent().unwrap();
    cleanup_accounting_temps(root)?;
    let journal_path = root.join(USAGE_CHECKPOINT);
    let log_path = root.join(RUN_LOG_BLOB);
    let stamp = (
        native_file_stamp(&journal_path)?,
        native_file_stamp(&log_path)?,
    );
    let initial = stamp.0.is_none();
    let mut cache = native_cache().lock().unwrap();
    let cached = cache
        .remove(sf)
        .filter(|(cached_stamp, _)| *cached_stamp == stamp)
        .map(|(_, journal)| journal);
    drop(cache);
    let mut journal = match cached {
        Some(journal) => journal,
        None => load_checkpoint(root)?,
    };
    journal.fold_log(&log_path)?;
    if let Some(record) = record {
        if record.usage.request_id.is_empty()
            || record.corr_id.run().is_none()
            || record.corr_id.stage_run_id().is_none()
        {
            return Err(StateError::Other(
                "native usage requires run, stage_run_id and request_id".into(),
            ));
        }
        if journal.index_record(record)? {
            append_usage_line(
                root,
                line.ok_or_else(|| StateError::Other("native usage missing log event".into()))?,
            )?;
            // Ordinary log writers may have appended since the previous complete boundary.
            journal.fold_log(&log_path)?;
        }
    }
    project(sf, &mut state, &journal, record.is_none() || initial)?;
    let stamp = (
        native_file_stamp(&journal_path)?,
        native_file_stamp(&log_path)?,
    );
    // Bound process-local acceleration; eviction only costs a journal replay.
    let mut cache = native_cache().lock().unwrap();
    if cache.len() >= 64 {
        cache.clear();
    }
    cache.insert(sf.to_path_buf(), (stamp, journal));
    Ok(RunUsage::from_tree(&state))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn assert_cost_projection(cost: Option<f64>, expected: Option<f64>) {
        let mut journal: NativeJournal = serde_json::from_value(serde_json::json!({
            "log_offset": 0,
            "records": [],
        }))
        .unwrap();
        journal.cost_usd = cost;
        assert_eq!(journal.projected_cost(), expected);

        let mut state = serde_json::json!({"total_cost_usd": 99.0})
            .as_object()
            .unwrap()
            .clone();
        assert!(apply_cost(&mut state, journal.projected_cost()).unwrap());
        assert_eq!(
            state.get("total_cost_usd"),
            expected.map(Value::from).as_ref()
        );
        assert!(!apply_cost(&mut state, journal.projected_cost()).unwrap());

        state.insert("total_cost_usd".into(), Value::from(99.0));
        let dir = tempfile::tempdir().unwrap();
        let sf = dir.path().join("state.json");
        project(&sf, &mut state, &journal, false).unwrap();
        let persisted = read_json_map(&sf).unwrap();
        assert_eq!(
            persisted.get("total_cost_usd"),
            expected.map(Value::from).as_ref()
        );
    }

    #[test]
    fn positive_cost_is_projected() {
        assert_cost_projection(Some(1.25), Some(1.25));
    }

    #[test]
    fn zero_cost_is_not_projected() {
        assert_cost_projection(Some(0.0), None);
    }

    #[test]
    fn absent_cost_is_not_projected() {
        assert_cost_projection(None, None);
    }

    #[test]
    fn folding_advances_only_through_complete_lines() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join(RUN_LOG_BLOB);
        std::fs::write(&path, b"invalid\n{}\nunfinished").unwrap();
        let (records, offset) = fold_log_from(&path, 0).unwrap();
        assert!(records.is_empty());
        assert_eq!(offset, 11);
        let (records, next) = fold_log_from(&path, offset).unwrap();
        assert!(records.is_empty());
        assert_eq!(next, offset);
    }

    #[test]
    fn append_poison_seals_unaccepted_tail() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join(RUN_LOG_BLOB);
        std::fs::write(&path, b"{}").unwrap();
        append_usage_line(dir.path(), b"{}\n").unwrap();
        assert_eq!(std::fs::read(&path).unwrap(), b"{}!\n{}\n");
        append_usage_line(dir.path(), b"{}\n").unwrap();
        assert_eq!(std::fs::read(&path).unwrap(), b"{}!\n{}\n{}\n");
    }
}
