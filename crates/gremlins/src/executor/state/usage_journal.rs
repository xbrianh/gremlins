//! Native usage journal recovery, append barriers, and derived projections.

use std::borrow::Cow;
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
    #[serde(default)]
    pub(super) log_offset: u64,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    migration_cleanup: Vec<String>,
    baseline: BTreeMap<String, u64>,
    legacy_rows: String,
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
        let mut record = Cow::Borrowed(record);
        if let Some((stored_path, _)) = self.stages.get(&key) {
            let local_path = record
                .corr_id
                .stage()
                .map(|stage| stage.replace(gremlins_magic_bus::HIERARCHY_SEPARATOR, "/"));
            // An execution may continue billing after upgrading from scoped labels.
            // Keep its first label, but only accept a scope-prefix removal.
            if local_path.as_deref() == Some(record.stage_path.as_str())
                && stored_path
                    .strip_suffix(record.stage_path.as_str())
                    .is_some_and(|prefix| prefix.ends_with('/'))
            {
                record.to_mut().stage_path = stored_path.clone();
            }
        }
        let record = record.as_ref();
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

    fn is_baseline_only(&self, record: Option<&UsageRecord>) -> bool {
        record.is_none() && self.records.is_empty()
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
        let owned = [
            "state.",
            "native_accounting.",
            USAGE_CHECKPOINT_TEMP_PREFIX,
            "token_usage.",
        ]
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

fn numeric(value: Option<&Value>) -> Result<BTreeMap<String, u64>, StateError> {
    value
        .map(|v| serde_json::from_value(v.clone()).map_err(StateError::from))
        .unwrap_or_else(|| Ok(BTreeMap::new()))
}

/// Import the sampled log prefix once, then rebuild the journal's transient indexes.
fn load_checkpoint(
    root: &Path,
    state: &Map<String, Value>,
    initial: bool,
    log_len: u64,
) -> Result<NativeJournal, StateError> {
    let journal_path = root.join(USAGE_CHECKPOINT);
    let mut journal: NativeJournal = match std::fs::read(&journal_path) {
        Ok(bytes) => serde_json::from_slice(&bytes)?,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
            match std::fs::read(root.join("native_accounting.json")) {
                Ok(bytes) => {
                    let mut imported: NativeJournal = serde_json::from_slice(&bytes)?;
                    imported.log_offset = log_len;
                    imported
                }
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => NativeJournal {
                    log_offset: log_len,
                    migration_cleanup: Vec::new(),
                    baseline: numeric(state.get("token_usage"))?,
                    legacy_rows: match std::fs::read_to_string(root.join(TOKEN_USAGE_JSONL)) {
                        Ok(rows) => rows,
                        Err(e) if e.kind() == std::io::ErrorKind::NotFound => String::new(),
                        Err(e) => return Err(e.into()),
                    },
                    records: Vec::new(),
                    index: Default::default(),
                    totals: Default::default(),
                    cost_usd: None,
                    stages: Default::default(),
                },
                Err(e) => return Err(e.into()),
            }
        }
        Err(e) => return Err(e.into()),
    };
    // Reindex checkpoint records before folding log records through the same
    // deduplication path, so revision counts only unique accepted records.
    let records = std::mem::take(&mut journal.records);
    for record in records {
        journal.index_record(&record)?;
    }
    if initial && root.join("native_accounting.jsonl").exists() {
        let bytes = std::fs::read(root.join("native_accounting.jsonl"))?;
        let complete = bytes.iter().rposition(|b| *b == b'\n').map_or(0, |i| i + 1);
        for line in bytes[..complete]
            .split(|b| *b == b'\n')
            .filter(|line| !line.is_empty())
        {
            journal.index_record(&serde_json::from_slice(line)?)?;
        }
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
        {
            return Err(StateError::Other("invalid usage log identity".into()));
        }
        let stage_path = match parts.stage_path {
            Some(path) => path,
            None => parts
                .corr_id
                .stage()
                .ok_or_else(|| StateError::Other("usage missing s: (stage) segment".into()))?
                .replace(gremlins_magic_bus::HIERARCHY_SEPARATOR, "/"),
        };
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

fn retire_legacy_files(root: &Path, journal: &mut NativeJournal) -> Result<(), StateError> {
    if journal.migration_cleanup.is_empty() {
        return Ok(());
    }
    for name in &journal.migration_cleanup {
        match std::fs::remove_file(root.join(name)) {
            Ok(()) => {}
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Err(error) => return Err(error.into()),
        }
    }
    File::open(root)?.sync_all()?;
    journal.migration_cleanup.clear();
    durable_replace(&root.join(USAGE_CHECKPOINT), &serde_json::to_vec(journal)?)?;
    Ok(())
}

fn preserve_legacy_rows(
    rows_path: &Path,
    journal: &mut NativeJournal,
    record: Option<&UsageRecord>,
) -> Result<(), StateError> {
    // Only journal-owned identities are projections. Imported native rows remain baseline data.
    match std::fs::read_to_string(rows_path) {
        Ok(rows) => {
            let mut legacy = String::new();
            for line in rows.split_inclusive('\n') {
                let native = serde_json::from_str::<Value>(line).ok().is_some_and(|row| {
                    let run = row.get("run_id").and_then(Value::as_str);
                    let execution = row.get("stage_run_id").and_then(Value::as_str);
                    run.is_some()
                        && execution.is_some()
                        && (journal.stages.contains_key(&(
                            run.unwrap().to_owned(),
                            execution.unwrap().to_owned(),
                        )) || record.is_some_and(|record| {
                            record.corr_id.run() == run
                                && record.corr_id.stage_run_id() == execution
                        }))
                });
                if !native {
                    legacy.push_str(line);
                }
            }
            journal.legacy_rows = legacy;
        }
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
        Err(e) => return Err(e.into()),
    }
    Ok(())
}

fn update_baseline(
    state: &Map<String, Value>,
    journal: &mut NativeJournal,
) -> Result<(), StateError> {
    // Subtract only the committed projection, preserving intervening legacy counters.
    if let Some(marker) = state
        .get("native_accounting_projected")
        .filter(|_| state.contains_key("token_usage"))
    {
        let mut baseline = numeric(state.get("token_usage"))?;
        for (key, value) in numeric(Some(marker))? {
            let entry = baseline.entry(key.clone()).or_default();
            *entry = entry.checked_sub(value).ok_or_else(|| {
                StateError::Other("native usage projection exceeds summary".into())
            })?;
            if *entry == 0 && !journal.baseline.contains_key(&key) {
                baseline.remove(&key);
            }
        }
        journal.baseline = baseline;
    }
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
    let native = journal.totals.clone();
    let mut total = journal.baseline.clone();
    add(&mut total, native.clone())?;
    let mut rows = journal.legacy_rows.clone();
    if !rows.is_empty() && !rows.ends_with('\n') {
        rows.push('\n');
    }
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
    state.insert("token_usage".into(), serde_json::to_value(total)?);
    stamp_revision(state, journal)?;
    state.insert(
        "native_accounting_projected".into(),
        serde_json::to_value(native)?,
    );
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
    let rows_path = root.join(TOKEN_USAGE_JSONL);
    let log_path = root.join(RUN_LOG_BLOB);
    let stamp = (
        native_file_stamp(&journal_path)?,
        native_file_stamp(&log_path)?,
    );
    let initial = stamp.0.is_none();
    // Use the pre-load sample, never a later length: concurrent ordinary
    // log writes after that boundary must still be replayed.
    let log_len = stamp.1.as_ref().map_or(0, |meta| meta.len);
    let mut cache = native_cache().lock().unwrap();
    let cached = cache
        .remove(sf)
        .filter(|(cached_stamp, _)| *cached_stamp == stamp)
        .map(|(_, journal)| journal);
    drop(cache);
    let mut journal = match cached {
        Some(journal) => journal,
        None => load_checkpoint(root, &state, initial, log_len)?,
    };
    journal.fold_log(&log_path)?;
    if initial {
        journal.migration_cleanup = ["native_accounting.json", "native_accounting.jsonl"]
            .into_iter()
            .filter(|name| root.join(name).exists())
            .map(str::to_owned)
            .collect();
        // The sampled prefix is imported, not replayed.
        durable_replace(&journal_path, &serde_json::to_vec(&journal)?)?;
    }
    retire_legacy_files(root, &mut journal)?;
    // Baseline-only checkpoints preserve legacy formatting and absence of rows.
    if journal.is_baseline_only(record) {
        let mut changed = apply_cost(&mut state, journal.projected_cost())?;
        changed |= stamp_revision(&mut state, &journal)?;
        if !state.contains_key("token_usage") && !journal.baseline.is_empty() {
            state.insert(
                "token_usage".into(),
                serde_json::to_value(&journal.baseline)?,
            );
            changed = true;
        }
        if changed {
            durable_replace(sf, &serde_json::to_vec(&state)?)?;
        }
        if !rows_path.exists() && !journal.legacy_rows.is_empty() {
            durable_replace(&rows_path, journal.legacy_rows.as_bytes())?;
        }
        durable_replace(&journal_path, &serde_json::to_vec(&journal)?)?;
    } else {
        preserve_legacy_rows(&rows_path, &mut journal, record)?;
        update_baseline(&state, &mut journal)?;
        if let Some(record) = record {
            if record.usage.request_id.is_empty()
                || record.corr_id.run().is_none()
                || record.corr_id.stage_run_id().is_none()
            {
                return Err(StateError::Other(
                    "native usage requires run, stage_run_id and request_id".into(),
                ));
            }
            // Establish the imported baseline before the first append can commit.
            if initial {
                durable_replace(&journal_path, &serde_json::to_vec(&journal)?)?;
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
    }
    Ok(RunUsage::from_tree(&state))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn assert_cost_projection(cost: Option<f64>, expected: Option<f64>) {
        let mut journal: NativeJournal = serde_json::from_value(serde_json::json!({
            "baseline": {},
            "legacy_rows": "",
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
