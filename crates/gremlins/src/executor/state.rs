//! state.json I/O, flock-guarded updates, StateData, and artifact registry.
//!
//! Every `state.json` mutation goes through [`write_state`] or [`locked_update`],
//! both of which hold the flock. Reads ([`read_str`], [`read_field`], [`get_field`],
//! [`stage_error`]) are lock-free snapshot reads, safe because
//! every mutation is rename-atomic.
//!
//! The [`StateStore`] trait merges the old `StateStore` with the old
//! `ArtifactRegistry` + `LocalizedArtifactRegistry` traits so that a single
//! backend handles both state.json and artifact storage.

use std::collections::{HashMap, HashSet};
use std::fmt::Debug;
use std::fs::File;
use std::io::Read;
use std::os::fd::AsRawFd;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use serde_json::{Map, Value};

use crate::artifacts::uri::Uri;
use crate::config;

#[cfg(test)]
mod publication_tests;
mod resume;
mod revision;

/// **Finished-marker guarantee.** If `FINISHED_MARKER` exists, the attempt is done: every state store blob the run opened is written, flushed and closed, and its terminal fields are set. This holds for success, failure, stop and kill. It is guaranteed by ownership: a run owns every writer it starts, joins them before finishing, and `write_terminal_state` writes the marker after the terminal fields. Stop and kill wait for the run task and its log writer before writing the marker. A run must never detach a task that writes to its store. Writes made out of band by tasks the run didn't start are not covered. Clients check the marker, read once, and trust it; never add sleeps, retries or length checks. If a reader sees the marker with incomplete data, that is a daemon ordering bug: fix the writer side and add a case to `finished_marker_is_last_write`.
pub(crate) const FINISHED_MARKER: &str = "finished";
pub(crate) const RUN_LOG_BLOB: &str = "log";

pub(crate) const ACTIVE_INVOCATIONS: &str = "active_invocations";

/// Apply an entry update in place; removals never create or repair a map.
fn patch_map(data: &mut Map<String, Value>, key: &str, entry_id: &str, value: Option<Value>) {
    match value {
        Some(value) => {
            let field = data.entry(key).or_insert_with(|| Value::Object(Map::new()));
            if !field.is_object() {
                *field = Value::Object(Map::new());
            }
            if let Some(entries) = field.as_object_mut() {
                entries.insert(entry_id.into(), value);
            }
        }
        None => {
            if let Some(entries) = data.get_mut(key).and_then(Value::as_object_mut) {
                entries.remove(entry_id);
            }
        }
    }
}

type BackendResolver =
    dyn Fn(&str) -> Option<Result<Box<dyn StateStore + Send + Sync>, StateError>> + Send + Sync;

fn backend_resolvers(
) -> &'static std::sync::RwLock<std::collections::BTreeMap<String, Arc<BackendResolver>>> {
    static RESOLVERS: std::sync::OnceLock<
        std::sync::RwLock<std::collections::BTreeMap<String, Arc<BackendResolver>>>,
    > = std::sync::OnceLock::new();
    RESOLVERS.get_or_init(Default::default)
}

// ---------------------------------------------------------------------------
// Error types
// ---------------------------------------------------------------------------

#[derive(Debug, thiserror::Error)]
pub enum StateError {
    #[error("io error: {0}")]
    Io(#[from] std::io::Error),
    #[error("json error: {0}")]
    Json(#[from] serde_json::Error),
    #[error("{0}")]
    Other(String),
}

#[derive(Debug, thiserror::Error)]
#[error("artifact not bound: {key:?}")]
pub struct MissingArtifact {
    pub key: String,
}

#[derive(Debug, thiserror::Error)]
#[error("duplicate artifact: {key:?} already bound to {existing:?}, cannot rebind to {incoming:?}")]
pub struct DuplicateArtifact {
    pub key: String,
    pub existing: String,
    pub incoming: String,
}

/// Controls behaviour when a key being merged is already registered.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Collision {
    /// Return a [`DuplicateArtifact`] error.
    Error,
    /// Skip the key silently.
    Ignore,
}

// ---------------------------------------------------------------------------
// StateBlob / BlobMode
// ---------------------------------------------------------------------------

/// A general handle for named state-directory files.
pub trait StateBlob: std::io::Read + std::io::Write + std::io::Seek + Send {}
impl<T: std::io::Read + std::io::Write + std::io::Seek + Send> StateBlob for T {}

/// An owned, read-only handle to a generic state blob.
///
/// Dropping the reader closes the underlying handle.
pub struct GremlinBlobReader(pub(crate) Box<dyn StateBlob>);

impl std::io::Read for GremlinBlobReader {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        self.0.read(buf)
    }
}

impl std::io::Seek for GremlinBlobReader {
    fn seek(&mut self, pos: std::io::SeekFrom) -> std::io::Result<u64> {
        self.0.seek(pos)
    }
}

/// How to open a named blob.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BlobMode {
    /// Open an existing file for reading only. Fails if absent.
    Read,
    /// Open an existing file for reading and writing. Fails if absent.
    #[allow(dead_code)]
    ReadWrite,
    /// Create or truncate for writing.
    Write,
    /// Create or append.
    Append,
}

/// Name of the append-only JSONL file that records per-stage token usage.
pub(crate) const TOKEN_USAGE_JSONL: &str = "token_usage.jsonl";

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

#[derive(Clone, serde::Serialize, serde::Deserialize)]
struct NativeJournal {
    baseline: std::collections::BTreeMap<String, u64>,
    legacy_rows: String,
    records: Vec<super::accounting::UsageRecord>,
    #[serde(skip)]
    index: HashMap<String, usize>,
    #[serde(skip)]
    totals: std::collections::BTreeMap<String, u64>,
    #[serde(skip)]
    stages: std::collections::BTreeMap<
        (String, String),
        (String, std::collections::BTreeMap<String, u64>),
    >,
}

impl NativeJournal {
    fn index_record(
        &mut self,
        record: &super::accounting::UsageRecord,
    ) -> Result<bool, StateError> {
        use super::accounting::{add, counters};
        if let Some(index) = self.index.get(&record.usage.request_id) {
            if serde_json::to_value(&self.records[*index])? != serde_json::to_value(record)? {
                return Err(StateError::Other(
                    "conflicting duplicate native usage request".into(),
                ));
            }
            return Ok(false);
        }
        let values = counters(record)?;
        let key = (
            record.corr_id.run().unwrap_or_default().into(),
            record.corr_id.stage_run_id().unwrap_or_default().into(),
        );
        let stage = self
            .stages
            .entry(key)
            .or_insert_with(|| (record.stage_path.clone(), Default::default()));
        if stage.0 != record.stage_path {
            return Err(StateError::Other("inconsistent native stage path".into()));
        }
        add(&mut stage.1, values.clone())?;
        add(&mut self.totals, values)?;
        self.index
            .insert(record.usage.request_id.clone(), self.records.len());
        self.records.push(record.clone());
        Ok(true)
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

struct RemoveOnDrop(PathBuf);
impl Drop for RemoveOnDrop {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.0);
    }
}

fn durable_replace(path: &Path, bytes: &[u8]) -> Result<(), StateError> {
    use std::io::Write;
    let tmp = path.with_extension(format!("{}.tmp", rand_hex(12)));
    let _cleanup = RemoveOnDrop(tmp.clone());
    let mut file = std::fs::OpenOptions::new()
        .create_new(true)
        .write(true)
        .open(&tmp)?;
    file.write_all(bytes)?;
    file.sync_all()?;
    std::fs::rename(&tmp, path)?;
    File::open(path.parent().unwrap())?.sync_all()?;
    Ok(())
}

// Called only while the state flock excludes all accounting writers.
fn cleanup_accounting_temps(root: &Path) -> Result<(), StateError> {
    for entry in std::fs::read_dir(root)? {
        let entry = entry?;
        let name = entry.file_name();
        let name = name.to_string_lossy();
        let owned = ["state.", "native_accounting.", "token_usage."]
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

fn persist_native_accounting(
    sf: &Path,
    record: Option<&super::accounting::UsageRecord>,
) -> Result<(), StateError> {
    use super::accounting::add;
    use std::collections::BTreeMap;
    let _lock = acquire_lock(sf)?;
    let mut state = read_json_map(sf)?;
    let root = sf.parent().unwrap();
    cleanup_accounting_temps(root)?;
    let journal_path = root.join("native_accounting.json");
    let rows_path = root.join(TOKEN_USAGE_JSONL);
    let wal_path = root.join("native_accounting.jsonl");
    let stamp = (
        native_file_stamp(&journal_path)?,
        native_file_stamp(&wal_path)?,
    );
    let wal_len = stamp.1.as_ref().map_or(0, |meta| meta.len);
    let mut cache = native_cache().lock().unwrap();
    let cached = cache
        .remove(sf)
        .filter(|(cached_stamp, _)| *cached_stamp == stamp)
        .map(|(_, journal)| journal);
    drop(cache);
    let numeric = |value: Option<&Value>| -> Result<BTreeMap<String, u64>, StateError> {
        value
            .map(|v| serde_json::from_value(v.clone()).map_err(StateError::from))
            .unwrap_or_else(|| Ok(BTreeMap::new()))
    };
    let mut journal: NativeJournal = if let Some(journal) = cached {
        journal
    } else {
        let mut journal: NativeJournal = match std::fs::read(&journal_path) {
            Ok(bytes) => serde_json::from_slice(&bytes)?,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound && record.is_none() => return Ok(()),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => NativeJournal {
                baseline: numeric(state.get("token_usage"))?,
                legacy_rows: match std::fs::read_to_string(&rows_path) {
                    Ok(rows) => rows,
                    Err(e) if e.kind() == std::io::ErrorKind::NotFound => String::new(),
                    Err(e) => return Err(e.into()),
                },
                records: Vec::new(),
                index: Default::default(),
                totals: Default::default(),
                stages: Default::default(),
            },
            Err(e) => return Err(e.into()),
        };
        let records = std::mem::take(&mut journal.records);
        for record in records {
            journal.index_record(&record)?;
        }
        if wal_len > 0 {
            let bytes = std::fs::read(&wal_path)?;
            let complete = bytes.iter().rposition(|b| *b == b'\n').map_or(0, |i| i + 1);
            for line in bytes[..complete]
                .split(|b| *b == b'\n')
                .filter(|line| !line.is_empty())
            {
                journal.index_record(&serde_json::from_slice(line)?)?;
            }
            if complete < bytes.len() {
                let wal = std::fs::OpenOptions::new().write(true).open(&wal_path)?;
                wal.set_len(complete as u64)?;
                wal.sync_all()?;
            }
        }
        journal
    };
    // Only journal-owned identities are projections. Imported native rows remain
    // baseline data, even when their stage path or invocation ID matches locally.
    match std::fs::read_to_string(&rows_path) {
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
    // The marker is committed with the summary. Subtract only what was actually
    // projected, preserving legacy command counters added between executions.
    if let Some(marker) = state.get("native_accounting_projected") {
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
    let initial = !journal_path.exists();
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
            use std::io::Write;
            let mut wal = std::fs::OpenOptions::new()
                .create(true)
                .append(true)
                .open(&wal_path)?;
            let mut bytes = serde_json::to_vec(record)?;
            bytes.push(b'\n');
            wal.write_all(&bytes)?;
            wal.sync_all()?;
            File::open(root)?.sync_all()?;
        }
    }
    let native = journal.totals.clone();
    let stages = &journal.stages;
    let mut total = journal.baseline.clone();
    add(&mut total, native.clone())?;
    let mut rows = journal.legacy_rows.clone();
    if !rows.is_empty() && !rows.ends_with('\n') {
        rows.push('\n');
    }
    for ((run, execution), (path, usage)) in stages {
        let mut row = serde_json::to_value(usage)?.as_object().unwrap().clone();
        row.insert("stage".into(), Value::String(path.replace('/', ".")));
        row.insert("run_id".into(), Value::String(run.clone()));
        row.insert("stage_run_id".into(), Value::String(execution.clone()));
        rows.push_str(&serde_json::to_string(&row)?);
        rows.push('\n');
    }
    // Journal first: either derived write can fail; the next call recomputes both.
    // The append log is authoritative between barriers. JSON remains a compatible
    // checkpoint for existing readers and imported pre-WAL journals.
    if record.is_none() || initial {
        durable_replace(&journal_path, &serde_json::to_vec(&journal)?)?;
    }
    durable_replace(&rows_path, rows.as_bytes())?;
    state.insert("token_usage".into(), serde_json::to_value(total)?);
    state.insert(
        "native_accounting_projected".into(),
        serde_json::to_value(native)?,
    );
    durable_replace(sf, &serde_json::to_vec(&state)?)?;
    let stamp = (
        native_file_stamp(&journal_path)?,
        native_file_stamp(&wal_path)?,
    );
    // Bound process-local acceleration; eviction only costs a journal replay.
    let mut cache = native_cache().lock().unwrap();
    if cache.len() >= 64 {
        cache.clear();
    }
    cache.insert(sf.to_path_buf(), (stamp, journal));
    Ok(())
}

// ---------------------------------------------------------------------------
// Checkout
// ---------------------------------------------------------------------------

/// The result of localizing a registry subset via [`StateStore::checkout_registry`].
///
/// The `store` field is the scoped store that only allows access to the
/// checked-out keys, and `artifact_dir` is where that scoped store writes its
/// artifacts on disk.
#[derive(Debug)]
pub struct Checkout {
    pub store: Box<dyn StateStore>,
    pub artifact_dir: PathBuf,
}

// ---------------------------------------------------------------------------
// StateStore trait — the unified storage backend seam
// ---------------------------------------------------------------------------

/// The set of operations that the executor runtime requires from a storage
/// backend: state.json reads/writes, blob I/O, and artifact registry
/// operations.
///
/// Implemented by [`FileSystemStateStore`] (the real filesystem-backed store).
#[async_trait::async_trait]
pub trait StateStore: Send + Sync + Debug {
    // --- state.json ---

    /// Lock-free snapshot of the full state tree.
    fn state_tree(&self) -> Map<String, Value>;

    /// Write `data` as `state.json` into the store's directory.
    fn write_state(&self, data: &Map<String, Value>) -> Result<(), StateError>;

    /// Merge resume fields under the state lock, optionally replacing the definition.
    /// Backends must explicitly opt in to transactional resume publication.
    fn publish_resume(
        &self,
        _fields: &Map<String, Value>,
        _definition: Option<&[u8]>,
    ) -> Result<(), String> {
        Err("resume publication is unsupported by this state store".into())
    }

    /// Compare the entire planned state under the publication lock before writing.
    /// Backends must not implement this as a separate read followed by a write.
    /// Success includes durable terminal-marker invalidation before dispatch.
    /// Errors after commit must identify that publication committed and requires recovery.
    fn publish_resume_conditional(
        &self,
        _expected: &Map<String, Value>,
        _fields: &Map<String, Value>,
        _definition: Option<&[u8]>,
        _metadata: &Map<String, Value>,
    ) -> Result<(), String> {
        Err("conditional resume publication is unsupported by this state store".into())
    }

    /// Replace a terminal run's active definition conditionally, preserving terminal markers.
    fn publish_snapshot_conditional(
        &self,
        _expected: &Map<String, Value>,
        _definition: &[u8],
    ) -> Result<(), String> {
        Err("conditional snapshot publication is unsupported by this state store".into())
    }

    /// Publish the launch snapshot and its initial immutable revision.
    fn initialize_definition(&self, _definition: &[u8]) -> Result<(), String> {
        Err("definition initialization is unsupported by this state store".into())
    }

    /// Read an immutable definition snapshot without consulting source files.
    fn read_definition_revision(&self, id: &str) -> Result<Vec<u8>, String> {
        if id.is_empty() || !id.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'-') {
            return Err("invalid definition revision ID".into());
        }
        let mut blob = self
            .open(&format!("definition-revisions/{id}.json"), BlobMode::Read)
            .map_err(|e| e.to_string())?;
        let mut bytes = Vec::new();
        std::io::Read::read_to_end(&mut blob, &mut bytes).map_err(|e| e.to_string())?;
        Ok(bytes)
    }

    /// Remove the terminal marker through the selected backend.
    fn clear_finished(&self) -> Result<(), String> {
        Err("terminal marker cleanup is unsupported by this state store".into())
    }

    /// Restore an interrupted resume. Returns whether a recovery journal existed.
    fn recover_resume(&self) -> Result<bool, String> {
        Err("resume recovery is unsupported by this state store".into())
    }

    /// Open a named blob in the state directory. Creates parent directories
    /// as needed. The returned handle supports Read + Write + Seek.
    fn open(&self, name: &str, mode: BlobMode) -> Result<Box<dyn StateBlob>, StateError>;

    /// Check whether a named blob exists without creating it.
    fn exists(&self, name: &str) -> bool;

    /// Remove a stale bail file for the given attempt.
    fn clear_stage_error(&self, attempt: &str);

    // --- reads ---

    /// Lock-free snapshot read. Falsy values read as `""`.
    fn read_str(&self, field: &str) -> String;

    /// Present, non-null value — `None` when absent or null.
    fn read_field(&self, field: &str) -> Option<Value>;

    /// Value with fallback to its default.
    fn get_field(&self, field: &str) -> Option<Value>;

    /// The bail record for the current attempt, if any.
    fn stage_error(&self) -> Option<Map<String, Value>>;

    /// Read a specific attempt's structured bail record without hiding read errors.
    /// Backends without history support may only answer for the current attempt.
    fn stage_error_for_attempt(&self, attempt: &str) -> Result<Option<Map<String, Value>>, String> {
        if attempt_of(&self.state_tree()) != attempt {
            return Err("historical bail lookup is unsupported by this state store".into());
        }
        let error = self.stage_error();
        if attempt_of(&self.state_tree()) != attempt {
            return Err("bail lookup conflict: attempt changed during lookup".into());
        }
        Ok(error)
    }

    // --- writes ---

    fn patch(&self, delete: &[String], fields: &Map<String, Value>);

    /// Atomically update one map entry, preserving sibling entries and empty objects.
    /// Inserts replace missing or malformed maps; removals leave them untouched.
    /// Backends must serialize the entire update with other state mutations.
    fn patch_map_entry(&self, key: &str, entry_id: &str, value: Option<Value>);

    /// Record a child attempt without replacing sibling attempts.
    fn patch_parallel_attempt(&self, child_key: &str, attempt: &str) {
        if !attempt.is_empty() {
            self.patch_map_entry("parallel_attempts", child_key, Some(Value::from(attempt)));
        }
    }

    /// Write a bail record with first-writer-wins semantics.
    fn record_stage_error(&self, class: &str, detail: &str);

    fn accumulate_token_usage(&self, usage: &HashMap<String, i64>);

    /// Reject unsupported explicit native execution before dispatch.
    fn validate_native_accounting(&self) -> Result<(), StateError> {
        Err(StateError::Other(
            "native accounting unsupported by this store".into(),
        ))
    }

    /// Recovery is harmless for legacy/custom stores with no native journal.
    fn native_accounting(
        &self,
        record: Option<&super::accounting::UsageRecord>,
    ) -> Result<(), StateError> {
        if record.is_none() {
            Ok(())
        } else {
            Err(StateError::Other(
                "native accounting persistence unsupported by this store".into(),
            ))
        }
    }

    /// Append one pre-serialized stage row, serialized with native projections.
    fn append_stage_usage(&self, row: &str) -> Result<(), StateError> {
        use std::io::Write;
        writeln!(self.open(TOKEN_USAGE_JSONL, BlobMode::Append)?, "{row}")?;
        Ok(())
    }

    /// Durable outer-agent conversational totals for this exact run.
    fn outer_conversational_usage(
        &self,
        run_id: &str,
    ) -> Result<gremlins_magic_bus::stats::UsageStats, StateError> {
        use super::accounting::{add, counters};
        self.native_accounting(None)?;
        let mut total = std::collections::BTreeMap::new();
        if self.exists("native_accounting.json") {
            let journal: NativeJournal =
                serde_json::from_reader(self.open("native_accounting.json", BlobMode::Read)?)?;
            for record in journal.records {
                // Unknown legacy kinds are conversational. New producers mark compaction explicitly.
                if record.corr_id.run() == Some(run_id)
                    && record.usage.agent_id.is_empty()
                    && record.usage.request_kind != "compaction"
                {
                    add(&mut total, counters(&record)?)?;
                }
            }
        }
        let mut value = serde_json::to_value(total)?;
        value
            .as_object_mut()
            .unwrap()
            .entry("turns")
            .or_insert(Value::from(0));
        Ok(serde_json::from_value(value)?)
    }

    /// Create the `finished` marker and patch terminal fields.
    fn write_terminal_state(&self, exit_code: i32);

    fn add_subprocess_cost(&self, amount: f64);

    // --- artifact registry ---

    /// Return the data URI (storage path or external URI) bound to `key`.
    async fn data_uri(&self, key: &str) -> Result<String, MissingArtifact>;

    /// Read the content of the artifact identified by `uri_str`,
    /// optionally extracting a JSON path segment.
    async fn content(
        &self,
        uri_str: &str,
        json_path: Option<&str>,
    ) -> Result<String, Box<dyn std::error::Error>>;

    /// Whether `key` is currently registered.
    async fn is_registered(&self, key: &str) -> bool;

    /// Compute the canonical filesystem path for `uri` without touching the registry.
    async fn path_for_uri(&self, uri: &Uri) -> Result<String, Box<dyn std::error::Error>>;

    /// Bind `key` to `path` and persist.
    async fn commit(&self, key: &str, path: &str) -> Result<(), Box<dyn std::error::Error>>;

    /// Write `content` to the path for `uri`, then commit.
    async fn write_into_registry(
        &self,
        uri: &Uri,
        content: &str,
    ) -> Result<String, Box<dyn std::error::Error>>;

    /// Copy a filesystem file into the registry under `uri`.
    async fn copy_into_registry(
        &self,
        uri: &Uri,
        source: &Path,
    ) -> Result<String, Box<dyn std::error::Error>> {
        let content = tokio::fs::read_to_string(source).await?;
        self.write_into_registry(uri, &content).await
    }

    /// All artifact URIs currently registered.
    async fn keys(&self) -> Vec<String>;

    /// The subset of `uris` with no registered regular file behind them, in
    /// request order. Read-only; I/O and registry errors are reported, never
    /// folded into "missing".
    async fn missing_artifacts(
        &self,
        _uris: &[String],
    ) -> Result<Vec<String>, Box<dyn std::error::Error>> {
        Err("artifact existence queries are unsupported by this store".into())
    }

    /// Merge every artifact from `other` into `self`.
    ///
    /// When `key_prefix` is set, each key from `other` is registered under
    /// both `artifact://{prefix}/{bare}` and its original key (if different).
    /// `collision` controls what happens when a destination key is already
    /// registered. Returns the number of keys merged.
    async fn join(
        &self,
        other: &(dyn StateStore + Sync),
        collision: Collision,
        key_prefix: Option<&str>,
    ) -> Result<usize, Box<dyn std::error::Error>> {
        join_state_via_content(self, other, collision, key_prefix).await
    }

    /// Fork this store for a child gremlin.
    ///
    /// Creates the child's state directory, copies parent artifacts,
    /// copies parent registry bindings, writes initial `state.json`
    /// (with `id` stamped), and returns a `StateStore` pointed at the child.
    async fn fork(
        &self,
        child_gremlin_id: &str,
    ) -> Result<Box<dyn StateStore + Send + Sync>, Box<dyn std::error::Error>>;

    /// Fork this store into a new attempt directory under the same gremlin id.
    ///
    /// `keys` are the artifact keys to preserve (stage outputs before the
    /// resume point plus bootstrap artifacts). `rewind_state` is the rewound
    /// `state.json` for the new attempt. Backends that do not support resuming
    /// into a new attempt return [`std::io::ErrorKind::Unsupported`].
    async fn fork_to_stage(
        &self,
        keys: &[String],
        rewind_state: &Map<String, Value>,
    ) -> Result<Box<dyn StateStore + Send + Sync>, Box<dyn std::error::Error>> {
        let _ = (keys, rewind_state);
        Err(Box::new(std::io::Error::new(
            std::io::ErrorKind::Unsupported,
            "fork_to_stage not supported for this store type",
        )))
    }

    /// Fork into a new attempt, optionally replacing its definition snapshot.
    /// Existing backends retain their flagless behavior; replacement requires
    /// explicit backend support.
    async fn fork_to_stage_with_definition(
        &self,
        keys: &[String],
        rewind_state: &Map<String, Value>,
        definition: Option<&[u8]>,
    ) -> Result<Box<dyn StateStore + Send + Sync>, Box<dyn std::error::Error>> {
        if definition.is_some() {
            return Err(Box::new(std::io::Error::new(
                std::io::ErrorKind::Unsupported,
                "definition replacement not supported for this store type",
            )));
        }
        self.fork_to_stage(keys, rewind_state).await
    }

    /// Atomically reject stale source state before publishing a new attempt.
    async fn fork_to_stage_conditional(
        &self,
        _expected: &Map<String, Value>,
        _keys: &[String],
        _rewind_state: &Map<String, Value>,
        _definition: Option<&[u8]>,
    ) -> Result<Box<dyn StateStore + Send + Sync>, Box<dyn std::error::Error>> {
        Err("conditional stage fork is unsupported by this state store".into())
    }

    /// Produce a localized (filesystem-scoped) store containing only the
    /// given subset of keys. The returned store lives in a separate
    /// directory so that unscoped artifacts cannot be discovered by
    /// sniffing the filesystem.
    async fn checkout_registry(
        &self,
        keys: &[String],
    ) -> Result<Checkout, Box<dyn std::error::Error>> {
        let _ = keys;
        Err(Box::new(std::io::Error::new(
            std::io::ErrorKind::Unsupported,
            "checkout not supported for this store type",
        )))
    }

    /// Enable downcast to concrete store types (for optimisation paths).
    /// Default returns `None` — backends that support downcasting override this.
    fn as_any(&self) -> Option<&dyn std::any::Any> {
        None
    }

    /// Remove the store's private state directory. Best-effort: a failed
    /// removal logs a warning and never aborts teardown.
    ///
    /// Defaults to a no-op so backends without a removable directory (or
    /// whose directory is owned elsewhere) are unaffected.
    fn clean(&self) {
        // Default no-op.
    }

    // --- locality ---

    /// Opaque, human-readable description of the store's state location.
    /// Not a path — callers must not parse this into a path and perform I/O.
    fn state_uri_display(&self) -> String {
        String::new()
    }

    /// Opaque, human-readable description of the store's artifact location.
    /// Not a path — callers must not parse this into a path and perform I/O.
    fn artifact_uri_display(&self) -> String {
        String::new()
    }
}

// ---------------------------------------------------------------------------
// join_state_via_content — content-based merge fallback
// ---------------------------------------------------------------------------

/// Content-based merge implementation used by the default
/// [`StateStore::join`] and as a fallback by backends that
/// cannot do a direct file-copy optimisation.
async fn join_state_via_content<D: StateStore + Sync + ?Sized>(
    dest: &D,
    src: &(dyn StateStore + Sync),
    collision: Collision,
    key_prefix: Option<&str>,
) -> Result<usize, Box<dyn std::error::Error>> {
    let mut merged = 0usize;
    for key in src.keys().await {
        let data_uri = src.data_uri(&key).await.unwrap_or_default();
        if data_uri.is_empty() {
            continue;
        }

        // Snapshot content from the source before we compute destination
        // keys or check collisions.
        let content = src.content(&key, None).await.unwrap_or_default();

        let bare = key.strip_prefix("artifact://").unwrap_or(&key);
        let dest_key = if let Some(prefix) = key_prefix {
            format!("artifact://{}/{}", prefix, bare)
        } else {
            key.clone()
        };

        // Check for collisions on the primary destination key.
        if dest.is_registered(&dest_key).await {
            match collision {
                Collision::Error => {
                    let existing = dest.data_uri(&dest_key).await.unwrap_or_default();
                    return Err(Box::new(DuplicateArtifact {
                        key: dest_key,
                        existing,
                        incoming: data_uri,
                    }));
                }
                Collision::Ignore => continue,
            }
        }

        // When a prefix is in use, also check collisions on the
        // original (un-prefixed) key before committing anything.
        if key_prefix.is_some() && key != dest_key && dest.is_registered(&key).await {
            match collision {
                Collision::Error => {
                    let existing = dest.data_uri(&key).await.unwrap_or_default();
                    return Err(Box::new(DuplicateArtifact {
                        key,
                        existing,
                        incoming: data_uri,
                    }));
                }
                Collision::Ignore => {
                    // Fall through — skip the alias below.
                }
            }
        }

        let dest_uri = Uri::parse(&dest_key).map_err(|e| {
            Box::new(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                format!("invalid destination URI {dest_key:?}: {e}"),
            ))
        })?;
        let _new_path = dest.write_into_registry(&dest_uri, &content).await?;
        merged += 1;

        // Also register under the original (un-prefixed) key so
        // downstream stages can reference child artifacts by their
        // bound URI.
        if key_prefix.is_some() && key != dest_key && !dest.is_registered(&key).await {
            let alias_uri = Uri::parse(&key).map_err(|e| {
                Box::new(std::io::Error::new(
                    std::io::ErrorKind::InvalidInput,
                    format!("invalid alias URI {key:?}: {e}"),
                ))
            })?;
            dest.write_into_registry(&alias_uri, &content).await?;
            merged += 1;
        }
    }
    Ok(merged)
}

/// Whether `data_uri` points to a filesystem path that can be copied.
///
/// Returns `true` for absolute paths (`/…`).
/// Returns `false` for non-file URIs (`http://`, `s3://`, `data:`, etc.).
fn is_file_artifact(data_uri: &str) -> bool {
    data_uri.starts_with('/')
}

/// Validate that a gremlin id conforms to the format rules.
///
/// Accepts `:` as a hierarchy separator between `[A-Za-z0-9_-]+` components.
/// Rejects empty strings, strings containing `..`, `:` at start/end, and `::`.
///
/// This does **not** guarantee the id is safe as a raw filesystem path
/// segment — callers must apply [`state_safe_id`] before using the
/// result in a path.
///
/// Public entry point used by both [`StateData::new`]/[`StateData::open`] and
/// [`super::gremlin::validate_gremlin_id`].
pub(crate) fn validate_gremlin_id_format(id: &str) -> Result<(), StateError> {
    if id.is_empty()
        || id.contains("..")
        || id.starts_with(':')
        || id.ends_with(':')
        || id.contains("::")
    {
        return Err(StateError::Other(format!("invalid gremlin id {id:?}")));
    }
    if !id.split(':').all(|comp| {
        !comp.is_empty()
            && comp
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_')
    }) {
        return Err(StateError::Other(format!("invalid gremlin id {id:?}")));
    }
    Ok(())
}

/// Replace `:` with `=` so a hierarchical gremlin id can be used in a
/// filesystem path. macOS maps `:` to `/` at the POSIX layer (legacy HFS
/// compatibility), so raw `:` in a directory name is unsafe.
///
/// `=` is outside the id alphabet (`[A-Za-z0-9_-]`) and therefore cannot
/// appear in a valid gremlin id, so the mapping is reversible and unambiguous:
/// distinct ids map to distinct directory names and [`reverse_state_safe_id`]
/// recovers the original id. Existing hyphenated ids encode to themselves,
/// preserving backward compatibility with pre-hierarchy state directories.
pub(crate) fn state_safe_id(id: &str) -> String {
    id.replace(':', "=")
}

/// Recover the original hierarchical gremlin id from its
/// [`state_safe_id`]-encoded filesystem-safe form.
pub(crate) fn reverse_state_safe_id(encoded: &str) -> String {
    encoded.replace('=', ":")
}

// ---------------------------------------------------------------------------
// StateRoot — private enum for persistent vs temp-backed storage
// ---------------------------------------------------------------------------

enum StateRoot {
    Path(PathBuf),
    Temp(tempfile::TempDir),
}

impl StateRoot {
    fn path(&self) -> &Path {
        match self {
            StateRoot::Path(p) => p.as_path(),
            StateRoot::Temp(t) => t.path(),
        }
    }

    fn is_temp(&self) -> bool {
        matches!(self, StateRoot::Temp(_))
    }
}

impl std::fmt::Debug for StateRoot {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            StateRoot::Path(p) => f.debug_tuple("Path").field(p).finish(),
            StateRoot::Temp(t) => f.debug_tuple("Temp").field(&t.path()).finish(),
        }
    }
}

// ---------------------------------------------------------------------------
// FileSystemStateStore — filesystem-backed implementation
// ---------------------------------------------------------------------------

#[derive(Debug)]
pub struct FileSystemStateStore {
    root: StateRoot,
}

impl FileSystemStateStore {
    fn state_file(&self) -> PathBuf {
        self.root.path().join("state.json")
    }

    fn registry_path(&self) -> PathBuf {
        self.root.path().join("registry.json")
    }

    /// Create a new state directory, write initial state.json, return a live store.
    pub fn create(
        gremlin_id: &str,
        initial: &Map<String, Value>,
        ephemeral: bool,
    ) -> Result<Self, StateError> {
        validate_gremlin_id_format(gremlin_id)?;
        if ephemeral {
            let temp = tempfile::TempDir::new().map_err(StateError::Io)?;
            let state_dir = temp.path().to_path_buf();
            std::fs::create_dir_all(state_dir.join("artifacts"))?;
            write_state(&state_dir, initial)?;
            Ok(FileSystemStateStore {
                root: StateRoot::Temp(temp),
            })
        } else {
            let state_dir = attempt_dir_path(gremlin_id, 1);
            std::fs::create_dir_all(&state_dir)?;
            std::fs::create_dir_all(state_dir.join("artifacts"))?;
            write_state(&state_dir, initial)?;
            Ok(FileSystemStateStore {
                root: StateRoot::Path(state_dir),
            })
        }
    }

    /// Open an existing state directory. Does NOT write anything.
    ///
    /// Lists `state_root/<gremlin_id>-*` and opens the lexicographically
    /// largest attempt directory.
    pub fn open(gremlin_id: &str) -> Result<Self, StateError> {
        validate_gremlin_id_format(gremlin_id)?;
        let state_dir = latest_attempt_dir(gremlin_id)?;
        Ok(FileSystemStateStore {
            root: StateRoot::Path(state_dir),
        })
    }

    /// Open a store from an explicit path (for callers that already have a
    /// state directory path, e.g. the CLI).
    pub fn from_path(state_dir: PathBuf) -> Self {
        FileSystemStateStore {
            root: StateRoot::Path(state_dir),
        }
    }

    /// The store's root (state) directory.
    ///
    /// Persistent stores live under `config::state_root()`; ephemeral stores
    /// live in a temp directory. This is the concrete accessor used by
    /// display-only paths — it is not part of the `StateStore` trait.
    pub fn root_dir(&self) -> &Path {
        self.root.path()
    }

    /// The gremlin id embedded in this store's directory name (the directory
    /// name with the trailing `-NNNN` attempt suffix removed, then
    /// [`reverse_state_safe_id`] applied to recover the original
    /// hierarchical id).
    fn gremlin_id_from_dir(&self) -> Option<String> {
        let name = self.root.path().file_name()?.to_string_lossy().into_owned();
        strip_attempt_suffix(&name).map(|encoded| reverse_state_safe_id(&encoded))
    }

    /// The numeric attempt suffix of this store's directory, if present.
    fn attempt_number(&self) -> Option<u32> {
        let name = self.root.path().file_name()?.to_string_lossy();
        let (_, suffix) = name.rsplit_once('-')?;
        suffix.parse().ok()
    }

    // --- registry helpers ---

    /// The artifact storage directory, derived from `state_dir`.
    fn artifact_dir(&self) -> PathBuf {
        self.root.path().join("artifacts")
    }

    /// Read and parse `registry.json`, returning an empty map when the file is
    /// absent or unparseable (logging the reason).
    async fn read_registry_json(&self) -> HashMap<String, String> {
        let rp = self.registry_path();
        match tokio::fs::read_to_string(&rp).await {
            Ok(content) => match serde_json::from_str::<HashMap<String, String>>(&content) {
                Ok(data) => data,
                Err(e) => {
                    log::error!(
                        "failed to parse registry.json at {}: {e} — starting with empty registry",
                        rp.display(),
                    );
                    HashMap::new()
                }
            },
            Err(e) => {
                if e.kind() != std::io::ErrorKind::NotFound {
                    log::error!(
                        "failed to read registry.json at {}: {e} — starting with empty registry",
                        rp.display(),
                    );
                }
                HashMap::new()
            }
        }
    }

    /// Acquire the flock on `registry_path`, read the current map, apply
    /// `f`, and atomically write the result back.
    async fn locked_write<R>(
        &self,
        apply: impl FnOnce(&mut HashMap<String, String>) -> Result<R, Box<dyn std::error::Error>>,
    ) -> Result<R, Box<dyn std::error::Error>> {
        let rp = self.registry_path();
        if let Some(parent) = rp.parent() {
            tokio::fs::create_dir_all(parent).await?;
        }
        let _lock = acquire_lock_async(&rp).await?;
        let mut data = self.read_registry_json().await;
        let result = apply(&mut data)?;
        let data_map: serde_json::Map<String, serde_json::Value> = data
            .iter()
            .map(|(k, v)| (k.clone(), serde_json::Value::String(v.clone())))
            .collect();
        atomic_write_json_async(&rp, &data_map).await?;
        log::debug!(
            "locked_write: wrote {} entries to {}",
            data.len(),
            rp.display(),
        );
        Ok(result)
    }

    // --- artifact methods (inherent, also exposed via trait) ---

    pub async fn data_uri(&self, key: &str) -> Result<String, MissingArtifact> {
        self.read_registry_json()
            .await
            .get(key)
            .cloned()
            .ok_or_else(|| MissingArtifact {
                key: key.to_string(),
            })
    }

    /// Compute the canonical filesystem path for `uri` without touching the registry.
    pub async fn path_for_uri(&self, uri: &Uri) -> Result<String, Box<dyn std::error::Error>> {
        let key = uri.to_string();
        if uri.scheme != "artifact" {
            log::warn!(
                "path_for_uri({:?}): unrecognized scheme {:?} — typo? (expected 'artifact')",
                key,
                uri.scheme,
            );
        }
        let name = uri.path.trim_start_matches('/').to_string();
        let ad = self.artifact_dir();
        let path = ad.join(&name);
        // Ensure artifact_dir exists before canonicalizing
        tokio::fs::create_dir_all(&ad).await?;
        let base = tokio::fs::canonicalize(&ad).await?;
        // Create parent dirs so parent-side canonicalization works
        if let Some(parent) = path.parent() {
            tokio::fs::create_dir_all(parent).await?;
        }
        // Resolve parent to handle symlinks, then rejoin filename (file may not exist yet)
        let parent_resolved = path
            .parent()
            .ok_or_else(|| {
                std::io::Error::new(std::io::ErrorKind::InvalidInput, "no parent directory")
            })?
            .canonicalize()?;
        let resolved = parent_resolved.join(path.file_name().unwrap());
        if !resolved.starts_with(&base) {
            return Err(Box::new(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                format!("path escapes artifact directory: {uri}"),
            )));
        }
        Ok(resolved.to_string_lossy().to_string())
    }

    /// Bind `key` to `path` and persist. The file at `path` must already exist;
    /// idempotent for an identical binding; a conflicting binding is a
    /// `DuplicateArtifact` error.
    pub async fn commit(&self, key: &str, path: &str) -> Result<(), Box<dyn std::error::Error>> {
        self.locked_write(|data| {
            if let Some(existing) = data.get(key) {
                if existing == path {
                    log::debug!("commit: {:?} already bound to same path — idempotent", key);
                    return Ok(());
                }
                return Err(Box::new(DuplicateArtifact {
                    key: key.to_string(),
                    existing: existing.clone(),
                    incoming: path.to_string(),
                }));
            }
            data.insert(key.to_string(), path.to_string());
            log::debug!("commit: {:?} -> {:?}", key, path);
            Ok(())
        })
        .await
    }

    /// Write `content` to the path for `uri`, then commit. For bootstrap ingestion.
    pub async fn write_into_registry(
        &self,
        uri: &Uri,
        content: &str,
    ) -> Result<String, Box<dyn std::error::Error>> {
        let path = self.path_for_uri(uri).await?;
        tokio::fs::write(&path, content).await?;
        self.commit(&uri.to_string(), &path).await?;
        Ok(path)
    }

    /// Copy `source` to the path for `uri`, then commit. For bootstrap ingestion.
    pub async fn copy_into_registry(
        &self,
        uri: &Uri,
        source: &Path,
    ) -> Result<String, Box<dyn std::error::Error>> {
        let path = self.path_for_uri(uri).await?;
        tokio::fs::copy(source, &path).await?;
        self.commit(&uri.to_string(), &path).await?;
        Ok(path)
    }

    pub async fn content(
        &self,
        uri_str: &str,
        json_path: Option<&str>,
    ) -> Result<String, Box<dyn std::error::Error>> {
        let raw = self.data_uri(uri_str).await?;
        let p = PathBuf::from(&raw);
        if !p.exists() {
            return Err(Box::new(MissingArtifact {
                key: uri_str.to_string(),
            }));
        }
        let text = tokio::fs::read_to_string(&p).await?;
        log::debug!("content({:?}) read {} bytes", uri_str, text.len());
        if let Some(jp) = json_path {
            let mut data: serde_json::Value = serde_json::from_str(&text)?;
            for segment in jp.split('.') {
                data = data
                    .get(segment)
                    .ok_or_else(|| {
                        std::io::Error::new(
                            std::io::ErrorKind::NotFound,
                            format!("json path segment {segment:?} not found"),
                        )
                    })?
                    .clone();
            }
            Ok(match data {
                serde_json::Value::String(s) => s,
                other => other.to_string(),
            })
        } else {
            Ok(text)
        }
    }

    pub async fn is_registered(&self, key: &str) -> bool {
        self.read_registry_json().await.contains_key(key)
    }

    pub async fn keys(&self) -> Vec<String> {
        self.read_registry_json().await.into_keys().collect()
    }

    /// Strict registry read for existence queries: an absent registry is
    /// empty, anything else unreadable is an error.
    async fn read_registry_strict(&self) -> std::io::Result<HashMap<String, String>> {
        match tokio::fs::read_to_string(self.registry_path()).await {
            Ok(content) => serde_json::from_str(&content).map_err(|_| {
                std::io::Error::new(
                    std::io::ErrorKind::InvalidData,
                    "artifact registry is corrupt",
                )
            }),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                // Only a missing registry in an existing store is empty. A
                // dangling registry symlink or vanished store is a broken query.
                match tokio::fs::symlink_metadata(self.registry_path()).await {
                    Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
                        tokio::fs::metadata(self.root_dir()).await?;
                        Ok(HashMap::new())
                    }
                    Err(err) => Err(err),
                    Ok(_) => Err(e),
                }
            }
            Err(e) => Err(e),
        }
    }

    pub async fn missing_artifacts(
        &self,
        uris: &[String],
    ) -> Result<Vec<String>, Box<dyn std::error::Error>> {
        let registry = self.read_registry_strict().await?;
        let mut missing = Vec::new();
        for uri in uris {
            let present = match registry.get(uri) {
                None => false,
                Some(path) => match tokio::fs::metadata(path).await {
                    Ok(meta) => meta.is_file(),
                    Err(e) if e.kind() == std::io::ErrorKind::NotFound => false,
                    Err(e) => return Err(Box::new(e)),
                },
            };
            if !present {
                missing.push(uri.clone());
            }
        }
        Ok(missing)
    }

    /// Merge that prefers a direct file copy when `other` is also a
    /// [`FileSystemStateStore`], falling back to the content-based
    /// path otherwise.
    pub async fn join(
        &self,
        other: &(dyn StateStore + Sync),
        collision: Collision,
        key_prefix: Option<&str>,
    ) -> Result<usize, Box<dyn std::error::Error>> {
        // Fast path: both sides are filesystem-backed — copy files directly.
        // Also try to unwrap a ScopedFileSystemStateStore (the checkout
        // wrapper) so that merging from a scoped store hits the fast path.
        let fs: Option<&FileSystemStateStore> = other.as_any().and_then(|a| {
            a.downcast_ref::<FileSystemStateStore>().or_else(|| {
                a.downcast_ref::<ScopedFileSystemStateStore>()
                    .map(|s| &s.inner)
            })
        });
        if let Some(other_fs) = fs {
            let mut merged = 0usize;
            for key in other_fs.keys().await {
                let data_uri = other_fs.data_uri(&key).await.unwrap_or_default();
                if data_uri.is_empty() {
                    continue;
                }

                let bare = key.strip_prefix("artifact://").unwrap_or(&key);
                let dest_key = if let Some(prefix) = key_prefix {
                    format!("artifact://{}/{}", prefix, bare)
                } else {
                    key.clone()
                };

                // Collision check on primary destination key.
                if self.is_registered(&dest_key).await {
                    match collision {
                        Collision::Error => {
                            let existing = self.data_uri(&dest_key).await.unwrap_or_default();
                            return Err(Box::new(DuplicateArtifact {
                                key: dest_key,
                                existing,
                                incoming: data_uri.clone(),
                            }));
                        }
                        Collision::Ignore => continue,
                    }
                }

                // Collision check on original key when prefix is in use.
                if key_prefix.is_some() && key != dest_key && self.is_registered(&key).await {
                    match collision {
                        Collision::Error => {
                            let existing = self.data_uri(&key).await.unwrap_or_default();
                            return Err(Box::new(DuplicateArtifact {
                                key,
                                existing,
                                incoming: data_uri.clone(),
                            }));
                        }
                        Collision::Ignore => {
                            // Fall through — skip the alias below.
                        }
                    }
                }

                // Resolve source path for file artifacts;
                // register non-file URIs directly.
                if is_file_artifact(&data_uri) {
                    let src_path = PathBuf::from(&data_uri);

                    let dest_uri = Uri::parse(&dest_key).map_err(|e| {
                        Box::new(std::io::Error::new(
                            std::io::ErrorKind::InvalidInput,
                            format!("invalid destination URI {dest_key:?}: {e}"),
                        ))
                    })?;
                    let dest_path_str = self.path_for_uri(&dest_uri).await?;
                    let dest_path = Path::new(&dest_path_str);
                    if let Some(parent) = dest_path.parent() {
                        tokio::fs::create_dir_all(parent).await?;
                    }
                    tokio::fs::copy(&src_path, dest_path).await?;
                    self.commit(&dest_key, &dest_path_str).await?;
                    merged += 1;

                    // Alias under original key.
                    if key_prefix.is_some() && key != dest_key && !self.is_registered(&key).await {
                        self.commit(&key, &dest_path_str).await?;
                        merged += 1;
                    }
                } else {
                    // Non-file artifact (e.g. http://, s3://): register the URI
                    // string directly without a file copy.
                    self.commit(&dest_key, &data_uri).await?;
                    merged += 1;

                    if key_prefix.is_some() && key != dest_key && !self.is_registered(&key).await {
                        self.commit(&key, &data_uri).await?;
                        merged += 1;
                    }
                }
            }
            return Ok(merged);
        }

        // Fallback: content-based merge.
        join_state_via_content(self, other, collision, key_prefix).await
    }

    /// Produce a localized store containing only the given keys.
    pub async fn checkout_registry(
        &self,
        keys: &[String],
    ) -> Result<Checkout, Box<dyn std::error::Error>> {
        let temp_dir = tempfile::TempDir::new()?;
        let artifact_dir = temp_dir.path().join("artifacts");
        tokio::fs::create_dir_all(&artifact_dir).await?;
        let new_store = FileSystemStateStore {
            root: StateRoot::Path(temp_dir.path().to_path_buf()),
        };
        let mut allowed = HashSet::new();

        for key in keys {
            if self.is_registered(key).await {
                let data_uri = self.data_uri(key).await?;
                let uri = Uri::parse(key).map_err(|e| {
                    Box::new(std::io::Error::new(
                        std::io::ErrorKind::InvalidInput,
                        format!("invalid key URI {key:?}: {e}"),
                    ))
                })?;

                if is_file_artifact(&data_uri) {
                    // Copy the file directly (handles binary artifacts).
                    let src_path = PathBuf::from(&data_uri);
                    new_store.copy_into_registry(&uri, &src_path).await?;
                } else {
                    // Non-file artifact: read content as string and write.
                    let content = self.content(key, None).await?;
                    new_store.write_into_registry(&uri, &content).await?;
                }
            } else {
                // Key is not yet registered — pre-create the path so that
                // path_for_uri works and the agent/exec can write to it.
                // Do NOT commit — the stage's commit_agent/commit_exec will
                // do that after the file is produced.
                let uri = Uri::parse(key).map_err(|e| {
                    Box::new(std::io::Error::new(
                        std::io::ErrorKind::InvalidInput,
                        format!("invalid key URI {key:?}: {e}"),
                    ))
                })?;
                let path = new_store.path_for_uri(&uri).await?;
                // Create parent dirs so the agent/exec can write the file.
                if let Some(parent) = Path::new(&path).parent() {
                    tokio::fs::create_dir_all(parent).await?;
                }
            }
            allowed.insert(key.clone());
        }

        Ok(Checkout {
            store: Box::new(ScopedFileSystemStateStore {
                inner: new_store,
                _temp: temp_dir,
                allowed_keys: allowed,
            }),
            artifact_dir,
        })
    }

    /// Seed a forked child's registry from this parent, remapping file paths
    /// that point inside `parent_ad` to point into `child_ad` instead.
    /// When `clear_first` the child registry is cleared before seeding.
    async fn seed_fork_registry(
        &self,
        child: &FileSystemStateStore,
        child_ad: &Path,
        parent_ad: &Path,
        clear_first: bool,
    ) -> Result<(), Box<dyn std::error::Error>> {
        let parent_registry = self.read_registry_json().await;
        if parent_registry.is_empty() && !clear_first {
            return Ok(());
        }
        let parent_ad_str = parent_ad.to_string_lossy().to_string();
        child
            .locked_write(|data| {
                if clear_first {
                    data.clear();
                }
                for (key, path) in &parent_registry {
                    if is_file_artifact(path) && path.starts_with(&parent_ad_str) {
                        let rel = path.strip_prefix(&parent_ad_str).unwrap_or(path);
                        let rel = rel.trim_start_matches('/');
                        data.insert(
                            key.clone(),
                            child_ad.join(rel).to_string_lossy().to_string(),
                        );
                    } else {
                        data.insert(key.clone(), path.clone());
                    }
                }
                Ok(())
            })
            .await
    }

    /// Seed a new attempt's registry with only the given keys, copying file
    /// artifacts from the parent attempt into the child attempt's artifact
    /// directory.
    async fn seed_fork_registry_keys(
        &self,
        child: &FileSystemStateStore,
        child_ad: &Path,
        keys: &[String],
    ) -> Result<(), Box<dyn std::error::Error>> {
        let parent_registry = self.read_registry_json().await;
        if parent_registry.is_empty() {
            return Ok(());
        }
        let parent_ad = self.artifact_dir();
        let parent_ad_str = parent_ad.to_string_lossy().to_string();

        // Copy preserved files before writing registry bindings.
        // Track which file-artifact keys were successfully copied so the
        // registry-write loop below only inserts child paths for actual
        // copies — keys whose source files were missing are omitted so
        // that `skip_if_exists` will re-run the producing stage.
        let mut copied: HashSet<&str> = HashSet::new();
        for key in keys {
            let Some(path) = parent_registry.get(key) else {
                continue;
            };
            if is_file_artifact(path) && path.starts_with(&parent_ad_str) {
                let src = Path::new(path);
                if src.is_file() {
                    let rel = path.strip_prefix(&parent_ad_str).unwrap_or(path);
                    let rel = rel.trim_start_matches('/');
                    let dest = child_ad.join(rel);
                    if let Some(parent) = dest.parent() {
                        tokio::fs::create_dir_all(parent).await?;
                    }
                    tokio::fs::copy(src, &dest).await?;
                    copied.insert(key.as_str());
                }
            }
        }

        child
            .locked_write(|data| {
                for key in keys {
                    let Some(path) = parent_registry.get(key) else {
                        continue;
                    };
                    if is_file_artifact(path) && path.starts_with(&parent_ad_str) {
                        // Only insert a child-path binding when the file was
                        // actually copied; skip the key otherwise so the
                        // stage that produces it will re-run.
                        if !copied.contains(key.as_str()) {
                            continue;
                        }
                        let rel = path.strip_prefix(&parent_ad_str).unwrap_or(path);
                        let rel = rel.trim_start_matches('/');
                        data.insert(
                            key.clone(),
                            child_ad.join(rel).to_string_lossy().to_string(),
                        );
                    } else {
                        data.insert(key.clone(), path.clone());
                    }
                }
                Ok(())
            })
            .await
    }
}

// ---------------------------------------------------------------------------
// StateStore impl for FileSystemStateStore
// ---------------------------------------------------------------------------

#[async_trait::async_trait]
impl StateStore for FileSystemStateStore {
    fn state_tree(&self) -> Map<String, Value> {
        read_state_json(Some(&self.state_file()))
    }

    fn write_state(&self, data: &Map<String, Value>) -> Result<(), StateError> {
        write_state(self.root.path(), data)
    }

    fn publish_resume(
        &self,
        fields: &Map<String, Value>,
        definition: Option<&[u8]>,
    ) -> Result<(), String> {
        resume::publish(self.root.path(), fields, definition, None, &Map::new())
    }

    fn publish_resume_conditional(
        &self,
        expected: &Map<String, Value>,
        fields: &Map<String, Value>,
        definition: Option<&[u8]>,
        metadata: &Map<String, Value>,
    ) -> Result<(), String> {
        resume::publish(
            self.root.path(),
            fields,
            definition,
            Some(expected),
            metadata,
        )
    }

    fn publish_snapshot_conditional(
        &self,
        expected: &Map<String, Value>,
        definition: &[u8],
    ) -> Result<(), String> {
        resume::publish_definition(
            self.root.path(),
            &Map::new(),
            Some(definition),
            Some(expected),
            &Map::new(),
            false,
        )
    }

    fn initialize_definition(&self, definition: &[u8]) -> Result<(), String> {
        resume::initialize(self.root.path(), definition)
    }

    fn clear_finished(&self) -> Result<(), String> {
        match std::fs::remove_file(self.root.path().join("finished")) {
            Ok(()) => Ok(()),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(()),
            Err(e) => Err(e.to_string()),
        }
    }

    fn recover_resume(&self) -> Result<bool, String> {
        resume::recover(self.root.path())
    }

    fn open(&self, name: &str, mode: BlobMode) -> Result<Box<dyn StateBlob>, StateError> {
        // Reject traversal and absolute paths.
        if name.contains("..") || name.starts_with('/') || name.contains('\0') {
            return Err(StateError::Other(format!(
                "invalid blob name {name:?}: traversal or absolute path rejected"
            )));
        }
        let path = self.root.path().join(name);
        if let Some(parent) = path.parent() {
            // Only create parent directories for write-capable modes.
            // Read mode must not mutate the store.
            if !matches!(mode, BlobMode::Read) {
                std::fs::create_dir_all(parent)?;
            }
        }
        let mut opts = std::fs::OpenOptions::new();
        match mode {
            BlobMode::Read => {
                opts.read(true);
            }
            BlobMode::ReadWrite => {
                opts.read(true).write(true).create(false);
            }
            BlobMode::Write => {
                opts.write(true).create(true).truncate(true);
            }
            BlobMode::Append => {
                opts.append(true).create(true);
            }
        }
        let file = opts.open(&path)?;
        Ok(Box::new(file))
    }

    fn exists(&self, name: &str) -> bool {
        // Reject traversal.
        if name.contains("..") || name.starts_with('/') || name.contains('\0') {
            return false;
        }
        self.root.path().join(name).exists()
    }

    fn clear_stage_error(&self, attempt: &str) {
        let bail_path = self.root.path().join(format!("bail_{attempt}.json"));
        let _ = std::fs::remove_file(&bail_path);
    }

    fn get_field(&self, name: &str) -> Option<Value> {
        let default = default_for(name)?;
        let data = read_state_json(Some(&self.state_file()));
        Some(data.get(name).cloned().unwrap_or(default))
    }

    fn read_field(&self, field: &str) -> Option<Value> {
        let sf = self.state_file();
        if !sf.exists() {
            return None;
        }
        let data = read_state_json(Some(&sf));
        match data.get(field) {
            None | Some(Value::Null) => None,
            Some(v) => Some(v.clone()),
        }
    }

    fn read_str(&self, field: &str) -> String {
        let sf = self.state_file();
        if !sf.exists() {
            return String::new();
        }
        match read_state_json(Some(&sf)).get(field) {
            Some(Value::String(s)) => s.clone(),
            Some(Value::Number(n)) if n.as_f64() != Some(0.0) => n.to_string(),
            Some(Value::Bool(true)) => "True".into(),
            _ => String::new(),
        }
    }

    fn patch(&self, delete: &[String], fields: &Map<String, Value>) {
        let sf = self.state_file();
        if !sf.exists() {
            return;
        }
        let fields = fields.clone();
        let delete = delete.to_vec();
        let _ = locked_update(&sf, move |data| {
            for k in &delete {
                data.remove(k);
            }
            for (k, v) in fields {
                data.insert(k, v);
            }
        });
    }

    fn patch_map_entry(&self, key: &str, entry_id: &str, value: Option<Value>) {
        let sf = self.state_file();
        if !sf.exists() {
            return;
        }
        let _ = locked_update(&sf, |data| {
            patch_map(data, key, entry_id, value);
        });
    }

    fn record_stage_error(&self, class: &str, detail: &str) {
        let sf = self.state_file();
        if !sf.exists() || class.is_empty() {
            return;
        }
        let attempt = attempt_of(&read_state_json(Some(&sf)));
        if attempt.is_empty() {
            return;
        }
        let bail_path = self.root.path().join(format!("bail_{attempt}.json"));
        let payload = serde_json::json!({
            "class": class,
            "detail": detail,
            "ts": now_iso(),
        });
        write_bail_atomically(self.root.path(), &bail_path, &attempt, &payload);
    }

    fn validate_native_accounting(&self) -> Result<(), StateError> {
        Ok(())
    }

    fn append_stage_usage(&self, row: &str) -> Result<(), StateError> {
        use std::io::Write;
        let _lock = acquire_lock(&self.state_file())?;
        writeln!(self.open(TOKEN_USAGE_JSONL, BlobMode::Append)?, "{row}")?;
        Ok(())
    }

    fn native_accounting(
        &self,
        record: Option<&super::accounting::UsageRecord>,
    ) -> Result<(), StateError> {
        persist_native_accounting(&self.state_file(), record)
    }

    fn accumulate_token_usage(&self, usage: &HashMap<String, i64>) {
        if usage.is_empty() {
            return;
        }
        let sf = self.state_file();
        if !sf.exists() {
            return;
        }
        let usage = usage.clone();
        let _ = locked_update(&sf, move |data| {
            let mut total: Map<String, Value> = data
                .get("token_usage")
                .and_then(|v| v.as_object().cloned())
                .unwrap_or_default();
            for (k, v) in &usage {
                let cur = total.get(k).map(as_i64).unwrap_or(0);
                total.insert(k.clone(), Value::from(cur + v));
            }
            data.insert("token_usage".into(), Value::Object(total));
        });
    }

    fn stage_error_for_attempt(&self, attempt: &str) -> Result<Option<Map<String, Value>>, String> {
        let blob = match self.open(&format!("bail_{attempt}.json"), BlobMode::Read) {
            Ok(blob) => blob,
            Err(StateError::Io(error)) if error.kind() == std::io::ErrorKind::NotFound => {
                return Ok(None)
            }
            Err(error) => return Err(error.to_string()),
        };
        serde_json::from_reader(blob)
            .map(Some)
            .map_err(|error| error.to_string())
    }

    fn stage_error(&self) -> Option<Map<String, Value>> {
        let sf = self.state_file();
        if !sf.exists() {
            return None;
        }
        let attempt = attempt_of(&read_state_json(Some(&sf)));
        if attempt.is_empty() {
            return None;
        }
        let bail_path = self.root.path().join(format!("bail_{attempt}.json"));
        serde_json::from_str(&std::fs::read_to_string(bail_path).ok()?).ok()
    }

    fn add_subprocess_cost(&self, amount: f64) {
        if amount == 0.0 || !amount.is_finite() || amount < 0.0 {
            return;
        }
        let sf = self.state_file();
        if !sf.exists() {
            return;
        }
        let _ = locked_update(&sf, move |data| {
            let current = data
                .get("subprocess_cost_usd")
                .map(as_i64_f64)
                .unwrap_or(0.0);
            data.insert("subprocess_cost_usd".into(), Value::from(current + amount));
        });
    }

    fn write_terminal_state(&self, exit_code: i32) {
        let mut fields = Map::new();
        fields.insert(
            "status".into(),
            Value::String(if exit_code == 0 { "done" } else { "stopped" }.into()),
        );
        fields.insert("ended_at".into(), Value::String(now_stamp()));
        fields.insert("exit_code".into(), Value::from(exit_code));
        self.patch(&[ACTIVE_INVOCATIONS.into()], &fields);
        let _ = File::create(self.root.path().join(FINISHED_MARKER));
    }

    // --- artifact methods ---

    async fn data_uri(&self, key: &str) -> Result<String, MissingArtifact> {
        self.data_uri(key).await
    }

    async fn content(
        &self,
        uri_str: &str,
        json_path: Option<&str>,
    ) -> Result<String, Box<dyn std::error::Error>> {
        self.content(uri_str, json_path).await
    }

    async fn is_registered(&self, key: &str) -> bool {
        self.is_registered(key).await
    }

    async fn path_for_uri(&self, uri: &Uri) -> Result<String, Box<dyn std::error::Error>> {
        self.path_for_uri(uri).await
    }

    async fn commit(&self, key: &str, path: &str) -> Result<(), Box<dyn std::error::Error>> {
        self.commit(key, path).await
    }

    async fn write_into_registry(
        &self,
        uri: &Uri,
        content: &str,
    ) -> Result<String, Box<dyn std::error::Error>> {
        self.write_into_registry(uri, content).await
    }

    async fn copy_into_registry(
        &self,
        uri: &Uri,
        source: &Path,
    ) -> Result<String, Box<dyn std::error::Error>> {
        self.copy_into_registry(uri, source).await
    }

    async fn keys(&self) -> Vec<String> {
        self.keys().await
    }

    async fn missing_artifacts(
        &self,
        uris: &[String],
    ) -> Result<Vec<String>, Box<dyn std::error::Error>> {
        self.missing_artifacts(uris).await
    }

    async fn join(
        &self,
        other: &(dyn StateStore + Sync),
        collision: Collision,
        key_prefix: Option<&str>,
    ) -> Result<usize, Box<dyn std::error::Error>> {
        self.join(other, collision, key_prefix).await
    }

    async fn fork(
        &self,
        child_gremlin_id: &str,
    ) -> Result<Box<dyn StateStore + Send + Sync>, Box<dyn std::error::Error>> {
        validate_gremlin_id_format(child_gremlin_id)?;
        let parent_ad = self.artifact_dir();

        if self.root.is_temp() {
            let child_temp = tempfile::TempDir::new().map_err(StateError::Io)?;
            let child_dir = child_temp.path().to_path_buf();
            let child_ad = child_dir.join("artifacts");
            std::fs::create_dir_all(&child_ad)?;
            if parent_ad.is_dir() {
                copy_dir_sync(&parent_ad, &child_ad)?;
            }
            let child_store = FileSystemStateStore {
                root: StateRoot::Temp(child_temp),
            };
            self.seed_fork_registry(&child_store, &child_ad, &parent_ad, false)
                .await?;
            let mut initial = Map::new();
            initial.insert("id".into(), Value::String(child_gremlin_id.to_string()));
            child_store.write_state(&initial)?;
            Ok(Box::new(child_store))
        } else {
            let child_dir = attempt_dir_path(child_gremlin_id, 1);
            tokio::fs::create_dir_all(&child_dir).await?;
            let child_ad = child_dir.join("artifacts");
            tokio::fs::create_dir_all(&child_ad).await?;
            if parent_ad.is_dir() {
                copy_dir_sync(&parent_ad, &child_ad)?;
            }
            // Build the store directly: state.json is not written until after
            // the registry is seeded, so `open` (which requires a recorded id)
            // cannot resolve the directory yet.
            let child_store = FileSystemStateStore {
                root: StateRoot::Path(child_dir),
            };
            self.seed_fork_registry(&child_store, &child_ad, &parent_ad, true)
                .await?;
            let mut initial = Map::new();
            initial.insert("id".into(), Value::String(child_gremlin_id.to_string()));
            child_store.write_state(&initial)?;
            Ok(Box::new(child_store))
        }
    }

    async fn checkout_registry(
        &self,
        keys: &[String],
    ) -> Result<Checkout, Box<dyn std::error::Error>> {
        self.checkout_registry(keys).await
    }

    async fn fork_to_stage(
        &self,
        keys: &[String],
        rewind_state: &Map<String, Value>,
    ) -> Result<Box<dyn StateStore + Send + Sync>, Box<dyn std::error::Error>> {
        self.fork_to_stage_with_definition(keys, rewind_state, None)
            .await
    }

    async fn fork_to_stage_with_definition(
        &self,
        keys: &[String],
        rewind_state: &Map<String, Value>,
        definition: Option<&[u8]>,
    ) -> Result<Box<dyn StateStore + Send + Sync>, Box<dyn std::error::Error>> {
        self.fork_to_stage_conditional(&self.state_tree(), keys, rewind_state, definition)
            .await
    }

    async fn fork_to_stage_conditional(
        &self,
        expected: &Map<String, Value>,
        keys: &[String],
        rewind_state: &Map<String, Value>,
        definition: Option<&[u8]>,
    ) -> Result<Box<dyn StateStore + Send + Sync>, Box<dyn std::error::Error>> {
        let _lock = acquire_lock_async(&self.state_file()).await?;
        resume::recover_unlocked(self.root.path())?;
        if &self.state_tree() != expected {
            return Err("resume conflict: state changed since planning".into());
        }
        if self.root.is_temp() {
            return Err(Box::new(std::io::Error::new(
                std::io::ErrorKind::Unsupported,
                "fork_to_stage requires a persisted state directory",
            )));
        }

        let dir_name = self
            .root
            .path()
            .file_name()
            .and_then(|s| s.to_str())
            .ok_or_else(|| {
                std::io::Error::new(
                    std::io::ErrorKind::InvalidInput,
                    "state directory has no name",
                )
            })?
            .to_string();
        let (gremlin_id, current) = {
            let dir_base = strip_attempt_suffix(&dir_name).ok_or_else(|| {
                std::io::Error::new(
                    std::io::ErrorKind::InvalidInput,
                    format!("directory {dir_name:?} does not use padded attempt naming",),
                )
            })?;
            // `dir_base` is the safe-encoded form (state_safe_id). Reverse
            // the encoding so we can compare against the recorded (original)
            // gremlin id from state.json.
            let gremlin_id = reverse_state_safe_id(&dir_base);
            // Verify the gremlin id embedded in the directory matches the
            // recorded id in state.json so that a gremlin id that itself ends
            // in four decimal digits (e.g. `demo-1234`) is never mistaken for
            // an attempt directory of `demo`.
            let recorded_id = read_state_json(Some(&self.state_file()))
                .get("id")
                .and_then(|v| v.as_str())
                .map(str::to_string);
            if recorded_id.as_deref() != Some(&gremlin_id) {
                return Err(Box::new(std::io::Error::new(
                    std::io::ErrorKind::InvalidInput,
                    format!(
                        "directory {dir_name:?} appears to be attempt {gremlin_id:?}-* but the \
                         recorded gremlin id is {recorded_id:?}",
                    ),
                )));
            }
            let current = self.attempt_number().ok_or_else(|| {
                std::io::Error::new(
                    std::io::ErrorKind::Unsupported,
                    "fork_to_stage requires a padded attempt directory name",
                )
            })?;
            (gremlin_id, current)
        };
        // Attempt discovery and strip_attempt_suffix require exactly four digits,
        // and latest_attempt_dir orders those names lexicographically. Publishing
        // 10000 would create an invisible attempt, not extend the usable range.
        // Keep this guard until the naming/discovery contract is migrated together.
        let next = current
            .checked_add(1)
            .filter(|next| *next <= 9999)
            .ok_or_else(|| {
                std::io::Error::new(
                    std::io::ErrorKind::InvalidInput,
                    "stage fork attempt numbering exhausted at 9999",
                )
            })?;

        let child_dir = attempt_dir_path(&gremlin_id, next);
        if latest_attempt_dir(&gremlin_id)?.as_path() != self.root.path() {
            return Err("resume conflict: a newer attempt exists".into());
        }

        // Prepare everything out of view, with automatic cleanup on error or
        // cancellation. Keep it on the same filesystem for atomic publication.
        let tmp_guard = tempfile::Builder::new()
            .prefix(".fork-to-stage-")
            .tempdir_in(child_dir.parent().ok_or_else(|| {
                std::io::Error::new(std::io::ErrorKind::InvalidInput, "attempt has no parent")
            })?)?;
        let tmp_dir = tmp_guard.path().to_path_buf();
        let child_ad = tmp_dir.join("artifacts");
        tokio::fs::create_dir_all(&child_ad).await?;
        let child_store = FileSystemStateStore {
            root: StateRoot::Path(tmp_dir.clone()),
        };

        self.seed_fork_registry_keys(&child_store, &child_ad, keys)
            .await?;

        // Carry the hermetic definition snapshot into the new attempt so
        // `init_runtime`, `land`, and teardown can keep reading it through
        // the store even when the original source file has since moved.
        if definition.is_some() {
            resume_write_failure("fork-definition")?;
        }
        if self.exists("definition.json") || self.read_field("definition_revision").is_some() {
            let bytes = if let Some(Value::String(id)) = self.read_field("definition_revision") {
                self.read_definition_revision(&id)?
            } else {
                let mut src = self.open("definition.json", BlobMode::Read)?;
                let mut bytes = Vec::new();
                use std::io::Read;
                src.read_to_end(&mut bytes)?;
                bytes
            };
            let mut dst = child_store.open("definition.json", BlobMode::Write)?;
            use std::io::Write;
            dst.write_all(&bytes)?;
        }

        // Carry the log forward so that `gremlins log` and `gremlins debug`
        // see the full history across `--stage` resumes.
        if self.exists(RUN_LOG_BLOB) {
            let mut src = self.open(RUN_LOG_BLOB, BlobMode::Read)?;
            let mut bytes = Vec::new();
            use std::io::Read;
            src.read_to_end(&mut bytes)?;
            let mut dst = child_store.open(RUN_LOG_BLOB, BlobMode::Write)?;
            use std::io::Write;
            dst.write_all(&bytes)?;
        }

        // Carry the per-stage token usage log forward so that `gremlins
        // analyze` sees the full history across `--stage` resumes.
        if self.exists(TOKEN_USAGE_JSONL) {
            let mut src = self.open(TOKEN_USAGE_JSONL, BlobMode::Read)?;
            let mut bytes = Vec::new();
            use std::io::Read;
            src.read_to_end(&mut bytes)?;
            let mut dst = child_store.open(TOKEN_USAGE_JSONL, BlobMode::Write)?;
            use std::io::Write;
            dst.write_all(&bytes)?;
        }

        if self.root.path().join("definition-revisions").exists() {
            copy_dir_sync(
                &self.root.path().join("definition-revisions"),
                &tmp_dir.join("definition-revisions"),
            )?;
        }
        // Import a legacy snapshot against parent provenance before merging any
        // child attempt/model fields. Only the unpublished child is mutated.
        let mut parent_snapshot = expected.clone();
        parent_snapshot.remove(ACTIVE_INVOCATIONS);
        child_store.write_state(&parent_snapshot)?;
        if !expected.contains_key("definition_revision") && child_store.exists("definition.json") {
            child_store.publish_resume(&Map::new(), None)?;
        }
        let inherited = child_store.state_tree();
        let mut child_state = rewind_state.clone();
        child_state.remove(ACTIVE_INVOCATIONS);
        for field in ["definition_revision", "definition_history"] {
            if let Some(value) = inherited.get(field) {
                child_state.insert(field.into(), value.clone());
            }
        }
        resume_write_failure("metadata")?;
        child_store.write_state(&child_state)?;
        if let Some(bytes) = definition {
            child_store.initialize_definition(bytes)?;
        } else if !child_state.contains_key("definition_revision")
            && child_store.exists("definition.json")
        {
            child_store.publish_resume(&Map::new(), None)?;
        }

        // Rewrite registry paths before publication. No fallible preparation
        // may remain after the rename exposes the new attempt.
        let child_ad_final = child_dir.join("artifacts");
        let tmp_ad_str = child_ad.to_string_lossy().to_string();
        let child_ad_final_str = child_ad_final.to_string_lossy().to_string();
        if tmp_ad_str != child_ad_final_str {
            child_store
                .locked_write(|data| {
                    for path in data.values_mut() {
                        if path.starts_with(&tmp_ad_str) {
                            let rel = path.strip_prefix(&tmp_ad_str).unwrap_or(path);
                            let rel = rel.trim_start_matches('/');
                            *path = format!("{}/{}", child_ad_final_str, rel);
                        }
                    }
                    Ok(())
                })
                .await?;
        }

        // Atomically publish the fully prepared attempt.
        tokio::fs::rename(&tmp_dir, &child_dir).await?;

        Ok(Box::new(FileSystemStateStore {
            root: StateRoot::Path(child_dir),
        }))
    }

    fn as_any(&self) -> Option<&dyn std::any::Any> {
        Some(self)
    }

    fn clean(&self) {
        // Temp-backed stores remove only their own directory.
        if self.root.is_temp() {
            if let Err(error) = std::fs::remove_dir_all(self.root.path()) {
                log::warn!(
                    "clean: could not remove state dir {}: {error}",
                    self.root.path().display()
                );
            }
            return;
        }

        // Persistent stores own every attempt directory under the same
        // gremlin id.  Resolve the id from recorded state (falling back to
        // the directory name) and remove every `<id>-NNNN` attempt dir — no
        // per-sibling JSON I/O.
        let id = read_state_json(Some(&self.state_file()))
            .get("id")
            .and_then(|v| v.as_str())
            .map(str::to_string)
            .or_else(|| self.gremlin_id_from_dir());
        let Some(id) = id else {
            if let Err(error) = std::fs::remove_dir_all(self.root.path()) {
                log::warn!(
                    "clean: could not remove state dir {}: {error}",
                    self.root.path().display()
                );
            }
            return;
        };

        let root = config::state_root();
        let safe_id = state_safe_id(&id);

        // Remove every `<id>-NNNN` attempt directory.
        if let Ok(entries) = std::fs::read_dir(&root) {
            for entry in entries.flatten() {
                let path = entry.path();
                if !path.is_dir() {
                    continue;
                }
                let Ok(name) = entry.file_name().into_string() else {
                    continue;
                };
                if !name.starts_with(&safe_id) || name.as_bytes().get(safe_id.len()) != Some(&b'-')
                {
                    continue;
                }
                // Only match `<id>-NNNN` (four-digit suffix), not arbitrary
                // `<id>-something` that could belong to a different gremlin.
                let suffix = &name.as_bytes()[safe_id.len() + 1..];
                if suffix.len() != 4 || !suffix.iter().all(|b| b.is_ascii_digit()) {
                    // But still clean up tmp dirs from failed forks.
                    if !name[safe_id.len() + 1..].starts_with('.') {
                        continue;
                    }
                }
                // Defence-in-depth: verify the recorded gremlin id in
                // state.json matches `id` so that a stale directory whose
                // safe_id happens to share a prefix never gets removed
                // accidentally. Skip only when a readable, non-empty
                // recorded id positively identifies a different gremlin —
                // a malformed or absent `id` field is not disqualifying.
                let state_json = path.join("state.json");
                if state_json.is_file() {
                    let tree = read_state_json(Some(&state_json));
                    let recorded = tree
                        .get("id")
                        .and_then(|v| v.as_str())
                        .filter(|s| !s.is_empty());
                    if let Some(recorded) = recorded {
                        if recorded != id {
                            continue;
                        }
                    }
                }
                if let Err(error) = std::fs::remove_dir_all(&path) {
                    log::warn!(
                        "clean: could not remove state dir {}: {error}",
                        path.display()
                    );
                }
            }
        }
    }

    fn state_uri_display(&self) -> String {
        self.root.path().display().to_string()
    }

    fn artifact_uri_display(&self) -> String {
        self.artifact_dir().display().to_string()
    }
}

// ---------------------------------------------------------------------------
// Delegation macros — reduce boilerplate for wrapper types that forward
// most StateStore calls to an inner field.
// ---------------------------------------------------------------------------

/// Generate simple delegation methods (`self.$field.method(args)`).
macro_rules! delegate {
    // Sync method with return
    ($field:ident, fn $name:ident(&self $(, $arg:ident: $aty:ty)*) -> $ret:ty) => {
        fn $name(&self $(, $arg: $aty)*) -> $ret {
            self.$field.$name($($arg),*)
        }
    };
    // Sync method without return
    ($field:ident, fn $name:ident(&self $(, $arg:ident: $aty:ty)*)) => {
        fn $name(&self $(, $arg: $aty)*) {
            self.$field.$name($($arg),*)
        }
    };
    // Async method with return
    ($field:ident, async fn $name:ident(&self $(, $arg:ident: $aty:ty)*) -> $ret:ty) => {
        async fn $name(&self $(, $arg: $aty)*) -> $ret {
            self.$field.$name($($arg),*).await
        }
    };
    // Public sync with return
    (pub $field:ident, fn $name:ident(&self $(, $arg:ident: $aty:ty)*) -> $ret:ty) => {
        pub fn $name(&self $(, $arg: $aty)*) -> $ret {
            self.$field.$name($($arg),*)
        }
    };
    // Public sync without return
    (pub $field:ident, fn $name:ident(&self $(, $arg:ident: $aty:ty)*)) => {
        pub fn $name(&self $(, $arg: $aty)*) {
            self.$field.$name($($arg),*)
        }
    };
    // Public async with return
    (pub $field:ident, async fn $name:ident(&self $(, $arg:ident: $aty:ty)*) -> $ret:ty) => {
        pub async fn $name(&self $(, $arg: $aty)*) -> $ret {
            self.$field.$name($($arg),*).await
        }
    };
    // pub(crate) sync with return
    (pub(crate) $field:ident, fn $name:ident(&self $(, $arg:ident: $aty:ty)*) -> $ret:ty) => {
        pub(crate) fn $name(&self $(, $arg: $aty)*) -> $ret {
            self.$field.$name($($arg),*)
        }
    };
    // pub(crate) sync without return
    (pub(crate) $field:ident, fn $name:ident(&self $(, $arg:ident: $aty:ty)*)) => {
        pub(crate) fn $name(&self $(, $arg: $aty)*) {
            self.$field.$name($($arg),*)
        }
    };
    // pub(crate) async with return
    (pub(crate) $field:ident, async fn $name:ident(&self $(, $arg:ident: $aty:ty)*) -> $ret:ty) => {
        pub(crate) async fn $name(&self $(, $arg: $aty)*) -> $ret {
            self.$field.$name($($arg),*).await
        }
    };
}

// ---------------------------------------------------------------------------
// ScopedFileSystemStateStore — checkout wrapper
// ---------------------------------------------------------------------------

/// A [`FileSystemStateStore`] that only allows access to a
/// pre-approved set of keys. Owns a [`TempDir`] so the checkout directory
/// is cleaned up when the store is dropped.
struct ScopedFileSystemStateStore {
    inner: FileSystemStateStore,
    _temp: tempfile::TempDir,
    allowed_keys: HashSet<String>,
}

impl ScopedFileSystemStateStore {
    fn check_key(&self, key: &str) -> Result<(), Box<dyn std::error::Error>> {
        if !self.allowed_keys.contains(key) {
            return Err(Box::new(std::io::Error::new(
                std::io::ErrorKind::PermissionDenied,
                format!("key {key:?} is not in the checked-out subset"),
            )));
        }
        Ok(())
    }
}

impl Debug for ScopedFileSystemStateStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ScopedFileSystemStateStore")
            .field("inner", &self.inner)
            .field("allowed_keys", &self.allowed_keys)
            .finish()
    }
}

#[async_trait::async_trait]
impl StateStore for ScopedFileSystemStateStore {
    // --- state methods: delegate to inner ---

    delegate!(inner, fn state_tree(&self) -> Map<String, Value>);
    delegate!(inner, fn write_state(&self, data: &Map<String, Value>) -> Result<(), StateError>);
    delegate!(inner, fn publish_resume(&self, fields: &Map<String, Value>, definition: Option<&[u8]>) -> Result<(), String>);
    delegate!(inner, fn publish_snapshot_conditional(&self, expected: &Map<String, Value>, definition: &[u8]) -> Result<(), String>);
    delegate!(inner, fn publish_resume_conditional(&self, expected: &Map<String, Value>, fields: &Map<String, Value>, definition: Option<&[u8]>, metadata: &Map<String, Value>) -> Result<(), String>);
    delegate!(inner, fn initialize_definition(&self, definition: &[u8]) -> Result<(), String>);
    delegate!(inner, fn clear_finished(&self) -> Result<(), String>);
    delegate!(inner, fn recover_resume(&self) -> Result<bool, String>);
    delegate!(inner, fn open(&self, name: &str, mode: BlobMode) -> Result<Box<dyn StateBlob>, StateError>);
    delegate!(inner, fn exists(&self, name: &str) -> bool);
    delegate!(inner, fn clear_stage_error(&self, attempt: &str));
    delegate!(inner, fn read_str(&self, field: &str) -> String);
    delegate!(inner, fn read_field(&self, field: &str) -> Option<Value>);
    delegate!(inner, fn get_field(&self, field: &str) -> Option<Value>);
    delegate!(inner, fn stage_error(&self) -> Option<Map<String, Value>>);
    delegate!(inner, fn stage_error_for_attempt(&self, attempt: &str) -> Result<Option<Map<String, Value>>, String>);
    delegate!(inner, fn patch(&self, delete: &[String], fields: &Map<String, Value>));
    delegate!(inner, fn patch_map_entry(&self, key: &str, entry_id: &str, value: Option<Value>));
    delegate!(inner, fn record_stage_error(&self, class: &str, detail: &str));
    delegate!(inner, fn accumulate_token_usage(&self, usage: &HashMap<String, i64>));
    delegate!(inner, fn validate_native_accounting(&self) -> Result<(), StateError>);
    delegate!(inner, fn append_stage_usage(&self, row: &str) -> Result<(), StateError>);
    delegate!(inner, fn outer_conversational_usage(&self, run_id: &str) -> Result<gremlins_magic_bus::stats::UsageStats, StateError>);
    delegate!(inner, fn native_accounting(&self, record: Option<&super::accounting::UsageRecord>) -> Result<(), StateError>);
    delegate!(inner, fn write_terminal_state(&self, exit_code: i32));
    delegate!(inner, fn add_subprocess_cost(&self, amount: f64));

    // --- artifact methods: check key, then delegate ---

    fn as_any(&self) -> Option<&dyn std::any::Any> {
        Some(self)
    }

    async fn data_uri(&self, key: &str) -> Result<String, MissingArtifact> {
        self.check_key(key).map_err(|e| MissingArtifact {
            key: format!("{key}: {e}"),
        })?;
        self.inner.data_uri(key).await
    }
    async fn content(
        &self,
        uri_str: &str,
        json_path: Option<&str>,
    ) -> Result<String, Box<dyn std::error::Error>> {
        self.check_key(uri_str)?;
        self.inner.content(uri_str, json_path).await
    }

    async fn is_registered(&self, key: &str) -> bool {
        self.allowed_keys.contains(key) && self.inner.is_registered(key).await
    }

    async fn path_for_uri(&self, uri: &Uri) -> Result<String, Box<dyn std::error::Error>> {
        self.check_key(&uri.to_string())?;
        self.inner.path_for_uri(uri).await
    }

    async fn commit(&self, key: &str, path: &str) -> Result<(), Box<dyn std::error::Error>> {
        self.check_key(key)?;
        self.inner.commit(key, path).await
    }

    async fn write_into_registry(
        &self,
        uri: &Uri,
        content: &str,
    ) -> Result<String, Box<dyn std::error::Error>> {
        self.check_key(&uri.to_string())?;
        self.inner.write_into_registry(uri, content).await
    }

    async fn keys(&self) -> Vec<String> {
        self.allowed_keys.iter().cloned().collect()
    }

    async fn missing_artifacts(
        &self,
        uris: &[String],
    ) -> Result<Vec<String>, Box<dyn std::error::Error>> {
        for uri in uris {
            self.check_key(uri)?;
        }
        self.inner.missing_artifacts(uris).await
    }

    async fn fork(
        &self,
        child_gremlin_id: &str,
    ) -> Result<Box<dyn StateStore + Send + Sync>, Box<dyn std::error::Error>> {
        self.inner.fork(child_gremlin_id).await
    }

    async fn checkout_registry(
        &self,
        keys: &[String],
    ) -> Result<Checkout, Box<dyn std::error::Error>> {
        self.inner.checkout_registry(keys).await
    }
    async fn fork_to_stage(
        &self,
        keys: &[String],
        rewind_state: &Map<String, Value>,
    ) -> Result<Box<dyn StateStore + Send + Sync>, Box<dyn std::error::Error>> {
        self.inner.fork_to_stage(keys, rewind_state).await
    }
    async fn fork_to_stage_with_definition(
        &self,
        keys: &[String],
        rewind_state: &Map<String, Value>,
        definition: Option<&[u8]>,
    ) -> Result<Box<dyn StateStore + Send + Sync>, Box<dyn std::error::Error>> {
        self.inner
            .fork_to_stage_with_definition(keys, rewind_state, definition)
            .await
    }
    delegate!(inner, fn clean(&self));
    delegate!(inner, fn state_uri_display(&self) -> String);
    delegate!(inner, fn artifact_uri_display(&self) -> String);
}

// ---------------------------------------------------------------------------
// StateData — the public handle that owns identity + store
// ---------------------------------------------------------------------------

pub struct StateData {
    pub gremlin_id: Option<String>,
    store: Arc<dyn StateStore + Send + Sync>,
}

impl StateData {
    /// Create a new state directory, write initial state.json, return a live handle.
    pub fn new(
        gremlin_id: &str,
        initial: &Map<String, Value>,
        ephemeral: bool,
    ) -> Result<Self, StateError> {
        let store = Arc::new(FileSystemStateStore::create(
            gremlin_id, initial, ephemeral,
        )?);
        let gremlin_id = Some(gremlin_id.to_string());
        Ok(Self { gremlin_id, store })
    }

    /// Open an existing state directory. Does NOT write anything.
    pub fn open(gremlin_id: &str) -> Result<Self, StateError> {
        let resolvers: Vec<_> = backend_resolvers()
            .read()
            .unwrap()
            .values()
            .cloned()
            .collect();
        for resolver in resolvers {
            if let Some(store) = resolver(gremlin_id) {
                return Ok(Self::from_store(Some(gremlin_id.to_string()), store?));
            }
        }
        Self::open_with(gremlin_id, |id| {
            Ok(Box::new(FileSystemStateStore::open(id)?))
        })
    }

    /// Register a process-wide opener. Return None for identities owned by another
    /// backend; an owned identity's error is propagated without filesystem fallback.
    pub fn register_backend_resolver(
        name: &str,
        resolver: impl Fn(&str) -> Option<Result<Box<dyn StateStore + Send + Sync>, StateError>>
            + Send
            + Sync
            + 'static,
    ) {
        backend_resolvers()
            .write()
            .unwrap()
            .insert(name.to_owned(), Arc::new(resolver));
    }

    pub fn unregister_backend_resolver(name: &str) {
        backend_resolvers().write().unwrap().remove(name);
    }

    /// Open through a backend resolver rather than assuming filesystem storage.
    pub fn open_with(
        gremlin_id: &str,
        opener: impl FnOnce(&str) -> Result<Box<dyn StateStore + Send + Sync>, StateError>,
    ) -> Result<Self, StateError> {
        Ok(Self::from_store(
            Some(gremlin_id.to_string()),
            opener(gremlin_id)?,
        ))
    }

    pub fn from_store(
        gremlin_id: Option<String>,
        store: Box<dyn StateStore + Send + Sync>,
    ) -> Self {
        Self {
            gremlin_id,
            store: Arc::from(store),
        }
    }

    /// Replace the inner [`StateStore`] handle in place, keeping the gremlin
    /// identity (and any existing handle clones) pointed at the same
    /// [`StateData`].
    pub(crate) fn swap_store(&mut self, store: Box<dyn StateStore + Send + Sync>) {
        self.store = Arc::from(store);
    }

    /// The filesystem directory backing this store, when the concrete store
    /// is filesystem-backed. Falls back to `state_root/<gremlin_id>` for
    /// backends that do not expose a directory.
    pub fn state_dir(&self) -> PathBuf {
        self.store
            .as_any()
            .and_then(|any| any.downcast_ref::<FileSystemStateStore>())
            .map(|fs| fs.root_dir().to_path_buf())
            .unwrap_or_else(|| {
                self.gremlin_id
                    .as_deref()
                    .map(|id| config::state_root().join(id))
                    .unwrap_or_default()
            })
    }

    /// Return a clone of the inner [`StateStore`] [`Arc`] handle so that
    /// callers (e.g. [`RunHandle`]) can read state without touching the
    /// filesystem.
    pub fn store_handle(&self) -> Arc<dyn StateStore + Send + Sync> {
        Arc::clone(&self.store)
    }

    /// Access the inner [`StateStore`] for callers that need the trait object
    /// (e.g. `resolve_interpolation_map`, `prepare_agent`).
    pub(crate) fn store_ref(&self) -> &(dyn StateStore + Send + Sync) {
        self.store.as_ref()
    }

    // --- delegating reads ---

    delegate!(pub store, fn get_field(&self, name: &str) -> Option<Value>);
    delegate!(pub store, fn read_field(&self, field: &str) -> Option<Value>);
    delegate!(pub store, fn read_str(&self, field: &str) -> String);
    delegate!(pub store, fn stage_error(&self) -> Option<Map<String, Value>>);
    delegate!(pub store, fn stage_error_for_attempt(&self, attempt: &str) -> Result<Option<Map<String, Value>>, String>);

    // --- delegating writes ---

    delegate!(pub store, fn patch(&self, delete: &[String], fields: &Map<String, Value>));
    delegate!(pub store, fn record_stage_error(&self, class: &str, detail: &str));
    delegate!(pub store, fn accumulate_token_usage(&self, usage: &HashMap<String, i64>));
    delegate!(pub store, fn state_tree(&self) -> Map<String, Value>);
    delegate!(pub store, fn write_state(&self, data: &Map<String, Value>) -> Result<(), StateError>);
    /// Definition reads resolve the committed immutable revision; writes target
    /// only the compatibility alias, never mutate revisions or publish a selection.
    pub(crate) fn open_blob(
        &self,
        name: &str,
        mode: BlobMode,
    ) -> Result<Box<dyn StateBlob>, StateError> {
        if name == "definition.json" && matches!(mode, BlobMode::Read) {
            if let Some(Value::String(id)) = self.store.read_field("definition_revision") {
                let bytes = self
                    .store
                    .read_definition_revision(&id)
                    .map_err(|e| StateError::Io(std::io::Error::other(e)))?;
                return Ok(Box::new(std::io::Cursor::new(bytes)));
            }
        }
        self.store.open(name, mode)
    }
    delegate!(pub(crate) store, fn exists(&self, name: &str) -> bool);
    delegate!(pub store, fn clear_stage_error(&self, attempt: &str));
    delegate!(pub store, fn add_subprocess_cost(&self, amount: f64));
    delegate!(pub store, fn patch_parallel_attempt(&self, child_key: &str, attempt: &str));

    delegate!(pub store, fn publish_snapshot_conditional(&self, expected: &Map<String, Value>, definition: &[u8]) -> Result<(), String>);
    delegate!(pub store, fn publish_resume_conditional(&self, expected: &Map<String, Value>, fields: &Map<String, Value>, definition: Option<&[u8]>, metadata: &Map<String, Value>) -> Result<(), String>);
    delegate!(pub store, fn initialize_definition(&self, definition: &[u8]) -> Result<(), String>);
    delegate!(pub store, fn read_definition_revision(&self, id: &str) -> Result<Vec<u8>, String>);
    delegate!(pub store, fn clear_finished(&self) -> Result<(), String>);

    // --- locality ---

    delegate!(pub store, fn state_uri_display(&self) -> String);
    delegate!(pub store, fn artifact_uri_display(&self) -> String);
    delegate!(pub store, fn clean(&self));

    // --- artifact delegating methods ---

    delegate!(pub store, async fn data_uri(&self, key: &str) -> Result<String, MissingArtifact>);
    delegate!(pub store, async fn content(&self, uri_str: &str, json_path: Option<&str>) -> Result<String, Box<dyn std::error::Error>>);
    delegate!(pub store, async fn is_registered(&self, key: &str) -> bool);
    delegate!(pub store, async fn path_for_uri(&self, uri: &Uri) -> Result<String, Box<dyn std::error::Error>>);
    delegate!(pub store, async fn commit(&self, key: &str, path: &str) -> Result<(), Box<dyn std::error::Error>>);
    delegate!(pub store, async fn write_into_registry(&self, uri: &Uri, content: &str) -> Result<String, Box<dyn std::error::Error>>);
    delegate!(pub store, async fn copy_into_registry(&self, uri: &Uri, source: &Path) -> Result<String, Box<dyn std::error::Error>>);
    delegate!(pub store, async fn keys(&self) -> Vec<String>);
    delegate!(pub store, async fn join(&self, other: &(dyn StateStore + Sync), collision: Collision, key_prefix: Option<&str>) -> Result<usize, Box<dyn std::error::Error>>);
    delegate!(pub store, async fn fork(&self, child_gremlin_id: &str) -> Result<Box<dyn StateStore + Send + Sync>, Box<dyn std::error::Error>>);
    delegate!(pub store, async fn fork_to_stage(&self, keys: &[String], rewind_state: &Map<String, Value>) -> Result<Box<dyn StateStore + Send + Sync>, Box<dyn std::error::Error>>);
    delegate!(pub store, async fn fork_to_stage_conditional(&self, expected: &Map<String, Value>, keys: &[String], rewind_state: &Map<String, Value>, definition: Option<&[u8]>) -> Result<Box<dyn StateStore + Send + Sync>, Box<dyn std::error::Error>>);
    delegate!(pub store, async fn checkout_registry(&self, keys: &[String]) -> Result<Checkout, Box<dyn std::error::Error>>);

    // --- methods with guards that stay on StateData ---

    /// Create a `StateData` pointed at an explicit state directory.
    /// Only available in tests — production code uses [`StateData::new`]
    /// which derives the directory from `config::state_root`.
    #[cfg(test)]
    pub(crate) fn with_state_dir(state_dir: &std::path::Path) -> Self {
        let _ = std::fs::create_dir_all(state_dir);
        let sf = state_dir.join("state.json");
        if !sf.exists() {
            let _ = std::fs::write(&sf, "{}");
        }
        Self {
            gremlin_id: Some("test".into()),
            store: Arc::new(FileSystemStateStore::from_path(state_dir.to_path_buf())),
        }
    }

    /// Set the gremlin's current stage identity for `ls`, `info`, and watch
    /// history selection.
    ///
    /// `leaf_name` is the name of the active leaf stage (agent or exec).
    /// `display_stage` is the human-readable enclosing composite name (or empty
    /// for top-level stages).  When non-empty, `state.stage` is pinned to the
    /// display name and `state.sub_stage` holds the leaf name.
    pub fn set_stage(&self, leaf_name: &str, sub_stage: Option<&Value>, display_stage: &str) {
        let sequences = if display_stage.is_empty() {
            &[][..]
        } else {
            std::slice::from_ref(&display_stage)
        };
        self.set_stage_path(leaf_name, sub_stage, sequences);
    }

    /// Keep the enclosing sequence path in the same snapshot as the displayed
    /// stage: sibling sequences can each contain a leaf with the same name.
    pub(crate) fn set_stage_path(&self, leaf: &str, sub_stage: Option<&Value>, sequences: &[&str]) {
        let stage = sequences.first().copied().unwrap_or(leaf);
        if self.gremlin_id.as_deref().unwrap_or("").is_empty() || stage.is_empty() {
            return;
        }
        let mut fields = Map::new();
        fields.insert("stage".into(), Value::from(stage));
        fields.insert("stage_updated_at".into(), Value::from(now_stamp()));
        let mut delete = Vec::new();
        if sequences.is_empty() {
            delete.push("active_sequence".into());
            if let Some(sub_stage) = sub_stage {
                fields.insert("sub_stage".into(), sub_stage.clone());
            } else {
                delete.push("sub_stage".into());
            }
        } else {
            fields.insert("active_sequence".into(), serde_json::json!(sequences));
            fields.insert("sub_stage".into(), Value::from(leaf));
        }
        self.store.patch(&delete, &fields);
    }

    /// Expire a sequence's active path, leaving the last displayed stage and leaf intact.
    pub(crate) fn finish_scoped_leaf(&self) {
        self.store.patch(&["active_sequence".into()], &Map::new());
    }

    /// Delete the whole `parallel_attempts` map.
    pub fn clear_parallel_attempts(&self) {
        self.store
            .patch(&["parallel_attempts".to_string()], &Map::new());
    }

    pub fn write_terminal_state(&self, exit_code: i32) {
        if self.gremlin_id.as_deref().unwrap_or("").is_empty() {
            return;
        }
        self.store.write_terminal_state(exit_code);
    }
}

// ---------------------------------------------------------------------------
// Free functions (unchanged)
// ---------------------------------------------------------------------------

fn rand_hex(n_bytes: usize) -> String {
    let mut buf = vec![0u8; n_bytes];
    let filled = File::open("/dev/urandom")
        .and_then(|mut f| f.read_exact(&mut buf))
        .is_ok();
    if !filled {
        let seed = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_nanos())
            .unwrap_or(0);
        for (i, b) in buf.iter_mut().enumerate() {
            *b = (seed >> ((i % 16) * 8)) as u8;
        }
    }
    buf.iter().map(|b| format!("{b:02x}")).collect()
}

pub use crate::core::entropy::secure_token_hex;

pub fn token_hex(n_bytes: usize) -> String {
    rand_hex(n_bytes)
}

fn now_utc() -> libc::tm {
    let mut t: libc::time_t = 0;
    let mut tm: libc::tm = unsafe { std::mem::zeroed() };
    unsafe {
        libc::time(std::ptr::addr_of_mut!(t));
        libc::gmtime_r(std::ptr::addr_of!(t), std::ptr::addr_of_mut!(tm));
    }
    tm
}

fn now_components() -> (libc::tm, u32, u32) {
    let since_epoch = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default();
    let secs = since_epoch.as_secs();
    let tm = unsafe {
        let mut tm: libc::tm = std::mem::zeroed();
        let t = secs as libc::time_t;
        libc::gmtime_r(std::ptr::addr_of!(t), std::ptr::addr_of_mut!(tm));
        tm
    };
    (tm, since_epoch.subsec_millis(), since_epoch.subsec_micros())
}

/// `%Y-%m-%dT%H:%M:%SZ` — second precision, UTC.
pub fn now_stamp() -> String {
    let tm = now_utc();
    format!(
        "{:04}-{:02}-{:02}T{:02}:{:02}:{:02}Z",
        tm.tm_year + 1900,
        tm.tm_mon + 1,
        tm.tm_mday,
        tm.tm_hour,
        tm.tm_min,
        tm.tm_sec,
    )
}

/// `[YYYY-MM-DDTHH:MM:SS.sssZ]` — millisecond precision, UTC.
/// Matches `env_logger`'s `format_timestamp_millis()` format.
pub fn now_stamp_millis() -> String {
    let (tm, millis, _) = now_components();
    format!(
        "[{:04}-{:02}-{:02}T{:02}:{:02}:{:02}.{:03}Z]",
        tm.tm_year + 1900,
        tm.tm_mon + 1,
        tm.tm_mday,
        tm.tm_hour,
        tm.tm_min,
        tm.tm_sec,
        millis,
    )
}

/// Convert epoch milliseconds to the `[YYYY-MM-DDTHH:MM:SS.sssZ]` format.
/// Preserves the wire format while using the event's captured timestamp.
pub fn stamp_from_epoch_millis(epoch_millis: u64) -> String {
    let secs = (epoch_millis / 1000) as i64;
    let millis = (epoch_millis % 1000) as u32;
    let dur = std::time::Duration::from_secs(secs as u64);
    let system_time = std::time::UNIX_EPOCH
        .checked_add(dur)
        .unwrap_or(std::time::UNIX_EPOCH);
    let since_epoch = system_time
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default();
    let secs = since_epoch.as_secs();
    let tm = unsafe {
        let mut tm: libc::tm = std::mem::zeroed();
        let t = secs as libc::time_t;
        libc::gmtime_r(std::ptr::addr_of!(t), std::ptr::addr_of_mut!(tm));
        tm
    };
    format!(
        "[{:04}-{:02}-{:02}T{:02}:{:02}:{:02}.{:03}Z]",
        tm.tm_year + 1900,
        tm.tm_mon + 1,
        tm.tm_mday,
        tm.tm_hour,
        tm.tm_min,
        tm.tm_sec,
        millis,
    )
}

/// ISO-8601 with microseconds and `+00:00`, matching Python `datetime.isoformat()`.
pub fn now_iso() -> String {
    let (tm, _, micros) = now_components();
    format!(
        "{:04}-{:02}-{:02}T{:02}:{:02}:{:02}.{:06}+00:00",
        tm.tm_year + 1900,
        tm.tm_mon + 1,
        tm.tm_mday,
        tm.tm_hour,
        tm.tm_min,
        tm.tm_sec,
        micros,
    )
}

pub fn default_for(name: &str) -> Option<Value> {
    Some(match name {
        "attempt" | "kind" | "project_root" | "workdir" | "status" | "started_at"
        | "description" | "parent_id" | "model" | "definition_path" | "stage" | "group_name"
        | "child_key" => Value::String(String::new()),
        "definition_args" => Value::Array(Vec::new()),
        "stage_inputs" | "metadata" => Value::Object(Map::new()),
        "pid" | "exit_code" => Value::Null,
        _ => return None,
    })
}

pub fn field_names() -> [&'static str; 18] {
    [
        "attempt",
        "kind",
        "project_root",
        "workdir",
        "status",
        "started_at",
        "description",
        "parent_id",
        "definition_args",
        "model",
        "definition_path",
        "stage",
        "pid",
        "stage_inputs",
        "metadata",
        "group_name",
        "child_key",
        "exit_code",
    ]
}

/// The first attempt directory for `gremlin_id` under the state root.
pub(crate) fn attempt_dir_path(gremlin_id: &str, attempt: u32) -> PathBuf {
    config::state_root().join(format!("{}-{attempt:04}", state_safe_id(gremlin_id)))
}

/// Strip a trailing `-NNNN` attempt suffix from a state directory name.
///
/// Returns `None` when the name does not look like a padded attempt
/// directory. The suffix must be exactly 4 ASCII digits; the base may be
/// any non-empty string (including gremlin ids with no internal hyphen).
fn strip_attempt_suffix(name: &str) -> Option<String> {
    let (base, suffix) = name.rsplit_once('-')?;
    if suffix.len() == 4 && suffix.bytes().all(|b| b.is_ascii_digit()) {
        Some(base.to_string())
    } else {
        None
    }
}

/// Resolve the latest attempt directory for `gremlin_id` as the
/// lexicographically largest valid `<gremlin_id>-NNNN` directory.
///
/// Scans the entire state root; only considers directories whose state.json
/// records the matching gremlin id.
fn latest_attempt_dir(gremlin_id: &str) -> Result<PathBuf, StateError> {
    let root = config::state_root();

    // Scan all `<gremlin_id>-NNNN` directories and pick the
    // lexicographically largest valid one. Only considers directories
    // whose state.json contains the matching recorded gremlin id.
    let safe_id = state_safe_id(gremlin_id);
    let prefix = format!("{safe_id}-");
    let mut best: Option<(String, PathBuf)> = None;

    if let Ok(entries) = std::fs::read_dir(&root) {
        for entry in entries.flatten() {
            let path = entry.path();
            if !path.is_dir() {
                continue;
            }
            let Ok(name) = entry.file_name().into_string() else {
                continue;
            };
            if !name.starts_with(&prefix) {
                continue;
            }
            let suffix = &name[prefix.len()..];
            if suffix.len() != 4 || !suffix.bytes().all(|b| b.is_ascii_digit()) {
                continue;
            }
            let state_json = path.join("state.json");
            if !state_json.is_file() {
                continue;
            }
            // Verify the gremlin id recorded inside matches so that a
            // stale or mis-planted directory is never selected, and so
            // that gremlin ids that themselves end in four digits are not
            // mistaken for attempt directories of a different gremlin.
            let recorded_id = read_state_json(Some(&state_json))
                .get("id")
                .and_then(|v| v.as_str())
                .map(str::to_string);
            if recorded_id.as_deref() != Some(gremlin_id) {
                continue;
            }
            if best.as_ref().is_none_or(|(best_name, _)| name > *best_name) {
                best = Some((name, path));
            }
        }
    }

    if let Some((_, path)) = best {
        return Ok(path);
    }

    Err(StateError::Other(format!(
        "no state directory for {gremlin_id:?}"
    )))
}

pub fn resolve_state_file(gremlin_id: Option<&str>) -> Option<PathBuf> {
    let id = gremlin_id.filter(|s| !s.is_empty())?;
    FileSystemStateStore::open(id)
        .ok()
        .map(|store| store.state_file())
}

/// Enumerate `(id, state.json path)` pairs under the state root.
///
/// Only subdirectories that actually contain a `state.json` are returned.
/// Attempt directories (`<id>-NNNN`) are collapsed to a single entry per
/// gremlin id, keeping the lexicographically largest attempt. Callers that
/// need to skip closed gremlins check the marker file next to the returned
/// path themselves.
pub fn list_state_dirs() -> Vec<(String, PathBuf)> {
    let root = config::state_root();
    let Ok(entries) = std::fs::read_dir(root) else {
        return Vec::new();
    };
    let mut latest: HashMap<String, (String, PathBuf)> = HashMap::new();
    for entry in entries.flatten() {
        let path = entry.path();
        if !path.is_dir() {
            continue;
        }
        let Ok(name) = entry.file_name().into_string() else {
            continue;
        };
        if name.starts_with(".fork-to-stage-") {
            continue;
        }
        let state_json_path = path.join("state.json");
        if !state_json_path.is_file() {
            continue;
        }

        // Prefer the recorded gremlin id from state.json; otherwise use the
        // directory name with any attempt suffix stripped and safe encoding
        // reversed.
        let id = read_state_json(Some(&state_json_path))
            .get("id")
            .and_then(|v| v.as_str())
            .filter(|s| !s.is_empty())
            .map(str::to_string)
            .or_else(|| strip_attempt_suffix(&name).map(|encoded| reverse_state_safe_id(&encoded)))
            .unwrap_or_else(|| name.clone());

        match latest.get(&id) {
            None => {
                latest.insert(id.clone(), (name.clone(), state_json_path));
            }
            Some((best_name, _)) if name > *best_name => {
                latest.insert(id.clone(), (name.clone(), state_json_path));
            }
            _ => {}
        }
    }

    let mut out: Vec<(String, PathBuf)> = latest
        .into_iter()
        .map(|(id, (_name, state_json_path))| (id, state_json_path))
        .collect();
    out.sort_by(|a, b| a.0.cmp(&b.0));
    out
}

pub fn read_state_json(sf: Option<&Path>) -> Map<String, Value> {
    let Some(p) = sf else {
        return Map::new();
    };
    std::fs::read_to_string(p)
        .ok()
        .and_then(|t| serde_json::from_str(&t).ok())
        .unwrap_or_default()
}

pub fn write_state(state_dir: &Path, data: &Map<String, Value>) -> Result<(), StateError> {
    let sf = state_dir.join("state.json");
    let _lock = acquire_lock(&sf)?;
    let tmp = state_dir.join(format!(
        "state.json.{}.{}.tmp",
        std::process::id(),
        rand_hex(4)
    ));
    std::fs::write(&tmp, serde_json::to_string(data)?)?;
    std::fs::rename(&tmp, &sf)?;
    Ok(())
}

pub(super) fn validate_resume_attempt(dir: &Path) -> Result<(), String> {
    let Some(name) = dir.file_name().and_then(|name| name.to_str()) else {
        return Ok(());
    };
    let Some(base) = strip_attempt_suffix(name) else {
        return Ok(());
    };
    let id = reverse_state_safe_id(&base);
    let state = read_state_json(Some(&dir.join("state.json")));
    // Arbitrary backend paths are not part of persisted attempt discovery.
    if state.get("id").and_then(Value::as_str) != Some(id.as_str()) {
        return Ok(());
    }
    if latest_attempt_dir(&id).map_err(|error| error.to_string())? != dir {
        return Err("resume conflict: a newer attempt exists".into());
    }
    Ok(())
}

fn lock_path(sf: &Path) -> PathBuf {
    let name = sf
        .file_name()
        .and_then(|s| s.to_str())
        .unwrap_or("state.json");
    sf.with_file_name(format!("{name}.lock"))
}

pub fn acquire_lock(sf: &Path) -> Result<File, StateError> {
    let f = std::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(lock_path(sf))?;
    let rc = unsafe { libc::flock(f.as_raw_fd(), libc::LOCK_EX) };
    if rc != 0 {
        return Err(StateError::Io(std::io::Error::last_os_error()));
    }
    Ok(f)
}

/// Async counterpart of [`acquire_lock`]: runs the flock on a blocking thread
/// so the tokio runtime is never blocked on filesystem locks.
pub async fn acquire_lock_async(sf: &Path) -> Result<File, StateError> {
    let sf = sf.to_path_buf();
    tokio::task::spawn_blocking(move || acquire_lock(&sf))
        .await
        .map_err(|e| StateError::Io(std::io::Error::other(e.to_string())))?
}

pub fn read_json_map(sf: &Path) -> Result<Map<String, Value>, StateError> {
    Ok(serde_json::from_str(&std::fs::read_to_string(sf)?)?)
}

#[cfg(test)]
thread_local! {
    static RESUME_WRITE_FAILURE: std::cell::Cell<Option<&'static str>> = const { std::cell::Cell::new(None) };
}

#[cfg(test)]
pub(crate) fn set_resume_write_failure(point: Option<&'static str>) {
    RESUME_WRITE_FAILURE.with(|failure| failure.set(point));
}

pub(crate) fn resume_write_failure(point: &str) -> std::io::Result<()> {
    #[cfg(test)]
    if RESUME_WRITE_FAILURE.with(|failure| {
        failure.get() == Some(point)
            || (failure.get() == Some("metadata-and-rollback")
                && matches!(point, "metadata" | "rollback"))
            || (failure.get() == Some("journal-removal-and-rollback")
                && matches!(point, "journal-removal" | "rollback"))
    }) {
        return Err(std::io::Error::other(format!(
            "injected resume {point} write failure"
        )));
    }
    let _ = point;
    Ok(())
}

pub fn atomic_write_json(sf: &Path, data: &Map<String, Value>) -> Result<(), StateError> {
    let name = sf
        .file_name()
        .and_then(|s| s.to_str())
        .unwrap_or("state.json");
    let tmp = sf.with_file_name(format!("{name}.{}.{}.tmp", std::process::id(), rand_hex(8)));
    std::fs::write(&tmp, serde_json::to_string(data)?)?;
    std::fs::rename(&tmp, sf)?;
    Ok(())
}

/// Async counterpart of [`atomic_write_json`]: uses [`tokio::fs::write`] and
/// [`tokio::fs::rename`] so the write + rename never block the runtime.
pub async fn atomic_write_json_async(
    sf: &Path,
    data: &Map<String, Value>,
) -> Result<(), StateError> {
    let name = sf
        .file_name()
        .and_then(|s| s.to_str())
        .unwrap_or("state.json");
    let tmp = sf.with_file_name(format!("{name}.{}.{}.tmp", std::process::id(), rand_hex(8)));
    tokio::fs::write(&tmp, serde_json::to_string(data)?).await?;
    tokio::fs::rename(&tmp, sf).await?;
    Ok(())
}

/// Exclusive-lock, read, apply, atomically replace.
pub fn locked_update(
    sf: &Path,
    apply: impl FnOnce(&mut Map<String, Value>),
) -> Result<(), StateError> {
    let _lock = acquire_lock(sf)?;
    let mut data = read_json_map(sf)?;
    apply(&mut data);
    atomic_write_json(sf, &data)
}

fn as_i64(v: &Value) -> i64 {
    match v {
        Value::Number(n) => n
            .as_i64()
            .or_else(|| n.as_f64().map(|f| f as i64))
            .unwrap_or(0),
        Value::String(s) => s.parse().unwrap_or(0),
        _ => 0,
    }
}

fn attempt_of(data: &Map<String, Value>) -> String {
    match data.get("attempt") {
        Some(Value::String(s)) => s.clone(),
        Some(Value::Number(n)) => n.to_string(),
        _ => String::new(),
    }
}

/// Write `payload` to `bail_path` with first-writer-wins semantics.
///
/// The destination is created with no-replace semantics via a hard link from a
/// uniquely named temporary file, so two concurrent writers can never clobber
/// each other's payload: the loser's link fails with `AlreadyExists` and its
/// temporary file is removed. This replaces the racy `exists()`-then-`rename`
/// check-then-act sequence.
fn write_bail_atomically(state_dir: &Path, bail_path: &Path, attempt: &str, payload: &Value) {
    let tmp = state_dir.join(format!(".bail_{attempt}_{}.tmp", rand_hex(4)));
    if std::fs::write(&tmp, payload.to_string()).is_err() {
        return;
    }
    // `hard_link` fails if the destination already exists, giving us an atomic
    // create-if-absent without a separate existence check. Either way the
    // temporary file is no longer needed.
    let _ = std::fs::hard_link(&tmp, bail_path);
    let _ = std::fs::remove_file(&tmp);
}

fn as_i64_f64(v: &Value) -> f64 {
    match v {
        Value::Number(n) => n.as_f64().unwrap_or(0.0),
        Value::String(s) => s.parse().unwrap_or(0.0),
        _ => 0.0,
    }
}

/// Recursively copy `src` into `dst`, creating directories as needed.
/// Symlinks are recreated as symlinks (not followed).
fn copy_dir_sync(src: &Path, dst: &Path) -> Result<(), std::io::Error> {
    if !src.is_dir() {
        return Ok(());
    }
    std::fs::create_dir_all(dst)?;
    for entry in std::fs::read_dir(src)? {
        let entry = entry?;
        let target = dst.join(entry.file_name());
        let ft = entry.file_type()?;
        if ft.is_symlink() {
            // Recreate the symlink pointing to the same target.
            let link_dest = std::fs::read_link(entry.path())?;
            std::os::unix::fs::symlink(&link_dest, &target)?;
        } else if ft.is_dir() {
            copy_dir_sync(&entry.path(), &target)?;
        } else if ft.is_file() {
            std::fs::copy(entry.path(), &target)?;
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_support::with_sandbox;

    // Intentionally generic backend key.
    const TEST_MAP: &str = "test_map";

    fn seed(sandbox: &crate::test_support::Sandbox, gremlin_id: &str) -> PathBuf {
        let state_dir = sandbox
            .path()
            .join("state")
            .join(format!("{gremlin_id}-0001"));
        std::fs::create_dir_all(&state_dir).unwrap();
        std::fs::create_dir_all(state_dir.join("artifacts")).unwrap();
        let sf = state_dir.join("state.json");
        std::fs::write(
            &sf,
            format!(r#"{{"id": "{gremlin_id}", "stage": "implement"}}"#),
        )
        .unwrap();
        sf
    }

    // -----------------------------------------------------------------------
    // state_safe_id / reverse_state_safe_id roundtrip
    // -----------------------------------------------------------------------

    #[test]
    fn state_safe_id_roundtrips_through_reverse() {
        // Every valid hierarchical id round-trips through encode/decode.
        for id in [
            "parent:child",
            "a:b:c",
            "gr-test",
            "a-b",
            "a_b",
            "plan:build",
            "x:x:x:x",
            "deep:nested:path:here",
        ] {
            let encoded = state_safe_id(id);
            let decoded = reverse_state_safe_id(&encoded);
            assert_eq!(id, decoded, "{id:?} -> {encoded:?} -> {decoded:?}");
        }
    }

    #[test]
    fn state_safe_id_distinct_ids_produce_distinct_names() {
        // parent:child and parent-child must encode differently.
        let a = state_safe_id("parent:child");
        let b = state_safe_id("parent-child");
        assert_ne!(a, b, "{a:?} must not collide with {b:?}");

        // parent:child and parent:child:grand must encode differently.
        let c = state_safe_id("parent:child:grand");
        assert_ne!(a, c, "{a:?} must not collide with {c:?}");
    }

    #[test]
    fn state_safe_id_transforms_colon_and_dash() {
        assert_eq!(state_safe_id("a:b"), "a=b");
        assert_eq!(state_safe_id("a-b"), "a-b");
        assert_eq!(state_safe_id("a:b-c"), "a=b-c");
        assert_eq!(state_safe_id("a"), "a");
        assert_eq!(state_safe_id(""), "");
    }

    #[test]
    fn reverse_state_safe_id_recovers_original() {
        assert_eq!(reverse_state_safe_id("a=b"), "a:b");
        assert_eq!(reverse_state_safe_id("a-b"), "a-b");
        assert_eq!(reverse_state_safe_id("a=b-c"), "a:b-c");
        assert_eq!(reverse_state_safe_id("abc"), "abc");
        assert_eq!(reverse_state_safe_id(""), "");
    }

    #[test]
    fn reverse_state_safe_id_handles_edge_cases() {
        // `=` only appears as a colon encoding; a plain id round-trips.
        assert_eq!(reverse_state_safe_id("a="), "a:");
        assert_eq!(reverse_state_safe_id("=a"), ":a");
        assert_eq!(reverse_state_safe_id("="), ":");
        assert_eq!(reverse_state_safe_id("a"), "a");
        assert_eq!(reverse_state_safe_id("a-b"), "a-b");
    }

    // -----------------------------------------------------------------------
    // State tests (existing)
    // -----------------------------------------------------------------------

    #[test]
    fn resolve_state_file_builds_path() {
        with_sandbox(None, |sandbox| {
            let state_dir = sandbox.path().join("state").join("abc-0001");
            std::fs::create_dir_all(&state_dir).unwrap();
            std::fs::write(state_dir.join("state.json"), r#"{"id": "abc"}"#).unwrap();
            let p = resolve_state_file(Some("abc")).unwrap();
            assert!(p.ends_with("abc-0001/state.json"), "{p:?}");
            assert!(resolve_state_file(None).is_none());
            assert!(resolve_state_file(Some("")).is_none());
            let _ = sandbox;
        });
    }

    #[test]
    fn field_reads_after_disk_write() {
        with_sandbox(None, |sandbox| {
            let sf = seed(sandbox, "gr-test");
            let d = StateData::open("gr-test").unwrap();
            assert_eq!(d.get_field("stage").unwrap(), "implement");
            let mut fields = Map::new();
            fields.insert("stage".into(), Value::String("review".into()));
            d.patch(&[], &fields);
            assert_eq!(d.get_field("stage").unwrap(), "review");
            let _ = sf;
        });
    }

    #[test]
    fn write_and_read_state_round_trip() {
        let dir = tempfile::tempdir().unwrap();
        let mut data = Map::new();
        data.insert("id".into(), Value::String("g1".into()));
        data.insert("stage".into(), Value::String("running".into()));
        write_state(dir.path(), &data).unwrap();
        let read = read_state_json(Some(&dir.path().join("state.json")));
        assert_eq!(read.get("stage").unwrap(), "running");
        assert!(read_state_json(None).is_empty());
        assert!(read_state_json(Some(dir.path())).is_empty());
    }

    #[test]
    fn defaults_for_every_field() {
        for name in field_names() {
            assert!(default_for(name).is_some(), "missing default for {name}");
        }
        assert!(default_for("nope").is_none());
        assert_eq!(
            default_for("definition_args").unwrap(),
            Value::Array(vec![])
        );
        assert_eq!(default_for("pid").unwrap(), Value::Null);
        assert_eq!(default_for("exit_code").unwrap(), Value::Null);
    }

    #[test]
    fn get_field_falls_back_to_default() {
        with_sandbox(None, |sandbox| {
            let sf = seed(sandbox, "gr-test");
            let d = StateData::open("gr-test").unwrap();
            assert_eq!(d.get_field("attempt").unwrap(), "");
            assert_eq!(d.get_field("stage").unwrap(), "implement");
            assert_eq!(
                d.get_field("definition_args").unwrap(),
                Value::Array(vec![])
            );
            assert!(d.get_field("bogus").is_none());
            let _ = sf;
        });
    }

    #[test]
    fn patch_merges_and_deletes() {
        with_sandbox(None, |sandbox| {
            let sf = seed(sandbox, "gr-test");
            let d = StateData::open("gr-test").unwrap();
            let mut fields = Map::new();
            fields.insert("attempt".into(), Value::String("a1".into()));
            d.patch(&[], &fields);
            let mut fields = Map::new();
            fields.insert("stage".into(), Value::String("review".into()));
            d.patch(&["sub_stage".into()], &fields);
            let raw = read_state_json(Some(&sf));
            assert_eq!(raw.get("attempt").unwrap(), "a1");
            assert_eq!(raw.get("stage").unwrap(), "review");
            assert_eq!(raw.get("id").unwrap(), "gr-test");
            assert!(!raw.contains_key("sub_stage"));
        });
    }

    #[test]
    fn patch_noop_without_gremlin_id() {
        let dir = tempfile::tempdir().unwrap();
        let d = StateData::from_store(
            None,
            Box::new(FileSystemStateStore::from_path(dir.path().to_path_buf())),
        );
        d.patch(&[], &Map::new());
        d.record_stage_error("other", "x");
        d.set_stage("running", None, "");
    }

    #[test]
    fn set_stage_writes_stamp_and_deletes_sub_stage() {
        with_sandbox(None, |sandbox| {
            let sf = seed(sandbox, "gr-test");
            let d = StateData::open("gr-test").unwrap();
            d.set_stage("implement", Some(&serde_json::json!({"k": 1})), "");
            let raw = read_state_json(Some(&sf));
            assert_eq!(raw.get("stage").unwrap(), "implement");
            assert_eq!(raw.get("sub_stage").unwrap(), &serde_json::json!({"k": 1}));
            let ts = raw.get("stage_updated_at").unwrap().as_str().unwrap();
            assert!(ts.ends_with('Z'));
            assert_eq!(ts.len(), 20);

            d.set_stage("review-code", None, "");
            let raw = read_state_json(Some(&sf));
            assert_eq!(raw.get("stage").unwrap(), "review-code");
            assert!(!raw.contains_key("sub_stage"));
        });
    }

    #[test]
    fn set_stage_parent_pins_stage_and_sub_stage() {
        with_sandbox(None, |sandbox| {
            let sf = seed(sandbox, "gr-test");
            let d = StateData::open("gr-test").unwrap();
            d.set_stage("github-review-pull-request", None, "reviews");
            let raw = read_state_json(Some(&sf));
            assert_eq!(raw.get("stage").unwrap(), "reviews");
            assert_eq!(raw.get("sub_stage").unwrap(), "github-review-pull-request");
        });
    }

    #[test]
    fn finish_scoped_leaf_expires_path_without_changing_display() {
        let dir = tempfile::tempdir().unwrap();
        let state = StateData::with_state_dir(dir.path());
        state.set_stage_path("work", None, &["pipeline", "review"]);
        let mut expected = state.state_tree();
        assert_eq!(
            expected.remove("active_sequence"),
            Some(serde_json::json!(["pipeline", "review"]))
        );
        state.finish_scoped_leaf();
        assert_eq!(state.state_tree(), expected);
    }

    #[test]
    fn record_stage_error_requires_attempt() {
        with_sandbox(None, |sandbox| {
            let sf = seed(sandbox, "gr-test");
            let d = StateData::open("gr-test").unwrap();
            d.record_stage_error("other", "no attempt yet");
            let state_dir = sf.parent().unwrap();
            assert!(std::fs::read_dir(state_dir).unwrap().all(|e| {
                !e.unwrap()
                    .file_name()
                    .to_string_lossy()
                    .starts_with("bail_")
            }));

            let mut fields = Map::new();
            fields.insert("attempt".into(), Value::String("a1".into()));
            d.patch(&[], &fields);
            d.record_stage_error("other", "boom");
            let bail = state_dir.join("bail_a1.json");
            assert!(bail.exists());
            let info = d.stage_error().unwrap();
            assert_eq!(info.get("class").unwrap().as_str(), Some("other"));
            assert_eq!(info.get("detail").unwrap().as_str(), Some("boom"));
            assert!(info.get("ts").unwrap().as_str().unwrap().len() > 20);

            // Second write must not clobber the existing bail file.
            d.record_stage_error("security", "second");
            assert_eq!(
                d.stage_error().unwrap().get("class"),
                Some(&Value::String("other".into()))
            );
        });
    }

    #[test]
    fn record_stage_error_is_first_writer_wins_under_concurrency() {
        // Many threads race to write the same bail file; exactly one payload
        // must win and no temporary files may be left behind.
        with_sandbox(None, |sandbox| {
            let sf = seed(sandbox, "gr-test");
            let d = StateData::open("gr-test").unwrap();
            let mut fields = Map::new();
            fields.insert("attempt".into(), Value::String("a1".into()));
            d.patch(&[], &fields);

            let handles: Vec<_> = (0..16)
                .map(|i| {
                    let _state_dir = sandbox.path().join("state").join("gr-test-0001");
                    std::thread::spawn(move || {
                        let data = StateData::open("gr-test").unwrap();
                        data.record_stage_error("other", &format!("writer-{i}"));
                    })
                })
                .collect();
            for h in handles {
                h.join().unwrap();
            }

            let state_dir = sf.parent().unwrap();
            let bail = state_dir.join("bail_a1.json");
            assert!(bail.exists());
            // The file is valid JSON with a single winner's detail.
            let info = d.stage_error().unwrap();
            assert_eq!(info.get("class").unwrap().as_str(), Some("other"));
            let detail = info.get("detail").unwrap().as_str().unwrap();
            assert!(
                detail.starts_with("writer-"),
                "unexpected detail {detail:?}"
            );

            // No leftover temp files.
            let leftovers: Vec<String> = std::fs::read_dir(state_dir)
                .unwrap()
                .filter_map(|e| e.ok())
                .map(|e| e.file_name().to_string_lossy().to_string())
                .filter(|n| n.starts_with(".bail_"))
                .collect();
            assert!(leftovers.is_empty(), "leftover temp files: {leftovers:?}");
        });
    }

    #[test]
    fn stage_error_keeps_non_string_values() {
        with_sandbox(None, |sandbox| {
            let sf = seed(sandbox, "gr-test");
            let d = StateData::open("gr-test").unwrap();
            let mut fields = Map::new();
            fields.insert("attempt".into(), Value::String("a1".into()));
            d.patch(&[], &fields);
            let state_dir = sf.parent().unwrap();
            std::fs::write(
                state_dir.join("bail_a1.json"),
                r#"{"class": "other", "detail": "boom", "count": 3, "nested": {"k": [1, null]}}"#,
            )
            .unwrap();
            let info = d.stage_error().unwrap();
            assert_eq!(info.get("count"), Some(&Value::from(3)));
            assert_eq!(
                info.get("nested"),
                Some(&serde_json::json!({"k": [1, null]}))
            );

            std::fs::write(state_dir.join("bail_a1.json"), "[1, 2]").unwrap();
            assert!(d.stage_error().is_none());
        });
    }

    #[test]
    fn accumulate_token_usage_adds_integers() {
        with_sandbox(None, |sandbox| {
            let sf = seed(sandbox, "gr-test");
            let d = StateData::open("gr-test").unwrap();
            d.accumulate_token_usage(&HashMap::from([("prompt_tokens".to_string(), 5)]));
            d.accumulate_token_usage(&HashMap::from([
                ("prompt_tokens".to_string(), 3),
                ("turns".to_string(), 2),
            ]));
            let raw = read_state_json(Some(&sf));
            let usage = raw.get("token_usage").unwrap().as_object().unwrap();
            assert_eq!(usage.get("prompt_tokens").unwrap(), 8);
            assert_eq!(usage.get("turns").unwrap(), 2);
        });
    }

    #[test]
    fn subprocess_cost_accumulates_and_validates() {
        with_sandbox(None, |sandbox| {
            let sf = seed(sandbox, "gr-test");
            let d = StateData::open("gr-test").unwrap();
            d.add_subprocess_cost(0.25);
            d.add_subprocess_cost(0.5);
            d.add_subprocess_cost(-1.0);
            d.add_subprocess_cost(f64::NAN);
            d.add_subprocess_cost(0.0);
            let raw = read_state_json(Some(&sf));
            assert_eq!(raw.get("subprocess_cost_usd").unwrap(), 0.75);
        });
    }

    #[test]
    fn map_entries_without_state_are_noops() {
        let dir = tempfile::tempdir().unwrap();
        let store = FileSystemStateStore::from_path(dir.path().to_path_buf());
        store.patch_map_entry(TEST_MAP, "id", Some(Value::from(1)));
        store.patch_map_entry(TEST_MAP, "id", None);
        assert!(!store.state_file().exists());
    }

    #[test]
    fn map_entries_concurrent_updates() {
        with_sandbox(None, |sandbox| {
            let sf = seed(sandbox, "gr-test");
            let store = FileSystemStateStore::from_path(sf.parent().unwrap().to_path_buf());
            store.patch_map_entry(
                TEST_MAP,
                "parent",
                Some(serde_json::json!({"stage": "pipeline", "stage_type": "sequence"})),
            );
            std::thread::scope(|scope| {
                for i in 0..24 {
                    let store = &store;
                    scope.spawn(move || {
                        store.patch_map_entry(
                            TEST_MAP,
                            &format!("child-{i}"),
                            Some(serde_json::json!({"stage": "build", "stage_type": "agent"})),
                        )
                    });
                }
            });
            assert_eq!(
                store
                    .read_field(TEST_MAP)
                    .unwrap()
                    .as_object()
                    .unwrap()
                    .len(),
                25
            );
            std::thread::scope(|scope| {
                for i in 0..24 {
                    let store = &store;
                    scope.spawn(move || {
                        if i % 2 == 0 {
                            store.patch_map_entry(TEST_MAP, &format!("child-{i}"), None);
                        } else {
                            store.patch_map_entry(
                                TEST_MAP,
                                &format!("nested-{i}"),
                                Some(serde_json::json!({"stage": "test", "stage_type": "exec"})),
                            );
                        }
                    });
                }
            });
            let active = store.read_field(TEST_MAP).unwrap();
            assert_eq!(active.as_object().unwrap().len(), 25);
            for i in 0..24 {
                assert_eq!(active.get(format!("child-{i}")).is_some(), i % 2 != 0);
                assert_eq!(active.get(format!("nested-{i}")).is_some(), i % 2 != 0);
            }
            assert_eq!(
                active["parent"],
                serde_json::json!({"stage": "pipeline", "stage_type": "sequence"})
            );
            assert_eq!(store.read_str("stage"), "implement");
            store.patch(&[TEST_MAP.into()], &Map::new());
            assert!(store.read_field(TEST_MAP).is_none());
        });
    }

    #[test]
    fn map_entries_repair_malformed_maps() {
        with_sandbox(None, |sandbox| {
            let sf = seed(sandbox, "gr-test");
            let store = FileSystemStateStore::from_path(sf.parent().unwrap().to_path_buf());
            for malformed in [
                Value::Null,
                Value::Bool(true),
                serde_json::json!([]),
                Value::from("bad"),
            ] {
                store.patch(&[], &Map::from_iter([(TEST_MAP.into(), malformed.clone())]));
                store.patch_map_entry(
                    TEST_MAP,
                    "id",
                    Some(serde_json::json!({"stage": "build", "stage_type": "agent"})),
                );
                assert_eq!(
                    store.read_field(TEST_MAP).unwrap(),
                    serde_json::json!({
                        "id": {"stage": "build", "stage_type": "agent"}
                    })
                );
                store.patch(&[], &Map::from_iter([(TEST_MAP.into(), malformed.clone())]));
                store.patch_map_entry(TEST_MAP, "missing", None);
                assert_eq!(read_state_json(Some(&sf)).get(TEST_MAP), Some(&malformed));
            }
        });
    }

    #[test]
    fn removing_missing_map_entry_preserves_map() {
        with_sandbox(None, |sandbox| {
            let sf = seed(sandbox, "gr-test");
            let store = FileSystemStateStore::from_path(sf.parent().unwrap().to_path_buf());
            store.patch_map_entry(TEST_MAP, "missing", None);
            assert!(store.read_field(TEST_MAP).is_none());

            store.patch_map_entry(
                TEST_MAP,
                "id",
                Some(serde_json::json!({"stage": "build", "stage_type": "agent"})),
            );
            let active = store.read_field(TEST_MAP);
            store.patch_map_entry(TEST_MAP, "missing", None);
            assert_eq!(store.read_field(TEST_MAP), active);
            store.patch_map_entry(TEST_MAP, "id", None);
            assert_eq!(store.read_field(TEST_MAP), Some(serde_json::json!({})));
        });
    }

    #[test]
    fn terminal_state_touches_finished_and_patches() {
        with_sandbox(None, |sandbox| {
            let sf = seed(sandbox, "gr-test");
            let d = StateData::open("gr-test").unwrap();
            d.store_ref().patch_map_entry(
                ACTIVE_INVOCATIONS,
                "running",
                Some(serde_json::json!({"stage": "build", "stage_type": "agent"})),
            );
            d.write_terminal_state(0);
            assert!(d.read_field(ACTIVE_INVOCATIONS).is_none());
            let state_dir = sf.parent().unwrap();
            assert!(state_dir.join("finished").exists());
            let raw = read_state_json(Some(&sf));
            assert_eq!(raw.get("status").unwrap(), "done");
            assert_eq!(raw.get("exit_code").unwrap(), 0);

            d.store_ref().patch_map_entry(
                ACTIVE_INVOCATIONS,
                "running",
                Some(serde_json::json!({"stage": "build", "stage_type": "agent"})),
            );
            d.write_terminal_state(3);
            assert!(d.read_field(ACTIVE_INVOCATIONS).is_none());
            let raw = read_state_json(Some(&sf));
            assert_eq!(raw.get("status").unwrap(), "stopped");
            assert_eq!(raw.get("exit_code").unwrap(), 3);
        });
    }

    #[test]
    fn finished_marker_is_last_write() {
        with_sandbox(None, |sandbox| {
            let sf = seed(sandbox, "gr-test");
            let d = StateData::open("gr-test").unwrap();
            d.write_terminal_state(0);
            let finished = sf.parent().unwrap().join("finished");
            assert!(
                std::fs::metadata(&sf).unwrap().modified().unwrap()
                    <= std::fs::metadata(finished).unwrap().modified().unwrap()
            );
            let raw = read_state_json(Some(&sf));
            assert_eq!(raw["status"], "done");
            assert_eq!(raw["exit_code"], 0);
            assert!(raw["ended_at"].is_string());
        });
    }

    #[test]
    fn state_data_new_creates_dir_and_writes_state() {
        with_sandbox(None, |sandbox| {
            let mut payload = Map::new();
            payload.insert("id".into(), Value::String("child".into()));
            payload.insert("definition_path".into(), Value::String("/p.yaml".into()));
            let d = StateData::new("child", &payload, false).unwrap();
            let raw = d.state_tree();
            assert_eq!(raw.get("id").unwrap(), "child");
            assert_eq!(raw.get("definition_path").unwrap(), "/p.yaml");
            assert!(d.exists("state.json"));
            assert!(d.exists("artifacts"));
            let _ = sandbox;
        });
    }

    #[test]
    fn state_data_open_reads_existing() {
        with_sandbox(None, |sandbox| {
            let state_dir = sandbox.path().join("state").join("existing-0001");
            std::fs::create_dir_all(&state_dir).unwrap();
            std::fs::write(
                state_dir.join("state.json"),
                r#"{"id": "existing", "stage": "done"}"#,
            )
            .unwrap();
            let d = StateData::open("existing").unwrap();
            assert_eq!(d.read_str("stage"), "done");
            assert_eq!(d.state_uri_display(), state_dir.display().to_string());
            let _ = sandbox;
        });
    }

    #[test]
    fn open_creates_and_reads_blob() {
        with_sandbox(None, |sandbox| {
            let sf = seed(sandbox, "gr-test");
            let d = StateData::open("gr-test").unwrap();
            // Write through open
            {
                let mut blob = d.open_blob("test.txt", BlobMode::Write).unwrap();
                blob.write_all(b"hello").unwrap();
            }
            // Read back
            let state_dir = sf.parent().unwrap();
            let content = std::fs::read_to_string(state_dir.join("test.txt")).unwrap();
            assert_eq!(content, "hello");
        });
    }

    #[test]
    fn write_state_writes_and_tree_reads_it() {
        with_sandbox(None, |sandbox| {
            let _sf = seed(sandbox, "gr-test");
            let d = StateData::open("gr-test").unwrap();
            let mut data = Map::new();
            data.insert("stage".into(), Value::String("seeded".into()));
            d.write_state(&data).unwrap();
            let tree = d.state_tree();
            assert_eq!(tree.get("stage").unwrap(), "seeded");
        });
    }

    #[test]
    fn clear_stage_error_removes_bail_file() {
        with_sandbox(None, |sandbox| {
            let sf = seed(sandbox, "gr-test");
            let d = StateData::open("gr-test").unwrap();
            let mut fields = Map::new();
            fields.insert("attempt".into(), Value::String("a1".into()));
            d.patch(&[], &fields);
            d.record_stage_error("other", "boom");
            let state_dir = sf.parent().unwrap();
            assert!(state_dir.join("bail_a1.json").exists());
            d.clear_stage_error("a1");
            assert!(!state_dir.join("bail_a1.json").exists());
        });
    }

    #[test]
    fn locked_update_read_modify_write() {
        with_sandbox(None, |sandbox| {
            let sf = seed(sandbox, "gr-test");
            locked_update(&sf, |data| {
                let n = data.get("counter").map(as_i64).unwrap_or(0) + 1;
                data.insert("counter".into(), Value::from(n));
            })
            .unwrap();
            assert_eq!(read_state_json(Some(&sf)).get("counter").unwrap(), 1);
            let state_dir = sf.parent().unwrap();
            assert!(state_dir.join("state.json.lock").exists());
        });
    }

    #[test]
    fn parallel_attempt_patch() {
        with_sandbox(None, |sandbox| {
            let sf = seed(sandbox, "gr-test");
            let d = StateData::open("gr-test").unwrap();
            d.patch_parallel_attempt("bail-child", "attempt-bail");
            let raw = read_state_json(Some(&sf));
            assert_eq!(raw["parallel_attempts"]["bail-child"], "attempt-bail");
        });
    }

    #[test]
    fn clear_parallel_attempts_removes_key() {
        with_sandbox(None, |sandbox| {
            let sf = seed(sandbox, "gr-test");
            let d = StateData::open("gr-test").unwrap();
            d.patch_parallel_attempt("a", "attempt-a");
            d.clear_parallel_attempts();
            assert!(read_state_json(Some(&sf))
                .get("parallel_attempts")
                .is_none());
        });
    }

    #[test]
    fn write_state_acquires_lock() {
        let dir = tempfile::tempdir().unwrap();
        let mut data = Map::new();
        data.insert("id".into(), Value::String("g1".into()));
        write_state(dir.path(), &data).unwrap();
        assert!(dir.path().join("state.json.lock").exists());
    }

    #[test]
    fn state_data_is_send_sync() {
        fn assert_send<T: Send>() {}
        fn assert_sync<T: Sync>() {}
        assert_send::<StateData>();
        assert_sync::<StateData>();
    }

    #[test]
    fn append_then_read_jsonl_roundtrip() {
        with_sandbox(None, |sandbox| {
            let _sf = seed(sandbox, "gr-jl");
            let d = StateData::open("gr-jl").unwrap();
            // Write two JSONL lines via Append
            {
                let mut blob = d.open_blob("token_usage.jsonl", BlobMode::Append).unwrap();
                use std::io::Write;
                let _ = writeln!(blob, "{{\"stage\":\"a\",\"prompt_tokens\":10}}");
                let _ = writeln!(blob, "{{\"stage\":\"b\",\"completion_tokens\":20}}");
            }
            // Read back via Read
            {
                let mut blob = d.open_blob("token_usage.jsonl", BlobMode::Read).unwrap();
                use std::io::Read;
                let mut body = String::new();
                blob.read_to_string(&mut body).unwrap();
                let lines: Vec<&str> = body.lines().collect();
                assert_eq!(lines.len(), 2);
                let v0: serde_json::Value = serde_json::from_str(lines[0]).unwrap();
                assert_eq!(v0["stage"], "a");
                assert_eq!(v0["prompt_tokens"], 10);
                let v1: serde_json::Value = serde_json::from_str(lines[1]).unwrap();
                assert_eq!(v1["stage"], "b");
                assert_eq!(v1["completion_tokens"], 20);
            }
        });
    }

    // -----------------------------------------------------------------------
    // Registry tests (adapted from registry.rs)
    // -----------------------------------------------------------------------

    fn setup_registry() -> (tempfile::TempDir, PathBuf) {
        let tmp = tempfile::TempDir::new().unwrap();
        let artifact_dir = tmp.path().join("artifacts");
        std::fs::create_dir_all(&artifact_dir).unwrap();
        (tmp, artifact_dir)
    }

    async fn write_file(store: &FileSystemStateStore, name: &str, content: &str) -> String {
        let uri = Uri::parse(&format!("artifact://{name}")).unwrap();
        store.write_into_registry(&uri, content).await.unwrap()
    }

    #[tokio::test]
    async fn missing_artifacts_uses_only_registered_files_without_writes() {
        let (tmp, artifacts) = setup_registry();
        let store = FileSystemStateStore::from_path(tmp.path().to_owned());
        let keys = ["nested/orphan", "marker", "deleted", "directory", "unbound"]
            .map(|name| format!("artifact://{name}"));
        assert_eq!(store.missing_artifacts(&keys).await.unwrap(), keys);
        assert!(!store.registry_path().exists());
        assert!(!artifacts.join("nested").exists());

        let marker = tmp.path().join("non-default-marker");
        std::fs::write(&marker, []).unwrap();
        std::fs::write(artifacts.join("unbound"), []).unwrap();
        let deleted = tmp.path().join("deleted");
        std::fs::write(&deleted, []).unwrap();
        for (key, path) in keys[1..4]
            .iter()
            .zip([marker, deleted.clone(), artifacts.clone()])
        {
            store.commit(key, path.to_str().unwrap()).await.unwrap();
        }
        std::fs::remove_file(deleted).unwrap();
        let before = std::fs::read(store.registry_path()).unwrap();
        assert_eq!(
            store.missing_artifacts(&keys).await.unwrap(),
            [&keys[0], &keys[2], &keys[3], &keys[4]].map(String::as_str)
        );
        assert_eq!(std::fs::read(store.registry_path()).unwrap(), before);
        assert!(!artifacts.join("nested").exists());
    }

    #[tokio::test]
    async fn missing_artifacts_preserves_operational_errors_and_checkout_restrictions() {
        let (tmp, _) = setup_registry();
        let store = FileSystemStateStore::from_path(tmp.path().to_owned());
        let keys = [
            "artifact://first".to_string(),
            "artifact://second".to_string(),
        ];
        let checkout = store.checkout_registry(&keys[..1]).await.unwrap();
        assert_eq!(
            checkout.store.missing_artifacts(&keys[..1]).await.unwrap(),
            keys[..1]
        );
        assert!(checkout.store.missing_artifacts(&keys).await.is_err());

        // A self-referential symlink deterministically fails metadata lookup,
        // including when tests run with elevated filesystem permissions.
        let cyclic = tmp.path().join("cycle");
        std::os::unix::fs::symlink(&cyclic, &cyclic).unwrap();
        store
            .commit(&keys[1], cyclic.to_str().unwrap())
            .await
            .unwrap();
        assert!(store.missing_artifacts(&keys).await.is_err());
        std::fs::write(store.registry_path(), "not json").unwrap();
        assert!(store.missing_artifacts(&keys).await.is_err());
        assert!(store.keys().await.is_empty()); // Recovery semantics of existing readers.
        std::fs::remove_file(store.registry_path()).unwrap();
        std::os::unix::fs::symlink("absent", store.registry_path()).unwrap();
        assert!(store.missing_artifacts(&keys).await.is_err());
        drop(tmp);
        assert!(store.missing_artifacts(&keys).await.is_err());
    }

    #[test]
    fn file_system_state_store_is_send_sync() {
        fn assert_send<T: Send>() {}
        fn assert_sync<T: Sync>() {}
        assert_send::<FileSystemStateStore>();
        assert_sync::<FileSystemStateStore>();
    }

    // --- FileSystemStateStore artifact tests ---

    #[tokio::test]
    async fn test_data_uri_unbound_raises_missing() {
        let (_tmp, artifact_dir) = setup_registry();
        let store = FileSystemStateStore::from_path(
            artifact_dir.parent().unwrap_or(&artifact_dir).to_path_buf(),
        );
        let err = store.data_uri("nonexistent").await.unwrap_err();
        assert!(err.to_string().contains("nonexistent"));
    }

    #[tokio::test]
    async fn test_write_into_registry_persists_and_roundtrip() {
        let (_tmp, artifact_dir) = setup_registry();
        let state_dir = artifact_dir.parent().unwrap_or(&artifact_dir).to_path_buf();
        let store = FileSystemStateStore::from_path(state_dir.clone());
        let uri = Uri::new("artifact".to_string(), "foo.txt".to_string());
        let path = store.write_into_registry(&uri, "hello").await.unwrap();
        assert!(path.contains("foo.txt"));
        assert_eq!(std::fs::read_to_string(&path).unwrap(), "hello");

        // Reload from disk
        let store2 = FileSystemStateStore::from_path(state_dir);
        assert_eq!(store2.data_uri("artifact://foo.txt").await.unwrap(), path);
    }

    #[tokio::test]
    async fn test_path_for_uri_does_not_register() {
        let (_tmp, artifact_dir) = setup_registry();
        let state_dir = artifact_dir.parent().unwrap_or(&artifact_dir).to_path_buf();
        let store = FileSystemStateStore::from_path(state_dir);
        let uri = Uri::parse("artifact://later.txt").unwrap();
        let path = store.path_for_uri(&uri).await.unwrap();
        assert!(path.ends_with("later.txt"));
        assert!(!store.is_registered("artifact://later.txt").await);
    }

    #[tokio::test]
    async fn test_commit_idempotent_same_path() {
        let (_tmp, artifact_dir) = setup_registry();
        let state_dir = artifact_dir.parent().unwrap_or(&artifact_dir).to_path_buf();
        let store = FileSystemStateStore::from_path(state_dir);
        let uri = Uri::parse("artifact://a.txt").unwrap();
        let path = store.path_for_uri(&uri).await.unwrap();
        std::fs::write(&path, "").unwrap();
        store.commit("artifact://a.txt", &path).await.unwrap();
        store.commit("artifact://a.txt", &path).await.unwrap();
    }

    #[tokio::test]
    async fn test_commit_with_missing_file_succeeds() {
        let (tmp, artifact_dir) = setup_registry();
        let state_dir = artifact_dir.parent().unwrap_or(&artifact_dir).to_path_buf();
        let store = FileSystemStateStore::from_path(state_dir);
        let missing = tmp.path().join("does-not-exist.txt");
        // commit does not check file existence; it only enforces key uniqueness
        store
            .commit("artifact://gone.txt", &missing.to_string_lossy())
            .await
            .unwrap();
        assert!(store.is_registered("artifact://gone.txt").await);
    }

    #[tokio::test]
    async fn test_commit_conflicting_path_raises() {
        let (tmp, artifact_dir) = setup_registry();
        let state_dir = artifact_dir.parent().unwrap_or(&artifact_dir).to_path_buf();
        let store = FileSystemStateStore::from_path(state_dir);
        let one = tmp.path().join("one");
        let two = tmp.path().join("two");
        std::fs::write(&one, "").unwrap();
        std::fs::write(&two, "").unwrap();
        store
            .commit("artifact://a.txt", &one.to_string_lossy())
            .await
            .unwrap();
        let err = store
            .commit("artifact://a.txt", &two.to_string_lossy())
            .await
            .unwrap_err();
        assert!(err.to_string().contains("duplicate artifact"));
    }

    #[tokio::test]
    async fn test_copy_into_registry() {
        let (tmp, artifact_dir) = setup_registry();
        let src = tmp.path().join("src.txt");
        std::fs::write(&src, "copied").unwrap();
        let state_dir = artifact_dir.parent().unwrap_or(&artifact_dir).to_path_buf();
        let store = FileSystemStateStore::from_path(state_dir);
        let uri = Uri::parse("artifact://dst.txt").unwrap();
        let path = store.copy_into_registry(&uri, &src).await.unwrap();
        assert!(store.is_registered("artifact://dst.txt").await);
        assert_eq!(std::fs::read_to_string(&path).unwrap(), "copied");
    }

    #[tokio::test]
    async fn test_path_escape_prevention() {
        let (_tmp, artifact_dir) = setup_registry();
        let state_dir = artifact_dir.parent().unwrap_or(&artifact_dir).to_path_buf();
        let store = FileSystemStateStore::from_path(state_dir);
        let uri = Uri::new("artifact".to_string(), "../bad.txt".to_string());
        assert!(store.path_for_uri(&uri).await.is_err());
    }

    #[tokio::test]
    async fn test_content_reads_file() {
        let (_tmp, artifact_dir) = setup_registry();
        let state_dir = artifact_dir.parent().unwrap_or(&artifact_dir).to_path_buf();
        let store = FileSystemStateStore::from_path(state_dir);
        write_file(&store, "hello.txt", "world").await;
        assert_eq!(
            store.content("artifact://hello.txt", None).await.unwrap(),
            "world"
        );
    }

    #[tokio::test]
    async fn test_content_with_json_path() {
        let (_tmp, artifact_dir) = setup_registry();
        let state_dir = artifact_dir.parent().unwrap_or(&artifact_dir).to_path_buf();
        let store = FileSystemStateStore::from_path(state_dir);
        write_file(&store, "data.json", r#"{"a":{"b":"c"}}"#).await;
        let content = store
            .content("artifact://data.json", Some("a.b"))
            .await
            .unwrap();
        assert_eq!(content, "c");
    }

    #[tokio::test]
    async fn test_content_reads_file_containing_uri_text() {
        let (_tmp, artifact_dir) = setup_registry();
        let state_dir = artifact_dir.parent().unwrap_or(&artifact_dir).to_path_buf();
        let store = FileSystemStateStore::from_path(state_dir);
        write_file(&store, "range", "git://range/abc..def").await;
        assert_eq!(
            store.content("artifact://range", None).await.unwrap(),
            "git://range/abc..def",
        );
    }

    #[tokio::test]
    async fn test_is_registered_false_for_missing_key() {
        let (_tmp, artifact_dir) = setup_registry();
        let state_dir = artifact_dir.parent().unwrap_or(&artifact_dir).to_path_buf();
        let store = FileSystemStateStore::from_path(state_dir);
        assert!(!store.is_registered("nonexistent").await);
    }

    #[tokio::test]
    async fn test_is_registered_true_after_write() {
        let (_tmp, artifact_dir) = setup_registry();
        let state_dir = artifact_dir.parent().unwrap_or(&artifact_dir).to_path_buf();
        let store = FileSystemStateStore::from_path(state_dir);
        write_file(&store, "stuff.txt", "data").await;
        assert!(store.is_registered("artifact://stuff.txt").await);
    }

    #[tokio::test]
    async fn test_is_registered_true_after_file_deleted() {
        let (_tmp, artifact_dir) = setup_registry();
        let state_dir = artifact_dir.parent().unwrap_or(&artifact_dir).to_path_buf();
        let store = FileSystemStateStore::from_path(state_dir);
        let path = write_file(&store, "dead.txt", "data").await;
        assert!(store.is_registered("artifact://dead.txt").await);
        std::fs::remove_file(&path).unwrap();
        assert!(store.is_registered("artifact://dead.txt").await);
    }

    #[tokio::test]
    async fn test_keys_returns_registered_keys() {
        let (_tmp, artifact_dir) = setup_registry();
        let state_dir = artifact_dir.parent().unwrap_or(&artifact_dir).to_path_buf();
        let store = FileSystemStateStore::from_path(state_dir);
        write_file(&store, "a", "").await;
        write_file(&store, "b", "").await;
        let mut keys = store.keys().await;
        keys.sort();
        assert_eq!(keys, vec!["artifact://a", "artifact://b"]);
    }

    #[tokio::test]
    async fn test_join_registry_identity() {
        let (_tmp, artifact_dir) = setup_registry();
        let (_, other_dir) = setup_registry();

        let other_state_dir = other_dir.parent().unwrap_or(&other_dir).to_path_buf();
        let other = FileSystemStateStore::from_path(other_state_dir);
        write_file(&other, "k1", "v").await;

        let state_dir = artifact_dir.parent().unwrap_or(&artifact_dir).to_path_buf();
        let store = FileSystemStateStore::from_path(state_dir);
        let count = store.join(&other, Collision::Error, None).await.unwrap();
        assert_eq!(count, 1);
        // The key is registered and its content is accessible.
        assert!(store.is_registered("artifact://k1").await);
        assert_eq!(store.content("artifact://k1", None).await.unwrap(), "v");
    }

    #[tokio::test]
    async fn test_join_registry_with_prefix() {
        let (_tmp, artifact_dir) = setup_registry();
        let (_, other_dir) = setup_registry();

        let other_state_dir = other_dir.parent().unwrap_or(&other_dir).to_path_buf();
        let other = FileSystemStateStore::from_path(other_state_dir);
        write_file(&other, "child", "v").await;

        let state_dir = artifact_dir.parent().unwrap_or(&artifact_dir).to_path_buf();
        let store = FileSystemStateStore::from_path(state_dir);
        let count = store
            .join(&other, Collision::Error, Some("parent"))
            .await
            .unwrap();
        // Both the prefixed key and the original key are registered.
        assert!(count >= 1);
        assert!(store.is_registered("artifact://parent/child").await);
        assert!(store.is_registered("artifact://child").await);
    }

    #[tokio::test]
    async fn test_join_registry_with_file_copy() {
        let (_tmp, artifact_dir) = setup_registry();
        let (tmp2, other_dir) = setup_registry();
        let _ = &tmp2;

        let other_state_dir = other_dir.parent().unwrap_or(&other_dir).to_path_buf();
        let other = FileSystemStateStore::from_path(other_state_dir);
        let src_file = write_file(&other, "note.txt", "hello").await;
        assert!(Path::new(&src_file).exists());

        let state_dir = artifact_dir.parent().unwrap_or(&artifact_dir).to_path_buf();
        let store = FileSystemStateStore::from_path(state_dir);
        let count = store.join(&other, Collision::Error, None).await.unwrap();
        assert_eq!(count, 1);
        let stored = store.data_uri("artifact://note.txt").await.unwrap();
        let p = PathBuf::from(stored);
        assert!(p.exists());
        assert_eq!(std::fs::read_to_string(&p).unwrap(), "hello");
    }

    // --- join: dangling-reference regression test ---

    #[tokio::test]
    async fn test_join_survives_source_deletion() {
        let (_tmp, artifact_dir) = setup_registry();
        let (tmp2, other_dir) = setup_registry();

        let other_state_dir = other_dir.parent().unwrap_or(&other_dir).to_path_buf();
        let other = FileSystemStateStore::from_path(other_state_dir);
        write_file(&other, "data.txt", "survive-me").await;

        let state_dir = artifact_dir.parent().unwrap_or(&artifact_dir).to_path_buf();
        let store = FileSystemStateStore::from_path(state_dir);
        store.join(&other, Collision::Error, None).await.unwrap();

        // Delete the source registry's artifact directory.
        drop(other);
        drop(tmp2);

        // The destination registry should still be able to read the content.
        let content = store.content("artifact://data.txt", None).await.unwrap();
        assert_eq!(content, "survive-me");
    }

    // --- join: collision mode tests ---

    #[tokio::test]
    async fn test_join_collision_error() {
        let (_tmp, artifact_dir) = setup_registry();
        let (_, other_dir) = setup_registry();

        let other_state_dir = other_dir.parent().unwrap_or(&other_dir).to_path_buf();
        let other = FileSystemStateStore::from_path(other_state_dir);
        write_file(&other, "dup", "from-other").await;

        let state_dir = artifact_dir.parent().unwrap_or(&artifact_dir).to_path_buf();
        let store = FileSystemStateStore::from_path(state_dir);
        // Pre-register the same key in the destination.
        write_file(&store, "dup", "existing").await;

        let err = store
            .join(&other, Collision::Error, None)
            .await
            .unwrap_err();
        assert!(err.to_string().contains("duplicate artifact"));
    }

    #[tokio::test]
    async fn test_join_collision_ignore() {
        let (_tmp, artifact_dir) = setup_registry();
        let (_, other_dir) = setup_registry();

        let other_state_dir = other_dir.parent().unwrap_or(&other_dir).to_path_buf();
        let other = FileSystemStateStore::from_path(other_state_dir);
        write_file(&other, "dup", "from-other").await;

        let state_dir = artifact_dir.parent().unwrap_or(&artifact_dir).to_path_buf();
        let store = FileSystemStateStore::from_path(state_dir);
        write_file(&store, "dup", "existing").await;

        let count = store.join(&other, Collision::Ignore, None).await.unwrap();
        // The duplicate key was skipped.
        assert_eq!(count, 0);
        // The existing value is preserved.
        let content = store.content("artifact://dup", None).await.unwrap();
        assert_eq!(content, "existing");
    }

    // --- checkout tests ---

    #[tokio::test]
    async fn test_filesystem_checkout_subset() {
        let (_tmp, artifact_dir) = setup_registry();
        let state_dir = artifact_dir.parent().unwrap_or(&artifact_dir).to_path_buf();
        let store = FileSystemStateStore::from_path(state_dir);
        write_file(&store, "a", "content-a").await;
        write_file(&store, "b", "content-b").await;
        write_file(&store, "c", "content-c").await;

        let Checkout {
            store: localized,
            artifact_dir: _,
        } = store
            .checkout_registry(&["artifact://a".to_string(), "artifact://c".to_string()])
            .await
            .unwrap();

        assert!(localized.is_registered("artifact://a").await);
        assert!(!localized.is_registered("artifact://b").await);
        assert!(localized.is_registered("artifact://c").await);

        assert_eq!(
            localized.content("artifact://a", None).await.unwrap(),
            "content-a"
        );
        assert_eq!(
            localized.content("artifact://c", None).await.unwrap(),
            "content-c"
        );
    }

    #[tokio::test]
    async fn test_filesystem_checkout_empty_keys() {
        let (_tmp, artifact_dir) = setup_registry();
        let state_dir = artifact_dir.parent().unwrap_or(&artifact_dir).to_path_buf();
        let store = FileSystemStateStore::from_path(state_dir);
        write_file(&store, "a", "content-a").await;

        let Checkout {
            store: localized,
            artifact_dir: _,
        } = store.checkout_registry(&[]).await.unwrap();
        assert!(localized.keys().await.is_empty());
    }

    #[tokio::test]
    async fn test_filesystem_checkout_isolated_directory() {
        let (_tmp, artifact_dir) = setup_registry();
        let state_dir = artifact_dir.parent().unwrap_or(&artifact_dir).to_path_buf();
        let store = FileSystemStateStore::from_path(state_dir);
        write_file(&store, "secret", "classified").await;

        let Checkout {
            store: _localized,
            artifact_dir,
        } = store
            .checkout_registry(&["artifact://secret".to_string()])
            .await
            .unwrap();

        // The checkout lives in a different directory from the source.
        assert_ne!(artifact_dir, store.artifact_dir());
        assert!(!artifact_dir.starts_with(store.artifact_dir()));
    }

    // --- artifact_dir tests ---

    #[test]
    fn fork_to_stage_creates_next_attempt_with_preserved_keys() {
        with_sandbox(None, |sandbox| {
            let rt = tokio::runtime::Runtime::new().unwrap();
            rt.block_on(async {
                let mut initial = Map::new();
                initial.insert("id".into(), Value::String("gr-fork".into()));
                initial.insert("stage".into(), Value::String("build".into()));
                initial.insert("status".into(), Value::String("stopped".into()));
                let store = FileSystemStateStore::create("gr-fork", &initial, false).unwrap();

                store.patch_map_entry(
                    ACTIVE_INVOCATIONS,
                    "parent",
                    Some(serde_json::json!({"stage": "build", "stage_type": "agent"})),
                );
                let ordinary = store.fork("gr-child").await.unwrap();
                assert!(ordinary.read_field(ACTIVE_INVOCATIONS).is_none());

                let uri_a = Uri::new("artifact".into(), "a".into());
                let uri_b = Uri::new("artifact".into(), "b".into());
                store.write_into_registry(&uri_a, "A").await.unwrap();
                store.write_into_registry(&uri_b, "B").await.unwrap();

                let mut rewind = Map::new();
                rewind.insert("id".into(), Value::String("gr-fork".into()));
                rewind.insert("stage".into(), Value::String("review".into()));
                rewind.insert("status".into(), Value::Null);
                rewind.insert(
                    ACTIVE_INVOCATIONS.into(),
                    store.read_field(ACTIVE_INVOCATIONS).unwrap(),
                );

                let forked = store
                    .fork_to_stage(&["artifact://a".to_string()], &rewind)
                    .await
                    .unwrap();

                let fs = forked
                    .as_any()
                    .unwrap()
                    .downcast_ref::<FileSystemStateStore>()
                    .unwrap();
                assert!(fs.root_dir().to_string_lossy().ends_with("gr-fork-0002"));
                assert_eq!(fs.read_str("stage"), "review");
                assert!(fs.read_field("status").is_none());
                assert!(fs.read_field("parallel_attempts").is_none());
                assert!(fs.read_field(ACTIVE_INVOCATIONS).is_none());
                assert!(store.read_field(ACTIVE_INVOCATIONS).is_some());
                assert_eq!(fs.keys().await, vec!["artifact://a".to_string()]);
                assert_eq!(fs.content("artifact://a", None).await.unwrap(), "A");
                assert!(!fs.is_registered("artifact://b").await);

                let _ = sandbox;
            });
        });
    }

    #[test]
    fn fork_to_stage_replaces_definition_without_changing_parent() {
        with_sandbox(None, |_| {
            tokio::runtime::Runtime::new().unwrap().block_on(async {
                let mut initial = Map::new();
                initial.insert("id".into(), Value::String("gr-definition".into()));
                let store = FileSystemStateStore::create("gr-definition", &initial, false).unwrap();
                let original = b"{\"name\":\"parent\"}";
                let replacement = b"{\"name\":\"replacement\"}";
                std::fs::write(store.root_dir().join("definition.json"), original).unwrap();
                let uri = Uri::new("artifact".into(), "kept".into());
                store.write_into_registry(&uri, "preserved").await.unwrap();

                let forked = store
                    .fork_to_stage_with_definition(
                        &["artifact://kept".to_string()],
                        &initial,
                        Some(replacement),
                    )
                    .await
                    .unwrap();
                let mut bytes = Vec::new();
                forked
                    .open("definition.json", BlobMode::Read)
                    .unwrap()
                    .read_to_end(&mut bytes)
                    .unwrap();
                assert_eq!(bytes, replacement);
                assert_eq!(
                    std::fs::read(store.root_dir().join("definition.json")).unwrap(),
                    original
                );
                assert_eq!(
                    forked.content("artifact://kept", None).await.unwrap(),
                    "preserved"
                );
                assert_eq!(
                    store.content("artifact://kept", None).await.unwrap(),
                    "preserved"
                );
                assert_eq!(read_state_json(Some(&store.state_file())), initial);

                // The legacy entry point still copies the parent's snapshot.
                let copied = forked.fork_to_stage(&[], &initial).await.unwrap();
                let mut bytes = Vec::new();
                copied
                    .open("definition.json", BlobMode::Read)
                    .unwrap()
                    .read_to_end(&mut bytes)
                    .unwrap();
                assert_eq!(bytes, replacement);
            });
        });
    }

    #[test]
    fn fork_to_stage_discovery_ignores_populated_staging_metadata() {
        with_sandbox(None, |_| {
            let id = "-demo";
            let mut initial = Map::new();
            initial.insert("id".into(), Value::String(id.into()));
            let store = FileSystemStateStore::create(id, &initial, false).unwrap();
            let staging = tempfile::Builder::new()
                .prefix(".fork-to-stage-")
                .tempdir_in(store.root_dir().parent().unwrap())
                .unwrap();
            let staged_store = FileSystemStateStore::from_path(staging.path().to_path_buf());
            staged_store.write_state(&initial).unwrap();
            // The staging name sorts after the parent's safe-encoded name.
            assert!(staging.path().file_name() > store.root_dir().file_name());
            assert_eq!(list_state_dirs(), vec![(id.into(), store.state_file())]);
            assert_eq!(
                FileSystemStateStore::open(id).unwrap().root_dir(),
                store.root_dir()
            );
            assert_eq!(resolve_state_file(Some(id)), Some(store.state_file()));
        });
    }

    #[test]
    fn fork_to_stage_definition_write_failure_preserves_loadable_parent() {
        with_sandbox(None, |_| {
            tokio::runtime::Runtime::new().unwrap().block_on(async {
                let id = "gr-definition-failure";
                let mut initial = Map::new();
                initial.insert("id".into(), Value::String(id.into()));
                initial.insert("stage".into(), Value::String("build".into()));
                initial.insert("status".into(), Value::String("stopped".into()));
                let store = FileSystemStateStore::create(id, &initial, false).unwrap();
                let original = b"{\"name\":\"parent\"}";
                std::fs::write(store.root_dir().join("definition.json"), original).unwrap();
                let uri = Uri::new("artifact".into(), "kept".into());
                store.write_into_registry(&uri, "preserved").await.unwrap();
                let state_before = std::fs::read(store.state_file()).unwrap();
                let registry_before = std::fs::read(store.registry_path()).unwrap();
                let entries = || {
                    let mut paths: Vec<_> = std::fs::read_dir(store.root_dir().parent().unwrap())
                        .unwrap()
                        .map(|entry| entry.unwrap().path())
                        .collect();
                    paths.sort();
                    paths
                };
                let before = entries();
                let mut rewind = initial.clone();
                rewind.insert("stage".into(), Value::String("review".into()));
                set_resume_write_failure(Some("fork-definition"));
                let result = store
                    .fork_to_stage_with_definition(
                        &["artifact://kept".to_string()],
                        &rewind,
                        Some(b"replacement"),
                    )
                    .await;
                set_resume_write_failure(None);
                assert!(result.unwrap_err().to_string().contains("fork-definition"));
                assert!(!attempt_dir_path(id, 2).exists());
                assert_eq!(entries(), before);
                assert_eq!(list_state_dirs(), vec![(id.into(), store.state_file())]);
                let reopened = FileSystemStateStore::open(id).unwrap();
                assert_eq!(reopened.root_dir(), store.root_dir());
                assert_eq!(std::fs::read(reopened.state_file()).unwrap(), state_before);
                assert_eq!(
                    std::fs::read(reopened.registry_path()).unwrap(),
                    registry_before
                );
                assert_eq!(
                    std::fs::read(reopened.root_dir().join("definition.json")).unwrap(),
                    original
                );
                assert_eq!(read_state_json(Some(&reopened.state_file())), initial);
                assert_eq!(
                    reopened.content("artifact://kept", None).await.unwrap(),
                    "preserved"
                );
            });
        });
    }

    #[test]
    fn fork_to_stage_failure_leaves_no_visible_attempt_or_temporary_directory() {
        with_sandbox(None, |_| {
            tokio::runtime::Runtime::new().unwrap().block_on(async {
                let mut initial = Map::new();
                initial.insert("id".into(), Value::String("gr-failure".into()));
                let store = FileSystemStateStore::create("gr-failure", &initial, false).unwrap();
                // Fail while carrying the log, after the replacement was written.
                std::fs::create_dir(store.root_dir().join("log")).unwrap();
                let parent = store.root_dir().parent().unwrap();
                let entries = || {
                    let mut paths: Vec<_> = std::fs::read_dir(parent)
                        .unwrap()
                        .map(|entry| entry.unwrap().path())
                        .collect();
                    paths.sort();
                    paths
                };
                let before = entries();
                assert!(store
                    .fork_to_stage_with_definition(&[], &initial, Some(b"replacement"))
                    .await
                    .is_err());
                assert!(!attempt_dir_path("gr-failure", 2).exists());
                assert_eq!(entries(), before);
                assert!(!store.root_dir().join("definition.json").exists());
                assert_eq!(
                    FileSystemStateStore::open("gr-failure").unwrap().root_dir(),
                    store.root_dir()
                );
            });
        });
    }

    #[test]
    fn fork_to_stage_rejects_exhausted_attempts_without_changing_parent() {
        with_sandbox(None, |_| {
            tokio::runtime::Runtime::new().unwrap().block_on(async {
                let id = "gr-exhausted";
                let mut initial = Map::new();
                initial.insert("id".into(), Value::String(id.into()));
                initial.insert("stage".into(), Value::String("build".into()));
                let parent_dir = attempt_dir_path(id, 9999);
                std::fs::create_dir_all(&parent_dir).unwrap();
                let store = FileSystemStateStore::from_path(parent_dir.clone());
                store.write_state(&initial).unwrap();
                std::fs::write(parent_dir.join("definition.json"), b"original").unwrap();
                let uri = Uri::new("artifact".into(), "kept".into());
                store.write_into_registry(&uri, "preserved").await.unwrap();
                let state_before = std::fs::read(store.state_file()).unwrap();
                let registry_before = std::fs::read(store.registry_path()).unwrap();
                let entries = || {
                    let mut paths: Vec<_> = std::fs::read_dir(parent_dir.parent().unwrap())
                        .unwrap()
                        .map(|entry| entry.unwrap().path())
                        .collect();
                    paths.sort();
                    paths
                };
                let before = entries();
                let mut rewind = initial.clone();
                rewind.insert("stage".into(), Value::String("review".into()));
                let keys = ["artifact://kept".to_string()];

                for definition in [None, Some(b"replacement".as_slice())] {
                    let result = if definition.is_none() {
                        store.fork_to_stage(&keys, &rewind).await
                    } else {
                        store
                            .fork_to_stage_with_definition(&keys, &rewind, definition)
                            .await
                    };
                    let error = result.unwrap_err();
                    let error = error.downcast_ref::<std::io::Error>().unwrap();
                    assert_eq!(error.kind(), std::io::ErrorKind::InvalidInput);
                    assert!(error.to_string().contains("exhausted at 9999"));
                    assert!(!attempt_dir_path(id, 10000).exists());
                    assert_eq!(entries(), before);
                    assert_eq!(std::fs::read(store.state_file()).unwrap(), state_before);
                    assert_eq!(
                        std::fs::read(store.registry_path()).unwrap(),
                        registry_before
                    );
                    assert_eq!(
                        std::fs::read(parent_dir.join("definition.json")).unwrap(),
                        b"original"
                    );
                    assert_eq!(
                        store.content("artifact://kept", None).await.unwrap(),
                        "preserved"
                    );
                    assert_eq!(
                        FileSystemStateStore::open(id).unwrap().root_dir(),
                        parent_dir
                    );
                }
            });
        });
    }

    #[test]
    fn fork_to_stage_works_with_non_hyphenated_id() {
        with_sandbox(None, |sandbox| {
            let rt = tokio::runtime::Runtime::new().unwrap();
            rt.block_on(async {
                // Gremlin ids like "mygremlin" (no internal hyphen) were
                // previously rejected by strip_attempt_suffix's `base.contains('-')`
                // guard, causing fork_to_stage to create a malformed directory.
                let mut initial = Map::new();
                initial.insert("id".into(), Value::String("mygremlin".into()));
                initial.insert("stage".into(), Value::String("first".into()));
                initial.insert("status".into(), Value::String("stopped".into()));
                let store = FileSystemStateStore::create("mygremlin", &initial, false).unwrap();

                let uri_a = Uri::new("artifact".into(), "a".into());
                store.write_into_registry(&uri_a, "A").await.unwrap();

                let mut rewind = Map::new();
                rewind.insert("id".into(), Value::String("mygremlin".into()));
                rewind.insert("stage".into(), Value::String("second".into()));
                rewind.insert("status".into(), Value::Null);

                let forked = store
                    .fork_to_stage(&["artifact://a".to_string()], &rewind)
                    .await
                    .unwrap();

                let fs = forked
                    .as_any()
                    .unwrap()
                    .downcast_ref::<FileSystemStateStore>()
                    .unwrap();
                // Should create mygremlin-0002, not mygremlin-0001-0001.
                assert!(fs.root_dir().to_string_lossy().ends_with("mygremlin-0002"));
                assert_eq!(fs.read_str("stage"), "second");
                assert_eq!(fs.keys().await, vec!["artifact://a".to_string()]);

                // Verify open finds the latest attempt.
                let reopened = FileSystemStateStore::open("mygremlin").unwrap();
                assert!(reopened
                    .root_dir()
                    .to_string_lossy()
                    .ends_with("mygremlin-0002"));

                let _ = sandbox;
            });
        });
    }

    #[tokio::test]
    async fn test_filesystem_artifact_dir() {
        let (_tmp, artifact_dir) = setup_registry();
        let state_dir = artifact_dir.parent().unwrap_or(&artifact_dir).to_path_buf();
        let store = FileSystemStateStore::from_path(state_dir);
        assert_eq!(store.artifact_dir(), artifact_dir.as_path());
    }

    #[tokio::test]
    async fn test_stub_store_operations() {
        // Use a minimal struct that only implements StateStore to
        // verify the default checkout stub.
        #[derive(Default)]
        struct StubStore(std::sync::Mutex<Map<String, Value>>);
        impl Debug for StubStore {
            fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str("StubStore")
            }
        }
        #[async_trait::async_trait]
        impl StateStore for StubStore {
            fn state_tree(&self) -> Map<String, Value> {
                serde_json::json!({"attempt": "current"})
                    .as_object()
                    .unwrap()
                    .clone()
            }
            fn write_state(&self, _data: &Map<String, Value>) -> Result<(), StateError> {
                unimplemented!()
            }
            fn open(&self, _name: &str, _mode: BlobMode) -> Result<Box<dyn StateBlob>, StateError> {
                unimplemented!()
            }
            fn exists(&self, _name: &str) -> bool {
                unimplemented!()
            }
            fn clear_stage_error(&self, _attempt: &str) {
                unimplemented!()
            }
            fn read_str(&self, _field: &str) -> String {
                unimplemented!()
            }
            fn read_field(&self, field: &str) -> Option<Value> {
                self.0.lock().unwrap().get(field).cloned()
            }
            fn get_field(&self, _field: &str) -> Option<Value> {
                unimplemented!()
            }
            fn stage_error(&self) -> Option<Map<String, Value>> {
                Some(
                    serde_json::json!({"class": "other", "detail": "structured bail"})
                        .as_object()
                        .unwrap()
                        .clone(),
                )
            }
            fn patch(&self, delete: &[String], fields: &Map<String, Value>) {
                let mut data = self.0.lock().unwrap();
                for key in delete {
                    data.remove(key);
                }
                data.extend(fields.clone());
            }
            fn patch_map_entry(&self, key: &str, entry_id: &str, value: Option<Value>) {
                patch_map(&mut self.0.lock().unwrap(), key, entry_id, value);
            }
            fn record_stage_error(&self, _class: &str, _detail: &str) {
                unimplemented!()
            }
            fn accumulate_token_usage(&self, _usage: &HashMap<String, i64>) {
                unimplemented!()
            }
            fn write_terminal_state(&self, _exit_code: i32) {
                unimplemented!()
            }
            fn add_subprocess_cost(&self, _amount: f64) {
                unimplemented!()
            }
            async fn data_uri(&self, _key: &str) -> Result<String, MissingArtifact> {
                unimplemented!()
            }
            async fn content(
                &self,
                _uri_str: &str,
                _json_path: Option<&str>,
            ) -> Result<String, Box<dyn std::error::Error>> {
                unimplemented!()
            }
            async fn is_registered(&self, _key: &str) -> bool {
                unimplemented!()
            }
            async fn path_for_uri(&self, _uri: &Uri) -> Result<String, Box<dyn std::error::Error>> {
                unimplemented!()
            }
            async fn commit(
                &self,
                _key: &str,
                _path: &str,
            ) -> Result<(), Box<dyn std::error::Error>> {
                unimplemented!()
            }
            async fn write_into_registry(
                &self,
                _uri: &Uri,
                _content: &str,
            ) -> Result<String, Box<dyn std::error::Error>> {
                unimplemented!()
            }
            async fn keys(&self) -> Vec<String> {
                unimplemented!()
            }
            async fn fork(
                &self,
                _child_gremlin_id: &str,
            ) -> Result<Box<dyn StateStore + Send + Sync>, Box<dyn std::error::Error>> {
                unimplemented!()
            }
            fn as_any(&self) -> Option<&dyn std::any::Any> {
                None
            }
        }

        let store = StubStore::default();
        store.patch_map_entry("map", "missing", None);
        assert!(store.read_field("map").is_none());
        for malformed in [
            Value::Null,
            Value::Bool(true),
            serde_json::json!([]),
            Value::from("bad"),
        ] {
            store.patch(&[], &Map::from_iter([("map".into(), malformed.clone())]));
            store.patch_map_entry("map", "missing", None);
            assert_eq!(store.read_field("map"), Some(malformed));
            store.patch_map_entry("map", "a", Some(Value::from(1)));
            store.patch_map_entry("map", "b", Some(Value::Null));
            store.patch_map_entry("map", "a", Some(Value::from(2)));
            assert_eq!(
                store.read_field("map"),
                Some(serde_json::json!({"a": 2, "b": null}))
            );
            store.patch_map_entry("map", "missing", None);
            store.patch_map_entry("map", "a", None);
            store.patch_map_entry("map", "b", None);
            assert_eq!(store.read_field("map"), Some(serde_json::json!({})));
        }
        assert_eq!(
            store.stage_error_for_attempt("current").unwrap().unwrap()["detail"],
            "structured bail"
        );
        assert!(store
            .stage_error_for_attempt("historical")
            .unwrap_err()
            .contains("unsupported"));
        assert!(store
            .publish_resume_conditional(&Map::new(), &Map::new(), Some(b"snapshot"), &Map::new())
            .unwrap_err()
            .contains("unsupported"));
        assert!(store.initialize_definition(b"snapshot").is_err());
        assert!(store.clear_finished().is_err());
        let opened =
            StateData::open_with("virtual-only", |_| Ok(Box::new(StubStore::default()))).unwrap();
        assert_eq!(opened.gremlin_id.as_deref(), Some("virtual-only"));
        assert!(opened.store_handle().as_any().is_none());
        let result = store.checkout_registry(&["key".to_string()]).await;
        match result {
            Err(e) => assert!(e.to_string().contains("not supported")),
            Ok(_checkout) => panic!("expected error"),
        }
    }
}

#[cfg(test)]
mod native_storage_tests {
    use super::*;

    #[test]
    fn accounting_cleanup_only_removes_owned_random_temps() {
        let dir = tempfile::tempdir().unwrap();
        let orphan = dir
            .path()
            .join("native_accounting.0123456789abcdef01234567.tmp");
        let unrelated = dir.path().join("notes.0123456789abcdef01234567.tmp");
        std::fs::write(&orphan, "partial").unwrap();
        std::fs::write(&unrelated, "keep").unwrap();
        cleanup_accounting_temps(dir.path()).unwrap();
        assert!(!orphan.exists());
        assert!(unrelated.exists());
    }

    #[test]
    fn recovery_cleans_orphan_temps_without_creating_accounting_files() {
        let dir = tempfile::tempdir().unwrap();
        let state = dir.path().join("state.json");
        std::fs::write(&state, b"{\"cmd\":\"keep\"}").unwrap();
        for prefix in ["state", "native_accounting", "token_usage"] {
            std::fs::write(
                dir.path()
                    .join(format!("{prefix}.0123456789abcdef01234567.tmp")),
                b"interrupted",
            )
            .unwrap();
        }
        let unrelated = dir.path().join("state.manual.tmp");
        std::fs::write(&unrelated, b"keep").unwrap();
        persist_native_accounting(&state, None).unwrap();
        assert_eq!(std::fs::read(&state).unwrap(), b"{\"cmd\":\"keep\"}");
        assert!(unrelated.exists());
        assert_eq!(std::fs::read_dir(dir.path()).unwrap().count(), 3);
        assert!(!dir.path().join("native_accounting.json").exists());
        assert!(!dir.path().join(TOKEN_USAGE_JSONL).exists());
    }

    #[test]
    fn failed_replace_removes_temporary_file() {
        let dir = tempfile::tempdir().unwrap();
        let target = dir.path().join("native_accounting.json");
        std::fs::create_dir(&target).unwrap();
        assert!(durable_replace(&target, b"{}").is_err());
        assert_eq!(std::fs::read_dir(dir.path()).unwrap().count(), 1);
    }
}
