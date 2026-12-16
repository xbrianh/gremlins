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

/// Shared execution cancellation used by transactional publication.
pub type CancellationToken = Arc<crate::clients::CancelToken>;

mod history;
pub(crate) mod progress;
pub(crate) mod projection;
#[cfg(test)]
mod publication_tests;
mod resume;
mod revision;
mod usage_journal;
use usage_journal::persist_native_accounting;
pub(crate) use usage_journal::read_usage_ledger;
#[cfg(test)]
use usage_journal::{cleanup_accounting_temps, NativeJournal};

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
    #[error("conflicting duplicate native usage request: {request_id}")]
    AccountingConflict { request_id: String },
    #[error(transparent)]
    Shared(std::sync::Arc<StateError>),
}

impl StateError {
    pub(crate) fn accounting_conflict_request_id(&self) -> Option<&str> {
        match self {
            Self::AccountingConflict { request_id } => Some(request_id),
            Self::Shared(error) => error.accounting_conflict_request_id(),
            _ => None,
        }
    }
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
    crate::core::durable::sync(&file)?;
    std::fs::rename(&tmp, path)?;
    crate::core::durable::sync(&File::open(path.parent().unwrap())?)?;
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
    /// Wait for blocking writes whose calling tasks may already have been aborted.
    async fn drain_writers(&self) {}

    // --- state.json ---

    /// Lock-free snapshot of the full state tree.
    fn state_tree(&self) -> Map<String, Value>;

    /// Snapshot for current-state reads, without replaying journaled provenance.
    fn checkpoint_tree(&self) -> Map<String, Value> {
        self.state_tree()
    }

    /// Write `data` as `state.json` into the store's directory.
    fn write_state(&self, data: &Map<String, Value>) -> Result<(), StateError>;

    /// Replace one cursor frame without overwriting independent branches.
    fn cursor_enter(&self, path: &[String], frame: Value) -> Result<(), StateError>;

    /// Complete a frame and advance its enclosing sequence position.
    fn cursor_complete(&self, path: &[String]) -> Result<(), StateError>;

    /// Publish a primitive's produced bindings and progress in one durable snapshot.
    async fn publish_stage_outputs(
        &self,
        local: &dyn StateStore,
        produced_keys: &[String],
        cursor_path: &[String],
    ) -> Result<(), StateError>;

    /// Publish a branch's namespaced outputs and completion in one durable snapshot.
    /// Existing bindings are preserved, including unprefixed join aliases.
    async fn publish_branch_outputs(
        &self,
        local: &dyn StateStore,
        branch_path: &[String],
        namespace: &str,
    ) -> Result<(), StateError>;

    /// Cancellable publication, compatible with existing backend implementations.
    async fn publish_stage_outputs_cancellable(
        &self,
        local: &dyn StateStore,
        produced_keys: &[String],
        cursor_path: &[String],
        cancellation: Option<CancellationToken>,
    ) -> Result<(), StateError> {
        if cancellation
            .as_ref()
            .is_some_and(|token| token.is_cancelled())
        {
            return Err(StateError::Other("stage publication cancelled".into()));
        }
        self.publish_stage_outputs(local, produced_keys, cursor_path)
            .await
    }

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

    /// Publish a complete blob without replacing an existing winner.
    /// Returns true if created, false if the name already exists.
    fn publish_blob_if_absent(&self, name: &str, bytes: &[u8]) -> Result<bool, StateError>;

    /// Delete a blob. A missing blob is already deleted.
    fn delete_blob(&self, name: &str) -> Result<(), StateError>;

    // --- reads ---

    /// Lock-free snapshot read. Falsy values read as `""`.
    fn read_str(&self, field: &str) -> String;

    /// Present, non-null value — `None` when absent or null.
    fn read_field(&self, field: &str) -> Option<Value>;

    /// Value with fallback to its default.
    fn get_field(&self, field: &str) -> Option<Value>;

    // --- writes ---

    fn patch(&self, delete: &[String], fields: &Map<String, Value>);

    /// Merge fields under the state lock, reporting read and write failures.
    fn try_patch(
        &self,
        _delete: &[String],
        _fields: &Map<String, Value>,
    ) -> Result<(), StateError> {
        Err(StateError::Other(
            "fallible patch unsupported by this store".into(),
        ))
    }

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

    fn accumulate_token_usage(&self, usage: &HashMap<String, i64>);

    /// Reject unsupported explicit native execution before dispatch.
    fn validate_native_accounting(&self) -> Result<(), StateError> {
        Err(StateError::Other(
            "native accounting unsupported by this store".into(),
        ))
    }

    /// Recovery is harmless for legacy/custom stores with no native journal.
    fn recover_native_accounting(&self) -> Result<(), StateError> {
        Ok(())
    }

    /// Persist the originating dispatch line and return the projected usage under lock.
    fn native_accounting_event(
        &self,
        _record: &super::accounting::UsageRecord,
        _line: &[u8],
    ) -> Result<crate::usage::RunUsage, StateError> {
        Err(StateError::Other(
            "native accounting event persistence unsupported by this store".into(),
        ))
    }

    /// Append one pre-serialized stage row, serialized with native projections.
    fn append_stage_usage(&self, row: &str) -> Result<(), StateError> {
        use std::io::Write;
        writeln!(self.open(TOKEN_USAGE_JSONL, BlobMode::Append)?, "{row}")?;
        Ok(())
    }

    /// Create the `finished` marker and patch terminal fields.
    fn write_terminal_state(&self, exit_code: i32);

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
/// Accepts only `.` hierarchy separators between `[A-Za-z0-9_-]+`
/// components. Empty components, colons, and other characters are rejected.
/// Valid ids are safe as raw filesystem path components.
///
/// Public entry point used by both [`StateData::new`]/[`StateData::open`] and
/// [`super::gremlin::validate_gremlin_id`].
pub(crate) fn validate_gremlin_id_format(id: &str) -> Result<(), StateError> {
    if !id
        .split(gremlins_magic_bus::HIERARCHY_SEPARATOR)
        .all(|comp| {
            !comp.is_empty()
                && comp
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_')
        })
    {
        return Err(StateError::Other(format!("invalid gremlin id {id:?}")));
    }
    Ok(())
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

#[derive(Clone, Debug, Default)]
struct BlockingWriters(Arc<tokio::sync::RwLock<()>>);

type WriterLease = tokio::sync::oneshot::Sender<()>;

fn check_writer(lease: &WriterLease) -> Result<(), StateError> {
    if lease.is_closed() {
        return Err(StateError::Other("state write cancelled".into()));
    }
    Ok(())
}

impl BlockingWriters {
    async fn run<R: Send + 'static>(
        &self,
        write: impl FnOnce(&WriterLease) -> Result<R, StateError> + Send + 'static,
    ) -> Result<R, StateError> {
        // Register before spawning, including jobs still queued on the blocking pool.
        let permit = self.0.clone().read_owned().await;
        let (lease, owner) = tokio::sync::oneshot::channel();
        let result = tokio::task::spawn_blocking(move || {
            let _permit = permit;
            check_writer(&lease)?;
            write(&lease)
        })
        .await
        .map_err(|error| StateError::Other(error.to_string()))?;
        drop(owner);
        result
    }
}

#[derive(Debug)]
pub struct FileSystemStateStore {
    writers: BlockingWriters,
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
        // Only creation can attest that tracking covers the entire attempt.
        // Opening or resuming an older attempt must never add this seal.
        let mut initial = initial.clone();
        initial.insert("progress_history_complete".into(), Value::Bool(true));
        initial
            .entry("progress_history")
            .or_insert_with(|| Value::Array(Vec::new()));
        if ephemeral {
            let temp = tempfile::TempDir::new().map_err(StateError::Io)?;
            let state_dir = temp.path().to_path_buf();
            std::fs::create_dir_all(state_dir.join("artifacts"))?;
            write_state(&state_dir, &initial)?;
            Ok(FileSystemStateStore {
                writers: Default::default(),
                root: StateRoot::Temp(temp),
            })
        } else {
            let state_dir = attempt_dir_path(gremlin_id, 1);
            std::fs::create_dir_all(&state_dir)?;
            std::fs::create_dir_all(state_dir.join("artifacts"))?;
            write_state(&state_dir, &initial)?;
            Ok(FileSystemStateStore {
                writers: Default::default(),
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
            writers: Default::default(),
            root: StateRoot::Path(state_dir),
        })
    }

    /// Open a store from an explicit path (for callers that already have a
    /// state directory path, e.g. the CLI).
    pub fn from_path(state_dir: PathBuf) -> Self {
        FileSystemStateStore {
            writers: Default::default(),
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
    /// name with the trailing `-NNNN` attempt suffix removed).
    fn gremlin_id_from_dir(&self) -> Option<String> {
        let name = self.root.path().file_name()?.to_string_lossy().into_owned();
        strip_attempt_suffix(&name)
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
        let mut registry = match tokio::fs::read_to_string(&rp).await {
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
        };
        progress::merge_outputs(&self.checkpoint_tree(), &mut registry);
        registry
    }

    /// Acquire the flock on `registry_path`, read the current map, apply
    /// `f`, and atomically write the result back.
    async fn locked_write<R>(
        &self,
        apply: impl FnOnce(&mut HashMap<String, String>) -> Result<R, Box<dyn std::error::Error>>
            + Send
            + 'static,
    ) -> Result<R, Box<dyn std::error::Error>>
    where
        R: Send + 'static,
    {
        let rp = self.registry_path();
        let state_file = self.state_file();
        Ok(self
            .writers
            .run(move |lease| -> Result<R, StateError> {
                if let Some(parent) = rp.parent() {
                    std::fs::create_dir_all(parent)?;
                }
                // Match publication's lock order; no awaits while holding locks.
                let _lock = acquire_lock(&rp)?;
                let _state_lock = acquire_lock(&state_file)?;
                check_writer(lease)?;
                let mut data = match std::fs::read_to_string(&rp) {
                    Ok(content) => serde_json::from_str::<HashMap<String, String>>(&content)
                        .unwrap_or_else(|error| {
                            log::error!("failed to parse {}: {error}", rp.display());
                            HashMap::new()
                        }),
                    Err(error) => {
                        if error.kind() != std::io::ErrorKind::NotFound {
                            log::error!("failed to read {}: {error}", rp.display());
                        }
                        HashMap::new()
                    }
                };
                let mut state = read_state_json(Some(&state_file));
                progress::merge_outputs(&state, &mut data);
                // Non-Send errors must not escape the blocking worker.
                let result =
                    apply(&mut data).map_err(|error| StateError::Other(error.to_string()))?;
                let data_map: Map<String, Value> = data
                    .iter()
                    .map(|(key, value)| (key.clone(), Value::String(value.clone())))
                    .collect();
                check_writer(lease)?;
                durable_replace(&rp, &serde_json::to_vec(&data_map)?)?;
                if let Some(outputs) = state
                    .get_mut("published_outputs")
                    .and_then(Value::as_object_mut)
                {
                    for (key, value) in outputs.iter_mut() {
                        // Tombstones prevent readers of an older registry snapshot
                        // from resurrecting a deleted published key.
                        *value = data
                            .get(key)
                            .cloned()
                            .map(Value::String)
                            .unwrap_or(Value::Null);
                    }
                    durable_replace(&state_file, &serde_json::to_vec(&state)?)?;
                }
                Ok(result)
            })
            .await?)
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
        let key = key.to_owned();
        let path = path.to_owned();
        self.locked_write(move |data| {
            if let Some(existing) = data.get(&key) {
                if existing == &path {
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
        let mut registry = match tokio::fs::read_to_string(self.registry_path()).await {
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
        }?;
        progress::merge_outputs(&self.checkpoint_tree(), &mut registry);
        Ok(registry)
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
            writers: self.writers.clone(),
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
        let child_ad = child_ad.to_path_buf();
        child
            .locked_write(move |data| {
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
        // Registry file paths are canonicalized by path_for_uri. Resolve the
        // parent directory the same way so symlink aliases (e.g. /var on macOS)
        // cannot leave a child bound to artifacts in its parent attempt.
        let parent_ad = tokio::fs::canonicalize(self.artifact_dir()).await?;
        let parent_ad_str = parent_ad.to_string_lossy().to_string();

        // Copy preserved files before writing registry bindings.
        // Track which file-artifact keys were successfully copied so the
        // registry-write loop below only inserts child paths for actual
        // copies — keys whose source files were missing are omitted so
        // that `skip_if_exists` will re-run the producing stage.
        let mut copied: HashSet<String> = HashSet::new();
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
                    copied.insert(key.clone());
                }
            }
        }

        let keys = keys.to_vec();
        let child_ad = child_ad.to_path_buf();
        child
            .locked_write(move |data| {
                for key in &keys {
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
    async fn drain_writers(&self) {
        drop(self.writers.0.write().await);
    }

    async fn publish_branch_outputs(
        &self,
        local: &dyn StateStore,
        branch_path: &[String],
        namespace: &str,
    ) -> Result<(), StateError> {
        progress::publish_branch(self, local, branch_path, namespace).await
    }

    fn cursor_enter(&self, path: &[String], frame: Value) -> Result<(), StateError> {
        progress::enter(self, path, frame)
    }

    fn cursor_complete(&self, path: &[String]) -> Result<(), StateError> {
        progress::complete(self, path)
    }

    async fn publish_stage_outputs(
        &self,
        local: &dyn StateStore,
        produced_keys: &[String],
        cursor_path: &[String],
    ) -> Result<(), StateError> {
        self.publish_stage_outputs_cancellable(local, produced_keys, cursor_path, None)
            .await
    }

    async fn publish_stage_outputs_cancellable(
        &self,
        local: &dyn StateStore,
        produced_keys: &[String],
        cursor_path: &[String],
        cancellation: Option<CancellationToken>,
    ) -> Result<(), StateError> {
        progress::publish(self, local, produced_keys, cursor_path, cancellation).await
    }

    fn checkpoint_tree(&self) -> Map<String, Value> {
        read_state_json(Some(&self.state_file()))
    }

    fn state_tree(&self) -> Map<String, Value> {
        let path = self.state_file();
        let mut state = read_state_json(Some(&path));
        // Never expose an incomplete provenance array as complete to rewind.
        if history::materialize(&path, &mut state).is_err() {
            state.remove("progress_history_complete");
            state.remove("progress_history");
        }
        state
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
        validate_blob_name(name)?;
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
        if validate_blob_name(name).is_err() {
            return false;
        }
        self.root.path().join(name).exists()
    }

    fn publish_blob_if_absent(&self, name: &str, bytes: &[u8]) -> Result<bool, StateError> {
        use std::io::Write;
        validate_blob_name(name)?;
        let path = self.root.path().join(name);
        let parent = path
            .parent()
            .ok_or_else(|| StateError::Other("blob has no parent".into()))?;
        std::fs::create_dir_all(parent)?;
        let (mut file, _cleanup, tmp) = loop {
            let tmp = parent.join(format!(".blob_{}.tmp", rand_hex(16)));
            match std::fs::OpenOptions::new()
                .write(true)
                .create_new(true)
                .open(&tmp)
            {
                Ok(file) => break (file, RemoveOnDrop(tmp.clone()), tmp),
                Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => continue,
                Err(error) => return Err(error.into()),
            }
        };
        file.write_all(bytes)?;
        file.sync_all()?;
        drop(file);
        match std::fs::hard_link(&tmp, &path) {
            Ok(()) => Ok(true),
            Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => Ok(false),
            Err(error) => Err(error.into()),
        }
    }

    fn delete_blob(&self, name: &str) -> Result<(), StateError> {
        validate_blob_name(name)?;
        match std::fs::remove_file(self.root.path().join(name)) {
            Ok(()) => Ok(()),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(()),
            Err(error) => Err(error.into()),
        }
    }

    fn get_field(&self, name: &str) -> Option<Value> {
        let default = default_for(name)?;
        let mut data = read_state_json(Some(&self.state_file()));
        projection::project(&mut data);
        Some(data.get(name).cloned().unwrap_or(default))
    }

    fn read_field(&self, field: &str) -> Option<Value> {
        let sf = self.state_file();
        if !sf.exists() {
            return None;
        }
        let mut data = read_state_json(Some(&sf));
        projection::project(&mut data);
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
        let mut data = read_state_json(Some(&sf));
        projection::project(&mut data);
        match data.get(field) {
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
        let _ = self.try_patch(delete, fields);
    }

    fn try_patch(&self, delete: &[String], fields: &Map<String, Value>) -> Result<(), StateError> {
        locked_update(&self.state_file(), |data| {
            for key in delete {
                data.remove(key);
            }
            data.extend(fields.clone());
        })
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

    fn validate_native_accounting(&self) -> Result<(), StateError> {
        Ok(())
    }

    fn append_stage_usage(&self, row: &str) -> Result<(), StateError> {
        use std::io::Write;
        let _lock = acquire_lock(&self.state_file())?;
        writeln!(self.open(TOKEN_USAGE_JSONL, BlobMode::Append)?, "{row}")?;
        Ok(())
    }

    fn recover_native_accounting(&self) -> Result<(), StateError> {
        persist_native_accounting(&self.state_file(), None, None).map(|_| ())
    }

    fn native_accounting_event(
        &self,
        record: &super::accounting::UsageRecord,
        line: &[u8],
    ) -> Result<crate::usage::RunUsage, StateError> {
        persist_native_accounting(&self.state_file(), Some(record), Some(line))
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
            let mut child_store = FileSystemStateStore {
                writers: self.writers.clone(),
                root: StateRoot::Temp(child_temp),
            };
            self.seed_fork_registry(&child_store, &child_ad, &parent_ad, false)
                .await?;
            let mut initial = Map::new();
            initial.insert("id".into(), Value::String(child_gremlin_id.to_string()));
            initial.insert("progress_history_complete".into(), Value::Bool(true));
            initial.insert("progress_history".into(), Value::Array(Vec::new()));
            child_store.write_state(&initial)?;
            child_store.writers = Default::default();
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
            let mut child_store = FileSystemStateStore {
                writers: self.writers.clone(),
                root: StateRoot::Path(child_dir),
            };
            self.seed_fork_registry(&child_store, &child_ad, &parent_ad, true)
                .await?;
            let mut initial = Map::new();
            initial.insert("id".into(), Value::String(child_gremlin_id.to_string()));
            initial.insert("progress_history_complete".into(), Value::Bool(true));
            initial.insert("progress_history".into(), Value::Array(Vec::new()));
            child_store.write_state(&initial)?;
            child_store.writers = Default::default();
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
            let gremlin_id = dir_base;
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
            writers: self.writers.clone(),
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
        // The destination does not exist yet. Canonicalize the staging
        // directory's parent to build the final canonical registry paths.
        let child_ad_final = tokio::fs::canonicalize(tmp_dir.parent().ok_or_else(|| {
            std::io::Error::new(std::io::ErrorKind::InvalidInput, "attempt has no parent")
        })?)
        .await?
        .join(child_dir.file_name().expect("attempt has a file name"))
        .join("artifacts");
        let tmp_ad_str = child_ad.to_string_lossy().to_string();
        let child_ad_final_str = child_ad_final.to_string_lossy().to_string();
        if tmp_ad_str != child_ad_final_str {
            child_store
                .locked_write(move |data| {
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
            writers: Default::default(),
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
                if !name.starts_with(&id) || name.as_bytes().get(id.len()) != Some(&b'-') {
                    continue;
                }
                // Only match `<id>-NNNN` (four-digit suffix), not arbitrary
                // `<id>-something` that could belong to a different gremlin.
                let suffix = &name.as_bytes()[id.len() + 1..];
                if suffix.len() != 4 || !suffix.iter().all(|b| b.is_ascii_digit()) {
                    // But still clean up tmp dirs from failed forks.
                    if !name[id.len() + 1..].starts_with('.') {
                        continue;
                    }
                }
                // Defence-in-depth: verify the recorded gremlin id in
                // state.json matches `id` so that a stale directory whose
                // id happens to share a prefix never gets removed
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
    async fn drain_writers(&self) {
        self.inner.drain_writers().await;
    }

    // --- state methods: delegate to inner ---

    delegate!(inner, fn cursor_enter(&self, path: &[String], frame: Value) -> Result<(), StateError>);
    delegate!(inner, fn cursor_complete(&self, path: &[String]) -> Result<(), StateError>);
    async fn publish_stage_outputs(
        &self,
        local: &dyn StateStore,
        produced_keys: &[String],
        cursor_path: &[String],
    ) -> Result<(), StateError> {
        self.inner
            .publish_stage_outputs(local, produced_keys, cursor_path)
            .await
    }
    async fn publish_branch_outputs(
        &self,
        local: &dyn StateStore,
        branch_path: &[String],
        namespace: &str,
    ) -> Result<(), StateError> {
        self.inner
            .publish_branch_outputs(local, branch_path, namespace)
            .await
    }
    async fn publish_stage_outputs_cancellable(
        &self,
        local: &dyn StateStore,
        produced_keys: &[String],
        cursor_path: &[String],
        cancellation: Option<CancellationToken>,
    ) -> Result<(), StateError> {
        self.inner
            .publish_stage_outputs_cancellable(local, produced_keys, cursor_path, cancellation)
            .await
    }
    delegate!(inner, fn checkpoint_tree(&self) -> Map<String, Value>);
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
    delegate!(inner, fn publish_blob_if_absent(&self, name: &str, bytes: &[u8]) -> Result<bool, StateError>);
    delegate!(inner, fn delete_blob(&self, name: &str) -> Result<(), StateError>);
    delegate!(inner, fn read_str(&self, field: &str) -> String);
    delegate!(inner, fn read_field(&self, field: &str) -> Option<Value>);
    delegate!(inner, fn get_field(&self, field: &str) -> Option<Value>);
    delegate!(inner, fn patch(&self, delete: &[String], fields: &Map<String, Value>));
    delegate!(inner, fn try_patch(&self, delete: &[String], fields: &Map<String, Value>) -> Result<(), StateError>);
    delegate!(inner, fn patch_map_entry(&self, key: &str, entry_id: &str, value: Option<Value>));
    delegate!(inner, fn accumulate_token_usage(&self, usage: &HashMap<String, i64>));
    delegate!(inner, fn validate_native_accounting(&self) -> Result<(), StateError>);
    delegate!(inner, fn append_stage_usage(&self, row: &str) -> Result<(), StateError>);
    delegate!(inner, fn recover_native_accounting(&self) -> Result<(), StateError>);
    delegate!(inner, fn native_accounting_event(&self, record: &super::accounting::UsageRecord, line: &[u8]) -> Result<crate::usage::RunUsage, StateError>);
    delegate!(inner, fn write_terminal_state(&self, exit_code: i32));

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

    pub fn get_field(&self, name: &str) -> Option<Value> {
        if projection::is_projected(name) {
            projection::field(self.store.checkpoint_tree(), name).or_else(|| default_for(name))
        } else {
            self.store.get_field(name)
        }
    }

    pub fn read_field(&self, field: &str) -> Option<Value> {
        if projection::is_projected(field) {
            projection::field(self.store.checkpoint_tree(), field)
        } else {
            self.store.read_field(field)
        }
    }

    pub fn read_str(&self, field: &str) -> String {
        if projection::is_projected(field) {
            projection::string(self.read_field(field))
        } else {
            self.store.read_str(field)
        }
    }
    pub fn stage_error(&self) -> Option<Map<String, Value>> {
        stage_error(self.store.as_ref())
    }

    pub fn stage_error_for_attempt(
        &self,
        attempt: &str,
    ) -> Result<Option<Map<String, Value>>, String> {
        stage_error_for_attempt(self.store.as_ref(), attempt)
    }

    // --- delegating writes ---

    delegate!(pub store, fn patch(&self, delete: &[String], fields: &Map<String, Value>));
    delegate!(pub store, fn try_patch(&self, delete: &[String], fields: &Map<String, Value>) -> Result<(), StateError>);
    pub fn record_stage_error(&self, class: &str, detail: &str) {
        record_stage_error(self.store.as_ref(), class, detail);
    }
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
    pub fn clear_stage_error(&self, attempt: &str) {
        clear_stage_error(self.store.as_ref(), attempt);
    }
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
        "pid" | "pid_recorded_at" | "exit_code" => Value::Null,
        _ => return None,
    })
}

pub fn field_names() -> [&'static str; 19] {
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
        "pid_recorded_at",
        "stage_inputs",
        "metadata",
        "group_name",
        "child_key",
        "exit_code",
    ]
}

/// The first attempt directory for `gremlin_id` under the state root.
pub(crate) fn attempt_dir_path(gremlin_id: &str, attempt: u32) -> PathBuf {
    config::state_root().join(format!("{gremlin_id}-{attempt:04}"))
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
    let prefix = format!("{gremlin_id}-");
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
        // directory name with any attempt suffix stripped.
        let id = read_state_json(Some(&state_json_path))
            .get("id")
            .and_then(|v| v.as_str())
            .filter(|s| !s.is_empty())
            .map(str::to_string)
            .or_else(|| strip_attempt_suffix(&name))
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
    let id = base;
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

fn validate_blob_name(name: &str) -> Result<(), StateError> {
    if name.contains("..")
        || name.starts_with('/')
        || name.contains('\0')
        || Path::new(name).components().any(|component| {
            matches!(
                component,
                std::path::Component::Prefix(_) | std::path::Component::RootDir
            )
        })
    {
        return Err(StateError::Other(format!(
            "invalid blob name {name:?}: traversal or absolute path rejected"
        )));
    }
    Ok(())
}

pub(crate) fn record_stage_error(store: &dyn StateStore, class: &str, detail: &str) {
    if class.is_empty() || !store.exists("state.json") {
        return;
    }
    let attempt = attempt_of(&store.checkpoint_tree());
    if attempt.is_empty() {
        return;
    }
    let payload = serde_json::json!({"class": class, "detail": detail, "ts": now_iso()});
    let _ = store.publish_blob_if_absent(
        &format!("bail_{attempt}.json"),
        payload.to_string().as_bytes(),
    );
}

pub(crate) fn stage_error(store: &dyn StateStore) -> Option<Map<String, Value>> {
    if !store.exists("state.json") {
        return None;
    }
    let attempt = attempt_of(&store.checkpoint_tree());
    if attempt.is_empty() {
        return None;
    }
    stage_error_for_attempt(store, &attempt).ok().flatten()
}

pub(crate) fn stage_error_for_attempt(
    store: &dyn StateStore,
    attempt: &str,
) -> Result<Option<Map<String, Value>>, String> {
    let blob = match store.open(&format!("bail_{attempt}.json"), BlobMode::Read) {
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

pub(crate) fn clear_stage_error(store: &dyn StateStore, attempt: &str) {
    let _ = store.delete_blob(&format!("bail_{attempt}.json"));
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

    fn seeded_attempt(sandbox: &crate::test_support::Sandbox) -> (PathBuf, StateData) {
        let path = seed(sandbox, "gr-test");
        let data = StateData::open("gr-test").unwrap();
        let mut fields = Map::new();
        fields.insert("attempt".into(), Value::String("a1".into()));
        data.patch(&[], &fields);
        (path, data)
    }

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
            format!(
                r#"{{"id": "{gremlin_id}", "cursor": {{"name": "implement", "type": "agent", "done": false}}}}"#
            ),
        )
        .unwrap();
        sf
    }

    // -----------------------------------------------------------------------
    // Gremlin id validation
    // -----------------------------------------------------------------------

    #[test]
    fn gremlin_id_components_accept_only_dot_hierarchies() {
        for id in ["parent.group.child", "a-b_c9", "P.C", "a.b.c"] {
            assert!(validate_gremlin_id_format(id).is_ok(), "{id:?}");
        }
        for id in [
            "", ".", "..", ".a", "a.", "a..b", ":a", "a:", "a::b", "a.:b", "a:.b", "a/b", "a\\b",
            "a=b", "a b", "é", "a\nb", "P:C", "a:b:c", "a.b:c",
        ] {
            assert!(validate_gremlin_id_format(id).is_err(), "{id:?}");
        }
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
            fields.insert(
                "cursor".into(),
                serde_json::json!({"name": "review", "type": "agent", "done": false}),
            );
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
            let (sf, d) = seeded_attempt(sandbox);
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
            let (sf, d) = seeded_attempt(sandbox);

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
                .filter(|n| n.starts_with(".blob_"))
                .collect();
            assert!(leftovers.is_empty(), "leftover temp files: {leftovers:?}");
        });
    }

    #[test]
    fn blob_publication_validation_collision_and_failure_cleanup() {
        let dir = tempfile::tempdir().unwrap();
        let store = FileSystemStateStore::from_path(dir.path().to_path_buf());
        for name in ["../escape", "/absolute", "bad\0name", "nested/../escape"] {
            assert!(store.open(name, BlobMode::Read).is_err());
            assert!(store.publish_blob_if_absent(name, b"bad").is_err());
            assert!(store.delete_blob(name).is_err());
        }
        assert!(store
            .publish_blob_if_absent("nested/data", b"complete")
            .unwrap());
        assert!(!store
            .publish_blob_if_absent("nested/data", b"loser")
            .unwrap());
        assert_eq!(
            std::fs::read(dir.path().join("nested/data")).unwrap(),
            b"complete"
        );
        // A non-directory parent fails before creating a temporary file.
        assert!(store
            .publish_blob_if_absent("nested/data/child", b"bad")
            .is_err());
        // A name with a trailing slash fails at publication, after writing the temp.
        assert!(store
            .publish_blob_if_absent("nested/missing/", b"bad")
            .is_err());
        for parent in [dir.path().to_path_buf(), dir.path().join("nested")] {
            assert!(std::fs::read_dir(parent).unwrap().all(|entry| {
                !entry
                    .unwrap()
                    .file_name()
                    .to_string_lossy()
                    .starts_with(".blob_")
            }));
        }
        store.delete_blob("nested/data").unwrap();
        store.delete_blob("nested/data").unwrap();
        assert!(store.delete_blob("nested").is_err());
    }

    #[cfg(windows)]
    #[test]
    fn blob_operations_reject_windows_prefixes_and_roots() {
        let dir = tempfile::tempdir().unwrap();
        let store = FileSystemStateStore::from_path(dir.path().to_path_buf());
        for name in [
            r"C:\outside",
            r"C:outside",
            r"\outside",
            r"\\server\share\outside",
            r"\\?\C:\outside",
        ] {
            assert!(store.open(name, BlobMode::Read).is_err());
            assert!(store.publish_blob_if_absent(name, b"bad").is_err());
            assert!(store.delete_blob(name).is_err());
            assert!(!store.exists(name));
        }
        assert!(directory_entries(dir.path()).is_empty());
    }

    #[test]
    fn stage_error_selection_and_strict_read_contracts() {
        let dir = tempfile::tempdir().unwrap();
        let store = FileSystemStateStore::from_path(dir.path().to_path_buf());
        let select = |attempt: &str| {
            store
                .write_state(&Map::from_iter([("attempt".into(), Value::from(attempt))]))
                .unwrap();
        };
        select("A");
        record_stage_error(&store, "other", "A detail");
        select("B");
        assert!(stage_error(&store).is_none());
        record_stage_error(&store, "other", "B detail");
        assert_eq!(stage_error(&store).unwrap()["detail"], "B detail");
        assert_eq!(
            stage_error_for_attempt(&store, "A").unwrap().unwrap()["detail"],
            "A detail"
        );
        clear_stage_error(&store, "A");
        clear_stage_error(&store, "A");
        assert!(stage_error_for_attempt(&store, "A").unwrap().is_none());
        assert!(stage_error(&store).is_some());
        for corrupt in ["not json", "[]", "null", "42"] {
            std::fs::write(dir.path().join("bail_B.json"), corrupt).unwrap();
            assert!(stage_error_for_attempt(&store, "B").is_err());
            assert!(stage_error(&store).is_none());
        }
        store.delete_blob("bail_B.json").unwrap();
        std::fs::create_dir(dir.path().join("bail_B.json")).unwrap();
        assert!(stage_error_for_attempt(&store, "B").is_err());
        assert!(stage_error_for_attempt(&store, "../invalid").is_err());
        store
            .publish_blob_if_absent("bail_old.json", br#"{"detail":"historical"}"#)
            .unwrap();
        store.delete_blob("state.json").unwrap();
        assert_eq!(
            stage_error_for_attempt(&store, "old").unwrap().unwrap()["detail"],
            "historical"
        );
        let entries_before = directory_entries(dir.path());
        record_stage_error(&store, "other", "no state");
        assert_eq!(directory_entries(dir.path()), entries_before);
        assert!(stage_error(&store).is_none());
        assert!(stage_error_for_attempt(&store, "B").is_err());
        assert!(stage_error_for_attempt(&store, "missing")
            .unwrap()
            .is_none());
    }

    #[test]
    fn stage_error_keeps_non_string_values() {
        with_sandbox(None, |sandbox| {
            let (sf, d) = seeded_attempt(sandbox);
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
                r#"{"id": "existing", "cursor": {"name": "done", "type": "done", "done": true}}"#,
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
            let (sf, d) = seeded_attempt(sandbox);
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

    fn directory_entries(parent: &Path) -> Vec<PathBuf> {
        let mut paths: Vec<_> = std::fs::read_dir(parent)
            .unwrap()
            .map(|entry| entry.unwrap().path())
            .collect();
        paths.sort();
        paths
    }

    async fn write_file(store: &FileSystemStateStore, name: &str, content: &str) -> String {
        let uri = Uri::parse(&format!("artifact://{name}")).unwrap();
        store.write_into_registry(&uri, content).await.unwrap()
    }

    #[tokio::test]
    async fn routine_reads_skip_history_replay() {
        let (tmp, _) = setup_registry();
        let store = FileSystemStateStore::from_path(tmp.path().to_owned());
        let entry = serde_json::json!({"cursor":{"name":"earlier"},"outputs":{}});
        let mut state = serde_json::json!({
            "cursor":{"name":"current"},
            "published_outputs":{"artifact://out":"binding"}
        })
        .as_object()
        .unwrap()
        .clone();
        history::append(&store.state_file(), &mut state, &entry).unwrap();
        store.write_state(&state).unwrap();

        let before = history::REPLAYS.get();
        assert_eq!(
            store.read_registry_json().await["artifact://out"],
            "binding"
        );
        assert_eq!(
            store.read_registry_strict().await.unwrap()["artifact://out"],
            "binding"
        );
        let data = StateData::from_store(None, Box::new(store));
        assert_eq!(data.get_field("stage"), Some("current".into()));
        assert_eq!(data.read_field("stage"), Some("current".into()));
        assert_eq!(data.read_str("model_stage_path"), "current");
        assert_eq!(history::REPLAYS.get(), before);
        assert_eq!(
            data.state_tree()["progress_history"],
            serde_json::json!([entry])
        );
        assert_eq!(history::REPLAYS.get(), before + 1);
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
    async fn locked_write_replaces_published_key() {
        let store = FileSystemStateStore::create("overlay.replace", &Map::new(), true).unwrap();
        store
            .write_state(
                &serde_json::json!({
                    "published_outputs": {"artifact://a": "old", "artifact://b": "keep"}
                })
                .as_object()
                .unwrap()
                .clone(),
            )
            .unwrap();
        store
            .locked_write(|data| {
                assert_eq!(data.get("artifact://a").map(String::as_str), Some("old"));
                data.insert("artifact://a".into(), "new".into());
                Ok(())
            })
            .await
            .unwrap();
        let reopened = FileSystemStateStore::from_path(store.root_dir().to_path_buf());
        assert_eq!(reopened.data_uri("artifact://a").await.unwrap(), "new");
        assert_eq!(reopened.data_uri("artifact://b").await.unwrap(), "keep");
        assert_eq!(
            reopened.state_tree()["published_outputs"]["artifact://a"],
            "new"
        );
    }

    #[tokio::test]
    async fn locked_write_deletes_published_key() {
        let store = FileSystemStateStore::create("overlay.delete", &Map::new(), true).unwrap();
        store
            .write_state(
                &serde_json::json!({
                    "published_outputs": {"artifact://a": "old", "artifact://b": "keep"}
                })
                .as_object()
                .unwrap()
                .clone(),
            )
            .unwrap();
        store
            .locked_write(|data| {
                assert_eq!(data.remove("artifact://a").as_deref(), Some("old"));
                Ok(())
            })
            .await
            .unwrap();
        let reopened = FileSystemStateStore::from_path(store.root_dir().to_path_buf());
        assert!(reopened.data_uri("artifact://a").await.is_err());
        assert_eq!(reopened.data_uri("artifact://b").await.unwrap(), "keep");
        assert!(reopened.state_tree()["published_outputs"]["artifact://a"].is_null());
        // A reader that obtained the registry before deletion must also see
        // the deletion when it subsequently merges the new state snapshot.
        let mut stale = HashMap::from([("artifact://a".into(), "old".into())]);
        progress::merge_outputs(&reopened.state_tree(), &mut stale);
        assert!(!stale.contains_key("artifact://a"));
        reopened
            .locked_write(|data| {
                assert!(!data.contains_key("artifact://a"));
                Ok(())
            })
            .await
            .unwrap();
        assert!(reopened.data_uri("artifact://a").await.is_err());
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
    async fn test_join_registry_cases() {
        let cases = [
            ("identity", "k1", "v", None),
            ("with_prefix", "child", "v", Some("parent")),
            ("with_file_copy", "note.txt", "hello", None),
        ];
        for (name, key, value, prefix) in cases {
            let (_tmp, artifact_dir) = setup_registry();
            let (_other_tmp, other_dir) = setup_registry();
            let other = FileSystemStateStore::from_path(other_dir.parent().unwrap().to_path_buf());
            let src_file = write_file(&other, key, value).await;
            assert!(Path::new(&src_file).exists(), "{name}: source file");
            let store =
                FileSystemStateStore::from_path(artifact_dir.parent().unwrap().to_path_buf());
            let count = store.join(&other, Collision::Error, prefix).await.unwrap();
            if let Some(prefix) = prefix {
                assert!(count >= 1, "{name}: count");
                assert!(
                    store
                        .is_registered(&format!("artifact://{prefix}/{key}"))
                        .await,
                    "{name}: prefixed key"
                );
            } else {
                assert_eq!(count, 1, "{name}: count");
            }
            let uri = format!("artifact://{key}");
            assert!(store.is_registered(&uri).await, "{name}: original key");
            assert_eq!(
                store.content(&uri, None).await.unwrap(),
                value,
                "{name}: content"
            );
            let p = PathBuf::from(store.data_uri(&uri).await.unwrap());
            assert!(p.exists(), "{name}: destination file");
            assert_eq!(
                std::fs::read_to_string(&p).unwrap(),
                value,
                "{name}: copied content"
            );
        }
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
    async fn test_join_collision_cases() {
        let cases = [("error", Collision::Error), ("ignore", Collision::Ignore)];
        for (name, collision) in cases {
            let (_tmp, artifact_dir) = setup_registry();
            let (_other_tmp, other_dir) = setup_registry();
            let other = FileSystemStateStore::from_path(other_dir.parent().unwrap().to_path_buf());
            write_file(&other, "dup", "from-other").await;
            let store =
                FileSystemStateStore::from_path(artifact_dir.parent().unwrap().to_path_buf());
            write_file(&store, "dup", "existing").await;
            let result = store.join(&other, collision, None).await;
            match collision {
                Collision::Error => assert!(
                    result
                        .unwrap_err()
                        .to_string()
                        .contains("duplicate artifact"),
                    "{name}: duplicate error"
                ),
                Collision::Ignore => {
                    assert_eq!(result.unwrap(), 0, "{name}: duplicate skipped");
                    assert_eq!(
                        store.content("artifact://dup", None).await.unwrap(),
                        "existing",
                        "{name}: existing content"
                    );
                }
            }
        }
    }

    // --- checkout tests ---

    #[tokio::test]
    async fn test_filesystem_checkout_cases() {
        let cases = [
            (
                "subset",
                vec![("a", "content-a"), ("b", "content-b"), ("c", "content-c")],
                vec!["a", "c"],
            ),
            ("empty_keys", vec![("a", "content-a")], vec![]),
            (
                "isolated_directory",
                vec![("secret", "classified")],
                vec!["secret"],
            ),
        ];
        for (name, files, selected) in cases {
            let (_tmp, artifact_dir) = setup_registry();
            let store =
                FileSystemStateStore::from_path(artifact_dir.parent().unwrap().to_path_buf());
            for (key, value) in &files {
                write_file(&store, key, value).await;
            }
            let keys: Vec<_> = selected
                .iter()
                .map(|key| format!("artifact://{key}"))
                .collect();
            let Checkout {
                store: localized,
                artifact_dir,
            } = store.checkout_registry(&keys).await.unwrap();
            for (key, value) in files {
                let uri = format!("artifact://{key}");
                assert_eq!(
                    localized.is_registered(&uri).await,
                    selected.contains(&key),
                    "{name}: registration {key}"
                );
                if selected.contains(&key) {
                    assert_eq!(
                        localized.content(&uri, None).await.unwrap(),
                        value,
                        "{name}: content {key}"
                    );
                }
            }
            if selected.is_empty() {
                assert!(localized.keys().await.is_empty(), "{name}: empty checkout");
            }
            assert_ne!(
                artifact_dir,
                store.artifact_dir(),
                "{name}: different directory"
            );
            assert!(
                !artifact_dir.starts_with(store.artifact_dir()),
                "{name}: isolated directory"
            );
        }
    }

    // --- artifact_dir tests ---

    #[test]
    fn fork_to_stage_success_cases() {
        let cases = [
            ("preserved_keys", "gr-fork", "build", "review"),
            ("non_hyphenated_id", "mygremlin", "first", "second"),
        ];
        for (name, id, initial_stage, target_stage) in cases {
            with_sandbox(None, |sandbox| {
                let rt = tokio::runtime::Runtime::new().unwrap();
                rt.block_on(async {
                    let mut initial = Map::new();
                    initial.insert("id".into(), Value::String(id.into()));
                    initial.insert(
                        "cursor".into(),
                        serde_json::json!({"name": initial_stage, "type": "agent", "done": false}),
                    );
                    initial.insert("status".into(), Value::String("stopped".into()));
                    let store = FileSystemStateStore::create(id, &initial, false).unwrap();

                    if name == "preserved_keys" {
                        store.patch_map_entry(
                            ACTIVE_INVOCATIONS,
                            "parent",
                            Some(serde_json::json!({"stage": "build", "stage_type": "agent"})),
                        );
                        let ordinary = store.fork("gr-child").await.unwrap();
                        assert!(
                            ordinary.read_field(ACTIVE_INVOCATIONS).is_none(),
                            "{name}: ordinary fork invocations"
                        );
                    }

                    let uri_a = Uri::new("artifact".into(), "a".into());
                    let uri_b = Uri::new("artifact".into(), "b".into());
                    store.write_into_registry(&uri_a, "A").await.unwrap();
                    store.write_into_registry(&uri_b, "B").await.unwrap();

                    let mut rewind = Map::new();
                    rewind.insert("id".into(), Value::String(id.into()));
                    rewind.insert(
                        "cursor".into(),
                        serde_json::json!({"name": target_stage, "type": "agent", "done": false}),
                    );
                    rewind.insert("status".into(), Value::Null);
                    if name == "preserved_keys" {
                        rewind.insert(
                            ACTIVE_INVOCATIONS.into(),
                            store.read_field(ACTIVE_INVOCATIONS).unwrap(),
                        );
                    }

                    let forked = store
                        .fork_to_stage(&["artifact://a".to_string()], &rewind)
                        .await
                        .unwrap();

                    let fs = forked
                        .as_any()
                        .unwrap()
                        .downcast_ref::<FileSystemStateStore>()
                        .unwrap();
                    let expected = format!("{id}-0002");
                    assert!(
                        fs.root_dir().to_string_lossy().ends_with(&expected),
                        "{name}: next attempt"
                    );
                    assert_eq!(fs.read_str("stage"), target_stage, "{name}: stage");
                    assert!(fs.read_field("status").is_none(), "{name}: status");
                    assert!(
                        fs.read_field("parallel_attempts").is_none(),
                        "{name}: parallel attempts"
                    );
                    assert!(
                        fs.read_field(ACTIVE_INVOCATIONS).is_none(),
                        "{name}: child invocations"
                    );
                    assert_eq!(
                        store.read_field(ACTIVE_INVOCATIONS).is_some(),
                        name == "preserved_keys",
                        "{name}: parent invocations"
                    );
                    assert_eq!(
                        fs.keys().await,
                        vec!["artifact://a".to_string()],
                        "{name}: keys"
                    );
                    assert_eq!(
                        fs.content("artifact://a", None).await.unwrap(),
                        "A",
                        "{name}: content"
                    );
                    assert!(
                        !fs.is_registered("artifact://b").await,
                        "{name}: excluded key"
                    );
                    let reopened = FileSystemStateStore::open(id).unwrap();
                    assert!(
                        reopened.root_dir().to_string_lossy().ends_with(&expected),
                        "{name}: latest attempt"
                    );

                    let _ = sandbox;
                });
            });
        }
    }

    #[test]
    fn fork_to_stage_replaces_definition_without_changing_parent() {
        with_sandbox(None, |_| {
            tokio::runtime::Runtime::new().unwrap().block_on(async {
                let mut initial = Map::new();
                initial.insert("id".into(), Value::String("gr-definition".into()));
                let store = FileSystemStateStore::create("gr-definition", &initial, false).unwrap();
                let initial = store.state_tree();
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
            // The staging name sorts after the parent's directory name.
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
                let initial = store.state_tree();
                let original = b"{\"name\":\"parent\"}";
                std::fs::write(store.root_dir().join("definition.json"), original).unwrap();
                let uri = Uri::new("artifact".into(), "kept".into());
                store.write_into_registry(&uri, "preserved").await.unwrap();
                let state_before = std::fs::read(store.state_file()).unwrap();
                let registry_before = std::fs::read(store.registry_path()).unwrap();
                let entries = || directory_entries(store.root_dir().parent().unwrap());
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
                let entries = || directory_entries(parent);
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
                let entries = || directory_entries(parent_dir.parent().unwrap());
                let before = entries();
                let mut rewind = initial.clone();
                rewind.insert("stage".into(), Value::String("review".into()));
                let keys = ["artifact://kept".to_string()];

                let cases = [
                    ("legacy", None),
                    ("replacement", Some(b"replacement".as_slice())),
                ];
                for (name, definition) in cases {
                    let result = if definition.is_none() {
                        store.fork_to_stage(&keys, &rewind).await
                    } else {
                        store
                            .fork_to_stage_with_definition(&keys, &rewind, definition)
                            .await
                    };
                    let error = result.unwrap_err();
                    let error = error.downcast_ref::<std::io::Error>().unwrap();
                    assert_eq!(error.kind(), std::io::ErrorKind::InvalidInput, "{name}");
                    assert!(error.to_string().contains("exhausted at 9999"), "{name}");
                    assert!(!attempt_dir_path(id, 10000).exists(), "{name}");
                    assert_eq!(entries(), before, "{name}");
                    assert_eq!(
                        std::fs::read(store.state_file()).unwrap(),
                        state_before,
                        "{name}"
                    );
                    assert_eq!(
                        std::fs::read(store.registry_path()).unwrap(),
                        registry_before,
                        "{name}"
                    );
                    assert_eq!(
                        std::fs::read(parent_dir.join("definition.json")).unwrap(),
                        b"original",
                        "{name}"
                    );
                    assert_eq!(
                        store.content("artifact://kept", None).await.unwrap(),
                        "preserved",
                        "{name}"
                    );
                    assert_eq!(
                        FileSystemStateStore::open(id).unwrap().root_dir(),
                        parent_dir,
                        "{name}"
                    );
                }
            });
        });
    }

    #[tokio::test]
    async fn test_stub_store_operations() {
        // Use a minimal struct that only implements StateStore to
        // verify the default checkout stub.
        #[derive(Default)]
        struct StubStore(
            std::sync::Mutex<Map<String, Value>>,
            std::sync::Mutex<HashMap<String, Vec<u8>>>,
        );
        impl Debug for StubStore {
            fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str("StubStore")
            }
        }
        #[async_trait::async_trait]
        impl StateStore for StubStore {
            fn cursor_enter(&self, _path: &[String], _frame: Value) -> Result<(), StateError> {
                unreachable!("checkout stub does not execute stages")
            }
            fn cursor_complete(&self, _path: &[String]) -> Result<(), StateError> {
                unreachable!("checkout stub does not execute stages")
            }
            async fn publish_stage_outputs(
                &self,
                _local: &dyn StateStore,
                _produced_keys: &[String],
                _cursor_path: &[String],
            ) -> Result<(), StateError> {
                unreachable!("checkout stub does not execute stages")
            }
            async fn publish_branch_outputs(
                &self,
                _local: &dyn StateStore,
                _branch_path: &[String],
                _namespace: &str,
            ) -> Result<(), StateError> {
                unreachable!("checkout stub does not execute stages")
            }
            fn state_tree(&self) -> Map<String, Value> {
                panic!("bail helpers must not replay progress history")
            }
            fn checkpoint_tree(&self) -> Map<String, Value> {
                serde_json::json!({"attempt": "current"})
                    .as_object()
                    .unwrap()
                    .clone()
            }
            fn write_state(&self, _data: &Map<String, Value>) -> Result<(), StateError> {
                unimplemented!()
            }
            fn open(&self, name: &str, mode: BlobMode) -> Result<Box<dyn StateBlob>, StateError> {
                assert!(matches!(mode, BlobMode::Read));
                let bytes = self.1.lock().unwrap().get(name).cloned().ok_or_else(|| {
                    StateError::Io(std::io::Error::from(std::io::ErrorKind::NotFound))
                })?;
                Ok(Box::new(std::io::Cursor::new(bytes)))
            }
            fn exists(&self, name: &str) -> bool {
                name == "state.json" || self.1.lock().unwrap().contains_key(name)
            }
            fn publish_blob_if_absent(&self, name: &str, bytes: &[u8]) -> Result<bool, StateError> {
                validate_blob_name(name)?;
                let mut blobs = self.1.lock().unwrap();
                if blobs.contains_key(name) {
                    return Ok(false);
                }
                blobs.insert(name.into(), bytes.to_vec());
                Ok(true)
            }
            fn delete_blob(&self, name: &str) -> Result<(), StateError> {
                validate_blob_name(name)?;
                self.1.lock().unwrap().remove(name);
                Ok(())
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
            fn accumulate_token_usage(&self, _usage: &HashMap<String, i64>) {
                unimplemented!()
            }
            fn write_terminal_state(&self, _exit_code: i32) {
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
        record_stage_error(&store, "other", "structured bail");
        assert_eq!(stage_error(&store).unwrap()["detail"], "structured bail");
        assert_eq!(
            stage_error_for_attempt(&store, "current").unwrap().unwrap()["detail"],
            "structured bail"
        );
        assert!(stage_error_for_attempt(&store, "historical")
            .unwrap()
            .is_none());
        store
            .publish_blob_if_absent("bail_historical.json", br#"{"detail":"old"}"#)
            .unwrap();
        assert_eq!(
            stage_error_for_attempt(&store, "historical")
                .unwrap()
                .unwrap()["detail"],
            "old"
        );
        clear_stage_error(&store, "historical");
        clear_stage_error(&store, "historical");
        assert!(stage_error_for_attempt(&store, "historical")
            .unwrap()
            .is_none());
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
        let unrelated = dir.path().join("notes.0123456789abcdef01234567.tmp");
        std::fs::write(&unrelated, "keep").unwrap();
        cleanup_accounting_temps(dir.path()).unwrap();
        assert!(unrelated.exists());
    }

    #[test]
    fn recovery_cleans_orphan_temps_and_establishes_checkpoint() {
        let dir = tempfile::tempdir().unwrap();
        let state = dir.path().join("state.json");
        std::fs::write(&state, b"{\"cmd\":\"keep\"}").unwrap();
        for prefix in ["state", "usage_checkpoint", "token_usage"] {
            std::fs::write(
                dir.path()
                    .join(format!("{prefix}.0123456789abcdef01234567.tmp")),
                b"interrupted",
            )
            .unwrap();
        }
        let unrelated = dir.path().join("state.manual.tmp");
        std::fs::write(&unrelated, b"keep").unwrap();
        persist_native_accounting(&state, None, None).unwrap();
        assert!(unrelated.exists());
        assert_eq!(std::fs::read_dir(dir.path()).unwrap().count(), 5);
        let checkpoint: NativeJournal = serde_json::from_slice(
            &std::fs::read(dir.path().join("usage_checkpoint.json")).unwrap(),
        )
        .unwrap();
        assert_eq!(checkpoint.log_offset, 0);
        assert!(checkpoint.records.is_empty());
    }

    #[test]
    fn failed_replace_removes_temporary_file() {
        let dir = tempfile::tempdir().unwrap();
        let target = dir.path().join("usage_checkpoint.json");
        std::fs::create_dir(&target).unwrap();
        assert!(durable_replace(&target, b"{}").is_err());
        assert_eq!(std::fs::read_dir(dir.path()).unwrap().count(), 1);
    }
}
