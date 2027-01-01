//! Storage contracts shared by executor state backends.

mod writers;
pub(crate) use writers::check_writer;
#[cfg(any(test, feature = "test-support"))]
#[cfg_attr(feature = "test-support", allow(unused_imports))]
pub(crate) use writers::live_test_lease;
pub use writers::storage_work_scope;
pub(crate) use writers::{BlockingWriters, WriterLease};

use std::collections::HashSet;
use std::fmt::Debug;
use std::ops::Range;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use serde_json::{Map, Value};

use crate::Label;
use crate::Uri;

/// The history stream appended only through checkpoint publication.
pub const HISTORY_STREAM: &str = "progress-history.jsonl";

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
    #[error(transparent)]
    Shared(std::sync::Arc<StateError>),
}

#[derive(Debug, thiserror::Error)]
#[error("artifact not bound: {key:?}")]
pub struct MissingArtifact {
    pub key: String,
}

#[derive(Debug, thiserror::Error)]
#[error("duplicate artifact: {key:?}")]
pub struct DuplicateArtifact {
    pub key: String,
}

/// An immutable read of the exact checkpoint bytes, without history replay.
#[derive(Debug, Clone)]
pub struct CheckpointSnapshot {
    version: CheckpointVersion,
}

impl CheckpointSnapshot {
    /// Build a coherent snapshot from bytes observed by a backend.
    /// The matching precondition is derived internally from the same immutable bytes.
    pub(crate) fn from_bytes(bytes: impl Into<Arc<[u8]>>) -> Self {
        Self {
            version: CheckpointVersion(bytes.into()),
        }
    }

    pub fn bytes(&self) -> &[u8] {
        &self.version.0
    }

    pub fn version(&self) -> &CheckpointVersion {
        &self.version
    }

    pub fn decode_object(&self) -> Result<Map<String, Value>, StateError> {
        Ok(serde_json::from_slice(self.bytes())?)
    }
}

/// Opaque exact-content precondition, not authority or a backing locator.
/// Equal bytes compare equal even after an intervening change and change back.
/// Backends compare the bytes they yield, not caller formatting.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CheckpointVersion(Arc<[u8]>);

impl CheckpointVersion {
    pub(crate) fn matches(&self, bytes: &[u8]) -> bool {
        self.0.as_ref() == bytes
    }
}

/// Executor-prepared complete bytes for one named companion blob.
#[derive(Debug, Clone)]
pub struct CheckpointReplacement {
    name: String,
    bytes: Arc<Vec<u8>>,
}

impl CheckpointReplacement {
    pub fn new(name: impl Into<String>, bytes: Vec<u8>) -> Self {
        Self {
            name: name.into(),
            bytes: Arc::new(bytes),
        }
    }

    pub(crate) fn name(&self) -> &str {
        &self.name
    }

    pub(crate) fn bytes(&self) -> &[u8] {
        &self.bytes
    }
}

pub(super) fn validate_replacements(
    replacements: &[CheckpointReplacement],
) -> Result<(), StateError> {
    let mut names = HashSet::new();
    for replacement in replacements {
        super::blob_names::validate_blob_write_name(replacement.name())?;
        if replacement
            .name()
            .split('/')
            .any(|segment| segment.is_empty() || segment == ".")
        {
            return Err(StateError::Other(
                "noncanonical replacement blob name".into(),
            ));
        }
        if !names.insert(replacement.name()) {
            return Err(StateError::Other("duplicate replacement blob name".into()));
        }
    }
    Ok(())
}

/// Prepared nonempty stream suffix published atomically with a checkpoint boundary.
/// Construction is executor-owned; backends consume the accessors without decoding
/// history entries. Appends always target [`HISTORY_STREAM`].
#[derive(Debug, Clone)]
pub struct CheckpointAppend {
    committed_bytes: u64,
    suffix: Vec<u8>,
}

impl CheckpointAppend {
    pub fn new(committed_bytes: u64, suffix: Vec<u8>) -> Self {
        assert!(
            !suffix.is_empty(),
            "checkpoint append suffix must be nonempty"
        );
        Self {
            committed_bytes,
            suffix,
        }
    }

    pub fn committed_bytes(&self) -> u64 {
        self.committed_bytes
    }
    /// Nonempty bytes to append after the committed prefix.
    pub fn suffix(&self) -> &[u8] {
        &self.suffix
    }

    pub fn checked_end(&self) -> Result<u64, StateError> {
        let length = u64::try_from(self.suffix.len())
            .map_err(|_| StateError::Other("checkpoint append length overflow".into()))?;
        self.committed_bytes
            .checked_add(length)
            .ok_or_else(|| StateError::Other("checkpoint append boundary overflow".into()))
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CheckpointWrite {
    Applied,
    Conflict,
}

/// The outcome of publishing a successor attempt.
#[derive(Debug)]
pub enum SuccessorWrite {
    Published(Box<dyn StateStore + Send + Sync>),
    /// The source checkpoint changed since the caller's read; nothing was published.
    Conflict,
}

// ---------------------------------------------------------------------------
// Stream readers and writers
// ---------------------------------------------------------------------------

/// An uncached range reader of a named stream's visible bytes.
pub struct StreamReader {
    store: Arc<dyn StateStore>,
    name: String,
}

impl StreamReader {
    pub async fn open(
        store: Arc<dyn StateStore>,
        name: impl Into<String>,
    ) -> Result<Self, StateError> {
        let name = name.into();
        store.read_stream(&name, 0..0).await?;
        Ok(Self { store, name })
    }

    pub async fn chunk(&self, range: Range<u64>) -> Result<StreamChunk, StateError> {
        self.store.read_stream(&self.name, range).await
    }
}

/// The size of a stream part, in bytes (1 MiB).
pub(crate) const STREAM_PART_SIZE: usize = 1024 * 1024;

/// A stream only grows and has one writer at a time. `write` may buffer, but
/// once a writer holds at least 1 MiB of unflushed bytes, `write` flushes them
/// before it returns, as `flush` would. Flushing early only makes bytes visible
/// sooner. `flush` returns once all bytes written so far are visible to readers. `close`
/// flushes, then gives up the stream. `sync` flushes and makes all prior bytes
/// durable across power failure.
/// Neither `flush` nor `close` promises
/// durability. Dropping keeps flushed bytes and gives up the stream when any
/// in-progress flush or sync ends. After a write, flush, or sync fails, every
/// later call on that writer fails.
#[async_trait::async_trait]
pub trait StreamWriter: Send {
    async fn write(&mut self, bytes: &[u8]) -> Result<(), StateError>;
    async fn flush(&mut self) -> Result<(), StateError>;
    async fn sync(&mut self) -> Result<(), StateError>;
    async fn close(self: Box<Self>) -> Result<(), StateError>;
}

/// A bounded byte range. Offsets are byte offsets, not character positions.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StreamChunk {
    pub bytes: Vec<u8>,
    /// Full visible stream length, independent of the requested range.
    pub len: u64,
}

// ---------------------------------------------------------------------------
// Artifact reads
// ---------------------------------------------------------------------------

/// Payload supplied for a key-addressed write.
#[derive(Debug, Clone)]
pub enum ArtifactSource {
    File(PathBuf),
    Bytes(Vec<u8>),
}

/// Read-only artifact access for interpolation and other lookup consumers.
#[async_trait::async_trait]
pub trait ArtifactRead: Send + Sync {
    /// Whether the key is published, independently of payload availability.
    /// Checkpoint lookup and decoding failures are returned to the caller.
    async fn contains(&self, key: &str) -> Result<bool, StateError>;
    async fn content(
        &self,
        uri: &str,
        json_path: Option<&str>,
    ) -> Result<String, Box<dyn std::error::Error>>;
}

// ---------------------------------------------------------------------------
// StateStore trait — the unified storage backend seam
// ---------------------------------------------------------------------------

/// Physical operations on a selected backing: a versioned object checkpoint,
/// a reserved stream, blobs and key-addressed artifact payloads. Reads stay on that exact
/// backing without reselection, journal replay or checkpoint field interpretation.
///
/// Generic mutations (`publish_blob_if_absent`, `delete_blob`, `append_stream`)
/// reject the reserved history stream and checkpoint
/// before any side effects, even when absent. Generic reads and the dedicated
/// operations for those entries remain available.
///
/// Together with `state::Namespace`, this is the storage seam. Every operation
/// must stay implementable by an
/// object store such as S3: keyed blobs, conditional whole-object replacement,
/// append streams and prefix listing. Callers must not assume paths, directories,
/// renames, links, locks or file modes behind it; a caller that needs more gets a
/// new operation here, never a workaround (see "Storage seam" in executor/AGENTS.md).
///
/// Checkpoint writes also store an opaque JSON object summary. After a write succeeds,
/// reading the summary returns that write's supplied summary. A `Conflict` changes
/// neither checkpoint nor summary. An error may leave the new summary visible beside
/// the old checkpoint; no rollback is promised. Summaries are not blobs and are never
/// interpreted by storage.
#[async_trait::async_trait]
pub trait StateStore: Send + Sync + Debug {
    /// Wait for registered backing jobs, including queued writes whose calling
    /// futures were dropped or tasks aborted. Every backend registers before
    /// spawning; clones and stream writers share the backing's jobs.
    /// A mutation registers with the backing's writers before it has any effect.
    /// Admission is the cancellation check after acquiring any required exclusion
    /// and before the first write. A mutation dropped before admission has no effect.
    /// An admitted mutation finishes, or returns its storage error, even if its
    /// caller's future is dropped, and this drain waits for it. Jobs release
    /// everything they hold before drain can complete. Dropping a read abandons it.
    /// Wrappers must forward to the same backing; this is not a permanent close.
    async fn drain_writers(&self);

    /// Read this key's labels in byte order.
    async fn labels(&self) -> Result<Vec<Label>, StateError>;

    /// Add labels, then remove labels, rejecting overlap and more than 15 labels
    /// before any effect. Labels are opaque and never visible through blob operations.
    /// Obeys the registration, admission and drain rule in [`StateStore::drain_writers`].
    async fn update_labels(&self, add: &[Label], remove: &[Label]) -> Result<(), StateError>;

    /// Open at the end, creating the stream if missing. Reopening is normal.
    /// Opening a stream with a live writer is an error.
    async fn append_stream(&self, name: &str) -> Result<Box<dyn StreamWriter>, StateError>;

    /// Read the bytes currently visible in a half-open range and the
    /// full visible stream length. Missing streams return an Io error of kind
    /// NotFound. Ranges past EOF and empty ranges return empty bytes.
    async fn read_stream(&self, name: &str, range: Range<u64>) -> Result<StreamChunk, StateError>;

    // --- versioned object checkpoint ---

    /// Read owned, unprojected checkpoint bytes and their version in one observation.
    /// Reads this exact backing without reselection, journal replay or field interpretation.
    /// Missing or unreadable checkpoints are errors.
    async fn read_checkpoint(&self) -> Result<CheckpointSnapshot, StateError>;

    /// Read the latest checkpoint's opaque summary without reading checkpoint bytes.
    /// A missing summary is an `Io` error of kind `NotFound`.
    async fn read_checkpoint_summary(&self) -> Result<Map<String, Value>, StateError>;

    /// Validate and atomically replace the object checkpoint.
    /// A stale version returns Conflict without writing; errors are not conflicts.
    /// Never creates a missing checkpoint or merges fields. A successful replacement
    /// is durable; an error after replacement may leave the complete new value visible.
    /// Callers must use the version from their read, not from proposed bytes.
    /// Obeys the registration, admission and drain rule in [`StateStore::drain_writers`].
    async fn replace_checkpoint(
        &self,
        expected: CheckpointVersion,
        replacement: Vec<u8>,
        summary: &Map<String, Value>,
    ) -> Result<CheckpointWrite, StateError>;

    /// Compare the version before touching the reserved stream.
    /// On a match, reject a short committed prefix, discard any uncommitted suffix,
    /// append durably, then durably replace the checkpoint.
    /// Conflict changes neither value. Errors may leave a suffix or a visible new
    /// checkpoint; they are never conflicts and do not promise rollback.
    /// Generic blob/stream reads expose raw bytes, including uncommitted suffixes;
    /// callers using checkpoint-bounded reads restrict visibility to their supplied boundary.
    /// Generic mutation of the history stream must be rejected.
    /// Obeys the registration, admission and drain rule in [`StateStore::drain_writers`].
    async fn replace_checkpoint_with_append(
        &self,
        expected: CheckpointVersion,
        replacement: Vec<u8>,
        summary: &Map<String, Value>,
        append: CheckpointAppend,
    ) -> Result<CheckpointWrite, StateError>;

    /// Create the checkpoint if this backing has none; `Conflict` if one exists.
    /// The bytes must encode a JSON object. Success is durable.
    /// Obeys the registration, admission and drain rule in [`StateStore::drain_writers`].
    async fn create_checkpoint(
        &self,
        bytes: Vec<u8>,
        summary: &Map<String, Value>,
    ) -> Result<CheckpointWrite, StateError>;

    /// Read a whole blob without mutating the store.
    /// A missing blob is an `Io` error of kind `NotFound`.
    async fn read_blob(&self, name: &str) -> Result<Vec<u8>, StateError>;

    /// List store-relative blob names starting with `prefix`, sorted lexicographically.
    /// Includes nested blobs but not unpublished entries, and returns an empty list
    /// when nothing matches. An empty prefix lists all blobs.
    async fn list_blobs(&self, prefix: &str) -> Result<Vec<String>, StateError>;

    /// Check presence of a named entry without opening or reading it.
    /// `Ok(false)` confirms absence; lookup and name-validation errors remain errors.
    async fn exists(&self, name: &str) -> Result<bool, StateError>;

    /// Validate the name and atomically publish a complete blob without replacing a winner.
    /// On a persistent backing, `Ok(true)` means the complete bytes are durably
    /// published under the name.
    /// `Ok(false)` means only that another entry occupied the destination at the
    /// atomic create-if-absent decision; it neither replaces that entry nor
    /// certifies its durability. Failures return `StateError`, not a collision or
    /// retry signal. A durability error after publication can leave it visible with
    /// durability uncertain; no rollback or absence is promised.
    /// No isolation from concurrent deletion or replacement is promised.
    /// Obeys the registration, admission and drain rule in [`StateStore::drain_writers`].
    async fn publish_blob_if_absent(&self, name: &str, bytes: Vec<u8>) -> Result<bool, StateError>;

    /// Validate the name and delete a blob; a missing blob is already deleted.
    /// On a persistent backing, success means durable removal or confirmed absence.
    /// Failures return `StateError`, not a retry signal. A durability error after
    /// removal can leave it visible
    /// with durability uncertain; no rollback or continued presence is promised.
    /// Concurrent writers are not isolated;
    /// success does not prevent later recreation.
    /// Obeys the registration, admission and drain rule in [`StateStore::drain_writers`].
    async fn delete_blob(&self, name: &str) -> Result<(), StateError>;

    // --- writes ---

    /// Conditionally publish complete companion blobs, then the complete checkpoint.
    /// Exclusive of other checkpoint writers, validate replacement/current object checkpoints
    /// and reject duplicate names or names forbidden to generic writes before cleanup or writes.
    /// Compare the current exact bytes with the version from the caller's read;
    /// never create a missing checkpoint, merge fields or interpret their meaning.
    /// A stale version returns `Conflict` without cleanup or publication. Missing,
    /// unreadable or malformed checkpoints and invalid requests are errors, not conflicts.
    /// On a match, replace companions durably in vector order, then durably replace
    /// the checkpoint. Omitted companions remain unchanged; empty vectors and empty
    /// companion bytes are valid. Names are ordinary store-relative blob names.
    /// On a persistent backing, success means each value is durable.
    /// This is ordered publication, not a multi-file atomic transaction: readers can
    /// observe intermediate values. Errors may leave any completed companions or a
    /// complete new checkpoint visible with uncertain durability; no rollback is
    /// promised, and errors must never be converted into conflicts or retried here.
    /// Every backend obeys the shared registration, admission
    /// and drain rule in [`StateStore::drain_writers`], checking cancellation once
    /// it has exclusion and before mutation.
    /// Once admitted, do not check cancellation between companion writes or between
    /// the final companion and checkpoint: finish the ordered publication or return
    /// its storage error even if the calling future is dropped.
    async fn replace_checkpoint_with_replacements(
        &self,
        expected: CheckpointVersion,
        replacement: Vec<u8>,
        summary: &Map<String, Value>,
        replacements: Vec<CheckpointReplacement>,
    ) -> Result<CheckpointWrite, StateError>;

    // --- artifact payloads ---

    /// Write a payload at the key's location, without publishing the key or reading
    /// the checkpoint. Both byte and file sources are fully durable before success,
    /// including the key's containing namespace, so callers may then commit a
    /// checkpoint publishing the key. Open or durability failures are errors.
    /// Success returns no payload reference.
    async fn write_artifact(
        &self,
        uri: &Uri,
        source: ArtifactSource,
    ) -> Result<(), Box<dyn std::error::Error>>;

    /// Parse the full URI key and read its payload without interpreting publication state.
    /// A missing payload is a `MissingArtifact`.
    async fn read_artifact(&self, key: &str) -> Result<Vec<u8>, Box<dyn std::error::Error>>;

    /// Parse the full URI key and copy its payload into a caller-owned local workspace.
    /// Publication state is not interpreted; a missing payload is a `MissingArtifact`.
    async fn copy_artifact_to(
        &self,
        key: &str,
        destination: &Path,
    ) -> Result<(), Box<dyn std::error::Error>>;

    /// Return supplied keys whose payloads are regular files, without reading
    /// the checkpoint or making any publication decision.
    async fn regular_artifacts(
        &self,
        keys: &[String],
    ) -> Result<HashSet<String>, Box<dyn std::error::Error>>;

    /// Copy this backing's artifact payloads to an independent child namespace.
    /// Validate the literal physical destination key and initial labels before
    /// effects. Persisted destinations are siblings in the source backing’s parent;
    /// private sources receive private copies. Only supplied labels are installed.
    /// The child has no checkpoint; callers own inherited publication keys.
    async fn stage_binding_namespace(
        &self,
        name: &str,
        labels: &[Label],
    ) -> Result<Box<dyn StateStore>, Box<dyn std::error::Error>>;

    /// Publish an independent successor, copying exactly the requested keys.
    /// Only the supplied destination labels are installed, before its checkpoint.
    /// A missing payload is an error. Each named blob is carried unchanged if present.
    /// Validate the literal destination key and all copy names before any effects.
    /// The source must be persisted; the destination is its sibling, independent of config.
    /// Return Conflict without publication if the source checkpoint no longer
    /// matches `expected` when the successor is ready. Checkpoint fields are opaque.
    #[allow(clippy::too_many_arguments)]
    async fn publish_successor(
        &self,
        destination_key: &str,
        expected: &CheckpointVersion,
        keys: &[String],
        checkpoint: &[u8],
        summary: &Map<String, Value>,
        copies: &[&str],
        labels: &[Label],
    ) -> Result<SuccessorWrite, Box<dyn std::error::Error>>;

    // --- locality ---

    /// Independent, nonblank, opaque human-readable label for this backing's state location.
    /// Rendering creates no entries and is not a presence query. Not a path for I/O;
    /// no global uniqueness, canonical spelling or persistence is promised.
    fn state_uri_display(&self) -> String;

    /// Independent, nonblank, opaque human-readable label for this backing's artifact location.
    /// The label differs from the state label and from labels for ordinary blobs at other locations.
    /// It is not derived from those labels.
    /// Rendering creates no entries and is not a presence query. Not a path for I/O;
    /// no global uniqueness, canonical spelling or persistence is promised.
    fn artifact_uri_display(&self) -> String;

    /// Independent, nonblank, opaque human-readable label for a named blob on this backing.
    /// Even before publication, distinct ordinary blob locations have distinguishable labels.
    /// A blob label differs from the state or artifact label when the locations differ.
    /// Publishing there does not change the label.
    /// Rendering creates no entries or presence probes. Not a path for I/O;
    /// no global uniqueness, canonical spelling or persistence is promised.
    fn blob_uri_display(&self, name: &str) -> String;
}
