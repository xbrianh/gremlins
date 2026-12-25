//! Storage contracts shared by executor state backends.

mod writers;
pub(in crate::executor::ownership::state) use writers::check_writer;
#[cfg(test)]
pub(in crate::executor::ownership::state) use writers::live_test_lease;
pub(in crate::executor) use writers::storage_work_scope;
pub use writers::{BlockingWriters, WriterLease};

use std::collections::HashMap;
use std::fmt::Debug;
use std::ops::Range;
use std::path::Path;
use std::sync::Arc;

use serde_json::{Map, Value};

use crate::artifacts::uri::Uri;

/// Shared execution cancellation used by transactional publication.
pub type CancellationToken = Arc<crate::clients::CancelToken>;

/// Physical completion entry shared by live and durable storage operations.
pub(in crate::executor::ownership::state) const FINISHED_MARKER: &str = "finished";
pub(in crate::executor::ownership::state) const RUN_LOG_BLOB: &str = "log";
/// The run's definition, written once when the run is created.
pub(in crate::executor) const DEFINITION_BLOB: &str = "definition.json";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum MarkerAddress {
    Finished,
    Closed,
}

/// An opaque address for a fixed marker entry on a supplied backing.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::executor) struct MarkerSlot(MarkerAddress);

impl MarkerSlot {
    pub(in crate::executor) const FINISHED: Self = Self(MarkerAddress::Finished);
    pub(in crate::executor) const CLOSED: Self = Self(MarkerAddress::Closed);

    pub(in crate::executor::ownership::state) fn blob_name(self) -> &'static str {
        match self.0 {
            MarkerAddress::Finished => FINISHED_MARKER,
            MarkerAddress::Closed => "closed",
        }
    }

    pub(in crate::executor) fn try_exists(
        self,
        store: &dyn StateStore,
    ) -> Result<bool, StateError> {
        store.try_exists(self.blob_name())
    }

    pub(in crate::executor) fn exists(self, store: &dyn StateStore) -> bool {
        store.exists(self.blob_name())
    }

    pub(in crate::executor) fn read(self, store: &dyn StateStore) -> Result<Vec<u8>, StateError> {
        store.read_blob(self.blob_name())
    }

    pub(in crate::executor) fn publish_if_absent(
        self,
        store: &dyn StateStore,
        bytes: &[u8],
    ) -> Result<bool, StateError> {
        store.publish_blob_if_absent(self.blob_name(), bytes)
    }

    pub(in crate::executor) fn delete(self, store: &dyn StateStore) -> Result<(), StateError> {
        store.delete_blob(self.blob_name())
    }

    pub(in crate::executor) async fn stage_binding_namespace(
        self,
        store: &dyn StateStore,
        name: &str,
        bindings: HashMap<String, String>,
    ) -> Result<Box<dyn StateStore>, Box<dyn std::error::Error>> {
        store
            .stage_binding_namespace(name, self.blob_name(), bindings)
            .await
    }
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
    #[error(transparent)]
    Shared(std::sync::Arc<StateError>),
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

/// An immutable read of the exact checkpoint bytes, without history replay.
#[derive(Debug, Clone)]
pub struct CheckpointSnapshot {
    version: CheckpointVersion,
}

impl CheckpointSnapshot {
    /// Build a coherent snapshot from bytes observed by a backend.
    /// The matching precondition is derived internally from the same immutable bytes.
    pub(in crate::executor::ownership::state) fn from_bytes(bytes: impl Into<Arc<[u8]>>) -> Self {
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

    pub(in crate::executor) fn decode_object(&self) -> Result<Map<String, Value>, StateError> {
        Ok(serde_json::from_slice(self.bytes())?)
    }
}

/// Opaque exact-content precondition, not authority or a backing locator.
/// Equal bytes compare equal even after an intervening change and change back.
/// Backends compare the bytes they yield, not caller formatting.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CheckpointVersion(Arc<[u8]>);

impl CheckpointVersion {
    pub fn matches(&self, bytes: &[u8]) -> bool {
        self.0.as_ref() == bytes
    }
}

/// Opaque copy-source identity, not append or replacement authority.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct NamespaceCopySlot(u8);

impl NamespaceCopySlot {
    pub(in crate::executor) const RUN_LOG: Self = Self(0);
    pub(in crate::executor) const USAGE_ROWS: Self = Self(1);
    pub(in crate::executor) const DEFINITION: Self = Self(2);

    pub(super) fn blob_name(self) -> &'static str {
        match self {
            Self::RUN_LOG => RUN_LOG_BLOB,
            Self::USAGE_ROWS => TOKEN_USAGE_JSONL,
            Self::DEFINITION => DEFINITION_BLOB,
            _ => unreachable!("closed namespace copy slot"),
        }
    }
}

/// Executor-only append selection; names and representation stay inside state.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::executor) struct AppendSlot(u8);

impl AppendSlot {
    pub(in crate::executor) const RUN_LOG: Self = Self(0);

    fn blob_name(self) -> &'static str {
        match self {
            Self::RUN_LOG => RUN_LOG_BLOB,
            _ => unreachable!("closed append slot"),
        }
    }

    pub(in crate::executor) async fn append(
        self,
        store: &dyn StateStore,
    ) -> Result<Box<dyn StreamWriter>, StateError> {
        store.append_stream(self.blob_name()).await
    }

    pub(in crate::executor) fn read(
        self,
        store: &dyn StateStore,
        range: Range<u64>,
    ) -> Result<StreamChunk, StateError> {
        store.read_stream(self.blob_name(), range)
    }

    pub(in crate::executor) fn reader(
        self,
        store: Arc<dyn StateStore>,
    ) -> Result<StreamReader, StateError> {
        StreamReader::new(store, self.blob_name())
    }

    pub(in crate::executor) fn display(self, store: &dyn StateStore) -> String {
        store.blob_uri_display(self.blob_name())
    }
}

/// Opaque identity for an executor-reserved append stream, not a path.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ReservedStream(u8);

impl ReservedStream {
    pub const JOURNAL: Self = Self(0);

    /// Read at most `[0, end)`; a committed prefix is stable under the append protocol.
    pub(in crate::executor) fn read_prefix(
        self,
        store: &dyn StateStore,
        end: u64,
    ) -> Result<Vec<u8>, StateError> {
        let name = super::history::journal_name(self)?;
        if end == 0 {
            return Ok(Vec::new());
        }
        Ok(store.read_stream(name, 0..end)?.bytes)
    }
}

/// Opaque identity for an executor-reserved replacement blob, not a path.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ReservedBlob(u8);

impl ReservedBlob {
    pub const USAGE_CHECKPOINT: Self = Self(0);
    pub const USAGE_ROWS: Self = Self(1);

    pub(in crate::executor) fn read(self, store: &dyn StateStore) -> Result<Vec<u8>, StateError> {
        store.read_blob(super::blob_names::replacement_blob_name(self)?)
    }
}

/// Test-only whole-object edits through ordinary blob operations, for damage and
/// loss scenarios. Callers see only the slot, never its name or representation.
#[cfg(test)]
impl ReservedBlob {
    pub(in crate::executor) fn overwrite(
        self,
        store: &dyn StateStore,
        bytes: &[u8],
    ) -> Result<(), StateError> {
        self.delete(store)?;
        let name = super::blob_names::replacement_blob_name(self)?;
        super::blob_names::damaging(|| store.publish_blob_if_absent(name, bytes)).map(drop)
    }

    pub(in crate::executor) fn delete(self, store: &dyn StateStore) -> Result<(), StateError> {
        let name = super::blob_names::replacement_blob_name(self)?;
        super::blob_names::damaging(|| store.delete_blob(name))
    }
}

#[cfg(test)]
impl AppendSlot {
    pub(in crate::executor) fn overwrite(
        self,
        store: &dyn StateStore,
        bytes: &[u8],
    ) -> Result<(), StateError> {
        self.delete(store)?;
        store
            .publish_blob_if_absent(self.blob_name(), bytes)
            .map(drop)
    }

    pub(in crate::executor) fn delete(self, store: &dyn StateStore) -> Result<(), StateError> {
        store.delete_blob(self.blob_name())
    }
}

/// Executor-prepared complete bytes for one reserved companion blob.
#[derive(Debug, Clone)]
pub struct CheckpointReplacement {
    blob: ReservedBlob,
    bytes: Arc<Vec<u8>>,
}

impl CheckpointReplacement {
    pub(in crate::executor) fn new(blob: ReservedBlob, bytes: Vec<u8>) -> Self {
        Self {
            blob,
            bytes: Arc::new(bytes),
        }
    }

    pub fn blob(&self) -> ReservedBlob {
        self.blob
    }

    pub fn bytes(&self) -> &[u8] {
        &self.bytes
    }
}

pub(super) fn validate_replacements(
    replacements: &[CheckpointReplacement],
) -> Result<(), StateError> {
    for (index, replacement) in replacements.iter().enumerate() {
        if replacement.blob() != ReservedBlob::USAGE_CHECKPOINT
            && replacement.blob() != ReservedBlob::USAGE_ROWS
        {
            return Err(StateError::Other(
                "unknown reserved replacement blob".into(),
            ));
        }
        if replacements[..index]
            .iter()
            .any(|prior| prior.blob() == replacement.blob())
        {
            return Err(StateError::Other(
                "duplicate reserved replacement blob".into(),
            ));
        }
    }
    Ok(())
}

/// Prepared nonempty stream suffix published atomically with a checkpoint boundary.
/// Construction is executor-owned; backends consume the accessors without decoding
/// history entries or deriving storage paths from the opaque slot identity.
#[derive(Debug, Clone)]
pub struct CheckpointAppend {
    stream: ReservedStream,
    committed_bytes: u64,
    suffix: Vec<u8>,
}

impl CheckpointAppend {
    pub(in crate::executor) fn new(
        stream: ReservedStream,
        committed_bytes: u64,
        suffix: Vec<u8>,
    ) -> Self {
        assert!(
            !suffix.is_empty(),
            "checkpoint append suffix must be nonempty"
        );
        Self {
            stream,
            committed_bytes,
            suffix,
        }
    }

    pub fn stream(&self) -> ReservedStream {
        self.stream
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

/// One ordered physical binding instruction for successor publication.
#[derive(Debug, Clone)]
pub enum BindingSelection {
    Base { key: String },
    Supplied { key: String, binding: String },
}

impl BindingSelection {
    pub(super) fn resolve<'a>(
        &'a self,
        base: &'a HashMap<String, String>,
    ) -> Option<(&'a str, &'a str)> {
        match self {
            Self::Base { key } => base
                .get(key)
                .map(|binding| (key.as_str(), binding.as_str())),
            Self::Supplied { key, binding } => Some((key, binding)),
        }
    }
}

// ---------------------------------------------------------------------------
// Stream readers and writers
// ---------------------------------------------------------------------------

/// An uncached, seekable reader of a named stream's visible bytes.
pub struct StreamReader {
    store: Arc<dyn StateStore>,
    name: String,
    position: u64,
}

impl StreamReader {
    pub fn new(store: Arc<dyn StateStore>, name: impl Into<String>) -> Result<Self, StateError> {
        let name = name.into();
        store.read_stream(&name, 0..0)?;
        Ok(Self {
            store,
            name,
            position: 0,
        })
    }

    fn chunk(&self, range: Range<u64>) -> std::io::Result<StreamChunk> {
        self.store
            .read_stream(&self.name, range)
            .map_err(|error| match error {
                StateError::Io(error) => error,
                error => std::io::Error::other(error),
            })
    }
}

impl std::io::Read for StreamReader {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        let end = self.position.saturating_add(buf.len() as u64);
        let chunk = self.chunk(self.position..end)?;
        let len = chunk.bytes.len();
        buf[..len].copy_from_slice(&chunk.bytes);
        self.position += len as u64;
        Ok(len)
    }
}

impl std::io::Seek for StreamReader {
    fn seek(&mut self, pos: std::io::SeekFrom) -> std::io::Result<u64> {
        use std::io::{Error, ErrorKind, SeekFrom};
        let position = match pos {
            SeekFrom::Start(position) => Some(position),
            SeekFrom::Current(offset) => self.position.checked_add_signed(offset),
            SeekFrom::End(offset) => self.chunk(0..0)?.len.checked_add_signed(offset),
        };
        self.position =
            position.ok_or_else(|| Error::new(ErrorKind::InvalidInput, "invalid stream seek"))?;
        Ok(self.position)
    }
}

/// The size of a stream part, in bytes (1 MiB).
pub const STREAM_PART_SIZE: usize = 1024 * 1024;

/// A stream only grows and has one writer at a time. `write` may buffer, but
/// once a writer holds at least a part of unflushed bytes, `write` flushes them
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

/// Name of the replaced JSONL companion that records per-stage token usage.
pub(in crate::executor::ownership::state) const TOKEN_USAGE_JSONL: &str = "token_usage.jsonl";

// ---------------------------------------------------------------------------
// Artifact reads
// ---------------------------------------------------------------------------

/// Owned physical base bindings followed by the unprojected checkpoint object.
pub type BindingInputs = (HashMap<String, String>, Map<String, Value>);

/// Physical payload access, usable only through its paired observation.
#[async_trait::async_trait]
pub(in crate::executor) trait PayloadAccess: Send + Sync {
    async fn read_payload(
        &self,
        key: &str,
        binding: &str,
    ) -> Result<Vec<u8>, Box<dyn std::error::Error>>;
    async fn copy_payload(
        &self,
        binding: &str,
        destination: &Path,
    ) -> Result<(), Box<dyn std::error::Error>>;
}

/// Physical file metadata access, separate from payload access.
#[async_trait::async_trait]
pub(in crate::executor) trait FileMetadataAccess: Send + Sync {
    async fn regular_files(
        &self,
        keys: &[String],
        selected: &HashMap<String, String>,
    ) -> Result<std::collections::HashSet<String>, Box<dyn std::error::Error>>;
}

/// Physical inputs and the exact backing that observed them, without write authority.
pub struct PayloadObservation<'a> {
    inputs: BindingInputs,
    access: &'a dyn PayloadAccess,
}

impl<'a> PayloadObservation<'a> {
    pub(in crate::executor::ownership::state) fn new(
        inputs: BindingInputs,
        access: &'a dyn PayloadAccess,
    ) -> Self {
        Self { inputs, access }
    }

    pub(in crate::executor) fn into_parts(self) -> (BindingInputs, &'a dyn PayloadAccess) {
        (self.inputs, self.access)
    }
}

/// Metadata inputs and their exact backing, without payload or write authority.
pub struct MetadataObservation<'a> {
    inputs: BindingInputs,
    access: &'a dyn FileMetadataAccess,
}

impl<'a> MetadataObservation<'a> {
    pub(in crate::executor::ownership::state) fn new(
        inputs: BindingInputs,
        access: &'a dyn FileMetadataAccess,
    ) -> Self {
        Self { inputs, access }
    }

    pub(in crate::executor) fn into_parts(self) -> (BindingInputs, &'a dyn FileMetadataAccess) {
        (self.inputs, self.access)
    }
}

/// Read-only artifact access for interpolation and other lookup consumers.
#[async_trait::async_trait]
pub trait ArtifactRead: Send + Sync {
    /// Resolve the effective binding for `key`, regardless of its string value
    /// or the availability of any referenced file.
    async fn data_uri(&self, key: &str) -> Result<String, MissingArtifact>;
    async fn content(
        &self,
        uri: &str,
        json_path: Option<&str>,
    ) -> Result<String, Box<dyn std::error::Error>>;
}

/// Shared text decoding for storage and executor-local artifact readers.
pub(in crate::executor) fn decode_artifact_content(
    bytes: Vec<u8>,
    uri: &str,
    json_path: Option<&str>,
) -> Result<String, Box<dyn std::error::Error>> {
    let text = String::from_utf8(bytes)
        .map_err(|error| std::io::Error::new(std::io::ErrorKind::InvalidData, error))?;
    log::debug!("content({:?}) read {} bytes", uri, text.len());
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

// ---------------------------------------------------------------------------
// StateStore trait — the unified storage backend seam
// ---------------------------------------------------------------------------

/// One observed attempt and its checkpoint; removal deletes it, dropping has no effect.
pub trait DeletionCandidate: Send {
    fn checkpoint(&self) -> &CheckpointSnapshot;
    fn remove(self: Box<Self>) -> Result<(), StateError>;
}

/// Physical operations on a selected backing: a versioned object checkpoint,
/// a reserved stream, blobs and base artifact bindings. Reads stay on that exact
/// backing without reselection, journal replay or checkpoint field interpretation.
///
/// Generic mutations (`publish_blob_if_absent`, `delete_blob`, `append_stream`)
/// reject the base registry, the reserved stream, the checkpoint and its companions
/// before any side effects, even when absent. Generic reads and the dedicated
/// operations for those entries remain available.
///
/// This is the whole storage seam. Every operation must stay implementable by an
/// object store such as S3: keyed blobs, conditional whole-object replacement,
/// append streams and prefix listing. Callers must not assume paths, directories,
/// renames, links, locks or file modes behind it; a caller that needs more gets a
/// new operation here, never a workaround (see "Storage seam" in executor/AGENTS.md).
#[async_trait::async_trait]
pub trait StateStore: Send + Sync + Debug {
    /// Wait for registered backing jobs, including queued writes whose calling
    /// futures were dropped or tasks aborted. Every backend registers before
    /// spawning; clones and stream writers share the backing's jobs.
    /// Dropping the calling future cancels a mutation not yet admitted, not an
    /// already admitted publication. Jobs release everything they hold before
    /// drain can complete.
    /// Wrappers must forward to the same backing; this is not a permanent close.
    async fn drain_writers(&self);

    /// Open at the end, creating the stream if missing. Reopening is normal.
    /// Opening a stream with a live writer is an error.
    async fn append_stream(&self, name: &str) -> Result<Box<dyn StreamWriter>, StateError>;

    /// Block to read the bytes currently visible in a half-open range and the
    /// full visible stream length. Missing streams return an Io error of kind
    /// NotFound. Ranges past EOF and empty ranges return empty bytes.
    fn read_stream(&self, name: &str, range: Range<u64>) -> Result<StreamChunk, StateError>;

    // --- versioned object checkpoint ---

    /// Read owned, unprojected checkpoint bytes and their version in one observation.
    /// Reads this exact backing without reselection, journal replay or field interpretation.
    /// Missing or unreadable checkpoints are errors.
    fn read_checkpoint(&self) -> Result<CheckpointSnapshot, StateError>;

    /// Validate and atomically replace the object checkpoint.
    /// A stale version returns Conflict without writing; errors are not conflicts.
    /// Never creates a missing checkpoint or merges fields. A successful replacement
    /// is durable; an error after replacement may leave the complete new value visible.
    /// Callers must use the version from their read, not from proposed bytes.
    fn replace_checkpoint(
        &self,
        expected: &CheckpointVersion,
        replacement: &[u8],
    ) -> Result<CheckpointWrite, StateError>;

    /// Compare the version before touching the reserved stream.
    /// On a match, reject a short committed prefix, discard any uncommitted suffix,
    /// append durably, then durably replace the checkpoint.
    /// Conflict changes neither value. Errors may leave a suffix or a visible new
    /// checkpoint; they are never conflicts and do not promise rollback.
    /// Generic blob/stream reads expose raw bytes, including uncommitted suffixes;
    /// callers using checkpoint-bounded reads restrict visibility to their supplied boundary.
    /// Generic mutation of reserved streams must be rejected. Backends map known
    /// [`ReservedStream`] constants by equality, not by inspecting opaque values.
    fn replace_checkpoint_with_append(
        &self,
        expected: &CheckpointVersion,
        replacement: &[u8],
        append: &CheckpointAppend,
    ) -> Result<CheckpointWrite, StateError>;

    /// Create the checkpoint if this backing has none; `Conflict` if one exists.
    /// The bytes must encode a JSON object. Success is durable.
    fn create_checkpoint(&self, bytes: &[u8]) -> Result<CheckpointWrite, StateError>;

    /// Block and read a whole blob without mutating the store.
    /// A missing blob is an `Io` error of kind `NotFound`.
    fn read_blob(&self, name: &str) -> Result<Vec<u8>, StateError>;

    /// List store-relative blob names starting with `prefix`, sorted lexicographically.
    /// Includes nested blobs, excludes publication temporary files, and returns an
    /// empty list when nothing matches. An empty prefix lists all blobs.
    fn list_blobs(&self, prefix: &str) -> Result<Vec<String>, StateError>;

    /// Check presence of a named entry without opening or reading it.
    /// `Ok(false)` confirms absence; lookup and name-validation errors remain errors.
    fn try_exists(&self, name: &str) -> Result<bool, StateError>;

    /// Lossy presence check: lookup errors are treated as absence.
    fn exists(&self, name: &str) -> bool {
        self.try_exists(name).unwrap_or(false)
    }

    /// Validate the name and atomically publish a complete blob without replacing a winner.
    /// On a persistent backing, `Ok(true)` means the complete bytes are durably
    /// published under the name.
    /// `Ok(false)` means only that another entry occupied the destination at the
    /// atomic create-if-absent decision; it neither replaces that entry nor
    /// certifies its durability. Failures return `StateError`, not a collision or
    /// retry signal. A durability error after publication can leave it visible with
    /// durability uncertain; no rollback or absence is promised.
    /// No isolation from concurrent deletion or replacement is promised.
    fn publish_blob_if_absent(&self, name: &str, bytes: &[u8]) -> Result<bool, StateError>;

    /// Validate the name and delete a blob; a missing blob is already deleted.
    /// On a persistent backing, success means durable removal or confirmed absence.
    /// Failures return `StateError`, not a retry signal. A durability error after
    /// removal can leave it visible
    /// with durability uncertain; no rollback or continued presence is promised.
    /// Concurrent writers are not isolated;
    /// success does not prevent later recreation.
    fn delete_blob(&self, name: &str) -> Result<(), StateError>;

    // --- writes ---

    /// Conditionally publish complete companion blobs, then the complete checkpoint.
    /// Exclusive of other checkpoint writers, validate replacement/current object checkpoints
    /// and reject duplicate or unknown blob identities before any cleanup or writes.
    /// Compare the current exact bytes with the version from the caller's read;
    /// never create a missing checkpoint, merge fields or interpret their meaning.
    /// A stale version returns `Conflict` without cleanup or publication. Missing,
    /// unreadable or malformed checkpoints and invalid requests are errors, not conflicts.
    /// On a match, replace companions durably in vector order, then durably replace
    /// the checkpoint. Omitted companions remain unchanged; empty vectors and empty
    /// companion bytes are valid. Known slots are mapped by equality, not opaque values.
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
        replacements: Vec<CheckpointReplacement>,
    ) -> Result<CheckpointWrite, StateError>;

    // --- artifact registry ---

    /// Replace the base registry if it still decodes to `expected`, where absence
    /// is empty; `Conflict` otherwise. The registry and checkpoint are separate
    /// objects: callers that change both write the registry first.
    async fn replace_registry(
        &self,
        expected: &HashMap<String, String>,
        registry: &HashMap<String, String>,
    ) -> Result<CheckpointWrite, StateError>;

    /// Durably copy each file source into fresh payload storage on this backing and
    /// return its binding; other sources pass through. One result per source, in
    /// order. A failed call leaves no copies; copies nothing binds are harmless.
    async fn stage_payloads(&self, sources: &[String]) -> Result<Vec<String>, StateError>;

    /// Observe physical base bindings followed by the raw checkpoint on this exact
    /// backing, without reselection, journal replay, recovery, field interpretation
    /// or payload probes. Read/decode failures independently contribute empty inputs.
    async fn lookup_inputs(&self) -> BindingInputs;

    /// Observe strict physical base bindings before the optional raw checkpoint on
    /// this exact backing. Genuine absence contributes empty inputs; malformed or
    /// inaccessible present inputs remain errors on every backing. No reselection,
    /// journal replay, recovery, field interpretation or payload probes.
    async fn checked_binding_inputs(&self) -> Result<BindingInputs, StateError>;

    /// Observe payload inputs paired with this same physical backing.
    /// Inputs are forgiving. Retain no locks while the owner
    /// selects bindings or accesses payloads.
    async fn observe_payload(&self) -> Result<PayloadObservation<'_>, StateError>;

    /// Observe strict-base metadata inputs paired with this same physical backing,
    /// even for an empty later request. Checkpoint failures are ignored; raw base
    /// I/O errors are preserved.
    async fn observe_file_metadata(
        &self,
    ) -> Result<MetadataObservation<'_>, Box<dyn std::error::Error>>;

    /// Place exact bytes under `uri`, returning the exact opaque binding without
    /// reading or editing the registry. Text callers own UTF-8 encoding. Placement
    /// precedes the registry edit; a later edit failure never undoes placement.
    async fn place_bytes(
        &self,
        uri: &Uri,
        bytes: &[u8],
    ) -> Result<String, Box<dyn std::error::Error>>;

    /// Place the bytes of a local file under `uri`, without registry access.
    /// The default reads the file, then delegates to `place_bytes`.
    async fn place_file(
        &self,
        uri: &Uri,
        source: &Path,
    ) -> Result<String, Box<dyn std::error::Error>> {
        let bytes = tokio::fs::read(source).await?;
        self.place_bytes(uri, &bytes).await
    }

    /// Place the payload of a binding captured from a backing of this store's kind
    /// under `uri`, without registry access or following its contents. The caller
    /// owns the single subsequent registration of the returned opaque binding.
    async fn place_captured_binding(
        &self,
        uri: &Uri,
        binding: &str,
    ) -> Result<String, Box<dyn std::error::Error>>;

    /// Create a child namespace whose registry holds `bindings`, with payloads
    /// stored on this backing copied into the child. Validate destination `name`
    /// as a literal physical key, then `remove_blob` as a writable blob name,
    /// before effects. Keys are nonempty ASCII alphanumerics, `_`, `-` and `.`,
    /// with no leading dot; adjacent and trailing dots are allowed, without
    /// hierarchy interpretation. The child has no checkpoint.
    async fn stage_binding_namespace(
        &self,
        name: &str,
        remove_blob: &str,
        bindings: HashMap<String, String>,
    ) -> Result<Box<dyn StateStore>, Box<dyn std::error::Error>>;

    /// Publish the complete, independent successor attempt of this backing.
    /// Returns `Conflict` without effect if this backing's checkpoint no longer
    /// matches `expected` when the successor is ready. Read the base registry once:
    /// absence is empty; malformed data and read failures are errors. Process
    /// selections in order; Base skips missing keys, Supplied uses only its
    /// opaque string. Each of `copies` is carried unchanged if present.
    async fn publish_successor(
        &self,
        expected: &CheckpointVersion,
        selections: &[BindingSelection],
        checkpoint: &[u8],
        copies: &[NamespaceCopySlot],
    ) -> Result<SuccessorWrite, Box<dyn std::error::Error>>;

    /// Observe removable physical namespaces retained by this backing.
    /// Each entry is independent; observing or dropping it never mutates storage.
    fn deletion_candidates(
        &self,
    ) -> Box<dyn Iterator<Item = Result<Box<dyn DeletionCandidate>, StateError>> + '_>;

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
