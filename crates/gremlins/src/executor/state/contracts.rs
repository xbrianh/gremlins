//! Storage contracts shared by executor state backends.

mod writers;
pub(in crate::executor::state) use writers::check_writer;
#[cfg(test)]
pub(in crate::executor::state) use writers::live_test_lease;
pub use writers::{BlockingWriters, RegisteredCheckpointWriter, WriterLease};

use std::collections::HashMap;
use std::fmt::Debug;
use std::ops::Range;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use serde_json::{Map, Value};

use crate::artifacts::uri::Uri;

/// Shared execution cancellation used by transactional publication.
pub type CancellationToken = Arc<crate::clients::CancelToken>;

/// **Finished-marker guarantee.** If this marker exists, the attempt is done:
/// all run-owned blob publications have completed, streams are flushed and
/// closed, and terminal fields are set. Success, failure, stop and kill share
/// this ordering, not a promise of infallible persistence. Runs join all their
/// writers; stop and kill also await the run task and log writer. Never detach
/// store-writing tasks. Out-of-band writers are not covered.
///
/// `Gremlin` owns terminal-field meaning, ordering and marker-collision policy.
/// On the exact retained backing, its terminal publisher validates the checkpoint's
/// string ID against its owning run. Conditional full checkpoint replacement guards
/// the original `attempt`, `status`, `exit_code`, `ended_at` and `active_invocations`,
/// including missing versus null. Only explicit version conflicts trigger fresh
/// reads and merges of unrelated sibling edits; guarded-field changes fail.
/// It checks marker absence before each write; only `Applied` permits marker-last
/// `publish_blob_if_absent`, requiring `true`. Errors never retry, including read
/// or decode errors, uncertain durability and marker failures or `false` collisions.
/// These separate writes are not atomic: terminal fields, even `exit_code = 0`,
/// may remain committed without a marker. The backend supplies storage primitives
/// only, not terminal lifecycle policy.
///
/// Direct callers receive publication errors. Registry-managed publication
/// failure yields a failed receipt, stopped watch state and one failure event,
/// without promising a persisted failure rewrite. Readers check the marker,
/// read once and trust it; never add sleeps, retries or length checks. Incomplete
/// data behind a marker requires a writer-side fix and a regression case in
/// `finished_marker_is_last_write`.
pub(crate) const FINISHED_MARKER: &str = "finished";
pub(crate) const RUN_LOG_BLOB: &str = "log";
pub(crate) const ACTIVE_INVOCATIONS: &str = "active_invocations";

// ---------------------------------------------------------------------------
// Error types
// ---------------------------------------------------------------------------

/// Outcome of physical checkpoint publication settlement on this backing.
/// Errors establish neither outcome. Observations made before `Recovered`
/// cannot be relied upon and must be read afresh.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CheckpointRecovery {
    /// No outstanding publication evidence exists.
    Clean,
    /// Outstanding evidence was settled, including a definitively unmatched target.
    Recovered,
}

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

/// Read an optional artifact without hiding storage or decoding failures.
pub(crate) async fn optional_content(
    store: &dyn StateStore,
    uri: &str,
) -> Result<Option<String>, Box<dyn std::error::Error>> {
    match ArtifactRead::content(store, uri, None).await {
        Ok(content) => Ok(Some(content)),
        Err(error) if error.is::<MissingArtifact>() => Ok(None),
        Err(error) => Err(error),
    }
}

/// Controls behaviour when a key being merged is already registered.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Collision {
    /// Return a [`DuplicateArtifact`] error.
    Error,
    /// Skip the key silently.
    Ignore,
}

/// An immutable read of the exact checkpoint bytes, without history replay.
#[derive(Debug, Clone)]
pub struct CheckpointSnapshot {
    version: CheckpointVersion,
}

impl CheckpointSnapshot {
    /// Build a coherent snapshot from bytes observed by a backend.
    /// The matching precondition is derived internally from the same immutable bytes.
    pub fn from_bytes(bytes: impl Into<Arc<[u8]>>) -> Self {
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

/// Assigned immutable definition bytes for a prepared successor, not a path.
#[derive(Debug)]
pub struct DefinitionRevisionPayload {
    id: String,
    bytes: Vec<u8>,
}

impl DefinitionRevisionPayload {
    pub(in crate::executor) fn new(id: String, bytes: &[u8]) -> Self {
        Self {
            id,
            bytes: bytes.to_vec(),
        }
    }

    pub(super) fn contents(&self) -> (&str, &[u8]) {
        (&self.id, &self.bytes)
    }
}

/// The only reserved deletion admitted by durable checkpoint publication.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::executor) struct ReservedDeletion(());

impl ReservedDeletion {
    pub(in crate::executor) const FINISHED: Self = Self(());
}

/// A complete executor-planned publication on one exact checkpoint version.
#[derive(Debug)]
pub struct DurableCheckpointReplacement {
    expected: CheckpointVersion,
    checkpoint: Vec<u8>,
    payload: Option<DefinitionRevisionPayload>,
    deletion: Option<ReservedDeletion>,
}

impl DurableCheckpointReplacement {
    pub(in crate::executor) fn new(
        expected: CheckpointVersion,
        checkpoint: Vec<u8>,
        payload: Option<DefinitionRevisionPayload>,
        deletion: Option<ReservedDeletion>,
    ) -> Self {
        Self {
            expected,
            checkpoint,
            payload,
            deletion,
        }
    }

    pub(super) fn expected(&self) -> &CheckpointVersion {
        &self.expected
    }
    pub(super) fn checkpoint(&self) -> &[u8] {
        &self.checkpoint
    }
    pub(super) fn payload(&self) -> Option<&DefinitionRevisionPayload> {
        self.payload.as_ref()
    }
    pub(super) fn deletion(&self) -> Option<ReservedDeletion> {
        self.deletion
    }
}

/// Opaque identity for an executor-reserved append stream, not a path.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ReservedStream(u8);

impl ReservedStream {
    /// Opaque allocated slot, identifiable by equality rather than its value.
    pub const SLOT_0: Self = Self(0);
}

/// Opaque identity for an executor-reserved replacement blob, not a path.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ReservedBlob(u8);

impl ReservedBlob {
    pub const SLOT_0: Self = Self(0);
    pub const SLOT_1: Self = Self(1);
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
        if replacement.blob() != ReservedBlob::SLOT_0 && replacement.blob() != ReservedBlob::SLOT_1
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
    pub(super) fn new(stream: ReservedStream, committed_bytes: u64, suffix: Vec<u8>) -> Self {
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

/// Physical preparation on one exact backing, with no executor publication policy.
/// Stage immutable owned payloads before acquiring physical locks, including for an
/// empty source list. Return exactly one destination for each source in the same
/// order, preserving duplicates. Source strings are borrowed only for this call.
/// The returned owner retains every lock and payload through consuming installation;
/// abandoning it removes uninstalled payloads without changing the checkpoint.
/// Check the lease and optional token before staging, for each source and after
/// staging; the locked base read checks them again. No async wait may occur while
/// these physical locks are held.
pub trait CheckpointDestination: Send + 'static {
    fn prepare<'a>(
        &'a self,
        sources: &[String],
        lease: &'a WriterLease,
        cancellation: &'a Option<CancellationToken>,
    ) -> Result<(Vec<String>, Box<dyn LockedCheckpoint + 'a>), StateError>;
}

/// Synchronous physical capability retaining one locked snapshot through install.
/// Raw checkpoint reads are mandatory and fallible; base reads are separately
/// checked, never a lossy registry projection. Installation validates an object
/// before appending, preserves the committed prefix, discards only uncommitted
/// suffix bytes and appends durably before a final lease/token admission check.
/// Persistent installation syncs and atomically replaces the complete checkpoint,
/// retaining immutable payloads after rename even if later durability fails.
/// Errors may leave an uncommitted suffix or visible checkpoint; no rollback is
/// promised. Memory backends promise atomic visibility only for their lifetime.
/// The owner need not be Send and is consumed without reacquiring its locks.
pub trait LockedCheckpoint {
    fn read_checkpoint(&self) -> Result<Map<String, Value>, StateError>;
    fn read_base_registry(&self) -> Result<HashMap<String, String>, StateError>;
    fn install(self: Box<Self>, append: &CheckpointAppend, bytes: &[u8]) -> Result<(), StateError>;
}

/// Whether `data_uri` points to a filesystem path that can be copied.
///
/// Returns `true` for absolute paths (`/…`).
/// Returns `false` for non-file URIs (`http://`, `s3://`, `data:`, etc.).
pub(in crate::executor::state) fn is_file_artifact(data_uri: &str) -> bool {
    data_uri.starts_with('/')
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
/// durable across power failure (including the directory entry on first sync).
/// Memory stores treat `sync` as `flush`. Neither `flush` nor `close` promises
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

/// Name of the append-only JSONL file that records per-stage token usage.
pub(crate) const TOKEN_USAGE_JSONL: &str = "token_usage.jsonl";

// ---------------------------------------------------------------------------
// Checkout
// ---------------------------------------------------------------------------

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

#[async_trait::async_trait]
impl<T: StateStore + ?Sized> ArtifactRead for T {
    async fn data_uri(&self, key: &str) -> Result<String, MissingArtifact> {
        StateStore::data_uri(self, key).await
    }
    async fn content(
        &self,
        uri: &str,
        json_path: Option<&str>,
    ) -> Result<String, Box<dyn std::error::Error>> {
        let bytes = StateStore::read_bound_bytes(self, uri).await?;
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
}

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
/// Generic mutations (`publish_blob_if_absent`, `delete_blob`, `append_stream`)
/// reject the base registry and reserved history stream before any side effects,
/// even when absent. `blob_names` owns this physical reservation: after ordinary
/// name validation, compare the first non-current-directory component using ASCII
/// case-insensitive equality, including descendants but not unrelated nested names
/// or similar prefixes. Generic reads and dedicated registry operations remain available.
#[async_trait::async_trait]
pub trait StateStore: Send + Sync + Debug {
    /// Wait for registered backing jobs, including queued writes whose calling
    /// futures were dropped or tasks aborted. Both filesystem and memory backends
    /// register before spawning; clones and stream writers share the backing's jobs.
    /// Dropping the calling future cancels queued and post-lock mutation admission,
    /// not an already admitted publication. Jobs release all captures, including
    /// temporary backing ownership and stream locks, before drain can complete.
    /// Wrappers must forward to the same backing; this is not a permanent close.
    async fn drain_writers(&self);

    /// Open at the end, creating the stream if missing. Reopening is normal.
    /// Opening a stream with a live writer is an error.
    async fn append_stream(&self, name: &str) -> Result<Box<dyn StreamWriter>, StateError>;

    /// Block to read the bytes currently visible in a half-open range and the
    /// full visible stream length. Missing streams return an Io error of kind
    /// NotFound. Ranges past EOF and empty ranges return empty bytes.
    fn read_stream(&self, name: &str, range: Range<u64>) -> Result<StreamChunk, StateError>;

    // --- state.json ---

    /// Lock-free snapshot of the full state tree.
    fn state_tree(&self) -> Map<String, Value>;

    /// Read owned, unprojected checkpoint bytes and their version in one observation.
    /// Does not load history, select another attempt or interpret run semantics.
    /// Missing or unreadable checkpoints are errors.
    fn read_checkpoint(&self) -> Result<CheckpointSnapshot, StateError>;

    /// Validate and replace an object checkpoint under the state mutation lock.
    /// A stale version returns Conflict without writing; errors are not conflicts.
    /// Never creates a missing checkpoint or merges fields. A successful replacement
    /// is durable; an error after replacement may leave the complete new value visible.
    /// Callers must use the version from their read, not from proposed bytes.
    fn replace_checkpoint(
        &self,
        expected: &CheckpointVersion,
        replacement: &[u8],
    ) -> Result<CheckpointWrite, StateError>;

    /// Compare under the state writer lock before touching the reserved stream.
    /// On a match, reject a short committed prefix, truncate any uncommitted suffix,
    /// append and durably sync it, then durably replace the checkpoint.
    /// Conflict changes neither value. Errors may leave a suffix or a visible new
    /// checkpoint; they are never conflicts and do not promise rollback.
    /// Generic blob/stream reads expose raw bytes, including uncommitted suffixes;
    /// only checkpoint-aware history readers restrict visibility to the boundary.
    /// Generic mutation of reserved streams must be rejected. Backends map known
    /// [`ReservedStream`] constants by equality, not by inspecting opaque values.
    fn replace_checkpoint_with_append(
        &self,
        expected: &CheckpointVersion,
        replacement: &[u8],
        append: &CheckpointAppend,
    ) -> Result<CheckpointWrite, StateError>;

    /// Write `data` as `state.json` into the store's directory.
    fn write_state(&self, data: &Map<String, Value>) -> Result<(), StateError>;

    /// Reserve a single-use writer on this exact backing and its drain group.
    /// Wrappers forward unchanged; reservation carries no path or publication policy.
    async fn reserve_checkpoint_writer(&self) -> Result<RegisteredCheckpointWriter, StateError>;

    /// Conditionally publish a complete checkpoint and its assigned immutable payload.
    /// Under one writer lock, refuse pending recovery, validate the selected attempt,
    /// compare the exact checkpoint version and validate physical predecessors before
    /// writing anything. A conflict changes nothing and does not consume recovery.
    /// The supplied checkpoint bytes are installed unchanged; storage never replans.
    /// Success includes durable retirement of the optional reserved deletion. Errors
    /// may be indeterminate or committed and must never be retried implicitly.
    fn replace_checkpoint_durable(
        &self,
        replacement: &DurableCheckpointReplacement,
    ) -> Result<CheckpointWrite, StateError>;

    /// Settle interrupted durable checkpoint publication on this exact backing.
    /// `Recovered` invalidates observations predating recovery; errors imply
    /// neither `Clean` nor `Recovered`.
    fn recover_checkpoint(&self) -> Result<CheckpointRecovery, StateError>;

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
    /// For an established persistent backing root, `Ok(true)` means the complete
    /// bytes and name, including nested directory links under that root, have
    /// passed durability barriers. Root provisioning belongs to its existing owner.
    /// `Ok(false)` means only that another entry occupied the destination at the
    /// atomic create-if-absent decision; it neither replaces that entry nor
    /// certifies its durability. Failures return `StateError`, not a collision or
    /// retry signal. A sync error after linking can leave publication visible with
    /// durability uncertain; no rollback or absence is promised.
    /// No isolation from concurrent deletion or replacement is promised. In-memory
    /// backends provide atomic visibility only, not persistence beyond their lifetime.
    fn publish_blob_if_absent(&self, name: &str, bytes: &[u8]) -> Result<bool, StateError>;

    /// Validate the name and delete a blob; a missing blob is already deleted.
    /// For an established persistent backing root, success means durable removal
    /// or confirmed absence. An existing containing directory passes a durability
    /// barrier even when the name was already absent. Failures return `StateError`,
    /// not a retry signal. A sync error after unlinking can leave removal visible
    /// with durability uncertain; no rollback or continued presence is promised.
    /// Concurrent writers are not isolated;
    /// success does not prevent later recreation. In-memory backends promise no
    /// persistence beyond their lifetime.
    fn delete_blob(&self, name: &str) -> Result<(), StateError>;

    // --- reads ---

    /// Lock-free snapshot read. Falsy values read as `""`.
    fn read_str(&self, field: &str) -> String;

    /// Present, non-null value — `None` when absent or null.
    fn read_field(&self, field: &str) -> Option<Value>;

    /// Value with fallback to its default.
    fn get_field(&self, field: &str) -> Option<Value>;

    // --- writes ---

    /// Conditionally publish complete companion blobs, then the complete checkpoint.
    /// Under one state mutation lock, validate replacement/current object checkpoints
    /// and reject duplicate or unknown blob identities before any cleanup or writes.
    /// Compare the current exact bytes with the version from the caller's read;
    /// never create a missing checkpoint, merge fields or interpret their meaning.
    /// A stale version returns `Conflict` without cleanup or publication. Missing,
    /// unreadable or malformed checkpoints and invalid requests are errors, not conflicts.
    /// On a match, replace companions durably in vector order, then durably replace
    /// the checkpoint. Omitted companions remain unchanged; empty vectors and empty
    /// companion bytes are valid. Known slots are mapped by equality, not opaque values.
    /// Persistent success includes file sync, atomic rename and directory sync for
    /// each value. Memory stores provide visibility only for their own lifetime.
    /// This is ordered publication, not a multi-file atomic transaction: readers can
    /// observe intermediate values. Errors may leave any completed companions or a
    /// complete new checkpoint visible with uncertain durability; no rollback is
    /// promised, and errors must never be converted into conflicts or retried here.
    /// Both filesystem and memory backends obey the shared registration, admission
    /// and drain rule in [`StateStore::drain_writers`], retaining backing ownership
    /// and checking cancellation after acquiring the lock and before mutation.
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

    /// Return the effective data URI binding (storage path or external URI) for `key`.
    /// A binding succeeds regardless of its string value or referenced file availability.
    async fn data_uri(&self, key: &str) -> Result<String, MissingArtifact>;

    /// Read the exact bound payload for `key`, without text interpretation or
    /// following its contents as another URI. An absent binding or missing
    /// referenced file returns [`MissingArtifact`] with the original key;
    /// other failures are propagated unchanged.
    async fn read_bound_bytes(&self, key: &str) -> Result<Vec<u8>, Box<dyn std::error::Error>>;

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

    /// Fork into a new attempt, comparing source state before publication.
    ///
    /// `expected` is the full materialized source state used in planning,
    /// distinct from `rewind_state`, the rewind target for the new attempt.
    /// `keys` select the artifacts retained in that attempt. Optional `definition`
    /// carries assigned immutable replacement bytes; `None` inherits the selected archive.
    /// The prepared destination checkpoint is written without edits.
    /// Supporting backends compare the source against `expected` and reject
    /// stale state before publishing the new attempt.
    async fn fork_to_stage_conditional(
        &self,
        _expected: &Map<String, Value>,
        _keys: &[String],
        _rewind_state: &Map<String, Value>,
        _definition: Option<&DefinitionRevisionPayload>,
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
    fn state_uri_display(&self) -> String;

    /// Opaque, human-readable description of the store's artifact location.
    /// Not a path — callers must not parse this into a path and perform I/O.
    fn artifact_uri_display(&self) -> String;

    /// Presentation-only description of a named blob on this backing.
    /// Rendering does not probe presence; callers must not use it for I/O.
    fn blob_uri_display(&self, name: &str) -> String;
}

// ---------------------------------------------------------------------------
// join_state_via_content — content-based merge fallback
// ---------------------------------------------------------------------------

/// Content-based merge implementation used by the default
/// [`StateStore::join`] and as a fallback by backends that
/// cannot do a direct file-copy optimisation.
pub(super) async fn join_state_via_content<D: StateStore + Sync + ?Sized>(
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
        let content = ArtifactRead::content(src, &key, None)
            .await
            .unwrap_or_default();

        let bare = key.strip_prefix("artifact://").unwrap_or(&key);
        let dest_key = if let Some(prefix) = key_prefix {
            format!("artifact://{}/{}", prefix, bare)
        } else {
            key.clone()
        };

        // Check for collisions on the primary destination key.
        if dest.data_uri(&dest_key).await.is_ok() {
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
        if key_prefix.is_some() && key != dest_key && dest.data_uri(&key).await.is_ok() {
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
        if key_prefix.is_some() && key != dest_key && dest.data_uri(&key).await.is_err() {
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
