//! Storage contracts shared by executor state backends.

mod writers;
#[cfg(test)]
pub(in crate::executor::ownership::state) use writers::live_test_lease;
pub(in crate::executor) use writers::storage_work_scope;
pub(in crate::executor::ownership::state) use writers::{check_writer, submit_blocking};
pub use writers::{BlockingWriters, RegisteredCheckpointWriter, WriterLease};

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

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum MarkerAddress {
    Finished,
    Closed,
}

/// An opaque address for a fixed marker entry on a supplied backing.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::executor) struct MarkerSlot(MarkerAddress);

impl MarkerSlot {
    pub(in crate::executor) const SLOT_0: Self = Self(MarkerAddress::Finished);
    pub(in crate::executor) const SLOT_1: Self = Self(MarkerAddress::Closed);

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

    pub(in crate::executor) async fn observe_binding_source(
        self,
        store: &dyn StateStore,
        name: &str,
    ) -> Result<BindingSource, Box<dyn std::error::Error>> {
        store.observe_binding_source(name, self.blob_name()).await
    }
}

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

/// Raw observation and exclusive editing of one selected existing checkpoint.
/// This narrow capability performs no recovery or backing reselection.
pub(in crate::executor) trait EditableCheckpoint: Send + Sync {
    fn read_snapshot(&self) -> Result<CheckpointSnapshot, StateError>;
    fn begin_edit(&self) -> Result<Box<dyn ProtectedCheckpointEdit + '_>, StateError>;
}

/// A successful strict read paired with continuous writer protection.
/// Never await or call the backing while held. Dropping publishes nothing;
/// consuming installation validates an object and atomically installs its exact
/// bytes, without a durability promise or a subsequent fallible operation.
pub(in crate::executor) trait ProtectedCheckpointEdit {
    fn snapshot(&self) -> &CheckpointSnapshot;
    fn install(self: Box<Self>, bytes: &[u8]) -> Result<(), StateError>;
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
pub(in crate::executor) struct ImmutableEntry {
    id: String,
    bytes: Vec<u8>,
}

impl ImmutableEntry {
    pub(in crate::executor) fn new(id: String, bytes: Vec<u8>) -> Self {
        Self { id, bytes }
    }

    pub(in crate::executor::ownership::state) fn contents(&self) -> (&str, &[u8]) {
        (&self.id, &self.bytes)
    }
}

/// Opaque copy-source identity, not append or replacement authority.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::executor) struct NamespaceCopySlot(u8);

impl NamespaceCopySlot {
    pub(in crate::executor) const SLOT_0: Self = Self(0);
    pub(in crate::executor) const SLOT_1: Self = Self(1);

    pub(super) fn blob_name(self) -> &'static str {
        match self {
            Self::SLOT_0 => RUN_LOG_BLOB,
            Self::SLOT_1 => TOKEN_USAGE_JSONL,
            _ => unreachable!("closed namespace copy slot"),
        }
    }
}

/// Companions retain Gremlin's sealed selection from the unedited expected source.
/// Placement presents this input to protected authorization, supplies requested
/// physical evidence and checks any exact archive before its checked continuation.
/// Copy sources are carried unchanged if present, in the supplied order.
#[derive(Debug)]
pub struct NamespaceCompanions {
    pub(in crate::executor::ownership::state) predecessor:
        crate::executor::protected_publication::SealedPredecessor,
    pub(in crate::executor::ownership::state) assigned: Option<ImmutableEntry>,
    pub(super) copies: Vec<NamespaceCopySlot>,
}

impl NamespaceCompanions {
    pub(in crate::executor) fn new(
        predecessor: crate::executor::protected_publication::SealedPredecessor,
        assigned: Option<ImmutableEntry>,
        copies: Vec<NamespaceCopySlot>,
    ) -> Self {
        Self {
            predecessor,
            assigned,
            copies,
        }
    }
}

/// The only reserved deletion admitted by durable checkpoint publication.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::executor) struct ReservedDeletion(());

impl ReservedDeletion {
    pub(in crate::executor) const SLOT_0: Self = Self(());
}

/// A complete executor-planned publication retaining the original checkpoint's
/// inseparable exact version and deferred physical predecessor requirement.
#[derive(Debug)]
pub struct DurableCheckpointReplacement {
    predecessor: crate::executor::protected_publication::VersionedPredecessor,
    checkpoint: Vec<u8>,
    payload: Option<ImmutableEntry>,
    deletion: Option<ReservedDeletion>,
}

impl DurableCheckpointReplacement {
    pub(in crate::executor) fn new(
        predecessor: crate::executor::protected_publication::VersionedPredecessor,
        checkpoint: Vec<u8>,
        payload: Option<ImmutableEntry>,
        deletion: Option<ReservedDeletion>,
    ) -> Self {
        Self {
            predecessor,
            checkpoint,
            payload,
            deletion,
        }
    }

    pub(super) fn expected(&self) -> &CheckpointVersion {
        self.predecessor.expected()
    }
    pub(in crate::executor::ownership::state) fn protected_input(
        &self,
    ) -> &crate::executor::protected_publication::SealedPredecessor {
        self.predecessor.sealed()
    }
    pub(super) fn checkpoint(&self) -> &[u8] {
        &self.checkpoint
    }
    pub(super) fn payload(&self) -> Option<&ImmutableEntry> {
        self.payload.as_ref()
    }
    pub(super) fn deletion(&self) -> Option<ReservedDeletion> {
        self.deletion
    }
}

/// Executor-only append selection; names and representation stay inside state.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::executor) struct AppendSlot(u8);

impl AppendSlot {
    pub(in crate::executor) const SLOT_0: Self = Self(0);

    fn blob_name(self) -> &'static str {
        match self {
            Self::SLOT_0 => RUN_LOG_BLOB,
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
    /// Opaque allocated slot, identifiable by equality rather than its value.
    pub const SLOT_0: Self = Self(0);
}

/// Opaque identity for an executor-reserved replacement blob, not a path.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ReservedBlob(u8);

impl ReservedBlob {
    pub const SLOT_0: Self = Self(0);
    pub const SLOT_1: Self = Self(1);

    pub(in crate::executor) fn read(self, store: &dyn StateStore) -> Result<Vec<u8>, StateError> {
        store.read_blob(super::blob_names::replacement_blob_name(self)?)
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

/// A prepared destination's authority to initialize its exact backing.
/// Ordinary erased stores cannot acquire this role. After successful installation,
/// callers erase it by upcasting the same box to `StateStore`.
pub trait PreparedNamespace: StateStore {
    fn begin_initialization(&self) -> Result<Box<dyn CheckpointInitialization + '_>, StateError>;
}

/// Checked source inputs paired with their single-use physical continuation.
/// Observation performs no destination work and exposes no public staging authority.
pub struct BindingSource {
    base: HashMap<String, String>,
    checkpoint: Map<String, Value>,
    stage: Box<dyn BindingStage>,
}

impl BindingSource {
    pub(super) fn new(
        base: HashMap<String, String>,
        checkpoint: Map<String, Value>,
        stage: Box<dyn BindingStage>,
    ) -> Self {
        Self {
            base,
            checkpoint,
            stage,
        }
    }

    pub(in crate::executor) fn into_parts(
        self,
    ) -> (
        HashMap<String, String>,
        Map<String, Value>,
        Box<dyn BindingStage>,
    ) {
        (self.base, self.checkpoint, self.stage)
    }
}

/// Physical placement and reservation using arguments validated at observation.
#[async_trait::async_trait]
pub(in crate::executor) trait BindingStage: Send {
    async fn stage(
        self: Box<Self>,
        bindings: HashMap<String, String>,
    ) -> Result<StagedBindingNamespace, Box<dyn std::error::Error>>;
}

/// Opaque staging result, not initialization authority. Storage retains the relocated
/// source bindings, reserved destination edit and exact prepared box privately until
/// the owner's job succeeds. Dropping without submission releases the reservation
/// and destination. Disk's reservation retains the source drain group and exact root;
/// the prepared child's future writers are independent. Memory retains its fresh
/// destination's own writer group.
pub struct StagedBindingNamespace {
    bindings: HashMap<String, String>,
    writer: RegisteredCheckpointWriter,
    prepared: Box<dyn PreparedNamespace>,
}

impl StagedBindingNamespace {
    pub(super) fn new(
        bindings: HashMap<String, String>,
        writer: RegisteredCheckpointWriter,
        prepared: Box<dyn PreparedNamespace>,
    ) -> Self {
        Self {
            bindings,
            writer,
            prepared,
        }
    }

    /// Schedule the owner's synchronous edit once on the retained reservation.
    /// The job receives owned relocated source bindings and the writer's exact
    /// destination and original lease; Gremlin owns protected replacement policy.
    /// Keep the prepared box in this future and release it only after success.
    /// Errors or abandonment drop it without retry or rollback. Abandonment signals
    /// cancellation while queued or running captures and backing remain registered
    /// through release; an already admitted disk write may still complete.
    pub(in crate::executor) async fn submit(
        self,
        job: impl FnOnce(
                HashMap<String, String>,
                &dyn CheckpointDestination,
                &WriterLease,
            ) -> Result<(), StateError>
            + Send
            + 'static,
    ) -> Result<Box<dyn PreparedNamespace>, StateError> {
        let Self {
            bindings,
            writer,
            prepared,
        } = self;
        writer
            .submit(move |destination, lease| job(bindings, destination, lease))
            .await?;
        Ok(prepared)
    }
}

/// One synchronous exclusive writer interval on the exact destination backing.
/// Acquire before any continuity read and retain through consuming installation or
/// drop. Separate backing operations while held can deadlock; never await while held.
/// Reads return actual raw snapshots or real errors, including absence and malformed
/// bytes. A failed read does not invalidate this authority; an independent complete
/// image requires no predecessor read. Dropping without installation publishes nothing.
/// Installation validates a complete JSON object before mutation and installs exactly
/// the supplied bytes atomically. Disk success syncs the file and containing directory;
/// an error after rename may leave the new checkpoint visible. Never retry or roll back.
/// This capability performs no recovery, successor selection or versioned replacement.
pub trait CheckpointInitialization {
    fn read_checkpoint(&self) -> Result<CheckpointSnapshot, StateError>;
    fn install(self: Box<Self>, bytes: &[u8]) -> Result<(), StateError>;
}

/// Physical operations on one exact owned backing, without executor publication
/// policy. The registered blocking job retains this destination through completion.
pub trait CheckpointDestination: Send + 'static {
    /// Acquire physical protection, check the original lease, then obtain one
    /// strict base registry followed by one raw checkpoint object, without history.
    /// Real absence is empty; malformed data, dangling entries and I/O failures
    /// propagate. Keep protection through installation or drop, without awaits or
    /// separate backing calls. This operation stages no payloads.
    fn lock_registry<'a>(
        &'a self,
        lease: &'a WriterLease,
    ) -> Result<RegistryObservation<'a>, StateError>;

    /// Stage immutable owned payloads before acquiring physical locks, including
    /// for an empty source list. Return one destination per source in order,
    /// preserving duplicates. Source strings are borrowed only for this call.
    /// The returned owner retains every lock and payload through consuming install;
    /// abandoning it removes uninstalled payloads without changing the checkpoint.
    /// Check the lease and optional token before staging, for each source and after
    /// staging; the locked base read checks them again. Never await while locked.
    fn prepare<'a>(
        &'a self,
        sources: &[String],
        lease: &'a WriterLease,
        cancellation: &'a Option<CancellationToken>,
    ) -> Result<(Vec<String>, Box<dyn LockedCheckpoint + 'a>), StateError>;
}

/// One transfer of owned physical inputs and the guard that protects them.
/// There are no subsequent getters or fresh observations during this interval.
pub type RegistryObservation<'a> = (
    HashMap<String, String>,
    Map<String, Value>,
    Box<dyn LockedRegistry + 'a>,
);

/// Physical registry protection, with no publication or reconciliation policy.
/// Dropping without installation publishes nothing. Never await while held.
pub trait LockedRegistry {
    /// Pure physical identity, without lookups or decoding: disk uses exact
    /// equality; memory additionally treats two binary-prefix strings as one slot.
    fn same_payload_slot(&self, existing: &str, placed: &str) -> bool;

    /// Encode the complete registry and optional checkpoint before final admission
    /// against the original lease. Preparation or admission failure installs neither.
    /// `None` leaves the checkpoint, including its exact encoding, completely alone.
    /// Disk replaces registry then checkpoint while retaining both locks and without
    /// another cancellation point; partial persistence returns the original error,
    /// without rollback. Memory installs both under its shared data mutex.
    fn install(
        self: Box<Self>,
        base: HashMap<String, String>,
        checkpoint: Option<Map<String, Value>>,
    ) -> Result<(), StateError>;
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

/// Read-only access to one immutable checkpoint captured at acquisition and bounded
/// stream reads on that same backing. This is not an atomic snapshot of arbitrary
/// mutable files. Published prefixes are stable under the append protocol; an
/// uncommitted tail has no stability guarantee. Dropping the observation releases
/// any backing read guard. It carries no publication authority.
pub trait CheckpointObservation {
    fn checkpoint(&self) -> &CheckpointSnapshot;

    /// Read at most `[0, end)` without loading and discarding a stream suffix.
    /// Reject unknown slots; zero on a known slot performs no stream I/O.
    /// Preserve short reads and propagate missing-stream and other I/O errors.
    fn read_prefix(&self, slot: ReservedStream, end: u64) -> Result<Vec<u8>, StateError>;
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

/// Single-use storage authority over an immutable recovered source observation.
/// Backends retain physical exclusion or pin the observation and atomically validate
/// every observed byte and the source identity before selecting a successor.
/// Dropping this authority or cancelling before selection publishes nothing.
#[async_trait::async_trait]
pub trait LockedNamespace: Send {
    /// Synchronously return the exact immutable checkpoint observed after recovery.
    fn read_checkpoint(&self) -> Result<CheckpointSnapshot, StateError>;

    /// Synchronously read at most `[0, end)` of a known reserved stream from this observation,
    /// never its tail. Reject unknown slots; zero on a known slot performs no I/O.
    /// Propagate failures and preserve short reads for the caller to detect.
    fn read_prefix(&mut self, slot: ReservedStream, end: u64) -> Result<Vec<u8>, StateError>;

    /// Transfer this protection and borrowed inputs to a single-use opaque handoff.
    /// Gremlin alone authorizes its physical continuation; dropping publishes nothing.
    /// Promotion presents its sealed source input to that authorization under the
    /// original protection, supplies only requested presence evidence, and validates
    /// or reads any requested exact archive even when replacement bytes are supplied.
    /// A checked result gates its private continuation, which installs exact bytes.
    /// Read the strict physical base once during staging, even for empty or supplied-only
    /// instructions: absence is empty; malformed data and read failures are errors.
    /// Never merge checkpoint overrides into this base. Process instructions in order,
    /// preserving repetitions and final map insertion semantics. Base skips missing keys;
    /// Supplied uses only its opaque string, regardless of the base entry.
    /// Select once from the still-current source and return precisely the complete,
    /// independent successor backing. No suspension or fallible work is permitted
    /// between selection and return. Failure before selection leaves it unchanged.
    fn begin_successor<'a>(
        self: Box<Self>,
        selections: &'a [BindingSelection],
        checkpoint: &'a [u8],
        companions: &'a NamespaceCompanions,
    ) -> Result<
        crate::executor::protected_publication::SuccessorPublication<'a>,
        Box<dyn std::error::Error>,
    >
    where
        Self: 'a;
}

/// Whether `data_uri` points to a filesystem path that can be copied.
///
/// Returns `true` for absolute paths (`/…`).
/// Returns `false` for non-file URIs (`http://`, `s3://`, `data:`, etc.).
pub(in crate::executor::ownership::state) fn is_file_artifact(data_uri: &str) -> bool {
    data_uri.starts_with('/')
}

pub(in crate::executor::ownership::state) const BINARY_DATA_URI_PREFIX: &str =
    "data:application/octet-stream,";

pub(in crate::executor::ownership::state) fn decode_binary_data_uri(
    payload: &str,
) -> std::io::Result<Vec<u8>> {
    let invalid =
        || std::io::Error::new(std::io::ErrorKind::InvalidData, "invalid binary data URI");
    let hex = |byte| match byte {
        b'0'..=b'9' => Some(byte - b'0'),
        b'A'..=b'F' => Some(byte - b'A' + 10),
        _ => None,
    };
    let mut bytes = Vec::with_capacity(payload.len() / 3);
    for chunk in payload.as_bytes().chunks(3) {
        if chunk.len() != 3 || chunk[0] != b'%' {
            return Err(invalid());
        }
        let high = hex(chunk[1]).ok_or_else(invalid)?;
        let low = hex(chunk[2]).ok_or_else(invalid)?;
        bytes.push((high << 4) | low);
    }
    Ok(bytes)
}

/// Place one captured value without registry access or following its contents.
/// The caller owns the single subsequent registration of the returned opaque binding.
pub(in crate::executor) async fn place_captured_binding(
    destination: &dyn StateStore,
    uri: &Uri,
    binding: &str,
) -> Result<String, Box<dyn std::error::Error>> {
    if is_file_artifact(binding) {
        return destination.place_file(uri, Path::new(binding)).await;
    }
    if let Some(payload) = binding.strip_prefix(BINARY_DATA_URI_PREFIX) {
        let bytes = decode_binary_data_uri(payload)?;
        return destination.place_bytes(uri, &bytes).await;
    }
    Err(std::io::Error::new(
        std::io::ErrorKind::InvalidData,
        "unsupported captured artifact binding",
    )
    .into())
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

/// Single-use authority over one observed physical namespace.
/// Removal refuses a changed namespace or checkpoint; dropping has no effect.
pub trait DeletionCandidate: Send {
    fn checkpoint(&self) -> &CheckpointSnapshot;
    fn remove(self: Box<Self>) -> Result<(), StateError>;
}

/// Physical operations on a selected backing: a versioned object checkpoint,
/// a reserved stream, blobs and base artifact bindings. Reads stay on that exact
/// backing without reselection, journal replay or checkpoint field interpretation.
///
/// Generic mutations (`publish_blob_if_absent`, `delete_blob`, `append_stream`)
/// reject the base registry and reserved stream before any side effects,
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

    // --- versioned object checkpoint ---

    /// Capture one immutable checkpoint and read bounded prefixes on this backing.
    /// The read-only observation need not be Send and must be dropped before
    /// separate backing operations or asynchronous suspension.
    fn observe_checkpoint(&self) -> Result<Box<dyn CheckpointObservation + '_>, StateError>;

    /// Read owned, unprojected checkpoint bytes and their version in one observation.
    /// Reads this exact backing without reselection, journal replay or field interpretation.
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
    /// callers using checkpoint-bounded reads restrict visibility to their supplied boundary.
    /// Generic mutation of reserved streams must be rejected. Backends map known
    /// [`ReservedStream`] constants by equality, not by inspecting opaque values.
    fn replace_checkpoint_with_append(
        &self,
        expected: &CheckpointVersion,
        replacement: &[u8],
        append: &CheckpointAppend,
    ) -> Result<CheckpointWrite, StateError>;

    /// Reserve a single-use writer on this exact backing and its drain group.
    /// Wrappers forward unchanged; reservation carries no path or publication policy.
    async fn reserve_checkpoint_writer(&self) -> Result<RegisteredCheckpointWriter, StateError>;

    /// Begin a single-use protected handoff for a complete checkpoint and payload.
    /// Keep protection continuous from protected source observations through the
    /// authorized decision and installation. Disk acquires its writer lock before
    /// checking for pending recovery, refuses it before yielding observations, and
    /// retains the original lock through direct or numbered placement, including
    /// any immediate failed-precommit settlement. Memory hands off no protected
    /// observations or lock at construction; installation checks selection, then
    /// locks data under that selection and retains both protections through placement.
    /// Only the private publication authorizer can consume this handoff and authorize
    /// the selected source. Installation validates current then replacement objects
    /// and compares the original exact version before
    /// presenting the sealed input and physical evidence to single-use authorization.
    /// Its checked result gates installation after any requested exact archive check.
    /// A conflict changes nothing and does not consume recovery.
    /// The supplied checkpoint bytes are installed unchanged; storage never replans.
    /// Success includes durable retirement of the optional reserved deletion. Errors
    /// may be indeterminate or committed and must never be retried implicitly.
    /// Dropping the unopened handoff releases protection without publication or settlement.
    fn begin_durable_replacement<'a>(
        &'a self,
        replacement: &'a DurableCheckpointReplacement,
    ) -> Result<crate::executor::protected_publication::DurablePublication<'a>, StateError>;

    /// Retain protected physical recovery evidence on this exact backing.
    /// Only the private recovery authorizer can interpret and settle it; merely
    /// holding the handoff grants no such authority. Disk retains its original
    /// writer lock from journal inspection through the authorized decision and any
    /// physical settlement. Atomic memory installation leaves no pending journal;
    /// its clean answer holds no lock. Dropping releases any retained protection
    /// without settlement.
    fn begin_checkpoint_recovery(
        &self,
    ) -> Result<crate::executor::protected_publication::ProtectedRecovery<'_>, StateError>;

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

    /// Observe physical base bindings followed by the raw checkpoint on this exact
    /// backing, without reselection, journal replay, recovery, field interpretation
    /// or payload probes. Read/decode failures independently contribute empty inputs, including
    /// on pinned disk. Memory clones both under one data guard.
    async fn lookup_inputs(&self) -> BindingInputs;

    /// Observe strict physical base bindings before the optional raw checkpoint on
    /// this exact backing. Genuine absence contributes empty inputs; malformed or
    /// inaccessible present inputs remain errors on every backing. No reselection,
    /// journal replay, recovery, field interpretation or payload probes.
    async fn checked_binding_inputs(&self) -> Result<BindingInputs, StateError>;

    /// Observe payload inputs paired with this same physical backing.
    /// Ordinary disk and memory use forgiving inputs; pinned disk requires strict
    /// inputs. Retain no locks while the owner selects bindings or accesses payloads.
    async fn observe_payload(&self) -> Result<PayloadObservation<'_>, StateError>;

    /// Observe strict-base metadata inputs paired with this same physical backing,
    /// even for an empty later request. Ordinary disk ignores checkpoint failures
    /// but preserves raw base I/O errors; pinned disk boxes strict StateError.
    /// Memory observes strict base and raw state together under one released guard.
    async fn observe_file_metadata(
        &self,
    ) -> Result<MetadataObservation<'_>, Box<dyn std::error::Error>>;

    /// Place exact bytes under `uri`, returning the exact opaque binding without
    /// reading or editing the registry. Text callers own UTF-8 encoding. Placement
    /// precedes writer reservation; later edit failure never undoes disk writes.
    async fn place_bytes(
        &self,
        uri: &Uri,
        bytes: &[u8],
    ) -> Result<String, Box<dyn std::error::Error>>;

    /// Place exact filesystem bytes under `uri`, without registry access.
    /// The default reads bytes then delegates to `place_bytes`; filesystem
    /// stores copy directly, preserving source permissions.
    async fn place_file(
        &self,
        uri: &Uri,
        source: &Path,
    ) -> Result<String, Box<dyn std::error::Error>> {
        let bytes = tokio::fs::read(source).await?;
        self.place_bytes(uri, &bytes).await
    }

    /// Observe inputs for copying bindings between namespaces.
    /// Validate destination `name` as a literal physical key, then `remove_blob` as
    /// a writable blob name, before reads or effects. Keys are nonempty ASCII
    /// alphanumerics, `_`, `-` and `.`, with no leading dot; adjacent and trailing
    /// dots are allowed, without hierarchy interpretation. The destination key is
    /// checked even if unnamed storage needs no key thereafter.
    /// Read strict base bindings before the optional raw checkpoint on the exact
    /// backing. Genuine absence supplies empty inputs; malformed or inaccessible
    /// present inputs fail. The opaque single-use continuation keeps the exact
    /// backing and validated inputs needed for the copy. Source locks never span
    /// awaits. Dropping the unopened observation does no destination work.
    /// Only the executor can select effective bindings and consume the continuation;
    /// preparing bindings neither initializes a checkpoint nor grants initialization authority.
    async fn observe_binding_source(
        &self,
        name: &str,
        remove_blob: &str,
    ) -> Result<BindingSource, Box<dyn std::error::Error>>;

    /// Begin protected acquisition on this exact backing without reselection.
    /// Only the private recovery authorizer can interpret and settle the paired
    /// evidence and consume the continuation that delivers a namespace on this backing;
    /// holding the handoff grants no settlement authority. Disk retains its original
    /// writer lock from journal inspection through settlement and subsequent deferred
    /// capture. Memory checks selection and captures the checkpoint under protection
    /// before returning a handoff containing a ready namespace with its gate retained;
    /// the capture's data lock has already been released. Delivery transfers that
    /// gated namespace. Dropping an unopened handoff releases retained protection
    /// without settlement or yielding a namespace, even if capture already occurred.
    /// Failure yields no namespace or successor authority.
    async fn begin_namespace(
        &self,
    ) -> Result<crate::executor::protected_publication::ProtectedNamespace<'_>, StateError>;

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
