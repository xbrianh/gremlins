//! Directoryless state store shared by tests.

use super::blob_names::{replacement_blob_name, CHECKPOINT, REGISTRY};
use super::contracts::{
    check_writer, decode_binary_data_uri, is_file_artifact, validate_replacements, BindingInputs,
    BindingSelection, BlockingWriters, CancellationToken, CheckpointAppend, CheckpointDestination,
    CheckpointInitialization, CheckpointObservation, CheckpointReplacement, CheckpointSnapshot,
    CheckpointVersion, CheckpointWrite, DeletionCandidate, DurableCheckpointReplacement,
    FileMetadataAccess, LockedCheckpoint, LockedNamespace, LockedRegistry, MetadataObservation,
    PayloadAccess, PayloadObservation, PreparedNamespace, RegisteredCheckpointWriter,
    RegistryObservation, ReservedStream, StagedBindingNamespace, StateError, StateStore,
    StreamChunk, StreamWriter, WriterLease, BINARY_DATA_URI_PREFIX, STREAM_PART_SIZE,
};
use super::contracts::{EditableCheckpoint, ProtectedCheckpointEdit};
use super::*;
use crate::artifacts::uri::Uri;
use crate::executor::protected_publication::{
    AliasEvidence, CheckedPredecessor, DurableInstall, DurablePlacement, DurablePublication,
    PlacementAuthorization, PredecessorDecision, ProtectedNamespace, ProtectedRecovery,
    SuccessorPlacement, SuccessorPublication,
};
use std::sync::{Mutex, MutexGuard};
use tokio::sync::{Mutex as PublicationGate, OwnedMutexGuard};

#[derive(Debug, Default)]
struct MemoryData {
    blobs: HashMap<String, Vec<u8>>,
    stream_writers: std::collections::HashSet<String>,
    partial_stream_failure: Option<usize>,
    stream_writes_blocked: bool,
    replacement_attempts: Option<usize>,
    replacement_fault: Option<ReplacementFault>,
}

#[derive(Debug)]
enum ReplacementFault {
    Competing(Map<String, Value>),
    Uncertain,
}

impl MemoryData {
    fn checkpoint(&self) -> Result<CheckpointSnapshot, StateError> {
        let bytes =
            self.blobs.get(CHECKPOINT).cloned().ok_or_else(|| {
                StateError::Io(std::io::Error::from(std::io::ErrorKind::NotFound))
            })?;
        Ok(CheckpointSnapshot::from_bytes(bytes))
    }

    fn optional_checkpoint(&self) -> Result<Map<String, Value>, StateError> {
        match self.blobs.get(CHECKPOINT) {
            Some(bytes) => Ok(serde_json::from_slice(bytes)?),
            None => Ok(Map::new()),
        }
    }
}

fn strict_checkpoint_text(bytes: &[u8]) -> Result<(), StateError> {
    std::str::from_utf8(bytes).map(|_| ()).map_err(|error| {
        StateError::Io(std::io::Error::new(std::io::ErrorKind::InvalidData, error))
    })
}

fn read_base_registry(data: &MemoryData) -> Result<HashMap<String, String>, StateError> {
    match data.blobs.get(REGISTRY) {
        Some(bytes) => Ok(serde_json::from_slice(bytes)?),
        None => Ok(HashMap::new()),
    }
}

fn append_checkpoint_locked(
    data: &mut MemoryData,
    name: &str,
    append: &CheckpointAppend,
) -> Result<(), StateError> {
    let committed = usize::try_from(append.committed_bytes())
        .map_err(|_| StateError::Other("reserved stream boundary overflow".into()))?;
    if data.blobs.get(name).map_or(0, Vec::len) < committed {
        return Err(StateError::Other("truncated reserved stream".into()));
    }
    let bytes = data.blobs.entry(name.into()).or_default();
    bytes.truncate(committed);
    bytes.extend_from_slice(append.suffix());
    Ok(())
}

fn binary_data_uri(bytes: &[u8]) -> String {
    const HEX: &[u8; 16] = b"0123456789ABCDEF";
    let mut uri = String::from(BINARY_DATA_URI_PREFIX);
    for byte in bytes {
        uri.push('%');
        uri.push(HEX[usize::from(byte >> 4)] as char);
        uri.push(HEX[usize::from(byte & 15)] as char);
    }
    uri
}

fn prepare_memory_fork(
    source: &MemoryData,
    placement: &MemorySuccessorPlacement<'_>,
    authorization: PlacementAuthorization,
) -> Result<MemoryData, StateError> {
    let selections = placement.selections;
    let encoding = placement.checkpoint;
    let registry = read_base_registry(source)?;
    let retained: HashMap<_, _> = selections
        .iter()
        .filter_map(|selection| selection.resolve(&registry))
        .map(|(key, binding)| (key.to_owned(), binding.to_owned()))
        .collect();
    let mut destination = MemoryData::default();
    destination
        .blobs
        .insert(CHECKPOINT.into(), encoding.to_vec());
    destination
        .blobs
        .insert(REGISTRY.into(), serde_json::to_vec(&retained)?);
    for (name, bytes) in &source.blobs {
        if name.starts_with(super::command_storage::SAVED_PREFIX) {
            destination.blobs.insert(name.clone(), bytes.clone());
        }
    }
    prepare_fork_definitions(source, &mut destination, placement, authorization)?;
    resume_write_failure("metadata")?;
    Ok(destination)
}

fn prepare_fork_definitions(
    source: &MemoryData,
    destination: &mut MemoryData,
    placement: &MemorySuccessorPlacement<'_>,
    authorization: PlacementAuthorization,
) -> Result<(), StateError> {
    let companions = placement.companions;
    if companions.assigned.is_some() {
        resume_write_failure("fork-definition")?;
    }
    let decision = authorization
        .decide(&companions.predecessor, AliasEvidence::DeferredProbe)
        .map_err(StateError::Other)?;
    let (checked, selected) = match decision {
        PredecessorDecision::Probe(pending) => (
            pending
                .observe(source.blobs.contains_key("definition.json"))
                .map_err(StateError::Other)?,
            None,
        ),
        PredecessorDecision::Archive(request) => {
            let name =
                blob_names::definition_archive_name(request.key()).map_err(StateError::Other)?;
            let lookup = source.blobs.get(&name).ok_or_else(|| {
                StateError::Other(
                    "failed to read predecessor definition: selected archive is missing".into(),
                )
            });
            let (checked, bytes) = request.checked(lookup)?;
            (checked, Some(bytes))
        }
        PredecessorDecision::Accepted(checked) => (checked, None),
    };
    prepare_fork_definitions_checked(source, destination, placement, checked, selected)
}

/// Continue on the original protected placement only after predecessor checking.
fn prepare_fork_definitions_checked(
    source: &MemoryData,
    destination: &mut MemoryData,
    placement: &MemorySuccessorPlacement<'_>,
    checked: CheckedPredecessor<'_>,
    selected: Option<&Vec<u8>>,
) -> Result<(), StateError> {
    checked
        .consume(&placement.companions.predecessor)
        .map_err(StateError::Other)?;
    let companions = placement.companions;
    for slot in &companions.copies {
        let name = slot.blob_name();
        if let Some(bytes) = source.blobs.get(name) {
            destination.blobs.insert(name.into(), bytes.clone());
        }
    }
    for (name, bytes) in &source.blobs {
        if name.starts_with("definition-revisions/") {
            destination.blobs.insert(name.clone(), bytes.clone());
        }
    }
    if let Some(payload) = &companions.assigned {
        let (id, bytes) = payload.contents();
        let name = blob_names::definition_archive_name(id).map_err(StateError::Other)?;
        if destination.blobs.contains_key(&name) {
            return Err(StateError::Other(
                "definition revision already exists".into(),
            ));
        }
        destination.blobs.insert(name, bytes.to_vec());
        resume_write_failure("snapshot")?;
        resume_write_failure("alias")?;
        destination
            .blobs
            .insert("definition.json".into(), bytes.to_vec());
    } else if let Some(bytes) = selected {
        destination
            .blobs
            .insert("definition.json".into(), bytes.clone());
    }
    Ok(())
}

#[derive(Debug, Clone)]
struct MemoryBacking {
    data: Arc<Mutex<MemoryData>>,
    writers: BlockingWriters,
}

#[derive(Debug, Clone)]
pub(crate) struct MemoryStore(
    Arc<Mutex<MemoryData>>,
    BlockingWriters,
    Arc<Mutex<Option<MemoryBacking>>>,
    Arc<PublicationGate<()>>,
);

impl Default for MemoryStore {
    fn default() -> Self {
        let store = Self::empty();
        store
            .0
            .lock()
            .unwrap()
            .blobs
            .insert(CHECKPOINT.into(), b"{}".to_vec());
        store
    }
}

impl MemoryStore {
    pub(super) fn empty() -> Self {
        let backing = MemoryBacking {
            data: Arc::default(),
            writers: BlockingWriters::default(),
        };
        Self(
            backing.data.clone(),
            backing.writers.clone(),
            Arc::new(Mutex::new(Some(backing))),
            Arc::new(PublicationGate::new(())),
        )
    }
}

fn namespace_conflict() -> StateError {
    StateError::Other("resume conflict: namespace changed while protected".into())
}

struct ObservedPrefix {
    slot: ReservedStream,
    end: u64,
    bytes: Vec<u8>,
}

fn bounded_prefix(data: &MemoryData, slot: ReservedStream, end: u64) -> Result<&[u8], StateError> {
    let name = history::journal_name(slot)?;
    let bytes = data
        .blobs
        .get(name)
        .ok_or_else(|| StateError::Io(std::io::Error::from(std::io::ErrorKind::NotFound)))?;
    let end = usize::try_from(end).unwrap_or(usize::MAX).min(bytes.len());
    Ok(&bytes[..end])
}

impl EditableCheckpoint for MemoryStore {
    fn read_snapshot(&self) -> Result<CheckpointSnapshot, StateError> {
        self.read_checkpoint()
    }

    fn begin_edit(&self) -> Result<Box<dyn ProtectedCheckpointEdit + '_>, StateError> {
        let data = self.0.lock().unwrap();
        let checkpoint = data.checkpoint()?;
        strict_checkpoint_text(checkpoint.bytes())?;
        Ok(Box::new(MemoryCheckpointEdit { data, checkpoint }))
    }
}

struct MemoryCheckpointEdit<'a> {
    data: MutexGuard<'a, MemoryData>,
    checkpoint: CheckpointSnapshot,
}

impl ProtectedCheckpointEdit for MemoryCheckpointEdit<'_> {
    fn snapshot(&self) -> &CheckpointSnapshot {
        &self.checkpoint
    }

    fn install(mut self: Box<Self>, bytes: &[u8]) -> Result<(), StateError> {
        serde_json::from_slice::<Map<String, Value>>(bytes)?;
        self.data.blobs.insert(CHECKPOINT.into(), bytes.to_vec());
        Ok(())
    }
}

impl PreparedNamespace for MemoryStore {
    fn begin_initialization(&self) -> Result<Box<dyn CheckpointInitialization + '_>, StateError> {
        Ok(Box::new(MemoryInitialization {
            data: self.0.lock().unwrap(),
        }))
    }
}

struct MemoryInitialization<'a> {
    data: MutexGuard<'a, MemoryData>,
}

impl CheckpointInitialization for MemoryInitialization<'_> {
    fn read_checkpoint(&self) -> Result<CheckpointSnapshot, StateError> {
        self.data.checkpoint()
    }

    fn install(mut self: Box<Self>, bytes: &[u8]) -> Result<(), StateError> {
        serde_json::from_slice::<Map<String, Value>>(bytes)?;
        self.data.blobs.insert(CHECKPOINT.into(), bytes.to_vec());
        Ok(())
    }
}

struct MemoryObservation<'a> {
    data: MutexGuard<'a, MemoryData>,
    checkpoint: CheckpointSnapshot,
}

impl CheckpointObservation for MemoryObservation<'_> {
    fn checkpoint(&self) -> &CheckpointSnapshot {
        &self.checkpoint
    }

    fn read_prefix(&self, slot: ReservedStream, end: u64) -> Result<Vec<u8>, StateError> {
        history::journal_name(slot)?;
        if end == 0 {
            return Ok(Vec::new());
        }
        Ok(bounded_prefix(&self.data, slot, end)?.to_vec())
    }
}

struct MemoryNamespace<'a> {
    store: &'a MemoryStore,
    checkpoint: CheckpointSnapshot,
    prefixes: Vec<ObservedPrefix>,
    _gate: OwnedMutexGuard<()>,
}

impl MemoryNamespace<'_> {
    fn validate(
        &self,
        selection: &Option<MemoryBacking>,
        data: &MemoryData,
    ) -> Result<(), StateError> {
        if !selection
            .as_ref()
            .is_some_and(|backing| Arc::ptr_eq(&backing.data, &self.store.0))
            || !self
                .checkpoint
                .version()
                .matches(data.blobs.get(CHECKPOINT).ok_or_else(namespace_conflict)?)
        {
            return Err(namespace_conflict());
        }
        for prefix in &self.prefixes {
            if !matches!(
                bounded_prefix(data, prefix.slot, prefix.end),
                Ok(bytes) if bytes == prefix.bytes
            ) {
                return Err(namespace_conflict());
            }
        }
        Ok(())
    }
}

#[async_trait::async_trait]
impl LockedNamespace for MemoryNamespace<'_> {
    fn read_checkpoint(&self) -> Result<CheckpointSnapshot, StateError> {
        Ok(self.checkpoint.clone())
    }

    fn read_prefix(&mut self, slot: ReservedStream, end: u64) -> Result<Vec<u8>, StateError> {
        history::journal_name(slot)?;
        if end == 0 {
            return Ok(Vec::new());
        }
        let selection = self.store.2.lock().unwrap();
        let data = self.store.0.lock().unwrap();
        self.validate(&selection, &data)?;
        let bytes = bounded_prefix(&data, slot, end)?.to_vec();
        if let Some(prior) = self.prefixes.iter_mut().find(|prefix| prefix.slot == slot) {
            if end > prior.end {
                prior.end = end;
                prior.bytes = bytes.clone();
            }
        } else {
            self.prefixes.push(ObservedPrefix {
                slot,
                end,
                bytes: bytes.clone(),
            });
        }
        Ok(bytes)
    }

    fn begin_successor<'a>(
        self: Box<Self>,
        selections: &'a [BindingSelection],
        checkpoint: &'a [u8],
        companions: &'a super::contracts::NamespaceCompanions,
    ) -> Result<SuccessorPublication<'a>, Box<dyn std::error::Error>>
    where
        Self: 'a,
    {
        Ok(SuccessorPublication::direct(Box::new(
            MemorySuccessorPlacement {
                namespace: self,
                selections,
                checkpoint,
                companions,
            },
        )))
    }
}

/// Original successor inputs and namespace gate stay together through predecessor
/// checking, copying, and selection. The post-check continuation requires the
/// checked token; selection is always locked before source data.
struct MemorySuccessorPlacement<'a> {
    namespace: Box<MemoryNamespace<'a>>,
    selections: &'a [BindingSelection],
    checkpoint: &'a [u8],
    companions: &'a super::contracts::NamespaceCompanions,
}

#[async_trait::async_trait]
impl SuccessorPlacement for MemorySuccessorPlacement<'_> {
    async fn promote(
        self: Box<Self>,
        authorization: PlacementAuthorization,
    ) -> Result<Box<dyn StateStore + Send + Sync>, Box<dyn std::error::Error>> {
        let namespace = &self.namespace;
        let mut selection = namespace.store.2.lock().unwrap();
        let source = namespace.store.0.lock().unwrap();
        namespace.validate(&selection, &source)?;
        serde_json::from_slice::<Map<String, Value>>(self.checkpoint)?;
        let data = prepare_memory_fork(&source, &self, authorization)?;
        let backing = MemoryBacking {
            data: Arc::new(Mutex::new(data)),
            writers: BlockingWriters::default(),
        };
        let successor = Box::new(MemoryStore(
            backing.data.clone(),
            backing.writers.clone(),
            namespace.store.2.clone(),
            namespace.store.3.clone(),
        ));
        *selection = Some(backing);
        Ok(successor)
    }
}

struct MemoryCheckpoint<'a> {
    data: MutexGuard<'a, MemoryData>,
    lease: &'a WriterLease,
    cancellation: &'a Option<CancellationToken>,
}

struct MemoryRegistry<'a> {
    data: MutexGuard<'a, MemoryData>,
    lease: &'a WriterLease,
}

impl LockedRegistry for MemoryRegistry<'_> {
    fn same_payload_slot(&self, existing: &str, placed: &str) -> bool {
        existing == placed
            || (existing.starts_with(BINARY_DATA_URI_PREFIX)
                && placed.starts_with(BINARY_DATA_URI_PREFIX))
    }

    fn install(
        mut self: Box<Self>,
        base: HashMap<String, String>,
        checkpoint: Option<Map<String, Value>>,
    ) -> Result<(), StateError> {
        let registry = super::encode_registry(base)?;
        let checkpoint = checkpoint.map(|map| serde_json::to_vec(&map)).transpose()?;
        check_writer(self.lease)?;
        self.data.blobs.insert(REGISTRY.into(), registry);
        if let Some(checkpoint) = checkpoint {
            self.data.blobs.insert(CHECKPOINT.into(), checkpoint);
        }
        Ok(())
    }
}

impl CheckpointDestination for MemoryStore {
    fn lock_registry<'a>(
        &'a self,
        lease: &'a WriterLease,
    ) -> Result<RegistryObservation<'a>, StateError> {
        let data = self.0.lock().unwrap();
        check_writer(lease)?;
        let base = read_base_registry(&data)?;
        let checkpoint = data.optional_checkpoint()?;
        Ok((base, checkpoint, Box::new(MemoryRegistry { data, lease })))
    }

    fn prepare<'a>(
        &'a self,
        sources: &[String],
        lease: &'a WriterLease,
        cancellation: &'a Option<CancellationToken>,
    ) -> Result<(Vec<String>, Box<dyn LockedCheckpoint + 'a>), StateError> {
        lease.check(cancellation)?;
        let mut destinations = Vec::with_capacity(sources.len());
        for source in sources {
            lease.check(cancellation)?;
            destinations.push(if is_file_artifact(source) {
                binary_data_uri(&std::fs::read(source)?)
            } else {
                source.clone()
            });
        }
        lease.check(cancellation)?;
        let data = self.0.lock().unwrap();
        Ok((
            destinations,
            Box::new(MemoryCheckpoint {
                data,
                lease,
                cancellation,
            }),
        ))
    }
}

impl LockedCheckpoint for MemoryCheckpoint<'_> {
    fn read_checkpoint(&self) -> Result<Map<String, Value>, StateError> {
        let checkpoint = self.data.checkpoint()?;
        strict_checkpoint_text(checkpoint.bytes())?;
        checkpoint.decode_object()
    }

    fn read_base_registry(&self) -> Result<HashMap<String, String>, StateError> {
        self.lease.check(self.cancellation)?;
        read_base_registry(&self.data)
    }

    fn install(
        mut self: Box<Self>,
        append: &CheckpointAppend,
        bytes: &[u8],
    ) -> Result<(), StateError> {
        serde_json::from_slice::<Map<String, Value>>(bytes)?;
        append.checked_end()?;
        let name = history::journal_name(append.stream())?;
        append_checkpoint_locked(&mut self.data, name, append)?;
        self.lease.check(self.cancellation)?;
        self.data.blobs.insert(CHECKPOINT.into(), bytes.to_vec());
        Ok(())
    }
}

struct MemoryStreamWriter {
    store: Arc<Mutex<MemoryData>>,
    name: String,
    pending: Vec<u8>,
}

impl Drop for MemoryStreamWriter {
    fn drop(&mut self) {
        self.store.lock().unwrap().stream_writers.remove(&self.name);
    }
}

#[async_trait::async_trait]
impl StreamWriter for MemoryStreamWriter {
    async fn write(&mut self, bytes: &[u8]) -> Result<(), StateError> {
        {
            let mut data = self.store.lock().unwrap();
            if let Some(prefix) = data.partial_stream_failure.take() {
                data.blobs
                    .entry(self.name.clone())
                    .or_default()
                    .extend_from_slice(&bytes[..prefix.min(bytes.len())]);
                data.stream_writes_blocked = true;
                return Err(StateError::Other(
                    "injected partial stream write failure".into(),
                ));
            }
            if data.stream_writes_blocked {
                return Err(StateError::Other("injected stream write outage".into()));
            }
        }
        let room = STREAM_PART_SIZE - self.pending.len();
        if bytes.len() < room {
            self.pending.extend_from_slice(bytes);
            return Ok(());
        }
        let (prefix, remainder) = bytes.split_at(room);
        self.pending.extend_from_slice(prefix);
        self.flush().await?;
        for chunk in remainder.chunks(STREAM_PART_SIZE) {
            self.pending.extend_from_slice(chunk);
            self.flush().await?;
        }
        Ok(())
    }

    async fn flush(&mut self) -> Result<(), StateError> {
        let pending = std::mem::take(&mut self.pending);
        self.store
            .lock()
            .unwrap()
            .blobs
            .entry(self.name.clone())
            .or_default()
            .extend_from_slice(&pending);
        Ok(())
    }

    async fn sync(&mut self) -> Result<(), StateError> {
        self.flush().await
    }

    async fn close(mut self: Box<Self>) -> Result<(), StateError> {
        self.flush().await
    }
}

pub(super) struct OpeningCandidate {
    store: MemoryStore,
    checkpoint: CheckpointSnapshot,
}

impl OpeningCandidate {
    pub(super) fn checkpoint(&self) -> &CheckpointSnapshot {
        &self.checkpoint
    }

    fn validate(
        &self,
        selection: &Option<MemoryBacking>,
        data: &MemoryData,
    ) -> Result<(), StateError> {
        if !selection
            .as_ref()
            .is_some_and(|backing| Arc::ptr_eq(&backing.data, &self.store.0))
            || !self
                .checkpoint
                .version()
                .matches(data.blobs.get(CHECKPOINT).ok_or_else(namespace_conflict)?)
        {
            return Err(namespace_conflict());
        }
        Ok(())
    }

    pub(super) fn into_store(self) -> Result<Box<dyn StateStore + Send + Sync>, StateError> {
        {
            let selection = self.store.2.lock().unwrap();
            let data = self.store.0.lock().unwrap();
            self.validate(&selection, &data)?;
        }
        Ok(Box::new(self.store))
    }
}

impl DeletionCandidate for OpeningCandidate {
    fn checkpoint(&self) -> &CheckpointSnapshot {
        &self.checkpoint
    }

    fn remove(self: Box<Self>) -> Result<(), StateError> {
        let mut selection = self.store.2.lock().unwrap();
        let data = self.store.0.lock().unwrap();
        self.validate(&selection, &data)?;
        selection.take();
        Ok(())
    }
}

impl MemoryStore {
    pub(super) fn opening_candidate(&self) -> Result<OpeningCandidate, StateError> {
        let selection = self.2.lock().unwrap();
        if !selection
            .as_ref()
            .is_some_and(|backing| Arc::ptr_eq(&backing.data, &self.0))
        {
            return Err(namespace_conflict());
        }
        let checkpoint = self.0.lock().unwrap().checkpoint()?;
        Ok(OpeningCandidate {
            store: self.clone(),
            checkpoint,
        })
    }

    pub(super) fn compete_on_next_replacement(&self, checkpoint: Map<String, Value>) {
        let mut data = self.0.lock().unwrap();
        data.replacement_attempts = Some(0);
        data.replacement_fault = Some(ReplacementFault::Competing(checkpoint));
    }

    pub(super) fn fail_after_next_replacement(&self) {
        let mut data = self.0.lock().unwrap();
        data.replacement_attempts = Some(0);
        data.replacement_fault = Some(ReplacementFault::Uncertain);
    }

    pub(super) fn replacement_attempts(&self) -> Option<usize> {
        self.0.lock().unwrap().replacement_attempts
    }

    pub(super) fn fresh_opener(&self) -> impl Fn() -> Option<Self> + Send + Sync + 'static {
        let selection = self.2.clone();
        let gate = self.3.clone();
        move || {
            let backing = selection.lock().unwrap().clone()?;
            Some(Self(
                backing.data,
                backing.writers,
                selection.clone(),
                gate.clone(),
            ))
        }
    }

    pub(super) fn fail_stream_write_after(&self, bytes: usize) {
        self.0.lock().unwrap().partial_stream_failure = Some(bytes);
    }

    pub(super) fn resume_stream_writes(&self) {
        self.0.lock().unwrap().stream_writes_blocked = false;
    }
}

#[async_trait::async_trait]
impl StateStore for MemoryStore {
    fn deletion_candidates(
        &self,
    ) -> Box<dyn Iterator<Item = Result<Box<dyn DeletionCandidate>, StateError>> + '_> {
        let candidate = self
            .opening_candidate()
            .map(|candidate| Box::new(candidate) as Box<dyn DeletionCandidate>);
        Box::new(std::iter::once(candidate))
    }

    async fn drain_writers(&self) {
        self.1.drain().await;
    }

    async fn reserve_checkpoint_writer(&self) -> Result<RegisteredCheckpointWriter, StateError> {
        Ok(self.1.reserve(Box::new(self.clone())).await)
    }
    fn observe_checkpoint(&self) -> Result<Box<dyn CheckpointObservation + '_>, StateError> {
        let data = self.0.lock().unwrap();
        let checkpoint = data.checkpoint()?;
        Ok(Box::new(MemoryObservation { data, checkpoint }))
    }
    fn read_checkpoint(&self) -> Result<CheckpointSnapshot, StateError> {
        self.0.lock().unwrap().checkpoint()
    }
    fn replace_checkpoint(
        &self,
        expected: &CheckpointVersion,
        replacement: &[u8],
    ) -> Result<CheckpointWrite, StateError> {
        let mut data = self.0.lock().unwrap();
        serde_json::from_slice::<Map<String, Value>>(replacement)?;
        let current = data.checkpoint()?;
        current.decode_object()?;
        if !expected.matches(current.bytes()) {
            return Ok(CheckpointWrite::Conflict);
        }
        data.blobs.insert(CHECKPOINT.into(), replacement.to_vec());
        Ok(CheckpointWrite::Applied)
    }
    fn replace_checkpoint_with_append(
        &self,
        expected: &CheckpointVersion,
        replacement: &[u8],
        append: &CheckpointAppend,
    ) -> Result<CheckpointWrite, StateError> {
        append.checked_end()?;
        let name = history::journal_name(append.stream())?;
        let mut data = self.0.lock().unwrap();
        serde_json::from_slice::<Map<String, Value>>(replacement)?;
        let current = data.checkpoint()?;
        current.decode_object()?;
        if !expected.matches(current.bytes()) {
            return Ok(CheckpointWrite::Conflict);
        }
        append_checkpoint_locked(&mut data, name, append)?;
        data.blobs.insert(CHECKPOINT.into(), replacement.to_vec());
        Ok(CheckpointWrite::Applied)
    }
    fn begin_durable_replacement<'a>(
        &'a self,
        replacement: &'a DurableCheckpointReplacement,
    ) -> Result<DurablePublication<'a>, StateError> {
        Ok(DurablePublication::direct(Box::new(
            MemoryDurablePlacement {
                store: self,
                replacement,
            },
        )))
    }
    fn begin_checkpoint_recovery(&self) -> Result<ProtectedRecovery<'_>, StateError> {
        Ok(ProtectedRecovery::clean())
    }
    fn read_blob(&self, name: &str) -> Result<Vec<u8>, StateError> {
        blob_names::validate_blob_name(name)?;
        self.0
            .lock()
            .unwrap()
            .blobs
            .get(name)
            .cloned()
            .ok_or_else(|| StateError::Io(std::io::Error::from(std::io::ErrorKind::NotFound)))
    }
    fn list_blobs(&self, prefix: &str) -> Result<Vec<String>, StateError> {
        super::blob_names::validate_blob_name(prefix)?;
        let mut names: Vec<_> = self
            .0
            .lock()
            .unwrap()
            .blobs
            .keys()
            .filter(|name| name.starts_with(prefix))
            .cloned()
            .collect();
        names.sort();
        Ok(names)
    }
    async fn append_stream(&self, name: &str) -> Result<Box<dyn StreamWriter>, StateError> {
        super::blob_names::validate_blob_write_name(name)?;
        let mut data = self.0.lock().unwrap();
        if !data.stream_writers.insert(name.to_owned()) {
            return Err(StateError::Other("stream already has a live writer".into()));
        }
        data.blobs.entry(name.to_owned()).or_default();
        Ok(Box::new(MemoryStreamWriter {
            store: self.0.clone(),
            name: name.to_owned(),
            pending: Vec::new(),
        }))
    }

    fn read_stream(
        &self,
        name: &str,
        range: std::ops::Range<u64>,
    ) -> Result<StreamChunk, StateError> {
        super::blob_names::validate_blob_name(name)?;
        let data = self.0.lock().unwrap();
        let bytes = data
            .blobs
            .get(name)
            .ok_or_else(|| StateError::Io(std::io::Error::from(std::io::ErrorKind::NotFound)))?;
        let len = bytes.len() as u64;
        let start = usize::try_from(range.start).unwrap_or(usize::MAX);
        let end = usize::try_from(range.end)
            .unwrap_or(usize::MAX)
            .min(bytes.len());
        let bytes = if start < end {
            bytes[start..end].to_vec()
        } else {
            Vec::new()
        };
        Ok(StreamChunk { len, bytes })
    }

    fn try_exists(&self, name: &str) -> Result<bool, StateError> {
        super::blob_names::validate_blob_name(name)?;
        Ok(self.0.lock().unwrap().blobs.contains_key(name))
    }

    fn state_uri_display(&self) -> String {
        format!("memory-state:{:p}", Arc::as_ptr(&self.0))
    }

    fn artifact_uri_display(&self) -> String {
        format!("memory-artifacts:{:p}", Arc::as_ptr(&self.0))
    }

    fn blob_uri_display(&self, name: &str) -> String {
        format!("memory-blob:{:p}/{name}", Arc::as_ptr(&self.0))
    }
    fn publish_blob_if_absent(&self, name: &str, bytes: &[u8]) -> Result<bool, StateError> {
        blob_names::validate_blob_write_name(name)?;
        let mut data = self.0.lock().unwrap();
        if data.blobs.contains_key(name) {
            return Ok(false);
        }
        data.blobs.insert(name.to_owned(), bytes.to_vec());
        Ok(true)
    }
    fn delete_blob(&self, name: &str) -> Result<(), StateError> {
        blob_names::validate_blob_write_name(name)?;
        self.0.lock().unwrap().blobs.remove(name);
        Ok(())
    }
    async fn replace_checkpoint_with_replacements(
        &self,
        expected: CheckpointVersion,
        replacement: Vec<u8>,
        replacements: Vec<CheckpointReplacement>,
    ) -> Result<CheckpointWrite, StateError> {
        let shared = self.0.clone();
        self.1
            .run(move |lease| {
                let mut data = shared.lock().unwrap();
                check_writer(lease)?;
                validate_replacements(&replacements)?;
                serde_json::from_slice::<Map<String, Value>>(&replacement)?;
                if let Some(attempts) = &mut data.replacement_attempts {
                    *attempts += 1;
                }
                let fault = data.replacement_fault.take();
                let uncertain = matches!(fault, Some(ReplacementFault::Uncertain));
                if let Some(ReplacementFault::Competing(checkpoint)) = fault {
                    let bytes = serde_json::to_vec(&checkpoint)?;
                    data.blobs.insert(CHECKPOINT.into(), bytes);
                }
                let current = data.checkpoint()?;
                current.decode_object()?;
                if !expected.matches(current.bytes()) {
                    return Ok(CheckpointWrite::Conflict);
                }
                for companion in replacements {
                    let name = replacement_blob_name(companion.blob())?;
                    data.blobs.insert(name.into(), companion.bytes().to_vec());
                }
                data.blobs.insert(CHECKPOINT.into(), replacement.to_vec());
                if uncertain {
                    return Err(StateError::Other(
                        "injected uncertain replacement durability".into(),
                    ));
                }
                Ok(CheckpointWrite::Applied)
            })
            .await
    }
    async fn lookup_inputs(&self) -> BindingInputs {
        let data = self.0.lock().unwrap();
        let base = read_base_registry(&data).unwrap_or_else(|error| {
            log::error!(
                "failed to parse registry.json in memory: {error} — starting with empty registry"
            );
            HashMap::new()
        });
        (
            base,
            data.optional_checkpoint().unwrap_or_else(|error| {
                log::error!("failed to parse state.json in memory: {error}");
                Map::new()
            }),
        )
    }

    async fn checked_binding_inputs(&self) -> Result<BindingInputs, StateError> {
        let data = self.0.lock().unwrap();
        Ok((read_base_registry(&data)?, data.optional_checkpoint()?))
    }

    async fn observe_payload(&self) -> Result<PayloadObservation<'_>, StateError> {
        Ok(PayloadObservation::new(self.lookup_inputs().await, self))
    }

    async fn observe_file_metadata(
        &self,
    ) -> Result<MetadataObservation<'_>, Box<dyn std::error::Error>> {
        Ok(MetadataObservation::new(
            self.checked_binding_inputs().await?,
            self,
        ))
    }

    async fn place_bytes(
        &self,
        _uri: &Uri,
        bytes: &[u8],
    ) -> Result<String, Box<dyn std::error::Error>> {
        Ok(binary_data_uri(bytes))
    }
    async fn begin_namespace(&self) -> Result<ProtectedNamespace<'_>, StateError> {
        let gate = self.3.clone().lock_owned().await;
        let checkpoint = {
            let selection = self.2.lock().unwrap();
            if !selection
                .as_ref()
                .is_some_and(|backing| Arc::ptr_eq(&backing.data, &self.0))
            {
                return Err(namespace_conflict());
            }
            self.0.lock().unwrap().checkpoint()?
        };
        Ok(ProtectedNamespace::ready(Box::new(MemoryNamespace {
            store: self,
            checkpoint,
            prefixes: Vec::new(),
            _gate: gate,
        })))
    }

    async fn observe_binding_source(
        &self,
        name: &str,
        remove_blob: &str,
    ) -> Result<super::contracts::BindingSource, Box<dyn std::error::Error>> {
        super::validate_gremlin_id_format(name)?;
        blob_names::validate_blob_write_name(remove_blob)?;
        let (base, checkpoint) = {
            let data = self.0.lock().unwrap();
            (read_base_registry(&data)?, data.optional_checkpoint()?)
        };
        Ok(super::contracts::BindingSource::new(
            base,
            checkpoint,
            Box::new(MemoryBindingStage {
                remove_blob: remove_blob.to_owned(),
            }),
        ))
    }
}

/// Retains the exact replacement and backing through predecessor checking and
/// installation. The installer requires a checked token and retains both guards,
/// acquiring selection protection before data protection.
struct MemoryDurablePlacement<'a> {
    store: &'a MemoryStore,
    replacement: &'a DurableCheckpointReplacement,
}

impl<'a> DurablePlacement<'a> for MemoryDurablePlacement<'a> {
    fn install(
        self: Box<Self>,
        authorization: PlacementAuthorization,
    ) -> Result<DurableInstall<'a>, StateError> {
        let store = self.store;
        let replacement = self.replacement;
        let selection = store.2.lock().unwrap();
        if !selection
            .as_ref()
            .is_some_and(|backing| Arc::ptr_eq(&backing.data, &store.0))
        {
            return Ok(DurableInstall::Written(CheckpointWrite::Conflict));
        }
        let data = store.0.lock().unwrap();
        let current = data.checkpoint()?;
        current.decode_object()?;
        serde_json::from_slice::<Map<String, Value>>(replacement.checkpoint())?;
        if !replacement.expected().matches(current.bytes()) {
            return Ok(DurableInstall::Written(CheckpointWrite::Conflict));
        }
        let decision = authorization
            .decide(replacement.protected_input(), AliasEvidence::DeferredProbe)
            .map_err(StateError::Other)?;
        let checked = match decision {
            PredecessorDecision::Probe(pending) => pending
                .observe(data.blobs.contains_key("definition.json"))
                .map_err(StateError::Other)?,
            PredecessorDecision::Archive(request) => {
                let name = blob_names::definition_archive_name(request.key())
                    .map_err(StateError::Other)?;
                let lookup = data.blobs.contains_key(&name).then_some(()).ok_or_else(|| {
                    StateError::Other(
                        "failed to read predecessor definition: selected archive is missing".into(),
                    )
                });
                let (checked, ()) = request.checked(lookup)?;
                checked
            }
            PredecessorDecision::Accepted(checked) => checked,
        };
        (*self).install_checked(selection, data, checked)
    }
}

impl<'a> MemoryDurablePlacement<'a> {
    fn install_checked(
        self,
        _selection: MutexGuard<'_, Option<MemoryBacking>>,
        mut data: MutexGuard<'_, MemoryData>,
        checked: CheckedPredecessor<'_>,
    ) -> Result<DurableInstall<'a>, StateError> {
        checked
            .consume(self.replacement.protected_input())
            .map_err(StateError::Other)?;
        let replacement = self.replacement;
        let archive = replacement
            .payload()
            .map(|payload| {
                let (id, bytes) = payload.contents();
                let name = blob_names::definition_archive_name(id).map_err(StateError::Other)?;
                if data.blobs.contains_key(&name) {
                    return Err(StateError::Other(
                        "definition revision already exists".into(),
                    ));
                }
                Ok((name, bytes))
            })
            .transpose()?;
        if archive.is_some() {
            resume_write_failure("snapshot")?;
        }
        resume_write_failure("metadata")?;
        if replacement.deletion().is_some() {
            resume_write_failure("terminal-marker")?;
            resume_write_failure("terminal-marker-sync")?;
        }
        if let Some((name, bytes)) = archive {
            data.blobs.insert(name, bytes.to_vec());
            data.blobs.insert("definition.json".into(), bytes.to_vec());
        }
        data.blobs
            .insert(CHECKPOINT.into(), replacement.checkpoint().to_vec());
        if replacement.deletion().is_some() {
            data.blobs
                .remove(super::contracts::MarkerSlot::SLOT_0.blob_name());
        }
        Ok(DurableInstall::Written(CheckpointWrite::Applied))
    }
}

struct MemoryBindingStage {
    remove_blob: String,
}

#[async_trait::async_trait]
impl super::contracts::BindingStage for MemoryBindingStage {
    async fn stage(
        self: Box<Self>,
        bindings: HashMap<String, String>,
    ) -> Result<StagedBindingNamespace, Box<dyn std::error::Error>> {
        let destination = MemoryStore::empty();
        destination.delete_blob(&self.remove_blob)?;
        let writer = destination.reserve_checkpoint_writer().await?;
        Ok(StagedBindingNamespace::new(
            bindings,
            writer,
            Box::new(destination),
        ))
    }
}

#[async_trait::async_trait]
impl PayloadAccess for MemoryStore {
    async fn read_payload(
        &self,
        key: &str,
        binding: &str,
    ) -> Result<Vec<u8>, Box<dyn std::error::Error>> {
        if let Some(payload) = binding.strip_prefix(BINARY_DATA_URI_PREFIX) {
            return Ok(decode_binary_data_uri(payload)?);
        }
        super::artifacts::read_bound_path_bytes(key, binding).await
    }

    async fn copy_payload(
        &self,
        binding: &str,
        destination: &Path,
    ) -> Result<(), Box<dyn std::error::Error>> {
        if let Some(payload) = binding.strip_prefix(BINARY_DATA_URI_PREFIX) {
            let bytes = decode_binary_data_uri(payload)?;
            tokio::fs::write(destination, bytes).await?;
        } else {
            tokio::fs::copy(binding, destination).await?;
        }
        Ok(())
    }
}

#[async_trait::async_trait]
impl FileMetadataAccess for MemoryStore {
    async fn regular_files(
        &self,
        keys: &[String],
        selected: &HashMap<String, String>,
    ) -> Result<std::collections::HashSet<String>, Box<dyn std::error::Error>> {
        let files = selected
            .iter()
            .filter(|(_, binding)| !binding.starts_with(BINARY_DATA_URI_PREFIX))
            .map(|(key, binding)| (key.clone(), binding.clone()))
            .collect();
        super::artifacts::bound_regular_files(keys, &files).await
    }
}

#[cfg(test)]
mod deletion_tests {
    use super::*;

    #[tokio::test]
    async fn opening_observes_without_acquiring_the_publication_gate() {
        let memory = MemoryStore::default();
        let _busy = crate::executor::gremlin::Gremlin::acquire_namespace(&memory)
            .await
            .unwrap();
        let candidate = memory.opening_candidate().unwrap();
        assert_eq!(candidate.checkpoint().bytes(), b"{}");
        assert!(candidate.into_store().is_ok());
    }
}
