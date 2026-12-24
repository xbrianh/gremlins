//! Filesystem-backed state storage and attempt lifecycle.
use super::blob_names::{replacement_blob_name, validate_blob_name, validate_blob_write_name};
use super::contracts::{
    check_writer, BindingInputs, BlockingWriters, FileMetadataAccess, MetadataObservation,
    PayloadAccess, PayloadObservation, WriterLease,
};
use super::contracts::{
    validate_replacements, BindingSelection, CheckpointAppend, CheckpointInitialization,
    CheckpointObservation, CheckpointReplacement, CheckpointSnapshot, CheckpointVersion,
    CheckpointWrite, DurableCheckpointReplacement, DurableWrite, LockedNamespace,
    NamespaceCompanions, PendingRecovery, RecoverySettlement, RegisteredCheckpointWriter,
    ReservedStream, StateError, StateStore, StreamChunk, StreamWriter,
};
use super::contracts::{DeletionCandidate, EditableCheckpoint, ProtectedCheckpointEdit};
use super::durable::{
    acquire_lock, attempt_dir_path, copy_dir_sync, durable_replace, durable_replace_private,
    strip_attempt_suffix, RemoveOnDrop,
};
use super::durable::{acquire_lock_async, resume_write_failure};
#[cfg(test)]
use super::durable::{blob_fault, BlobFault, BlobOperation};
use super::durable::{rand_hex, sync_blob_directory, sync_open_blob_directory};
use super::{history, resume};
use crate::artifacts::uri::Uri;
use serde_json::{Map, Value};
use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;

fn cleanup_replacement_temps(root: &Path) -> Result<(), StateError> {
    let destinations = [
        "state.json",
        replacement_blob_name(super::contracts::ReservedBlob::SLOT_0)?,
        replacement_blob_name(super::contracts::ReservedBlob::SLOT_1)?,
    ];
    for entry in std::fs::read_dir(root)? {
        let entry = entry?;
        let name = entry.file_name();
        let Some(name) = name.to_str() else { continue };
        let random = destinations.iter().find_map(|destination| {
            let stem = Path::new(destination).file_stem()?.to_str()?;
            name.strip_prefix(stem)?
                .strip_prefix('.')?
                .strip_suffix(".tmp")
        });
        if random.is_some_and(|random| {
            random.len() == 24 && random.bytes().all(|b| b.is_ascii_hexdigit())
        }) {
            std::fs::remove_file(entry.path())?;
        }
    }
    Ok(())
}

fn checkpoint_matches(
    path: &Path,
    expected: &CheckpointVersion,
    replacement: &[u8],
) -> Result<bool, StateError> {
    let _: Map<String, Value> = serde_json::from_slice(replacement)?;
    let current = std::fs::read(path)?;
    let _: Map<String, Value> = serde_json::from_slice(&current)?;
    Ok(expected.matches(&current))
}

fn replace_checkpoint_locked(
    root: &StateRoot,
    lease: &WriterLease,
    expected: &CheckpointVersion,
    replacement: &[u8],
    replacements: &[CheckpointReplacement],
) -> Result<CheckpointWrite, StateError> {
    let sf = root.path().join("state.json");
    let _lock = acquire_lock(&sf)?;
    check_writer(lease)?;
    validate_replacements(replacements)?;
    if !checkpoint_matches(&sf, expected, replacement)? {
        return Ok(CheckpointWrite::Conflict);
    }
    cleanup_replacement_temps(root.path())?;
    for companion in replacements {
        let name = replacement_blob_name(companion.blob())?;
        durable_replace(&root.path().join(name), companion.bytes())?;
    }
    durable_replace(&sf, replacement)?;
    Ok(CheckpointWrite::Applied)
}

// ---------------------------------------------------------------------------
// StateRoot — backing ownership and lifecycle
// ---------------------------------------------------------------------------

#[derive(Clone)]
pub(super) enum StateRoot {
    Path(PathBuf),
    Temp(Arc<tempfile::TempDir>),
}

impl StateRoot {
    pub(super) fn path(&self) -> &Path {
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

#[derive(Debug, Clone)]
pub(crate) struct FileSystemStateStore {
    pub(super) writers: BlockingWriters,
    pub(super) root: StateRoot,
    family: Option<String>,
}

impl FileSystemStateStore {
    pub(super) async fn registry_text(&self) -> std::io::Result<String> {
        tokio::fs::read_to_string(self.registry_path()).await
    }

    pub(super) async fn optional_registry_by_path(
        &self,
    ) -> std::io::Result<Option<std::collections::HashMap<String, String>>> {
        match tokio::fs::read_to_string(self.registry_path()).await {
            Ok(content) => serde_json::from_str(&content).map(Some).map_err(|_| {
                std::io::Error::new(
                    std::io::ErrorKind::InvalidData,
                    "artifact registry is corrupt",
                )
            }),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                match tokio::fs::symlink_metadata(self.registry_path()).await {
                    Err(missing) if missing.kind() == std::io::ErrorKind::NotFound => {
                        tokio::fs::metadata(self.root_dir()).await?;
                        Ok(None)
                    }
                    Err(other) => Err(other),
                    Ok(_) => Err(error),
                }
            }
            Err(error) => Err(error),
        }
    }

    pub(super) fn optional_checkpoint(&self) -> std::io::Result<Option<Vec<u8>>> {
        super::durable::read_optional_bytes(&self.state_file())
    }

    pub(super) fn state_file(&self) -> PathBuf {
        self.root.path().join("state.json")
    }

    /// Apply a prepared append while the caller holds this backing's checkpoint writer lock.
    pub(super) fn append_checkpoint_locked(
        &self,
        append: &CheckpointAppend,
    ) -> Result<(), StateError> {
        let name = history::journal_name(append.stream())?;
        super::durable::durable_append(&self.state_file().with_file_name(name), append)
    }

    pub(super) fn registry_path(&self) -> PathBuf {
        self.root.path().join(super::blob_names::REGISTRY)
    }

    /// Provision storage and exclusively install exactly the supplied checkpoint.
    /// Backend selection and fixed creator fixtures own construction; callers use contracts.
    /// Existing attempt-one storage is reused without reading or merging its checkpoint.
    pub(crate) fn create(
        gremlin_id: &str,
        initial: &Map<String, Value>,
        ephemeral: bool,
    ) -> Result<Self, StateError> {
        super::validate_namespace_key(gremlin_id)?;
        let root = if ephemeral {
            StateRoot::Temp(Arc::new(tempfile::TempDir::new()?))
        } else {
            StateRoot::Path(attempt_dir_path(gremlin_id, 1))
        };
        std::fs::create_dir_all(root.path())?;
        std::fs::create_dir_all(root.path().join("artifacts"))?;
        let store = Self {
            writers: Default::default(),
            family: (!ephemeral).then(|| gremlin_id.to_owned()),
            root,
        };
        let initialization = store.begin_initialization()?;
        initialization.install(&serde_json::to_vec(initial)?)?;
        Ok(store)
    }

    pub(super) fn checkpoint_edit(path: PathBuf) -> Option<Box<dyn EditableCheckpoint>> {
        let store = Self {
            writers: Default::default(),
            root: StateRoot::Path(path),
            family: None,
        };
        store.into_checkpoint_edit()
    }

    pub(super) fn into_checkpoint_edit(self) -> Option<Box<dyn EditableCheckpoint>> {
        self.state_file()
            .is_file()
            .then(|| Box::new(self) as Box<dyn EditableCheckpoint>)
    }

    /// A private temporary backing seeded with `{}`, removed with its last clone.
    #[cfg(test)]
    pub(super) fn temporary() -> Self {
        Self::create("temporary", &Map::new(), true).expect("temporary state store")
    }

    /// Open an explicit backing for internal storage tests.
    #[cfg(test)]
    pub(super) fn from_path(state_dir: PathBuf) -> Self {
        Self::selected(state_dir, None)
    }

    pub(super) fn selected(path: PathBuf, family: Option<String>) -> Self {
        Self {
            writers: Default::default(),
            root: StateRoot::Path(path),
            family,
        }
    }

    fn hidden_fork(&self, destination: &Path) -> Result<Self, StateError> {
        let parent = destination.parent().ok_or_else(|| {
            std::io::Error::new(std::io::ErrorKind::InvalidInput, "attempt has no parent")
        })?;
        let physical_parent = std::fs::canonicalize(parent)?;
        let temporary = tempfile::Builder::new()
            .prefix(".fork-to-stage-")
            .tempdir_in(physical_parent)?;
        Ok(Self {
            writers: self.writers.clone(),
            root: StateRoot::Temp(Arc::new(temporary)),
            family: None,
        })
    }

    /// The store's root (state) directory.
    ///
    /// Original physical root spelling for storage operations and internal evidence.
    /// Display paths are supplied through the backend-neutral storage contract.
    pub(super) fn root_dir(&self) -> &Path {
        self.root.path()
    }

    /// The numeric attempt suffix of this store's directory, if present.
    fn attempt_number(&self) -> Option<u32> {
        let name = self.root.path().file_name()?.to_string_lossy();
        let (_, suffix) = name.rsplit_once('-')?;
        suffix.parse().ok()
    }
}

#[async_trait::async_trait]
impl StateStore for FileSystemStateStore {
    fn begin_initialization(&self) -> Result<Box<dyn CheckpointInitialization + '_>, StateError> {
        Ok(Box::new(FileSystemInitialization {
            store: self,
            _lock: acquire_lock(&self.state_file())?,
        }))
    }
    async fn append_stream(&self, name: &str) -> Result<Box<dyn StreamWriter>, StateError> {
        validate_blob_write_name(name)?;
        let root = self.root.path().to_owned();
        let owner = match &self.root {
            StateRoot::Temp(owner) => Some(owner.clone()),
            StateRoot::Path(_) => None,
        };
        let name = name.to_owned();
        let writers = self.writers.clone();
        let writer = self
            .writers
            .run(move |lease| {
                check_writer(lease)?;
                let path = root.join(&name);
                super::streams::AppendWriter::new_owned(path, root, writers, owner)
            })
            .await?;
        Ok(Box::new(writer))
    }

    fn read_stream(
        &self,
        name: &str,
        range: std::ops::Range<u64>,
    ) -> Result<StreamChunk, StateError> {
        validate_blob_name(name)?;
        super::streams::read(self.root.path().join(name), range)
    }

    async fn drain_writers(&self) {
        #[cfg(test)]
        super::resume_history_fixture::observe_drain(self.root.path());
        self.writers.drain().await;
    }

    async fn reserve_checkpoint_writer(&self) -> Result<RegisteredCheckpointWriter, StateError> {
        let destination = Self {
            root: self.root.clone(),
            family: self.family.clone(),
            writers: self.writers.clone(),
        };
        Ok(self.writers.reserve(Box::new(destination)).await)
    }

    fn read_checkpoint(&self) -> Result<CheckpointSnapshot, StateError> {
        Ok(CheckpointSnapshot::from_bytes(std::fs::read(
            self.state_file(),
        )?))
    }

    fn replace_checkpoint(
        &self,
        expected: &CheckpointVersion,
        replacement: &[u8],
    ) -> Result<CheckpointWrite, StateError> {
        let path = self.state_file();
        let _lock = acquire_lock(&path)?;
        if !checkpoint_matches(&path, expected, replacement)? {
            return Ok(CheckpointWrite::Conflict);
        }
        #[cfg(test)]
        super::resume_history_fixture::observe_checkpoint(self.root.path(), replacement)?;
        durable_replace(&path, replacement)?;
        Ok(CheckpointWrite::Applied)
    }

    fn replace_checkpoint_with_append(
        &self,
        expected: &CheckpointVersion,
        replacement: &[u8],
        append: &CheckpointAppend,
    ) -> Result<CheckpointWrite, StateError> {
        append.checked_end()?;
        history::journal_name(append.stream())?;
        let path = self.state_file();
        let _lock = acquire_lock(&path)?;
        if !checkpoint_matches(&path, expected, replacement)? {
            return Ok(CheckpointWrite::Conflict);
        }
        self.append_checkpoint_locked(append)?;
        durable_replace(&path, replacement)?;
        Ok(CheckpointWrite::Applied)
    }

    fn observe_checkpoint(&self) -> Result<Box<dyn CheckpointObservation + '_>, StateError> {
        Ok(Box::new(FileSystemObservation {
            source: self,
            checkpoint: self.read_checkpoint()?,
        }))
    }

    fn replace_checkpoint_durably(
        &self,
        replacement: &DurableCheckpointReplacement,
    ) -> Result<DurableWrite, StateError> {
        resume::replace_durably(self.root.path(), replacement)
    }

    fn read_recovery(&self) -> Result<Option<PendingRecovery>, StateError> {
        resume::read_recovery(self.root.path())
    }

    fn settle_recovery(&self, settlement: RecoverySettlement) -> Result<(), StateError> {
        resume::settle_recovery(self.root.path(), settlement)
    }

    fn read_blob(&self, name: &str) -> Result<Vec<u8>, StateError> {
        validate_blob_name(name)?;
        Ok(std::fs::read(self.root.path().join(name))?)
    }

    fn list_blobs(&self, prefix: &str) -> Result<Vec<String>, StateError> {
        validate_blob_name(prefix)?;
        let mut names = Vec::new();
        collect_blob_names(self.root.path(), "", prefix, &mut names)?;
        names.sort();
        Ok(names)
    }

    fn try_exists(&self, name: &str) -> Result<bool, StateError> {
        validate_blob_name(name)?;
        Ok(self.root.path().join(name).try_exists()?)
    }

    fn publish_blob_if_absent(&self, name: &str, bytes: &[u8]) -> Result<bool, StateError> {
        use std::io::Write;
        validate_blob_write_name(name)?;
        #[cfg(test)]
        super::resume_history_fixture::observe_publication(self.root.path(), name)?;
        let path = self.root.path().join(name);
        let parent = path
            .parent()
            .ok_or_else(|| StateError::Other("blob has no parent".into()))?;
        std::fs::create_dir_all(parent)?;
        let relative_parent = parent
            .strip_prefix(self.root.path())
            .map_err(|_| StateError::Other("blob parent is outside backing root".into()))?;
        let mut containing = PathBuf::new();
        // Include existing links: another creator may not have synced them yet.
        for component in relative_parent.components() {
            sync_blob_directory(
                self.root.path(),
                &containing,
                #[cfg(test)]
                BlobOperation::Prepare,
            )?;
            containing.push(component);
        }
        let (mut file, cleanup, tmp) = loop {
            let tmp = parent.join(format!(".blob_..{}.tmp", rand_hex(16)));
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
        #[cfg(test)]
        blob_fault(BlobFault::BeforeLink)?;
        match std::fs::hard_link(&tmp, &path) {
            Ok(()) => {
                drop(cleanup);
                sync_blob_directory(
                    self.root.path(),
                    relative_parent,
                    #[cfg(test)]
                    BlobOperation::Publish,
                )?;
                Ok(true)
            }
            Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => Ok(false),
            Err(error) => Err(error.into()),
        }
    }

    fn delete_blob(&self, name: &str) -> Result<(), StateError> {
        validate_blob_write_name(name)?;
        let path = self.root.path().join(name);
        let parent = path
            .parent()
            .ok_or_else(|| StateError::Other("blob has no parent".into()))?;
        let absent = match std::fs::remove_file(&path) {
            Ok(()) => false,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => true,
            Err(error) => return Err(error.into()),
        };
        let relative_parent = parent
            .strip_prefix(self.root.path())
            .map_err(|_| StateError::Other("blob parent is outside backing root".into()))?;
        let directory = match std::fs::File::open(parent) {
            Ok(directory) => directory,
            Err(error) if absent && error.kind() == std::io::ErrorKind::NotFound => return Ok(()),
            Err(error) => return Err(error.into()),
        };
        sync_open_blob_directory(
            &directory,
            relative_parent,
            #[cfg(test)]
            BlobOperation::Delete,
        )?;
        Ok(())
    }

    async fn replace_checkpoint_with_replacements(
        &self,
        expected: CheckpointVersion,
        replacement: Vec<u8>,
        replacements: Vec<CheckpointReplacement>,
    ) -> Result<CheckpointWrite, StateError> {
        let root = self.root.clone();
        self.writers
            .run(move |lease| {
                replace_checkpoint_locked(&root, lease, &expected, &replacement, &replacements)
            })
            .await
    }

    // --- artifact methods ---

    async fn lookup_inputs(&self) -> BindingInputs {
        let base = self.forgiving_base_registry().await;
        let checkpoint = self
            .read_checkpoint()
            .and_then(|snapshot| snapshot.decode_object())
            .unwrap_or_default();
        (base, checkpoint)
    }

    async fn checked_binding_inputs(&self) -> Result<BindingInputs, StateError> {
        self.read_binding_source().await
    }

    async fn observe_payload(&self) -> Result<PayloadObservation<'_>, StateError> {
        Ok(PayloadObservation::new(self.lookup_inputs().await, self))
    }

    async fn observe_file_metadata(
        &self,
    ) -> Result<MetadataObservation<'_>, Box<dyn std::error::Error>> {
        let base = self.read_base_registry_strict().await?;
        let checkpoint = self
            .read_checkpoint()
            .and_then(|snapshot| snapshot.decode_object())
            .unwrap_or_default();
        Ok(MetadataObservation::new((base, checkpoint), self))
    }

    async fn place_bytes(
        &self,
        uri: &Uri,
        bytes: &[u8],
    ) -> Result<String, Box<dyn std::error::Error>> {
        self.place_bytes(uri, bytes).await
    }

    async fn place_file(
        &self,
        uri: &Uri,
        source: &Path,
    ) -> Result<String, Box<dyn std::error::Error>> {
        self.place_file(uri, source).await
    }

    async fn stage_binding_namespace(
        &self,
        name: &str,
        remove_blob: &str,
        bindings: HashMap<String, String>,
    ) -> Result<super::contracts::StagedBindingNamespace, Box<dyn std::error::Error>> {
        super::validate_namespace_key(name)?;
        validate_blob_write_name(remove_blob)?;
        let source = Self {
            root: self.root.clone(),
            family: self.family.clone(),
            writers: self.writers.clone(),
        };
        let name = name.to_owned();
        let remove_blob = remove_blob.to_owned();
        let writers = source.writers.clone();
        let (source, mut child) = writers
            .run(move |lease| {
                let root = if source.root.is_temp() {
                    StateRoot::Temp(Arc::new(tempfile::TempDir::new()?))
                } else {
                    let destination = attempt_dir_path(&name, 1);
                    reject_source_alias(source.root.path(), &destination)?;
                    StateRoot::Path(destination)
                };
                check_writer(lease)?;
                #[cfg(test)]
                let copy_observation = super::parallel_fixture::pause_staging_copy(root.path());
                std::fs::create_dir_all(root.path())?;
                let child = FileSystemStateStore {
                    writers: source.writers.clone(),
                    family: (!root.is_temp()).then(|| name.clone()),
                    root,
                };
                child.delete_blob(&remove_blob)?;
                let parent_ad = source.artifact_dir();
                let child_ad = child.artifact_dir();
                std::fs::create_dir_all(&child_ad)?;
                if parent_ad.is_dir() {
                    copy_dir_sync(&parent_ad, &child_ad)?;
                }
                #[cfg(test)]
                if let Some(observation) = copy_observation {
                    observation.completed(&child_ad.join("keep.bin"))?;
                }
                Ok((source, child))
            })
            .await?;
        let bindings = source.seed_binding_registry(&child, bindings)?;
        let writer = child.reserve_checkpoint_writer().await?;
        child.writers = Default::default();
        Ok(super::contracts::StagedBindingNamespace::new(
            bindings,
            writer,
            Box::new(child),
        ))
    }

    async fn lock_namespace(&self) -> Result<Box<dyn LockedNamespace + '_>, StateError> {
        let lock = acquire_lock_async(&self.state_file(), Arc::new(self.root.clone())).await?;
        let checkpoint = self.read_checkpoint()?;
        Ok(Box::new(FileSystemNamespace {
            source: self,
            _lock: lock,
            checkpoint,
        }))
    }

    fn deletion_candidates(
        &self,
    ) -> Box<dyn Iterator<Item = Result<Box<dyn DeletionCandidate>, StateError>> + '_> {
        self.deletions()
    }

    fn state_uri_display(&self) -> String {
        self.root.path().display().to_string()
    }

    fn artifact_uri_display(&self) -> String {
        self.artifact_dir().display().to_string()
    }

    fn blob_uri_display(&self, name: &str) -> String {
        self.root.path().join(name).display().to_string()
    }
}

impl EditableCheckpoint for FileSystemStateStore {
    fn read_snapshot(&self) -> Result<CheckpointSnapshot, StateError> {
        self.read_checkpoint()
    }

    fn begin_edit(&self) -> Result<Box<dyn ProtectedCheckpointEdit + '_>, StateError> {
        let path = self.state_file();
        let lock = acquire_lock(&path)?;
        let bytes = std::fs::read_to_string(&path)?.into_bytes();
        Ok(Box::new(FileSystemCheckpointEdit {
            path,
            _lock: lock,
            checkpoint: CheckpointSnapshot::from_bytes(bytes),
        }))
    }
}

struct FileSystemCheckpointEdit {
    path: PathBuf,
    _lock: std::fs::File,
    checkpoint: CheckpointSnapshot,
}

impl ProtectedCheckpointEdit for FileSystemCheckpointEdit {
    fn snapshot(&self) -> &CheckpointSnapshot {
        &self.checkpoint
    }

    fn install(self: Box<Self>, bytes: &[u8]) -> Result<(), StateError> {
        let _: Map<String, Value> = serde_json::from_slice(bytes)?;
        super::durable::atomic_write_bytes(&self.path, bytes)
    }
}

struct FileSystemInitialization<'a> {
    store: &'a FileSystemStateStore,
    _lock: std::fs::File,
}

impl CheckpointInitialization for FileSystemInitialization<'_> {
    fn read_checkpoint(&self) -> Result<CheckpointSnapshot, StateError> {
        self.store.read_checkpoint()
    }

    fn install(self: Box<Self>, bytes: &[u8]) -> Result<(), StateError> {
        let _: Map<String, Value> = serde_json::from_slice(bytes)?;
        durable_replace(&self.store.state_file(), bytes)
    }
}

struct FileSystemObservation<'a> {
    source: &'a FileSystemStateStore,
    checkpoint: CheckpointSnapshot,
}

impl CheckpointObservation for FileSystemObservation<'_> {
    fn checkpoint(&self) -> &CheckpointSnapshot {
        &self.checkpoint
    }

    fn read_prefix(&self, slot: ReservedStream, end: u64) -> Result<Vec<u8>, StateError> {
        let name = history::journal_name(slot)?;
        if end == 0 {
            return Ok(Vec::new());
        }
        Ok(self.source.read_stream(name, 0..end)?.bytes)
    }
}

/// One source's physical exclusion, retained through staging and final selection.
struct FileSystemNamespace<'a> {
    source: &'a FileSystemStateStore,
    _lock: std::fs::File,
    checkpoint: CheckpointSnapshot,
}

#[async_trait::async_trait]
impl LockedNamespace for FileSystemNamespace<'_> {
    fn read_checkpoint(&self) -> Result<CheckpointSnapshot, StateError> {
        Ok(self.checkpoint.clone())
    }

    fn read_prefix(&mut self, slot: ReservedStream, end: u64) -> Result<Vec<u8>, StateError> {
        let name = history::journal_name(slot)?;
        if end == 0 {
            return Ok(Vec::new());
        }
        Ok(self.source.read_stream(name, 0..end)?.bytes)
    }

    async fn publish_successor(
        self: Box<Self>,
        selections: &[BindingSelection],
        checkpoint: &[u8],
        companions: &NamespaceCompanions,
    ) -> Result<Box<dyn StateStore + Send + Sync>, Box<dyn std::error::Error>> {
        let source = self.source;
        serde_json::from_slice::<Map<String, Value>>(checkpoint)?;
        if source.root.is_temp() {
            return Err(Box::new(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                "namespace source must be a persisted state directory",
            )));
        }
        let invalid =
            |message: String| std::io::Error::new(std::io::ErrorKind::InvalidInput, message);
        let dir_name = source
            .root
            .path()
            .file_name()
            .and_then(|s| s.to_str())
            .ok_or_else(|| invalid("state directory has no name".into()))?
            .to_string();
        let gremlin_id = strip_attempt_suffix(&dir_name).ok_or_else(|| {
            invalid(format!(
                "directory {dir_name:?} does not use padded attempt naming"
            ))
        })?;
        let current = source.attempt_number().ok_or_else(|| {
            invalid("namespace source must use a padded attempt directory name".into())
        })?;
        // Discovery requires exactly four digits; 10000 is invisible.
        let next = current
            .checked_add(1)
            .filter(|next| *next <= 9999)
            .ok_or_else(|| invalid("namespace attempt numbering exhausted at 9999".into()))?;
        let child_dir = attempt_dir_path(&gremlin_id, next);

        // Prepare everything out of view, with automatic cleanup on error or
        // cancellation. Keep it on the same filesystem for atomic publication.
        let child_store = source.hidden_fork(&child_dir)?;
        let tmp_dir = child_store.root.path().to_path_buf();
        let root = child_store.root.clone();
        let child_ad = child_store.artifact_dir();
        source
            .writers
            .run(move |lease| {
                let _root = root;
                check_writer(lease)?;
                std::fs::create_dir_all(&child_ad)?;
                Ok(())
            })
            .await?;

        // Build final bindings without creating the visible destination.
        let child_ad_final = tokio::fs::canonicalize(tmp_dir.parent().ok_or_else(|| {
            std::io::Error::new(std::io::ErrorKind::InvalidInput, "attempt has no parent")
        })?)
        .await?
        .join(child_dir.file_name().expect("attempt has a file name"))
        .join("artifacts");
        source
            .seed_fork_registry_selections(&child_store, &child_ad_final, selections)
            .await?;

        for name in source.list_blobs(super::command_storage::SAVED_PREFIX)? {
            child_store.publish_blob_if_absent(&name, &source.read_blob(&name)?)?;
        }

        // Carry the hermetic definition snapshot into the new attempt so
        // `init_runtime`, `land`, and teardown can keep reading it through
        // the store even when the original source file has since moved.
        let definition = companions.assigned.as_ref();
        if definition.is_some() {
            resume_write_failure("fork-definition")?;
        }
        let selected = match companions.predecessor.as_deref() {
            Some(key) => Some(super::read_definition_archive(source, key)?),
            None if source.root.path().join("definition.json").try_exists()? => {
                return Err(super::revision::MISSING_REVISION.into());
            }
            None => None,
        };
        for slot in &companions.copies {
            let name = slot.blob_name();
            let source_path = source.root.path().join(name);
            if source_path.try_exists()? {
                let mut source = std::fs::File::open(source_path)?;
                let mut destination = std::fs::File::create(tmp_dir.join(name))?;
                std::io::copy(&mut source, &mut destination)?;
            }
        }

        if source.root.path().join("definition-revisions").exists() {
            copy_dir_sync(
                &source.root.path().join("definition-revisions"),
                &tmp_dir.join("definition-revisions"),
            )?;
        }
        if let Some(bytes) = selected.filter(|_| definition.is_none()) {
            durable_replace_private(&tmp_dir.join("definition.json"), &bytes)?;
        }
        if let Some(payload) = definition {
            let (id, bytes) = payload.contents();
            super::revision::archive(&tmp_dir, id, bytes)?;
            resume_write_failure("snapshot")?;
            resume_write_failure("alias")?;
            durable_replace_private(&tmp_dir.join("definition.json"), bytes)?;
        }
        resume_write_failure("metadata")?;
        if definition.is_some() {
            durable_replace_private(&tmp_dir.join("state.json"), checkpoint)?;
        } else {
            durable_replace(&tmp_dir.join("state.json"), checkpoint)?;
        }

        std::fs::rename(&tmp_dir, &child_dir)?;
        Ok(Box::new(FileSystemStateStore {
            writers: Default::default(),
            root: StateRoot::Path(child_dir),
            family: Some(gremlin_id),
        }))
    }
}

fn reject_source_alias(source: &Path, destination: &Path) -> Result<(), StateError> {
    use std::os::unix::fs::MetadataExt;

    let source = std::fs::metadata(source)?;
    match std::fs::metadata(destination) {
        Ok(target) if (target.dev(), target.ino()) == (source.dev(), source.ino()) => {
            Err(StateError::Other(format!(
                "cannot prepare binding namespace onto its source: {}",
                destination.display()
            )))
        }
        Ok(_) => Ok(()),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
            match std::fs::symlink_metadata(destination) {
                Err(missing) if missing.kind() == std::io::ErrorKind::NotFound => Ok(()),
                Err(other) => Err(other.into()),
                Ok(_) => Err(error.into()),
            }
        }
        Err(error) => Err(error.into()),
    }
}

fn is_publish_temp_blob(basename: &str) -> bool {
    basename.starts_with(".blob_..") && basename.ends_with(".tmp")
}

fn collect_blob_names(
    root: &Path,
    directory: &str,
    prefix: &str,
    names: &mut Vec<String>,
) -> Result<(), StateError> {
    let entries = match std::fs::read_dir(root.join(directory)) {
        Ok(entries) => entries,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(()),
        Err(error) => return Err(error.into()),
    };
    for entry in entries {
        let entry = entry?;
        let file_name = entry.file_name();
        let Some(file_name) = file_name.to_str() else {
            continue;
        };
        let name = format!("{directory}{file_name}");
        if is_publish_temp_blob(file_name) {
            continue;
        }
        let kind = entry.file_type()?;
        if kind.is_dir() {
            let nested = format!("{name}/");
            if nested.starts_with(prefix) || prefix.starts_with(&nested) {
                collect_blob_names(root, &nested, prefix, names)?;
            }
        } else if kind.is_file() && name.starts_with(prefix) {
            names.push(name);
        }
    }
    Ok(())
}

#[async_trait::async_trait]
impl PayloadAccess for FileSystemStateStore {
    async fn read_payload(
        &self,
        key: &str,
        binding: &str,
    ) -> Result<Vec<u8>, Box<dyn std::error::Error>> {
        super::artifacts::read_bound_path_bytes(key, binding).await
    }

    async fn copy_payload(
        &self,
        binding: &str,
        destination: &Path,
    ) -> Result<(), Box<dyn std::error::Error>> {
        tokio::fs::copy(binding, destination).await?;
        Ok(())
    }
}

#[async_trait::async_trait]
impl FileMetadataAccess for FileSystemStateStore {
    async fn regular_files(
        &self,
        keys: &[String],
        registry: &HashMap<String, String>,
    ) -> Result<std::collections::HashSet<String>, Box<dyn std::error::Error>> {
        let bound = keys
            .iter()
            .filter_map(|key| Some((key.clone(), registry.get(key)?.clone())))
            .collect();
        Ok(super::artifacts::bound_regular_files(keys, &bound).await?)
    }
}

#[cfg(test)]
mod replacement_durability_tests {
    use super::super::contracts::ReservedBlob;
    use super::super::durable::{with_replace_probe, ReplaceFault};
    use super::*;
    use std::sync::Mutex;

    const OLD: &[u8] = br#"{"generation":0}"#;
    const NEW: &[u8] = br#"{"generation":1}"#;
    fn companions(reverse: bool) -> Vec<CheckpointReplacement> {
        let mut items = vec![
            CheckpointReplacement::new(ReservedBlob::SLOT_0, b"checkpoint-new".to_vec()),
            CheckpointReplacement::new(ReservedBlob::SLOT_1, b"rows-new".to_vec()),
        ];
        if reverse {
            items.reverse();
        }
        items
    }

    fn names(reverse: bool) -> [&'static str; 3] {
        if reverse {
            ["token_usage.jsonl", "usage_checkpoint.json", "state.json"]
        } else {
            ["usage_checkpoint.json", "token_usage.jsonl", "state.json"]
        }
    }

    struct ProbeCase {
        store: FileSystemStateStore,
        expected: CheckpointVersion,
        events: Vec<(&'static str, ReplaceFault)>,
        result: Result<CheckpointWrite, StateError>,
    }

    impl ProbeCase {
        fn assert_contents(&self, checkpoint: &[u8], rows: &[u8], state: &[u8]) {
            for (name, bytes) in [
                ("usage_checkpoint.json", checkpoint),
                ("token_usage.jsonl", rows),
                ("state.json", state),
            ] {
                assert_eq!(
                    std::fs::read(self.store.root.path().join(name)).unwrap(),
                    bytes
                );
            }
        }
    }

    async fn probe_case(reverse: bool, failure: Option<(&'static str, ReplaceFault)>) -> ProbeCase {
        tokio::task::spawn_blocking(move || {
            let store =
                FileSystemStateStore::create("durability-probe", &Map::new(), true).unwrap();
            std::fs::write(store.state_file(), OLD).unwrap();
            let ordered = names(reverse);
            for name in &ordered[..2] {
                std::fs::write(store.root.path().join(name), b"old-companion").unwrap();
            }
            let expected = store.read_checkpoint().unwrap().version().clone();
            let events = Arc::new(Mutex::new(Vec::new()));
            let observed = events.clone();
            let root = store.root.path().to_owned();
            let (lease, _owner) = super::super::contracts::live_test_lease();
            let result = with_replace_probe(
                Box::new(move |path, point| {
                    assert_eq!(path.parent().unwrap(), root);
                    let name = ordered
                        .iter()
                        .copied()
                        .find(|name| path.file_name().unwrap() == *name)
                        .unwrap();
                    if matches!(
                        point,
                        ReplaceFault::Start | ReplaceFault::AfterDirectorySync
                    ) {
                        observed.lock().unwrap().push((name, point));
                    }
                    if failure == Some((name, point)) {
                        return Err(StateError::Io(std::io::Error::other(
                            "injected ordered barrier failure",
                        )));
                    }
                    Ok(())
                }),
                || {
                    replace_checkpoint_locked(
                        &store.root,
                        &lease,
                        &expected,
                        NEW,
                        &companions(reverse),
                    )
                },
            );
            let events = events.lock().unwrap().clone();
            ProbeCase {
                store,
                expected,
                events,
                result,
            }
        })
        .await
        .unwrap()
    }

    #[tokio::test]
    async fn cancelled_hidden_registry_write_keeps_storage_until_drained() {
        let directory = tempfile::tempdir().unwrap();
        let source = FileSystemStateStore::from_path(directory.path().join("source-0001"));
        let hidden = source
            .hidden_fork(&directory.path().join("source-0002"))
            .unwrap();
        let path = hidden.root_dir().to_owned();
        let writers = source.writers.clone();
        drop(source);
        let lock = acquire_lock(&hidden.registry_path()).unwrap();
        let started = super::super::durable::signal_lock_attempt(&hidden.registry_path());
        let mut write = Box::pin(
            hidden.install_hidden_registry(std::collections::HashMap::from([(
                "artifact:///result".into(),
                "unused".into(),
            )])),
        );
        assert!(futures::poll!(write.as_mut()).is_pending());
        started.await.unwrap();
        drop(write);
        drop(hidden);
        assert!(path.is_dir());
        let mut drain = Box::pin(writers.drain());
        assert!(futures::poll!(drain.as_mut()).is_pending());
        drop(lock);
        drain.await;
        assert!(!path.exists());
    }

    #[tokio::test]
    async fn cancelled_lock_wait_is_drained_without_publication() {
        let dir = tempfile::tempdir().unwrap();
        let state = dir.path().join("state.json");
        std::fs::write(&state, OLD).unwrap();
        let orphan = dir.path().join("state.0123456789abcdef01234567.tmp");
        std::fs::write(&orphan, b"retain").unwrap();
        let store = FileSystemStateStore::from_path(dir.path().to_owned());
        let lock = acquire_lock(&state).unwrap();
        let expected = store.read_checkpoint().unwrap().version().clone();
        let started = super::super::durable::signal_lock_attempt(&state);
        let mut write = Box::pin(store.replace_checkpoint_with_replacements(
            expected,
            NEW.to_vec(),
            companions(false),
        ));
        assert!(futures::poll!(write.as_mut()).is_pending());
        started.await.unwrap();
        drop(write);
        let mut drain = Box::pin(store.drain_writers());
        assert!(futures::poll!(drain.as_mut()).is_pending());
        drop(lock);
        drain.await;
        assert_eq!(std::fs::read(state).unwrap(), OLD);
        for name in &names(false)[..2] {
            assert!(!dir.path().join(name).exists());
        }
        assert_eq!(std::fs::read(orphan).unwrap(), b"retain");
    }

    #[tokio::test]
    async fn replacement_removes_interrupted_temps_and_keeps_unrelated_files() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join("state.json"), OLD).unwrap();
        let orphans: Vec<_> = ["state", "usage_checkpoint", "token_usage"]
            .map(|stem| {
                dir.path()
                    .join(format!("{stem}.0123456789abcdef01234567.tmp"))
            })
            .into();
        for orphan in &orphans {
            std::fs::write(orphan, b"interrupted").unwrap();
        }
        let manual = dir.path().join("state.manual.tmp");
        std::fs::write(&manual, b"keep").unwrap();
        let store = FileSystemStateStore::from_path(dir.path().to_owned());
        let expected = store.read_checkpoint().unwrap().version().clone();
        let write = store
            .replace_checkpoint_with_replacements(expected, NEW.to_vec(), companions(false))
            .await;
        assert!(matches!(write, Ok(CheckpointWrite::Applied)));
        for orphan in orphans {
            assert!(!orphan.exists(), "orphan not cleaned: {orphan:?}");
        }
        assert_eq!(std::fs::read(manual).unwrap(), b"keep");
    }

    #[tokio::test]
    async fn ordered_file_and_directory_barriers_in_both_orders() {
        for reverse in [false, true] {
            let case = probe_case(reverse, None).await;
            assert!(matches!(case.result, Ok(CheckpointWrite::Applied)));
            let expected: Vec<_> = names(reverse)
                .into_iter()
                .flat_map(|name| {
                    [
                        (name, ReplaceFault::Start),
                        (name, ReplaceFault::AfterDirectorySync),
                    ]
                })
                .collect();
            assert_eq!(case.events, expected);
            case.assert_contents(b"checkpoint-new", b"rows-new", NEW);
        }
    }

    #[tokio::test]
    async fn either_companion_barrier_failure_stops_the_suffix() {
        let first = probe_case(
            false,
            Some(("usage_checkpoint.json", ReplaceFault::BeforeDirectorySync)),
        )
        .await;
        assert!(first.result.is_err());
        assert_eq!(
            first.events,
            [("usage_checkpoint.json", ReplaceFault::Start)]
        );
        first.assert_contents(b"checkpoint-new", b"old-companion", OLD);

        let second = probe_case(
            false,
            Some(("token_usage.jsonl", ReplaceFault::BeforeDirectorySync)),
        )
        .await;
        assert!(second.result.is_err());
        assert_eq!(
            second.events,
            [
                ("usage_checkpoint.json", ReplaceFault::Start),
                ("usage_checkpoint.json", ReplaceFault::AfterDirectorySync),
                ("token_usage.jsonl", ReplaceFault::Start),
            ]
        );
        second.assert_contents(b"checkpoint-new", b"rows-new", OLD);
    }

    #[tokio::test]
    async fn failure_before_state_rename_leaves_recoverable_companion_prefix() {
        let case = probe_case(false, Some(("state.json", ReplaceFault::BeforeRename))).await;
        assert!(case.result.is_err());
        assert_eq!(
            case.events,
            [
                ("usage_checkpoint.json", ReplaceFault::Start),
                ("usage_checkpoint.json", ReplaceFault::AfterDirectorySync),
                ("token_usage.jsonl", ReplaceFault::Start),
                ("token_usage.jsonl", ReplaceFault::AfterDirectorySync),
                ("state.json", ReplaceFault::Start),
            ]
        );
        case.assert_contents(b"checkpoint-new", b"rows-new", OLD);
        assert_eq!(
            case.store
                .replace_checkpoint_with_replacements(
                    case.expected.clone(),
                    NEW.to_vec(),
                    companions(false),
                )
                .await
                .unwrap(),
            CheckpointWrite::Applied
        );
        case.assert_contents(b"checkpoint-new", b"rows-new", NEW);
    }
}

fn physical_error(context: &str, error: impl std::fmt::Display) -> StateError {
    StateError::Other(format!("{context}: {error}"))
}

/// One observed attempt directory, removed by path.
pub(super) struct DirectoryCandidate {
    path: PathBuf,
    checkpoint: CheckpointSnapshot,
}

impl DirectoryCandidate {
    fn observe(path: PathBuf) -> Result<Self, StateError> {
        let bytes = std::fs::read(path.join("state.json"))
            .map_err(|error| physical_error(&format!("read state entry {path:?}"), error))?;
        Ok(Self {
            path,
            checkpoint: CheckpointSnapshot::from_bytes(bytes),
        })
    }
}

impl DeletionCandidate for DirectoryCandidate {
    fn checkpoint(&self) -> &CheckpointSnapshot {
        &self.checkpoint
    }
    fn remove(self: Box<Self>) -> Result<(), StateError> {
        std::fs::remove_dir_all(&self.path)
            .map_err(|error| physical_error("remove observed state namespace", error))
    }
}

impl FileSystemStateStore {
    fn deletions(
        &self,
    ) -> Box<dyn Iterator<Item = Result<Box<dyn DeletionCandidate>, StateError>> + '_> {
        let root = self.root.path().to_owned();
        let mut paths: Vec<PathBuf> = match (&self.family, root.parent()) {
            (Some(key), Some(parent)) => super::durable::physical_family_at(parent, key)
                .map(|(_, path)| path)
                .filter(|path| *path != root)
                .collect(),
            _ => Vec::new(),
        };
        paths.push(root);
        Box::new(paths.into_iter().map(|path| {
            Ok(Box::new(DirectoryCandidate::observe(path)?) as Box<dyn DeletionCandidate>)
        }))
    }

    pub(super) fn opening_candidate(self) -> Result<OpeningCandidate, StateError> {
        let checkpoint = CheckpointSnapshot::from_bytes(
            std::fs::read(self.state_file())
                .map_err(|error| physical_error("read state entry", error))?,
        );
        Ok(OpeningCandidate {
            store: self,
            checkpoint,
        })
    }
}

pub(super) struct OpeningCandidate {
    store: FileSystemStateStore,
    checkpoint: CheckpointSnapshot,
}

impl OpeningCandidate {
    pub(super) fn checkpoint(&self) -> &CheckpointSnapshot {
        &self.checkpoint
    }
    pub(super) fn into_store(self) -> Box<dyn StateStore + Send + Sync> {
        Box::new(self.store)
    }
}

pub(super) fn open_candidates(
    id: &str,
) -> Box<dyn Iterator<Item = Result<OpeningCandidate, StateError>>> {
    let root = crate::config::state_root_path();
    let mut paths: Vec<_> = super::durable::physical_family_at(&root, id).collect();
    paths.sort_by(|left, right| right.0.cmp(&left.0));
    let id = id.to_owned();
    Box::new(paths.into_iter().map(move |(_, path)| {
        FileSystemStateStore::selected(path, Some(id.clone())).opening_candidate()
    }))
}

#[cfg(test)]
mod namespace_deletion_tests {
    use super::super::contracts::{NamespaceCopySlot, RUN_LOG_BLOB, TOKEN_USAGE_JSONL};
    use super::super::durable::{with_replace_probe, ReplaceFault};
    use super::*;

    #[test]
    fn exact_root_deletion_spares_siblings() {
        let parent = tempfile::tempdir().unwrap();
        let root = parent.path().join("selected-0001");
        let sibling = parent.path().join("selected-0002");
        let checkpoint = br#"{"content":"stored"}"#;
        for directory in [&root, &sibling] {
            std::fs::create_dir(directory).unwrap();
            std::fs::write(directory.join("state.json"), checkpoint).unwrap();
        }
        let store = FileSystemStateStore::from_path(root.clone());
        for candidate in store.deletion_candidates() {
            candidate.unwrap().remove().unwrap();
        }
        assert!(!root.exists());
        assert_eq!(
            std::fs::read(sibling.join("state.json")).unwrap(),
            checkpoint
        );
    }

    fn attempt_entries(id: &str) -> Vec<std::path::PathBuf> {
        let parent = attempt_dir_path(id, 1).parent().unwrap().to_owned();
        let mut entries: Vec<_> = std::fs::read_dir(parent)
            .unwrap()
            .map(|entry| entry.unwrap().path())
            .collect();
        entries.sort();
        entries
    }

    async fn publish_next(
        store: &FileSystemStateStore,
        copies: Vec<NamespaceCopySlot>,
    ) -> Result<Box<dyn StateStore + Send + Sync>, Box<dyn std::error::Error>> {
        let companions = NamespaceCompanions::new(None, None, copies);
        let locked = store.lock_namespace().await.unwrap();
        locked.publish_successor(&[], b"{}", &companions).await
    }

    #[test]
    fn successor_carries_copy_slots() {
        crate::test_support::with_sandbox(None, |_| {
            tokio::runtime::Runtime::new().unwrap().block_on(async {
                let store = FileSystemStateStore::create("gr-copies", &Map::new(), false).unwrap();
                for (name, bytes) in [
                    (RUN_LOG_BLOB, b"\0log\x80".as_slice()),
                    (TOKEN_USAGE_JSONL, b"usage\n\x81"),
                ] {
                    assert!(store.publish_blob_if_absent(name, bytes).unwrap());
                }
                let copies = vec![NamespaceCopySlot::SLOT_0, NamespaceCopySlot::SLOT_1];
                let successor = publish_next(&store, copies).await.unwrap();
                assert_eq!(successor.read_blob(RUN_LOG_BLOB).unwrap(), b"\0log\x80");
                assert_eq!(
                    successor.read_blob(TOKEN_USAGE_JSONL).unwrap(),
                    b"usage\n\x81"
                );
            });
        });
    }

    #[test]
    fn failed_successor_leaves_no_attempt_or_staging_entry() {
        crate::test_support::with_sandbox(None, |_| {
            let runtime = tokio::runtime::Runtime::new().unwrap();
            let store = FileSystemStateStore::create("gr-failure", &Map::new(), false).unwrap();
            std::fs::create_dir(store.root_dir().join(RUN_LOG_BLOB)).unwrap();
            let before = attempt_entries("gr-failure");
            let obstructed =
                runtime.block_on(publish_next(&store, vec![NamespaceCopySlot::SLOT_0]));
            assert!(obstructed.is_err());
            assert_eq!(attempt_entries("gr-failure"), before);
            let failed_sync = with_replace_probe(
                Box::new(|path, point| {
                    let staged = path.parent().unwrap().file_name().unwrap();
                    if staged.to_string_lossy().starts_with(".fork-to-stage-")
                        && point == ReplaceFault::BeforeDirectorySync
                    {
                        return Err(StateError::Other("injected hidden sync failure".into()));
                    }
                    Ok(())
                }),
                || runtime.block_on(publish_next(&store, Vec::new())).is_err(),
            );
            assert!(failed_sync);
            assert_eq!(attempt_entries("gr-failure"), before);
        });
    }

    #[test]
    fn successor_numbering_stops_at_9999() {
        crate::test_support::with_sandbox(None, |_| {
            tokio::runtime::Runtime::new().unwrap().block_on(async {
                let root = attempt_dir_path("gr-exhausted", 9999);
                std::fs::create_dir_all(&root).unwrap();
                std::fs::write(root.join("state.json"), b"{}").unwrap();
                let store = FileSystemStateStore::from_path(root);
                let error = publish_next(&store, Vec::new()).await.unwrap_err();
                let error = error.downcast_ref::<std::io::Error>().unwrap();
                assert_eq!(error.kind(), std::io::ErrorKind::InvalidInput);
                assert!(error.to_string().contains("exhausted at 9999"));
                assert!(!attempt_dir_path("gr-exhausted", 10000).exists());
            });
        });
    }

    #[test]
    fn family_observations_skip_populated_staging() {
        crate::test_support::with_sandbox(None, |_| {
            let store = FileSystemStateStore::create("-demo", &Map::new(), false).unwrap();
            let staging = tempfile::Builder::new()
                .prefix(".fork-to-stage-")
                .tempdir_in(store.root_dir().parent().unwrap())
                .unwrap();
            std::fs::write(staging.path().join("state.json"), b"{}").unwrap();
            let observed: Vec<_> = super::super::backend::family_observations("-demo")
                .unwrap()
                .map(|(_, _, location)| location.into_path())
                .collect();
            assert_eq!(observed, [store.root_dir().to_owned()]);
        });
    }

    #[test]
    fn published_successor_files_are_private() {
        use std::os::unix::fs::PermissionsExt;
        crate::test_support::with_sandbox(None, |_| {
            tokio::runtime::Runtime::new().unwrap().block_on(async {
                let store = FileSystemStateStore::create("gr-private", &Map::new(), false).unwrap();
                let assigned = super::super::contracts::ImmutableEntry::new(
                    "rev-1".into(),
                    b"definition".to_vec(),
                );
                let companions = NamespaceCompanions::new(None, Some(assigned), Vec::new());
                let locked = store.lock_namespace().await.unwrap();
                let successor = locked
                    .publish_successor(&[], b"{}", &companions)
                    .await
                    .unwrap();
                assert_eq!(successor.read_checkpoint().unwrap().bytes(), b"{}");
                let root = attempt_dir_path("gr-private", 2);
                for name in ["definition.json", "state.json"] {
                    let mode = std::fs::metadata(root.join(name))
                        .unwrap()
                        .permissions()
                        .mode();
                    assert_eq!(mode & 0o077, 0, "{name}");
                }
            });
        });
    }

    #[test]
    fn successor_copies_local_aliases_but_keeps_external_bindings() {
        use super::super::artifacts::read_base_registry;
        use super::super::contracts::BindingSelection;
        crate::test_support::with_sandbox(None, |_| {
            tokio::runtime::Runtime::new().unwrap().block_on(async {
                let store = FileSystemStateStore::create("gr-fork", &Map::new(), false).unwrap();
                let root = std::fs::canonicalize(store.root_dir()).unwrap();
                let payload = root.join("artifacts/nested/payload.bin");
                std::fs::create_dir_all(payload.parent().unwrap()).unwrap();
                std::fs::write(&payload, b"inherited").unwrap();
                let external = root.join("artifacts-sibling/external.bin");
                std::fs::create_dir_all(external.parent().unwrap()).unwrap();
                std::fs::write(&external, b"external").unwrap();
                let alias = format!("{}/./artifacts/nested/payload.bin", root.display());
                let external = external.to_string_lossy().into_owned();
                let registry = serde_json::json!({
                    "payload": payload.to_string_lossy(), "alias": alias, "external": external,
                });
                std::fs::write(store.registry_path(), registry.to_string()).unwrap();
                let selections = ["payload", "alias", "external"]
                    .map(|key| BindingSelection::Base { key: key.into() });
                let companions = NamespaceCompanions::new(None, None, Vec::new());
                let locked = store.lock_namespace().await.unwrap();
                locked
                    .publish_successor(&selections, b"{}", &companions)
                    .await
                    .unwrap();
                std::fs::write(&payload, b"changed").unwrap();
                let child = read_base_registry(
                    &attempt_dir_path("gr-fork", 2).join(super::super::blob_names::REGISTRY),
                )
                .unwrap();
                assert_eq!(child["alias"], child["payload"]);
                assert_eq!(std::fs::read(&child["payload"]).unwrap(), b"inherited");
                assert_eq!(child["external"], external);
            });
        });
    }

    #[test]
    fn staged_namespace_copies_payloads_reached_through_a_root_alias() {
        crate::test_support::with_sandbox(None, |sandbox| {
            tokio::runtime::Runtime::new().unwrap().block_on(async {
                let created =
                    FileSystemStateStore::create("gr-aliased-parent", &Map::new(), false).unwrap();
                let alias = sandbox.path().join("parent-alias");
                std::os::unix::fs::symlink(created.root_dir(), &alias).unwrap();
                let parent = FileSystemStateStore::from_path(alias.clone());
                let payload = alias.join("artifacts/nested/payload.bin");
                std::fs::create_dir_all(payload.parent().unwrap()).unwrap();
                std::fs::write(&payload, b"inherited").unwrap();
                let external = alias.join("artifacts-sibling/external.bin");
                std::fs::create_dir_all(external.parent().unwrap()).unwrap();
                std::fs::write(&external, b"external").unwrap();
                let binding = |path: &Path| path.to_string_lossy().into_owned();
                let bindings = HashMap::from([
                    ("payload".to_owned(), binding(&payload)),
                    (
                        "alias".to_owned(),
                        binding(&alias.join("artifacts/nested/.//payload.bin")),
                    ),
                    ("external".to_owned(), binding(&external)),
                ]);
                let staged = parent
                    .stage_binding_namespace("gr-aliased-child", "finished", bindings)
                    .await
                    .unwrap();
                let relocated = Arc::new(std::sync::Mutex::new(HashMap::new()));
                let captured = relocated.clone();
                staged
                    .submit(move |bindings, _, _| {
                        *captured.lock().unwrap() = bindings;
                        Ok(())
                    })
                    .await
                    .unwrap();
                std::fs::write(&payload, b"changed").unwrap();
                let relocated = relocated.lock().unwrap().clone();
                assert_eq!(relocated["alias"], relocated["payload"]);
                assert_eq!(std::fs::read(&relocated["payload"]).unwrap(), b"inherited");
                assert_eq!(relocated["external"], binding(&external));
            });
        });
    }

    #[test]
    fn temporary_state_last_owner_removes_it() {
        let initial = serde_json::json!({"content": "stored"});
        let owner = Arc::new(
            FileSystemStateStore::create("temporary", initial.as_object().unwrap(), true).unwrap(),
        );
        let path = owner.root_dir().to_owned();
        let clone = owner.clone();
        drop(owner);
        assert!(path.exists());
        drop(clone);
        assert!(!path.exists());
    }
}
