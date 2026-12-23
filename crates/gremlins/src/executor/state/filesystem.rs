//! Filesystem-backed state storage and attempt lifecycle.
use super::blob_names::{replacement_blob_name, validate_blob_name, validate_blob_write_name};
use super::contracts::{
    check_writer, BindingInputs, BlockingWriters, FileMetadataAccess, MetadataObservation,
    PayloadAccess, PayloadObservation, WriterLease,
};
use super::contracts::{
    validate_replacements, BindingSelection, CheckpointAppend, CheckpointInitialization,
    CheckpointObservation, CheckpointReplacement, CheckpointSnapshot, CheckpointVersion,
    CheckpointWrite, DurableCheckpointReplacement, LockedNamespace, MissingArtifact,
    NamespaceCompanions, PreparedNamespace, RegisteredCheckpointWriter, ReservedStream, StateError,
    StateStore, StreamChunk, StreamWriter,
};
use super::durable::{
    acquire_lock, attempt_dir_path, copy_dir_sync, durable_replace, durable_replace_private,
    physical_family, read_state_json, strip_attempt_suffix, RemoveOnDrop,
};
use super::durable::{acquire_lock_async, resume_write_failure};
#[cfg(test)]
use super::durable::{blob_fault, BlobFault, BlobOperation};
use super::durable::{rand_hex, sync_blob_directory, sync_open_blob_directory};
use super::{history, resume};
use crate::artifacts::uri::Uri;
use crate::config;
use crate::executor::protected_publication::{
    AliasEvidence, CheckedPredecessor, DurablePublication, FamilyScan, PlacementAuthorization,
    PredecessorDecision, ProtectedNamespace, ProtectedRecovery, SuccessorPlacement,
    SuccessorPublication,
};
#[path = "pinned.rs"]
pub(super) mod pinned;
use super::contracts::{DeletionCandidate, EditableCheckpoint, ProtectedCheckpointEdit};
use pinned::{Pin, TemporaryRoot};
use serde_json::{Map, Value};
use std::collections::HashMap;
use std::io::Read;
use std::os::unix::ffi::OsStrExt;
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

/// Validate that a gremlin id conforms to the format rules.
///
/// Accepts only `.` hierarchy separators between `[A-Za-z0-9_-]+`
/// components. Empty components, colons, and other characters are rejected.
/// Valid ids are safe as raw filesystem path components.
///
/// Shared validation for storage creation/selection and
/// [`crate::executor::gremlin::validate_gremlin_id`]; Gremlin owns run identity.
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
// StateRoot — backing ownership and lifecycle
// ---------------------------------------------------------------------------

#[derive(Clone)]
pub(super) enum StateRoot {
    Path(PathBuf),
    Temp(Arc<TemporaryRoot>),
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

#[derive(Debug)]
pub(crate) struct FileSystemStateStore {
    pub(super) writers: BlockingWriters,
    pub(super) root: StateRoot,
    authority: Arc<Result<Authority, String>>,
    io: Option<Arc<Pin>>,
}

impl FileSystemStateStore {
    pub(super) fn open_local_binding(&self, path: &Path) -> std::io::Result<Option<std::fs::File>> {
        let Some((pin, suffix)) = self.local_binding(path)? else {
            return Ok(None);
        };
        let name = suffix
            .to_str()
            .ok_or_else(|| std::io::Error::other("non-UTF8 local binding"))?;
        pin.file(name, rustix::fs::OFlags::RDONLY).map(Some)
    }

    fn local_binding(&self, path: &Path) -> std::io::Result<Option<(&Pin, PathBuf)>> {
        let Some(pin) = &self.io else { return Ok(None) };
        let suffix = pin.binding_suffix(path, self.root.path())?;
        Ok(suffix.map(|suffix| (pin.as_ref(), suffix)))
    }

    pub(super) async fn registry_text(&self) -> std::io::Result<String> {
        if let Some(pin) = &self.io {
            return String::from_utf8(pin.read("registry.json")?).map_err(std::io::Error::other);
        }
        tokio::fs::read_to_string(self.registry_path()).await
    }

    pub(super) fn pinned_registry_bytes(&self) -> Option<std::io::Result<Option<Vec<u8>>>> {
        self.io.as_ref().map(|pin| pin.optional("registry.json"))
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
        if let Some(pin) = &self.io {
            return pin.optional("state.json");
        }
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
        validate_gremlin_id_format(gremlin_id)?;
        let root = if ephemeral {
            StateRoot::Temp(Arc::new(TemporaryRoot::new(tempfile::TempDir::new()?)?))
        } else {
            StateRoot::Path(attempt_dir_path(gremlin_id, 1))
        };
        std::fs::create_dir_all(root.path())?;
        std::fs::create_dir_all(root.path().join("artifacts"))?;
        let store = Self {
            writers: Default::default(),
            authority: capture(&root, (!ephemeral).then(|| gremlin_id.to_owned())),
            root,
            io: None,
        };
        let initialization = store.begin_initialization()?;
        initialization.install(&serde_json::to_vec(initial)?)?;
        Ok(store)
    }

    pub(super) fn checkpoint_edit(path: PathBuf) -> Option<Box<dyn EditableCheckpoint>> {
        let store = Self {
            writers: Default::default(),
            root: StateRoot::Path(path),
            authority: Arc::new(Err("checkpoint edit has no namespace authority".into())),
            io: None,
        };
        store.into_checkpoint_edit()
    }

    pub(super) fn into_checkpoint_edit(self) -> Option<Box<dyn EditableCheckpoint>> {
        self.state_file()
            .is_file()
            .then(|| Box::new(self) as Box<dyn EditableCheckpoint>)
    }

    /// Open an explicit backing for internal storage tests.
    #[cfg(test)]
    pub(crate) fn from_path(state_dir: PathBuf) -> Self {
        Self::selected(state_dir, None)
    }

    pub(super) fn selected(path: PathBuf, family: Option<String>) -> Self {
        let root = StateRoot::Path(path);
        Self {
            writers: Default::default(),
            authority: capture(&root, family),
            root,
            io: None,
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
        let owner = Arc::new(TemporaryRoot::new(temporary)?);
        let authority = Arc::new(
            owner
                .pin()
                .staging_authority(parent)
                .map(|pin| Authority {
                    pin: Arc::new(pin),
                    family: None,
                })
                .map_err(|error| error.to_string()),
        );
        let root = StateRoot::Temp(owner);
        Ok(Self {
            writers: self.writers.clone(),
            authority,
            root,
            io: None,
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
    async fn append_stream(&self, name: &str) -> Result<Box<dyn StreamWriter>, StateError> {
        validate_blob_write_name(name)?;
        let root = self.root.path().to_owned();
        let owner = match &self.root {
            StateRoot::Temp(owner) => Some(owner.clone()),
            StateRoot::Path(_) => None,
        };
        let io = self.io.clone();
        let name = name.to_owned();
        let writers = self.writers.clone();
        let writer = self
            .writers
            .run(move |lease| {
                check_writer(lease)?;
                if let Some(pin) = io {
                    return super::streams::AppendWriter::pinned(pin, &name, writers, root, owner);
                }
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
        if let Some(pin) = &self.io {
            return super::streams::read_file(pin.file(name, rustix::fs::OFlags::RDONLY)?, range);
        }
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
            authority: self.authority.clone(),
            io: self.io.clone(),
            writers: self.writers.clone(),
        };
        Ok(self.writers.reserve(Box::new(destination)).await)
    }

    fn read_checkpoint(&self) -> Result<CheckpointSnapshot, StateError> {
        if let Some(pin) = &self.io {
            return Ok(CheckpointSnapshot::from_bytes(pin.read("state.json")?));
        }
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

    fn begin_durable_replacement<'a>(
        &'a self,
        replacement: &'a DurableCheckpointReplacement,
    ) -> Result<DurablePublication<'a>, StateError> {
        resume::begin_durable_replacement(self.root.path(), replacement)
    }

    fn begin_checkpoint_recovery(&self) -> Result<ProtectedRecovery<'_>, StateError> {
        resume::begin_recovery(self.root.path())
    }

    fn read_blob(&self, name: &str) -> Result<Vec<u8>, StateError> {
        validate_blob_name(name)?;
        if let Some(pin) = &self.io {
            return Ok(pin.read(name)?);
        }
        Ok(std::fs::read(self.root.path().join(name))?)
    }

    fn list_blobs(&self, prefix: &str) -> Result<Vec<String>, StateError> {
        validate_blob_name(prefix)?;
        if let Some(pin) = &self.io {
            return Ok(pin.list(prefix)?);
        }
        let mut names = Vec::new();
        collect_blob_names(self.root.path(), "", prefix, &mut names)?;
        names.sort();
        Ok(names)
    }

    fn try_exists(&self, name: &str) -> Result<bool, StateError> {
        validate_blob_name(name)?;
        if let Some(pin) = &self.io {
            return Ok(pin.try_exists(name)?);
        }
        Ok(self.root.path().join(name).try_exists()?)
    }

    fn publish_blob_if_absent(&self, name: &str, bytes: &[u8]) -> Result<bool, StateError> {
        use std::io::Write;
        validate_blob_write_name(name)?;
        if let Some(pin) = &self.io {
            return Ok(pin.publish(name, bytes)?);
        }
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
        let inputs = if self.io.is_some() {
            self.read_binding_source().await?
        } else {
            self.lookup_inputs().await
        };
        Ok(PayloadObservation::new(inputs, self))
    }

    async fn observe_file_metadata(
        &self,
    ) -> Result<MetadataObservation<'_>, Box<dyn std::error::Error>> {
        let inputs = if self.io.is_some() {
            self.read_binding_source().await?
        } else {
            let base = self.read_base_registry_strict().await?;
            let checkpoint = self
                .read_checkpoint()
                .and_then(|snapshot| snapshot.decode_object())
                .unwrap_or_default();
            (base, checkpoint)
        };
        Ok(MetadataObservation::new(inputs, self))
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

    async fn observe_binding_source(
        &self,
        name: &str,
        remove_blob: &str,
    ) -> Result<super::contracts::BindingSource, Box<dyn std::error::Error>> {
        validate_gremlin_id_format(name)?;
        validate_blob_write_name(remove_blob)?;
        let (base, checkpoint) = self.read_binding_source().await?;
        let source = Self {
            root: self.root.clone(),
            authority: self.authority.clone(),
            io: self.io.clone(),
            writers: self.writers.clone(),
        };
        Ok(super::contracts::BindingSource::new(
            base,
            checkpoint,
            Box::new(FileSystemBindingStage {
                source,
                name: name.to_owned(),
                remove_blob: remove_blob.to_owned(),
            }),
        ))
    }

    async fn begin_namespace(&self) -> Result<ProtectedNamespace<'_>, StateError> {
        let lock = acquire_lock_async(&self.state_file(), Arc::new(self.root.clone())).await?;
        let recovery = resume::inspect_recovery(self.root.path())?;
        Ok(ProtectedNamespace::new(recovery, move || {
            let checkpoint = self.read_checkpoint()?;
            Ok(Box::new(FileSystemNamespace {
                source: self,
                _lock: lock,
                checkpoint,
            }))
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

struct FileSystemBindingStage {
    source: FileSystemStateStore,
    name: String,
    remove_blob: String,
}

#[async_trait::async_trait]
impl super::contracts::BindingStage for FileSystemBindingStage {
    async fn stage(
        self: Box<Self>,
        bindings: std::collections::HashMap<String, String>,
    ) -> Result<super::contracts::StagedBindingNamespace, Box<dyn std::error::Error>> {
        let Self {
            source,
            name,
            remove_blob,
        } = *self;
        let writers = source.writers.clone();
        let (source, mut child) = writers
            .run(move |lease| {
                let root = if source.root.is_temp() {
                    StateRoot::Temp(Arc::new(TemporaryRoot::new(tempfile::TempDir::new()?)?))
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
                    authority: capture(&root, (!root.is_temp()).then(|| name.clone())),
                    root,
                    io: None,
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

impl PreparedNamespace for FileSystemStateStore {
    fn begin_initialization(&self) -> Result<Box<dyn CheckpointInitialization + '_>, StateError> {
        Ok(Box::new(FileSystemInitialization {
            store: self,
            _lock: acquire_lock(&self.state_file())?,
        }))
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

    fn begin_successor<'a>(
        self: Box<Self>,
        selections: &'a [BindingSelection],
        checkpoint: &'a [u8],
        companions: &'a NamespaceCompanions,
    ) -> Result<SuccessorPublication<'a>, Box<dyn std::error::Error>>
    where
        Self: 'a,
    {
        let source = self.source;
        serde_json::from_slice::<Map<String, Value>>(checkpoint)?;
        if source.root.is_temp() {
            return Err(Box::new(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                "namespace source must be a persisted state directory",
            )));
        }

        let dir_name = source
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
        let gremlin_id = strip_attempt_suffix(&dir_name).ok_or_else(|| {
            std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                format!("directory {dir_name:?} does not use padded attempt naming"),
            )
        })?;
        let raw = read_state_json(Some(&source.state_file()));
        Ok(SuccessorPublication::numbered(
            gremlin_id.clone(),
            raw,
            dir_name,
            move || {
                let current = source.attempt_number().ok_or_else(|| {
                    std::io::Error::new(
                        std::io::ErrorKind::InvalidInput,
                        "namespace source must use a padded attempt directory name",
                    )
                })?;
                // Discovery requires exactly four digits; 10000 is invisible.
                let next = current
                    .checked_add(1)
                    .filter(|next| *next <= 9999)
                    .ok_or_else(|| {
                        std::io::Error::new(
                            std::io::ErrorKind::InvalidInput,
                            "namespace attempt numbering exhausted at 9999",
                        )
                    })?;
                let child_dir = attempt_dir_path(&gremlin_id, next);
                let scan: FamilyScan<'a> =
                    Box::new(physical_family(&gremlin_id).map(move |(leaf, path)| {
                        let raw = read_state_json(Some(&path.join("state.json")));
                        (leaf, raw, path == source.root.path())
                    }));
                let placement: Box<dyn SuccessorPlacement + 'a> = Box::new(FileSystemSuccessor {
                    namespace: self,
                    child_dir,
                    gremlin_id,
                    selections,
                    checkpoint,
                    companions,
                });
                Ok((placement, scan))
            },
        ))
    }
}

/// Owns the original protected namespace and selected inputs through staging.
/// Only its checked-predecessor continuation can finish physical promotion.
struct FileSystemSuccessor<'a> {
    namespace: Box<FileSystemNamespace<'a>>,
    child_dir: PathBuf,
    gremlin_id: String,
    selections: &'a [BindingSelection],
    checkpoint: &'a [u8],
    companions: &'a NamespaceCompanions,
}

#[async_trait::async_trait]
impl SuccessorPlacement for FileSystemSuccessor<'_> {
    async fn promote(
        self: Box<Self>,
        authorization: PlacementAuthorization,
    ) -> Result<Box<dyn StateStore + Send + Sync>, Box<dyn std::error::Error>> {
        let source = self.namespace.source;
        let child_dir = &self.child_dir;
        let selections = self.selections;
        let companions = self.companions;

        // Prepare everything out of view, with automatic cleanup on error or
        // cancellation. Keep it on the same filesystem for atomic publication.
        let child_store = source.hidden_fork(child_dir)?;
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
        let (checked, selected) =
            match authorization.decide(&companions.predecessor, AliasEvidence::DeferredProbe)? {
                PredecessorDecision::Archive(request) => {
                    let lookup = super::read_definition_archive(source, request.key());
                    let (checked, bytes) = request.checked(lookup)?;
                    (checked, Some(bytes))
                }
                PredecessorDecision::Probe(pending) => {
                    let present = source.root.path().join("definition.json").try_exists()?;
                    (pending.observe(present)?, None)
                }
                PredecessorDecision::Accepted(checked) => (checked, None),
            };
        (*self).promote_checked(checked, child_store, tmp_dir, selected)
    }
}

impl FileSystemSuccessor<'_> {
    fn promote_checked(
        self,
        checked: CheckedPredecessor<'_>,
        child_store: FileSystemStateStore,
        tmp_dir: PathBuf,
        selected: Option<Vec<u8>>,
    ) -> Result<Box<dyn StateStore + Send + Sync>, Box<dyn std::error::Error>> {
        checked.consume(&self.companions.predecessor)?;
        let Self {
            namespace: _protection,
            child_dir,
            gremlin_id,
            selections: _,
            checkpoint,
            companions,
        } = self;
        let source = _protection.source;
        let definition = companions.assigned.as_ref();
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

        let promoted_authority = child_store
            .authority
            .as_ref()
            .as_ref()
            .map(|authority| Authority {
                pin: Arc::new(
                    authority
                        .pin
                        .promoted(child_dir.file_name().expect("attempt name").to_owned()),
                ),
                family: Some(gremlin_id.clone()),
            })
            .map_err(Clone::clone);
        let successor: Box<dyn StateStore + Send + Sync> = Box::new(FileSystemStateStore {
            writers: Default::default(),
            root: StateRoot::Path(child_dir.clone()),
            authority: Arc::new(promoted_authority),
            io: None,
        });
        // Selection is the final operation: no suspension or fallible work follows.
        std::fs::rename(&tmp_dir, &child_dir)?;
        Ok(successor)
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
        let local = (|| -> std::io::Result<Option<Vec<u8>>> {
            let Some(mut file) = self.open_local_binding(Path::new(binding))? else {
                return Ok(None);
            };
            let mut bytes = Vec::new();
            file.read_to_end(&mut bytes)?;
            Ok(Some(bytes))
        })();
        match local {
            Ok(Some(bytes)) => return Ok(bytes),
            Ok(None) => (),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                return Err(Box::new(MissingArtifact {
                    key: key.to_owned(),
                }));
            }
            Err(error) => return Err(error.into()),
        }
        super::artifacts::read_bound_path_bytes(key, binding).await
    }

    async fn copy_payload(
        &self,
        binding: &str,
        destination: &Path,
    ) -> Result<(), Box<dyn std::error::Error>> {
        if let Some(mut source) = self.open_local_binding(Path::new(binding))? {
            let permissions = source.metadata()?.permissions();
            let mut output = std::fs::File::create(destination)?;
            std::io::copy(&mut source, &mut output)?;
            output.set_permissions(permissions)?;
        } else {
            tokio::fs::copy(binding, destination).await?;
        }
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
        let mut present = std::collections::HashSet::new();
        let mut external = std::collections::HashMap::new();
        for key in keys {
            let Some(binding) = registry.get(key) else {
                continue;
            };
            if let Some((pin, suffix)) = self.local_binding(Path::new(binding))? {
                if super::artifacts::regular_or_missing(pin.is_regular_file(&suffix))? {
                    present.insert(key.clone());
                }
            } else {
                external.insert(key.clone(), binding.clone());
            }
        }
        present.extend(super::artifacts::bound_regular_files(keys, &external).await?);
        Ok(present)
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

#[derive(Debug)]
struct Authority {
    pin: Arc<Pin>,
    family: Option<String>,
}
fn capture(root: &StateRoot, family: Option<String>) -> Arc<Result<Authority, String>> {
    let pin = match root {
        StateRoot::Path(path) => Pin::capture(path)
            .map(Arc::new)
            .map_err(|error| error.to_string()),
        StateRoot::Temp(owner) => Ok(owner.pin().clone()),
    };
    Arc::new(pin.map(|pin| Authority { pin, family }))
}
fn physical_error(context: &str, error: impl std::fmt::Display) -> StateError {
    StateError::Other(format!("{context}: {error}"))
}
fn matches_family(name: &std::ffi::OsStr, key: &str, dotted: bool) -> bool {
    let Some(suffix) = name
        .as_bytes()
        .strip_prefix(key.as_bytes())
        .and_then(|tail| tail.strip_prefix(b"-"))
    else {
        return false;
    };
    (suffix.len() == 4 && suffix.iter().all(u8::is_ascii_digit))
        || (dotted && suffix.starts_with(b"."))
}
struct PhysicalObservation {
    pin: Arc<Pin>,
    checkpoint: CheckpointSnapshot,
    evidence: pinned::FileEvidence,
}
impl PhysicalObservation {
    fn observe(pin: Arc<Pin>) -> Result<Self, StateError> {
        let (bytes, evidence) = pin
            .observe("state.json")
            .map_err(|error| physical_error(&format!("read state entry {:?}", pin.name), error))?;
        Ok(Self {
            pin,
            checkpoint: CheckpointSnapshot::from_bytes(bytes),
            evidence,
        })
    }
    fn revalidate(&self) -> Result<(), StateError> {
        self.pin
            .revalidate(&self.evidence, self.checkpoint.bytes())
            .map_err(|error| physical_error("revalidate observed state namespace", error))
    }
}
impl DeletionCandidate for PhysicalObservation {
    fn checkpoint(&self) -> &CheckpointSnapshot {
        &self.checkpoint
    }
    fn remove(self: Box<Self>) -> Result<(), StateError> {
        self.revalidate()?;
        self.pin
            .remove_validated()
            .map_err(|error| physical_error("remove observed state namespace", error))
    }
}
impl FileSystemStateStore {
    fn deletions(
        &self,
    ) -> Box<dyn Iterator<Item = Result<Box<dyn DeletionCandidate>, StateError>> + '_> {
        let authority = match self.authority.as_ref() {
            Ok(authority) => authority,
            Err(error) => {
                return Box::new(std::iter::once(Err(physical_error(
                    "state deletion authority unavailable",
                    error,
                ))))
            }
        };
        if let Err(error) = authority.pin.validate() {
            return Box::new(std::iter::once(Err(physical_error(
                "state deletion authority stale",
                error,
            ))));
        }
        let mut names = match &authority.family {
            None => vec![Ok(authority.pin.name.clone())],
            Some(key) => match authority.pin.entries() {
                Ok(names) => names
                    .into_iter()
                    .filter(|name| match name {
                        Ok(name) => matches_family(name, key, true),
                        Err(_) => true,
                    })
                    .collect(),
                Err(error) => {
                    return Box::new(std::iter::once(Err(physical_error(
                        "enumerate state family",
                        error,
                    ))))
                }
            },
        };
        names.sort_by_key(|name| name.as_ref().ok() == Some(&authority.pin.name));
        Box::new(names.into_iter().map(move |name| {
            let name =
                name.map_err(|error| physical_error("enumerate state family entry", error))?;
            let pin = if name == authority.pin.name {
                authority
                    .pin
                    .validate()
                    .map_err(|error| physical_error("selected state entry changed", error))?;
                authority.pin.clone()
            } else {
                Arc::new(authority.pin.sibling(name.clone()).map_err(|error| {
                    physical_error(&format!("observe state entry {name:?}"), error)
                })?)
            };
            Ok(Box::new(PhysicalObservation::observe(pin)?) as Box<dyn DeletionCandidate>)
        }))
    }
    #[cfg(test)]
    pub(super) fn opening_candidate(self) -> Result<OpeningCandidate, StateError> {
        let authority = self
            .authority
            .as_ref()
            .as_ref()
            .map_err(|error| physical_error("opening authority unavailable", error))?;
        authority
            .pin
            .validate()
            .map_err(|error| physical_error("opening authority stale", error))?;
        let pin = authority.pin.clone();
        let observation = PhysicalObservation::observe(pin)?;
        Ok(OpeningCandidate {
            store: self,
            observation,
        })
    }
}

pub(super) struct OpeningCandidate {
    store: FileSystemStateStore,
    observation: PhysicalObservation,
}
impl OpeningCandidate {
    pub(super) fn checkpoint(&self) -> &CheckpointSnapshot {
        &self.observation.checkpoint
    }
    pub(super) fn prepare_handoff(
        self,
    ) -> Result<(HashMap<String, String>, PendingRootCapture), StateError> {
        self.observation.revalidate()?;
        let registry = self
            .observation
            .pin
            .optional("registry.json")
            .ok()
            .flatten();
        let base = super::artifacts::decode_base_registry(registry.as_deref()).unwrap_or_default();
        Ok((base, PendingRootCapture(self)))
    }
}

pub(super) struct PendingRootCapture(OpeningCandidate);

impl PendingRootCapture {
    pub(super) fn finish(
        self,
        bindings: HashMap<String, String>,
    ) -> Result<Box<dyn StateStore + Send + Sync>, StateError> {
        let mut candidate = self.0;
        let bindings = bindings
            .into_values()
            .map(PathBuf::from)
            .collect::<Vec<_>>();
        let pin = candidate
            .observation
            .pin
            .capture_binding_roots(&bindings)
            .map_err(|error| physical_error("capture artifact root identities", error))?;
        candidate.observation.revalidate()?;
        candidate.store.io = Some(Arc::new(pin));
        Ok(Box::new(candidate.store))
    }
}

pub(super) fn open_candidates(
    id: &str,
) -> Box<dyn Iterator<Item = Result<OpeningCandidate, StateError>>> {
    let parent_path = config::state_root_path();
    let physical_parent = match pinned::absolute_path(&parent_path) {
        Ok(path) => path,
        Err(error) => {
            return Box::new(std::iter::once(Err(physical_error(
                "bind state root",
                error,
            ))))
        }
    };
    let parent = match pinned::open_directory(&physical_parent) {
        Ok(parent) => Arc::new(parent),
        Err(error) => {
            return Box::new(std::iter::once(Err(physical_error(
                "open protected state root",
                error,
            ))))
        }
    };
    let names = match pinned::entries(&parent) {
        Ok(names) => names,
        Err(error) => {
            return Box::new(std::iter::once(Err(physical_error(
                "enumerate protected state root",
                error,
            ))))
        }
    };
    let mut names: Vec<_> = names
        .into_iter()
        .filter(|name| match name {
            Ok(name) => matches_family(name, id, true),
            Err(_) => true,
        })
        .collect();
    names.sort_by(|left, right| match (left, right) {
        (Err(_), Err(_)) => std::cmp::Ordering::Equal,
        (Err(_), Ok(_)) => std::cmp::Ordering::Less,
        (Ok(_), Err(_)) => std::cmp::Ordering::Greater,
        (Ok(left), Ok(right)) => right.cmp(left),
    });
    let id = id.to_owned();
    Box::new(names.into_iter().map(move |name| {
        let name =
            name.map_err(|error| physical_error("enumerate protected state entry", error))?;
        if !matches_family(&name, &id, false) {
            return Err(physical_error(
                "unselectable state leftover",
                format!("{name:?}"),
            ));
        }
        let pin = Arc::new(
            Pin::at(parent.clone(), physical_parent.clone(), name.clone())
                .map_err(|error| physical_error(&format!("observe state entry {name:?}"), error))?,
        );
        let observation = PhysicalObservation::observe(pin.clone())?;
        let store = FileSystemStateStore {
            writers: Default::default(),
            root: StateRoot::Path(parent_path.join(name)),
            authority: Arc::new(Ok(Authority {
                pin: pin.clone(),
                family: Some(id.clone()),
            })),
            io: None,
        };
        Ok(OpeningCandidate { store, observation })
    }))
}

#[cfg(test)]
mod namespace_deletion_tests {
    use super::*;
    use std::os::unix::fs::{symlink, PermissionsExt};

    #[test]
    fn retained_family_rejects_substitution_and_unsafe_configured_root() {
        let sandbox = crate::test_support::Sandbox::new();
        let id = "worker1234";
        let initial = serde_json::json!({"id": id});
        FileSystemStateStore::create(id, initial.as_object().unwrap(), false).unwrap();
        let configured = config::state_root();
        let subdir = sandbox.join("subdir");
        std::fs::create_dir(&subdir).unwrap();
        // The sandbox owns the environment lock; its guard restores this value.
        let cwd = std::env::current_dir().unwrap();
        let mut relative = PathBuf::new();
        for _ in cwd
            .components()
            .filter(|part| matches!(part, std::path::Component::Normal(_)))
        {
            relative.push("..");
        }
        #[cfg(target_os = "macos")]
        let relative_target = Path::new("/private/var").join(subdir.strip_prefix("/var").unwrap());
        #[cfg(not(target_os = "macos"))]
        let relative_target = subdir.clone();
        relative.push(relative_target.strip_prefix("/").unwrap());
        relative.push("..");
        unsafe { std::env::set_var("GREMLINS_SANDBOX_ROOT", relative) };
        let selected = crate::executor::gremlin::confirmed_store_for_fixture(id).unwrap();
        assert_eq!(selected.deletion_candidates().count(), 1);
        let observed = selected.deletion_candidates().next().unwrap().unwrap();
        std::fs::remove_dir(&subdir).unwrap();
        symlink(sandbox.path(), &subdir).unwrap();
        assert!(open_candidates(id).all(|entry| entry.is_err()));
        assert!(observed.remove().is_err());
        assert!(configured.join(format!("{id}-0001/state.json")).exists());
        std::fs::remove_file(&subdir).unwrap();
        std::fs::create_dir(&subdir).unwrap();
        selected
            .deletion_candidates()
            .next()
            .unwrap()
            .unwrap()
            .remove()
            .unwrap();
        assert!(!configured.join(format!("{id}-0001")).exists());
        let store = FileSystemStateStore::create(id, initial.as_object().unwrap(), false).unwrap();
        let other = sandbox.join("other-state");
        std::fs::create_dir(&other).unwrap();
        let outside = other.join(format!("{id}-0001"));
        std::fs::create_dir(&outside).unwrap();
        std::fs::write(
            outside.join("state.json"),
            serde_json::to_vec(&initial).unwrap(),
        )
        .unwrap();
        let retained = sandbox.join("retained-state");
        std::fs::rename(&configured, &retained).unwrap();
        symlink(&other, &configured).unwrap();
        assert!(super::super::fixture_disk_store(id).is_ok());
        assert!(store.deletion_candidates().next().unwrap().is_err());
        let ordinary = super::super::fixture_disk_store(id).unwrap();
        assert!(ordinary.deletion_candidates().next().unwrap().is_err());
        assert!(open_candidates(id).all(|entry| entry.is_err()));
        assert!(outside.join("state.json").exists());
        assert!(retained.join(format!("{id}-0001/state.json")).exists());

        let linked_prefix = sandbox.join("linked-parent");
        symlink(&other, &linked_prefix).unwrap();
        unsafe { std::env::set_var("GREMLINS_SANDBOX_ROOT", linked_prefix.join("missing-state")) };
        assert!(open_candidates(id).all(|entry| entry.is_err()));
        assert!(!other.join("missing-state").exists());
    }

    #[tokio::test]
    async fn handed_off_namespace_never_reads_substitute_bytes() {
        #[cfg(target_os = "macos")]
        let parent = tempfile::tempdir_in("/private/tmp").unwrap();
        #[cfg(not(target_os = "macos"))]
        let parent = tempfile::tempdir().unwrap();
        let id = format!("fixture{}", super::super::secure_token_hex(8).unwrap());
        std::fs::create_dir(parent.path().join("subdir")).unwrap();
        let cwd = std::env::current_dir().unwrap();
        let mut relative = PathBuf::new();
        for _ in cwd
            .components()
            .filter(|part| matches!(part, std::path::Component::Normal(_)))
        {
            relative.push("..");
        }
        relative.push(parent.path().strip_prefix("/").unwrap());
        relative.push("subdir/../Runs/k-0001");
        let original = cwd.join(&relative);
        let outside = parent.path().join("outside");
        let mixed = parent.path().join("runs/K-0001");
        let neighbor = parent.path().join("neighbor");
        let detour = parent
            .path()
            .join("..")
            .join(parent.path().file_name().unwrap())
            .join("Runs/k-0001/artifacts/input");
        for root in [&original, &outside] {
            std::fs::create_dir_all(root.join("definition-revisions")).unwrap();
            std::fs::create_dir_all(root.join("bin")).unwrap();
            std::fs::write(
                root.join("state.json"),
                serde_json::to_vec(&serde_json::json!({
                    "id": id,
                    "definition_revision": "same"
                }))
                .unwrap(),
            )
            .unwrap();
        }
        std::fs::write(
            original.join("definition-revisions/same.json"),
            b"original archive",
        )
        .unwrap();
        std::fs::write(original.join("bin/script"), b"original script").unwrap();
        std::fs::write(
            outside.join("definition-revisions/same.json"),
            b"outside archive",
        )
        .unwrap();
        std::fs::write(outside.join("bin/script"), b"outside script").unwrap();
        for root in [&original, &outside] {
            std::fs::create_dir(root.join("artifacts")).unwrap();
            std::fs::write(
                root.join("artifacts/input"),
                if root == &original {
                    b"original"
                } else {
                    b"outside!"
                },
            )
            .unwrap();
            std::fs::set_permissions(
                root.join("artifacts/input"),
                std::fs::Permissions::from_mode(if root == &original { 0o751 } else { 0o600 }),
            )
            .unwrap();
            symlink("input", root.join("artifacts/link")).unwrap();
            let binding = parent.path().join("Runs/k-0001/artifacts/input");
            #[cfg(target_os = "macos")]
            let binding = Path::new("/tmp").join(binding.strip_prefix("/private/tmp").unwrap());
            let registry = serde_json::json!({
                "artifact://input": binding.to_str().unwrap(),
                "artifact://detour": detour,
                "artifact://missing": original.join("artifacts/missing"),
                "artifact://unreadable": original.join("artifacts/unreadable"),
                "artifact://link": original.join("artifacts/link"),
                "artifact://relative": relative.join("artifacts/input"),
                "artifact://dot": Path::new(".").join(&relative).join("artifacts/input"),
            });
            std::fs::write(
                root.join("registry.json"),
                serde_json::to_vec(&registry).unwrap(),
            )
            .unwrap();
        }
        std::fs::write(original.join("artifacts/unreadable"), b"metadata only").unwrap();
        std::fs::set_permissions(
            original.join("artifacts/unreadable"),
            std::fs::Permissions::from_mode(0o000),
        )
        .unwrap();
        std::fs::create_dir(outside.join("artifacts/unreadable")).unwrap();
        std::fs::create_dir_all(&mixed).unwrap();
        let identity = |path: &Path| {
            use std::os::unix::fs::MetadataExt;
            let metadata = std::fs::metadata(path).unwrap();
            (metadata.dev(), metadata.ino())
        };
        let mixed_is_local = identity(&mixed) == identity(&original);
        std::fs::create_dir_all(neighbor.join("artifacts")).unwrap();
        if !mixed_is_local {
            std::fs::create_dir(mixed.join("artifacts")).unwrap();
            std::fs::write(mixed.join("artifacts/input"), b"case sibling").unwrap();
            std::fs::set_permissions(
                mixed.join("artifacts/input"),
                std::fs::Permissions::from_mode(0o640),
            )
            .unwrap();
            std::fs::create_dir(mixed.join("artifacts/marker")).unwrap();
        }
        std::fs::write(original.join("artifacts/marker"), b"original metadata").unwrap();
        std::fs::create_dir(outside.join("artifacts/marker")).unwrap();
        std::fs::write(neighbor.join("artifacts/input"), b"neighbor bytes").unwrap();
        std::fs::set_permissions(
            neighbor.join("artifacts/input"),
            std::fs::Permissions::from_mode(0o604),
        )
        .unwrap();
        std::fs::write(neighbor.join("artifacts/marker"), b"neighbor metadata").unwrap();
        let mut registry: serde_json::Value =
            serde_json::from_slice(&std::fs::read(original.join("registry.json")).unwrap())
                .unwrap();
        registry["artifact://mixed"] = serde_json::json!(outside.join("artifacts/input"));
        registry["artifact://mixed-marker"] = serde_json::json!(mixed.join("artifacts/marker"));
        registry["artifact://neighbor"] = serde_json::json!(neighbor.join("artifacts/input"));
        registry["artifact://neighbor-marker"] =
            serde_json::json!(neighbor.join("artifacts/marker"));
        std::fs::write(
            original.join("registry.json"),
            serde_json::to_vec(&registry).unwrap(),
        )
        .unwrap();
        let mut checkpoint = serde_json::json!({
            "id": id,
            "definition_revision": "same",
            "published_outputs": {"artifact://mixed": mixed.join("artifacts/input")}
        });
        std::fs::write(
            original.join("state.json"),
            serde_json::to_vec(&checkpoint).unwrap(),
        )
        .unwrap();
        let slot = std::sync::Mutex::new(Some(FileSystemStateStore::from_path(original.clone())));
        let registered_id = id.clone();
        let _registration = super::super::backend::register(&id, move |candidate| {
            if candidate != registered_id {
                return None;
            }
            Some(slot.lock().unwrap().take().map_or_else(
                || Err(StateError::Other("fixture backing already opened".into())),
                |store| {
                    Ok(Some(super::super::backend::RegisteredStore::Filesystem(
                        store,
                    )))
                },
            ))
        });
        let store = crate::executor::gremlin::confirmed_store_for_fixture(&id).unwrap();
        assert_eq!(
            crate::executor::gremlin::ArtifactReader::new(store.as_ref())
                .read_bound_bytes("artifact://input")
                .await
                .unwrap(),
            b"original"
        );
        assert_eq!(store.read_blob("bin/script").unwrap(), b"original script");
        assert_eq!(
            super::super::blob_names::read_definition_archive(store.as_ref(), "same").unwrap(),
            b"original archive"
        );
        let mixed_bytes: &[u8] = if mixed_is_local {
            b"original"
        } else {
            b"case sibling"
        };
        std::fs::rename(&original, parent.path().join("moved")).unwrap();
        symlink(&outside, &original).unwrap();
        assert_eq!(std::fs::read(&detour).unwrap(), b"outside!");
        assert!(
            crate::executor::gremlin::ArtifactReader::new(store.as_ref())
                .read_bound_bytes("artifact://detour")
                .await
                .is_err()
        );
        for (name, expected, mode) in [
            (
                "mixed",
                mixed_bytes,
                if mixed_is_local { 0o751 } else { 0o640 },
            ),
            ("neighbor", b"neighbor bytes".as_slice(), 0o604),
        ] {
            let key = format!("artifact://{name}");
            assert_eq!(
                crate::executor::gremlin::ArtifactReader::new(store.as_ref())
                    .read_bound_bytes(&key)
                    .await
                    .unwrap(),
                expected
            );
            let destination = parent.path().join(format!("exported-{name}"));
            assert!(
                crate::executor::gremlin::ArtifactReader::new(store.as_ref())
                    .copy_bound_to(&key, &destination)
                    .await
                    .unwrap()
            );
            assert_eq!(std::fs::read(&destination).unwrap(), expected);
            assert_eq!(
                std::fs::metadata(&destination)
                    .unwrap()
                    .permissions()
                    .mode()
                    & 0o777,
                mode
            );
        }
        let metadata_keys = [
            "artifact://mixed-marker".to_owned(),
            "artifact://neighbor-marker".to_owned(),
        ];
        let mut expected_metadata = std::collections::HashSet::from([metadata_keys[1].clone()]);
        if mixed_is_local {
            expected_metadata.insert(metadata_keys[0].clone());
        }
        assert_eq!(
            crate::executor::gremlin::ArtifactReader::new(store.as_ref())
                .bound_regular_files(&metadata_keys)
                .await
                .unwrap(),
            expected_metadata
        );
        let live_root = if mixed_is_local {
            parent.path().join("moved")
        } else {
            mixed.clone()
        };
        std::fs::write(live_root.join("artifacts/changed"), b"live suffix").unwrap();
        std::fs::set_permissions(
            live_root.join("artifacts/changed"),
            std::fs::Permissions::from_mode(0o710),
        )
        .unwrap();
        checkpoint["published_outputs"]["artifact://mixed"] =
            serde_json::json!(mixed.join("artifacts/changed"));
        std::fs::write(
            parent.path().join("moved/state.json"),
            serde_json::to_vec(&checkpoint).unwrap(),
        )
        .unwrap();
        assert_eq!(
            crate::executor::gremlin::ArtifactReader::new(store.as_ref())
                .read_bound_bytes("artifact://mixed")
                .await
                .unwrap(),
            b"live suffix"
        );
        let destination = parent.path().join("exported-changed");
        assert!(
            crate::executor::gremlin::ArtifactReader::new(store.as_ref())
                .copy_bound_to("artifact://mixed", &destination)
                .await
                .unwrap()
        );
        assert_eq!(std::fs::read(&destination).unwrap(), b"live suffix");
        assert_eq!(
            std::fs::metadata(&destination)
                .unwrap()
                .permissions()
                .mode()
                & 0o777,
            0o710
        );
        let changed_keys = ["artifact://mixed".to_owned()];
        assert_eq!(
            crate::executor::gremlin::ArtifactReader::new(store.as_ref())
                .bound_regular_files(&changed_keys)
                .await
                .unwrap(),
            changed_keys.into_iter().collect()
        );
        assert_eq!(
            store.read_blob("definition-revisions/same.json").unwrap(),
            b"original archive"
        );
        assert_eq!(store.read_blob("bin/script").unwrap(), b"original script");
        assert_eq!(store.list_blobs("bin/").unwrap(), vec!["bin/script"]);
        assert_eq!(
            crate::executor::gremlin::ArtifactReader::new(store.as_ref())
                .read_bound_bytes("artifact://input")
                .await
                .unwrap(),
            b"original"
        );
        for name in ["relative", "dot"] {
            let key = format!("artifact://{name}");
            assert_eq!(
                crate::executor::gremlin::ArtifactReader::new(store.as_ref())
                    .read_bound_bytes(&key)
                    .await
                    .unwrap(),
                b"original"
            );
            let destination = parent.path().join(format!("exported-{name}"));
            assert!(
                crate::executor::gremlin::ArtifactReader::new(store.as_ref())
                    .copy_bound_to(&key, &destination)
                    .await
                    .unwrap()
            );
            assert_eq!(std::fs::read(&destination).unwrap(), b"original");
            assert_eq!(
                std::fs::metadata(&destination)
                    .unwrap()
                    .permissions()
                    .mode()
                    & 0o777,
                0o751
            );
        }
        let destination = parent.path().join("exported");
        assert!(
            crate::executor::gremlin::ArtifactReader::new(store.as_ref())
                .copy_bound_to("artifact://input", &destination)
                .await
                .unwrap()
        );
        assert_eq!(std::fs::read(&destination).unwrap(), b"original");
        assert_eq!(
            std::fs::metadata(&destination)
                .unwrap()
                .permissions()
                .mode()
                & 0o777,
            0o751
        );
        let missing = crate::executor::gremlin::ArtifactReader::new(store.as_ref())
            .read_bound_bytes("artifact://missing")
            .await
            .unwrap_err();
        assert!(missing.is::<MissingArtifact>());
        assert_eq!(
            missing.to_string(),
            MissingArtifact {
                key: "artifact://missing".to_owned()
            }
            .to_string()
        );
        let keys =
            ["unreadable", "link", "relative", "dot"].map(|name| format!("artifact://{name}"));
        assert_eq!(
            crate::executor::gremlin::ArtifactReader::new(store.as_ref())
                .bound_regular_files(&keys)
                .await
                .unwrap(),
            keys.into_iter().collect()
        );
        assert!(
            crate::executor::gremlin::ArtifactReader::new(store.as_ref())
                .read_bound_bytes("artifact://link")
                .await
                .is_err()
        );
        let mut writer = store.append_stream("command_logs/clean.log").await.unwrap();
        writer.write(b"original log").await.unwrap();
        writer.sync().await.unwrap();
        writer.close().await.unwrap();
        assert!(!outside.join("command_logs").exists());
        assert!(store.try_exists("artifacts").unwrap());
        assert!(store.try_exists("artifacts/unreadable").unwrap());
        assert!(!store.try_exists("absent/child").unwrap());
        let blob = "definition-revisions/nested/complete.json";
        let moved = parent.path().join("moved");
        let containing = moved.join("definition-revisions/nested");
        assert!(
            super::super::durable::with_blob_fault(BlobFault::BeforeLink, || {
                store.publish_blob_if_absent(blob, b"complete winner")
            })
            .is_err()
        );
        assert!(!moved.join(blob).exists());
        assert_eq!(std::fs::read_dir(&containing).unwrap().count(), 0);
        assert!(store
            .publish_blob_if_absent(blob, b"complete winner")
            .unwrap());
        assert!(!store.publish_blob_if_absent(blob, b"loser").unwrap());
        assert_eq!(std::fs::read(moved.join(blob)).unwrap(), b"complete winner");
        assert_eq!(store.read_blob(blob).unwrap(), b"complete winner");
        assert_eq!(std::fs::read_dir(&containing).unwrap().count(), 1);
        assert!(!outside.join("definition-revisions/nested").exists());
        store.publish_blob_if_absent("closed", b"").unwrap();
        assert_eq!(std::fs::read(moved.join("closed")).unwrap(), b"");
        assert!(!outside.join("closed").exists());
        assert!(store.deletion_candidates().next().unwrap().is_err());
    }

    #[test]
    fn exact_root_deletion_spares_siblings_and_replacements() {
        let parent = tempfile::tempdir().unwrap();
        let root = parent.path().join("selected-0001");
        let sibling = parent.path().join("selected-0002");
        let checkpoint = br#"{"id":"selected"}"#;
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
        std::fs::create_dir(&root).unwrap();
        std::fs::write(root.join("state.json"), checkpoint).unwrap();
        assert!(store.deletion_candidates().next().unwrap().is_err());
        for directory in [&root, &sibling] {
            assert_eq!(
                std::fs::read(directory.join("state.json")).unwrap(),
                checkpoint
            );
        }
    }

    #[test]
    fn temporary_state_last_owner_removes_only_original() {
        let initial = serde_json::json!({"id": "temporary"});
        let owner = Arc::new(
            FileSystemStateStore::create("temporary", initial.as_object().unwrap(), true).unwrap(),
        );
        let path = owner.root_dir().to_owned();
        let clone = owner.clone();
        drop(owner);
        assert!(path.exists());
        drop(clone);
        assert!(!path.exists());

        let owner = Arc::new(
            FileSystemStateStore::create("temporary", initial.as_object().unwrap(), true).unwrap(),
        );
        let path = owner.root_dir().to_owned();
        let moved = path.with_extension("moved");
        let clone = owner.clone();
        std::fs::rename(&path, &moved).unwrap();
        std::fs::create_dir(&path).unwrap();
        std::fs::write(path.join("sentinel"), b"replacement").unwrap();
        drop(owner);
        drop(clone);
        assert_eq!(
            std::fs::read(path.join("sentinel")).unwrap(),
            b"replacement"
        );
        std::fs::remove_dir_all(&path).unwrap();
        std::fs::remove_dir_all(&moved).unwrap();

        let owner = Arc::new(
            FileSystemStateStore::create("temporary", initial.as_object().unwrap(), true).unwrap(),
        );
        let path = owner.root_dir().to_owned();
        owner
            .deletion_candidates()
            .next()
            .unwrap()
            .unwrap()
            .remove()
            .unwrap();
        assert!(!path.exists());
        std::fs::create_dir(&path).unwrap();
        std::fs::write(path.join("sentinel"), b"replacement").unwrap();
        drop(owner);
        assert_eq!(
            std::fs::read(path.join("sentinel")).unwrap(),
            b"replacement"
        );
        std::fs::remove_dir_all(path).unwrap();
    }
}
