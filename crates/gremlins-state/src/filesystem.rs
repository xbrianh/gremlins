//! Filesystem-backed storage and literal-key sibling publication.
use super::blob_names::{validate_blob_name, validate_blob_write_name};
use super::contracts::{
    check_writer, validate_replacements, ArtifactSource, BlockingWriters, CheckpointAppend,
    CheckpointReplacement, CheckpointSnapshot, CheckpointVersion, CheckpointWrite, StateError,
    StateStore, StreamChunk, StreamWriter, SuccessorWrite, WriterLease, HISTORY_STREAM,
};
use super::durable::sync_blob_directory;
use super::durable::{acquire_lock, copy_dir_sync, durable_replace, RemoveOnDrop};
use super::namespace::CreateError;
use crate::{Label, Uri};
use serde_json::{Map, Value};
use std::collections::HashSet;
use std::io::Read;
use std::os::unix::fs::OpenOptionsExt;
use std::path::{Path, PathBuf};
use std::sync::Arc;

#[cfg(any(test, feature = "test-support"))]
struct AdmissionPause {
    root: PathBuf,
    admitted: tokio::sync::oneshot::Sender<()>,
    release: std::sync::mpsc::Receiver<()>,
}

#[cfg(any(test, feature = "test-support"))]
static ADMISSION_PAUSES: std::sync::Mutex<Vec<AdmissionPause>> = std::sync::Mutex::new(Vec::new());

#[cfg(any(test, feature = "test-support"))]
fn pause_admitted_mutation(root: &Path) {
    let pause = {
        let mut pauses = ADMISSION_PAUSES.lock().unwrap();
        pauses
            .iter()
            .position(|pause| pause.root == root)
            .map(|index| pauses.remove(index))
    };
    if let Some(pause) = pause {
        let _ = pause.admitted.send(());
        let _ = pause.release.recv();
    }
}

fn cleanup_replacement_temps(
    root: &Path,
    replacements: &[CheckpointReplacement],
) -> Result<(), StateError> {
    let destinations =
        std::iter::once("state.json").chain(replacements.iter().map(CheckpointReplacement::name));
    for destination in destinations {
        cleanup_destination_temps(&root.join(destination))?;
    }
    Ok(())
}

fn cleanup_destination_temps(destination: &Path) -> Result<(), StateError> {
    let parent = destination
        .parent()
        .ok_or_else(|| StateError::Other("replacement blob has no parent".into()))?;
    let prefix = super::durable::replacement_temp_prefix(destination)?;
    let entries = match std::fs::read_dir(parent) {
        Ok(entries) => entries,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(()),
        Err(error) => return Err(error.into()),
    };
    for entry in entries {
        let entry = entry?;
        let name = entry.file_name();
        let Some(name) = name.to_str() else { continue };
        let random = name
            .strip_prefix(&prefix)
            .and_then(|name| name.strip_suffix(".tmp"));
        if random.is_some_and(|random| {
            random.len() == 24 && random.bytes().all(|b| b.is_ascii_hexdigit())
        }) {
            std::fs::remove_file(entry.path())?;
        }
    }
    Ok(())
}

fn delete_blob_file(root: &StateRoot, name: &str) -> Result<(), StateError> {
    validate_blob_write_name(name)?;
    let path = root.path().join(name);
    let parent = path
        .parent()
        .ok_or_else(|| StateError::Other("blob has no parent".into()))?;
    let absent = match std::fs::remove_file(&path) {
        Ok(()) => false,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => true,
        Err(error) => return Err(error.into()),
    };
    let directory = match std::fs::File::open(parent) {
        Ok(directory) => directory,
        Err(error) if absent && error.kind() == std::io::ErrorKind::NotFound => return Ok(()),
        Err(error) => return Err(error.into()),
    };
    Ok(super::durable::sync(&directory)?)
}

fn prepare_blob_parent(root: &Path, path: &Path) -> Result<(), StateError> {
    let parent = path
        .parent()
        .ok_or_else(|| StateError::Other("blob has no parent".into()))?;
    std::fs::create_dir_all(parent)?;
    let relative = parent
        .strip_prefix(root)
        .map_err(|_| StateError::Other("blob parent is outside backing root".into()))?;
    let mut containing = PathBuf::new();
    for component in relative.components() {
        sync_blob_directory(root, &containing)?;
        containing.push(component);
    }
    Ok(())
}

fn require_absent_checkpoint(path: &Path) -> Result<(), CreateError> {
    if path.try_exists()? {
        return Err(CreateError::Conflict);
    }
    Ok(())
}

fn read_checkpoint_snapshot(root: &StateRoot) -> Result<CheckpointSnapshot, StateError> {
    let mut file = std::fs::OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_NONBLOCK)
        .open(root.path().join("state.json"))?;
    if !file.metadata()?.is_file() {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            "nonregular checkpoint: state.json is not a regular file",
        )
        .into());
    }
    let mut bytes = Vec::new();
    file.read_to_end(&mut bytes)?;
    Ok(CheckpointSnapshot::from_bytes(bytes))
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
    summary: &Map<String, Value>,
    replacements: &[CheckpointReplacement],
) -> Result<CheckpointWrite, StateError> {
    let sf = root.path().join("state.json");
    let _lock = acquire_lock(&sf)?;
    check_writer(lease)?;
    validate_replacements(replacements)?;
    let lock_path = super::durable::lock_path(&sf);
    let lock_name = lock_path
        .file_name()
        .expect("checkpoint lock has a filename")
        .to_string_lossy();
    for companion in replacements {
        if companion
            .name()
            .split('/')
            .next()
            .is_some_and(|first| first.eq_ignore_ascii_case(&lock_name))
        {
            return Err(StateError::Other(
                "replacement targets checkpoint writer lock".into(),
            ));
        }
    }
    if !checkpoint_matches(&sf, expected, replacement)? {
        return Ok(CheckpointWrite::Conflict);
    }
    cleanup_replacement_temps(root.path(), replacements)?;
    for companion in replacements {
        let path = root.path().join(companion.name());
        prepare_blob_parent(root.path(), &path)?;
        durable_replace(&path, companion.bytes())?;
    }
    write_summary(root.path(), summary)?;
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

    fn checkpoint_path(&self) -> PathBuf {
        self.path().join(super::blob_names::CHECKPOINT)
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
}

impl FileSystemStateStore {
    pub(super) fn state_file(&self) -> PathBuf {
        self.root.checkpoint_path()
    }

    /// Prepare a persisted backing, publishing its checkpoint last.
    pub(super) fn persisted(
        self,
        initial: &Map<String, Value>,
        summary: &Map<String, Value>,
        labels: &[Label],
        lease: &WriterLease,
    ) -> Result<Self, CreateError> {
        use super::durable::sync;
        use super::durable::{durable_replace_phased, ReplaceError};
        use std::fs::File;

        super::labels::validate(labels)?;
        let bytes = serde_json::to_vec(initial)?;
        let store = self;
        let checkpoint = store.state_file();
        require_absent_checkpoint(&checkpoint)?;
        check_writer(lease)?;
        let parent = store.root.path().parent().expect("attempt has a parent");
        std::fs::create_dir_all(parent)?;
        check_writer(lease)?;
        let created = match std::fs::create_dir(store.root.path()) {
            Ok(()) => true,
            Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => false,
            Err(error) => return Err(error.into()),
        };
        let _lock = acquire_lock(&checkpoint)?;
        if !created {
            check_writer(lease)?;
        }
        require_absent_checkpoint(&checkpoint)?;
        std::fs::create_dir_all(store.root.path().join("artifacts"))?;
        sync(&File::open(store.root.path().join("artifacts"))?)?;
        sync(&File::open(store.root.path())?)?;
        sync(&File::open(
            store.root.path().parent().expect("attempt has a parent"),
        )?)?;
        super::labels::write(store.root.path(), labels)?;
        write_summary(store.root.path(), summary)?;
        match durable_replace_phased(&checkpoint, &bytes) {
            Ok(()) => Ok(store),
            Err(ReplaceError::BeforeRename(error)) => Err(error.into()),
            Err(ReplaceError::AfterRename(error)) => {
                let cleanup = std::fs::remove_file(&checkpoint)
                    .and_then(|()| sync(&File::open(store.root.path())?));
                if let Err(cleanup_error) = cleanup {
                    log::warn!("failed to remove initial checkpoint after publication failure: {cleanup_error}");
                }
                Err(error.into())
            }
        }
    }

    /// Seed a private temporary backing, retaining its lifetime with the store.
    pub(super) fn ephemeral(
        initial: &Map<String, Value>,
        summary: &Map<String, Value>,
        labels: &[Label],
        writers: BlockingWriters,
    ) -> Result<Self, StateError> {
        super::labels::validate(labels)?;
        let root = StateRoot::Temp(Arc::new(tempfile::TempDir::new()?));
        std::fs::create_dir(root.path().join("artifacts"))?;
        let store = Self { writers, root };
        super::labels::write(store.root.path(), labels)?;
        write_summary(store.root.path(), summary)?;
        durable_replace(&store.state_file(), &serde_json::to_vec(initial)?)?;
        Ok(store)
    }

    /// A private temporary backing seeded with `{}`, removed with its last clone.
    #[cfg(any(test, feature = "test-support"))]
    pub(super) fn temporary() -> Self {
        Self::ephemeral(&Map::new(), &Map::new(), &[], Default::default())
            .expect("temporary state store")
    }

    /// Open an explicit backing for internal storage tests.
    #[cfg(any(test, feature = "test-support"))]
    pub(super) fn from_path(state_dir: PathBuf) -> Self {
        Self::selected(state_dir)
    }

    pub(super) fn selected(path: PathBuf) -> Self {
        Self {
            writers: Default::default(),
            root: StateRoot::Path(path),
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
        })
    }
}

#[async_trait::async_trait]
impl StateStore for FileSystemStateStore {
    async fn labels(&self) -> Result<Vec<Label>, StateError> {
        let root = self.root.clone();
        tokio::task::spawn_blocking(move || super::labels::read(root.path()))
            .await
            .map_err(|error| StateError::Other(error.to_string()))?
    }

    async fn update_labels(&self, add: &[Label], remove: &[Label]) -> Result<(), StateError> {
        if add.iter().any(|label| remove.contains(label)) {
            return Err(StateError::Other(
                "a label cannot be both added and removed".into(),
            ));
        }
        let add = add.to_vec();
        let remove = remove.to_vec();
        let root = self.root.clone();
        self.writers
            .run(move |lease| {
                let path = root.path().join(super::labels::STORAGE_NAME);
                let _lock = acquire_lock(&path)?;
                check_writer(lease)?;
                let mut labels: std::collections::BTreeSet<_> =
                    super::labels::read(root.path())?.into_iter().collect();
                labels.extend(add.iter().cloned());
                super::labels::validate(&labels.iter().cloned().collect::<Vec<_>>())?;
                for label in remove {
                    labels.remove(&label);
                }
                #[cfg(any(test, feature = "test-support"))]
                {
                    for label in &add {
                        super::probe::observe_publication(root.path(), label.as_str());
                    }
                    pause_admitted_mutation(root.path());
                }
                super::labels::write(root.path(), &labels.into_iter().collect::<Vec<_>>())
            })
            .await
    }

    async fn create_checkpoint(
        &self,
        bytes: Vec<u8>,
        summary: &Map<String, Value>,
    ) -> Result<CheckpointWrite, StateError> {
        let root = self.root.clone();
        let summary = summary.clone();
        self.writers
            .run(move |lease| {
                let _: Map<String, Value> = serde_json::from_slice(&bytes)?;
                let path = root.checkpoint_path();
                let _lock = acquire_lock(&path)?;
                check_writer(lease)?;
                #[cfg(any(test, feature = "test-support"))]
                pause_admitted_mutation(root.path());
                if path.try_exists()? {
                    return Ok(CheckpointWrite::Conflict);
                }
                write_summary(root.path(), &summary)?;
                durable_replace(&path, &bytes)?;
                Ok(CheckpointWrite::Applied)
            })
            .await
    }

    async fn append_stream(&self, name: &str) -> Result<Box<dyn StreamWriter>, StateError> {
        validate_blob_write_name(name)?;
        #[cfg(any(test, feature = "test-support"))]
        let observation = super::probe::stream_close(self.root.path(), name);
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
        #[cfg(any(test, feature = "test-support"))]
        let writer = writer.with_close_observation(observation);
        Ok(Box::new(writer))
    }

    async fn read_stream(
        &self,
        name: &str,
        range: std::ops::Range<u64>,
    ) -> Result<StreamChunk, StateError> {
        validate_blob_name(name)?;
        let root = self.root.clone();
        let name = name.to_owned();
        tokio::task::spawn_blocking(move || super::streams::read(root.path().join(name), range))
            .await
            .map_err(|error| StateError::Other(error.to_string()))?
    }

    async fn drain_writers(&self) {
        #[cfg(any(test, feature = "test-support"))]
        super::probe::observe_drain(self.root.path());
        self.writers.drain().await;
    }

    async fn read_checkpoint(&self) -> Result<CheckpointSnapshot, StateError> {
        let root = self.root.clone();
        tokio::task::spawn_blocking(move || read_checkpoint_snapshot(&root))
            .await
            .map_err(|error| StateError::Other(error.to_string()))?
    }

    async fn read_checkpoint_summary(&self) -> Result<Map<String, Value>, StateError> {
        let root = self.root.clone();
        tokio::task::spawn_blocking(move || {
            let bytes = std::fs::read(root.path().join(SUMMARY_NAME))?;
            Ok(serde_json::from_slice(&bytes)?)
        })
        .await
        .map_err(|error| StateError::Other(error.to_string()))?
    }

    async fn replace_checkpoint(
        &self,
        expected: CheckpointVersion,
        replacement: Vec<u8>,
        summary: &Map<String, Value>,
    ) -> Result<CheckpointWrite, StateError> {
        let root = self.root.clone();
        let summary = summary.clone();
        self.writers
            .run(move |lease| {
                let path = root.checkpoint_path();
                let _lock = acquire_lock(&path)?;
                check_writer(lease)?;
                #[cfg(any(test, feature = "test-support"))]
                pause_admitted_mutation(root.path());
                if !checkpoint_matches(&path, &expected, &replacement)? {
                    return Ok(CheckpointWrite::Conflict);
                }
                write_summary(root.path(), &summary)?;
                durable_replace(&path, &replacement)?;
                Ok(CheckpointWrite::Applied)
            })
            .await
    }

    async fn replace_checkpoint_with_append(
        &self,
        expected: CheckpointVersion,
        replacement: Vec<u8>,
        summary: &Map<String, Value>,
        append: CheckpointAppend,
    ) -> Result<CheckpointWrite, StateError> {
        let root = self.root.clone();
        let summary = summary.clone();
        self.writers
            .run(move |lease| {
                append.checked_end()?;
                let path = root.checkpoint_path();
                let _lock = acquire_lock(&path)?;
                check_writer(lease)?;
                #[cfg(any(test, feature = "test-support"))]
                pause_admitted_mutation(root.path());
                if !checkpoint_matches(&path, &expected, &replacement)? {
                    return Ok(CheckpointWrite::Conflict);
                }
                super::durable::durable_append(&root.path().join(HISTORY_STREAM), &append)?;
                write_summary(root.path(), &summary)?;
                durable_replace(&path, &replacement)?;
                Ok(CheckpointWrite::Applied)
            })
            .await
    }

    async fn read_blob(&self, name: &str) -> Result<Vec<u8>, StateError> {
        let root = self.root.clone();
        let name = name.to_owned();
        tokio::task::spawn_blocking(move || {
            validate_blob_name(&name)?;
            Ok(std::fs::read(root.path().join(name))?)
        })
        .await
        .map_err(|error| StateError::Other(error.to_string()))?
    }

    async fn list_blobs(&self, prefix: &str) -> Result<Vec<String>, StateError> {
        let root = self.root.clone();
        let prefix = prefix.to_owned();
        tokio::task::spawn_blocking(move || {
            validate_blob_name(&prefix)?;
            let mut names = Vec::new();
            collect_blob_names(root.path(), "", &prefix, &mut names)?;
            names.sort();
            Ok(names)
        })
        .await
        .map_err(|error| StateError::Other(error.to_string()))?
    }

    async fn exists(&self, name: &str) -> Result<bool, StateError> {
        let root = self.root.clone();
        let name = name.to_owned();
        tokio::task::spawn_blocking(move || {
            validate_blob_name(&name)?;
            Ok(root.path().join(name).try_exists()?)
        })
        .await
        .map_err(|error| StateError::Other(error.to_string()))?
    }

    async fn publish_blob_if_absent(&self, name: &str, bytes: Vec<u8>) -> Result<bool, StateError> {
        let root = self.root.clone();
        let name = name.to_owned();
        self.writers
            .run(move |lease| {
                use std::io::Write;
                validate_blob_write_name(&name)?;
                check_writer(lease)?;
                #[cfg(any(test, feature = "test-support"))]
                pause_admitted_mutation(root.path());
                #[cfg(any(test, feature = "test-support"))]
                super::probe::observe_publication(root.path(), &name);
                let path = root.path().join(&name);
                let parent = path
                    .parent()
                    .ok_or_else(|| StateError::Other("blob has no parent".into()))?;
                std::fs::create_dir_all(parent)?;
                let relative_parent = parent
                    .strip_prefix(root.path())
                    .map_err(|_| StateError::Other("blob parent is outside backing root".into()))?;
                let mut containing = PathBuf::new();
                // Include existing links: another creator may not have synced them yet.
                for component in relative_parent.components() {
                    sync_blob_directory(root.path(), &containing)?;
                    containing.push(component);
                }
                let (mut file, cleanup, tmp) = loop {
                    let tmp = parent.join(format!(".blob_..{}.tmp", uuid::Uuid::new_v4().simple()));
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
                file.write_all(&bytes)?;
                file.sync_all()?;
                drop(file);
                match std::fs::hard_link(&tmp, &path) {
                    Ok(()) => {
                        drop(cleanup);
                        sync_blob_directory(root.path(), relative_parent)?;
                        Ok(true)
                    }
                    Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => Ok(false),
                    Err(error) => Err(error.into()),
                }
            })
            .await
    }

    async fn delete_blob(&self, name: &str) -> Result<(), StateError> {
        let root = self.root.clone();
        let name = name.to_owned();
        let job = move |lease: &WriterLease| {
            validate_blob_write_name(&name)?;
            check_writer(lease)?;
            #[cfg(any(test, feature = "test-support"))]
            pause_admitted_mutation(root.path());
            delete_blob_file(&root, &name)
        };
        #[cfg(any(test, feature = "test-support"))]
        let job = super::blob_names::with_damage_context(job);
        self.writers.run(job).await
    }

    async fn replace_checkpoint_with_replacements(
        &self,
        expected: CheckpointVersion,
        replacement: Vec<u8>,
        summary: &Map<String, Value>,
        replacements: Vec<CheckpointReplacement>,
    ) -> Result<CheckpointWrite, StateError> {
        let root = self.root.clone();
        let summary = summary.clone();
        self.writers
            .run(move |lease| {
                replace_checkpoint_locked(
                    &root,
                    lease,
                    &expected,
                    &replacement,
                    &summary,
                    &replacements,
                )
            })
            .await
    }

    // --- artifact methods ---

    async fn write_artifact(
        &self,
        uri: &Uri,
        source: ArtifactSource,
    ) -> Result<(), Box<dyn std::error::Error>> {
        self.write_payload(uri, source).await
    }

    async fn read_artifact(&self, key: &str) -> Result<Vec<u8>, Box<dyn std::error::Error>> {
        let uri = Uri::parse(key)?;
        self.read_payload(&uri).await
    }

    async fn copy_artifact_to(
        &self,
        key: &str,
        destination: &Path,
    ) -> Result<(), Box<dyn std::error::Error>> {
        let uri = Uri::parse(key)?;
        self.copy_payload_to(&uri, destination).await
    }

    async fn regular_artifacts(
        &self,
        keys: &[String],
    ) -> Result<HashSet<String>, Box<dyn std::error::Error>> {
        self.regular_payloads(keys).await
    }

    async fn stage_binding_namespace(
        &self,
        name: &str,
        labels: &[Label],
    ) -> Result<Box<dyn StateStore>, Box<dyn std::error::Error>> {
        super::validate_namespace_key(name)?;
        super::labels::validate(labels)?;
        let source = Self {
            root: self.root.clone(),
            writers: self.writers.clone(),
        };
        let name = name.to_owned();
        let labels = labels.to_vec();
        let writers = source.writers.clone();
        let mut child = writers
            .run(move |lease| {
                let root = if source.root.is_temp() {
                    StateRoot::Temp(Arc::new(tempfile::TempDir::new()?))
                } else {
                    let destination = source
                        .root
                        .path()
                        .parent()
                        .ok_or_else(|| {
                            std::io::Error::new(
                                std::io::ErrorKind::InvalidInput,
                                "source has no parent",
                            )
                        })?
                        .join(&name);
                    reject_source_alias(source.root.path(), &destination)?;
                    StateRoot::Path(destination)
                };
                check_writer(lease)?;
                #[cfg(any(test, feature = "test-support"))]
                let copy_observation = super::parallel_fixture::pause_staging_copy(root.path());
                std::fs::create_dir_all(root.path())?;
                let child = FileSystemStateStore {
                    writers: source.writers.clone(),
                    root,
                };
                super::labels::write(child.root.path(), &labels)?;
                let parent_ad = source.artifact_dir();
                let child_ad = child.artifact_dir();
                std::fs::create_dir_all(&child_ad)?;
                if parent_ad.is_dir() {
                    copy_dir_sync(&parent_ad, &child_ad)?;
                }
                #[cfg(any(test, feature = "test-support"))]
                if let Some(observation) = copy_observation {
                    observation.staged(&child_ad)?;
                }
                Ok(child)
            })
            .await?;
        child.writers = Default::default();
        Ok(Box::new(child))
    }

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
    ) -> Result<SuccessorWrite, Box<dyn std::error::Error>> {
        super::labels::validate(labels)?;
        let labels = labels.to_vec();
        serde_json::from_slice::<Map<String, Value>>(checkpoint)?;
        for name in copies {
            validate_blob_name(name)?;
        }
        super::validate_namespace_key(destination_key)?;
        if self.root.is_temp() {
            return Err("namespace source must be persisted".into());
        }
        let source = self.clone();
        let destination_key = destination_key.to_owned();
        let expected = expected.clone();
        let keys = keys.to_vec();
        let checkpoint = checkpoint.to_vec();
        let summary = summary.clone();
        let copies: Vec<String> = copies.iter().map(|name| (*name).to_owned()).collect();
        let result = self
            .writers
            .run(move |lease| {
                let publication =
                    || -> Result<SuccessorWrite, Box<dyn std::error::Error + Send + Sync>> {
                        let child_dir = source
                            .root
                            .path()
                            .parent()
                            .ok_or_else(|| {
                                std::io::Error::new(
                                    std::io::ErrorKind::InvalidInput,
                                    "source has no parent",
                                )
                            })?
                            .join(destination_key);
                        reject_source_alias(source.root.path(), &child_dir)?;
                        check_writer(lease)?;
                        let child = source.hidden_fork(&child_dir)?;
                        let copies: Vec<&str> = copies.iter().map(String::as_str).collect();
                        super::labels::write(child.root.path(), &labels)?;
                        source.stage_successor(&child, &keys, &checkpoint, &summary, &copies)?;
                        let _lock = acquire_lock(&source.state_file())?;
                        if read_checkpoint_snapshot(&source.root)?.version() != &expected {
                            return Ok(SuccessorWrite::Conflict);
                        }
                        check_writer(lease)?;
                        std::fs::rename(child.root.path(), &child_dir)?;
                        let parent = child_dir.parent().expect("attempt has a parent");
                        super::durable::sync(&std::fs::File::open(parent)?)?;
                        Ok(SuccessorWrite::Published(Box::new(Self::selected(
                            child_dir,
                        ))))
                    };
                Ok(publication())
            })
            .await?;
        result.map_err(|error| error as Box<dyn std::error::Error>)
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

impl FileSystemStateStore {
    fn copy_successor_blob(&self, child: &Self, name: &str) -> Result<(), StateError> {
        let mut source = match std::fs::File::open(self.root.path().join(name)) {
            Ok(file) => file,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(()),
            Err(error) => return Err(error.into()),
        };
        let destination = child.root.path().join(name);
        prepare_blob_parent(child.root.path(), &destination)?;
        let mut target = match std::fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&destination)
        {
            Ok(file) => file,
            Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => return Ok(()),
            Err(error) => return Err(error.into()),
        };
        std::io::copy(&mut source, &mut target)?;
        super::durable::sync(&target)?;
        let parent = destination.parent().expect("blob has a parent");
        let relative = parent
            .strip_prefix(child.root.path())
            .map_err(|_| StateError::Other("blob parent is outside backing root".into()))?;
        sync_blob_directory(child.root.path(), relative)?;
        Ok(())
    }

    /// Prepare the successor's selected payloads, named blobs and checkpoint.
    fn stage_successor(
        &self,
        child: &FileSystemStateStore,
        keys: &[String],
        checkpoint: &[u8],
        summary: &Map<String, Value>,
        copies: &[&str],
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        std::fs::create_dir_all(child.artifact_dir())?;
        for key in keys {
            self.copy_retained_payload(child, key)?;
        }
        for name in copies {
            self.copy_successor_blob(child, name)?;
        }
        write_summary(child.root.path(), summary)?;
        durable_replace(&child.root.path().join("state.json"), checkpoint)?;
        Ok(())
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
        if file_name.contains("..") || is_publish_temp_blob(file_name) {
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

pub(super) const SUMMARY_NAME: &str = ".summary..";

pub(super) fn write_summary(root: &Path, summary: &Map<String, Value>) -> Result<(), StateError> {
    durable_replace(&root.join(SUMMARY_NAME), &serde_json::to_vec(summary)?)
}

#[cfg(test)]
mod replacement_durability_tests {
    use super::super::durable::{with_replace_probe, ReplaceFault};
    use super::*;
    use std::sync::Mutex;

    const SUMMARY: &str = "summary.json";
    const ROWS: &str = "rows.jsonl";
    const OLD: &[u8] = br#"{"generation":0}"#;
    const NEW: &[u8] = br#"{"generation":1}"#;
    fn companions(reverse: bool) -> Vec<CheckpointReplacement> {
        let mut items = vec![
            CheckpointReplacement::new(SUMMARY, b"checkpoint-new".to_vec()),
            CheckpointReplacement::new(ROWS, b"rows-new".to_vec()),
        ];
        if reverse {
            items.reverse();
        }
        items
    }

    fn names(reverse: bool) -> [&'static str; 3] {
        if reverse {
            [ROWS, SUMMARY, "state.json"]
        } else {
            [SUMMARY, ROWS, "state.json"]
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
            for (name, bytes) in [(SUMMARY, checkpoint), (ROWS, rows), ("state.json", state)] {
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
                FileSystemStateStore::ephemeral(&Map::new(), &Map::new(), &[], Default::default())
                    .unwrap();
            std::fs::write(store.state_file(), OLD).unwrap();
            let ordered = names(reverse);
            for name in &ordered[..2] {
                std::fs::write(store.root.path().join(name), b"old-companion").unwrap();
            }
            let expected = CheckpointSnapshot::from_bytes(OLD).version().clone();
            let events = Arc::new(Mutex::new(Vec::new()));
            let observed = events.clone();
            let root = store.root.path().to_owned();
            let (lease, _owner) = super::super::contracts::live_test_lease();
            let result = with_replace_probe(
                Box::new(move |path, point| {
                    assert_eq!(path.parent().unwrap(), root);
                    if path.file_name().unwrap() == SUMMARY_NAME {
                        return Ok(());
                    }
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
                        &Map::new(),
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
    async fn cancelled_lock_wait_is_drained_without_publication() {
        let dir = tempfile::tempdir().unwrap();
        let state = dir.path().join("state.json");
        std::fs::write(&state, OLD).unwrap();
        let orphan = dir
            .path()
            .join(".blob_..replace.state.json.0123456789abcdef01234567.tmp");
        std::fs::write(&orphan, b"retain").unwrap();
        let store = FileSystemStateStore::from_path(dir.path().to_owned());
        let lock = acquire_lock(&state).unwrap();
        let expected = CheckpointSnapshot::from_bytes(OLD).version().clone();
        let started = super::super::durable::signal_lock_attempt(&state);
        let summary = Map::new();
        let mut write = Box::pin(store.replace_checkpoint_with_replacements(
            expected,
            NEW.to_vec(),
            &summary,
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
    async fn admitted_mutations_finish_after_cancellation_and_drain() {
        for mutation in ["replace", "append", "create", "publish", "delete", "labels"] {
            let store = FileSystemStateStore::temporary();
            let snapshot = store.read_checkpoint().await.unwrap();
            if mutation == "create" {
                std::fs::remove_file(store.state_file()).unwrap();
            }
            if mutation == "delete" {
                store
                    .publish_blob_if_absent("blob", b"old".to_vec())
                    .await
                    .unwrap();
            }
            let (admitted, admission) = tokio::sync::oneshot::channel();
            let (release, released) = std::sync::mpsc::channel();
            ADMISSION_PAUSES.lock().unwrap().push(AdmissionPause {
                root: store.root.path().to_owned(),
                admitted,
                release: released,
            });
            let mut write = Box::pin(async {
                match mutation {
                    "replace" => {
                        store
                            .replace_checkpoint(
                                snapshot.version().clone(),
                                NEW.to_vec(),
                                &serde_json::Map::new(),
                            )
                            .await
                            .unwrap();
                    }
                    "append" => {
                        store
                            .replace_checkpoint_with_append(
                                snapshot.version().clone(),
                                NEW.to_vec(),
                                &serde_json::Map::new(),
                                CheckpointAppend::new(0, b"history\n".to_vec()),
                            )
                            .await
                            .unwrap();
                    }
                    "create" => {
                        store
                            .create_checkpoint(NEW.to_vec(), &serde_json::Map::new())
                            .await
                            .unwrap();
                    }
                    "publish" => {
                        store
                            .publish_blob_if_absent("blob", b"new".to_vec())
                            .await
                            .unwrap();
                    }
                    "labels" => {
                        store
                            .update_labels(&[Label::new("retained").unwrap()], &[])
                            .await
                            .unwrap();
                    }
                    "delete" => {
                        store.delete_blob("blob").await.unwrap();
                    }
                    _ => unreachable!(),
                }
            });
            assert!(futures::poll!(write.as_mut()).is_pending(), "{mutation}");
            admission.await.unwrap();
            drop(write);
            let mut drain = Box::pin(store.drain_writers());
            let pending = futures::poll!(drain.as_mut()).is_pending();
            release.send(()).unwrap();
            assert!(pending, "drain did not wait for admitted {mutation}");
            drain.await;
            match mutation {
                "replace" | "create" | "append" => {
                    assert_eq!(store.read_checkpoint().await.unwrap().bytes(), NEW);
                    if mutation == "append" {
                        assert_eq!(store.read_blob(HISTORY_STREAM).await.unwrap(), b"history\n");
                    }
                }
                "publish" => assert_eq!(store.read_blob("blob").await.unwrap(), b"new"),
                "delete" => assert!(!store.exists("blob").await.unwrap()),
                "labels" => assert_eq!(
                    store.labels().await.unwrap(),
                    [Label::new("retained").unwrap()]
                ),
                _ => unreachable!(),
            }
        }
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
        let first = probe_case(false, Some((SUMMARY, ReplaceFault::BeforeDirectorySync))).await;
        assert!(first.result.is_err());
        assert_eq!(first.events, [(SUMMARY, ReplaceFault::Start)]);
        first.assert_contents(b"checkpoint-new", b"old-companion", OLD);

        let second = probe_case(false, Some((ROWS, ReplaceFault::BeforeDirectorySync))).await;
        assert!(second.result.is_err());
        assert_eq!(
            second.events,
            [
                (SUMMARY, ReplaceFault::Start),
                (SUMMARY, ReplaceFault::AfterDirectorySync),
                (ROWS, ReplaceFault::Start),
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
                (SUMMARY, ReplaceFault::Start),
                (SUMMARY, ReplaceFault::AfterDirectorySync),
                (ROWS, ReplaceFault::Start),
                (ROWS, ReplaceFault::AfterDirectorySync),
                ("state.json", ReplaceFault::Start),
            ]
        );
        case.assert_contents(b"checkpoint-new", b"rows-new", OLD);
        assert_eq!(
            case.store
                .replace_checkpoint_with_replacements(
                    case.expected.clone(),
                    NEW.to_vec(),
                    &serde_json::Map::new(),
                    companions(false),
                )
                .await
                .unwrap(),
            CheckpointWrite::Applied
        );
        case.assert_contents(b"checkpoint-new", b"rows-new", NEW);
    }
}
