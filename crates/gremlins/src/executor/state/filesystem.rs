//! Filesystem-backed state storage and attempt lifecycle.
use super::blob_names::{replacement_blob_name, validate_blob_name, validate_blob_write_name};
use super::contracts::{check_writer, BlockingWriters, WriterLease};
use super::contracts::{
    validate_replacements, CheckpointAppend, CheckpointReplacement, CheckpointSnapshot,
    CheckpointVersion, CheckpointWrite, DurableCheckpointReplacement, LockedNamespace,
    MissingArtifact, NamespaceCompanions, RegisteredCheckpointWriter, ReservedStream, StateError,
    StateStore, StreamChunk, StreamWriter,
};
use super::durable::{
    acquire_lock, attempt_dir_path, copy_dir_sync, durable_replace, durable_replace_private,
    existing_attempt_dir, latest_attempt_dir, read_state_json, recorded_attempt_id,
    strip_attempt_suffix, write_state, RemoveOnDrop,
};
use super::durable::{acquire_lock_async, resume_write_failure};
#[cfg(test)]
use super::durable::{blob_fault, BlobFault, BlobOperation};
use super::durable::{rand_hex, sync_blob_directory, sync_open_blob_directory};
use super::fields::default_for;
use super::{history, projection, resume};
use crate::artifacts::uri::Uri;
use crate::config;
use serde_json::{Map, Value};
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

pub fn resolve_state_file(gremlin_id: Option<&str>) -> Option<PathBuf> {
    let id = gremlin_id.filter(|s| !s.is_empty())?;
    FileSystemStateStore::open(id)
        .ok()
        .map(|store| store.state_file())
}

/// Validate that a gremlin id conforms to the format rules.
///
/// Accepts only `.` hierarchy separators between `[A-Za-z0-9_-]+`
/// components. Empty components, colons, and other characters are rejected.
/// Valid ids are safe as raw filesystem path components.
///
/// Public entry point used by both [`super::StateData::new`]/[`super::StateData::open`] and
/// [`crate::executor::gremlin::validate_gremlin_id`].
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

#[derive(Debug)]
pub struct FileSystemStateStore {
    pub(super) writers: BlockingWriters,
    pub(super) root: StateRoot,
}

impl FileSystemStateStore {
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
                root: StateRoot::Temp(Arc::new(temp)),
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
        Self::open_existing(gremlin_id)?
            .ok_or_else(|| StateError::Other(format!("no state directory for {gremlin_id:?}")))
    }

    /// Open an existing store without writing, or return `None` when absent.
    pub(super) fn open_existing(gremlin_id: &str) -> Result<Option<Self>, StateError> {
        validate_gremlin_id_format(gremlin_id)?;
        Ok(existing_attempt_dir(gremlin_id)?.map(Self::from_path))
    }

    /// Open a store from an explicit path (for callers that already have a
    /// state directory path, e.g. the CLI).
    pub fn from_path(state_dir: PathBuf) -> Self {
        FileSystemStateStore {
            writers: Default::default(),
            root: StateRoot::Path(state_dir),
        }
    }

    fn hidden_fork(&self, destination: &Path) -> Result<Self, StateError> {
        let parent = destination.parent().ok_or_else(|| {
            std::io::Error::new(std::io::ErrorKind::InvalidInput, "attempt has no parent")
        })?;
        let temporary = tempfile::Builder::new()
            .prefix(".fork-to-stage-")
            .tempdir_in(parent)?;
        Ok(Self {
            writers: self.writers.clone(),
            root: StateRoot::Temp(Arc::new(temporary)),
        })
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
}

#[async_trait::async_trait]
impl StateStore for FileSystemStateStore {
    async fn append_stream(&self, name: &str) -> Result<Box<dyn StreamWriter>, StateError> {
        validate_blob_write_name(name)?;
        let root = self.root.path().to_path_buf();
        let path = root.join(name);
        let writers = self.writers.clone();
        let writer = self
            .writers
            .run(move |lease| {
                check_writer(lease)?;
                super::streams::AppendWriter::new(path, root, writers)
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

    fn state_tree(&self) -> Map<String, Value> {
        let path = self.state_file();
        let mut state = read_state_json(Some(&path));
        // Never expose an incomplete provenance array as complete to rewind.
        if history::materialize(&path, &mut state).is_err() {
            history::suppress_failed_replay(&mut state);
        }
        state
    }

    fn write_state(&self, data: &Map<String, Value>) -> Result<(), StateError> {
        write_state(self.root.path(), data)
    }

    fn replace_checkpoint_durable(
        &self,
        replacement: &DurableCheckpointReplacement,
    ) -> Result<CheckpointWrite, StateError> {
        resume::replace_checkpoint(self.root.path(), replacement)
    }

    fn recover_checkpoint(&self) -> Result<super::contracts::CheckpointRecovery, StateError> {
        resume::recover(self.root.path())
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

    async fn data_uri(&self, key: &str) -> Result<String, MissingArtifact> {
        self.data_uri(key).await
    }

    async fn copy_bound_to(
        &self,
        key: &str,
        destination: &Path,
    ) -> Result<bool, Box<dyn std::error::Error>> {
        let Ok(binding) = self.data_uri(key).await else {
            return Ok(false);
        };
        tokio::fs::copy(&binding, destination).await?;
        Ok(true)
    }

    async fn read_bound_bytes(&self, key: &str) -> Result<Vec<u8>, Box<dyn std::error::Error>> {
        self.read_bound_bytes(key).await
    }

    async fn commit(&self, key: &str, path: &str) -> Result<(), Box<dyn std::error::Error>> {
        self.commit(key, path).await
    }

    async fn write_bound_bytes(
        &self,
        uri: &Uri,
        bytes: &[u8],
    ) -> Result<String, Box<dyn std::error::Error>> {
        self.write_bound_bytes(uri, bytes).await
    }

    async fn copy_into_registry(
        &self,
        uri: &Uri,
        source: &Path,
    ) -> Result<String, Box<dyn std::error::Error>> {
        self.copy_into_registry(uri, source).await
    }

    async fn read_bindings(&self) -> Result<std::collections::HashMap<String, String>, StateError> {
        self.read_namespace_registry().await
    }

    async fn keys(&self) -> Vec<String> {
        self.keys().await
    }

    async fn bound_regular_files(
        &self,
        keys: &[String],
    ) -> Result<std::collections::HashSet<String>, Box<dyn std::error::Error>> {
        let registry = self.read_registry_strict().await?;
        super::artifacts::bound_regular_files(keys, &registry).await
    }

    async fn prepare_binding_namespace(
        &self,
        name: &str,
        remove_blob: &str,
    ) -> Result<Box<dyn StateStore + Send + Sync>, Box<dyn std::error::Error>> {
        validate_gremlin_id_format(name)?;
        validate_blob_write_name(remove_blob)?;
        let registry = self.read_namespace_registry().await?;
        let source = Self {
            root: self.root.clone(),
            writers: self.writers.clone(),
        };
        let name = name.to_owned();
        let remove_blob = remove_blob.to_owned();
        let mut child = self
            .writers
            .run(move |lease| {
                let root = if source.root.is_temp() {
                    StateRoot::Temp(Arc::new(tempfile::TempDir::new()?))
                } else {
                    let destination = attempt_dir_path(&name, 1);
                    reject_source_alias(source.root.path(), &destination)?;
                    StateRoot::Path(destination)
                };
                let child = Self {
                    writers: source.writers.clone(),
                    root,
                };
                check_writer(lease)?;
                std::fs::create_dir_all(child.root.path())?;
                child.delete_blob(&remove_blob)?;
                let parent_ad = source.artifact_dir();
                let child_ad = child.artifact_dir();
                std::fs::create_dir_all(&child_ad)?;
                if parent_ad.is_dir() {
                    copy_dir_sync(&parent_ad, &child_ad)?;
                }
                Ok(child)
            })
            .await?;
        self.seed_binding_registry(&child, registry).await?;
        child.writers = Default::default();
        Ok(Box::new(child))
    }

    async fn lock_namespace(&self) -> Result<Box<dyn LockedNamespace + '_>, StateError> {
        let lock = acquire_lock_async(&self.state_file()).await?;
        resume::recover_unlocked(self.root.path())?;
        let checkpoint = self.read_checkpoint()?;
        Ok(Box::new(FileSystemNamespace {
            source: self,
            _lock: lock,
            checkpoint,
        }))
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

    fn blob_uri_display(&self, name: &str) -> String {
        self.root.path().join(name).display().to_string()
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

    async fn publish(
        self: Box<Self>,
        keys: &[String],
        checkpoint: &[u8],
        companions: &NamespaceCompanions,
    ) -> Result<Box<dyn StateStore + Send + Sync>, Box<dyn std::error::Error>> {
        let source = self.source;
        let _protection = self;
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
            let recorded_id = recorded_attempt_id(source.root.path());
            if recorded_id.as_deref() != Some(&gremlin_id) {
                return Err(Box::new(std::io::Error::new(
                    std::io::ErrorKind::InvalidInput,
                    format!(
                        "directory {dir_name:?} appears to be attempt {gremlin_id:?}-* but the \
                         recorded gremlin id is {recorded_id:?}",
                    ),
                )));
            }
            let current = source.attempt_number().ok_or_else(|| {
                std::io::Error::new(
                    std::io::ErrorKind::InvalidInput,
                    "namespace source must use a padded attempt directory name",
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
                    "namespace attempt numbering exhausted at 9999",
                )
            })?;

        let child_dir = attempt_dir_path(&gremlin_id, next);
        if latest_attempt_dir(&gremlin_id)?.as_path() != source.root.path() {
            return Err("resume conflict: a newer attempt exists".into());
        }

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
            .seed_fork_registry_keys(&child_store, &child_ad_final, keys)
            .await?;

        for name in source.list_blobs("bin/")? {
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
            Some(revision) => Some(super::read_definition_archive(source, revision)?),
            None if source.root.path().join("definition.json").try_exists()? => {
                return Err("saved definition has no committed revision".into());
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

        let successor: Box<dyn StateStore + Send + Sync> = Box::new(FileSystemStateStore {
            writers: Default::default(),
            root: StateRoot::Path(child_dir.clone()),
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
        let mut write = Box::pin(hidden.locked_write(|registry| {
            registry.insert("artifact:///result".into(), "unused".into());
            Ok(())
        }));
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
