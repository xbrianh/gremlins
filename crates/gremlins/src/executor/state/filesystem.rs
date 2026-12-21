//! Filesystem-backed state storage and attempt lifecycle.
use super::blob_names::{replacement_blob_name, validate_blob_name, validate_blob_write_name};
use super::contracts::FINISHED_MARKER;
use super::contracts::{
    validate_replacements, CancellationToken, Checkout, CheckpointAppend, CheckpointReplacement,
    CheckpointSnapshot, CheckpointVersion, CheckpointWrite, Collision, MissingArtifact, StateError,
    StateStore, StreamChunk, StreamWriter,
};
use super::contracts::{ACTIVE_INVOCATIONS, RUN_LOG_BLOB, TOKEN_USAGE_JSONL};
use super::durable::{
    acquire_lock, attempt_dir_path, copy_dir_sync, durable_replace, existing_attempt_dir,
    latest_attempt_dir, read_state_json, strip_attempt_suffix, write_state, RemoveOnDrop,
};
use super::durable::{acquire_lock_async, resume_write_failure};
#[cfg(test)]
use super::durable::{blob_fault, BlobFault, BlobOperation};
use super::durable::{rand_hex, sync_blob_directory, sync_open_blob_directory};
use super::fields::default_for;
use super::{history, progress, projection, resume};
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

/// Whether `data_uri` points to a filesystem path that can be copied.
///
/// Returns `true` for absolute paths (`/…`).
/// Returns `false` for non-file URIs (`http://`, `s3://`, `data:`, etc.).
pub(super) fn is_file_artifact(data_uri: &str) -> bool {
    data_uri.starts_with('/')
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
    // Checkout backing is temporary, but fork, rewind and clean retain path semantics.
    Checkout(Arc<tempfile::TempDir>),
}

impl StateRoot {
    pub(super) fn path(&self) -> &Path {
        match self {
            StateRoot::Path(p) => p.as_path(),
            StateRoot::Temp(t) | StateRoot::Checkout(t) => t.path(),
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
            StateRoot::Checkout(t) => f.debug_tuple("Checkout").field(&t.path()).finish(),
        }
    }
}

// ---------------------------------------------------------------------------
// FileSystemStateStore — filesystem-backed implementation
// ---------------------------------------------------------------------------

#[derive(Clone, Debug, Default)]
pub(super) struct BlockingWriters {
    registrations: Arc<tokio::sync::RwLock<()>>,
}

pub(super) type WriterLease = tokio::sync::oneshot::Sender<()>;

pub(super) fn check_writer(lease: &WriterLease) -> Result<(), StateError> {
    if lease.is_closed() {
        return Err(StateError::Other("state write cancelled".into()));
    }
    Ok(())
}

impl BlockingWriters {
    pub(super) async fn run<R: Send + 'static>(
        &self,
        write: impl FnOnce(&WriterLease) -> Result<R, StateError> + Send + 'static,
    ) -> Result<R, StateError> {
        // Register before spawning, including jobs still queued on the blocking pool.
        let permit = self.registrations.clone().read_owned().await;
        let (lease, owner) = tokio::sync::oneshot::channel();
        let result = tokio::task::spawn_blocking(move || {
            let _permit = permit;
            // Drop the job's captures before releasing the drain permit.
            check_writer(&lease).and_then(move |()| write(&lease))
        })
        .await
        .map_err(|error| StateError::Other(error.to_string()))?;
        drop(owner);
        result
    }
}

#[derive(Debug)]
pub struct FileSystemStateStore {
    pub(super) writers: BlockingWriters,
    pub(super) root: StateRoot,
}

impl FileSystemStateStore {
    pub(super) fn state_file(&self) -> PathBuf {
        self.root.path().join("state.json")
    }

    pub(super) fn registry_path(&self) -> PathBuf {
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

    #[cfg(test)]
    pub(crate) async fn gated_output_write(
        &self,
        entered: tokio::sync::oneshot::Sender<()>,
        release: std::sync::mpsc::Receiver<()>,
    ) -> Result<(), StateError> {
        let path = self.root.path().join("output.log");
        self.writers
            .run(move |_| {
                std::fs::write(&path, b"partial")?;
                let _ = entered.send(());
                release.recv().unwrap();
                std::fs::write(path, b"complete")?;
                Ok(())
            })
            .await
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
        drop(self.writers.registrations.write().await);
    }

    async fn publish_branch_outputs(
        &self,
        local: &dyn StateStore,
        branch_path: &[String],
        namespace: &str,
    ) -> Result<(), StateError> {
        progress::publish_branch(self, local, branch_path, namespace).await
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
        let name = history::journal_name(append.stream())?;
        let path = self.state_file();
        let _lock = acquire_lock(&path)?;
        if !checkpoint_matches(&path, expected, replacement)? {
            return Ok(CheckpointWrite::Conflict);
        }
        super::durable::durable_append(&path.with_file_name(name), append)?;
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
        resume::publish_definition(self.root.path(), expected, definition)
    }

    fn initialize_definition(&self, definition: &[u8]) -> Result<(), String> {
        resume::initialize(self.root.path(), definition)
    }

    fn clear_finished(&self) -> Result<(), String> {
        match std::fs::remove_file(self.root.path().join(FINISHED_MARKER)) {
            Ok(()) => Ok(()),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(()),
            Err(e) => Err(e.to_string()),
        }
    }

    fn recover_resume(&self) -> Result<bool, String> {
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
                root: StateRoot::Temp(Arc::new(child_temp)),
            };
            self.seed_fork_registry(&child_store, &child_ad, &parent_ad, false)
                .await?;
            let mut initial = Map::new();
            initial.insert("id".into(), Value::String(child_gremlin_id.to_string()));
            initial.insert("progress_history_complete".into(), Value::Bool(true));
            initial.insert("progress_history".into(), Value::Array(Vec::new()));
            for field in ["definition_revision", "definition_history"] {
                if let Some(value) = child_store.state_tree().get(field) {
                    initial.insert(field.into(), value.clone());
                }
            }
            child_store.write_state(&initial)?;
            child_store.writers = Default::default();
            Ok(Box::new(child_store))
        } else {
            let child_dir = attempt_dir_path(child_gremlin_id, 1);
            if child_dir == self.root.path() {
                return Err(Box::new(StateError::Other(format!(
                    "cannot fork state store onto its source: {}",
                    child_dir.display()
                ))));
            }
            tokio::fs::create_dir_all(&child_dir).await?;
            let child_ad = child_dir.join("artifacts");
            // Build the store directly: state.json is not written until after
            // the registry is seeded, so `open` (which requires a recorded id)
            // cannot resolve the directory yet.
            let mut child_store = FileSystemStateStore {
                writers: self.writers.clone(),
                root: StateRoot::Path(child_dir),
            };
            child_store.clear_finished().map_err(StateError::Other)?;
            tokio::fs::create_dir_all(&child_ad).await?;
            if parent_ad.is_dir() {
                copy_dir_sync(&parent_ad, &child_ad)?;
            }
            self.seed_fork_registry(&child_store, &child_ad, &parent_ad, true)
                .await?;
            let mut initial = Map::new();
            initial.insert("id".into(), Value::String(child_gremlin_id.to_string()));
            initial.insert("progress_history_complete".into(), Value::Bool(true));
            initial.insert("progress_history".into(), Value::Array(Vec::new()));
            for field in ["definition_revision", "definition_history"] {
                if let Some(value) = child_store.state_tree().get(field) {
                    initial.insert(field.into(), value.clone());
                }
            }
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

        for name in self.list_blobs("bin/")? {
            child_store.publish_blob_if_absent(&name, &self.read_blob(&name)?)?;
        }

        // Carry the hermetic definition snapshot into the new attempt so
        // `init_runtime`, `land`, and teardown can keep reading it through
        // the store even when the original source file has since moved.
        if definition.is_some() {
            resume_write_failure("fork-definition")?;
        }
        let selected = match expected.get("definition_revision") {
            Some(Value::String(revision)) => Some(self.read_definition_revision(revision)?),
            Some(_) => return Err("invalid definition_revision: expected a string".into()),
            None if self.exists("definition.json") => {
                return Err("saved definition has no committed revision".into());
            }
            None => None,
        };
        if let Some(bytes) = selected {
            std::fs::write(tmp_dir.join("definition.json"), &bytes)?;
        }

        // Preserve full history for log, debug, and analyze across `--stage` resumes.
        for name in [RUN_LOG_BLOB, TOKEN_USAGE_JSONL] {
            if self.exists(name) {
                let mut source = std::fs::File::open(self.root.path().join(name))?;
                let mut destination = std::fs::File::create(tmp_dir.join(name))?;
                std::io::copy(&mut source, &mut destination)?;
            }
        }

        if self.root.path().join("definition-revisions").exists() {
            copy_dir_sync(
                &self.root.path().join("definition-revisions"),
                &tmp_dir.join("definition-revisions"),
            )?;
        }
        let mut child_state = rewind_state.clone();
        child_state.remove(ACTIVE_INVOCATIONS);
        for field in ["definition_revision", "definition_history"] {
            child_state.remove(field);
            if let Some(value) = expected.get(field) {
                child_state.insert(field.into(), value.clone());
            }
        }
        resume_write_failure("metadata")?;
        child_store.write_state(&child_state)?;
        if let Some(bytes) = definition {
            child_store.initialize_definition(bytes)?;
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

    fn blob_uri_display(&self, name: &str) -> String {
        self.root.path().join(name).display().to_string()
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
            let (lease, _owner) = tokio::sync::oneshot::channel();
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
