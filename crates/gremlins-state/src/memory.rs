//! Private, process-local implementation of the physical storage contract.
use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::error::Error;
use std::future::Future;
use std::io::{Read, Write};
use std::ops::Range;
use std::path::{Component, Path};
use std::pin::Pin;
use std::sync::{Arc, Mutex, MutexGuard};

use serde_json::{Map, Value};

use super::blob_names::{validate_blob_name, validate_blob_write_name, CHECKPOINT};
use super::contracts::{
    check_writer, validate_replacements, ArtifactSource, BlockingWriters, CheckpointAppend,
    CheckpointReplacement, CheckpointSnapshot, CheckpointVersion, CheckpointWrite, MissingArtifact,
    StateError, StateStore, StreamChunk, StreamWriter, SuccessorWrite, WriterLease, HISTORY_STREAM,
    STREAM_PART_SIZE,
};
use super::namespace::CreateError;
use super::Uri;

type Store = Box<dyn StateStore + Send + Sync>;
type BoxError = Box<dyn Error>;
type Flush = Pin<Box<dyn Future<Output = Result<(), StateError>> + Send>>;

fn lock<T>(value: &Mutex<T>) -> MutexGuard<'_, T> {
    value
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}

fn io(kind: std::io::ErrorKind, message: &str) -> StateError {
    std::io::Error::new(kind, message).into()
}

fn missing() -> StateError {
    io(std::io::ErrorKind::NotFound, "memory entry not found")
}

fn prefixes(name: &str) -> impl Iterator<Item = &str> {
    name.match_indices('/').map(|(offset, _)| &name[..offset])
}

fn canonical(name: &str) -> String {
    Path::new(name)
        .components()
        .filter_map(|part| match part {
            Component::Normal(part) => Some(part.to_string_lossy().into_owned()),
            _ => None,
        })
        .collect::<Vec<_>>()
        .join("/")
}

#[derive(Clone, Debug, Default)]
struct Payload {
    bytes: Vec<u8>,
    permissions: Option<std::fs::Permissions>,
}

#[derive(Debug, Default)]
struct File {
    payload: Mutex<Payload>,
    writing: Mutex<bool>,
}

#[derive(Debug, Default)]
struct Image {
    files: BTreeMap<String, Arc<File>>,
    directories: BTreeSet<String>,
    summary: Option<Map<String, Value>>,
}

impl Image {
    fn parents(&mut self, name: &str) -> Result<(), StateError> {
        self.check_parents(name)?;
        self.directories.extend(prefixes(name).map(str::to_owned));
        Ok(())
    }

    fn check_parents(&self, name: &str) -> Result<(), StateError> {
        if prefixes(name).any(|parent| self.files.contains_key(parent)) {
            return Err(io(std::io::ErrorKind::NotADirectory, "parent is a blob"));
        }
        Ok(())
    }

    fn resolve(&self, name: &str) -> Result<String, StateError> {
        let directory_only = name.ends_with('/') || name.ends_with("/.");
        let name = canonical(name);
        self.check_parents(&name)?;
        if directory_only && !name.is_empty() {
            if self.files.contains_key(&name) {
                return Err(io(std::io::ErrorKind::NotADirectory, "entry is a blob"));
            }
            if !self.directories.contains(&name) {
                return Err(missing());
            }
        }
        Ok(name)
    }

    fn file(&self, name: &str) -> Result<Arc<File>, StateError> {
        self.check_parents(name)?;
        if name.is_empty() || self.directories.contains(name) {
            return Err(io(std::io::ErrorKind::IsADirectory, "entry is a namespace"));
        }
        self.files.get(name).cloned().ok_or_else(missing)
    }

    fn read(&self, name: &str) -> Result<Vec<u8>, StateError> {
        Ok(lock(&self.file(name)?.payload).bytes.clone())
    }

    fn put(&mut self, name: &str, bytes: Vec<u8>) -> Result<(), StateError> {
        self.put_payload(
            name,
            Payload {
                bytes,
                permissions: None,
            },
        )
    }

    fn put_payload(&mut self, name: &str, payload: Payload) -> Result<(), StateError> {
        if name.is_empty() || self.directories.contains(name) {
            return Err(io(std::io::ErrorKind::IsADirectory, "entry is a namespace"));
        }
        self.parents(name)?;
        self.files.insert(
            name.into(),
            Arc::new(File {
                payload: Mutex::new(payload),
                writing: Mutex::new(false),
            }),
        );
        Ok(())
    }

    fn write_artifact(&mut self, name: &str, payload: Payload) -> Result<(), StateError> {
        match self.file(name) {
            Ok(file) => {
                let mut current = lock(&file.payload);
                current.bytes = payload.bytes;
                if payload.permissions.is_some() {
                    current.permissions = payload.permissions;
                }
                Ok(())
            }
            Err(StateError::Io(error)) if error.kind() == std::io::ErrorKind::NotFound => {
                self.put_payload(name, payload)
            }
            Err(error) => Err(error),
        }
    }

    fn checkpoint_matches(
        &self,
        expected: &CheckpointVersion,
        replacement: &[u8],
    ) -> Result<bool, StateError> {
        let _: Map<String, Value> = serde_json::from_slice(replacement)?;
        let current = self.read(CHECKPOINT)?;
        let _: Map<String, Value> = serde_json::from_slice(&current)?;
        Ok(expected.matches(&current))
    }

    fn checkpoint(
        &mut self,
        bytes: Vec<u8>,
        summary: Map<String, Value>,
    ) -> Result<(), StateError> {
        self.summary = Some(summary);
        self.put(CHECKPOINT, bytes)
    }
}

#[derive(Debug, Default)]
struct Backing {
    image: Mutex<Image>,
    writers: BlockingWriters,
}

#[derive(Debug, Default)]
struct Keyspace {
    entries: Mutex<BTreeMap<String, Arc<Backing>>>,
    writers: BlockingWriters,
}

#[derive(Clone, Debug, Default)]
pub(super) struct MemoryNamespace {
    keyspace: Arc<Keyspace>,
}

impl MemoryNamespace {
    pub(super) async fn list(&self, prefix: &str) -> Result<Vec<String>, StateError> {
        if !prefix.is_empty() {
            super::validate_namespace_key(prefix)?;
        }
        Ok(lock(&self.keyspace.entries)
            .iter()
            .filter(|(key, backing)| {
                key.starts_with(prefix) && lock(&backing.image).files.contains_key(CHECKPOINT)
            })
            .map(|(key, _)| key.clone())
            .collect())
    }

    pub(super) async fn occupied_keys(&self, prefix: &str) -> std::io::Result<Vec<String>> {
        Ok(lock(&self.keyspace.entries)
            .keys()
            .filter(|key| key.starts_with(prefix))
            .cloned()
            .collect())
    }

    pub(super) async fn open(&self, key: &str) -> Result<Store, StateError> {
        super::validate_namespace_key(key)?;
        let backing = lock(&self.keyspace.entries)
            .get(key)
            .cloned()
            .ok_or_else(missing)?;
        Ok(Box::new(MemoryStore {
            keyspace: self.keyspace.clone(),
            key: key.into(),
            backing,
        }))
    }

    pub(super) async fn create(
        &self,
        key: &str,
        initial: &Map<String, Value>,
        summary: &Map<String, Value>,
    ) -> Result<Store, CreateError> {
        super::validate_namespace_key(key)?;
        let key = key.to_owned();
        let bytes = serde_json::to_vec(initial)?;
        let summary = summary.clone();
        let namespace = self.clone();
        self.keyspace
            .writers
            .run(move |lease| Ok(namespace.create_backing(key, bytes, summary, lease)))
            .await?
            .map(|store| Box::new(store) as Store)
    }

    fn create_backing(
        &self,
        key: String,
        bytes: Vec<u8>,
        summary: Map<String, Value>,
        lease: &WriterLease,
    ) -> Result<MemoryStore, CreateError> {
        let mut entries = lock(&self.keyspace.entries);
        let backing = entries.get(&key).cloned().unwrap_or_default();
        let mut image = lock(&backing.image);
        check_writer(lease)?;
        if image.files.contains_key(CHECKPOINT) || image.directories.contains(CHECKPOINT) {
            return Err(CreateError::Conflict);
        }
        if image.files.contains_key("artifacts") {
            return Err(io(
                std::io::ErrorKind::AlreadyExists,
                "artifact namespace is a blob",
            )
            .into());
        }
        image.directories.insert("artifacts".into());
        image.checkpoint(bytes, summary)?;
        drop(image);
        entries.insert(key.clone(), backing.clone());
        drop(entries);
        Ok(MemoryStore {
            keyspace: self.keyspace.clone(),
            key,
            backing,
        })
    }

    pub(super) async fn delete(&self, key: &str) -> Result<(), StateError> {
        super::validate_namespace_key(key)?;
        let keyspace = self.keyspace.clone();
        let key = key.to_owned();
        self.keyspace
            .writers
            .run(move |lease| {
                let mut entries = lock(&keyspace.entries);
                check_writer(lease)?;
                entries.remove(&key).ok_or_else(missing)?;
                Ok(())
            })
            .await
    }
}

#[cfg(any(test, feature = "test-support"))]
pub(super) fn test_store() -> impl StateStore + Clone {
    let namespace = MemoryNamespace::default();
    let (lease, _owner) = super::contracts::live_test_lease();
    namespace
        .create_backing("test".into(), b"{}".to_vec(), Map::new(), &lease)
        .expect("create test backing")
}

#[derive(Clone, Debug)]
struct MemoryStore {
    // Stores retain sibling discovery, but map-owned backings never retain the map.
    keyspace: Arc<Keyspace>,
    key: String,
    backing: Arc<Backing>,
}

impl MemoryStore {
    async fn mutate<R: Send + 'static>(
        &self,
        work: impl FnOnce(&mut Image) -> Result<R, StateError> + Send + 'static,
    ) -> Result<R, StateError> {
        let store = self.clone();
        self.backing
            .writers
            .run(move |lease| {
                let mut image = lock(&store.backing.image);
                check_writer(lease)?;
                work(&mut image)
            })
            .await
    }

    fn artifact_name(uri: &Uri) -> Result<String, StateError> {
        Ok(format!(
            "artifacts/{}",
            super::artifacts::artifact_name(uri)?
        ))
    }

    fn check_source(&self, entries: &BTreeMap<String, Arc<Backing>>) -> Result<(), StateError> {
        if entries
            .get(&self.key)
            .is_some_and(|backing| Arc::ptr_eq(backing, &self.backing))
        {
            Ok(())
        } else {
            Err(missing())
        }
    }

    fn payload(&self, key: &str) -> Result<Payload, Box<dyn Error + Send + Sync>> {
        let uri = Uri::parse(key)?;
        let name = Self::artifact_name(&uri)?;
        match lock(&self.backing.image).file(&name) {
            Err(StateError::Io(error)) if error.kind() == std::io::ErrorKind::NotFound => {
                Err(Box::new(MissingArtifact {
                    key: uri.to_string(),
                }))
            }
            result => Ok(lock(&result?.payload).clone()),
        }
    }
}

#[async_trait::async_trait]
impl StateStore for MemoryStore {
    async fn drain_writers(&self) {
        self.backing.writers.drain().await;
    }

    async fn create_checkpoint(
        &self,
        bytes: Vec<u8>,
        summary: &Map<String, Value>,
    ) -> Result<CheckpointWrite, StateError> {
        let _: Map<String, Value> = serde_json::from_slice(&bytes)?;
        let summary = summary.clone();
        self.mutate(move |image| {
            if image.files.contains_key(CHECKPOINT) || image.directories.contains(CHECKPOINT) {
                return Ok(CheckpointWrite::Conflict);
            }
            image.checkpoint(bytes, summary)?;
            Ok(CheckpointWrite::Applied)
        })
        .await
    }

    async fn read_checkpoint(&self) -> Result<CheckpointSnapshot, StateError> {
        Ok(CheckpointSnapshot::from_bytes(
            lock(&self.backing.image).read(CHECKPOINT)?,
        ))
    }

    async fn read_checkpoint_summary(&self) -> Result<Map<String, Value>, StateError> {
        lock(&self.backing.image)
            .summary
            .clone()
            .ok_or_else(missing)
    }

    async fn replace_checkpoint(
        &self,
        expected: CheckpointVersion,
        replacement: Vec<u8>,
        summary: &Map<String, Value>,
    ) -> Result<CheckpointWrite, StateError> {
        self.replace_checkpoint_with_replacements(expected, replacement, summary, Vec::new())
            .await
    }

    async fn replace_checkpoint_with_replacements(
        &self,
        expected: CheckpointVersion,
        replacement: Vec<u8>,
        summary: &Map<String, Value>,
        replacements: Vec<CheckpointReplacement>,
    ) -> Result<CheckpointWrite, StateError> {
        let summary = summary.clone();
        self.mutate(move |image| {
            validate_replacements(&replacements)?;
            if !image.checkpoint_matches(&expected, &replacement)? {
                return Ok(CheckpointWrite::Conflict);
            }
            for item in replacements {
                image.put(item.name(), item.bytes().to_vec())?;
            }
            image.checkpoint(replacement, summary)?;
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
        append.checked_end()?;
        let summary = summary.clone();
        self.mutate(move |image| {
            if !image.checkpoint_matches(&expected, &replacement)? {
                return Ok(CheckpointWrite::Conflict);
            }
            let boundary = usize::try_from(append.committed_bytes())
                .map_err(|_| StateError::Other("checkpoint append boundary overflow".into()))?;
            match image.file(HISTORY_STREAM) {
                Ok(file) => {
                    let mut payload = lock(&file.payload);
                    if payload.bytes.len() < boundary {
                        return Err(StateError::Other(
                            "history stream is shorter than committed prefix".into(),
                        ));
                    }
                    payload.bytes.truncate(boundary);
                    payload.bytes.extend_from_slice(append.suffix());
                }
                Err(StateError::Io(error)) if error.kind() == std::io::ErrorKind::NotFound => {
                    if boundary != 0 {
                        return Err(StateError::Other(
                            "history stream is shorter than committed prefix".into(),
                        ));
                    }
                    image.put(HISTORY_STREAM, append.suffix().to_vec())?;
                }
                Err(error) => return Err(error),
            }
            image.checkpoint(replacement, summary)?;
            Ok(CheckpointWrite::Applied)
        })
        .await
    }

    async fn read_blob(&self, name: &str) -> Result<Vec<u8>, StateError> {
        validate_blob_name(name)?;
        let image = lock(&self.backing.image);
        image.read(&image.resolve(name)?)
    }

    async fn list_blobs(&self, prefix: &str) -> Result<Vec<String>, StateError> {
        validate_blob_name(prefix)?;
        Ok(lock(&self.backing.image)
            .files
            .keys()
            .filter(|name| name.starts_with(prefix))
            .cloned()
            .collect())
    }

    async fn exists(&self, name: &str) -> Result<bool, StateError> {
        validate_blob_name(name)?;
        let image = lock(&self.backing.image);
        let name = match image.resolve(name) {
            Err(StateError::Io(error)) if error.kind() == std::io::ErrorKind::NotFound => {
                return Ok(false);
            }
            result => result?,
        };
        Ok(name.is_empty() || image.files.contains_key(&name) || image.directories.contains(&name))
    }

    async fn publish_blob_if_absent(&self, name: &str, bytes: Vec<u8>) -> Result<bool, StateError> {
        validate_blob_write_name(name)?;
        let name = name.to_owned();
        self.mutate(move |image| {
            let name = image.resolve(&name)?;
            if name.is_empty()
                || image.files.contains_key(&name)
                || image.directories.contains(&name)
            {
                return Ok(false);
            }
            image.put(&name, bytes)?;
            Ok(true)
        })
        .await
    }

    async fn delete_blob(&self, name: &str) -> Result<(), StateError> {
        // Validation runs on the submitting task, preserving test-only damage scope.
        validate_blob_write_name(name)?;
        let name = name.to_owned();
        self.mutate(move |image| {
            let name = match image.resolve(&name) {
                Err(StateError::Io(error)) if error.kind() == std::io::ErrorKind::NotFound => {
                    return Ok(());
                }
                result => result?,
            };
            if name.is_empty() || image.directories.contains(&name) {
                return Err(io(
                    std::io::ErrorKind::IsADirectory,
                    "cannot delete namespace as blob",
                ));
            }
            image.files.remove(&name);
            Ok(())
        })
        .await
    }

    async fn append_stream(&self, name: &str) -> Result<Box<dyn StreamWriter>, StateError> {
        validate_blob_write_name(name)?;
        let name = name.to_owned();
        let store = self.clone();
        let writer = self
            .mutate(move |image| {
                let name = image.resolve(&name)?;
                if !image.files.contains_key(&name) {
                    image.put(&name, Vec::new())?;
                }
                let file = image.file(&name)?;
                {
                    let mut writing = lock(&file.writing);
                    if *writing {
                        return Err(io(
                            std::io::ErrorKind::WouldBlock,
                            "stream already has a writer",
                        ));
                    }
                    *writing = true;
                }
                Ok(MemoryWriter {
                    lease: Arc::new(StreamLease { file }),
                    store,
                    pending: Vec::new(),
                    flushing: None,
                    poisoned: false,
                })
            })
            .await?;
        Ok(Box::new(writer))
    }

    async fn read_stream(&self, name: &str, range: Range<u64>) -> Result<StreamChunk, StateError> {
        validate_blob_name(name)?;
        let file = {
            let image = lock(&self.backing.image);
            image.file(&image.resolve(name)?)?
        };
        let payload = lock(&file.payload);
        let bytes = &payload.bytes;
        let len = bytes.len() as u64;
        let start = range.start.min(len) as usize;
        let end = range.end.min(len).max(range.start.min(len)) as usize;
        Ok(StreamChunk {
            bytes: bytes[start..end].to_vec(),
            len,
        })
    }

    async fn write_artifact(&self, uri: &Uri, source: ArtifactSource) -> Result<(), BoxError> {
        let name = Self::artifact_name(uri)?;
        let store = self.clone();
        self.backing
            .writers
            .run(move |lease| {
                let payload = match source {
                    ArtifactSource::Bytes(bytes) => Payload {
                        bytes,
                        permissions: None,
                    },
                    ArtifactSource::File(path) => {
                        let mut file = std::fs::File::open(path)?;
                        let permissions = Some(file.metadata()?.permissions());
                        let mut bytes = Vec::new();
                        file.read_to_end(&mut bytes)?;
                        Payload { bytes, permissions }
                    }
                };
                let mut image = lock(&store.backing.image);
                check_writer(lease)?;
                image.write_artifact(&name, payload)
            })
            .await?;
        Ok(())
    }

    async fn read_artifact(&self, key: &str) -> Result<Vec<u8>, BoxError> {
        self.payload(key)
            .map(|payload| payload.bytes)
            .map_err(|error| error as BoxError)
    }

    async fn copy_artifact_to(&self, key: &str, destination: &Path) -> Result<(), BoxError> {
        let payload = self.payload(key).map_err(|error| error as BoxError)?;
        let destination = destination.to_owned();
        let retained = self.clone();
        self.backing
            .writers
            .run(move |lease| {
                let _retained = retained;
                check_writer(lease)?;
                let mut file = std::fs::File::create(destination)?;
                file.write_all(&payload.bytes)?;
                if let Some(permissions) = payload.permissions {
                    file.set_permissions(permissions)?;
                }
                Ok(())
            })
            .await?;
        Ok(())
    }

    async fn regular_artifacts(&self, keys: &[String]) -> Result<HashSet<String>, BoxError> {
        let mut found = HashSet::new();
        for key in keys {
            let name = Self::artifact_name(&Uri::parse(key)?)?;
            let image = lock(&self.backing.image);
            image.check_parents(&name)?;
            if image.files.contains_key(&name) {
                found.insert(key.clone());
            }
        }
        Ok(found)
    }

    async fn stage_binding_namespace(&self, name: &str) -> Result<Box<dyn StateStore>, BoxError> {
        super::validate_namespace_key(name)?;
        if name == self.key {
            return Err("cannot prepare binding namespace onto its source".into());
        }
        let source = self.clone();
        let name = name.to_owned();
        let child = self
            .backing
            .writers
            .run(move |lease| {
                let mut entries = lock(&source.keyspace.entries);
                source.check_source(&entries)?;
                let destination = entries.get(&name).cloned().unwrap_or_default();
                if Arc::ptr_eq(&source.backing, &destination) {
                    return Err(StateError::Other("destination aliases source".into()));
                }
                let image = lock(&source.backing.image);
                let mut target = lock(&destination.image);
                check_writer(lease)?;
                if target.files.contains_key("artifacts") {
                    return Err(io(
                        std::io::ErrorKind::AlreadyExists,
                        "artifact namespace is a blob",
                    ));
                }
                target.directories.insert("artifacts".into());
                for directory in &image.directories {
                    if directory.starts_with("artifacts/") {
                        target.parents(&format!("{directory}/_"))?;
                    }
                }
                for (name, file) in &image.files {
                    if name.starts_with("artifacts/") {
                        target.write_artifact(name, lock(&file.payload).clone())?;
                    }
                }
                drop(target);
                drop(image);
                entries.insert(name.clone(), destination.clone());
                drop(entries);
                Ok(MemoryStore {
                    keyspace: source.keyspace,
                    key: name,
                    backing: destination,
                })
            })
            .await?;
        Ok(Box::new(child))
    }

    async fn publish_successor(
        &self,
        destination_key: &str,
        expected: &CheckpointVersion,
        keys: &[String],
        checkpoint: &[u8],
        summary: &Map<String, Value>,
        copies: &[&str],
    ) -> Result<SuccessorWrite, BoxError> {
        let _: Map<String, Value> = serde_json::from_slice(checkpoint)?;
        for name in copies {
            validate_blob_name(name)?;
        }
        super::validate_namespace_key(destination_key)?;
        if destination_key == self.key {
            return Err("cannot publish successor onto its source".into());
        }
        let source = self.clone();
        let destination = destination_key.to_owned();
        let expected = expected.clone();
        let keys = keys.to_vec();
        let checkpoint = checkpoint.to_vec();
        let summary = summary.clone();
        let copies: Vec<String> = copies.iter().map(|name| (*name).into()).collect();
        let result = self
            .backing
            .writers
            .run(move |lease| {
                let publish = || -> Result<SuccessorWrite, Box<dyn Error + Send + Sync>> {
                    let mut entries = lock(&source.keyspace.entries);
                    source.check_source(&entries)?;
                    let mut child = Image::default();
                    child.directories.insert("artifacts".into());
                    for key in keys {
                        let name = Self::artifact_name(&Uri::parse(&key)?)?;
                        child.put_payload(&name, source.payload(&key)?)?;
                    }
                    let image = lock(&source.backing.image);
                    for name in copies {
                        let resolved = image.resolve(&name);
                        match resolved.and_then(|name| image.read(&name).map(|bytes| (name, bytes)))
                        {
                            Err(StateError::Io(error))
                                if error.kind() == std::io::ErrorKind::NotFound => {}
                            result => {
                                let (name, bytes) = result?;
                                if !child.files.contains_key(&name) {
                                    child.put(&name, bytes)?;
                                }
                            }
                        }
                    }
                    child.checkpoint(checkpoint, summary)?;
                    if !expected.matches(&image.read(CHECKPOINT)?) {
                        return Ok(SuccessorWrite::Conflict);
                    }
                    check_writer(lease)?;
                    if let Some(existing) = entries.get(&destination) {
                        let existing = lock(&existing.image);
                        if !existing.files.is_empty() || !existing.directories.is_empty() {
                            return Err(Box::new(io(
                                std::io::ErrorKind::AlreadyExists,
                                "successor destination is populated",
                            )));
                        }
                    }
                    let backing = Arc::new(Backing {
                        image: Mutex::new(child),
                        writers: BlockingWriters::default(),
                    });
                    entries.insert(destination.clone(), backing.clone());
                    drop(image);
                    drop(entries);
                    Ok(SuccessorWrite::Published(Box::new(MemoryStore {
                        keyspace: source.keyspace.clone(),
                        key: destination,
                        backing,
                    })))
                };
                Ok(publish())
            })
            .await?;
        result.map_err(|error| error as BoxError)
    }

    fn state_uri_display(&self) -> String {
        format!("memory:state:{}", self.key)
    }
    fn artifact_uri_display(&self) -> String {
        format!("memory:artifacts:{}", self.key)
    }
    fn blob_uri_display(&self, name: &str) -> String {
        format!("memory:blob:{}:{name}", self.key)
    }
}

struct StreamLease {
    file: Arc<File>,
}
impl Drop for StreamLease {
    fn drop(&mut self) {
        *lock(&self.file.writing) = false;
    }
}

struct MemoryWriter {
    lease: Arc<StreamLease>,
    store: MemoryStore,
    pending: Vec<u8>,
    flushing: Option<Flush>,
    poisoned: bool,
}

impl MemoryWriter {
    fn check(&self) -> Result<(), StateError> {
        if self.poisoned {
            Err(StateError::Other("stream writer is poisoned".into()))
        } else {
            Ok(())
        }
    }
}

#[async_trait::async_trait]
impl StreamWriter for MemoryWriter {
    async fn write(&mut self, bytes: &[u8]) -> Result<(), StateError> {
        self.check()?;
        if self.flushing.is_some() {
            self.flush().await?;
        }
        self.pending.extend_from_slice(bytes);
        if self.pending.len() >= STREAM_PART_SIZE {
            self.flush().await?;
        }
        Ok(())
    }

    async fn flush(&mut self) -> Result<(), StateError> {
        self.check()?;
        if self.flushing.is_none() && !self.pending.is_empty() {
            let bytes = std::mem::take(&mut self.pending);
            let lease = self.lease.clone();
            let store = self.store.clone();
            self.flushing = Some(Box::pin(async move {
                let retained = store.clone();
                store
                    .backing
                    .writers
                    .run(move |admission: &WriterLease| {
                        let _retained = retained;
                        let mut visible = lock(&lease.file.payload);
                        check_writer(admission)?;
                        visible.bytes.extend_from_slice(&bytes);
                        Ok(())
                    })
                    .await
            }));
        }
        let Some(flushing) = self.flushing.as_mut() else {
            return Ok(());
        };
        let result = flushing.await;
        self.flushing = None;
        self.poisoned = result.is_err();
        result
    }

    async fn sync(&mut self) -> Result<(), StateError> {
        self.flush().await
    }
    async fn close(mut self: Box<Self>) -> Result<(), StateError> {
        self.flush().await
    }
}
