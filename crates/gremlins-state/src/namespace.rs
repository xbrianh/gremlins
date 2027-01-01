//! Physical namespace operations. Logical identity and attempt selection belong to Gremlin.

use std::path::PathBuf;

use serde_json::{Map, Value};

use super::contracts::{check_writer, BlockingWriters, StateError, StateStore};
use super::filesystem::FileSystemStateStore;

type Store = Box<dyn StateStore + Send + Sync>;

#[derive(Debug, thiserror::Error)]
pub enum CreateError {
    #[error("namespace checkpoint already exists")]
    Conflict,
    #[error(transparent)]
    Storage(#[from] StateError),
}

impl From<std::io::Error> for CreateError {
    fn from(error: std::io::Error) -> Self {
        Self::Storage(error.into())
    }
}

impl From<serde_json::Error> for CreateError {
    fn from(error: serde_json::Error) -> Self {
        Self::Storage(error.into())
    }
}

/// A configured namespace captured once, without creating or probing it.
#[derive(Clone)]
pub struct Namespace {
    root: PathBuf,
    deletions: BlockingWriters,
}

impl Namespace {
    pub fn new(root: PathBuf) -> Self {
        Self {
            root,
            deletions: Default::default(),
        }
    }

    /// List sorted literal physical keys holding checkpoints, excluding staging entries.
    /// Enumeration failures fail the listing.
    pub async fn list(&self, prefix: &str) -> Result<Vec<String>, StateError> {
        let namespace = self.clone();
        let prefix = prefix.to_owned();
        tokio::task::spawn_blocking(move || {
            if !prefix.is_empty() {
                super::validate_namespace_key(&prefix)?;
            }
            let entries = match std::fs::read_dir(&namespace.root) {
                Ok(entries) => entries,
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(Vec::new()),
                Err(error) => return Err(error.into()),
            };
            let mut keys = Vec::new();
            for entry in entries {
                let entry = entry?;
                let Ok(key) = entry.file_name().into_string() else {
                    continue;
                };
                if !key.starts_with(&prefix) || super::validate_namespace_key(&key).is_err() {
                    continue;
                }
                if !entry.file_type()?.is_dir() {
                    continue;
                }
                match std::fs::symlink_metadata(entry.path().join("state.json")) {
                    Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
                    _ => keys.push(key),
                }
            }
            keys.sort();
            Ok(keys)
        })
        .await
        .map_err(|error| StateError::Other(error.to_string()))?
    }

    /// List occupied literal keys, including incomplete entries.
    pub async fn occupied_keys(&self, prefix: &str) -> std::io::Result<Vec<String>> {
        let namespace = self.clone();
        let prefix = prefix.to_owned();
        tokio::task::spawn_blocking(move || {
            let entries = match std::fs::read_dir(&namespace.root) {
                Ok(entries) => entries,
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(Vec::new()),
                Err(error) => return Err(error),
            };
            let mut keys = Vec::new();
            for entry in entries {
                let entry = entry?;
                let Ok(key) = entry.file_name().into_string() else {
                    continue;
                };
                if key.starts_with(&prefix)
                    && super::validate_namespace_key(&key).is_ok()
                    && std::fs::metadata(entry.path())?.is_dir()
                {
                    keys.push(key);
                }
            }
            keys.sort();
            Ok(keys)
        })
        .await
        .map_err(std::io::Error::other)?
    }

    /// Open exactly this physical key; never select a different entry.
    pub async fn open(&self, key: &str) -> Result<Store, StateError> {
        let namespace = self.clone();
        let key = key.to_owned();
        tokio::task::spawn_blocking(move || {
            Ok(Box::new(FileSystemStateStore::selected(checked_location(
                &namespace, &key,
            )?)) as Store)
        })
        .await
        .map_err(|error| StateError::Other(error.to_string()))?
    }

    /// Create a literal key, permitting a checkpointless directory.
    /// An existing checkpoint is never overwritten.
    pub async fn create(
        &self,
        id: &str,
        initial: &Map<String, Value>,
        summary: &Map<String, Value>,
    ) -> Result<Store, CreateError> {
        super::validate_namespace_key(id)?;
        let store = FileSystemStateStore::selected(self.root.join(id));
        let writers = store.writers.clone();
        let initial = initial.clone();
        let summary = summary.clone();
        writers
            .run(move |lease| {
                Ok(store
                    .persisted(&initial, &summary, lease)
                    .map(|store| Box::new(store) as Store))
            })
            .await?
    }

    /// A private backing removed when its last retained owner is dropped.
    pub async fn create_ephemeral(
        &self,
        id: &str,
        initial: &Map<String, Value>,
        summary: &Map<String, Value>,
    ) -> Result<Store, StateError> {
        super::validate_namespace_key(id)?;
        let initial = initial.clone();
        let summary = summary.clone();
        let writers = BlockingWriters::default();
        let backing_writers = writers.clone();
        writers
            .run(move |lease| {
                check_writer(lease)?;
                Ok(Box::new(FileSystemStateStore::ephemeral(
                    &initial,
                    &summary,
                    backing_writers,
                )?) as Store)
            })
            .await
    }

    /// Remove exactly one literal key.
    pub async fn delete(&self, key: &str) -> Result<(), StateError> {
        super::validate_namespace_key(key)?;
        let namespace = self.clone();
        let key = key.to_owned();
        self.deletions
            .run(move |lease| {
                check_writer(lease)?;
                std::fs::remove_dir_all(namespace.root.join(key))?;
                super::durable::sync(&std::fs::File::open(&namespace.root)?)?;
                Ok(())
            })
            .await
    }
}

fn checked_location(namespace: &Namespace, key: &str) -> Result<PathBuf, StateError> {
    super::validate_namespace_key(key)?;
    let path = namespace.root.join(key);
    if !std::fs::metadata(&path)?.is_dir() {
        return Err(std::io::Error::new(
            std::io::ErrorKind::NotADirectory,
            "namespace entry is not a directory",
        )
        .into());
    }
    Ok(path)
}

#[cfg(test)]
mod tests {
    use super::super::contracts::CheckpointWrite;
    use super::*;

    #[tokio::test]
    async fn checkpoint_summaries_follow_successful_writes_and_stay_outside_blobs() {
        use crate::contracts::{CheckpointAppend, CheckpointReplacement, SuccessorWrite};
        let root = tempfile::tempdir().unwrap();
        let namespace = Namespace::new(root.path().to_owned());
        let summary = |revision| {
            serde_json::json!({"revision": revision})
                .as_object()
                .unwrap()
                .clone()
        };
        let store = namespace
            .create("source", &Map::new(), &summary(0))
            .await
            .unwrap();
        assert_eq!(store.read_checkpoint_summary().await.unwrap(), summary(0));
        let initial = store.read_checkpoint().await.unwrap();
        assert_eq!(
            store
                .replace_checkpoint(
                    initial.version().clone(),
                    br#"{"revision":1}"#.to_vec(),
                    &summary(1)
                )
                .await
                .unwrap(),
            CheckpointWrite::Applied
        );
        assert_eq!(store.read_checkpoint_summary().await.unwrap(), summary(1));
        let snapshot = store.read_checkpoint().await.unwrap();
        assert_eq!(
            store
                .replace_checkpoint_with_append(
                    snapshot.version().clone(),
                    br#"{"revision":2}"#.to_vec(),
                    &summary(2),
                    CheckpointAppend::new(0, b"entry\n".to_vec())
                )
                .await
                .unwrap(),
            CheckpointWrite::Applied
        );
        assert_eq!(store.read_checkpoint_summary().await.unwrap(), summary(2));
        let snapshot = store.read_checkpoint().await.unwrap();
        assert_eq!(
            store
                .replace_checkpoint_with_replacements(
                    snapshot.version().clone(),
                    br#"{"revision":3}"#.to_vec(),
                    &summary(3),
                    vec![CheckpointReplacement::new("companion", b"value".to_vec())]
                )
                .await
                .unwrap(),
            CheckpointWrite::Applied
        );
        assert_eq!(store.read_checkpoint_summary().await.unwrap(), summary(3));
        let snapshot = store.read_checkpoint().await.unwrap();
        assert_eq!(
            store
                .replace_checkpoint(initial.version().clone(), b"{}".to_vec(), &summary(99))
                .await
                .unwrap(),
            CheckpointWrite::Conflict
        );
        assert_eq!(
            store.read_checkpoint().await.unwrap().bytes(),
            snapshot.bytes()
        );
        assert_eq!(store.read_checkpoint_summary().await.unwrap(), summary(3));
        let SuccessorWrite::Published(child) = store
            .publish_successor(
                "successor",
                snapshot.version(),
                &[],
                b"{}",
                &summary(4),
                &[],
            )
            .await
            .unwrap()
        else {
            panic!("successor conflict")
        };
        assert_eq!(child.read_checkpoint_summary().await.unwrap(), summary(4));
        assert_eq!(child.list_blobs("").await.unwrap(), vec!["state.json"]);
        let staged = store.stage_binding_namespace("staged").await.unwrap();
        assert!(
            matches!(staged.read_checkpoint_summary().await, Err(StateError::Io(error)) if error.kind() == std::io::ErrorKind::NotFound)
        );
        assert_eq!(
            staged
                .create_checkpoint(b"{}".to_vec(), &summary(5))
                .await
                .unwrap(),
            CheckpointWrite::Applied
        );
        assert_eq!(staged.read_checkpoint_summary().await.unwrap(), summary(5));
    }

    #[tokio::test]
    async fn namespace_lists_checkpoints_preserves_duplicates_and_deletes_exact_keys() {
        let temporary = tempfile::tempdir().unwrap();
        let namespace = Namespace {
            root: temporary.path().join("state"),
            deletions: Default::default(),
        };
        let first = namespace.root.join("a-0001");
        std::fs::create_dir_all(&first).unwrap();
        assert!(namespace.list("").await.unwrap().is_empty());
        let initial = serde_json::json!({"id": "different", "attempt": 900});
        let store = namespace
            .create(
                "a-0001",
                initial.as_object().unwrap(),
                &serde_json::Map::new(),
            )
            .await
            .unwrap();
        let bytes = store.read_checkpoint().await.unwrap().bytes().to_vec();
        let later = namespace.root.join("a-0010");
        std::fs::create_dir(&later).unwrap();
        let later_store = FileSystemStateStore::selected(later);
        assert_eq!(
            later_store
                .create_checkpoint(b"{\"attempt\":10}".to_vec(), &serde_json::Map::new())
                .await
                .unwrap(),
            CheckpointWrite::Applied
        );
        namespace
            .create("a-prefix", &Map::new(), &serde_json::Map::new())
            .await
            .unwrap();
        let staging = namespace.root.join(".fork-to-stage-hidden");
        std::fs::create_dir(&staging).unwrap();
        std::fs::write(staging.join("state.json"), b"{}").unwrap();
        assert_eq!(
            namespace.list("").await.unwrap(),
            vec!["a-0001", "a-0010", "a-prefix"]
        );
        assert_eq!(
            namespace.list("a-").await.unwrap(),
            vec!["a-0001", "a-0010", "a-prefix"]
        );
        assert!(matches!(
            namespace
                .create("a-0001", &Map::new(), &serde_json::Map::new())
                .await,
            Err(CreateError::Conflict)
        ));
        assert_eq!(std::fs::read(first.join("state.json")).unwrap(), bytes);
        assert_eq!(
            namespace
                .open("a-0001")
                .await
                .unwrap()
                .read_checkpoint()
                .await
                .unwrap()
                .bytes(),
            bytes
        );
        namespace.delete("a-0010").await.unwrap();
        assert_eq!(
            namespace.list("").await.unwrap(),
            vec!["a-0001", "a-prefix"]
        );
        assert_eq!(
            namespace
                .open("a-0001")
                .await
                .unwrap()
                .read_checkpoint()
                .await
                .unwrap()
                .bytes(),
            bytes
        );
        assert!(namespace.open("a-prefix").await.is_ok());
        assert!(staging.join("state.json").is_file());
    }
}

#[cfg(test)]
mod occupied_key_tests {
    use super::*;

    #[tokio::test]
    async fn scan_collects_literal_occupied_directory_keys() {
        let root = tempfile::tempdir().unwrap();
        let namespace = Namespace {
            root: root.path().to_owned(),
            deletions: Default::default(),
        };
        for name in [
            "chat-0001-0001",
            "chat-0001-0002",
            "chat-000a-9999",
            "other-0001",
            "chat-0002-001",
            "chat-0003-abcd",
        ] {
            std::fs::create_dir(root.path().join(name)).unwrap();
        }
        std::fs::write(root.path().join("chat-0004-0001"), b"").unwrap();
        #[cfg(unix)]
        std::os::unix::fs::symlink("chat-0001-0001", root.path().join("chat-000b-0001")).unwrap();
        assert_eq!(
            namespace.occupied_keys("chat-").await.unwrap(),
            vec![
                "chat-0001-0001",
                "chat-0001-0002",
                "chat-0002-001",
                "chat-0003-abcd",
                "chat-000a-9999",
                #[cfg(unix)]
                "chat-000b-0001",
            ]
        );
        assert!(namespace.list("chat-").await.unwrap().is_empty());
    }

    #[tokio::test]
    async fn missing_root_is_empty_but_other_root_errors_propagate() {
        let root = tempfile::tempdir().unwrap();
        let namespace = Namespace {
            root: root.path().join("missing"),
            deletions: Default::default(),
        };
        assert!(namespace.occupied_keys("chat-").await.unwrap().is_empty());
        let file = root.path().join("file");
        std::fs::write(&file, b"").unwrap();
        assert!(Namespace {
            root: file,
            deletions: Default::default()
        }
        .occupied_keys("chat-")
        .await
        .is_err());
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn entry_metadata_errors_propagate() {
        use std::os::unix::fs::symlink;
        let root = tempfile::tempdir().unwrap();
        let namespace = Namespace {
            root: root.path().to_owned(),
            deletions: Default::default(),
        };
        symlink("missing", root.path().join("other-0001-0001")).unwrap();
        assert!(namespace.occupied_keys("chat-").await.unwrap().is_empty());
        std::fs::create_dir(root.path().join("chat-0001-0002")).unwrap();
        let link = root.path().join("chat-0001-0001");
        symlink("missing", &link).unwrap();
        assert!(namespace.occupied_keys("chat-").await.is_err());
        std::fs::remove_file(&link).unwrap();
        symlink("chat-0001-0001", &link).unwrap();
        assert!(namespace.occupied_keys("chat-").await.is_err());
    }
}
