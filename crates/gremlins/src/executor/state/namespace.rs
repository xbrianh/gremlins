//! Physical namespace operations. Logical identity and attempt selection belong to Gremlin.

use std::path::PathBuf;

use serde_json::{Map, Value};

use super::contracts::{StateError, StateStore};
use super::filesystem::FileSystemStateStore;

type Store = Box<dyn StateStore + Send + Sync>;

/// A configured namespace captured once, without creating or probing it.
#[derive(Clone)]
pub(in crate::executor) struct Namespace {
    root: PathBuf,
}

impl Namespace {
    pub(in crate::executor) fn capture() -> Self {
        Self {
            root: crate::config::state_root(),
        }
    }

    /// List literal physical keys holding checkpoints, excluding staging entries.
    pub(in crate::executor) fn list(&self, prefix: &str) -> Result<Vec<String>, StateError> {
        if !prefix.is_empty() {
            super::validate_namespace_key(prefix)?;
        }
        let entries = match std::fs::read_dir(&self.root) {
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
            if !key.starts_with(prefix) || super::validate_namespace_key(&key).is_err() {
                continue;
            }
            if entry.file_type()?.is_dir() && entry.path().join("state.json").is_file() {
                keys.push(key);
            }
        }
        keys.sort();
        Ok(keys)
    }

    /// Open exactly this physical key; never select a different entry.
    pub(in crate::executor) fn open(&self, key: &str) -> Result<Store, StateError> {
        Ok(Box::new(FileSystemStateStore::selected(checked_location(
            self, key,
        )?)))
    }

    /// Seed the first attempt for an ID, permitting a checkpointless directory.
    /// An existing checkpoint is never overwritten.
    pub(in crate::executor) fn create(
        &self,
        id: &str,
        initial: &Map<String, Value>,
    ) -> Result<Store, StateError> {
        super::validate_namespace_key(id)?;
        let path = self.root.join(super::durable::attempt_dir_name(id, 1));
        Ok(Box::new(FileSystemStateStore::persisted(path, initial)?))
    }

    /// A private backing removed when its last retained owner is dropped.
    pub(in crate::executor) fn create_ephemeral(
        &self,
        id: &str,
        initial: &Map<String, Value>,
    ) -> Result<Store, StateError> {
        super::validate_namespace_key(id)?;
        Ok(Box::new(FileSystemStateStore::ephemeral(initial)?))
    }

    /// Remove exactly one literal key.
    pub(in crate::executor) fn delete(&self, key: &str) -> Result<(), StateError> {
        super::validate_namespace_key(key)?;
        std::fs::remove_dir_all(self.root.join(key))?;
        crate::core::durable::sync(&std::fs::File::open(&self.root)?)?;
        Ok(())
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
pub(super) fn location(key: &str) -> PathBuf {
    checked_location(&Namespace::capture(), key).expect("existing attempt directory")
}

#[cfg(test)]
mod tests {
    use super::super::contracts::CheckpointWrite;
    use super::*;

    #[test]
    fn namespace_lists_checkpoints_preserves_duplicates_and_deletes_exact_keys() {
        let temporary = tempfile::tempdir().unwrap();
        let namespace = Namespace {
            root: temporary.path().join("state"),
        };
        let first = namespace.root.join("a-0001");
        std::fs::create_dir_all(&first).unwrap();
        assert!(namespace.list("").unwrap().is_empty());
        let initial = serde_json::json!({"id": "different", "attempt": 900});
        let store = namespace.create("a", initial.as_object().unwrap()).unwrap();
        let bytes = store.read_checkpoint().unwrap().bytes().to_vec();
        let later = namespace.root.join("a-0010");
        std::fs::create_dir(&later).unwrap();
        let later_store = FileSystemStateStore::selected(later);
        assert_eq!(
            later_store.create_checkpoint(b"{\"attempt\":10}").unwrap(),
            CheckpointWrite::Applied
        );
        namespace.create("a-prefix", &Map::new()).unwrap();
        let staging = namespace.root.join(".fork-to-stage-hidden");
        std::fs::create_dir(&staging).unwrap();
        std::fs::write(staging.join("state.json"), b"{}").unwrap();
        assert_eq!(
            namespace.list("").unwrap(),
            ["a-0001", "a-0010", "a-prefix-0001"]
        );
        assert_eq!(
            namespace.list("a-").unwrap(),
            ["a-0001", "a-0010", "a-prefix-0001"]
        );
        assert!(
            matches!(namespace.create("a", &Map::new()), Err(StateError::Io(error)) if error.kind() == std::io::ErrorKind::AlreadyExists)
        );
        assert_eq!(std::fs::read(first.join("state.json")).unwrap(), bytes);
        assert_eq!(
            namespace
                .open("a-0001")
                .unwrap()
                .read_checkpoint()
                .unwrap()
                .bytes(),
            bytes
        );
        namespace.delete("a-0010").unwrap();
        assert_eq!(namespace.list("").unwrap(), ["a-0001", "a-prefix-0001"]);
        assert_eq!(
            namespace
                .open("a-0001")
                .unwrap()
                .read_checkpoint()
                .unwrap()
                .bytes(),
            bytes
        );
        assert!(namespace.open("a-prefix-0001").is_ok());
        assert!(staging.join("state.json").is_file());
    }
}
