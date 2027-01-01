//! Physical namespace operations. Logical identity and attempt selection belong to Gremlin.

use std::path::PathBuf;

use serde_json::{Map, Value};

use super::contracts::{check_writer, BlockingWriters, StateError, StateStore};
use super::filesystem::FileSystemStateStore;
use crate::Label;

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

    /// List literal physical keys and their byte-ordered labels, excluding staging entries.
    /// Only keys holding checkpoints are selected. Label failures belong to their key;
    /// enumeration failures fail the listing.
    pub async fn list(
        &self,
        prefix: &str,
    ) -> Result<Vec<(String, Result<Vec<Label>, StateError>)>, StateError> {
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
                    _ => keys.push((key, super::labels::read(&entry.path()))),
                }
            }
            keys.sort_by(|(left, _), (right, _)| left.cmp(right));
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
    /// Install only the supplied labels before publishing the initial checkpoint.
    /// An existing checkpoint is never overwritten.
    pub async fn create(
        &self,
        id: &str,
        initial: &Map<String, Value>,
        summary: &Map<String, Value>,
        labels: &[Label],
    ) -> Result<Store, CreateError> {
        super::validate_namespace_key(id)?;
        let store = FileSystemStateStore::selected(self.root.join(id));
        let writers = store.writers.clone();
        super::labels::validate(labels)?;
        let labels = labels.to_vec();
        let initial = initial.clone();
        let summary = summary.clone();
        writers
            .run(move |lease| {
                Ok(store
                    .persisted(&initial, &summary, &labels, lease)
                    .map(|store| Box::new(store) as Store))
            })
            .await?
    }

    /// A private backing removed when its last retained owner is dropped.
    /// Install the supplied labels before publishing the initial checkpoint.
    pub async fn create_ephemeral(
        &self,
        id: &str,
        initial: &Map<String, Value>,
        summary: &Map<String, Value>,
        labels: &[Label],
    ) -> Result<Store, StateError> {
        super::validate_namespace_key(id)?;
        super::labels::validate(labels)?;
        let labels = labels.to_vec();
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
                    &labels,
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

    fn listed_labels(
        entries: Vec<(String, Result<Vec<Label>, StateError>)>,
    ) -> Vec<(String, Vec<Label>)> {
        entries
            .into_iter()
            .map(|(key, labels)| (key, labels.unwrap()))
            .collect()
    }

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
            .create("source", &Map::new(), &summary(0), &[])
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
                &[],
            )
            .await
            .unwrap()
        else {
            panic!("successor conflict")
        };
        assert_eq!(child.read_checkpoint_summary().await.unwrap(), summary(4));
        assert_eq!(child.list_blobs("").await.unwrap(), vec!["state.json"]);
        let staged = store.stage_binding_namespace("staged", &[]).await.unwrap();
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
    async fn namespace_labels_follow_creation_mutation_and_destination_contracts() {
        let temporary = tempfile::tempdir().unwrap();
        let namespace = Namespace::new(temporary.path().join("state"));
        let labels = |values: &[&str]| {
            values
                .iter()
                .map(|value| Label::new(*value).unwrap())
                .collect::<Vec<_>>()
        };
        let source = namespace
            .create(
                "source",
                &Map::new(),
                &serde_json::Map::new(),
                &labels(&["z", "a"]),
            )
            .await
            .unwrap();
        assert_eq!(source.labels().await.unwrap(), labels(&["a", "z"]));
        let blobs = source.list_blobs("").await.unwrap();
        source.update_labels(&labels(&["b"]), &[]).await.unwrap();
        source.update_labels(&[], &labels(&["z"])).await.unwrap();
        source
            .update_labels(&labels(&["c"]), &labels(&["a"]))
            .await
            .unwrap();
        assert_eq!(source.labels().await.unwrap(), labels(&["b", "c"]));
        assert_eq!(
            listed_labels(namespace.list("").await.unwrap()),
            vec![("source".into(), labels(&["b", "c"]))]
        );
        assert_eq!(source.list_blobs("").await.unwrap(), blobs);
        let snapshot = source.read_checkpoint().await.unwrap();
        let successor = source
            .publish_successor(
                "successor",
                snapshot.version(),
                &[],
                b"{}",
                &serde_json::Map::new(),
                &[],
                &labels(&["destination"]),
            )
            .await
            .unwrap();
        let super::super::contracts::SuccessorWrite::Published(successor) = successor else {
            panic!("unchanged source must publish");
        };
        assert_eq!(successor.labels().await.unwrap(), labels(&["destination"]));
        let staged = source
            .stage_binding_namespace("staged", &labels(&["binding"]))
            .await
            .unwrap();
        assert_eq!(staged.labels().await.unwrap(), labels(&["binding"]));
        assert_eq!(
            staged
                .create_checkpoint(b"{}".to_vec(), &serde_json::Map::new())
                .await
                .unwrap(),
            CheckpointWrite::Applied
        );
        let ephemeral = namespace
            .create_ephemeral(
                "private",
                &Map::new(),
                &serde_json::Map::new(),
                &labels(&["private"]),
            )
            .await
            .unwrap();
        assert_eq!(ephemeral.labels().await.unwrap(), labels(&["private"]));
        ephemeral
            .update_labels(&labels(&["updated"]), &labels(&["private"]))
            .await
            .unwrap();
        assert_eq!(ephemeral.labels().await.unwrap(), labels(&["updated"]));
        let temporary_store = crate::temporary_store();
        temporary_store
            .update_labels(&labels(&["temporary"]), &[])
            .await
            .unwrap();
        assert_eq!(
            temporary_store.labels().await.unwrap(),
            labels(&["temporary"])
        );

        enum Invalid {
            Syntax(String),
            Sixteenth,
            Overlap,
        }
        let mut cases = vec![
            Invalid::Syntax(String::new()),
            Invalid::Syntax("a".repeat(41)),
        ];
        cases
            .extend(["Upper", "a.b", "a/b", "a b", "é"].map(|value| Invalid::Syntax(value.into())));
        cases.extend([Invalid::Sixteenth, Invalid::Overlap]);
        for case in cases {
            match case {
                Invalid::Syntax(value) => assert!(Label::new(value).is_err()),
                Invalid::Sixteenth => {
                    let fifteen = (0..15)
                        .map(|index| Label::new(format!("l{index}")).unwrap())
                        .collect::<Vec<_>>();
                    let full = namespace
                        .create("full", &Map::new(), &serde_json::Map::new(), &fifteen)
                        .await
                        .unwrap();
                    assert!(full
                        .update_labels(&labels(&["sixteenth"]), &[])
                        .await
                        .is_err());
                    assert_eq!(full.labels().await.unwrap().len(), 15);
                    let mut sixteen = fifteen;
                    sixteen.push(Label::new("sixteenth").unwrap());
                    assert!(namespace
                        .create("invalid", &Map::new(), &serde_json::Map::new(), &sixteen)
                        .await
                        .is_err());
                    assert!(!namespace
                        .occupied_keys("")
                        .await
                        .unwrap()
                        .contains(&"invalid".into()));
                }
                Invalid::Overlap => {
                    assert!(source
                        .update_labels(&labels(&["overlap"]), &labels(&["overlap"]))
                        .await
                        .is_err());
                }
            }
            assert_eq!(source.labels().await.unwrap(), labels(&["b", "c"]));
        }
        let listed = listed_labels(namespace.list("").await.unwrap());
        assert!(listed.contains(&("successor".into(), labels(&["destination"]))));
        assert!(listed.contains(&("staged".into(), labels(&["binding"]))));
        namespace.delete("source").await.unwrap();
        let recreated = namespace
            .create("source", &Map::new(), &serde_json::Map::new(), &[])
            .await
            .unwrap();
        assert!(recreated.labels().await.unwrap().is_empty());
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
                &[],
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
            .create("a-prefix", &Map::new(), &serde_json::Map::new(), &[])
            .await
            .unwrap();
        let staging = namespace.root.join(".fork-to-stage-hidden");
        std::fs::create_dir(&staging).unwrap();
        std::fs::write(staging.join("state.json"), b"{}").unwrap();
        assert_eq!(
            listed_labels(namespace.list("").await.unwrap()),
            vec![
                ("a-0001".into(), vec![]),
                ("a-0010".into(), vec![]),
                ("a-prefix".into(), vec![])
            ]
        );
        assert_eq!(
            listed_labels(namespace.list("a-").await.unwrap()),
            vec![
                ("a-0001".into(), vec![]),
                ("a-0010".into(), vec![]),
                ("a-prefix".into(), vec![])
            ]
        );
        assert!(matches!(
            namespace
                .create("a-0001", &Map::new(), &serde_json::Map::new(), &[])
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
            listed_labels(namespace.list("").await.unwrap()),
            vec![("a-0001".into(), vec![]), ("a-prefix".into(), vec![])]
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
