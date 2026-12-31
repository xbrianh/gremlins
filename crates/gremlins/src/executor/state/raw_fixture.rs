//! Raw physical interventions for fixtures; no run or attempt selection policy.
use super::{blob_names::CHECKPOINT, validate_namespace_key};
use serde_json::{Map, Value};
use std::{
    fs, io,
    path::{Path, PathBuf},
};

#[derive(Clone)]
pub(crate) struct RawAttempt {
    directory: PathBuf,
}

impl RawAttempt {
    pub(crate) fn new(root: impl AsRef<Path>, key: &str) -> Self {
        validate_namespace_key(key).expect("valid raw fixture key");
        Self {
            directory: std::path::absolute(root.as_ref().join(key))
                .expect("capture absolute fixture directory"),
        }
    }

    pub(crate) fn create(&self) {
        fs::create_dir_all(self.directory.parent().expect("fixture root"))
            .expect("ensure fixture root");
        fs::create_dir(&self.directory).expect("create fixture directory");
    }

    pub(crate) fn ensure(&self) {
        fs::create_dir_all(&self.directory).expect("ensure fixture directory");
    }

    pub(crate) fn write_checkpoint(&self, bytes: &[u8]) {
        self.write_blob(CHECKPOINT, bytes);
    }

    pub(crate) fn write_checkpoint_map(&self, checkpoint: &Map<String, Value>) {
        super::durable::write_state(&self.directory, checkpoint)
            .expect("write locked fixture checkpoint");
    }

    pub(crate) fn read_checkpoint(&self) -> Vec<u8> {
        fs::read(self.directory.join(CHECKPOINT)).expect("read fixture checkpoint")
    }

    pub(crate) fn read_checkpoint_string(&self) -> io::Result<String> {
        self.read_blob_string(CHECKPOINT)
    }

    pub(crate) fn write_blob(&self, name: &str, bytes: &[u8]) {
        fs::write(self.directory.join(name), bytes).expect("write fixture blob");
    }

    pub(crate) fn read_blob_string(&self, name: &str) -> io::Result<String> {
        fs::read_to_string(self.directory.join(name))
    }

    pub(crate) fn blob_exists(&self, name: &str) -> bool {
        self.directory
            .join(name)
            .try_exists()
            .expect("probe fixture blob")
    }

    pub(crate) fn blob_len(&self, name: &str) -> u64 {
        fs::metadata(self.directory.join(name))
            .expect("measure fixture blob")
            .len()
    }

    pub(crate) fn remove_blob(&self, name: &str) {
        fs::remove_file(self.directory.join(name)).expect("remove fixture blob");
    }

    pub(crate) fn obstruct_blob(&self, name: &str) {
        fs::create_dir(self.directory.join(name)).expect("obstruct fixture blob");
    }

    pub(crate) fn append_blob(&self, name: &str, create: bool) -> impl io::Write + use<> {
        fs::OpenOptions::new()
            .create(create)
            .append(true)
            .open(self.directory.join(name))
            .expect("open fixture blob for append")
    }

    #[cfg(test)]
    pub(crate) fn copy_to(&self, destination: &Self) {
        super::durable::copy_dir_sync(existing_directory(self), &destination.directory)
            .expect("copy fixture attempt");
    }

    #[cfg(test)]
    pub(crate) fn delete_checkpoint(&self) {
        self.remove_blob(CHECKPOINT);
    }

    #[cfg(test)]
    pub(crate) fn assert_empty(&self) {
        assert_eq!(
            fs::read_dir(&self.directory)
                .expect("list fixture directory")
                .count(),
            0,
            "attempt directory must be empty"
        );
    }

    pub(crate) fn remove(&self) {
        fs::remove_dir_all(&self.directory).expect("remove fixture directory");
    }
}

#[cfg(test)]
pub(super) fn directory(attempt: &RawAttempt) -> &Path {
    &attempt.directory
}

#[cfg(test)]
pub(super) fn existing_directory(attempt: &RawAttempt) -> &Path {
    let path = directory(attempt);
    let metadata = fs::metadata(path).expect("read existing fixture attempt directory metadata");
    assert!(
        metadata.is_dir(),
        "fixture attempt is not a directory: {}",
        path.display()
    );
    path
}

pub(crate) fn list_attempt_keys(root: impl AsRef<Path>) -> Vec<String> {
    fs::read_dir(root)
        .expect("list fixture entries")
        .filter_map(|entry| {
            let entry = entry.expect("read fixture entry");
            let key = entry.file_name().into_string().ok()?;
            validate_namespace_key(&key).ok()?;
            entry
                .file_type()
                .expect("read fixture entry type")
                .is_dir()
                .then_some(key)
        })
        .collect()
}

pub(crate) fn reserve_entry(root: impl AsRef<Path>, prefix: &str) -> (String, tempfile::TempDir) {
    let root = std::path::absolute(root).expect("capture absolute fixture root");
    fs::create_dir_all(&root).expect("ensure fixture reservation root");
    let reservation = tempfile::Builder::new()
        .prefix(prefix)
        .tempdir_in(root)
        .expect("reserve fixture entry");
    let key = reservation
        .path()
        .file_name()
        .unwrap()
        .to_str()
        .expect("UTF-8 fixture reservation key")
        .to_owned();
    validate_namespace_key(&key).expect("valid fixture reservation key");
    (key, reservation)
}
