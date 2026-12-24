//! Exact-directory physical setup and evidence for supervisor resume tests.

use std::collections::BTreeMap;
use std::ffi::OsString;
use std::fmt;
use std::fs;
use std::io;
use std::os::unix::fs::MetadataExt;
use std::path::{Path, PathBuf};

use serde_json::{Map, Value};

use super::blob_names::definition_archive_name;
use super::contracts::{PreparedNamespace, StateStore};
use super::filesystem::FileSystemStateStore;
use super::{durable, marker_fixture, resume};

pub(in crate::executor) struct ResumeFixture {
    directory: PathBuf,
}

impl ResumeFixture {
    pub(in crate::executor) fn new(owner: &crate::test_support::Sandbox, id: &str) -> Self {
        let directory = super::harness_fixture::fresh_first_attempt(owner, id);
        fs::create_dir(directory.join("artifacts")).unwrap();
        Self { directory }
    }

    pub(in crate::executor) fn write_alias(&self, bytes: &[u8]) -> io::Result<()> {
        fs::write(self.directory.join("definition.json"), bytes)
    }

    pub(in crate::executor) fn read_alias(&self) -> io::Result<Vec<u8>> {
        snapshot_alias(&self.directory)
    }

    pub(in crate::executor) fn alias_source(&self) -> impl serde::Serialize + '_ {
        self.directory.join("definition.json")
    }

    pub(in crate::executor) fn alias_is_file(&self) -> bool {
        self.directory.join("definition.json").is_file()
    }

    pub(in crate::executor) fn exists(&self) -> bool {
        self.directory.exists()
    }

    pub(in crate::executor) fn alias_inode(&self) -> Option<u64> {
        fs::metadata(self.directory.join("definition.json"))
            .ok()
            .map(|metadata| metadata.ino())
    }

    pub(in crate::executor) fn read_checkpoint(&self) -> Vec<u8> {
        fs::read(self.directory.join("state.json")).unwrap()
    }

    pub(in crate::executor) fn write_checkpoint(
        &self,
        object: &Map<String, Value>,
    ) -> io::Result<()> {
        durable::write_state(&self.directory, object).map_err(io::Error::other)
    }

    pub(in crate::executor) fn overwrite_checkpoint(&self, bytes: &[u8]) -> io::Result<()> {
        fs::write(self.directory.join("state.json"), bytes)
    }

    pub(in crate::executor::ownership) fn take_initial_publication(
        &self,
    ) -> (Vec<u8>, Box<dyn StateStore + Send + Sync>) {
        let bytes = self.read_alias().unwrap();
        (bytes, self.remove_alias_and_open())
    }

    pub(in crate::executor::ownership) fn take_optional_initial_publication(
        &self,
    ) -> Option<(Vec<u8>, Box<dyn StateStore + Send + Sync>)> {
        let bytes = self.read_alias().ok()?;
        Some((bytes, self.remove_alias_and_open()))
    }

    fn remove_alias_and_open(&self) -> Box<dyn StateStore + Send + Sync> {
        fs::remove_file(self.directory.join("definition.json")).unwrap();
        Box::new(FileSystemStateStore::from_path(self.directory.clone()))
    }

    pub(in crate::executor::ownership) fn open_history(&self) -> Box<dyn StateStore + Send + Sync> {
        Box::new(FileSystemStateStore::from_path(self.directory.clone()))
    }

    pub(in crate::executor) fn write_archive(
        &self,
        revision: &str,
        bytes: &[u8],
    ) -> io::Result<()> {
        let name = definition_archive_name(revision)
            .map_err(|error| io::Error::new(io::ErrorKind::InvalidInput, error))?;
        fs::write(self.directory.join(name), bytes)
    }

    pub(in crate::executor) fn remove_archive(&self, revision: &str) -> io::Result<()> {
        let name = definition_archive_name(revision)
            .map_err(|error| io::Error::new(io::ErrorKind::InvalidInput, error))?;
        fs::remove_file(self.directory.join(name))
    }

    pub(in crate::executor) fn write_finished(&self, bytes: &[u8]) -> io::Result<()> {
        marker_fixture::write_finished_bytes(&self.directory, bytes)
    }

    pub(in crate::executor) fn read_finished(&self) -> io::Result<Vec<u8>> {
        marker_fixture::read_finished_bytes(&self.directory)
    }

    pub(in crate::executor) fn finished_exists(&self) -> bool {
        marker_fixture::finished_exists(&self.directory)
    }

    pub(in crate::executor) fn write_diagnostic(
        &self,
        suffix: &str,
        bytes: &[u8],
    ) -> io::Result<()> {
        marker_fixture::write_diagnostic_bytes(&self.directory, suffix, bytes)
    }

    pub(in crate::executor) fn journal_exists(&self) -> bool {
        resume::journal_exists(&self.directory)
    }

    pub(in crate::executor) fn entries(&self) -> ResumeEntries {
        let mut paths: Vec<_> = fs::read_dir(self.directory.parent().unwrap())
            .unwrap()
            .map(|entry| entry.unwrap().path())
            .collect();
        paths.sort();
        ResumeEntries(paths)
    }

    pub(in crate::executor) fn singleton_entries(&self) -> ResumeEntries {
        ResumeEntries(vec![self.directory.clone()])
    }

    pub(in crate::executor) fn entry_count(&self) -> usize {
        fs::read_dir(self.directory.parent().unwrap())
            .unwrap()
            .count()
    }
}

#[derive(PartialEq, Eq)]
pub(in crate::executor) struct ResumeEntries(Vec<PathBuf>);

impl ResumeEntries {
    pub(in crate::executor) fn len(&self) -> usize {
        self.0.len()
    }
}

impl fmt::Debug for ResumeEntries {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("ResumeEntries { .. }")
    }
}

pub(in crate::executor) fn prepare_snapshot_fixture(
    owner: &tempfile::TempDir,
) -> Box<dyn PreparedNamespace + Send + Sync> {
    Box::new(FileSystemStateStore::from_path(owner.path().to_path_buf()))
}

pub(in crate::executor) fn snapshot_alias(root: &Path) -> io::Result<Vec<u8>> {
    fs::read(root.join("definition.json"))
}

pub(in crate::executor) fn snapshot_store_alias(
    store: &dyn StateStore,
) -> Result<Vec<u8>, impl fmt::Debug> {
    store.read_blob("definition.json")
}

#[derive(PartialEq, Eq)]
pub(in crate::executor) struct SnapshotFiles(BTreeMap<OsString, Vec<u8>>);

impl fmt::Debug for SnapshotFiles {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("SnapshotFiles { .. }")
    }
}

pub(in crate::executor) fn snapshot_files(root: &Path) -> SnapshotFiles {
    SnapshotFiles(
        fs::read_dir(root)
            .unwrap()
            .map(|entry| entry.unwrap())
            .filter(|entry| entry.file_type().unwrap().is_file())
            .map(|entry| (entry.file_name(), fs::read(entry.path()).unwrap()))
            .collect(),
    )
}

pub(in crate::executor::ownership) fn corrupt_snapshot_diagnostic(owner: &tempfile::TempDir) {
    marker_fixture::write_diagnostic_bytes(owner.path(), "1", b"broken json").unwrap();
}

pub(in crate::executor::ownership) fn obstruct_snapshot_diagnostic(owner: &tempfile::TempDir) {
    marker_fixture::replace_diagnostic_with_directory(owner.path(), "1").unwrap();
}
