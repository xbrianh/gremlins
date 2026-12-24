//! Physical CLI fixtures anchored to the subprocess sandbox's owner.
use super::{
    blob_names::definition_archive_name,
    contracts::{MarkerSlot, FINISHED_MARKER, RUN_LOG_BLOB},
    marker_fixture::write_finished_marker,
    validate_namespace_key,
};
use std::{fmt, fs, io, path::PathBuf};
use tempfile::TempDir;

pub(crate) struct Location<'a> {
    _root: &'a TempDir,
    directory: PathBuf,
}

impl<'a> Location<'a> {
    pub(crate) fn first(root: &'a TempDir, id: &str) -> Self {
        validate_namespace_key(id).unwrap();
        Self {
            _root: root,
            directory: root.path().join("state").join(format!("{id}-0001")),
        }
    }

    pub(crate) fn finished(&self) -> bool {
        self.directory.join(FINISHED_MARKER).exists()
    }

    pub(crate) fn log(&self) -> io::Result<String> {
        fs::read_to_string(self.directory.join(RUN_LOG_BLOB))
    }

    pub(crate) fn checkpoint(&self) -> Vec<u8> {
        fs::read(self.directory.join("state.json")).unwrap()
    }

    pub(crate) fn checkpoint_diagnostic(&self) -> CheckpointDiagnostic {
        CheckpointDiagnostic(fs::read_to_string(self.directory.join("state.json")))
    }
}

pub(crate) struct Seeded<'a>(Location<'a>);

impl<'a> Seeded<'a> {
    pub(crate) fn into_location(self) -> Location<'a> {
        self.0
    }

    pub(crate) fn finish(self) {
        write_finished_marker(&self.0.directory).unwrap();
    }

    pub(crate) fn close(self) {
        fs::write(self.0.directory.join(MarkerSlot::SLOT_1.blob_name()), b"").unwrap();
    }

    pub(crate) fn install_committed_definition(
        self,
        archive_key: &str,
        bytes: &[u8],
        alias: &[u8],
    ) {
        let archive = self
            .0
            .directory
            .join(definition_archive_name(archive_key).unwrap());
        fs::create_dir(archive.parent().unwrap()).unwrap();
        fs::write(archive, bytes).unwrap();
        fs::write(self.0.directory.join("definition.json"), alias).unwrap();
    }
}

pub(crate) struct FinishedLog<'a>(Location<'a>);

impl<'a> FinishedLog<'a> {
    pub(crate) fn checkpoint(&self) -> Vec<u8> {
        self.0.checkpoint()
    }

    pub(crate) fn append_log(self) -> (Location<'a>, impl io::Write + use<>) {
        let log = fs::OpenOptions::new()
            .append(true)
            .open(self.0.directory.join(RUN_LOG_BLOB))
            .unwrap();
        (self.0, log)
    }
}

/// The original fallible UTF-8 read, available only for diagnostics.
pub struct CheckpointDiagnostic(io::Result<String>);

impl fmt::Debug for CheckpointDiagnostic {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(formatter)
    }
}

pub(crate) fn seed_checkpoint<'a>(root: &'a TempDir, id: &str, bytes: &[u8]) -> Seeded<'a> {
    let location = Location::first(root, id);
    fs::create_dir_all(&location.directory).unwrap();
    fs::write(location.directory.join("state.json"), bytes).unwrap();
    Seeded(location)
}

pub(crate) fn poll_finished_log(root: &TempDir) -> Option<FinishedLog<'_>> {
    for entry in fs::read_dir(root.path().join("state")).unwrap() {
        let location = Location {
            _root: root,
            directory: entry.unwrap().path(),
        };
        if location.finished() {
            return Some(FinishedLog(location));
        }
    }
    None
}

pub(crate) fn poll_startup_log(root: &TempDir) -> Option<Location<'_>> {
    fs::read_dir(root.path().join("state"))
        .unwrap()
        .filter_map(Result::ok)
        .map(|entry| Location {
            _root: root,
            directory: entry.path(),
        })
        .find(Location::finished)
}
