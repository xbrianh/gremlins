//! Physical CLI fixtures anchored to the subprocess sandbox's owner.
use crate::executor::state::{list_attempt_keys, RawAttempt};
use std::{fmt, io};
use tempfile::TempDir;

pub(crate) struct Location<'a> {
    _root: &'a TempDir,
    attempt: RawAttempt,
}

impl<'a> Location<'a> {
    pub(crate) fn first(root: &'a TempDir, id: &str) -> Self {
        Self {
            _root: root,
            attempt: super::numbered_attempt(root.path().join("state"), id, 1),
        }
    }

    pub(crate) fn finished(&self, name: &str) -> bool {
        self.attempt.blob_exists(name)
    }

    pub(crate) fn log(&self, name: &str) -> io::Result<String> {
        self.attempt.read_blob_string(name)
    }

    pub(crate) fn checkpoint(&self) -> Vec<u8> {
        self.attempt.read_checkpoint()
    }

    pub(crate) fn checkpoint_diagnostic(&self) -> CheckpointDiagnostic {
        CheckpointDiagnostic(self.attempt.read_checkpoint_string())
    }
}

pub(crate) struct Seeded<'a>(Location<'a>);

impl<'a> Seeded<'a> {
    pub(crate) fn into_location(self) -> Location<'a> {
        self.0
    }

    pub(crate) fn finish(self, name: &str) {
        self.0.attempt.write_blob(name, b"");
    }

    pub(crate) fn close(self, name: &str) {
        self.0.attempt.write_blob(name, b"");
    }

    pub(crate) fn install_definition(self, name: &str, bytes: &[u8]) {
        self.0.attempt.write_blob(name, bytes);
    }
}

pub(crate) struct FinishedLog<'a>(Location<'a>);

impl<'a> FinishedLog<'a> {
    pub(crate) fn into_location(self) -> Location<'a> {
        self.0
    }

    pub(crate) fn checkpoint(&self) -> Vec<u8> {
        self.0.checkpoint()
    }

    pub(crate) fn append_log(self, name: &str) -> (Location<'a>, impl io::Write + use<>) {
        let log = self.0.attempt.append_blob(name, false);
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
    location.attempt.ensure();
    location.attempt.write_checkpoint(bytes);
    Seeded(location)
}

pub(crate) fn poll_finished_log<'a>(root: &'a TempDir, name: &str) -> Option<FinishedLog<'a>> {
    let state_root = root.path().join("state");
    for key in list_attempt_keys(&state_root) {
        let location = Location {
            _root: root,
            attempt: RawAttempt::new(&state_root, &key),
        };
        if location.finished(name) {
            return Some(FinishedLog(location));
        }
    }
    None
}
