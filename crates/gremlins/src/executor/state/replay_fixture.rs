//! Opaque physical interventions for cross-crate replay fixtures.
use std::{fs, io::Write, path::PathBuf};

use super::{attempt_dir_path, validate_namespace_key};

/// Authority over only one fixture's operational log and completion marker.
pub struct ReplayLog {
    directory: PathBuf,
    log_name: String,
    finished_name: String,
}

impl ReplayLog {
    pub fn write(&self, bytes: &[u8]) {
        fs::write(self.directory.join(&self.log_name), bytes).unwrap();
    }

    pub fn byte_len(&self) -> u64 {
        fs::metadata(self.directory.join(&self.log_name))
            .unwrap()
            .len()
    }

    pub fn exists(&self) -> bool {
        self.directory.join(&self.log_name).exists()
    }

    pub fn remove(&self) {
        fs::remove_file(self.directory.join(&self.log_name)).unwrap();
    }

    pub fn obstruct(&self) {
        fs::create_dir(self.directory.join(&self.log_name)).unwrap();
    }

    pub fn finish(&self) {
        super::marker_fixture::write_finished_marker(&self.directory, &self.finished_name).unwrap();
    }

    pub fn append_existing(&self) -> impl Write {
        fs::OpenOptions::new()
            .append(true)
            .open(self.directory.join(&self.log_name))
            .unwrap()
    }

    pub fn append_create(&self) -> impl Write {
        fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(self.directory.join(&self.log_name))
            .unwrap()
    }
}

/// Explicit, consuming removal of the originally seeded attempt.
pub struct ReplayCleanup {
    directory: PathBuf,
    reservation: Option<tempfile::TempDir>,
}

impl ReplayCleanup {
    pub fn remove(self) {
        fs::remove_dir_all(self.directory).unwrap();
        if let Some(reservation) = self.reservation {
            reservation.close().unwrap();
        }
    }
}

pub(crate) fn seed(id: &str, log_name: &str, finished_name: &str, checkpoint: &[u8]) -> ReplayLog {
    let log = capture(id, log_name, finished_name);
    fs::create_dir_all(&log.directory).unwrap();
    fs::write(log.directory.join("state.json"), checkpoint).unwrap();
    log
}

pub(crate) fn require_sandbox() {
    let root =
        std::env::var("GREMLINS_SANDBOX_ROOT").expect("replay fixture requires a UTF-8 sandbox");
    assert!(
        !root.is_empty(),
        "replay fixture requires a nonempty sandbox"
    );
}

fn capture(id: &str, log_name: &str, finished_name: &str) -> ReplayLog {
    require_sandbox();
    validate_namespace_key(id).unwrap();
    ReplayLog {
        directory: std::path::absolute(attempt_dir_path(id, 1)).unwrap(),
        log_name: log_name.to_owned(),
        finished_name: finished_name.to_owned(),
    }
}

pub(crate) fn capture_reconnect(log_name: &str, finished_name: &str) -> ReplayLog {
    capture("gr-reconnect", log_name, finished_name)
}

fn disposable(
    id: &str,
    log_name: &str,
    finished_name: &str,
    checkpoint: &[u8],
) -> (ReplayLog, ReplayCleanup) {
    let log = seed(id, log_name, finished_name, checkpoint);
    let cleanup = ReplayCleanup {
        directory: log.directory.clone(),
        reservation: None,
    };
    (log, cleanup)
}

pub(crate) fn seed_deleted(
    log_name: &str,
    finished_name: &str,
    checkpoint: &[u8],
) -> (ReplayLog, ReplayCleanup) {
    disposable("gr-deleted", log_name, finished_name, checkpoint)
}

pub(crate) fn seed_replay_run(
    log_name: &str,
    finished_name: &str,
    checkpoint: &[u8],
) -> (ReplayLog, ReplayCleanup) {
    disposable("gr-replay-test", log_name, finished_name, checkpoint)
}

pub(crate) fn reserve_arrival() -> (String, ReplayReservation) {
    reserve("gr-replay-arrival-")
}

pub(crate) fn reserve_failure() -> (String, ReplayReservation) {
    reserve("gr-replay-failure-")
}

pub(crate) struct ReplayReservation {
    directory: PathBuf,
    owner: tempfile::TempDir,
}

impl ReplayReservation {
    pub(crate) fn seed(self, checkpoint: &[u8]) -> ReplayCleanup {
        fs::write(self.directory.join("state.json"), checkpoint).unwrap();
        ReplayCleanup {
            directory: self.directory,
            reservation: Some(self.owner),
        }
    }
}

fn reserve(prefix: &str) -> (String, ReplayReservation) {
    let root = std::path::absolute(crate::config::state_root()).unwrap();
    fs::create_dir_all(&root).unwrap();
    let reservation = tempfile::Builder::new()
        .prefix(prefix)
        .tempdir_in(&root)
        .unwrap();
    let id = reservation
        .path()
        .file_name()
        .unwrap()
        .to_str()
        .unwrap()
        .to_owned();
    validate_namespace_key(&id).unwrap();
    let directory = root.join(format!("{id}-0001"));
    fs::create_dir(&directory).unwrap();
    (
        id,
        ReplayReservation {
            directory,
            owner: reservation,
        },
    )
}

/// Log-only authority captured from an existing run, without setup or selection.
pub struct RunReplayLog {
    log: PathBuf,
}

impl RunReplayLog {
    pub fn append_create(&self) -> impl Write {
        fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(&self.log)
            .unwrap()
    }

    pub fn read_to_string(&self) -> String {
        fs::read_to_string(&self.log).unwrap()
    }
}

pub(crate) fn capture_run(id: &str, log_name: &str) -> RunReplayLog {
    require_sandbox();
    validate_namespace_key(id).unwrap();
    RunReplayLog {
        log: std::path::absolute(attempt_dir_path(id, 1).join(log_name)).unwrap(),
    }
}
