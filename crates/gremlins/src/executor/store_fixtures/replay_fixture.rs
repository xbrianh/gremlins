//! Opaque physical interventions for cross-crate replay fixtures.
use std::io::Write;

use gremlins_state::{reserve_entry, RawAttempt};

/// Authority over only one fixture's operational log and completion label.
pub struct ReplayLog {
    attempt: RawAttempt,
    log_name: String,
    finished_name: String,
}

impl ReplayLog {
    pub fn write(&self, bytes: &[u8]) {
        self.attempt.write_blob(&self.log_name, bytes);
    }

    pub fn byte_len(&self) -> u64 {
        self.attempt.blob_len(&self.log_name)
    }

    pub fn exists(&self) -> bool {
        self.attempt.blob_exists(&self.log_name)
    }

    pub fn remove(&self) {
        self.attempt.remove_blob(&self.log_name);
    }

    pub fn obstruct(&self) {
        self.attempt.obstruct_blob(&self.log_name);
    }

    pub fn finish(&self) {
        self.attempt.add_label(&self.finished_name);
    }

    pub fn append_existing(&self) -> impl Write {
        self.attempt.append_blob(&self.log_name, false)
    }

    pub fn append_create(&self) -> impl Write {
        self.attempt.append_blob(&self.log_name, true)
    }
}

/// Explicit, consuming removal of the originally seeded attempt.
pub struct ReplayCleanup {
    attempt: RawAttempt,
    reservation: Option<tempfile::TempDir>,
}

impl ReplayCleanup {
    pub fn remove(self) {
        self.attempt.remove();
        if let Some(reservation) = self.reservation {
            reservation.close().unwrap();
        }
    }
}

pub(crate) fn seed(id: &str, log_name: &str, finished_name: &str, checkpoint: &[u8]) -> ReplayLog {
    let log = capture(id, log_name, finished_name);
    log.attempt.ensure();
    super::write_fixture_checkpoint(&log.attempt, checkpoint);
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
    ReplayLog {
        attempt: super::numbered_attempt(crate::config::state_root(), id, 1),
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
        attempt: log.attempt.clone(),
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
    attempt: RawAttempt,
    owner: tempfile::TempDir,
}

impl ReplayReservation {
    pub(crate) fn seed(self, checkpoint: &[u8]) -> ReplayCleanup {
        super::write_fixture_checkpoint(&self.attempt, checkpoint);
        ReplayCleanup {
            attempt: self.attempt,
            reservation: Some(self.owner),
        }
    }
}

fn reserve(prefix: &str) -> (String, ReplayReservation) {
    let root = crate::config::state_root();
    let (id, owner) = reserve_entry(&root, prefix);
    let attempt = super::numbered_attempt(root, &id, 1);
    attempt.create();
    (id, ReplayReservation { attempt, owner })
}

/// Log-only authority captured from an existing run, without setup or selection.
pub struct RunReplayLog {
    attempt: RawAttempt,
    log_name: String,
}

impl RunReplayLog {
    pub fn append_create(&self) -> impl Write {
        self.attempt.append_blob(&self.log_name, true)
    }

    pub fn read_to_string(&self) -> String {
        self.attempt.read_blob_string(&self.log_name).unwrap()
    }
}

pub(crate) fn capture_run(id: &str, log_name: &str) -> RunReplayLog {
    require_sandbox();
    RunReplayLog {
        attempt: super::numbered_attempt(crate::config::state_root(), id, 1),
        log_name: log_name.to_owned(),
    }
}
