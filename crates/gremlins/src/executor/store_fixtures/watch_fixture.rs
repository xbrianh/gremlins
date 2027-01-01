//! Physical Watch fixture installation and checked byte replacement.
use gremlins_state::RawAttempt;
use serde_json::{Map, Value};
use std::io::Write;

use super::replay_fixture::require_sandbox;

fn first_entry(id: &str) -> RawAttempt {
    require_sandbox();
    super::numbered_attempt(crate::config::state_root(), id, 1)
}

pub(crate) fn append_worker_log(id: &str, name: &str, bytes: &[u8]) {
    first_entry(id)
        .append_blob(name, true)
        .write_all(bytes)
        .expect("append Watch worker log");
}

pub(crate) fn overwrite_worker_history(id: &str, name: &str, bytes: &[u8]) {
    first_entry(id).write_blob(name, bytes);
}

pub(crate) fn corrupt_worker_companion(id: &str, name: &str, bytes: &[u8]) {
    first_entry(id).write_blob(name, bytes);
}

pub(crate) struct CheckpointReplacement {
    attempt: RawAttempt,
}

impl CheckpointReplacement {
    pub(crate) fn write(self, bytes: &[u8]) {
        super::write_fixture_checkpoint(&self.attempt, bytes);
    }
}

fn read_checkpoint(attempt: RawAttempt) -> (Vec<u8>, CheckpointReplacement) {
    let bytes = attempt.read_checkpoint();
    (bytes, CheckpointReplacement { attempt })
}

pub(crate) fn read_worker_checkpoint(id: &str) -> (Vec<u8>, CheckpointReplacement) {
    read_checkpoint(first_entry(id))
}

pub(crate) fn read_listing_checkpoint(id: &str) -> (Vec<u8>, CheckpointReplacement) {
    assert!(matches!(
        id,
        "gr-old" | "gr-new" | "gr-zero" | "gr-missing-reads" | "gr-nested"
    ));
    read_checkpoint(first_entry(id))
}

pub(crate) fn seed_active_invocation(id: &str, checkpoint: &[u8]) {
    let attempt = first_entry(id);
    attempt.ensure();
    super::write_fixture_checkpoint(&attempt, checkpoint);
}

/// Exclusively create a fixed attempt, writing its locked checkpoint last.
pub(crate) fn install_fresh(
    id: &str,
    definition_name: &str,
    definition: &[u8],
    log_name: &str,
    log: Option<&[u8]>,
    checkpoint: &Map<String, Value>,
) {
    assert!(matches!(
        (id, log.is_some()),
        ("watch-abcd", true) | ("gr-tree", false)
    ));
    let attempt = super::numbered_attempt(crate::config::state_root(), id, 1);
    attempt.create();
    attempt.write_blob(definition_name, definition);
    if let Some(bytes) = log {
        attempt.write_blob(log_name, bytes);
    }
    super::write_fixture_checkpoint_map(&attempt, checkpoint);
}

/// Overwrite the saved Watch tree's definition snapshot.
pub(crate) fn corrupt_saved_watch_tree(definition_name: &str, bytes: &[u8]) {
    super::numbered_attempt(crate::config::state_root(), "gr-tree", 1)
        .write_blob(definition_name, bytes);
}
