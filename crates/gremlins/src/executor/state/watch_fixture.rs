//! Physical Watch fixture installation and checked byte replacement.
use super::{attempt_dir_path, write_state};
use serde_json::{Map, Value};
use std::{
    fs,
    io::Write,
    path::{Path, PathBuf},
};

use super::{
    blob_names::replacement_blob_name,
    contracts::{ReservedBlob, RUN_LOG_BLOB},
    replay_fixture::require_sandbox,
    validate_namespace_key,
};

fn first_entry(id: &str) -> PathBuf {
    require_sandbox();
    validate_namespace_key(id).expect("valid Watch fixture ID");
    attempt_dir_path(id, 1)
}

fn worker_entry(id: &str, status_directory: &Path) -> PathBuf {
    let target = first_entry(id);
    assert_eq!(target, status_directory, "Watch fixture worker target");
    target
}

pub(crate) fn append_worker_log(id: &str, status_directory: &Path, bytes: &[u8]) {
    let target = worker_entry(id, status_directory);
    fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(target.join(RUN_LOG_BLOB))
        .expect("open Watch worker log")
        .write_all(bytes)
        .expect("append Watch worker log");
}

pub(crate) fn overwrite_worker_history(id: &str, status_directory: &Path, bytes: &[u8]) {
    let target = worker_entry(id, status_directory);
    fs::write(target.join(RUN_LOG_BLOB), bytes).expect("replace Watch worker history");
}

pub(crate) fn corrupt_worker_companion(id: &str, status_directory: &Path, bytes: &[u8]) {
    let target = worker_entry(id, status_directory);
    let companion = replacement_blob_name(ReservedBlob::SLOT_0).expect("accounting companion slot");
    fs::write(target.join(companion), bytes).expect("corrupt Watch accounting companion");
}

pub(crate) struct CheckpointReplacement {
    checkpoint: PathBuf,
}

impl CheckpointReplacement {
    pub(crate) fn write(self, bytes: &[u8]) {
        fs::write(self.checkpoint, bytes).expect("replace Watch fixture checkpoint");
    }
}

fn read_checkpoint(target: PathBuf) -> (Vec<u8>, CheckpointReplacement) {
    let checkpoint = target.join("state.json");
    let bytes = fs::read(&checkpoint).expect("read existing Watch fixture checkpoint");
    (bytes, CheckpointReplacement { checkpoint })
}

pub(crate) fn read_worker_checkpoint(
    id: &str,
    status_directory: &Path,
) -> (Vec<u8>, CheckpointReplacement) {
    read_checkpoint(worker_entry(id, status_directory))
}

pub(crate) fn read_listing_checkpoint(id: &str) -> (Vec<u8>, CheckpointReplacement) {
    assert!(matches!(
        id,
        "gr-old" | "gr-new" | "gr-zero" | "gr-missing-reads" | "gr-nested"
    ));
    read_checkpoint(first_entry(id))
}

pub(crate) fn seed_active_invocation(id: &str, checkpoint: &[u8]) {
    let target = first_entry(id);
    fs::create_dir_all(&target).expect("create Watch invocation attempt");
    fs::write(target.join("state.json"), checkpoint).expect("seed Watch invocation snapshot");
}

/// Exclusively create a fixed attempt, writing its locked checkpoint last.
pub(crate) fn install_fresh(
    id: &str,
    definition: &[u8],
    log: Option<&[u8]>,
    checkpoint: &Map<String, Value>,
) {
    assert!(matches!(
        (id, log.is_some()),
        ("watch-abcd", true) | ("gr-tree", false)
    ));
    let dir = attempt_dir_path(id, 1);
    fs::create_dir_all(dir.parent().expect("attempt parent")).expect("create fixture root");
    fs::create_dir(&dir).expect("create fresh Watch attempt");
    fs::write(dir.join("definition.json"), definition).expect("write Watch definition");
    if let Some(bytes) = log {
        fs::write(dir.join(RUN_LOG_BLOB), bytes).expect("write Watch log");
    }
    write_state(&dir, checkpoint).expect("write complete Watch checkpoint last");
}

/// Overwrite the saved Watch tree's definition snapshot.
pub(crate) fn corrupt_saved_watch_tree(bytes: &[u8]) {
    let dir = attempt_dir_path("gr-tree", 1);
    fs::write(dir.join("definition.json"), bytes).expect("corrupt saved tree definition");
}
