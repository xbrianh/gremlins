//! Test-only access to persisted attempts by their opaque keys.

use super::contracts::StateStore;
pub(super) use super::namespace::location;
use super::Namespace;

/// Open exactly attempt `key`, whether or not it is selected.
pub(in crate::executor) async fn open_attempt(key: &str) -> Box<dyn StateStore + Send + Sync> {
    Namespace::new(crate::config::state_root())
        .open(key)
        .await
        .expect("open persisted attempt")
}

/// Persist attempt `number` of run `id` holding exactly `checkpoint`.
pub(in crate::executor) fn seed_attempt(id: &str, number: u32, checkpoint: &[u8]) -> String {
    super::validate_namespace_key(id).expect("valid seed ID");
    let directory = super::durable::attempt_dir_path(id, number);
    std::fs::create_dir(&directory).expect("create seeded attempt");
    std::fs::write(directory.join("state.json"), checkpoint).expect("write seeded checkpoint");
    directory
        .file_name()
        .and_then(|name| name.to_str())
        .expect("attempt key is UTF-8")
        .to_owned()
}

/// Copy attempt `key` to run `child`, replacing its checkpoint.
pub(in crate::executor) fn copy_attempt(
    key: &str,
    child: &str,
    checkpoint: &serde_json::Map<String, serde_json::Value>,
) {
    super::validate_namespace_key(child).expect("valid child ID");
    let destination = super::durable::attempt_dir_path(child, 1);
    super::durable::copy_dir_sync(&location(key), &destination).expect("copy attempt");
    super::durable::write_state(&destination, checkpoint).expect("install copied checkpoint");
}

/// Test-only damage or loss of attempt `key`'s checkpoint: `None` deletes it,
/// so the attempt is no longer listed.
pub(in crate::executor) fn overwrite_checkpoint(key: &str, bytes: Option<&[u8]>) {
    let path = location(key).join("state.json");
    match bytes {
        Some(bytes) => std::fs::write(path, bytes),
        None => std::fs::remove_file(path),
    }
    .expect("overwrite attempt checkpoint");
}
