//! Test-only access to a run's persisted attempts by their opaque keys.

use super::backend::FamilyLocation;
use super::contracts::StateStore;

/// Keys of every persisted attempt of run `id`, in selection order.
pub(in crate::executor) fn attempt_keys(id: &str) -> Vec<String> {
    let mut keys: Vec<_> = super::backend::family_observations(id)
        .expect("enumerate persisted attempts")
        .map(|(key, _, _)| key)
        .collect();
    keys.sort();
    keys
}

/// Open attempt `key` of run `id`, whether or not it is selected.
pub(in crate::executor) fn open_attempt(id: &str, key: &str) -> Box<dyn StateStore + Send + Sync> {
    location(id, key)
        .into_store()
        .expect("open persisted attempt")
}

/// Persist attempt `number` of run `id` holding exactly `checkpoint`, and
/// return its key.
pub(in crate::executor) fn seed_attempt(id: &str, number: u32, checkpoint: &[u8]) -> String {
    super::validate_namespace_key(id).expect("valid run ID");
    let directory = super::durable::attempt_dir_path(id, number);
    std::fs::create_dir(&directory).expect("create seeded attempt");
    std::fs::write(directory.join("state.json"), checkpoint).expect("write seeded checkpoint");
    directory
        .file_name()
        .and_then(|name| name.to_str())
        .expect("attempt key is UTF-8")
        .to_owned()
}

/// Persist run `child` as a copy of run `id`'s attempt `key`, holding
/// `checkpoint` in place of the copied one.
pub(in crate::executor) fn copy_attempt(
    id: &str,
    key: &str,
    child: &str,
    checkpoint: &serde_json::Map<String, serde_json::Value>,
) {
    super::validate_namespace_key(child).expect("valid child run ID");
    let destination = super::durable::attempt_dir_path(child, 1);
    super::durable::copy_dir_sync(&location(id, key).into_path(), &destination)
        .expect("copy attempt");
    super::durable::write_state(&destination, checkpoint).expect("install copied checkpoint");
}

/// Test-only damage or loss of attempt `key`'s checkpoint: `None` deletes it,
/// so the attempt is no longer listed.
pub(in crate::executor) fn overwrite_checkpoint(id: &str, key: &str, bytes: Option<&[u8]>) {
    let path = location(id, key).into_path().join("state.json");
    match bytes {
        Some(bytes) => std::fs::write(path, bytes),
        None => std::fs::remove_file(path),
    }
    .expect("overwrite attempt checkpoint");
}

pub(super) fn location(id: &str, key: &str) -> FamilyLocation {
    super::backend::family_observations(id)
        .expect("enumerate persisted attempts")
        .find(|(candidate, _, _)| candidate == key)
        .expect("attempt is persisted")
        .2
}
