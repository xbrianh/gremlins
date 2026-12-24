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

pub(super) fn location(id: &str, key: &str) -> FamilyLocation {
    super::backend::family_observations(id)
        .expect("enumerate persisted attempts")
        .find(|(candidate, _, _)| candidate == key)
        .expect("attempt is persisted")
        .2
}
