#[cfg(test)]
pub(in crate::executor) mod terminal;

#[cfg(feature = "store-test-support")]
pub(crate) mod cli_fixture;
#[cfg(feature = "store-test-support")]
pub(crate) mod prefetch_fixture;
#[cfg(feature = "store-test-support")]
pub(crate) mod replay_fixture;
#[cfg(feature = "store-test-support")]
pub(crate) mod watch_fixture;

#[cfg(feature = "store-test-support")]
fn numbered_attempt(
    root: impl AsRef<std::path::Path>,
    id: &str,
    n: u32,
) -> crate::executor::state::RawAttempt {
    crate::executor::state::RawAttempt::new(root, &format!("{id}-{n:04}"))
}

#[cfg(feature = "store-test-support")]
pub(crate) fn write_first_entry_record(
    id: &str,
    record: &serde_json::Map<String, serde_json::Value>,
) {
    let attempt = numbered_attempt(crate::config::state_root(), id, 1);
    attempt.ensure();
    attempt.write_checkpoint_map(record);
}

#[cfg(feature = "store-test-support")]
pub(crate) fn write_first_entry_finished_marker(id: &str, name: &str) {
    numbered_attempt(crate::config::state_root(), id, 1).write_blob(name, b"");
}
