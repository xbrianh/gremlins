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

#[cfg(test)]
mod attempt_fixture;
#[cfg(test)]
pub(in crate::executor) use attempt_fixture::{
    copy_attempt, overwrite_checkpoint, seed_attempt, seed_checkpoint_attempt, seed_empty_attempt,
    seed_listing_extra_attempt,
};
#[cfg(test)]
mod query_fixture;
#[cfg(test)]
pub(in crate::executor) use query_fixture::{
    invalid_state_fixture, status_query_fixture, InvalidStateCase, QueryDiskEvidence,
};

fn numbered_key(id: &str, n: u32) -> String {
    format!("{id}-{n:04}")
}

fn numbered_attempt(
    root: impl AsRef<std::path::Path>,
    id: &str,
    n: u32,
) -> crate::executor::state::RawAttempt {
    crate::executor::state::RawAttempt::new(root, &numbered_key(id, n))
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
