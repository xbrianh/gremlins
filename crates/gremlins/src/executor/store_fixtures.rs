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
) -> gremlins_state::RawAttempt {
    gremlins_state::RawAttempt::new(root, &numbered_key(id, n))
}

#[cfg(feature = "store-test-support")]
pub(crate) fn write_first_entry_record(
    id: &str,
    record: &serde_json::Map<String, serde_json::Value>,
) {
    let attempt = numbered_attempt(crate::config::state_root(), id, 1);
    attempt.ensure();
    write_fixture_checkpoint_map(&attempt, record);
}

#[cfg(feature = "store-test-support")]
pub(crate) fn write_first_entry_finished(id: &str) {
    finish_fixture(&numbered_attempt(crate::config::state_root(), id, 1));
}

#[cfg(feature = "store-test-support")]
fn finish_fixture(attempt: &gremlins_state::RawAttempt) {
    let mut checkpoint: serde_json::Map<String, serde_json::Value> =
        serde_json::from_slice(&attempt.read_checkpoint()).expect("decode fixture checkpoint");
    checkpoint.insert("finished".into(), serde_json::Value::Bool(true));
    write_fixture_checkpoint_map(attempt, &checkpoint);
}

fn write_fixture_checkpoint(attempt: &gremlins_state::RawAttempt, checkpoint: &[u8]) {
    let summary = serde_json::from_slice::<serde_json::Map<String, serde_json::Value>>(checkpoint)
        .map(|tree| super::gremlin::checkpoint_summary(&tree))
        .unwrap_or_default();
    attempt.write_checkpoint(checkpoint, &summary);
}

fn write_fixture_checkpoint_map(
    attempt: &gremlins_state::RawAttempt,
    checkpoint: &serde_json::Map<String, serde_json::Value>,
) {
    attempt.write_checkpoint_map(checkpoint, &super::gremlin::checkpoint_summary(checkpoint));
}
