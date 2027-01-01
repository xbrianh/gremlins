//! Fixed Chat prefetch placement; record contents are owned by the public bridge.
use gremlins_state::RawAttempt;

fn entry(id: &str, n: u32) -> RawAttempt {
    super::numbered_attempt(crate::config::state_root(), id, n)
}

pub(crate) fn seed_chat_prefetch_deduplicates_and_caps(checkpoint: &[u8], hyphenated: &[u8]) {
    let attempt = entry("local-abc1", 1);
    attempt.create();
    super::write_fixture_checkpoint(&attempt, checkpoint);
    let attempt = entry("drag-optimizer-ab12", 1);
    attempt.ensure();
    super::write_fixture_checkpoint(&attempt, hyphenated);
}

pub(crate) fn seed_chat_prefetch_degraded_by_bad_entry(
    checkpoint: &[u8],
    diagnostic_name: &str,
    diagnostic: &[u8],
    lower: &[u8],
    mismatched: &[u8],
) {
    let attempt = entry("local-c789", 1);
    attempt.create();
    attempt.write_blob(diagnostic_name, diagnostic);
    super::write_fixture_checkpoint(&attempt, checkpoint);

    let lower_attempt = entry("local-c789", 0);
    lower_attempt.create();
    super::write_fixture_checkpoint(&lower_attempt, lower);

    entry("local-c789", 2).create();

    let mismatched_attempt = entry("local-c789", 3);
    mismatched_attempt.create();
    super::write_fixture_checkpoint(&mismatched_attempt, mismatched);
}
