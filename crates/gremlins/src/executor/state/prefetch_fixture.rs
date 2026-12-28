//! Fixed Chat prefetch placement; record contents are owned by the public bridge.
use super::{attempt_dir_path, DiagnosticSlot};
use std::fs;

pub(crate) fn seed_chat_prefetch_deduplicates_and_caps(
    checkpoint: &[u8],
    hyphenated: &[u8],
    diagnostic: &[u8],
) {
    let dir = attempt_dir_path("local-abc1", 1);
    fs::create_dir_all(dir.parent().expect("attempt parent")).expect("create fixture root");
    fs::create_dir(&dir).expect("create fresh completed Chat prefetch attempt");
    fs::write(dir.join(DiagnosticSlot::new("1").blob_name()), diagnostic)
        .expect("write ignored Chat prefetch diagnostic");
    fs::write(dir.join("state.json"), checkpoint)
        .expect("write completed Chat prefetch checkpoint");
    let dir = attempt_dir_path("drag-optimizer-ab12", 1);
    fs::create_dir_all(&dir).expect("create hyphenated Chat prefetch attempt");
    fs::write(dir.join("state.json"), hyphenated)
        .expect("write hyphenated Chat prefetch checkpoint");
}

pub(crate) fn seed_chat_prefetch_degraded_by_bad_entry(
    checkpoint: &[u8],
    diagnostic: &[u8],
    lower: &[u8],
    mismatched: &[u8],
) {
    let dir = attempt_dir_path("local-c789", 1);
    fs::create_dir_all(dir.parent().expect("attempt parent")).expect("create fixture root");
    fs::create_dir(&dir).expect("create fresh bailed Chat prefetch attempt");
    fs::write(
        dir.join(DiagnosticSlot::new("0001").blob_name()),
        diagnostic,
    )
    .expect("write Chat prefetch diagnostic");
    fs::write(dir.join("state.json"), checkpoint).expect("write bailed Chat prefetch checkpoint");

    let lower_dir = attempt_dir_path("local-c789", 0);
    fs::create_dir(&lower_dir).expect("create lower Chat prefetch attempt");
    fs::write(lower_dir.join("state.json"), lower).expect("write lower Chat prefetch checkpoint");

    fs::create_dir(attempt_dir_path("local-c789", 2))
        .expect("create genuinely empty Chat prefetch attempt");

    let mismatched_dir = attempt_dir_path("local-c789", 3);
    fs::create_dir(&mismatched_dir).expect("create mismatched Chat prefetch attempt");
    fs::write(mismatched_dir.join("state.json"), mismatched)
        .expect("write mismatched Chat prefetch checkpoint");
}
