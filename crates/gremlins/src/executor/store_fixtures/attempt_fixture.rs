//! Persisted attempt scenarios over raw physical fixture operations.
use crate::executor::state::RawAttempt;
use serde_json::{Map, Value};

fn attempt(key: &str) -> RawAttempt {
    RawAttempt::new(crate::config::state_root(), key)
}

pub(in crate::executor) fn seed_attempt(id: &str, number: u32, checkpoint: &[u8]) -> String {
    let key = super::numbered_key(id, number);
    let raw = attempt(&key);
    raw.create();
    raw.write_checkpoint(checkpoint);
    key
}

pub(in crate::executor) fn copy_attempt(key: &str, child: &str, checkpoint: &Map<String, Value>) {
    let destination = super::numbered_attempt(crate::config::state_root(), child, 1);
    attempt(key).copy_to(&destination);
    destination.write_checkpoint_map(checkpoint);
}

pub(in crate::executor) fn overwrite_checkpoint(key: &str, bytes: Option<&[u8]>) {
    let raw = attempt(key);
    match bytes {
        Some(bytes) => raw.write_checkpoint(bytes),
        None => raw.delete_checkpoint(),
    }
}

pub(in crate::executor) struct EmptyAttemptEvidence(RawAttempt);

impl EmptyAttemptEvidence {
    pub(in crate::executor) fn assert_empty(&self) {
        self.0.assert_empty();
    }
}

pub(in crate::executor) fn seed_empty_attempt(id: &str, number: u32) -> EmptyAttemptEvidence {
    let raw = super::numbered_attempt(crate::config::state_root(), id, number);
    raw.ensure();
    EmptyAttemptEvidence(raw)
}

pub(in crate::executor) fn seed_checkpoint_attempt(
    id: &str,
    number: u32,
    bytes: &[u8],
) -> EmptyAttemptEvidence {
    let evidence = seed_empty_attempt(id, number);
    evidence.0.write_checkpoint(bytes);
    evidence
}

pub(in crate::executor) fn seed_listing_extra_attempt(raw: &Map<String, Value>) {
    let attempt = super::numbered_attempt(crate::config::state_root(), "gr-list", 3);
    attempt.ensure();
    attempt.write_checkpoint_map(raw);
}
