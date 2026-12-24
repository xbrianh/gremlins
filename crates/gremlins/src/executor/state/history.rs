//! Physical allocation of opaque reserved stream slots.
use super::contracts::{ReservedStream, StateError};

const JOURNAL: &str = "progress-history.jsonl";

pub(super) const JOURNAL_SLOT: ReservedStream = ReservedStream::SLOT_0;

pub(super) fn journal_name(slot: ReservedStream) -> Result<&'static str, StateError> {
    if slot == JOURNAL_SLOT {
        Ok(JOURNAL)
    } else {
        Err(StateError::Other("unknown reserved stream".into()))
    }
}
