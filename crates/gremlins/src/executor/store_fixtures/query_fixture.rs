//! Physical evidence for status and session query scenarios.
use crate::executor::{
    gremlin::persistent_fixture, state::contracts::StateStore, state::RawAttempt,
};
use serde_json::{Map, Value};

pub(in crate::executor) struct QueryDiskEvidence {
    attempt: RawAttempt,
    second: RawAttempt,
}

pub(in crate::executor) async fn status_query_fixture(
    id: &str,
    initial: &Map<String, Value>,
) -> (Box<dyn StateStore>, QueryDiskEvidence) {
    let store = persistent_fixture(id, initial).await;
    let root = crate::config::state_root();
    let evidence = QueryDiskEvidence {
        attempt: super::numbered_attempt(&root, id, 1),
        second: super::numbered_attempt(&root, id, 2),
    };
    (store, evidence)
}

impl QueryDiskEvidence {
    pub(in crate::executor) fn write_finished(&self, name: &str) {
        self.attempt.write_blob(name, b"");
    }

    pub(in crate::executor) fn checkpoint_bytes(&self) -> Vec<u8> {
        self.attempt.read_checkpoint()
    }

    pub(in crate::executor) fn second_sibling(&self, checkpoint: &[u8]) -> Self {
        self.second.ensure();
        self.second.write_checkpoint(checkpoint);
        Self {
            attempt: self.second.clone(),
            second: self.second.clone(),
        }
    }

    pub(in crate::executor) fn write_closed(&self, name: &str) {
        self.attempt.write_blob(name, b"");
    }
}

pub(in crate::executor) enum InvalidStateCase {
    BrokenJson,
    Array,
    EmptyObject,
}

pub(in crate::executor) fn invalid_state_fixture(case: InvalidStateCase) -> impl Drop {
    let attempt = super::numbered_attempt(crate::config::state_root(), "gr-invalid-state", 1);
    attempt.ensure();
    let bytes: &[u8] = match case {
        InvalidStateCase::BrokenJson => b"{broken",
        InvalidStateCase::Array => b"[]",
        InvalidStateCase::EmptyObject => b"{}",
    };
    attempt.write_checkpoint(bytes);
    struct Cleanup(RawAttempt);
    impl Drop for Cleanup {
        fn drop(&mut self) {
            self.0.remove();
        }
    }
    Cleanup(attempt)
}
