//! Creator-owned physical evidence for the status and session query suites.
use super::persistent_fixture;
use serde_json::{Map, Value};

#[cfg(test)]
use super::contracts::StateStore;
#[cfg(test)]
use std::path::PathBuf;

#[cfg(feature = "store-test-support")]
pub(crate) fn persist_compact_usage_listing(initial: &Map<String, Value>) {
    persistent_fixture("gr-ls-usage", initial);
}

#[cfg(test)]
pub(in crate::executor) struct QueryDiskEvidence {
    directory: PathBuf,
    second_leaf: String,
}

#[cfg(test)]
pub(in crate::executor) fn status_query_fixture(
    id: &str,
    initial: &Map<String, Value>,
) -> (Box<dyn StateStore>, QueryDiskEvidence) {
    let store = persistent_fixture(id, initial);
    let evidence = QueryDiskEvidence {
        directory: super::durable::attempt_dir_path(id, 1),
        second_leaf: super::durable::attempt_dir_name(id, 2),
    };
    (store, evidence)
}

#[cfg(test)]
impl QueryDiskEvidence {
    pub(in crate::executor) fn write_finished(&self, name: &str) {
        super::marker_fixture::write_finished_bytes(&self.directory, name, b"").unwrap();
    }

    #[cfg(unix)]
    pub(in crate::executor) fn obstruct_finished_lookup(&self, name: &str) {
        super::marker_fixture::self_referential_finished_symlink(&self.directory, name);
    }

    pub(in crate::executor) fn checkpoint_bytes(&self) -> Vec<u8> {
        std::fs::read(self.directory.join("state.json")).unwrap()
    }

    pub(in crate::executor) fn second_sibling(&self, checkpoint: &[u8]) -> Self {
        let directory = self.directory.with_file_name(&self.second_leaf);
        std::fs::create_dir_all(&directory).unwrap();
        std::fs::write(directory.join("state.json"), checkpoint).unwrap();
        Self {
            directory,
            second_leaf: self.second_leaf.clone(),
        }
    }

    pub(in crate::executor) fn write_closed(&self, name: &str) {
        super::marker_fixture::write_closed(&self.directory, name).unwrap();
    }
}
