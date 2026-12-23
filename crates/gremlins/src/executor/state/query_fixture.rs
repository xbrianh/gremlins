//! Creator-owned physical evidence for the status and session query suites.
use super::filesystem::FileSystemStateStore;
use serde_json::{Map, Value};

#[cfg(test)]
use super::contracts::StateStore;
#[cfg(test)]
use std::path::{Path, PathBuf};

#[cfg(feature = "store-test-support")]
pub(crate) fn persist_compact_usage_listing(initial: &Map<String, Value>) {
    FileSystemStateStore::create("gr-ls-usage", initial, false).unwrap();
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
    let store = FileSystemStateStore::create(id, initial, false).unwrap();
    let evidence = QueryDiskEvidence {
        directory: store.root_dir().to_owned(),
        second_leaf: format!("{id}-0002"),
    };
    (Box::new(store), evidence)
}

#[cfg(test)]
pub(in crate::executor) fn session_query_fixture(
    initial: &Map<String, Value>,
) -> (Box<dyn StateStore>, QueryDiskEvidence) {
    let store = FileSystemStateStore::create("gr-session-definition", initial, false).unwrap();
    let evidence = QueryDiskEvidence {
        directory: store.root_dir().to_owned(),
        second_leaf: "gr-session-definition-0002".into(),
    };
    (Box::new(store), evidence)
}

#[cfg(test)]
impl QueryDiskEvidence {
    pub(in crate::executor) fn write_finished(&self) {
        super::marker_fixture::write_finished_bytes(&self.directory, b"").unwrap();
    }

    #[cfg(unix)]
    pub(in crate::executor) fn obstruct_finished_lookup(&self) {
        super::marker_fixture::self_referential_finished_symlink(&self.directory);
    }

    pub(in crate::executor) fn assert_artifact_display(&self, actual: &Path) {
        assert_eq!(actual, self.directory.join("artifacts"));
    }

    pub(in crate::executor) fn assert_artifact_json(&self, actual: &Value) {
        assert_eq!(
            actual,
            self.directory.join("artifacts").to_string_lossy().as_ref()
        );
    }

    pub(in crate::executor) fn assert_log_display(&self, actual: &Path) {
        super::accounting_fixture::assert_log_display(&self.directory, actual);
    }

    pub(in crate::executor) fn checkpoint_bytes(&self) -> Vec<u8> {
        std::fs::read(self.directory.join("state.json")).unwrap()
    }

    pub(in crate::executor) fn overwrite_definition_alias(&self, bytes: &[u8]) {
        std::fs::write(self.directory.join("definition.json"), bytes).unwrap();
    }

    pub(in crate::executor) fn remove_definition_alias(&self) {
        std::fs::remove_file(self.directory.join("definition.json")).unwrap();
    }

    pub(in crate::executor) fn write_diagnostic(&self, suffix: &str, bytes: &[u8]) {
        super::marker_fixture::write_diagnostic_bytes(&self.directory, suffix, bytes).unwrap();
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

    pub(in crate::executor) fn write_closed(&self) {
        super::marker_fixture::write_closed(&self.directory).unwrap();
    }

    pub(in crate::executor) fn assert_state_display(&self, actual: &Path) {
        assert_eq!(actual, self.directory);
    }

    pub(in crate::executor) fn assert_other_state_display(&self, actual: &Path) {
        assert_ne!(actual, self.directory);
    }
}

#[cfg(test)]
pub(in crate::executor) fn replace_session_definition_alias(store: &dyn StateStore, bytes: &[u8]) {
    store.delete_blob("definition.json").unwrap();
    assert!(store
        .publish_blob_if_absent("definition.json", bytes)
        .unwrap());
}

#[cfg(test)]
pub(in crate::executor) fn replace_session_malformed_archive(store: &dyn StateStore, bytes: &[u8]) {
    let name = super::blob_names::definition_archive_name("malformed").unwrap();
    store.delete_blob(&name).unwrap();
    assert!(store.publish_blob_if_absent(&name, bytes).unwrap());
}
