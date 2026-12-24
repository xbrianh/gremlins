//! Owned disk setup and direct evidence for Gremlin's recovery contracts.
use super::{journal_exists, Journal, JOURNAL, PUBLICATION_BOUNDARY};
use crate::executor::state::contracts::{MarkerSlot, StateError, StateStore};
use crate::executor::state::durable::atomic_write_bytes;
use crate::executor::state::FileSystemStateStore;
use std::fs;
use std::marker::PhantomData;
use std::path::Path;
use std::rc::Rc;
use tempfile::TempDir;

pub(in crate::executor::ownership) struct RecoveryFixture {
    creator: FileSystemStateStore,
    directory: TempDir,
}

impl RecoveryFixture {
    pub(in crate::executor::ownership) fn new(initial: &[u8]) -> Self {
        let directory = tempfile::tempdir().unwrap();
        fs::write(directory.path().join("state.json"), initial).unwrap();
        let creator = FileSystemStateStore::from_path(directory.path().to_path_buf());
        Self { creator, directory }
    }

    pub(in crate::executor::ownership) fn store(&self) -> &dyn StateStore {
        &self.creator
    }

    pub(in crate::executor::ownership) fn restart(self) -> Self {
        let Self { creator, directory } = self;
        drop(creator);
        let creator = FileSystemStateStore::from_path(directory.path().to_path_buf());
        Self { creator, directory }
    }

    pub(in crate::executor::ownership) fn direct_checkpoint(&self) -> Vec<u8> {
        fs::read(self.directory.path().join("state.json")).unwrap()
    }

    pub(in crate::executor::ownership) fn checkpoint_text(&self) -> String {
        fs::read_to_string(self.directory.path().join("state.json")).unwrap()
    }

    pub(in crate::executor::ownership) fn direct_alias(&self) -> Vec<u8> {
        fs::read(self.directory.path().join("definition.json")).unwrap()
    }

    pub(in crate::executor::ownership) fn optional_alias(&self) -> Option<Vec<u8>> {
        fs::read(self.directory.path().join("definition.json")).ok()
    }

    pub(in crate::executor::ownership) fn direct_marker(&self) -> Vec<u8> {
        fs::read(self.directory.path().join(MarkerSlot::SLOT_0.blob_name())).unwrap()
    }

    pub(in crate::executor::ownership) fn direct_journal(&self) -> Vec<u8> {
        fs::read(self.directory.path().join(JOURNAL)).unwrap()
    }

    pub(in crate::executor::ownership) fn journal_exists(&self) -> bool {
        journal_exists(self.directory.path())
    }

    pub(in crate::executor::ownership) fn journal_committed(&self) -> bool {
        serde_json::from_slice::<Journal>(&self.direct_journal())
            .unwrap()
            .committed
    }

    pub(in crate::executor::ownership) fn journal_committed_value(&self) -> serde_json::Value {
        serde_json::from_slice::<serde_json::Value>(&self.direct_journal()).unwrap()["committed"]
            .clone()
    }

    pub(in crate::executor::ownership) fn write_marker(&self, bytes: &[u8]) {
        fs::write(
            self.directory.path().join(MarkerSlot::SLOT_0.blob_name()),
            bytes,
        )
        .unwrap();
    }

    pub(in crate::executor::ownership) fn write_alias(&self, bytes: &[u8]) {
        fs::write(self.directory.path().join("definition.json"), bytes).unwrap();
    }

    pub(in crate::executor::ownership) fn install_uncommitted_journal(&self, target: &str) {
        let bytes = serde_json::to_vec(&serde_json::json!({
            "committed_state": target,
            "committed": false,
            "invalidate_finished": false
        }))
        .unwrap();
        fs::write(self.directory.path().join(JOURNAL), bytes).unwrap();
    }

    pub(in crate::executor::ownership) fn obstruct_alias_with_directory(&self) {
        let alias = self.directory.path().join("definition.json");
        fs::remove_file(&alias).unwrap();
        fs::create_dir(&alias).unwrap();
    }

    pub(in crate::executor::ownership) fn revision_entries(&self) -> usize {
        fs::read_dir(self.directory.path().join("definition-revisions"))
            .unwrap()
            .count()
    }

    pub(in crate::executor::ownership) fn create_marker_directory(&self) {
        fs::create_dir(self.directory.path().join(MarkerSlot::SLOT_0.blob_name())).unwrap();
    }

    pub(in crate::executor::ownership) fn remove_marker_directory(&self) {
        fs::remove_dir(self.directory.path().join(MarkerSlot::SLOT_0.blob_name())).unwrap();
    }

    pub(in crate::executor::ownership) fn save_checkpoint(&self) {
        fs::rename(
            self.directory.path().join("state.json"),
            self.directory.path().join("saved-state.json"),
        )
        .unwrap();
    }

    pub(in crate::executor::ownership) fn restore_checkpoint(&self) {
        fs::rename(
            self.directory.path().join("saved-state.json"),
            self.directory.path().join("state.json"),
        )
        .unwrap();
    }

    pub(in crate::executor::ownership) fn saved_checkpoint(&self) -> Vec<u8> {
        fs::read(self.directory.path().join("saved-state.json")).unwrap()
    }

    pub(in crate::executor::ownership) fn checkpoint_exists(&self) -> bool {
        self.directory.path().join("state.json").exists()
    }

    pub(in crate::executor::ownership) fn create_checkpoint_directory(&self) {
        fs::create_dir(self.directory.path().join("state.json")).unwrap();
    }

    pub(in crate::executor::ownership) fn checkpoint_is_directory(&self) -> bool {
        self.directory.path().join("state.json").is_dir()
    }

    pub(in crate::executor::ownership) fn checkpoint_entries(&self) -> usize {
        fs::read_dir(self.directory.path().join("state.json"))
            .unwrap()
            .count()
    }

    pub(in crate::executor::ownership) fn remove_checkpoint_directory(&self) {
        fs::remove_dir(self.directory.path().join("state.json")).unwrap();
    }

    pub(in crate::executor::ownership) fn write_bad_checkpoint(&self, bytes: &[u8]) {
        fs::write(self.directory.path().join("state.json"), bytes).unwrap();
    }

    pub(in crate::executor::ownership) fn remove_bad_checkpoint(&self) {
        fs::remove_file(self.directory.path().join("state.json")).unwrap();
    }

    pub(in crate::executor::ownership) fn atomic_checkpoint(
        &self,
        bytes: &[u8],
    ) -> Result<(), StateError> {
        atomic_write_bytes(&self.directory.path().join("state.json"), bytes)
    }

    pub(in crate::executor::ownership) fn observe(&self, observer: Observer) -> impl Drop + '_ {
        let observed_directory = self.directory.path().to_path_buf();
        PUBLICATION_BOUNDARY.with(|hook| {
            let mut hook = hook.borrow_mut();
            assert!(hook.is_none());
            *hook = Some(Rc::new(move |directory: &Path, boundary: &str| {
                assert_eq!(directory, observed_directory);
                let boundary = match boundary {
                    "before-commit" => Boundary::BeforeCommit,
                    "after-commit" => Boundary::AfterCommit,
                    _ => unreachable!("unknown publication boundary"),
                };
                let reader = FileSystemStateStore::from_path(directory.to_path_buf());
                observer(boundary, &reader, AliasProbe { directory });
            }));
        });
        ResetObservation(PhantomData::<(&Self, Rc<()>)>)
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(in crate::executor::ownership) enum Boundary {
    BeforeCommit,
    AfterCommit,
}

pub(in crate::executor::ownership) struct AliasProbe<'a> {
    directory: &'a Path,
}

impl AliasProbe<'_> {
    pub(in crate::executor::ownership) fn direct_alias(&self) -> Vec<u8> {
        fs::read(self.directory.join("definition.json")).unwrap()
    }
}

type Observer = fn(Boundary, &dyn StateStore, AliasProbe<'_>);

struct ResetObservation<'a>(PhantomData<(&'a RecoveryFixture, Rc<()>)>);

impl Drop for ResetObservation<'_> {
    fn drop(&mut self) {
        PUBLICATION_BOUNDARY.with(|hook| *hook.borrow_mut() = None);
    }
}
