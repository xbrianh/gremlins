use super::contracts::StateStore;
use super::filesystem::{open_candidates, FileSystemStateStore};
use crate::config;
use crate::test_support::Sandbox;
use serde_json::{Map, Value};
use std::os::unix::fs::symlink;
#[cfg(target_os = "macos")]
use std::path::Path;
use std::path::PathBuf;

pub(in crate::executor::ownership) struct SelectedRootFixture {
    sandbox: Sandbox,
    configured: PathBuf,
    subdir: PathBuf,
}

impl SelectedRootFixture {
    pub(in crate::executor::ownership) fn new(initial: &Map<String, Value>) -> Self {
        let sandbox = Sandbox::new();
        FileSystemStateStore::create("worker1234", initial, false).unwrap();
        let configured = config::state_root();
        let subdir = sandbox.join("subdir");
        std::fs::create_dir(&subdir).unwrap();
        let fixture = Self {
            sandbox,
            configured,
            subdir,
        };
        fixture.configure_relative_root();
        fixture
    }

    fn configure_relative_root(&self) {
        let cwd = std::env::current_dir().unwrap();
        let mut relative = PathBuf::new();
        for _ in cwd
            .components()
            .filter(|part| matches!(part, std::path::Component::Normal(_)))
        {
            relative.push("..");
        }
        #[cfg(target_os = "macos")]
        let relative_target =
            Path::new("/private/var").join(self.subdir.strip_prefix("/var").unwrap());
        #[cfg(not(target_os = "macos"))]
        let relative_target = self.subdir.clone();
        relative.push(relative_target.strip_prefix("/").unwrap());
        relative.push("..");
        // The sandbox retains the environment lock and restores the original value.
        unsafe { std::env::set_var("GREMLINS_SANDBOX_ROOT", relative) };
    }

    pub(in crate::executor::ownership) fn substitute_component(&self) {
        std::fs::remove_dir(&self.subdir).unwrap();
        symlink(self.sandbox.path(), &self.subdir).unwrap();
        assert!(open_candidates("worker1234").all(|entry| entry.is_err()));
    }

    pub(in crate::executor::ownership) fn assert_original_checkpoint_survives(&self) {
        assert!(self.configured.join("worker1234-0001/state.json").exists());
    }

    pub(in crate::executor::ownership) fn restore_component(&self) {
        std::fs::remove_file(&self.subdir).unwrap();
        std::fs::create_dir(&self.subdir).unwrap();
    }

    pub(in crate::executor::ownership) fn assert_original_removed(&self) {
        assert!(!self.configured.join("worker1234-0001").exists());
    }

    pub(in crate::executor::ownership) fn recreate_and_substitute_root(
        self,
        initial: &Map<String, Value>,
        decoy_checkpoint: &[u8],
    ) -> SubstitutedRootFixture {
        let creator = FileSystemStateStore::create("worker1234", initial, false).unwrap();
        let other = self.sandbox.join("other-state");
        std::fs::create_dir(&other).unwrap();
        let outside = other.join("worker1234-0001");
        std::fs::create_dir(&outside).unwrap();
        std::fs::write(outside.join("state.json"), decoy_checkpoint).unwrap();
        let retained = self.sandbox.join("retained-state");
        std::fs::rename(&self.configured, &retained).unwrap();
        symlink(&other, &self.configured).unwrap();
        SubstitutedRootFixture {
            fixture: self,
            creator,
            other,
            outside,
            retained,
        }
    }
}

pub(in crate::executor::ownership) struct SubstitutedRootFixture {
    creator: FileSystemStateStore,
    fixture: SelectedRootFixture,
    other: PathBuf,
    outside: PathBuf,
    retained: PathBuf,
}

impl SubstitutedRootFixture {
    pub(in crate::executor::ownership) fn assert_creator_deletion_rejected(&self) {
        assert!(self.creator.deletion_candidates().next().unwrap().is_err());
    }

    pub(in crate::executor::ownership) fn assert_both_checkpoints_survive(&self) {
        assert!(open_candidates("worker1234").all(|entry| entry.is_err()));
        assert!(self.outside.join("state.json").exists());
        assert!(self.retained.join("worker1234-0001/state.json").exists());
    }

    pub(in crate::executor::ownership) fn assert_linked_prefix_does_not_provision_missing_root(
        &self,
    ) {
        let linked_prefix = self.fixture.sandbox.join("linked-parent");
        symlink(&self.other, &linked_prefix).unwrap();
        unsafe { std::env::set_var("GREMLINS_SANDBOX_ROOT", linked_prefix.join("missing-state")) };
        assert!(open_candidates("worker1234").all(|entry| entry.is_err()));
        assert!(!self.other.join("missing-state").exists());
    }
}
