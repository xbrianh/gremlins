//! Locked physical publication and payload lifetime through checkpoint installation.
use super::artifacts::read_base_registry;
use super::contracts::{CancellationToken, CheckpointAppend, StateError};
use super::durable::{acquire_lock, durable_replace_phased, read_json_map, ReplaceError};
use super::filesystem::{is_file_artifact, FileSystemStateStore};
use super::writers::{check_writer, WriterLease};
use crate::core::durable::sync;
use serde_json::{Map, Value};
use std::collections::HashMap;
use std::fs::File;

fn check_cancel(
    lease: &WriterLease,
    cancellation: &Option<CancellationToken>,
) -> Result<(), StateError> {
    check_writer(lease)?;
    if cancellation
        .as_ref()
        .is_some_and(|token| token.is_cancelled())
    {
        return Err(StateError::Other("stage publication cancelled".into()));
    }
    Ok(())
}

pub(super) struct StagedPublication<'a> {
    directory: tempfile::TempDir,
    store: &'a FileSystemStateStore,
    lease: &'a WriterLease,
    cancellation: &'a Option<CancellationToken>,
    _registry_lock: File,
    _checkpoint_lock: File,
}

impl<'a> StagedPublication<'a> {
    pub(super) fn prepare<'s>(
        store: &'a FileSystemStateStore,
        sources: impl IntoIterator<Item = &'s str>,
        lease: &'a WriterLease,
        cancellation: &'a Option<CancellationToken>,
    ) -> Result<(Self, Vec<String>), StateError> {
        check_cancel(lease, cancellation)?;
        let artifact_dir = store.artifact_dir();
        std::fs::create_dir_all(&artifact_dir)?;
        // Pre-rename failures remove private payloads; process termination may leave
        // harmless unreachable directories, never registry bindings.
        let directory = tempfile::Builder::new()
            .prefix("publication-")
            .tempdir_in(&artifact_dir)?;
        let mut destinations = Vec::new();
        for (index, source) in sources.into_iter().enumerate() {
            check_cancel(lease, cancellation)?;
            let destination = if is_file_artifact(source) {
                let path = directory.path().join(index.to_string());
                std::fs::copy(source, &path)?;
                sync(&File::open(&path)?)?;
                path.to_string_lossy().into_owned()
            } else {
                source.to_owned()
            };
            destinations.push(destination);
        }
        sync(&File::open(directory.path())?)?;
        sync(&File::open(&artifact_dir)?)?;
        check_cancel(lease, cancellation)?;
        // Preparation must not block unrelated registry/checkpoint writers.
        let registry = store.registry_path();
        if let Some(parent) = registry.parent() {
            std::fs::create_dir_all(parent)?;
        }
        let registry_lock = acquire_lock(&registry)?;
        let checkpoint_lock = acquire_lock(&store.state_file())?;
        Ok((
            Self {
                directory,
                store,
                lease,
                cancellation,
                _registry_lock: registry_lock,
                _checkpoint_lock: checkpoint_lock,
            },
            destinations,
        ))
    }

    pub(super) fn read_checkpoint(&self) -> Result<Map<String, Value>, StateError> {
        read_json_map(&self.store.state_file())
    }

    pub(super) fn read_base_registry(&self) -> Result<HashMap<String, String>, StateError> {
        check_cancel(self.lease, self.cancellation)?;
        read_base_registry(&self.store.registry_path())
    }

    pub(super) fn install(self, append: &CheckpointAppend, bytes: &[u8]) -> Result<(), StateError> {
        self.store.append_checkpoint_locked(append)?;
        check_cancel(self.lease, self.cancellation)?;
        match durable_replace_phased(&self.store.state_file(), bytes) {
            Ok(()) => {
                let _ = self.directory.keep();
                Ok(())
            }
            Err(ReplaceError::AfterRename(error)) => {
                let _ = self.directory.keep();
                Err(error)
            }
            Err(ReplaceError::BeforeRename(error)) => Err(error),
        }
    }
}
