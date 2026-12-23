//! Locked physical publication and payload lifetime through checkpoint installation.
use super::artifacts::read_base_registry;
use super::contracts::{
    is_file_artifact, CancellationToken, CheckpointAppend, CheckpointDestination, LockedCheckpoint,
    RegistryObservation, StateError, WriterLease,
};
use super::durable::{acquire_lock, durable_replace_phased, read_json_map, ReplaceError};
use super::filesystem::FileSystemStateStore;
use crate::core::durable::sync;
use serde_json::{Map, Value};
use std::collections::HashMap;
use std::fs::File;

struct StagedPublication<'a> {
    directory: tempfile::TempDir,
    store: &'a FileSystemStateStore,
    lease: &'a WriterLease,
    cancellation: &'a Option<CancellationToken>,
    _registry_lock: File,
    _checkpoint_lock: File,
}

impl CheckpointDestination for FileSystemStateStore {
    fn lock_registry<'a>(
        &'a self,
        lease: &'a WriterLease,
    ) -> Result<RegistryObservation<'a>, StateError> {
        super::artifacts::lock_registry(self, lease)
    }

    fn prepare<'a>(
        &'a self,
        sources: &[String],
        lease: &'a WriterLease,
        cancellation: &'a Option<CancellationToken>,
    ) -> Result<(Vec<String>, Box<dyn LockedCheckpoint + 'a>), StateError> {
        let store = self;
        lease.check(cancellation)?;
        let artifact_dir = store.artifact_dir();
        std::fs::create_dir_all(&artifact_dir)?;
        // Pre-rename failures remove private payloads; process termination may leave
        // harmless unreachable directories, never registry bindings.
        let directory = tempfile::Builder::new()
            .prefix("publication-")
            .tempdir_in(&artifact_dir)?;
        let mut destinations = Vec::new();
        for (index, source) in sources.iter().enumerate() {
            lease.check(cancellation)?;
            let destination = if is_file_artifact(source) {
                let path = directory.path().join(index.to_string());
                std::fs::copy(source, &path)?;
                sync(&File::open(&path)?)?;
                path.to_string_lossy().into_owned()
            } else {
                source.clone()
            };
            destinations.push(destination);
        }
        sync(&File::open(directory.path())?)?;
        sync(&File::open(&artifact_dir)?)?;
        lease.check(cancellation)?;
        // Preparation must not block unrelated registry/checkpoint writers.
        let registry = store.registry_path();
        if let Some(parent) = registry.parent() {
            std::fs::create_dir_all(parent)?;
        }
        let registry_lock = acquire_lock(&registry)?;
        let checkpoint_lock = acquire_lock(&store.state_file())?;
        Ok((
            destinations,
            Box::new(StagedPublication {
                directory,
                store,
                lease,
                cancellation,
                _registry_lock: registry_lock,
                _checkpoint_lock: checkpoint_lock,
            }),
        ))
    }
}

impl LockedCheckpoint for StagedPublication<'_> {
    fn read_checkpoint(&self) -> Result<Map<String, Value>, StateError> {
        read_json_map(&self.store.state_file())
    }

    fn read_base_registry(&self) -> Result<HashMap<String, String>, StateError> {
        self.lease.check(self.cancellation)?;
        read_base_registry(&self.store.registry_path())
    }

    fn install(self: Box<Self>, append: &CheckpointAppend, bytes: &[u8]) -> Result<(), StateError> {
        let _: Map<String, Value> = serde_json::from_slice(bytes)?;
        self.store.append_checkpoint_locked(append)?;
        self.lease.check(self.cancellation)?;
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
