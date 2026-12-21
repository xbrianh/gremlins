//! Private payload lifetime through checkpoint installation.
use super::contracts::{CancellationToken, StateError};
use super::durable::{durable_replace_phased, ReplaceError};
use super::filesystem::{check_writer, is_file_artifact, FileSystemStateStore, WriterLease};
use crate::core::durable::sync;
use std::fs::File;
use std::path::Path;

pub(super) fn check_cancel(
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

pub(super) struct StagedPublication {
    directory: tempfile::TempDir,
}

impl StagedPublication {
    pub(super) fn prepare<'a>(
        store: &FileSystemStateStore,
        sources: impl IntoIterator<Item = &'a str>,
        lease: &WriterLease,
        cancellation: &Option<CancellationToken>,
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
        Ok((Self { directory }, destinations))
    }

    pub(super) fn install(self, checkpoint: &Path, bytes: &[u8]) -> Result<(), StateError> {
        match durable_replace_phased(checkpoint, bytes) {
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
