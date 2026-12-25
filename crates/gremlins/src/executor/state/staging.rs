//! Durable payload copies for output publication.
use super::artifacts::is_file_artifact;
use super::contracts::{check_writer, StateError};
use super::filesystem::FileSystemStateStore;
use crate::core::durable::sync;
use std::fs::File;

impl FileSystemStateStore {
    pub(super) async fn copy_payloads(
        &self,
        sources: &[String],
    ) -> Result<Vec<String>, StateError> {
        let artifact_dir = self.artifact_dir();
        let sources = sources.to_vec();
        let root = self.root.clone();
        self.writers
            .run(move |lease| {
                let _root = root;
                if !sources.iter().any(|source| is_file_artifact(source)) {
                    return Ok(sources);
                }
                std::fs::create_dir_all(&artifact_dir)?;
                // A failed copy drops the directory and its earlier copies.
                let directory = tempfile::Builder::new()
                    .prefix("publication-")
                    .tempdir_in(&artifact_dir)?;
                let mut destinations = Vec::with_capacity(sources.len());
                for (index, source) in sources.into_iter().enumerate() {
                    check_writer(lease)?;
                    if !is_file_artifact(&source) {
                        destinations.push(source);
                        continue;
                    }
                    let path = directory.path().join(index.to_string());
                    std::fs::copy(&source, &path)?;
                    sync(&File::open(&path)?)?;
                    destinations.push(path.to_string_lossy().into_owned());
                }
                sync(&File::open(directory.path())?)?;
                sync(&File::open(&artifact_dir)?)?;
                let _ = directory.keep();
                Ok(destinations)
            })
            .await
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn failed_staging_leaves_no_payloads() {
        let root = tempfile::tempdir().unwrap();
        std::fs::write(root.path().join("state.json"), b"{}").unwrap();
        let store = FileSystemStateStore::from_path(root.path().to_owned());
        let input = tempfile::tempdir().unwrap();
        let present = input.path().join("present");
        std::fs::write(&present, b"bytes").unwrap();
        let sources =
            [present, input.path().join("absent")].map(|path| path.to_string_lossy().into_owned());
        assert!(store.copy_payloads(&sources).await.is_err());
        assert_eq!(std::fs::read_dir(store.artifact_dir()).unwrap().count(), 0);
    }
}
