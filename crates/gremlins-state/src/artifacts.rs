//! Key-addressed artifact payload storage.
use super::contracts::{check_writer, ArtifactSource, MissingArtifact, StateError};
use super::filesystem::FileSystemStateStore;
use crate::Uri;
use std::collections::HashSet;
use std::path::{Path, PathBuf};

fn sync_payload(destination: &Path, attempt_root: &Path) -> std::io::Result<()> {
    super::durable::sync(&std::fs::File::open(destination)?)?;
    for directory in destination
        .ancestors()
        .skip(1)
        .take_while(|directory| directory.starts_with(attempt_root))
    {
        super::durable::sync(&std::fs::File::open(directory)?)?;
    }
    Ok(())
}

pub(super) fn artifact_dir_in(root: &Path) -> PathBuf {
    root.join("artifacts")
}

pub(super) fn artifact_path_in(dir: &Path, uri: &Uri) -> Result<PathBuf, StateError> {
    Ok(dir.join(artifact_name(uri)?))
}

pub(super) fn artifact_name(uri: &Uri) -> Result<&str, StateError> {
    if uri.scheme != "artifact" {
        return Err(StateError::Other(format!("expected artifact URI: {uri}")));
    }
    let name = &uri.path;
    super::blob_names::validate_blob_name(name)?;
    if name
        .split('/')
        .any(|segment| segment.is_empty() || segment == ".")
    {
        return Err(StateError::Other(format!(
            "artifact URI has an empty or dot component: {uri}"
        )));
    }
    Ok(name)
}

impl FileSystemStateStore {
    pub(super) fn artifact_dir(&self) -> PathBuf {
        artifact_dir_in(self.root.path())
    }

    fn artifact_path(&self, uri: &Uri) -> Result<PathBuf, StateError> {
        artifact_path_in(&self.artifact_dir(), uri)
    }

    async fn submit_artifact_write(
        &self,
        job: impl FnOnce() -> std::io::Result<()> + Send + 'static,
    ) -> Result<(), StateError> {
        let root = self.root.clone();
        self.writers
            .run(move |lease| {
                let _root = root;
                check_writer(lease)?;
                Ok(job()?)
            })
            .await
    }

    pub(super) async fn write_payload(
        &self,
        uri: &Uri,
        source: ArtifactSource,
    ) -> Result<(), Box<dyn std::error::Error>> {
        let store = self.clone();
        let uri = uri.clone();
        let destination = self.artifact_path(&uri)?;
        self.submit_artifact_write(move || store.write_payload_sync(&uri, destination, source))
            .await?;
        Ok(())
    }

    fn write_payload_sync(
        &self,
        uri: &Uri,
        destination: PathBuf,
        source: ArtifactSource,
    ) -> std::io::Result<()> {
        let parent = destination.parent().expect("artifact has a parent");
        std::fs::create_dir_all(parent)?;
        let base = std::fs::canonicalize(self.artifact_dir())?;
        let parent = std::fs::canonicalize(parent)?;
        if !parent.starts_with(base) {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                format!("path escapes artifact directory: {uri}"),
            ));
        }
        match source {
            ArtifactSource::Bytes(bytes) => std::fs::write(&destination, bytes)?,
            ArtifactSource::File(source) => {
                #[cfg(any(test, feature = "test-support"))]
                let observation = super::parallel_fixture::pause_retained_copy(&destination);
                std::fs::copy(source, &destination)?;
                #[cfg(any(test, feature = "test-support"))]
                if let Some(observation) = observation {
                    observation.completed(&destination)?;
                }
            }
        }
        sync_payload(&destination, self.root.path())
    }

    pub(super) fn copy_retained_payload(
        &self,
        child: &FileSystemStateStore,
        key: &str,
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        let uri = Uri::parse(key)?;
        let source = self.artifact_path(&uri)?;
        match std::fs::metadata(&source) {
            Ok(_) => (),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                return Err(Box::new(MissingArtifact { key: key.into() }));
            }
            Err(error) => return Err(error.into()),
        }
        let destination = child.artifact_path(&uri)?;
        child.write_payload_sync(&uri, destination, ArtifactSource::File(source))?;
        Ok(())
    }

    pub(super) async fn read_payload(
        &self,
        uri: &Uri,
    ) -> Result<Vec<u8>, Box<dyn std::error::Error>> {
        match tokio::fs::read(self.artifact_path(uri)?).await {
            Ok(bytes) => Ok(bytes),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                Err(Box::new(MissingArtifact {
                    key: uri.to_string(),
                }))
            }
            Err(error) => Err(error.into()),
        }
    }

    pub(super) async fn copy_payload_to(
        &self,
        uri: &Uri,
        destination: &Path,
    ) -> Result<(), Box<dyn std::error::Error>> {
        match tokio::fs::copy(self.artifact_path(uri)?, destination).await {
            Ok(_) => Ok(()),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                Err(Box::new(MissingArtifact {
                    key: uri.to_string(),
                }))
            }
            Err(error) => Err(error.into()),
        }
    }

    pub(super) async fn regular_payloads(
        &self,
        keys: &[String],
    ) -> Result<HashSet<String>, Box<dyn std::error::Error>> {
        let mut present = HashSet::new();
        for key in keys {
            let uri = Uri::parse(key)?;
            match tokio::fs::metadata(self.artifact_path(&uri)?).await {
                Ok(metadata) if metadata.is_file() => {
                    present.insert(key.clone());
                }
                Ok(_) => (),
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => (),
                Err(error) => return Err(error.into()),
            }
        }
        Ok(present)
    }
}
