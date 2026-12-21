//! Immutable revision archive persistence and shared journal evidence key.
use std::fs;
use std::path::Path;

use super::durable::{stage, sync_dir};

pub(in crate::executor) const PUBLICATION_ID: &str = "resume_publication_id";

pub(super) fn archive(dir: &Path, id: &str, bytes: &[u8]) -> Result<(), String> {
    let name = super::blob_names::definition_archive_name(id)?;
    let revisions = dir.join("definition-revisions");
    fs::create_dir_all(&revisions).map_err(|e| e.to_string())?;
    stage(&revisions, bytes)?
        .persist_noclobber(dir.join(name))
        .map_err(|e| e.to_string())?;
    sync_dir(&revisions)?;
    sync_dir(dir)?;
    Ok(())
}
