//! Immutable revision archive persistence, without checkpoint field semantics.
//!
//! Gremlin assigns revision and publication IDs and selects the original predecessor
//! before edits; this module only maps supplied IDs and persists exact archive bytes
//! without clobbering, then syncs the archive directory and backing root. Recovery's
//! target interpretation and publication-ID key belong to the private authorization
//! child; physical alias repair remains in the journal settlement continuation.
use std::fs;
use std::path::Path;

use super::durable::{stage, sync_dir};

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
