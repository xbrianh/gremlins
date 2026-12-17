//! Filesystem discovery, locking, and atomic persistence primitives.
use super::contracts::StateError;
use crate::config;
use serde_json::{Map, Value};
use std::collections::HashMap;
use std::fs::File;
use std::io::Read;
use std::os::fd::AsRawFd;
use std::path::{Path, PathBuf};

pub(super) struct RemoveOnDrop(pub(super) PathBuf);
impl Drop for RemoveOnDrop {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.0);
    }
}

pub(super) fn durable_replace(path: &Path, bytes: &[u8]) -> Result<(), StateError> {
    use std::io::Write;
    let tmp = path.with_extension(format!("{}.tmp", rand_hex(12)));
    let _cleanup = RemoveOnDrop(tmp.clone());
    let mut file = std::fs::OpenOptions::new()
        .create_new(true)
        .write(true)
        .open(&tmp)?;
    file.write_all(bytes)?;
    crate::core::durable::sync(&file)?;
    std::fs::rename(&tmp, path)?;
    crate::core::durable::sync(&File::open(path.parent().unwrap())?)?;
    Ok(())
}

/// The first attempt directory for `gremlin_id` under the state root.
pub(crate) fn attempt_dir_path(gremlin_id: &str, attempt: u32) -> PathBuf {
    config::state_root().join(format!("{gremlin_id}-{attempt:04}"))
}

/// Strip a trailing `-NNNN` attempt suffix from a state directory name.
///
/// Returns `None` when the name does not look like a padded attempt
/// directory. The suffix must be exactly 4 ASCII digits; the base may be
/// any non-empty string (including gremlin ids with no internal hyphen).
pub(super) fn strip_attempt_suffix(name: &str) -> Option<String> {
    let (base, suffix) = name.rsplit_once('-')?;
    if suffix.len() == 4 && suffix.bytes().all(|b| b.is_ascii_digit()) {
        Some(base.to_string())
    } else {
        None
    }
}

/// Resolve the latest attempt directory for `gremlin_id` as the
/// lexicographically largest valid `<gremlin_id>-NNNN` directory.
///
/// Scans the entire state root; only considers directories whose state.json
/// records the matching gremlin id.
pub(super) fn latest_attempt_dir(gremlin_id: &str) -> Result<PathBuf, StateError> {
    let root = config::state_root();

    // Scan all `<gremlin_id>-NNNN` directories and pick the
    // lexicographically largest valid one. Only considers directories
    // whose state.json contains the matching recorded gremlin id.
    let prefix = format!("{gremlin_id}-");
    let mut best: Option<(String, PathBuf)> = None;

    if let Ok(entries) = std::fs::read_dir(&root) {
        for entry in entries.flatten() {
            let path = entry.path();
            if !path.is_dir() {
                continue;
            }
            let Ok(name) = entry.file_name().into_string() else {
                continue;
            };
            if !name.starts_with(&prefix) {
                continue;
            }
            let suffix = &name[prefix.len()..];
            if suffix.len() != 4 || !suffix.bytes().all(|b| b.is_ascii_digit()) {
                continue;
            }
            let state_json = path.join("state.json");
            if !state_json.is_file() {
                continue;
            }
            // Verify the gremlin id recorded inside matches so that a
            // stale or mis-planted directory is never selected, and so
            // that gremlin ids that themselves end in four digits are not
            // mistaken for attempt directories of a different gremlin.
            let recorded_id = read_state_json(Some(&state_json))
                .get("id")
                .and_then(|v| v.as_str())
                .map(str::to_string);
            if recorded_id.as_deref() != Some(gremlin_id) {
                continue;
            }
            if best.as_ref().is_none_or(|(best_name, _)| name > *best_name) {
                best = Some((name, path));
            }
        }
    }

    if let Some((_, path)) = best {
        return Ok(path);
    }

    Err(StateError::Other(format!(
        "no state directory for {gremlin_id:?}"
    )))
}

/// Enumerate `(id, state.json path)` pairs under the state root.
///
/// Only subdirectories that actually contain a `state.json` are returned.
/// Attempt directories (`<id>-NNNN`) are collapsed to a single entry per
/// gremlin id, keeping the lexicographically largest attempt. Callers that
/// need to skip closed gremlins check the marker file next to the returned
/// path themselves.
pub fn list_state_dirs() -> Vec<(String, PathBuf)> {
    let root = config::state_root();
    let Ok(entries) = std::fs::read_dir(root) else {
        return Vec::new();
    };
    let mut latest: HashMap<String, (String, PathBuf)> = HashMap::new();
    for entry in entries.flatten() {
        let path = entry.path();
        if !path.is_dir() {
            continue;
        }
        let Ok(name) = entry.file_name().into_string() else {
            continue;
        };
        if name.starts_with(".fork-to-stage-") {
            continue;
        }
        let state_json_path = path.join("state.json");
        if !state_json_path.is_file() {
            continue;
        }

        // Prefer the recorded gremlin id from state.json; otherwise use the
        // directory name with any attempt suffix stripped.
        let id = read_state_json(Some(&state_json_path))
            .get("id")
            .and_then(|v| v.as_str())
            .filter(|s| !s.is_empty())
            .map(str::to_string)
            .or_else(|| strip_attempt_suffix(&name))
            .unwrap_or_else(|| name.clone());

        match latest.get(&id) {
            None => {
                latest.insert(id.clone(), (name.clone(), state_json_path));
            }
            Some((best_name, _)) if name > *best_name => {
                latest.insert(id.clone(), (name.clone(), state_json_path));
            }
            _ => {}
        }
    }

    let mut out: Vec<(String, PathBuf)> = latest
        .into_iter()
        .map(|(id, (_name, state_json_path))| (id, state_json_path))
        .collect();
    out.sort_by(|a, b| a.0.cmp(&b.0));
    out
}

pub fn read_state_json(sf: Option<&Path>) -> Map<String, Value> {
    let Some(p) = sf else {
        return Map::new();
    };
    std::fs::read_to_string(p)
        .ok()
        .and_then(|t| serde_json::from_str(&t).ok())
        .unwrap_or_default()
}

pub fn write_state(state_dir: &Path, data: &Map<String, Value>) -> Result<(), StateError> {
    let sf = state_dir.join("state.json");
    let _lock = acquire_lock(&sf)?;
    let tmp = state_dir.join(format!(
        "state.json.{}.{}.tmp",
        std::process::id(),
        rand_hex(4)
    ));
    std::fs::write(&tmp, serde_json::to_string(data)?)?;
    std::fs::rename(&tmp, &sf)?;
    Ok(())
}

pub(crate) fn validate_resume_attempt(dir: &Path) -> Result<(), String> {
    let Some(name) = dir.file_name().and_then(|name| name.to_str()) else {
        return Ok(());
    };
    let Some(base) = strip_attempt_suffix(name) else {
        return Ok(());
    };
    let id = base;
    let state = read_state_json(Some(&dir.join("state.json")));
    // Arbitrary backend paths are not part of persisted attempt discovery.
    if state.get("id").and_then(Value::as_str) != Some(id.as_str()) {
        return Ok(());
    }
    if latest_attempt_dir(&id).map_err(|error| error.to_string())? != dir {
        return Err("resume conflict: a newer attempt exists".into());
    }
    Ok(())
}

fn lock_path(sf: &Path) -> PathBuf {
    let name = sf
        .file_name()
        .and_then(|s| s.to_str())
        .unwrap_or("state.json");
    sf.with_file_name(format!("{name}.lock"))
}

pub fn acquire_lock(sf: &Path) -> Result<File, StateError> {
    let f = std::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(lock_path(sf))?;
    let rc = unsafe { libc::flock(f.as_raw_fd(), libc::LOCK_EX) };
    if rc != 0 {
        return Err(StateError::Io(std::io::Error::last_os_error()));
    }
    Ok(f)
}

/// Async counterpart of [`acquire_lock`]: runs the flock on a blocking thread
/// so the tokio runtime is never blocked on filesystem locks.
pub async fn acquire_lock_async(sf: &Path) -> Result<File, StateError> {
    let sf = sf.to_path_buf();
    tokio::task::spawn_blocking(move || acquire_lock(&sf))
        .await
        .map_err(|e| StateError::Io(std::io::Error::other(e.to_string())))?
}

pub fn read_json_map(sf: &Path) -> Result<Map<String, Value>, StateError> {
    Ok(serde_json::from_str(&std::fs::read_to_string(sf)?)?)
}

#[cfg(test)]
thread_local! {
    static RESUME_WRITE_FAILURE: std::cell::Cell<Option<&'static str>> = const { std::cell::Cell::new(None) };
}

#[cfg(test)]
pub(crate) fn set_resume_write_failure(point: Option<&'static str>) {
    RESUME_WRITE_FAILURE.with(|failure| failure.set(point));
}

pub(crate) fn resume_write_failure(point: &str) -> std::io::Result<()> {
    #[cfg(test)]
    if RESUME_WRITE_FAILURE.with(|failure| {
        failure.get() == Some(point)
            || (failure.get() == Some("metadata-and-rollback")
                && matches!(point, "metadata" | "rollback"))
            || (failure.get() == Some("journal-removal-and-rollback")
                && matches!(point, "journal-removal" | "rollback"))
    }) {
        return Err(std::io::Error::other(format!(
            "injected resume {point} write failure"
        )));
    }
    let _ = point;
    Ok(())
}

pub fn atomic_write_json(sf: &Path, data: &Map<String, Value>) -> Result<(), StateError> {
    let name = sf
        .file_name()
        .and_then(|s| s.to_str())
        .unwrap_or("state.json");
    let tmp = sf.with_file_name(format!("{name}.{}.{}.tmp", std::process::id(), rand_hex(8)));
    std::fs::write(&tmp, serde_json::to_string(data)?)?;
    std::fs::rename(&tmp, sf)?;
    Ok(())
}

/// Async counterpart of [`atomic_write_json`]: uses [`tokio::fs::write`] and
/// [`tokio::fs::rename`] so the write + rename never block the runtime.
pub async fn atomic_write_json_async(
    sf: &Path,
    data: &Map<String, Value>,
) -> Result<(), StateError> {
    let name = sf
        .file_name()
        .and_then(|s| s.to_str())
        .unwrap_or("state.json");
    let tmp = sf.with_file_name(format!("{name}.{}.{}.tmp", std::process::id(), rand_hex(8)));
    tokio::fs::write(&tmp, serde_json::to_string(data)?).await?;
    tokio::fs::rename(&tmp, sf).await?;
    Ok(())
}

/// Exclusive-lock, read, apply, atomically replace.
pub fn locked_update(
    sf: &Path,
    apply: impl FnOnce(&mut Map<String, Value>),
) -> Result<(), StateError> {
    let _lock = acquire_lock(sf)?;
    let mut data = read_json_map(sf)?;
    apply(&mut data);
    atomic_write_json(sf, &data)
}

/// Recursively copy `src` into `dst`, creating directories as needed.
/// Symlinks are recreated as symlinks (not followed).
pub(super) fn copy_dir_sync(src: &Path, dst: &Path) -> Result<(), std::io::Error> {
    if !src.is_dir() {
        return Ok(());
    }
    std::fs::create_dir_all(dst)?;
    for entry in std::fs::read_dir(src)? {
        let entry = entry?;
        let target = dst.join(entry.file_name());
        let ft = entry.file_type()?;
        if ft.is_symlink() {
            // Recreate the symlink pointing to the same target.
            let link_dest = std::fs::read_link(entry.path())?;
            std::os::unix::fs::symlink(&link_dest, &target)?;
        } else if ft.is_dir() {
            copy_dir_sync(&entry.path(), &target)?;
        } else if ft.is_file() {
            std::fs::copy(entry.path(), &target)?;
        }
    }
    Ok(())
}

pub(super) fn rand_hex(n_bytes: usize) -> String {
    let mut buf = vec![0u8; n_bytes];
    let filled = File::open("/dev/urandom")
        .and_then(|mut f| f.read_exact(&mut buf))
        .is_ok();
    if !filled {
        let seed = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_nanos())
            .unwrap_or(0);
        for (i, b) in buf.iter_mut().enumerate() {
            *b = (seed >> ((i % 16) * 8)) as u8;
        }
    }
    buf.iter().map(|b| format!("{b:02x}")).collect()
}
