//! The identity-bearing state handle, and the public surface of its storage modules.
//!
//! Consumers should import backend-neutral types from [`contracts`]. `backend`
//! selects and constructs stores; `filesystem` implements them using `durable`
//! persistence primitives, `artifacts` registry operations, and `scoping` access
//! restrictions. `progress` alone owns atomic cursor/output publication; `resume`
//! owns definition/state recovery transactions, and `usage_journal` accounting.
//! These transaction owners share the state lock rather than publishing separate
//! artifacts and cursor snapshots. Reads are rename-atomic snapshots.

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use serde_json::{Map, Value};

use crate::artifacts::uri::Uri;
use crate::config;

mod backend;
mod blob_names;
pub mod contracts;
use contracts::{Checkout, Collision, MissingArtifact, StateError, StateStore};

mod artifacts;
mod durable;
#[cfg(test)]
pub(in crate::executor) use durable::log_policy_fixture;
mod fields;
mod filesystem;
mod streams;
pub use fields::{default_for, field_names, now_stamp};
mod scoping;
pub(crate) use durable::attempt_dir_path;
pub(super) use durable::discover_open_attempts;
#[cfg(test)]
pub(crate) use durable::set_resume_write_failure;
pub(crate) use durable::validate_resume_attempt;
pub use durable::{
    acquire_lock, acquire_lock_async, atomic_write_json, atomic_write_json_async, locked_update,
    read_json_map, read_state_json, write_state,
};
#[cfg(test)]
use durable::{durable_replace, resume_write_failure};
pub(crate) use filesystem::validate_gremlin_id_format;
pub use filesystem::{resolve_state_file, FileSystemStateStore};
use scoping::delegate;
mod history;
#[cfg(test)]
pub(crate) mod memory_store;
#[cfg(test)]
mod parallel_fixture;
pub(crate) mod progress;
pub(crate) mod projection;
#[cfg(test)]
mod publication_tests;
#[cfg(test)]
pub(in crate::executor) use parallel_fixture::{
    assert_saved_child_index, assert_saved_cursor_presence, assert_saved_loop,
    assert_terminal_cursor, committed_revision, inner_done_published, outer_done_published,
    stopped_parallel_frame,
};
mod resume;
#[cfg(test)]
mod resume_history_fixture;
#[cfg(test)]
pub(in crate::executor) use resume_history_fixture::AttemptPin;
mod revision;
pub(crate) mod usage_journal;
pub(super) mod usage_projection;

fn finished_marker_absent(state_dir: &Path) -> bool {
    matches!(
        state_dir.join(contracts::FINISHED_MARKER).try_exists(),
        Ok(false)
    )
}

#[cfg(test)]
pub(super) fn assert_finished_marker_mtime_is_last(data: &StateData) {
    let root = data.state_dir();
    assert!(
        std::fs::metadata(root.join("state.json"))
            .unwrap()
            .modified()
            .unwrap()
            <= std::fs::metadata(root.join(contracts::FINISHED_MARKER))
                .unwrap()
                .modified()
                .unwrap()
    );
}

/// Directoryless backing for executor tests, without exposing its concrete type.
#[cfg(test)]
pub(in crate::executor) fn directoryless_store() -> impl StateStore + Clone + 'static {
    memory_store::MemoryStore::default()
}

/// A selected attempt snapshot and display-only locations, without a storage handle.
pub(super) struct DiscoveredAttempt {
    pub(super) id: String,
    pub(super) snapshot: Map<String, Value>,
    pub(super) display_state_dir: PathBuf,
    pub(super) display_artifact_dir: PathBuf,
    pub(super) display_blob: PathBuf,
    pub(super) finished_marker_absent: bool,
}

// ---------------------------------------------------------------------------
// StateData — the public handle that owns identity + store
// ---------------------------------------------------------------------------

pub struct StateData {
    pub gremlin_id: Option<String>,
    store: Arc<dyn StateStore + Send + Sync>,
}

impl StateData {
    /// Create a new state directory, write initial state.json, return a live handle.
    pub fn new(
        gremlin_id: &str,
        initial: &Map<String, Value>,
        ephemeral: bool,
    ) -> Result<Self, StateError> {
        Ok(Self::from_store(
            Some(gremlin_id.to_string()),
            backend::create(gremlin_id, initial, ephemeral)?,
        ))
    }

    /// Open an existing state directory. Does NOT write anything.
    pub fn open(gremlin_id: &str) -> Result<Self, StateError> {
        Self::open_with(gremlin_id, backend::open)
    }

    /// Register a process-wide opener. Return None for identities owned by another
    /// backend; an owned identity's error is propagated without filesystem fallback.
    pub fn register_backend_resolver(
        name: &str,
        resolver: impl Fn(&str) -> Option<Result<Box<dyn StateStore + Send + Sync>, StateError>>
            + Send
            + Sync
            + 'static,
    ) {
        backend::register(name, resolver);
    }

    pub fn unregister_backend_resolver(name: &str) {
        backend::unregister(name);
    }

    /// Open through a backend resolver rather than assuming filesystem storage.
    pub fn open_with(
        gremlin_id: &str,
        opener: impl FnOnce(&str) -> Result<Box<dyn StateStore + Send + Sync>, StateError>,
    ) -> Result<Self, StateError> {
        Ok(Self::from_store(
            Some(gremlin_id.to_string()),
            opener(gremlin_id)?,
        ))
    }

    /// Capture an already selected backing without reopening its identity.
    pub(crate) fn from_shared(
        gremlin_id: Option<String>,
        store: Arc<dyn StateStore + Send + Sync>,
    ) -> Self {
        Self { gremlin_id, store }
    }

    /// Open only an existing run through the selected backend.
    pub(crate) fn open_existing(gremlin_id: &str) -> Result<Option<Self>, StateError> {
        backend::open_existing(gremlin_id)
            .map(|store| store.map(|store| Self::from_store(Some(gremlin_id.into()), store)))
    }

    pub fn from_store(
        gremlin_id: Option<String>,
        store: Box<dyn StateStore + Send + Sync>,
    ) -> Self {
        Self {
            gremlin_id,
            store: Arc::from(store),
        }
    }

    /// The filesystem directory backing this store, when the concrete store
    /// is filesystem-backed. Falls back to `state_root/<gremlin_id>` for
    /// backends that do not expose a directory.
    pub fn state_dir(&self) -> PathBuf {
        self.store
            .as_any()
            .and_then(|any| any.downcast_ref::<FileSystemStateStore>())
            .map(|fs| fs.root_dir().to_path_buf())
            .unwrap_or_else(|| {
                self.gremlin_id
                    .as_deref()
                    .map(|id| config::state_root().join(id))
                    .unwrap_or_default()
            })
    }

    /// Return a clone of the inner [`StateStore`] [`Arc`] handle so that
    /// callers (e.g. [`RunHandle`]) can read state without touching the
    /// filesystem.
    pub fn store_handle(&self) -> Arc<dyn StateStore + Send + Sync> {
        Arc::clone(&self.store)
    }

    /// Access the inner [`StateStore`] for callers that need the trait object
    /// (e.g. `resolve_interpolation_map`, `prepare_agent`).
    pub(crate) fn store_ref(&self) -> &(dyn StateStore + Send + Sync) {
        self.store.as_ref()
    }

    // --- delegating reads ---

    pub fn get_field(&self, name: &str) -> Option<Value> {
        if projection::is_projected(name) {
            projection::field(
                self.store
                    .read_checkpoint()
                    .and_then(|s| s.decode_object())
                    .unwrap_or_default(),
                name,
            )
            .or_else(|| default_for(name))
        } else {
            self.store.get_field(name)
        }
    }

    pub fn read_field(&self, field: &str) -> Option<Value> {
        if projection::is_projected(field) {
            projection::field(
                self.store
                    .read_checkpoint()
                    .and_then(|s| s.decode_object())
                    .unwrap_or_default(),
                field,
            )
        } else {
            self.store.read_field(field)
        }
    }

    pub fn read_str(&self, field: &str) -> String {
        if projection::is_projected(field) {
            projection::string(self.read_field(field))
        } else {
            self.store.read_str(field)
        }
    }
    pub fn stage_error(&self) -> Option<Map<String, Value>> {
        stage_error(self.store.as_ref())
    }

    pub fn stage_error_for_attempt(
        &self,
        attempt: &str,
    ) -> Result<Option<Map<String, Value>>, String> {
        stage_error_for_attempt(self.store.as_ref(), attempt)
    }

    // --- delegating writes ---

    delegate!(pub store, fn patch(&self, delete: &[String], fields: &Map<String, Value>));
    delegate!(pub store, fn try_patch(&self, delete: &[String], fields: &Map<String, Value>) -> Result<(), StateError>);
    pub fn record_stage_error(&self, class: &str, detail: &str) {
        record_stage_error(self.store.as_ref(), class, detail);
    }
    delegate!(pub store, fn accumulate_token_usage(&self, usage: &HashMap<String, i64>));
    delegate!(pub store, fn state_tree(&self) -> Map<String, Value>);
    delegate!(pub store, fn write_state(&self, data: &Map<String, Value>) -> Result<(), StateError>);
    /// Read the committed immutable definition revision.
    pub(crate) fn read_definition(&self) -> Result<Vec<u8>, StateError> {
        let revision = self.store.read_field("definition_revision");
        let id = revision.as_ref().and_then(Value::as_str).ok_or_else(|| {
            StateError::Io(std::io::Error::other(
                "saved definition has no valid committed revision",
            ))
        })?;
        self.store
            .read_definition_revision(id)
            .map_err(|e| StateError::Io(std::io::Error::other(e)))
    }
    #[cfg(test)]
    delegate!(pub(crate) store, fn exists(&self, name: &str) -> bool);
    pub fn clear_stage_error(&self, attempt: &str) {
        clear_stage_error(self.store.as_ref(), attempt);
    }
    delegate!(pub store, fn patch_parallel_attempt(&self, child_key: &str, attempt: &str));

    delegate!(pub store, fn publish_snapshot_conditional(&self, expected: &Map<String, Value>, definition: &[u8]) -> Result<(), String>);
    delegate!(pub store, fn publish_resume_conditional(&self, expected: &Map<String, Value>, fields: &Map<String, Value>, definition: Option<&[u8]>, metadata: &Map<String, Value>) -> Result<(), String>);
    delegate!(pub store, fn initialize_definition(&self, definition: &[u8]) -> Result<(), String>);
    delegate!(pub store, fn read_definition_revision(&self, id: &str) -> Result<Vec<u8>, String>);
    delegate!(pub store, fn clear_finished(&self) -> Result<(), String>);

    // --- locality ---

    delegate!(pub store, fn state_uri_display(&self) -> String);
    delegate!(pub store, fn artifact_uri_display(&self) -> String);
    delegate!(pub store, fn clean(&self));

    // --- artifact delegating methods ---

    delegate!(pub store, async fn data_uri(&self, key: &str) -> Result<String, MissingArtifact>);
    delegate!(pub store, async fn content(&self, uri_str: &str, json_path: Option<&str>) -> Result<String, Box<dyn std::error::Error>>);
    delegate!(pub store, async fn is_registered(&self, key: &str) -> bool);
    delegate!(pub store, async fn path_for_uri(&self, uri: &Uri) -> Result<String, Box<dyn std::error::Error>>);
    delegate!(pub store, async fn commit(&self, key: &str, path: &str) -> Result<(), Box<dyn std::error::Error>>);
    delegate!(pub store, async fn write_into_registry(&self, uri: &Uri, content: &str) -> Result<String, Box<dyn std::error::Error>>);
    delegate!(pub store, async fn copy_into_registry(&self, uri: &Uri, source: &Path) -> Result<String, Box<dyn std::error::Error>>);
    delegate!(pub store, async fn keys(&self) -> Vec<String>);
    delegate!(pub store, async fn join(&self, other: &(dyn StateStore + Sync), collision: Collision, key_prefix: Option<&str>) -> Result<usize, Box<dyn std::error::Error>>);
    delegate!(pub store, async fn fork(&self, child_gremlin_id: &str) -> Result<Box<dyn StateStore + Send + Sync>, Box<dyn std::error::Error>>);
    delegate!(pub store, async fn fork_to_stage(&self, keys: &[String], rewind_state: &Map<String, Value>) -> Result<Box<dyn StateStore + Send + Sync>, Box<dyn std::error::Error>>);
    delegate!(pub store, async fn checkout_registry(&self, keys: &[String]) -> Result<Checkout, Box<dyn std::error::Error>>);

    // --- methods with guards that stay on StateData ---

    /// Create a `StateData` pointed at an explicit state directory.
    /// Only available in tests — production code uses [`StateData::new`]
    /// which derives the directory from `config::state_root`.
    #[cfg(test)]
    pub(crate) fn with_state_dir(state_dir: &std::path::Path) -> Self {
        let _ = std::fs::create_dir_all(state_dir);
        let sf = state_dir.join("state.json");
        if !sf.exists() {
            let _ = std::fs::write(&sf, "{}");
        }
        Self {
            gremlin_id: Some("test".into()),
            store: Arc::new(FileSystemStateStore::from_path(state_dir.to_path_buf())),
        }
    }
}

// ---------------------------------------------------------------------------
// Free functions (unchanged)
// ---------------------------------------------------------------------------

pub use crate::core::entropy::secure_token_hex;

pub fn token_hex(n_bytes: usize) -> String {
    durable::rand_hex(n_bytes)
}

fn now_components() -> (libc::tm, u32, u32) {
    let since_epoch = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default();
    let secs = since_epoch.as_secs();
    let tm = unsafe {
        let mut tm: libc::tm = std::mem::zeroed();
        let t = secs as libc::time_t;
        libc::gmtime_r(std::ptr::addr_of!(t), std::ptr::addr_of_mut!(tm));
        tm
    };
    (tm, since_epoch.subsec_millis(), since_epoch.subsec_micros())
}

/// `[YYYY-MM-DDTHH:MM:SS.sssZ]` — millisecond precision, UTC.
/// Matches `env_logger`'s `format_timestamp_millis()` format.
pub fn now_stamp_millis() -> String {
    let (tm, millis, _) = now_components();
    format!(
        "[{:04}-{:02}-{:02}T{:02}:{:02}:{:02}.{:03}Z]",
        tm.tm_year + 1900,
        tm.tm_mon + 1,
        tm.tm_mday,
        tm.tm_hour,
        tm.tm_min,
        tm.tm_sec,
        millis,
    )
}

/// Convert epoch milliseconds to the `[YYYY-MM-DDTHH:MM:SS.sssZ]` format.
/// Preserves the wire format while using the event's captured timestamp.
pub fn stamp_from_epoch_millis(epoch_millis: u64) -> String {
    let secs = (epoch_millis / 1000) as i64;
    let millis = (epoch_millis % 1000) as u32;
    let dur = std::time::Duration::from_secs(secs as u64);
    let system_time = std::time::UNIX_EPOCH
        .checked_add(dur)
        .unwrap_or(std::time::UNIX_EPOCH);
    let since_epoch = system_time
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default();
    let secs = since_epoch.as_secs();
    let tm = unsafe {
        let mut tm: libc::tm = std::mem::zeroed();
        let t = secs as libc::time_t;
        libc::gmtime_r(std::ptr::addr_of!(t), std::ptr::addr_of_mut!(tm));
        tm
    };
    format!(
        "[{:04}-{:02}-{:02}T{:02}:{:02}:{:02}.{:03}Z]",
        tm.tm_year + 1900,
        tm.tm_mon + 1,
        tm.tm_mday,
        tm.tm_hour,
        tm.tm_min,
        tm.tm_sec,
        millis,
    )
}

/// ISO-8601 with microseconds and `+00:00`, matching Python `datetime.isoformat()`.
pub fn now_iso() -> String {
    let (tm, _, micros) = now_components();
    format!(
        "{:04}-{:02}-{:02}T{:02}:{:02}:{:02}.{:06}+00:00",
        tm.tm_year + 1900,
        tm.tm_mon + 1,
        tm.tm_mday,
        tm.tm_hour,
        tm.tm_min,
        tm.tm_sec,
        micros,
    )
}

fn attempt_of(data: &Map<String, Value>) -> String {
    match data.get("attempt") {
        Some(Value::String(s)) => s.clone(),
        Some(Value::Number(n)) => n.to_string(),
        _ => String::new(),
    }
}

pub(crate) fn record_stage_error(store: &dyn StateStore, class: &str, detail: &str) {
    if class.is_empty() || !store.exists("state.json") {
        return;
    }
    let attempt = attempt_of(
        &store
            .read_checkpoint()
            .and_then(|s| s.decode_object())
            .unwrap_or_default(),
    );
    if attempt.is_empty() {
        return;
    }
    let payload = serde_json::json!({"class": class, "detail": detail, "ts": now_iso()});
    let _ = store.publish_blob_if_absent(
        &format!("bail_{attempt}.json"),
        payload.to_string().as_bytes(),
    );
}

pub(crate) fn stage_error(store: &dyn StateStore) -> Option<Map<String, Value>> {
    if !store.exists("state.json") {
        return None;
    }
    let attempt = attempt_of(
        &store
            .read_checkpoint()
            .and_then(|s| s.decode_object())
            .unwrap_or_default(),
    );
    if attempt.is_empty() {
        return None;
    }
    stage_error_for_attempt(store, &attempt).ok().flatten()
}

pub(crate) fn stage_error_for_attempt(
    store: &dyn StateStore,
    attempt: &str,
) -> Result<Option<Map<String, Value>>, String> {
    let blob = match store.read_blob(&format!("bail_{attempt}.json")) {
        Ok(blob) => blob,
        Err(StateError::Io(error)) if error.kind() == std::io::ErrorKind::NotFound => {
            return Ok(None)
        }
        Err(error) => return Err(error.to_string()),
    };
    serde_json::from_slice(&blob)
        .map(Some)
        .map_err(|error| error.to_string())
}

pub(crate) fn clear_stage_error(store: &dyn StateStore, attempt: &str) {
    let _ = store.delete_blob(&format!("bail_{attempt}.json"));
}

#[cfg(test)]
mod tests {
    use super::contracts::{
        CheckpointWrite, Collision, StateError, StateStore, ACTIVE_INVOCATIONS,
    };
    use super::fields::as_i64;
    use super::*;
    use crate::test_support::with_sandbox;

    // Intentionally generic backend key.
    const TEST_MAP: &str = "test_map";

    fn seeded_attempt(sandbox: &crate::test_support::Sandbox) -> (PathBuf, StateData) {
        let path = seed(sandbox, "gr-test");
        let data = StateData::open("gr-test").unwrap();
        let mut fields = Map::new();
        fields.insert("attempt".into(), Value::String("a1".into()));
        data.patch(&[], &fields);
        (path, data)
    }

    fn seed(sandbox: &crate::test_support::Sandbox, gremlin_id: &str) -> PathBuf {
        let state_dir = sandbox
            .path()
            .join("state")
            .join(format!("{gremlin_id}-0001"));
        std::fs::create_dir_all(&state_dir).unwrap();
        std::fs::create_dir_all(state_dir.join("artifacts")).unwrap();
        let sf = state_dir.join("state.json");
        std::fs::write(
            &sf,
            format!(
                r#"{{"id": "{gremlin_id}", "cursor": {{"name": "implement", "type": "agent", "done": false}}}}"#
            ),
        )
        .unwrap();
        sf
    }

    // -----------------------------------------------------------------------
    // Gremlin id validation
    // -----------------------------------------------------------------------

    #[test]
    fn gremlin_id_components_accept_only_dot_hierarchies() {
        for id in ["parent.group.child", "a-b_c9", "P.C", "a.b.c"] {
            assert!(validate_gremlin_id_format(id).is_ok(), "{id:?}");
        }
        for id in [
            "", ".", "..", ".a", "a.", "a..b", ":a", "a:", "a::b", "a.:b", "a:.b", "a/b", "a\\b",
            "a=b", "a b", "é", "a\nb", "P:C", "a:b:c", "a.b:c",
        ] {
            assert!(validate_gremlin_id_format(id).is_err(), "{id:?}");
        }
    }

    // -----------------------------------------------------------------------
    // State tests (existing)
    // -----------------------------------------------------------------------

    #[test]
    fn resolve_state_file_builds_path() {
        with_sandbox(None, |sandbox| {
            let state_dir = sandbox.path().join("state").join("abc-0001");
            std::fs::create_dir_all(&state_dir).unwrap();
            std::fs::write(state_dir.join("state.json"), r#"{"id": "abc"}"#).unwrap();
            let p = resolve_state_file(Some("abc")).unwrap();
            assert!(p.ends_with("abc-0001/state.json"), "{p:?}");
            assert!(resolve_state_file(None).is_none());
            assert!(resolve_state_file(Some("")).is_none());
            let _ = sandbox;
        });
    }

    #[test]
    fn field_reads_after_disk_write() {
        with_sandbox(None, |sandbox| {
            let sf = seed(sandbox, "gr-test");
            let d = StateData::open("gr-test").unwrap();
            assert_eq!(d.get_field("stage").unwrap(), "implement");
            let mut fields = Map::new();
            fields.insert(
                "cursor".into(),
                serde_json::json!({"name": "review", "type": "agent", "done": false}),
            );
            d.patch(&[], &fields);
            assert_eq!(d.get_field("stage").unwrap(), "review");
            let _ = sf;
        });
    }

    #[test]
    fn write_and_read_state_round_trip() {
        let dir = tempfile::tempdir().unwrap();
        let mut data = Map::new();
        data.insert("id".into(), Value::String("g1".into()));
        data.insert("stage".into(), Value::String("running".into()));
        write_state(dir.path(), &data).unwrap();
        let read = read_state_json(Some(&dir.path().join("state.json")));
        assert_eq!(read.get("stage").unwrap(), "running");
        assert!(read_state_json(None).is_empty());
        assert!(read_state_json(Some(dir.path())).is_empty());
    }

    #[test]
    fn get_field_falls_back_to_default() {
        with_sandbox(None, |sandbox| {
            let sf = seed(sandbox, "gr-test");
            let d = StateData::open("gr-test").unwrap();
            assert_eq!(d.get_field("attempt").unwrap(), "");
            assert_eq!(d.get_field("stage").unwrap(), "implement");
            assert_eq!(
                d.get_field("definition_args").unwrap(),
                Value::Array(vec![])
            );
            assert!(d.get_field("bogus").is_none());
            let _ = sf;
        });
    }

    #[test]
    fn patch_merges_and_deletes() {
        with_sandbox(None, |sandbox| {
            let (sf, d) = seeded_attempt(sandbox);
            let mut fields = Map::new();
            fields.insert("stage".into(), Value::String("review".into()));
            d.patch(&["sub_stage".into()], &fields);
            let raw = read_state_json(Some(&sf));
            assert_eq!(raw.get("attempt").unwrap(), "a1");
            assert_eq!(raw.get("stage").unwrap(), "review");
            assert_eq!(raw.get("id").unwrap(), "gr-test");
            assert!(!raw.contains_key("sub_stage"));
        });
    }

    #[test]
    fn record_stage_error_requires_attempt() {
        with_sandbox(None, |sandbox| {
            let sf = seed(sandbox, "gr-test");
            let d = StateData::open("gr-test").unwrap();
            d.record_stage_error("other", "no attempt yet");
            let state_dir = sf.parent().unwrap();
            assert!(std::fs::read_dir(state_dir).unwrap().all(|e| {
                !e.unwrap()
                    .file_name()
                    .to_string_lossy()
                    .starts_with("bail_")
            }));

            let mut fields = Map::new();
            fields.insert("attempt".into(), Value::String("a1".into()));
            d.patch(&[], &fields);
            d.record_stage_error("other", "boom");
            let bail = state_dir.join("bail_a1.json");
            assert!(bail.exists());
            let info = d.stage_error().unwrap();
            assert_eq!(info.get("class").unwrap().as_str(), Some("other"));
            assert_eq!(info.get("detail").unwrap().as_str(), Some("boom"));
            assert!(info.get("ts").unwrap().as_str().unwrap().len() > 20);

            // Second write must not clobber the existing bail file.
            d.record_stage_error("security", "second");
            assert_eq!(
                d.stage_error().unwrap().get("class"),
                Some(&Value::String("other".into()))
            );
        });
    }

    #[test]
    fn record_stage_error_is_first_writer_wins_under_concurrency() {
        // Many threads race to write the same bail file; exactly one payload
        // must win and no temporary files may be left behind.
        with_sandbox(None, |sandbox| {
            let (sf, d) = seeded_attempt(sandbox);

            let handles: Vec<_> = (0..16)
                .map(|i| {
                    let _state_dir = sandbox.path().join("state").join("gr-test-0001");
                    std::thread::spawn(move || {
                        let data = StateData::open("gr-test").unwrap();
                        data.record_stage_error("other", &format!("writer-{i}"));
                    })
                })
                .collect();
            for h in handles {
                h.join().unwrap();
            }

            let state_dir = sf.parent().unwrap();
            let bail = state_dir.join("bail_a1.json");
            assert!(bail.exists());
            // The file is valid JSON with a single winner's detail.
            let info = d.stage_error().unwrap();
            assert_eq!(info.get("class").unwrap().as_str(), Some("other"));
            let detail = info.get("detail").unwrap().as_str().unwrap();
            assert!(
                detail.starts_with("writer-"),
                "unexpected detail {detail:?}"
            );

            // No leftover temp files.
            let leftovers: Vec<String> = std::fs::read_dir(state_dir)
                .unwrap()
                .filter_map(|e| e.ok())
                .map(|e| e.file_name().to_string_lossy().to_string())
                .filter(|n| n.starts_with(".blob_"))
                .collect();
            assert!(leftovers.is_empty(), "leftover temp files: {leftovers:?}");
        });
    }

    fn blob_mutation_scenario(store: &dyn StateStore) {
        let winner = b"complete\0\xff\n";
        for name in ["../escape", "/absolute", "bad\0name", "nested/../escape"] {
            assert!(store.publish_blob_if_absent(name, b"bad").is_err());
            assert!(store.delete_blob(name).is_err());
        }
        store.delete_blob("missing/parent/data").unwrap();
        assert!(store.publish_blob_if_absent("nested/data", winner).unwrap());
        assert!(!store
            .publish_blob_if_absent("nested/data", b"loser")
            .unwrap());
        assert_eq!(store.read_blob("nested/data").unwrap(), winner);
        store.delete_blob("nested/data").unwrap();
        store.delete_blob("nested/data").unwrap();
        assert!(
            matches!(store.read_blob("nested/data"), Err(StateError::Io(error))
            if error.kind() == std::io::ErrorKind::NotFound)
        );
        assert!(store
            .publish_blob_if_absent("nested/data", b"replacement")
            .unwrap());
        assert_eq!(store.read_blob("nested/data").unwrap(), b"replacement");
    }

    #[test]
    fn blob_mutation_contract_filesystem_and_memory() {
        let dir = tempfile::tempdir().unwrap();
        let store = FileSystemStateStore::from_path(dir.path().to_path_buf());
        blob_mutation_scenario(&store);
        assert!(!dir.path().join("missing").exists());
        blob_mutation_scenario(&memory_store::MemoryStore::default());
    }

    fn blob_files(root: &Path) -> Vec<PathBuf> {
        fn visit(root: &Path, path: &Path, files: &mut Vec<PathBuf>) {
            for entry in std::fs::read_dir(path).unwrap() {
                let entry = entry.unwrap();
                if entry.file_type().unwrap().is_dir() {
                    visit(root, &entry.path(), files);
                } else {
                    files.push(entry.path().strip_prefix(root).unwrap().to_path_buf());
                }
            }
        }
        let mut files = Vec::new();
        visit(root, root, &mut files);
        files.sort();
        files
    }

    #[test]
    fn blob_publication_filesystem_failures() {
        let dir = tempfile::tempdir().unwrap();
        let store = FileSystemStateStore::from_path(dir.path().to_path_buf());
        for name in ["../escape", "/absolute", "bad\0name", "nested/../escape"] {
            assert!(store.read_blob(name).is_err());
        }
        std::fs::create_dir(dir.path().join("nested")).unwrap();
        std::fs::write(dir.path().join("nested/data"), b"seed").unwrap();
        assert!(store
            .publish_blob_if_absent("nested/data/child", b"bad")
            .is_err());
        assert!(store
            .publish_blob_if_absent("nested/missing/", b"bad")
            .is_err());
        assert_eq!(
            std::fs::read(dir.path().join("nested/data")).unwrap(),
            b"seed"
        );
        assert_eq!(blob_files(dir.path()), vec![PathBuf::from("nested/data")]);
        assert!(store.delete_blob("nested").is_err());
    }

    #[test]
    fn blob_mutation_filesystem_fault_table() {
        use super::durable::{with_blob_fault, BlobFault, BlobOperation};

        #[derive(Clone, Copy, Debug)]
        enum Action {
            Publish,
            DeletePresent,
            DeleteAbsent,
        }
        for (fault, action, visible) in [
            (
                BlobFault::BeforeDirectorySync(BlobOperation::Prepare, ""),
                Action::Publish,
                false,
            ),
            (
                BlobFault::BeforeDirectorySync(BlobOperation::Prepare, "a"),
                Action::Publish,
                false,
            ),
            (BlobFault::BeforeLink, Action::Publish, false),
            (
                BlobFault::BeforeDirectorySync(BlobOperation::Publish, "a/b"),
                Action::Publish,
                true,
            ),
            (
                BlobFault::BeforeDirectorySync(BlobOperation::Delete, "a/b"),
                Action::DeletePresent,
                false,
            ),
            (
                BlobFault::BeforeDirectorySync(BlobOperation::Delete, "a/b"),
                Action::DeleteAbsent,
                false,
            ),
        ] {
            let setup_choices: &[bool] = match fault {
                BlobFault::BeforeDirectorySync(BlobOperation::Prepare, _) => &[false, true],
                _ => &[false],
            };
            for &preexisting in setup_choices {
                let dir = tempfile::tempdir().unwrap();
                let store = FileSystemStateStore::from_path(dir.path().to_path_buf());
                let bytes = b"winner\0\xff\n";
                if preexisting {
                    std::fs::create_dir_all(dir.path().join("a/b")).unwrap();
                }
                match action {
                    Action::DeletePresent => {
                        assert!(store.publish_blob_if_absent("a/b/data", bytes).unwrap());
                    }
                    Action::DeleteAbsent => {
                        std::fs::create_dir_all(dir.path().join("a/b")).unwrap();
                    }
                    _ => {}
                }
                let result = with_blob_fault(fault, || match action {
                    Action::Publish => store.publish_blob_if_absent("a/b/data", bytes).map(|_| ()),
                    _ => store.delete_blob("a/b/data"),
                });
                assert!(
                    result.is_err(),
                    "{fault:?} {action:?} preexisting={preexisting}"
                );
                let reopened = FileSystemStateStore::from_path(dir.path().to_path_buf());
                if visible {
                    assert_eq!(reopened.read_blob("a/b/data").unwrap(), bytes);
                } else {
                    assert!(
                        matches!(reopened.read_blob("a/b/data"), Err(StateError::Io(error))
                        if error.kind() == std::io::ErrorKind::NotFound)
                    );
                }
                let expected = if visible {
                    vec![PathBuf::from("a/b/data")]
                } else {
                    vec![]
                };
                assert_eq!(blob_files(dir.path()), expected, "{fault:?} {action:?}");
                if !matches!(action, Action::Publish) {
                    reopened.delete_blob("a/b/data").unwrap();
                }
                if visible {
                    assert!(!reopened
                        .publish_blob_if_absent("a/b/data", b"loser")
                        .unwrap());
                } else {
                    assert!(reopened.publish_blob_if_absent("a/b/data", bytes).unwrap());
                }
            }
        }
    }

    #[cfg(windows)]
    #[test]
    fn blob_operations_reject_windows_prefixes_and_roots() {
        let dir = tempfile::tempdir().unwrap();
        let store = FileSystemStateStore::from_path(dir.path().to_path_buf());
        for name in [
            r"C:\outside",
            r"C:outside",
            r"\outside",
            r"\\server\share\outside",
            r"\\?\C:\outside",
        ] {
            assert!(store.read_blob(name).is_err());
            assert!(store.publish_blob_if_absent(name, b"bad").is_err());
            assert!(store.delete_blob(name).is_err());
            assert!(!store.exists(name));
        }
        assert!(directory_entries(dir.path()).is_empty());
    }

    #[test]
    fn stage_error_selection_and_strict_read_contracts() {
        let dir = tempfile::tempdir().unwrap();
        let store = FileSystemStateStore::from_path(dir.path().to_path_buf());
        let select = |attempt: &str| {
            store
                .write_state(&Map::from_iter([("attempt".into(), Value::from(attempt))]))
                .unwrap();
        };
        select("A");
        record_stage_error(&store, "other", "A detail");
        select("B");
        assert!(stage_error(&store).is_none());
        record_stage_error(&store, "other", "B detail");
        assert_eq!(stage_error(&store).unwrap()["detail"], "B detail");
        assert_eq!(
            stage_error_for_attempt(&store, "A").unwrap().unwrap()["detail"],
            "A detail"
        );
        clear_stage_error(&store, "A");
        clear_stage_error(&store, "A");
        assert!(stage_error_for_attempt(&store, "A").unwrap().is_none());
        assert!(stage_error(&store).is_some());
        for corrupt in ["not json", "[]", "null", "42"] {
            std::fs::write(dir.path().join("bail_B.json"), corrupt).unwrap();
            assert!(stage_error_for_attempt(&store, "B").is_err());
            assert!(stage_error(&store).is_none());
        }
        store.delete_blob("bail_B.json").unwrap();
        std::fs::create_dir(dir.path().join("bail_B.json")).unwrap();
        assert!(stage_error_for_attempt(&store, "B").is_err());
        assert!(stage_error_for_attempt(&store, "../invalid").is_err());
        store
            .publish_blob_if_absent("bail_old.json", br#"{"detail":"historical"}"#)
            .unwrap();
        store.delete_blob("state.json").unwrap();
        assert_eq!(
            stage_error_for_attempt(&store, "old").unwrap().unwrap()["detail"],
            "historical"
        );
        let entries_before = directory_entries(dir.path());
        record_stage_error(&store, "other", "no state");
        assert_eq!(directory_entries(dir.path()), entries_before);
        assert!(stage_error(&store).is_none());
        assert!(stage_error_for_attempt(&store, "B").is_err());
        assert!(stage_error_for_attempt(&store, "missing")
            .unwrap()
            .is_none());
    }

    #[test]
    fn stage_error_keeps_non_string_values() {
        with_sandbox(None, |sandbox| {
            let (sf, d) = seeded_attempt(sandbox);
            let state_dir = sf.parent().unwrap();
            std::fs::write(
                state_dir.join("bail_a1.json"),
                r#"{"class": "other", "detail": "boom", "count": 3, "nested": {"k": [1, null]}}"#,
            )
            .unwrap();
            let info = d.stage_error().unwrap();
            assert_eq!(info.get("count"), Some(&Value::from(3)));
            assert_eq!(
                info.get("nested"),
                Some(&serde_json::json!({"k": [1, null]}))
            );

            std::fs::write(state_dir.join("bail_a1.json"), "[1, 2]").unwrap();
            assert!(d.stage_error().is_none());
        });
    }

    #[test]
    fn accumulate_token_usage_adds_integers() {
        with_sandbox(None, |sandbox| {
            let sf = seed(sandbox, "gr-test");
            let d = StateData::open("gr-test").unwrap();
            d.accumulate_token_usage(&HashMap::from([("prompt_tokens".to_string(), 5)]));
            d.accumulate_token_usage(&HashMap::from([
                ("prompt_tokens".to_string(), 3),
                ("turns".to_string(), 2),
            ]));
            let raw = read_state_json(Some(&sf));
            let usage = raw.get("token_usage").unwrap().as_object().unwrap();
            assert_eq!(usage.get("prompt_tokens").unwrap(), 8);
            assert_eq!(usage.get("turns").unwrap(), 2);
        });
    }

    #[test]
    fn map_entries_without_state_are_noops() {
        let dir = tempfile::tempdir().unwrap();
        let store = FileSystemStateStore::from_path(dir.path().to_path_buf());
        store.patch_map_entry(TEST_MAP, "id", Some(Value::from(1)));
        store.patch_map_entry(TEST_MAP, "id", None);
        assert!(!store.state_file().exists());
    }

    #[test]
    fn map_entries_concurrent_updates() {
        with_sandbox(None, |sandbox| {
            let sf = seed(sandbox, "gr-test");
            let store = FileSystemStateStore::from_path(sf.parent().unwrap().to_path_buf());
            store.patch_map_entry(
                TEST_MAP,
                "parent",
                Some(serde_json::json!({"stage": "pipeline", "stage_type": "sequence"})),
            );
            std::thread::scope(|scope| {
                for i in 0..24 {
                    let store = &store;
                    scope.spawn(move || {
                        store.patch_map_entry(
                            TEST_MAP,
                            &format!("child-{i}"),
                            Some(serde_json::json!({"stage": "build", "stage_type": "agent"})),
                        )
                    });
                }
            });
            assert_eq!(
                store
                    .read_field(TEST_MAP)
                    .unwrap()
                    .as_object()
                    .unwrap()
                    .len(),
                25
            );
            std::thread::scope(|scope| {
                for i in 0..24 {
                    let store = &store;
                    scope.spawn(move || {
                        if i % 2 == 0 {
                            store.patch_map_entry(TEST_MAP, &format!("child-{i}"), None);
                        } else {
                            store.patch_map_entry(
                                TEST_MAP,
                                &format!("nested-{i}"),
                                Some(serde_json::json!({"stage": "test", "stage_type": "exec"})),
                            );
                        }
                    });
                }
            });
            let active = store.read_field(TEST_MAP).unwrap();
            assert_eq!(active.as_object().unwrap().len(), 25);
            for i in 0..24 {
                assert_eq!(active.get(format!("child-{i}")).is_some(), i % 2 != 0);
                assert_eq!(active.get(format!("nested-{i}")).is_some(), i % 2 != 0);
            }
            assert_eq!(
                active["parent"],
                serde_json::json!({"stage": "pipeline", "stage_type": "sequence"})
            );
            assert_eq!(store.read_str("stage"), "implement");
            store.patch(&[TEST_MAP.into()], &Map::new());
            assert!(store.read_field(TEST_MAP).is_none());
        });
    }

    #[test]
    fn map_entries_repair_malformed_maps() {
        with_sandbox(None, |sandbox| {
            let sf = seed(sandbox, "gr-test");
            let store = FileSystemStateStore::from_path(sf.parent().unwrap().to_path_buf());
            for malformed in [
                Value::Null,
                Value::Bool(true),
                serde_json::json!([]),
                Value::from("bad"),
            ] {
                store.patch(&[], &Map::from_iter([(TEST_MAP.into(), malformed.clone())]));
                store.patch_map_entry(
                    TEST_MAP,
                    "id",
                    Some(serde_json::json!({"stage": "build", "stage_type": "agent"})),
                );
                assert_eq!(
                    store.read_field(TEST_MAP).unwrap(),
                    serde_json::json!({
                        "id": {"stage": "build", "stage_type": "agent"}
                    })
                );
                store.patch(&[], &Map::from_iter([(TEST_MAP.into(), malformed.clone())]));
                store.patch_map_entry(TEST_MAP, "missing", None);
                assert_eq!(read_state_json(Some(&sf)).get(TEST_MAP), Some(&malformed));
            }
        });
    }

    #[test]
    fn removing_missing_map_entry_preserves_map() {
        with_sandbox(None, |sandbox| {
            let sf = seed(sandbox, "gr-test");
            let store = FileSystemStateStore::from_path(sf.parent().unwrap().to_path_buf());
            store.patch_map_entry(TEST_MAP, "missing", None);
            assert!(store.read_field(TEST_MAP).is_none());

            store.patch_map_entry(
                TEST_MAP,
                "id",
                Some(serde_json::json!({"stage": "build", "stage_type": "agent"})),
            );
            let active = store.read_field(TEST_MAP);
            store.patch_map_entry(TEST_MAP, "missing", None);
            assert_eq!(store.read_field(TEST_MAP), active);
            store.patch_map_entry(TEST_MAP, "id", None);
            assert_eq!(store.read_field(TEST_MAP), Some(serde_json::json!({})));
        });
    }

    #[test]
    fn state_data_new_creates_dir_and_writes_state() {
        with_sandbox(None, |sandbox| {
            let mut payload = Map::new();
            payload.insert("id".into(), Value::String("child".into()));
            payload.insert("definition_path".into(), Value::String("/p.yaml".into()));
            let d = StateData::new("child", &payload, false).unwrap();
            let raw = d.state_tree();
            assert_eq!(raw.get("id").unwrap(), "child");
            assert_eq!(raw.get("definition_path").unwrap(), "/p.yaml");
            assert!(d.exists("state.json"));
            assert!(d.exists("artifacts"));
            let _ = sandbox;
        });
    }

    #[test]
    fn state_data_open_reads_existing() {
        with_sandbox(None, |sandbox| {
            let state_dir = sandbox.path().join("state").join("existing-0001");
            std::fs::create_dir_all(&state_dir).unwrap();
            std::fs::write(
                state_dir.join("state.json"),
                r#"{"id": "existing", "cursor": {"name": "done", "type": "done", "done": true}}"#,
            )
            .unwrap();
            let d = StateData::open("existing").unwrap();
            assert_eq!(d.read_str("stage"), "done");
            assert_eq!(d.state_uri_display(), state_dir.display().to_string());
            let _ = sandbox;
        });
    }

    #[test]
    fn write_state_writes_and_tree_reads_it() {
        with_sandbox(None, |sandbox| {
            let _sf = seed(sandbox, "gr-test");
            let d = StateData::open("gr-test").unwrap();
            let mut data = Map::new();
            data.insert("stage".into(), Value::String("seeded".into()));
            d.write_state(&data).unwrap();
            let tree = d.state_tree();
            assert_eq!(tree.get("stage").unwrap(), "seeded");
        });
    }

    #[test]
    fn clear_stage_error_removes_bail_file() {
        with_sandbox(None, |sandbox| {
            let (sf, d) = seeded_attempt(sandbox);
            d.record_stage_error("other", "boom");
            let state_dir = sf.parent().unwrap();
            assert!(state_dir.join("bail_a1.json").exists());
            d.clear_stage_error("a1");
            assert!(!state_dir.join("bail_a1.json").exists());
        });
    }

    #[test]
    fn locked_update_read_modify_write() {
        with_sandbox(None, |sandbox| {
            let sf = seed(sandbox, "gr-test");
            locked_update(&sf, |data| {
                let n = data.get("counter").map(as_i64).unwrap_or(0) + 1;
                data.insert("counter".into(), Value::from(n));
            })
            .unwrap();
            assert_eq!(read_state_json(Some(&sf)).get("counter").unwrap(), 1);
            let state_dir = sf.parent().unwrap();
            assert!(state_dir.join("state.json.lock").exists());
        });
    }

    #[test]
    fn parallel_attempt_patch() {
        with_sandbox(None, |sandbox| {
            let sf = seed(sandbox, "gr-test");
            let d = StateData::open("gr-test").unwrap();
            d.patch_parallel_attempt("bail-child", "attempt-bail");
            let raw = read_state_json(Some(&sf));
            assert_eq!(raw["parallel_attempts"]["bail-child"], "attempt-bail");
        });
    }

    // -----------------------------------------------------------------------
    // Registry tests (adapted from registry.rs)
    // -----------------------------------------------------------------------

    fn setup_registry() -> (tempfile::TempDir, PathBuf) {
        let tmp = tempfile::TempDir::new().unwrap();
        let artifact_dir = tmp.path().join("artifacts");
        std::fs::create_dir_all(&artifact_dir).unwrap();
        (tmp, artifact_dir)
    }

    fn directory_entries(parent: &Path) -> Vec<PathBuf> {
        let mut paths: Vec<_> = std::fs::read_dir(parent)
            .unwrap()
            .map(|entry| entry.unwrap().path())
            .collect();
        paths.sort();
        paths
    }

    async fn write_file(store: &FileSystemStateStore, name: &str, content: &str) -> String {
        let uri = Uri::parse(&format!("artifact://{name}")).unwrap();
        store.write_into_registry(&uri, content).await.unwrap()
    }

    #[tokio::test]
    async fn routine_reads_skip_history_replay() {
        let (tmp, _) = setup_registry();
        let store = FileSystemStateStore::from_path(tmp.path().to_owned());
        let entry = serde_json::json!({"cursor":{"name":"earlier"},"outputs":{}});
        let mut state = serde_json::json!({
            "attempt":"current",
            "cursor":{"name":"current"},
            "published_outputs":{"artifact://out":"binding"}
        })
        .as_object()
        .unwrap()
        .clone();
        history::append(&store.state_file(), &mut state, &entry).unwrap();
        store.write_state(&state).unwrap();

        let before = history::REPLAYS.get();
        assert_eq!(
            store.read_registry_json().await["artifact://out"],
            "binding"
        );
        assert_eq!(
            store.read_registry_strict().await.unwrap()["artifact://out"],
            "binding"
        );
        let data = StateData::from_store(None, Box::new(store));
        assert_eq!(data.get_field("stage"), Some("current".into()));
        assert_eq!(data.read_field("stage"), Some("current".into()));
        assert_eq!(data.read_str("model_stage_path"), "current");
        data.record_stage_error("other", "measured bail");
        assert_eq!(data.stage_error().unwrap()["detail"], "measured bail");
        assert_eq!(history::REPLAYS.get(), before);
        assert_eq!(
            data.state_tree()["progress_history"],
            serde_json::json!([entry])
        );
        assert_eq!(history::REPLAYS.get(), before + 1);
    }

    #[tokio::test]
    async fn missing_artifacts_uses_only_registered_files_without_writes() {
        let (tmp, artifacts) = setup_registry();
        let store = FileSystemStateStore::from_path(tmp.path().to_owned());
        let keys = ["nested/orphan", "marker", "deleted", "directory", "unbound"]
            .map(|name| format!("artifact://{name}"));
        assert_eq!(store.missing_artifacts(&keys).await.unwrap(), keys);
        assert!(!store.registry_path().exists());
        assert!(!artifacts.join("nested").exists());

        let marker = tmp.path().join("non-default-marker");
        std::fs::write(&marker, []).unwrap();
        std::fs::write(artifacts.join("unbound"), []).unwrap();
        let deleted = tmp.path().join("deleted");
        std::fs::write(&deleted, []).unwrap();
        for (key, path) in keys[1..4]
            .iter()
            .zip([marker, deleted.clone(), artifacts.clone()])
        {
            store.commit(key, path.to_str().unwrap()).await.unwrap();
        }
        std::fs::remove_file(deleted).unwrap();
        let before = std::fs::read(store.registry_path()).unwrap();
        assert_eq!(
            store.missing_artifacts(&keys).await.unwrap(),
            [&keys[0], &keys[2], &keys[3], &keys[4]].map(String::as_str)
        );
        assert_eq!(std::fs::read(store.registry_path()).unwrap(), before);
        assert!(!artifacts.join("nested").exists());
    }

    #[tokio::test]
    async fn missing_artifacts_preserves_operational_errors_and_checkout_restrictions() {
        let (tmp, _) = setup_registry();
        let store = FileSystemStateStore::from_path(tmp.path().to_owned());
        let keys = [
            "artifact://first".to_string(),
            "artifact://second".to_string(),
        ];
        let checkout = store.checkout_registry(&keys[..1]).await.unwrap();
        assert_eq!(
            checkout.store.missing_artifacts(&keys[..1]).await.unwrap(),
            keys[..1]
        );
        assert!(checkout.store.missing_artifacts(&keys).await.is_err());

        // A self-referential symlink deterministically fails metadata lookup,
        // including when tests run with elevated filesystem permissions.
        let cyclic = tmp.path().join("cycle");
        std::os::unix::fs::symlink(&cyclic, &cyclic).unwrap();
        store
            .commit(&keys[1], cyclic.to_str().unwrap())
            .await
            .unwrap();
        assert!(store.missing_artifacts(&keys).await.is_err());
        std::fs::write(store.registry_path(), "not json").unwrap();
        assert!(store.missing_artifacts(&keys).await.is_err());
        assert!(store.keys().await.is_empty()); // Recovery semantics of existing readers.
        std::fs::remove_file(store.registry_path()).unwrap();
        std::os::unix::fs::symlink("absent", store.registry_path()).unwrap();
        assert!(store.missing_artifacts(&keys).await.is_err());
        drop(tmp);
        assert!(store.missing_artifacts(&keys).await.is_err());
    }

    // --- FileSystemStateStore artifact tests ---

    #[tokio::test]
    async fn test_data_uri_unbound_raises_missing() {
        let (_tmp, artifact_dir) = setup_registry();
        let store = FileSystemStateStore::from_path(
            artifact_dir.parent().unwrap_or(&artifact_dir).to_path_buf(),
        );
        let err = store.data_uri("nonexistent").await.unwrap_err();
        assert!(err.to_string().contains("nonexistent"));
    }

    #[tokio::test]
    async fn test_write_into_registry_persists_and_roundtrip() {
        let (_tmp, artifact_dir) = setup_registry();
        let state_dir = artifact_dir.parent().unwrap_or(&artifact_dir).to_path_buf();
        let store = FileSystemStateStore::from_path(state_dir.clone());
        let uri = Uri::new("artifact".to_string(), "foo.txt".to_string());
        let path = store.write_into_registry(&uri, "hello").await.unwrap();
        assert!(path.contains("foo.txt"));
        assert_eq!(std::fs::read_to_string(&path).unwrap(), "hello");

        // Reload from disk
        let store2 = FileSystemStateStore::from_path(state_dir);
        assert_eq!(store2.data_uri("artifact://foo.txt").await.unwrap(), path);
    }

    #[tokio::test]
    async fn test_path_for_uri_does_not_register() {
        let (_tmp, artifact_dir) = setup_registry();
        let state_dir = artifact_dir.parent().unwrap_or(&artifact_dir).to_path_buf();
        let store = FileSystemStateStore::from_path(state_dir);
        let uri = Uri::parse("artifact://later.txt").unwrap();
        let path = store.path_for_uri(&uri).await.unwrap();
        assert!(path.ends_with("later.txt"));
        assert!(!store.is_registered("artifact://later.txt").await);
    }

    #[tokio::test]
    async fn test_commit_idempotent_same_path() {
        let (_tmp, artifact_dir) = setup_registry();
        let state_dir = artifact_dir.parent().unwrap_or(&artifact_dir).to_path_buf();
        let store = FileSystemStateStore::from_path(state_dir);
        let uri = Uri::parse("artifact://a.txt").unwrap();
        let path = store.path_for_uri(&uri).await.unwrap();
        std::fs::write(&path, "").unwrap();
        store.commit("artifact://a.txt", &path).await.unwrap();
        store.commit("artifact://a.txt", &path).await.unwrap();
    }

    #[tokio::test]
    async fn test_commit_with_missing_file_succeeds() {
        let (tmp, artifact_dir) = setup_registry();
        let state_dir = artifact_dir.parent().unwrap_or(&artifact_dir).to_path_buf();
        let store = FileSystemStateStore::from_path(state_dir);
        let missing = tmp.path().join("does-not-exist.txt");
        // commit does not check file existence; it only enforces key uniqueness
        store
            .commit("artifact://gone.txt", &missing.to_string_lossy())
            .await
            .unwrap();
        assert!(store.is_registered("artifact://gone.txt").await);
    }

    #[tokio::test]
    async fn locked_write_replaces_published_key() {
        let store = FileSystemStateStore::create("overlay.replace", &Map::new(), true).unwrap();
        store
            .write_state(
                &serde_json::json!({
                    "published_outputs": {"artifact://a": "old", "artifact://b": "keep"}
                })
                .as_object()
                .unwrap()
                .clone(),
            )
            .unwrap();
        store
            .locked_write(|data| {
                assert_eq!(data.get("artifact://a").map(String::as_str), Some("old"));
                data.insert("artifact://a".into(), "new".into());
                Ok(())
            })
            .await
            .unwrap();
        let reopened = FileSystemStateStore::from_path(store.root_dir().to_path_buf());
        assert_eq!(reopened.data_uri("artifact://a").await.unwrap(), "new");
        assert_eq!(reopened.data_uri("artifact://b").await.unwrap(), "keep");
        assert_eq!(
            reopened.state_tree()["published_outputs"]["artifact://a"],
            "new"
        );
    }

    #[tokio::test]
    async fn locked_write_deletes_published_key() {
        let store = FileSystemStateStore::create("overlay.delete", &Map::new(), true).unwrap();
        store
            .write_state(
                &serde_json::json!({
                    "published_outputs": {"artifact://a": "old", "artifact://b": "keep"}
                })
                .as_object()
                .unwrap()
                .clone(),
            )
            .unwrap();
        store
            .locked_write(|data| {
                assert_eq!(data.remove("artifact://a").as_deref(), Some("old"));
                Ok(())
            })
            .await
            .unwrap();
        let reopened = FileSystemStateStore::from_path(store.root_dir().to_path_buf());
        assert!(reopened.data_uri("artifact://a").await.is_err());
        assert_eq!(reopened.data_uri("artifact://b").await.unwrap(), "keep");
        assert!(reopened.state_tree()["published_outputs"]["artifact://a"].is_null());
        // A reader that obtained the registry before deletion must also see
        // the deletion when it subsequently merges the new state snapshot.
        let mut stale = HashMap::from([("artifact://a".into(), "old".into())]);
        progress::merge_outputs(&reopened.state_tree(), &mut stale);
        assert!(!stale.contains_key("artifact://a"));
        reopened
            .locked_write(|data| {
                assert!(!data.contains_key("artifact://a"));
                Ok(())
            })
            .await
            .unwrap();
        assert!(reopened.data_uri("artifact://a").await.is_err());
    }

    #[tokio::test]
    async fn test_commit_conflicting_path_raises() {
        let (tmp, artifact_dir) = setup_registry();
        let state_dir = artifact_dir.parent().unwrap_or(&artifact_dir).to_path_buf();
        let store = FileSystemStateStore::from_path(state_dir);
        let one = tmp.path().join("one");
        let two = tmp.path().join("two");
        std::fs::write(&one, "").unwrap();
        std::fs::write(&two, "").unwrap();
        store
            .commit("artifact://a.txt", &one.to_string_lossy())
            .await
            .unwrap();
        let err = store
            .commit("artifact://a.txt", &two.to_string_lossy())
            .await
            .unwrap_err();
        assert!(err.to_string().contains("duplicate artifact"));
    }

    #[tokio::test]
    async fn test_copy_into_registry() {
        let (tmp, artifact_dir) = setup_registry();
        let src = tmp.path().join("src.txt");
        std::fs::write(&src, "copied").unwrap();
        let state_dir = artifact_dir.parent().unwrap_or(&artifact_dir).to_path_buf();
        let store = FileSystemStateStore::from_path(state_dir);
        let uri = Uri::parse("artifact://dst.txt").unwrap();
        let path = store.copy_into_registry(&uri, &src).await.unwrap();
        assert!(store.is_registered("artifact://dst.txt").await);
        assert_eq!(std::fs::read_to_string(&path).unwrap(), "copied");
    }

    #[tokio::test]
    async fn test_path_escape_prevention() {
        let (_tmp, artifact_dir) = setup_registry();
        let state_dir = artifact_dir.parent().unwrap_or(&artifact_dir).to_path_buf();
        let store = FileSystemStateStore::from_path(state_dir);
        let uri = Uri::new("artifact".to_string(), "../bad.txt".to_string());
        assert!(store.path_for_uri(&uri).await.is_err());
    }

    #[tokio::test]
    async fn test_content_with_json_path() {
        let (_tmp, artifact_dir) = setup_registry();
        let state_dir = artifact_dir.parent().unwrap_or(&artifact_dir).to_path_buf();
        let store = FileSystemStateStore::from_path(state_dir);
        write_file(&store, "data.json", r#"{"a":{"b":"c"}}"#).await;
        let content = store
            .content("artifact://data.json", Some("a.b"))
            .await
            .unwrap();
        assert_eq!(content, "c");
    }

    #[tokio::test]
    async fn test_content_reads_file_containing_uri_text() {
        let (_tmp, artifact_dir) = setup_registry();
        let state_dir = artifact_dir.parent().unwrap_or(&artifact_dir).to_path_buf();
        let store = FileSystemStateStore::from_path(state_dir);
        write_file(&store, "range", "git://range/abc..def").await;
        assert_eq!(
            store.content("artifact://range", None).await.unwrap(),
            "git://range/abc..def",
        );
    }

    #[tokio::test]
    async fn test_is_registered_true_after_file_deleted() {
        let (_tmp, artifact_dir) = setup_registry();
        let state_dir = artifact_dir.parent().unwrap_or(&artifact_dir).to_path_buf();
        let store = FileSystemStateStore::from_path(state_dir);
        let path = write_file(&store, "dead.txt", "data").await;
        assert!(store.is_registered("artifact://dead.txt").await);
        std::fs::remove_file(&path).unwrap();
        assert!(store.is_registered("artifact://dead.txt").await);
    }

    #[tokio::test]
    async fn test_keys_returns_registered_keys() {
        let (_tmp, artifact_dir) = setup_registry();
        let state_dir = artifact_dir.parent().unwrap_or(&artifact_dir).to_path_buf();
        let store = FileSystemStateStore::from_path(state_dir);
        write_file(&store, "a", "").await;
        write_file(&store, "b", "").await;
        let mut keys = store.keys().await;
        keys.sort();
        assert_eq!(keys, vec!["artifact://a", "artifact://b"]);
    }

    #[tokio::test]
    async fn test_join_registry_cases() {
        let cases = [
            ("identity", "k1", "v", None),
            ("with_prefix", "child", "v", Some("parent")),
            ("with_file_copy", "note.txt", "hello", None),
        ];
        for (name, key, value, prefix) in cases {
            let (_tmp, artifact_dir) = setup_registry();
            let (_other_tmp, other_dir) = setup_registry();
            let other = FileSystemStateStore::from_path(other_dir.parent().unwrap().to_path_buf());
            let src_file = write_file(&other, key, value).await;
            assert!(Path::new(&src_file).exists(), "{name}: source file");
            let store =
                FileSystemStateStore::from_path(artifact_dir.parent().unwrap().to_path_buf());
            let count = store.join(&other, Collision::Error, prefix).await.unwrap();
            if let Some(prefix) = prefix {
                assert!(count >= 1, "{name}: count");
                assert!(
                    store
                        .is_registered(&format!("artifact://{prefix}/{key}"))
                        .await,
                    "{name}: prefixed key"
                );
            } else {
                assert_eq!(count, 1, "{name}: count");
            }
            let uri = format!("artifact://{key}");
            assert!(store.is_registered(&uri).await, "{name}: original key");
            assert_eq!(
                store.content(&uri, None).await.unwrap(),
                value,
                "{name}: content"
            );
            let p = PathBuf::from(store.data_uri(&uri).await.unwrap());
            assert!(p.exists(), "{name}: destination file");
            assert_eq!(
                std::fs::read_to_string(&p).unwrap(),
                value,
                "{name}: copied content"
            );
        }
    }

    // --- join: dangling-reference regression test ---

    #[tokio::test]
    async fn test_join_survives_source_deletion() {
        let (_tmp, artifact_dir) = setup_registry();
        let (tmp2, other_dir) = setup_registry();

        let other_state_dir = other_dir.parent().unwrap_or(&other_dir).to_path_buf();
        let other = FileSystemStateStore::from_path(other_state_dir);
        write_file(&other, "data.txt", "survive-me").await;

        let state_dir = artifact_dir.parent().unwrap_or(&artifact_dir).to_path_buf();
        let store = FileSystemStateStore::from_path(state_dir);
        store.join(&other, Collision::Error, None).await.unwrap();

        // Delete the source registry's artifact directory.
        drop(other);
        drop(tmp2);

        // The destination registry should still be able to read the content.
        let content = store.content("artifact://data.txt", None).await.unwrap();
        assert_eq!(content, "survive-me");
    }

    // --- join: collision mode tests ---

    #[tokio::test]
    async fn test_join_collision_cases() {
        let cases = [("error", Collision::Error), ("ignore", Collision::Ignore)];
        for (name, collision) in cases {
            let (_tmp, artifact_dir) = setup_registry();
            let (_other_tmp, other_dir) = setup_registry();
            let other = FileSystemStateStore::from_path(other_dir.parent().unwrap().to_path_buf());
            write_file(&other, "dup", "from-other").await;
            let store =
                FileSystemStateStore::from_path(artifact_dir.parent().unwrap().to_path_buf());
            write_file(&store, "dup", "existing").await;
            let result = store.join(&other, collision, None).await;
            match collision {
                Collision::Error => assert!(
                    result
                        .unwrap_err()
                        .to_string()
                        .contains("duplicate artifact"),
                    "{name}: duplicate error"
                ),
                Collision::Ignore => {
                    assert_eq!(result.unwrap(), 0, "{name}: duplicate skipped");
                    assert_eq!(
                        store.content("artifact://dup", None).await.unwrap(),
                        "existing",
                        "{name}: existing content"
                    );
                }
            }
        }
    }

    // --- checkout tests ---

    #[tokio::test]
    async fn test_filesystem_checkout_cases() {
        let cases = [
            (
                "subset",
                vec![("a", "content-a"), ("b", "content-b"), ("c", "content-c")],
                vec!["a", "c"],
            ),
            ("empty_keys", vec![("a", "content-a")], vec![]),
            (
                "isolated_directory",
                vec![("secret", "classified")],
                vec!["secret"],
            ),
        ];
        for (name, files, selected) in cases {
            let (_tmp, artifact_dir) = setup_registry();
            let store =
                FileSystemStateStore::from_path(artifact_dir.parent().unwrap().to_path_buf());
            for (key, value) in &files {
                write_file(&store, key, value).await;
            }
            let keys: Vec<_> = selected
                .iter()
                .map(|key| format!("artifact://{key}"))
                .collect();
            let Checkout {
                store: localized,
                artifact_dir,
            } = store.checkout_registry(&keys).await.unwrap();
            for (key, value) in files {
                let uri = format!("artifact://{key}");
                assert_eq!(
                    localized.is_registered(&uri).await,
                    selected.contains(&key),
                    "{name}: registration {key}"
                );
                if selected.contains(&key) {
                    assert_eq!(
                        localized.content(&uri, None).await.unwrap(),
                        value,
                        "{name}: content {key}"
                    );
                }
            }
            if selected.is_empty() {
                assert!(localized.keys().await.is_empty(), "{name}: empty checkout");
            }
            assert_ne!(
                artifact_dir,
                store.artifact_dir(),
                "{name}: different directory"
            );
            assert!(
                !artifact_dir.starts_with(store.artifact_dir()),
                "{name}: isolated directory"
            );
        }
    }

    // --- artifact_dir tests ---

    #[test]
    fn failed_self_fork_preserves_source_through_state_store() {
        with_sandbox(None, |_| {
            tokio::runtime::Runtime::new().unwrap().block_on(async {
                let id = "gr-self-fork";
                let initial = [("id".into(), Value::String(id.into()))]
                    .into_iter()
                    .collect();
                let store: Box<dyn StateStore + Send + Sync> =
                    Box::new(FileSystemStateStore::create(id, &initial, false).unwrap());
                store.initialize_definition(b"original definition").unwrap();
                let uri = Uri::new("artifact".into(), "kept".into());
                store.write_into_registry(&uri, "preserved").await.unwrap();
                store
                    .try_patch(
                        &[],
                        serde_json::json!({"status": "done", "exit_code": 0})
                            .as_object()
                            .unwrap(),
                    )
                    .unwrap();
                assert!(store.publish_blob_if_absent("finished", b"").unwrap());
                let before = store.state_tree();
                let mut names = store.list_blobs("").unwrap();
                names.sort();
                let blobs: Vec<_> = names
                    .iter()
                    .map(|name| (name.clone(), store.read_blob(name).unwrap()))
                    .collect();

                store.fork(id).await.unwrap_err();
                assert_eq!(store.state_tree(), before);
                let mut after_names = store.list_blobs("").unwrap();
                after_names.sort();
                assert_eq!(after_names, names);
                for (name, bytes) in blobs {
                    assert_eq!(store.read_blob(&name).unwrap(), bytes, "{name}");
                }
                assert_eq!(
                    store.content("artifact://kept", None).await.unwrap(),
                    "preserved"
                );
                let reopened: Box<dyn StateStore + Send + Sync> =
                    Box::new(FileSystemStateStore::open(id).unwrap());
                assert_eq!(reopened.state_tree(), before);
                assert_eq!(
                    reopened.content("artifact://kept", None).await.unwrap(),
                    "preserved"
                );
            });
        });
    }

    #[test]
    fn fork_to_stage_success_cases() {
        let cases = [
            ("preserved_keys", "gr-fork", "build", "review"),
            ("non_hyphenated_id", "mygremlin", "first", "second"),
        ];
        for (name, id, initial_stage, target_stage) in cases {
            with_sandbox(None, |sandbox| {
                let rt = tokio::runtime::Runtime::new().unwrap();
                rt.block_on(async {
                    let mut initial = Map::new();
                    initial.insert("id".into(), Value::String(id.into()));
                    initial.insert(
                        "cursor".into(),
                        serde_json::json!({"name": initial_stage, "type": "agent", "done": false}),
                    );
                    initial.insert("status".into(), Value::String("stopped".into()));
                    let store = FileSystemStateStore::create(id, &initial, false).unwrap();

                    if name == "preserved_keys" {
                        store.patch_map_entry(
                            ACTIVE_INVOCATIONS,
                            "parent",
                            Some(serde_json::json!({"stage": "build", "stage_type": "agent"})),
                        );
                        let ordinary = store.fork("gr-child").await.unwrap();
                        assert!(
                            ordinary.read_field(ACTIVE_INVOCATIONS).is_none(),
                            "{name}: ordinary fork invocations"
                        );
                    }

                    let uri_a = Uri::new("artifact".into(), "a".into());
                    let uri_b = Uri::new("artifact".into(), "b".into());
                    store.write_into_registry(&uri_a, "A").await.unwrap();
                    store.write_into_registry(&uri_b, "B").await.unwrap();

                    let mut rewind = Map::new();
                    rewind.insert("id".into(), Value::String(id.into()));
                    rewind.insert(
                        "cursor".into(),
                        serde_json::json!({"name": target_stage, "type": "agent", "done": false}),
                    );
                    rewind.insert("status".into(), Value::Null);
                    if name == "preserved_keys" {
                        rewind.insert(
                            ACTIVE_INVOCATIONS.into(),
                            store.read_field(ACTIVE_INVOCATIONS).unwrap(),
                        );
                    }

                    let forked = store
                        .fork_to_stage(&["artifact://a".to_string()], &rewind)
                        .await
                        .unwrap();

                    let fs = forked
                        .as_any()
                        .unwrap()
                        .downcast_ref::<FileSystemStateStore>()
                        .unwrap();
                    let expected = format!("{id}-0002");
                    assert!(
                        fs.root_dir().to_string_lossy().ends_with(&expected),
                        "{name}: next attempt"
                    );
                    assert_eq!(fs.read_str("stage"), target_stage, "{name}: stage");
                    assert!(fs.read_field("status").is_none(), "{name}: status");
                    assert!(
                        fs.read_field("parallel_attempts").is_none(),
                        "{name}: parallel attempts"
                    );
                    assert!(
                        fs.read_field(ACTIVE_INVOCATIONS).is_none(),
                        "{name}: child invocations"
                    );
                    assert_eq!(
                        store.read_field(ACTIVE_INVOCATIONS).is_some(),
                        name == "preserved_keys",
                        "{name}: parent invocations"
                    );
                    assert_eq!(
                        fs.keys().await,
                        vec!["artifact://a".to_string()],
                        "{name}: keys"
                    );
                    assert_eq!(
                        fs.content("artifact://a", None).await.unwrap(),
                        "A",
                        "{name}: content"
                    );
                    assert!(
                        !fs.is_registered("artifact://b").await,
                        "{name}: excluded key"
                    );
                    let reopened = FileSystemStateStore::open(id).unwrap();
                    assert!(
                        reopened.root_dir().to_string_lossy().ends_with(&expected),
                        "{name}: latest attempt"
                    );

                    let _ = sandbox;
                });
            });
        }
    }

    #[test]
    fn fork_to_stage_replaces_definition_without_changing_parent() {
        with_sandbox(None, |_| {
            tokio::runtime::Runtime::new().unwrap().block_on(async {
                let mut initial = Map::new();
                initial.insert("id".into(), Value::String("gr-definition".into()));
                let store = FileSystemStateStore::create("gr-definition", &initial, false).unwrap();
                let original = b"{\"name\":\"parent\"}";
                let replacement = b"{\"name\":\"replacement\"}";
                store.initialize_definition(original).unwrap();
                let initial = store.state_tree();
                let uri = Uri::new("artifact".into(), "kept".into());
                store.write_into_registry(&uri, "preserved").await.unwrap();

                let forked = store
                    .fork_to_stage_with_definition(
                        &["artifact://kept".to_string()],
                        &initial,
                        Some(replacement),
                    )
                    .await
                    .unwrap();
                let bytes = forked.read_blob("definition.json").unwrap();
                assert_eq!(bytes, replacement);
                assert_eq!(
                    std::fs::read(store.root_dir().join("definition.json")).unwrap(),
                    original
                );
                assert_eq!(
                    forked.content("artifact://kept", None).await.unwrap(),
                    "preserved"
                );
                assert_eq!(
                    store.content("artifact://kept", None).await.unwrap(),
                    "preserved"
                );
                assert_eq!(read_state_json(Some(&store.state_file())), initial);

                // The legacy entry point still copies the parent's snapshot.
                let copied = forked.fork_to_stage(&[], &initial).await.unwrap();
                let bytes = copied.read_blob("definition.json").unwrap();
                assert_eq!(bytes, replacement);
            });
        });
    }

    #[test]
    fn fork_to_stage_discovery_ignores_populated_staging_metadata() {
        with_sandbox(None, |_| {
            let id = "-demo";
            let mut initial = Map::new();
            initial.insert("id".into(), Value::String(id.into()));
            let store = FileSystemStateStore::create(id, &initial, false).unwrap();
            let staging = tempfile::Builder::new()
                .prefix(".fork-to-stage-")
                .tempdir_in(store.root_dir().parent().unwrap())
                .unwrap();
            let staged_store = FileSystemStateStore::from_path(staging.path().to_path_buf());
            staged_store.write_state(&initial).unwrap();
            // The staging name sorts after the parent's directory name.
            assert!(staging.path().file_name() > store.root_dir().file_name());
            let selected = discover_open_attempts(contracts::RUN_LOG_BLOB);
            assert_eq!(selected.len(), 1);
            assert_eq!(selected[0].id, id);
            assert_eq!(selected[0].snapshot, store.state_tree());
            assert_eq!(
                FileSystemStateStore::open(id).unwrap().root_dir(),
                store.root_dir()
            );
            assert_eq!(resolve_state_file(Some(id)), Some(store.state_file()));
        });
    }

    #[test]
    fn fork_to_stage_definition_write_failure_preserves_loadable_parent() {
        with_sandbox(None, |_| {
            tokio::runtime::Runtime::new().unwrap().block_on(async {
                let id = "gr-definition-failure";
                let mut initial = Map::new();
                initial.insert("id".into(), Value::String(id.into()));
                initial.insert("stage".into(), Value::String("build".into()));
                initial.insert("status".into(), Value::String("stopped".into()));
                let store = FileSystemStateStore::create(id, &initial, false).unwrap();
                let original = b"{\"name\":\"parent\"}";
                store.initialize_definition(original).unwrap();
                let initial = store.state_tree();
                let uri = Uri::new("artifact".into(), "kept".into());
                store.write_into_registry(&uri, "preserved").await.unwrap();
                let state_before = std::fs::read(store.state_file()).unwrap();
                let registry_before = std::fs::read(store.registry_path()).unwrap();
                let entries = || directory_entries(store.root_dir().parent().unwrap());
                let before = entries();
                let mut rewind = initial.clone();
                rewind.insert("stage".into(), Value::String("review".into()));
                set_resume_write_failure(Some("fork-definition"));
                let result = store
                    .fork_to_stage_with_definition(
                        &["artifact://kept".to_string()],
                        &rewind,
                        Some(b"replacement"),
                    )
                    .await;
                set_resume_write_failure(None);
                assert!(result.unwrap_err().to_string().contains("fork-definition"));
                assert!(!attempt_dir_path(id, 2).exists());
                assert_eq!(entries(), before);
                let selected = discover_open_attempts(contracts::RUN_LOG_BLOB);
                assert_eq!(selected.len(), 1);
                assert_eq!(selected[0].id, id);
                assert_eq!(selected[0].snapshot, initial);
                let reopened = FileSystemStateStore::open(id).unwrap();
                assert_eq!(reopened.root_dir(), store.root_dir());
                assert_eq!(std::fs::read(reopened.state_file()).unwrap(), state_before);
                assert_eq!(
                    std::fs::read(reopened.registry_path()).unwrap(),
                    registry_before
                );
                assert_eq!(
                    std::fs::read(reopened.root_dir().join("definition.json")).unwrap(),
                    original
                );
                assert_eq!(read_state_json(Some(&reopened.state_file())), initial);
                assert_eq!(
                    reopened.content("artifact://kept", None).await.unwrap(),
                    "preserved"
                );
            });
        });
    }

    #[test]
    fn fork_to_stage_failure_leaves_no_visible_attempt_or_temporary_directory() {
        with_sandbox(None, |_| {
            tokio::runtime::Runtime::new().unwrap().block_on(async {
                let mut initial = Map::new();
                initial.insert("id".into(), Value::String("gr-failure".into()));
                let store = FileSystemStateStore::create("gr-failure", &initial, false).unwrap();
                // Fail while carrying the log, after the replacement was written.
                std::fs::create_dir(store.root_dir().join("log")).unwrap();
                let parent = store.root_dir().parent().unwrap();
                let entries = || directory_entries(parent);
                let before = entries();
                assert!(store
                    .fork_to_stage_with_definition(&[], &initial, Some(b"replacement"))
                    .await
                    .is_err());
                assert!(!attempt_dir_path("gr-failure", 2).exists());
                assert_eq!(entries(), before);
                assert!(!store.root_dir().join("definition.json").exists());
                assert_eq!(
                    FileSystemStateStore::open("gr-failure").unwrap().root_dir(),
                    store.root_dir()
                );
            });
        });
    }

    #[test]
    fn fork_to_stage_rejects_exhausted_attempts_without_changing_parent() {
        with_sandbox(None, |_| {
            tokio::runtime::Runtime::new().unwrap().block_on(async {
                let id = "gr-exhausted";
                let mut initial = Map::new();
                initial.insert("id".into(), Value::String(id.into()));
                initial.insert("stage".into(), Value::String("build".into()));
                let parent_dir = attempt_dir_path(id, 9999);
                std::fs::create_dir_all(&parent_dir).unwrap();
                let store = FileSystemStateStore::from_path(parent_dir.clone());
                store.write_state(&initial).unwrap();
                store.initialize_definition(b"original").unwrap();
                let uri = Uri::new("artifact".into(), "kept".into());
                store.write_into_registry(&uri, "preserved").await.unwrap();
                let state_before = std::fs::read(store.state_file()).unwrap();
                let registry_before = std::fs::read(store.registry_path()).unwrap();
                let entries = || directory_entries(parent_dir.parent().unwrap());
                let before = entries();
                let mut rewind = initial.clone();
                rewind.insert("stage".into(), Value::String("review".into()));
                let keys = ["artifact://kept".to_string()];

                let cases = [
                    ("legacy", None),
                    ("replacement", Some(b"replacement".as_slice())),
                ];
                for (name, definition) in cases {
                    let result = if definition.is_none() {
                        store.fork_to_stage(&keys, &rewind).await
                    } else {
                        store
                            .fork_to_stage_with_definition(&keys, &rewind, definition)
                            .await
                    };
                    let error = result.unwrap_err();
                    let error = error.downcast_ref::<std::io::Error>().unwrap();
                    assert_eq!(error.kind(), std::io::ErrorKind::InvalidInput, "{name}");
                    assert!(error.to_string().contains("exhausted at 9999"), "{name}");
                    assert!(!attempt_dir_path(id, 10000).exists(), "{name}");
                    assert_eq!(entries(), before, "{name}");
                    assert_eq!(
                        std::fs::read(store.state_file()).unwrap(),
                        state_before,
                        "{name}"
                    );
                    assert_eq!(
                        std::fs::read(store.registry_path()).unwrap(),
                        registry_before,
                        "{name}"
                    );
                    assert_eq!(
                        std::fs::read(parent_dir.join("definition.json")).unwrap(),
                        b"original",
                        "{name}"
                    );
                    assert_eq!(
                        store.content("artifact://kept", None).await.unwrap(),
                        "preserved",
                        "{name}"
                    );
                    assert_eq!(
                        FileSystemStateStore::open(id).unwrap().root_dir(),
                        parent_dir,
                        "{name}"
                    );
                }
            });
        });
    }

    fn checkpoint_replace_scenario(store: &dyn StateStore, sibling: &dyn StateStore) {
        let seed = serde_json::json!({"nested": {"left": 1, "right": 2}, "sibling": true});
        store.try_patch(&[], seed.as_object().unwrap()).unwrap();
        let first = store.read_checkpoint().unwrap();
        let stale = store.read_checkpoint().unwrap();
        assert_eq!(first.bytes(), stale.bytes());
        assert!(store.replace_checkpoint(first.version(), b"[]").is_err());
        assert_eq!(store.read_checkpoint().unwrap().bytes(), first.bytes());
        let mut changed = first.decode_object().unwrap();
        changed.get_mut("nested").unwrap()["left"] = Value::from(3);
        let bytes = serde_json::to_vec(&changed).unwrap();
        assert_eq!(
            sibling.replace_checkpoint(first.version(), &bytes).unwrap(),
            CheckpointWrite::Applied
        );
        assert_eq!(
            store
                .replace_checkpoint(stale.version(), stale.bytes())
                .unwrap(),
            CheckpointWrite::Conflict
        );
        assert_eq!(store.read_checkpoint().unwrap().bytes(), bytes);

        let fresh = store.read_checkpoint().unwrap();
        let mut merged = fresh.decode_object().unwrap();
        merged.get_mut("nested").unwrap()["third"] = Value::from(4);
        assert_eq!(
            store
                .replace_checkpoint(fresh.version(), &serde_json::to_vec(&merged).unwrap())
                .unwrap(),
            CheckpointWrite::Applied
        );
        let saved = store.read_checkpoint().unwrap().decode_object().unwrap();
        assert_eq!(
            saved["nested"],
            serde_json::json!({"left": 3, "right": 2, "third": 4})
        );
        assert_eq!(saved["sibling"], Value::Bool(true));

        let before_patch = store.read_checkpoint().unwrap();
        sibling
            .try_patch(
                &[],
                &Map::from_iter([("interleaved".into(), Value::from(5))]),
            )
            .unwrap();
        assert_eq!(
            store
                .replace_checkpoint(before_patch.version(), before_patch.bytes())
                .unwrap(),
            CheckpointWrite::Conflict
        );
        assert_eq!(
            store.read_checkpoint().unwrap().decode_object().unwrap()["interleaved"],
            5
        );

        // Byte identity intentionally permits ABA when exactly the same bytes return.
        let current = store.read_checkpoint().unwrap();
        assert_eq!(
            store
                .replace_checkpoint(current.version(), before_patch.bytes())
                .unwrap(),
            CheckpointWrite::Applied
        );
        assert_eq!(
            store
                .replace_checkpoint(before_patch.version(), before_patch.bytes())
                .unwrap(),
            CheckpointWrite::Applied
        );
    }

    #[test]
    fn checkpoint_replace_contract_filesystem_and_memory() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join("state.json"), b"{}").unwrap();
        let store = FileSystemStateStore::from_path(dir.path().to_path_buf());
        let sibling = FileSystemStateStore::from_path(dir.path().to_path_buf());
        checkpoint_replace_scenario(&store, &sibling);
        let memory = memory_store::MemoryStore::default();
        checkpoint_replace_scenario(&memory, &memory.clone());
    }

    #[test]
    fn full_trees_suppress_failed_replay_without_changing_checkpoints() {
        let dir = tempfile::tempdir().unwrap();
        let filesystem = FileSystemStateStore::from_path(dir.path().to_path_buf());
        let memory = memory_store::MemoryStore::default();
        for boundary in [serde_json::json!("invalid"), serde_json::json!(10)] {
            let state = Map::from_iter([
                ("progress_history_bytes".into(), boundary),
                ("progress_history".into(), serde_json::json!([])),
                ("progress_history_complete".into(), Value::Bool(true)),
                ("unrelated".into(), serde_json::json!("preserved")),
            ]);
            for store in [&filesystem as &dyn StateStore, &memory] {
                store.write_state(&state).unwrap();
                let before = store.read_checkpoint().unwrap();
                let tree = store.state_tree();
                assert!(!tree.contains_key("progress_history_bytes"));
                assert!(!tree.contains_key("progress_history"));
                assert!(!tree.contains_key("progress_history_complete"));
                assert_eq!(tree["unrelated"], serde_json::json!("preserved"));
                assert!(store
                    .publish_resume_conditional(
                        &tree,
                        &Map::from_iter([("edited".into(), Value::Bool(true))]),
                        None,
                        &Map::new(),
                    )
                    .is_err());
                assert_eq!(store.read_checkpoint().unwrap().bytes(), before.bytes());
            }
        }
    }

    #[test]
    fn zero_history_boundary_preserves_inline_history_and_conditional_publication() {
        let dir = tempfile::tempdir().unwrap();
        let filesystem = FileSystemStateStore::from_path(dir.path().to_path_buf());
        let memory = memory_store::MemoryStore::default();
        let journal = history::journal_name(history::JOURNAL_SLOT).unwrap();
        let inline = serde_json::json!([{"cursor":{"name":"inline"},"outputs":{}}]);
        for complete in [false, true] {
            for store in [&filesystem as &dyn StateStore, &memory] {
                let state = Map::from_iter([
                    ("progress_history_bytes".into(), Value::from(0)),
                    ("progress_history".into(), inline.clone()),
                    ("progress_history_complete".into(), Value::Bool(complete)),
                    ("unrelated".into(), Value::from("preserved")),
                ]);
                store.write_state(&state).unwrap();
                assert!(matches!(
                    store.read_blob(journal),
                    Err(StateError::Io(error)) if error.kind() == std::io::ErrorKind::NotFound
                ));
                let before = store.read_checkpoint().unwrap();
                let expected = store.state_tree();
                assert!(!expected.contains_key("progress_history_bytes"));
                assert_eq!(expected["progress_history"], inline);
                assert_eq!(expected["progress_history_complete"], complete);
                assert_eq!(expected["unrelated"], "preserved");
                assert_eq!(store.read_checkpoint().unwrap().bytes(), before.bytes());
                store
                    .publish_resume_conditional(
                        &expected,
                        &Map::from_iter([("edited".into(), Value::Bool(true))]),
                        None,
                        &Map::new(),
                    )
                    .unwrap();
                let raw = store.read_checkpoint().unwrap().decode_object().unwrap();
                assert_eq!(raw["progress_history_bytes"], 0);
                assert_eq!(raw["progress_history"], inline);
                assert_eq!(raw["progress_history_complete"], complete);
                assert_eq!(raw["edited"], true);
                let tree = store.state_tree();
                assert!(!tree.contains_key("progress_history_bytes"));
                assert_eq!(tree["progress_history"], inline);
                assert_eq!(tree["progress_history_complete"], complete);
                assert_eq!(tree["unrelated"], "preserved");
                assert_eq!(tree["edited"], true);
                assert!(!store.try_exists(journal).unwrap());
            }
        }
    }

    async fn checkpoint_append_scenario(store: &dyn StateStore, sibling: &dyn StateStore) {
        let journal = history::journal_name(history::JOURNAL_SLOT).unwrap();
        for name in [
            "progress-history.jsonl",
            "./progress-history.jsonl",
            "PROGRESS-HISTORY.JSONL",
            "././progress-history.jsonl",
            ".//progress-history.jsonl",
            "progress-history.jsonl/",
            "progress-history.jsonl/part",
        ] {
            assert!(
                store.publish_blob_if_absent(name, b"bypass").is_err(),
                "{name}"
            );
            assert!(store.delete_blob(name).is_err(), "{name}");
            assert!(store.append_stream(name).await.is_err(), "{name}");
        }
        assert!(!store.try_exists(journal).unwrap());
        let first = store.read_checkpoint().unwrap();
        let stale = sibling.read_checkpoint().unwrap();
        assert_eq!(first.bytes(), stale.bytes());
        let winner = serde_json::json!({"cursor":{"name":"winner"},"outputs":{}});
        let loser = serde_json::json!({"cursor":{"name":"loser"},"outputs":{}});
        let mut proposed = first.decode_object().unwrap();
        let append = history::prepare(&mut proposed, &winner).unwrap();
        let winner_bytes = serde_json::to_vec(&proposed).unwrap();
        assert_eq!(
            store
                .replace_checkpoint_with_append(first.version(), &winner_bytes, &append)
                .unwrap(),
            CheckpointWrite::Applied
        );
        let journal_bytes = sibling.read_blob(journal).unwrap();
        assert_eq!(journal_bytes, append.suffix());
        let mut competing = stale.decode_object().unwrap();
        let losing_append = history::prepare(&mut competing, &loser).unwrap();
        assert_ne!(append.suffix(), losing_append.suffix());
        assert_eq!(
            sibling
                .replace_checkpoint_with_append(
                    stale.version(),
                    &serde_json::to_vec(&competing).unwrap(),
                    &losing_append
                )
                .unwrap(),
            CheckpointWrite::Conflict
        );
        assert_eq!(store.read_checkpoint().unwrap().bytes(), winner_bytes);
        assert_eq!(store.read_blob(journal).unwrap(), journal_bytes);

        let fresh = sibling.read_checkpoint().unwrap();
        let next = serde_json::json!({"cursor":{"name":"next"},"outputs":{}});
        let mut proposed = fresh.decode_object().unwrap();
        let append = history::prepare(&mut proposed, &next).unwrap();
        assert_eq!(append.committed_bytes(), journal_bytes.len() as u64);
        assert_eq!(
            sibling
                .replace_checkpoint_with_append(
                    fresh.version(),
                    &serde_json::to_vec(&proposed).unwrap(),
                    &append
                )
                .unwrap(),
            CheckpointWrite::Applied
        );
        let mut expected_journal = journal_bytes;
        expected_journal.extend_from_slice(append.suffix());
        assert_eq!(store.read_blob(journal).unwrap(), expected_journal);
        let raw = store.read_checkpoint().unwrap().decode_object().unwrap();
        assert!(!raw.contains_key("progress_history"));
        assert_eq!(raw["progress_history_bytes"], expected_journal.len() as u64);
        let expected = store.state_tree();
        assert_eq!(
            expected["progress_history"],
            serde_json::json!([winner, next])
        );
        sibling
            .publish_resume_conditional(
                &expected,
                &Map::from_iter([("edited".into(), Value::Bool(true))]),
                None,
                &Map::new(),
            )
            .unwrap();
        let raw = store.read_checkpoint().unwrap().decode_object().unwrap();
        assert_eq!(raw["edited"], true);
        assert_eq!(raw["progress_history_bytes"], expected_journal.len() as u64);
        assert!(!raw.contains_key("progress_history"));
        let tree = store.state_tree();
        assert_eq!(tree["edited"], true);
        assert!(!tree.contains_key("progress_history_bytes"));
        assert_eq!(tree["progress_history"], expected["progress_history"]);
        assert_eq!(store.read_blob(journal).unwrap(), expected_journal);
        let stream = store.read_stream(journal, 0..u64::MAX).unwrap();
        assert_eq!(stream.bytes, expected_journal);
        assert_eq!(stream.len, expected_journal.len() as u64);

        let current = store.read_checkpoint().unwrap();
        let mut short = current.decode_object().unwrap();
        short.insert(
            "progress_history_bytes".into(),
            (expected_journal.len() as u64 + 1).into(),
        );
        assert_eq!(
            store
                .replace_checkpoint(current.version(), &serde_json::to_vec(&short).unwrap())
                .unwrap(),
            CheckpointWrite::Applied
        );
        let before = sibling.read_checkpoint().unwrap();
        let mut proposed = before.decode_object().unwrap();
        let append = history::prepare(&mut proposed, &loser).unwrap();
        assert!(sibling
            .replace_checkpoint_with_append(
                before.version(),
                &serde_json::to_vec(&proposed).unwrap(),
                &append
            )
            .is_err());
        assert_eq!(store.read_checkpoint().unwrap().bytes(), before.bytes());
        assert_eq!(store.read_blob(journal).unwrap(), expected_journal);
    }

    #[tokio::test]
    async fn checkpoint_append_contract_filesystem_and_memory() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join("state.json"), b"{}").unwrap();
        let store = FileSystemStateStore::from_path(dir.path().to_owned());
        let sibling = FileSystemStateStore::from_path(dir.path().to_owned());
        checkpoint_append_scenario(&store, &sibling).await;
        let memory = memory_store::MemoryStore::default();
        checkpoint_append_scenario(&memory, &memory.clone()).await;
    }

    #[test]
    fn checkpoint_replace_filesystem_fault_table() {
        use super::durable::{with_replace_fault, ReplaceFault};
        for (fault, published) in [
            (ReplaceFault::BeforeRename, false),
            (ReplaceFault::BeforeDirectorySync, true),
        ] {
            let dir = tempfile::tempdir().unwrap();
            let path = dir.path().join("state.json");
            std::fs::write(&path, b"{\"old\":true}").unwrap();
            let store = FileSystemStateStore::from_path(dir.path().to_path_buf());
            let old = store.read_checkpoint().unwrap();
            let replacement = b"{\"new\":true}";
            let result = with_replace_fault(fault, || {
                store.replace_checkpoint(old.version(), replacement)
            });
            assert!(result.is_err(), "{fault:?}");
            let expected: &[u8] = if published { replacement } else { old.bytes() };
            let reopened = FileSystemStateStore::from_path(dir.path().to_path_buf());
            assert_eq!(
                reopened.read_checkpoint().unwrap().bytes(),
                expected,
                "{fault:?}"
            );
            let visible = store.read_checkpoint().unwrap();
            assert_eq!(
                store
                    .replace_checkpoint(visible.version(), replacement)
                    .unwrap(),
                CheckpointWrite::Applied
            );
        }
    }

    #[tokio::test]
    async fn memory_store_map_entries_bail_and_virtual_open() {
        let store = memory_store::MemoryStore::default();
        store.publish_blob_if_absent("state.json", b"{}").unwrap();
        store.patch_map_entry("map", "missing", None);
        assert!(store.read_field("map").is_none());
        for malformed in [
            Value::Null,
            Value::Bool(true),
            serde_json::json!([]),
            Value::from("bad"),
        ] {
            store.patch(&[], &Map::from_iter([("map".into(), malformed.clone())]));
            store.patch_map_entry("map", "missing", None);
            assert_eq!(
                store.read_checkpoint().unwrap().decode_object().unwrap()["map"],
                malformed
            );
            assert_eq!(
                store.read_field("map"),
                (!malformed.is_null()).then_some(malformed)
            );
            store.patch_map_entry("map", "a", Some(Value::from(1)));
            store.patch_map_entry("map", "b", Some(Value::Null));
            store.patch_map_entry("map", "a", Some(Value::from(2)));
            assert_eq!(
                store.read_checkpoint().unwrap().decode_object().unwrap()["map"]["b"],
                Value::Null
            );
            assert_eq!(
                store.read_field("map"),
                Some(serde_json::json!({"a": 2, "b": null}))
            );
            store.patch_map_entry("map", "missing", None);
            store.patch_map_entry("map", "a", None);
            store.patch_map_entry("map", "b", None);
            assert_eq!(store.read_field("map"), Some(serde_json::json!({})));
        }
        store
            .try_patch(
                &[],
                &Map::from_iter([("attempt".into(), Value::from("current"))]),
            )
            .unwrap();
        record_stage_error(&store, "other", "structured bail");
        assert_eq!(stage_error(&store).unwrap()["detail"], "structured bail");
        assert_eq!(
            stage_error_for_attempt(&store, "current").unwrap().unwrap()["detail"],
            "structured bail"
        );
        assert!(stage_error_for_attempt(&store, "historical")
            .unwrap()
            .is_none());
        store
            .publish_blob_if_absent("bail_historical.json", br#"{"detail":"old"}"#)
            .unwrap();
        assert_eq!(
            stage_error_for_attempt(&store, "historical")
                .unwrap()
                .unwrap()["detail"],
            "old"
        );
        clear_stage_error(&store, "historical");
        clear_stage_error(&store, "historical");
        assert!(stage_error_for_attempt(&store, "historical")
            .unwrap()
            .is_none());
        let opened = StateData::open_with("virtual-only", |_| {
            Ok(Box::new(memory_store::MemoryStore::default()))
        })
        .unwrap();
        assert_eq!(opened.gremlin_id.as_deref(), Some("virtual-only"));
        assert!(opened.store_handle().as_any().is_none());
    }
}

#[cfg(test)]
mod native_storage_tests {
    use super::*;

    #[test]
    fn cancelled_queued_projection_remains_registered_until_it_exits() {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .max_blocking_threads(1)
            .build()
            .unwrap();
        runtime.block_on(async {
            let dir = tempfile::tempdir().unwrap();
            let store = FileSystemStateStore::from_path(dir.path().to_path_buf());
            let state_path = dir.path().join("state.json");
            std::fs::write(&state_path, b"{}").unwrap();
            let (entered, started) = tokio::sync::oneshot::channel();
            let (release, wait) = std::sync::mpsc::channel();
            let gate = tokio::task::spawn_blocking(move || {
                entered.send(()).unwrap();
                wait.recv().unwrap();
            });
            started.await.unwrap();
            let mut write = Box::pin(store.write_usage_projections(
                Some(b"checkpoint".to_vec()),
                b"rows".to_vec(),
                serde_json::json!({"input_tokens": 10}),
                1,
            ));
            assert!(futures::poll!(write.as_mut()).is_pending());
            drop(write);
            let mut drain = Box::pin(store.drain_writers());
            assert!(futures::poll!(drain.as_mut()).is_pending());
            release.send(()).unwrap();
            drain.await;
            gate.await.unwrap();
            assert_eq!(std::fs::read(state_path).unwrap(), b"{}");
            assert!(!dir.path().join("usage_checkpoint.json").exists());
            assert!(!dir.path().join("token_usage.jsonl").exists());
        });
    }

    #[tokio::test]
    async fn accounting_cleanup_only_removes_owned_random_temps() {
        let dir = tempfile::tempdir().unwrap();
        let unrelated = dir.path().join("notes.0123456789abcdef01234567.tmp");
        std::fs::write(&unrelated, "keep").unwrap();
        std::fs::write(dir.path().join("state.json"), b"{}").unwrap();
        FileSystemStateStore::from_path(dir.path().to_path_buf())
            .write_usage_projections(None, Vec::new(), serde_json::json!({}), 0)
            .await
            .unwrap();
        assert!(unrelated.exists());
    }

    #[tokio::test]
    async fn recovery_cleans_orphan_temps_and_establishes_checkpoint() {
        let dir = tempfile::tempdir().unwrap();
        let state = dir.path().join("state.json");
        std::fs::write(&state, b"{\"cmd\":\"keep\"}").unwrap();
        for prefix in ["state", "usage_checkpoint", "token_usage"] {
            std::fs::write(
                dir.path()
                    .join(format!("{prefix}.0123456789abcdef01234567.tmp")),
                b"interrupted",
            )
            .unwrap();
        }
        let unrelated = dir.path().join("state.manual.tmp");
        std::fs::write(&unrelated, b"keep").unwrap();
        usage_journal::recover(std::sync::Arc::new(FileSystemStateStore::from_path(
            dir.path().to_path_buf(),
        )))
        .await
        .unwrap();
        assert!(unrelated.exists());
        assert_eq!(std::fs::read_dir(dir.path()).unwrap().count(), 5);
        let checkpoint: serde_json::Value = serde_json::from_slice(
            &std::fs::read(dir.path().join("usage_checkpoint.json")).unwrap(),
        )
        .unwrap();
        assert_eq!(checkpoint["log_offset"], 0);
        assert_eq!(checkpoint["records"], serde_json::json!([]));
    }

    #[test]
    fn failed_replace_removes_temporary_file() {
        let dir = tempfile::tempdir().unwrap();
        let target = dir.path().join("usage_checkpoint.json");
        std::fs::create_dir(&target).unwrap();
        assert!(durable_replace(&target, b"{}").is_err());
        assert_eq!(std::fs::read_dir(dir.path()).unwrap().count(), 1);
    }
}
