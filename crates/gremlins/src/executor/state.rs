//! Backend-neutral storage contracts, backend selection and private persistence.
//!
//! State and Gremlin share a private `ownership` visibility boundary; their public
//! paths remain `executor::state` and `executor::gremlin`. State owns physical
//! construction, observations, resolver selection and consuming handoffs. Gremlin
//! owns logical run selection and retains backing authority. Executor callers use
//! named operations such as `Gremlin::open_claimed`, `Gremlin::put_claimed_artifact`
//! and `Gremlin::remove_claimed`; only the registry issues the inactive claim.
//! Visibility is not a reservation or claim. Read-only physical observations
//! remain executor-scoped.
//! Gremlin owns run identity, shared ordinary/protected attempt selection and retained
//! worker backings; storage enumerates physical observations and creates new stores.
//! Gremlin's shared winner rule first requires an exact raw string ID match, then
//! compares full keys by Rust string order, replacing only on strict increase.
//! State admits literal physical keys using a nonempty ASCII alphanumeric, `_`,
//! `-`, `.` allowlist, reserving leading dots for hidden entries. It does not
//! interpret hierarchy; Gremlin independently owns logical syntax and diagnostics.
//! Storage has no protected ID or winner policy. Worker authority stays private
//! to Gremlin, which retains its selected backing for deferred work.
//! Consumers import backend-neutral types from [`contracts`]; filesystem roots, raw
//! locks and file I/O stay within state. Creator-side query fixtures retain a separate
//! erased writer and opaque physical evidence captured from that original creation;
//! independent readers gain neither. Fixed feature fixtures return no authority.
//! `backend` resolves registrations and composes physical handoffs;
//! `filesystem` uses `durable` persistence primitives and `artifacts` physical
//! registry operations. Gremlin owns the shared effective-binding rule and its
//! read-only artifact reader, explicit binding edits and reconciliation, as well
//! as frame construction, cursor transitions, ordered output selection, checkpoint
//! candidate updates, progress append encoding, boundary interpretation and replay.
//! Private `history` maps opaque reserved stream slots to physical names; no history
//! meaning lives here.
//! Private `staging` owns payload preparation, locked physical reads, append and
//! checkpoint installation, retaining registry then checkpoint guards through
//! payload retention; `resume` owns journal inspection and single-use physical
//! settlement operations, not checkpoint field interpretation.
//! Read-only checkpoint observations retain one checkpoint and bounded access to
//! the same backing until the caller owns its required prefix. Accounting owns
//! usage journal reads, folding and publication planning over opaque append and
//! replacement slots; storage alone resolves their physical names. Storage
//! conditionally publishes opaque reserved-blob replacements before a complete
//! checkpoint under one writer lock, retaining cancellation
//! leases and drain registration through every queued or running blocking write.
//! Payload placement returns an opaque binding without registry access. Gremlin
//! reserves the exact destination only after placement and supplies final binding
//! and checkpoint images under one synchronous registry observation. Ordinary
//! source observation transfers checked base and raw checkpoint inputs with a
//! single-use physical continuation. Gremlin selects effective bindings before
//! staging; the opaque staged destination then reserves its strict edit before
//! submission. Disk copies retain source drain registration until seeding completes,
//! while subsequent child operations use an independent writer group. Ordinary disk
//! child seeding copies the artifact directory when present and relocates only
//! selected registry entries, not just selected files.
//! Ordinary artifact observations pair owned base and raw checkpoint inputs with
//! access to the same physical backing, without interpreting published outputs.
//! Payload and metadata access are separate; Gremlin alone selects live bindings.
//! Confirmed opening similarly separates identity confirmation from root capture:
//! Gremlin merges the accepted raw object with the observed base, and storage
//! captures only those effective roots before revalidating original evidence.
//! This evidence protects identity, not a frozen payload or registry snapshot;
//! later lookups remain live reads through the installed pin.
//!
//! Protected publication's `begin_successor` and `begin_durable_replacement`
//! return opaque `protected_publication` envelopes with raw source/family
//! observations and single-use storage placements.
//! Only a private Gremlin child unpacks them, applies the shared identity/winner
//! rule and consumes an admitted placement. Storage retains locks, journal ordering,
//! physical namespace admission, numbering/exhaustion checks, exact predecessor
//! protection and exclusion through promotion; it does not call back into Gremlin.
//! Disk successor source equality compares the full path without canonicalization.
//! Durable replacement instead checks canonical configured root/parent scope, then
//! compares filenames for source equality. Neither physical check owns ID policy.
//!
//! Gremlin's private authorization child pairs the original live checkpoint version
//! with its deferred physical predecessor requirement before edits. Storage compares
//! that exact version before enforcing the requirement, never selecting a revision
//! from checkpoint fields. Rewind uses the same Gremlin field rule immediately.
//! Mandatory `StateStore::begin_checkpoint_recovery` and `begin_namespace` return
//! opaque `ProtectedRecovery` and `ProtectedNamespace` handoffs. Only authorization
//! can drive the synchronous Gremlin settlement decision and consume their physical
//! continuations. Disk retains one lock through evidence and settlement, including
//! failed-precommit cleanup; namespace capture runs only afterward on the same source
//! and transfers that lock to the namespace. Dropping performs no settlement.
//! Memory has no pending journal evidence and wraps its actual protected namespace.
//! Publication-ID semantics and the shared key belong to Gremlin, not storage.

use std::collections::HashMap;
#[cfg(test)]
use std::path::{Path, PathBuf};
#[cfg(test)]
use std::sync::Arc;

use serde_json::{Map, Value};

mod backend;
pub(in crate::executor) use backend::{catalogue_observations, SummaryRoot};
pub(super) use backend::{
    create, open_candidates, resolve_edit, resolve_store, EditResolution, OpeningHandoff,
    StoreResolution,
};
#[cfg(any(test, feature = "store-test-support"))]
pub(super) use backend::{FamilyLocation, FamilyObservation};
mod blob_names;
mod command_storage;
pub(in crate::executor) use blob_names::{
    checkpoint_entry_present, definition_alias_present, read_checkpoint_bytes,
    read_definition_archive, DiagnosticSlot,
};
pub(crate) use command_storage::ToolStreams;
#[cfg(test)]
pub(crate) use command_storage::{
    assert_disk_tool_stream, disk_tool_streams, memory_tool_streams, ProcessStreamFixture,
};
pub(in crate::executor) use command_storage::{SavedEntry, WorkspaceAppend};
pub mod contracts;
#[cfg(any(test, feature = "store-test-support"))]
pub(in crate::executor) mod marker_fixture;
#[cfg(test)]
use contracts::StateStore;

#[cfg(test)]
pub(in crate::executor) mod accounting_fixture;

mod artifacts;
#[cfg(test)]
use crate::executor::gremlin::ArtifactReader;
#[cfg(test)]
use crate::executor::gremlin::{merge_outputs, OUTPUTS};
#[cfg(test)]
use contracts::ArtifactRead;
mod durable;
#[cfg(test)]
pub(in crate::executor) use durable::log_policy_fixture;
#[cfg(test)]
pub(in crate::executor) use durable::seed_listing_extra_attempt;
mod fields;
mod filesystem;
#[cfg(test)]
mod resume_fixture;
#[cfg(test)]
pub(in crate::executor) use resume_fixture::{
    prepare_snapshot_fixture, snapshot_alias, snapshot_files, snapshot_store_alias, ResumeFixture,
};
#[cfg(any(test, feature = "store-test-support"))]
mod query_fixture;
#[cfg(test)]
pub(in crate::executor) use durable::{
    boundary_checkpoint_text, obstruct_boundary_checkpoint, prepare_accounting_checkpoint_lock,
};
#[cfg(feature = "store-test-support")]
pub(crate) use query_fixture::persist_compact_usage_listing;
#[cfg(test)]
pub(in crate::executor) use query_fixture::{
    replace_session_definition_alias, replace_session_malformed_archive, session_query_fixture,
    status_query_fixture, QueryDiskEvidence,
};
#[cfg(feature = "store-test-support")]
pub(crate) mod cli_fixture;
#[cfg(feature = "store-test-support")]
pub(crate) mod prefetch_fixture;
#[cfg(feature = "store-test-support")]
mod replay_fixture;
#[cfg(feature = "store-test-support")]
pub(crate) use replay_fixture::{
    capture_reconnect, capture_run, require_sandbox as require_replay_sandbox, reserve_arrival,
    reserve_failure, seed as seed_replay, seed_completed, seed_deleted, seed_unfinished,
};
#[cfg(feature = "store-test-support")]
pub(crate) mod replay_types {
    pub use super::replay_fixture::{ReplayCleanup, ReplayLog, RunReplayLog};
}
mod staging;
mod streams;
#[cfg(feature = "store-test-support")]
pub(crate) mod watch_fixture;
#[cfg(test)]
use contracts::PreparedNamespace;
#[cfg(any(test, feature = "store-test-support"))]
use durable::attempt_dir_path;
#[cfg(test)]
use durable::read_state_json;
#[cfg(test)]
pub(crate) use durable::set_resume_write_failure;
#[cfg(any(test, feature = "store-test-support"))]
pub(crate) use durable::write_state;
pub(in crate::executor) use durable::{create_first_entry, occupied_families};
#[cfg(test)]
use durable::{durable_replace, resume_write_failure};
#[cfg(test)]
pub(in crate::executor) use durable::{seed_checkpoint_attempt, seed_empty_attempt};
#[cfg(feature = "store-test-support")]
pub(crate) use durable::{write_first_entry_finished_marker, write_first_entry_record};
pub use fields::now_stamp;
#[cfg(test)]
use filesystem::FileSystemStateStore;
#[cfg(test)]
pub(in crate::executor) fn assert_definition_mirror_present(
    state: &dyn StateStore,
    expected: bool,
) {
    assert_eq!(
        state
            .try_exists("definition.json")
            .expect("look up editable definition mirror entry"),
        expected
    );
}

#[cfg(test)]
mod artifact_fixture;
#[cfg(test)]
pub(in crate::executor) use artifact_fixture::ephemeral_conversation_fixture;
#[cfg(test)]
pub(crate) use artifact_fixture::seed_artifact_fixture;
#[cfg(test)]
mod harness_fixture;
mod history;
#[cfg(test)]
pub(crate) use harness_fixture::open_fixture_at;
#[cfg(test)]
pub(in crate::executor) use harness_fixture::{
    first_child_checkpoint_text, log_reader_directory, persistent_fixture,
    seed_identity_checkpoint, seeded_worker_store, CleanupFixture,
};
#[cfg(test)]
mod memory_store;
#[cfg(test)]
mod parallel_fixture;
#[cfg(test)]
mod progress_tests;
#[cfg(test)]
mod publication_tests;
#[cfg(test)]
pub(in crate::executor) use parallel_fixture::{
    assert_saved_child_index, assert_saved_cursor_presence, assert_saved_loop,
    assert_terminal_cursor, committed_revision, inner_done_published, outer_done_published,
    remove_checkpoint, remove_cursor, remove_parallel_loop_iter, set_invalid_cursor_type,
    set_numeric_parallel_loop_iter, stopped_parallel_frame, write_invalid_checkpoint_json,
    write_invalid_definition_archive_json, PreparationCopyBarrier, StoppedParallelFrame,
};
mod resume;
#[cfg(test)]
mod resume_history_fixture;
#[cfg(test)]
pub(in crate::executor) use resume_history_fixture::AttemptPin;
#[cfg(test)]
pub(in crate::executor::ownership) use resume_history_fixture::TerminalObservation;
mod revision;

fn validate_namespace_key(key: &str) -> Result<(), contracts::StateError> {
    if key.is_empty()
        || key.starts_with('.')
        || !key
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'-' | b'.'))
    {
        return Err(contracts::StateError::Other(format!(
            "invalid namespace key {key:?}"
        )));
    }
    Ok(())
}

fn encode_registry(registry: HashMap<String, String>) -> Result<Vec<u8>, contracts::StateError> {
    let object: Map<String, Value> = registry
        .into_iter()
        .map(|(key, binding)| (key, Value::String(binding)))
        .collect();
    Ok(serde_json::to_vec(&object)?)
}

#[cfg(any(test, feature = "store-test-support"))]
fn fixture_family_location(id: &str) -> FamilyLocation {
    crate::executor::gremlin::discovery::disk_winner(
        id,
        backend::family_observations(id).expect("enumerate persisted fixture attempts"),
    )
    .expect("select persisted fixture attempt")
}

#[cfg(test)]
fn fixture_disk_store(id: &str) -> Result<FileSystemStateStore, contracts::StateError> {
    Ok(fixture_family_location(id).into_managed_store())
}

#[cfg(feature = "store-test-support")]
pub(crate) fn assert_info_active_entries_saved(expected: &Value) {
    let location = fixture_family_location("gr-info-active");
    let record = durable::read_json_map(&location.into_path().join("state.json"))
        .expect("read info fixture record strictly");
    assert_eq!(record.get("active_invocations"), Some(expected));
}

#[cfg(test)]
pub(in crate::executor) fn corrupt_base_registry(id: &str) {
    let store = fixture_disk_store(id).unwrap();
    std::fs::write(store.registry_path(), b"invalid registry").unwrap();
}

#[cfg(test)]
fn assert_checkpoint_replaced(
    store: &dyn StateStore,
    predecessor: &contracts::CheckpointVersion,
    checkpoint: &Map<String, Value>,
) {
    assert_eq!(
        store
            .replace_checkpoint(predecessor, &serde_json::to_vec(checkpoint).unwrap())
            .unwrap(),
        contracts::CheckpointWrite::Applied
    );
}

/// Directoryless backing for executor tests, without exposing its concrete type.
#[cfg(test)]
pub(in crate::executor) fn directoryless_store() -> impl StateStore + Clone + 'static {
    memory_store::MemoryStore::default()
}

#[cfg(test)]
pub(in crate::executor) fn publish_successor_probe(store: &dyn StateStore) {
    assert!(store
        .publish_blob_if_absent("successor-only", b"selected backing")
        .unwrap());
}

#[cfg(test)]
pub(in crate::executor) use view_fixtures::{
    directoryless_status_fixture, invalid_state_fixture, InvalidStateCase,
};

#[cfg(test)]
mod view_fixtures {
    use super::*;

    pub(in crate::executor) enum InvalidStateCase {
        BrokenJson,
        Array,
        EmptyObject,
    }

    pub(in crate::executor) fn invalid_state_fixture(case: InvalidStateCase) -> impl Drop {
        let root = crate::config::state_root().join("gr-invalid-state-0001");
        std::fs::create_dir_all(&root).unwrap();
        let bytes = match case {
            InvalidStateCase::BrokenJson => "{broken",
            InvalidStateCase::Array => "[]",
            InvalidStateCase::EmptyObject => "{}",
        };
        std::fs::write(root.join("state.json"), bytes).unwrap();
        // Discovery cannot select malformed checkpoints; use the explicit private root.
        backend::register("view-invalid-state", move |id| {
            (id == "gr-invalid-state").then(|| {
                Ok(Some(backend::RegisteredStore::Filesystem(
                    FileSystemStateStore::from_path(root.clone()),
                )))
            })
        })
    }

    pub(in crate::executor) struct DirectorylessStatusFixture {
        _registration: backend::Registration,
        memory: memory_store::MemoryStore,
    }

    pub(in crate::executor) fn directoryless_status_fixture(
        dead_pid: u32,
    ) -> DirectorylessStatusFixture {
        const ID: &str = "gr-active-directoryless";
        let memory = memory_store::MemoryStore::default();
        let predecessor = memory.read_checkpoint().unwrap().version().clone();
        assert_checkpoint_replaced(
            &memory,
            &predecessor,
            serde_json::json!({
                "id": ID, "status": "running", "pid": dead_pid,
                "active_invocations": {"run": {"stage": "test", "stage_type": "exec"}}
            })
            .as_object()
            .unwrap(),
        );
        let pinned = memory.clone();
        let registration = backend::register("active-invocations-directoryless", move |id| {
            (id == ID).then(|| Ok(Some(backend::RegisteredStore::Memory(pinned.clone()))))
        });
        DirectorylessStatusFixture {
            _registration: registration,
            memory,
        }
    }

    impl DirectorylessStatusFixture {
        pub(in crate::executor) fn publish_finished(&self) {
            assert!(contracts::MarkerSlot::SLOT_0
                .publish_if_absent(&self.memory, b"")
                .unwrap());
        }

        pub(in crate::executor) fn displays(&self) -> [String; 3] {
            [
                self.memory.state_uri_display(),
                self.memory.artifact_uri_display(),
                self.memory.blob_uri_display(contracts::RUN_LOG_BLOB),
            ]
        }
    }
}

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

#[cfg(test)]
mod tests {
    use super::contracts::{CheckpointWrite, MarkerSlot, StateError, StateStore};
    use super::*;
    use crate::artifacts::uri::Uri;
    use crate::executor::gremlin::TEST_ACTIVE_INVOCATIONS as ACTIVE_INVOCATIONS;
    use crate::executor::gremlin::{
        history_replays, materialize_history, prepare_history_append, read_planning_state,
        stage_error_clear, stage_error_current, stage_error_read, stage_error_record,
    };
    use crate::test_support::with_sandbox;

    fn seeded_attempt(
        sandbox: &crate::test_support::Sandbox,
    ) -> (PathBuf, Box<dyn StateStore + Send + Sync>) {
        let path = seed(sandbox, "gr-test");
        let store = crate::executor::gremlin::discovery::required_for_fixture("gr-test").unwrap();
        let snapshot = store.read_checkpoint().expect("read attempt checkpoint");
        let mut candidate = snapshot.decode_object().expect("decode attempt checkpoint");
        candidate.insert("attempt".into(), Value::String("a1".into()));
        let bytes = serde_json::to_vec(&candidate).expect("encode attempt checkpoint");
        assert_eq!(
            store
                .replace_checkpoint(snapshot.version(), &bytes)
                .expect("seed attempt checkpoint"),
            CheckpointWrite::Applied
        );
        (path, store)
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
    // State tests (existing)
    // -----------------------------------------------------------------------

    #[test]
    fn opened_store_reads_replaced_cursor() {
        with_sandbox(None, |sandbox| {
            let sf = seed(sandbox, "gr-test");
            let store =
                crate::executor::gremlin::discovery::required_for_fixture("gr-test").unwrap();
            let snapshot = store.read_checkpoint().expect("read fixture checkpoint");
            let mut candidate = snapshot.decode_object().expect("decode fixture checkpoint");
            assert_eq!(
                candidate.get("cursor"),
                Some(&serde_json::json!({"name": "implement", "type": "agent", "done": false}))
            );
            candidate.insert(
                "cursor".into(),
                serde_json::json!({"name": "review", "type": "agent", "done": false}),
            );
            let bytes = serde_json::to_vec(&candidate).expect("encode fixture checkpoint");
            assert_eq!(
                store
                    .replace_checkpoint(snapshot.version(), &bytes)
                    .expect("seed fixture checkpoint"),
                CheckpointWrite::Applied
            );
            let fresh = store.read_checkpoint().expect("read updated checkpoint");
            let updated = fresh.decode_object().expect("decode updated checkpoint");
            assert_eq!(
                updated.get("cursor"),
                Some(&serde_json::json!({"name": "review", "type": "agent", "done": false}))
            );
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
    fn record_stage_error_requires_attempt() {
        with_sandbox(None, |sandbox| {
            let sf = seed(sandbox, "gr-test");
            let store =
                crate::executor::gremlin::discovery::required_for_fixture("gr-test").unwrap();
            stage_error_record(store.as_ref(), "other", "no attempt yet");
            let state_dir = sf.parent().unwrap();
            assert!(std::fs::read_dir(state_dir).unwrap().all(|e| {
                !e.unwrap()
                    .file_name()
                    .to_string_lossy()
                    .starts_with("bail_")
            }));

            let snapshot = store.read_checkpoint().expect("read fixture checkpoint");
            let mut candidate = snapshot.decode_object().expect("decode fixture checkpoint");
            candidate.insert("attempt".into(), Value::String("a1".into()));
            let bytes = serde_json::to_vec(&candidate).expect("encode fixture checkpoint");
            assert_eq!(
                store
                    .replace_checkpoint(snapshot.version(), &bytes)
                    .expect("seed fixture checkpoint"),
                CheckpointWrite::Applied
            );
            stage_error_record(store.as_ref(), "other", "boom");
            let bail = state_dir.join("bail_a1.json");
            assert!(bail.exists());
            let info = stage_error_current(store.as_ref()).unwrap();
            assert_eq!(info.get("class").unwrap().as_str(), Some("other"));
            assert_eq!(info.get("detail").unwrap().as_str(), Some("boom"));
            assert!(info.get("ts").unwrap().as_str().unwrap().len() > 20);

            // Second write must not clobber the existing bail file.
            stage_error_record(store.as_ref(), "security", "second");
            assert_eq!(
                stage_error_current(store.as_ref()).unwrap().get("class"),
                Some(&Value::String("other".into()))
            );
        });
    }

    #[test]
    fn record_stage_error_is_first_writer_wins_under_concurrency() {
        // Many threads race to write the same bail file; exactly one payload
        // must win and no temporary files may be left behind.
        with_sandbox(None, |sandbox| {
            let (sf, store) = seeded_attempt(sandbox);

            let handles: Vec<_> = (0..16)
                .map(|i| {
                    std::thread::spawn(move || {
                        let store =
                            crate::executor::gremlin::discovery::required_for_fixture("gr-test")
                                .unwrap();
                        stage_error_record(store.as_ref(), "other", &format!("writer-{i}"));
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
            let info = stage_error_current(store.as_ref()).unwrap();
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
            assert!(matches!(store.read_blob(name), Err(StateError::Other(_))));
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
        store
            .begin_initialization()
            .unwrap()
            .install(b"{}")
            .unwrap();
        let select = |attempt: &str| {
            let predecessor = store.read_checkpoint().unwrap().version().clone();
            assert_checkpoint_replaced(
                &store,
                &predecessor,
                &Map::from_iter([("attempt".into(), Value::from(attempt))]),
            );
        };
        select("A");
        stage_error_record(&store, "other", "A detail");
        select("B");
        assert!(stage_error_current(&store).is_none());
        stage_error_record(&store, "other", "B detail");
        assert_eq!(stage_error_current(&store).unwrap()["detail"], "B detail");
        assert_eq!(
            stage_error_read(&store, "A").unwrap().unwrap()["detail"],
            "A detail"
        );
        stage_error_clear(&store, "A").unwrap();
        stage_error_clear(&store, "A").unwrap();
        assert!(stage_error_read(&store, "A").unwrap().is_none());
        assert!(stage_error_current(&store).is_some());
        for corrupt in ["not json", "[]", "null", "42"] {
            marker_fixture::write_diagnostic_bytes(dir.path(), "B", corrupt.as_bytes()).unwrap();
            assert!(stage_error_read(&store, "B").is_err());
            assert!(stage_error_current(&store).is_none());
        }
        marker_fixture::replace_diagnostic_with_directory(dir.path(), "B").unwrap();
        assert!(stage_error_read(&store, "B").is_err());
        assert!(stage_error_read(&store, "../invalid").is_err());
        DiagnosticSlot::new("old")
            .publish_if_absent(&store, br#"{"detail":"historical"}"#)
            .unwrap();
        store.delete_blob("state.json").unwrap();
        assert_eq!(
            stage_error_read(&store, "old").unwrap().unwrap()["detail"],
            "historical"
        );
        let entries_before = directory_entries(dir.path());
        stage_error_record(&store, "other", "no state");
        assert_eq!(directory_entries(dir.path()), entries_before);
        assert!(stage_error_current(&store).is_none());
        assert!(stage_error_read(&store, "B").is_err());
        assert!(stage_error_read(&store, "missing").unwrap().is_none());
    }

    #[test]
    fn stage_error_keeps_non_string_values() {
        with_sandbox(None, |sandbox| {
            let (sf, store) = seeded_attempt(sandbox);
            let state_dir = sf.parent().unwrap();
            marker_fixture::write_diagnostic_bytes(
                state_dir,
                "a1",
                br#"{"class": "other", "detail": "boom", "count": 3, "nested": {"k": [1, null]}}"#,
            )
            .unwrap();
            let info = stage_error_current(store.as_ref()).unwrap();
            assert_eq!(info.get("count"), Some(&Value::from(3)));
            assert_eq!(
                info.get("nested"),
                Some(&serde_json::json!({"k": [1, null]}))
            );

            marker_fixture::write_diagnostic_bytes(state_dir, "a1", b"[1, 2]").unwrap();
            assert!(stage_error_current(store.as_ref()).is_none());
        });
    }

    #[test]
    fn create_preserves_initial_checkpoint_and_creates_artifacts() {
        with_sandbox(None, |sandbox| {
            let mut payload = Map::new();
            payload.insert("id".into(), Value::String("child".into()));
            payload.insert("definition_path".into(), Value::String("/p.yaml".into()));
            payload.insert("progress_history_complete".into(), Value::Bool(false));
            let store = create("child", &payload, false).unwrap();
            let raw = store.read_checkpoint().unwrap().decode_object().unwrap();
            assert_eq!(raw, payload);
            assert!(checkpoint_entry_present(store.as_ref()));
            assert!(store
                .try_exists("artifacts")
                .expect("look up artifacts entry"));
            let _ = sandbox;
        });
    }

    #[test]
    fn open_reads_existing_attempt() {
        with_sandbox(None, |sandbox| {
            let state_dir = sandbox.path().join("state").join("existing-0001");
            std::fs::create_dir_all(&state_dir).unwrap();
            std::fs::write(
                state_dir.join("state.json"),
                r#"{"id": "existing", "cursor": {"name": "done", "type": "done", "done": true}}"#,
            )
            .unwrap();
            let store =
                crate::executor::gremlin::discovery::required_for_fixture("existing").unwrap();
            let checkpoint = store
                .read_checkpoint()
                .expect("read existing checkpoint")
                .decode_object()
                .expect("decode existing checkpoint");
            assert_eq!(
                checkpoint.get("cursor"),
                Some(&serde_json::json!({"name": "done", "type": "done", "done": true}))
            );
            assert_eq!(store.state_uri_display(), state_dir.display().to_string());
            let _ = sandbox;
        });
    }

    #[test]
    fn clear_stage_error_removes_bail_file() {
        with_sandbox(None, |sandbox| {
            let (sf, store) = seeded_attempt(sandbox);
            stage_error_record(store.as_ref(), "other", "boom");
            let state_dir = sf.parent().unwrap();
            assert!(state_dir.join("bail_a1.json").exists());
            stage_error_clear(store.as_ref(), "a1").unwrap();
            assert!(!state_dir.join("bail_a1.json").exists());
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
        crate::executor::gremlin::publish_bytes(store, &uri, content.as_bytes())
            .await
            .unwrap()
    }

    #[tokio::test]
    async fn routine_reads_skip_history_replay() {
        let (tmp, _) = setup_registry();
        let store = FileSystemStateStore::from_path(tmp.path().to_owned());
        let output = tmp.path().join("override.bin");
        std::fs::write(&output, b"published override").unwrap();
        let binding = output.to_str().unwrap();
        let entry = serde_json::json!({"cursor":{"name":"earlier"},"outputs":{}});
        let mut state = serde_json::json!({
            "attempt":"current",
            "cursor":{"name":"current"},
            "published_outputs":{"artifact://out":binding}
        })
        .as_object()
        .unwrap()
        .clone();
        store
            .begin_initialization()
            .unwrap()
            .install(&serde_json::to_vec(&Map::new()).unwrap())
            .unwrap();
        let snapshot = store.read_checkpoint().unwrap();
        let append = prepare_history_append(&mut state, &entry).unwrap();
        assert_eq!(
            store
                .replace_checkpoint_with_append(
                    snapshot.version(),
                    &serde_json::to_vec(&state).unwrap(),
                    &append,
                )
                .unwrap(),
            CheckpointWrite::Applied
        );

        let before = history_replays.get();
        let reader = ArtifactReader::new(&store);
        assert_eq!(reader.data_uri("artifact://out").await.unwrap(), binding);
        assert_eq!(
            reader
                .bound_regular_files(&["artifact://out".into()])
                .await
                .unwrap(),
            std::collections::HashSet::from(["artifact://out".into()])
        );
        crate::executor::gremlin::assert_current_projection(&store);
        stage_error_record(&store, "other", "measured bail");
        assert_eq!(
            stage_error_current(&store).unwrap()["detail"],
            "measured bail"
        );
        assert_eq!(history_replays.get(), before);
        assert_eq!(
            materialize_history(&store)["progress_history"],
            serde_json::json!([entry])
        );
        assert_eq!(history_replays.get(), before + 1);
    }

    #[tokio::test]
    async fn bound_regular_files_uses_only_registered_files_without_writes() {
        let (tmp, artifacts) = setup_registry();
        let store = FileSystemStateStore::from_path(tmp.path().to_owned());
        let keys = [
            "nested/orphan",
            "marker",
            "deleted",
            "directory",
            "unbound",
            "inline",
        ]
        .map(|name| format!("artifact://{name}"));
        assert!(ArtifactReader::new(&store)
            .bound_regular_files(&keys)
            .await
            .unwrap()
            .is_empty());
        assert!(!store.registry_path().exists());
        let memory = memory_store::MemoryStore::default();
        for backing in [&store as &dyn StateStore, &memory as &dyn StateStore] {
            assert!(ArtifactReader::new(backing)
                .bound_regular_files(&[])
                .await
                .unwrap()
                .is_empty());
            let marker = tmp.path().join("non-default-marker");
            std::fs::write(&marker, []).unwrap();
            std::fs::write(artifacts.join("unbound"), []).unwrap();
            let deleted = tmp.path().join("deleted");
            std::fs::write(&deleted, []).unwrap();
            for (key, path) in keys[1..4]
                .iter()
                .zip([marker, deleted.clone(), artifacts.clone()])
            {
                crate::executor::gremlin::bind(backing, key, path.to_str().unwrap())
                    .await
                    .unwrap();
            }
            crate::executor::gremlin::bind(backing, &keys[5], "data:application/octet-stream,%00")
                .await
                .unwrap();
            std::fs::remove_file(deleted).unwrap();
            let before = std::fs::read(store.registry_path()).unwrap();
            assert_eq!(
                ArtifactReader::new(backing)
                    .bound_regular_files(&keys)
                    .await
                    .unwrap(),
                std::collections::HashSet::from([keys[1].clone()])
            );
            assert_eq!(std::fs::read(store.registry_path()).unwrap(), before);
            assert!(!artifacts.join("nested").exists());
        }
        let inline = "artifact://long-inline".to_string();
        crate::executor::gremlin::bind(
            &memory,
            &inline,
            &format!("data:application/octet-stream,{}", "%00".repeat(100)),
        )
        .await
        .unwrap();
        assert!(ArtifactReader::new(&memory)
            .bound_regular_files(&[inline])
            .await
            .unwrap()
            .is_empty());
    }

    #[tokio::test]
    async fn bound_regular_files_preserves_operational_errors() {
        let (tmp, _) = setup_registry();
        let store = FileSystemStateStore::from_path(tmp.path().to_owned());
        let keys = [
            "artifact://first".to_string(),
            "artifact://second".to_string(),
        ];
        // A self-referential symlink deterministically fails metadata lookup,
        // including when tests run with elevated filesystem permissions.
        let cyclic = tmp.path().join("cycle");
        std::os::unix::fs::symlink(&cyclic, &cyclic).unwrap();
        crate::executor::gremlin::bind(&store, &keys[1], cyclic.to_str().unwrap())
            .await
            .unwrap();
        assert!(ArtifactReader::new(&store)
            .bound_regular_files(&keys)
            .await
            .is_err());
        std::fs::write(store.registry_path(), "not json").unwrap();
        assert!(ArtifactReader::new(&store)
            .bound_regular_files(&keys)
            .await
            .is_err());
        assert!(ArtifactReader::new(&store).keys().await.is_empty()); // Recovery semantics of existing readers.
        std::fs::remove_file(store.registry_path()).unwrap();
        std::os::unix::fs::symlink("absent", store.registry_path()).unwrap();
        assert!(ArtifactReader::new(&store)
            .bound_regular_files(&keys)
            .await
            .is_err());
        drop(tmp);
        assert!(ArtifactReader::new(&store)
            .bound_regular_files(&keys)
            .await
            .is_err());
    }

    // --- FileSystemStateStore artifact tests ---

    #[tokio::test]
    async fn test_data_uri_unbound_raises_missing() {
        let (_tmp, artifact_dir) = setup_registry();
        let store = FileSystemStateStore::from_path(
            artifact_dir.parent().unwrap_or(&artifact_dir).to_path_buf(),
        );
        let err = ArtifactReader::new(&store)
            .data_uri("nonexistent")
            .await
            .unwrap_err();
        assert!(err.to_string().contains("nonexistent"));
    }

    #[tokio::test]
    async fn published_bytes_persist_and_roundtrip() {
        let (tmp, _) = setup_registry();
        let filesystem = FileSystemStateStore::from_path(tmp.path().to_owned());
        let memory = memory_store::MemoryStore::default();
        let uri = Uri::parse("artifact://foo.bin").unwrap();
        let key = "artifact://foo.bin";
        for store in [&filesystem as &dyn StateStore, &memory] {
            for bytes in [&[0x00, 0xFF, 0x41][..], &[][..], &[0xFE, 0x25][..]] {
                let binding = crate::executor::gremlin::publish_bytes(store, &uri, bytes)
                    .await
                    .unwrap();
                assert_eq!(
                    ArtifactReader::new(store).data_uri(key).await.unwrap(),
                    binding
                );
                assert_eq!(
                    ArtifactReader::new(store)
                        .read_bound_bytes(key)
                        .await
                        .unwrap(),
                    bytes
                );
            }
        }
        let path = ArtifactReader::new(&filesystem)
            .data_uri(key)
            .await
            .unwrap();
        assert!(path.contains("foo.bin"));
        assert_eq!(std::fs::read(&path).unwrap(), [0xFE, 0x25]);
        let reopened = FileSystemStateStore::from_path(tmp.path().to_owned());
        assert_eq!(
            ArtifactReader::new(&reopened).data_uri(key).await.unwrap(),
            path
        );
        assert_eq!(
            ArtifactReader::new(&reopened)
                .read_bound_bytes(key)
                .await
                .unwrap(),
            [0xFE, 0x25]
        );
    }

    #[tokio::test]
    async fn test_commit_idempotent_same_path() {
        async fn scenario(store: &dyn StateStore) {
            use crate::executor::gremlin::{bind, publish_bytes};
            let hidden = "artifact://hidden";
            let overridden = "artifact://override";
            bind(store, hidden, "opaque:original").await.unwrap();
            bind(store, overridden, "opaque:base").await.unwrap();
            bind(store, "artifact://unrelated", "opaque:retained")
                .await
                .unwrap();
            let checkpoint = store.read_checkpoint().unwrap();
            let mut state = checkpoint.decode_object().unwrap();
            state.insert("unrelated".into(), serde_json::json!({"preserved": true}));
            state.insert(
                OUTPUTS.into(),
                serde_json::json!({
                    (hidden): null, (overridden): "opaque:override", "artifact://ignored": 17
                }),
            );
            assert_checkpoint_replaced(store, checkpoint.version(), &state);

            bind(store, overridden, "opaque:override").await.unwrap();
            let base: HashMap<String, String> =
                serde_json::from_slice(&store.read_blob(blob_names::REGISTRY).unwrap()).unwrap();
            assert_eq!(base[overridden], "opaque:override");
            assert!(!base.contains_key(hidden));

            let snapshot = store.read_checkpoint().unwrap();
            let mut tombstoned = snapshot.decode_object().unwrap();
            tombstoned[OUTPUTS][hidden] = Value::Null;
            assert_checkpoint_replaced(store, snapshot.version(), &tombstoned);
            let uri = Uri::parse(hidden).unwrap();
            let placed = publish_bytes(store, &uri, b"\0\xff").await.unwrap();
            bind(store, hidden, &placed).await.unwrap();
            let error = bind(store, hidden, "opaque:conflicting").await.unwrap_err();
            assert!(error.to_string().contains("duplicate artifact"));
            assert!(error.to_string().contains(hidden));
            bind(store, "artifact://new", "opaque:new").await.unwrap();
            let base: HashMap<String, String> =
                serde_json::from_slice(&store.read_blob(blob_names::REGISTRY).unwrap()).unwrap();
            assert_eq!(base[hidden], placed);
            assert_eq!(base["artifact://unrelated"], "opaque:retained");
            assert_eq!(base["artifact://new"], "opaque:new");
            let raw = store.read_checkpoint().unwrap().decode_object().unwrap();
            assert_eq!(raw["unrelated"], state["unrelated"]);
            assert_eq!(raw[OUTPUTS][hidden], placed);
            assert_eq!(raw[OUTPUTS][overridden], "opaque:override");
            assert!(raw[OUTPUTS]["artifact://ignored"].is_null());
            assert!(!raw[OUTPUTS]
                .as_object()
                .unwrap()
                .contains_key("artifact://new"));
            assert_eq!(
                ArtifactReader::new(store)
                    .read_bound_bytes(hidden)
                    .await
                    .unwrap(),
                b"\0\xff"
            );
        }
        let (tmp, _) = setup_registry();
        let filesystem = FileSystemStateStore::from_path(tmp.path().to_owned());
        filesystem
            .begin_initialization()
            .unwrap()
            .install(b"{}")
            .unwrap();
        scenario(&filesystem).await;
        scenario(&memory_store::MemoryStore::default()).await;
    }

    #[tokio::test]
    async fn commit_rejects_unreadable_binding_snapshots() {
        for case in [
            "malformed registry",
            "malformed checkpoint",
            "dangling registry",
        ] {
            let (tmp, _) = setup_registry();
            let store = FileSystemStateStore::from_path(tmp.path().to_owned());
            let registry = store.registry_path();
            let checkpoint = store.state_file();
            std::fs::write(&registry, br#"{"artifact://existing":"https://base"}"#).unwrap();
            std::fs::write(
                &checkpoint,
                br#"{"published_outputs":{"artifact://existing":"https://override"}}"#,
            )
            .unwrap();
            match case {
                "malformed registry" => std::fs::write(&registry, b"{").unwrap(),
                "malformed checkpoint" => std::fs::write(&checkpoint, b"{").unwrap(),
                "dangling registry" => {
                    std::fs::remove_file(&registry).unwrap();
                    std::os::unix::fs::symlink("missing-registry", &registry).unwrap();
                }
                _ => unreachable!(),
            }
            let registry_before = if case == "dangling registry" {
                None
            } else {
                Some(std::fs::read(&registry).unwrap())
            };
            let link_before = std::fs::read_link(&registry).ok();
            let checkpoint_before = std::fs::read(&checkpoint).unwrap();

            assert!(
                crate::executor::gremlin::bind(&store, "artifact://new", "https://new")
                    .await
                    .is_err(),
                "{case}"
            );

            if let Some(bytes) = registry_before {
                assert_eq!(std::fs::read(&registry).unwrap(), bytes, "{case}");
            }
            assert_eq!(std::fs::read_link(&registry).ok(), link_before, "{case}");
            assert_eq!(
                std::fs::read(&checkpoint).unwrap(),
                checkpoint_before,
                "{case}"
            );
        }
    }

    #[tokio::test]
    async fn test_commit_with_missing_file_succeeds() {
        let (tmp, artifact_dir) = setup_registry();
        let state_dir = artifact_dir.parent().unwrap_or(&artifact_dir).to_path_buf();
        let store = FileSystemStateStore::from_path(state_dir);
        let missing = tmp.path().join("does-not-exist.txt");
        // Opaque fixture bindings do not require a payload to exist.
        crate::executor::gremlin::bind(&store, "artifact://gone.txt", &missing.to_string_lossy())
            .await
            .unwrap();
        assert!(ArtifactReader::new(&store)
            .data_uri("artifact://gone.txt")
            .await
            .is_ok());
    }

    #[test]
    fn reused_child_reconciles_complete_binding_replacement() {
        with_sandbox(None, |sandbox| {
            tokio::runtime::Runtime::new().unwrap().block_on(async {
                use crate::executor::gremlin::{bind, prepare_binding_namespace};
                seed(sandbox, "gr-seed-parent");
                seed(sandbox, "gr-seed-child");
                let parent =
                    crate::executor::gremlin::discovery::required_for_fixture("gr-seed-parent")
                        .unwrap();
                let child =
                    crate::executor::gremlin::discovery::required_for_fixture("gr-seed-child")
                        .unwrap();
                for (key, value) in [
                    ("changed", "old"),
                    ("retained", "keep"),
                    ("omitted", "gone"),
                ] {
                    bind(child.as_ref(), key, value).await.unwrap();
                }
                let stale: HashMap<String, String> =
                    serde_json::from_slice(&child.read_blob(blob_names::REGISTRY).unwrap())
                        .unwrap();
                let snapshot = child.read_checkpoint().unwrap();
                let mut checkpoint = snapshot.decode_object().unwrap();
                checkpoint.insert("unrelated".into(), serde_json::json!([1, 2]));
                checkpoint.insert(
                    OUTPUTS.into(),
                    serde_json::json!({
                        "changed": "old override", "retained": "keep", "omitted": "gone"
                    }),
                );
                assert_checkpoint_replaced(child.as_ref(), snapshot.version(), &checkpoint);
                for (key, value) in [("changed", "new"), ("retained", "keep"), ("added", "fresh")] {
                    bind(parent.as_ref(), key, value).await.unwrap();
                }
                let prepared = prepare_binding_namespace(parent.as_ref(), "gr-seed-child")
                    .await
                    .unwrap();
                let reopened =
                    crate::executor::gremlin::discovery::required_for_fixture("gr-seed-child")
                        .unwrap();
                let base: HashMap<String, String> =
                    serde_json::from_slice(&reopened.read_blob(blob_names::REGISTRY).unwrap())
                        .unwrap();
                assert_eq!(
                    base,
                    HashMap::from([
                        ("changed".into(), "new".into()),
                        ("retained".into(), "keep".into()),
                        ("added".into(), "fresh".into())
                    ])
                );
                let raw = reopened.read_checkpoint().unwrap().decode_object().unwrap();
                assert_eq!(raw["unrelated"], checkpoint["unrelated"]);
                assert_eq!(raw[OUTPUTS]["changed"], "new");
                assert_eq!(raw[OUTPUTS]["retained"], "keep");
                assert!(raw[OUTPUTS]["omitted"].is_null());
                assert!(!raw[OUTPUTS].as_object().unwrap().contains_key("added"));
                let mut stale = stale;
                merge_outputs(&raw, &mut stale);
                assert_eq!(stale["changed"], "new");
                assert!(!stale.contains_key("omitted"));
                bind(reopened.as_ref(), "added", "fresh").await.unwrap();
                let after = reopened.read_checkpoint().unwrap().decode_object().unwrap();
                assert!(after[OUTPUTS]["omitted"].is_null());
                drop(prepared);
            });
        });
    }

    #[tokio::test]
    async fn published_file_preserves_payload_and_permissions() {
        let (tmp, _) = setup_registry();
        let filesystem = FileSystemStateStore::from_path(tmp.path().to_owned());
        let memory = memory_store::MemoryStore::default();
        let src = tmp.path().join("src.bin");
        let bytes = [0x00, 0xFF, 0x41, 0x25];
        let uri = Uri::parse("artifact://dst.bin").unwrap();
        let key = "artifact://dst.bin";
        for (store, _is_filesystem) in [
            (&filesystem as &dyn StateStore, true),
            (&memory as &dyn StateStore, false),
        ] {
            let output = tempfile::tempdir().unwrap();
            let destination = output.path().join("export.bin");
            assert!(!ArtifactReader::new(store)
                .copy_bound_to(key, &destination)
                .await
                .unwrap());
            assert!(!destination.exists());
            std::fs::write(&src, bytes).unwrap();
            #[cfg(unix)]
            {
                use std::os::unix::fs::PermissionsExt;
                std::fs::set_permissions(&src, std::fs::Permissions::from_mode(0o755)).unwrap();
            }
            let binding = crate::executor::gremlin::publish_file(store, &uri, &src)
                .await
                .unwrap();
            std::fs::remove_file(&src).unwrap();
            assert_eq!(
                ArtifactReader::new(store).data_uri(key).await.unwrap(),
                binding
            );
            assert_eq!(
                ArtifactReader::new(store)
                    .read_bound_bytes(key)
                    .await
                    .unwrap(),
                bytes
            );
            assert!(ArtifactReader::new(store)
                .copy_bound_to(key, &destination)
                .await
                .unwrap());
            assert_eq!(std::fs::read(&destination).unwrap(), bytes);
            #[cfg(unix)]
            if _is_filesystem {
                use std::os::unix::fs::PermissionsExt;
                assert_eq!(
                    std::fs::metadata(&destination)
                        .unwrap()
                        .permissions()
                        .mode()
                        & 0o111,
                    0o111
                );
            }
        }
        let path = ArtifactReader::new(&filesystem)
            .data_uri(key)
            .await
            .unwrap();
        assert!(path.contains("dst.bin"));
        assert_eq!(std::fs::read(path).unwrap(), bytes);
    }

    #[tokio::test]
    async fn test_path_escape_prevention() {
        let (_tmp, artifact_dir) = setup_registry();
        let state_dir = artifact_dir.parent().unwrap_or(&artifact_dir).to_path_buf();
        let store = FileSystemStateStore::from_path(state_dir);
        let uri = Uri::new("artifact".to_string(), "../bad.txt".to_string());
        assert!(
            crate::executor::gremlin::publish_bytes(&store, &uri, b"payload")
                .await
                .is_err()
        );
    }

    #[tokio::test]
    async fn test_content_with_json_path() {
        let (tmp, _) = setup_registry();
        let filesystem = FileSystemStateStore::from_path(tmp.path().to_owned());
        let memory = memory_store::MemoryStore::default();
        let source = tmp.path().join("source.json");
        std::fs::write(&source, r#"{"a":{"b":"c"}}"#).unwrap();
        for store in [&filesystem as &dyn StateStore, &memory] {
            crate::executor::gremlin::bind(store, "artifact://data.json", source.to_str().unwrap())
                .await
                .unwrap();
            assert_eq!(
                contracts::ArtifactRead::content(
                    &ArtifactReader::new(store),
                    "artifact://data.json",
                    Some("a.b")
                )
                .await
                .unwrap(),
                "c"
            );
        }
    }

    #[tokio::test]
    async fn test_content_reads_file_containing_uri_text() {
        let (_tmp, artifact_dir) = setup_registry();
        let state_dir = artifact_dir.parent().unwrap_or(&artifact_dir).to_path_buf();
        let store = FileSystemStateStore::from_path(state_dir);
        write_file(&store, "range", "git://range/abc..def").await;
        assert_eq!(
            contracts::ArtifactRead::content(
                &ArtifactReader::new(&store),
                "artifact://range",
                None
            )
            .await
            .unwrap(),
            "git://range/abc..def",
        );
    }

    #[tokio::test]
    async fn test_is_registered_true_after_file_deleted() {
        let (_tmp, artifact_dir) = setup_registry();
        let state_dir = artifact_dir.parent().unwrap_or(&artifact_dir).to_path_buf();
        let store = FileSystemStateStore::from_path(state_dir);
        let path = write_file(&store, "dead.txt", "data").await;
        assert!(ArtifactReader::new(&store)
            .data_uri("artifact://dead.txt")
            .await
            .is_ok());
        std::fs::remove_file(&path).unwrap();
        assert!(ArtifactReader::new(&store)
            .data_uri("artifact://dead.txt")
            .await
            .is_ok());
    }

    #[tokio::test]
    async fn test_keys_returns_registered_keys() {
        let (_tmp, artifact_dir) = setup_registry();
        let state_dir = artifact_dir.parent().unwrap_or(&artifact_dir).to_path_buf();
        let store = FileSystemStateStore::from_path(state_dir);
        write_file(&store, "a", "").await;
        write_file(&store, "b", "").await;
        let mut keys = ArtifactReader::new(&store).keys().await;
        keys.sort();
        assert_eq!(keys, vec!["artifact://a", "artifact://b"]);
    }

    // --- checkout tests ---

    #[tokio::test]
    async fn test_filesystem_and_memory_checkout_cases() {
        use crate::executor::checkout::Checkout;
        use contracts::ArtifactRead;

        let files = [
            ("a", &b"\0\xffcontent-a"[..]),
            ("b", &b"content-b\x80"[..]),
            ("c", &b"\xfecontent-c\0"[..]),
        ];
        for (name, selected) in [
            ("exact", vec!["a", "b", "c"]),
            ("subset", vec!["a", "c"]),
            ("empty_keys", vec![]),
        ] {
            let (_tmp, artifact_dir) = setup_registry();
            let filesystem =
                FileSystemStateStore::from_path(artifact_dir.parent().unwrap().to_path_buf());
            let memory = memory_store::MemoryStore::default();
            for store in [&filesystem as &dyn StateStore, &memory as &dyn StateStore] {
                for (key, bytes) in files {
                    crate::executor::gremlin::publish_bytes(
                        store,
                        &Uri::parse(&format!("artifact://{key}")).unwrap(),
                        bytes,
                    )
                    .await
                    .unwrap();
                }
                let keys: Vec<_> = selected
                    .iter()
                    .map(|key| format!("artifact://{key}"))
                    .collect();
                let mut checkout = Checkout::new(&ArtifactReader::new(store), &keys)
                    .await
                    .unwrap();
                let mut actual = checkout.keys().await;
                actual.sort();
                assert_eq!(actual, keys, "{name}: exact selected registrations");
                for (key, bytes) in files {
                    let uri = format!("artifact://{key}");
                    assert_eq!(
                        checkout.data_uri(&uri).await.is_ok(),
                        selected.contains(&key),
                        "{name}: registration {key}"
                    );
                    if selected.contains(&key) {
                        let path = checkout.localized_file(&uri).await.unwrap();
                        assert_eq!(
                            std::fs::read(&path).unwrap(),
                            bytes,
                            "{name}: binary content {key}"
                        );
                        assert!(path
                            .starts_with(std::fs::canonicalize(checkout.artifact_dir()).unwrap()));
                        std::fs::write(path, b"changed locally").unwrap();
                        assert_eq!(
                            ArtifactReader::new(store)
                                .read_bound_bytes(&uri)
                                .await
                                .unwrap(),
                            bytes,
                            "{name}: source isolation {key}"
                        );
                    } else {
                        assert!(checkout.localized_file(&uri).await.is_err());
                        assert!(checkout
                            .path_for_uri(&Uri::parse(&uri).unwrap())
                            .await
                            .is_err());
                    }
                }
                let denied = Uri::parse("artifact://unselected-output").unwrap();
                assert!(checkout.path_for_uri(&denied).await.is_err());
                let output = checkout.artifact_dir().join("unselected-output");
                std::fs::write(&output, b"output").unwrap();
                assert!(checkout
                    .commit(&denied.to_string(), output.to_str().unwrap())
                    .await
                    .is_err());
                assert!(checkout.data_uri(&denied.to_string()).await.is_err());
                assert!(ArtifactReader::new(store)
                    .data_uri(&denied.to_string())
                    .await
                    .is_err());
                let mut after = checkout.keys().await;
                after.sort();
                assert_eq!(
                    after, keys,
                    "{name}: denied output leaves registrations unchanged"
                );
                assert_ne!(
                    checkout.artifact_dir(),
                    filesystem.artifact_dir(),
                    "{name}: different directory"
                );
                assert!(
                    !checkout
                        .artifact_dir()
                        .starts_with(filesystem.artifact_dir()),
                    "{name}: isolated directory"
                );
            }
        }
    }

    #[test]
    fn prepared_binding_namespace_owns_bindings_and_accepts_caller_checkpoint() {
        with_sandbox(None, |sandbox| {
            tokio::runtime::Runtime::new().unwrap().block_on(async {
                let parent_state = seed(sandbox, "gr-binding-parent");
                let filesystem =
                    FileSystemStateStore::from_path(parent_state.parent().unwrap().to_path_buf());
                let memory = memory_store::MemoryStore::default();
                for source in [&filesystem as &dyn StateStore, &memory as &dyn StateStore] {
                    let uri = Uri::parse("artifact://payload.bin").unwrap();
                    let original = b"\0\xfforiginal\x80";
                    let binary = crate::executor::gremlin::publish_bytes(source, &uri, original)
                        .await
                        .unwrap();
                    for key in [
                        "artifact://removed",
                        "artifact://override",
                        "artifact://ignored",
                    ] {
                        crate::executor::gremlin::bind(source, key, "opaque:base")
                            .await
                            .unwrap();
                    }
                    crate::executor::gremlin::bind(source, "artifact://opaque", "opaque:value")
                        .await
                        .unwrap();
                    let reader = ArtifactReader::new(source);
                    let mut expected = HashMap::from([
                        (uri.to_string(), binary),
                        ("artifact://removed".into(), "opaque:base".into()),
                        ("artifact://override".into(), "opaque:base".into()),
                        ("artifact://ignored".into(), "opaque:base".into()),
                        ("artifact://opaque".into(), "opaque:value".into()),
                    ]);
                    assert_eq!(reader.read_bindings().await.unwrap(), expected);
                    assert_eq!(
                        reader
                            .keys()
                            .await
                            .into_iter()
                            .collect::<std::collections::HashSet<_>>(),
                        expected.keys().cloned().collect()
                    );
                    assert_eq!(
                        reader.data_uri("artifact://override").await.unwrap(),
                        expected["artifact://override"]
                    );
                    let predecessor = source.read_checkpoint().unwrap().version().clone();
                    assert_checkpoint_replaced(
                        source,
                        &predecessor,
                        serde_json::json!({"published_outputs": {
                            "artifact://removed": null,
                            "artifact://override": "opaque:override",
                            "artifact://ignored": 42
                        }})
                        .as_object()
                        .unwrap(),
                    );
                    expected.remove("artifact://removed");
                    expected.insert("artifact://override".into(), "opaque:override".into());
                    assert_eq!(reader.read_bindings().await.unwrap(), expected);
                    assert_eq!(
                        reader
                            .keys()
                            .await
                            .into_iter()
                            .collect::<std::collections::HashSet<_>>(),
                        expected.keys().cloned().collect()
                    );
                    assert_eq!(
                        reader.data_uri("artifact://override").await.unwrap(),
                        expected["artifact://override"]
                    );
                    for name in ["a..b", "a."] {
                        drop(
                            source
                                .observe_binding_source(name, "discard-me")
                                .await
                                .unwrap(),
                        );
                    }
                    let destination = crate::executor::gremlin::prepare_binding_namespace(
                        source,
                        "gr-binding-child",
                    )
                    .await
                    .unwrap();
                    crate::executor::gremlin::publish_bytes(source, &uri, b"changed source")
                        .await
                        .unwrap();
                    assert_eq!(
                        ArtifactReader::new(destination.as_ref())
                            .read_bound_bytes(&uri.to_string())
                            .await
                            .unwrap(),
                        original
                    );
                    assert_eq!(
                        ArtifactReader::new(destination.as_ref())
                            .data_uri("artifact://opaque")
                            .await
                            .unwrap(),
                        "opaque:value"
                    );
                    assert_eq!(
                        ArtifactReader::new(destination.as_ref())
                            .read_bindings()
                            .await
                            .unwrap(),
                        HashMap::from([
                            (
                                uri.to_string(),
                                ArtifactReader::new(destination.as_ref())
                                    .data_uri(&uri.to_string())
                                    .await
                                    .unwrap(),
                            ),
                            ("artifact://opaque".into(), "opaque:value".into()),
                            ("artifact://override".into(), "opaque:override".into()),
                            ("artifact://ignored".into(), "opaque:base".into()),
                        ])
                    );
                    let checkpoint =
                        serde_json::json!({"id": "caller-chosen", "custom": [1, 2, 3]});
                    let initialization = destination.begin_initialization().unwrap();
                    assert!(matches!(
                        initialization.read_checkpoint(),
                        Err(StateError::Io(error))
                            if error.kind() == std::io::ErrorKind::NotFound
                    ));
                    initialization
                        .install(&serde_json::to_vec(&checkpoint).unwrap())
                        .unwrap();
                    let initialization = destination.begin_initialization().unwrap();
                    let first = initialization.read_checkpoint().unwrap();
                    let mut expected = first.decode_object().unwrap();
                    assert_eq!(expected, checkpoint.as_object().unwrap().clone());
                    expected.insert("protected".into(), serde_json::json!({"next": true}));
                    let mut bytes = serde_json::to_vec_pretty(&expected).unwrap();
                    bytes.push(b'\n');
                    initialization.install(&bytes).unwrap();
                    let destination: Box<dyn StateStore + Send + Sync> = destination;
                    let installed = destination.read_checkpoint().unwrap();
                    assert_eq!(installed.bytes(), bytes);
                    assert_eq!(installed.decode_object().unwrap(), expected);
                    assert_eq!(
                        destination
                            .replace_checkpoint(first.version(), first.bytes())
                            .unwrap(),
                        CheckpointWrite::Conflict
                    );
                    assert_eq!(destination.read_checkpoint().unwrap().bytes(), bytes);
                }
            });
        });
    }

    // --- artifact_dir tests ---

    #[test]
    fn prepared_namespace_keeps_aliased_bindings_with_copied_payloads() {
        with_sandbox(None, |sandbox| {
            tokio::runtime::Runtime::new().unwrap().block_on(async {
                let parent_state = seed(sandbox, "gr-aliased-parent");
                let alias = sandbox.path().join("parent-alias");
                std::os::unix::fs::symlink(parent_state.parent().unwrap(), &alias).unwrap();
                let parent = FileSystemStateStore::from_path(alias.clone());
                let uri = Uri::parse("artifact://nested/payload.bin").unwrap();
                let original = b"\0\xffinherited\x80bytes";
                crate::executor::gremlin::publish_bytes(&parent, &uri, original)
                    .await
                    .unwrap();
                let configured = alias.join("artifacts/nested/.//payload.bin");
                crate::executor::gremlin::bind(
                    &parent,
                    "artifact://alias",
                    configured.to_str().unwrap(),
                )
                .await
                .unwrap();
                let external = alias.join("artifacts-sibling/external.bin");
                std::fs::create_dir_all(external.parent().unwrap()).unwrap();
                let external_bytes = b"external\0\xfe";
                std::fs::write(&external, external_bytes).unwrap();
                crate::executor::gremlin::bind(
                    &parent,
                    "artifact://external",
                    external.to_str().unwrap(),
                )
                .await
                .unwrap();

                let child = crate::executor::gremlin::prepare_binding_namespace(
                    &parent,
                    "gr-aliased-child",
                )
                .await
                .unwrap();
                crate::executor::gremlin::publish_bytes(&parent, &uri, b"changed parent")
                    .await
                    .unwrap();
                for key in [uri.to_string(), "artifact://alias".into()] {
                    assert_eq!(
                        ArtifactReader::new(child.as_ref())
                            .read_bound_bytes(&key)
                            .await
                            .unwrap(),
                        original
                    );
                }
                assert_eq!(
                    ArtifactReader::new(child.as_ref())
                        .data_uri(&uri.to_string())
                        .await
                        .unwrap(),
                    ArtifactReader::new(child.as_ref())
                        .data_uri("artifact://alias")
                        .await
                        .unwrap()
                );
                assert_eq!(
                    ArtifactReader::new(child.as_ref())
                        .read_bound_bytes("artifact://external")
                        .await
                        .unwrap(),
                    external_bytes
                );
                assert_eq!(
                    ArtifactReader::new(child.as_ref())
                        .data_uri("artifact://external")
                        .await
                        .unwrap(),
                    external.to_str().unwrap()
                );
            });
        });
    }

    #[test]
    fn failed_self_copy_preserves_source_through_state_store() {
        with_sandbox(None, |_| {
            tokio::runtime::Runtime::new().unwrap().block_on(async {
                let id = "gr-self-fork";
                let initial = [("id".into(), Value::String(id.into()))]
                    .into_iter()
                    .collect();
                let store: Box<dyn StateStore + Send + Sync> =
                    Box::new(FileSystemStateStore::create(id, &initial, false).unwrap());
                crate::executor::gremlin::publication::initialize(
                    store.as_ref(),
                    b"original definition",
                )
                .unwrap();
                let uri = Uri::new("artifact".into(), "kept".into());
                crate::executor::gremlin::publish_bytes(store.as_ref(), &uri, b"preserved")
                    .await
                    .unwrap();
                let snapshot = store.read_checkpoint().expect("read terminal checkpoint");
                let mut candidate = snapshot
                    .decode_object()
                    .expect("decode terminal checkpoint");
                candidate.insert("status".into(), Value::from("done"));
                candidate.insert("exit_code".into(), Value::from(0));
                let bytes = serde_json::to_vec(&candidate).expect("encode terminal checkpoint");
                assert_eq!(
                    store
                        .replace_checkpoint(snapshot.version(), &bytes)
                        .expect("seed terminal checkpoint"),
                    CheckpointWrite::Applied
                );
                assert!(MarkerSlot::SLOT_0
                    .publish_if_absent(store.as_ref(), b"")
                    .unwrap());
                let before = materialize_history(store.as_ref());
                let mut names = store.list_blobs("").unwrap();
                names.sort();
                let blobs: Vec<_> = names
                    .iter()
                    .map(|name| (name.clone(), store.read_blob(name).unwrap()))
                    .collect();

                crate::executor::gremlin::prepare_binding_namespace(store.as_ref(), id)
                    .await
                    .unwrap_err();
                assert_eq!(materialize_history(store.as_ref()), before);
                let mut after_names = store.list_blobs("").unwrap();
                after_names.sort();
                assert_eq!(after_names, names);
                for (name, bytes) in blobs {
                    assert_eq!(store.read_blob(&name).unwrap(), bytes, "{name}");
                }
                assert_eq!(
                    contracts::ArtifactRead::content(
                        &ArtifactReader::new(store.as_ref()),
                        "artifact://kept",
                        None
                    )
                    .await
                    .unwrap(),
                    "preserved"
                );
                let reopened: Box<dyn StateStore + Send + Sync> =
                    Box::new(fixture_disk_store(id).unwrap());
                assert_eq!(materialize_history(reopened.as_ref()), before);
                assert_eq!(
                    contracts::ArtifactRead::content(
                        &ArtifactReader::new(reopened.as_ref()),
                        "artifact://kept",
                        None
                    )
                    .await
                    .unwrap(),
                    "preserved"
                );
            });
        });
    }

    #[test]
    fn successor_success_cases() {
        let cases = [
            ("preserved_keys", "gr-fork", "build", "review"),
            ("non_hyphenated_id", "mygremlin", "first", "second"),
        ];
        for (name, id, initial_stage, target_stage) in cases {
            with_sandbox(None, |sandbox| {
                let rt = tokio::runtime::Runtime::new().unwrap();
                let (store, source, mut prepared, companions) = rt.block_on(async {
                    let mut initial = Map::new();
                    initial.insert("id".into(), Value::String(id.into()));
                    initial.insert(
                        "cursor".into(),
                        serde_json::json!({"name": initial_stage, "type": "agent", "done": false}),
                    );
                    initial.insert("status".into(), Value::String("stopped".into()));
                    let store = FileSystemStateStore::create(id, &initial, false).unwrap();

                    if name == "preserved_keys" {
                        let snapshot = store.read_checkpoint().expect("read fork checkpoint");
                        let mut candidate =
                            snapshot.decode_object().expect("decode fork checkpoint");
                        candidate.insert(
                            ACTIVE_INVOCATIONS.into(),
                            serde_json::json!({
                                "parent": {"stage": "build", "stage_type": "agent"}
                            }),
                        );
                        let bytes = serde_json::to_vec(&candidate).expect("encode fork checkpoint");
                        assert_eq!(
                            store
                                .replace_checkpoint(snapshot.version(), &bytes)
                                .expect("seed fork checkpoint"),
                            CheckpointWrite::Applied
                        );
                    }

                    let uri_a = Uri::new("artifact".into(), "a".into());
                    let uri_b = Uri::new("artifact".into(), "b".into());
                    crate::executor::gremlin::publish_bytes(&store, &uri_a, b"A")
                        .await
                        .unwrap();
                    crate::executor::gremlin::publish_bytes(&store, &uri_b, b"B")
                        .await
                        .unwrap();

                    let source = materialize_history(&store);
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
                            source
                                .get(ACTIVE_INVOCATIONS)
                                .filter(|invocations| !invocations.is_null())
                                .expect("source must contain preserved invocations")
                                .clone(),
                        );
                    }

                    let (prepared, companions) =
                        crate::executor::gremlin::prepare_rewind_destination(
                            &source, &rewind, None,
                        )
                        .unwrap();
                    (store, source, prepared, companions)
                });

                if name == "preserved_keys" {
                    use super::durable::{with_replace_probe, ReplaceFault};

                    prepared = [b" \n\t".as_slice(), &prepared, b"\r\n "].concat();
                    let siblings = || {
                        std::fs::read_dir(store.root_dir().parent().unwrap())
                            .unwrap()
                            .map(|entry| entry.unwrap().file_name())
                            .collect::<std::collections::BTreeSet<_>>()
                    };
                    let before = siblings();
                    let checkpoint = prepared.clone();
                    let result = with_replace_probe(
                        Box::new(move |path, point| {
                            let hidden = path.parent().unwrap().file_name().unwrap();
                            if path.file_name().unwrap() == "state.json"
                                && hidden.to_string_lossy().starts_with(".fork-to-stage-")
                                && point == ReplaceFault::BeforeDirectorySync
                            {
                                assert_eq!(std::fs::read(path).unwrap(), checkpoint);
                                return Err(StateError::Other(
                                    "injected hidden checkpoint directory sync failure".into(),
                                ));
                            }
                            Ok(())
                        }),
                        || {
                            rt.block_on(crate::executor::gremlin::publish_rewind(
                                &store,
                                &source,
                                &["artifact://a".to_string()],
                                &prepared,
                                &companions,
                            ))
                        },
                    );
                    let error = result.expect_err("hidden checkpoint sync must fail");
                    assert!(error
                        .to_string()
                        .contains("injected hidden checkpoint directory sync failure"));
                    let reopened = fixture_disk_store(id).unwrap();
                    assert_eq!(reopened.root_dir(), store.root_dir());
                    assert_eq!(materialize_history(&reopened), source);
                    assert_eq!(siblings(), before, "no attempt or staging entry leaked");
                }

                rt.block_on(async {
                    let forked = crate::executor::gremlin::publish_rewind(
                        &store,
                        &source,
                        &["artifact://a".to_string()],
                        &prepared,
                        &companions,
                    )
                    .await
                    .unwrap();

                    if name == "preserved_keys" {
                        assert_eq!(forked.read_checkpoint().unwrap().bytes(), prepared);
                    }
                    let expected = format!("{id}-0002");
                    assert!(
                        forked.state_uri_display().ends_with(&expected),
                        "{name}: next attempt"
                    );
                    let child = forked
                        .read_checkpoint()
                        .expect("read published child checkpoint")
                        .decode_object()
                        .expect("decode published child checkpoint");
                    assert_eq!(
                        child.get("cursor"),
                        Some(&serde_json::json!({"name": target_stage, "type": "agent", "done": false})),
                        "{name}: cursor"
                    );
                    let parent = store
                        .read_checkpoint()
                        .expect("read original parent checkpoint")
                        .decode_object()
                        .expect("decode original parent checkpoint");
                    assert!(
                        child.get("status").is_none_or(Value::is_null),
                        "{name}: status"
                    );
                    assert!(
                        child.get("parallel_attempts").is_none_or(Value::is_null),
                        "{name}: parallel attempts"
                    );
                    assert!(
                        child.get(ACTIVE_INVOCATIONS).is_none_or(Value::is_null),
                        "{name}: child invocations"
                    );
                    assert_eq!(
                        parent
                            .get(ACTIVE_INVOCATIONS)
                            .is_some_and(|value| !value.is_null()),
                        name == "preserved_keys",
                        "{name}: parent invocations"
                    );
                    assert_eq!(
                        ArtifactReader::new(forked.as_ref()).keys().await,
                        vec!["artifact://a".to_string()],
                        "{name}: keys"
                    );
                    assert_eq!(
                        contracts::ArtifactRead::content(&ArtifactReader::new(forked.as_ref()), "artifact://a", None)
                            .await
                            .unwrap(),
                        "A",
                        "{name}: content"
                    );
                    assert!(
                        ArtifactReader::new(forked.as_ref()).data_uri("artifact://b").await.is_err(),
                        "{name}: excluded key"
                    );
                    let reopened = fixture_disk_store(id).unwrap();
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
    fn successor_replaces_definition_without_changing_parent() {
        with_sandbox(None, |_| {
            tokio::runtime::Runtime::new().unwrap().block_on(async {
                let mut initial = Map::new();
                initial.insert("id".into(), Value::String("gr-definition".into()));
                let store = FileSystemStateStore::create("gr-definition", &initial, false).unwrap();
                let original = b"{\"name\":\"parent\"}";
                let replacement = b"{\"name\":\"replacement\"}";
                let companion_bytes = [
                    (contracts::RUN_LOG_BLOB, b"\0\xfflog\x80bytes".as_slice()),
                    (
                        contracts::TOKEN_USAGE_JSONL,
                        b"\xfeusage\0rows\n\x81".as_slice(),
                    ),
                ];
                for (name, bytes) in companion_bytes {
                    assert!(store.publish_blob_if_absent(name, bytes).unwrap());
                }
                crate::executor::gremlin::publication::initialize(&store, original).unwrap();
                let uri = Uri::new("artifact".into(), "kept".into());
                crate::executor::gremlin::publish_bytes(&store, &uri, b"preserved")
                    .await
                    .unwrap();
                let source = materialize_history(&store);
                let rewind = source.clone();

                let (prepared, companions) = crate::executor::gremlin::prepare_rewind_destination(
                    &source,
                    &rewind,
                    Some(replacement),
                )
                .unwrap();
                let forked = crate::executor::gremlin::publish_rewind(
                    &store,
                    &source,
                    &["artifact://kept".to_string()],
                    &prepared,
                    &companions,
                )
                .await
                .unwrap();
                let bytes = forked.read_blob("definition.json").unwrap();
                assert_eq!(bytes, replacement);
                for (name, bytes) in companion_bytes {
                    assert_eq!(forked.read_blob(name).unwrap(), bytes);
                }
                let replaced = materialize_history(forked.as_ref());
                assert_eq!(
                    read_definition_archive(
                        forked.as_ref(),
                        replaced["definition_revision"].as_str().unwrap(),
                    )
                    .unwrap(),
                    replacement
                );
                let history = replaced["definition_history"].as_array().unwrap();
                let source_history = source["definition_history"].as_array().unwrap();
                assert_eq!(history.len(), source_history.len() + 1);
                assert_eq!(&history[..source_history.len()], source_history.as_slice());
                assert_eq!(
                    history.last().unwrap()["predecessor"],
                    source["definition_revision"]
                );
                assert_eq!(
                    history.last().unwrap()["id"],
                    replaced["definition_revision"]
                );
                assert_eq!(
                    std::fs::read(store.root_dir().join("definition.json")).unwrap(),
                    original
                );
                assert_eq!(
                    contracts::ArtifactRead::content(
                        &ArtifactReader::new(forked.as_ref()),
                        "artifact://kept",
                        None
                    )
                    .await
                    .unwrap(),
                    "preserved"
                );
                assert_eq!(
                    contracts::ArtifactRead::content(
                        &ArtifactReader::new(&store),
                        "artifact://kept",
                        None
                    )
                    .await
                    .unwrap(),
                    "preserved"
                );
                assert_eq!(read_state_json(Some(&store.state_file())), source);

                let successor_source = materialize_history(forked.as_ref());
                let rewind = successor_source.clone();
                let (prepared, companions) = crate::executor::gremlin::prepare_rewind_destination(
                    &successor_source,
                    &rewind,
                    None,
                )
                .unwrap();
                let copied = crate::executor::gremlin::publish_rewind(
                    forked.as_ref(),
                    &successor_source,
                    &[],
                    &prepared,
                    &companions,
                )
                .await
                .unwrap();
                let bytes = copied.read_blob("definition.json").unwrap();
                assert_eq!(bytes, replacement);
                for (name, bytes) in companion_bytes {
                    assert_eq!(copied.read_blob(name).unwrap(), bytes);
                }
                let inherited = materialize_history(copied.as_ref());
                assert_eq!(
                    inherited["definition_revision"],
                    replaced["definition_revision"]
                );
                assert_eq!(
                    inherited["definition_history"],
                    replaced["definition_history"]
                );
                assert_eq!(
                    read_definition_archive(
                        copied.as_ref(),
                        inherited["definition_revision"].as_str().unwrap(),
                    )
                    .unwrap(),
                    replacement
                );
            });
        });
    }

    #[test]
    fn successor_discovery_ignores_populated_staging_metadata() {
        with_sandbox(None, |_| {
            let id = "-demo";
            let mut initial = Map::new();
            initial.insert("id".into(), Value::String(id.into()));
            let mut source = initial.clone();
            source.insert("progress_history_complete".into(), Value::Bool(true));
            source.insert("progress_history".into(), serde_json::json!([]));
            let store = FileSystemStateStore::create(id, &source, false).unwrap();
            let staging = tempfile::Builder::new()
                .prefix(".fork-to-stage-")
                .tempdir_in(store.root_dir().parent().unwrap())
                .unwrap();
            let staged_store = FileSystemStateStore::from_path(staging.path().to_path_buf());
            staged_store
                .begin_initialization()
                .unwrap()
                .install(&serde_json::to_vec(&initial).unwrap())
                .unwrap();
            // The staging name sorts after the parent's directory name.
            assert!(staging.path().file_name() > store.root_dir().file_name());
            let selected = crate::executor::gremlin::discovery::catalogue_evidence();
            assert_eq!(selected.len(), 1);
            assert_eq!(selected[0].0, id);
            assert_eq!(selected[0].1, materialize_history(&store));
            assert_eq!(fixture_disk_store(id).unwrap().root_dir(), store.root_dir());
        });
    }

    #[test]
    fn successor_definition_write_failure_preserves_loadable_parent() {
        with_sandbox(None, |_| {
            tokio::runtime::Runtime::new().unwrap().block_on(async {
                let id = "gr-definition-failure";
                let mut initial = Map::new();
                initial.insert("id".into(), Value::String(id.into()));
                initial.insert("stage".into(), Value::String("build".into()));
                initial.insert("status".into(), Value::String("stopped".into()));
                let store = FileSystemStateStore::create(id, &initial, false).unwrap();
                let original = b"{\"name\":\"parent\"}";
                crate::executor::gremlin::publication::initialize(&store, original).unwrap();
                let uri = Uri::new("artifact".into(), "kept".into());
                crate::executor::gremlin::publish_bytes(&store, &uri, b"preserved")
                    .await
                    .unwrap();
                let source = materialize_history(&store);
                let state_before = std::fs::read(store.state_file()).unwrap();
                let registry_before = std::fs::read(store.registry_path()).unwrap();
                let entries = || directory_entries(store.root_dir().parent().unwrap());
                let before = entries();
                let mut rewind = source.clone();
                rewind.insert("stage".into(), Value::String("review".into()));
                for fault in ["fork-definition", "alias"] {
                    let (prepared, companions) =
                        crate::executor::gremlin::prepare_rewind_destination(
                            &source,
                            &rewind,
                            Some(b"replacement"),
                        )
                        .unwrap();
                    set_resume_write_failure(Some(fault));
                    let result = crate::executor::gremlin::publish_rewind(
                        &store,
                        &source,
                        &["artifact://kept".to_string()],
                        &prepared,
                        &companions,
                    )
                    .await;
                    set_resume_write_failure(None);
                    assert!(
                        result
                            .unwrap_err()
                            .to_string()
                            .contains(&format!("injected resume {fault} write failure")),
                        "{fault}"
                    );
                    assert!(!attempt_dir_path(id, 2).exists());
                    assert_eq!(entries(), before);
                    let selected = crate::executor::gremlin::discovery::catalogue_evidence();
                    assert_eq!(selected.len(), 1);
                    assert_eq!(selected[0].0, id);
                    assert_eq!(selected[0].1, source);
                    let reopened = fixture_disk_store(id).unwrap();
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
                    assert_eq!(
                        crate::executor::state::read_definition_archive(
                            &reopened,
                            source["definition_revision"].as_str().unwrap(),
                        )
                        .unwrap(),
                        original
                    );
                    assert_eq!(read_state_json(Some(&reopened.state_file())), source);
                    assert_eq!(
                        contracts::ArtifactRead::content(
                            &ArtifactReader::new(&reopened),
                            "artifact://kept",
                            None
                        )
                        .await
                        .unwrap(),
                        "preserved"
                    );
                }
            });
        });
    }

    #[test]
    fn successor_failure_leaves_no_visible_attempt_or_temporary_directory() {
        with_sandbox(None, |_| {
            tokio::runtime::Runtime::new().unwrap().block_on(async {
                let mut initial = Map::new();
                initial.insert("id".into(), Value::String("gr-failure".into()));
                let store = FileSystemStateStore::create("gr-failure", &initial, false).unwrap();
                let source = materialize_history(&store);
                let rewind = source.clone();
                // Fail while carrying the log, before staged replacement initialization.
                std::fs::create_dir(store.root_dir().join("log")).unwrap();
                let parent = store.root_dir().parent().unwrap();
                let entries = || directory_entries(parent);
                let before = entries();
                let (prepared, companions) = crate::executor::gremlin::prepare_rewind_destination(
                    &source,
                    &rewind,
                    Some(b"replacement"),
                )
                .unwrap();
                assert!(crate::executor::gremlin::publish_rewind(
                    &store,
                    &source,
                    &[],
                    &prepared,
                    &companions
                )
                .await
                .is_err());
                assert!(!attempt_dir_path("gr-failure", 2).exists());
                assert_eq!(entries(), before);
                assert!(!store.root_dir().join("definition.json").exists());
                assert_eq!(
                    fixture_disk_store("gr-failure").unwrap().root_dir(),
                    store.root_dir()
                );
            });
        });
    }

    #[test]
    fn successor_rejects_exhausted_attempts_without_changing_parent() {
        with_sandbox(None, |_| {
            tokio::runtime::Runtime::new().unwrap().block_on(async {
                let id = "gr-exhausted";
                let mut initial = Map::new();
                initial.insert("id".into(), Value::String(id.into()));
                initial.insert("stage".into(), Value::String("build".into()));
                let parent_dir = attempt_dir_path(id, 9999);
                std::fs::create_dir_all(&parent_dir).unwrap();
                let store = FileSystemStateStore::from_path(parent_dir.clone());
                store
                    .begin_initialization()
                    .unwrap()
                    .install(&serde_json::to_vec(&initial).unwrap())
                    .unwrap();
                crate::executor::gremlin::publication::initialize(&store, b"original").unwrap();
                let uri = Uri::new("artifact".into(), "kept".into());
                crate::executor::gremlin::publish_bytes(&store, &uri, b"preserved")
                    .await
                    .unwrap();
                let state_before = std::fs::read(store.state_file()).unwrap();
                let registry_before = std::fs::read(store.registry_path()).unwrap();
                let entries = || directory_entries(parent_dir.parent().unwrap());
                let before = entries();
                let source = materialize_history(&store);
                let mut rewind = source.clone();
                rewind.insert("stage".into(), Value::String("review".into()));
                let keys = ["artifact://kept".to_string()];

                let cases = [
                    ("inherited", None),
                    ("replacement", Some(b"replacement".as_slice())),
                ];
                for (name, definition) in cases {
                    let (prepared, companions) =
                        crate::executor::gremlin::prepare_rewind_destination(
                            &source, &rewind, definition,
                        )
                        .unwrap();
                    let result = crate::executor::gremlin::publish_rewind(
                        &store,
                        &source,
                        &keys,
                        &prepared,
                        &companions,
                    )
                    .await;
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
                        contracts::ArtifactRead::content(
                            &ArtifactReader::new(&store),
                            "artifact://kept",
                            None
                        )
                        .await
                        .unwrap(),
                        "preserved",
                        "{name}"
                    );
                    assert_eq!(
                        fixture_disk_store(id).unwrap().root_dir(),
                        parent_dir,
                        "{name}"
                    );
                }
            });
        });
    }

    fn checkpoint_replace_scenario(store: &dyn StateStore, sibling: &dyn StateStore) {
        let snapshot = store.read_checkpoint().expect("read initial checkpoint");
        let mut candidate = snapshot.decode_object().expect("decode initial checkpoint");
        candidate.insert("nested".into(), serde_json::json!({"left": 1, "right": 2}));
        candidate.insert("sibling".into(), Value::Bool(true));
        let bytes = serde_json::to_vec(&candidate).expect("encode initial checkpoint");
        assert_eq!(
            store
                .replace_checkpoint(snapshot.version(), &bytes)
                .expect("seed replacement scenario"),
            CheckpointWrite::Applied
        );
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

        // Byte identity intentionally permits ABA when exactly the same bytes return.
        let current = store.read_checkpoint().unwrap();
        assert_eq!(
            store
                .replace_checkpoint(current.version(), stale.bytes())
                .unwrap(),
            CheckpointWrite::Applied
        );
        assert_eq!(
            store
                .replace_checkpoint(stale.version(), stale.bytes())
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
        filesystem
            .begin_initialization()
            .unwrap()
            .install(b"{}")
            .unwrap();
        let memory = memory_store::MemoryStore::default();
        for boundary in [serde_json::json!("invalid"), serde_json::json!(10)] {
            let state = Map::from_iter([
                ("progress_history_bytes".into(), boundary),
                ("progress_history".into(), serde_json::json!([])),
                ("progress_history_complete".into(), Value::Bool(true)),
                ("unrelated".into(), serde_json::json!("preserved")),
            ]);
            for store in [&filesystem as &dyn StateStore, &memory] {
                let predecessor = store.read_checkpoint().unwrap().version().clone();
                assert_checkpoint_replaced(store, &predecessor, &state);
                let before = store.read_checkpoint().unwrap();
                assert!(read_planning_state(store).is_err());
                let tree = materialize_history(store);
                assert!(!tree.contains_key("progress_history_bytes"));
                assert!(!tree.contains_key("progress_history"));
                assert!(!tree.contains_key("progress_history_complete"));
                assert_eq!(tree["unrelated"], serde_json::json!("preserved"));
                assert!(crate::executor::gremlin::publication::resume(
                    store,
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
        filesystem
            .begin_initialization()
            .unwrap()
            .install(b"{}")
            .unwrap();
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
                let predecessor = store.read_checkpoint().unwrap().version().clone();
                assert_checkpoint_replaced(store, &predecessor, &state);
                assert!(matches!(
                    store.read_blob(journal),
                    Err(StateError::Io(error)) if error.kind() == std::io::ErrorKind::NotFound
                ));
                let before = store.read_checkpoint().unwrap();
                let expected = read_planning_state(store).unwrap();
                assert_eq!(materialize_history(store), expected);
                assert!(!expected.contains_key("progress_history_bytes"));
                assert_eq!(expected["progress_history"], inline);
                assert_eq!(expected["progress_history_complete"], complete);
                assert_eq!(expected["unrelated"], "preserved");
                assert_eq!(store.read_checkpoint().unwrap().bytes(), before.bytes());
                crate::executor::gremlin::publication::resume(
                    store,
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
                let tree = materialize_history(store);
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
            "registry.json",
            "./REGISTRY.JSON",
            "registry.json/part",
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
        let append = prepare_history_append(&mut proposed, &winner).unwrap();
        let mut winner_bytes = serde_json::to_vec(&proposed).unwrap();
        winner_bytes.push(b'\n');
        assert_eq!(
            store
                .replace_checkpoint_with_append(first.version(), &winner_bytes, &append)
                .unwrap(),
            CheckpointWrite::Applied
        );
        let journal_bytes = sibling.read_blob(journal).unwrap();
        assert_eq!(journal_bytes, append.suffix());
        let mut competing = stale.decode_object().unwrap();
        let losing_append = prepare_history_append(&mut competing, &loser).unwrap();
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
        let append = prepare_history_append(&mut proposed, &next).unwrap();
        assert_eq!(append.committed_bytes(), journal_bytes.len() as u64);
        let next_bytes = serde_json::to_vec(&proposed).unwrap();
        assert_eq!(
            sibling
                .replace_checkpoint_with_append(fresh.version(), &next_bytes, &append)
                .unwrap(),
            CheckpointWrite::Applied
        );
        {
            let observation = sibling.observe_checkpoint().unwrap();
            assert_eq!(observation.checkpoint().bytes(), next_bytes);
            assert_eq!(
                observation
                    .read_prefix(append.stream(), append.committed_bytes())
                    .unwrap(),
                journal_bytes
            );
        }
        let mut expected_journal = journal_bytes;
        expected_journal.extend_from_slice(append.suffix());
        assert_eq!(store.read_blob(journal).unwrap(), expected_journal);
        let raw = store.read_checkpoint().unwrap().decode_object().unwrap();
        assert!(!raw.contains_key("progress_history"));
        assert_eq!(raw["progress_history_bytes"], expected_journal.len() as u64);
        let expected = read_planning_state(store).unwrap();
        assert_eq!(materialize_history(store), expected);
        assert_eq!(
            expected["progress_history"],
            serde_json::json!([winner, next])
        );
        crate::executor::gremlin::publication::resume(
            sibling,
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
        let tree = materialize_history(store);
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
        let append = prepare_history_append(&mut proposed, &loser).unwrap();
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
    async fn memory_store_bail_and_virtual_open() {
        let store = memory_store::MemoryStore::default();
        let snapshot = store.read_checkpoint().expect("read bail checkpoint");
        let mut candidate = snapshot.decode_object().expect("decode bail checkpoint");
        candidate.insert("attempt".into(), Value::from("current"));
        let bytes = serde_json::to_vec(&candidate).expect("encode bail checkpoint");
        assert_eq!(
            store
                .replace_checkpoint(snapshot.version(), &bytes)
                .expect("seed bail checkpoint"),
            CheckpointWrite::Applied
        );
        stage_error_record(&store, "other", "structured bail");
        assert_eq!(
            stage_error_current(&store).unwrap()["detail"],
            "structured bail"
        );
        assert_eq!(
            stage_error_read(&store, "current").unwrap().unwrap()["detail"],
            "structured bail"
        );
        assert!(stage_error_read(&store, "historical").unwrap().is_none());
        DiagnosticSlot::new("historical")
            .publish_if_absent(&store, br#"{"detail":"old"}"#)
            .unwrap();
        assert_eq!(
            stage_error_read(&store, "historical").unwrap().unwrap()["detail"],
            "old"
        );
        stage_error_clear(&store, "historical").unwrap();
        stage_error_clear(&store, "historical").unwrap();
        assert!(stage_error_read(&store, "historical").unwrap().is_none());
        let _registration = backend::register_memory("virtual:only", &store);
        let opened =
            crate::executor::gremlin::discovery::required_for_fixture("virtual:only").unwrap();
        assert_eq!(
            stage_error_current(opened.as_ref()).unwrap()["detail"],
            "structured bail"
        );
    }
}

#[cfg(test)]
#[path = "state/replacement_tests.rs"]
mod replacement_tests;

#[cfg(test)]
mod native_storage_tests {
    use crate::artifacts::uri::Uri;

    use super::contracts::{CheckpointReplacement, ReservedBlob};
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
            let parent = FileSystemStateStore::from_path(dir.path().to_path_buf());
            let state_path = dir.path().join("state.json");
            std::fs::write(&state_path, b"{}").unwrap();
            let checkout =
                FileSystemStateStore::create("queued-checkpoint", &Map::new(), true).unwrap();
            let registry_checkout =
                FileSystemStateStore::create("queued-registry", &Map::new(), true).unwrap();
            let publication_checkout =
                FileSystemStateStore::create("queued-publication", &Map::new(), true).unwrap();
            let checkout_path = checkout.root_dir().to_owned();
            let registry_path = registry_checkout.root_dir().to_owned();
            let publication_path = publication_checkout.root_dir().to_owned();
            let checkout_writers = checkout.writers.clone();
            let registry_writers = registry_checkout.writers.clone();
            let publication_writers = publication_checkout.writers.clone();
            let mut source_checkout = crate::executor::checkout::Checkout::new(
                &ArtifactReader::new(&parent),
                &["artifact://produced".into()],
            )
            .await
            .unwrap();
            let source_path = source_checkout.artifact_dir().to_owned();
            let source_binding = source_checkout
                .path_for_uri(&Uri::parse("artifact://produced").unwrap())
                .await
                .unwrap();
            std::fs::write(&source_binding, b"output").unwrap();
            source_checkout
                .commit("artifact://produced", &source_binding)
                .await
                .unwrap();
            let source_file = PathBuf::from(&source_binding);
            let outputs = vec![("artifact://produced".into(), source_binding)];
            let memory = memory_store::MemoryStore::default();
            let memory_sibling = memory.clone();
            let predecessor = memory.read_checkpoint().unwrap().version().clone();
            assert_checkpoint_replaced(
                &memory,
                &predecessor,
                &serde_json::from_value(serde_json::json!({"original": true})).unwrap(),
            );
            let memory_checkpoint = memory.read_checkpoint().unwrap();
            let parent_version = parent.read_checkpoint().unwrap().version().clone();
            let checkout_version = checkout.read_checkpoint().unwrap().version().clone();
            let (entered, started) = tokio::sync::oneshot::channel();
            let (release, wait) = std::sync::mpsc::channel();
            let gate = tokio::task::spawn_blocking(move || {
                entered.send(()).unwrap();
                wait.recv().unwrap();
            });
            started.await.unwrap();
            let replacements = vec![
                CheckpointReplacement::new(ReservedBlob::SLOT_0, b"checkpoint".to_vec()),
                CheckpointReplacement::new(ReservedBlob::SLOT_1, b"rows".to_vec()),
            ];
            let mut parent_write = Box::pin(parent.replace_checkpoint_with_replacements(
                parent_version,
                br#"{"updated":true}"#.to_vec(),
                replacements.clone(),
            ));
            let mut checkout_write = Box::pin(checkout.replace_checkpoint_with_replacements(
                checkout_version,
                br#"{"updated":true}"#.to_vec(),
                replacements,
            ));
            let mut memory_write = Box::pin(memory.replace_checkpoint_with_replacements(
                memory_checkpoint.version().clone(),
                br#"{"updated":true}"#.to_vec(),
                vec![CheckpointReplacement::new(
                    ReservedBlob::SLOT_0,
                    b"checkpoint".to_vec(),
                )],
            ));
            assert!(futures::poll!(memory_write.as_mut()).is_pending());
            drop(memory_write);
            assert!(futures::poll!(parent_write.as_mut()).is_pending());
            assert!(futures::poll!(checkout_write.as_mut()).is_pending());
            let mut registry_write = Box::pin(crate::executor::gremlin::bind(
                &registry_checkout,
                "artifact://key",
                "https://output",
            ));
            let mut publication_write = Box::pin(crate::executor::gremlin::publish_outputs(
                &publication_checkout,
                crate::executor::gremlin::PublicationBatch::Primitive(outputs, source_checkout),
                &[],
                None,
            ));
            assert!(futures::poll!(registry_write.as_mut()).is_pending());
            assert!(futures::poll!(publication_write.as_mut()).is_pending());
            drop(registry_write);
            drop(publication_write);
            drop(registry_checkout);
            drop(publication_checkout);
            drop(parent_write);
            drop(checkout_write);
            drop(checkout);
            let mut drain = Box::pin(parent.drain_writers());
            let mut memory_drain = Box::pin(memory_sibling.drain_writers());
            let mut checkout_drain = Box::pin(checkout_writers.drain());
            let mut registry_drain = Box::pin(registry_writers.drain());
            let mut publication_drain = Box::pin(publication_writers.drain());
            assert!(futures::poll!(drain.as_mut()).is_pending());
            assert!(futures::poll!(memory_drain.as_mut()).is_pending());
            assert!(futures::poll!(checkout_drain.as_mut()).is_pending());
            assert!(futures::poll!(registry_drain.as_mut()).is_pending());
            assert!(futures::poll!(publication_drain.as_mut()).is_pending());
            assert!(checkout_path.join("state.json").is_file());
            assert!(registry_path.is_dir());
            assert!(publication_path.is_dir());
            assert!(source_path.is_dir());
            assert!(source_file.is_file());
            release.send(()).unwrap();
            drain.await;
            memory_drain.await;
            checkout_drain.await;
            registry_drain.await;
            publication_drain.await;
            gate.await.unwrap();
            assert_eq!(
                memory.read_checkpoint().unwrap().bytes(),
                memory_checkpoint.bytes()
            );
            assert!(!memory.try_exists("usage_checkpoint.json").unwrap());
            assert!(!checkout_path.exists());
            assert!(!registry_path.exists());
            assert!(!publication_path.exists());
            assert!(!source_path.exists());
            assert_eq!(std::fs::read(state_path).unwrap(), b"{}");
            assert!(!dir.path().join("usage_checkpoint.json").exists());
            assert!(!dir.path().join("token_usage.jsonl").exists());
        });
    }

    #[tokio::test]
    async fn accounting_cleanup_only_removes_owned_random_temps() {
        let dir = tempfile::tempdir().unwrap();
        let state = dir.path().join("state.json");
        std::fs::write(&state, b"{}").unwrap();
        std::fs::write(dir.path().join("usage_checkpoint.json"), b"checkpoint").unwrap();
        std::fs::write(dir.path().join("token_usage.jsonl"), b"old rows").unwrap();
        let orphans = ["state", "usage_checkpoint", "token_usage"].map(|stem| {
            let path = dir
                .path()
                .join(format!("{stem}.0123456789abcdef01234567.tmp"));
            std::fs::write(&path, b"orphan").unwrap();
            path
        });
        let lookalikes = [
            "state.manual.tmp",
            "state.0123456789abcdef0123456g.tmp",
            "state.extra.0123456789abcdef01234567.tmp",
            "token_usage.0123456789abcdef0123456.tmp",
            "notes.0123456789abcdef01234567.tmp",
        ];
        for name in lookalikes {
            std::fs::write(dir.path().join(name), b"keep").unwrap();
        }
        let store = FileSystemStateStore::from_path(dir.path().to_path_buf());
        let stale = store.read_checkpoint().unwrap();
        std::fs::write(&state, br#"{"new":true}"#).unwrap();
        assert_eq!(
            store
                .replace_checkpoint_with_replacements(
                    stale.version().clone(),
                    b"{}".to_vec(),
                    vec![CheckpointReplacement::new(
                        ReservedBlob::SLOT_1,
                        b"rows".to_vec()
                    )],
                )
                .await
                .unwrap(),
            contracts::CheckpointWrite::Conflict
        );
        assert_eq!(std::fs::read(&state).unwrap(), br#"{"new":true}"#);
        assert_eq!(
            store.read_blob("usage_checkpoint.json").unwrap(),
            b"checkpoint"
        );
        assert_eq!(store.read_blob("token_usage.jsonl").unwrap(), b"old rows");
        for orphan in &orphans {
            assert_eq!(std::fs::read(orphan).unwrap(), b"orphan");
        }
        let current = store.read_checkpoint().unwrap();
        assert_eq!(
            store
                .replace_checkpoint_with_replacements(
                    current.version().clone(),
                    b"{}".to_vec(),
                    vec![CheckpointReplacement::new(
                        ReservedBlob::SLOT_1,
                        b"rows".to_vec()
                    )],
                )
                .await
                .unwrap(),
            contracts::CheckpointWrite::Applied
        );
        assert_eq!(std::fs::read(&state).unwrap(), b"{}");
        assert_eq!(store.read_blob("token_usage.jsonl").unwrap(), b"rows");
        assert_eq!(
            store.read_blob("usage_checkpoint.json").unwrap(),
            b"checkpoint"
        );
        assert!(orphans.iter().all(|path| !path.exists()));
        for name in lookalikes {
            assert_eq!(std::fs::read(dir.path().join(name)).unwrap(), b"keep");
        }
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
        crate::executor::accounting::journal::recover(std::sync::Arc::new(
            FileSystemStateStore::from_path(dir.path().to_path_buf()),
        ))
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
