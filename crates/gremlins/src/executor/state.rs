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
use crate::executor::gremlin::OUTPUTS;
#[cfg(test)]
use contracts::ArtifactRead;
mod durable;
#[cfg(test)]
pub(in crate::executor::ownership) use durable::log_fixture::LogDirectory;
#[cfg(test)]
pub(in crate::executor) use durable::log_fixture::{FailedLaunchObservation, LevelWriteFault};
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
pub(in crate::executor::ownership) mod deletion_contract_fixture;
#[cfg(test)]
mod memory_store;
#[cfg(test)]
pub(in crate::executor::ownership) mod orphan_stop_fixture;
#[cfg(test)]
mod parallel_fixture;
#[cfg(test)]
pub(in crate::executor::ownership) mod predecessor_contract_fixture;
#[cfg(test)]
mod progress_tests;
#[cfg(test)]
pub(in crate::executor::ownership) mod publication_contract_fixture;
#[cfg(test)]
pub(in crate::executor::ownership) mod required_binding_fixture;
#[cfg(test)]
pub(in crate::executor::ownership) mod required_store_fixture;
#[cfg(test)]
pub(in crate::executor::ownership) mod rewind_contract_fixture;
#[cfg(test)]
mod stream_tests;
#[cfg(test)]
pub(in crate::executor) use parallel_fixture::PreparationCopyBarrier;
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
pub(in crate::executor::ownership) fn fixture_family_observations(
    id: &str,
) -> Box<dyn Iterator<Item = FamilyObservation>> {
    backend::family_observations(id).expect("enumerate persisted fixture attempts")
}

#[cfg(test)]
pub(in crate::executor::ownership) mod selected_history_fixture;
#[cfg(test)]
pub(in crate::executor::ownership) mod selected_reopen_fixture;
#[cfg(test)]
pub(in crate::executor::ownership) mod selected_root_fixture;

#[cfg(test)]
impl FamilyLocation {
    pub(in crate::executor::ownership) fn corrupt_registry(self) {
        let store = self.into_managed_store();
        std::fs::write(store.registry_path(), b"invalid registry").unwrap();
    }
}

#[cfg(feature = "store-test-support")]
impl FamilyLocation {
    pub(in crate::executor::ownership) fn read_info_checkpoint(self) -> Map<String, Value> {
        durable::read_json_map(&self.into_path().join("state.json"))
            .expect("read info fixture record strictly")
    }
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
pub(in crate::executor::ownership) mod publication_boundary_fixture;
#[cfg(test)]
pub(in crate::executor) use publication_boundary_fixture::scoped_resume_write_failure;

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
    use super::contracts::{CheckpointWrite, StateError, StateStore};
    use super::*;
    use crate::artifacts::uri::Uri;
    use crate::executor::gremlin::{
        materialize_history, prepare_history_append, read_planning_state,
    };
    use crate::test_support::with_sandbox;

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

    pub(super) fn setup_registry() -> (tempfile::TempDir, PathBuf) {
        let tmp = tempfile::TempDir::new().unwrap();
        let artifact_dir = tmp.path().join("artifacts");
        std::fs::create_dir_all(&artifact_dir).unwrap();
        (tmp, artifact_dir)
    }

    pub(super) fn directory_entries(parent: &Path) -> Vec<PathBuf> {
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
