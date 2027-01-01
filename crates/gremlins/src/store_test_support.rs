//! Persisted fixtures for cross-crate query tests. Serialization details stay here.
use crate::definition::StaticDefinition;
use crate::executor::gremlin::Gremlin;
use crate::executor::gremlin::RunUsage;
use crate::executor::store_fixtures::{
    cli_fixture, prefetch_fixture, replay_fixture, watch_fixture, write_first_entry_record,
};
use crate::log_record::LogRecord;
use serde_json::{json, Map, Value};
use std::io::{self, Write};
use tempfile::TempDir;

/// Append one serialized usage line to the initialized worker's log.
pub fn append_watch_usage(gremlin: &Gremlin, bytes: &[u8]) {
    Gremlin::append_watch_fixture_log(gremlin.id().as_str(), bytes);
}

/// Replace the worker's history with the ordered observations made by the test.
pub fn replace_watch_usage_history(gremlin: &Gremlin, records: &[String]) {
    let history = format!("{}\n", records.join("\n"));
    Gremlin::overwrite_watch_fixture_history(gremlin.id().as_str(), history.as_bytes());
}

/// Replace only the summary, leaving ledger accounting independent.
pub fn replace_watch_usage_summary(gremlin: &Gremlin, token_usage: Value, revision: u64) {
    let (bytes, replacement) = watch_fixture::read_worker_checkpoint(gremlin.id().as_str());
    let mut checkpoint: Value = serde_json::from_slice(&bytes).expect("decode Watch checkpoint");
    checkpoint["token_usage"] = token_usage;
    checkpoint["usage_revision"] = json!(revision);
    replacement.write(&serde_json::to_vec(&checkpoint).expect("encode Watch summary"));
}

/// Damage only the accounting companion after a successful usage read.
pub fn corrupt_watch_usage_companion(gremlin: &Gremlin) {
    Gremlin::corrupt_watch_fixture_companion(gremlin.id().as_str(), b"corrupt");
}

/// Replace one of the fixed active-invocation discovery snapshots.
pub fn seed_watch_active_invocation(id: &str, stage_run_id: &str) {
    assert!(matches!(
        (id, stage_run_id),
        ("A", "before-outage" | "during-outage" | "one")
            | ("B", "two")
            | ("parent", "parent-invocation")
            | ("parent.child", "child-invocation")
    ));
    let checkpoint = json!({
        "id": id, "status": "running", "stage": "work",
        "started_at": "2025-01-01", "pid": std::process::id(),
        "project_root": "/tmp", "attempt": "0001",
        "definition_path": "definition.json",
        "active_invocations": {
            stage_run_id: {"stage": "work", "stage_type": "agent"}
        }
    });
    let bytes = serde_json::to_vec(&checkpoint).expect("encode Watch invocation snapshot");
    watch_fixture::seed_active_invocation(id, &bytes);
}

/// Round-trip the shared-column fixtures, recording the old run's duration.
pub fn rewrite_shared_listing_columns() {
    for id in ["gr-old", "gr-new", "gr-zero", "gr-missing-reads"] {
        let (bytes, replacement) = watch_fixture::read_listing_checkpoint(id);
        let mut checkpoint: Value =
            serde_json::from_slice(&bytes).expect("decode shared-column checkpoint");
        if id == "gr-old" {
            checkpoint["started_at"] = json!("2025-01-01T00:00:00Z");
            checkpoint["ended_at"] = json!("2025-01-01T01:02:00Z");
        }
        replacement
            .write(&serde_json::to_vec(&checkpoint).expect("encode shared-column checkpoint"));
    }
}

/// Install the unfinished nested cursor used by both List and Info.
pub fn rewrite_active_nested_listing() {
    let (bytes, replacement) = watch_fixture::read_listing_checkpoint("gr-nested");
    let mut checkpoint: Value = serde_json::from_slice(&bytes).expect("decode nested checkpoint");
    checkpoint["cursor"] = json!({
        "name": "pipeline", "type": "sequence", "done": false,
        "child": {
            "name": "review", "type": "sequence", "done": false,
            "child": {"name": "work", "type": "agent", "done": false}
        }
    });
    replacement.write(&serde_json::to_vec(&checkpoint).expect("encode nested checkpoint"));
}

pub use crate::executor::store_fixtures::replay_fixture::{ReplayCleanup, ReplayLog, RunReplayLog};

/// Overwrite only the requested identity checkpoint in the configured sandbox.
pub fn seed_replay_log(id: &str) -> ReplayLog {
    replay_fixture::require_sandbox();
    crate::executor::gremlin::validate_gremlin_id(id).unwrap();
    seed_replay_checkpoint(id, json!({"id": id}))
}

/// Seed the completed TUI replay checkpoint, leaving completion evidence untouched.
pub fn seed_tui_replay() -> ReplayLog {
    seed_replay_checkpoint("gr-tui-replay", json!({"id":"gr-tui-replay","exit_code":0}))
}

/// Capture the existing reconnect fixture without touching its checkpoint or log.
pub fn capture_reconnect_log() -> ReplayLog {
    Gremlin::capture_reconnect_fixture()
}

/// Seed the identity-only fixture used to observe deletion during replay.
pub fn seed_deleted_replay() -> (ReplayLog, ReplayCleanup) {
    Gremlin::seed_deleted_fixture(&serde_json::to_vec(&json!({"id":"gr-deleted"})).unwrap())
}

/// Seed the unfinished replay checkpoint, retaining an explicit null exit code.
pub fn seed_unfinished_replay() -> (ReplayLog, ReplayCleanup) {
    Gremlin::seed_replay_run_fixture(
        &serde_json::to_vec(&json!({"id":"gr-replay-test","exit_code":null})).unwrap(),
    )
}

/// Seed the completed replay checkpoint, leaving completion evidence untouched.
pub fn seed_completed_replay() -> (ReplayLog, ReplayCleanup) {
    Gremlin::seed_replay_run_fixture(
        &serde_json::to_vec(&json!({"id":"gr-replay-test","exit_code":0})).unwrap(),
    )
}

/// Reserve a unique arrival scenario and seed its unfinished checkpoint.
pub fn reserve_replay_arrival() -> (String, ReplayCleanup) {
    let (id, reservation) = replay_fixture::reserve_arrival();
    crate::executor::gremlin::validate_gremlin_id(&id).unwrap();
    let cleanup =
        reservation.seed(&serde_json::to_vec(&json!({"id":id,"exit_code":null})).unwrap());
    (id, cleanup)
}

/// Reserve a unique read-failure scenario and seed its unfinished checkpoint.
pub fn reserve_replay_failure() -> (String, ReplayCleanup) {
    let (id, reservation) = replay_fixture::reserve_failure();
    crate::executor::gremlin::validate_gremlin_id(&id).unwrap();
    let cleanup =
        reservation.seed(&serde_json::to_vec(&json!({"id":id,"exit_code":null})).unwrap());
    (id, cleanup)
}

/// Capture only the existing run's operational log, without changing the run.
pub fn capture_run_replay_log(gremlin: &crate::executor::gremlin::Gremlin) -> RunReplayLog {
    Gremlin::capture_run_fixture(gremlin.id().as_str())
}

fn seed_replay_checkpoint(id: &str, checkpoint: Value) -> ReplayLog {
    let bytes = serde_json::to_vec(&checkpoint).unwrap();
    Gremlin::seed_replay_fixture(id, &bytes)
}

/// Persist saved Watch history for `watch-abcd` in the configured sandbox.
pub fn persist_watch_history(definition: &StaticDefinition, lines: &[String]) {
    let bytes = serde_json::to_vec(&definition.to_expanded_json())
        .expect("encode Watch history definition");
    let id = "watch-abcd";
    let checkpoint = json!({"id": id});
    let history = format!("{}\n", lines.join("\n"));
    Gremlin::install_watch_fixture(
        id,
        &bytes,
        Some(history.as_bytes()),
        checkpoint
            .as_object()
            .expect("Watch history checkpoint object"),
    );
}

/// Persist the saved Watch tree for `gr-tree` in the configured sandbox.
pub fn persist_saved_watch_tree(definition: &StaticDefinition) {
    let bytes = serde_json::to_vec(&definition.to_expanded_json())
        .expect("encode saved Watch tree definition");
    let id = "gr-tree";
    let checkpoint = json!({"id": id});
    Gremlin::install_watch_fixture(
        id,
        &bytes,
        None,
        checkpoint
            .as_object()
            .expect("saved Watch tree checkpoint object"),
    );
}

/// Corrupt the saved Watch tree's definition snapshot.
pub fn corrupt_saved_watch_tree() {
    Gremlin::corrupt_watch_fixture_tree(b"corrupt definition");
}

/// Seed completed Chat prefetch observations without a selected stage attempt.
pub fn seed_chat_prefetch_deduplicates_and_caps() {
    let checkpoint = serde_json::to_vec(&json!({
        "id": "local-abc1", "status": "done", "stage": "implement",
        "error": "", "attempt": null
    }))
    .expect("encode completed Chat prefetch checkpoint");
    let hyphenated = serde_json::to_vec(&json!({
        "id": "drag-optimizer-ab12", "status": "done", "stage": "implement",
        "error": "", "attempt": null
    }))
    .expect("encode hyphenated Chat prefetch checkpoint");
    prefetch_fixture::seed_chat_prefetch_deduplicates_and_caps(&checkpoint, &hyphenated);
}

/// Seed the fixed Chat prefetch family with lower, empty, and mismatched entries.
pub fn seed_chat_prefetch_degraded_by_bad_entry() {
    let checkpoint = serde_json::to_vec(&json!({
        "id": "local-c789", "status": "bailed", "stage": "review",
        "error": "something went wrong", "attempt": "0001"
    }))
    .expect("encode bailed Chat prefetch checkpoint");
    let diagnostic = serde_json::to_vec(&json!({
        "class": "Bail", "detail": "tests failed", "ts": "2025-01-01T00:00:00Z"
    }))
    .expect("encode Chat prefetch diagnostic");
    let lower = serde_json::to_vec(&json!({
        "id": "local-c789", "status": "stopped", "stage": "implement",
        "error": "", "attempt": "0000"
    }))
    .expect("encode lower Chat prefetch checkpoint");
    let mismatched = serde_json::to_vec(&json!({
        "id": "local-wrong", "status": "done", "stage": "finish",
        "error": "", "attempt": "0003"
    }))
    .expect("encode mismatched Chat prefetch checkpoint");
    Gremlin::seed_degraded_prefetch_fixture(&checkpoint, &diagnostic, &lower, &mismatched);
}

/// Persist the compact-usage listing observation without completion evidence.
pub async fn persist_compact_usage_listing() {
    let initial = json!({
        "id": "gr-ls-usage", "status": "done",
        "cursor": {
            "name": "address-2", "type": "sequence", "done": false, "iteration": 2,
            "child": {
                "name": "judged-implementation", "type": "sequence", "done": false,
                "child": {"name": "implement", "type": "agent", "done": false}
            }
        },
        "token_usage": {
            "prompt_tokens": 1000, "completion_tokens": 36,
            "reasoning_tokens": 5, "cached_input_tokens": 260,
            "cache_creation_input_tokens": 0, "turns": 4
        }
    });
    crate::executor::gremlin::persist_compact_usage_listing(initial.as_object().unwrap()).await;
}

/// Persist a fixture in the configured sandbox, with a dead process for orphan tests.
pub fn persist_run(id: &str, status: &str, date: &str, usage: RunUsage) {
    let state = listing_record(id, status, date, usage);
    write_listing(id, status, &state);
}

/// Persist the recorded end used by listing duration observations.
pub fn persist_ended_listing(status: &str, started_at: &str, ended_at: &str) {
    let mut state = listing_record("fixture-ended", status, started_at, RunUsage::default());
    state.insert("ended_at".into(), json!(ended_at));
    write_listing("fixture-ended", status, &state);
}

fn listing_record(id: &str, status: &str, date: &str, usage: RunUsage) -> Map<String, Value> {
    json!({
        "id": id, "status": status, "started_at": date,
        "cursor": {"name": "finish", "type": "exec", "done": status == "done"},
        "pid": 2147483647u64, "project_root": "/tmp/项目", "attempt": "0001",
        "definition_path": "definition.json",
        "token_usage": {
            "prompt_tokens": usage.prompt_tokens,
            "completion_tokens": usage.completion_tokens,
            "reasoning_tokens": usage.reasoning_tokens,
            "cached_input_tokens": usage.cached_input_tokens,
            "cache_creation_input_tokens": usage.cache_creation_input_tokens,
            "turns": usage.turns,
        },
        "metadata": {"cli": {"launch_cmd": "gremlins launch a-very-long-definition.json --model test"}}
    })
    .as_object()
    .unwrap()
    .clone()
}

fn write_listing(id: &str, status: &str, state: &Map<String, Value>) {
    write_first_entry_record(id, state);
    if status == "done" {
        Gremlin::write_listing_fixture_finished(id);
    }
}

fn info_active_entries() -> Value {
    json!({
        "z-exec": {"stage": "build", "stage_type": "exec"},
        "a-agent": {"stage": "implement", "stage_type": "agent"}
    })
}

fn persist_info_active(status: &str) {
    let state = json!({
        "id": "gr-info-active", "status": status, "kind": "test",
        "active_invocations": info_active_entries()
    });
    write_first_entry_record("gr-info-active", state.as_object().unwrap());
}

/// Seed the running observation without orphan classification or a finished marker.
pub fn persist_info_active_running() {
    persist_info_active("running");
}

/// Seed the done observation, retaining the same invocation entries and attempt.
pub fn persist_info_active_done() {
    persist_info_active("done");
}

/// Verify that querying the done run left both saved invocations unchanged.
pub async fn assert_info_active_entries_saved() {
    crate::executor::gremlin::Gremlin::assert_info_active_entries_saved(&info_active_entries())
        .await;
}

/// Seed the finished persisted CLI query observation.
pub fn seed_cli_query(root: &TempDir) {
    Gremlin::finish_cli_fixture(seed_cli_checkpoint(
        root,
        "gr-query-fixture",
        json!({"exit_code": 7, "pid": 123, "ended_at": "end"}),
    ));
}

/// Seed the running persisted CLI query observation without a PID.
pub fn seed_cli_running(root: &TempDir) {
    seed_cli_checkpoint(
        root,
        "gr-running-fixture",
        json!({"status": "running", "exit_code": null}),
    );
}

/// A fresh-read capability for the crashed CLI query checkpoint.
pub struct CliCrashedEvidence<'a> {
    location: cli_fixture::Location<'a>,
}

/// Opaque checkpoint bytes, usable only as equality evidence.
#[derive(Debug, PartialEq, Eq)]
pub struct CliCheckpointBytes(Vec<u8>);

impl CliCrashedEvidence<'_> {
    /// Read the checkpoint again, failing if it is missing or unreadable.
    pub fn read_checkpoint(&self) -> CliCheckpointBytes {
        CliCheckpointBytes(self.location.checkpoint())
    }
}

/// Seed the crashed observation using the test's reaped child PID.
pub fn seed_cli_crashed(root: &TempDir, pid: u32) -> CliCrashedEvidence<'_> {
    CliCrashedEvidence {
        location: Gremlin::project_cli_fixture(
            seed_cli_checkpoint(
                root,
                "gr-crashed-fixture",
                json!({"status": "running", "pid": pid, "exit_code": null}),
            ),
            root.path(),
        )
        .into_location(),
    }
}

/// Seed the ordered listing observations, including the closed run.
pub fn seed_cli_listing(root: &TempDir) {
    Gremlin::project_cli_fixture(
        seed_cli_checkpoint(
            root,
            "gr-local-fixture",
            json!({
                "started_at": "2026-01-01T10:00:00Z",
                "ended_at": "2026-01-01T10:01:34Z",
                "metadata": {"cli": {"launch_cmd": "gremlins launch fixture"}},
                "token_usage": {"prompt_tokens": 60000, "completion_tokens": 2000, "reasoning_tokens": 500, "cached_input_tokens": 40000, "cache_creation_input_tokens": 10000, "turns": 3}
            }),
        ),
        root.path(),
    );
    Gremlin::project_cli_fixture(
        seed_cli_checkpoint(
            root,
            "gr-other-fixture",
            json!({"project_root": root.path().join("other"), "started_at": "2026-01-01T09:00:00Z"}),
        ),
        &root.path().join("other"),
    );
    Gremlin::project_cli_fixture(
        seed_cli_checkpoint(
            root,
            "gr-second-fixture",
            json!({
                "started_at": "2026-01-01T11:00:00Z",
                "token_usage": {"prompt_tokens": 60000, "cached_input_tokens": 40000}
            }),
        ),
        root.path(),
    );
    Gremlin::project_cli_fixture(
        seed_cli_checkpoint(
            root,
            "gr-zero-fixture",
            json!({
                "started_at": "2026-01-01T08:00:00Z",
                "token_usage": {"prompt_tokens": 0, "completion_tokens": 0, "reasoning_tokens": 0, "cached_input_tokens": 0, "cache_creation_input_tokens": 0, "turns": 0}
            }),
        ),
        root.path(),
    );
    Gremlin::close_cli_fixture(Gremlin::project_cli_fixture(
        seed_cli_checkpoint(root, "gr-closed-fixture", json!({})),
        root.path(),
    ));
}

/// Seed a finished run whose definition has a Land command.
pub fn seed_cli_land(root: &TempDir) {
    let location = seed_cli_checkpoint(root, "gr-land-fixture", json!({}));
    let definition = json!({"default_model": "openai/true", "stages": [], "land": {"land_cmds": ["printf landed"]}});
    Gremlin::install_cli_fixture_definition(location, definition.to_string().as_bytes());
}

fn seed_cli_checkpoint<'a>(root: &'a TempDir, id: &str, extra: Value) -> cli_fixture::Seeded<'a> {
    let mut state = json!({
        "id": id, "status": "done", "kind": "fixture",
        "cursor": {"name": "produce", "type": "exec", "done": true},
        "project_root": root.path(), "started_at": "2026-01-01T00:00:00Z",
        "attempt": "0001", "exit_code": 0
    });
    state
        .as_object_mut()
        .unwrap()
        .extend(extra.as_object().unwrap().clone());
    cli_fixture::seed_checkpoint(root, id, state.to_string().as_bytes())
}

pub use cli_fixture::CheckpointDiagnostic;

/// Fresh observations of the first attempt belonging to a live Chat session.
pub struct CliChatObservation<'a> {
    location: cli_fixture::Location<'a>,
}

pub fn capture_cli_chat<'a>(root: &'a TempDir, id: &str) -> CliChatObservation<'a> {
    crate::executor::gremlin::validate_gremlin_id(id).unwrap();
    CliChatObservation {
        location: cli_fixture::Location::first(root, id),
    }
}

impl CliChatObservation<'_> {
    pub fn log(&self) -> io::Result<String> {
        Gremlin::cli_fixture_log(&self.location)
    }

    pub fn finished(&self) -> bool {
        Gremlin::cli_fixture_finished(&self.location)
    }

    pub fn checkpoint_diagnostic(&self) -> CheckpointDiagnostic {
        self.location.checkpoint_diagnostic()
    }

    pub fn kind_status(&self) -> (String, String) {
        let state: Value = serde_json::from_slice(&self.location.checkpoint()).unwrap();
        (
            state["kind"].as_str().unwrap().to_owned(),
            state["status"].as_str().unwrap().to_owned(),
        )
    }
}

/// Fresh marker and log observations for the live threshold scenario.
pub struct CliLevelObservation<'a> {
    location: cli_fixture::Location<'a>,
}

pub fn capture_cli_level<'a>(root: &'a TempDir, id: &str) -> CliLevelObservation<'a> {
    crate::executor::gremlin::validate_gremlin_id(id).unwrap();
    CliLevelObservation {
        location: cli_fixture::Location::first(root, id),
    }
}

impl CliLevelObservation<'_> {
    pub fn finished(&self) -> bool {
        Gremlin::cli_fixture_finished(&self.location)
    }

    pub fn log(&self) -> io::Result<String> {
        Gremlin::cli_fixture_log(&self.location)
    }
}

/// The first completed entry in the strict log scenario, retained without reads.
pub struct CliFinishedLog<'a> {
    location: cli_fixture::FinishedLog<'a>,
}

pub fn poll_cli_finished_log(root: &TempDir) -> Option<CliFinishedLog<'_>> {
    Gremlin::poll_cli_fixture_finished_log(root).map(|location| CliFinishedLog { location })
}

impl<'a> CliFinishedLog<'a> {
    pub fn id(&self) -> String {
        let state: Value = serde_json::from_slice(&self.location.checkpoint()).unwrap();
        state["id"].as_str().unwrap().to_owned()
    }

    /// Append the scenario's structured stream record, then surrender write access.
    pub fn append(self, record: &LogRecord) -> CliLogObservation<'a> {
        let (location, mut log) = Gremlin::append_cli_fixture_log(self.location);
        writeln!(log, "{}", serde_json::to_string(record).unwrap()).unwrap();
        drop(log);
        CliLogObservation { location }
    }
}

/// Read-only access to the exact run log selected by a completion scan.
pub struct CliLogObservation<'a> {
    location: cli_fixture::Location<'a>,
}

impl CliLogObservation<'_> {
    pub fn log(&self) -> String {
        Gremlin::cli_fixture_log(&self.location).unwrap()
    }
}

pub fn poll_cli_startup_log(root: &TempDir) -> Option<CliLogObservation<'_>> {
    Gremlin::poll_cli_fixture_finished_log(root).map(|log| CliLogObservation {
        location: log.into_location(),
    })
}
