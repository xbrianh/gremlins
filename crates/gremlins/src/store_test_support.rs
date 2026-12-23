//! Persisted fixtures for cross-crate query tests. Serialization details stay here.
use crate::definition::StaticDefinition;
use crate::executor::gremlin::RunUsage;
use crate::executor::state::{write_first_entry_finished_marker, write_first_entry_record};
use serde_json::{json, Map, Value};

use crate::executor::{gremlin::Gremlin, state::watch_fixture};

/// Append one serialized usage line to the initialized worker's log.
pub fn append_watch_usage(gremlin: &Gremlin, bytes: &[u8]) {
    let status = gremlin.status_view();
    watch_fixture::append_worker_log(&status.id, &status.state_dir, bytes);
}

/// Replace the worker's history with the ordered observations made by the test.
pub fn replace_watch_usage_history(gremlin: &Gremlin, records: &[String]) {
    let status = gremlin.status_view();
    let history = format!("{}\n", records.join("\n"));
    watch_fixture::overwrite_worker_history(&status.id, &status.state_dir, history.as_bytes());
}

/// Replace only the summary, leaving ledger accounting independent.
pub fn replace_watch_usage_summary(gremlin: &Gremlin, token_usage: Value, revision: u64) {
    let status = gremlin.status_view();
    let (bytes, replacement) = watch_fixture::read_worker_checkpoint(&status.id, &status.state_dir);
    let mut checkpoint: Value = serde_json::from_slice(&bytes).expect("decode Watch checkpoint");
    checkpoint["token_usage"] = token_usage;
    checkpoint["usage_revision"] = json!(revision);
    replacement.write(&serde_json::to_vec(&checkpoint).expect("encode Watch summary"));
}

/// Damage only the accounting companion after a successful usage read.
pub fn corrupt_watch_usage_companion(gremlin: &Gremlin) {
    let status = gremlin.status_view();
    watch_fixture::corrupt_worker_companion(&status.id, &status.state_dir);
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

pub use crate::executor::state::replay_types::{ReplayCleanup, ReplayLog, RunReplayLog};

/// Overwrite only the requested identity checkpoint in the configured sandbox.
pub fn seed_replay_log(id: &str) -> ReplayLog {
    seed_replay_checkpoint(id, json!({"id": id}))
}

/// Seed the completed TUI replay checkpoint, leaving completion evidence untouched.
pub fn seed_tui_replay() -> ReplayLog {
    seed_replay_checkpoint("gr-tui-replay", json!({"id":"gr-tui-replay","exit_code":0}))
}

/// Capture the existing reconnect fixture without touching its checkpoint or log.
pub fn capture_reconnect_log() -> ReplayLog {
    crate::executor::state::capture_reconnect()
}

/// Seed the identity-only fixture used to observe deletion during replay.
pub fn seed_deleted_replay() -> (ReplayLog, ReplayCleanup) {
    crate::executor::state::seed_deleted(&serde_json::to_vec(&json!({"id":"gr-deleted"})).unwrap())
}

/// Seed the unfinished replay checkpoint, retaining an explicit null exit code.
pub fn seed_unfinished_replay() -> (ReplayLog, ReplayCleanup) {
    crate::executor::state::seed_unfinished(
        &serde_json::to_vec(&json!({"id":"gr-replay-test","exit_code":null})).unwrap(),
    )
}

/// Seed the completed replay checkpoint, leaving completion evidence untouched.
pub fn seed_completed_replay() -> (ReplayLog, ReplayCleanup) {
    crate::executor::state::seed_completed(
        &serde_json::to_vec(&json!({"id":"gr-replay-test","exit_code":0})).unwrap(),
    )
}

/// Reserve a unique arrival scenario and seed its unfinished checkpoint.
pub fn reserve_replay_arrival() -> (String, ReplayCleanup) {
    let (id, reservation) = crate::executor::state::reserve_arrival();
    let cleanup =
        reservation.seed(&serde_json::to_vec(&json!({"id":id,"exit_code":null})).unwrap());
    (id, cleanup)
}

/// Reserve a unique read-failure scenario and seed its unfinished checkpoint.
pub fn reserve_replay_failure() -> (String, ReplayCleanup) {
    let (id, reservation) = crate::executor::state::reserve_failure();
    let cleanup =
        reservation.seed(&serde_json::to_vec(&json!({"id":id,"exit_code":null})).unwrap());
    (id, cleanup)
}

/// Capture only the existing run's operational log, without changing the run.
pub fn capture_run_replay_log(gremlin: &crate::executor::gremlin::Gremlin) -> RunReplayLog {
    let status = gremlin.status_view();
    crate::executor::state::capture_run(&status.id, status.log_file())
}

fn seed_replay_checkpoint(id: &str, checkpoint: Value) -> ReplayLog {
    let bytes = serde_json::to_vec(&checkpoint).unwrap();
    crate::executor::state::seed_replay(id, &bytes)
}

/// Persist saved Watch history for `watch-abcd` in the configured sandbox.
pub fn persist_watch_history(definition: &StaticDefinition, lines: &[String]) {
    let bytes = serde_json::to_vec(&definition.to_expanded_json())
        .expect("encode Watch history definition");
    crate::executor::state::watch_fixture::persist_watch_history(&bytes, lines);
}

/// Persist the saved Watch tree for `gr-tree` in the configured sandbox.
pub fn persist_saved_watch_tree(definition: &StaticDefinition) {
    let bytes = serde_json::to_vec(&definition.to_expanded_json())
        .expect("encode saved Watch tree definition");
    crate::executor::state::watch_fixture::persist_saved_watch_tree(&bytes);
}

/// Corrupt only the saved Watch tree's committed definition archive.
pub fn corrupt_saved_watch_tree() {
    crate::executor::state::watch_fixture::corrupt_saved_watch_tree();
}

/// Seed the fixed completed Chat prefetch observation with a numeric attempt.
pub fn seed_chat_prefetch_deduplicates_and_caps() {
    let checkpoint = serde_json::to_vec(&json!({
        "id": "local-abc1", "status": "done", "stage": "implement",
        "error": "", "attempt": 1
    }))
    .expect("encode completed Chat prefetch checkpoint");
    let diagnostic = serde_json::to_vec(&json!({
        "class": "Bail", "detail": "must be ignored", "ts": "2025-01-01T00:00:00Z"
    }))
    .expect("encode ignored Chat prefetch diagnostic");
    crate::executor::state::prefetch_fixture::seed_chat_prefetch_deduplicates_and_caps(
        &checkpoint,
        &diagnostic,
    );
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
    crate::executor::state::prefetch_fixture::seed_chat_prefetch_degraded_by_bad_entry(
        &checkpoint,
        &diagnostic,
        &lower,
        &mismatched,
    );
}

/// Persist the compact-usage listing observation without completion evidence.
pub fn persist_compact_usage_listing() {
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
    crate::executor::state::persist_compact_usage_listing(initial.as_object().unwrap());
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
        write_first_entry_finished_marker(id);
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
pub fn assert_info_active_entries_saved() {
    crate::executor::state::assert_info_active_entries_saved(&info_active_entries());
}
