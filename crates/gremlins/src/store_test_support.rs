//! Persisted fixtures for cross-crate query tests. Serialization details stay here.
use crate::executor::gremlin::RunUsage;

/// Persist a fixture in the configured sandbox, with a dead process for orphan tests.
pub fn persist_run(id: &str, status: &str, date: &str, usage: RunUsage) {
    let dir = crate::config::state_root().join(format!("{id}-0001"));
    std::fs::create_dir_all(&dir).unwrap();
    let state = serde_json::json!({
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
        "total_cost_usd": usage.cost_usd.or(Some(0.125)),
        "metadata": {"cli": {"launch_cmd": "gremlins launch a-very-long-definition.json --model test"}}
    });
    std::fs::write(dir.join("state.json"), serde_json::to_vec(&state).unwrap()).unwrap();
    if status == "done" {
        std::fs::write(dir.join("finished"), b"").unwrap();
    }
}
