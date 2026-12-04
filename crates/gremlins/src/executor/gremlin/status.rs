//! Read-only run metadata.
use std::path::{Path, PathBuf};

use serde_json::{Map, Value};

use crate::executor::{
    state::{self, ACTIVE_INVOCATIONS},
    str_field,
};

mod process;

fn persisted_status(tree: &Map<String, Value>, state_dir: &Path) -> String {
    let status = str_field(tree, "status");
    let started_at = str_field(tree, "started_at");
    let pid = tree.get("pid").and_then(Value::as_u64);
    if status == "running"
        && matches!(
            state_dir.join(state::FINISHED_MARKER).try_exists(),
            Ok(false)
        )
        && pid.is_some_and(|pid| process::is_gone(pid, &started_at))
    {
        "orphan".into()
    } else {
        status
    }
}

/// A recorded stage invocation in a running gremlin.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ActiveInvocation {
    pub stage_run_id: String,
    pub stage: String,
    pub stage_type: String,
}

pub(super) fn active_invocations(
    tree: &Map<String, Value>,
    state_dir: &Path,
) -> Vec<ActiveInvocation> {
    // Reuse status semantics, including the marker's suppression of orphan detection.
    // Terminal writes atomically set status and remove active_invocations before
    // writing the marker, so a separate marker filter is unnecessary.
    if persisted_status(tree, state_dir) != "running" {
        return Vec::new();
    }
    let Some(entries) = tree.get(ACTIVE_INVOCATIONS).and_then(Value::as_object) else {
        return Vec::new();
    };
    let mut invocations: Vec<_> = entries
        .iter()
        .filter_map(|(id, entry)| parse_entry(id, entry))
        .collect();
    invocations.sort_unstable_by(|a, b| a.stage_run_id.cmp(&b.stage_run_id));
    invocations
}

fn parse_entry(id: &str, entry: &Value) -> Option<ActiveInvocation> {
    let stage = entry.get("stage")?.as_str()?;
    let stage_type = entry.get("stage_type")?.as_str()?;
    if id.is_empty() || stage.is_empty() || stage_type.is_empty() {
        return None;
    }
    Some(ActiveInvocation {
        stage_run_id: id.to_owned(),
        stage: stage.to_owned(),
        stage_type: stage_type.to_owned(),
    })
}

/// Recorded run usage. Missing or invalid values remain unknown, not zero.
#[derive(Debug, Clone, Copy, Default, PartialEq)]
pub struct RunUsage {
    pub prompt_tokens: Option<u64>,
    pub completion_tokens: Option<u64>,
    pub reasoning_tokens: Option<u64>,
    pub cached_input_tokens: Option<u64>,
    pub cache_creation_input_tokens: Option<u64>,
    pub turns: Option<u64>,
    pub cost_usd: Option<f64>,
}

impl RunUsage {
    fn from_tree(tree: &Map<String, Value>) -> Self {
        let tokens = tree.get("token_usage").and_then(Value::as_object);
        let count = |key| tokens?.get(key)?.as_u64();
        Self {
            prompt_tokens: count("prompt_tokens"),
            completion_tokens: count("completion_tokens"),
            reasoning_tokens: count("reasoning_tokens"),
            cached_input_tokens: count("cached_input_tokens"),
            cache_creation_input_tokens: count("cache_creation_input_tokens"),
            turns: count("turns"),
            cost_usd: tree.get("total_cost_usd").and_then(Value::as_f64),
        }
    }
}

/// A read-only snapshot, reporting abandoned running records as orphan.
#[derive(Debug, Clone)]
pub struct GremlinStatus {
    pub id: String,
    pub status: String,
    pub stage: String,
    pub definition: String,
    pub project_root: PathBuf,
    pub workdir: PathBuf,
    pub state_dir: PathBuf,
    pub started_at: String,
    pub model: String,
    pub attempt: String,
    pub kind: String,
    pub bail_info: Option<Map<String, Value>>,
    /// Typed usage from the same snapshot as the raw compatibility fields.
    pub usage: RunUsage,
    /// Raw recorded usage, retained for existing JSON/CLI consumers.
    pub token_usage: Option<Value>,
    pub total_cost_usd: Option<f64>,
    recorded: Map<String, Value>,
}

impl GremlinStatus {
    pub(crate) fn from_tree(id: &str, tree: &Map<String, Value>, state_dir: PathBuf) -> Self {
        let recorded = str_field(tree, "definition_path");
        let definition = Path::new(&recorded)
            .file_stem()
            .and_then(|s| s.to_str())
            .filter(|s| !s.is_empty())
            .map(str::to_owned)
            .unwrap_or_else(|| str_field(tree, "kind"));
        Self {
            id: id.to_owned(),
            status: persisted_status(tree, &state_dir),
            stage: str_field(tree, "stage"),
            definition,
            project_root: str_field(tree, "project_root").into(),
            workdir: str_field(tree, "workdir").into(),
            state_dir,
            started_at: str_field(tree, "started_at"),
            model: str_field(tree, "model"),
            attempt: str_field(tree, "attempt"),
            kind: str_field(tree, "kind"),
            bail_info: None,
            usage: RunUsage::from_tree(tree),
            token_usage: tree.get("token_usage").cloned(),
            total_cost_usd: tree.get("total_cost_usd").and_then(Value::as_f64),
            recorded: ["ended_at", "exit_code", "pid"]
                .into_iter()
                .map(|key| {
                    (
                        key.to_owned(),
                        tree.get(key).cloned().unwrap_or(Value::Null),
                    )
                })
                .collect(),
        }
    }

    pub(crate) fn live(
        id: &str,
        tree: &Map<String, Value>,
        state_dir: PathBuf,
        bail: Option<Map<String, Value>>,
    ) -> Self {
        let mut view = Self::from_tree(id, tree, state_dir);
        view.status = "running".into();
        view.bail_info = bail;
        view
    }

    /// Recorded end time, when it is a string.
    #[cfg(test)]
    pub(crate) fn ended_at(&self) -> Option<&str> {
        self.recorded["ended_at"].as_str()
    }

    /// Recorded exit code, when it fits in a signed 32-bit integer.
    #[cfg(test)]
    pub(crate) fn exit_code(&self) -> Option<i32> {
        self.recorded["exit_code"].as_i64()?.try_into().ok()
    }

    /// Recorded process ID, when it fits in an unsigned 32-bit integer.
    #[cfg(test)]
    pub(crate) fn pid(&self) -> Option<u32> {
        self.recorded["pid"].as_u64()?.try_into().ok()
    }

    /// Directory containing this attempt's artifacts.
    pub fn artifact_dir(&self) -> PathBuf {
        self.state_dir.join("artifacts")
    }

    /// Path to this attempt's operational log.
    pub fn log_file(&self) -> PathBuf {
        self.state_dir.join("log")
    }

    /// Recorded end time, with null rendered as an empty cell.
    pub fn ended_at_display(&self) -> String {
        display_recorded(&self.recorded["ended_at"])
    }

    /// Recorded exit code, preserving numeric and legacy string values.
    pub fn exit_code_display(&self) -> String {
        display_recorded(&self.recorded["exit_code"])
    }

    /// Recorded process ID, preserving numeric and legacy string values.
    pub fn pid_display(&self) -> String {
        display_recorded(&self.recorded["pid"])
    }

    /// Fields shared by CLI and daemon status/info output.
    pub fn common_json(&self) -> Map<String, Value> {
        let value = serde_json::json!({
            "id": self.id, "status": self.status, "stage": self.stage,
            "definition": self.definition, "project_root": self.project_root.to_string_lossy(),
            "workdir": self.workdir.to_string_lossy(), "state_dir": self.state_dir.to_string_lossy(),
            "artifact_dir": self.artifact_dir().to_string_lossy(),
            "started_at": self.started_at, "ended_at": self.recorded["ended_at"],
            "exit_code": self.recorded["exit_code"], "pid": self.recorded["pid"], "model": self.model,
            "attempt": self.attempt, "kind": self.kind, "token_usage": self.token_usage,
            "total_cost_usd": self.total_cost_usd,
        });
        value
            .as_object()
            .expect("common_json always produces an object")
            .clone()
    }

    /// Status fields plus operational log location and bail details.
    pub fn info_json(&self) -> Map<String, Value> {
        let mut map = self.common_json();
        map.insert(
            "log_file".into(),
            self.log_file().to_string_lossy().into_owned().into(),
        );
        map.insert(
            "bail_info".into(),
            self.bail_info
                .clone()
                .map(Value::Object)
                .unwrap_or(Value::Null),
        );
        map
    }
}

/// A persisted run and its original CLI launch command.
#[derive(Debug, Clone)]
pub struct RunListing {
    pub view: GremlinStatus,
    pub launch_cmd: String,
}

/// List the latest attempt of each open persisted run, oldest first.
/// Closed, unreadable, and empty state entries are omitted.
pub fn list_runs() -> Vec<RunListing> {
    let mut runs = Vec::new();
    for (id, path) in state::list_state_dirs() {
        if path.with_file_name("closed").exists() {
            continue;
        }
        let tree = state::read_state_json(Some(&path));
        if tree.is_empty() {
            continue;
        }
        let view = GremlinStatus::from_tree(
            &id,
            &tree,
            path.parent().unwrap_or(Path::new("")).to_path_buf(),
        );
        let launch_cmd = tree
            .get("metadata")
            .and_then(|v| v.get("cli"))
            .and_then(|v| v.get("launch_cmd"))
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_owned();
        runs.push(RunListing { view, launch_cmd });
    }
    runs.sort_by(|a, b| {
        a.view
            .started_at
            .cmp(&b.view.started_at)
            .then(a.view.id.cmp(&b.view.id))
    });
    runs
}

fn display_recorded(value: &Value) -> String {
    match value {
        Value::Null => String::new(),
        Value::String(text) => text.clone(),
        other => other.to_string(),
    }
}

#[cfg(test)]
mod tests;
