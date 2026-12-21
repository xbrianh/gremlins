//! Read-only run metadata.
use std::path::{Path, PathBuf};

use serde_json::{Map, Value};

use crate::usage::RunUsage;

use crate::executor::{
    state::{
        self,
        contracts::{StateStore, ACTIVE_INVOCATIONS, FINISHED_MARKER, RUN_LOG_BLOB},
    },
    str_field,
};

mod process;

fn persisted_status(tree: &Map<String, Value>, finished_marker_absent: bool) -> String {
    let status = str_field(tree, "status");
    let pid_recorded_at = str_field(tree, "pid_recorded_at");
    let pid = tree.get("pid").and_then(Value::as_u64);
    if status == "running"
        && finished_marker_absent
        && pid.is_some_and(|pid| process::is_gone(pid, &pid_recorded_at))
    {
        "orphan".into()
    } else {
        status
    }
}

/// Classify recorded status using only confirmed absence on the selected backing.
/// Probe failures and marker presence both retain running without checking the PID.
fn classify(tree: &Map<String, Value>, store: &dyn StateStore) -> String {
    let absent = str_field(tree, "status") == "running"
        && matches!(store.try_exists(FINISHED_MARKER), Ok(false));
    persisted_status(tree, absent)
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
    store: &dyn StateStore,
) -> Vec<ActiveInvocation> {
    // Reuse status semantics, including the marker's suppression of orphan detection.
    // Terminal writes atomically set status and remove active_invocations before
    // writing the marker, so a separate marker filter is unnecessary.
    if classify(tree, store) != "running" {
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

/// A read-only snapshot, reporting abandoned running records as orphan.
#[derive(Debug, Clone)]
pub struct GremlinStatus {
    pub id: String,
    pub status: String,
    pub stage: String,
    pub definition: String,
    pub project_root: PathBuf,
    pub workdir: PathBuf,
    /// Presentation-only location supplied by the selected backing, not an I/O path.
    pub state_dir: PathBuf,
    pub started_at: String,
    pub model: String,
    pub attempt: String,
    pub kind: String,
    pub bail_info: Option<Map<String, Value>>,
    /// Typed usage from the same snapshot as the raw recorded usage.
    pub usage: RunUsage,
    /// Raw recorded usage for JSON/CLI consumers.
    pub token_usage: Option<Value>,
    artifact_dir: PathBuf,
    log_file: PathBuf,
    recorded: Map<String, Value>,
}

/// Display the recorded definition without requiring a valid status or replaying history.
pub(super) fn definition_name(tree: &Map<String, Value>) -> String {
    let recorded = str_field(tree, "definition_path");
    crate::core::discovery::definition_display_name(Path::new(&recorded))
        .unwrap_or_else(|| str_field(tree, "kind"))
}

impl GremlinStatus {
    pub(super) fn persisted(id: &str, tree: &Map<String, Value>, store: &dyn StateStore) -> Self {
        Self::project(
            id,
            tree,
            store.state_uri_display().into(),
            store.artifact_uri_display().into(),
            store.blob_uri_display(RUN_LOG_BLOB).into(),
            classify(tree, store),
        )
    }

    fn project(
        id: &str,
        tree: &Map<String, Value>,
        state_dir: PathBuf,
        artifact_dir: PathBuf,
        log_file: PathBuf,
        status: String,
    ) -> Self {
        let mut projected = tree.clone();
        state::projection::project(&mut projected);
        let tree = &projected;
        let definition = definition_name(tree);
        Self {
            id: id.to_owned(),
            status,
            stage: tree
                .get("sub_stage")
                .and_then(Value::as_str)
                .map(str::to_owned)
                .unwrap_or_else(|| str_field(tree, "stage")),
            definition,
            project_root: str_field(tree, "project_root").into(),
            workdir: str_field(tree, "workdir").into(),
            state_dir,
            artifact_dir,
            log_file,
            started_at: str_field(tree, "started_at"),
            model: str_field(tree, "model"),
            attempt: str_field(tree, "attempt"),
            kind: str_field(tree, "kind"),
            bail_info: None,
            usage: RunUsage::from_tree(tree),
            token_usage: tree.get("token_usage").cloned(),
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
        artifact_dir: PathBuf,
        log_file: PathBuf,
        bail: Option<Map<String, Value>>,
    ) -> Self {
        let mut view = Self::project(
            id,
            tree,
            state_dir,
            artifact_dir,
            log_file,
            "running".into(),
        );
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

    /// Presentation-only location of this attempt's artifact space.
    pub fn artifact_dir(&self) -> PathBuf {
        self.artifact_dir.clone()
    }

    /// Presentation-only location of this attempt's operational log.
    pub fn log_file(&self) -> PathBuf {
        self.log_file.clone()
    }

    /// Recorded end time, with null rendered as an empty cell.
    pub fn ended_at_display(&self) -> String {
        display_recorded(&self.recorded["ended_at"])
    }

    /// Recorded exit code, preserving numeric and string values.
    pub fn exit_code_display(&self) -> String {
        display_recorded(&self.recorded["exit_code"])
    }

    /// Recorded process ID, preserving numeric and string values.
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
    /// Root cursor stage from the same snapshot as the status view.
    pub root_stage: String,
    pub launch_cmd: String,
}

/// List the latest attempt of each open persisted run, oldest first.
/// Closed, unreadable, and empty state entries are omitted.
pub fn list_runs() -> Vec<RunListing> {
    let mut runs = Vec::new();
    for attempt in state::discover_open_attempts(RUN_LOG_BLOB) {
        let tree = attempt.snapshot;
        let status = persisted_status(&tree, attempt.finished_marker_absent);
        let view = GremlinStatus::project(
            &attempt.id,
            &tree,
            attempt.display_state_dir,
            attempt.display_artifact_dir,
            attempt.display_blob,
            status,
        );
        let launch_cmd = tree
            .get("metadata")
            .and_then(|v| v.get("cli"))
            .and_then(|v| v.get("launch_cmd"))
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_owned();
        let root_stage =
            state::projection::string(state::projection::borrowed_field(&tree, "stage"));
        runs.push(RunListing {
            view,
            root_stage,
            launch_cmd,
        });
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
