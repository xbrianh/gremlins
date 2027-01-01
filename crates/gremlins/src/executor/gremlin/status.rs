//! Read-only run metadata.

use std::path::{Path, PathBuf};

use serde_json::{Map, Value};

use super::{projection, str_field, ACTIVE_INVOCATIONS};

use crate::usage::RunUsage;

use gremlins_state::contracts::{StateError, StateStore};

mod process;

async fn persisted_status(
    tree: &Map<String, Value>,
    finished_marker_absent: bool,
) -> Result<String, StateError> {
    let status = str_field(tree, "status");
    if status != "running" || !finished_marker_absent {
        return Ok(status);
    }
    let Some(pid) = tree.get("pid").and_then(Value::as_u64) else {
        return Ok(status);
    };
    let recorded_at = str_field(tree, "pid_recorded_at");
    let gone = tokio::task::spawn_blocking(move || process::is_gone(pid, &recorded_at))
        .await
        .map_err(|error| StateError::Other(format!("persisted PID check: {error}")))?;
    Ok(if gone { "orphan".into() } else { status })
}

/// Classify recorded status using only confirmed absence on the selected backing.
/// Marker presence suppresses PID checks; lookup failures are returned.
async fn classify(tree: &Map<String, Value>, store: &dyn StateStore) -> Result<String, StateError> {
    let absent = str_field(tree, "status") == "running" && !super::is_finished(store).await?;
    persisted_status(tree, absent).await
}

/// A recorded stage invocation in a running gremlin.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ActiveInvocation {
    pub stage_run_id: String,
    pub stage: String,
    pub stage_type: String,
}

pub(super) async fn active_invocations(
    tree: &Map<String, Value>,
    store: &dyn StateStore,
) -> Result<Vec<ActiveInvocation>, StateError> {
    // Reuse status semantics, including the marker's suppression of orphan detection.
    // Terminal writes atomically set status and remove active_invocations before
    // writing the marker, so a separate marker filter is unnecessary.
    if classify(tree, store).await? != "running" {
        return Ok(Vec::new());
    }
    let Some(entries) = tree.get(ACTIVE_INVOCATIONS).and_then(Value::as_object) else {
        return Ok(Vec::new());
    };
    let mut invocations: Vec<_> = entries
        .iter()
        .filter_map(|(id, entry)| parse_entry(id, entry))
        .collect();
    invocations.sort_unstable_by(|a, b| a.stage_run_id.cmp(&b.stage_run_id));
    Ok(invocations)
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

/// An opaque backing location for presentation, never filesystem access.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DisplayLabel(String);

impl DisplayLabel {
    pub fn display(&self) -> &str {
        &self.0
    }
}

impl From<String> for DisplayLabel {
    fn from(label: String) -> Self {
        Self(label)
    }
}

impl From<&str> for DisplayLabel {
    fn from(label: &str) -> Self {
        Self(label.into())
    }
}

impl std::fmt::Display for DisplayLabel {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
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
    /// Presentation-only location supplied by the selected backing, not an I/O path.
    pub state_dir: DisplayLabel,
    pub started_at: String,
    pub model: String,
    pub attempt: String,
    pub kind: String,
    pub bail_info: Option<Map<String, Value>>,
    /// Typed usage from the same snapshot as the raw recorded usage.
    pub usage: RunUsage,
    /// Raw recorded usage for JSON/CLI consumers.
    pub token_usage: Option<Value>,
    artifact_dir: DisplayLabel,
    log_file: DisplayLabel,
    recorded: Map<String, Value>,
}

/// Display the recorded definition without requiring a valid status or replaying history.
pub(super) fn definition_name(tree: &Map<String, Value>) -> String {
    let recorded = str_field(tree, "definition_path");
    crate::core::discovery::definition_display_name(Path::new(&recorded))
        .unwrap_or_else(|| str_field(tree, "kind"))
}

pub(super) fn project_root(tree: &Map<String, Value>) -> PathBuf {
    str_field(tree, "project_root").into()
}

impl GremlinStatus {
    pub(super) async fn persisted(
        id: &str,
        tree: &Map<String, Value>,
        store: &dyn StateStore,
    ) -> Result<Self, StateError> {
        Ok(Self::project(
            id,
            tree,
            store.state_uri_display().into(),
            store.artifact_uri_display().into(),
            store
                .blob_uri_display(crate::executor::run_log::RUN_LOG)
                .into(),
            classify(tree, store).await?,
            super::stage_errors::current(store).await?,
        ))
    }

    fn project(
        id: &str,
        tree: &Map<String, Value>,
        state_dir: DisplayLabel,
        artifact_dir: DisplayLabel,
        log_file: DisplayLabel,
        status: String,
        bail_info: Option<Map<String, Value>>,
    ) -> Self {
        let mut projected = tree.clone();
        projection::project(&mut projected);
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
            project_root: project_root(tree),
            workdir: str_field(tree, "workdir").into(),
            state_dir,
            artifact_dir,
            log_file,
            started_at: str_field(tree, "started_at"),
            model: str_field(tree, "model"),
            attempt: str_field(tree, "attempt"),
            kind: str_field(tree, "kind"),
            bail_info,
            usage: RunUsage::from_tree(tree),
            token_usage: tree.get("token_usage").cloned(),
            recorded: ["ended_at", "exit_code", "pid", "metadata"]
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

    pub(super) async fn live(
        id: &str,
        tree: &Map<String, Value>,
        store: &dyn StateStore,
    ) -> Result<Self, StateError> {
        Ok(Self::project(
            id,
            tree,
            store.state_uri_display().into(),
            store.artifact_uri_display().into(),
            store
                .blob_uri_display(crate::executor::run_log::RUN_LOG)
                .into(),
            "running".into(),
            super::stage_errors::current(store).await?,
        ))
    }

    /// Presentation-only location of this attempt's artifact space.
    pub fn artifact_dir(&self) -> DisplayLabel {
        self.artifact_dir.clone()
    }

    /// Presentation-only location of this attempt's operational log.
    pub fn log_file(&self) -> DisplayLabel {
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

    /// Launch command recorded in this checkpoint, with absent metadata rendered empty.
    pub fn launch_command_display(&self) -> String {
        self.recorded["metadata"]
            .get("cli")
            .and_then(|cli| cli.get("launch_cmd"))
            .and_then(Value::as_str)
            .unwrap_or_default()
            .to_owned()
    }

    /// Fields shared by CLI and daemon status/info output.
    pub fn common_json(&self) -> Map<String, Value> {
        let value = serde_json::json!({
            "id": self.id, "status": self.status, "stage": self.stage,
            "definition": self.definition, "project_root": self.project_root.to_string_lossy(),
            "workdir": self.workdir.to_string_lossy(), "state_dir": self.state_dir.display(),
            "artifact_dir": self.artifact_dir().display(),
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
        map.insert("log_file".into(), self.log_file().to_string().into());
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

/// A persisted run's identity and either its metadata or its storage error.
#[derive(Debug, Clone)]
pub enum RunListing {
    Readable(Box<RunListingStatus>),
    Unreadable { id: String, error: String },
}

impl RunListing {
    pub fn id(&self) -> &str {
        match self {
            Self::Readable(status) => &status.id,
            Self::Unreadable { id, .. } => id,
        }
    }

    /// Order readable runs oldest first, followed by unreadable runs by ID.
    pub fn compare(&self, other: &Self) -> std::cmp::Ordering {
        match (self, other) {
            (Self::Readable(a), Self::Readable(b)) => {
                a.started_at.cmp(&b.started_at).then(a.id.cmp(&b.id))
            }
            (Self::Readable(_), Self::Unreadable { .. }) => std::cmp::Ordering::Less,
            (Self::Unreadable { .. }, Self::Readable(_)) => std::cmp::Ordering::Greater,
            (Self::Unreadable { id: a, .. }, Self::Unreadable { id: b, .. }) => a.cmp(b),
        }
    }
}

/// Row metadata decoded from a checkpoint summary.
#[derive(Debug, Clone)]
pub struct RunListingStatus {
    pub id: String,
    pub status: String,
    pub root_stage: String,
    pub started_at: String,
    pub ended_at: String,
    pub project_root: PathBuf,
    pub usage: RunUsage,
    pub launch_cmd: String,
}

type ListedAttempt =
    Result<(RunListingStatus, Box<dyn StateStore + Send + Sync>), (String, String)>;

async fn listed_attempts(project: Option<&str>) -> Result<Vec<ListedAttempt>, StateError> {
    let namespace = super::namespace();
    let latest = super::discovery::latest_listing_attempts(&namespace, project).await?;
    Ok(
        futures::future::join_all(latest.into_iter().map(|(id, (key, labels))| {
            let namespace = &namespace;
            async move {
                let result = async {
                    let labels = labels?;
                    let store = namespace.open(&key).await?;
                    let summary = store.read_checkpoint_summary().await?;
                    let status =
                        decode_listing(&id, &summary, !labels.contains(&super::finished_label()))
                            .await?;
                    Ok::<_, StateError>((status, store))
                }
                .await;
                result.map_err(|error| (id, error.to_string()))
            }
        }))
        .await,
    )
}

/// List open runs from labels and summaries, optionally scoped to a project.
/// Only enumeration failures fail the listing; per-key errors sort last by ID.
pub async fn list_runs(project: Option<&str>) -> Result<Vec<RunListing>, StateError> {
    let mut runs: Vec<_> = listed_attempts(project)
        .await?
        .into_iter()
        .map(|entry| match entry {
            Ok((status, _)) => RunListing::Readable(Box::new(status)),
            Err((id, error)) => RunListing::Unreadable { id, error },
        })
        .collect();
    runs.sort_by(RunListing::compare);
    Ok(runs)
}

type FleetStatus = Result<GremlinStatus, (String, String)>;

/// Read fleet statuses on the attempts selected by one summary enumeration.
/// Unreadable summaries remain per-run errors without reading their checkpoints.
pub async fn list_fleet_statuses() -> Result<Vec<FleetStatus>, StateError> {
    let attempts = listed_attempts(None).await?;
    Ok(
        futures::future::join_all(attempts.into_iter().map(|entry| async move {
            let (listing, store) = entry?;
            let id = listing.id;
            let result = async {
                let requested = super::validate_gremlin_id(&id)?;
                let snapshot = store
                    .read_checkpoint()
                    .await
                    .map_err(|error| error.to_string())?;
                let tree = super::discovery::confirmed_checkpoint(&requested, &snapshot)?;
                GremlinStatus::persisted(&id, &tree, store.as_ref())
                    .await
                    .map_err(|error| error.to_string())
            }
            .await;
            result.map_err(|error| (id, error))
        }))
        .await,
    )
}

async fn decode_listing(
    id: &str,
    summary: &Map<String, Value>,
    finished_marker_absent: bool,
) -> Result<RunListingStatus, StateError> {
    super::check_gremlin_id(id)?;
    if summary.get("id").and_then(Value::as_str) != Some(id) {
        return Err(StateError::Other(format!(
            "checkpoint summary does not identify selected gremlin {id:?}"
        )));
    }
    Ok(RunListingStatus {
        id: id.to_owned(),
        status: persisted_status(summary, finished_marker_absent).await?,
        root_stage: str_field(summary, "root_stage"),
        started_at: str_field(summary, "started_at"),
        ended_at: display_recorded(summary.get("ended_at").unwrap_or(&Value::Null)),
        project_root: project_root(summary),
        usage: RunUsage::from_tree(summary),
        launch_cmd: str_field(summary, "launch_cmd"),
    })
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
