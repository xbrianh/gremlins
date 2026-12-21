use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use serde_json::{Map, Value};

use super::{system_env, Gremlin, GremlinId, InactiveRunClaim, StateData, WorkDir};
use crate::core::proc::{run_logged_commands, sanitize_log_filename};
use crate::executor::{vars, RunError};

/// Terminal child ownership, without execution or runtime capabilities.
pub(in crate::executor) struct ChildResult {
    teardown: WorkspaceTeardown,
}

struct WorkspaceTeardown {
    id: GremlinId,
    state: StateData,
    workdir: Option<WorkDir>,
    scratchpad: WorkDir,
    project_root: PathBuf,
    env: HashMap<String, String>,
    scripts: Option<Arc<tempfile::TempDir>>,
    clean_cmds: Vec<String>,
}

pub(in crate::executor) trait TerminalCursorObservation {
    fn terminal_cursor_done(&self) -> bool;
}

fn terminal_cursor_done(state: &StateData) -> bool {
    state
        .read_field("cursor")
        .is_some_and(|cursor| cursor["done"] == true)
}

impl TerminalCursorObservation for Gremlin {
    fn terminal_cursor_done(&self) -> bool {
        terminal_cursor_done(&self.state)
    }
}

impl TerminalCursorObservation for ChildResult {
    fn terminal_cursor_done(&self) -> bool {
        terminal_cursor_done(&self.teardown.state)
    }
}

impl ChildResult {
    pub(in crate::executor) fn assessment(&self) -> Result<(), String> {
        let code = self
            .teardown
            .state
            .read_field("exit_code")
            .and_then(|value| value.as_i64())
            .unwrap_or(1);
        if code == 0 {
            Ok(())
        } else {
            Err(child_failure_reason(
                &self.teardown.state.state_tree(),
                self.teardown.state.stage_error().as_ref(),
                code,
            ))
        }
    }

    pub(in crate::executor) fn workspace_path(&self) -> Option<&Path> {
        self.teardown.workdir.as_ref().map(WorkDir::path)
    }

    pub(in crate::executor) async fn clean(self) {
        self.teardown.clean(false).await;
    }
}

fn child_failure_reason(
    raw: &Map<String, Value>,
    bail: Option<&Map<String, Value>>,
    exit_code: i64,
) -> String {
    let fallback = raw
        .get("stage")
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty() && *s != "starting")
        .map(|s| format!("stage {s}: exited {exit_code}"))
        .unwrap_or_else(|| format!("exited {exit_code}"));
    match bail {
        Some(bail) => {
            let detail = bail.get("detail").and_then(Value::as_str).unwrap_or("");
            let class = bail.get("class").and_then(Value::as_str).unwrap_or("");
            if !detail.is_empty() {
                if !class.is_empty() && class != "other" {
                    format!("{class}: {detail}")
                } else {
                    detail.to_string()
                }
            } else {
                fallback
            }
        }
        None => fallback,
    }
}

impl Gremlin {
    pub(in crate::executor) fn into_child_result(self) -> ChildResult {
        ChildResult {
            teardown: self.into_teardown(),
        }
    }

    fn into_teardown(self) -> WorkspaceTeardown {
        let clean_cmds = if self.clean_cmds.is_empty() {
            self.definition.clean_cmds().to_vec()
        } else {
            self.clean_cmds
        };
        WorkspaceTeardown {
            id: self.id,
            state: self.state,
            workdir: self.workdir,
            scratchpad: self.scratchpad,
            project_root: self.project_root,
            env: if self.env.is_empty() {
                self.runtime_config.base_process_env
            } else {
                self.env
            },
            scripts: self.scripts,
            clean_cmds,
        }
    }

    pub(in crate::executor) async fn publish_child_outputs(
        &mut self,
        child: &ChildResult,
        branch_path: &[String],
        name: &str,
    ) -> Result<(), RunError> {
        self.flush_accounting().await?;
        self.state
            .store_ref()
            .publish_branch_outputs(child.teardown.state.store_ref(), branch_path, name)
            .await?;
        Ok(())
    }

    /// Remove only the persisted run identified by registry-checked authority.
    /// Loading cleanup commands does not initialize the execution runtime.
    pub(in crate::executor) async fn remove_claimed(
        claim: &InactiveRunClaim,
        purge: bool,
    ) -> Result<(), String> {
        let id = claim.id();
        let mut gremlin = Self::open_claimed(claim).map_err(|e| format!("gremlin {id}: {e}"))?;
        if let Err(e) = gremlin.attach_clean_cmds() {
            log::warn!("gremlin {id}: could not load definition for clean commands: {e}");
        }
        gremlin.clean(purge).await;
        Ok(())
    }

    /// Run fork commands against a child workspace that was already created
    /// (by [`fork`]) but not yet populated.
    ///
    /// The child workspace directory must already exist (empty); that is the
    /// harness's responsibility.
    ///
    /// `fork_cmds` controls how the workspace is populated:
    /// - `None` (default): `cp -r` the parent's workspace into the child's.
    /// - `Some([])`: do nothing — leave the child workspace empty.
    /// - `Some(cmds)`: run each command with `{var}` substitution (same engine
    ///   as bootstrap's `launch_cmds`), with additional vars `{child_key}`,
    ///   `{child_name}`, `{child_id}`, `{parent_id}`, `{group_name}`, and env
    ///   vars `GREMLIN_WORKDIR` (parent) and `GREMLIN_FORK_WORKDIR` (child).
    pub async fn run_fork_cmds(
        &self,
        child_id: &str,
        child_key: &str,
        parent_id: &str,
        group_name: &str,
        child_workdir: &Path,
        fork_cmds: Option<&[String]>,
    ) -> Result<(), RunError> {
        let child_workdir = child_workdir.to_path_buf();

        match fork_cmds {
            None => self.copy_fork_workspace(&child_workdir)?,
            Some([]) => {
                // Do nothing — leave the child workspace empty.
            }
            Some(cmds) => {
                self.execute_fork_commands(
                    child_id,
                    child_key,
                    parent_id,
                    group_name,
                    &child_workdir,
                    cmds,
                )
                .await?;
            }
        }
        Ok(())
    }

    fn copy_fork_workspace(&self, child_workdir: &Path) -> Result<(), RunError> {
        // Default: copy parent workspace contents.
        let parent_workdir = self
            .workdir
            .as_ref()
            .map(|w| w.path().to_string_lossy().into_owned())
            .unwrap_or_default();
        if !parent_workdir.is_empty() {
            let status = std::process::Command::new("cp")
                .arg("-r")
                .arg(format!("{}/.", parent_workdir))
                .arg(child_workdir.to_string_lossy().as_ref())
                .status()
                .map_err(|e| RunError::Message(format!("failed to run cp for fork: {e}")))?;
            if !status.success() {
                return Err(RunError::Message(format!(
                    "cp failed with exit code {}",
                    status.code().unwrap_or(-1)
                )));
            }
        }
        Ok(())
    }

    async fn execute_fork_commands(
        &self,
        child_id: &str,
        child_key: &str,
        parent_id: &str,
        group_name: &str,
        child_workdir: &Path,
        cmds: &[String],
    ) -> Result<(), RunError> {
        let parent_workdir = self
            .workdir
            .as_ref()
            .map(|w| w.path().to_string_lossy().into_owned())
            .unwrap_or_default();
        let child_workdir_str = child_workdir.to_string_lossy().into_owned();
        let fork_cwd = self
            .workdir
            .as_ref()
            .map(|w| w.path().to_path_buf())
            .unwrap_or_else(|| self.project_root.clone());

        // Build env and substitution_env with GREMLINS_<KEY> entries
        // so {key} tokens resolve via ${} references in the child
        // shell — the same pattern exec stages use.
        let fork_vars: [(&str, &str); 5] = [
            ("child_key", child_key),
            ("child_name", child_key),
            ("child_id", child_id),
            ("parent_id", parent_id),
            ("group_name", group_name),
        ];

        let mut env: HashMap<String, String> = self.env.clone();
        env.insert("GREMLIN_WORKDIR".to_string(), parent_workdir);
        env.insert(
            "GREMLIN_FORK_WORKDIR".to_string(),
            child_workdir_str.clone(),
        );

        let mut substitution_env: HashMap<String, String> = HashMap::new();
        for (key, value) in &fork_vars {
            let env_key = format!("GREMLINS_{}", key.to_uppercase());
            env.insert(env_key.clone(), value.to_string());
            substitution_env.insert(env_key, value.to_string());
        }

        // {cwd} from the old substitute_bootstrap_vars — child workspace.
        {
            let cwd_key = "GREMLINS_CWD".to_string();
            env.insert(cwd_key.clone(), child_workdir_str.clone());
            substitution_env.insert(cwd_key, child_workdir_str.clone());
        }

        // Replace {key} with ${GREMLINS_KEY} — values travel through
        // the environment, never inline in the shell command.
        let substituted_cmds: Vec<String> = cmds
            .iter()
            .map(|cmd| {
                let mut s = cmd.clone();
                for (key, _) in &fork_vars {
                    let env_key = format!("GREMLINS_{}", key.to_uppercase());
                    s = s.replace(&format!("{{{key}}}"), &format!("${{{env_key}}}"));
                }
                s = s.replace("{cwd}", "${GREMLINS_CWD}");
                s
            })
            .collect();

        let log_name = format!("fork-{child_key}");
        let safe_name = sanitize_log_filename(child_key);
        let blob_name = format!("command_logs/fork-{safe_name}.log");
        let log_writer = self.state.store_ref().append_stream(&blob_name).await.ok();
        let result = run_logged_commands(
            &log_name,
            &substituted_cmds,
            &fork_cwd,
            &env,
            &substitution_env,
            None,
            log_writer,
            None,
        )
        .await;

        match result {
            Ok(r) if r.rc == 0 => {}
            Ok(r) => {
                let detail = if !r.stderr.is_empty() {
                    &r.stderr
                } else {
                    &r.output
                };
                return Err(RunError::Message(format!(
                    "fork command(s) failed with exit code {}: {}",
                    r.rc,
                    crate::core::text::truncate_tail(detail, 500),
                )));
            }
            Err(e) => {
                return Err(RunError::Message(format!("fork command(s) failed: {e}",)));
            }
        }
        Ok(())
    }

    /// Remove every filesystem asset this gremlin owns: its workspace and —
    /// when `remove_state_dir` is set — its state directory.
    ///
    /// Before removing anything, runs `clean_cmds` from the definition (if
    /// loaded and non-empty). Clean commands are best-effort: a non-zero exit
    /// logs a warning and teardown continues.
    ///
    /// Best-effort and never-raising: a removal that fails is logged at `warn`
    /// and the rest of the cleanup proceeds. Consuming `self` is the point —
    /// the handle points at paths that no longer exist, so any use after a
    /// `clean` is a compile error rather than a silent read of a dead run.
    ///
    /// Two ordering rules carry the meaning. The `closed` marker is touched
    /// *first*, so fleet viewers (`liveness_of_state_file`) see the gremlin as
    /// closed even if filesystem removal fails part-way. The state directory
    /// is removed *last*, so a partial cleanup never strands a workspace
    /// that nothing can trace back to a gremlin: if
    /// `state.json` is gone, every other asset is already gone.
    pub async fn clean(self, remove_state_dir: bool) {
        self.into_teardown().clean(remove_state_dir).await;
    }
}

impl WorkspaceTeardown {
    pub(super) async fn clean(self, remove_state_dir: bool) {
        // Mark closed before touching anything: a run that vanished without a
        // marker reads as a crash, not an intentional cleanup.
        if let Err(error) = self.state.store_ref().publish_blob_if_absent("closed", &[]) {
            log::warn!("clean: could not touch closed marker: {error}");
        }

        if !self.clean_cmds.is_empty() {
            self.run_clean_cmds(&self.clean_cmds).await;
        }

        self.clean_workspace();
        if let super::WorkDir::Persistent(path) = &self.scratchpad {
            if let Err(error) = super::scratchpad::remove(&self.scratchpad) {
                if error.kind() != std::io::ErrorKind::NotFound {
                    log::warn!(
                        "clean: could not remove scratchpad {}: {error}",
                        path.display()
                    );
                }
            }
        }

        if remove_state_dir {
            self.state.clean();
        }
    }

    /// Run clean commands with `{key}` interpolation against artifact contents.
    /// Best-effort: failures are logged and teardown continues.
    async fn run_clean_cmds(&self, cmds: &[String]) {
        let subst_vars = self.resolve_clean_artifacts(cmds).await;
        let (substituted, substitution_env) = Self::substitute_clean_commands(cmds, &subst_vars);
        let scripts = match self
            .scripts
            .clone()
            .map(Ok)
            .unwrap_or_else(|| super::scripts::materialize_scripts(&self.state))
        {
            Ok(scripts) => scripts,
            Err(error) => {
                log::warn!("clean: could not write scripts (continuing teardown): {error}");
                return;
            }
        };
        let env = self.clean_command_env(scripts.path());
        self.execute_clean_commands(&substituted, &env, &substitution_env)
            .await;
    }

    async fn resolve_clean_artifacts(&self, cmds: &[String]) -> HashMap<String, String> {
        // Resolve {key} → artifact content for each bare placeholder found.
        let mut subst_vars: HashMap<String, String> = HashMap::new();
        for cmd in cmds {
            let bytes = cmd.as_bytes();
            let mut i = 0;
            while i < bytes.len() {
                if bytes[i] != b'{' {
                    i += 1;
                    continue;
                }
                // Skip ${...} — shell variables pass through unchanged.
                if i > 0 && bytes[i - 1] == b'$' {
                    i += 1;
                    continue;
                }
                let start = i;
                i += 1;
                while i < bytes.len() && bytes[i] != b'}' {
                    i += 1;
                }
                if i >= bytes.len() {
                    break; // unclosed brace — stop scanning this command
                }
                let key = &cmd[start + 1..i];
                i += 1; // skip '}'
                if subst_vars.contains_key(key) {
                    continue;
                }
                let uri_str = format!("artifact://{key}");
                match self.state.content(&uri_str, None).await {
                    Ok(content) => {
                        let trimmed = content.trim_end_matches('\n').to_string();
                        subst_vars.insert(key.to_string(), trimmed);
                    }
                    Err(_) => {
                        // Unknown key — leave as-is.
                    }
                }
            }
        }

        subst_vars
    }

    fn substitute_clean_commands(
        cmds: &[String],
        subst_vars: &HashMap<String, String>,
    ) -> (Vec<String>, HashMap<String, String>) {
        // Convert {key} → ${GREMLINS_KEY} using env-backed substitution.
        // Values travel through the environment, never inline in the shell
        // command, so injection payloads like $(...) are not executed.
        let mut substitution_env: HashMap<String, String> = HashMap::new();
        let mut key_to_env: HashMap<String, String> = HashMap::new();
        let empty_subs = HashMap::new();
        let substituted: Vec<String> = cmds
            .iter()
            .map(|cmd| {
                vars::substitute_vars_to_env(
                    cmd,
                    &empty_subs,
                    subst_vars,
                    &empty_subs,
                    &mut substitution_env,
                    &mut key_to_env,
                )
            })
            .collect();

        (substituted, substitution_env)
    }

    fn clean_command_env(&self, bin: &Path) -> HashMap<String, String> {
        // Build env with system vars.
        let system = system_env(
            self.id.as_str(),
            &self.project_root,
            self.workdir.as_ref().map(|w| w.path()),
            bin,
        );
        let mut env = self.env.clone();
        env.extend(system);
        env
    }

    async fn execute_clean_commands(
        &self,
        substituted: &[String],
        env: &HashMap<String, String>,
        substitution_env: &HashMap<String, String>,
    ) {
        let log_name = "clean";
        let log_writer = self
            .state
            .store_ref()
            .append_stream("command_logs/clean.log")
            .await
            .ok();
        let result = run_logged_commands(
            log_name,
            substituted,
            &self.project_root,
            env,
            substitution_env,
            None,
            log_writer,
            None,
        )
        .await;

        match result {
            Ok(r) if r.rc == 0 => {
                log::info!("clean: commands completed successfully");
            }
            Ok(r) => {
                let detail = if !r.stderr.is_empty() {
                    &r.stderr
                } else {
                    &r.output
                };
                log::warn!(
                    "clean: commands exited with {} (continuing teardown): {}",
                    r.rc,
                    crate::core::text::truncate_tail(detail, 500),
                );
            }
            Err(e) => {
                log::warn!("clean: commands failed (continuing teardown): {e}");
            }
        }
    }

    /// Remove the workspace, best-effort.
    fn clean_workspace(&self) {
        let Some(workdir) = &self.workdir else {
            return;
        };
        let path = workdir.path();
        if path.exists() {
            if let Err(error) = std::fs::remove_dir_all(path) {
                log::warn!(
                    "clean: could not remove workspace {}: {error}",
                    path.display()
                );
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::child_failure_reason;

    fn stage_state(stage: &str) -> serde_json::Map<String, serde_json::Value> {
        serde_json::json!({"stage": stage})
            .as_object()
            .unwrap()
            .clone()
    }

    fn bail_state(class: &str) -> serde_json::Map<String, serde_json::Value> {
        serde_json::json!({"class": class, "detail": "artifact not bound: hello"})
            .as_object()
            .unwrap()
            .clone()
    }

    #[test]
    fn child_failure_reason_prefers_bail_detail_with_class() {
        let raw = stage_state("starting");
        let bail = bail_state("wiring");
        assert_eq!(
            child_failure_reason(&raw, Some(&bail), 1),
            "wiring: artifact not bound: hello"
        );
    }

    #[test]
    fn child_failure_reason_omits_other_class_prefix() {
        let raw = stage_state("starting");
        let bail = bail_state("other");
        assert_eq!(
            child_failure_reason(&raw, Some(&bail), 1),
            "artifact not bound: hello"
        );
    }

    #[test]
    fn child_failure_reason_falls_back_to_stage_field() {
        let raw = stage_state("run");
        assert_eq!(child_failure_reason(&raw, None, 3), "stage run: exited 3");
    }

    #[test]
    fn child_failure_reason_falls_back_to_bare_exit_code() {
        let raw = stage_state("starting");
        assert_eq!(child_failure_reason(&raw, None, 2), "exited 2");
    }
}
