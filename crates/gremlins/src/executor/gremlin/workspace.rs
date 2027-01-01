use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use serde_json::{Map, Value};

use super::{system_env, Gremlin, GremlinId, WorkDir};
use crate::core::proc::{run_logged_commands, ProcError};
use crate::executor::{vars, RunError};
use crate::interpolation::{placeholder_keys, resolve_key};
use gremlins_state::contracts::{StateError, StateStore, StreamWriter};

const COMMAND_LOGS: &str = "command_logs";
const BOOTSTRAP_LOG: &str = "command_logs/bootstrap.log";
const CLEAN_LOG: &str = "command_logs/clean.log";

enum CommandLog<'a> {
    Exec(&'a str),
    Bootstrap,
    Fork(&'a str),
    Join(&'a str),
    Clean,
}

impl CommandLog<'_> {
    async fn open(self, store: &dyn StateStore) -> Result<Box<dyn StreamWriter>, StateError> {
        let name = match self {
            Self::Exec(stage) => labeled_log("exec", stage),
            Self::Bootstrap => BOOTSTRAP_LOG.into(),
            Self::Fork(child_key) => labeled_log("fork", child_key),
            Self::Join(child_name) => labeled_log("join", child_name),
            Self::Clean => CLEAN_LOG.into(),
        };
        store.append_stream(&name).await
    }
}

/// Escape every byte outside `[A-Za-z0-9_-]` as `%XX`, so distinct labels never
/// share a log and no label forms a traversal.
fn encode_label(label: &str) -> String {
    use std::fmt::Write;
    let mut encoded = String::with_capacity(label.len());
    for byte in label.bytes() {
        if byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'-') {
            encoded.push(byte as char);
        } else {
            write!(encoded, "%{byte:02X}").expect("format label byte");
        }
    }
    encoded
}

fn labeled_log(kind: &str, label: &str) -> String {
    format!("{COMMAND_LOGS}/{kind}-{}.log", encode_label(label))
}

/// Terminal child ownership, without execution or runtime capabilities.
pub(in crate::executor) struct ChildResult {
    teardown: WorkspaceTeardown,
}

struct WorkspaceTeardown {
    id: GremlinId,
    store: Arc<dyn StateStore + Send + Sync>,
    location: Option<(gremlins_state::Namespace, String)>,
    workdir: Option<WorkDir>,
    scratchpad: WorkDir,
    project_root: PathBuf,
    env: HashMap<String, String>,
    scripts: Option<Arc<tempfile::TempDir>>,
    clean_cmds: Vec<String>,
}

impl Gremlin {
    pub(in crate::executor) async fn terminal_cursor_done(&self) -> Result<bool, StateError> {
        let checkpoint = super::strict_checkpoint(self.state.as_ref()).await?;
        Ok(super::progress::cursor_done(&checkpoint, &[]))
    }
}

impl ChildResult {
    pub(in crate::executor) async fn assessment(&self) -> Result<Result<(), String>, StateError> {
        let store = self.teardown.store.as_ref();
        let checkpoint = super::strict_checkpoint(store).await?;
        let code = super::checkpoint_exit_code(&checkpoint).unwrap_or(1);
        if code == 0 {
            return Ok(Ok(()));
        }
        let bail = super::stage_errors::current(store).await?;
        Ok(Err(child_failure_reason(&checkpoint, bail.as_ref(), code)))
    }

    pub(in crate::executor) async fn join(
        &self,
        parent: &Gremlin,
        group_name: &str,
        child_name: &str,
        commands: &[String],
    ) -> Result<(), RunError> {
        if !self
            .teardown
            .workdir
            .as_ref()
            .is_some_and(|workdir| !workdir.path().as_os_str().is_empty())
        {
            return Ok(());
        }
        let child_workdir = self.teardown.workdir.as_ref().expect("join workspace");
        let parent_workdir = parent
            .workdir()
            .map(|path| path.to_string_lossy().into_owned())
            .unwrap_or_default();
        let cwd = if parent_workdir.is_empty() {
            parent.project_root.clone()
        } else {
            PathBuf::from(&parent_workdir)
        };
        let mut env = parent.env.clone();
        env.insert("GREMLIN_WORKDIR".to_string(), parent_workdir);
        env.insert(
            "GREMLIN_FORK_WORKDIR".to_string(),
            child_workdir.path().to_string_lossy().into_owned(),
        );
        let log_name = format!("join-{child_name}");
        let log_writer = parent.join_log_writer(child_name).await?;
        let result = run_logged_commands(
            &log_name,
            commands,
            &cwd,
            &env,
            &HashMap::new(),
            None,
            Some(log_writer),
            None,
        )
        .await;
        match result {
            Ok(result) if result.rc == 0 => {}
            Ok(result) => {
                let detail = if result.stderr.is_empty() {
                    &result.output
                } else {
                    &result.stderr
                };
                log::warn!(
                    "parallel group {group_name}: join command(s) for child {child_name} exited {}: {}",
                    result.rc,
                    crate::core::text::truncate_tail(detail, 500),
                );
            }
            Err(error @ ProcError::CommandLog { .. }) => {
                return Err(RunError::Message(format!(
                    "parallel group {group_name}: join command(s) for child {child_name} failed: {error}"
                )));
            }
            Err(error) => log::warn!(
                "parallel group {group_name}: join command(s) for child {child_name} failed: {error}"
            ),
        }
        Ok(())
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
    pub(in crate::executor) async fn exec_log_writer(
        &self,
        stage: &str,
    ) -> Result<Box<dyn StreamWriter>, StateError> {
        CommandLog::Exec(stage).open(self.state.as_ref()).await
    }

    pub(in crate::executor) async fn bootstrap_log_writer(
        &self,
    ) -> Result<Box<dyn StreamWriter>, StateError> {
        CommandLog::Bootstrap.open(self.state.as_ref()).await
    }

    async fn join_log_writer(&self, child_name: &str) -> Result<Box<dyn StreamWriter>, StateError> {
        CommandLog::Join(child_name).open(self.state.as_ref()).await
    }

    pub(in crate::executor) fn into_child_result(self) -> ChildResult {
        ChildResult {
            teardown: self.into_teardown(),
        }
    }

    fn into_teardown(self) -> WorkspaceTeardown {
        let clean_cmds = if self.clean_cmds.is_empty() {
            self.clean_cmds().to_vec()
        } else {
            self.clean_cmds
        };
        WorkspaceTeardown {
            id: self.id,
            store: self.state.clone(),
            location: self.location,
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
        if super::progress::cursor_done(
            &super::strict_checkpoint(self.state.as_ref()).await?,
            branch_path,
        ) {
            return Ok(());
        }
        let source = crate::executor::gremlin::ArtifactReader::new(child.teardown.store.as_ref());
        let keys = source
            .keys()
            .await
            .map_err(|error| RunError::Message(error.to_string()))?;
        let mut outputs = Vec::new();
        for key in keys {
            let bytes = source
                .read_bound_bytes(&key)
                .await
                .map_err(|error| RunError::Message(error.to_string()))?;
            let bare = key.strip_prefix("artifact://").unwrap_or(&key);
            outputs.push((format!("artifact://{name}/{bare}"), key, bytes));
        }
        super::progress::publish_outputs(
            self.state.as_ref(),
            super::progress::PublicationBatch::Branch(outputs),
            branch_path,
            None,
        )
        .await?;
        Ok(())
    }

    /// Remove an inactive persisted run. The caller holds its ID lock.
    /// Loading cleanup commands does not initialize the execution runtime.
    pub(in crate::executor) async fn remove(id: &str, purge: bool) -> Result<(), String> {
        let mut gremlin = if purge {
            Self::open_confirmed(id).await
        } else {
            Self::open(id).await
        }
        .map_err(|error| format!("gremlin {id}: {error}"))?;
        if !purge {
            if let Err(e) = gremlin.attach_clean_cmds().await {
                log::warn!("gremlin {id}: could not load definition for clean commands: {e}");
            }
        }
        gremlin.clean(purge).await;
        Ok(())
    }

    /// Populate an existing empty child workspace supplied by the caller;
    /// parallel execution obtains it during child construction by Gremlin.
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
        let log_writer = CommandLog::Fork(child_key)
            .open(self.state.as_ref())
            .await?;
        let result = run_logged_commands(
            &log_name,
            &substituted_cmds,
            &fork_cwd,
            &env,
            &substitution_env,
            None,
            Some(log_writer),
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

    /// Remove this gremlin's workspace and scratchpad. When `remove_state_dir`
    /// is set, best-effort purge every retained namespace whose fresh checkpoint
    /// unambiguously confirms this ID; ambiguous or unsafe entries survive with warnings.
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
    /// Two ordering rules carry the meaning. The checkpoint records `closed: true`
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
        // Record intentional cleanup before attempting any removal.
        if let Err(error) = super::checkpoint_edit::edit_checkpoint(self.store.as_ref(), |tree| {
            tree.insert("closed".into(), true.into());
            Ok::<_, gremlins_state::contracts::StateError>(
                super::checkpoint_edit::Change::Write(()),
            )
        })
        .await
        {
            log::warn!("clean: could not record closed checkpoint: {error}");
        }

        if !self.clean_cmds.is_empty() {
            self.run_clean_cmds(&self.clean_cmds).await;
        }

        if let Some(workdir) = &self.workdir {
            workdir.remove_workspace();
        }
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
            if let Some((namespace, _)) = &self.location {
                super::discovery::purge(namespace, &self.id).await;
            }
        }
    }

    /// Run clean commands with `{key}` interpolation against artifact contents.
    /// Best-effort: failures are logged and teardown continues.
    async fn run_clean_cmds(&self, cmds: &[String]) {
        let subst_vars = self.resolve_clean_artifacts(cmds).await;
        let (substituted, substitution_env) = Self::substitute_clean_commands(cmds, &subst_vars);
        let materialized = match &self.scripts {
            Some(scripts) => Ok(scripts.clone()),
            None => {
                super::scripts::materialize_scripts_with(self.store.as_ref(), |parent| async move {
                    let (namespace, _) = self.location.as_ref().ok_or_else(|| {
                        RunError::Message("private cleanup has no persisted ancestry".into())
                    })?;
                    super::discovery::required_in(namespace, &parent)
                        .await
                        .map(|(store, _)| store)
                })
                .await
            }
        };
        let scripts = match materialized {
            Ok(scripts) => scripts,
            Err(error) => {
                log::warn!("clean: could not write scripts (continuing teardown): {error}");
                return;
            }
        };
        let mut env = self.clean_command_env(scripts.path());
        env.extend(substitution_env.clone());
        self.execute_clean_commands(&substituted, &env, &substitution_env)
            .await;
    }

    async fn resolve_clean_artifacts(&self, cmds: &[String]) -> HashMap<String, String> {
        let keys: std::collections::BTreeSet<_> =
            cmds.iter().flat_map(|cmd| placeholder_keys(cmd)).collect();
        let reader = super::ArtifactReader::new(self.store.as_ref());
        let published = match reader.snapshot().await {
            Ok(keys) => keys,
            Err(error) => {
                for key in keys {
                    log::warn!("clean: could not list artifacts for placeholder {key}: {error}");
                }
                return HashMap::new();
            }
        };
        let names: HashMap<_, _> = published
            .keys()
            .iter()
            .filter_map(|uri| {
                uri.strip_prefix("artifact://")
                    .map(|name| (name.to_owned(), uri))
            })
            .collect();
        let mut subst_vars = HashMap::new();
        for key in keys {
            let Some(name) = resolve_key(key, names.keys()) else {
                continue;
            };
            match published.content(names[name]).await {
                Ok(content) => {
                    subst_vars.insert(key.to_owned(), content.trim_end_matches('\n').to_owned());
                }
                Err(error) => {
                    log::warn!("clean: could not read artifact for placeholder {key}: {error}");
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
        let log_writer = match CommandLog::Clean.open(self.store.as_ref()).await {
            Ok(writer) => Some(writer),
            Err(error) => {
                log::warn!("clean: could not open command log (continuing teardown): {error}");
                None
            }
        };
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
}

impl WorkDir {
    /// Remove the workspace, best-effort.
    pub(super) fn remove_workspace(&self) {
        let path = self.path();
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

#[cfg(test)]
mod shell_tests {
    use crate::builders::exec::ExecBuilder;
    use crate::events::{emit_corr_event, CorrId};
    use crate::executor::exec_runner::{run_shell, ExecError, ExecPrepared};
    use crate::executor::gremlin::{Attempt, GremlinView};
    use crate::executor::test_harness::GremlinBuilder;
    use crate::executor::RunError;
    use gremlins_state::StoredObject;
    use std::collections::HashMap;

    #[tokio::test]
    async fn exec_log_open_failure_fails_run_before_commands_start() {
        let stage = ExecBuilder::new("logged")
            .cmd("touch \"$GREMLINS_PROJECT_ROOT/command-started\"")
            .build()
            .unwrap();
        let (sandbox, gremlin) = GremlinBuilder::new([stage]).random_id().build().await;
        let id = gremlin.id().to_string();
        let name = super::labeled_log("exec", "logged");
        let _obstruction = crate::executor::gremlin::obstruct(&id, StoredObject::Blob(&name)).await;

        let error = gremlin.run(None).await.into_outcome().unwrap_err();

        assert!(matches!(error, RunError::State(_)));
        let view = GremlinView::from(&id).await.unwrap();
        assert!(view.is_finished().await.unwrap());
        assert_eq!(view.exit_code().await.unwrap(), Some(1));
        assert!(!sandbox.path().join("command-started").exists());
    }

    #[tokio::test]
    async fn clean_commands_resolve_artifact_aliases_and_preserve_shell_references() {
        let (_sandbox, mut worker) = GremlinBuilder::new([])
            .random_id()
            .inputs(HashMap::from([
                ("plan".into(), "published plan\n".into()),
                ("home".into(), "not the shell home".into()),
            ]))
            .build()
            .await;
        worker
            .bind_argument("plan", "artifact://child_plan")
            .await
            .unwrap();
        worker
            .bind_argument("home", "artifact://HOME")
            .await
            .unwrap();
        let output = worker.project_root.join("clean-output");
        worker.clean_cmds = vec![
            "printf '%s\\n' \"{child-plan}\" '${HOME}' > \"$GREMLINS_PROJECT_ROOT/clean-output\""
                .into(),
        ];

        worker.clean(false).await;

        assert_eq!(
            std::fs::read_to_string(output).unwrap(),
            "published plan\n${HOME}\n"
        );
    }

    // --- run_shell header/footer framing ---

    fn make_prepared(name: &str, cmds: Vec<&str>) -> ExecPrepared {
        ExecPrepared {
            name: name.to_string(),
            outputs: Vec::new(),
            cmds: cmds.into_iter().map(|s| s.to_string()).collect(),
            cwd: std::env::current_dir().unwrap(),
            timeout: Some(5.0),
            env: HashMap::new(),
            base_env: HashMap::new(),
            substitution_env: HashMap::new(),
            gremlin_id: None,
            output_corr_id: CorrId::new(),
        }
    }

    #[tokio::test]
    async fn run_shell_drains_output_before_success_return() {
        assert_output_drained(0).await;
    }

    #[tokio::test]
    async fn run_shell_drains_output_before_nonzero_return() {
        assert_output_drained(42).await;
    }

    async fn assert_output_drained(rc: i32) {
        use crate::events::{subscribe_run, EventKind};

        let (_sandbox, worker) = GremlinBuilder::new([]).random_id().build().await;
        let pin = Attempt::select(worker.id().as_str()).await;
        let id = worker.id().to_string();
        let (_subscription, mut rx) = subscribe_run(&id);
        let command = format!(
            "for ((i=0; i<4096; i++)); do printf 'out-%s\\n' \"$i\"; done; \
             printf 'stderr-tail' >&2; exit {rc}"
        );
        let mut prepared = make_prepared("drain", vec![&command]);
        prepared.gremlin_id = Some(id.clone());
        let route = CorrId::new()
            .with_run(&id)
            .with_stage("drain")
            .with_stage_run_id("drain-execution");
        prepared.output_corr_id = route.clone();
        let writer = worker.exec_log_writer(&prepared.name).await.unwrap();
        let result = run_shell(&prepared, Some(writer)).await;
        if rc == 0 {
            assert_eq!(result.unwrap().rc, 0);
        } else {
            assert!(matches!(result, Err(ExecError::NonZeroExit { rc: 42, .. })));
        }

        // Model the caller's immediate stage-close/terminal emissions without
        // yielding to the bridge: all real process output must already be queued.
        let run_corr_id = CorrId::new().with_run(&id);
        emit_corr_event(
            &run_corr_id,
            EventKind::StageBoundary {
                stage_run_id: "drain-execution".into(),
                stage: prepared.name.clone(),
                stage_type: "exec".into(),
                active: false,
            },
        );
        emit_corr_event(&run_corr_id, EventKind::RunCompleted { exit_code: rc });

        let raw = pin.exec_log_text("drain").await;
        assert!(raw.contains("out-4095"));
        assert!(raw.contains("stderr-tail"));
        let mut stdout_lines = Vec::new();
        let mut stderr_tail = false;
        let mut closed = false;
        let mut terminal = false;
        while let Ok(event) = rx.try_recv() {
            if matches!(event.kind(), EventKind::ExecOutput { .. }) {
                assert_eq!(event.corr_id(), &route);
            }
            match event.into_kind() {
                EventKind::ExecOutput {
                    text, is_stderr, ..
                } => {
                    assert!(!closed && !terminal, "output arrived after stage close");
                    if is_stderr {
                        stderr_tail |= text == "stderr-tail";
                    } else if text.starts_with("out-") {
                        stdout_lines.push(text);
                    }
                }
                EventKind::StageBoundary { active: false, .. } => {
                    assert_eq!(stdout_lines.len(), 4096, "stdout not drained at close");
                    assert!(stderr_tail, "unterminated stderr not drained at close");
                    closed = true;
                }
                EventKind::RunCompleted { .. } => {
                    assert!(closed);
                    terminal = true;
                }
                _ => {}
            }
        }
        assert!(terminal);
        for (i, line) in stdout_lines.iter().enumerate() {
            assert_eq!(line, &format!("out-{i}"));
        }
    }

    #[tokio::test]
    async fn test_run_shell_resolves_env_vars_in_command_line() {
        let (_sandbox, worker) = GremlinBuilder::new([]).random_id().build().await;
        let pin = Attempt::select(worker.id().as_str()).await;

        let mut substitution_env = HashMap::new();
        substitution_env.insert("GREMLINS_INPUT".to_string(), "/tmp/input.md".to_string());
        let prepared = ExecPrepared {
            name: "resolved".to_string(),
            cmds: vec!["echo \"${GREMLINS_INPUT}\"".to_string()],
            substitution_env,
            ..make_prepared("resolved", vec!["echo ok"])
        };
        let writer = worker.exec_log_writer(&prepared.name).await.unwrap();
        let result = run_shell(&prepared, Some(writer)).await.unwrap();
        assert!(result.output.contains("/tmp/input.md"));

        let log = pin.exec_log_text("resolved").await;
        assert!(
            log.contains("resolved: echo \"/tmp/input.md\""),
            "log should contain resolved command, got: {log}"
        );
    }

    #[tokio::test]
    async fn test_run_shell_repeated_invocations_append() {
        let (_sandbox, worker) = GremlinBuilder::new([]).random_id().build().await;
        let pin = Attempt::select(worker.id().as_str()).await;

        let prepared1 = make_prepared("repeat", vec!["echo RUN_ONE"]);
        let prepared2 = make_prepared("repeat", vec!["echo RUN_TWO"]);
        let writer = worker.exec_log_writer(&prepared1.name).await.unwrap();
        run_shell(&prepared1, Some(writer)).await.unwrap();
        let writer = worker.exec_log_writer(&prepared2.name).await.unwrap();
        run_shell(&prepared2, Some(writer)).await.unwrap();

        let log = pin.exec_log_text("repeat").await;
        // Both runs appear.
        let first_header = log.find("=== exec-repeat ===");
        let second_header = log.rfind("=== exec-repeat ===");
        assert!(first_header.is_some());
        assert!(second_header.is_some());
        assert!(first_header.unwrap() < second_header.unwrap());

        let first_exit = log.find("--- exit: 0");
        let second_exit = log.rfind("--- exit: 0");
        assert!(first_exit.is_some());
        assert!(second_exit.is_some());
        assert!(first_exit.unwrap() < second_exit.unwrap());

        assert!(log.contains("RUN_ONE"));
        assert!(log.contains("RUN_TWO"));
    }

    #[tokio::test]
    async fn test_run_shell_sanitizes_dangerous_stage_name() {
        let (_sandbox, worker) = GremlinBuilder::new([]).random_id().build().await;
        let pin = Attempt::select(worker.id().as_str()).await;

        let prepared = make_prepared("../../../etc/passwd", vec!["echo ok"]);
        let writer = worker.exec_log_writer(&prepared.name).await.unwrap();
        let result = run_shell(&prepared, Some(writer)).await.unwrap();
        assert!(result.output.contains("ok"));

        assert!(
            pin.has_exec_log("exec-%2E%2E%2F%2E%2E%2F%2E%2E%2Fetc%2Fpasswd.log")
                .await
        );
    }
}
