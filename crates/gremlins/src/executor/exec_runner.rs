//! Exec leaf preparation, shell execution and checkout output verification.
//!
//! Gremlin owns backing access and checkout selection in `gremlin::primitives`.
//! `run_exec` supplies invocation context and orchestrates worker publication;
//! these helpers use narrow artifact readers, local checkout paths and log writers.

use std::collections::HashMap;
use std::fmt;
use std::path::PathBuf;

use crate::artifacts::resolve::{resolve_interpolation_map, ResolveError};
use crate::core::proc::{run_logged_commands, LineEvent, ProcError, ShellResult};
use crate::definition::Exec;
use crate::events::{emit_corr_event, CorrId};
use crate::executor::checkout::Checkout;
use crate::executor::outputs::{resolve_outputs, PreparedOutput};
use crate::executor::state::contracts::{ArtifactRead, StateError, StreamWriter};
use crate::executor::vars;
use crate::executor::RunError;
use tokio::sync::mpsc;

#[derive(Debug)]
pub enum ExecError {
    Resolve {
        name: String,
        source: ResolveError,
    },
    Generic {
        name: String,
        detail: String,
    },
    NonZeroExit {
        name: String,
        rc: i32,
        output: Option<String>,
    },
    MissingArtifact {
        name: String,
        uri: String,
    },
    Proc(ProcError),
}

pub(crate) fn exec_prepare_err(error: ExecError, name: &str) -> RunError {
    match error {
        ExecError::Resolve {
            source: ResolveError::MissingArtifact(key),
            ..
        } => RunError::Bail {
            class: super::BailClass::Other,
            reason: format!("artifact not bound: {key:?}"),
        },
        other => RunError::stage_failed(name, other),
    }
}

pub(crate) fn exec_shell_err(error: ExecError, name: &str) -> RunError {
    match error {
        ExecError::Proc(ProcError::CommandLog { .. }) => {
            RunError::State(StateError::Other(format!("stage {name}: {error}")))
        }
        other => RunError::stage_failed(name, other),
    }
}

pub(crate) fn exec_commit_err(error: ExecError, name: &str) -> RunError {
    match error {
        ExecError::MissingArtifact { .. } => RunError::Bail {
            class: super::BailClass::Other,
            reason: error.to_string(),
        },
        other => RunError::stage_failed(name, other),
    }
}

impl From<ResolveError> for ExecError {
    fn from(source: ResolveError) -> Self {
        ExecError::Resolve {
            name: String::new(),
            source,
        }
    }
}

impl From<ProcError> for ExecError {
    fn from(err: ProcError) -> Self {
        ExecError::Proc(err)
    }
}

impl fmt::Display for ExecError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            ExecError::Resolve { name, source } => write!(f, "exec {name}: {source}"),
            ExecError::Generic { name, detail } => write!(f, "exec {name}: {detail}"),
            ExecError::NonZeroExit { name, rc, output } => {
                if let Some(out) = output.as_ref().filter(|s| !s.trim().is_empty()) {
                    let tail = crate::core::text::truncate_tail(out, 500);
                    write!(f, "exec {name}: exited {rc}: {tail}")
                } else {
                    write!(f, "exec {name}: exited {rc}")
                }
            }
            ExecError::MissingArtifact { name, uri } => {
                write!(f, "exec {name}: artifact {uri} was not produced")
            }
            ExecError::Proc(source) => write!(f, "{source}"),
        }
    }
}

impl std::error::Error for ExecError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            ExecError::Resolve { source, .. } => Some(source),
            ExecError::Proc(source) => Some(source),
            _ => None,
        }
    }
}

// --- Phased execution model ---

#[derive(Clone)]
pub struct ExecPrepared {
    pub name: String,
    pub(super) outputs: Vec<PreparedOutput>,
    pub cmds: Vec<String>,
    pub cwd: PathBuf,
    pub timeout: Option<f64>,
    /// The environment the commands run under.
    ///
    /// The native executor supplies a fully-resolved env (the gremlin's
    /// system variables plus anything its bootstrap script sourced). An
    /// empty env means the commands inherit the process environment.
    pub env: HashMap<String, String>,
    /// Base process environment for fallback when `env` is empty.
    /// Populated from the gremlin's runtime_config.
    pub base_env: HashMap<String, String>,
    /// Substitution env vars (`GREMLINS_<KEY> → value`) populated by
    /// `prepare_exec` for the exec command templates. Merged into the
    /// child shell's environment in `run_shell`.
    pub substitution_env: HashMap<String, String>,
    /// Gremlin ID for routing ExecOutput events to the per-gremlin bus subscriber
    /// and LogLine events to the per-gremlin log writer.
    pub gremlin_id: Option<String>,
    /// Required invocation envelope for output and operational events.
    /// Callers must replace `prepare_exec`'s placeholder with the active
    /// invocation's correlation ID before calling `run_shell`.
    pub output_corr_id: CorrId,
}

/// Phase 1: resolve interpolation, compute bind paths, substitute commands.
/// Content interpolation entries are resolved against `main_state`;
/// filepath entries and bind paths are resolved against `local_state`.
/// Returns a prepared struct requiring no further registry mutation.
/// Before calling `run_shell`, the caller must replace `output_corr_id`'s
/// placeholder with the active invocation's correlation ID.
pub(in crate::executor) async fn prepare_exec(
    exec: &Exec,
    main_state: &(impl ArtifactRead + ?Sized),
    local_state: &Checkout,
    loop_iter: &str,
    framework_subs: &HashMap<String, String>,
) -> Result<ExecPrepared, ExecError> {
    let name = &exec.name;
    let str_opts = vars::string_options(&exec.options);

    let interpolation_map = resolve_interpolation_map(
        main_state,
        &exec.interpolation_map,
        loop_iter,
        local_state.local_paths(),
    )
    .await
    .map_err(|e| ExecError::Resolve {
        name: name.clone(),
        source: e,
    })?;

    let (outputs, subst_vars) = resolve_outputs(
        &exec.outputs_map,
        main_state,
        local_state,
        loop_iter,
        &str_opts,
        &interpolation_map,
        framework_subs,
    )
    .await
    .map_err(|detail| ExecError::Generic {
        name: name.clone(),
        detail,
    })?;

    let raw_cmds: Vec<String> = exec
        .options
        .get("cmds")
        .and_then(|v| v.as_array())
        .map(|arr| {
            arr.iter()
                .filter_map(|v| v.as_str().map(|s| s.trim().to_string()))
                .filter(|s| !s.is_empty())
                .collect()
        })
        .unwrap_or_default();

    // Substitute {key} tokens with $GREMLINS_<KEY> env-var references.
    // All commands share one env map so the same key always maps to the
    // same env var name.
    let mut substitution_env: HashMap<String, String> = HashMap::new();
    let mut key_to_env: HashMap<String, String> = HashMap::new();
    let cmds: Vec<String> = raw_cmds
        .iter()
        .map(|c| {
            vars::substitute_vars_to_env(
                c,
                &str_opts,
                &subst_vars,
                framework_subs,
                &mut substitution_env,
                &mut key_to_env,
            )
        })
        .collect();

    let timeout: Option<f64> = exec.options.get("timeout").and_then(|v| v.as_f64());

    Ok(ExecPrepared {
        name: name.clone(),
        outputs,
        cmds,
        cwd: PathBuf::new(),
        timeout,
        env: HashMap::new(),
        base_env: HashMap::new(),
        substitution_env,
        gremlin_id: None,
        output_corr_id: CorrId::new(),
    })
}

/// Phase 2: run prepared shell commands with an optional owned log writer.
pub async fn run_shell(
    prepared: &ExecPrepared,
    log_writer: Option<Box<dyn StreamWriter>>,
) -> Result<ShellResult, ExecError> {
    let log_name = format!("exec-{}", prepared.name);
    if prepared.cmds.is_empty() {
        return run_logged_commands(
            &log_name,
            &prepared.cmds,
            &prepared.cwd,
            &prepared.env,
            &prepared.substitution_env,
            prepared.timeout,
            log_writer,
            None,
        )
        .await
        .map_err(ExecError::Proc);
    }

    // A prepared env is authoritative when present; otherwise fall back to
    // the base process env snapshotted from the gremlin's runtime_config.
    let mut env: HashMap<String, String> = if prepared.env.is_empty() {
        prepared.base_env.clone()
    } else {
        prepared.env.clone()
    };
    // Merge substitution env vars (GREMLINS_<KEY> → value) into the child
    // shell's environment so {key} tokens resolve verbatim.
    for (k, v) in &prepared.substitution_env {
        env.insert(k.clone(), v.clone());
    }

    log::info!(
        "exec {}: running {} command(s) via instrumented script (timeout={:?})",
        prepared.name,
        prepared.cmds.len(),
        prepared.timeout,
    );

    // Bridge raw line events from the process runner to the event bus: the
    // mpsc channel feeds a task that re-emits each line as an ExecOutput
    // event for the live watch pane.
    let gremlin_id = prepared.gremlin_id.clone();
    let output_corr_id = prepared.output_corr_id.clone();
    let (line_tx, output_task) = if gremlin_id.is_some() {
        let (tx, mut rx) = mpsc::unbounded_channel::<LineEvent>();
        let task = tokio::spawn(async move {
            while let Some(ev) = rx.recv().await {
                let ts = crate::core::clock::now_stamp_millis();
                let event = crate::events::EventKind::ExecOutput {
                    is_stderr: ev.is_stderr,
                    text: ev.text,
                    ts,
                };
                emit_corr_event(&output_corr_id, event);
            }
        });
        (Some(tx), Some(task))
    } else {
        (None, None)
    };

    let result = run_logged_commands(
        &log_name,
        &prepared.cmds,
        &prepared.cwd,
        &env,
        &prepared.substitution_env,
        prepared.timeout,
        log_writer,
        line_tx,
    )
    .await;

    // The runner has dropped its senders. Publish every queued line before
    // callers can emit a closing stage boundary or run terminal event.
    if let Some(task) = output_task {
        task.await.map_err(|e| ExecError::Generic {
            name: prepared.name.clone(),
            detail: format!("output task failed: {e}"),
        })?;
    }

    match result {
        Ok(r) => {
            if r.rc != 0 {
                return Err(ExecError::NonZeroExit {
                    name: prepared.name.clone(),
                    rc: r.rc,
                    output: Some(r.output.clone()),
                });
            }
            Ok(r)
        }
        Err(e) => Err(ExecError::Proc(e)),
    }
}

/// Phase 3: register produced artifacts in the private workspace.
/// All missing non-optional outputs fail the stage.
pub(in crate::executor) async fn commit_exec(
    prepared: &ExecPrepared,
    local_state: &mut Checkout,
) -> Result<Vec<String>, ExecError> {
    let mut produced_keys = Vec::new();
    for output in &prepared.outputs {
        let produced = tokio::fs::metadata(&output.path).await.is_ok();
        if produced {
            local_state
                .commit(&output.uri, &output.path)
                .await
                .map_err(|e| ExecError::Generic {
                    name: prepared.name.clone(),
                    detail: e.to_string(),
                })?;
            produced_keys.push(output.uri.clone());
        } else if !output.optional {
            return Err(ExecError::MissingArtifact {
                name: prepared.name.clone(),
                uri: output.uri.clone(),
            });
        }
    }
    Ok(produced_keys)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::executor::gremlin::ArtifactReader;
    use crate::executor::state::contracts::StateStore;
    use crate::executor::state::temporary_store;
    use crate::executor::state::Uri;
    use std::fs;
    use std::path::Path;

    async fn checkout_for_exec(
        exec: &Exec,
        store: &dyn StateStore,
        loop_iter: &str,
        framework_subs: &HashMap<String, String>,
    ) -> Checkout {
        let keys = crate::artifacts::resolve::collect_checkout_keys(
            &ArtifactReader::new(store),
            &exec.interpolation_map,
            &exec.outputs_map,
            &exec.options,
            loop_iter,
            framework_subs,
        )
        .await
        .unwrap();
        Checkout::new(&ArtifactReader::new(store), &keys)
            .await
            .unwrap()
    }

    #[tokio::test]
    async fn test_prepare_shared_loop_references_in_bind_uri() {
        let store: Box<dyn StateStore + Send + Sync> = Box::new(temporary_store());
        let mut exec = Exec {
            name: "loop-output".to_string(),
            options: HashMap::from([("cmds".to_string(), serde_json::json!(["cat {out}"]))]),
            interpolation_map: HashMap::new(),
            outputs_map: HashMap::new(),
        };
        for (reference, expected) in [
            ("{loop_iter@0-0}", "1~outer~3~inner~2"),
            ("{loop_iter@1-0}", "1~outer~3"),
        ] {
            exec.outputs_map =
                HashMap::from([("out".to_string(), format!("artifact://{reference}/out.txt"))]);
            let checkout =
                checkout_for_exec(&exec, store.as_ref(), "1~outer~3~inner~2", &HashMap::new())
                    .await;
            let prepared = prepare_exec(
                &exec,
                &ArtifactReader::new(store.as_ref()),
                &checkout,
                "1~outer~3~inner~2",
                &HashMap::new(),
            )
            .await
            .unwrap();
            assert_eq!(
                prepared.outputs[0].uri,
                format!("artifact://{expected}/out.txt")
            );
        }
    }

    #[tokio::test]
    async fn test_prepare_exec_optional_bind_allows_existing_producer() {
        let store: Box<dyn StateStore + Send + Sync> = Box::new(temporary_store());

        // A sibling already committed this URI.
        let uri = Uri::parse("artifact://out.txt").unwrap();
        crate::executor::gremlin::publish_bytes(store.as_ref(), &uri, b"existing")
            .await
            .unwrap();

        let fw = HashMap::new();

        // Optional bind: skipped, not an error.
        let optional_exec = Exec {
            name: "test".to_string(),
            options: HashMap::new(),
            interpolation_map: HashMap::new(),
            outputs_map: HashMap::from([("out?".to_string(), "artifact://out.txt".to_string())]),
        };
        let checkout = checkout_for_exec(&optional_exec, store.as_ref(), "", &fw).await;
        let prepared = prepare_exec(
            &optional_exec,
            &ArtifactReader::new(store.as_ref()),
            &checkout,
            "",
            &fw,
        )
        .await
        .unwrap();
        assert_eq!(prepared.outputs[0].key, "out");
        assert!(prepared.outputs[0].optional);

        // Non-optional bind: still a duplicate-producer error.
        let non_optional_exec = Exec {
            name: "test".to_string(),
            options: HashMap::new(),
            interpolation_map: HashMap::new(),
            outputs_map: HashMap::from([("out".to_string(), "artifact://out.txt".to_string())]),
        };
        let checkout = checkout_for_exec(&non_optional_exec, store.as_ref(), "", &fw).await;
        let err = prepare_exec(
            &non_optional_exec,
            &ArtifactReader::new(store.as_ref()),
            &checkout,
            "",
            &fw,
        )
        .await
        .err()
        .expect("expected duplicate-producer error");
        assert!(matches!(err, ExecError::Generic { .. }));
    }

    #[tokio::test]
    async fn test_prepare_exec_rejects_duplicate_resolved_output_keys() {
        let store: Box<dyn StateStore + Send + Sync> = Box::new(temporary_store());
        let exec = Exec {
            name: "duplicate-output".to_string(),
            options: HashMap::from([(
                "cmds".to_string(),
                serde_json::json!(["printf 'report' > {report}"]),
            )]),
            interpolation_map: HashMap::new(),
            outputs_map: HashMap::from([
                ("report".to_string(), "artifact://report.txt".to_string()),
                (
                    "{alias}?".to_string(),
                    "artifact://optional-report.txt".to_string(),
                ),
            ]),
        };
        let fw = HashMap::from([("alias".to_string(), "report".to_string())]);
        let checkout = checkout_for_exec(&exec, store.as_ref(), "", &fw).await;
        let err = prepare_exec(
            &exec,
            &ArtifactReader::new(store.as_ref()),
            &checkout,
            "",
            &fw,
        )
        .await
        .err()
        .expect("expected duplicate resolved output key error");
        match err {
            ExecError::Generic { name, detail } => {
                assert_eq!(name, "duplicate-output");
                assert_eq!(
                    detail,
                    "multiple outputs resolve to the same key \"report\""
                );
            }
            other => panic!("expected generic output resolution error, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn test_commit_exec_missing_non_optional_errors() {
        let store: Box<dyn StateStore + Send + Sync> = Box::new(temporary_store());

        let exec = Exec {
            name: "test".to_string(),
            options: HashMap::new(),
            interpolation_map: HashMap::new(),
            outputs_map: HashMap::from([("out".to_string(), "artifact://out.txt".to_string())]),
        };
        let fw = HashMap::new();
        let mut checkout = checkout_for_exec(&exec, store.as_ref(), "", &fw).await;
        let prepared = prepare_exec(
            &exec,
            &ArtifactReader::new(store.as_ref()),
            &checkout,
            "",
            &fw,
        )
        .await
        .unwrap();
        let err = commit_exec(&prepared, &mut checkout).await.unwrap_err();
        assert!(matches!(err, ExecError::MissingArtifact { .. }));
        assert!(!checkout.contains("artifact://out.txt").await.unwrap());
    }

    #[tokio::test]
    async fn test_commit_exec_allows_missing_optional() {
        let store: Box<dyn StateStore + Send + Sync> = Box::new(temporary_store());

        let exec = Exec {
            name: "test".to_string(),
            options: HashMap::new(),
            interpolation_map: HashMap::new(),
            outputs_map: HashMap::from([("out?".to_string(), "artifact://out.txt".to_string())]),
        };
        let fw = HashMap::new();
        let mut checkout = checkout_for_exec(&exec, store.as_ref(), "", &fw).await;
        let prepared = prepare_exec(
            &exec,
            &ArtifactReader::new(store.as_ref()),
            &checkout,
            "",
            &fw,
        )
        .await
        .unwrap();
        commit_exec(&prepared, &mut checkout).await.unwrap();
        assert!(!checkout.contains("artifact://out.txt").await.unwrap());
    }

    #[tokio::test]
    async fn test_commit_exec_registers_produced_file() {
        let store: Box<dyn StateStore + Send + Sync> = Box::new(temporary_store());

        let exec = Exec {
            name: "test".to_string(),
            options: HashMap::new(),
            interpolation_map: HashMap::new(),
            outputs_map: HashMap::from([("out".to_string(), "artifact://out.txt".to_string())]),
        };
        let fw = HashMap::new();
        let mut checkout = checkout_for_exec(&exec, store.as_ref(), "", &fw).await;
        let prepared = prepare_exec(
            &exec,
            &ArtifactReader::new(store.as_ref()),
            &checkout,
            "",
            &fw,
        )
        .await
        .unwrap();
        fs::write(&prepared.outputs[0].path, "data").unwrap();
        let produced = commit_exec(&prepared, &mut checkout).await.unwrap();
        assert_eq!(produced, ["artifact://out.txt"]);
        assert!(checkout.contains("artifact://out.txt").await.unwrap());
    }

    // --- run_shell integration: injection payloads are not executed ---

    #[tokio::test]
    async fn test_run_shell_injection_payload_not_executed() {
        let tmp = tempfile::TempDir::new().unwrap();

        // A payload with backticks and $() that would execute if the value
        // were interpolated literally into the shell command.
        let injection = "`echo pwned > /tmp/gremlins_injection_test_marker`; $(touch /tmp/gremlins_injection_test_marker2)";
        let mut substitution_env = HashMap::new();
        substitution_env.insert("GREMLINS_PR_TITLE".to_string(), injection.to_string());

        let prepared = ExecPrepared {
            name: "injection-test".to_string(),
            outputs: Vec::new(),
            cmds: vec!["printf '%s' \"${GREMLINS_PR_TITLE}\"".to_string()],
            cwd: tmp.path().to_path_buf(),
            timeout: Some(5.0),
            env: HashMap::new(),
            base_env: HashMap::new(),
            substitution_env,
            gremlin_id: None,
            output_corr_id: CorrId::new(),
        };

        let result = run_shell(&prepared, None).await.unwrap();
        // The output must contain the literal payload — not execute it.
        // (Per-command markers are now part of the combined output.)
        assert!(result.output.contains(injection));
        // Neither marker file must exist.
        assert!(!Path::new("/tmp/gremlins_injection_test_marker").exists());
        assert!(!Path::new("/tmp/gremlins_injection_test_marker2").exists());
    }

    #[test]
    fn non_zero_exit_display_includes_output() {
        let err = ExecError::NonZeroExit {
            name: "test".into(),
            rc: 1,
            output: Some("command failed: file not found".into()),
        };
        let msg = err.to_string();
        assert!(
            msg.contains("command failed: file not found"),
            "Display must include output: {msg}"
        );
    }

    #[test]
    fn non_zero_exit_display_truncates_long_output() {
        let long = "a".repeat(1000);
        let err = ExecError::NonZeroExit {
            name: "test".into(),
            rc: 1,
            output: Some(long),
        };
        let msg = err.to_string();
        assert!(
            msg.len() < 600,
            "Display must truncate: got {} bytes",
            msg.len()
        );
        // The tail of the output should still appear.
        assert!(msg.ends_with('a'), "Tail 'a's should survive: {msg}");
    }

    #[test]
    fn non_zero_exit_display_omits_empty_output() {
        let err = ExecError::NonZeroExit {
            name: "test".into(),
            rc: 1,
            output: None,
        };
        let msg = err.to_string();
        assert_eq!(msg, "exec test: exited 1");
    }
}
