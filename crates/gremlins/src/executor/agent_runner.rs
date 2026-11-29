use std::collections::HashMap;
use std::path::{Path, PathBuf};

use crate::stage_spec::done_check::DoneOutput;

use thiserror::Error;

use crate::artifacts::resolve::{resolve_interpolation_map, ResolveError};
use crate::artifacts::uri::Uri;
use crate::definition::Agent;
use crate::executor::state::StateStore;
use crate::executor::vars;
use crate::executor::RunError;

/// Hidden, programmatic-only option key that disables tool-path sandboxing for
/// a stage's agent loop. Not part of `FRAMEWORK_KEYS`, not documented in any
/// schema, and not surfaced in tool descriptions. It is read only here and set
/// only by the chat gremlin builder.
pub(crate) const SANDBOX_ALLOW_ALL_KEY: &str = "sandbox_allow_all";

// ---------------------------------------------------------------------------
// AgentPrepared — fully resolved pre-run state
// ---------------------------------------------------------------------------

/// A `done_check` shell command whose substituted values live in `env`.
#[derive(Debug, Clone)]
pub struct DoneCommand {
    pub source: String,
    pub env: HashMap<String, String>,
}

#[derive(Debug)]
pub struct AgentPrepared {
    pub name: String,
    pub prompt: String,
    pub model: Option<String>,
    pub(crate) output_paths: HashMap<String, String>,
    /// (key, uri_str, optional)
    pub(crate) output_uris: Vec<(String, String, bool)>,
    pub expected_artifact_paths: Vec<String>,
    pub cwd: String,
    pub artifact_dir: String,
    /// Whether the stage opted out of tool-path sandboxing via the hidden
    /// [`SANDBOX_ALLOW_ALL_KEY`] option.
    pub allow_all: bool,
    /// A stage-supplied system prompt override. When present, this replaces
    /// the harness default in [`AgentPrepared::system_prompt`].
    pub system_prompt: Option<String>,
    /// The author's `done_check` command with stage substitutions applied.
    pub done_check: Option<DoneCommand>,
}

impl AgentPrepared {
    /// Required (non-optional) outputs with their resolved local write paths.
    pub(crate) fn required_outputs(&self) -> Vec<DoneOutput> {
        self.output_uris
            .iter()
            .filter(|(_, _, optional)| !optional)
            .filter_map(|(key, uri, _)| {
                self.output_paths.get(key).map(|path| DoneOutput {
                    key: key.clone(),
                    uri: uri.clone(),
                    path: PathBuf::from(path),
                })
            })
            .collect()
    }
}

// AgentError
// ---------------------------------------------------------------------------

#[derive(Error, Debug)]
pub enum AgentError {
    #[error("agent {name}: artifact {key} was not produced")]
    MissingArtifact { name: String, key: String },
    #[error("agent {name}: {source}")]
    Resolve {
        name: String,
        #[source]
        source: ResolveError,
    },
    #[error("agent {name}: {detail}")]
    Generic { name: String, detail: String },
}

pub(crate) fn agent_prepare_err(error: AgentError, name: &str) -> RunError {
    match error {
        AgentError::Resolve {
            source: ResolveError::MissingArtifact(key),
            ..
        } => RunError::Bail {
            reason: format!("artifact not bound: {key:?}"),
        },
        other => RunError::stage_failed(name, other),
    }
}

pub(crate) fn agent_commit_err(error: AgentError, name: &str) -> RunError {
    match error {
        AgentError::MissingArtifact { .. } => RunError::Bail {
            reason: error.to_string(),
        },
        other => RunError::stage_failed(name, other),
    }
}

impl From<ResolveError> for AgentError {
    fn from(source: ResolveError) -> Self {
        AgentError::Resolve {
            name: String::new(),
            source,
        }
    }
}

// ---------------------------------------------------------------------------
// prepare_agent — phase 1: resolve everything without touching the client
// ---------------------------------------------------------------------------

pub async fn prepare_agent(
    agent: &Agent,
    main_state: &dyn StateStore,
    local_state: &dyn StateStore,
    loop_iter: &str,
    framework_subs: &HashMap<String, String>,
) -> Result<AgentPrepared, AgentError> {
    let name = &agent.name;
    let str_opts = vars::string_options(&agent.options);

    // Split interpolation: content() entries resolved against main_state,
    // bare-URI (filepath) entries resolved against local_state.
    let (content_map, filepath_map) =
        crate::artifacts::resolve::split_interpolation_map(&agent.interpolation_map);

    let content_interpolated = resolve_interpolation_map(main_state, &content_map, loop_iter)
        .await
        .map_err(|e| AgentError::Resolve {
            name: name.clone(),
            source: e,
        })?;

    let filepath_interpolated = resolve_interpolation_map(local_state, &filepath_map, loop_iter)
        .await
        .map_err(|e| AgentError::Resolve {
            name: name.clone(),
            source: e,
        })?;

    // Merge: filepath shadows content on key collision.
    let mut interpolation_map: HashMap<String, String> = content_interpolated;
    interpolation_map.extend(filepath_interpolated);
    let mut output_paths: HashMap<String, String> = HashMap::new();
    let mut output_uris: Vec<(String, String, bool)> = Vec::new();
    for (raw_key, raw_uri_str) in &agent.outputs_map {
        let k = vars::substitute_vars(raw_key, &str_opts, &interpolation_map, framework_subs);
        let optional = k.ends_with('?');
        let key = k.trim_end_matches('?').to_string();
        if output_paths.contains_key(&key) {
            return Err(AgentError::Generic {
                name: name.clone(),
                detail: format!("multiple outputs resolve to the same key {key:?}"),
            });
        }
        let mut uri_str =
            vars::substitute_vars(raw_uri_str, &str_opts, &interpolation_map, framework_subs);
        if !loop_iter.is_empty() {
            uri_str = uri_str.replace("{loop_iter}", loop_iter);
        }
        let uri = Uri::parse(&uri_str).map_err(|e| AgentError::Generic {
            name: name.clone(),
            detail: e.to_string(),
        })?;
        // Optional binds are skipped when a sibling already committed the URI.
        // Check against the main state (the authority for what exists).
        if !optional && main_state.is_registered(&uri_str).await {
            return Err(AgentError::Generic {
                name: name.clone(),
                detail: format!("artifact {uri_str:?} is already produced — duplicate producer"),
            });
        }
        let path = local_state
            .path_for_uri(&uri)
            .await
            .map_err(|e| AgentError::Generic {
                name: name.clone(),
                detail: e.to_string(),
            })?;
        output_paths.insert(key.clone(), path);
        output_uris.push((key, uri_str, optional));
    }

    // Merge: bind output paths shadow interpolation keys on collision
    let subst_vars: HashMap<String, String> = interpolation_map
        .iter()
        .chain(output_paths.iter())
        .map(|(k, v)| (k.clone(), v.clone()))
        .collect();

    let template = agent.prompts.join("\n\n").trim_end().to_string();
    let prompt = vars::substitute_vars(&template, &str_opts, &subst_vars, framework_subs);

    // Model substitution
    let model = agent
        .options
        .get("model")
        .and_then(|v| v.as_str())
        .map(|raw| vars::substitute_vars(raw, &str_opts, &subst_vars, framework_subs));

    // Only required outputs gate `Done`; optional ones may stay unwritten.
    let expected_artifact_paths: Vec<String> = output_uris
        .iter()
        .filter(|(_, _, optional)| !optional)
        .filter_map(|(key, _, _)| output_paths.get(key).cloned())
        .collect();

    // The gremlin's kind is "chat" (set programmatically by the chat builder,
    // never by user YAML), so containment cannot be disabled by arbitrary
    // user-defined stages.
    let allow_all = framework_subs.get("kind").map(|s| s.as_str()) == Some("chat")
        && agent
            .options
            .get(SANDBOX_ALLOW_ALL_KEY)
            .and_then(|v| v.as_bool())
            .unwrap_or(false);

    // A stage-supplied system prompt override (the chat gremlin passes the
    // bundled chat_system.md content here). Plain string, not a path, and
    // delivered unchanged — no variable substitution.
    let system_prompt = agent
        .options
        .get("system_prompt")
        .and_then(|v| v.as_str())
        .map(str::to_owned);

    let done_check = agent
        .options
        .get(crate::stage_spec::constants::DONE_CHECK_KEY)
        .and_then(|v| v.as_str())
        .filter(|c| !c.trim().is_empty())
        .map(|raw| {
            // Resolved values travel in the child environment, never in
            // shell source, exactly as for exec stages.
            let mut env = HashMap::new();
            let source = vars::substitute_vars_to_env(
                raw,
                &str_opts,
                &subst_vars,
                framework_subs,
                &mut env,
                &mut HashMap::new(),
                &mut HashMap::new(),
            );
            DoneCommand { source, env }
        });

    Ok(AgentPrepared {
        name: name.clone(),
        prompt,
        model,
        output_paths,
        output_uris,
        expected_artifact_paths,
        cwd: String::new(),
        artifact_dir: String::new(),
        allow_all,
        system_prompt,
        done_check,
    })
}

// ---------------------------------------------------------------------------
// commit_agent
// ---------------------------------------------------------------------------

/// Commit produced artifacts into the localized state store. Every non-optional
/// bind must have a file that exists; only extant files are committed.
/// Optional binds may be absent.
pub async fn commit_agent(
    prepared: &AgentPrepared,
    local_state: &dyn StateStore,
) -> Result<(), AgentError> {
    for (key, uri_str, optional) in &prepared.output_uris {
        let path = &prepared.output_paths[key];
        let produced = tokio::fs::metadata(path).await.is_ok();
        if produced {
            local_state
                .commit(uri_str, path)
                .await
                .map_err(|e| AgentError::Generic {
                    name: prepared.name.clone(),
                    detail: e.to_string(),
                })?;
        } else if !*optional {
            return Err(AgentError::MissingArtifact {
                name: prepared.name.clone(),
                key: key.clone(),
            });
        }
    }
    Ok(())
}

// ---------------------------------------------------------------------------
// Workspace preamble assembly
// ---------------------------------------------------------------------------

pub(crate) fn build_workspace_preamble(cwd: &str) -> String {
    format!("Your working directory is: {cwd}")
}

impl AgentPrepared {
    /// The harness system prompt — the full output of agent_system_prompt(),
    /// unless the stage supplied a `system_prompt` override.
    pub fn system_prompt(&self) -> String {
        if let Some(override_prompt) = &self.system_prompt {
            return override_prompt.clone();
        }
        let cwd = Path::new(&self.cwd);
        crate::clients::agent::system_prompts::agent_system_prompt(cwd)
    }

    /// Workspace preamble + stage prompt (no harness system content).
    pub fn user_prompt(&self) -> String {
        let preamble = build_workspace_preamble(&self.cwd);
        format!("{preamble}\n\n{}", self.prompt)
    }
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;
    use std::path::PathBuf;

    use crate::executor::state::FileSystemStateStore;

    // ---- prepare_agent tests ----

    fn make_state_store(artifact_dir: PathBuf) -> FileSystemStateStore {
        let state_file = artifact_dir.parent().unwrap().join("state.json");
        std::fs::write(&state_file, "{}").unwrap();
        FileSystemStateStore::from_path(state_file.parent().unwrap().to_path_buf())
    }

    async fn register_file(store: &FileSystemStateStore, name: &str, content: &str) -> String {
        let uri = Uri::parse(&format!("artifact://{name}")).unwrap();
        store.write_into_registry(&uri, content).await.unwrap()
    }

    fn ensure_artifact_dir(tmp: &tempfile::TempDir) -> PathBuf {
        let ad = tmp.path().join("artifacts");
        std::fs::create_dir_all(&ad).unwrap();
        ad
    }

    #[tokio::test]
    async fn test_prepare_basic_prompt_substitution() {
        let tmp = tempfile::TempDir::new().unwrap();
        let ad = ensure_artifact_dir(&tmp);
        let store = make_state_store(ad.clone());
        register_file(&store, "world", "world-value").await;
        let agent = Agent {
            name: "test".to_string(),
            prompts: vec!["Hello {var}".to_string()],
            options: HashMap::new(),
            interpolation_map: HashMap::from([(
                "var".to_string(),
                r#"content("artifact://world")"#.to_string(),
            )]),
            outputs_map: HashMap::new(),
            landscape: true,
            done_check: None,
        };
        let fw = HashMap::new();
        let prepared = prepare_agent(&agent, &store, &store, "", &fw)
            .await
            .unwrap();
        assert!(prepared.prompt.contains("world-value"));
    }

    #[tokio::test]
    async fn test_prepare_framework_subs_win() {
        let tmp = tempfile::TempDir::new().unwrap();
        let ad = ensure_artifact_dir(&tmp);
        let store = make_state_store(ad.clone());
        register_file(&store, "interp-src", "from-interp").await;
        let agent = Agent {
            name: "test".to_string(),
            prompts: vec!["Hello {name}".to_string()],
            options: HashMap::new(),
            interpolation_map: HashMap::from([(
                "name".to_string(),
                r#"content("artifact://interp-src")"#.to_string(),
            )]),
            outputs_map: HashMap::new(),
            landscape: true,
            done_check: None,
        };
        let fw = HashMap::from([("name".to_string(), "from-fw".to_string())]);
        let prepared = prepare_agent(&agent, &store, &store, "", &fw)
            .await
            .unwrap();
        assert!(prepared.prompt.contains("from-fw"));
        assert!(!prepared.prompt.contains("from-interp"));
    }

    #[tokio::test]
    async fn test_prepare_bind_shadows_interpolation() {
        let tmp = tempfile::TempDir::new().unwrap();
        let ad = ensure_artifact_dir(&tmp);
        let store = make_state_store(ad.clone());
        register_file(&store, "interp-val", "interp-val").await;
        let agent = Agent {
            name: "test".to_string(),
            prompts: vec!["{key}".to_string()],
            options: HashMap::new(),
            interpolation_map: HashMap::from([(
                "key".to_string(),
                r#"content("artifact://interp-val")"#.to_string(),
            )]),
            outputs_map: HashMap::from([("key".to_string(), "artifact://out.md".to_string())]),
            landscape: true,
            done_check: None,
        };
        let fw = HashMap::new();
        let prepared = prepare_agent(&agent, &store, &store, "", &fw)
            .await
            .unwrap();
        // output_paths should contain the registered path, not "interp-val"
        assert!(prepared.output_paths.contains_key("key"));
        let path = &prepared.output_paths["key"];
        assert!(path.contains("out.md"));
        // The prompt should use the bind path (shadow)
        assert!(prepared.prompt.contains("out.md"));
        assert!(!prepared.prompt.contains("interp-val"));
    }

    #[tokio::test]
    async fn test_prepare_missing_interpolation_key_errors() {
        let tmp = tempfile::TempDir::new().unwrap();
        let ad = ensure_artifact_dir(&tmp);
        let store = make_state_store(ad.clone());
        let agent = Agent {
            name: "test".to_string(),
            prompts: vec!["{missing}".to_string()],
            options: HashMap::new(),
            interpolation_map: HashMap::from([("missing".to_string(), "nonexistent".to_string())]),
            outputs_map: HashMap::new(),
            landscape: true,
            done_check: None,
        };
        let fw = HashMap::new();
        let err = prepare_agent(&agent, &store, &store, "", &fw)
            .await
            .unwrap_err();
        assert!(matches!(err, AgentError::Resolve { .. }));
    }

    #[tokio::test]
    async fn test_prepare_loop_iter_in_bind_uri() {
        let tmp = tempfile::TempDir::new().unwrap();
        let ad = ensure_artifact_dir(&tmp);
        let store = make_state_store(ad.clone());
        let agent = Agent {
            name: "test".to_string(),
            prompts: vec!["{out}".to_string()],
            options: HashMap::new(),
            interpolation_map: HashMap::new(),
            outputs_map: HashMap::from([(
                "out".to_string(),
                "artifact://{loop_iter}/out.txt".to_string(),
            )]),
            landscape: true,
            done_check: None,
        };
        let fw = HashMap::new();
        let prepared = prepare_agent(&agent, &store, &store, "my-agent~3", &fw)
            .await
            .unwrap();
        assert_eq!(prepared.output_uris[0].1, "artifact://my-agent~3/out.txt");
    }

    #[tokio::test]
    async fn test_prepare_loop_iter_in_interpolation_value() {
        let tmp = tempfile::TempDir::new().unwrap();
        let ad = ensure_artifact_dir(&tmp);
        let store = make_state_store(ad.clone());
        // Pre-register the artifact that content() will look up
        let plan_uri = Uri::parse("artifact://my-agent~2/plan.md").unwrap();
        store
            .write_into_registry(&plan_uri, "# Plan")
            .await
            .unwrap();
        // Register bind for the output so verify doesn't fail
        let agent = Agent {
            name: "test".to_string(),
            prompts: vec!["Plan: {plan}".to_string()],
            options: HashMap::new(),
            interpolation_map: HashMap::from([(
                "plan".to_string(),
                r#"content("artifact://{loop_iter}/plan.md")"#.to_string(),
            )]),
            outputs_map: HashMap::new(),
            landscape: true,
            done_check: None,
        };
        let fw = HashMap::new();
        let prepared = prepare_agent(&agent, &store, &store, "my-agent~2", &fw)
            .await
            .unwrap();
        assert!(prepared.prompt.contains("Plan: # Plan"));
    }

    #[tokio::test]
    async fn test_prepare_optional_bind_key() {
        let tmp = tempfile::TempDir::new().unwrap();
        let ad = ensure_artifact_dir(&tmp);
        let store = make_state_store(ad.clone());
        let agent = Agent {
            name: "test".to_string(),
            prompts: vec!["{result}".to_string()],
            options: HashMap::new(),
            interpolation_map: HashMap::new(),
            outputs_map: HashMap::from([("result?".to_string(), "artifact://out.md".to_string())]),
            landscape: true,
            done_check: None,
        };
        let fw = HashMap::new();
        let prepared = prepare_agent(&agent, &store, &store, "", &fw)
            .await
            .unwrap();
        assert_eq!(prepared.output_uris[0].0, "result");
        assert!(prepared.output_uris[0].2); // optional
    }

    #[tokio::test]
    async fn test_prepare_rejects_colliding_required_and_optional_output_keys() {
        let tmp = tempfile::TempDir::new().unwrap();
        let store = make_state_store(ensure_artifact_dir(&tmp));
        let mut agent = agent_with_bind("report", "artifact://required.md");
        agent
            .outputs_map
            .insert("{alias}?".into(), "artifact://optional.md".into());
        let fw = HashMap::from([("alias".into(), "report".into())]);

        let err = prepare_agent(&agent, &store, &store, "", &fw)
            .await
            .unwrap_err();
        assert_eq!(
            err.to_string(),
            "agent test: multiple outputs resolve to the same key \"report\""
        );
    }

    #[tokio::test]
    async fn test_prepare_model_substituted() {
        let tmp = tempfile::TempDir::new().unwrap();
        let ad = ensure_artifact_dir(&tmp);
        let store = make_state_store(ad.clone());
        register_file(&store, "openai", "openai").await;
        let agent = Agent {
            name: "test".to_string(),
            prompts: vec!["hi".to_string()],
            options: HashMap::from([(
                "model".to_string(),
                serde_json::Value::String("{provider}/{variant}".to_string()),
            )]),
            interpolation_map: HashMap::from([(
                "provider".to_string(),
                r#"content("artifact://openai")"#.to_string(),
            )]),
            outputs_map: HashMap::new(),
            landscape: true,
            done_check: None,
        };
        let fw = HashMap::new();
        let prepared = prepare_agent(&agent, &store, &store, "", &fw)
            .await
            .unwrap();
        assert_eq!(prepared.model, Some("openai/{variant}".to_string()));
    }

    #[tokio::test]
    async fn test_prepare_model_none_when_absent() {
        let tmp = tempfile::TempDir::new().unwrap();
        let ad = ensure_artifact_dir(&tmp);
        let store = make_state_store(ad.clone());
        let agent = Agent {
            name: "test".to_string(),
            prompts: vec!["hi".to_string()],
            options: HashMap::new(),
            interpolation_map: HashMap::new(),
            outputs_map: HashMap::new(),
            landscape: true,
            done_check: None,
        };
        let fw = HashMap::new();
        let prepared = prepare_agent(&agent, &store, &store, "", &fw)
            .await
            .unwrap();
        assert!(prepared.model.is_none());
    }

    #[tokio::test]
    async fn test_prepare_workspace_preamble_absent() {
        let tmp = tempfile::TempDir::new().unwrap();
        let ad = ensure_artifact_dir(&tmp);
        let store = make_state_store(ad.clone());
        let agent = Agent {
            name: "test".to_string(),
            prompts: vec!["hi".to_string()],
            options: HashMap::new(),
            interpolation_map: HashMap::new(),
            outputs_map: HashMap::new(),
            landscape: true,
            done_check: None,
        };
        let fw = HashMap::new();
        let mut prepared = prepare_agent(&agent, &store, &store, "", &fw)
            .await
            .unwrap();
        prepared.cwd = String::new();
        // No $GREMLIN_WORKDIR line even for empty cwd.
        let preamble = build_workspace_preamble(&prepared.cwd);
        assert_eq!(preamble, "Your working directory is: ");
        assert!(!preamble.contains("$GREMLIN_WORKDIR"));
        let full = format!("{preamble}\n\n{}", prepared.prompt);
        assert!(full.contains("Your working directory is: "));
    }

    #[tokio::test]
    async fn test_prepare_workspace_preamble_present() {
        let tmp = tempfile::TempDir::new().unwrap();
        let ad = ensure_artifact_dir(&tmp);
        let store = make_state_store(ad.clone());
        let agent = Agent {
            name: "test".to_string(),
            prompts: vec!["hi".to_string()],
            options: HashMap::new(),
            interpolation_map: HashMap::new(),
            outputs_map: HashMap::new(),
            landscape: true,
            done_check: None,
        };
        let fw = HashMap::new();
        let mut prepared = prepare_agent(&agent, &store, &store, "", &fw)
            .await
            .unwrap();
        prepared.cwd = "/work".to_string();
        let preamble = build_workspace_preamble(&prepared.cwd);
        assert!(preamble.contains("Your working directory is: /work"));
        assert!(!preamble.contains("$GREMLIN_WORKDIR"));
        let full = format!("{preamble}\n\n{}", prepared.prompt);
        assert!(full.contains("Your working directory is: /work"));
        assert!(!full.contains("Project worktree:"));
    }

    #[tokio::test]
    async fn test_prepare_name_substitution_in_bind_key() {
        let tmp = tempfile::TempDir::new().unwrap();
        let ad = ensure_artifact_dir(&tmp);
        let store = make_state_store(ad.clone());
        let agent = Agent {
            name: "test".to_string(),
            prompts: vec!["{my-agent}".to_string()],
            options: HashMap::new(),
            interpolation_map: HashMap::new(),
            outputs_map: HashMap::from([(
                "{name}".to_string(),
                "artifact://{name}.md".to_string(),
            )]),
            landscape: true,
            done_check: None,
        };
        let fw = HashMap::from([("name".to_string(), "my-agent".to_string())]);
        let prepared = prepare_agent(&agent, &store, &store, "", &fw)
            .await
            .unwrap();
        assert_eq!(prepared.output_uris[0].0, "my-agent");
        assert!(prepared.output_uris[0].1.contains("my-agent.md"));
    }

    #[tokio::test]
    async fn test_prepare_prompts_joined() {
        let tmp = tempfile::TempDir::new().unwrap();
        let ad = ensure_artifact_dir(&tmp);
        let store = make_state_store(ad.clone());
        let agent = Agent {
            name: "test".to_string(),
            prompts: vec![
                "Line 1".to_string(),
                "Line 2".to_string(),
                "Line 3".to_string(),
            ],
            options: HashMap::new(),
            interpolation_map: HashMap::new(),
            outputs_map: HashMap::new(),
            landscape: true,
            done_check: None,
        };
        let fw = HashMap::new();
        let prepared = prepare_agent(&agent, &store, &store, "", &fw)
            .await
            .unwrap();
        assert_eq!(prepared.prompt, "Line 1\n\nLine 2\n\nLine 3");
    }

    #[tokio::test]
    async fn test_prepare_hyphen_normalization_in_prompt() {
        let tmp = tempfile::TempDir::new().unwrap();
        let ad = ensure_artifact_dir(&tmp);
        let store = make_state_store(ad.clone());
        register_file(&store, "value", "value").await;
        let agent = Agent {
            name: "test".to_string(),
            prompts: vec!["{child-plan}".to_string()],
            options: HashMap::new(),
            interpolation_map: HashMap::from([(
                "child_plan".to_string(),
                "artifact://value".to_string(),
            )]),
            outputs_map: HashMap::new(),
            landscape: true,
            done_check: None,
        };
        let fw = HashMap::new();
        let prepared = prepare_agent(&agent, &store, &store, "", &fw)
            .await
            .unwrap();
        assert!(prepared.prompt.contains("value"));
    }

    #[tokio::test]
    async fn test_prepare_options_string_filtering() {
        let tmp = tempfile::TempDir::new().unwrap();
        let ad = ensure_artifact_dir(&tmp);
        let store = make_state_store(ad.clone());
        let mut opts: HashMap<String, serde_json::Value> = HashMap::new();
        opts.insert(
            "string_k".to_string(),
            serde_json::Value::String("v".to_string()),
        );
        opts.insert("num_k".to_string(), serde_json::Value::Number(42.into()));
        let agent = Agent {
            name: "test".to_string(),
            prompts: vec!["{string_k} {num_k}".to_string()],
            options: opts,
            interpolation_map: HashMap::new(),
            outputs_map: HashMap::new(),
            landscape: true,
            done_check: None,
        };
        let fw = HashMap::new();
        let prepared = prepare_agent(&agent, &store, &store, "", &fw)
            .await
            .unwrap();
        // {string_k} and {num_k} are both substituted
        assert!(prepared.prompt.contains("v 42"));
    }

    #[tokio::test]
    async fn test_prepare_multi_bind_verification_flag() {
        let tmp = tempfile::TempDir::new().unwrap();
        let ad = ensure_artifact_dir(&tmp);
        let store = make_state_store(ad.clone());
        let agent = Agent {
            name: "test".to_string(),
            prompts: vec!["{a} {b} {c}".to_string()],
            options: HashMap::new(),
            interpolation_map: HashMap::new(),
            outputs_map: HashMap::from([
                ("a".to_string(), "artifact://a.md".to_string()),
                ("b".to_string(), "artifact://b.md".to_string()),
                ("c".to_string(), "artifact://c.md".to_string()),
            ]),
            landscape: true,
            done_check: None,
        };
        let fw = HashMap::from([("cwd".to_string(), tmp.path().to_string_lossy().into_owned())]);
        let prepared = prepare_agent(&agent, &store, &store, "", &fw)
            .await
            .unwrap();
        // The three real binds.
        assert_eq!(prepared.output_uris.len(), 3);
        assert_eq!(prepared.expected_artifact_paths.len(), 3);
    }

    #[tokio::test]
    async fn test_prepare_no_interpolation_map_runs_prompt_unchanged() {
        let tmp = tempfile::TempDir::new().unwrap();
        let ad = ensure_artifact_dir(&tmp);
        let store = make_state_store(ad.clone());
        let agent = Agent {
            name: "test".to_string(),
            prompts: vec!["Static prompt".to_string()],
            options: HashMap::new(),
            interpolation_map: HashMap::new(),
            outputs_map: HashMap::new(),
            landscape: true,
            done_check: None,
        };
        let fw = HashMap::new();
        let prepared = prepare_agent(&agent, &store, &store, "", &fw)
            .await
            .unwrap();
        assert!(prepared.prompt.ends_with("Static prompt"));
    }

    #[test]
    fn test_build_workspace_preamble_pipeline() {
        let p = build_workspace_preamble("/work/dir");
        assert_eq!(p, "Your working directory is: /work/dir");
        assert!(!p.contains("$GREMLIN_WORKDIR"));
        assert!(!p.contains("Project worktree:"));

        let p2 = build_workspace_preamble("/tmp/run");
        assert_eq!(p2, "Your working directory is: /tmp/run");
        assert!(!p2.contains("$GREMLIN_WORKDIR"));
        assert!(!p2.contains("Project worktree:"));
    }

    fn agent_with_bind(key: &str, uri: &str) -> Agent {
        Agent {
            name: "test".to_string(),
            prompts: vec!["hi".to_string()],
            options: HashMap::new(),
            interpolation_map: HashMap::new(),
            outputs_map: HashMap::from([(key.to_string(), uri.to_string())]),
            landscape: true,
            done_check: None,
        }
    }

    #[tokio::test]
    async fn test_commit_agent_rejects_missing_non_optional() {
        let tmp = tempfile::TempDir::new().unwrap();
        let ad = ensure_artifact_dir(&tmp);
        let store = make_state_store(ad.clone());
        let agent = agent_with_bind("out", "artifact://out.md");
        let prepared = prepare_agent(&agent, &store, &store, "", &HashMap::new())
            .await
            .unwrap();
        let err = commit_agent(&prepared, &store).await.unwrap_err();
        assert!(matches!(err, AgentError::MissingArtifact { .. }));
        assert!(!store.is_registered("artifact://out.md").await);
    }

    #[tokio::test]
    async fn test_commit_agent_accepts_empty_file() {
        let tmp = tempfile::TempDir::new().unwrap();
        let ad = ensure_artifact_dir(&tmp);
        let store = make_state_store(ad.clone());
        let agent = agent_with_bind("out", "artifact://out.md");
        let prepared = prepare_agent(&agent, &store, &store, "", &HashMap::new())
            .await
            .unwrap();
        std::fs::write(&prepared.output_paths["out"], "").unwrap();
        commit_agent(&prepared, &store).await.unwrap();
        assert!(store.is_registered("artifact://out.md").await);
    }

    #[tokio::test]
    async fn test_commit_agent_allows_missing_optional() {
        let tmp = tempfile::TempDir::new().unwrap();
        let ad = ensure_artifact_dir(&tmp);
        let store = make_state_store(ad.clone());
        let agent = agent_with_bind("out?", "artifact://out.md");
        let prepared = prepare_agent(&agent, &store, &store, "", &HashMap::new())
            .await
            .unwrap();
        commit_agent(&prepared, &store).await.unwrap();
        assert!(!store.is_registered("artifact://out.md").await);
    }

    #[tokio::test]
    async fn test_commit_agent_multi_output_missing_non_optional_errors() {
        let tmp = tempfile::TempDir::new().unwrap();
        let ad = ensure_artifact_dir(&tmp);
        let store = make_state_store(ad.clone());
        let agent = Agent {
            name: "test".to_string(),
            prompts: vec!["hi".to_string()],
            options: HashMap::new(),
            interpolation_map: HashMap::new(),
            outputs_map: HashMap::from([
                ("a".to_string(), "artifact://a.md".to_string()),
                ("b".to_string(), "artifact://b.md".to_string()),
            ]),
            landscape: true,
            done_check: None,
        };
        let mut prepared = prepare_agent(&agent, &store, &store, "", &HashMap::new())
            .await
            .unwrap();
        // Pin iteration order so the missing bind is evaluated last.
        prepared.output_uris.sort_by(|x, y| x.0.cmp(&y.0));
        std::fs::write(&prepared.output_paths["a"], "content").unwrap();
        let err = commit_agent(&prepared, &store).await.unwrap_err();
        assert!(matches!(err, AgentError::MissingArtifact { key, .. } if key == "b"));
        // The file that was written is still committed.
        assert!(store.is_registered("artifact://a.md").await);
        assert!(!store.is_registered("artifact://b.md").await);
    }

    #[tokio::test]
    async fn test_commit_agent_multi_output_missing_optional_ok() {
        let tmp = tempfile::TempDir::new().unwrap();
        let ad = ensure_artifact_dir(&tmp);
        let store = make_state_store(ad.clone());
        let agent = Agent {
            name: "test".to_string(),
            prompts: vec!["hi".to_string()],
            options: HashMap::new(),
            interpolation_map: HashMap::new(),
            outputs_map: HashMap::from([
                ("a".to_string(), "artifact://a.md".to_string()),
                ("b?".to_string(), "artifact://b.md".to_string()),
            ]),
            landscape: true,
            done_check: None,
        };
        let prepared = prepare_agent(&agent, &store, &store, "", &HashMap::new())
            .await
            .unwrap();
        std::fs::write(&prepared.output_paths["a"], "content").unwrap();
        commit_agent(&prepared, &store).await.unwrap();
        assert!(store.is_registered("artifact://a.md").await);
        assert!(!store.is_registered("artifact://b.md").await);
    }

    #[tokio::test]
    async fn test_commit_agent_registers_produced_file() {
        let tmp = tempfile::TempDir::new().unwrap();
        let ad = ensure_artifact_dir(&tmp);
        let store = make_state_store(ad.clone());
        let agent = agent_with_bind("out", "artifact://out.md");
        let prepared = prepare_agent(&agent, &store, &store, "", &HashMap::new())
            .await
            .unwrap();
        std::fs::write(&prepared.output_paths["out"], "content").unwrap();
        commit_agent(&prepared, &store).await.unwrap();
        assert!(store.is_registered("artifact://out.md").await);
    }

    #[tokio::test]
    async fn test_system_prompt_override_wins() {
        let tmp = tempfile::TempDir::new().unwrap();
        let ad = ensure_artifact_dir(&tmp);
        let store = make_state_store(ad.clone());
        let agent = Agent {
            name: "test".to_string(),
            prompts: vec!["hi".to_string()],
            options: HashMap::from([(
                "system_prompt".to_string(),
                serde_json::Value::String("custom override prompt".to_string()),
            )]),
            interpolation_map: HashMap::new(),
            outputs_map: HashMap::new(),
            landscape: true,
            done_check: None,
        };
        let fw = HashMap::new();
        let prepared = prepare_agent(&agent, &store, &store, "", &fw)
            .await
            .unwrap();
        assert_eq!(prepared.system_prompt(), "custom override prompt");
    }

    #[tokio::test]
    async fn test_system_prompt_falls_back_to_harness_default() {
        let tmp = tempfile::TempDir::new().unwrap();
        let ad = ensure_artifact_dir(&tmp);
        let store = make_state_store(ad.clone());
        let agent = Agent {
            name: "test".to_string(),
            prompts: vec!["hi".to_string()],
            options: HashMap::new(),
            interpolation_map: HashMap::new(),
            outputs_map: HashMap::new(),
            landscape: true,
            done_check: None,
        };
        let fw = HashMap::new();
        let mut prepared = prepare_agent(&agent, &store, &store, "", &fw)
            .await
            .unwrap();
        prepared.cwd = "/work".to_string();
        let expected =
            crate::clients::agent::system_prompts::agent_system_prompt(Path::new("/work"));
        assert_eq!(prepared.system_prompt(), expected);
    }

    #[tokio::test]
    async fn prepared_done_check_passes_author_quoted_value_as_one_argument() {
        use crate::clients::cancel::CancelToken;
        use crate::executor::dsl_done::{dsl_done_check, DslDoneParams};
        use crate::stage_spec::done_check::{DoneContext, DoneVerdict};

        let tmp = tempfile::TempDir::new().unwrap();
        let store = make_state_store(ensure_artifact_dir(&tmp));
        let value = "a b; touch pwned $(id) 'q' \"d\"";
        let command =
            "set -- \"{value}\"; printf '%s\\n%s\\n%s' \"$#\" \"$1\" \"{sentinel}\" > out; \
                       printf '\\n%s' \"$STAGE_ONLY\" >> out; \
                       test -z \"${GREMLINS_ARTIFACT_CHECK_SCOPE+x}\"";
        let agent = Agent {
            name: "test".to_string(),
            prompts: vec![],
            options: HashMap::from([(
                crate::stage_spec::constants::DONE_CHECK_KEY.to_string(),
                serde_json::json!(command),
            )]),
            interpolation_map: HashMap::new(),
            outputs_map: HashMap::new(),
            landscape: true,
            done_check: None,
        };
        let fw = HashMap::from([
            ("value".to_string(), value.to_string()),
            ("sentinel".to_string(), "stage-env".to_string()),
        ]);
        let prepared = prepare_agent(&agent, &store, &store, "", &fw)
            .await
            .unwrap();
        let done = prepared.done_check.unwrap();
        assert!(!done.source.contains("touch pwned"), "{}", done.source);
        let stage_env = HashMap::from([
            ("PATH".to_string(), "/usr/bin:/bin".to_string()),
            ("STAGE_ONLY".to_string(), "from-gremlin-env".to_string()),
            (
                "GREMLINS_ARTIFACT_CHECK_SCOPE".to_string(),
                "secret".to_string(),
            ),
        ]);
        let env = crate::executor::run_agent::done_check_env(&stage_env, &done);
        let check = dsl_done_check(DslDoneParams {
            command: done.source,
            env,
        });
        let cwd = tmp.path().join("cwd");
        std::fs::create_dir_all(&cwd).unwrap();
        let verdict = check
            .call(DoneContext {
                summary: String::new(),
                cwd: cwd.clone(),
                outputs: vec![],
                cancel: CancelToken::new(),
            })
            .await;
        assert_eq!(verdict, DoneVerdict::Accept);
        let recorded = std::fs::read_to_string(cwd.join("out")).unwrap();
        assert_eq!(recorded, format!("1\n{value}\nstage-env\nfrom-gremlin-env"));
        assert!(!cwd.join("pwned").exists());
    }
}
