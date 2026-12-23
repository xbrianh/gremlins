//! Agent leaf preparation and checkout output verification.
//!
//! Uses narrow artifact readers and a local checkout, not worker policy.
//! Gremlin selects the client and prepares the checkout in `gremlin::primitives`;
//! `run_agent` orchestrates execution and calls worker conversation/publication ops.

use std::collections::HashMap;
use std::path::{Path, PathBuf};

use thiserror::Error;

use crate::artifacts::loop_refs::replace_loop_references;
use crate::artifacts::resolve::{resolve_interpolation_map, ResolveError};
use crate::artifacts::uri::Uri;
use crate::definition::Agent;
use crate::executor::checkout::Checkout;
use crate::executor::state::contracts::ArtifactRead;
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
struct PreparedOutput {
    key: String,
    uri: String,
    path: String,
    optional: bool,
}

#[derive(Debug)]
pub struct AgentPrepared {
    pub name: String,
    pub prompt: String,
    pub model: Option<String>,
    outputs: Vec<PreparedOutput>,
    pub expected_artifact_paths: Vec<String>,
    pub cwd: String,
    pub(super) scratchpad: String,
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
    /// Declared outputs paired with their resolved local write paths, in order.
    pub(super) fn outputs(&self) -> impl Iterator<Item = (String, String, PathBuf, bool)> + '_ {
        self.outputs.iter().map(|output| {
            (
                output.key.clone(),
                output.uri.clone(),
                PathBuf::from(&output.path),
                output.optional,
            )
        })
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

pub(in crate::executor) async fn prepare_agent(
    agent: &Agent,
    main_state: &(impl ArtifactRead + ?Sized),
    local_state: &Checkout,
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
    let mut outputs = Vec::new();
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
        let uri_str =
            vars::substitute_vars(raw_uri_str, &str_opts, &interpolation_map, framework_subs);
        let uri_str = replace_loop_references(&uri_str, loop_iter).ok_or_else(|| {
            AgentError::Generic {
                name: name.clone(),
                detail: format!("output {key:?}: loop reference in {uri_str:?} has no pass in scope {loop_iter:?}"),
            }
        })?;
        let uri = Uri::parse(&uri_str).map_err(|e| AgentError::Generic {
            name: name.clone(),
            detail: e.to_string(),
        })?;
        // Optional binds are skipped when a sibling already committed the URI.
        // Check against the main state (the authority for what exists).
        if !optional && ArtifactRead::data_uri(main_state, &uri_str).await.is_ok() {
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
        output_paths.insert(key.clone(), path.clone());
        outputs.push(PreparedOutput {
            key,
            uri: uri_str,
            path,
            optional,
        });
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
    let expected_artifact_paths: Vec<String> = outputs
        .iter()
        .filter(|output| !output.optional)
        .map(|output| output.path.clone())
        .collect();

    // The gremlin's kind is "chat" (set programmatically by the chat builder,
    // never by authored Markdown `.gremlin.md` definitions), so containment
    // cannot be disabled by arbitrary user-defined stages.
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
            );
            DoneCommand { source, env }
        });

    Ok(AgentPrepared {
        name: name.clone(),
        prompt,
        model,
        outputs,
        expected_artifact_paths,
        cwd: String::new(),
        scratchpad: String::new(),
        artifact_dir: String::new(),
        allow_all,
        system_prompt,
        done_check,
    })
}

// ---------------------------------------------------------------------------
// commit_agent
// ---------------------------------------------------------------------------

/// Register produced artifacts in the private workspace. Every non-optional
/// bind must have a file that exists; only extant files are committed.
/// Optional binds may be absent.
pub(in crate::executor) async fn commit_agent(
    prepared: &AgentPrepared,
    local_state: &mut Checkout,
) -> Result<Vec<String>, AgentError> {
    let mut produced_keys = Vec::new();
    for output in &prepared.outputs {
        let path = &output.path;
        let produced = tokio::fs::metadata(path).await.is_ok();
        if produced {
            local_state
                .commit(&output.uri, path)
                .await
                .map_err(|e| AgentError::Generic {
                    name: prepared.name.clone(),
                    detail: e.to_string(),
                })?;
            produced_keys.push(output.uri.clone());
        } else if !output.optional {
            return Err(AgentError::MissingArtifact {
                name: prepared.name.clone(),
                key: output.key.clone(),
            });
        }
    }
    Ok(produced_keys)
}

// ---------------------------------------------------------------------------
// Workspace preamble assembly
// ---------------------------------------------------------------------------

pub(crate) fn build_workspace_preamble(cwd: &str, scratchpad: &str) -> String {
    format!(
        "Your working directory is: {cwd}\nYour scratchpad for temporary files is: {scratchpad}"
    )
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
    pub(super) fn user_prompt(
        &self,
        guidance: Option<&super::project_guidance::ProjectGuidance>,
    ) -> String {
        let preamble = build_workspace_preamble(&self.cwd, &self.scratchpad);
        let Some(guidance) = guidance else {
            return format!("{preamble}\n\n{}", self.prompt);
        };
        let text = guidance
            .text
            .replace("</project_guidance>", "&lt;/project_guidance&gt;");
        format!(
            "{preamble}\n\nProject guidance from {}, written by the project. The task that follows takes precedence.\n<project_guidance>\n{text}\n</project_guidance>\n\n{}",
            guidance.file_name, self.prompt
        )
    }
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;
    use std::path::PathBuf;

    use crate::executor::gremlin::ArtifactReader;
    use crate::executor::state::contracts::StateStore;
    use crate::executor::state::FileSystemStateStore;

    async fn checkout_for_agent(
        agent: &Agent,
        store: &dyn StateStore,
        loop_iter: &str,
        framework_subs: &HashMap<String, String>,
    ) -> Checkout {
        let keys = crate::artifacts::resolve::collect_checkout_keys(
            &ArtifactReader::new(store),
            &agent.interpolation_map,
            &agent.outputs_map,
            &agent.options,
            loop_iter,
            framework_subs,
        )
        .await
        .unwrap();
        Checkout::new(&ArtifactReader::new(store), &keys)
            .await
            .unwrap()
    }

    // ---- prepare_agent tests ----

    fn make_state_store(artifact_dir: PathBuf) -> FileSystemStateStore {
        let state_file = artifact_dir.parent().unwrap().join("state.json");
        std::fs::write(&state_file, "{}").unwrap();
        FileSystemStateStore::from_path(state_file.parent().unwrap().to_path_buf())
    }

    async fn register_file(store: &FileSystemStateStore, name: &str, content: &str) -> String {
        let uri = Uri::parse(&format!("artifact://{name}")).unwrap();
        crate::executor::gremlin::publish_bytes(store, &uri, content.as_bytes())
            .await
            .unwrap()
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
            project_guidance: true,
            done_check: None,
            tool_hooks: None,
            retained_inputs: Vec::new(),
        };
        let fw = HashMap::new();
        let checkout = checkout_for_agent(&agent, &store, "", &fw).await;
        let prepared = prepare_agent(&agent, &ArtifactReader::new(&store), &checkout, "", &fw)
            .await
            .unwrap();
        assert!(prepared.prompt.contains("world-value"));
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
            project_guidance: true,
            done_check: None,
            tool_hooks: None,
            retained_inputs: Vec::new(),
        };
        let fw = HashMap::new();
        let checkout = checkout_for_agent(&agent, &store, "", &fw).await;
        let prepared = prepare_agent(&agent, &ArtifactReader::new(&store), &checkout, "", &fw)
            .await
            .unwrap();
        // The bound path shadows the interpolation value.
        let path = &prepared.outputs[0].path;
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
            project_guidance: true,
            done_check: None,
            tool_hooks: None,
            retained_inputs: Vec::new(),
        };
        let fw = HashMap::new();
        let checkout = checkout_for_agent(&agent, &store, "", &fw).await;
        let err = prepare_agent(&agent, &ArtifactReader::new(&store), &checkout, "", &fw)
            .await
            .unwrap_err();
        assert!(matches!(err, AgentError::Resolve { .. }));
    }

    #[tokio::test]
    async fn test_prepare_shared_loop_references_in_bind_uri() {
        let tmp = tempfile::TempDir::new().unwrap();
        let store = make_state_store(ensure_artifact_dir(&tmp));
        let mut agent = Agent {
            name: "loop-output".to_string(),
            prompts: vec!["{out}".to_string()],
            options: HashMap::new(),
            interpolation_map: HashMap::new(),
            outputs_map: HashMap::new(),
            landscape: true,
            project_guidance: true,
            done_check: None,
            tool_hooks: None,
            retained_inputs: Vec::new(),
        };
        for (reference, scope, expected) in [
            ("{loop_iter@0-0}", "1~outer~3~inner~2", "1~outer~3~inner~2"),
            ("{loop_iter@1-0}", "1~outer~3~inner~2", "1~outer~3"),
        ] {
            agent.outputs_map =
                HashMap::from([("out".to_string(), format!("artifact://{reference}/out.txt"))]);
            let checkout = checkout_for_agent(&agent, &store, scope, &HashMap::new()).await;
            let prepared = prepare_agent(
                &agent,
                &ArtifactReader::new(&store),
                &checkout,
                scope,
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
            project_guidance: true,
            done_check: None,
            tool_hooks: None,
            retained_inputs: Vec::new(),
        };
        let fw = HashMap::new();
        let checkout = checkout_for_agent(&agent, &store, "1~my-agent~3", &fw).await;
        let prepared = prepare_agent(
            &agent,
            &ArtifactReader::new(&store),
            &checkout,
            "1~my-agent~3",
            &fw,
        )
        .await
        .unwrap();
        assert_eq!(prepared.outputs[0].uri, "artifact://1~my-agent~3/out.txt");
    }

    #[tokio::test]
    async fn test_prepare_loop_iter_in_interpolation_value() {
        let tmp = tempfile::TempDir::new().unwrap();
        let ad = ensure_artifact_dir(&tmp);
        let store = make_state_store(ad.clone());
        // Pre-register the artifact that content() will look up
        let plan_uri = Uri::parse("artifact://1~my-agent~2/plan.md").unwrap();
        crate::executor::gremlin::publish_bytes(&store, &plan_uri, b"# Plan")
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
            project_guidance: true,
            done_check: None,
            tool_hooks: None,
            retained_inputs: Vec::new(),
        };
        let fw = HashMap::new();
        let checkout = checkout_for_agent(&agent, &store, "1~my-agent~2", &fw).await;
        let prepared = prepare_agent(
            &agent,
            &ArtifactReader::new(&store),
            &checkout,
            "1~my-agent~2",
            &fw,
        )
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
            project_guidance: true,
            done_check: None,
            tool_hooks: None,
            retained_inputs: Vec::new(),
        };
        let fw = HashMap::new();
        let checkout = checkout_for_agent(&agent, &store, "", &fw).await;
        let prepared = prepare_agent(&agent, &ArtifactReader::new(&store), &checkout, "", &fw)
            .await
            .unwrap();
        assert_eq!(prepared.outputs[0].key, "result");
        assert!(prepared.outputs[0].optional); // optional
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

        let checkout = checkout_for_agent(&agent, &store, "", &fw).await;
        let err = prepare_agent(&agent, &ArtifactReader::new(&store), &checkout, "", &fw)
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
            project_guidance: true,
            done_check: None,
            tool_hooks: None,
            retained_inputs: Vec::new(),
        };
        let fw = HashMap::new();
        let checkout = checkout_for_agent(&agent, &store, "", &fw).await;
        let prepared = prepare_agent(&agent, &ArtifactReader::new(&store), &checkout, "", &fw)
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
            project_guidance: true,
            done_check: None,
            tool_hooks: None,
            retained_inputs: Vec::new(),
        };
        let fw = HashMap::new();
        let checkout = checkout_for_agent(&agent, &store, "", &fw).await;
        let prepared = prepare_agent(&agent, &ArtifactReader::new(&store), &checkout, "", &fw)
            .await
            .unwrap();
        assert!(prepared.model.is_none());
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
            project_guidance: true,
            done_check: None,
            tool_hooks: None,
            retained_inputs: Vec::new(),
        };
        let fw = HashMap::from([("name".to_string(), "my-agent".to_string())]);
        let checkout = checkout_for_agent(&agent, &store, "", &fw).await;
        let prepared = prepare_agent(&agent, &ArtifactReader::new(&store), &checkout, "", &fw)
            .await
            .unwrap();
        assert_eq!(prepared.outputs[0].key, "my-agent");
        assert!(prepared.outputs[0].uri.contains("my-agent.md"));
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
            project_guidance: true,
            done_check: None,
            tool_hooks: None,
            retained_inputs: Vec::new(),
        };
        let fw = HashMap::new();
        let checkout = checkout_for_agent(&agent, &store, "", &fw).await;
        let prepared = prepare_agent(&agent, &ArtifactReader::new(&store), &checkout, "", &fw)
            .await
            .unwrap();
        assert_eq!(prepared.prompt, "Line 1\n\nLine 2\n\nLine 3");
    }

    #[test]
    fn test_build_workspace_preamble_pipeline() {
        let p = build_workspace_preamble("/work/dir", "/scratch/run");
        assert_eq!(
            p,
            "Your working directory is: /work/dir\nYour scratchpad for temporary files is: /scratch/run"
        );
    }

    fn agent_with_bind(key: &str, uri: &str) -> Agent {
        Agent {
            name: "test".to_string(),
            prompts: vec!["hi".to_string()],
            options: HashMap::new(),
            interpolation_map: HashMap::new(),
            outputs_map: HashMap::from([(key.to_string(), uri.to_string())]),
            landscape: true,
            project_guidance: true,
            done_check: None,
            tool_hooks: None,
            retained_inputs: Vec::new(),
        }
    }

    #[tokio::test]
    async fn test_commit_agent_accepts_empty_file() {
        let tmp = tempfile::TempDir::new().unwrap();
        let ad = ensure_artifact_dir(&tmp);
        let store = make_state_store(ad.clone());
        let agent = agent_with_bind("out", "artifact://out.md");
        let mut checkout = checkout_for_agent(&agent, &store, "", &HashMap::new()).await;
        let prepared = prepare_agent(
            &agent,
            &ArtifactReader::new(&store),
            &checkout,
            "",
            &HashMap::new(),
        )
        .await
        .unwrap();
        std::fs::write(&prepared.outputs[0].path, "").unwrap();
        commit_agent(&prepared, &mut checkout).await.unwrap();
        assert!(checkout.data_uri("artifact://out.md").await.is_ok());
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
            project_guidance: true,
            done_check: None,
            tool_hooks: None,
            retained_inputs: Vec::new(),
        };
        let mut checkout = checkout_for_agent(&agent, &store, "", &HashMap::new()).await;
        let mut prepared = prepare_agent(
            &agent,
            &ArtifactReader::new(&store),
            &checkout,
            "",
            &HashMap::new(),
        )
        .await
        .unwrap();
        // Pin iteration order so the missing bind is evaluated last.
        prepared.outputs.sort_by(|x, y| x.key.cmp(&y.key));
        std::fs::write(&prepared.outputs[0].path, "content").unwrap();
        let err = commit_agent(&prepared, &mut checkout).await.unwrap_err();
        assert!(matches!(err, AgentError::MissingArtifact { key, .. } if key == "b"));
        // The file that was written is still committed.
        assert!(checkout.data_uri("artifact://a.md").await.is_ok());
        assert!(checkout.data_uri("artifact://b.md").await.is_err());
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
            project_guidance: true,
            done_check: None,
            tool_hooks: None,
            retained_inputs: Vec::new(),
        };
        let mut checkout = checkout_for_agent(&agent, &store, "", &HashMap::new()).await;
        let prepared = prepare_agent(
            &agent,
            &ArtifactReader::new(&store),
            &checkout,
            "",
            &HashMap::new(),
        )
        .await
        .unwrap();
        let required = prepared
            .outputs
            .iter()
            .find(|output| !output.optional)
            .unwrap();
        std::fs::write(&required.path, "content").unwrap();
        let produced = commit_agent(&prepared, &mut checkout).await.unwrap();
        assert_eq!(produced, ["artifact://a.md"]);
        assert!(checkout.data_uri("artifact://a.md").await.is_ok());
        assert!(checkout.data_uri("artifact://b.md").await.is_err());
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
            project_guidance: true,
            done_check: None,
            tool_hooks: None,
            retained_inputs: Vec::new(),
        };
        let fw = HashMap::new();
        let checkout = checkout_for_agent(&agent, &store, "", &fw).await;
        let prepared = prepare_agent(&agent, &ArtifactReader::new(&store), &checkout, "", &fw)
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
            project_guidance: true,
            done_check: None,
            tool_hooks: None,
            retained_inputs: Vec::new(),
        };
        let fw = HashMap::new();
        let checkout = checkout_for_agent(&agent, &store, "", &fw).await;
        let mut prepared = prepare_agent(&agent, &ArtifactReader::new(&store), &checkout, "", &fw)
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
            project_guidance: true,
            done_check: None,
            tool_hooks: None,
            retained_inputs: Vec::new(),
        };
        let fw = HashMap::from([
            ("value".to_string(), value.to_string()),
            ("sentinel".to_string(), "stage-env".to_string()),
        ]);
        let checkout = checkout_for_agent(&agent, &store, "", &fw).await;
        let prepared = prepare_agent(&agent, &ArtifactReader::new(&store), &checkout, "", &fw)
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
                transcript: vec![],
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
