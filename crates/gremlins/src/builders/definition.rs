//! Builder for [`StaticDefinition`], plus [`BootstrapBuilder`] and
//! [`LandBuilder`].

use std::collections::{HashMap, HashSet};
use std::path::PathBuf;

use indexmap::IndexMap;

use super::key_referenced_in_text;
use crate::builders::artifacts::{InterpolationValue, OutputTarget};
use crate::clients::client::ModelURI;
use crate::definition::r#static::error::StageError;
use crate::definition::r#static::loader::{self, StageEntry, StageNode};
use crate::definition::r#static::StaticDefinition;
use crate::schemas::bootstrap::{Bootstrap, InputSource, InputSources};
use crate::schemas::error::SchemaError;
use crate::stage_spec::constants::FRAMEWORK_KEYS;
use crate::stage_spec::node::StageSpec;

// ---------------------------------------------------------------------------
// BootstrapBuilder
// ---------------------------------------------------------------------------

/// Build a [`Bootstrap`] value.
///
/// # Example
///
/// ```ignore
/// use gremlins::builders::*;
///
/// let bootstrap = BootstrapBuilder::new()
///     .source("plan", &["filepath"], false)?
///     .bind("plan", "artifact://plan.md")
///     .build();
/// ```
#[derive(Debug, Clone, Default)]
pub struct BootstrapBuilder {
    source: HashMap<String, InputSource>,
    launch_cmds: Vec<String>,
    cmds: Vec<String>,
    outputs: HashMap<String, String>,
    bind: HashMap<String, String>,
    env: String,
}

impl BootstrapBuilder {
    /// Start with default (empty) bootstrap.
    pub fn new() -> Self {
        BootstrapBuilder::default()
    }

    /// Append a launch command.
    pub fn launch_cmd(mut self, cmd: impl Into<String>) -> Self {
        self.launch_cmds.push(cmd.into());
        self
    }

    /// Replace all launch commands.
    pub fn launch_cmds(mut self, cmds: Vec<String>) -> Self {
        self.launch_cmds = cmds;
        self
    }

    /// Append a bootstrap command.
    pub fn cmd(mut self, cmd: impl Into<String>) -> Self {
        self.cmds.push(cmd.into());
        self
    }

    /// Replace all bootstrap commands.
    pub fn cmds(mut self, cmds: Vec<String>) -> Self {
        self.cmds = cmds;
        self
    }

    /// Declare a bootstrap output.
    pub fn outputs(mut self, key: impl Into<String>, uri: impl Into<String>) -> Self {
        self.outputs.insert(key.into(), uri.into());
        self
    }

    /// Replace all bootstrap outputs.
    pub fn outputs_map(mut self, map: HashMap<String, String>) -> Self {
        self.outputs = map;
        self
    }

    /// Bind a declared argument to an artifact URI.
    pub fn bind(mut self, argument: impl Into<String>, uri: impl Into<String>) -> Self {
        self.bind.insert(argument.into(), uri.into());
        self
    }

    /// Set the bootstrap environment script.
    pub fn env(mut self, env: impl Into<String>) -> Self {
        self.env = env.into();
        self
    }

    /// Add a single input source.
    ///
    /// Returns an error if the type list is empty or contains an unknown
    /// type (validated by [`InputSource::new`]).
    pub fn source(
        mut self,
        name: impl Into<String>,
        types: &[impl ToString],
        optional: bool,
    ) -> Result<Self, SchemaError> {
        let name = name.into();
        let types: Vec<String> = types.iter().map(|t| t.to_string()).collect();
        let src = InputSource::new(name.clone(), types, optional, None)?;
        self.source.insert(name, src);
        Ok(self)
    }

    /// Replace the entire source map with pre-validated [`InputSource`]
    /// values.
    pub fn sources(mut self, map: HashMap<String, InputSource>) -> Self {
        self.source = map;
        self
    }

    /// Consume the builder and produce a [`Bootstrap`].
    pub fn build(self) -> Bootstrap {
        let source = if self.source.is_empty() {
            None
        } else {
            Some(InputSources::new(self.source))
        };
        Bootstrap {
            source,
            launch_cmds: self.launch_cmds,
            cmds: self.cmds,
            outputs: self.outputs,
            bind: self.bind,
            env: self.env,
        }
    }
}

impl From<BootstrapBuilder> for Bootstrap {
    fn from(b: BootstrapBuilder) -> Self {
        b.build()
    }
}

// ---------------------------------------------------------------------------
// LandBuilder
// ---------------------------------------------------------------------------

/// Build the `land` stage — always an exec stage named `land`.
///
/// # Example
///
/// ```ignore
/// use gremlins::builders::*;
///
/// let (land, clean_cmds) = LandBuilder::new()
///     .land_cmd("gh pr merge --squash --delete-branch \"{pr_url}\"")
///     .clean_cmd("git worktree remove --force \"$GREMLIN_WORKDIR\" || true")
///     .interpolate("pr_url", content("artifact://pr-url.txt"))
///     .build()
///     .unwrap();
/// ```
#[derive(Debug, Clone)]
pub struct LandBuilder {
    land_cmds: Vec<String>,
    clean_cmds: Vec<String>,
    options: HashMap<String, serde_json::Value>,
    interpolation_map: HashMap<String, String>,
    outputs_map: HashMap<String, String>,
    model: Option<ModelURI>,
}

impl LandBuilder {
    /// Start building a land stage.
    pub fn new() -> Self {
        LandBuilder {
            land_cmds: Vec::new(),
            clean_cmds: Vec::new(),
            options: HashMap::new(),
            interpolation_map: HashMap::new(),
            outputs_map: HashMap::new(),
            model: None,
        }
    }

    /// Append a land command.
    pub fn land_cmd(mut self, cmd: impl Into<String>) -> Self {
        self.land_cmds.push(cmd.into());
        self
    }

    /// Append many land commands.
    pub fn land_cmds(mut self, cmds: Vec<String>) -> Self {
        self.land_cmds.extend(cmds);
        self
    }

    /// Append a clean command.
    pub fn clean_cmd(mut self, cmd: impl Into<String>) -> Self {
        self.clean_cmds.push(cmd.into());
        self
    }

    /// Append many clean commands.
    pub fn clean_cmds(mut self, cmds: Vec<String>) -> Self {
        self.clean_cmds.extend(cmds);
        self
    }

    /// Set the timeout in seconds.
    pub fn timeout(mut self, seconds: f64) -> Self {
        self.options
            .insert("timeout".to_string(), serde_json::json!(seconds));
        self
    }

    /// Add an interpolation entry.
    pub fn interpolate(
        mut self,
        key: impl Into<String>,
        value: impl Into<InterpolationValue>,
    ) -> Self {
        self.interpolation_map
            .insert(key.into(), value.into().into());
        self
    }

    /// Replace the entire interpolation map.
    pub fn interpolation_map(mut self, map: HashMap<String, String>) -> Self {
        self.interpolation_map = map;
        self
    }

    /// Add an output entry.
    pub fn output(mut self, key: impl Into<String>, target: impl Into<OutputTarget>) -> Self {
        self.outputs_map.insert(key.into(), target.into().into());
        self
    }

    /// Replace the entire outputs map.
    pub fn outputs_map(mut self, map: HashMap<String, String>) -> Self {
        self.outputs_map = map;
        self
    }

    /// Set an option value.
    pub fn option(mut self, key: impl Into<String>, value: impl Into<serde_json::Value>) -> Self {
        self.options.insert(key.into(), value.into());
        self
    }

    /// Set the stage's own model spec.
    pub fn model(mut self, model: ModelURI) -> Self {
        self.model = Some(model);
        self
    }

    /// Consume the builder and produce a [`StageSpec::Exec`] named `land`,
    /// plus the `clean_cmds` vec for storage on [`StaticDefinition`].
    pub fn build(self) -> Result<(StageSpec, Vec<String>), SchemaError> {
        let name = "land".to_string();

        crate::artifacts::resolve::validate_interpolation_map(&self.interpolation_map, &name)
            .map_err(|msg| SchemaError::Stage {
                name: name.clone(),
                msg,
            })?;

        // Populate options["cmds"] from land_cmds so prepare_exec works.
        let mut options = self.options;
        if !self.land_cmds.is_empty() {
            let cmds: Vec<serde_json::Value> = self
                .land_cmds
                .iter()
                .map(|c| serde_json::Value::String(c.clone()))
                .collect();
            options.insert("cmds".to_string(), serde_json::json!(cmds));
        }

        for key in options.keys() {
            if FRAMEWORK_KEYS.contains(key.as_str()) {
                return Err(SchemaError::Stage {
                    name: name.clone(),
                    msg: format!(
                        "option key {key:?} collides with framework substitution variable"
                    ),
                });
            }
        }

        // --- Collision check: keys in both outputs: and interpolation: ---
        {
            let output_keys: HashSet<String> = self
                .outputs_map
                .keys()
                .filter(|k| !k.contains('{'))
                .map(|k| k.strip_suffix('?').unwrap_or(k).to_string())
                .collect();
            for interp_key in self.interpolation_map.keys() {
                if interp_key.contains('{') {
                    continue;
                }
                if output_keys.contains(interp_key.as_str()) {
                    return Err(SchemaError::Stage {
                        name: name.clone(),
                        msg: format!(
                            "key {interp_key:?} declared in both outputs: and interpolation: — a stage cannot both produce and consume the same key"
                        ),
                    });
                }
            }
        }

        // --- Unused-key check ---
        {
            // Collect all text from land_cmds and clean_cmds
            let mut text = String::new();
            for cmd in &self.land_cmds {
                text.push_str(cmd);
                text.push('\n');
            }
            for cmd in &self.clean_cmds {
                text.push_str(cmd);
                text.push('\n');
            }

            // Check interpolation keys
            for key in self.interpolation_map.keys() {
                if key.contains('{') {
                    continue;
                }
                if !key_referenced_in_text(key, &text) {
                    return Err(SchemaError::Stage {
                        name: name.clone(),
                        msg: format!(
                            "key {key:?} declared in interpolation: is not referenced in any prompt or command"
                        ),
                    });
                }
            }

            // Check output keys
            for key in self.outputs_map.keys() {
                if key.contains('{') {
                    continue;
                }
                let stripped = key.strip_suffix('?').unwrap_or(key);
                if key_referenced_in_text(stripped, &text) {
                    continue;
                }
                return Err(SchemaError::Stage {
                    name: name.clone(),
                    msg: format!(
                        "key {key:?} declared in outputs: is not referenced in any prompt or command"
                    ),
                });
            }
        }

        let clean_cmds = self.clean_cmds;

        let stage = crate::stage_spec::exec::Exec {
            name,
            options,
            interpolation_map: self.interpolation_map,
            outputs_map: self.outputs_map,
        };
        Ok((
            StageSpec::Exec {
                skip_if_exists: String::new(),
                stage,
                model: self.model,
                task_models: None,
            },
            clean_cmds,
        ))
    }
}

impl Default for LandBuilder {
    fn default() -> Self {
        Self::new()
    }
}

// ---------------------------------------------------------------------------
// DefinitionBuilder
// ---------------------------------------------------------------------------

/// Build a [`StaticDefinition`].
///
/// `build()` runs the existing validators (`check_duplicate_producers`,
/// `check_unresolved_consumers`) and returns `Result<StaticDefinition,
/// SchemaError>`.
///
/// # Example
///
/// ```ignore
/// use gremlins::builders::*;
///
/// let def = DefinitionBuilder::new("demo", model("xai/grok-4"))
///     .stage(
///         AgentBuilder::new("plan")
///             .prompt("write the plan to {plan}")
///             .output("plan", output("artifact://plan.md"))
///             .build()
///             .unwrap(),
///     )
///     .build()
///     .unwrap();
/// ```
#[derive(Debug, Clone)]
pub struct DefinitionBuilder {
    pub(crate) name: String,
    pub(crate) path: PathBuf,
    pub(crate) default_model: ModelURI,
    pub(crate) bootstrap: Bootstrap,
    pub(crate) stages: Vec<StageSpec>,
    pub(crate) land: Option<StageSpec>,
    pub(crate) clean_cmds: Vec<String>,
    pub(crate) default_task_models: Option<IndexMap<String, String>>,
    pub(crate) inherited_artifact_inputs: Vec<String>,
}

impl DefinitionBuilder {
    /// Start building a definition.
    ///
    /// `name` is the definition identity.  `default_model` is required.
    pub fn new(name: impl Into<String>, default_model: ModelURI) -> Self {
        DefinitionBuilder {
            name: name.into(),
            path: PathBuf::from("."),
            default_model,
            bootstrap: Bootstrap::default(),
            stages: Vec::new(),
            land: None,
            clean_cmds: Vec::new(),
            default_task_models: None,
            inherited_artifact_inputs: Vec::new(),
        }
    }

    /// Set the definition name.
    pub fn name(mut self, name: impl Into<String>) -> Self {
        self.name = name.into();
        self
    }

    /// Set the default model.
    pub fn default_model(mut self, default_model: ModelURI) -> Self {
        self.default_model = default_model;
        self
    }

    /// Set the bootstrap.
    pub fn bootstrap(mut self, bootstrap: Bootstrap) -> Self {
        self.bootstrap = bootstrap;
        self
    }

    /// Append a stage.
    pub fn stage(mut self, stage: StageSpec) -> Self {
        self.stages.push(stage);
        self
    }

    /// Append many stages.
    pub fn stages(mut self, stages: Vec<StageSpec>) -> Self {
        self.stages.extend(stages);
        self
    }

    /// Set the land stage.
    pub fn land(mut self, land: StageSpec) -> Self {
        self.land = Some(land);
        self
    }

    /// Set the clean commands.
    pub fn clean_cmds(mut self, cmds: Vec<String>) -> Self {
        self.clean_cmds = cmds;
        self
    }

    /// Set the global default-task-models (resolved through profiles).
    pub fn default_task_models(mut self, dtc: Option<IndexMap<String, String>>) -> Self {
        self.default_task_models = dtc;
        self
    }

    /// Consume the builder, run validators, and produce a
    /// [`StaticDefinition`].
    pub fn build(self) -> Result<StaticDefinition, SchemaError> {
        self.build_with_context().map_err(|error| error.error)
    }

    pub(crate) fn build_with_context(mut self) -> Result<StaticDefinition, StageError> {
        let name = self.name.clone();

        let declared_sources: HashSet<String> = self
            .bootstrap
            .source
            .as_ref()
            .map(|source| source.all_sources())
            .unwrap_or_default()
            .into_iter()
            .collect();
        let normalized_sources: HashMap<_, _> = declared_sources
            .iter()
            .map(|name| (name.replace('-', "_"), name))
            .collect();
        let mut outputs: Vec<_> = self.bootstrap.outputs.keys().collect();
        outputs.sort();
        let mut output_tokens = HashMap::new();
        for output in outputs {
            let token = output.strip_suffix('?').unwrap_or(output).replace('-', "_");
            let error = |msg| StageError {
                path: Some(format!("bootstrap.outputs.{output}")),
                error: SchemaError::Stage {
                    name: name.clone(),
                    msg,
                },
            };
            if let Some(argument) = normalized_sources.get(&token) {
                return Err(error(format!(
                    "bootstrap output {output:?} shares a name with argument {argument:?}"
                )));
            }
            if let Some(previous) = output_tokens.insert(token, output) {
                return Err(error(format!(
                    "bootstrap output {output:?} shares a launch token with output {previous:?}"
                )));
            }
        }
        let mut bindings: Vec<_> = self.bootstrap.bind.iter().collect();
        bindings.sort_by_key(|(argument, _)| *argument);
        let mut bound_uris = HashMap::new();
        for (arg, uri) in bindings {
            let error = |msg| StageError {
                path: Some(format!("bootstrap.bind.{arg}")),
                error: SchemaError::Stage {
                    name: name.clone(),
                    msg,
                },
            };
            if !declared_sources.contains(arg) {
                return Err(error(format!(
                    "bootstrap binding for argument {arg} to URI {uri} references an undeclared source"
                )));
            }
            let parsed = crate::artifacts::uri::Uri::parse(uri).map_err(|err| {
                error(format!(
                    "bootstrap binding for argument {arg} has invalid URI {uri}: {err}"
                ))
            })?;
            if parsed.scheme != "artifact" || parsed.path.is_empty() {
                return Err(error(format!(
                    "bootstrap binding for argument {arg} requires a nonempty artifact:// URI, got {uri}"
                )));
            }
            if let Some(previous_arg) = bound_uris.insert(uri, arg) {
                return Err(error(format!(
                    "bootstrap binding for argument {arg} duplicates URI {uri} already bound by argument {previous_arg}"
                )));
            }
        }

        // Validate land stage: must be an exec stage named "land".
        if let Some(ref land) = self.land {
            if land.stage_type() != "exec" {
                return Err(SchemaError::Stage {
                    name: name.clone(),
                    msg: format!(
                        "land stage must be an exec stage, got {}",
                        land.stage_type()
                    ),
                }
                .into());
            }
            if land.name() != "land" {
                return Err(SchemaError::Stage {
                    name: name.clone(),
                    msg: format!("land stage must be named 'land', got {:?}", land.name()),
                }
                .into());
            }
        }

        // Run name-filling pass first (same as the JSON path).
        fill_builder_names(&mut self.stages)?;

        // Build the node list for validation, including land.
        let mut nodes: Vec<StageNode> = self.stages.iter().map(StageSpec::to_stage_node).collect();
        if let Some(ref land) = self.land {
            nodes.push(land.to_stage_node());
        }

        loader::check_duplicate_producers(&nodes, &self.bootstrap.outputs)?;
        loader::check_unresolved_consumers_with_inputs(
            &nodes,
            &self.bootstrap.bind,
            &self.bootstrap.outputs,
            &self.inherited_artifact_inputs,
        )?;

        let mut definition = StaticDefinition::new(
            self.name,
            self.path,
            self.default_model,
            self.bootstrap,
            self.stages,
            self.land,
            self.clean_cmds,
            serde_json::Value::Null,
            self.default_task_models,
        );

        definition.inherited_artifact_inputs = self.inherited_artifact_inputs;

        // Populate expanded_json from the typed tree.
        let expanded_json = definition.to_expanded_json();
        definition.expanded_json = expanded_json;

        Ok(definition)
    }
}

// ---------------------------------------------------------------------------
// StaticDefinition::from_builder
// ---------------------------------------------------------------------------

impl StaticDefinition {
    /// Construct a [`StaticDefinition`] from a [`DefinitionBuilder`].
    ///
    /// This is the entry point called by [`DefinitionBuilder::build`].
    pub fn from_builder(builder: DefinitionBuilder) -> Result<Self, SchemaError> {
        builder.build()
    }
}

/// Run the name-filling pass over a flat list of stages, recursing into
/// composite bodies so every unnamed stage at every depth gets a name.
///
/// Mirrors the JSON path: unnamed stages get auto-generated names based on
/// their stage type, and duplicate explicit names are disambiguated with
/// `-N` suffixes.
pub(crate) fn fill_builder_names(stages: &mut [StageSpec]) -> Result<(), SchemaError> {
    let mut entries: Vec<StageEntry> = stages.iter().map(|s| s.to_stage_entry()).collect();
    loader::fill_names(&mut entries)?;
    for (stage, entry) in stages.iter_mut().zip(&entries) {
        if let Some(name) = &entry.name {
            stage.set_name(name.clone());
        }
    }

    // Recurse into composite bodies.
    for stage in stages.iter_mut() {
        match stage {
            StageSpec::Sequence { body, .. } | StageSpec::Parallel { body, .. } => {
                fill_builder_names(body)?;
            }
            _ => {}
        }
    }
    Ok(())
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;
    use crate::builders::agent::AgentBuilder;
    use crate::builders::artifacts::{content, output};
    use crate::builders::composite::{ParallelBuilder, SequenceBuilder};
    use crate::builders::exec::ExecBuilder;

    fn model(spec: &str) -> ModelURI {
        ModelURI::parse(spec).unwrap()
    }

    #[test]
    fn stage_builders_reject_hierarchy_separator() {
        for name in [".", "parent.child", ".leading", "trailing.", "a..b"] {
            let results = [
                AgentBuilder::new(name).prompt("work").build(),
                ExecBuilder::new(name).cmd("true").build(),
                SequenceBuilder::new(name)
                    .stage(ExecBuilder::new("child").cmd("true").build().unwrap())
                    .build(),
                ParallelBuilder::new(name)
                    .stage(ExecBuilder::new("child").cmd("true").build().unwrap())
                    .build(),
            ];
            for (result, diagnostic) in results.into_iter().zip([
                "hierarchy separator",
                "hierarchy separator",
                "hierarchy separator",
                "parallel group name",
            ]) {
                let error = result.unwrap_err().to_string();
                assert!(error.contains(name), "{error}");
                assert!(error.contains(diagnostic), "{error}");
            }
        }
    }

    #[test]
    fn definition_builder_rejects_invalid_names_at_any_depth() {
        let leaf = ExecBuilder::new("leaf").cmd("true").build().unwrap();
        let stages = [
            leaf.clone(),
            AgentBuilder::new("agent").prompt("work").build().unwrap(),
            SequenceBuilder::new("sequence")
                .stage(leaf.clone())
                .build()
                .unwrap(),
            ParallelBuilder::new("parallel")
                .stage(leaf)
                .build()
                .unwrap(),
        ];
        for mut stage in stages {
            stage.set_name("offending.name".to_string());
            for depth in 0..8 {
                let error = DefinitionBuilder::new("demo", model("stub/default"))
                    .stage(stage.clone())
                    .build()
                    .unwrap_err()
                    .to_string();
                assert!(error.contains("offending.name"), "depth {depth}: {error}");
                let mut wrapper = SequenceBuilder::new("wrapper")
                    .stage(ExecBuilder::new("placeholder").cmd("true").build().unwrap())
                    .build()
                    .unwrap();
                if let StageSpec::Sequence { body, .. } = &mut wrapper {
                    *body = vec![stage];
                }
                stage = wrapper;
            }
            let error = SequenceBuilder::new("outer")
                .stage(stage.clone())
                .build()
                .unwrap_err();
            assert!(error.to_string().contains("offending.name"));
            let error = ParallelBuilder::new("outer")
                .stage(stage)
                .build()
                .unwrap_err();
            assert!(error.to_string().contains("offending.name"));
        }
    }

    #[test]
    fn definition_builder_rejects_duplicate_producers() {
        let err = DefinitionBuilder::new("demo", model("xai/grok-4"))
            .stage(
                AgentBuilder::new("first")
                    .prompt("one {out}")
                    .output("out", output("artifact://shared.md"))
                    .build()
                    .unwrap(),
            )
            .stage(
                AgentBuilder::new("second")
                    .prompt("two {out}")
                    .output("out", output("artifact://shared.md"))
                    .build()
                    .unwrap(),
            )
            .build()
            .unwrap_err();

        assert!(
            err.to_string().contains("duplicate artifact producer"),
            "{err}"
        );
    }

    #[test]
    fn definition_builder_rejects_unresolved_consumers() {
        let err = DefinitionBuilder::new("demo", model("xai/grok-4"))
            .stage(
                ExecBuilder::new("consumer")
                    .cmd("cat {missing}")
                    .interpolate("missing", content("artifact://never-produced.md"))
                    .build()
                    .unwrap(),
            )
            .build()
            .unwrap_err();

        assert!(
            err.to_string().contains("artifact://never-produced.md"),
            "{err}"
        );
    }

    #[test]
    fn definition_builder_with_land() {
        let def = DefinitionBuilder::new("demo", model("xai/grok-4"))
            .stage(
                AgentBuilder::new("plan")
                    .prompt("write {plan} and create {pr_url}")
                    .output("plan", output("artifact://plan.md"))
                    .output("pr_url", output("artifact://pr-url.txt"))
                    .build()
                    .unwrap(),
            )
            .land(
                LandBuilder::new()
                    .land_cmd("gh pr merge --squash \"{pr_url}\"")
                    .interpolate("pr_url", content("artifact://pr-url.txt"))
                    .build()
                    .unwrap()
                    .0,
            )
            .build()
            .unwrap();

        let land = def.land.as_ref().unwrap();
        assert_eq!(land.name(), "land");
        assert_eq!(land.stage_type(), "exec");
    }

    #[test]
    fn definition_builder_with_bootstrap() {
        let bootstrap = BootstrapBuilder::new()
            .source("plan", &["filepath"], false)
            .unwrap()
            .bind("plan", "artifact://plan.md")
            .build();

        let def = DefinitionBuilder::new("demo", model("xai/grok-4"))
            .bootstrap(bootstrap)
            .stage(
                ExecBuilder::new("consumer")
                    .cmd("cat {plan}")
                    .interpolate("plan", content("artifact://plan.md"))
                    .build()
                    .unwrap(),
            )
            .build()
            .unwrap();

        assert_eq!(def.bootstrap.bind["plan"], "artifact://plan.md");
    }

    #[test]
    fn builder_populates_expanded_json() {
        let def = DefinitionBuilder::new("demo", model("xai/grok-4"))
            .stage(
                AgentBuilder::new("plan")
                    .prompt("write the plan to {plan}")
                    .output("plan", output("artifact://plan.md"))
                    .build()
                    .unwrap(),
            )
            .stage(
                ExecBuilder::new("run")
                    .cmd("cat {plan}")
                    .interpolate("plan", content("artifact://plan.md"))
                    .build()
                    .unwrap(),
            )
            .build()
            .unwrap();

        // expanded_json must be populated, not Null.
        assert!(
            !def.expanded_json.is_null(),
            "expanded_json must be populated by the builder"
        );

        // It must be a JSON object.
        let mapping = def.expanded_json.as_object().unwrap();

        // It must contain the stages.
        let stages = mapping.get("stages").unwrap().as_array().unwrap();
        assert_eq!(stages.len(), 2);
    }

    // ---- Per-stage builder validation tests ----

    #[test]
    fn agent_builder_rejects_content_question_before_paren() {
        let err = AgentBuilder::new("test")
            .prompt("hi")
            .interpolate(
                "out",
                crate::builders::artifacts::InterpolationValue::from(
                    r#"content?("artifact://x.txt")"#,
                ),
            )
            .build()
            .unwrap_err();
        assert!(err.to_string().contains("content?(...)"), "{err}");
    }

    #[test]
    fn agent_builder_rejects_framework_option_key() {
        let err = AgentBuilder::new("test")
            .prompt("hi")
            .option("cwd", "/tmp")
            .build()
            .unwrap_err();
        assert!(
            err.to_string()
                .contains("collides with framework substitution variable"),
            "{err}"
        );
    }

    #[test]
    fn exec_builder_rejects_content_question_before_paren() {
        let err = ExecBuilder::new("test")
            .cmd("echo hi")
            .interpolate(
                "out",
                crate::builders::artifacts::InterpolationValue::from(
                    r#"content?("artifact://x.txt")"#,
                ),
            )
            .build()
            .unwrap_err();
        assert!(err.to_string().contains("content?(...)"), "{err}");
    }

    #[test]
    fn exec_builder_rejects_framework_option_key() {
        for key in ["name", "model", "cwd"] {
            let err = ExecBuilder::new("test")
                .cmd("echo hi")
                .option(key, "x")
                .build()
                .unwrap_err();
            assert!(
                err.to_string()
                    .contains("collides with framework substitution variable"),
                "{key}: {err}"
            );
        }
    }

    #[test]
    fn sequence_builder_rejects_max_iterations_zero() {
        let err = SequenceBuilder::new("test")
            .stage(ExecBuilder::new("cmd").cmd("echo hi").build().unwrap())
            .max_iterations(0)
            .build()
            .unwrap_err();
        assert!(
            err.to_string().contains("max_iterations must be >= 1"),
            "{err}"
        );
    }

    #[test]
    fn sequence_builder_rejects_empty_body() {
        let err = SequenceBuilder::new("test").build().unwrap_err();
        assert!(
            err.to_string().contains("'body' must not be empty"),
            "{err}"
        );
    }

    #[test]
    fn parallel_builder_rejects_nested_parallel() {
        let inner = ParallelBuilder::new("inner")
            .stage(ExecBuilder::new("cmd").cmd("echo hi").build().unwrap())
            .build()
            .unwrap();

        let err = ParallelBuilder::new("outer")
            .stage(inner)
            .build()
            .unwrap_err();
        assert!(
            err.to_string()
                .contains("nested parallel groups are not allowed"),
            "{err}"
        );
    }

    #[test]
    fn parallel_builder_disambiguates_duplicate_child_names() {
        // Name-filling runs before child-name validation, so duplicates
        // are auto-disambiguated (matching the JSON path).
        let group = ParallelBuilder::new("group")
            .stage(ExecBuilder::new("shard").cmd("echo hi").build().unwrap())
            .stage(ExecBuilder::new("shard").cmd("echo hi").build().unwrap())
            .build()
            .unwrap();
        let body = group.body();
        assert_eq!(body.len(), 2);
        assert_eq!(body[0].name(), "shard");
        assert_eq!(body[1].name(), "shard-2");
    }

    #[test]
    fn parallel_builder_rejects_invalid_child_name() {
        let err = ParallelBuilder::new("group")
            .stage(ExecBuilder::new("bad/name").cmd("echo hi").build().unwrap())
            .build()
            .unwrap_err();
        assert!(
            err.to_string().contains("invalid characters for child_id"),
            "{err}"
        );
    }

    #[test]
    fn land_builder_rejects_framework_option_key() {
        let err = LandBuilder::new()
            .land_cmd("echo hi")
            .option("cwd", "/tmp")
            .build()
            .unwrap_err();
        assert!(
            err.to_string()
                .contains("collides with framework substitution variable"),
            "{err}"
        );
    }

    #[test]
    fn land_builder_rejects_content_question_before_paren() {
        let err = LandBuilder::new()
            .land_cmd("echo hi")
            .interpolate(
                "out",
                crate::builders::artifacts::InterpolationValue::from(
                    r#"content?("artifact://x.txt")"#,
                ),
            )
            .build()
            .unwrap_err();
        assert!(err.to_string().contains("content?(...)"), "{err}");
    }

    // --- LandBuilder stage-key validation ---

    #[test]
    fn land_builder_unused_output_key_error() {
        let err = LandBuilder::new()
            .land_cmd("cat {foo}")
            .output("foo", output("artifact://foo.txt"))
            .output("unused", output("artifact://unused.txt"))
            .build()
            .unwrap_err();
        assert!(err.to_string().contains("unused"), "{err}");
        assert!(err.to_string().contains("outputs:"), "{err}");
    }

    #[test]
    fn land_builder_unused_interpolation_key_error() {
        let err = LandBuilder::new()
            .land_cmd("cat {foo}")
            .interpolate(
                "foo",
                crate::builders::artifacts::InterpolationValue::from(
                    "content(\"artifact://foo.txt\")",
                ),
            )
            .interpolate(
                "unused",
                crate::builders::artifacts::InterpolationValue::from(
                    "content(\"artifact://unused.txt\")",
                ),
            )
            .build()
            .unwrap_err();
        assert!(err.to_string().contains("unused"), "{err}");
        assert!(err.to_string().contains("interpolation:"), "{err}");
    }

    #[test]
    fn land_builder_optional_output_collides_with_interp() {
        let err = LandBuilder::new()
            .land_cmd("cat {shared}")
            .output("shared?", output("artifact://shared.txt"))
            .interpolate(
                "shared",
                crate::builders::artifacts::InterpolationValue::from(
                    "content(\"artifact://shared.txt\")",
                ),
            )
            .build()
            .unwrap_err();
        assert!(err.to_string().contains("both outputs:"), "{err}");
    }

    #[test]
    fn land_builder_unused_key_in_clean_cmds_is_ok() {
        // Keys referenced only in clean_cmds must not be reported as unused.
        LandBuilder::new()
            .land_cmd("echo hi")
            .clean_cmd("cat {clean_input}")
            .interpolate(
                "clean_input",
                crate::builders::artifacts::InterpolationValue::from(
                    "content(\"artifact://clean.txt\")",
                ),
            )
            .build()
            .unwrap();
    }

    #[test]
    fn land_builder_unused_output_in_clean_cmds_is_ok() {
        // Output keys referenced only in clean_cmds must not be reported as unused.
        LandBuilder::new()
            .land_cmd("echo hi")
            .clean_cmd("cat {clean_out}")
            .output("clean_out", output("artifact://clean-out.txt"))
            .build()
            .unwrap();
    }

    #[test]
    fn land_builder_truly_unused_key_still_errors() {
        // A key that is in neither land_cmds nor clean_cmds must still error.
        let err = LandBuilder::new()
            .land_cmd("echo hi")
            .clean_cmd("echo bye")
            .interpolate(
                "unused",
                crate::builders::artifacts::InterpolationValue::from(
                    "content(\"artifact://unused.txt\")",
                ),
            )
            .build()
            .unwrap_err();
        assert!(err.to_string().contains("unused"), "{err}");
    }

    #[test]
    fn fill_builder_names_recurses_into_composites() {
        // Build a sequence with unnamed children — name-filling should
        // assign names at every depth.
        let def = DefinitionBuilder::new("demo", model("xai/grok-4"))
            .stage(
                SequenceBuilder::new("workflow")
                    .stage(ExecBuilder::new("").cmd("echo one").build().unwrap())
                    .stage(ExecBuilder::new("").cmd("echo two").build().unwrap())
                    .build()
                    .unwrap(),
            )
            .build()
            .unwrap();

        let seq = &def.stages[0];
        assert_eq!(seq.name(), "workflow");
        assert_eq!(seq.stage_type(), "sequence");
        let body = seq.body();
        assert_eq!(body.len(), 2);
        // Both unnamed exec children should get auto-filled names.
        assert_eq!(body[0].name(), "exec");
        assert_eq!(body[1].name(), "exec-2");
    }
}
