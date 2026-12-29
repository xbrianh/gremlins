//! Builder for [`StageSpec::Agent`].

use std::collections::HashMap;

use indexmap::IndexMap;

use super::{validate_stage_keys, StageOptions};
use crate::builders::artifacts::{InterpolationValue, OutputTarget};
use crate::model_uri::ModelURI;
use crate::schemas::error::SchemaError;
use crate::stage_spec::agent::Agent;
use crate::stage_spec::done_check::{DoneCheck, DoneContext, DoneVerdict};
use crate::stage_spec::node::StageSpec;

/// Build an [`Agent`] stage.
///
/// Every setter consumes `self` and returns `Self`.  `build()` returns
/// `Result` and may fail on validation errors (interpolation syntax,
/// framework key collisions).
///
/// # Example
///
/// ```ignore
/// use gremlins::builders::*;
///
/// let stage = AgentBuilder::new("plan")
///     .prompt("write the plan to {plan}")
///     .output("plan", output("artifact://plan.md"))
///     .build();
/// ```
#[derive(Debug, Clone)]
pub struct AgentBuilder {
    name: String,
    skip_if_exists: String,
    prompts: Vec<String>,
    options: HashMap<String, serde_json::Value>,
    interpolation_map: HashMap<String, String>,
    outputs_map: HashMap<String, String>,
    model: Option<ModelURI>,
    task_models: Option<IndexMap<String, String>>,
    done_check: Option<DoneCheck>,
    hooks: Option<crate::config::StageHooks>,
    dsl_stage: bool,
}

impl AgentBuilder {
    /// Start building an agent stage with the given name.
    pub fn new(name: impl Into<String>) -> Self {
        AgentBuilder {
            name: name.into(),
            skip_if_exists: String::new(),
            prompts: Vec::new(),
            options: HashMap::new(),
            interpolation_map: HashMap::new(),
            outputs_map: HashMap::new(),
            model: None,
            task_models: None,
            done_check: None,
            hooks: None,
            dsl_stage: false,
        }
    }

    /// Set the artifact guard.
    pub fn skip_if_exists(mut self, uri: impl Into<String>) -> Self {
        self.skip_if_exists = uri.into();
        self
    }

    /// Set the stage name.
    pub fn name(mut self, name: impl Into<String>) -> Self {
        self.name = name.into();
        self
    }

    /// Append a prompt string.
    pub fn prompt(mut self, prompt: impl Into<String>) -> Self {
        self.prompts.push(prompt.into());
        self
    }

    /// Replace all prompts.
    pub fn prompts(mut self, prompts: Vec<String>) -> Self {
        self.prompts = prompts;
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

    /// Replace all options.
    pub fn options(mut self, options: HashMap<String, serde_json::Value>) -> Self {
        self.options = options;
        self
    }

    /// Set the stage's own model spec.
    pub fn model(mut self, model: ModelURI) -> Self {
        self.model = Some(model);
        self
    }

    /// Set the stage's own task-model overrides.
    pub fn task_models(mut self, task_models: IndexMap<String, String>) -> Self {
        self.task_models = Some(task_models);
        self
    }

    pub(crate) fn dsl_stage(mut self, dsl_stage: bool) -> Self {
        self.dsl_stage = dsl_stage;
        self
    }

    /// Attach stage tool hooks.
    pub(crate) fn hooks(mut self, hooks: crate::config::StageHooks) -> Self {
        self.hooks = Some(hooks);
        self
    }

    /// Attach a native async assessor of the agent's proposed `Done`.
    ///
    /// On every standalone top-level `Done`, required outputs are checked
    /// first; only when they are all present is `check` invoked with the
    /// proposed summary, working directory, required outputs and a
    /// cancellation signal. [`DoneVerdict::Accept`] completes the stage;
    /// [`DoneVerdict::Retry`] returns the diagnostic to the same model
    /// conversation (consuming one artifact reminder; once the reminder
    /// budget is spent the `Done` falls through to completion);
    /// [`DoneVerdict::Error`] fails the run. The function must be reusable
    /// (`Fn`) and lives only in this process: a definition holding it cannot
    /// be serialized or launched from a persisted snapshot.
    ///
    /// ```ignore
    /// let stage = AgentBuilder::new("plan")
    ///     .prompt("write the plan to {plan}")
    ///     .output("plan", output("artifact://plan.md"))
    ///     .done_check(|ctx| async move {
    ///         if ctx.summary.is_empty() {
    ///             DoneVerdict::Retry("summarize your work".into())
    ///         } else {
    ///             DoneVerdict::Accept
    ///         }
    ///     })
    ///     .build()?;
    /// ```
    pub fn done_check<F, Fut>(mut self, check: F) -> Self
    where
        F: Fn(DoneContext) -> Fut + Send + Sync + 'static,
        Fut: std::future::Future<Output = DoneVerdict> + Send + 'static,
    {
        self.done_check = Some(DoneCheck::new(check));
        self
    }

    /// Consume the builder and produce a [`StageSpec::Agent`].
    pub fn build(self) -> Result<StageSpec, SchemaError> {
        let name = self.name.clone();
        crate::definition::r#static::loader::validate_stage_name(&name)?;

        crate::artifacts::resolve::validate_interpolation_map(&self.interpolation_map, &name)
            .map_err(|msg| SchemaError::Stage {
                name: name.clone(),
                msg,
            })?;

        let mut text = self.prompts.join("\n");
        if let Some(check) = self.options.get("done_check").and_then(|v| v.as_str()) {
            text.push('\n');
            text.push_str(check);
        }
        validate_stage_keys(
            &name,
            StageOptions::Agent(&self.options),
            &self.interpolation_map,
            &self.outputs_map,
            &text,
        )?;

        let stage = Agent {
            name,
            prompts: self.prompts,
            options: self.options,
            interpolation_map: self.interpolation_map,
            outputs_map: self.outputs_map,
            project_guidance: true,
            dsl_stage: self.dsl_stage,
            done_check: self.done_check,
            tool_hooks: self.hooks,
            retained_inputs: Vec::new(),
        };
        Ok(StageSpec::Agent {
            skip_if_exists: self.skip_if_exists,
            stage,
            model: self.model,
            task_models: self.task_models,
        })
    }
}
