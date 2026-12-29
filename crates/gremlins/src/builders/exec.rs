//! Builder for [`StageSpec::Exec`].

use std::collections::HashMap;

use indexmap::IndexMap;

use super::{validate_stage_keys, StageOptions};
use crate::builders::artifacts::{InterpolationValue, OutputTarget};
use crate::model_uri::ModelURI;
use crate::schemas::error::SchemaError;
use crate::stage_spec::exec::Exec;
use crate::stage_spec::node::StageSpec;

/// Build an [`Exec`] stage.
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
/// let stage = ExecBuilder::new("run")
///     .cmd("cat {plan}")
///     .interpolate("plan", content("artifact://plan.md"))
///     .build();
/// ```
#[derive(Debug, Clone)]
pub struct ExecBuilder {
    name: String,
    skip_if_exists: String,
    options: HashMap<String, serde_json::Value>,
    interpolation_map: HashMap<String, String>,
    outputs_map: HashMap<String, String>,
    model: Option<ModelURI>,
    task_models: Option<IndexMap<String, String>>,
}

impl ExecBuilder {
    /// Start building an exec stage with the given name.
    pub fn new(name: impl Into<String>) -> Self {
        ExecBuilder {
            name: name.into(),
            skip_if_exists: String::new(),
            options: HashMap::new(),
            interpolation_map: HashMap::new(),
            outputs_map: HashMap::new(),
            model: None,
            task_models: None,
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

    /// Append a command.
    pub fn cmd(mut self, cmd: impl Into<String>) -> Self {
        let cmds = self
            .options
            .entry("cmds".to_string())
            .or_insert_with(|| serde_json::json!([]));
        if let Some(arr) = cmds.as_array_mut() {
            arr.push(serde_json::Value::String(cmd.into()));
        }
        self
    }

    /// Append many commands.
    pub fn cmds(mut self, cmds: Vec<String>) -> Self {
        let arr = self
            .options
            .entry("cmds".to_string())
            .or_insert_with(|| serde_json::json!([]));
        if let Some(existing) = arr.as_array_mut() {
            for c in cmds {
                existing.push(serde_json::Value::String(c));
            }
        }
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

    /// Consume the builder and produce a [`StageSpec::Exec`].
    pub fn build(self) -> Result<StageSpec, SchemaError> {
        let name = self.name.clone();
        crate::definition::r#static::loader::validate_stage_name(&name)?;

        crate::artifacts::resolve::validate_interpolation_map(&self.interpolation_map, &name)
            .map_err(|msg| SchemaError::Stage {
                name: name.clone(),
                msg,
            })?;

        let text = self
            .options
            .get("cmds")
            .and_then(|v| v.as_array())
            .into_iter()
            .flatten()
            .filter_map(|v| v.as_str())
            .collect::<Vec<_>>()
            .join("\n");
        validate_stage_keys(
            &name,
            StageOptions::Exec(&self.options),
            &self.interpolation_map,
            &self.outputs_map,
            &text,
        )?;

        let stage = Exec {
            name,
            options: self.options,
            interpolation_map: self.interpolation_map,
            outputs_map: self.outputs_map,
        };
        Ok(StageSpec::Exec {
            skip_if_exists: self.skip_if_exists,
            stage,
            model: self.model,
            task_models: self.task_models,
        })
    }
}
