//! Builders for composite stages: [`SequenceBuilder`], [`ParallelBuilder`].

use indexmap::IndexMap;

use crate::clients::client::ModelURI;
use crate::schemas::error::SchemaError;
use crate::stage_spec::composite::StageAttrs;
use crate::stage_spec::node::StageSpec;
use crate::stage_spec::parallel::{validate_child_names, ErrorPolicy, ForkSpec, JoinSpec};

// ---------------------------------------------------------------------------
// SequenceBuilder
// ---------------------------------------------------------------------------

/// Build a [`StageSpec::Sequence`].
///
/// # Example
///
/// ```ignore
/// use gremlins::builders::*;
///
/// let seq = SequenceBuilder::new("workflow")
///     .stage(ExecBuilder::new("step-a").cmd("echo a").build().unwrap())
///     .stage(ExecBuilder::new("step-b").cmd("echo b").build().unwrap())
///     .build();
/// ```
#[derive(Debug, Clone)]
pub struct SequenceBuilder {
    name: String,
    body: Vec<StageSpec>,
    skip_if_exists: String,
    model: Option<ModelURI>,
    task_models: Option<IndexMap<String, String>>,
    max_iterations: u32,
    interval: Option<f64>,
}

impl SequenceBuilder {
    /// Start building a sequence with the given name.
    pub fn new(name: impl Into<String>) -> Self {
        SequenceBuilder {
            name: name.into(),
            body: Vec::new(),
            skip_if_exists: String::new(),
            model: None,
            task_models: None,
            max_iterations: 1,
            interval: None,
        }
    }

    /// Set the stage name.
    pub fn name(mut self, name: impl Into<String>) -> Self {
        self.name = name.into();
        self
    }

    /// Append a child stage.
    pub fn stage(mut self, stage: StageSpec) -> Self {
        self.body.push(stage);
        self
    }

    /// Append many child stages.
    pub fn stages(mut self, stages: Vec<StageSpec>) -> Self {
        self.body.extend(stages);
        self
    }

    /// Set the `skip_if_exists` artifact guard.
    pub fn skip_if_exists(mut self, uri: impl Into<String>) -> Self {
        self.skip_if_exists = uri.into();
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

    /// Set the maximum number of iterations.
    pub fn max_iterations(mut self, n: u32) -> Self {
        self.max_iterations = n;
        self
    }

    /// Set the interval between iterations (in seconds).
    pub fn interval(mut self, seconds: f64) -> Self {
        self.interval = Some(seconds);
        self
    }

    /// Consume the builder and produce a [`StageSpec::Sequence`].
    pub fn build(mut self) -> Result<StageSpec, SchemaError> {
        let name = self.name.clone();
        crate::definition::r#static::loader::validate_stage_name(&name)?;

        if self.body.is_empty() {
            return Err(SchemaError::Stage {
                name,
                msg: "'body' must not be empty".to_string(),
            });
        }

        if self.max_iterations < 1 {
            return Err(SchemaError::Stage {
                name: self.name.clone(),
                msg: format!("max_iterations must be >= 1, got {}", self.max_iterations),
            });
        }

        if self.max_iterations > 1 && name.contains('~') {
            return Err(SchemaError::Stage {
                name,
                msg: "repeating sequence names must not contain the loop scope separator '~'"
                    .into(),
            });
        }

        // Fill names for unnamed children (same as the JSON path).
        crate::builders::definition::fill_builder_names(&mut self.body)?;

        let mut attrs = StageAttrs::new(self.name);
        attrs.stage_type = "sequence".to_string();
        attrs.skip_if_exists = self.skip_if_exists;
        attrs.model_explicit = self.model.is_some();
        Ok(StageSpec::Sequence {
            attrs,
            max_iterations: self.max_iterations,
            interval: self.interval,
            model: self.model,
            task_models: self.task_models,
            body: self.body,
        })
    }
}

// ---------------------------------------------------------------------------
// ParallelBuilder
// ---------------------------------------------------------------------------

/// Build a [`StageSpec::Parallel`].
///
/// # Example
///
/// ```ignore
/// use gremlins::builders::*;
///
/// let par = ParallelBuilder::new("reviews")
///     .stage(AgentBuilder::new("review-one").prompt("review").build().unwrap())
///     .stage(AgentBuilder::new("review-two").prompt("review").build().unwrap())
///     .max_concurrent(2)
///     .build();
/// ```
#[derive(Debug, Clone)]
pub struct ParallelBuilder {
    name: String,
    body: Vec<StageSpec>,
    max_concurrent: Option<u32>,
    cancel_on_error: bool,
    error_policy: ErrorPolicy,
    skip_if_exists: String,
    model: Option<ModelURI>,
    task_models: Option<IndexMap<String, String>>,
    fork: Option<ForkSpec>,
    join: Option<JoinSpec>,
}

impl ParallelBuilder {
    /// Start building a parallel group with a nonempty ASCII alphanumeric,
    /// `-` or `_` component name.
    pub fn new(name: impl Into<String>) -> Self {
        ParallelBuilder {
            name: name.into(),
            body: Vec::new(),
            max_concurrent: None,
            cancel_on_error: false,
            error_policy: ErrorPolicy::Any,
            skip_if_exists: String::new(),
            model: None,
            task_models: None,
            fork: None,
            join: None,
        }
    }

    /// Set the stage name.
    pub fn name(mut self, name: impl Into<String>) -> Self {
        self.name = name.into();
        self
    }

    /// Append a child stage.
    pub fn stage(mut self, stage: StageSpec) -> Self {
        self.body.push(stage);
        self
    }

    /// Append many child stages.
    pub fn stages(mut self, stages: Vec<StageSpec>) -> Self {
        self.body.extend(stages);
        self
    }

    /// Set the maximum number of concurrent children.
    pub fn max_concurrent(mut self, n: u32) -> Self {
        self.max_concurrent = Some(n);
        self
    }

    /// Whether to cancel siblings on the first child error.
    pub fn cancel_on_error(mut self, cancel: bool) -> Self {
        self.cancel_on_error = cancel;
        self
    }

    /// Set the error policy (`any` or `all`).
    pub fn error_policy(mut self, policy: ErrorPolicy) -> Self {
        self.error_policy = policy;
        self
    }

    /// Set the `skip_if_exists` artifact guard.
    pub fn skip_if_exists(mut self, uri: impl Into<String>) -> Self {
        self.skip_if_exists = uri.into();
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

    /// Set fork commands to run when forking a child worktree.
    pub fn fork(mut self, cmds: Vec<String>) -> Self {
        self.fork = Some(ForkSpec::new(cmds));
        self
    }

    /// Set join commands to run after a child completes.
    pub fn join(mut self, cmds: Vec<String>) -> Self {
        self.join = Some(JoinSpec::new(cmds));
        self
    }

    /// Consume the builder and produce a [`StageSpec::Parallel`].
    pub fn build(mut self) -> Result<StageSpec, SchemaError> {
        let name = self.name.clone();

        // Reject max_concurrent(0) — definition validation rejects it, and the executor
        // silently treats zero as unlimited.
        if self.max_concurrent == Some(0) {
            return Err(SchemaError::Stage {
                name: name.clone(),
                msg: "max_concurrent must be >= 1, got 0".to_string(),
            });
        }

        // Reject nested parallel children.
        for child in &self.body {
            if child.stage_type() == "parallel" {
                return Err(SchemaError::Stage {
                    name: name.clone(),
                    msg: format!("nested parallel groups are not allowed (stage {name:?})"),
                });
            }
        }

        // Fill names for unnamed children before validating them.
        crate::builders::definition::fill_builder_names(&mut self.body)?;

        // Validate group and child names.
        let child_names: Vec<String> = self.body.iter().map(|c| c.name().to_string()).collect();
        validate_child_names(&name, &child_names).map_err(|msg| SchemaError::Stage {
            name: name.clone(),
            msg,
        })?;

        let mut attrs = StageAttrs::new(self.name);
        attrs.stage_type = "parallel".to_string();
        attrs.skip_if_exists = self.skip_if_exists;
        attrs.model_explicit = self.model.is_some();
        Ok(StageSpec::Parallel {
            attrs,
            max_concurrent: self.max_concurrent,
            cancel_on_error: self.cancel_on_error,
            error_policy: self.error_policy,
            model: self.model,
            task_models: self.task_models,
            body: self.body,
            fork: self.fork,
            join: self.join,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::builders::exec::ExecBuilder;

    #[test]
    fn parallel_builder_validates_group_names() {
        for name in ["", "a.b", "a:b", "a/b", "a\\b", "a b", "café"] {
            let err = ParallelBuilder::new(name)
                .stage(ExecBuilder::new("child").cmd("true").build().unwrap())
                .build()
                .unwrap_err();
            assert!(
                err.to_string().contains("parallel group name"),
                "{name:?}: {err}"
            );
        }
        assert!(ParallelBuilder::new("Group_1-A")
            .stage(ExecBuilder::new("child").cmd("true").build().unwrap())
            .build()
            .is_ok());
    }

    #[test]
    fn parallel_builder_validates_overridden_group_name() {
        assert!(ParallelBuilder::new("valid")
            .name("invalid.name")
            .build()
            .is_err());
    }
}
