//! The typed stage tree.
//!
//! A parsed stage tree is a [`StageSpec`] — one variant per stage type,
//! with composites holding their fully parsed children. The tree is pure
//! data: nothing here touches a model, a worktree, or the network.

use std::collections::HashMap;

use indexmap::IndexMap;
use serde_json::{Map, Value};
use thiserror::Error;

use crate::definition::r#static::loader::{StageEntry, StageNode};
use crate::model_uri::ModelURI;
use crate::schemas::error::SchemaError;
use crate::stage_spec::agent::Agent;
use crate::stage_spec::composite::StageAttrs;
use crate::stage_spec::exec::Exec;
use crate::stage_spec::parallel::{ErrorPolicy, ForkSpec, JoinSpec};

/// Why a stage failed to parse.
#[derive(Error, Debug)]
pub enum StageError {
    /// A stage-level validation failure, already rendered for the operator.
    #[error("{0}")]
    Message(String),

    /// A failure from the shared schema layer (name filling).
    #[error(transparent)]
    Schema(#[from] SchemaError),
}

/// A parse failure is, at the definition level, a schema failure.
impl From<StageError> for SchemaError {
    fn from(err: StageError) -> Self {
        match err {
            StageError::Schema(source) => source,
            StageError::Message(message) => SchemaError::Generic(message),
        }
    }
}

/// One node of the parsed stage tree.
///
/// Leaf variants wrap the stage's own data plus the two things the tree adds:
/// the `skip_if_exists` guard and the stage's `model`. Composite variants
/// reuse the composite stage's parsed data and replace its raw
/// `Vec<serde_json::Value>` body with the fully parsed children.
#[derive(Debug, Clone, PartialEq)]
pub enum StageSpec {
    Agent {
        stage: Agent,
        skip_if_exists: String,
        model: Option<ModelURI>,
        task_models: Option<IndexMap<String, String>>,
    },
    Exec {
        stage: Exec,
        skip_if_exists: String,
        model: Option<ModelURI>,
        task_models: Option<IndexMap<String, String>>,
    },
    Sequence {
        attrs: StageAttrs,
        max_iterations: u32,
        interval: Option<f64>,
        model: Option<ModelURI>,
        task_models: Option<IndexMap<String, String>>,
        body: Vec<StageSpec>,
    },
    Parallel {
        attrs: StageAttrs,
        max_concurrent: Option<u32>,
        cancel_on_error: bool,
        error_policy: ErrorPolicy,
        model: Option<ModelURI>,
        task_models: Option<IndexMap<String, String>>,
        body: Vec<StageSpec>,
        fork: Option<ForkSpec>,
        join: Option<JoinSpec>,
    },
}

impl StageSpec {
    /// The stage's name — its identity in state, artifacts, and errors.
    pub fn name(&self) -> &str {
        match self {
            StageSpec::Agent { stage, .. } => &stage.name,
            StageSpec::Exec { stage, .. } => &stage.name,
            StageSpec::Sequence { attrs, .. } | StageSpec::Parallel { attrs, .. } => &attrs.name,
        }
    }

    /// The stage's type, as declared (`parallel` for a bare `parallel:` block).
    pub fn stage_type(&self) -> &str {
        match self {
            StageSpec::Agent { .. } => "agent",
            StageSpec::Exec { .. } => "exec",
            StageSpec::Sequence { attrs, .. } | StageSpec::Parallel { attrs, .. } => {
                &attrs.stage_type
            }
        }
    }

    /// The stage's own model, if it declared one.
    pub fn model(&self) -> Option<&ModelURI> {
        match self {
            StageSpec::Agent { model, .. }
            | StageSpec::Exec { model, .. }
            | StageSpec::Sequence { model, .. }
            | StageSpec::Parallel { model, .. } => model.as_ref(),
        }
    }

    /// The stage's own task-model overrides, if any.
    pub fn task_models(&self) -> Option<&IndexMap<String, String>> {
        match self {
            StageSpec::Agent { task_models, .. }
            | StageSpec::Exec { task_models, .. }
            | StageSpec::Sequence { task_models, .. }
            | StageSpec::Parallel { task_models, .. } => task_models.as_ref(),
        }
    }

    /// The artifact guard that makes the stage a conditional producer.
    pub fn skip_if_exists(&self) -> &str {
        match self {
            StageSpec::Agent { skip_if_exists, .. } | StageSpec::Exec { skip_if_exists, .. } => {
                skip_if_exists
            }
            StageSpec::Sequence { attrs, .. } | StageSpec::Parallel { attrs, .. } => {
                &attrs.skip_if_exists
            }
        }
    }

    /// Resolve this stage's own `outputs_map` to the artifact keys it
    /// produces.
    ///
    /// Mirrors the producer-collection logic in the definition loader:
    /// `{name}` and stage-option placeholders are substituted the same way
    /// the executor resolves them at runtime (see `prepare_agent` /
    /// `prepare_exec`), and plain output keys become `artifact://` URIs.
    /// Composite (`sequence` / `parallel`) stages recurse into their children.
    #[cfg(test)]
    pub(crate) fn produced_artifact_keys(&self) -> Vec<String> {
        let mut out = Vec::new();
        self.collect_produced_artifact_keys(&mut out);
        out
    }

    #[cfg(test)]
    fn collect_produced_artifact_keys(&self, out: &mut Vec<String>) {
        let (outputs_map, name, options) = match self {
            StageSpec::Agent { stage, .. } => {
                (&stage.outputs_map, stage.name.as_str(), &stage.options)
            }
            StageSpec::Exec { stage, .. } => {
                (&stage.outputs_map, stage.name.as_str(), &stage.options)
            }
            StageSpec::Sequence { body, .. } | StageSpec::Parallel { body, .. } => {
                for child in body {
                    child.collect_produced_artifact_keys(out);
                }
                return;
            }
        };
        // Resolve placeholders exactly as the executor does at run time:
        // stringified stage options plus the `{name}` framework substitution.
        // Without this, a definition like `outputs_map: {"out":
        // "artifact://{filename}"}` (with `options: {filename: report.txt}`)
        // would statically collect `artifact://{filename}` while the runtime
        // registers `artifact://report.txt`, so resume would misclassify the
        // resolved key as external/bootstrap data.
        let str_opts = crate::executor::vars::string_options(options);
        let mut extra = HashMap::new();
        extra.insert("name".to_string(), name.to_string());
        for (key, val) in outputs_map {
            let resolved_key =
                crate::executor::vars::substitute_vars(key, &str_opts, &extra, &HashMap::new());
            if val.starts_with("artifact://") {
                let resolved_val =
                    crate::executor::vars::substitute_vars(val, &str_opts, &extra, &HashMap::new());
                out.push(resolved_val);
            }
            if !resolved_key.ends_with('?') && !resolved_key.contains("://") {
                out.push(format!("artifact://{resolved_key}"));
            }
        }
    }

    /// The name of the first agent stage in this subtree carrying a native
    /// done-check, if any.
    pub fn native_check_stage(&self) -> Option<&str> {
        match self {
            StageSpec::Agent { stage, .. } => stage.done_check.is_some().then_some(&*stage.name),
            StageSpec::Exec { .. } => None,
            StageSpec::Sequence { body, .. } | StageSpec::Parallel { body, .. } => {
                body.iter().find_map(StageSpec::native_check_stage)
            }
        }
    }

    /// Copy native done-checks from a structurally identical `source` tree
    /// (for example, the original of a JSON round-trip) onto this one.
    ///
    /// Errors when the two trees differ in shape, so a check is never
    /// dropped or attached to the wrong stage.
    pub(crate) fn graft_done_checks(&mut self, source: &StageSpec) -> Result<(), String> {
        match (self, source) {
            (StageSpec::Agent { stage, .. }, StageSpec::Agent { stage: from, .. }) => {
                stage.done_check = from.done_check.clone();
                // A native builder stage must not be reclassified as DSL by the reload.
                let key = crate::stage_spec::constants::DSL_STAGE_KEY;
                if !from.options.contains_key(key) {
                    stage.options.remove(key);
                }
                Ok(())
            }
            (
                StageSpec::Sequence { body, .. } | StageSpec::Parallel { body, .. },
                StageSpec::Sequence { body: from, .. } | StageSpec::Parallel { body: from, .. },
            ) => {
                if body.len() != from.len() {
                    return Err("stage structure changed on reload".to_string());
                }
                for (child, source) in body.iter_mut().zip(from) {
                    child.graft_done_checks(source)?;
                }
                Ok(())
            }
            (StageSpec::Exec { .. }, StageSpec::Exec { .. }) => Ok(()),
            _ => Err("stage structure changed on reload".to_string()),
        }
    }

    /// The stage's children — empty for leaves.
    pub fn body(&self) -> &[StageSpec] {
        match self {
            StageSpec::Agent { .. } | StageSpec::Exec { .. } => &[],
            StageSpec::Sequence { body, .. } | StageSpec::Parallel { body, .. } => body,
        }
    }

    /// Build a [`StageEntry`] descriptor for the name-filling pass.
    pub(crate) fn to_stage_entry(&self) -> StageEntry {
        let name = self.name();
        StageEntry {
            name: if name.is_empty() {
                None
            } else {
                Some(name.to_string())
            },
            auto_name: None,
            stage_type: Some(self.stage_type().to_string()),
        }
    }

    /// Overwrite the stage's name.
    pub fn set_name(&mut self, name: String) {
        match self {
            StageSpec::Agent { stage, .. } => stage.name = name,
            StageSpec::Exec { stage, .. } => stage.name = name,
            StageSpec::Sequence { attrs, .. } | StageSpec::Parallel { attrs, .. } => {
                attrs.name = name
            }
        }
    }

    /// Serialize this stage (and its children, recursively) to a
    /// [`serde_json::Value`] matching the canonical expanded-JSON shape.
    pub fn to_json(&self) -> Value {
        match self {
            StageSpec::Agent {
                stage,
                skip_if_exists,
                model,
                task_models,
            } => agent_to_json(stage, skip_if_exists, model, task_models),
            StageSpec::Exec {
                stage,
                skip_if_exists,
                model,
                task_models,
            } => exec_to_json(stage, skip_if_exists, model, task_models),
            StageSpec::Sequence {
                attrs,
                max_iterations,
                interval,
                model,
                task_models,
                body,
            } => sequence_to_json(attrs, *max_iterations, *interval, model, task_models, body),
            StageSpec::Parallel {
                attrs,
                max_concurrent,
                cancel_on_error,
                error_policy,
                model,
                task_models,
                body,
                fork,
                join,
            } => parallel_to_json(
                attrs,
                *max_concurrent,
                *cancel_on_error,
                *error_policy,
                model,
                task_models,
                body,
                fork,
                join,
            ),
        }
    }

    /// Flatten this subtree into the schema layer's [`StageNode`] snapshot.
    ///
    /// The producer/consumer validators walk this form. Names are read from the
    /// typed tree, so auto-filled names of nested stages are visible to the
    /// validators — unlike a snapshot of the Markdown `.gremlin.md` expansion
    /// taken before name-filling updates the typed tree.
    pub(crate) fn to_stage_node(&self) -> StageNode {
        let (outputs_map, interpolation_map) = match self {
            StageSpec::Agent { stage, .. } => {
                (stage.outputs_map.clone(), stage.interpolation_map.clone())
            }
            StageSpec::Exec { stage, .. } => {
                (stage.outputs_map.clone(), stage.interpolation_map.clone())
            }
            StageSpec::Sequence { .. } | StageSpec::Parallel { .. } => {
                (HashMap::new(), HashMap::new())
            }
        };

        StageNode {
            name: self.name().to_string(),
            stage_type: self.stage_type().to_string(),
            is_loop: matches!(self, StageSpec::Sequence { max_iterations, .. } if *max_iterations > 1),
            outputs_map,
            interpolation_map,
            skip_if_exists: self.skip_if_exists().to_string(),
            body: self.body().iter().map(StageSpec::to_stage_node).collect(),
        }
    }
}

// ---------------------------------------------------------------------------
// Serialization helpers — build serde_json::Value trees
// ---------------------------------------------------------------------------

/// Omit keys whose value is an empty object, an empty array, a null, or
/// an empty string.
fn is_empty_value(value: &Value) -> bool {
    match value {
        Value::Null => true,
        Value::String(s) => s.is_empty(),
        Value::Array(seq) => seq.is_empty(),
        Value::Object(map) => map.is_empty(),
        _ => false,
    }
}

/// Insert `key` → `value` into `mapping` unless `value` is empty.
fn insert_if_nonempty(mapping: &mut Map<String, Value>, key: &str, value: Value) {
    if !is_empty_value(&value) {
        mapping.insert(key.to_string(), value);
    }
}

/// Insert `key` → `Value::String(value)` unless `value` is empty.
fn insert_str_if_nonempty(mapping: &mut Map<String, Value>, key: &str, value: &str) {
    if !value.is_empty() {
        mapping.insert(key.to_string(), Value::String(value.to_string()));
    }
}

/// Serialize a `HashMap<String, String>` to a JSON object, omitting empty.
fn string_map_to_json(map: &HashMap<String, String>) -> Value {
    if map.is_empty() {
        return Value::Object(Map::new());
    }
    let mut out = Map::with_capacity(map.len());
    for (k, v) in map {
        out.insert(k.clone(), Value::String(v.clone()));
    }
    Value::Object(out)
}

/// Convert `serde_json::Value` options to a JSON object, filtering out
/// framework-substituted keys (`cwd`) that the runtime injects.
fn options_to_json(options: &HashMap<String, serde_json::Value>) -> Value {
    // Filter out keys that the runtime injects at execution time — they're
    // not part of the user-visible definition. We intentionally do NOT filter
    // all FRAMEWORK_KEYS here: model is a valid user-facing option for agent
    // stages, and name is validated out by the builder.
    // Iterate directly to avoid an intermediate HashMap allocation.
    let mut out = Map::new();
    for (k, v) in options.iter().filter(|(k, _)| k.as_str() != "cwd") {
        if let Ok(json_val) = serde_json::to_value(v) {
            out.insert(k.clone(), json_val);
        }
    }
    Value::Object(out)
}

fn model_to_json(model: &Option<ModelURI>) -> Option<Value> {
    model.as_ref().map(|c| Value::String(c.to_string()))
}

fn task_models_to_json(task_models: &Option<IndexMap<String, String>>) -> Value {
    match task_models {
        Some(map) if !map.is_empty() => {
            let mut out = Map::with_capacity(map.len());
            for (k, v) in map {
                out.insert(k.clone(), Value::String(v.clone()));
            }
            Value::Object(out)
        }
        _ => Value::Object(Map::new()),
    }
}

fn insert_task_models(m: &mut Map<String, Value>, task_models: &Option<IndexMap<String, String>>) {
    insert_if_nonempty(m, "task-models", task_models_to_json(task_models));
}

fn agent_to_json(
    stage: &Agent,
    skip_if_exists: &str,
    model: &Option<ModelURI>,
    task_models: &Option<IndexMap<String, String>>,
) -> Value {
    let mut m = Map::new();
    insert_str_if_nonempty(&mut m, "skip_if_exists", skip_if_exists);
    m.insert("name".to_string(), Value::String(stage.name.clone()));
    m.insert("type".to_string(), Value::String("agent".to_string()));
    // prompt: omit if empty list (same as what the Markdown definition loader accepts)
    if !stage.prompts.is_empty() {
        let prompts: Vec<Value> = stage
            .prompts
            .iter()
            .map(|p| Value::String(p.clone()))
            .collect();
        m.insert("prompt".to_string(), Value::Array(prompts));
    }
    insert_if_nonempty(&mut m, "options", options_to_json(&stage.options));
    if let Some(crate::config::StageHooks::Definition(hooks)) = &stage.tool_hooks {
        m.insert(
            "hooks".to_string(),
            serde_json::to_value(hooks).expect("definition hooks serialize"),
        );
    }
    // Serialize interpolation as {inputs:, outputs:} nested object
    let interp_inputs = string_map_to_json(&stage.interpolation_map);
    let interp_outputs = string_map_to_json(&stage.outputs_map);
    if !is_empty_value(&interp_inputs) || !is_empty_value(&interp_outputs) {
        let mut interp_map = Map::new();
        if !is_empty_value(&interp_inputs) {
            interp_map.insert("inputs".to_string(), interp_inputs);
        }
        if !is_empty_value(&interp_outputs) {
            interp_map.insert("outputs".to_string(), interp_outputs);
        }
        m.insert("interpolation".to_string(), Value::Object(interp_map));
    }
    if let Some(model_val) = model_to_json(model) {
        m.insert("model".to_string(), model_val);
    }
    insert_task_models(&mut m, task_models);
    Value::Object(m)
}

fn exec_to_json(
    stage: &Exec,
    skip_if_exists: &str,
    model: &Option<ModelURI>,
    task_models: &Option<IndexMap<String, String>>,
) -> Value {
    let mut m = Map::new();
    insert_str_if_nonempty(&mut m, "skip_if_exists", skip_if_exists);
    m.insert("name".to_string(), Value::String(stage.name.clone()));
    m.insert("type".to_string(), Value::String("exec".to_string()));
    insert_if_nonempty(&mut m, "options", options_to_json(&stage.options));
    // Serialize interpolation as {inputs:, outputs:} nested object
    let interp_inputs = string_map_to_json(&stage.interpolation_map);
    let interp_outputs = string_map_to_json(&stage.outputs_map);
    if !is_empty_value(&interp_inputs) || !is_empty_value(&interp_outputs) {
        let mut interp_map = Map::new();
        if !is_empty_value(&interp_inputs) {
            interp_map.insert("inputs".to_string(), interp_inputs);
        }
        if !is_empty_value(&interp_outputs) {
            interp_map.insert("outputs".to_string(), interp_outputs);
        }
        m.insert("interpolation".to_string(), Value::Object(interp_map));
    }
    if let Some(model_val) = model_to_json(model) {
        m.insert("model".to_string(), model_val);
    }
    insert_task_models(&mut m, task_models);
    Value::Object(m)
}

fn sequence_to_json(
    attrs: &StageAttrs,
    max_iterations: u32,
    interval: Option<f64>,
    model: &Option<ModelURI>,
    task_models: &Option<IndexMap<String, String>>,
    body: &[StageSpec],
) -> Value {
    let mut m = Map::new();
    m.insert("name".to_string(), Value::String(attrs.name.clone()));
    m.insert("type".to_string(), Value::String("sequence".to_string()));
    if max_iterations > 1 {
        m.insert(
            "max-iterations".to_string(),
            Value::Number(serde_json::Number::from(max_iterations)),
        );
    }
    if let Some(interval_secs) = interval {
        m.insert(
            "interval".to_string(),
            serde_json::to_value(interval_secs).unwrap_or(Value::Null),
        );
    }
    if let Some(model_val) = model_to_json(model) {
        m.insert("model".to_string(), model_val);
    }
    insert_task_models(&mut m, task_models);
    insert_str_if_nonempty(&mut m, "skip_if_exists", &attrs.skip_if_exists);
    let children: Vec<Value> = body.iter().map(StageSpec::to_json).collect();
    m.insert("body".to_string(), Value::Array(children));
    Value::Object(m)
}

#[allow(clippy::too_many_arguments)]
fn parallel_to_json(
    attrs: &StageAttrs,
    max_concurrent: Option<u32>,
    cancel_on_error: bool,
    error_policy: ErrorPolicy,
    model: &Option<ModelURI>,
    task_models: &Option<IndexMap<String, String>>,
    body: &[StageSpec],
    fork: &Option<ForkSpec>,
    join: &Option<JoinSpec>,
) -> Value {
    let mut m = Map::new();
    m.insert("name".to_string(), Value::String(attrs.name.clone()));
    m.insert("type".to_string(), Value::String("parallel".to_string()));
    if let Some(mc) = max_concurrent {
        m.insert(
            "max_concurrent".to_string(),
            Value::Number(serde_json::Number::from(mc)),
        );
    }
    if cancel_on_error {
        m.insert("cancel_on_error".to_string(), Value::Bool(true));
    }
    if error_policy != ErrorPolicy::Any {
        m.insert(
            "error_policy".to_string(),
            Value::String(error_policy.as_str().to_string()),
        );
    }
    if let Some(model_val) = model_to_json(model) {
        m.insert("model".to_string(), model_val);
    }
    insert_task_models(&mut m, task_models);
    insert_str_if_nonempty(&mut m, "skip_if_exists", &attrs.skip_if_exists);
    if let Some(ref fork_spec) = fork {
        let cmds: Vec<Value> = fork_spec
            .cmds
            .iter()
            .map(|c| Value::String(c.clone()))
            .collect();
        let mut fork_map = Map::new();
        fork_map.insert("cmds".to_string(), Value::Array(cmds));
        m.insert("fork".to_string(), Value::Object(fork_map));
    }
    if let Some(ref join_spec) = join {
        let cmds: Vec<Value> = join_spec
            .cmds
            .iter()
            .map(|c| Value::String(c.clone()))
            .collect();
        let mut join_map = Map::new();
        join_map.insert("cmds".to_string(), Value::Array(cmds));
        m.insert("join".to_string(), Value::Object(join_map));
    }
    let children: Vec<Value> = body.iter().map(StageSpec::to_json).collect();
    m.insert("body".to_string(), Value::Array(children));
    Value::Object(m)
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;
    use crate::stage_spec::composite::StageAttrs;

    fn json_str(s: &str) -> serde_json::Value {
        serde_json::Value::String(s.to_string())
    }

    fn agent_spec(
        name: &str,
        options: HashMap<String, serde_json::Value>,
        outputs_map: HashMap<String, String>,
    ) -> StageSpec {
        StageSpec::Agent {
            skip_if_exists: String::new(),
            stage: Agent {
                name: name.to_string(),
                prompts: Vec::new(),
                options,
                interpolation_map: HashMap::new(),
                outputs_map,
                landscape: true,
                project_guidance: true,
                done_check: None,
                tool_hooks: None,
                retained_inputs: Vec::new(),
            },
            model: None,
            task_models: None,
        }
    }

    #[test]
    fn stage_node_is_loop_for_repeating_sequences() {
        let leaf = agent_spec("child", HashMap::new(), HashMap::new());

        for max_iterations in [2, u32::MAX] {
            let spec = StageSpec::Sequence {
                attrs: StageAttrs::new("wrap".to_string()),
                max_iterations,
                interval: None,
                model: None,
                task_models: None,
                body: vec![leaf.clone()],
            };
            let node = spec.to_stage_node();
            assert!(node.is_loop);
        }
    }

    #[test]
    fn produced_artifact_keys_resolves_option_placeholders() {
        // The motivating bug: an output URI templated with an option value
        // must resolve the same way the executor does at run time.
        let options = HashMap::from([("filename".to_string(), json_str("report.txt"))]);
        let outputs_map = HashMap::from([("out".to_string(), "artifact://{filename}".to_string())]);
        let keys = agent_spec("build", options, outputs_map).produced_artifact_keys();
        assert!(keys.contains(&"artifact://report.txt".to_string()));
        assert!(!keys.contains(&"artifact://{filename}".to_string()));
    }

    #[test]
    fn produced_artifact_keys_resolves_name_placeholder() {
        let outputs_map =
            HashMap::from([("out".to_string(), "artifact://{name}/done".to_string())]);
        let keys = agent_spec("build", HashMap::new(), outputs_map).produced_artifact_keys();
        assert!(keys.contains(&"artifact://build/done".to_string()));
    }

    #[test]
    fn produced_artifact_keys_promotes_plain_keys() {
        let outputs_map = HashMap::from([("plan".to_string(), "plan".to_string())]);
        let keys = agent_spec("build", HashMap::new(), outputs_map).produced_artifact_keys();
        assert!(keys.contains(&"artifact://plan".to_string()));
    }

    #[test]
    fn produced_artifact_keys_recurses_into_composites() {
        let child = agent_spec(
            "child",
            HashMap::from([("file".to_string(), json_str("child.md"))]),
            HashMap::from([("out".to_string(), "artifact://{file}".to_string())]),
        );
        let spec = StageSpec::Sequence {
            attrs: StageAttrs::new("wrap".to_string()),
            max_iterations: 1,
            interval: None,
            model: None,
            task_models: None,
            body: vec![child],
        };
        let keys = spec.produced_artifact_keys();
        assert!(keys.contains(&"artifact://child.md".to_string()));
    }
}
