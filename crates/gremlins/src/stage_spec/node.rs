//! The typed stage tree.
//!
//! A parsed stage tree is a [`StageSpec`] — one variant per stage type,
//! with composites holding their fully parsed children. The tree is pure
//! data: nothing here touches a model, a worktree, or the network.

use std::collections::HashMap;

use indexmap::IndexMap;
use serde_json::{Map, Value};

use crate::definition::r#static::loader::{StageEntry, StageNode};
use crate::model_uri::ModelURI;
use crate::stage_spec::agent::Agent;
use crate::stage_spec::composite::StageAttrs;
use crate::stage_spec::exec::Exec;
use crate::stage_spec::parallel::{ErrorPolicy, ForkSpec, JoinSpec};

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

/// Serialize a string map to a JSON object.
fn string_map_to_json(map: &HashMap<String, String>) -> Value {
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
    let mut out = Map::new();
    for (k, v) in options.iter().filter(|(k, _)| k.as_str() != "cwd") {
        out.insert(k.clone(), v.clone());
    }
    Value::Object(out)
}

fn model_to_json(model: &Option<ModelURI>) -> Option<Value> {
    model.as_ref().map(|c| Value::String(c.to_string()))
}

fn insert_models(
    mapping: &mut Map<String, Value>,
    model: &Option<ModelURI>,
    task_models: &Option<IndexMap<String, String>>,
) {
    if let Some(model) = model_to_json(model) {
        mapping.insert("model".to_string(), model);
    }
    insert_if_nonempty(
        mapping,
        "task-models",
        serde_json::to_value(task_models).expect("task models serialize"),
    );
}

fn interpolation_to_json(
    interpolation_map: &HashMap<String, String>,
    outputs_map: &HashMap<String, String>,
) -> Value {
    let mut mapping = Map::new();
    insert_if_nonempty(
        &mut mapping,
        "inputs",
        string_map_to_json(interpolation_map),
    );
    insert_if_nonempty(&mut mapping, "outputs", string_map_to_json(outputs_map));
    Value::Object(mapping)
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
    m.insert("dsl_stage".to_string(), Value::Bool(stage.dsl_stage));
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
    insert_if_nonempty(
        &mut m,
        "interpolation",
        interpolation_to_json(&stage.interpolation_map, &stage.outputs_map),
    );
    insert_models(&mut m, model, task_models);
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
    insert_if_nonempty(
        &mut m,
        "interpolation",
        interpolation_to_json(&stage.interpolation_map, &stage.outputs_map),
    );
    insert_models(&mut m, model, task_models);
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
    insert_models(&mut m, model, task_models);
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
    insert_models(&mut m, model, task_models);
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
                project_guidance: true,
                dsl_stage: false,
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
}
