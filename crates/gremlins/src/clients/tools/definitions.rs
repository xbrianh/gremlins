use rig_core::completion::message::ToolName;
use rig_core::completion::ToolDefinition;

use crate::tool_catalog::{ToolSpec, TOOL_SPECS};

use super::runtime::AgentLoopRuntime;
use super::tool_specs::{MAX_CONCURRENT_TOOLS, TASK_MAX_PER_TURN};

/// Build the JSON-schema `parameters` object for a tool from its [`ToolSpec`].
/// Field names, descriptions and the `required` set all come from the table;
/// Edit's nested `edits` item schema and Task's `kind` enum are bespoke;
/// Background flags are advertised only with their respective job tables.
fn tool_parameters(
    spec: &ToolSpec,
    background_available: bool,
    task_background_available: bool,
    named_task_models: bool,
) -> serde_json::Value {
    let mut properties = serde_json::Map::new();
    for field in spec.fields {
        if spec.name == "Bash" && field.name == "run_in_background" && !background_available {
            continue;
        }
        if spec.name == "Task" && field.name == "run_in_background" && !task_background_available {
            continue;
        }
        if spec.name == "Task" && field.name == "model" && !named_task_models {
            continue;
        }
        let value = match (spec.name, field.name) {
            ("Edit", "edits") => serde_json::json!({
                "type": "array",
                "minItems": 1,
                "items": {
                    "type": "object",
                    "properties": {
                        "old_string": {
                            "type": "string",
                            "description": "Exact text to replace — must be unique in the file (or unique within start_line/end_line scope)"
                        },
                        "new_string": {
                            "type": "string",
                            "description": "Replacement text"
                        },
                        "start_line": {
                            "type": "integer",
                            "description": "When old_string appears multiple times, scope the search to start at this 1-based line (inclusive; clamps to EOF if beyond last line)"
                        },
                        "end_line": {
                            "type": "integer",
                            "description": "When old_string appears multiple times, scope the search to end at this 1-based line (inclusive; clamps to EOF if beyond last line)"
                        }
                    },
                    "additionalProperties": false,
                    "required": ["old_string", "new_string"]
                }            }),
            ("Task", "kind") => serde_json::json!({
                "type": "string",
                "enum": crate::task_kind::TaskKind::ALL
                    .iter()
                    .map(|kind| serde_json::Value::String(kind.as_str().to_string()))
                    .collect::<Vec<_>>(),
                "description": field.description
            }),
            _ => serde_json::json!({
                "type": field.ty,
                "description": field.description
            }),
        };
        properties.insert(field.name.to_string(), value);
    }
    let required: Vec<&str> = spec
        .fields
        .iter()
        .filter(|f| f.required)
        .map(|f| f.name)
        .collect();
    serde_json::json!({
        "type": "object",
        "properties": properties,
        "required": required,
        "additionalProperties": false
    })
}

impl AgentLoopRuntime {
    pub(crate) fn tool_definitions(&self, named_task_models: bool) -> Vec<ToolDefinition> {
        definitions_for_policy(
            &self.policy,
            self.command_context.jobs.is_some(),
            self.task_jobs.is_some(),
            named_task_models,
        )
    }
}

pub(super) fn definitions_for_policy(
    policy: &super::runtime::ToolPolicy,
    background_available: bool,
    task_background_available: bool,
    named_task_models: bool,
) -> Vec<ToolDefinition> {
    let mut all = Vec::new();
    for spec in TOOL_SPECS {
        if !policy.available(spec, task_background_available) {
            continue;
        }
        let description = spec
            .description
            .replace("{TASK_MAX_PER_TURN}", &TASK_MAX_PER_TURN.to_string())
            .replace("{MAX_CONCURRENT_TOOLS}", &MAX_CONCURRENT_TOOLS.to_string());
        all.push(ToolDefinition {
            name: ToolName::new(spec.name.to_string()).expect("tool name must not be empty"),
            description,
            parameters: tool_parameters(
                spec,
                background_available,
                task_background_available,
                named_task_models,
            ),
            annotations: Default::default(),
        });
    }
    all
}
