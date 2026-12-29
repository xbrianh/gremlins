//! Builder API for constructing [`GremlinDefinition`] and stage trees
//! ergonomically from Rust code.
//!
//! # Quick start
//!
//! ```ignore
//! use gremlins::builders::*;
//!
//! let def = DefinitionBuilder::new("demo", "xai/grok-4")
//!     .stage(
//!         AgentBuilder::new("plan")
//!             .prompt("write the plan to {plan}")
//!             .output("plan", output("artifact://plan.md"))
//!             .build()
//!             .unwrap(),
//!     )
//!     .stage(
//!         ExecBuilder::new("run")
//!             .cmd("cat {plan}")
//!             .interpolate("plan", content("artifact://plan.md"))
//!             .build()
//!             .unwrap(),
//!     )
//!     .build()
//!     .unwrap();
//! ```

/// Check for a runtime `{KEY}` reference, excluding shell `${KEY}` references.
/// Runtime references accept either hyphens or underscores in key names.
pub(crate) fn key_referenced_in_text(key: &str, text: &str) -> bool {
    use crate::interpolation::{placeholder_keys, resolve_key};

    let name = key.to_owned();
    placeholder_keys(text).any(|key| resolve_key(key, std::iter::once(&name)).is_some())
}

enum StageOptions<'a> {
    Agent(&'a std::collections::HashMap<String, serde_json::Value>),
    Exec(&'a std::collections::HashMap<String, serde_json::Value>),
}

fn validate_stage_keys(
    name: &str,
    options: StageOptions<'_>,
    interpolation_map: &std::collections::HashMap<String, String>,
    outputs_map: &std::collections::HashMap<String, String>,
    text: &str,
) -> Result<(), crate::schemas::error::SchemaError> {
    use crate::schemas::error::SchemaError;
    use crate::stage_spec::constants::FRAMEWORK_KEYS;

    let error = |msg| SchemaError::Stage {
        name: name.to_owned(),
        msg,
    };
    let map = match &options {
        StageOptions::Agent(map) | StageOptions::Exec(map) => map,
    };
    for key in map.keys() {
        if FRAMEWORK_KEYS.contains(key.as_str())
            && !(key == "model" && matches!(options, StageOptions::Agent(_)))
        {
            return Err(error(format!(
                "option key {key:?} collides with framework substitution variable"
            )));
        }
    }
    let output_keys: std::collections::HashSet<_> = outputs_map
        .keys()
        .filter(|key| !key.contains('{'))
        .map(|key| key.strip_suffix('?').unwrap_or(key))
        .collect();
    for key in interpolation_map.keys().filter(|key| !key.contains('{')) {
        if output_keys.contains(key.as_str()) {
            return Err(error(format!(
                "key {key:?} declared in both outputs: and interpolation: — a stage cannot both produce and consume the same key"
            )));
        }
    }
    for (kind, keys) in [
        ("interpolation", interpolation_map.keys()),
        ("outputs", outputs_map.keys()),
    ] {
        for key in keys.filter(|key| !key.contains('{')) {
            let reference = if kind == "outputs" {
                key.strip_suffix('?').unwrap_or(key)
            } else {
                key
            };
            if !key_referenced_in_text(reference, text) {
                return Err(error(format!(
                    "key {key:?} declared in {kind}: is not referenced in any prompt or command"
                )));
            }
        }
    }
    Ok(())
}

pub mod agent;
pub mod artifacts;
pub mod composite;
pub mod definition;
pub mod exec;
// Re-export everything at the module root
pub use crate::stage_spec::done_check::{DoneCheck, DoneContext, DoneOutput, DoneVerdict};
pub use agent::AgentBuilder;
pub use artifacts::{content, output, InterpolationValue, OutputTarget};
pub use composite::{ParallelBuilder, SequenceBuilder};
pub use definition::{BootstrapBuilder, DefinitionBuilder, LandBuilder};
pub use exec::ExecBuilder;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn stage_keys_validate_references_and_framework_collisions() {
        for (option, input, output_key, text, diagnostic) in [
            (
                "cwd",
                "",
                "",
                "work",
                Some("framework substitution variable"),
            ),
            (
                "name",
                "",
                "",
                "work",
                Some("framework substitution variable"),
            ),
            (
                "model",
                "",
                "",
                "work",
                Some("framework substitution variable"),
            ),
            ("", "shared", "shared?", "{shared}", Some("both outputs:")),
            ("", "unused", "", "work", Some("interpolation:")),
            ("", "", "unused", "work", Some("outputs:")),
            ("", "", "unused", "${unused}", Some("outputs:")),
            ("", "child_plan", "result?", "{child-plan} {result}", None),
            ("", "{name}_input", "{name}_output", "work", None),
        ] {
            let mut builder = ExecBuilder::new("run").cmd(text);
            if !option.is_empty() {
                builder = builder.option(option, "value");
            }
            if !input.is_empty() {
                builder = builder.interpolate(input, content("artifact://input.txt"));
            }
            if !output_key.is_empty() {
                builder = builder.output(output_key, output("artifact://output.txt"));
            }
            match (builder.build(), diagnostic) {
                (Ok(_), None) => {}
                (Err(error), Some(diagnostic)) => {
                    assert!(error.to_string().contains(diagnostic), "{error}")
                }
                (result, diagnostic) => {
                    panic!("unexpected validation result {result:?}; expected {diagnostic:?}")
                }
            }
        }
    }
}
