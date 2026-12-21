use std::collections::HashMap;

use super::done_check::DoneCheck;

// ---------------------------------------------------------------------------
// Agent struct
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, PartialEq)]
pub struct Agent {
    pub name: String,
    pub prompts: Vec<String>,
    /// Already-rendered instructions delivered with these prompts, never interpolated.
    pub(crate) retained_inputs: Vec<crate::clients::conversation::RetainedContent>,
    pub options: HashMap<String, serde_json::Value>,
    pub interpolation_map: HashMap<String, String>,
    pub outputs_map: HashMap<String, String>,
    /// Whether the executor offers the `Landscape` tool to this stage.
    /// Defaults to `true`. The tool is registry-backed and contributes
    /// nothing to the system prompt.
    pub landscape: bool,
    /// Whether to load root project guidance for this stage. Never serialized.
    pub project_guidance: bool,
    /// Native in-process assessor of a proposed `Done`. Never serialized.
    pub done_check: Option<DoneCheck>,
    /// Tool hooks captured for this chat turn.
    pub(crate) tool_hooks: Option<crate::config::StageHooks>,
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn agent_struct_fields() {
        let agent = Agent {
            name: "test-agent".to_string(),
            prompts: vec!["hi".to_string()],
            options: HashMap::from([(
                "key".to_string(),
                serde_json::Value::String("val".to_string()),
            )]),
            interpolation_map: HashMap::new(),
            outputs_map: HashMap::from([("bind-key".to_string(), "bind-val".to_string())]),
            landscape: true,
            project_guidance: true,
            done_check: None,
            tool_hooks: None,
            retained_inputs: Vec::new(),
        };

        assert_eq!(agent.name, "test-agent");
        assert_eq!(agent.prompts, vec!["hi".to_string()]);
        assert_eq!(agent.outputs_map.get("bind-key").unwrap(), "bind-val");
        assert!(agent.landscape);
        assert!(agent.project_guidance);
        assert_eq!(
            agent.options.get("key").unwrap(),
            &serde_json::Value::String("val".to_string())
        );
    }
}
