use std::path::Path;

use crate::core::discovery::markdown_definition_name;
use crate::schemas::error::SchemaError;

/// Bundle an authored Markdown `.gremlin.md` definition or read an expanded JSON bundle.
///
/// Markdown references are expanded relative to the source project's overlay.
/// Model and profile references remain verbatim: bundling does not load settings
/// or resolve models. JSON input is read strictly and returned unchanged.
pub fn bundle_definition(path: &Path) -> Result<serde_json::Value, SchemaError> {
    let value = if markdown_definition_name(path).is_some() {
        let overlay_dir = super::StaticDefinition::overlay_for(path);
        super::markdown::parse(path, &overlay_dir)?
    } else if path
        .extension()
        .is_some_and(|extension| extension == "json")
    {
        let bytes = std::fs::read(path).map_err(|error| {
            SchemaError::Generic(format!("failed to read {}: {error}", path.display()))
        })?;
        serde_json::from_slice(&bytes).map_err(|error| {
            SchemaError::Generic(format!("failed to parse JSON {}: {error}", path.display()))
        })?
    } else {
        return Err(SchemaError::Generic(format!(
            "unsupported definition format for {}; expected .gremlin.md or .json",
            path.display()
        )));
    };

    if !value.is_object() {
        return Err(SchemaError::Generic(format!(
            "expected JSON object in {}",
            path.display()
        )));
    }
    Ok(value)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::definition::StaticDefinition;
    use crate::test_support::Sandbox;
    use serde_json::json;
    use std::fs;

    #[test]
    fn bundle_markdown_uses_target_project_prompt_files() {
        let sandbox = Sandbox::new();
        let overlay = sandbox.join("other/.gremlins");
        fs::create_dir_all(overlay.join("prompts")).unwrap();
        fs::write(overlay.join("prompts/plan.md"), "Write a plan").unwrap();
        let path = overlay.join("demo.gremlin.md");
        fs::write(&path, "---\ndescription: Demo\nmodel: profile/missing\n---\n# @agent plan\n```config\nprompt-files[]: plan.md\n```\n").unwrap();
        let bundled = bundle_definition(&path).unwrap();
        assert_eq!(bundled["default_model"], "profile/missing");
        assert_eq!(bundled["stages"][0]["prompt"], json!(["Write a plan"]));
    }

    #[test]
    fn bundle_custom_overlay_resolves_discovered_recipes_and_prompts() {
        let sandbox = Sandbox::new();
        let overlay = sandbox.join("custom-overlay");
        fs::create_dir_all(sandbox.join("config")).unwrap();
        fs::write(
            sandbox.join("config/settings.yaml"),
            format!("paths:\n  overlay-dir: {}\n", overlay.display()),
        )
        .unwrap();
        crate::config::init_global().unwrap();
        fs::create_dir_all(overlay.join("stages")).unwrap();
        fs::create_dir_all(overlay.join("prompts")).unwrap();
        fs::write(
            overlay.join("prompts/review.md"),
            "Review from custom overlay",
        )
        .unwrap();
        fs::write(
            overlay.join("stages/review.gremlin.md"),
            "---\n---\n# @agent review\n```config\nprompt-files[]: review.md\n```\n",
        )
        .unwrap();
        let path = overlay.join("demo.gremlin.md");
        fs::write(
            &path,
            "---\ndescription: Demo\nmodel: openai/true\n---\n# @use review\n",
        )
        .unwrap();

        let bundled = bundle_definition(&path).unwrap();
        assert_eq!(bundled["stages"][0]["name"], "review");
        assert_eq!(
            bundled["stages"][0]["prompt"],
            json!(["Review from custom overlay"])
        );
        let loaded =
            StaticDefinition::from_source_file(&path, None, &crate::config::Config::default())
                .unwrap();
        assert_eq!(
            loaded.to_expanded_json()["stages"][0]["prompt"],
            bundled["stages"][0]["prompt"]
        );
        let summary = super::super::markdown::summarize_definition(&path).unwrap();
        assert_eq!(summary.stages, vec!["review"]);
    }

    #[test]
    fn bundle_profile_roundtrip_resolves_only_when_loaded() {
        let sandbox = Sandbox::with_config(Some(
            "model-profiles:\n  main:\n    model: openai/main\n  planner:\n    model: openai/planner\n  reviewer:\n    model: openai/reviewer\n",
        ));
        let path = sandbox.join("demo.gremlin.md");
        fs::write(&path, "---\nname: demo\ndescription: Demo\nmodel: profile/main\ntask-models.Scout: profile/reviewer\n---\n# @agent plan\n```config\nmodel: profile/planner\ntask-models.Scout: profile/reviewer\n```\nWrite a plan.\n").unwrap();
        let bundled = bundle_definition(&path).unwrap();
        assert_eq!(bundled["default_model"], "profile/main");
        assert_eq!(
            bundled["default_task_models"],
            json!({"Scout": "profile/reviewer"})
        );
        assert_eq!(bundled["stages"][0]["model"], "profile/planner");
        assert_eq!(
            bundled["stages"][0]["task-models"]["Scout"],
            "profile/reviewer"
        );

        let json_path = sandbox.join("bundle.json");
        fs::write(&json_path, serde_json::to_vec(&bundled).unwrap()).unwrap();
        assert_eq!(bundle_definition(&json_path).unwrap(), bundled);
        let settings = crate::config::Config::load().unwrap();
        let loaded = StaticDefinition::from_source_file(&json_path, None, &settings).unwrap();
        let snapshot = loaded.to_expanded_json();
        let source = StaticDefinition::from_source_file(&path, None, &settings).unwrap();
        assert_eq!(snapshot["stages"], source.to_expanded_json()["stages"]);
        assert_eq!(
            snapshot["default_task_models"],
            source.to_expanded_json()["default_task_models"]
        );
        assert_eq!(
            snapshot["default_task_models"],
            json!({"Scout": "openai/reviewer"})
        );
        assert_eq!(snapshot["default_model"], "model://openai/main");
        assert_eq!(snapshot["stages"][0]["model"], "model://openai/planner");
        assert_eq!(
            snapshot["stages"][0]["task-models"]["Scout"],
            "openai/reviewer"
        );
    }
}
