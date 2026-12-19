//! Read-only inspection of the current project's effective settings.

use std::path::Path;

use serde_json::{json, Value};

use crate::config;

use super::super::{error_response, ok_response};

pub(crate) async fn handle_config(request: &Value) -> Value {
    if let Err(error) = config::init_global() {
        return error_response(&format!("config init: {error}"));
    }
    let Some(project_root) = request.get("project_root").and_then(Value::as_str) else {
        return error_response("missing 'project_root' field");
    };
    let project_root = Path::new(project_root);
    let overlay = config::project_overlay_dir(project_root);
    let (cfg, yaml) = match config::Config::inspect_for_overlay(&overlay) {
        Ok(inspection) => inspection,
        Err(error) => return error_response(&error.to_string()),
    };
    let chat_model = match config::resolve_tui_chat_model(&cfg, project_root) {
        Ok(Some((source, model, _, _))) => {
            format!("# chat model: {model} (source: {})\n", source.as_str())
        }
        Ok(None) => "# chat model: not configured\n".to_owned(),
        Err(error) => return error_response(&format!("invalid model: {error}")),
    };
    let yaml = match yaml {
        Ok(yaml) => yaml,
        Err(error) => return error_response(&error.to_string()),
    };
    let text = format!(
        "{}{}{chat_model}{yaml}",
        settings_file_header(
            "user",
            &config::resolve_user_config_root(None).join("settings.yaml")
        ),
        settings_file_header("project", &overlay.join("settings.yaml")),
    );
    ok_response(json!({"text": text}))
}

fn settings_file_header(layer: &str, path: &Path) -> String {
    let missing = if path.exists() { "" } else { " (not found)" };
    let display = path
        .to_string_lossy()
        .replace('\r', "\\r")
        .replace('\n', "\\n");
    format!("# {layer}: {display}{missing}\n")
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_support::Sandbox;

    #[tokio::test]
    async fn config_shows_effective_project_settings() {
        let sandbox = Sandbox::with_config(Some(
            "paths:\n  work-root: /work/gremlins\n\
             default-model: profile/simple\n\
             model-profiles:\n  simple:\n    model: chatgpt/gpt-5\n\
             max-prompt-bytes: 1234\n",
        ));
        let project = sandbox.join("app");
        let overlay = project.join(".gremlins");
        std::fs::create_dir_all(&overlay).unwrap();
        std::fs::write(
            overlay.join("settings.yaml"),
            "max-prompt-bytes: 5678\nskill-overrides:\n  review: name-only\n",
        )
        .unwrap();

        let response = handle_config(&json!({"op": "config", "project_root": project})).await;
        let expected = format!(
            "# user: {}\n# project: {}\n\
             # chat model: chatgpt/gpt-5 (source: default-model)\n\
             default-model: profile/simple\n\
             model-profiles:\n  simple:\n    model: chatgpt/gpt-5\n\
             skill-overrides:\n  review: name-only\n\
             paths:\n  work-root: /work/gremlins\n\
             max-tool-output-bytes: 300000\n\
             compaction:\n  threshold-tokens: 150000\n\
             max-prompt-bytes: 5678\n\
             backoff:\n  turn-retry:\n  - 2.0\n  - 5.0\n  - 10.0\n  - 60.0\n  - 120.0\n\
             \x20\x20timeout-retry:\n  - 5.0\n  - 15.0\n  - 30.0\n",
            sandbox.join("config/settings.yaml").display(),
            overlay.join("settings.yaml").display(),
        );
        assert_eq!(response, ok_response(json!({"text": expected})));
    }
}
