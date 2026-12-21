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
    let yaml = match config::Config::inspect_for_overlay(&overlay, project_root) {
        Ok(yaml) => yaml,
        Err(error) => return error_response(&error.to_string()),
    };
    let text = format!(
        "{}{}{yaml}",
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
             default-task-models:\n  Scout: chatgpt/global-scout\n  Implement: profile/heavy\n\
             default-model-by-stage:\n  review-final: chatgpt/final-reviewer\n  plan: profile/talk\n\
             model-profiles:\n\
             \x20\x20talk:\n    model: chatgpt/chat-model\n    task-models:\n      Scout: chatgpt/chat-scout\n\
             \x20\x20simple:\n    model: chatgpt/run-model\n    task-models:\n      Scout: chatgpt/run-scout\n    model-by-stage:\n      review-*: chatgpt/reviewer\n      '*': chatgpt/ignored\n\
             \x20\x20heavy:\n    model: chatgpt/heavy\n\
             max-prompt-bytes: 1234\nhooks:\n  pre-tool-use:\n    - tool: Bash\n      command: user-guard\n",
        ));
        let project = sandbox.join("app");
        let overlay = project.join(".gremlins");
        std::fs::create_dir_all(&overlay).unwrap();
        std::fs::write(
            overlay.join("settings.yaml"),
            "max-prompt-bytes: 5678\nskill-overrides:\n  review: name-only\nhooks:\n  pre-tool-use:\n    - command: project-guard\n  stop:\n    - command: make check\n",
        )
        .unwrap();

        config::write_tui_model_override(&project, "profile/talk").unwrap();

        let response = handle_config(&json!({"op": "config", "project_root": project})).await;
        let expected = format!(
            "# user: {}\n# project: {}\n\
             chat:\n  model: chatgpt/chat-model\n  profile: talk\n  source: tui.json\n  task-models:\n    Scout: chatgpt/chat-scout\n    Implement: chatgpt/heavy\n\
             runs:\n  model: chatgpt/run-model\n  profile: simple\n  task-models:\n    Scout: chatgpt/run-scout\n    Implement: chatgpt/heavy\n  model-by-stage:\n    review-*: chatgpt/reviewer\n  default-model-by-stage:\n    review-final: chatgpt/final-reviewer\n    plan: chatgpt/chat-model\n\
             unselected-profiles:\n- heavy\n\
             skill-overrides:\n  review: name-only\n\
             hooks:\n  pre-tool-use:\n  - command: user-guard\n    tool: Bash\n  - command: project-guard\n  stop:\n  - command: make check\n\
             paths:\n  state-root: {}\n  work-root: {}\n  config-root: {}\n  project-root: {}\n  overlay-dir: {}\n\
             max-tool-output-bytes: 300000\n\
             compaction:\n  threshold-tokens: 150000\n  chat-threshold-tokens: 150000\n\
             done-nudge:\n  pipeline: true\n  chat: false\n\
             scratchpad:\n  clear-after-chat-turn: false\n  clear-after-pipeline-stage: true\n\
             max-prompt-bytes: 5678\n\
             backoff:\n  turn-retry:\n  - 2.0\n  - 5.0\n  - 10.0\n  - 60.0\n  - 120.0\n\
             \x20\x20timeout-retry:\n  - 5.0\n  - 15.0\n  - 30.0\n\
             read:\n  max-tokens: 25000\n",
            sandbox.join("config/settings.yaml").display(),
            overlay.join("settings.yaml").display(),
            sandbox.join("state").display(),
            sandbox.join("work").display(),
            sandbox.join("config").display(),
            project.display(),
            overlay.display(),
        );
        assert_eq!(response, ok_response(json!({"text": expected})));
    }
}
