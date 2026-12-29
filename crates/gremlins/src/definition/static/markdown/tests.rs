use std::{fs, path::PathBuf};

use serde_json::json;

use super::parse;
use crate::definition::r#static::StaticDefinition;
use crate::test_support::Sandbox;

fn write(sandbox: &Sandbox, source: &str) -> (PathBuf, PathBuf) {
    let overlay = sandbox.join("project/.gremlins");
    let path = overlay.join("demo.gremlin.md");
    fs::create_dir_all(path.parent().unwrap()).unwrap();
    fs::write(&path, source).unwrap();
    (path, overlay)
}

#[test]
fn repository_markdown_pipelines_load() {
    let root = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../..");
    for name in ["local", "gh", "qa", "undrag", "drag-optimizer"] {
        let path = root.join(".gremlins").join(format!("{name}.gremlin.md"));
        StaticDefinition::from_source_file(
            &path,
            Some("openai/true"),
            &crate::config::Config::default(),
        )
        .unwrap_or_else(|error| panic!("{}: {error}", path.display()));
    }
}

const HEADER: &str = "---\ndescription: A working definition\nmodel: openai/true\n---\n";

#[test]
fn markdown_representative_definition() {
    let sandbox = Sandbox::new();
    let source = r#"---
name: demo
description: Exercise the complete built-in stage tree
model: openai/true
arguments.brief: filepath, string? = Write a report
arguments.issue: string?
require-one-of[]: brief, issue
bind.brief: artifact://brief
metadata.author: Tester
---
# @bootstrap
```config
outputs.report: artifact://report
```
```launch
printf launch
```
```cmds
printf bootstrap
```
```env
MODE=test
```
# @agent plan
```config
skip-if-exists: artifact://plan-done
inputs.brief: {brief}
outputs.report?: artifact://report
idle-timeout: 30
done-check: ready
capture-events: true
```
Plan {brief} carefully into {report}.
# @exec build
```config
skip-if-exists: artifact://build-done
timeout: 15
```
```run
printf first
```
```run
printf second
```
# @sequence workflow
```config
max-iterations: 3
interval: 0.25
skip-if-exists: artifact://done
```
## @parallel workers
```config
skip-if-exists: artifact://workers-done
max-concurrent: 2
cancel-on-error: true
error-policy: all
```
Documentation.
```fork
printf fork
```
```join
printf join
```
### @agent
First worker.
### @agent
Second worker.
### @agent agent-2
Reserved worker.
# @land
```config
timeout: 10
```
```run
printf land
```
```clean
printf clean
```
"#;
    let (path, overlay) = write(&sandbox, source);
    let expanded = parse(&path, &overlay).unwrap();
    assert_eq!(
        expanded,
        json!({
            "name":"demo", "default_model":"openai/true",
            "bootstrap":{
                "source":{
                    "brief":{"type":["filepath","string"],"optional":true,"default":"Write a report"},
                    "issue":{"type":["string"],"optional":true},
                    "require_one_of":[["brief","issue"]]
                },
                "outputs":{"report":"artifact://report"},
                "bind":{"brief":"artifact://brief"},
                "launch_cmds":["printf launch"], "cmds":["printf bootstrap"],"env":"MODE=test"
            },
            "stages":[
                {"type":"agent","name":"plan","skip_if_exists":"artifact://plan-done","prompt":["Plan {brief} carefully into {report}."],
                 "interpolation":{"inputs":{"brief":"{brief}"},"outputs":{"report?":"artifact://report"}},
                 "options":{"idle_timeout":30,"done_check":"ready","capture_events":true}},
                {"type":"exec","name":"build","skip_if_exists":"artifact://build-done","options":{"timeout":15,"cmds":["printf first","printf second"]}},
                {"type":"sequence","name":"workflow","max-iterations":3,"interval":0.25,"skip_if_exists":"artifact://done",
                 "body":[{"type":"parallel","name":"workers","skip_if_exists":"artifact://workers-done","max_concurrent":2,"cancel_on_error":true,"error_policy":"all",
                          "fork":{"cmds":["printf fork"]},"join":{"cmds":["printf join"]},
                          "body":[{"type":"agent","name":"agent","prompt":["First worker."]},
                                  {"type":"agent","name":"agent-3","prompt":["Second worker."]},
                                  {"type":"agent","name":"agent-2","prompt":["Reserved worker."]}]}]}
            ],
            "land":{"options":{"timeout":10},"land_cmds":["printf land"],"clean_cmds":["printf clean"]}
        })
    );
    let definition =
        StaticDefinition::from_source_file(&path, None, &crate::config::Config::default()).unwrap();
    let snapshot = definition.to_expanded_json();
    assert_eq!(snapshot["name"], "demo");
    assert_eq!(snapshot["default_model"], "model://openai/true");
    assert_eq!(
        snapshot["bootstrap"],
        json!({
            "source": {
                "brief": {"type":["filepath","string"],"optional":true,"default":"Write a report"},
                "issue": {"type":"string","optional":true},
                "require_one_of":[["brief","issue"]]
            },
            "outputs":{"report":"artifact://report"},
            "bind":{"brief":"artifact://brief"},
            "launch_cmds":["printf launch"], "cmds":["printf bootstrap"], "env":"MODE=test"
        })
    );
    for (stage, guard) in [
        (&snapshot["stages"][0], "artifact://plan-done"),
        (&snapshot["stages"][1], "artifact://build-done"),
        (&snapshot["stages"][2]["body"][0], "artifact://workers-done"),
    ] {
        assert_eq!(stage["skip_if_exists"], guard);
    }
    assert_eq!(snapshot["stages"][2]["max-iterations"], 3);
    assert_eq!(snapshot["land"]["land_cmds"], json!(["printf land"]));
    assert_eq!(
        snapshot["stages"][0]["prompt"],
        json!(["Plan {brief} carefully into {report}."])
    );
    assert_eq!(
        snapshot["stages"][1]["options"]["cmds"],
        json!(["printf first", "printf second"])
    );
    assert_eq!(
        snapshot["stages"][2]["body"][0]["body"][1]["name"],
        "agent-3"
    );
}

#[test]
fn markdown_bind_validation_reports_binding_location() {
    let sandbox = Sandbox::new();
    for (bindings, line, detail) in [
        ("bind.missing: artifact://brief\n---\nDo the work.", 7, "missing"),
        ("bind.brief: file://brief\n---\nDo the work.", 7, "file://brief"),
        (
            "bind.brief: artifact://shared\nbind.issue: artifact://shared\n---\nDo the work.",
            8,
            "artifact://shared",
        ),
        (
            "---\n# @bootstrap\n```config\noutputs.review-notes?: artifact://notes\n```\n# @agent\nDo the work.",
            10,
            "review-notes?",
        ),
    ] {
        let source = format!(
            "---\ndescription: Bind validation\nmodel: openai/true\narguments.brief: filepath?\narguments.issue: string?\narguments.review_notes: string?\n{bindings}\n"
        );
        let (path, _) = write(&sandbox, &source);
        let error = StaticDefinition::from_source_file(&path, None, &crate::config::Config::default())
            .unwrap_err()
            .to_string();
        assert!(
            error.contains(&format!("{}:{line}:", path.display())),
            "{error}"
        );
        assert!(error.contains(detail), "{error}");
    }
}

#[test]
fn markdown_header_task_model_profile() {
    let sandbox = Sandbox::with_config(Some(
        "model-profiles:\n  reviewer:\n    model: openai/reviewer\n",
    ));
    let (path, _) = write(&sandbox, "---\ndescription: Review\nmodel: openai/true\ntask-models.Scout: profile/reviewer\n---\n# @agent review\n```config\ntask-models.opus: profile/reviewer\n```\nReview the work.");
    let mut definition =
        StaticDefinition::from_source_file(&path, None, &crate::config::Config::load().unwrap())
            .unwrap();
    assert_eq!(
        definition.to_expanded_json()["default_task_models"],
        json!({"Scout":"openai/reviewer"})
    );
    definition
        .resolve_models(&crate::config::Config::load().unwrap().stage_models(None))
        .unwrap();
    assert_eq!(
        definition.to_expanded_json()["stages"][0]["task-models"],
        json!({"Scout":"openai/reviewer", "opus":"openai/reviewer"})
    );
}

#[test]
fn markdown_description_and_prose() {
    let sandbox = Sandbox::new();
    let (path, overlay) = write(
        &sandbox,
        "---\ndescription: A prose agent\n---\n\nRead the brief.\n\nThen implement it.\n",
    );
    assert_eq!(
        parse(&path, &overlay).unwrap()["stages"],
        json!([
            {"type":"agent","name":"agent","prompt":["Read the brief.\n\nThen implement it."]}
        ])
    );
    let definition = StaticDefinition::from_source_file(
        &path,
        Some("openai/true"),
        &crate::config::Config::default(),
    )
    .unwrap();
    assert_eq!(
        definition.to_expanded_json()["stages"][0]["prompt"],
        json!(["Read the brief.\n\nThen implement it."])
    );
}

#[test]
fn markdown_exact_payload_strings() {
    let sandbox = Sandbox::new();
    for (body, field, expected) in [
        (
            "```prompt\nmodel: literal prompt text\n```\n",
            "prompt",
            "model: literal prompt text",
        ),
        (
            "# @agent\n```prompt\nmodel: literal prompt text\n```\n",
            "prompt",
            "model: literal prompt text",
        ),
        (
            "# @agent\n```toml\nmodel.version = 1\n```\n",
            "prompt",
            "```toml\nmodel.version = 1\n```",
        ),
        (
            "# @agent\n\nPrompt.  \n### Acceptance criteria\n\n```run\nprintf example\n```\n\n",
            "prompt",
            "Prompt.  \n### Acceptance criteria\n\n```run\nprintf example\n```",
        ),
        (
            "# @agent\n~~~~prompt\n```config\ninputs.brief: literal\n```\n~~~~\n",
            "prompt",
            "```config\ninputs.brief: literal\n```",
        ),
        (
            "# @agent\n```prompt\nKeep the newline.\n\n```\n",
            "prompt",
            "Keep the newline.\n",
        ),
        (
            "# @exec\n```run\ncat <<'EOF'\n  literal {{text}}\nEOF\n```\n",
            "cmds",
            "cat <<'EOF'\n  literal {{text}}\nEOF",
        ),
    ] {
        let (path, overlay) = write(&sandbox, &format!("{HEADER}{body}"));
        let expanded = parse(&path, &overlay).unwrap();
        let stage = &expanded["stages"][0];
        let actual = if field == "prompt" {
            &stage["prompt"]
        } else {
            &stage["options"]["cmds"]
        };
        assert_eq!(actual, &json!([expected]), "{body}");
        StaticDefinition::from_source_file(&path, None, &crate::config::Config::default()).unwrap();
    }
}

#[test]
fn markdown_prompt_files_precede_inline_body() {
    let sandbox = Sandbox::new();
    let (path, overlay) = write(&sandbox, &format!("{HEADER}# @agent\n```config\nprompt-files[]: brief.md\nprompt-files[]: shared.md\n```\nInline body."));
    fs::create_dir_all(overlay.join("prompts")).unwrap();
    fs::write(overlay.join("prompts/brief.md"), "Shared brief.\n${HOME}\n").unwrap();
    fs::write(
        overlay.join("prompts/shared.md"),
        "# @exec example\n\nShared text.  \n",
    )
    .unwrap();
    let expected = json!([
        "Shared brief.\n${HOME}\n",
        "# @exec example\n\nShared text.  \n",
        "Inline body."
    ]);
    assert_eq!(
        parse(&path, &overlay).unwrap()["stages"][0]["prompt"],
        expected
    );
    let definition =
        StaticDefinition::from_source_file(&path, None, &crate::config::Config::default()).unwrap();
    assert_eq!(
        definition.to_expanded_json()["stages"][0]["prompt"],
        expected
    );
}

#[test]
fn markdown_nested_setting_error_has_source_context() {
    let sandbox = Sandbox::new();
    let source = format!("{HEADER}# @sequence workflow\n## @agent plan\n```config\nouputs.report: artifact://report\n```\nWrite a report.");
    let (path, overlay) = write(&sandbox, &source);
    let error = parse(&path, &overlay).unwrap_err().to_string();
    assert!(
        error.contains(&format!("{}:8: workflow.plan:", path.display())),
        "{error}"
    );
    assert!(error.contains("ouputs"), "{error}");
    assert!(error.contains("outputs"), "{error}");
    assert!(error.contains("did you mean"), "{error}");
}
