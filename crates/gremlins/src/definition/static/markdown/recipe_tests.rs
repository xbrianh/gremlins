use std::path::{Path, PathBuf};

use serde_json::{json, Value};

struct Project {
    _temporary: tempfile::TempDir,
    overlay: PathBuf,
}

impl Project {
    fn new() -> Self {
        let temporary = tempfile::tempdir().unwrap();
        let overlay = temporary.path().join(".gremlins");
        Self {
            _temporary: temporary,
            overlay,
        }
    }

    fn write(&self, relative: &str, text: &str) -> PathBuf {
        let path = self.overlay.join(relative);
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(&path, text).unwrap();
        path
    }

    fn pipeline(&self, body: &str) -> PathBuf {
        self.write(
            "local.gremlin.md",
            &format!("---\ndescription: Test pipeline\nmodel: cmd/true\n---\n{body}"),
        )
    }

    fn parse(&self, path: &Path) -> Value {
        let expanded = super::parse(path, &self.overlay).unwrap();
        crate::definition::r#static::StaticDefinition::from_source_file(path, None, None).unwrap();
        expanded
    }
}

#[test]
fn nested_recipes_expand_inline_with_sibling_names_models_limits_and_prompts() {
    let project = Project::new();
    project.write("prompts/shared.md", "Shared prompt");
    project.write("prompts/caller.md", "Caller prompt");
    project.write("stages/verify.gremlin.md", "---\nrequired-options[]: cmds\nrequired-prompt: true\n---\n# @sequence verify\n```config\nmax-iterations: {{options.max_iterations | default(3)}}\n```\n## @exec commands\n```run\n{{options.cmds}}\n```\n## @agent repair\n```config\nprompt-files[]: {{prompt}}\n```\n");
    project.write("stages/check-and-fix.gremlin.md", "---\n---\n# @exec format\n```config\nmodel: cmd/formatter\n```\n```run\necho format\n```\n# @use verify\n```config\noptions.cmds[]: {{options.cmds}}\nprompt-files[]: shared.md\nprompt-files[]: {{prompt}}\n```\n# @exec commit\n```run\necho commit\n```\n");
    let path = project.pipeline("# @use check-and-fix\n```config\nmodel: cmd/implementation\noptions.cmds[]: make check\noptions.cmds[]: make test\nprompt-files[]: caller.md\n```\nImplementation prompt\n# @use check-and-fix\n```config\noptions.cmds[]: make check\noptions.cmds[]: make test\nprompt-files[]: caller.md\n```\nAddress prompt\n# @agent check-and-fix\nLocal prompt.\n");
    let expanded = project.parse(&path);
    let stages = expanded["stages"].as_array().unwrap();
    assert_eq!(
        stages
            .iter()
            .map(|stage| stage["name"].as_str().unwrap())
            .collect::<Vec<_>>(),
        [
            "format",
            "verify",
            "commit",
            "format-2",
            "verify-2",
            "commit-2",
            "check-and-fix"
        ]
    );
    for (offset, prompt) in [(0, "Implementation prompt"), (3, "Address prompt")] {
        assert_eq!(stages[offset]["model"], "cmd/formatter");
        for stage in &stages[offset + 1..offset + 3] {
            if offset == 0 {
                assert_eq!(stage["model"], "cmd/implementation");
            } else {
                assert!(stage.get("model").is_none());
            }
        }
        assert_eq!(stages[offset]["options"]["cmds"], json!(["echo format"]));
        assert_eq!(stages[offset + 1]["max-iterations"], 3);
        assert_eq!(
            stages[offset + 1]["body"][0]["options"]["cmds"],
            json!(["{ make check\n} || exit $?\n{ make test\n} || exit $?"])
        );
        assert_eq!(
            stages[offset + 1]["body"][1]["prompt"],
            json!(["Shared prompt", "Caller prompt", prompt])
        );
        assert_eq!(
            stages[offset + 2]["options"]["cmds"],
            json!(["echo commit"])
        );
    }
}

#[test]
fn loop_references_keep_caller_binding_across_recipes() {
    let project = Project::new();
    project.write("stages/forward.gremlin.md", "---\n---\n# @use worker\n```config\noptions.previous: {{options.previous}}\noptions.again: {{options.previous}}\noptions.count: {{options.count | default(3)}}\n```\n");
    project.write("stages/worker.gremlin.md", "---\n---\n# @sequence worker\n```config\nmax-iterations: {{options.count}}\n```\n## @exec read\n```config\ninputs.previous: {{options.previous}}\ninputs.again: {{options.again}}\ninputs.repeated: {{options.previous}}\ninputs.literal: literal-{__gremlins_loop_ref_0}\noutputs.current: artifact://{loop_iter}/current\n```\n```run\necho {previous} {again} {repeated} {literal} {current} {{options.previous}} {__gremlins_loop_ref_0}\n```\n");
    for (count, depth) in [(1, 0), (3, 1)] {
        let path = project.pipeline(&format!("# @sequence outer\n```config\nmax-iterations: 4\n```\n## @use forward\n```config\noptions.count: {count}\noptions.previous: artifact://{{loop_iter - 1}}/previous?fallback\n```\n"));
        let expanded = project.parse(&path);
        let wrapper = &expanded["stages"][0]["body"][0];
        assert_eq!(wrapper["max-iterations"], count);
        let reader = &wrapper["body"][0];
        for key in ["previous", "again", "repeated"] {
            assert_eq!(
                reader["interpolation"]["inputs"][key],
                format!("artifact://{{loop_iter@{depth}-1}}/previous?fallback")
            );
        }
        assert_eq!(
            reader["interpolation"]["inputs"]["literal"],
            "literal-{__gremlins_loop_ref_0}"
        );
        assert_eq!(
            reader["interpolation"]["outputs"]["current"],
            "artifact://{loop_iter@0-0}/current"
        );
        assert_eq!(reader["options"]["cmds"], json!(["echo {previous} {again} {repeated} {literal} {current} artifact://{loop_iter - 1}/previous?fallback {__gremlins_loop_ref_0}"]));
    }
    let path = project.pipeline(
        "# @use forward\n```config\noptions.previous: artifact://{loop_iter - 1}/previous?\n```\n",
    );
    let expanded = project.parse(&path);
    assert_eq!(
        expanded["stages"][0]["body"][0]["interpolation"]["inputs"]["previous"],
        "artifact://{loop_iter@1-1}/previous?"
    );
}

#[test]
fn recipe_without_stages_is_an_error() {
    let project = Project::new();
    project.write("stages/empty.gremlin.md", "---\n---\n");
    project.write("stages/work.gremlin.md", "---\n---\n# @use empty\n");
    let path = project.pipeline("# @use work\n");
    let error = super::parse(&path, &project.overlay)
        .unwrap_err()
        .to_string();
    assert!(
        error.contains("recipe needs at least one stage block"),
        "{error}"
    );
}

#[test]
fn recipe_requirements_and_generated_names_preserve_typed_settings() {
    let project = Project::new();
    project.write("stages/work.gremlin.md", "---\nrequired-options[]: {{options.required}}\n---\n# @sequence sequence-2\n```config\nmax-iterations: {{options.limit}}\n```\n## @agent worker\n```config\nmodel: \"cmd/{{options.tool}}\"\n```\nWork\n");
    let path = project.pipeline("# @sequence\n## @exec first\n```run\ntrue\n```\n# @sequence\n## @exec second\n```run\ntrue\n```\n# @use work\n```config\noptions.required[]: limit\noptions.required[]: tool\noptions.limit: 4\noptions.tool: true\n```\n");
    let expanded = project.parse(&path);
    let stages = expanded["stages"].as_array().unwrap();
    assert_eq!(
        stages
            .iter()
            .map(|stage| stage["name"].as_str().unwrap())
            .collect::<Vec<_>>(),
        ["sequence", "sequence-3", "sequence-2"]
    );
    assert_eq!(stages[2]["max-iterations"], 4);
    assert_eq!(stages[2]["body"][0]["model"], "cmd/true");
}

#[test]
fn command_lists_stop_inside_redirected_subshells() {
    let project = Project::new();
    project.write("stages/check.gremlin.md", "---\n---\n# @exec check\n```run\n(\n{{options.cmds}}\n) > \"{log}\" 2>&1; rc=$?\nexit $rc\n```\n");
    for (first, succeeds, expected) in [
        ("true && false", false, ""),
        ("echo first", true, "first\nsecond\n"),
    ] {
        let path = project.pipeline(&format!(
            "# @use check\n```config\noptions.cmds[]: {first}\noptions.cmds[]: echo second\n```\n"
        ));
        let expanded = project.parse(&path);
        let command = expanded["stages"][0]["options"]["cmds"][0]
            .as_str()
            .unwrap();
        let log = project.overlay.join("command.log");
        let status = std::process::Command::new("bash")
            .arg("-c")
            .arg(command.replace("{log}", log.to_str().unwrap()))
            .status()
            .unwrap();
        assert_eq!(status.success(), succeeds);
        assert_eq!(std::fs::read_to_string(log).unwrap(), expected);
    }
}

#[test]
fn nested_prompt_forwarding_preserves_literal_and_file_identity() {
    let project = Project::new();
    project.write("prompts/literal", "A different file");
    project.write("prompts/file.md", "File prompt");
    project.write(
        "stages/outer.gremlin.md",
        "---\n---\n# @use inner\n```config\nprompt-files[]:   {{ prompt }}\n```\n",
    );
    project.write(
        "stages/inner.gremlin.md",
        "---\n---\n# @agent worker\n```config\nprompt-files[]: {{prompt}}\n```\n",
    );
    let path = project.pipeline("# @use outer\n```config\nprompt-files[]: file.md\n```\nliteral\n");
    let expanded = project.parse(&path);
    assert_eq!(
        expanded["stages"][0]["prompt"],
        json!(["File prompt", "literal"])
    );
}

#[test]
fn recipe_prompt_files_resolve_subdirectories_under_overlay_prompts() {
    let project = Project::new();
    project.write(
        "prompts/review/context.md",
        "Recipe context from a subdirectory",
    );
    project.write(
        "stages/work.gremlin.md",
        "---\n---\n# @agent work\n```config\nprompt-files[]: review/context.md\n```\n",
    );
    let path = project.pipeline("# @use work\n");
    assert_eq!(
        project.parse(&path)["stages"][0]["prompt"],
        json!(["Recipe context from a subdirectory"])
    );
}

#[test]
fn parallel_recipes_group_multiple_stages_but_not_single_stages() {
    let project = Project::new();
    project.write(
        "stages/multi.gremlin.md",
        "---\n---\n# @exec one\n```run\necho one\n```\n# @exec two\n```run\necho two\n```\n",
    );
    project.write(
        "stages/single.gremlin.md",
        "---\n---\n# @exec only\n```run\necho only\n```\n",
    );
    let path = project.pipeline(
        "# @parallel together\n## @use multi\n```config\nmodel: cmd/call\n```\n## @use single\n",
    );
    let expanded = project.parse(&path);
    let children = expanded["stages"][0]["body"].as_array().unwrap();
    assert_eq!(children.len(), 2);
    assert_eq!(children[0]["type"], "sequence");
    assert_eq!(children[0]["name"], "multi");
    assert!(children[0].get("model").is_none());
    for stage in children[0]["body"].as_array().unwrap() {
        assert_eq!(stage["model"], "cmd/call");
    }
    assert_eq!(children[0]["body"][0]["name"], "one");
    assert_eq!(children[0]["body"][1]["name"], "two");
    assert_eq!(children[0]["body"].as_array().unwrap().len(), 2);
    assert_eq!(children[1]["type"], "exec");
    assert_eq!(children[1]["name"], "only");
    assert_eq!(children[1]["options"]["cmds"], json!(["echo only"]));
}

#[test]
fn call_skip_overrides_single_stage_and_rejects_multiple_stages() {
    let project = Project::new();
    project.write(
        "stages/single.gremlin.md",
        "---\n---\n# @exec work\n```config\nskip-if-exists: recipe.txt\n```\n```run\ntrue\n```\n",
    );
    project.write(
        "stages/multi.gremlin.md",
        "---\n---\n# @exec first\n```run\ntrue\n```\n# @exec second\n```run\ntrue\n```\n",
    );
    project.write("stages/forward.gremlin.md", "---\n---\n# @use single\n");
    for (prefix, heading) in [("", "#"), ("# @parallel together\n", "##")] {
        let path = project.pipeline(&format!(
            "{prefix}{heading} @use forward\n```config\nskip-if-exists: caller.txt\n```\n"
        ));
        let expanded = project.parse(&path);
        let stage = if prefix.is_empty() {
            &expanded["stages"][0]
        } else {
            &expanded["stages"][0]["body"][0]
        };
        assert_eq!(stage["name"], "work");
        assert_eq!(stage["skip_if_exists"], "caller.txt");
    }
    let path = project.pipeline(
        "# @parallel together\n## @use multi\n```config\nskip-if-exists: caller.txt\n```\n",
    );
    let error = super::parse(&path, &project.overlay)
        .unwrap_err()
        .to_string();
    assert!(
        error.contains("skip-if-exists requires a recipe with exactly one expanded stage"),
        "{error}"
    );
    assert!(error.contains("local.gremlin.md:6"), "{error}");
}

#[test]
fn nested_recipe_errors_report_source_and_each_call_site() {
    let project = Project::new();
    project.write("stages/outer.gremlin.md", "---\n---\n# @use inner\n");
    project.write(
        "stages/inner.gremlin.md",
        "---\n---\n# @agent broken\n```config\nmodle: cmd/true\n```\nPrompt\n",
    );
    let path = project.pipeline("# @use outer\n");
    let error = super::parse(&path, &project.overlay)
        .unwrap_err()
        .to_string();
    assert!(
        error.contains("stages/inner.gremlin.md:5: broken:"),
        "{error}"
    );
    assert!(
        error.contains("used from") && error.contains("stages/outer.gremlin.md:3"),
        "{error}"
    );
    assert!(error.contains("local.gremlin.md:5"), "{error}");
}

#[test]
fn recipe_build_error_has_final_path_and_call_site() {
    let project = Project::new();
    let recipe = project.write("stages/review.gremlin.md", "---\n---\n# @agent\n```config\ninputs.plan: content(\"artifact://plan.md\")?\nprompt-files[]: {{prompt}}\n```\n");
    let path = project.pipeline(
        "# @parallel reviews\n## @use review\nRead {plan}.\n## @use review\nReview the change.\n",
    );
    let error = crate::definition::r#static::StaticDefinition::from_source_file(&path, None, None)
        .unwrap_err()
        .to_string();
    assert!(
        error.contains(&format!("{}:3: reviews.agent-2:", recipe.display())),
        "{error}"
    );
    assert!(
        error.contains("key \"plan\" declared in interpolation: is not referenced"),
        "{error}"
    );
    assert!(
        error.contains(&format!(
            "(used from {}:8)",
            path.canonicalize().unwrap().display()
        )),
        "{error}"
    );
}

#[test]
fn nested_consumer_error_has_marker_and_path() {
    let project = Project::new();
    let path = project.pipeline("# @sequence implement\n## @agent attempt\n```config\ninputs.plan: content(\"artifact://missing.md\")\n```\nRead {plan}.\n");
    let error = crate::definition::r#static::StaticDefinition::from_source_file(&path, None, None)
        .unwrap_err()
        .to_string();
    assert!(
        error.contains(&format!(
            "{}:6: implement.attempt: artifact",
            path.display()
        )),
        "{error}"
    );
    assert!(error.contains("artifact://missing.md"), "{error}");
}
