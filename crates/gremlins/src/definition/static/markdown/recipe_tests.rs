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
            &format!("---\ndescription: Test pipeline\nmodel: openai/true\n---\n{body}"),
        )
    }

    fn parse(&self, path: &Path) -> Value {
        let expanded = super::parse(path, &self.overlay).unwrap();
        crate::definition::r#static::StaticDefinition::from_source_file(
            path,
            None,
            &crate::config::Config::default(),
        )
        .unwrap();
        expanded
    }
}

#[test]
fn nested_recipes_expand_inline_with_sibling_names_models_limits_and_prompts() {
    let project = Project::new();
    project.write("prompts/shared.md", "Shared prompt");
    project.write("prompts/caller.md", "Caller prompt");
    project.write("stages/verify.gremlin.md", "---\noptions.cmds[]: string\noptions.max_iterations: integer = 3\nrequired-prompt: true\n---\n# @sequence verify\n```config\nmax-iterations: {{options.max_iterations}}\n```\n## @exec commands\n```run\n{{options.cmds}}\n```\n## @agent repair\n```config\nprompt-files[]: {{prompt}}\n```\n");
    project.write("stages/check-and-fix.gremlin.md", "---\noptions.cmds[]: string\n---\n# @exec format\n```config\nmodel: openai/formatter\n```\n```run\necho format\n```\n# @use verify\n```config\noptions.cmds[]: {{options.cmds}}\nprompt-files[]: shared.md\nprompt-files[]: {{prompt}}\n```\n# @exec commit\n```run\necho commit\n```\n");
    let path = project.pipeline("# @use check-and-fix\n```config\nmodel: openai/implementation\noptions.cmds[]: make check\noptions.cmds[]: make test\nprompt-files[]: caller.md\n```\nImplementation prompt\n# @use check-and-fix\n```config\noptions.cmds[]: make check\noptions.cmds[]: make test\nprompt-files[]: caller.md\n```\nAddress prompt\n# @agent check-and-fix\nLocal prompt.\n");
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
        assert_eq!(stages[offset]["model"], "openai/formatter");
        for stage in &stages[offset + 1..offset + 3] {
            if offset == 0 {
                assert_eq!(stage["model"], "openai/implementation");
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
fn hooks_flatten_in_scope_order_through_recipes_and_roundtrip() {
    use crate::definition::r#static::StaticDefinition;

    let project = Project::new();
    project.write(
        "stages/work.gremlin.md",
        "---\noptions.label: string\n---\n# @sequence recipe\n```config\nhooks.pre-tool-use[]: echo sequence-{{options.label}}\n```\n## @agent worker\n```config\nhooks.pre-tool-use.Bash[]: echo agent-{{options.label}}\n```\nWork.\n",
    );
    let path = project.write(
        "local.gremlin.md",
        "---\ndescription: Hook scopes\nmodel: openai/true\nhooks.pre-tool-use[]: echo header\n---\n# @parallel together\n```config\nhooks.pre-tool-use.Bash[]: echo parallel\n```\n## @use work\n```config\noptions.label: chosen\nhooks.pre-tool-use[]: echo use\n```\n## @agent sibling\nSibling.\n# @agent outside\nOutside.\n",
    );
    let definition =
        StaticDefinition::from_source_file(&path, None, &crate::config::Config::default()).unwrap();
    let expanded = definition.to_expanded_json();
    let parallel = &expanded["stages"][0];
    let sequence = &parallel["body"][0];
    assert!(parallel.get("hooks").is_none());
    assert_eq!(sequence["type"], "sequence");
    assert!(sequence.get("hooks").is_none());
    let inherited = json!([
        {"command": "echo header"},
        {"tool": "Bash", "command": "echo parallel"}
    ]);
    assert_eq!(parallel["body"][1]["hooks"]["pre-tool-use"], inherited);
    assert_eq!(
        sequence["body"][0]["hooks"]["pre-tool-use"],
        json!([
            {"command": "echo header"},
            {"tool": "Bash", "command": "echo parallel"},
            {"command": "echo use"},
            {"command": "echo sequence-chosen"},
            {"tool": "Bash", "command": "echo agent-chosen"}
        ])
    );
    assert_eq!(
        expanded["stages"][1]["hooks"]["pre-tool-use"],
        json!([{"command": "echo header"}])
    );
    let restored =
        StaticDefinition::from_expanded_bytes(&serde_json::to_vec(&expanded).unwrap(), None, None)
            .unwrap();
    assert_eq!(restored.to_expanded_json(), expanded);
}

#[test]
fn markdown_hook_errors_report_source_lines() {
    for (body, line, message) in [
        ("# @agent work\n```config\nhooks.pre-tool-use.NotATool[]: true\n```\nWork.\n", 7, "NotATool"),
        ("# @exec work\n```config\nhooks.pre-tool-use.Bash[]: true\n```\n```run\ntrue\n```\n", 7, "hooks.pre-tool-use.Bash[]"),
        ("# @sequence work\n```config\nhooks.pre-tool-use[]: true\n```\n## @exec only\n```run\ntrue\n```\n", 7, "agent"),
    ] {
        let project = Project::new();
        let path = project.pipeline(body);
        let error = super::parse(&path, &project.overlay).unwrap_err().to_string();
        assert!(error.contains(&format!("local.gremlin.md:{line}:")), "{error}");
        assert!(error.contains(message), "{error}");
    }
}

#[test]
fn loop_references_keep_caller_binding_across_recipes() {
    let project = Project::new();
    project.write("stages/forward.gremlin.md", "---\noptions.previous: string\noptions.count: integer = 3\n---\n# @use worker\n```config\noptions.previous: {{options.previous}}\noptions.again: {{options.previous}}\noptions.count: {{options.count}}\n```\n");
    project.write("stages/worker.gremlin.md", "---\noptions.previous: string\noptions.again: string\noptions.count: integer\n---\n# @sequence worker\n```config\nmax-iterations: {{options.count}}\n```\n## @exec read\n```config\ninputs.previous: {{options.previous}}\ninputs.again: {{options.again}}\ninputs.repeated: {{options.previous}}\ninputs.literal: literal-{__gremlins_loop_ref_0}\noutputs.current: artifact://{loop_iter}/current\n```\n```run\necho {previous} {again} {repeated} {literal} {current} {{options.previous}} {__gremlins_loop_ref_0}\n```\n");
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
fn recipe_generated_names_preserve_typed_settings() {
    let project = Project::new();
    project.write("stages/work.gremlin.md", "---\noptions.limit: integer\noptions.tool: boolean\n---\n# @sequence sequence-2\n```config\nmax-iterations: {{options.limit}}\n```\n## @agent worker\n```config\nmodel: \"openai/{{options.tool}}\"\n```\nWork\n");
    let path = project.pipeline("# @sequence\n## @exec first\n```run\ntrue\n```\n# @sequence\n## @exec second\n```run\ntrue\n```\n# @use work\n```config\noptions.limit: 4\noptions.tool: true\n```\n");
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
    assert_eq!(stages[2]["body"][0]["model"], "openai/true");
}

#[test]
fn command_lists_stop_inside_redirected_subshells() {
    let project = Project::new();
    project.write("stages/check.gremlin.md", "---\noptions.cmds[]: string\n---\n# @exec check\n```run\n(\n{{options.cmds}}\n) > \"{log}\" 2>&1; rc=$?\nexit $rc\n```\n");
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
        "# @parallel together\n## @use multi\n```config\nmodel: openai/call\n```\n## @use single\n",
    );
    let expanded = project.parse(&path);
    let children = expanded["stages"][0]["body"].as_array().unwrap();
    assert_eq!(children.len(), 2);
    assert_eq!(children[0]["type"], "sequence");
    assert_eq!(children[0]["name"], "multi");
    assert!(children[0].get("model").is_none());
    for stage in children[0]["body"].as_array().unwrap() {
        assert_eq!(stage["model"], "openai/call");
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
        "---\n---\n# @agent broken\n```config\nmodle: openai/true\n```\nPrompt\n",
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
    let error = crate::definition::r#static::StaticDefinition::from_source_file(
        &path,
        None,
        &crate::config::Config::default(),
    )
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
    let error = crate::definition::r#static::StaticDefinition::from_source_file(
        &path,
        None,
        &crate::config::Config::default(),
    )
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

#[test]
fn declared_recipe_options_apply_defaults_and_validate_calls() {
    let project = Project::new();
    project.write(
        "stages/work.gremlin.md",
        "---\noptions.label: string = \"default\"\noptions.count: integer\noptions.cmds[]: string\noptions.interval: number\n---\n# @sequence work\n```config\nmax-iterations: {{options.count}}\ninterval: {{options.interval}}\n```\n## @exec commands\n```run\necho {{options.label}}\n{{options.cmds}}\n```\n",
    );
    let arguments = "options.count: 2\noptions.cmds[]: echo check\noptions.interval: 0.5\n";
    let path = project.pipeline(&format!(
        "# @use work\n```config\n{arguments}```\n# @use work\n```config\n{arguments}options.label: override\n```\n"
    ));
    let expanded = project.parse(&path);
    for (index, label) in [(0, "default"), (1, "override")] {
        let stage = &expanded["stages"][index];
        assert_eq!(stage["max-iterations"], 2);
        assert_eq!(stage["interval"], 0.5);
        assert_eq!(
            stage["body"][0]["options"]["cmds"],
            json!([format!("echo {label}\n{{ echo check\n}} || exit $?")])
        );
    }
    for (arguments, option, message) in [
        (
            format!("{arguments}options.typo: x\n"),
            "typo",
            "undeclared",
        ),
        (
            arguments.replace("options.count: 2\n", ""),
            "count",
            "missing required",
        ),
        (
            arguments.replace("options.count: 2", "options.count: nope"),
            "count",
            "expected a decimal integer",
        ),
    ] {
        let path = project.pipeline(&format!("# @use work\n```config\n{arguments}```\n"));
        let failure = super::parse(&path, &project.overlay)
            .unwrap_err()
            .to_string();
        assert!(
            failure.contains(option) && failure.contains(message),
            "{failure}"
        );
        if option == "typo" {
            assert!(failure.contains("local.gremlin.md:5:"), "{failure}");
            assert!(
                failure.contains("declared options: cmds, count, interval, label"),
                "{failure}"
            );
        }
    }
}

#[test]
fn ordinary_fences_in_agent_and_use_prompts_expand_recipe_options() {
    let project = Project::new();
    project.write(
        "stages/inner.gremlin.md",
        "---\n---\n# @agent worker\n```config\nprompt-files[]: {{prompt}}\n```\n",
    );
    let path = project.pipeline("# @use work\n```config\noptions.language: Rust\n```\n");
    for marker in ["@agent worker", "@use inner"] {
        let example = "```json\n{\"language\": \"{{options.language}}\"}\n```";
        project.write(
            "stages/work.gremlin.md",
            &format!("---\noptions.language: string\n---\n# {marker}\n{example}\n"),
        );
        assert_eq!(
            project.parse(&path)["stages"][0]["prompt"],
            json!(["```json\n{\"language\": \"Rust\"}\n```"]),
            "{marker}"
        );
    }
}

#[test]
fn recipe_option_usage_reports_placeholder_and_declaration_lines() {
    for (recipe, line, message) in [
        (
            "---\n---\n# @agent work\n```config\nmodel: \"line\\n{{options.\\u0074ypo}}\"\n```\nWork.\n",
            5,
            "undeclared option 'typo'",
        ),
        (
            "---\n---\n# @agent work\nRead {{options.typo}}.\n",
            4,
            "undeclared option 'typo'",
        ),
        (
            "---\n---\n# @agent work\n```json\n{\"language\": \"{{options.typo}}\"}\n```\n",
            5,
            "undeclared option 'typo'",
        ),
        (
            "---\noptions.unused: string = value\n---\n# @agent work\nWork.\n",
            2,
            "unused option declaration 'unused'",
        ),
    ] {
        let project = Project::new();
        project.write("stages/work.gremlin.md", recipe);
        let path = project.pipeline("# @use work\n");
        let failure = super::parse(&path, &project.overlay)
            .unwrap_err()
            .to_string();
        assert!(
            failure.contains(&format!("stages/work.gremlin.md:{line}:")),
            "{failure}"
        );
        assert!(failure.contains(message), "{failure}");
    }
}
