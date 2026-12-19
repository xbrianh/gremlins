use std::path::PathBuf;

struct Project(tempfile::TempDir);
impl Project {
    fn new() -> Self {
        Self(tempfile::tempdir().unwrap())
    }
    fn write(&self, path: &str, text: &str) -> PathBuf {
        let path = self.0.path().join(".gremlins").join(path);
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(&path, text).unwrap();
        path
    }
    fn check(&self, body: &str) -> Result<Vec<String>, crate::schemas::error::SchemaError> {
        let path = self.write(
            "local.gremlin.md",
            &format!("---\ndescription: Test\nmodel: openai/true\n---\n{body}"),
        );
        let definition = crate::definition::r#static::StaticDefinition::from_source_file(
            &path,
            None,
            &crate::config::Config::default(),
        )?;
        Ok(definition.warnings().to_vec())
    }
}

#[test]
fn prompt_diagnostics_resolve_runtime_names_and_warn_for_file_tokens() {
    let project = Project::new();
    let file = project.write("prompts/context.md", "Ask {owner}");
    let warnings = project.check("# @agent draft\n```config\ninputs.plan: notes.txt\nprompt-files[]: context.md\n```\nUse {plan} from {cwd}, leave ${HOME}.\n").unwrap();
    assert_eq!(
        warnings,
        vec![format!(
            "draft: prompt file {}: unresolved token {{owner}}",
            file.canonicalize().unwrap().display()
        )]
    );
}

#[test]
fn inline_use_token_reports_the_call_marker() {
    let project = Project::new();
    project.write(
        "stages/review.gremlin.md",
        "---\n---\n# @agent\n```config\nprompt-files[]: {{prompt}}\n```\n",
    );
    let failure = project
        .check("# @use review\nReview {plna}.\n")
        .unwrap_err()
        .to_string();
    assert!(failure.contains("local.gremlin.md:5:"), "{failure}");
    assert!(
        failure.contains("{plna}; literal braces belong in a prompt file"),
        "{failure}"
    );
}

#[test]
fn tilde_in_sequence_name_is_only_rejected_for_repeating_sequences() {
    let project = Project::new();
    let sequence = |iterations| {
        format!("# @sequence retry~check\n```config\nmax-iterations: {iterations}\n```\n## @exec check\n```run\ntrue\n```\n")
    };
    project.check(&sequence(1)).unwrap();
    let error = project.check(&sequence(2)).unwrap_err().to_string();
    assert!(error.contains("retry~check"), "{error}");
    assert!(error.contains("loop scope separator '~'"), "{error}");
}

#[test]
fn earlier_pass_warnings_match_the_callers_loop_through_nested_recipes() {
    let project = Project::new();
    project.write(
        "stages/forward.gremlin.md",
        "---\noptions.destination: string\n---\n# @use writer\n```config\noptions.destination: {{options.destination}}\n```\n",
    );
    project.write("stages/writer.gremlin.md", "---\noptions.destination: string\n---\n# @sequence writer\n```config\nmax-iterations: 3\n```\n## @exec write\n```config\noutputs.verdict: {{options.destination}}\n```\n```run\necho yes > {verdict}\n```\n");
    let warnings = project.check("# @sequence outer\n```config\nmax-iterations: 4\n```\n## @use forward\n```config\noptions.destination: artifact://{loop_iter}/read.md\n```\n## @agent read\n```config\ninputs.previous: content(\"artifact://{loop_iter - 1}/{name}.md\")?\ninputs.missing: content(\"artifact://{loop_iter - 1}/missing.md\")?\n```\nRead {previous} and {missing}.\n").unwrap();
    assert_eq!(warnings.len(), 1);
    assert!(warnings[0].contains("input \"missing\""), "{warnings:?}");

    let path = project
        .0
        .path()
        .join(".gremlins/local.gremlin.md")
        .canonicalize()
        .unwrap();
    let text = std::fs::read_to_string(&path).unwrap();
    std::fs::write(
        &path,
        text.replace("read.md", "read (final).md")
            .replace("{name}.md", "{name} (final).md"),
    )
    .unwrap();
    let overlay = project.0.path().join(".gremlins");
    let (expanded, sources) = super::parse_with_sources(&path, &overlay).unwrap();
    let quoted_warnings = super::diagnostics::check(&expanded, &sources).unwrap();
    assert_eq!(quoted_warnings, warnings);
}
