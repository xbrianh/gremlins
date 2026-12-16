//! Diagnostics over the final expansion, with source metadata kept out of JSON.
use std::collections::{BTreeSet, HashSet};

use serde_json::Value;

use super::super::loader::canonical_artifact;
use super::{PromptOrigin, Sources};
use crate::artifacts::loop_refs::LOOP_REFERENCE_RE;
use crate::artifacts::resolve::CONTENT_RE;
use crate::schemas::error::SchemaError;

struct Stage<'a> {
    path: String,
    value: &'a Value,
    loops: Vec<Vec<usize>>,
}

fn stages<'a>(
    values: &'a [Value],
    parent: &str,
    position: &[usize],
    loops: &[Vec<usize>],
    result: &mut Vec<Stage<'a>>,
) {
    for (index, value) in values.iter().enumerate() {
        let mut identity = position.to_vec();
        identity.push(index);
        let name = value["name"].as_str().unwrap_or_default();
        let path = if parent.is_empty() {
            name.to_owned()
        } else {
            format!("{parent}.{name}")
        };
        result.push(Stage {
            path: path.clone(),
            value,
            loops: loops.to_vec(),
        });
        let mut child_loops = loops.to_vec();
        if value["max-iterations"]
            .as_u64()
            .is_some_and(|limit| limit > 1)
        {
            child_loops.push(identity.clone());
        }
        if let Some(body) = value["body"].as_array() {
            stages(body, &path, &identity, &child_loops, result);
        }
    }
}

fn outputs(stage: &Stage<'_>) -> Vec<String> {
    let mut result = Vec::new();
    if let Some(outputs) = stage.value["interpolation"]["outputs"].as_object() {
        let name = stage.value["name"].as_str().unwrap_or_default();
        for (key, value) in outputs {
            if let Some(uri) = value.as_str().filter(|uri| uri.starts_with("artifact://")) {
                result.push(uri.replace("{name}", name));
            }
            let key = key.trim_end_matches('?').replace("{name}", name);
            if !key.contains("://") {
                result.push(format!("artifact://{key}"));
            }
        }
    }
    result
}

fn missing_earlier_pass(
    text: &str,
    stage: &Stage<'_>,
    produced: &HashSet<(Vec<usize>, String)>,
) -> bool {
    let expression = text.trim_end().trim_end_matches('?');
    let content = CONTENT_RE.captures(expression);
    let uri = content
        .as_ref()
        .map_or(expression, |captures| captures.get(1).unwrap().as_str());
    if !uri.starts_with("artifact://") {
        return false;
    }
    let name = stage.value["name"].as_str().unwrap_or_default();
    let uri = uri.replace("{name}", name);
    LOOP_REFERENCE_RE.captures_iter(&uri).any(|reference| {
        let offset = reference
            .get(2)
            .and_then(|value| value.as_str().parse::<u64>().ok())
            .unwrap_or(0);
        if offset == 0 {
            return false;
        }
        let depth = reference
            .get(1)
            .and_then(|value| value.as_str().parse::<usize>().ok())
            .unwrap_or(0);
        let Some(index) = stage.loops.len().checked_sub(depth + 1) else {
            return false;
        };
        let target = &stage.loops[index];
        let current = LOOP_REFERENCE_RE.replace_all(&uri, |captures: &regex::Captures| {
            let selected = captures
                .get(1)
                .and_then(|value| value.as_str().parse::<usize>().ok())
                .unwrap_or(0);
            if selected == depth {
                format!("{{loop_iter@{depth}-0}}")
            } else {
                captures[0].to_owned()
            }
        });
        canonical_artifact(&current, &stage.loops)
            .is_some_and(|uri| !produced.contains(&(target.clone(), uri)))
    })
}

pub(in crate::definition::r#static) fn check(
    expanded: &Value,
    sources: &Sources,
) -> Result<Vec<String>, SchemaError> {
    let mut all = Vec::new();
    if let Some(values) = expanded["stages"].as_array() {
        stages(values, "", &[], &[], &mut all);
    }
    let mut warnings = BTreeSet::new();
    let mut produced = HashSet::new();
    for stage in &all {
        for output in outputs(stage) {
            if let Some(uri) = canonical_artifact(&output, &stage.loops) {
                for identity in &stage.loops {
                    produced.insert((identity.clone(), uri.clone()));
                }
            }
        }
    }
    for stage in &all {
        if stage.value["type"] == "agent" {
            let mut names: HashSet<String> = ["name", "model", "cwd", "kind"]
                .into_iter()
                .map(str::to_owned)
                .collect();
            for object in [
                stage.value["options"].as_object(),
                stage.value["interpolation"]["inputs"].as_object(),
                stage.value["interpolation"]["outputs"].as_object(),
            ]
            .into_iter()
            .flatten()
            {
                names.extend(
                    object
                        .keys()
                        .map(|key| key.trim_end_matches('?').to_owned()),
                );
            }
            if let (Some(prompts), Some(origins)) = (
                stage.value["prompt"].as_array(),
                sources.prompts.get(&stage.path),
            ) {
                for (prompt, origin) in prompts.iter().zip(origins) {
                    for token in crate::interpolation::unresolved_tokens(
                        prompt.as_str().unwrap_or_default(),
                        &names,
                    ) {
                        match origin {
                            PromptOrigin::Inline(source) => {
                                let message = format!("unresolved prompt token {token}; literal braces belong in a prompt file");
                                return Err(source.error(&stage.path, &message));
                            }
                            PromptOrigin::File(file) => {
                                warnings.insert(format!(
                                    "{}: prompt file {}: unresolved token {token}",
                                    stage.path,
                                    file.display()
                                ));
                            }
                        }
                    }
                }
            }
        }
        if let Some(inputs) = stage.value["interpolation"]["inputs"].as_object() {
            for (name, value) in inputs {
                let Some(text) = value.as_str() else { continue };
                if missing_earlier_pass(text, stage, &produced) {
                    if let Some(source) = sources.stages.get(&stage.path) {
                        let message = format!(
                            "input {name:?} references an earlier pass but no stage in its loop produces the artifact"
                        );
                        warnings.insert(source.error(&stage.path, &message).to_string());
                    }
                }
            }
        }
    }
    Ok(warnings.into_iter().collect())
}
