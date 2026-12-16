//! Line-based Markdown definitions, parsed into source nodes before translation.
mod blocks;
pub(super) mod diagnostics;
#[cfg(test)]
mod diagnostics_tests;
mod expansion;
mod loop_refs;
mod placeholders;
mod settings;
mod translate;

#[cfg(test)]
mod recipe_tests;
#[cfg(test)]
mod tests;

use crate::schemas::error::SchemaError;
use serde_json::Value;
use std::path::Path;

#[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
pub(super) struct Source {
    pub path: std::path::PathBuf,
    pub line: usize,
    pub calls: Vec<String>,
}

impl Source {
    pub(super) fn error(&self, stage: &str, message: &str) -> SchemaError {
        let mut message = format!("{}:{}: {stage}: {message}", self.path.display(), self.line);
        for call in self.calls.iter().rev() {
            message.push_str(call);
        }
        SchemaError::Generic(message)
    }
}

#[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
pub(super) enum PromptOrigin {
    Inline(Source),
    File(std::path::PathBuf),
}

#[derive(Default, Debug)]
pub(super) struct Sources {
    pub stages: std::collections::HashMap<String, Source>,
    pub prompts: std::collections::HashMap<String, Vec<PromptOrigin>>,
}

pub(super) fn parse_with_sources(
    path: &Path,
    overlay: &Path,
) -> Result<(Value, Sources), SchemaError> {
    let (absolute, header, body) = read(path, "header", None)?;
    translate::translate(path, &absolute, overlay, header, body)
}

pub(super) fn parse(path: &Path, overlay: &Path) -> Result<Value, SchemaError> {
    parse_with_sources(path, overlay).map(|(value, _)| value)
}

fn read(
    path: &Path,
    kind: &str,
    ctx: Option<&placeholders::Context>,
) -> Result<(std::path::PathBuf, Vec<settings::Setting>, blocks::Document), SchemaError> {
    let (absolute, header, body) = read_source(path)?;
    let header = settings::parse_with_context(&header, 2, kind, path, "", ctx)?;
    Ok((absolute, header, body))
}

fn read_source(path: &Path) -> Result<(std::path::PathBuf, String, blocks::Document), SchemaError> {
    let absolute = path
        .canonicalize()
        .map_err(|error| SchemaError::Generic(format!("{}:1: {error}", path.display())))?;
    let text = std::fs::read_to_string(&absolute)
        .map_err(|error| SchemaError::Generic(format!("{}:1: {error}", path.display())))?
        .replace("\r\n", "\n");
    let lines: Vec<_> = text.split('\n').collect();
    if lines.first() != Some(&"---") {
        return Err(translate::error(
            path,
            1,
            "",
            "expected a header beginning with ---",
        ));
    }
    let end = lines
        .iter()
        .enumerate()
        .skip(1)
        .find_map(|(index, line)| (*line == "---").then_some(index))
        .ok_or_else(|| translate::error(path, 1, "", "unclosed header"))?;
    let header = lines[1..end].join("\n");
    let body = blocks::parse(&lines[end + 1..].join("\n"), end + 2, path)?;
    Ok((absolute, header, body))
}
