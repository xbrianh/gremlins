//! Lexical references survive recipe substitution as opaque, source-owned tokens.
use std::path::{Path, PathBuf};

use serde_json::Value;

use super::settings::{error, Setting};
use super::translate::Translator;
use crate::schemas::error::SchemaError;

pub(super) struct References {
    marker: String,
    scope: Vec<usize>,
    next_loop: usize,
    entries: Vec<Reference>,
    calls: Vec<String>,
}

impl Default for References {
    fn default() -> Self {
        Self {
            marker: format!("{{__gremlins_loop_ref_{}_", uuid::Uuid::new_v4().simple()),
            scope: Vec::new(),
            next_loop: 0,
            entries: Vec::new(),
            calls: Vec::new(),
        }
    }
}

fn tokens<'a>(
    text: &'a str,
    marker: &'a str,
    count: usize,
) -> impl Iterator<Item = (usize, usize, usize)> + 'a {
    text.match_indices(marker).filter_map(move |(start, _)| {
        let tail = &text[start + marker.len()..];
        let digits = tail.bytes().take_while(u8::is_ascii_digit).count();
        if digits == 0 || tail.as_bytes().get(digits) != Some(&b'}') {
            return None;
        }
        let index = tail[..digits].parse::<usize>().ok()?;
        (index < count).then_some((start, start + marker.len() + digits + 1, index))
    })
}

fn rewrite<E>(
    text: &str,
    marker: &str,
    count: usize,
    mut replacement: impl FnMut(usize) -> Result<String, E>,
) -> Result<String, E> {
    let mut result = String::with_capacity(text.len());
    let mut end = 0;
    for (start, next, index) in tokens(text, marker, count) {
        result.push_str(&text[end..start]);
        result.push_str(&replacement(index)?);
        end = next;
    }
    result.push_str(&text[end..]);
    Ok(result)
}

#[derive(Clone)]
struct Reference {
    loop_id: usize,
    offset: u64,
    path: PathBuf,
    line: usize,
    stage: String,
    calls: Vec<String>,
    original: String,
}

impl Reference {
    fn error(&self, message: &str) -> SchemaError {
        SchemaError::Generic(format!(
            "{}{}",
            error(&self.path, self.line, &self.stage, message),
            self.calls.join("")
        ))
    }
}

impl References {
    pub(super) fn calls(&self) -> Vec<String> {
        self.calls.clone()
    }

    pub(super) fn enter_call(&mut self, path: &Path, line: usize) {
        self.calls
            .push(format!(" (used from {}:{line})", path.display()));
    }

    pub(super) fn leave_call(&mut self) {
        self.calls.pop();
    }

    pub(super) fn leave_loop(&mut self, value: &serde_json::Map<String, Value>) {
        if value.contains_key("__lexical_loop") {
            self.scope.pop();
        }
    }

    pub(super) fn enter_loop(&mut self, value: &mut serde_json::Map<String, Value>) {
        if value
            .get("max-iterations")
            .and_then(Value::as_u64)
            .unwrap_or(1)
            <= 1
        {
            return;
        }
        self.next_loop += 1;
        let id = self.next_loop;
        self.scope.push(id);
        value.insert("__lexical_loop".into(), Value::from(id));
    }
}

impl Translator {
    pub(super) fn bind_setting(
        &mut self,
        setting: &mut Setting,
        stage: &str,
    ) -> Result<(), SchemaError> {
        if setting.key == "options.cmds" || setting.key == "options.cmds[]" {
            return Ok(());
        }
        if setting.key.starts_with("inputs.")
            || setting.key.starts_with("outputs.")
            || setting.key.starts_with("options.")
            || setting.key == "skip-if-exists"
        {
            self.bind_value(&mut setting.value, setting.line, stage)?;
        }
        Ok(())
    }

    fn bind_value(
        &mut self,
        value: &mut Value,
        line: usize,
        stage: &str,
    ) -> Result<(), SchemaError> {
        match value {
            Value::String(text) => {
                // A substituted reference retains its lexical owner, but diagnostics
                // belong to the setting in which the option finally lands.
                let path = self.file.path.clone();
                let references = &mut self.references;
                let calls = &references.calls;
                *text = rewrite(
                    text,
                    &references.marker,
                    references.entries.len(),
                    |index| {
                        let mut reference = references.entries[index].clone();
                        reference.path = path.clone();
                        reference.line = line;
                        reference.stage = stage.into();
                        reference.calls = calls.clone();
                        let replacement = references.entries.len();
                        // Keep the source entry: another setting may forward it again.
                        references.entries.push(reference);
                        Ok::<_, SchemaError>(format!("{}{replacement}}}", references.marker))
                    },
                )?;
                let mut result = String::new();
                let mut rest = text.as_str();
                while let Some(start) = rest.find("{loop_iter") {
                    result.push_str(&rest[..start]);
                    rest = &rest[start..];
                    let end = rest.find('}').ok_or_else(|| {
                        error(&self.file.path, line, stage, "unclosed loop reference")
                    })?;
                    let suffix = &rest[10..end];
                    let (depth, offset) = parse(suffix)
                        .map_err(|message| error(&self.file.path, line, stage, message))?;
                    let id = self
                        .references
                        .scope
                        .iter()
                        .rev()
                        .nth(depth)
                        .copied()
                        .unwrap_or(0);
                    let index = self.references.entries.len();
                    self.references.entries.push(Reference {
                        loop_id: id,
                        offset,
                        path: self.file.path.clone(),
                        line,
                        stage: stage.into(),
                        calls: self.references.calls(),
                        original: rest[..=end].into(),
                    });
                    result.push_str(&format!("{}{index}}}", self.references.marker));
                    rest = &rest[end + 1..];
                }
                result.push_str(rest);
                *text = result;
            }
            Value::Array(values) => {
                for value in values {
                    self.bind_value(value, line, stage)?;
                }
            }
            Value::Object(values) => {
                for value in values.values_mut() {
                    self.bind_value(value, line, stage)?;
                }
            }
            _ => {}
        }
        Ok(())
    }
}

fn parse(suffix: &str) -> Result<(usize, u64), &'static str> {
    let number = |s: &str| !s.is_empty() && s.bytes().all(|b| b.is_ascii_digit());
    if suffix.is_empty() {
        return Ok((0, 0));
    }
    // Source offsets accept whitespace, but must strictly precede the current pass.
    let offset = suffix
        .trim_start()
        .strip_prefix('-')
        .ok_or("invalid loop reference syntax")?
        .trim();
    if !number(offset) {
        return Err("invalid loop reference syntax");
    }
    let offset = offset
        .parse()
        .map_err(|_| "loop reference offset is too large")?;
    if offset == 0 {
        return Err("loop reference offset must be positive");
    }
    Ok((0, offset))
}

impl References {
    pub(super) fn finalize(&self, value: &mut Value) -> Result<(), SchemaError> {
        self.visit(value, &mut Vec::new())
    }

    fn visit(&self, value: &mut Value, scope: &mut Vec<usize>) -> Result<(), SchemaError> {
        match value {
            Value::Array(values) => {
                for value in values {
                    self.visit(value, scope)?;
                }
            }
            Value::Object(object) => {
                let id = object.remove("__lexical_loop").and_then(|v| v.as_u64());
                if let Some(id) = id {
                    scope.push(id as usize);
                }
                // Only artifact-bearing settings are interpreted. Commands and prompts
                // may contain shell braces or illustrative loop reference text.
                for key in ["interpolation", "options", "skip_if_exists"] {
                    if let Some(value) = object.get_mut(key) {
                        if key == "skip_if_exists" {
                            self.reject_offsets(value)?;
                        }
                        self.finish_value(value, scope, key == "options", key == "interpolation")?;
                    }
                }
                for key in ["stages", "body", "land", "bootstrap"] {
                    if let Some(value) = object.get_mut(key) {
                        self.visit(value, scope)?;
                    }
                }
                for (key, value) in object.iter_mut() {
                    if !matches!(
                        key.as_str(),
                        "interpolation"
                            | "options"
                            | "skip_if_exists"
                            | "stages"
                            | "body"
                            | "land"
                            | "bootstrap"
                    ) {
                        self.restore(value);
                    }
                }
                if id.is_some() {
                    scope.pop();
                }
            }
            _ => {}
        }
        Ok(())
    }

    fn finish_value(
        &self,
        value: &mut Value,
        scope: &[usize],
        options: bool,
        interpolation: bool,
    ) -> Result<(), SchemaError> {
        match value {
            Value::String(text) => {
                // Match artifacts/resolve.rs: content uses a trailing '?'; filepath
                // inputs split at the first '?' for a default (even query-like text).
                let optional = if crate::artifacts::resolve::is_content_interpolation(text) {
                    text.trim_end().ends_with('?')
                } else {
                    text.split_once('?').is_some()
                };
                *text = rewrite(text, &self.marker, self.entries.len(), |index| {
                    let reference = &self.entries[index];
                    if reference.offset > 0 && !options && !optional {
                        return Err(reference
                            .error("earlier-iteration references require an optional input"));
                    }
                    let depth = if reference.loop_id == 0 {
                        scope.len()
                    } else {
                        scope.iter().rev().position(|id| *id == reference.loop_id)
                            .ok_or_else(|| reference.error("loop reference is outside its lexical loop scope at its final destination"))?
                    };
                    Ok(format!("{{loop_iter@{depth}-{}}}", reference.offset))
                })?;
            }
            Value::Array(values) => {
                for value in values {
                    self.finish_value(value, scope, options, false)?;
                }
            }
            Value::Object(values) => {
                for (key, value) in values {
                    if options && key == "cmds" {
                        self.restore(value);
                        continue;
                    }
                    // Outputs and skip-if-exists never permit offsets, even with a '?' suffix.
                    if interpolation && key == "outputs" {
                        self.reject_offsets(value)?;
                    }
                    self.finish_value(value, scope, options, false)?;
                }
            }
            _ => {}
        }
        Ok(())
    }

    fn restore(&self, value: &mut Value) {
        match value {
            Value::String(text) => {
                *text = rewrite(text, &self.marker, self.entries.len(), |index| {
                    Ok::<_, std::convert::Infallible>(self.entries[index].original.clone())
                })
                .unwrap();
            }
            Value::Array(values) => {
                for value in values {
                    self.restore(value);
                }
            }
            Value::Object(values) => {
                for value in values.values_mut() {
                    self.restore(value);
                }
            }
            _ => {}
        }
    }

    fn reject_offsets(&self, value: &Value) -> Result<(), SchemaError> {
        match value {
            Value::String(text) => {
                for (_, _, index) in tokens(text, &self.marker, self.entries.len()) {
                    let reference = &self.entries[index];
                    if reference.offset > 0 {
                        return Err(reference.error(
                            "earlier-iteration references are allowed only in optional inputs",
                        ));
                    }
                }
            }
            Value::Array(values) => {
                for value in values {
                    self.reject_offsets(value)?;
                }
            }
            Value::Object(values) => {
                for value in values.values() {
                    self.reject_offsets(value)?;
                }
            }
            _ => {}
        }
        Ok(())
    }
}
