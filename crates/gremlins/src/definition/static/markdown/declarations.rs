use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;

use serde_json::Value;

use super::blocks::{Block, Content, Document, PAYLOADS};
use super::settings::{self, Type};
use crate::schemas::error::SchemaError;

pub(super) struct Declaration {
    pub ty: Type,
    pub list: bool,
    pub default: Option<Value>,
    line: usize,
}

pub(super) type Declarations = BTreeMap<String, Declaration>;

pub(super) fn parse(header: &str, path: &Path) -> Result<Declarations, SchemaError> {
    let mut declarations = BTreeMap::new();
    for (offset, source) in header.lines().enumerate() {
        if !source.trim_start().starts_with("options.") {
            continue;
        }
        let line = offset + 2;
        let fail = |message: &str| settings::error(path, line, "", message);
        let (name, declaration) =
            parse_declaration(source, line).map_err(|message| fail(&message))?;
        if declarations.insert(name.into(), declaration).is_some() {
            return Err(fail("duplicate option declaration"));
        }
    }
    Ok(declarations)
}

fn parse_declaration(source: &str, line: usize) -> Result<(&str, Declaration), String> {
    let rest = source
        .strip_prefix("options.")
        .ok_or("option declarations must be flat")?;
    let (name, raw) = rest
        .split_once(": ")
        .ok_or("expected an option declaration 'key: value'")?;
    let list = name.ends_with("[]");
    let name = name.strip_suffix("[]").unwrap_or(name);
    if name.is_empty()
        || !name
            .chars()
            .all(|c| c.is_alphanumeric() || matches!(c, '_' | '-'))
    {
        return Err("invalid option name".into());
    }
    let (ty, default) = match raw.trim().split_once('=') {
        Some((ty, default)) => (ty.trim(), Some(default.trim())),
        None => (raw.trim(), None),
    };
    let ty = match ty {
        "string" => Type::String,
        "integer" => Type::Integer,
        "number" => Type::Number,
        "boolean" => Type::Boolean,
        _ => return Err("option type must be string, integer, number or boolean".into()),
    };
    let default = default
        .map(|raw| literal_default(raw, ty, list))
        .transpose()?;
    Ok((
        name,
        Declaration {
            ty,
            list,
            default,
            line,
        },
    ))
}

fn forbidden_marker(text: &str) -> bool {
    text.contains("{{") || text.contains("{loop_iter")
}

fn literal_default(raw: &str, ty: Type, list: bool) -> Result<Value, String> {
    if list {
        return Err("list options cannot have defaults".into());
    }
    let message = "option defaults must be literal values";
    if raw.is_empty() || forbidden_marker(raw) {
        return Err(message.into());
    }
    let value = settings::parse_value(raw, ty)?;
    // Escaped JSON can hide markers from the raw-value check.
    if value.as_str().is_some_and(forbidden_marker) {
        return Err(message.into());
    }
    Ok(value)
}

pub(super) fn check_usage(
    document: &Document,
    declarations: &Declarations,
    path: &Path,
) -> Result<(), SchemaError> {
    let mut used = BTreeSet::new();
    check_blocks(&document.blocks, declarations, path, &mut used)?;
    for (name, declaration) in declarations {
        if !used.contains(name) {
            return Err(settings::error(
                path,
                declaration.line,
                "",
                &format!("unused option declaration '{name}'"),
            ));
        }
    }
    Ok(())
}

fn check_blocks(
    blocks: &[Block],
    declarations: &Declarations,
    path: &Path,
    used: &mut BTreeSet<String>,
) -> Result<(), SchemaError> {
    for block in blocks {
        let has_prompt = matches!(block.kind.as_str(), "agent" | "use");
        for node in &block.content {
            let (text, start, config) = match node {
                Content::Text { text, line } if has_prompt => (text, *line, false),
                Content::Fence {
                    text, line, label, ..
                } if PAYLOADS.contains(&label.as_str()) => (text, line + 1, label == "config"),
                Content::Fence { raw, line, .. } if has_prompt => (raw, *line, false),
                _ => continue,
            };
            for (offset, text) in text.lines().enumerate() {
                let line = start + offset;
                if config {
                    if let Some(value) = config_value(text, line, path)? {
                        check_references(value.as_str().unwrap(), line, declarations, path, used)?;
                    }
                } else {
                    check_references(text, line, declarations, path, used)?;
                }
            }
        }
        check_blocks(&block.children, declarations, path, used)?;
    }
    Ok(())
}

fn config_value(text: &str, line: usize, path: &Path) -> Result<Option<Value>, SchemaError> {
    if text.starts_with('#') {
        return Ok(None);
    }
    let Some((_, raw)) = text.split_once(": ") else {
        return Ok(None);
    };
    // Decode before scanning, but retain the physical line for escaped newlines.
    settings::parse_value(raw.trim(), Type::String)
        .map(Some)
        .map_err(|message| settings::error(path, line, "", &message))
}

fn check_references(
    mut text: &str,
    line: usize,
    declarations: &Declarations,
    path: &Path,
    used: &mut BTreeSet<String>,
) -> Result<(), SchemaError> {
    while let Some((_, after)) = text.split_once("{{") {
        let Some((expression, tail)) = after.split_once("}}") else {
            break;
        };
        if let Some(name) = expression.trim().strip_prefix("options.") {
            if !declarations.contains_key(name) {
                return Err(settings::error(
                    path,
                    line,
                    "",
                    &format!("undeclared option '{name}'"),
                ));
            }
            used.insert(name.to_owned());
        }
        text = tail;
    }
    Ok(())
}
