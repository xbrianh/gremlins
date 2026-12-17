use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;

use serde_json::Value;

use super::blocks::{Block, Content, Document};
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
        let Some(rest) = source.trim_start().strip_prefix("options.") else {
            continue;
        };
        let line = offset + 2;
        let fail = |message: &str| settings::error(path, line, "", message);
        if source.starts_with(char::is_whitespace) {
            return Err(fail("option declarations must be flat"));
        }
        let (name, raw) = rest
            .split_once(": ")
            .ok_or_else(|| fail("expected an option declaration 'key: value'"))?;
        let list = name.ends_with("[]");
        let name = name.strip_suffix("[]").unwrap_or(name);
        if name.is_empty()
            || !name
                .chars()
                .all(|c| c.is_alphanumeric() || matches!(c, '_' | '-'))
        {
            return Err(fail("invalid option name"));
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
            _ => {
                return Err(fail(
                    "option type must be string, integer, number or boolean",
                ))
            }
        };
        let default = default
            .map(|raw| {
                if list {
                    return Err(fail("list options cannot have defaults"));
                }
                if raw.is_empty() || raw.contains("{{") || raw.contains("{loop_iter") {
                    return Err(fail("option defaults must be literal values"));
                }
                let value = settings::parse_value(raw, ty).map_err(|message| fail(&message))?;
                if value
                    .as_str()
                    .is_some_and(|text| text.contains("{{") || text.contains("{loop_iter"))
                {
                    return Err(fail("option defaults must be literal values"));
                }
                Ok(value)
            })
            .transpose()?;
        if declarations
            .insert(
                name.into(),
                Declaration {
                    ty,
                    list,
                    default,
                    line,
                },
            )
            .is_some()
        {
            return Err(fail("duplicate option declaration"));
        }
    }
    Ok(declarations)
}

pub(super) fn check_usage(
    document: &Document,
    declarations: &Declarations,
    path: &Path,
) -> Result<(), SchemaError> {
    fn contents<'a>(blocks: &'a [Block], output: &mut Vec<&'a Content>) {
        for block in blocks {
            output.extend(block.content.iter().filter(|node| match node {
                Content::Text { .. } => matches!(block.kind.as_str(), "agent" | "use"),
                Content::Fence { label, .. } => matches!(
                    label.as_str(),
                    "config"
                        | "run"
                        | "prompt"
                        | "cmds"
                        | "launch"
                        | "env"
                        | "clean"
                        | "fork"
                        | "join"
                ),
            }));
            contents(&block.children, output);
        }
    }
    let mut nodes = Vec::new();
    contents(&document.blocks, &mut nodes);
    let mut used = BTreeSet::new();
    for node in nodes {
        let (text, start) = match node {
            Content::Text { text, line } => (text, *line),
            Content::Fence { text, line, .. } => (text, line + 1),
        };
        for (offset, line) in text.lines().enumerate() {
            if matches!(node, Content::Fence { label, .. } if label == "config")
                && line.starts_with('#')
            {
                continue;
            }
            // Settings decode a complete JSON string before substitution. Scan
            // that same value, keeping its original source line even if it
            // contains escaped newlines.
            let value = if matches!(node, Content::Fence { label, .. } if label == "config") {
                let Some((_, raw)) = line.split_once(": ") else {
                    continue;
                };
                settings::parse_value(raw.trim(), Type::String)
                    .map_err(|message| settings::error(path, start + offset, "", &message))?
            } else {
                Value::String(line.to_owned())
            };
            let mut rest = value.as_str().unwrap();
            while let Some((_, after)) = rest.split_once("{{") {
                let Some((expression, tail)) = after.split_once("}}") else {
                    break;
                };
                if let Some(name) = expression.trim().strip_prefix("options.") {
                    if !declarations.contains_key(name) {
                        return Err(settings::error(
                            path,
                            start + offset,
                            "",
                            &format!("undeclared option '{name}'"),
                        ));
                    }
                    used.insert(name.to_owned());
                }
                rest = tail;
            }
        }
    }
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
