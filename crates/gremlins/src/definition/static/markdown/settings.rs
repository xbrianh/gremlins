use std::collections::HashMap;
use std::path::Path;

use serde_json::Value;

use crate::schemas::error::SchemaError;

use super::placeholders::{self, Context};

#[derive(Debug)]
pub(super) struct Setting {
    pub key: String,
    pub value: Value,
    pub line: usize,
}

#[derive(Clone, Copy)]
enum Type {
    String,
    Boolean,
    Integer,
    Number,
    Option,
}

const HEADER: &[(&str, Type)] = &[
    ("name", Type::String),
    ("description", Type::String),
    ("disable-model-invocation", Type::Boolean),
    ("license", Type::String),
    ("compatibility", Type::String),
    ("metadata.*", Type::String),
    ("model", Type::String),
    ("task-models.*", Type::String),
    ("arguments.*", Type::String),
    ("require-one-of[]", Type::String),
    ("cli-out.*", Type::String),
    ("bind.*", Type::String),
];
const RECIPE_HEADER: &[(&str, Type)] = &[
    ("metadata.*", Type::String),
    ("flatten-into-parent", Type::Boolean),
    ("max-iterations", Type::Integer),
    ("interval", Type::Number),
    ("skip-if-exists", Type::String),
    ("name", Type::String),
    ("description", Type::String),
    ("required-prompt", Type::Boolean),
    ("required-options[]", Type::String),
    ("model", Type::String),
    ("task-models.*", Type::String),
];
const USE: &[(&str, Type)] = &[
    ("definition", Type::String),
    ("inputs.*", Type::String),
    ("outputs.*", Type::String),
    ("skip-if-exists", Type::String),
    ("model", Type::String),
    ("task-models.*", Type::String),
    ("prompt-files[]", Type::String),
    ("options.*", Type::Option),
    ("options.*[]", Type::Option),
];
const AGENT: &[(&str, Type)] = &[
    ("skip-if-exists", Type::String),
    ("prompt-files[]", Type::String),
    ("model", Type::String),
    ("task-models.*", Type::String),
    ("inputs.*", Type::String),
    ("outputs.*", Type::String),
    ("options.*", Type::Option),
    ("options.*[]", Type::Option),
    ("idle-timeout", Type::Integer),
    ("done-check", Type::String),
    ("capture-events", Type::Boolean),
];
const EXEC: &[(&str, Type)] = &[
    ("skip-if-exists", Type::String),
    ("model", Type::String),
    ("task-models.*", Type::String),
    ("inputs.*", Type::String),
    ("outputs.*", Type::String),
    ("options.*", Type::Option),
    ("options.*[]", Type::Option),
    ("timeout", Type::Integer),
];
const SEQUENCE: &[(&str, Type)] = &[
    ("model", Type::String),
    ("task-models.*", Type::String),
    ("max-iterations", Type::Integer),
    ("interval", Type::Number),
    ("skip-if-exists", Type::String),
];
const PARALLEL: &[(&str, Type)] = &[
    ("skip-if-exists", Type::String),
    ("model", Type::String),
    ("task-models.*", Type::String),
    ("max-concurrent", Type::Integer),
    ("cancel-on-error", Type::Boolean),
    ("error-policy", Type::String),
];
const LAND: &[(&str, Type)] = &[
    ("model", Type::String),
    ("inputs.*", Type::String),
    ("outputs.*", Type::String),
    ("timeout", Type::Integer),
];

pub(super) fn parse_with_context(
    text: &str,
    start_line: usize,
    kind: &str,
    path: &Path,
    stage: &str,
    ctx: Option<&Context>,
) -> Result<Vec<Setting>, SchemaError> {
    parse_selected_with_context(
        text.lines()
            .enumerate()
            .map(|(offset, source)| (start_line + offset, source)),
        start_line,
        kind,
        path,
        stage,
        ctx,
    )
}

pub(super) fn parse_selected_with_context<'a>(
    lines: impl IntoIterator<Item = (usize, &'a str)>,
    start_line: usize,
    kind: &str,
    path: &Path,
    stage: &str,
    ctx: Option<&Context>,
) -> Result<Vec<Setting>, SchemaError> {
    let error = |line, msg: String| error(path, line, stage, &msg);
    let allowed = schema(kind)
        .ok_or_else(|| error(start_line, format!("unknown settings block kind '{kind}'")))?;
    let mut settings = Vec::new();
    let mut seen = HashMap::new();
    for (line, source) in lines {
        if source.trim().is_empty() || source.starts_with('#') {
            continue;
        }
        if source.starts_with(char::is_whitespace) {
            return Err(error(
                line,
                "settings are flat; use dotted keys such as inputs.brief: value".into(),
            ));
        }
        let (key, raw) = source
            .split_once(": ")
            .ok_or_else(|| error(line, "expected a flat 'key: value' setting".into()))?;
        let key = key.trim();
        let raw = raw.trim();
        if key.is_empty() || key.chars().any(char::is_whitespace) {
            return Err(error(line, format!("invalid setting key '{key}'")));
        }
        reject_option_alias(key, kind).map_err(|msg| error(line, msg))?;
        let ty = allowed
            .iter()
            .find(|(pattern, _)| matches_key(pattern, key))
            .map(|(_, ty)| *ty)
            .ok_or_else(|| error(line, unknown_key(key, kind, allowed)))?;
        let base = key.trim_end_matches("[]");
        if let Some((previous, list)) = seen.get(base) {
            if !key.ends_with("[]") || !list {
                return Err(error(
                    line,
                    format!("duplicate setting '{key}' (first defined at line {previous})"),
                ));
            }
        }
        seen.insert(base.to_owned(), (line, key.ends_with("[]")));
        if raw.is_empty() {
            return Err(error(
                line,
                format!("setting '{key}' requires a value; nested settings are not supported"),
            ));
        }
        let value = if let Some(ctx) = ctx {
            contextual_value(raw, ty, key, ctx)
        } else {
            parse_value(raw, ty)
        }
        .map_err(|msg| error(line, format!("setting '{key}': {msg}")))?;
        settings.push(Setting {
            key: key.to_owned(),
            value,
            line,
        });
    }
    Ok(settings)
}

fn contextual_value(raw: &str, ty: Type, key: &str, ctx: &Context) -> Result<Value, String> {
    if key == "prompt-files[]"
        && placeholders::whole(raw).is_some_and(|expression| expression.trim() == "prompt")
    {
        return Ok(serde_json::json!({"__literal_prompts": ctx.prompt}));
    }
    if let Ok(decoded) = serde_json::from_str::<String>(raw) {
        return match ty {
            Type::String | Type::Option => {
                placeholders::text(&decoded, ctx, false).map(Value::String)
            }
            _ => Err("expected an unquoted boolean or number".into()),
        };
    }
    if raw.contains("{{") {
        placeholders::setting(raw, ctx)
            .and_then(|value| validate_substitution(value, ty, key.ends_with("[]")))
    } else {
        parse_value(raw, ty)
    }
}

fn schema(kind: &str) -> Option<&'static [(&'static str, Type)]> {
    Some(match kind {
        "header" => HEADER,
        "recipe-header" => RECIPE_HEADER,
        "use" => USE,
        "agent" => AGENT,
        "exec" => EXEC,
        "sequence" => SEQUENCE,
        "parallel" => PARALLEL,
        "land" => LAND,
        "bootstrap" => &[],
        _ => return None,
    })
}

pub(super) fn is_config_key(kind: &str, key: &str) -> bool {
    schema(kind).is_some_and(|allowed| {
        allowed.iter().any(|(pattern, _)| {
            matches_key(pattern, key)
                || pattern.strip_suffix(".*").is_some_and(|group| group == key)
        })
    })
}

pub(super) fn error(path: &Path, line: usize, stage: &str, message: &str) -> SchemaError {
    let context = if stage.is_empty() {
        String::new()
    } else {
        format!("{stage}: ")
    };
    SchemaError::Generic(format!("{}:{line}: {context}{message}", path.display()))
}

fn matches_key(pattern: &str, key: &str) -> bool {
    let (pattern, key) = match (pattern.strip_suffix("[]"), key.strip_suffix("[]")) {
        (Some(pattern), Some(key)) => (pattern, key),
        (None, None) => (pattern, key),
        _ => return false,
    };
    match pattern.strip_suffix('*') {
        Some(prefix) => key.strip_prefix(prefix).is_some_and(|member| {
            !member.is_empty()
                && member
                    .chars()
                    .all(|c| c.is_alphanumeric() || matches!(c, '_' | '-' | '?'))
                && !member.contains('.')
        }),
        None => pattern == key,
    }
}

fn reject_option_alias(key: &str, kind: &str) -> Result<(), String> {
    let Some(member) = key.strip_prefix("options.") else {
        return Ok(());
    };
    let canonical = member.trim_end_matches("[]").replace('_', "-");
    let forbidden = match kind {
        "exec" => ["timeout", "cmds"].contains(&canonical.as_str()),
        "agent" => [
            "idle-timeout",
            "done-check",
            "capture-events",
            "landscape",
            "dsl-stage",
        ]
        .contains(&canonical.as_str()),
        _ => false,
    };
    if forbidden {
        return Err(format!(
            "built-in setting '{member}' cannot be set through options; use '{canonical}' directly"
        ));
    }
    Ok(())
}

fn validate_substitution(value: Value, ty: Type, list: bool) -> Result<Value, String> {
    if let Value::Array(items) = &value {
        if !list {
            return Err("list placeholder requires a [] setting".into());
        }
        for item in items {
            validate_substitution(item.clone(), ty, false)?;
        }
        return Ok(value);
    }
    let valid = match ty {
        Type::String => value.is_string(),
        Type::Boolean => value.is_boolean(),
        Type::Integer => value.is_i64() || value.is_u64(),
        Type::Number => value.is_number(),
        Type::Option => value.is_string() || value.is_boolean() || value.is_number(),
    };
    if valid {
        return Ok(value);
    }
    Err(match ty {
        Type::String => "expected a string",
        Type::Boolean => "expected boolean 'true' or 'false'",
        Type::Integer => "expected a decimal integer",
        Type::Number => "expected a decimal number",
        Type::Option => "expected a string, boolean, or number",
    }
    .into())
}

fn parse_value(raw: &str, ty: Type) -> Result<Value, String> {
    if let Ok(text) = serde_json::from_str::<String>(raw) {
        return match ty {
            Type::String | Type::Option => Ok(Value::String(text)),
            _ => Err("expected an unquoted boolean or number".into()),
        };
    }
    match ty {
        Type::String => Ok(Value::String(raw.to_owned())),
        Type::Boolean => match raw {
            "true" => Ok(Value::Bool(true)),
            "false" => Ok(Value::Bool(false)),
            _ => Err("expected boolean 'true' or 'false'".into()),
        },
        Type::Integer => {
            let digits = raw.strip_prefix('-').unwrap_or(raw);
            if digits.is_empty() || !digits.bytes().all(|b| b.is_ascii_digit()) {
                return Err("expected a decimal integer".into());
            }
            let value = decimal_number(raw).ok_or("expected a decimal integer in range")?;
            if !value.is_i64() && !value.is_u64() {
                return Err("expected a decimal integer in range".into());
            }
            Ok(value)
        }
        Type::Number => decimal_number(raw).ok_or_else(|| "expected a decimal number".into()),
        Type::Option => match raw {
            "true" => Ok(Value::Bool(true)),
            "false" => Ok(Value::Bool(false)),
            _ => Ok(decimal_number(raw).unwrap_or_else(|| Value::String(raw.to_owned()))),
        },
    }
}

fn decimal_number(raw: &str) -> Option<Value> {
    serde_json::from_str::<Value>(raw)
        .ok()
        .filter(Value::is_number)
}

fn unknown_key(key: &str, kind: &str, allowed: &[(&str, Type)]) -> String {
    let suggestion = allowed
        .iter()
        .map(|(pattern, _)| {
            let candidate = if let Some(prefix) = pattern.strip_suffix('*') {
                match key.split_once('.') {
                    Some((_, member)) => format!("{prefix}{member}"),
                    None => pattern.to_string(),
                }
            } else {
                pattern.to_string()
            };
            (distance(key, &candidate), candidate)
        })
        .filter(|(distance, _)| *distance <= 3)
        .min_by_key(|(distance, _)| *distance);
    match suggestion {
        Some((_, candidate)) => {
            format!("unknown setting '{key}' in {kind} block; did you mean '{candidate}'?")
        }
        None => format!("unknown setting '{key}' in {kind} block"),
    }
}

fn distance(left: &str, right: &str) -> usize {
    let right: Vec<_> = right.chars().collect();
    let mut row: Vec<_> = (0..=right.len()).collect();
    for (i, a) in left.chars().enumerate() {
        let mut diagonal = row[0];
        row[0] = i + 1;
        for (j, b) in right.iter().enumerate() {
            let above = row[j + 1];
            row[j + 1] = (row[j] + 1)
                .min(above + 1)
                .min(diagonal + usize::from(a != *b));
            diagonal = above;
        }
    }
    row[right.len()]
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn context() -> Context {
        Context {
            options: serde_json::from_value(json!({
                "enabled": true,
                "count": 3,
                "label": "a\"b\\c",
                "items": ["one", "two"]
            }))
            .unwrap(),
            prompt: vec!["literal prompt".into(), "second prompt".into()],
        }
    }

    fn parse(text: &str, kind: &str) -> Result<Vec<Setting>, SchemaError> {
        parse_with_context(
            text,
            10,
            kind,
            Path::new("stages/recipe.gremlin.md"),
            "stage",
            Some(&context()),
        )
    }

    #[test]
    fn whole_prompt_forwarding_is_whitespace_independent_and_validated() {
        for raw in ["{{prompt}}", "{{ prompt }}", "{{\tprompt\t}}"] {
            let entries = parse(&format!("prompt-files[]:   {raw}  "), "use").unwrap();
            assert_eq!(
                entries[0].value,
                json!({"__literal_prompts": context().prompt})
            );
            assert_eq!(entries[0].line, 10);
        }
    }

    #[test]
    fn quoted_settings_decode_before_interpolation_and_stay_strings() {
        let entries = parse(
            concat!(
                "options.flag: \"{{options.enabled}}\"\n",
                "options.count: \"{{options.count}}\"\n",
                "options.label: \"line\\n{{options.label}}\"\n",
                "options.fallback: \"{{options.missing | default(\\\"fallback\\\")}}\"\n",
                "options.typed: {{options.enabled}}"
            ),
            "agent",
        )
        .unwrap();
        assert_eq!(entries[0].value, json!("true"));
        assert_eq!(entries[1].value, json!("3"));
        assert_eq!(entries[2].value, json!("line\na\"b\\c"));
        assert_eq!(entries[3].value, json!("fallback"));
        assert_eq!(entries[4].value, json!(true));
    }
}
