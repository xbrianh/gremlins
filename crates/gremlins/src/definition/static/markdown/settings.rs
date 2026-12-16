use std::collections::HashMap;
use std::path::Path;

use serde_json::Value;

use crate::schemas::error::SchemaError;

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
];
const AGENT: &[(&str, Type)] = &[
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

pub(super) fn parse(
    text: &str,
    start_line: usize,
    kind: &str,
    path: &Path,
    stage: &str,
) -> Result<Vec<Setting>, SchemaError> {
    let error = |line, msg: String| error(path, line, stage, &msg);
    let allowed = schema(kind)
        .ok_or_else(|| error(start_line, format!("unknown settings block kind '{kind}'")))?;
    let mut settings = Vec::new();
    let mut seen = HashMap::new();
    for (offset, source) in text.lines().enumerate() {
        let line = start_line + offset;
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
        let value =
            parse_value(raw, ty).map_err(|msg| error(line, format!("setting '{key}': {msg}")))?;
        settings.push(Setting {
            key: key.to_owned(),
            value,
            line,
        });
    }
    Ok(settings)
}

fn schema(kind: &str) -> Option<&'static [(&'static str, Type)]> {
    Some(match kind {
        "header" => HEADER,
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
