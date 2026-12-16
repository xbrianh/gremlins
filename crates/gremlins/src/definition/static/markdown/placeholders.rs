use serde_json::{Map, Value};

#[derive(Clone, Default)]
pub(crate) struct Context {
    pub options: Map<String, Value>,
    pub prompt: Vec<String>,
}

pub(crate) fn setting(raw: &str, ctx: &Context) -> Result<Value, String> {
    if let Some(expression) = whole(raw.trim()) {
        return resolve(expression, ctx);
    }
    Ok(Value::String(text(raw, ctx, false)?))
}

pub(crate) fn text(raw: &str, ctx: &Context, commands: bool) -> Result<String, String> {
    text_with_location(raw, ctx, commands).map_err(|(_, message)| message)
}

pub(crate) fn text_with_location(
    raw: &str,
    ctx: &Context,
    commands: bool,
) -> Result<String, (usize, String)> {
    let mut output = String::new();
    let mut rest = raw;
    while let Some(start) = rest.find("{{") {
        let position = raw.len() - rest.len() + start;
        let line_offset = raw[..position].bytes().filter(|b| *b == b'\n').count();
        let located = |message: String| (line_offset, message);
        let after = &rest[start + 2..];
        let end = closing(after).ok_or_else(|| located("unclosed placeholder".into()))?;
        let tail = &after[end + 2..];
        let value = resolve(&after[..end], ctx).map_err(located)?;
        let replacement = if let Value::Array(items) = value {
            let prefix = &raw[..raw.len() - rest.len() + start];
            let before_line = prefix.rsplit('\n').next().unwrap_or("");
            let after_line = tail.split('\n').next().unwrap_or("");
            if !commands {
                return Err(located(
                    "list placeholder cannot be interpolated into text; use a whole [] setting item or a standalone command line".into(),
                ));
            }
            if !before_line.trim().is_empty() || !after_line.trim().is_empty() {
                return Err(located(
                    "list placeholder must be alone on a command line".into(),
                ));
            }
            if items.is_empty() {
                return Err(located("command list must not be empty".into()));
            }
            items
                .iter()
                .map(|item| {
                    item.as_str()
                        .ok_or("command list entries must be strings")
                        .map(|cmd| format!("{{ {cmd}\n}} || exit $?"))
                })
                .collect::<Result<Vec<_>, _>>()
                .map_err(|message| located(message.into()))?
                .join("\n")
        } else {
            scalar(&value).map_err(located)?
        };
        output.push_str(&rest[..start]);
        output.push_str(&replacement);
        rest = tail;
    }
    output.push_str(rest);
    Ok(output)
}

pub(super) fn whole(raw: &str) -> Option<&str> {
    let body = raw.strip_prefix("{{")?;
    let end = closing(body)?;
    (end + 2 == body.len()).then_some(&body[..end])
}

fn closing(body: &str) -> Option<usize> {
    let mut quote = None;
    let mut escaped = false;
    for (i, c) in body.char_indices() {
        if escaped {
            escaped = false;
        } else if quote.is_some() && c == '\\' {
            escaped = true;
        } else if quote == Some(c) {
            quote = None;
        } else if quote.is_none() {
            if c == '\'' || c == '"' {
                quote = Some(c);
            } else if body[i..].starts_with("}}") {
                return Some(i);
            }
        }
    }
    None
}

fn resolve(expression: &str, ctx: &Context) -> Result<Value, String> {
    let (name, fallback) = match expression.split_once('|') {
        Some((name, filter)) => {
            let raw = filter
                .trim()
                .strip_prefix("default(")
                .and_then(|v| v.strip_suffix(')'))
                .ok_or("expected default(...) placeholder filter")?;
            (name.trim(), Some(default_value(raw.trim())?))
        }
        None => (expression.trim(), None),
    };
    if name == "prompt" {
        return Err("prompt placeholder is only valid as a whole prompt-files[] item".into());
    }
    let key = name
        .strip_prefix("options.")
        .filter(|key| !key.is_empty())
        .ok_or_else(|| format!("invalid placeholder '{{{{{expression}}}}}'"))?;
    ctx.options
        .get(key)
        .cloned()
        .or(fallback)
        .ok_or_else(|| format!("missing option '{key}'"))
}

fn default_value(raw: &str) -> Result<Value, String> {
    if raw.starts_with('"') {
        return serde_json::from_str::<String>(raw)
            .map(Value::String)
            .map_err(|_| "invalid quoted default".into());
    }
    if raw.starts_with('\'') {
        return raw
            .strip_prefix('\'')
            .and_then(|s| s.strip_suffix('\''))
            .map(|s| Value::String(s.to_owned()))
            .ok_or_else(|| "invalid quoted default".into());
    }
    if let Ok(value) = serde_json::from_str::<Value>(raw) {
        if value.is_number() || value.is_boolean() {
            return Ok(value);
        }
    }
    if raw.is_empty()
        || raw.chars().any(char::is_whitespace)
        || raw.contains(['(', ')', '[', ']', '{', '}'])
    {
        return Err("expected a quoted string, number, boolean, or bare word default".into());
    }
    Ok(Value::String(raw.to_owned()))
}

fn scalar(value: &Value) -> Result<String, String> {
    match value {
        Value::String(s) => Ok(s.clone()),
        Value::Bool(_) | Value::Number(_) => Ok(value.to_string()),
        _ => Err("placeholder requires a string, number, or boolean".into()),
    }
}
