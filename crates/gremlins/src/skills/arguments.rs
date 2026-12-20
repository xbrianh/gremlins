use std::path::Path;

/// Expand a skill body once, without interpreting inserted values as templates.
pub(super) fn replace_placeholders(
    text: &str,
    raw_arguments: &str,
    names: &[String],
    skill_dir: &Path,
    project_root: &Path,
    run_id: &str,
) -> (String, bool) {
    expand(
        text,
        raw_arguments,
        names,
        skill_dir,
        project_root,
        run_id,
        false,
    )
    .0
}

pub(super) fn bind_command(
    text: &str,
    raw_arguments: &str,
    names: &[String],
    skill_dir: &Path,
    project_root: &Path,
    run_id: &str,
) -> ((String, bool), Vec<(String, String)>) {
    expand(
        text,
        raw_arguments,
        names,
        skill_dir,
        project_root,
        run_id,
        true,
    )
}

fn expand(
    text: &str,
    raw_arguments: &str,
    names: &[String],
    skill_dir: &Path,
    project_root: &Path,
    run_id: &str,
    shell: bool,
) -> ((String, bool), Vec<(String, String)>) {
    let mut bindings = Vec::new();
    let mut insert = |output: &mut String, value: &str| {
        if shell {
            let key = format!("__GREMLINS_SKILL_INPUT_{}", bindings.len());
            output.push_str(&format!("${{{key}}}"));
            bindings.push((key, value.to_owned()));
        } else {
            output.push_str(value);
        }
    };
    let raw = raw_arguments.trim();
    let arguments =
        shlex::split(raw).unwrap_or_else(|| raw.split_whitespace().map(String::from).collect());
    let mut output = String::with_capacity(text.len());
    let mut received = false;
    let mut cursor = 0;
    while cursor < text.len() {
        let rest = &text[cursor..];
        if let Some((length, value, takes_argument)) =
            argument_placeholder(rest, raw, &arguments, names)
        {
            let backslashes = text[..cursor]
                .bytes()
                .rev()
                .take_while(|b| *b == b'\\')
                .count();
            if backslashes == 1 {
                if !shell {
                    output.pop();
                }
                output.push_str(&rest[..length]);
            } else {
                if let Some(value) = value {
                    insert(&mut output, value);
                } else {
                    output.push_str(&rest[..length]);
                }
                received |= takes_argument;
            }
            cursor += length;
            continue;
        }
        if let Some((length, value)) = context_placeholder(rest, skill_dir, project_root, run_id) {
            if shell && text[..cursor].ends_with('\\') {
                output.push_str(&rest[..length]);
            } else {
                insert(&mut output, &value);
            }
            cursor += length;
            continue;
        }
        let ch = rest.chars().next().unwrap();
        output.push(ch);
        cursor += ch.len_utf8();
    }
    ((output, received), bindings)
}

fn argument_placeholder<'a>(
    text: &str,
    raw: &'a str,
    arguments: &'a [String],
    names: &[String],
) -> Option<(usize, Option<&'a str>, bool)> {
    let tail = text.strip_prefix('$')?;
    if let Some(indexed) = tail.strip_prefix("ARGUMENTS[") {
        let digits = indexed.bytes().take_while(u8::is_ascii_digit).count();
        if digits > 0 && indexed[digits..].starts_with(']') {
            let value = indexed[..digits]
                .parse::<usize>()
                .ok()
                .and_then(|i| arguments.get(i));
            return Some((12 + digits, value.map(String::as_str), value.is_some()));
        }
    }
    let digits = tail.bytes().take_while(u8::is_ascii_digit).count();
    if digits > 0 {
        let value = tail[..digits]
            .parse::<usize>()
            .ok()
            .and_then(|i| arguments.get(i));
        return Some((1 + digits, value.map(String::as_str), value.is_some()));
    }
    let has_boundary = |rest: &str| {
        rest.chars()
            .next()
            .is_none_or(|c| !c.is_alphanumeric() && c != '_')
    };
    if tail.strip_prefix("ARGUMENTS").is_some_and(has_boundary) {
        return Some((10, Some(raw), !raw.is_empty()));
    }
    let mut candidate = None;
    for (index, name) in names.iter().enumerate() {
        if !name.is_empty()
            && tail.strip_prefix(name.as_str()).is_some_and(has_boundary)
            && candidate.is_none_or(|(_, length)| name.len() > length)
        {
            candidate = Some((index, name.len()));
        }
    }
    let (index, length) = candidate?;
    let value = arguments.get(index);
    Some((
        1 + length,
        Some(value.map_or("", String::as_str)),
        value.is_some(),
    ))
}

fn context_placeholder(
    text: &str,
    skill_dir: &Path,
    project_root: &Path,
    run_id: &str,
) -> Option<(usize, String)> {
    for literal in ["${GREMLINS_SKILL_DIR}", "${CLAUDE_SKILL_DIR}"] {
        if text.starts_with(literal) {
            return Some((literal.len(), skill_dir.to_string_lossy().into_owned()));
        }
    }
    for literal in ["${GREMLINS_PROJECT_ROOT}", "${CLAUDE_PROJECT_DIR}"] {
        if text.starts_with(literal) {
            return Some((literal.len(), project_root.to_string_lossy().into_owned()));
        }
    }
    for literal in ["${GREMLINS_GREMLIN_ID}", "${CLAUDE_SESSION_ID}"] {
        if text.starts_with(literal) {
            return Some((literal.len(), run_id.to_owned()));
        }
    }
    None
}

#[cfg(test)]
mod tests {
    use super::replace_placeholders;
    use std::path::Path;

    #[test]
    fn skill_body_placeholders() {
        let names = vec!["issue".into(), "target".into(), "issue-id".into()];
        for (text, raw, expected, received) in [
            ("$ARGUMENTS", "  one  two  ", "one  two", true),
            ("$ARGUMENTS[0] $0 $1", "one two", "one one two", true),
            ("$10", "0 1 2 3 4 5 6 7 8 9 ten", "ten", true),
            ("$0 $1", "\"hello world\" next", "hello world next", true),
            ("$0 $1", "hello 'world", "hello 'world", true),
            ("$ARGUMENTS[9] $9", "one", "$ARGUMENTS[9] $9", false),
            ("$target", "one", "", false),
            ("$issue $issues", "one", "one $issues", true),
            ("$issue-id ($issue)", "bug target 42", "42 (bug)", true),
            ("$ARGUMENTS_suffix", "one", "$ARGUMENTS_suffix", false),
            (r"\$1", "one two", "$1", false),
            (r"\\$1", "one two", r"\\two", true),
            (
                r"\$issue \$ARGUMENTS \$ARGUMENTS[0]",
                "one",
                "$issue $ARGUMENTS $ARGUMENTS[0]",
                false,
            ),
            ("$0", "'$1'", "$1", true),
            (
                "${GREMLINS_SKILL_DIR} ${CLAUDE_SKILL_DIR}",
                "one",
                "/skills/example /skills/example",
                false,
            ),
            (
                "${GREMLINS_PROJECT_ROOT} ${CLAUDE_PROJECT_DIR}",
                "",
                "/project /project",
                false,
            ),
            (
                "${GREMLINS_GREMLIN_ID} ${CLAUDE_SESSION_ID}",
                "",
                "run-123 run-123",
                false,
            ),
            (
                r"\${CLAUDE_SESSION_ID} \ordinary",
                "",
                r"\run-123 \ordinary",
                false,
            ),
            (
                "${CLAUDE_EFFORT} $unknown !`command`",
                "one",
                "${CLAUDE_EFFORT} $unknown !`command`",
                false,
            ),
            ("$ARGUMENTS", "  ", "", false),
        ] {
            assert_eq!(
                replace_placeholders(
                    text,
                    raw,
                    &names,
                    Path::new("/skills/example"),
                    Path::new("/project"),
                    "run-123"
                ),
                (expected.into(), received),
                "{text:?}, {raw:?}"
            );
        }
    }
}
