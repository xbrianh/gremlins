//! Pure parsing of bootstrap `gremlins:` commands, shared by loading and execution.

use std::sync::LazyLock;

use regex::Regex;

/// `gremlins:<name>(<args>)`, anchored at the start — the DSL marker is a
/// prefix, never an infix, so a shell line that merely mentions one is not a
/// DSL call.
static GREMLINS_CMD_RE: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"^gremlins:([a-z_]+)\(([^)]*)\)").unwrap());

/// Parse a `gremlins:` DSL call out of a launch command.
///
/// Returns `(name, args)` for a well-formed call and `None` for anything else —
/// a plain shell command, or a line with trailing junk after the closing
/// paren, which is a shell command that happens to look like one.
pub fn parse_gremlins_command(raw: &str) -> Option<(String, Vec<String>)> {
    let caps = GREMLINS_CMD_RE.captures(raw)?;
    let cmd_name = caps.get(1)?.as_str().to_string();
    let args_raw = caps.get(2)?.as_str();

    // The whole string must be the call: anything after `)` means this was
    // never meant as DSL.
    if !raw[caps.get(0)?.end()..].trim().is_empty() {
        return None;
    }

    Some((cmd_name, split_dsl_args(args_raw)))
}

/// Split comma-separated DSL arguments, honouring quotes.
///
/// Commas inside a quoted run are literal, the quotes themselves are stripped,
/// and each piece is trimmed. Every piece between commas is an argument,
/// including an empty one — `a,,b` is three, and a trailing comma opens a last
/// empty argument — so the arity check sees the argument list the caller
/// actually wrote. An explicitly quoted empty string is an argument too; only
/// an entirely blank `args_raw` yields no arguments at all.
pub fn split_dsl_args(args_raw: &str) -> Vec<String> {
    let mut parts: Vec<String> = Vec::new();
    let mut current = String::new();
    let mut quote: Option<char> = None;
    // Whether the piece being built was quoted or followed a comma: either way
    // an empty tail is a written argument, not absent whitespace.
    let mut piece_declared = false;

    for ch in args_raw.chars() {
        match quote {
            Some(open) if ch == open => {
                quote = None;
                piece_declared = true;
            }
            Some(_) => current.push(ch),
            None if ch == '"' || ch == '\'' => {
                quote = Some(ch);
                piece_declared = true;
            }
            None if ch == ',' => {
                parts.push(current.trim().to_string());
                current.clear();
                piece_declared = true;
            }
            None => current.push(ch),
        }
    }

    let tail = current.trim();
    if !tail.is_empty() || piece_declared {
        parts.push(tail.to_string());
    }
    parts
}

/// Validate `bind_artifact`'s arguments and unpack them as `(source_key, uri)`.
///
/// The artifact key is the URI itself; `source_key` names the bootstrap source
/// whose value gets bound. Optional sources are *not* handled here — an absent
/// or empty value is a silent no-op in the handler, not a parse error.
pub fn parse_bind_artifact_args(args: &[String]) -> Result<(String, String), String> {
    if args.len() != 2 {
        return Err(format!(
            "bind_artifact requires 2 arguments (uri, source_key), got {}",
            args.len()
        ));
    }
    let uri_str = &args[0];
    let source_key = &args[1];

    if uri_str.is_empty() {
        return Err("bind_artifact: uri must be non-empty".to_string());
    }
    if source_key.is_empty() {
        return Err("bind_artifact: source_key must be non-empty".to_string());
    }
    if !uri_str.contains("://") {
        return Err(format!(
            "bind_artifact: first argument {uri_str:?} does not look like a URI \
             (expected 'artifact://...'); use bind_artifact(uri, source_key)"
        ));
    }

    Ok((source_key.clone(), uri_str.clone()))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_a_well_formed_command() {
        let (name, args) =
            parse_gremlins_command(r#"gremlins:bind_artifact("artifact://plan.md", plan)"#)
                .expect("a DSL call");
        assert_eq!(name, "bind_artifact");
        assert_eq!(args, vec!["artifact://plan.md", "plan"]);
    }

    #[test]
    fn parses_a_command_with_no_arguments() {
        let (name, args) = parse_gremlins_command("gremlins:bind_artifact()").expect("a DSL call");
        assert_eq!(name, "bind_artifact");
        assert!(args.is_empty());
    }

    #[test]
    fn plain_shell_is_not_a_command() {
        assert!(parse_gremlins_command("uv sync").is_none());
        assert!(parse_gremlins_command("").is_none());
        // The marker must be a prefix.
        assert!(parse_gremlins_command("echo gremlins:bind_artifact(a, b)").is_none());
    }

    #[test]
    fn trailing_junk_disqualifies_a_command() {
        assert!(parse_gremlins_command("gremlins:bind_artifact(a, b) && echo hi").is_none());
        assert!(parse_gremlins_command("gremlins:bind_artifact(a, b)   ").is_some());
    }

    #[test]
    fn command_name_must_be_lowercase() {
        assert!(parse_gremlins_command("gremlins:Bind(1, 2)").is_none());
        assert!(parse_gremlins_command("gremlins:bind-artifact(1, 2)").is_none());
    }

    #[test]
    fn splits_arguments_on_commas_outside_quotes() {
        assert_eq!(split_dsl_args("a, b ,c"), vec!["a", "b", "c"]);
        assert_eq!(split_dsl_args(r#""a, b", c"#), vec!["a, b", "c"]);
        assert_eq!(
            split_dsl_args("'single, quoted', x"),
            vec!["single, quoted", "x"]
        );
        assert_eq!(split_dsl_args(""), Vec::<String>::new());
        assert_eq!(split_dsl_args("   "), Vec::<String>::new());
        // Empty pieces are arguments whether interior or trailing: a trailing
        // comma declares one, so arity checks can see the malformed call.
        assert_eq!(split_dsl_args("a,,b"), vec!["a", "", "b"]);
        assert_eq!(split_dsl_args("a,"), vec!["a", ""]);
        // So is an explicitly quoted empty string — quotes mean an argument
        // was written, not whitespace.
        assert_eq!(split_dsl_args(r#"a, """#), vec!["a", ""]);
        assert_eq!(split_dsl_args("a, ''"), vec!["a", ""]);
        assert_eq!(split_dsl_args(r#""""#), vec![""]);
    }

    #[test]
    fn bind_artifact_args_are_validated() {
        assert_eq!(
            parse_bind_artifact_args(&strings(&["artifact://plan.md", "plan"])).unwrap(),
            ("plan".into(), "artifact://plan.md".into())
        );
        assert_bind_error(&["artifact://plan.md"], "requires 2 arguments");
        assert_bind_error(&["", "plan"], "uri must be non-empty");
        assert_bind_error(&["artifact://plan.md", ""], "source_key must be non-empty");
        assert_bind_error(&["plan.md", "plan"], "does not look like a URI");

        // A trailing comma declares a third, empty argument: three args, so
        // the exact-arity check rejects it rather than silently reading two.
        let trailing_comma = split_dsl_args(r#""artifact://plan.md", plan,"#);
        assert_eq!(trailing_comma.len(), 3);
        assert!(parse_bind_artifact_args(&trailing_comma)
            .unwrap_err()
            .contains("requires 2 arguments"));
    }

    fn assert_bind_error(args: &[&str], message: &str) {
        let error = parse_bind_artifact_args(&strings(args)).unwrap_err();
        assert!(error.contains(message), "{args:?}: {error}");
    }

    fn strings(values: &[&str]) -> Vec<String> {
        values.iter().map(|value| (*value).into()).collect()
    }
}
