use std::sync::LazyLock;

use regex::Regex;

pub(crate) static LOOP_REFERENCE_RE: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"\{loop_iter(?:@([0-9]+)-([0-9]+))?\}").unwrap());

/// Resolve loop references counted outward from the executing stage.
///
/// Depth zero selects the innermost pass. Beyond the real loops lies the
/// root scope, `1`, which has no earlier passes. An absent pass makes the
/// entire reference-bearing value absent so optional inputs can become empty.
pub(crate) fn replace_loop_references(text: &str, scope: &str) -> Option<String> {
    if !LOOP_REFERENCE_RE.is_match(text) {
        return Some(text.to_owned());
    }
    if scope.is_empty() {
        return None;
    }
    let parts = parse_scope(scope)?;
    let mut result = String::with_capacity(text.len());
    let mut end = 0;
    for caps in LOOP_REFERENCE_RE.captures_iter(text) {
        let matched = caps.get(0)?;
        result.push_str(&text[end..matched.start()]);
        let depth = caps
            .get(1)
            .map_or(Some(0), |v| v.as_str().parse::<usize>().ok())?;
        let offset = caps
            .get(2)
            .map_or(Some(0), |v| v.as_str().parse::<u64>().ok())?;
        if caps.get(1).is_none() {
            result.push_str(scope);
        } else {
            result.push_str(&reference_scope(&parts, depth, offset)?);
        }
        end = matched.end();
    }
    result.push_str(&text[end..]);
    Some(result)
}

fn parse_scope(scope: &str) -> Option<Vec<&str>> {
    let parts: Vec<_> = scope.split('~').collect();
    let valid = parts.first() == Some(&"1")
        && parts.len() % 2 == 1
        && parts[1..].as_chunks::<2>().0.iter().all(|pair| {
            !pair[0].is_empty()
                && pair[1].bytes().all(|byte| byte.is_ascii_digit())
                && pair[1].parse::<u64>().is_ok_and(|value| value > 0)
        });
    if !valid {
        log::error!("loop reference: malformed runtime loop scope {scope:?}");
        return None;
    }
    Some(parts)
}

fn reference_scope(parts: &[&str], depth: usize, offset: u64) -> Option<String> {
    let loop_count = parts.len() / 2;
    let selected = loop_count.checked_sub(depth)?;
    if selected == 0 {
        return (offset == 0).then(|| "1".to_owned());
    }
    let iteration = selected * 2;
    let value = parts[iteration].parse::<u64>().ok()?.checked_sub(offset)?;
    if value == 0 {
        return None;
    }
    let mut resolved = parts[..iteration]
        .iter()
        .map(|part| (*part).to_owned())
        .collect::<Vec<_>>();
    resolved.push(value.to_string());
    Some(resolved.join("~"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn references_select_pass_and_trim_inner_scopes() {
        let scope = "1~outer~4~inner~3";
        for (text, expected) in [
            ("{loop_iter@0-0}", scope),
            ("{loop_iter@0-2}", "1~outer~4~inner~1"),
            ("{loop_iter@1-1}", "1~outer~3"),
            ("{loop_iter@2-0}", "1"),
            (
                "{loop_iter@1-0}/{loop_iter@0-1}",
                "1~outer~4/1~outer~4~inner~2",
            ),
        ] {
            assert_eq!(
                replace_loop_references(text, scope).as_deref(),
                Some(expected)
            );
        }
        assert_eq!(
            replace_loop_references("artifact://{loop_iter@0-0}/note", "1").as_deref(),
            Some("artifact://1/note")
        );
    }
}
