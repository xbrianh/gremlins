//! Layer-neutral prompt token syntax and name resolution.

use std::collections::{BTreeSet, HashSet};
use std::sync::LazyLock;

use regex::Regex;

pub(crate) static VAR_SUB_RE: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"\{([-\w]+)\}").unwrap());

/// Shell-style `${name}` references are not prompt interpolation tokens.
pub(crate) fn is_shell_reference(text: &str, start: usize) -> bool {
    start > 0 && text.as_bytes()[start - 1] == b'$'
}

/// Return placeholder keys, excluding shell-style references.
pub(crate) fn placeholder_keys(text: &str) -> impl Iterator<Item = &str> {
    VAR_SUB_RE.captures_iter(text).filter_map(|captures| {
        let token = captures.get(0).unwrap();
        (!is_shell_reference(text, token.start())).then(|| captures.get(1).unwrap().as_str())
    })
}

/// Resolve exact names first, then underscore and hyphen aliases.
/// Mixed separators are interchangeable too. Ambiguous fallback matches are
/// ordered lexically so resolution never depends on hash iteration order.
pub(crate) fn resolve_key<'a>(
    key: &str,
    names: impl IntoIterator<Item = &'a String>,
) -> Option<&'a str> {
    let underscored = key.replace('-', "_");
    let hyphenated = key.replace('_', "-");
    names
        .into_iter()
        .filter_map(|name| {
            let rank = if name == key {
                0
            } else if name == &underscored {
                1
            } else if name == &hyphenated {
                2
            } else if name.replace('-', "_") == underscored {
                3
            } else {
                return None;
            };
            Some((rank, name.as_str()))
        })
        .min()
        .map(|(_, name)| name)
}

/// Return sorted, deduplicated tokens that runtime substitution cannot resolve.
pub(crate) fn unresolved_tokens(text: &str, names: &HashSet<String>) -> Vec<String> {
    let mut unresolved = BTreeSet::new();
    for captures in VAR_SUB_RE.captures_iter(text) {
        let token = captures.get(0).unwrap();
        if !is_shell_reference(text, token.start()) && resolve_key(&captures[1], names).is_none() {
            unresolved.insert(token.as_str().to_owned());
        }
    }
    unresolved.into_iter().collect()
}
