//! Validation for parallel groups: name shape, concurrency, and error policy.
//!
//! This module is pure Rust: validation and child-name
//! checks run without an interpreter, so `cargo test -p gremlins` covers
//! the rules end-to-end.

use std::collections::HashSet;

use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::clients::client::ModelURI;
use crate::stage_spec::composite::StageAttrs;

/// How a group decides to fail once individual children have errored.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ErrorPolicy {
    /// Fail as soon as any child errors.
    Any,
    /// Fail only when every child errors.
    All,
}

impl ErrorPolicy {
    pub(crate) fn parse(raw: &str) -> Option<Self> {
        match raw {
            "any" => Some(ErrorPolicy::Any),
            "all" => Some(ErrorPolicy::All),
            _ => None,
        }
    }

    pub fn as_str(self) -> &'static str {
        match self {
            ErrorPolicy::Any => "any",
            ErrorPolicy::All => "all",
        }
    }
}

/// Commands to run when forking a child worktree in a parallel group.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ForkSpec {
    pub cmds: Vec<String>,
}

impl ForkSpec {
    pub fn new(cmds: Vec<String>) -> Self {
        Self { cmds }
    }
}

/// Commands to run after a child completes in a parallel group (join phase).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct JoinSpec {
    pub cmds: Vec<String>,
}

impl JoinSpec {
    pub fn new(cmds: Vec<String>) -> Self {
        Self { cmds }
    }
}

/// True when `name` is a legal parallel `child_id` component: ASCII letters,
/// digits, `-` and `_`, at least one character.
///
/// Mirrors the Python module's `_CHILD_ID_RE = re.compile(r"^[A-Za-z0-9_-]+$")`.
pub fn is_valid_child_id(name: &str) -> bool {
    !name.is_empty()
        && name
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_')
}

#[derive(Debug, Clone)]
pub struct ParallelGroup {
    pub attrs: StageAttrs,
    pub max_concurrent: Option<u32>,
    pub cancel_on_error: bool,
    pub error_policy: ErrorPolicy,
    pub body: Vec<Value>,
    pub model: Option<ModelURI>,
    pub fork: Option<ForkSpec>,
    pub join: Option<JoinSpec>,
}

/// Validate the group and resolved child names as nonempty ASCII alphanumeric,
/// `-` or `_` components. Child names must also be unique.
///
/// Group names are components of dot-separated hierarchical run IDs, so they
/// must obey the same grammar as child IDs. Call after filling child names.
pub fn validate_child_names(group_name: &str, names: &[String]) -> Result<(), String> {
    if !is_valid_child_id(group_name) {
        return Err(format!(
            "parallel group name {group_name:?} must be a nonempty component containing only ASCII letters, digits, '-' or '_'"
        ));
    }
    let mut seen: HashSet<&str> = HashSet::new();
    for child in names {
        if !seen.insert(child.as_str()) {
            return Err(format!(
                "parallel group {group_name:?}: duplicate child name {child:?}"
            ));
        }
    }
    for child in names {
        if !is_valid_child_id(child) {
            return Err(format!(
                "parallel child name {child:?} contains invalid characters for child_id"
            ));
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn validate_child_names_rejects_duplicates() {
        let names = vec!["dup".to_string(), "dup".to_string()];
        let err = validate_child_names("g", &names).unwrap_err();
        assert!(err.contains("duplicate child name"));
    }

    #[test]
    fn validate_child_names_rejects_invalid() {
        let names = vec!["bad/name".to_string()];
        let err = validate_child_names("g", &names).unwrap_err();
        assert!(err.contains("invalid characters for child_id"));
    }

    #[test]
    fn validate_child_names_accepts_clean_names() {
        let names = vec!["shard-1".to_string(), "shard_2".to_string()];
        assert!(validate_child_names("g", &names).is_ok());
    }

    #[test]
    fn validate_child_names_rejects_invalid_group_names() {
        for name in [
            "", "a.b", "a:b", "a/b", "a\\b", ".", "..", "a b", "a\n", "café",
        ] {
            let err = validate_child_names(name, &["child".to_string()]).unwrap_err();
            assert!(err.contains("parallel group name"), "{name:?}: {err}");
            assert!(err.contains("nonempty component"), "{name:?}: {err}");
            assert!(validate_child_names(name, &[]).is_err(), "{name:?}");
        }
    }

    #[test]
    fn validate_child_names_accepts_component_group_names() {
        for name in ["a", "Z09", "group-1_A", "-", "_"] {
            assert!(validate_child_names(name, &["child".to_string()]).is_ok());
        }
    }

    #[test]
    fn child_id_validation() {
        assert!(is_valid_child_id("abc-123_X"));
        assert!(!is_valid_child_id(""));
        assert!(!is_valid_child_id("a/b"));
        assert!(!is_valid_child_id("a b"));
    }

    #[test]
    fn error_policy_round_trips() {
        assert_eq!(ErrorPolicy::Any.as_str(), "any");
        assert_eq!(ErrorPolicy::All.as_str(), "all");
    }
}
