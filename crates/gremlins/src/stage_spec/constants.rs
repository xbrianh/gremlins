use std::collections::BTreeSet;
use std::sync::LazyLock;

/// Marker set by the DSL parser to require declared-output checks via the CLI.
pub(crate) const DSL_STAGE_KEY: &str = "dsl_stage";
/// Stage option containing the author's completion-check shell command.
pub(crate) const DONE_CHECK_KEY: &str = "done_check";

/// Variable names reserved for framework-substitution and excluded from
/// stage interpolation maps.
pub static FRAMEWORK_KEYS: LazyLock<BTreeSet<&'static str>> =
    LazyLock::new(|| BTreeSet::from(["name", "model", "cwd"]));

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn framework_keys_contains_expected() {
        let keys = &*FRAMEWORK_KEYS;
        assert!(keys.contains("name"));
        assert!(keys.contains("model"));
        assert!(keys.contains("cwd"));
        assert_eq!(keys.len(), 3);
    }

    #[test]
    fn framework_keys_is_sorted() {
        let keys: Vec<_> = FRAMEWORK_KEYS.iter().collect();
        let mut sorted = keys.clone();
        sorted.sort();
        assert_eq!(keys, sorted);
    }
}
