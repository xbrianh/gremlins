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
