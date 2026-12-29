//! The fixed set of task kinds a `Task` tool invocation can name.
//!
//! `TaskKind` is the single source of truth for the three allowed spellings.
//! Tool dispatch, `task-models` config parsing, and task-model
//! selection all validate through this one enum — none of them keep an
//! independent string list.

/// The canonical labels a `Task` tool call can carry as its `kind`.
///
/// These are the exact spellings accepted in the `Task` tool's `kind`
/// argument. Tool-call matching is exact and case-sensitive: no case-folding,
/// no suffix matching, no fallback from an unknown value. Configuration also
/// accepts the lowercase forms `scout` and `implement`, but not mixed case.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(crate) enum TaskKind {
    Fork,
    Scout,
    Implement,
}

impl TaskKind {
    /// The canonical string form of this kind.
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            TaskKind::Fork => "Fork",
            TaskKind::Scout => "Scout",
            TaskKind::Implement => "Implement",
        }
    }

    /// Parse a `TaskKind` from its exact canonical spelling.
    ///
    /// Returns `None` for any other value — including case variants, suffixes,
    /// and arbitrary description text.
    pub(crate) fn parse(s: &str) -> Option<TaskKind> {
        match s {
            "Fork" => Some(TaskKind::Fork),
            "Scout" => Some(TaskKind::Scout),
            "Implement" => Some(TaskKind::Implement),
            _ => None,
        }
    }

    /// The canonical spellings that may be configured through `task-models`.
    /// `Fork` is intentionally excluded: it always inherits the parent model
    /// and is rejected as a configuration key.
    const CONFIGURABLE: [TaskKind; 2] = [TaskKind::Scout, TaskKind::Implement];

    /// Parse a task-model key: `Scout` or `scout`, `Implement` or `implement`.
    pub(crate) fn parse_configurable(key: &str) -> Result<TaskKind, String> {
        Self::CONFIGURABLE
            .into_iter()
            .find(|kind| key == kind.as_str() || key == kind.as_str().to_ascii_lowercase())
            .ok_or_else(|| {
                format!(
                    "invalid task-models key {key:?}: expected one of {}",
                    Self::CONFIGURABLE
                        .iter()
                        .map(|kind| kind.as_str())
                        .collect::<Vec<_>>()
                        .join(", ")
                )
            })
    }

    /// The three canonical spellings, in declaration order.
    pub(crate) const ALL: [TaskKind; 3] = [TaskKind::Fork, TaskKind::Scout, TaskKind::Implement];
}

impl std::fmt::Display for TaskKind {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn canonical_spellings_round_trip() {
        for kind in TaskKind::ALL {
            assert_eq!(TaskKind::parse(kind.as_str()), Some(kind));
        }
    }

    #[test]
    fn parse_configurable_keys() {
        for (key, expected) in [
            ("scout", Some(TaskKind::Scout)),
            ("Scout", Some(TaskKind::Scout)),
            ("implement", Some(TaskKind::Implement)),
            ("Implement", Some(TaskKind::Implement)),
            ("fork", None),
            ("Fork", None),
            ("nonsense", None),
        ] {
            assert_eq!(TaskKind::parse_configurable(key).ok(), expected, "{key}");
        }
    }

    #[test]
    fn parse_is_strict() {
        assert_eq!(TaskKind::parse("scout"), None);
        assert_eq!(TaskKind::parse("Scout*"), None);
        assert_eq!(TaskKind::parse("Scout the codebase"), None);
        assert_eq!(TaskKind::parse(""), None);
        assert_eq!(TaskKind::parse("Bogus"), None);
    }
}
