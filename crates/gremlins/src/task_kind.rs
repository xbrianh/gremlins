//! The fixed set of task kinds a `Task` tool invocation can name.
//!
//! `TaskKind` defines tool-call kinds; `TaskModelKey` also supports named models.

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

/// A task-model override for a built-in kind or an exact, case-sensitive name.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub(crate) enum TaskModelKey {
    Kind(TaskKind),
    Name(String),
}

impl std::fmt::Display for TaskModelKey {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Kind(kind) => kind.fmt(f),
            Self::Name(name) => f.write_str(name),
        }
    }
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

    /// Parse a built-in override or a nonempty, exact named-model key.
    pub(crate) fn parse_configurable(key: &str) -> Result<TaskModelKey, String> {
        if let Some(kind) = Self::CONFIGURABLE
            .into_iter()
            .find(|kind| key == kind.as_str() || key == kind.as_str().to_ascii_lowercase())
        {
            return Ok(TaskModelKey::Kind(kind));
        }
        if key.is_empty()
            || Self::ALL
                .iter()
                .any(|kind| key.eq_ignore_ascii_case(kind.as_str()))
        {
            return Err(format!(
                "invalid task-models key {key:?}: expected Scout, Implement, or a nonempty name; kind names are reserved (Fork always inherits)"
            ));
        }
        Ok(TaskModelKey::Name(key.to_string()))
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
            ("scout", Some(TaskModelKey::Kind(TaskKind::Scout))),
            ("Scout", Some(TaskModelKey::Kind(TaskKind::Scout))),
            ("implement", Some(TaskModelKey::Kind(TaskKind::Implement))),
            ("Implement", Some(TaskModelKey::Kind(TaskKind::Implement))),
            ("fork", None),
            ("Fork", None),
            ("FORK", None),
            ("SCOUT", None),
            ("IMPLEMENT", None),
            ("", None),
            ("opus", Some(TaskModelKey::Name("opus".into()))),
            (
                "fast-review",
                Some(TaskModelKey::Name("fast-review".into())),
            ),
        ] {
            let parsed = TaskKind::parse_configurable(key).ok();
            assert_eq!(parsed, expected, "{key}");
            if let Some(parsed) = parsed {
                let canonical = match key {
                    "scout" => "Scout",
                    "implement" => "Implement",
                    _ => key,
                };
                assert_eq!(parsed.to_string(), canonical);
            }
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
