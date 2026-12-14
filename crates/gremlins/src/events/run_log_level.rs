//! Process-wide run log thresholds, independent of daemon logging configuration.

use std::{
    collections::HashMap,
    fmt,
    str::FromStr,
    sync::{OnceLock, RwLock},
};

use super::LogLevel;

/// Maximum verbosity of a run's `LogLine` events. Trace is not a bus severity.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum RunLogLevel {
    Off,
    Error,
    Warn,
    #[default]
    Info,
    Debug,
}

impl RunLogLevel {
    /// Parse an exact lowercase level: off, error, warn, info, or debug.
    pub fn parse(value: &str) -> Result<Self, ParseRunLogLevelError> {
        match value {
            "off" => Ok(Self::Off),
            "error" => Ok(Self::Error),
            "warn" => Ok(Self::Warn),
            "info" => Ok(Self::Info),
            "debug" => Ok(Self::Debug),
            _ => Err(ParseRunLogLevelError),
        }
    }

    /// Parse an optional JSON string; an explicit null is invalid.
    pub(crate) fn from_json(
        value: Option<&serde_json::Value>,
    ) -> Result<Option<Self>, ParseRunLogLevelError> {
        value
            .map(|value| Self::parse(value.as_str().ok_or(ParseRunLogLevelError)?))
            .transpose()
    }

    pub(crate) fn allows(self, level: LogLevel) -> bool {
        match self {
            Self::Off => false,
            Self::Error => matches!(level, LogLevel::Error),
            Self::Warn => matches!(level, LogLevel::Error | LogLevel::Warn),
            Self::Info => !matches!(level, LogLevel::Debug),
            Self::Debug => true,
        }
    }
}

/// An unsupported run log level string.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ParseRunLogLevelError;

impl fmt::Display for ParseRunLogLevelError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("expected one of: off, error, warn, info, debug")
    }
}

impl std::error::Error for ParseRunLogLevelError {}

impl FromStr for RunLogLevel {
    type Err = ParseRunLogLevelError;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        Self::parse(value)
    }
}

impl fmt::Display for RunLogLevel {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Off => "off",
            Self::Error => "error",
            Self::Warn => "warn",
            Self::Info => "info",
            Self::Debug => "debug",
        })
    }
}

static LEVELS: OnceLock<RwLock<HashMap<String, RunLogLevel>>> = OnceLock::new();

fn levels() -> &'static RwLock<HashMap<String, RunLogLevel>> {
    LEVELS.get_or_init(RwLock::default)
}

/// Set or replace the explicit threshold for a raw run identity.
/// Descendants inherit it unless they have a nearer explicit threshold.
pub(crate) fn set_run_log_level(run: &str, level: RunLogLevel) {
    levels()
        .write()
        .unwrap_or_else(|e| e.into_inner())
        .insert(run.to_owned(), level);
}

/// Remove only this run's explicit threshold, restoring ancestor/default lookup.
pub(crate) fn remove_run_log_level(run: &str) {
    levels()
        .write()
        .unwrap_or_else(|e| e.into_inner())
        .remove(run);
}

/// Use the run's explicit threshold, or the nearest ancestor's by removing
/// trailing dot-separated segments one at a time; default to `RunLogLevel::Info`.
/// Colons and backslashes in raw run identities are opaque, not separators.
pub(crate) fn run_log_level(run: &str) -> RunLogLevel {
    let levels = levels().read().unwrap_or_else(|e| e.into_inner());
    let mut candidate = run;
    loop {
        if let Some(level) = levels.get(candidate) {
            return *level;
        }
        match candidate.rsplit_once('.') {
            Some((parent, _)) => candidate = parent,
            None => return RunLogLevel::Info,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_only_five_exact_levels_and_displays_canonically() {
        for (text, level) in [
            ("off", RunLogLevel::Off),
            ("error", RunLogLevel::Error),
            ("warn", RunLogLevel::Warn),
            ("info", RunLogLevel::Info),
            ("debug", RunLogLevel::Debug),
        ] {
            assert_eq!(RunLogLevel::parse(text), Ok(level));
            assert_eq!(text.parse::<RunLogLevel>(), Ok(level));
            assert_eq!(level.to_string(), text);
        }
        for invalid in [
            "", "trace", "warning", "INFO", "Info", " info", "info ", "all", "0",
        ] {
            assert!(RunLogLevel::parse(invalid).is_err(), "{invalid:?}");
        }
        assert_eq!(RunLogLevel::default(), RunLogLevel::Info);
        assert!(!RunLogLevel::parse("trace")
            .unwrap_err()
            .to_string()
            .is_empty());
    }

    #[test]
    fn from_json_accepts_absence_and_exact_levels() {
        assert_eq!(RunLogLevel::from_json(None), Ok(None));
        for text in ["off", "error", "warn", "info", "debug"] {
            assert_eq!(
                RunLogLevel::from_json(Some(&serde_json::json!(text))),
                Ok(Some(RunLogLevel::parse(text).unwrap()))
            );
        }
    }

    #[test]
    fn from_json_rejects_non_strings_and_invalid_levels() {
        for value in [
            serde_json::json!(null),
            serde_json::json!(false),
            serde_json::json!(1),
            serde_json::json!(1.5),
            serde_json::json!([]),
            serde_json::json!({}),
            serde_json::json!(""),
            serde_json::json!("trace"),
            serde_json::json!("warning"),
            serde_json::json!("INFO"),
            serde_json::json!(" info"),
            serde_json::json!("info "),
        ] {
            assert_eq!(
                RunLogLevel::from_json(Some(&value)),
                Err(ParseRunLogLevelError),
                "{value}"
            );
        }
    }

    #[test]
    fn nearest_ancestor_replacement_and_exact_removal() {
        let root = "registry-nearest";
        let child = "registry-nearest.child";
        let grandchild = "registry-nearest.child.grandchild";
        assert_eq!(run_log_level(grandchild), RunLogLevel::Info);
        set_run_log_level(root, RunLogLevel::Warn);
        assert_eq!(run_log_level(grandchild), RunLogLevel::Warn);
        set_run_log_level(child, RunLogLevel::Debug);
        assert_eq!(run_log_level(grandchild), RunLogLevel::Debug);
        set_run_log_level(child, RunLogLevel::Off);
        assert_eq!(run_log_level(grandchild), RunLogLevel::Off);
        remove_run_log_level(root);
        assert_eq!(run_log_level(grandchild), RunLogLevel::Off);
        remove_run_log_level(child);
        remove_run_log_level(child);
        assert_eq!(run_log_level(grandchild), RunLogLevel::Info);
    }

    #[test]
    fn inheritance_uses_only_dot_boundaries_and_raw_names() {
        let root = r"registry-boundary:raw\name";
        set_run_log_level(root, RunLogLevel::Error);
        assert_eq!(run_log_level(root), RunLogLevel::Error);
        assert_eq!(run_log_level(&format!("{root}.child")), RunLogLevel::Error);
        for suffix in ["other", ":child", r"\child"] {
            assert_eq!(run_log_level(&format!("{root}{suffix}")), RunLogLevel::Info);
        }
        assert_eq!(run_log_level("registry-boundary"), RunLogLevel::Info);
        remove_run_log_level(root);
    }

    #[test]
    fn registry_is_shared_across_threads() {
        let run = "registry-thread";
        std::thread::spawn(move || set_run_log_level(run, RunLogLevel::Debug))
            .join()
            .unwrap();
        assert_eq!(run_log_level(run), RunLogLevel::Debug);
        std::thread::spawn(move || remove_run_log_level(run))
            .join()
            .unwrap();
        assert_eq!(run_log_level(run), RunLogLevel::Info);
    }
}
