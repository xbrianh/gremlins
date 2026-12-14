//! Process-local executor log level, shared by control requests and file writers.
use std::sync::atomic::{AtomicUsize, Ordering};

use log::LevelFilter;
use serde_json::{json, Value};

static LEVEL: AtomicUsize = AtomicUsize::new(encode(LevelFilter::Info));

#[cfg(test)]
pub(crate) static TEST_LEVEL_LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());

const fn encode(level: LevelFilter) -> usize {
    match level {
        LevelFilter::Off => 0,
        LevelFilter::Error => 1,
        LevelFilter::Warn => 2,
        LevelFilter::Info => 3,
        LevelFilter::Debug => 4,
        LevelFilter::Trace => 5,
    }
}

fn decode(value: usize) -> LevelFilter {
    match value {
        0 => LevelFilter::Off,
        1 => LevelFilter::Error,
        2 => LevelFilter::Warn,
        3 => LevelFilter::Info,
        4 => LevelFilter::Debug,
        5 => LevelFilter::Trace,
        _ => unreachable!("invalid encoded log level"),
    }
}

pub fn current() -> LevelFilter {
    decode(LEVEL.load(Ordering::Relaxed))
}

pub fn set(level: LevelFilter) -> LevelFilter {
    decode(LEVEL.swap(encode(level), Ordering::Relaxed))
}

fn name(level: LevelFilter) -> String {
    level.to_string().to_lowercase()
}

pub(crate) fn apply(request: &Value) -> Result<Value, String> {
    if request.get("id").is_some() {
        return Err("per-gremlin log levels are not supported".into());
    }
    let Some(value) = request.get("level") else {
        return Ok(json!({"level": name(current())}));
    };
    let level = match value.as_str() {
        Some("off") => LevelFilter::Off,
        Some("error") => LevelFilter::Error,
        Some("warn") => LevelFilter::Warn,
        Some("info") => LevelFilter::Info,
        Some("debug") => LevelFilter::Debug,
        _ => return Err("accepted log levels: off, error, warn, info, debug".into()),
    };
    let previous = set(level);
    Ok(json!({"level": name(level), "previous": name(previous)}))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn query_change_and_invalid_requests() {
        let _lock = TEST_LEVEL_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        let original = set(LevelFilter::Trace);
        assert_eq!(apply(&json!({})), Ok(json!({"level":"trace"})));
        assert!(apply(&json!({"level":"trace"})).is_err());
        assert_eq!(current(), LevelFilter::Trace);
        for (level, previous) in [("info", "trace"), ("debug", "info"), ("warn", "debug")] {
            assert_eq!(
                apply(&json!({"level":level})),
                Ok(json!({"level":level, "previous":previous}))
            );
        }
        for value in [json!("loud"), json!("trace"), json!(null), json!(3)] {
            let message = apply(&json!({"level":value})).unwrap_err();
            assert_eq!(
                message,
                "accepted log levels: off, error, warn, info, debug"
            );
            assert_eq!(current(), LevelFilter::Warn);
        }
        assert_eq!(
            apply(&json!({"id":"x", "level":"debug"})),
            Err("per-gremlin log levels are not supported".into())
        );
        assert_eq!(apply(&json!({})).unwrap()["level"], "warn");
        for level in ["off", "error", "info", "debug", "warn"] {
            assert_eq!(apply(&json!({"level":level})).unwrap()["level"], level);
        }
        set(original);
    }

    #[test]
    fn level_encoding_round_trips() {
        for (value, level) in [
            LevelFilter::Off,
            LevelFilter::Error,
            LevelFilter::Warn,
            LevelFilter::Info,
            LevelFilter::Debug,
            LevelFilter::Trace,
        ]
        .into_iter()
        .enumerate()
        {
            assert_eq!(encode(level), value);
            assert_eq!(decode(value), level);
        }
    }
}
