//! Byte-stable daemon file records; bus payloads remain unescaped.
use std::io::Write;

use gremlins::events::EventKind;
use gremlins::executor::daemon_log_level;
use gremlins_magic_bus::DispatchEvent;
use log::Level;

pub(super) fn write_event(file: &mut impl Write, event: &DispatchEvent<EventKind>) {
    if event.corr_id().daemon().is_none() || event.corr_id().run().is_some() {
        return;
    }
    let EventKind::LogLine { level, line } = event.kind() else {
        return;
    };
    let level = Level::from(*level);
    if level <= daemon_log_level::current() {
        let _ = writeln!(
            file,
            "{} {} {} {}",
            event.ts().wall_millis(),
            level,
            escape_field(&event.corr_id().to_string()),
            escape_field(line)
        );
    }
}

/// Line-safe, reversible encoding shared by the correlation and message fields.
fn escape_field(value: &str) -> String {
    value
        .replace('\\', "\\\\")
        .replace('\r', "\\r")
        .replace('\n', "\\n")
}

#[cfg(test)]
daemon_logging_tests! {
        mod tests {
        use super::*;
        use gremlins::events::{CorrId, LogLevel};
        use std::str::FromStr;

        fn unescape_field(value: &str) -> String {
            let mut out = String::new();
            let mut chars = value.chars();
            while let Some(c) = chars.next() {
                if c != '\\' {
                    out.push(c);
                    continue;
                }
                match chars.next() {
                    Some('n') => out.push('\n'),
                    Some('r') => out.push('\r'),
                    Some(other) => out.push(other),
                    None => out.push('\\'),
                }
            }
            out
        }

        #[test]
        fn scope_guard_excludes_rootless_and_run_events_at_every_threshold() {
            for threshold in [
                log::LevelFilter::Off,
                log::LevelFilter::Error,
                log::LevelFilter::Warn,
                log::LevelFilter::Info,
                log::LevelFilter::Debug,
                log::LevelFilter::Trace,
            ] {
                let _level = crate::daemon_logging::test_level::set(threshold);
                for level in [LogLevel::Error, LogLevel::Warn, LogLevel::Info, LogLevel::Debug] {
                    let mut output = Vec::new();
                    for corr in [
                        CorrId::new(),
                        CorrId::new().with_run("isolated"),
                        CorrId::new().with_run("isolated").with_stage("build"),
                    ] {
                        write_event(&mut output, &DispatchEvent::new(
                            corr, EventKind::log_line(level, "run-only"),
                        ));
                    }
                    assert!(output.is_empty(), "{threshold:?}: {level:?}");
                    write_event(&mut output, &DispatchEvent::new(
                        CorrId::new().with_daemon("other"),
                        EventKind::log_line(level, "daemon-only"),
                    ));
                    assert_eq!(!output.is_empty(), Level::from(level) <= threshold);
                }
            }
        }

        #[test]
        fn run_root_line_breaks_are_escaped_reversibly() {
            let corr = CorrId::new().with_run("build\nsecond\r:x\\y");
            let encoded = escape_field(&corr.to_string());
            assert!(!encoded.contains('\n') && !encoded.contains('\r'));
            let decoded = CorrId::from_str(&unescape_field(&encoded)).unwrap();
            assert_eq!(decoded.to_string(), corr.to_string());
        }

        #[test]
        fn corr_id_line_breaks_are_escaped_reversibly() {
            let corr = CorrId::new().with_daemon("build\nsecond\r:x\\y");
            let event = DispatchEvent::new(
                corr.clone(),
                EventKind::LogLine {
                    level: LogLevel::Info,
                    line: "msg".into(),
                },
            );
            let mut output = Vec::new();
            let _level = crate::daemon_logging::test_level::set(log::LevelFilter::Info);
            write_event(&mut output, &event);
            let text = String::from_utf8(output).unwrap();
            assert_eq!(text.lines().count(), 1);
            let field = text.split(' ').nth(2).unwrap();
            assert!(!field.contains('\n') && !field.contains('\r'));
            let decoded = CorrId::from_str(&unescape_field(field)).unwrap();
            assert_eq!(decoded.to_string(), corr.to_string());
        }
    }
}
