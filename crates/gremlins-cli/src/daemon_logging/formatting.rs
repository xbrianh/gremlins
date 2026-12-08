//! Byte-stable daemon file records; bus payloads remain unescaped.
use std::io::Write;

use gremlins::events::EventKind;
use gremlins_magic_bus::DispatchEvent;
use log::{Level, LevelFilter};

pub(super) fn write_event(
    file: &mut impl Write,
    threshold: LevelFilter,
    event: &DispatchEvent<EventKind>,
) {
    let EventKind::LogLine { level, line } = event.kind() else {
        return;
    };
    let level = Level::from(*level);
    if level <= threshold {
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
        fn corr_id_line_breaks_are_escaped_reversibly() {
            let corr = CorrId::new()
                .with_run("r")
                .with_stage("build\nsecond\r:x\\y");
            let event = DispatchEvent::new(
                corr.clone(),
                EventKind::LogLine {
                    level: LogLevel::Info,
                    line: "msg".into(),
                },
            );
            let mut output = Vec::new();
            write_event(&mut output, LevelFilter::Info, &event);
            let text = String::from_utf8(output).unwrap();
            assert_eq!(text.lines().count(), 1);
            let field = text.split(' ').nth(2).unwrap();
            assert!(!field.contains('\n') && !field.contains('\r'));
            let decoded = CorrId::from_str(&unescape_field(field)).unwrap();
            assert_eq!(decoded.to_string(), corr.to_string());
        }
    }
}
