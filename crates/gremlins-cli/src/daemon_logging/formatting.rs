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
            event.corr_id(),
            line.replace('\\', "\\\\")
                .replace('\r', "\\r")
                .replace('\n', "\\n")
        );
    }
}
