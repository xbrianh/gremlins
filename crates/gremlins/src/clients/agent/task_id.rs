use std::sync::atomic::{AtomicU64, Ordering};

use gremlins_magic_bus::HIERARCHY_SEPARATOR;

/// Per-process monotonic source of task id segments. A clock-derived value
/// cannot separate siblings spawned microseconds apart, and duplicate segments
/// are exactly the log ambiguity this id exists to remove.
static TASK_SEQ: AtomicU64 = AtomicU64::new(0);

/// Segments are always four lowercase hex digits (`a3f1`), so the counter
/// draws from its low 16 bits and ids repeat every 65 536 task invocations. A
/// repeat can only alias a sibling spawned that many invocations later, which is
/// fine for runs well under that many tasks.
fn next_segment() -> String {
    format!("{:04x}", TASK_SEQ.fetch_add(1, Ordering::Relaxed) & 0xffff)
}

/// Append the launching turn and segment, preserving the full task lineage.
fn extend_task_id(parent: &str, turn: usize, segment: &str) -> String {
    if parent.is_empty() {
        format!("{turn}{HIERARCHY_SEPARATOR}{segment}")
    } else {
        format!("{parent}{HIERARCHY_SEPARATOR}{turn}{HIERARCHY_SEPARATOR}{segment}")
    }
}

pub(super) fn child_task_id(parent: &str, turn: usize) -> String {
    extend_task_id(parent, turn, &next_segment())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashSet;

    #[test]
    fn segments_are_four_hex_digits() {
        for seg in (0..2000).map(|_| next_segment()) {
            assert_eq!(seg.len(), 4, "invalid segment {seg:?}");
            assert!(
                seg.bytes()
                    .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b)),
                "invalid segment {seg:?}"
            );
        }
    }

    #[test]
    fn task_ids_append_turn_segment_pairs() {
        assert_eq!(extend_task_id("", 2, "a3f1"), "2.a3f1");
        assert_eq!(extend_task_id("2.a3f1", 7, "b72e"), "2.a3f1.7.b72e");
        let child = child_task_id("2.a3f1", 7);
        assert_eq!(child.split(HIERARCHY_SEPARATOR).count(), 4);
        let nested = extend_task_id("2.a3f1.7.b72e", 12, "000f");
        assert_eq!(nested, "2.a3f1.7.b72e.12.000f");
        assert_eq!(extend_task_id("", 0, "0000"), "0.0000");
    }

    #[test]
    fn sibling_segments_do_not_collide_in_rapid_succession() {
        let segs: HashSet<String> = (0..1000).map(|_| child_task_id("", 1)).collect();
        assert_eq!(segs.len(), 1000, "sibling segments must be distinct");
    }
}
