use std::sync::atomic::{AtomicU64, Ordering};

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
    let task_id = if parent.is_empty() {
        format!("{turn}.{segment}")
    } else {
        format!("{parent}.{turn}.{segment}")
    };
    assert!(
        parse_task_id(&task_id).is_some(),
        "invalid task id: {task_id}"
    );
    task_id
}

fn is_lower_hex4(segment: &str) -> bool {
    segment.len() == 4
        && segment
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}

/// Parse a nonempty lineage of decimal turns and four-digit lowercase hex segments.
pub(super) fn parse_task_id(task_id: &str) -> Option<Vec<(usize, &str)>> {
    let mut parts = task_id.split('.');
    let mut lineage = Vec::new();
    while let Some(turn) = parts.next() {
        if turn.is_empty() || !turn.bytes().all(|b| b.is_ascii_digit()) {
            return None;
        }
        let turn = turn.parse::<usize>().ok()?;
        let segment = parts.next()?;
        if !is_lower_hex4(segment) {
            return None;
        }
        lineage.push((turn, segment));
    }
    Some(lineage)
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
            assert!(is_lower_hex4(&seg), "invalid segment {seg:?}");
        }
    }

    #[test]
    fn task_ids_append_turn_segment_pairs() {
        assert_eq!(extend_task_id("", 2, "a3f1"), "2.a3f1");
        assert_eq!(extend_task_id("2.a3f1", 7, "b72e"), "2.a3f1.7.b72e");
        assert_eq!(parse_task_id(&child_task_id("2.a3f1", 7)).len(), 2);
        let nested = extend_task_id("2.a3f1.7.b72e", 12, "000f");
        assert_eq!(
            parse_task_id(&nested),
            vec![(2, "a3f1"), (7, "b72e"), (12, "000f")]
        );
        assert_eq!(
            parse_task_id(&extend_task_id("", 0, "0000")),
            vec![(0, "0000")]
        );
    }

    fn parse_task_id(task_id: &str) -> Vec<(usize, &str)> {
        super::parse_task_id(task_id).expect("valid task id")
    }

    #[test]
    #[should_panic(expected = "invalid task id")]
    fn task_id_builder_rejects_invalid_segments() {
        extend_task_id("", 3, "A3F1");
    }

    #[test]
    fn parse_task_id_accepts_depth_one_and_two() {
        assert_eq!(super::parse_task_id("3.a3f1"), Some(vec![(3, "a3f1")]));
        assert_eq!(
            super::parse_task_id("3.a3f1.2.b2c4"),
            Some(vec![(3, "a3f1"), (2, "b2c4")])
        );
    }

    #[test]
    fn parse_task_id_rejects_invalid_lineages() {
        for task_id in [
            "",
            "3",
            "3.a3f1.2",
            "x.a3f1",
            "-3.a3f1",
            "+3.a3f1",
            " 3.a3f1",
            ".a3f1",
            "3.",
            "3.a3f",
            "3.a3f10",
            "3.A3f1",
            "3.a3g1",
            "3.é12",
            "3.a3f1.",
            "3.a3f1..b2c4",
            "3.a3f1.2.B2c4",
        ] {
            assert_eq!(super::parse_task_id(task_id), None, "{task_id:?}");
        }
        let overflowing_turn = format!("{}0.a3f1", usize::MAX);
        assert_eq!(super::parse_task_id(&overflowing_turn), None);
    }

    #[test]
    fn sibling_segments_do_not_collide_in_rapid_succession() {
        let segs: HashSet<String> = (0..1000).map(|_| child_task_id("", 1)).collect();
        assert_eq!(segs.len(), 1000, "sibling segments must be distinct");
    }

    #[test]
    fn lower_hex4_requires_exactly_four_lowercase_hex_bytes() {
        for segment in ["0000", "a3f1", "ffff", "0129"] {
            assert!(is_lower_hex4(segment), "{segment:?}");
        }
        for segment in ["", "abc", "abcde", "A3F1", "a3g1", "é12", "１２"] {
            assert!(!is_lower_hex4(segment), "{segment:?}");
        }
    }
}
