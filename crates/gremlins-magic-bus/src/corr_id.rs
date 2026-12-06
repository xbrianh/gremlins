//! Correlation identifiers with segment-aware prefix matching.
//!
//! A [`CorrId`] names a point in the gremlin lifecycle:
//!
//! ```text
//! run -> stage -> task -> launch -> turn -> tool -> attempt
//! ```
//!
//! Prefix matching is deliberately segment-aware rather than string-based:
//! `r:ab` must not match `r:abc` the way a raw `str::starts_with` would.
//! Missing fields in a prefix are wildcards — `r:X:s:foo` matches a full
//! identifier that additionally carries turn/tool/attempt segments.
//!
//! # Daemon root
//!
//! `d:<daemon>` identifies a daemon independently of the run lifecycle. It is
//! exclusive with every other segment. Builders panic on mixed roots and parsing
//! rejects them. Daemon filters match exactly, including dots; the empty prefix
//! still matches every identifier.
//!
//! # Stage type
//!
//! Stage type is producer-supplied descriptive metadata, independent of stage
//! name and identity. It is an exact, optional filter: an omitted prefix type
//! matches any identifier, including legacy identifiers without a type; a set
//! prefix type requires the same type on the identifier.
//!
//! The bus does not infer, cache, or inherit stage type from lifecycle events.
//! It is not an input capability or a liveness guarantee, and is carried only
//! in `CorrId`, not as a separate `DispatchEvent` field.
//!
//! # String form
//!
//! A daemon root renders as `d:<daemon>`. Otherwise the tagged form is `r:<run>:s:<stage>:k:<task>:l:<launch>:t:<turn>:c:<tool>:a:<attempt>:x:<stage_run_id>:q:<turn_token>:y:<stage_type>`, with
//! missing segments omitted entirely. String segment values may contain `:`
//! and `\`; both are escaped on render (`\:` and `\\`) and unescaped on parse,
//! so `to_string().parse::<CorrId>()` always round-trips for a valid
//! identifier. String segments must be non-empty.

use std::fmt;
use std::str::FromStr;

/// Component separator for run, stage, and task identity hierarchies.
pub const HIERARCHY_SEPARATOR: char = '.';

/// A segment-aware correlation identifier.
///
/// Each field is optional; omitted fields are left out of the rendered form
/// entirely (a run-level lifecycle event is just `r:<run>`).
#[derive(Debug, Clone, Default, PartialEq, Eq, Hash)]
pub struct CorrId {
    daemon: Option<String>,
    run: Option<String>,
    stage: Option<String>,
    task: Option<String>,
    launch: Option<String>,
    turn: Option<u64>,
    tool: Option<String>,
    attempt: Option<u32>,
    stage_run_id: Option<String>,
    turn_token: Option<String>,
    stage_type: Option<String>,
}

impl CorrId {
    /// An empty correlation identifier. The empty prefix matches everything.
    pub fn new() -> Self {
        Self::default()
    }

    /// Set an opaque daemon identity, exclusive with all lifecycle segments.
    ///
    /// Panics if the value is empty or any other segment is set.
    pub fn with_daemon(mut self, value: impl Into<String>) -> Self {
        assert!(
            FIELD_SEGMENTS
                .iter()
                .filter(|segment| segment.tag != b'd')
                .all(|segment| (segment.value)(&self).is_none()),
            "daemon correlation ids cannot contain other segments"
        );
        self.daemon = Some(into_segment(value));
        self
    }

    pub fn daemon(&self) -> Option<&str> {
        self.daemon.as_deref()
    }

    fn assert_not_daemon(&self) {
        assert!(
            self.daemon.is_none(),
            "daemon correlation ids cannot contain other segments"
        );
    }

    pub fn with_run(mut self, value: impl Into<String>) -> Self {
        self.assert_not_daemon();
        self.run = Some(into_segment(value));
        self
    }

    pub fn with_stage(mut self, value: impl Into<String>) -> Self {
        self.assert_not_daemon();
        self.stage = Some(into_segment(value));
        self
    }

    /// Set a dot-hierarchical task identity.
    ///
    /// Panics if the value is empty, like the other string segment builders.
    pub fn with_task(mut self, value: impl Into<String>) -> Self {
        self.assert_not_daemon();
        self.task = Some(into_segment(value));
        self
    }

    /// Set an opaque launch identity, matched exactly rather than hierarchically.
    ///
    /// Panics if the value is empty, like the other string segment builders.
    pub fn with_launch(mut self, value: &str) -> Self {
        self.assert_not_daemon();
        self.launch = Some(into_segment(value));
        self
    }

    /// Clear the launch identity while preserving every other segment.
    pub fn without_launch(mut self) -> Self {
        self.launch = None;
        self
    }

    pub fn with_turn(mut self, value: u64) -> Self {
        self.assert_not_daemon();
        self.turn = Some(value);
        self
    }

    pub fn with_tool(mut self, value: impl Into<String>) -> Self {
        self.assert_not_daemon();
        self.tool = Some(into_segment(value));
        self
    }

    pub fn with_attempt(mut self, value: u32) -> Self {
        self.assert_not_daemon();
        self.attempt = Some(value);
        self
    }

    /// Set an opaque stage-run identity, independent of the run hierarchy.
    ///
    /// Panics if the value is empty, like the other string segment builders.
    pub fn with_stage_run_id(mut self, value: impl Into<String>) -> Self {
        self.assert_not_daemon();
        self.stage_run_id = Some(into_segment(value));
        self
    }

    /// Set an opaque caller turn token, independent of the numeric model turn.
    ///
    /// Panics if the value is empty, like the other string segment builders.
    pub fn with_turn_token(mut self, value: impl Into<String>) -> Self {
        self.assert_not_daemon();
        self.turn_token = Some(into_segment(value));
        self
    }

    /// Set the [stage type](crate::corr_id#stage-type).
    ///
    /// Panics if the value is empty, like the other string segment builders.
    pub fn with_stage_type(mut self, value: impl Into<String>) -> Self {
        self.assert_not_daemon();
        self.stage_type = Some(into_segment(value));
        self
    }

    pub fn stage_type(&self) -> Option<&str> {
        self.stage_type.as_deref()
    }

    pub fn turn_token(&self) -> Option<&str> {
        self.turn_token.as_deref()
    }

    pub fn stage_run_id(&self) -> Option<&str> {
        self.stage_run_id.as_deref()
    }

    pub fn run(&self) -> Option<&str> {
        self.run.as_deref()
    }

    pub fn stage(&self) -> Option<&str> {
        self.stage.as_deref()
    }

    pub fn task(&self) -> Option<&str> {
        self.task.as_deref()
    }

    pub fn launch(&self) -> Option<&str> {
        self.launch.as_deref()
    }

    pub fn turn(&self) -> Option<u64> {
        self.turn
    }

    pub fn tool(&self) -> Option<&str> {
        self.tool.as_deref()
    }

    pub fn attempt(&self) -> Option<u32> {
        self.attempt
    }

    /// Whether `value` equals `ancestor` or extends it at a dot boundary.
    ///
    /// Colons and backslashes are opaque characters in these raw values,
    /// not hierarchy separators. No normalization or validation is performed.
    pub fn is_self_or_descendant(value: &str, ancestor: &str) -> bool {
        value
            .strip_prefix(ancestor)
            .is_some_and(|rest| rest.is_empty() || rest.starts_with(HIERARCHY_SEPARATOR))
    }

    /// Segment-aware prefix match.
    ///
    /// Every field set on `prefix` must match the corresponding field on
    /// `self`. A `None` field in `prefix` matches any value.
    ///
    /// **Run**, **stage**, and **task** use ancestor matching only at dot boundaries:
    /// `parent` matches `parent.child` and `parent.child.grand`, but not
    /// `parent:child`. All other fields, including the opaque
    /// **stage-run id**, remain exact-match: `r:ab` does *not* match `r:abc`.
    pub fn matches_prefix(&self, prefix: &CorrId) -> bool {
        FIELD_SEGMENTS.iter().all(|segment| match segment.tag {
            b'r' => matches_ancestor(prefix.run(), self.run()),
            b's' => matches_ancestor(prefix.stage(), self.stage()),
            b'k' => matches_ancestor(prefix.task(), self.task()),
            _ => segment_matches(&(segment.value)(self), &(segment.value)(prefix)),
        })
    }

    /// Values in canonical tag order, shared by rendering and matching.
    fn tagged_segments(&self) -> impl Iterator<Item = (u8, Option<SegmentValue<'_>>)> {
        FIELD_SEGMENTS
            .iter()
            .map(|segment| (segment.tag, (segment.value)(self)))
    }

    /// Parse an exclusive `d:<daemon>` root or the tagged string form, with optional `k:<task>`, `l:<launch>`, `x:<stage_run_id>`,
    /// `q:<turn_token>`, and `y:<stage_type>`.
    ///
    /// Segments must appear in the fixed run -> stage -> task -> launch -> turn -> tool ->
    /// attempt -> stage-run id -> turn token -> stage type order;
    /// each tag may appear at most once. String values may
    /// use `\:` and `\\` escapes for literal `:` and `\` characters.
    pub fn try_parse(s: &str) -> Result<Self, ParseCorrIdError> {
        let parsed = split_segments(s.as_bytes())?;
        interpret_segments(&parsed.segments, parsed.trailing_delimiter)
    }
}

/// Private rendering/matching adapter, not a parsed or public field value.
/// Text is borrowed; numeric fields are losslessly widened to `u64`.
/// Equality keeps text and numbers distinct, even for text such as `"3"`.
#[derive(Clone, Copy, PartialEq, Eq)]
enum SegmentValue<'a> {
    Text(&'a str),
    Number(u64),
}

struct FieldSegment {
    tag: u8,
    value: for<'a> fn(&'a CorrId) -> Option<SegmentValue<'a>>,
}

/// Canonical order, with each tag paired with its value accessor.
/// Parsing uses this order; rendering and matching use the same entries.
const FIELD_SEGMENTS: &[FieldSegment] = &[
    FieldSegment {
        tag: b'd',
        value: |id| id.daemon().map(SegmentValue::Text),
    },
    FieldSegment {
        tag: b'r',
        value: |id| id.run().map(SegmentValue::Text),
    },
    FieldSegment {
        tag: b's',
        value: |id| id.stage().map(SegmentValue::Text),
    },
    FieldSegment {
        tag: b'k',
        value: |id| id.task().map(SegmentValue::Text),
    },
    FieldSegment {
        tag: b'l',
        value: |id| id.launch().map(SegmentValue::Text),
    },
    FieldSegment {
        tag: b't',
        value: |id| id.turn().map(SegmentValue::Number),
    },
    FieldSegment {
        tag: b'c',
        value: |id| id.tool().map(SegmentValue::Text),
    },
    FieldSegment {
        tag: b'a',
        value: |id| id.attempt().map(|value| SegmentValue::Number(value.into())),
    },
    FieldSegment {
        tag: b'x',
        value: |id| id.stage_run_id().map(SegmentValue::Text),
    },
    FieldSegment {
        tag: b'q',
        value: |id| id.turn_token().map(SegmentValue::Text),
    },
    FieldSegment {
        tag: b'y',
        value: |id| id.stage_type().map(SegmentValue::Text),
    },
];

/// A raw `tag:value` segment produced by the structural split.
struct Segment<'a> {
    tag: u8,
    index: usize,
    raw: &'a [u8],
}

/// The result of splitting a correlation id into tagged segments.
struct ParsedSegments<'a> {
    segments: Vec<Segment<'a>>,
    trailing_delimiter: bool,
}

/// Phase 1: split into `tag:value` segments.
///
/// This only cares about structure. A segment begins with a known tag followed
/// by `:`, and its raw value runs to the next unescaped `:` or the end of the
/// input. Only `\:` and `\\` escape pairs are skipped; an invalid escape
/// pair is rejected immediately so that structural errors never mask semantic
/// ones.
fn split_segments(bytes: &[u8]) -> Result<ParsedSegments<'_>, ParseCorrIdError> {
    let mut segments = Vec::new();
    let mut trailing_delimiter = false;
    let mut cursor = 0;

    while cursor < bytes.len() {
        let tag = bytes[cursor];
        let index = FIELD_SEGMENTS
            .iter()
            .position(|segment| segment.tag == tag)
            .ok_or(ParseCorrIdError::UnknownTag)?;

        if cursor + 1 >= bytes.len() || bytes[cursor + 1] != b':' {
            return Err(ParseCorrIdError::MissingColon);
        }
        cursor += 2;

        let value_start = cursor;
        while cursor < bytes.len() {
            match bytes[cursor] {
                b'\\' => {
                    // A trailing backslash stays in the raw value for phase 2
                    // to reject as InvalidEscape.
                    if cursor + 1 < bytes.len() {
                        match bytes[cursor + 1] {
                            b':' | b'\\' => cursor += 2,
                            _ => return Err(ParseCorrIdError::InvalidEscape),
                        }
                    } else {
                        cursor += 1;
                    }
                }
                b':' => break,
                _ => cursor += 1,
            }
        }

        segments.push(Segment {
            tag,
            index,
            raw: &bytes[value_start..cursor],
        });

        if cursor < bytes.len() {
            // The loop broke on an unescaped `:`. Step over it; a delimiter at
            // the very end of the input is reported by phase 2.
            cursor += 1;
            if cursor >= bytes.len() {
                trailing_delimiter = true;
            }
        }
    }

    Ok(ParsedSegments {
        segments,
        trailing_delimiter,
    })
}

/// Phase 2: interpret the raw segments into a [`CorrId`].
fn interpret_segments(
    segments: &[Segment<'_>],
    trailing_delimiter: bool,
) -> Result<CorrId, ParseCorrIdError> {
    if segments.iter().any(|segment| segment.tag == b'd')
        && segments.iter().any(|segment| segment.tag != b'd')
    {
        return Err(ParseCorrIdError::MixedDaemonRoot);
    }
    let mut corr_id = CorrId::new();
    let mut last_index: Option<usize> = None;

    for (position, segment) in segments.iter().enumerate() {
        // split_segments only slices at ASCII delimiter/tag boundaries, so
        // every raw slice is a valid UTF-8 substring of the original `&str`.
        let raw = std::str::from_utf8(segment.raw)
            .expect("raw slice is always a UTF-8 substring of the original input");
        let value = unescape(raw)?;

        if value.is_empty() {
            return Err(ParseCorrIdError::EmptyValue);
        }
        if trailing_delimiter && position + 1 == segments.len() {
            return Err(ParseCorrIdError::TrailingDelimiter);
        }
        if let Some(previous) = last_index {
            if segment.index == previous {
                return Err(ParseCorrIdError::DuplicateTag);
            }
            if segment.index < previous {
                return Err(ParseCorrIdError::OutOfOrder);
            }
        }

        match segment.tag {
            b'd' => corr_id.daemon = Some(value),
            b'r' => corr_id.run = Some(value),
            b's' => corr_id.stage = Some(value),
            b'k' => corr_id.task = Some(value),
            b'l' => corr_id.launch = Some(value),
            b't' => {
                corr_id.turn = Some(
                    value
                        .parse()
                        .map_err(|_| ParseCorrIdError::InvalidInteger)?,
                )
            }
            b'c' => corr_id.tool = Some(value),
            b'a' => {
                corr_id.attempt = Some(
                    value
                        .parse()
                        .map_err(|_| ParseCorrIdError::InvalidInteger)?,
                )
            }
            b'x' => corr_id.stage_run_id = Some(value),
            b'q' => corr_id.turn_token = Some(value),
            b'y' => corr_id.stage_type = Some(value),
            _ => unreachable!("segment tags are validated by split_segments"),
        }

        last_index = Some(segment.index);
    }

    Ok(corr_id)
}

/// Expand `\:` and `\\` escapes in a raw segment value.
fn unescape(raw: &str) -> Result<String, ParseCorrIdError> {
    let mut value = String::with_capacity(raw.len());
    let mut chars = raw.chars();

    while let Some(ch) = chars.next() {
        if ch != '\\' {
            value.push(ch);
            continue;
        }

        match chars.next() {
            Some(':') => value.push(':'),
            Some('\\') => value.push('\\'),
            _ => return Err(ParseCorrIdError::InvalidEscape),
        }
    }

    Ok(value)
}

/// Validate and own a string segment value.
fn into_segment(value: impl Into<String>) -> String {
    let value = value.into();
    assert!(
        !value.is_empty(),
        "correlation-id string segments must be non-empty"
    );
    value
}

/// Escape a string segment value for the tagged form.
fn escape_segment(value: &str) -> String {
    let mut escaped = String::with_capacity(value.len());
    for c in value.chars() {
        match c {
            '\\' => escaped.push_str("\\\\"),
            ':' => escaped.push_str("\\:"),
            _ => escaped.push(c),
        }
    }
    escaped
}

/// Check for equality or ancestry at a dot boundary in a run or task value.
/// A `None` prefix matches anything. Colons are opaque value characters,
/// not ancestry separators; tagged syntax and escaping do not affect this.
fn matches_ancestor(prefix: Option<&str>, event: Option<&str>) -> bool {
    match (prefix, event) {
        (None, _) => true,
        (Some(_), None) => false,
        (Some(prefix), Some(event)) => CorrId::is_self_or_descendant(event, prefix),
    }
}

/// A comparison over optional segment values: `None` is a wildcard.
fn segment_matches<T: PartialEq>(actual: &Option<T>, prefix: &Option<T>) -> bool {
    match prefix {
        None => true,
        Some(expected) => actual.as_ref() == Some(expected),
    }
}

impl fmt::Display for CorrId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut segments: Vec<String> = Vec::new();

        for (tag, value) in self.tagged_segments() {
            let value = match value {
                Some(SegmentValue::Text(value)) => escape_segment(value),
                Some(SegmentValue::Number(value)) => value.to_string(),
                None => continue,
            };
            segments.push(format!("{}:{value}", char::from(tag)));
        }

        f.write_str(&segments.join(":"))
    }
}

impl FromStr for CorrId {
    type Err = ParseCorrIdError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        CorrId::try_parse(s)
    }
}

/// Error returned when a string is not a well-formed correlation identifier.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ParseCorrIdError {
    /// A daemon root is combined with another segment.
    MixedDaemonRoot,
    /// A segment starts with a tag other than `d`, `r`, `s`, `k`, `l`, `t`, `c`, `a`, `x`, `q`, or `y`.
    UnknownTag,
    /// A tag is not followed by `:`.
    MissingColon,
    /// A segment has no value.
    EmptyValue,
    /// The same segment tag appears more than once.
    DuplicateTag,
    /// Segments violate run -> stage -> task -> launch -> turn -> tool -> attempt -> stage-run id -> turn token -> stage type order.
    OutOfOrder,
    /// A `\` escape is not followed by `\` or `:`.
    InvalidEscape,
    /// The string ends with a `:` that is not followed by a segment tag.
    TrailingDelimiter,
    /// A `turn` or `attempt` value is not a valid integer.
    InvalidInteger,
}

impl fmt::Display for ParseCorrIdError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let message = match self {
            Self::MixedDaemonRoot => "daemon correlation ids cannot contain other segments",
            Self::UnknownTag => "unknown segment tag",
            Self::MissingColon => "segment tag not followed by ':'",
            Self::EmptyValue => "empty segment value",
            Self::DuplicateTag => "duplicate segment tag",
            Self::OutOfOrder => "segment tags out of order",
            Self::InvalidEscape => "invalid escape sequence",
            Self::TrailingDelimiter => "trailing ':' without a segment tag",
            Self::InvalidInteger => "invalid integer segment value",
        };
        f.write_str(message)
    }
}

impl std::error::Error for ParseCorrIdError {}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn launch_round_trip_and_exact_prefix() {
        let wire = r"r:P:s:x:k:3.a3f1:l:toolu\:01:t:2";
        let id: CorrId = wire.parse().unwrap();
        assert_eq!(id.launch(), Some("toolu:01"));
        assert_eq!(id.to_string(), wire);
        let prefix = id.clone().without_launch();
        assert!(id.matches_prefix(&prefix));
        assert!(id.matches_prefix(&prefix.clone().with_launch("toolu:01")));
        for launch in ["toolu", "toolu:0", "toolu:01:child", "toolu:01.child"] {
            assert!(!id.matches_prefix(&prefix.clone().with_launch(launch)));
        }
        assert!(!prefix.matches_prefix(&id));
        assert_eq!(prefix.clone().without_launch(), prefix);
        assert_eq!(
            prefix.clone().with_launch("replacement").without_launch(),
            prefix
        );
    }

    fn full() -> CorrId {
        CorrId::new()
            .with_run("abc123")
            .with_stage("reviews/checks")
            .with_turn(3)
            .with_tool("call_0")
            .with_attempt(1)
    }

    #[test]
    fn task_round_trips_in_canonical_order() {
        assert_eq!(full().task(), None);
        for value in ["task", "parent.child", r"opaque:雪\:k:value", ":", "\\"] {
            for base in [CorrId::new(), full()] {
                let id = base.with_task(value.to_owned());
                assert_eq!(id.task(), Some(value));
                assert_eq!(id.to_string().parse::<CorrId>().unwrap(), id);
                assert_eq!(id.with_task("replacement").task(), Some("replacement"));
            }
        }
        let id = full()
            .with_task(r"task:child\leaf")
            .with_stage_run_id("invocation")
            .with_turn_token("token")
            .with_stage_type("agent");
        assert_eq!(
            id.to_string(),
            r"r:abc123:s:reviews/checks:k:task\:child\\leaf:t:3:c:call_0:a:1:x:invocation:q:token:y:agent"
        );
        assert_eq!(id.to_string().parse::<CorrId>().unwrap(), id);
    }

    #[test]
    fn task_launching_turn_selects_descendants() {
        let text = "r:P:s:impl:k:3.a3f1:t:2";
        let parsed = CorrId::try_parse(text).unwrap();
        assert_eq!(parsed.task(), Some("3.a3f1"));
        assert_eq!(parsed.to_string(), text);
        assert!(CorrId::try_parse("r:P:k:3.a3f1:s:impl").is_err());

        let event = CorrId::try_parse("r:P:s:impl:k:3.a3f1.2.b2c4").unwrap();
        for (task, expected) in [
            ("3", true),
            ("3.a3f1", true),
            ("30", false),
            ("3.a3f2", false),
        ] {
            let prefix = CorrId::new()
                .with_run("P")
                .with_stage("impl")
                .with_task(task);
            assert_eq!(event.matches_prefix(&prefix), expected);
        }
    }

    #[test]
    fn inspect_stage_prefix_selects_only_its_subtree() {
        let prefix = CorrId::new().with_stage("inspect");
        for (stage, expected) in [
            ("inspect", true),
            ("inspect.plan", true),
            ("inspector", false),
        ] {
            assert_eq!(
                CorrId::new().with_stage(stage).matches_prefix(&prefix),
                expected
            );
        }
        assert!(!prefix.matches_prefix(&CorrId::new().with_stage("inspect.plan")));
    }

    #[test]
    fn stage_ancestors_match_only_at_dot_boundaries() {
        let prefix = CorrId::new().with_stage("build");
        for (stage, expected) in [
            ("build", true),
            ("build.child", true),
            ("build.child.grand", true),
            ("builder", false),
            ("build:child", false),
            ("build/child", false),
            (r"build\child", false),
            ("other.build", false),
        ] {
            let event = CorrId::new().with_stage(stage);
            assert_eq!(event.matches_prefix(&prefix), expected, "{stage}");
            assert_eq!(event.to_string().parse::<CorrId>().unwrap(), event);
        }
        assert!(!CorrId::new().matches_prefix(&prefix));
        assert!(prefix.matches_prefix(&CorrId::new()));
        assert!(!prefix.matches_prefix(&CorrId::new().with_stage("build.child")));
    }

    #[test]
    fn hierarchical_fields_combine_without_relaxing_opaque_filters() {
        let prefix = CorrId::new()
            .with_run("run")
            .with_stage("stage")
            .with_task("task")
            .with_launch("launch")
            .with_stage_run_id("invocation")
            .with_turn_token("token")
            .with_stage_type("agent")
            .with_tool("tool")
            .with_turn(2)
            .with_attempt(1);
        let event = prefix
            .clone()
            .with_run("run.child")
            .with_stage("stage.child")
            .with_task("task.child");
        assert!(event.matches_prefix(&prefix));
        for mismatch in [
            event.clone().with_launch("launch.child"),
            event.clone().with_stage_run_id("invocation.child"),
            event.clone().with_turn_token("token.child"),
            event.clone().with_stage_type("agent.child"),
            event.clone().with_tool("tool.child"),
            event.clone().with_turn(3),
            event.clone().with_attempt(2),
        ] {
            assert!(!mismatch.matches_prefix(&prefix));
        }
    }

    #[test]
    fn task_parser_validation() {
        for (input, expected) in [
            ("k:", ParseCorrIdError::EmptyValue),
            ("k:a:k:b", ParseCorrIdError::DuplicateTag),
            ("k:a:s:b", ParseCorrIdError::OutOfOrder),
            ("t:1:k:a", ParseCorrIdError::OutOfOrder),
            (r"k:a\z", ParseCorrIdError::InvalidEscape),
            (r"k:a\", ParseCorrIdError::InvalidEscape),
            ("k:a:", ParseCorrIdError::TrailingDelimiter),
            ("k", ParseCorrIdError::MissingColon),
        ] {
            assert_eq!(CorrId::try_parse(input).unwrap_err(), expected, "{input}");
        }
    }

    #[test]
    #[should_panic(expected = "non-empty")]
    fn empty_task_is_rejected() {
        CorrId::new().with_task("");
    }

    #[test]
    fn task_matching_is_optional_and_combines_with_other_fields() {
        let prefix = CorrId::new().with_run("run").with_task("parent");
        let event = full().with_run("run.child").with_task("parent.child");
        assert!(event.matches_prefix(&prefix));
        assert!(event.matches_prefix(&CorrId::new()));
        assert!(!full().with_run("run").matches_prefix(&prefix));
        assert!(!event.matches_prefix(&prefix.clone().with_stage("other")));
        assert!(!event.matches_prefix(&prefix.clone().with_run("other")));
        assert!(!event.matches_prefix(&prefix.clone().with_turn(99)));
        assert!(!event.matches_prefix(&prefix.with_stage_run_id("missing")));
        assert_ne!(full(), full().with_task("parent"));
        for input in ["", "r:X", "s:S:t:1", "r:X:s:S:t:1:c:C:a:1:x:X:q:Q:y:Y"] {
            let legacy: CorrId = input.parse().unwrap();
            assert_eq!(legacy.task(), None);
            assert_eq!(legacy.to_string(), input);
            assert!(legacy.clone().with_task("task").matches_prefix(&legacy));
        }
    }

    #[test]
    fn run_helper_dot_boundary_semantics() {
        for (run, ancestor, expected) in [
            ("", "", true),
            ("child", "", false),
            (".child", "", true),
            ("parent.", "parent", true),
            ("parent..child", "parent", true),
            ("parent.child", "parent.", false),
            (r"parent\child.grand", r"parent\child", true),
            ("雪.child", "雪", true),
        ] {
            assert_eq!(
                CorrId::is_self_or_descendant(run, ancestor),
                expected,
                "run={run:?}, ancestor={ancestor:?}"
            );
        }
    }

    #[test]
    fn optional_matching_supports_text_and_numeric_values() {
        fn check<T: PartialEq + Copy>(value: T, other: T) {
            assert!(segment_matches(&Some(value), &None));
            assert!(segment_matches::<T>(&None, &None));
            assert!(segment_matches(&Some(value), &Some(value)));
            assert!(!segment_matches(&None, &Some(value)));
            assert!(!segment_matches(&Some(other), &Some(value)));
        }

        check("3", "30");
        check(3_u64, 30_u64);
        check(3_u32, 30_u32);
        check(SegmentValue::Text("3"), SegmentValue::Text("30"));
        check(SegmentValue::Number(3), SegmentValue::Number(30));
        assert!(!segment_matches(
            &Some(SegmentValue::Text("3")),
            &Some(SegmentValue::Number(3)),
        ));
    }

    #[test]
    fn display_omits_missing_segments() {
        assert_eq!(CorrId::new().to_string(), "");
        assert_eq!(CorrId::new().with_run("X").to_string(), "r:X");
        assert_eq!(CorrId::new().with_turn(3).to_string(), "t:3");
    }

    #[test]
    fn full_round_trip() {
        let corr_id = full();
        let rendered = "r:abc123:s:reviews/checks:t:3:c:call_0:a:1";
        assert_eq!(corr_id.to_string(), rendered);
        assert_eq!(rendered.parse::<CorrId>().unwrap(), corr_id);
    }

    #[test]
    fn turn_token_round_trips_as_an_opaque_string() {
        assert_eq!(full().turn_token(), None);
        for value in ["caller-turn", r"opaque:雪\:q:value", "00042"] {
            for base in [CorrId::new(), full().with_stage_run_id("stage-run")] {
                let corr_id = base.with_turn_token(value);
                assert_eq!(corr_id.turn_token(), Some(value));
                assert_eq!(corr_id.to_string().parse::<CorrId>().unwrap(), corr_id);
            }
        }
        let corr_id = full()
            .with_stage_run_id("stage-run")
            .with_turn_token(r"e:q\y");
        assert_eq!(corr_id.turn(), Some(3));
        assert_eq!(
            corr_id.to_string(),
            r"r:abc123:s:reviews/checks:t:3:c:call_0:a:1:x:stage-run:q:e\:q\\y"
        );
    }

    #[test]
    fn turn_token_matching_is_exact_and_optional() {
        let prefix = CorrId::new().with_turn_token("A");
        let event = full().with_turn_token("A");
        assert!(event.matches_prefix(&prefix));
        assert!(event.matches_prefix(&full()));
        assert!(event.matches_prefix(&CorrId::new()));
        assert!(!full().matches_prefix(&prefix));
        for value in ["AB", "A:child", "other"] {
            assert!(!full().with_turn_token(value).matches_prefix(&prefix));
        }
        assert!(event.clone().with_turn(99).matches_prefix(&prefix));
        assert!(!event.matches_prefix(&prefix.with_turn(99)));
        assert_ne!(full(), event);
    }

    #[test]
    fn turn_token_parser_validation() {
        for (input, expected) in [
            ("q:", ParseCorrIdError::EmptyValue),
            ("q:a:q:b", ParseCorrIdError::DuplicateTag),
            ("q:a:x:b", ParseCorrIdError::OutOfOrder),
            (r"q:a\z", ParseCorrIdError::InvalidEscape),
            ("q:a:", ParseCorrIdError::TrailingDelimiter),
        ] {
            assert_eq!(CorrId::try_parse(input).unwrap_err(), expected);
        }
    }

    #[test]
    #[should_panic(expected = "non-empty")]
    fn empty_turn_token_is_rejected() {
        CorrId::new().with_turn_token("");
    }

    #[test]
    fn stage_run_id_round_trips_as_an_opaque_string() {
        assert_eq!(full().stage_run_id(), None);
        for value in ["stage-run-123", r"opaque:雪\:x:value", "00042"] {
            for base in [CorrId::new(), full()] {
                let corr_id = base.with_stage_run_id(value.to_owned());
                assert_eq!(corr_id.stage_run_id(), Some(value));
                assert_eq!(corr_id.to_string().parse::<CorrId>().unwrap(), corr_id);
            }
        }
        assert_eq!(
            full().with_stage_run_id(r"e:x\y").to_string(),
            r"r:abc123:s:reviews/checks:t:3:c:call_0:a:1:x:e\:x\\y"
        );
    }

    #[test]
    fn stage_run_id_matching_is_exact_and_optional() {
        let a = full().with_stage_run_id("A");
        let b = full().with_stage_run_id("A:child");
        let prefix = CorrId::new().with_stage_run_id("A");
        assert!(a.matches_prefix(&prefix));
        assert!(!b.matches_prefix(&prefix));
        for value in ["AB", "other"] {
            assert!(!full().with_stage_run_id(value).matches_prefix(&prefix));
        }
        assert!(!full().matches_prefix(&prefix));
        let unset = full();
        assert!(a.matches_prefix(&unset));
        assert!(b.matches_prefix(&unset));
        assert!(a.matches_prefix(&CorrId::new()));
        assert!(b.matches_prefix(&CorrId::new()));
        assert_ne!(full(), a);
    }

    #[test]
    fn stage_run_id_parser_validation() {
        for (input, expected) in [
            ("x:", ParseCorrIdError::EmptyValue),
            ("x:a:x:b", ParseCorrIdError::DuplicateTag),
            ("x:a:r:b", ParseCorrIdError::OutOfOrder),
            (r"x:a\q", ParseCorrIdError::InvalidEscape),
        ] {
            assert_eq!(CorrId::try_parse(input).unwrap_err(), expected);
        }
    }

    #[test]
    #[should_panic(expected = "non-empty")]
    fn empty_stage_run_id_is_rejected() {
        CorrId::new().with_stage_run_id("");
    }

    #[test]
    fn stage_type_round_trips_as_the_last_opaque_segment() {
        assert_eq!(CorrId::new().stage_type(), None);
        for value in ["review", r"opaque:雪\:y:value", "00042", ":", "\\"] {
            for base in [
                CorrId::new(),
                full(),
                full()
                    .with_stage_run_id("stage-run")
                    .with_turn_token("token"),
            ] {
                let corr_id = base.with_stage_type(value.to_owned());
                assert_eq!(corr_id.stage_type(), Some(value));
                assert_eq!(corr_id.to_string().parse::<CorrId>().unwrap(), corr_id);
            }
        }
        let corr_id = full()
            .with_stage_type(r"e:y\z")
            .with_stage_run_id("stage-run")
            .with_turn_token("token");
        assert_eq!(
            corr_id.to_string(),
            r"r:abc123:s:reviews/checks:t:3:c:call_0:a:1:x:stage-run:q:token:y:e\:y\\z"
        );
        assert_eq!(corr_id.stage(), Some("reviews/checks"));
        assert_eq!(corr_id.stage_run_id(), Some("stage-run"));
        assert_eq!(
            corr_id.clone().with_stage_type("replacement").stage_type(),
            Some("replacement")
        );
    }

    #[test]
    fn stage_type_preserves_legacy_forms() {
        for input in [
            "",
            "r:X",
            "s:review",
            "x:stage-run",
            "q:token",
            "r:X:s:review:t:3:c:call:a:1:x:stage-run:q:token",
            r"r:parent\:child:s:review\\checks:x:opaque\:id:q:token",
        ] {
            let legacy: CorrId = input.parse().unwrap();
            assert_eq!(legacy.stage_type(), None);
            assert_eq!(legacy.to_string(), input);
            let typed = legacy.clone().with_stage_type("review");
            assert!(typed.matches_prefix(&legacy));
            assert!(!legacy.matches_prefix(&typed));
            assert_eq!(typed.to_string().parse::<CorrId>().unwrap(), typed);
        }
    }

    #[test]
    fn stage_type_matching_is_exact_and_optional() {
        let prefix = CorrId::new().with_stage_type("A");
        let event = full().with_stage_type("A");
        assert!(event.matches_prefix(&prefix));
        assert!(event.matches_prefix(&full()));
        assert!(event.matches_prefix(&CorrId::new()));
        assert!(full().matches_prefix(&CorrId::new()));
        assert!(!full().matches_prefix(&prefix));
        for value in ["AB", "A:child", "a", "other"] {
            assert!(!full().with_stage_type(value).matches_prefix(&prefix));
        }
        assert_ne!(full(), event);
        assert!(!event.matches_prefix(&prefix.clone().with_stage("other")));
        assert!(!event.matches_prefix(&prefix.clone().with_stage_run_id("A")));
        assert!(!event.matches_prefix(&prefix.clone().with_turn_token("A")));
        let child = event.with_run("parent.child");
        assert!(child.matches_prefix(&prefix.clone().with_run("parent")));
        assert!(!child.matches_prefix(&prefix.with_run("par")));
    }

    #[test]
    fn stage_type_parser_validation() {
        for (input, expected) in [
            ("y:", ParseCorrIdError::EmptyValue),
            ("q:token:y:", ParseCorrIdError::EmptyValue),
            ("y:a:y:b", ParseCorrIdError::DuplicateTag),
            (r"y:a\z", ParseCorrIdError::InvalidEscape),
            (r"y:a\", ParseCorrIdError::InvalidEscape),
            ("y:a:", ParseCorrIdError::TrailingDelimiter),
            ("y", ParseCorrIdError::MissingColon),
        ] {
            assert_eq!(CorrId::try_parse(input).unwrap_err(), expected, "{input}");
        }
        for suffix in ["r:R", "s:S", "t:1", "c:C", "a:1", "x:X", "q:Q"] {
            assert_eq!(
                CorrId::try_parse(&format!("y:type:{suffix}")).unwrap_err(),
                ParseCorrIdError::OutOfOrder
            );
        }
    }

    #[test]
    #[should_panic(expected = "non-empty")]
    fn empty_stage_type_is_rejected() {
        CorrId::new().with_stage_type("");
    }

    #[test]
    fn empty_string_round_trips() {
        assert_eq!(CorrId::new().to_string(), "");
        assert_eq!("".parse::<CorrId>().unwrap(), CorrId::new());
    }

    #[test]
    fn values_with_colons_and_backslashes_round_trip() {
        let corr_id = CorrId::new()
            .with_run("a:b")
            .with_stage("x:s:y")
            .with_tool("c\\d");

        let rendered = corr_id.to_string();
        assert_eq!(rendered, r"r:a\:b:s:x\:s\:y:c:c\\d");
        assert_eq!(rendered.parse::<CorrId>().unwrap(), corr_id);
    }

    #[test]
    fn prefix_is_segment_aware() {
        let corr_id = full();

        assert!(corr_id.matches_prefix(
            &CorrId::new()
                .with_run("abc123")
                .with_stage("reviews/checks")
        ));
        assert!(corr_id.matches_prefix(&CorrId::new()));
        assert!(corr_id.matches_prefix(&CorrId::new().with_attempt(1)));

        assert!(!corr_id.matches_prefix(&CorrId::new().with_run("ab")));
        assert!(!corr_id.matches_prefix(&CorrId::new().with_run("abc123").with_turn(9)));
        assert!(!corr_id.matches_prefix(&CorrId::new().with_stage("reviews")));
    }

    #[test]
    fn dot_run_ancestors_match_at_component_boundaries() {
        for (prefix, event, expected) in [
            ("parent", "parent", true),
            ("parent", "parent.child", true),
            ("parent", "parent.child.grand", true),
            ("parent.child", "parent.child", true),
            ("parent.child", "parent.child.grand", true),
            ("parent.child", "parent", false),
            ("parent.child", "parent.sibling", false),
            ("parent", "parentish.child", false),
            ("parent.child", "parent.children", false),
            ("parent.child", "parent.childish.grand", false),
            ("parent", "other.parent.child", false),
            ("parent", "parent:child", false),
            ("parent", "parent:child.grand", false),
            ("parent:child", "parent:child", true),
            ("parent:child", "parent:child:grand", false),
            ("parent:child", "parent:childish", false),
            ("parent.child", "parent.child:grand", false),
            ("parent:child", "parent:child.grand", true),
            ("parent.child", "parent:child.grand", false),
            ("parent:child", "parent.child:grand", false),
        ] {
            for builder in [CorrId::with_run, CorrId::with_task] {
                assert_eq!(
                    builder(CorrId::new(), event).matches_prefix(&builder(CorrId::new(), prefix)),
                    expected,
                    "prefix {prefix:?}, event {event:?}",
                );
            }
        }
    }

    #[test]
    fn run_ancestor_matches_self_and_descendants() {
        // "parent" matches "parent", "parent.child", "parent.child.grand"
        let prefix = CorrId::new().with_run("parent");

        assert!(CorrId::new().with_run("parent").matches_prefix(&prefix));
        assert!(CorrId::new()
            .with_run("parent.child")
            .matches_prefix(&prefix));
        assert!(CorrId::new()
            .with_run("parent.child.grand")
            .matches_prefix(&prefix));

        // Does NOT match a different run
        assert!(!CorrId::new().with_run("other").matches_prefix(&prefix));
        // Does NOT match substring prefix
        assert!(!CorrId::new().with_run("par").matches_prefix(&prefix));
    }

    #[test]
    fn run_ancestor_nested_prefix_matches_descendants_only() {
        // "parent.child" matches "parent.child" and "parent.child.grand"
        let prefix = CorrId::new().with_run("parent.child");

        assert!(CorrId::new()
            .with_run("parent.child")
            .matches_prefix(&prefix));
        assert!(CorrId::new()
            .with_run("parent.child.grand")
            .matches_prefix(&prefix));

        // Does NOT match parent or sibling
        assert!(!CorrId::new().with_run("parent").matches_prefix(&prefix));
        assert!(!CorrId::new()
            .with_run("parent.sibling")
            .matches_prefix(&prefix));
    }

    #[test]
    fn run_ancestor_exact_leaf_matches_self_only() {
        // "parent.child.grand" matches only itself among these fixtures
        let prefix = CorrId::new().with_run("parent.child.grand");

        assert!(CorrId::new()
            .with_run("parent.child.grand")
            .matches_prefix(&prefix));
        assert!(!CorrId::new()
            .with_run("parent.child")
            .matches_prefix(&prefix));
        assert!(!CorrId::new().with_run("parent").matches_prefix(&prefix));
    }

    #[test]
    fn run_ancestor_with_other_segments_still_matches() {
        // run ancestor match combined with exact match on other fields
        let prefix = CorrId::new().with_run("parent").with_stage("build");

        let child_event = CorrId::new()
            .with_run("parent.child-a")
            .with_stage("build")
            .with_turn(1);

        assert!(child_event.matches_prefix(&prefix));

        // Stage mismatch still fails
        assert!(!CorrId::new()
            .with_run("parent.child-a")
            .with_stage("test")
            .matches_prefix(&prefix));
    }

    #[test]
    fn escaped_colon_is_literal_not_a_hierarchy_separator() {
        let encoded = "r:parent\\:child:s:build";
        let corr_id: CorrId = encoded.parse().unwrap();
        assert_eq!(corr_id.run(), Some("parent:child"));
        assert_eq!(corr_id.stage(), Some("build"));

        let prefix = CorrId::new().with_run("parent:child");
        assert!(corr_id.matches_prefix(&prefix));
        assert!(!corr_id.matches_prefix(&CorrId::new().with_run("parent")));

        assert!(!CorrId::new()
            .with_run("parent:child:grand")
            .matches_prefix(&prefix));
        assert!(CorrId::new()
            .with_run("parent:child.grand")
            .matches_prefix(&prefix));
    }

    #[test]
    fn order_and_uniqueness_are_enforced() {
        assert_eq!(
            CorrId::try_parse("t:3:r:X").unwrap_err(),
            ParseCorrIdError::OutOfOrder
        );
        assert_eq!(
            CorrId::try_parse("r:A:r:B").unwrap_err(),
            ParseCorrIdError::DuplicateTag
        );
        assert_eq!(
            CorrId::try_parse("z:1").unwrap_err(),
            ParseCorrIdError::UnknownTag
        );
        assert_eq!(
            CorrId::try_parse("r:").unwrap_err(),
            ParseCorrIdError::EmptyValue
        );
        assert_eq!(
            CorrId::try_parse("r").unwrap_err(),
            ParseCorrIdError::MissingColon
        );
        assert!(CorrId::try_parse("a:1").is_ok());
    }

    #[test]
    fn parser_rejects_tricky_boundaries() {
        // A value whose first character is a tag char is not a panic; the
        // parser simply sees a tag that is missing its own colon.
        assert!(CorrId::try_parse("r:a:s").is_err());
        assert_eq!(
            CorrId::try_parse("r:X:").unwrap_err(),
            ParseCorrIdError::TrailingDelimiter
        );
        assert_eq!(
            CorrId::try_parse(r"r:a\q").unwrap_err(),
            ParseCorrIdError::InvalidEscape
        );
        assert_eq!(
            CorrId::try_parse(r"r:a\").unwrap_err(),
            ParseCorrIdError::InvalidEscape
        );
    }

    #[test]
    fn invalid_integers_are_reported() {
        assert_eq!(
            CorrId::try_parse("t:not-a-number").unwrap_err(),
            ParseCorrIdError::InvalidInteger
        );
    }

    #[test]
    #[should_panic(expected = "non-empty")]
    fn empty_string_segments_are_rejected() {
        let _ = CorrId::new().with_run("");
    }
}
