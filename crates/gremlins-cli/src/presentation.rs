//! Shared usage parsing and presentation.

use chrono::{DateTime, Utc};
use gremlins::executor::gremlin::{GremlinStatus, RunUsage};

use crate::display::ColumnSpec;

pub(crate) const DURATION_HEADER: &str = "◷";
pub(crate) const DURATION_LABEL: &str = "whole run including pauses";

pub(crate) const USAGE_HEADERS: [&str; 6] = ["↑", "↓", "∴", "%", "Σ↑", "↻"];
pub(crate) const USAGE_COLUMN_COUNT: usize = USAGE_HEADERS.len();

pub(crate) const USAGE_LABELS: [&str; USAGE_COLUMN_COUNT] = [
    "uncached input (prompt minus cached)",
    "completion tokens",
    "reasoning tokens",
    "cached input / prompt",
    "prompt including cached",
    "turns",
];

pub(crate) const LIST_COLUMNS: [ColumnSpec; 13] = {
    use ColumnSpec::{ClampedLeft, Left, Right};
    [
        Left("ID"),
        Left("STATUS"),
        Left("STAGE"),
        Left("DATE"),
        Left("PROJECT"),
        Right(DURATION_HEADER),
        Right(USAGE_HEADERS[0]),
        Right(USAGE_HEADERS[1]),
        Right(USAGE_HEADERS[2]),
        Right(USAGE_HEADERS[3]),
        Right(USAGE_HEADERS[4]),
        Right(USAGE_HEADERS[5]),
        ClampedLeft("LAUNCH"),
    ]
};

pub(crate) fn listing_error_row(id: &str, error: &str) -> Vec<String> {
    let mut row = vec![String::new(); LIST_COLUMNS.len()];
    row[0] = id.to_owned();
    row[1] = "error".to_owned();
    row[LIST_COLUMNS.len() - 1] = error.to_owned();
    row
}

pub(crate) fn listing_row(
    view: &GremlinStatus,
    project: String,
    launch: String,
    usage: &Usage,
    now: DateTime<Utc>,
) -> Vec<String> {
    format_listing_cells(
        ListingCells {
            id: &view.id,
            status: &view.status,
            stage: &view.stage,
            started: &view.started_at,
            ended: &view.ended_at_display(),
            project,
            usage,
            launch,
        },
        now,
    )
}

pub(crate) fn listing_summary_row(
    status: &gremlins::executor::gremlin::RunListingStatus,
    project: String,
    now: DateTime<Utc>,
) -> Vec<String> {
    format_listing_cells(
        ListingCells {
            id: &status.id,
            status: &status.status,
            stage: &status.root_stage,
            started: &status.started_at,
            ended: &status.ended_at,
            project,
            usage: &Usage::from(status.usage),
            launch: status.launch_cmd.clone(),
        },
        now,
    )
}

struct ListingCells<'a> {
    id: &'a str,
    status: &'a str,
    stage: &'a str,
    started: &'a str,
    ended: &'a str,
    project: String,
    usage: &'a Usage,
    launch: String,
}

fn format_listing_cells(cells: ListingCells<'_>, now: DateTime<Utc>) -> Vec<String> {
    let mut row = vec![
        cells.id.to_owned(),
        cells.status.to_owned(),
        cells.stage.to_owned(),
        cells.started.to_owned(),
        cells.project,
        listing_duration(cells.started, cells.ended, cells.status == "running", now),
    ];
    row.extend(cells.usage.listing_cells());
    row.push(cells.launch);
    row
}

/// Strict RFC 3339 timestamps; invalid, missing, or reversed intervals are absent.
/// Running rows use `now`, ignoring any stale recorded end time.
pub(crate) fn listing_duration(
    started: &str,
    ended: &str,
    running: bool,
    now: DateTime<Utc>,
) -> String {
    let Ok(start) = DateTime::parse_from_rfc3339(started) else {
        return "-".into();
    };
    let end = if running {
        now
    } else {
        let Ok(end) = DateTime::parse_from_rfc3339(ended) else {
            return "-".into();
        };
        end.with_timezone(&Utc)
    };
    elapsed_duration(start.with_timezone(&Utc), end)
}

pub(crate) fn elapsed_duration(start: DateTime<Utc>, end: DateTime<Utc>) -> String {
    let elapsed = end.signed_duration_since(start);
    if elapsed < chrono::Duration::zero() {
        return "-".into();
    }
    format_whole_seconds(elapsed.num_seconds())
}

pub(crate) fn format_duration_secs(seconds: f64) -> String {
    if seconds < 0.0 {
        return "-".into();
    }
    format_whole_seconds(seconds as i64)
}

fn format_whole_seconds(seconds: i64) -> String {
    match seconds {
        0 => "<1s".into(),
        1..=59 => format!("{seconds}s"),
        60..=3599 => format!("{}m{:02}s", seconds / 60, seconds % 60),
        3600..=86399 => format!("{}h{:02}m", seconds / 3600, seconds / 60 % 60),
        _ => format!("{}d{:02}h", seconds / 86400, seconds / 3600 % 24),
    }
}

/// Parsed usage counters, preserving the distinction between zero and missing.
#[derive(Debug, Default, Clone, PartialEq)]
pub(crate) struct Usage {
    pub prompt_tokens: Option<u64>,
    pub completion_tokens: Option<u64>,
    pub reasoning_tokens: Option<u64>,
    pub cached_input_tokens: Option<u64>,
    pub cache_creation_input_tokens: Option<u64>,
    pub turns: Option<u64>,
}

impl From<RunUsage> for Usage {
    fn from(usage: RunUsage) -> Self {
        Self {
            prompt_tokens: usage.prompt_tokens,
            completion_tokens: usage.completion_tokens,
            reasoning_tokens: usage.reasoning_tokens,
            cached_input_tokens: usage.cached_input_tokens,
            cache_creation_input_tokens: usage.cache_creation_input_tokens,
            turns: usage.turns,
        }
    }
}

impl Usage {
    /// Uncached input, completion, reasoning, cache ratio, cumulative prompt, turns.
    pub fn listing_cells(&self) -> [String; USAGE_COLUMN_COUNT] {
        let uncached_input = self
            .prompt_tokens
            .zip(self.cached_input_tokens)
            .and_then(|(prompt, cached)| prompt.checked_sub(cached));
        [
            listing_tokens(uncached_input),
            listing_tokens(self.completion_tokens),
            listing_tokens(self.reasoning_tokens),
            format_cache_pct(self.prompt_tokens, self.cached_input_tokens),
            listing_tokens(self.prompt_tokens),
            listing_tokens(self.turns),
        ]
    }
}

pub(crate) fn format_cache_pct(prompt: Option<u64>, cached: Option<u64>) -> String {
    match (prompt, cached) {
        (Some(p), Some(c)) if p > 0 => format!("{:.0}%", (c as f64 / p as f64) * 100.0),
        _ => "-".to_string(),
    }
}

/// Listing-only SI counts rounded half-up to three significant digits, capped at B.
/// Integer arithmetic avoids precision loss and overflow even at `u64::MAX`.
pub(crate) fn listing_tokens(value: Option<u64>) -> String {
    let Some(value) = value else {
        return "-".into();
    };
    if value < 1_000 {
        return value.to_string();
    }
    let value = u128::from(value);
    let digits = value.ilog10() + 1;
    let quantum = 10_u128.pow(digits - 3);
    let rounded = (value + quantum / 2) / quantum * quantum;
    let suffixes = ["", "k", "M", "B"];
    let mut unit = 0;
    let mut scale = 1_u128;
    while rounded >= scale * 1_000 && unit + 1 < suffixes.len() {
        scale *= 1_000;
        unit += 1;
    }
    let decimals = 2_usize.saturating_sub((rounded / scale).ilog10() as usize);
    let factor = 10_u128.pow(decimals as u32);
    let scaled = rounded * factor / scale;
    let mut text = if decimals == 0 {
        scaled.to_string()
    } else {
        format!(
            "{}.{:0width$}",
            scaled / factor,
            scaled % factor,
            width = decimals
        )
    };
    if decimals > 0 {
        text = text.trim_end_matches('0').trim_end_matches('.').to_owned();
    }
    format!("{text}{}", suffixes[unit])
}

/// Compact counts: raw below 1000, one-decimal thousands, two-decimal
/// millions (trimming the second decimal when zero). Promote at 999_950.
pub(crate) fn compact_tokens(value: Option<u64>) -> String {
    match value {
        None => "-".to_string(),
        Some(v) if v < 1_000 => v.to_string(),
        Some(v) if v < 999_950 => format!("{:.1}k", v as f64 / 1_000.0),
        Some(v) => {
            let s = format!("{:.2}M", v as f64 / 1_000_000.0);
            if s.ends_with("0M") && s.as_bytes()[s.len() - 4] == b'.' {
                let mut trimmed = s.into_bytes();
                trimmed.remove(trimmed.len() - 2);
                String::from_utf8(trimmed).unwrap()
            } else {
                s
            }
        }
    }
}

/// Format per-turn prompt/cache and cumulative completion/reasoning counters.
pub(crate) fn usage_title_from_counts(usage: &Usage, total: &Usage) -> String {
    let completion = total.completion_tokens.or(usage.completion_tokens);
    let reasoning = total.reasoning_tokens.or(usage.reasoning_tokens);
    format!(
        "↑{} · ↓{} · ∴{} · cache {}",
        compact_tokens(usage.prompt_tokens),
        compact_tokens(completion),
        compact_tokens(reasoning),
        format_cache_pct(usage.prompt_tokens, usage.cached_input_tokens)
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cell_order_and_cache_ratios() {
        let usage = Usage {
            prompt_tokens: Some(1000),
            completion_tokens: Some(2000),
            reasoning_tokens: Some(3000),
            cached_input_tokens: Some(250),
            cache_creation_input_tokens: Some(4000),
            turns: Some(5000),
        };
        assert_eq!(
            usage.listing_cells(),
            ["750", "2k", "3k", "25%", "1k", "5k"]
        );
        assert_eq!(format_cache_pct(Some(3), Some(1)), "33%");
        assert_eq!(format_cache_pct(Some(10), Some(15)), "150%");
        assert_eq!(format_cache_pct(Some(u64::MAX), Some(u64::MAX)), "100%");
        assert_eq!(format_cache_pct(Some(10), Some(0)), "0%");
        assert_eq!(format_cache_pct(None, Some(1)), "-");
        assert_eq!(format_cache_pct(Some(10), None), "-");
    }

    #[test]
    fn listing_rounding_boundaries() {
        for (value, expected) in [
            (0, "0"),
            (999, "999"),
            (1_000, "1k"),
            (1_004, "1k"),
            (1_005, "1.01k"),
            (9_994, "9.99k"),
            (9_995, "10k"),
            (99_949, "99.9k"),
            (99_950, "100k"),
            (999_499, "999k"),
            (999_500, "1M"),
            (1_234_999, "1.23M"),
            (1_235_000, "1.24M"),
            (999_500_000, "1B"),
            (999_500_000_000, "1000B"),
            (1_235_000_000_000, "1240B"),
            (u64::MAX, "18400000000B"),
        ] {
            assert_eq!(listing_tokens(Some(value)), expected, "{value}");
        }
        assert_eq!(listing_tokens(None), "-");
    }

    #[test]
    fn listing_duration_boundaries() {
        let start = "2026-01-01T00:00:00Z";
        let base = DateTime::parse_from_rfc3339(start)
            .unwrap()
            .with_timezone(&Utc);
        for (seconds, expected) in [
            (0, "<1s"),
            (1, "1s"),
            (59, "59s"),
            (60, "1m00s"),
            (61, "1m01s"),
            (94, "1m34s"),
            (3599, "59m59s"),
            (3600, "1h00m"),
            (3660, "1h01m"),
            (3720, "1h02m"),
            (86399, "23h59m"),
            (86400, "1d00h"),
            (90000, "1d01h"),
            (187200, "2d04h"),
        ] {
            let now = base + chrono::Duration::seconds(seconds);
            assert_eq!(listing_duration(start, "bad", true, now), expected);
            assert_eq!(
                listing_duration(start, &now.to_rfc3339(), false, base),
                expected
            );
        }
        let subsecond = base + chrono::Duration::milliseconds(999);
        assert_eq!(listing_duration(start, "", true, subsecond), "<1s");
        assert_eq!(
            listing_duration(start, &subsecond.to_rfc3339(), false, base),
            "<1s"
        );
        let earlier = base - chrono::Duration::milliseconds(1);
        assert_eq!(
            listing_duration(start, &earlier.to_rfc3339(), false, base),
            "-"
        );
    }

    #[test]
    fn formatting_boundaries() {
        for (value, expected) in [
            (0, "0"),
            (999, "999"),
            (1000, "1.0k"),
            (999_949, "999.9k"),
            (999_950, "1.0M"),
            (1_230_000, "1.23M"),
            (1_200_000, "1.2M"),
        ] {
            assert_eq!(compact_tokens(Some(value)), expected);
        }
        assert_eq!(compact_tokens(None), "-");
    }
}
