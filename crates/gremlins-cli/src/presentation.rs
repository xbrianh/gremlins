//! Shared usage parsing and presentation.

use chrono::{DateTime, Utc};
use gremlins::executor::gremlin::{GremlinStatus, RunUsage};

use crate::display::ColumnSpec;

pub(crate) const LIST_COLUMNS: [ColumnSpec; 14] = {
    use ColumnSpec::{ClampedLeft, Left, Right};
    [
        Left("ID"),
        Left("STATUS"),
        Left("STAGE"),
        Left("DATE"),
        Left("PROJECT"),
        Right("◷"),
        Right("↑"),
        Right("↓"),
        Right("∴"),
        Right("%"),
        Right("Σ↑"),
        Right("↻"),
        Right("$"),
        ClampedLeft("LAUNCH"),
    ]
};

pub(crate) fn listing_row(
    view: &GremlinStatus,
    project: String,
    launch: String,
    usage: &Usage,
    now: DateTime<Utc>,
) -> Vec<String> {
    let mut row = vec![
        view.id.clone(),
        view.status.clone(),
        view.stage.clone(),
        view.started_at.clone(),
        project,
        listing_duration(
            &view.started_at,
            &view.ended_at_display(),
            view.status == "running",
            now,
        ),
    ];
    row.extend(usage.listing_cells());
    row.push(launch);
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
    let elapsed = end.signed_duration_since(start);
    if elapsed < chrono::Duration::zero() {
        return "-".into();
    }
    let seconds = elapsed.num_seconds();
    match seconds {
        0 => "<1s".into(),
        1..=59 => format!("{seconds}s"),
        60..=3599 => format!("{}m{:02}s", seconds / 60, seconds % 60),
        3600..=86399 => format!("{}h{:02}m", seconds / 3600, seconds / 60 % 60),
        _ => format!("{}d{:02}h", seconds / 86400, seconds / 3600 % 24),
    }
}

/// Read a canonical nonnegative integer counter from a usage object.
pub(crate) fn usage_field(usage: Option<&serde_json::Value>, field: &str) -> Option<u64> {
    usage.and_then(|v| v.get(field)).and_then(|v| v.as_u64())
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
    pub cost_usd: Option<f64>,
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
            cost_usd: usage.cost_usd,
        }
    }
}

impl Usage {
    /// Cost is supplied separately because callers may store it outside usage.
    pub fn from_json(usage: Option<&serde_json::Value>, cost: Option<f64>) -> Self {
        Self {
            prompt_tokens: usage_field(usage, "prompt_tokens"),
            completion_tokens: usage_field(usage, "completion_tokens"),
            reasoning_tokens: usage_field(usage, "reasoning_tokens"),
            cached_input_tokens: usage_field(usage, "cached_input_tokens"),
            cache_creation_input_tokens: usage_field(usage, "cache_creation_input_tokens"),
            turns: usage_field(usage, "turns"),
            cost_usd: cost,
        }
    }

    /// Uncached input, completion, reasoning, cache ratio, cumulative prompt, turns, cost.
    pub fn listing_cells(&self) -> [String; 7] {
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
            format_cost_usd(self.cost_usd),
        ]
    }

    /// Prompt, completion, reasoning, cache ratio, cache creation, turns, cost.
    /// The cache denominator may differ from the displayed cumulative prompt count.
    pub fn cells(&self, cache_prompt: Option<u64>) -> [String; 7] {
        let [prompt, completion, reasoning, cache, cost] = self.summary_cells(cache_prompt);
        [
            prompt,
            completion,
            reasoning,
            cache,
            format_token_count(self.cache_creation_input_tokens),
            self.turns
                .map(|n| n.to_string())
                .unwrap_or_else(|| "-".into()),
            cost,
        ]
    }

    /// Prompt, completion, reasoning, cache ratio, cost, using the supplied cache denominator.
    pub fn summary_cells(&self, cache_prompt: Option<u64>) -> [String; 5] {
        [
            format_token_count(self.prompt_tokens),
            format_token_count(self.completion_tokens),
            format_token_count(self.reasoning_tokens),
            format_cache_pct(cache_prompt, self.cached_input_tokens),
            format_cost_usd(self.cost_usd),
        ]
    }
}

pub(crate) fn format_token_count(v: Option<u64>) -> String {
    match v {
        Some(n) => {
            let s = n.to_string();
            let mut result = String::new();
            for (i, c) in s.chars().rev().enumerate() {
                if i > 0 && i % 3 == 0 {
                    result.push(',');
                }
                result.push(c);
            }
            result.chars().rev().collect()
        }
        None => "-".to_string(),
    }
}

pub(crate) fn format_cache_pct(prompt: Option<u64>, cached: Option<u64>) -> String {
    match (prompt, cached) {
        (Some(p), Some(c)) if p > 0 => format!("{:.0}%", (c as f64 / p as f64) * 100.0),
        _ => "-".to_string(),
    }
}

pub(crate) fn format_cost_usd(v: Option<f64>) -> String {
    match v {
        Some(c) => format!("${c:.4}"),
        None => "-".to_string(),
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

/// Placeholder reasoning title shown as soon as the first reasoning chunk of
/// a turn arrives, and the fixed label prefix of the live stats title. Shared
/// by [`stats_title`] and the reasoning band in `screen.rs` so the
/// placeholder→stats handoff can never drift between two hard-coded strings.
pub(crate) const REASONING_PLACEHOLDER_TITLE: &str = "clanking";

/// Finished reasoning title used when the agent calls `Done`. Used by
/// `LiveArea::relabel_reasoning_title` (in `screen.rs`) so the active→finished
/// handoff can never drift between two hard-coded strings.
pub(crate) const REASONING_COMPLETED_TITLE: &str = "clawnked";

/// Format one usage object as the compact token/cache portion of the live
/// stats title: prompt (`↑`), completion (`↓`), and reasoning (`∴`) token
/// counts separated by ` · `, plus a single `cache <pct>%` group derived
/// from `cached_input_tokens / prompt_tokens`.
///
/// `usage` is the per-turn delta; `total` is the cumulative conversation-wide
/// total. Completion (`↓`) and reasoning (`∴`) values are drawn from `total`
/// when available and fall back to `usage` so the title never regresses. Prompt
/// (`↑`) and cache are always sourced from the per-turn `usage`.
/// Missing values render as dashes. A zero or absent prompt denominator
/// renders `cache -` and never divides by zero.
pub(crate) fn usage_title_part(
    usage: Option<&serde_json::Value>,
    total: Option<&serde_json::Value>,
) -> String {
    usage_title_from_counts(
        &Usage::from_json(usage, None),
        &Usage::from_json(total, None),
    )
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

/// HOME counters retain their formatted fields when only part of a run is known.
pub(crate) struct HomeUsageTitle {
    pub input: String,
    pub completion: String,
    pub reasoning: String,
    pub cache: String,
    pub total_input: String,
}

const HOME_USAGE_SEPARATOR: &str = " · ↑";

impl HomeUsageTitle {
    pub fn from_usage(usage: &Usage) -> Self {
        Self {
            input: compact_tokens(
                usage
                    .prompt_tokens
                    .zip(usage.cached_input_tokens)
                    .and_then(|(prompt, cached)| prompt.checked_sub(cached)),
            ),
            completion: compact_tokens(usage.completion_tokens),
            reasoning: compact_tokens(usage.reasoning_tokens),
            cache: format_cache_pct(usage.prompt_tokens, usage.cached_input_tokens),
            total_input: compact_tokens(usage.prompt_tokens),
        }
    }

    pub fn split_title(title: &str) -> (&str, Self) {
        let (prefix, stats) = title
            .split_once(HOME_USAGE_SEPARATOR)
            .unwrap_or((title, ""));
        let field = |marker: &str| {
            stats
                .split(" · ")
                .find_map(|field| field.strip_prefix(marker))
                .unwrap_or("-")
                .to_owned()
        };
        let suffix = Self {
            input: stats
                .split(" · ")
                .next()
                .filter(|value| !value.is_empty())
                .unwrap_or("-")
                .to_owned(),
            completion: field("↓"),
            reasoning: field("∴"),
            cache: field("Cached input % "),
            total_input: field("Σ↑"),
        };
        (prefix, suffix)
    }
}

impl std::fmt::Display for HomeUsageTitle {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "↑{} · ↓{} · ∴{} · Cached input % {} · Σ↑{}",
            self.input, self.completion, self.reasoning, self.cache, self.total_input
        )
    }
}

pub(crate) fn home_stats_title(
    turn: usize,
    stats: Option<&serde_json::Value>,
    totals: Option<&serde_json::Value>,
) -> String {
    let stats = Usage::from_json(stats, None);
    let mut totals = Usage::from_json(totals, None);
    totals.completion_tokens = totals.completion_tokens.or(stats.completion_tokens);
    totals.reasoning_tokens = totals.reasoning_tokens.or(stats.reasoning_tokens);
    format!(
        "{REASONING_PLACEHOLDER_TITLE} · turn {turn} · {}",
        HomeUsageTitle::from_usage(&totals)
    )
}

/// Build the reasoning-stream stats title shown on each `TurnComplete`:
/// the `clanking` header label followed by the turn number and the compact
/// per-turn and cumulative token/cache summary.
pub(crate) fn stats_title(
    turn: usize,
    stats: Option<&serde_json::Value>,
    total: Option<&serde_json::Value>,
) -> String {
    format!(
        "{REASONING_PLACEHOLDER_TITLE} · turn {turn} · {}",
        usage_title_part(stats, total)
    )
}

#[cfg(test)]
mod tests {
    #[test]
    fn persisted_usage_preserves_all_fields_and_missing_values() {
        use super::{RunUsage, Usage};
        assert_eq!(Usage::from(RunUsage::default()), Usage::default());
        assert_eq!(
            Usage::from(RunUsage {
                revision: 0,
                prompt_tokens: Some(0),
                completion_tokens: Some(2),
                reasoning_tokens: Some(3),
                cached_input_tokens: Some(4),
                cache_creation_input_tokens: Some(5),
                turns: Some(6),
                cost_usd: Some(0.125),
            }),
            Usage {
                prompt_tokens: Some(0),
                completion_tokens: Some(2),
                reasoning_tokens: Some(3),
                cached_input_tokens: Some(4),
                cache_creation_input_tokens: Some(5),
                turns: Some(6),
                cost_usd: Some(0.125),
            }
        );
    }

    use super::*;
    use serde_json::json;

    #[test]
    fn missing_and_malformed_counters_are_absent() {
        for value in [json!(null), json!(false), json!(42), json!([]), json!({})] {
            assert_eq!(Usage::from_json(Some(&value), None), Usage::default());
        }
        assert_eq!(Usage::from_json(None, None), Usage::default());
        let malformed = json!({
            "prompt_tokens": -1, "completion_tokens": "12", "reasoning_tokens": 1.5,
            "cached_input_tokens": false, "cache_creation_input_tokens": [], "turns": null,
            "cost_usd": 99
        });
        assert_eq!(Usage::from_json(Some(&malformed), None), Usage::default());
    }

    #[test]
    fn zero_is_not_missing_and_cost_is_supplied_separately() {
        let value = json!({
            "prompt_tokens": 0, "completion_tokens": 0, "reasoning_tokens": 0,
            "cached_input_tokens": 0, "cache_creation_input_tokens": 0, "turns": 0
        });
        let usage = Usage::from_json(Some(&value), Some(0.0));
        assert_eq!(usage.cached_input_tokens, Some(0));
        assert_eq!(
            usage.cells(usage.prompt_tokens),
            ["0", "0", "0", "-", "0", "0", "$0.0000"]
        );
        assert_eq!(Usage::default().cells(None), ["-"; 7]);
    }

    #[test]
    fn cell_order_and_cache_ratios() {
        let value = json!({
            "prompt_tokens": 1000, "completion_tokens": 2000, "reasoning_tokens": 3000,
            "cached_input_tokens": 250, "cache_creation_input_tokens": 4000, "turns": 5000
        });
        let usage = Usage::from_json(Some(&value), Some(1.25));
        assert_eq!(
            usage.cells(usage.prompt_tokens),
            ["1,000", "2,000", "3,000", "25%", "4,000", "5000", "$1.2500"]
        );
        assert_eq!(
            usage.summary_cells(usage.prompt_tokens),
            ["1,000", "2,000", "3,000", "25%", "$1.2500"]
        );
        assert_eq!(format_cache_pct(Some(3), Some(1)), "33%");
        assert_eq!(format_cache_pct(Some(10), Some(15)), "150%");
        assert_eq!(format_cache_pct(Some(u64::MAX), Some(u64::MAX)), "100%");
        assert_eq!(format_cache_pct(Some(10), Some(0)), "0%");
        assert_eq!(format_cache_pct(None, Some(1)), "-");
        assert_eq!(format_cache_pct(Some(10), None), "-");
    }

    #[test]
    fn cache_denominator_is_independent_of_displayed_prompt() {
        let usage = Usage {
            prompt_tokens: Some(10_000),
            cached_input_tokens: Some(750),
            ..Usage::default()
        };
        for (denominator, expected_cache) in [(Some(1_000), "75%"), (Some(0), "-"), (None, "-")] {
            let summary = usage.summary_cells(denominator);
            let full = usage.cells(denominator);
            assert_eq!(summary[0], "10,000");
            assert_eq!(summary[3], expected_cache);
            assert_eq!(full[0], summary[0]);
            assert_eq!(full[3], summary[3]);
        }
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
        assert_eq!(format_token_count(Some(999)), "999");
        assert_eq!(format_token_count(Some(1000)), "1,000");
        assert_eq!(
            format_token_count(Some(u64::MAX)),
            "18,446,744,073,709,551,615"
        );
        assert_eq!(format_cost_usd(Some(1.23456)), "$1.2346");
        assert_eq!(format_cost_usd(None), "-");
    }
}
