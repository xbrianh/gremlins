use std::collections::{HashSet, VecDeque};

use chrono::{DateTime, Utc};
use gremlins::events::UsageStats;
use ratatui::{
    buffer::Buffer,
    layout::Rect,
    style::{Modifier, Style},
    text::{Line, Span},
    widgets::{Paragraph, Widget},
};

use super::{
    motif::glyph,
    render_context::RenderContext,
    theme::DEFAULT_THEME,
    widgets::{LiveAreaWidget, StreamingWidget, TranscriptWidget},
};
use crate::presentation::{compact_tokens, elapsed_duration, format_cache_pct};

#[derive(PartialEq, Eq)]
struct RunningTool {
    id: Option<String>,
    name: String,
}

#[derive(PartialEq, Eq)]
enum Activity {
    WaitingForModel,
    Thinking,
    Writing,
    RunningTool {
        names: VecDeque<RunningTool>,
        pending: usize,
    },
}

struct Turn {
    started: DateTime<Utc>,
    activity: Activity,
    activity_started: DateTime<Utc>,
    last_event: DateTime<Utc>,
    usage: Option<UsageStats>,
    reasoning_chars: u64,
    response_chars: u64,
    seen_tools: HashSet<String>,
}

enum ReasoningPhase {
    Idle,
    Active(Turn),
    Completed { turn: Turn, ended: DateTime<Utc> },
    Superseded,
}

pub(super) struct ReasoningBand {
    stream: StreamingWidget,
    phase: ReasoningPhase,
}

pub(super) fn new_reasoning_band() -> ReasoningBand {
    ReasoningBand {
        stream: StreamingWidget::reasoning(TranscriptWidget::STREAM_MAX_ROWS).with_left_margin(1),
        phase: ReasoningPhase::Idle,
    }
}

impl Turn {
    fn activity(&mut self, activity: Activity, at: DateTime<Utc>) {
        if self.activity != activity {
            self.activity = activity;
            self.activity_started = at;
        }
    }
}

impl ReasoningBand {
    pub(super) fn active(&self) -> bool {
        matches!(self.phase, ReasoningPhase::Active(_))
    }

    pub(super) fn completed(&self) -> bool {
        matches!(self.phase, ReasoningPhase::Completed { .. })
    }

    pub(super) fn supersede(&mut self) {
        if self.completed() {
            self.phase = ReasoningPhase::Superseded;
        }
    }

    pub(super) fn start(&mut self, at: DateTime<Utc>) {
        self.stream.clear();
        self.phase = ReasoningPhase::Active(Turn {
            started: at,
            activity: Activity::WaitingForModel,
            activity_started: at,
            last_event: at,
            usage: None,
            reasoning_chars: 0,
            response_chars: 0,
            seen_tools: HashSet::new(),
        });
    }

    fn turn(&mut self, at: DateTime<Utc>) -> &mut Turn {
        if !self.active() {
            self.start(at);
        }
        let ReasoningPhase::Active(turn) = &mut self.phase else {
            unreachable!()
        };
        turn.last_event = at;
        turn
    }

    pub(super) fn reasoning(&mut self, text: &str, at: DateTime<Utc>) {
        let turn = self.turn(at);
        turn.reasoning_chars += text.chars().count() as u64;
        turn.activity(Activity::Thinking, at);
        self.stream.push_text(text);
    }

    pub(super) fn response(&mut self, text: &str, at: DateTime<Utc>) {
        let turn = self.turn(at);
        turn.response_chars += text.chars().count() as u64;
        turn.activity(Activity::Writing, at);
    }

    pub(super) fn turn_complete(
        &mut self,
        count: usize,
        usage: Option<UsageStats>,
        at: DateTime<Utc>,
    ) {
        let turn = self.turn(at);
        turn.usage = usage;
        turn.reasoning_chars = 0;
        turn.response_chars = 0;
        let activity = if count > 0 {
            Activity::RunningTool {
                names: VecDeque::new(),
                pending: count,
            }
        } else {
            Activity::WaitingForModel
        };
        turn.activity(activity, at);
    }

    pub(super) fn tool_output(&mut self, id: &str, name: &str, at: DateTime<Utc>) {
        if self.turn(at).seen_tools.insert(id.to_owned()) {
            self.tool_started(name, at);
            if let Activity::RunningTool { names, .. } = &mut self.turn(at).activity {
                names.back_mut().expect("just started tool").id = Some(id.to_owned());
            }
        }
    }

    pub(super) fn tool_started(&mut self, name: &str, at: DateTime<Utc>) {
        let turn = self.turn(at);
        let (mut names, pending) =
            match std::mem::replace(&mut turn.activity, Activity::WaitingForModel) {
                Activity::RunningTool { names, pending } => (names, pending),
                _ => (VecDeque::new(), 1),
            };
        names.push_back(RunningTool {
            id: None,
            name: name.to_owned(),
        });
        turn.activity = Activity::RunningTool { names, pending };
        turn.activity_started = at;
    }

    pub(super) fn tool_result(&mut self, id: &str, at: DateTime<Utc>) {
        let turn = self.turn(at);
        if let Activity::RunningTool { names, .. } = &mut turn.activity {
            names.retain(|tool| tool.id.as_deref() != Some(id));
        }
        self.tool_finished(at);
    }

    pub(super) fn tool_finished(&mut self, at: DateTime<Utc>) {
        let turn = self.turn(at);
        if let Activity::RunningTool { names, pending } = &mut turn.activity {
            *pending = pending.saturating_sub(1);
            if let Some(index) = names.iter().position(|tool| tool.id.is_none()) {
                names.remove(index);
            }
            if *pending == 0 {
                turn.activity(Activity::WaitingForModel, at);
            }
        }
    }

    pub(super) fn stream_reset(&mut self, at: DateTime<Utc>) {
        let turn = self.turn(at);
        turn.reasoning_chars = 0;
        turn.response_chars = 0;
        self.stream.clear();
    }

    pub(super) fn complete(&mut self, at: DateTime<Utc>) {
        match &mut self.phase {
            ReasoningPhase::Active(turn) | ReasoningPhase::Completed { turn, .. } => {
                turn.last_event = at
            }
            _ => {}
        }
        if self.active() {
            let ReasoningPhase::Active(turn) =
                std::mem::replace(&mut self.phase, ReasoningPhase::Idle)
            else {
                unreachable!()
            };
            self.phase = ReasoningPhase::Completed { turn, ended: at };
            self.stream.clear();
        }
    }

    fn header(&self, now: DateTime<Utc>) -> Option<Line<'static>> {
        let gold = Style::default()
            .fg(DEFAULT_THEME.heading_primary)
            .add_modifier(Modifier::BOLD);
        let mut spans = vec![Span::styled(
            format!("{} ", glyph::REASONING),
            Style::default().fg(DEFAULT_THEME.chrome),
        )];
        match &self.phase {
            ReasoningPhase::Active(turn) => {
                let frame = (now.timestamp_millis().div_euclid(200))
                    .rem_euclid(glyph::SPINNER.len() as i64) as usize;
                spans.push(Span::styled(
                    format!("{} clanking · ", glyph::SPINNER[frame]),
                    gold,
                ));
                let stale = !matches!(turn.activity, Activity::RunningTool { .. })
                    && (now - turn.last_event).num_seconds() >= 30;
                let activity_style = if stale {
                    Style::default().fg(DEFAULT_THEME.subtle)
                } else {
                    gold
                };
                spans.push(Span::styled(
                    format!(
                        "{} {}",
                        activity_label(&turn.activity),
                        elapsed_duration(turn.activity_started, now)
                    ),
                    activity_style,
                ));
                spans.push(Span::styled(
                    format!(
                        " · {} · {}",
                        elapsed_duration(turn.started, now),
                        usage_segment(turn, true)
                    ),
                    gold,
                ));
            }
            ReasoningPhase::Completed { turn, ended } => spans.push(Span::styled(
                format!(
                    "clawnked · {} · {}",
                    elapsed_duration(turn.started, *ended),
                    usage_segment(turn, false)
                ),
                gold,
            )),
            _ => return None,
        }
        Some(Line::from(spans))
    }

    #[cfg(test)]
    pub(super) fn is_empty(&self) -> bool {
        self.stream.is_empty()
    }

    #[cfg(test)]
    pub(super) fn flush(&mut self) {
        self.stream.flush();
    }
}

fn activity_label(activity: &Activity) -> String {
    match activity {
        Activity::WaitingForModel => "waiting for model".into(),
        Activity::Thinking => "thinking".into(),
        Activity::Writing => "writing".into(),
        Activity::RunningTool { names, .. } => match names.back() {
            None => "running tools".into(),
            Some(tool) if names.len() > 1 => format!("running {} +{}", tool.name, names.len() - 1),
            Some(tool) => format!("running {}", tool.name),
        },
    }
}

fn estimated_counter(exact: Option<u64>, estimate: u64) -> String {
    let value = if estimate > 0 {
        Some(exact.unwrap_or(0).saturating_add(estimate))
    } else {
        exact
    };
    format!(
        "{}{}",
        if estimate > 0 { "~" } else { "" },
        compact_tokens(value)
    )
}

fn usage_segment(turn: &Turn, active: bool) -> String {
    let usage = turn.usage.as_ref();
    let prompt = usage.and_then(|u| u.prompt_tokens);
    let cached = usage.and_then(|u| u.cached_input_tokens);
    let input = prompt.zip(cached).and_then(|(p, c)| p.checked_sub(c));
    // stream_consume.rs::chunk_event explains why streamed text needs character estimates.
    let completion_estimate = if active {
        (turn.reasoning_chars + turn.response_chars).div_ceil(4)
    } else {
        0
    };
    let reasoning_estimate = if active {
        turn.reasoning_chars.div_ceil(4)
    } else {
        0
    };
    format!(
        "↑{} · ↓{} · ∴{} · Cached input % {} · Σ↑{} · ↻{}",
        compact_tokens(input),
        estimated_counter(usage.and_then(|u| u.completion_tokens), completion_estimate),
        estimated_counter(usage.and_then(|u| u.reasoning_tokens), reasoning_estimate),
        format_cache_pct(prompt, cached),
        compact_tokens(prompt),
        usage.map_or_else(|| "-".into(), |u| u.turns.to_string())
    )
}

impl LiveAreaWidget for ReasoningBand {
    fn size_priority(&self) -> i32 {
        20
    }

    fn min_height(&self, width: u16, ctx: &RenderContext) -> u16 {
        u16::from(width > 1 && self.header(ctx.now).is_some())
    }

    fn desired_height(&self, width: u16, ctx: &RenderContext) -> u16 {
        let header = self.min_height(width, ctx);
        if header == 0 {
            0
        } else {
            header.saturating_add(self.stream.desired_height(width, ctx))
        }
    }

    fn max_height(&self, width: u16, ctx: &RenderContext) -> u16 {
        let header = self.min_height(width, ctx);
        if header == 0 {
            0
        } else {
            header.saturating_add(self.stream.max_height(width, ctx))
        }
    }

    fn finalize(&mut self, width: u16) {
        self.stream.finalize(width);
    }

    fn render(&mut self, area: Rect, buf: &mut Buffer, ctx: &RenderContext) {
        if area.height == 0 || area.width <= 1 {
            return;
        }
        let Some(header) = self.header(ctx.now) else {
            return;
        };
        Paragraph::new(header).render(Rect::new(area.x + 1, area.y, area.width - 1, 1), buf);
        self.stream.render(
            Rect::new(area.x, area.y + 1, area.width, area.height - 1),
            buf,
            ctx,
        );
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::Duration;

    fn at(seconds: i64) -> DateTime<Utc> {
        DateTime::from_timestamp(seconds, 0).unwrap()
    }

    enum Event {
        Start,
        Reasoning(&'static str),
        Response(&'static str),
        Usage,
        Tool(&'static str),
        ToolOutput(&'static str, &'static str),
        ToolResult(&'static str),
        Finished,
        Complete,
    }

    #[test]
    fn header_tracks_turn_activity_usage_and_staleness() {
        let usage = UsageStats {
            prompt_tokens: Some(100),
            cached_input_tokens: Some(20),
            completion_tokens: Some(10),
            reasoning_tokens: Some(4),
            turns: 1,
            ..UsageStats::default()
        };
        let mut band = new_reasoning_band();
        assert!(band.header(at(0)).is_none());
        let rows = [
            (
                Event::Start,
                0,
                0,
                "waiting for model <1s · <1s",
                "↓- · ∴-",
                false,
            ),
            (
                Event::Reasoning("abcde"),
                1,
                2,
                "thinking 1s · 2s",
                "↓~2 · ∴~2",
                false,
            ),
            (
                Event::Reasoning("fghij"),
                2,
                3,
                "thinking 2s · 3s",
                "↓~3 · ∴~3",
                false,
            ),
            (
                Event::Response("abcdef"),
                3,
                4,
                "writing 1s · 4s",
                "↓~4 · ∴~3",
                false,
            ),
            (
                Event::Usage,
                5,
                5,
                "running tools <1s · 5s",
                "↓10 · ∴4",
                false,
            ),
            (
                Event::Tool("bash"),
                6,
                36,
                "running bash 30s · 36s",
                "↓10 · ∴4",
                false,
            ),
            (
                Event::Tool("bash"),
                37,
                38,
                "running bash +1 1s · 38s",
                "↓10 · ∴4",
                false,
            ),
            (
                Event::Finished,
                39,
                39,
                "running bash 2s · 39s",
                "↓10 · ∴4",
                false,
            ),
            (
                Event::Finished,
                40,
                70,
                "waiting for model 30s · 1m10s",
                "↓10 · ∴4",
                true,
            ),
            (
                Event::Usage,
                71,
                71,
                "running tools <1s · 1m11s",
                "↓10 · ∴4",
                false,
            ),
            (
                Event::ToolOutput("a", "bash"),
                72,
                72,
                "running bash <1s · 1m12s",
                "↓10 · ∴4",
                false,
            ),
            (
                Event::ToolOutput("b", "grep"),
                73,
                73,
                "running grep +1 <1s · 1m13s",
                "↓10 · ∴4",
                false,
            ),
            (
                Event::ToolResult("b"),
                74,
                74,
                "running bash 1s · 1m14s",
                "↓10 · ∴4",
                false,
            ),
            (
                Event::ToolResult("a"),
                75,
                75,
                "waiting for model <1s · 1m15s",
                "↓10 · ∴4",
                false,
            ),
            (
                Event::Usage,
                76,
                76,
                "running tools <1s · 1m16s",
                "↓10 · ∴4",
                false,
            ),
            (
                Event::ToolOutput("c", "bash"),
                77,
                77,
                "running bash <1s · 1m17s",
                "↓10 · ∴4",
                false,
            ),
            (
                Event::ToolResult("rejected"),
                78,
                78,
                "running bash 1s · 1m18s",
                "↓10 · ∴4",
                false,
            ),
            (
                Event::ToolResult("c"),
                79,
                79,
                "waiting for model <1s · 1m19s",
                "↓10 · ∴4",
                false,
            ),
            (
                Event::Complete,
                80,
                200,
                "clawnked · 1m20s",
                "↓10 · ∴4",
                false,
            ),
        ];
        for (event, time, now, activity, counts, stale) in rows {
            match event {
                Event::Start => band.start(at(time)),
                Event::Reasoning(text) => band.reasoning(text, at(time)),
                Event::Response(text) => band.response(text, at(time)),
                Event::Usage => band.turn_complete(2, Some(usage.clone()), at(time)),
                Event::Tool(name) => band.tool_started(name, at(time)),
                Event::ToolOutput(id, name) => band.tool_output(id, name, at(time)),
                Event::ToolResult(id) => band.tool_result(id, at(time)),
                Event::Finished => band.tool_finished(at(time)),
                Event::Complete => band.complete(at(time)),
            }
            let header = band.header(at(now)).unwrap();
            let text = header.to_string();
            assert!(text.starts_with("◈ "), "{text}");
            assert!(text.contains(activity), "{text}: expected {activity}");
            assert!(text.contains(counts), "{text}: expected {counts}");
            if band.completed() {
                assert!(text.starts_with("◈ clawnked"));
                assert!(!glyph::SPINNER.iter().any(|frame| text.contains(frame)));
                assert!(!text.contains('~'));
            } else {
                let style = header.spans[2].style;
                assert_eq!(
                    style.fg,
                    Some(if stale {
                        DEFAULT_THEME.subtle
                    } else {
                        DEFAULT_THEME.heading_primary
                    })
                );
                assert_eq!(style.add_modifier.contains(Modifier::BOLD), !stale);
            }
            let area = Rect::new(0, 0, 200, 1);
            let mut buf = Buffer::empty(area);
            Paragraph::new(header).render(area, &mut buf);
            assert_eq!(buf[(0, 0)].symbol(), "◈");
            assert_eq!(buf[(0, 0)].fg, DEFAULT_THEME.chrome);
            assert_eq!(buf[(2, 0)].fg, DEFAULT_THEME.heading_primary);
            assert!(buf[(2, 0)].modifier.contains(Modifier::BOLD));
        }
        band.supersede();
        assert!(band.header(at(200)).is_none());
    }

    #[test]
    fn spinner_advances_with_the_render_clock() {
        let mut band = new_reasoning_band();
        band.start(at(0));
        let first = band.header(at(0)).unwrap().to_string();
        let later = band
            .header(at(0) + Duration::milliseconds(200))
            .unwrap()
            .to_string();
        assert_ne!(first, later);
        assert!(first.starts_with("◈ ⠋ clanking"));
        assert!(later.starts_with("◈ ⠙ clanking"));
    }
}
