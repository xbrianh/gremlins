use super::super::lines::{committed_tool_title, tool_stream_line, CommittedTitleTone};
use super::{LiveAreaWidget, RenderContext, StreamingWidget, TranscriptWidget, TurnEnding};
use crate::presentation::{elapsed_duration, format_duration_secs, usage_title_from_counts, Usage};
use crate::tui::{markdown, motif::spinner_frame, theme::DEFAULT_THEME};
use chrono::{DateTime, Utc};
use gremlins::events::{
    DisplayEnd, EventContext, EventKind, TaskOutcome, ToolDisplay, ToolStatus, TurnStats,
    UsageStats,
};
use ratatui::{
    buffer::{Buffer, CellWidth},
    layout::Rect,
    style::{Modifier, Style},
    text::{Line, Span},
    widgets::{Paragraph, Widget},
};

pub(super) struct CallRow {
    id: String,
    call: String,
    model: String,
    task_kind: String,
    usage: String,
    started_at: Option<DateTime<Utc>>,
    body: Body,
    answer: Option<String>,
}

enum Body {
    Output(StreamingWidget),
    Activity(Activity),
}

impl Body {
    fn stream(&self) -> &StreamingWidget {
        match self {
            Self::Output(stream) => stream,
            Self::Activity(activity) => &activity.stream,
        }
    }

    fn committed_lines(&self, text: &str, width: u16) -> Vec<Line<'static>> {
        match self {
            Self::Activity(activity) => activity.committed_lines(text, width),
            Self::Output(_) => text
                .lines()
                .enumerate()
                .map(|(index, text)| tool_stream_line(text, index))
                .collect(),
        }
    }

    fn committed_body(&self, display: &ToolDisplay, width: u16) -> Vec<Line<'static>> {
        let indent = self.stream().body_indent;
        let lines = self.committed_lines(&display.text, width.saturating_sub(indent));
        let mut body = TranscriptWidget::expand_stream_tail(&lines, width, indent);
        let cap = TranscriptWidget::STREAM_MAX_ROWS as usize;
        match display.keep {
            DisplayEnd::Start => body.truncate(cap),
            DisplayEnd::End => {
                body.drain(..body.len().saturating_sub(cap));
            }
        }
        body
    }
}

struct Activity {
    entries: Vec<Entry>,
    stream: StreamingWidget,
}

impl Activity {
    fn new() -> Self {
        Self {
            entries: Vec::new(),
            stream: StreamingWidget::tool(TranscriptWidget::STREAM_MAX_ROWS),
        }
    }

    fn apply_event(&mut self, event: &EventKind) {
        match event {
            EventKind::StreamChunk { text } | EventKind::ReasoningChunk { text } => {
                self.push_prose(text);
            }
            EventKind::ToolOutputChunk { id, call, .. } => self.start_call(id, call),
            EventKind::ToolResult {
                id,
                call,
                display,
                status,
                ..
            } => {
                self.start_call(id, call);
                self.finish_call(id, *status, display);
            }
            _ => {}
        }
    }

    fn push_prose(&mut self, text: &str) {
        if text.is_empty() {
            return;
        }
        if !matches!(self.entries.last(), Some(Entry::Prose(_))) {
            self.separate_entry();
        }
        self.stream.push_text(text);
        if let Some(Entry::Prose(prose)) = self.entries.last_mut() {
            prose.push_str(text);
        } else {
            self.entries.push(Entry::Prose(text.into()));
        }
    }

    fn start_call(&mut self, id: &str, call: &str) {
        if self
            .entries
            .iter()
            .any(|entry| matches!(entry, Entry::Call { id: key, .. } if key == id))
        {
            return;
        }
        self.separate_entry();
        self.stream.push_text(&format!("▸ {call}"));
        self.entries.push(Entry::Call {
            id: id.into(),
            call: call.into(),
            result: None,
        });
    }

    fn separate_entry(&mut self) {
        if self
            .entries
            .last()
            .is_some_and(|entry| !entry.ends_in_newline())
        {
            self.stream.push_text("\n");
        }
    }

    fn finish_call(&mut self, id: &str, status: ToolStatus, display: &ToolDisplay) {
        let Some(index) = self
            .entries
            .iter()
            .position(|entry| matches!(entry, Entry::Call { id: key, .. } if key == id))
        else {
            return;
        };
        let Entry::Call { result, .. } = &mut self.entries[index] else {
            unreachable!()
        };
        let next = Some((status, display.note.clone()));
        if *result == next {
            return;
        }
        *result = next;
        self.rebuild_tail(index);
    }

    fn rebuild_tail(&mut self, changed: usize) {
        let mut tail = Vec::new();
        let cap = TranscriptWidget::STREAM_MAX_ROWS as usize;
        let mut reached = false;
        for (index, entry) in self.entries.iter().enumerate().rev() {
            if tail.len() == cap {
                break;
            }
            reached |= index == changed;
            let text = entry.text();
            tail.extend(text.lines().rev().take(cap - tail.len()).map(str::to_owned));
        }
        if !reached {
            return;
        }
        tail.reverse();
        let mut text = tail.join("\n");
        if self.entries.last().is_some_and(Entry::ends_in_newline) {
            text.push('\n');
        }
        self.stream.clear();
        self.stream.push_text(&text);
    }

    fn call_count(&self) -> usize {
        self.entries
            .iter()
            .filter(|entry| matches!(entry, Entry::Call { .. }))
            .count()
    }

    fn committed_lines(&self, text: &str, width: u16) -> Vec<Line<'static>> {
        let style = Style::default()
            .fg(DEFAULT_THEME.subtle)
            .add_modifier(Modifier::ITALIC);
        markdown::render_response(text, style, width)
            .into_iter()
            .map(|mapped| {
                let mut line = mapped.line;
                for span in &mut line.spans {
                    span.style = span.style.fg(DEFAULT_THEME.subtle);
                }
                line
            })
            .collect()
    }
}

enum Entry {
    Prose(String),
    Call {
        id: String,
        call: String,
        result: Option<(ToolStatus, Option<String>)>,
    },
}

impl Entry {
    fn ends_in_newline(&self) -> bool {
        match self {
            Self::Prose(text) => text.ends_with('\n'),
            Self::Call { call, result, .. } => match result {
                Some((status, Some(note))) if status.is_unsuccessful() => note.ends_with('\n'),
                _ => call.ends_with('\n'),
            },
        }
    }

    fn text(&self) -> std::borrow::Cow<'_, str> {
        match self {
            Self::Prose(text) => std::borrow::Cow::Borrowed(text),
            Self::Call { call, result, .. } => match result {
                None => format!("▸ {call}"),
                Some((status, note)) if status.is_unsuccessful() => {
                    let note = note
                        .as_ref()
                        .map(|note| format!("  {note}"))
                        .unwrap_or_default();
                    format!("✗ {call}{note}")
                }
                Some(_) => format!("✓ {call}"),
            }
            .into(),
        }
    }
}

impl CallRow {
    pub fn new(id: &str, call: &str) -> Self {
        let mut stream = StreamingWidget::tool(TranscriptWidget::STREAM_MAX_ROWS);
        stream.set_title(call);
        Self {
            id: id.into(),
            call: call.into(),
            model: String::new(),
            task_kind: String::new(),
            usage: String::new(),
            started_at: None,
            body: Body::Output(stream),
            answer: None,
        }
    }

    pub fn id(&self) -> &str {
        &self.id
    }
    pub(super) fn matches_call(&self, call: &str) -> bool {
        !self.call.is_empty() && self.call == call
    }

    pub(super) fn has_task_events(&self) -> bool {
        matches!(self.body, Body::Activity(_))
    }

    pub(super) fn record_call(&mut self, call: &str) {
        if self.call.is_empty() {
            self.call = call.into();
        }
    }

    pub fn body(&self) -> &StreamingWidget {
        self.body.stream()
    }
    fn stream_mut(&mut self) -> &mut StreamingWidget {
        match &mut self.body {
            Body::Output(stream) => stream,
            Body::Activity(activity) => &mut activity.stream,
        }
    }
    fn title(&self) -> Title {
        Title {
            call: if self.call.is_empty() && !self.task_kind.is_empty() {
                format!("Task({})", self.task_kind)
            } else {
                self.call.clone()
            },
            model: self.model.clone(),
            usage: self.usage.clone(),
            elapsed: None,
            note: None,
            count: None,
        }
    }

    fn refresh_title(&mut self, width: u16, now: Option<DateTime<Utc>>) {
        let mut title = self.title();
        title.elapsed = self
            .started_at
            .zip(now)
            .map(|(start, end)| elapsed_duration(start, end));
        let title = title.fit(width.saturating_sub(2));
        self.stream_mut().set_title(&title);
        let prefix = now
            .map(|now| format!("{} ", spinner_frame(now)))
            .unwrap_or_else(|| "◆ ".into());
        self.stream_mut().set_title_prefix(&prefix);
    }

    pub fn push_output(&mut self, call: &str, text: &str, at: DateTime<Utc>) {
        self.started_at.get_or_insert(at);
        if self.call.is_empty() {
            self.call = call.into();
        }
        if let Body::Output(stream) = &mut self.body {
            stream.push_text(text);
        }
    }

    pub fn apply_task_event(&mut self, context: &EventContext, event: &EventKind) {
        if let Some(model) = context.model.as_deref().filter(|model| !model.is_empty()) {
            self.model = model.into();
        }
        if let Some(kind) = context.task_kind.as_deref().filter(|kind| !kind.is_empty()) {
            self.task_kind = kind.into();
        }
        if let EventKind::TurnComplete {
            text,
            stats,
            totals,
            ..
        } = event
        {
            self.usage = usage_title(stats.as_ref(), totals.as_ref());
            if !text.trim().is_empty() {
                self.answer = Some(text.clone());
            }
        }
        self.activity_mut().apply_event(event);
    }

    fn activity_mut(&mut self) -> &mut Activity {
        if let Body::Output(_) = self.body {
            self.body = Body::Activity(Activity::new());
        }
        let Body::Activity(activity) = &mut self.body else {
            unreachable!()
        };
        activity
    }

    pub fn settle(
        mut self,
        call: &str,
        display: &ToolDisplay,
        status: ToolStatus,
        duration_secs: f64,
        width: u16,
    ) -> (CommittedTitle, Vec<Line<'static>>) {
        if self.call.is_empty() {
            self.call = call.into();
        }
        let mut title = self.title();
        title.elapsed = Some(format_duration_secs(duration_secs));
        title.note = display.note.clone();
        if let Body::Activity(activity) = &self.body {
            title.count = Some(activity.call_count());
        }
        let tone = CommittedTitleTone::from_status(status);
        (
            CommittedTitle { title, tone },
            self.body.committed_body(display, width),
        )
    }

    pub fn settle_task(
        self,
        outcome: TaskOutcome,
        width: u16,
    ) -> (CommittedTitle, Vec<Line<'static>>) {
        let mut title = self.title();
        if let Body::Activity(activity) = &self.body {
            title.count = Some(activity.call_count());
        }
        let (tone, note) = match outcome {
            TaskOutcome::Succeeded => (CommittedTitleTone::Settled, None),
            TaskOutcome::Failed => (CommittedTitleTone::Failed, Some("failed".into())),
            TaskOutcome::Cancelled => (CommittedTitleTone::Failed, Some("cancelled".into())),
        };
        title.note = note;
        let body = self
            .answer
            .as_ref()
            .map(|text| {
                self.body
                    .committed_body(&ToolDisplay::new(text, DisplayEnd::Start, None), width)
            })
            .unwrap_or_default();
        (CommittedTitle { title, tone }, body)
    }

    pub fn pending(call: &str) -> CommittedTitle {
        CommittedTitle {
            title: Title {
                call: call.into(),
                ..Title::default()
            },
            tone: CommittedTitleTone::Settled,
        }
    }

    pub fn end(self, ending: TurnEnding) -> (CommittedTitle, StreamingWidget) {
        let mut title = self.title();
        title.note = Some(
            match ending {
                TurnEnding::Completed => "no result",
                TurnEnding::CutShort => "interrupted",
            }
            .into(),
        );
        let tone = match ending {
            TurnEnding::Completed => CommittedTitleTone::Settled,
            TurnEnding::CutShort => CommittedTitleTone::Failed,
        };
        let stream = match self.body {
            Body::Output(stream) => stream,
            Body::Activity(activity) => activity.stream,
        };
        (CommittedTitle { title, tone }, stream)
    }

    pub fn displayed_tail_is_blank(&self, width: u16, rows: u16, ctx: &RenderContext) -> bool {
        self.body().displayed_tail_is_blank(width, rows, ctx)
    }
}

pub(super) struct CommittedTitle {
    title: Title,
    tone: CommittedTitleTone,
}

impl CommittedTitle {
    pub(super) fn line(&self, inner_width: u16) -> Line<'static> {
        if inner_width <= 2 {
            return Line::from(self.tone.marker(inner_width));
        }
        committed_tool_title(&self.title.fit(inner_width - 2), self.tone)
    }
}

#[derive(Default)]
struct Title {
    call: String,
    model: String,
    usage: String,
    elapsed: Option<String>,
    note: Option<String>,
    count: Option<usize>,
}

impl Title {
    fn fit(&self, width: u16) -> String {
        let call = sanitize(&self.call);
        let model = sanitize(&self.model);
        let usage = sanitize(&self.usage);
        let elapsed = self.elapsed.as_deref().unwrap_or_default();
        let note = sanitize(self.note.as_deref().unwrap_or_default());
        let fields = [
            (!model.is_empty()).then(|| format!(" ({model})")),
            (!usage.is_empty()).then(|| format!("  {usage}")),
            (!elapsed.is_empty()).then(|| format!("  {elapsed}")),
            (!note.is_empty()).then(|| format!("  {note}")),
        ];
        let count = self
            .count
            .map(|count| format!("  {count} {}", if count == 1 { "call" } else { "calls" }))
            .unwrap_or_default();
        let facts = fields.iter().flatten().cloned().collect::<String>() + &count;
        if call.cell_width().saturating_add(facts.cell_width()) <= width {
            return call + &facts;
        }
        if facts.cell_width() < width {
            return shorten(&call, width - facts.cell_width()) + &facts;
        }
        let minimum_call = u16::from(!call.is_empty());
        if count.cell_width().saturating_add(minimum_call) > width {
            return shorten(&call, width);
        }
        let mut remaining = width - count.cell_width() - minimum_call;
        let mut selected = fields.each_ref().map(|_| String::new());
        for index in (0..fields.len()).rev() {
            if let Some(field) = &fields[index] {
                let prefix = if index == 0 { 1 } else { 2 };
                if remaining > prefix {
                    selected[index] = shorten(field, remaining);
                    remaining -= selected[index].cell_width();
                }
            }
        }
        let facts = selected.concat() + &count;
        shorten(&call, width - facts.cell_width()) + &facts
    }
}

fn sanitize(text: &str) -> String {
    text.replace(['\n', '\r'], " ")
}

fn clip(text: &str, width: u16) -> String {
    let mut clipped = String::new();
    let mut used = 0;
    for grapheme in Line::from(text).spans[0].styled_graphemes(Style::default()) {
        let cells = grapheme.symbol.cell_width();
        if cells > width.saturating_sub(used) {
            break;
        }
        clipped.push_str(grapheme.symbol);
        used += cells;
    }
    clipped
}

fn shorten(call: &str, width: u16) -> String {
    if call.cell_width() <= width {
        return call.into();
    }
    if width == 0 {
        return String::new();
    }
    clip(call, width - 1) + "…"
}

fn usage_title(stats: Option<&TurnStats>, totals: Option<&UsageStats>) -> String {
    if stats.is_none() && totals.is_none() {
        return String::new();
    }
    let usage = Usage {
        prompt_tokens: stats.and_then(|s| s.prompt_tokens),
        completion_tokens: stats.and_then(|s| s.completion_tokens),
        reasoning_tokens: stats.and_then(|s| s.reasoning_tokens),
        cached_input_tokens: stats.and_then(|s| s.cached_input_tokens),
        ..Default::default()
    };
    let total = Usage {
        completion_tokens: totals.and_then(|s| s.completion_tokens),
        reasoning_tokens: totals.and_then(|s| s.reasoning_tokens),
        ..Default::default()
    };
    usage_title_from_counts(&usage, &total)
}

impl LiveAreaWidget for CallRow {
    fn min_height(&self, width: u16, _ctx: &RenderContext) -> u16 {
        u16::from(width > 0)
    }
    fn desired_height(&self, width: u16, ctx: &RenderContext) -> u16 {
        if width <= 2 {
            return u16::from(width > 0);
        }
        self.body()
            .desired_height(width, ctx)
            .saturating_sub(self.body().min_height(width, ctx))
            .saturating_add(1)
    }
    fn size_priority(&self) -> i32 {
        self.body().size_priority()
    }
    fn overflow_priority(&self) -> i32 {
        self.body().overflow_priority()
    }
    fn finalize(&mut self, width: u16) {
        self.refresh_title(width, None);
        self.stream_mut().finalize(width);
    }
    fn render(&mut self, area: Rect, buf: &mut Buffer, ctx: &RenderContext) {
        if area.width <= 2 {
            if area.height > 0 && area.width > 0 {
                Paragraph::new(Line::from(Span::styled(
                    clip("◆ ", area.width),
                    Style::default().fg(DEFAULT_THEME.chrome),
                )))
                .render(Rect::new(area.x, area.y, area.width, 1), buf);
            }
            return;
        }
        self.refresh_title(area.width, Some(ctx.now));
        self.stream_mut().render(area, buf, ctx);
    }
}
