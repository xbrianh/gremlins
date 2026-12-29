use super::{LiveAreaWidget, RenderContext, StreamingWidget, TranscriptWidget, TurnEnding};
use crate::presentation::{usage_title_from_counts, Usage};
use gremlins::events::{EventContext, EventKind, TurnStats, UsageStats};
use ratatui::{buffer::Buffer, layout::Rect};

pub(super) struct CallRow {
    id: String,
    call: String,
    title: String,
    task: Option<TaskMetadata>,
    body: StreamingWidget,
    represented: String,
}

#[derive(Default)]
struct TaskMetadata {
    title_base: String,
    usage: String,
}

impl CallRow {
    pub fn new(id: &str, call: &str) -> Self {
        let mut row = Self {
            id: id.into(),
            call: call.into(),
            title: call.into(),
            task: None,
            body: StreamingWidget::tool(TranscriptWidget::STREAM_MAX_ROWS),
            represented: String::new(),
        };
        row.refresh_title();
        row
    }

    pub fn id(&self) -> &str {
        &self.id
    }
    pub(super) fn matches_call(&self, call: &str) -> bool {
        !self.call.is_empty() && self.call == call
    }
    pub fn body(&self) -> &StreamingWidget {
        &self.body
    }
    pub fn into_body(self) -> StreamingWidget {
        self.body
    }

    fn refresh_title(&mut self) {
        if let Some(task) = &self.task {
            self.title = if task.usage.is_empty() {
                task.title_base.clone()
            } else {
                format!("{}  {}", task.title_base, task.usage)
            };
        }
        self.body.set_title(&self.title);
    }

    pub fn push_output(&mut self, call: &str, text: &str) {
        if !call.is_empty() {
            self.call = call.into();
            if self.task.is_none() || self.title.is_empty() {
                self.title = call.into();
            }
        }
        self.refresh_title();
        self.body.push_text(text);
    }

    pub fn apply_task_event(&mut self, context: &EventContext, event: &EventKind) {
        let task = self.task.get_or_insert_with(TaskMetadata::default);
        if let Some(kind) = context.task_kind.as_deref().filter(|kind| !kind.is_empty()) {
            task.title_base = kind.into();
            if let Some(model) = context.model.as_deref().filter(|model| !model.is_empty()) {
                task.title_base.push_str(&format!(" ({model})"));
            }
        }
        match event {
            EventKind::TurnComplete { stats, totals, .. } => {
                task.usage = usage_title(stats.as_ref(), totals.as_ref());
            }
            EventKind::StreamChunk { text } | EventKind::ReasoningChunk { text } => {
                self.body.push_text(text);
                self.represented.push_str(text);
            }
            _ => {}
        }
        self.refresh_title();
    }

    pub fn reconcile_result(&mut self, call: &str, output: &str) {
        if !call.is_empty() {
            self.call = call.into();
        }
        if self.title.is_empty() {
            self.title = call.into();
        }
        if !output.is_empty() {
            self.body = StreamingWidget::tool(TranscriptWidget::STREAM_MAX_ROWS);
            if self.task.is_none() {
                self.body.push_text(output);
            } else {
                for slice in self.represented.split_inclusive('\n') {
                    self.body.push_text(slice);
                }
                let remaining = unrepresented_suffix(&self.represented, output);
                if !remaining.is_empty() {
                    if remaining.len() == output.len() {
                        self.body.flush();
                    }
                    self.body.push_text(remaining);
                }
            }
        }
        self.body.set_title(&self.title);
    }

    pub fn end(mut self, ending: TurnEnding) -> StreamingWidget {
        self.title.push_str(match ending {
            TurnEnding::Completed => "  no result",
            TurnEnding::CutShort => "  interrupted",
        });
        self.body.set_title(&self.title);
        self.body
    }

    pub fn displayed_tail_is_blank(&self, width: u16, rows: u16, ctx: &RenderContext) -> bool {
        self.body().displayed_tail_is_blank(width, rows, ctx)
    }
}

fn unrepresented_suffix<'a>(represented: &str, output: &'a str) -> &'a str {
    if represented.contains(output) {
        return "";
    }
    let overlap = output
        .char_indices()
        .map(|(index, _)| index)
        .chain(std::iter::once(output.len()))
        .filter(|&index| represented.ends_with(&output[..index]))
        .max()
        .unwrap_or(0);
    &output[overlap..]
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
    fn min_height(&self, width: u16, ctx: &RenderContext) -> u16 {
        self.body().min_height(width, ctx)
    }
    fn desired_height(&self, width: u16, ctx: &RenderContext) -> u16 {
        self.body().desired_height(width, ctx)
    }
    fn size_priority(&self) -> i32 {
        self.body().size_priority()
    }
    fn overflow_priority(&self) -> i32 {
        self.body().overflow_priority()
    }
    fn finalize(&mut self, width: u16) {
        self.body.finalize(width);
    }
    fn render(&mut self, area: Rect, buf: &mut Buffer, ctx: &RenderContext) {
        self.body.render(area, buf, ctx);
    }
}
