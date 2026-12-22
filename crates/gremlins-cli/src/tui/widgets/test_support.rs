use crate::tui::buffer::wrapped_height;
use crate::tui::render_context::{ConversationIdentity, ConversationStatus, RenderContext};
use ratatui::{
    buffer::Buffer,
    layout::Rect,
    text::Line,
    widgets::{Paragraph, Widget, Wrap},
};
use std::collections::HashMap;

pub(super) fn input_ctx<'a>(input: &'a str, cursor: usize) -> RenderContext<'a> {
    use crate::tui::render_context::{ActiveRun, LiveExecution};

    static EMPTY: std::sync::OnceLock<HashMap<String, ActiveRun>> = std::sync::OnceLock::new();
    static EXECUTIONS: std::sync::OnceLock<HashMap<String, LiveExecution>> =
        std::sync::OnceLock::new();
    RenderContext {
        now: chrono::Utc::now(),
        input,
        queued_texts: Vec::new(),
        cursor,
        following_log: None,
        gremlin_count: "0",
        background_count: 0,
        has_running_runs: false,
        project_name: "",
        chat_model: None,
        identity: ConversationIdentity::default(),
        watch_screen: false,
        target_is_session_chat: true,
        chat_run_id: None,
        retained_chat_usage: None,
        conversation_status: ConversationStatus::Idle,
        active_runs: EMPTY.get_or_init(HashMap::new),
        watch_ids: Vec::new(),
        live_executions: EXECUTIONS.get_or_init(HashMap::new),
        watch_selection: None,
        watch_following: None,
        watch_tree: None,
        watch_follow_error: None,
        completion_preview: None,
        tooltip: None,
        history_search: None,
    }
}

pub(super) fn rendered_rows(buf: &Buffer, width: u16, height: u16) -> Vec<String> {
    (0..height)
        .map(|y| {
            (0..width)
                .map(|x| buf[(x, y)].symbol().to_string())
                .collect::<String>()
        })
        .collect()
}

pub(super) fn full_rendered_rows(lines: &[Line<'static>], width: u16) -> Vec<String> {
    let height = wrapped_height(lines, width) as u16;
    let area = Rect::new(0, 0, width, height);
    let mut buf = Buffer::empty(area);
    Paragraph::new(lines.to_vec())
        .wrap(Wrap { trim: false })
        .render(area, &mut buf);
    rendered_rows(&buf, width, height)
}
