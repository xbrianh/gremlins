//! Application-to-render adapter and conversation transitions.

use std::io;

use ratatui::backend::Backend;

use super::app::{App, Receipt};
use super::render_context::{ConversationIdentity, HistorySearchRender, RenderContext, Target};
use super::screen::LiveArea;

impl<B: Backend> LiveArea<B> {
    /// Compose and paint the active screen, committing overflow only for chat.
    pub fn compose(&mut self, app: &App, following_log: Option<&str>) -> io::Result<()> {
        self.bind_target(&app.selected_target);
        let gremlin_count = app.gremlin_count_str();
        let mut ctx = render_context(app, &gremlin_count);
        ctx.following_log = following_log;
        self.compose_context(&ctx)
    }

    /// Park the current composer and widgets before restoring the destination.
    pub fn select_conversation(&mut self, app: &mut App, target: Target) {
        if app.selected_target != target {
            app.clear_completion();
            app.history_cursor = None;
            self.sync_app_state(app);
            self.switch_target(target.clone());
            app.select_composer(target);
            self.copy_app_state_to(app);
            self.reset_input_scroll();
        }
    }

    /// Render a receipt without changing composer state or input scroll.
    pub fn show_receipt(&mut self, app: &App, receipt: Receipt) {
        self.bind_target(&app.selected_target);
        let message = match receipt.result {
            // The session chat owner stream does not forward operator-message events.
            Ok(()) if app.is_session_chat(&receipt.target) => {
                format!("correction delivered: {}", receipt.text)
            }
            // Bus operator-message events remain authoritative for the message body.
            Ok(()) => "correction delivered".to_owned(),
            Err(reason) => format!("correction: {}\n{reason}", receipt.text),
        };
        self.with_target_transcript(&receipt.target, |transcript, _| {
            transcript.push_transcript_block(message.lines().map(str::to_owned).collect());
        });
    }

    pub fn clear_target_input(&mut self, target: &Target, app: &mut App) {
        app.clear_composer(target);
        if self.is_active_target(target) {
            self.reset_input_scroll();
        }
    }

    /// Preserve per-target status before switching away.
    pub fn sync_app_state(&mut self, app: &App) {
        self.bind_target(&app.selected_target);
        self.sync_target_state(app.active_request, app.chat_model.clone());
    }

    /// Restore per-target status after switching to a target.
    pub fn copy_app_state_to(&self, app: &mut App) {
        if let Some((active_request, chat_model)) = self.target_state() {
            app.active_request = active_request;
            app.chat_model = chat_model;
        }
    }
}

pub(super) fn render_context<'a>(app: &'a App, gremlin_count: &'a str) -> RenderContext<'a> {
    let run_id = app.selected_target.run().unwrap_or_default();
    let invocation = app.selected_target.invocation_parts();
    let stage_run_id = invocation.map(|(_, id)| id.to_owned());
    let stage = invocation.and_then(|(stage, _)| stage.map(str::to_owned));
    let definition = if app.chat_run_id.as_deref() == Some(run_id) {
        Some("chat".to_string())
    } else {
        app.active_runs
            .get(run_id)
            .map(|run| run.definition.clone())
    };
    RenderContext {
        now: chrono::Utc::now(),
        input: app.input.text(),
        queued_texts: app.conversations.queued_texts(&app.selected_target),
        cursor: app.input_cursor,
        following_log: None,
        gremlin_count,
        background_count: app.background.count(),
        has_running_runs: app.active_runs.values().any(|run| run.status == "running"),
        project_name: app.project_name_str(),
        chat_model: app.chat_model.as_deref(),
        identity: ConversationIdentity {
            run_id: run_id.to_owned(),
            definition,
            stage,
            stage_run_id,
        },
        watch_screen: !app.screen.is_chat(),
        target_is_session_chat: app.is_session_chat(&app.selected_target),
        chat_run_id: app.chat_run_id.as_deref(),
        retained_chat_usage: app.retained_chat_usage.as_ref(),
        conversation_status: app.conversation_status(&app.selected_target),
        active_runs: &app.active_runs,
        watch_ids: if app.screen.is_chat() {
            Vec::new()
        } else {
            app.watch_ids()
        },
        live_executions: &app.live_executions,
        watch_selection: app.watch_selection.as_deref(),
        watch_following: app.watch_following.as_deref(),
        watch_tree: app.watch_tree.as_ref(),
        watch_follow_error: app.watch_follow_error.as_deref(),
        completion_preview: app.completion_preview_suffix(),
        tooltip: app.tooltip(),
        history_search: app
            .history_search
            .as_ref()
            .map(|search| HistorySearchRender {
                failed: search.is_failed(),
                match_text: app.search_match_text(),
            }),
    }
}

/// Measure watch log capacity without mutating the live scene.
pub(super) fn watch_body_height<B: Backend>(live_area: &LiveArea<B>, app: &App) -> usize {
    let gremlin_count = app.gremlin_count_str();
    live_area.watch_body_height(&render_context(app, &gremlin_count))
}

pub(super) fn compose<B: Backend>(
    live_area: &mut LiveArea<B>,
    app: &App,
    following_log: Option<&str>,
) -> io::Result<()> {
    live_area.compose(app, following_log)
}

pub(super) fn select_conversation<B: Backend>(
    live_area: &mut LiveArea<B>,
    app: &mut App,
    target: Target,
) {
    live_area.select_conversation(app, target);
}

pub(super) fn show_receipt<B: Backend>(live_area: &mut LiveArea<B>, app: &App, receipt: Receipt) {
    live_area.show_receipt(app, receipt);
}

pub(super) fn clear_target_input<B: Backend>(
    live_area: &mut LiveArea<B>,
    target: &Target,
    app: &mut App,
) {
    live_area.clear_target_input(target, app);
}

pub(super) fn sync_app_state<B: Backend>(live_area: &mut LiveArea<B>, app: &App) {
    live_area.sync_app_state(app);
}

pub(super) fn copy_app_state_to<B: Backend>(live_area: &LiveArea<B>, app: &mut App) {
    live_area.copy_app_state_to(app);
}
