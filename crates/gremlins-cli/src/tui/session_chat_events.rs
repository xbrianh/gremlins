use std::{
    io,
    time::{Duration, Instant},
};

use super::{app::App, screen::LiveArea};
use chrono::Utc;

/// Ctrl+C is treated as a reset key (exactly like Esc). A second press
/// within this window quits the TUI; a later press becomes a fresh first
/// press. `/quit` and Ctrl+D on empty input remain the explicit exits.
pub(super) const PENDING_QUIT_WINDOW: Duration = Duration::from_secs(1);

/// What a press should do while a chat turn is active.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum InterruptAction {
    SendSoft,
    SendHard,
    NoOp,
}

/// Count an ESC/Ctrl+C press for the selected session chat turn owner.
///
/// The first press requests a soft interrupt, the second press within
/// [`PENDING_QUIT_WINDOW`] requests a hard cancel, and any further presses in
/// the same window are no-ops. After the window expires the count resets.
fn interrupt_press(count: &mut u8, window: &mut Option<Instant>, now: Instant) -> InterruptAction {
    let within_window =
        window.is_some_and(|first| now.duration_since(first) <= PENDING_QUIT_WINDOW);
    if within_window {
        *count = count.saturating_add(1);
    } else {
        *count = 1;
        *window = Some(now);
    }
    match *count {
        1 => InterruptAction::SendSoft,
        2 => InterruptAction::SendHard,
        _ => InterruptAction::NoOp,
    }
}

/// Escalation belongs to the session chat conversation and only lasts one gesture.
#[derive(Default)]
pub(super) struct SessionChatInterrupt {
    count: u8,
    window: Option<Instant>,
    ended_turn: Option<String>,
}

pub(super) enum EndedTurnInterrupt {
    SendHard { turn: String },
    NoOp,
}

impl SessionChatInterrupt {
    pub(super) fn in_window(&self, now: Instant) -> bool {
        self.window
            .is_some_and(|first| now.duration_since(first) <= PENDING_QUIT_WINDOW)
    }

    pub(super) fn hard_cancel_requested(&self, now: Instant) -> bool {
        self.in_window(now) && self.count >= 2
    }

    pub(super) fn disarm_if_stale(&mut self, app: &App, now: Instant) {
        if !app.is_session_chat(&app.selected_target) || !self.in_window(now) {
            *self = Self::default();
        }
    }

    pub(super) fn press(&mut self, now: Instant) -> InterruptAction {
        interrupt_press(&mut self.count, &mut self.window, now)
    }

    pub(super) fn press_after_turn(&mut self, now: Instant) -> EndedTurnInterrupt {
        if self.ended_turn.is_some()
            && self.in_window(now)
            && self.press(now) == InterruptAction::SendHard
        {
            return EndedTurnInterrupt::SendHard {
                turn: self.ended_turn.take().expect("ended turn is present"),
            };
        }
        EndedTurnInterrupt::NoOp
    }

    fn turn_ended(&mut self, reason: &str, turn: Option<String>, now: Instant) {
        self.ended_turn = if reason == "interrupted" && self.in_window(now) {
            turn
        } else {
            None
        };
    }
}

/// Retire the session request even when its terminal event arrives off screen.
pub(super) fn finish_session_chat_request<B: ratatui::backend::Backend>(
    app: &mut App,
    live_area: &mut LiveArea<B>,
) {
    let target = app.session_chat_target();
    live_area.set_target_active_request(&target, false);
    app.conversations.retire_session_chat_turn();
}

pub(super) fn apply_session_chat_identity<B: ratatui::backend::Backend>(
    app: &mut App,
    live_area: &mut LiveArea<B>,
    raw: &serde_json::Value,
) {
    if raw.get("type").and_then(|v| v.as_str()) != Some("session_chat_run_identity") {
        return;
    }
    if app.session_recreating {
        return;
    }
    let Some(turn) = raw["turn"].as_str().filter(|turn| !turn.is_empty()) else {
        return;
    };
    // Acknowledgments may migrate a completed latest turn, but never own a turn.
    if app.conversations.latest_session_chat_turn() != Some(turn)
        || app
            .conversations
            .session_chat_turn()
            .is_some_and(|active| active != turn)
    {
        return;
    }
    if let Some(id) = raw
        .get("id")
        .and_then(|v| v.as_str())
        .filter(|id| !id.is_empty())
    {
        let old_target = app.session_chat_target();
        let new_target = super::app::Target::from_run(id);
        live_area.migrate_target(&old_target, new_target.clone());
        app.migrate_chat_run_id(id.to_owned());
    }
}

pub(super) fn apply_session_chat_event<B: ratatui::backend::Backend>(
    app: &mut App,
    live_area: &mut LiveArea<B>,
    interrupt: &mut SessionChatInterrupt,
    event: gremlins::events::EventKind,
    turn: Option<String>,
    execution: Option<crate::daemon_client::Execution>,
    context: Option<crate::daemon_client::ChatContext>,
) -> io::Result<bool> {
    let session_chat = app.session_chat_target();
    if context
        .as_ref()
        .is_none_or(|context| context.corr_id.task().is_none())
    {
        match &event {
            gremlins::events::EventKind::Done { .. }
            | gremlins::events::EventKind::Error { .. } => {
                app.background.resolve_retired_turn(turn.as_deref(), false);
            }
            gremlins::events::EventKind::Ended { reason, .. } => {
                app.background
                    .resolve_retired_turn(turn.as_deref(), reason == "interrupted");
            }
            _ => {}
        }
    }
    // Filter turn-scoped events, including task progress, before touching the transcript.
    let expected = app.conversations.session_chat_turn();
    if !turn
        .as_deref()
        .is_some_and(|turn| !turn.is_empty() && Some(turn) == expected)
    {
        return Ok(false);
    }

    // Execution identity must be installed before any rendering, not just on TurnStarted.
    if let Some(turn) = turn
        .as_deref()
        .filter(|turn| !turn.is_empty() && app.conversations.session_chat_turn() == Some(*turn))
    {
        if execution.is_some() {
            app.conversations
                .session_chat_turn_started(turn, execution.clone());
        }
    }

    if context.as_ref().is_some_and(|context| {
        live_area.with_target_transcript(&session_chat, |transcript, _| {
            super::route_task_event(transcript, context, &event)
        })
    }) {
        return Ok(false);
    }

    let parent_event = context
        .as_ref()
        .is_none_or(|context| context.corr_id.task().is_none());
    let at = context.as_ref().map_or_else(Utc::now, |context| context.ts);
    match event {
        gremlins::events::EventKind::TurnStarted { stage_run_id } => {
            log::debug!("chat turn started: stage_run_id={stage_run_id}");
        }
        gremlins::events::EventKind::StreamChunk { text, .. } => {
            log::debug!("StreamChunk len={}", text.len());
            live_area.with_target_transcript(&session_chat, |transcript, reasoning| {
                if parent_event {
                    reasoning.response(&text, at);
                }
                transcript.push_response(&text);
            });
        }
        gremlins::events::EventKind::ReasoningChunk { text, .. } => {
            log::debug!("ReasoningChunk len={}", text.len());
            live_area.with_target_transcript(&session_chat, |_, reasoning| {
                if parent_event {
                    reasoning.reasoning(&text, at);
                }
            });
        }
        gremlins::events::EventKind::ToolOutputChunk {
            id,
            name,
            call,
            text,
            ..
        } => {
            log::debug!(
                "ToolOutputChunk id={id} name={name} call={call} len={}",
                text.len()
            );
            live_area.with_target_transcript(&session_chat, |transcript, reasoning| {
                if parent_event {
                    reasoning.tool_output(&id, &name, at);
                }
                transcript.push_tool_output_chunk(&id, &call, &text);
            });
        }
        gremlins::events::EventKind::ToolResult {
            id,
            name: _,
            call,
            output,
            status,
            ..
        } => {
            log::debug!("ToolResult id={id} output_len={}", output.len());
            live_area.with_target_transcript(&session_chat, |transcript, reasoning| {
                if parent_event {
                    reasoning.tool_result(&id, at);
                }
                transcript.reconcile_tool_result(&id, &call, &output, status);
            });
        }
        gremlins::events::EventKind::TurnComplete {
            text,
            tool_calls,
            invocation_totals: totals,
            ..
        } => {
            log::debug!(
                "TurnComplete text_len={} tool_calls={:?}",
                text.len(),
                tool_calls
            );
            live_area.with_target_transcript(&session_chat, |transcript, reasoning| {
                transcript.clear_tool_output();
                transcript.reconcile_response(&text);
                transcript.reconcile_tool_calls(&tool_calls);
                if parent_event {
                    reasoning.turn_complete(&tool_calls, totals, at);
                }
            });
        }
        gremlins::events::EventKind::Done { text, summary, .. } => {
            log::debug!(
                "Done text_len={} summary_len={} has_current_turn={}",
                text.len(),
                summary.len(),
                live_area.target_has_current_turn(&session_chat)
            );
            live_area.with_target_transcript(&session_chat, |transcript, reasoning| {
                if transcript.has_current_turn() {
                    transcript.reconcile_response(&text);
                    if transcript.response_is_empty() && text.is_empty() {
                        transcript.push_response(&summary);
                    }
                }
                if parent_event {
                    reasoning.complete(at);
                }
                transcript.finish_turn();
                transcript.clear_tool_output();
            });
            finish_session_chat_request(app, live_area);
            return Ok(true);
        }
        gremlins::events::EventKind::Ended { reason, .. } => {
            // Transcript absence is not owner absence: a submitted turn can end
            // before any transcript turn exists. The owner filter above is authoritative.
            if reason == "interrupted" {
                app.background.hold_wakes();
            }
            let ended_turn = app.conversations.session_chat_turn().map(str::to_owned);
            finish_session_chat_request(app, live_area);
            let msg = format!("chat ended: {reason}");
            live_area.with_target_transcript(&session_chat, |transcript, reasoning| {
                if parent_event {
                    reasoning.complete(at);
                }
                transcript.finish_turn();
                transcript.clear_tool_output();
                transcript.push_transcript_line(msg);
            });
            // Preserve the interrupted turn for double-press hard cancellation.
            interrupt.turn_ended(&reason, ended_turn, Instant::now());
            return Ok(true);
        }
        gremlins::events::EventKind::Error { message: msg, .. } => {
            // submission can fail before execution creates a transcript turn.
            finish_session_chat_request(app, live_area);
            let full = format!("chat error: {msg}");
            live_area.with_target_transcript(&session_chat, |transcript, reasoning| {
                if parent_event {
                    reasoning.complete(at);
                }
                transcript.finish_turn();
                transcript.clear_tool_output();
                transcript.push_transcript_line(full);
            });
            return Ok(true);
        }
        gremlins::events::EventKind::LogLine { level, line } => {
            let label = match level {
                gremlins::events::LogLevel::Warn => Some("warn"),
                gremlins::events::LogLevel::Error => Some("error"),
                _ => None,
            };
            if let Some(label) = label {
                live_area.with_target_transcript(&session_chat, |transcript, _| {
                    transcript.push_transcript_line(format!("{label}: {line}"));
                });
            }
        }
        gremlins::events::EventKind::SystemWarning { message: msg, .. } => {
            if !live_area.target_has_current_turn(&session_chat) {
                return Ok(false);
            }
            let full = format!("⚠ {msg}");
            live_area.with_target_transcript(&session_chat, |transcript, _| {
                transcript.push_transcript_line(full);
            });
        }
        _ => {}
    }
    Ok(false)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::tui::{render_context::ConversationStatus, screen_app};
    use gremlins::events::{EventKind, LogLevel};
    use ratatui::backend::TestBackend;

    fn emit(
        app: &mut App,
        live: &mut LiveArea<TestBackend>,
        level: LogLevel,
        line: &str,
        turn: Option<&str>,
    ) {
        apply_session_chat_event(
            app,
            live,
            &mut SessionChatInterrupt::default(),
            EventKind::LogLine {
                level,
                line: line.into(),
            },
            turn.map(str::to_owned),
            None,
            None,
        )
        .unwrap();
    }

    fn rendered(app: &App, live: &mut LiveArea<TestBackend>) -> String {
        screen_app::compose(live, app, None).unwrap();
        let buffer = live.backend().buffer();
        let area = buffer.area;
        (area.y..area.bottom())
            .map(|y| {
                (area.x..area.right())
                    .map(|x| buffer[(x, y)].symbol())
                    .collect::<String>()
            })
            .collect::<Vec<_>>()
            .join("\n")
    }

    #[test]
    fn log_lines_show_only_warn_and_error_without_ending_turn() {
        let mut app = App::new("test-project".to_owned());
        let target = app.session_chat_target();
        app.conversations.begin_session_chat_turn("current".into());
        let mut live = LiveArea::with_backend(TestBackend::new(80, 24), 80, 24);
        live.bind_target(&app.selected_target);
        live.set_target_active_request(&target, true);

        live.submit_prompt("prompt".into());
        live.with_target_transcript(&app.session_chat_target(), |transcript, _| {
            transcript.push_response("response in progress");
        });

        for (level, text) in [
            (LogLevel::Info, "hidden-info"),
            (LogLevel::Debug, "hidden-debug"),
            (LogLevel::Warn, "visible-warning"),
            (LogLevel::Error, "visible-error"),
        ] {
            emit(&mut app, &mut live, level, text, Some("current"));
        }
        let text = rendered(&app, &mut live);
        assert!(text.contains("warn: visible-warning"));
        assert!(text.contains("error: visible-error"));
        assert!(!text.contains("hidden-info"));
        assert!(!text.contains("hidden-debug"));
        assert!(text.contains("response in progress"));
        assert_eq!(app.conversations.session_chat_turn(), Some("current"));
        assert_eq!(
            app.conversation_status(&target, |target| live.target_active_request(target)),
            ConversationStatus::Running
        );
        assert!(live.target_active_request(&app.selected_target));
        assert!(live.target_has_current_turn(&target));
    }

    #[test]
    fn log_lines_keep_turn_isolation_and_background_ownership() {
        let mut app = App::new("test-project".to_owned());
        let target = app.session_chat_target();
        app.conversations.begin_session_chat_turn("current".into());
        let mut live = LiveArea::with_backend(TestBackend::new(80, 24), 80, 24);

        let other = super::super::app::Target::from_run("other");
        screen_app::select_conversation(&mut live, &mut app, other.clone());
        app.replace_input("other draft");

        for turn in [None, Some(""), Some("stale")] {
            emit(
                &mut app,
                &mut live,
                LogLevel::Warn,
                "rejected-warning",
                turn,
            );
            emit(&mut app, &mut live, LogLevel::Error, "rejected-error", turn);
        }
        emit(
            &mut app,
            &mut live,
            LogLevel::Warn,
            "parked-warning",
            Some("current"),
        );
        emit(
            &mut app,
            &mut live,
            LogLevel::Error,
            "parked-error",
            Some("current"),
        );
        assert_eq!(app.selected_target, other);
        assert_eq!(app.input.text(), "other draft");
        let text = rendered(&app, &mut live);
        assert!(!text.contains("parked-warning"));
        assert!(!text.contains("parked-error"));
        assert!(!text.contains("rejected-"));
        assert_eq!(app.conversations.session_chat_turn(), Some("current"));

        screen_app::select_conversation(&mut live, &mut app, target);
        let text = rendered(&app, &mut live);
        assert!(text.contains("warn: parked-warning"));
        assert!(text.contains("error: parked-error"));
        assert!(!text.contains("rejected-"));
    }
}
