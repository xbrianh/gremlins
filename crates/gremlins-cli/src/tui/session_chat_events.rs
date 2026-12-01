use std::{
    io,
    time::{Duration, Instant},
};

use super::{
    app::{App, ConversationStatus},
    screen::{new_reasoning_band, LiveArea},
    screen_app,
};
use crate::presentation::{stats_title, REASONING_COMPLETED_TITLE, REASONING_PLACEHOLDER_TITLE};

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
pub(super) fn interrupt_press(
    count: &mut u8,
    window: &mut Option<Instant>,
    now: Instant,
) -> InterruptAction {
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
    pub(super) ended_turn: Option<String>,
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
}

/// The live flag mirrors the selected target; session chat also has a parked flag
/// that must be retired even if its terminal event arrives off screen.
pub(super) fn finish_session_chat_request<B: ratatui::backend::Backend>(
    app: &mut App,
    live_area: &mut LiveArea<B>,
) {
    let target = app.session_chat_target();
    app.set_conversation_status(target.clone(), ConversationStatus::Idle);
    live_area.set_target_active_request(&target, false);
    if app.is_session_chat(&app.selected_target) {
        app.active_request = false;
    }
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
        let new_target = super::app::Target::Run {
            run_id: id.to_owned(),
        };
        screen_app::sync_app_state(live_area, app);
        live_area.migrate_target(&old_target, new_target.clone());
        app.migrate_chat_run_id(id.to_owned());
        if app.selected_target == new_target {
            screen_app::copy_app_state_to(live_area, app);
        }
    }
}

pub(super) fn apply_session_chat_event<B: ratatui::backend::Backend>(
    app: &mut App,
    live_area: &mut LiveArea<B>,
    interrupt: &mut SessionChatInterrupt,
    event: gremlins_magic_bus::EventKind,
    turn: Option<String>,
    execution: Option<crate::daemon_client::Execution>,
) -> io::Result<()> {
    let session_chat = app.session_chat_target();
    if turn.is_none() {
        if let gremlins_magic_bus::EventKind::SystemWarning { message, .. } = &event {
            if message != crate::daemon_client::chat::DISCONTINUITY_NOTICE {
                return Ok(());
            }
            live_area.with_target_transcript(&session_chat, |transcript, _| {
                transcript.push_transcript_line(format!("⚠ {message}"));
            });
            return Ok(());
        }
    }

    // Filter turn-scoped events, including task progress, before touching the transcript.
    let expected = app.conversations.session_chat_turn();
    if !turn
        .as_deref()
        .is_some_and(|turn| !turn.is_empty() && Some(turn) == expected)
    {
        return Ok(());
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

    if let gremlins_magic_bus::EventKind::TaskProgress {
        parent_id,
        chain,
        kind,
        call,
        reasoning,
        text,
        stats,
        totals,
        ..
    } = &event
    {
        log::debug!(
            "TaskProgress parent_id={parent_id} kind={kind} chain={chain} reasoning_len={} text_len={}",
            reasoning.len(), text.len()
        );
        let stats_json = stats
            .as_ref()
            .map(|s| serde_json::to_value(s).unwrap_or(serde_json::Value::Null));
        let totals_json = totals
            .as_ref()
            .map(|s| serde_json::to_value(s).unwrap_or(serde_json::Value::Null));
        live_area.with_target_transcript(&session_chat, |transcript, _| {
            transcript.push_task_progress(
                parent_id,
                kind,
                call,
                reasoning,
                text,
                stats_json.as_ref(),
                totals_json.as_ref(),
            );
        });
        return Ok(());
    }

    match event {
        gremlins_magic_bus::EventKind::TurnStarted { stage_run_id } => {
            log::debug!("chat turn started: stage_run_id={stage_run_id}");
        }
        gremlins_magic_bus::EventKind::StreamChunk { text, .. } => {
            log::debug!("StreamChunk len={}", text.len());
            live_area.with_target_transcript(&session_chat, |transcript, _| {
                transcript.push_response(&text);
            });
        }
        gremlins_magic_bus::EventKind::ReasoningChunk { text, .. } => {
            log::debug!("ReasoningChunk len={}", text.len());
            live_area.with_target_transcript(&session_chat, |_, reasoning| {
                if reasoning.title_is_empty() {
                    reasoning.set_title(REASONING_PLACEHOLDER_TITLE);
                }
                reasoning.push_text(&text);
            });
        }
        gremlins_magic_bus::EventKind::ToolOutputChunk {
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
            live_area.with_target_transcript(&session_chat, |transcript, _| {
                transcript.push_tool_output_chunk(&id, &call, &text);
            });
        }
        gremlins_magic_bus::EventKind::ToolResult {
            id,
            name: _,
            call,
            output,
            ..
        } => {
            log::debug!("ToolResult id={id} output_len={}", output.len());
            live_area.with_target_transcript(&session_chat, |transcript, _| {
                transcript.reconcile_tool_result(&id, &call, &output);
            });
        }
        gremlins_magic_bus::EventKind::TurnComplete {
            turn,
            text,
            tool_calls,
            stats,
            totals,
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
                let stats_json = stats
                    .as_ref()
                    .map(|s| serde_json::to_value(s).unwrap_or(serde_json::Value::Null));
                let totals_json = totals
                    .as_ref()
                    .map(|s| serde_json::to_value(s).unwrap_or(serde_json::Value::Null));
                reasoning.set_title(&stats_title(
                    turn,
                    stats_json.as_ref(),
                    totals_json.as_ref(),
                ));
            });
        }
        gremlins_magic_bus::EventKind::Done { text, summary, .. } => {
            log::debug!(
                "Done text_len={} summary_len={} has_current_turn={}",
                text.len(),
                summary.len(),
                live_area.target_has_current_turn(&session_chat)
            );
            live_area.with_target_transcript(&session_chat, |transcript, reasoning| {
                if !transcript.has_current_turn() {
                    return;
                }
                transcript.reconcile_response(&text);
                if transcript.response_is_empty() && text.is_empty() {
                    transcript.push_response(&summary);
                }
                let new_title = reasoning
                    .title()
                    .map(|t| t.replacen(REASONING_PLACEHOLDER_TITLE, REASONING_COMPLETED_TITLE, 1));
                if let Some(new_title) = new_title {
                    reasoning.set_title(&new_title);
                }
                let stream = std::mem::replace(reasoning, new_reasoning_band());
                transcript.finish_turn();
                transcript.commit_reasoning_title(stream);
                transcript.clear_tool_output();
            });
            finish_session_chat_request(app, live_area);
            screen_app::compose(live_area, app, None)?;
        }
        gremlins_magic_bus::EventKind::Ended { reason, .. } => {
            // Transcript absence is not owner absence: a submitted turn can end
            // before any transcript turn exists. The owner filter above is authoritative.
            let ended_turn = app.conversations.session_chat_turn().map(str::to_owned);
            finish_session_chat_request(app, live_area);
            let msg = format!("chat ended: {reason}");
            live_area.with_target_transcript(&session_chat, |transcript, reasoning| {
                let had_turn = transcript.has_current_turn();
                let stream = std::mem::replace(reasoning, new_reasoning_band());
                transcript.finish_turn();
                transcript.clear_tool_output();
                if had_turn {
                    transcript.commit_reasoning_title(stream);
                }
                transcript.push_transcript_line(msg);
            });
            // Preserve the interrupted turn for double-press hard cancellation.
            if reason == "interrupted" && interrupt.in_window(Instant::now()) {
                interrupt.ended_turn = ended_turn;
            } else {
                interrupt.ended_turn = None;
            }
            screen_app::compose(live_area, app, None)?;
        }
        gremlins_magic_bus::EventKind::Error { message: msg, .. } => {
            // submission can fail before execution creates a transcript turn.
            finish_session_chat_request(app, live_area);
            let full = format!("chat error: {msg}");
            live_area.with_target_transcript(&session_chat, |transcript, reasoning| {
                let stream = std::mem::replace(reasoning, new_reasoning_band());
                let had_turn = transcript.has_current_turn();
                transcript.finish_turn();
                if had_turn {
                    transcript.commit_reasoning_title(stream);
                }
                transcript.clear_tool_output();
                transcript.push_transcript_line(full);
            });
            screen_app::compose(live_area, app, None)?;
        }
        gremlins_magic_bus::EventKind::SystemWarning { message: msg, .. } => {
            if !live_area.target_has_current_turn(&session_chat) {
                return Ok(());
            }
            let full = format!("⚠ {msg}");
            live_area.with_target_transcript(&session_chat, |transcript, _| {
                transcript.push_transcript_line(full);
            });
        }
        gremlins_magic_bus::EventKind::TaskProgress { .. } => unreachable!("handled above"),
        _ => {}
    }
    Ok(())
}
