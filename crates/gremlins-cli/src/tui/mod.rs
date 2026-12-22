pub mod app;
mod background;
pub mod buffer;
mod bus_events;
mod chat_context;
mod chat_prefetch;
mod store_queries;
mod watch_log;
mod watch_seed;
use crate::daemon_client::{DaemonSession, SessionRequest};
pub mod commands;
pub mod completion;
pub mod editor;
mod session_chat_events;
#[cfg(test)]
use session_chat_events::interrupt_press;
use session_chat_events::{
    apply_session_chat_event, apply_session_chat_identity, finish_session_chat_request,
    InterruptAction, SessionChatInterrupt, PENDING_QUIT_WINDOW,
};
pub mod input_buffer;
pub mod markdown;
pub mod motif;
mod protocol;
mod render_context;
pub mod screen;
mod screen_app;
mod stage_tree;
mod stream_pane;
mod text;
pub mod theme;
pub mod widgets;

#[cfg(test)]
mod attachment_replay_tests;
#[cfg(test)]
mod background_lifecycle_tests;
#[cfg(test)]
mod chat_batch_tests;
#[cfg(test)]
mod home_usage_tests;
#[cfg(test)]
mod identity_tests;
#[cfg(test)]
mod task_tests;
#[cfg(test)]
mod tool_status_tests;
#[cfg(test)]
mod watch_motion_tests;
#[cfg(test)]
mod watch_reconnect_tests;
#[cfg(test)]
mod watch_tree_tests;
#[cfg(test)]
mod watch_usage_tests;

#[cfg(test)]
pub(crate) mod test_support {
    use std::sync::Mutex;

    /// Serializes tests across modules that mutate the process-global
    /// `GREMLINS_*` environment variables and call
    /// `gremlins::config::clear_global()`. `chat_context` and
    /// `chat_prefetch` each build throwaway sandboxes but share one process
    /// environment; a per-module lock would let their guards race (for
    /// example, one test removes `GREMLINS_SANDBOX_ROOT` while another reads
    /// it through `state_root()`).
    pub(crate) static CONFIG_ENV_LOCK: Mutex<()> = Mutex::new(());
}

use std::collections::HashMap;
use std::io::{self, IsTerminal};
use std::sync::Arc;
use std::time::{Duration, Instant};

use crossterm::event::{Event, KeyCode, KeyEventKind};
use tokio::sync::mpsc;

#[cfg(test)]
use crate::presentation::format_cache_pct;
use crate::presentation::{reasoning_title, REASONING_PLACEHOLDER_TITLE};
use gremlins::executor::gremlin::RunListing;

use app::{App, ComposerAction, ConversationStatus, Screen, Target};
use commands::{dispatch, CommandResult};
use editor::{open_editor, ReaderChannels, SuspendHandle};
use input_buffer::InputBuffer;
use screen::{new_reasoning_band, LiveArea};

fn request_tag_target(tag: &serde_json::Value) -> Option<Target> {
    let corr = tag["target"]
        .as_str()?
        .parse::<gremlins::events::CorrId>()
        .ok()?;
    Target::project(&corr)
}

fn request_chat_model(session: &Arc<DaemonSession>, target: &Target) {
    session.request_async(
        serde_json::json!({"kind":"model","target":target.to_string()}),
        SessionRequest::Model,
    );
}

fn typed_socket_operation(op: &str, payload: &serde_json::Value) -> Result<SessionRequest, String> {
    let id = || {
        payload["id"]
            .as_str()
            .filter(|id| !id.is_empty())
            .map(str::to_owned)
            .ok_or_else(|| format!("/{op} requires a run id"))
    };
    match op {
        "launch" => Ok(SessionRequest::Launch {
            project_root: gremlins::config::project_root()
                .to_string_lossy()
                .into_owned(),
            definition: payload["definition"]
                .as_str()
                .filter(|s| !s.is_empty())
                .ok_or("/launch requires a definition")?
                .to_owned(),
            args: payload["args"]
                .as_array()
                .ok_or("/launch requires args")?
                .iter()
                .map(|v| {
                    v.as_str()
                        .map(str::to_owned)
                        .ok_or_else(|| "invalid launch argument".to_owned())
                })
                .collect::<Result<Vec<_>, _>>()?,
        }),
        "rm" => Ok(SessionRequest::Remove {
            id: id()?,
            purge: payload["purge"] == true,
        }),
        "artifact" => Ok(SessionRequest::Artifact {
            id: id()?,
            uri: payload["artifact"].as_str().map(str::to_owned),
            json_path: payload["json_path"].as_str().map(str::to_owned),
        }),
        "config" => Ok(SessionRequest::Config {
            project_root: gremlins::config::project_root()
                .to_string_lossy()
                .into_owned(),
        }),
        "stop" => Ok(SessionRequest::Stop { id: id()? }),
        "resume" => Ok(SessionRequest::Resume { id: id()? }),
        "compact" => Ok(SessionRequest::Compact),
        "model" if payload["clear"] == true => Ok(SessionRequest::ClearModel {
            project_root: gremlins::config::project_root()
                .to_string_lossy()
                .into_owned(),
        }),
        "model" => Ok(match payload["model"].as_str() {
            Some(model) => SessionRequest::SetModel {
                model: model.to_owned(),
                project_root: gremlins::config::project_root()
                    .to_string_lossy()
                    .into_owned(),
            },
            None => SessionRequest::Model,
        }),
        _ => Err(format!("/{op} is not supported by the session API")),
    }
}

fn apply_routed_chat_event<B: ratatui::backend::Backend>(
    app: &mut App,
    live_area: &mut LiveArea<B>,
    interrupt: &mut SessionChatInterrupt,
    event: gremlins::events::EventKind,
    turn: Option<String>,
    execution: Option<crate::daemon_client::Execution>,
    context: Option<crate::daemon_client::ChatContext>,
) -> io::Result<bool> {
    if background::event(app, live_area, &event, context.as_ref()) {
        return Ok(false);
    }
    apply_session_chat_event(app, live_area, interrupt, event, turn, execution, context)
}

/// Apply only output already queued, leaving the first other event for the next
/// loop iteration. The loop's normal compose point draws the whole batch.
fn apply_chat_batch<B: ratatui::backend::Backend>(
    app: &mut App,
    live_area: &mut LiveArea<B>,
    interrupt: &mut SessionChatInterrupt,
    first: crate::daemon_client::SessionEvent,
    events: &mut mpsc::Receiver<crate::daemon_client::SessionEvent>,
) -> io::Result<Option<crate::daemon_client::SessionEvent>> {
    use crate::daemon_client::SessionEvent;

    let mut next = first;
    for index in 0..64 {
        let SessionEvent::Chat((event, turn, execution, context)) = next else {
            return Ok(Some(next));
        };
        let ends_turn =
            apply_routed_chat_event(app, live_area, interrupt, event, turn, execution, context)?;
        if ends_turn || index == 63 {
            break;
        }
        match events.try_recv() {
            Ok(event) => next = event,
            Err(_) => break,
        }
    }
    Ok(None)
}

struct AttachmentFrame {
    generation: u64,
    target: Target,
    execution: Option<crate::daemon_client::Execution>,
    value: serde_json::Value,
}

#[derive(Default)]
struct Attachment {
    generation: u64,
    control_sequence: u64,
    input_execution: Option<crate::daemon_client::Execution>,
    subscription: Option<u64>,
    target: Option<Target>,
    execution: Option<crate::daemon_client::Execution>,
    session: Option<Arc<DaemonSession>>,
}

impl Attachment {
    fn track_input(
        &mut self,
        session: &Arc<DaemonSession>,
        execution: &crate::daemon_client::Execution,
    ) {
        if self.input_execution.as_ref() != Some(execution) {
            self.release_input();
            self.input_execution = Some(execution.clone());
            self.session = Some(session.clone());
        }
    }

    fn release_input(&mut self) {
        if let (Some(session), Some(execution)) = (&self.session, self.input_execution.take()) {
            session.release_input(execution);
        }
    }

    fn invalidate(&mut self, app: &mut App) {
        self.release_input();
        if let (Some(session), Some(id)) = (self.session.clone(), self.subscription.take()) {
            tokio::spawn(async move {
                session.close_subscription(id).await;
            });
        }
        self.generation = self.generation.wrapping_add(1);
        if let Some(target) = self.target.take() {
            if app.is_session_chat(&target)
                && app.conversation_status(&target) == ConversationStatus::Paused
            {
                app.set_conversation_status(target.clone(), ConversationStatus::Running);
            }
            if !app.is_session_chat(&target) {
                app.conversations.set_execution(target, None);
            }
        }
        self.execution = None;
    }

    fn accepts(&self, frame: &AttachmentFrame) -> bool {
        self.generation == frame.generation
            && self.target.as_ref() == Some(&frame.target)
            && (frame.value["_passive_watch"] == true
                || self.execution.is_none()
                || self.execution == frame.execution)
    }
}

fn handle_clear_command<B: ratatui::backend::Backend>(
    app: &mut App,
    live: &mut LiveArea<B>,
    attachment: &mut Attachment,
    interrupt: &mut SessionChatInterrupt,
    session: &Arc<DaemonSession>,
) -> bool {
    if !matches!(dispatch(app.input.text()), Some(CommandResult::RestartChat)) {
        return false;
    }
    let input = app.input.text().to_owned();
    if initiate_session_reset(app, live, attachment) {
        if app.push_history(input) {
            save_history(&app.input_history);
        }
        *interrupt = SessionChatInterrupt::default();
        session.request_async(serde_json::json!({"kind":"reset"}), SessionRequest::Clear);
    }
    true
}

/// Select the daemon's reserved session chat before any watch rows arrive.
async fn install_session_chat(app: &mut App, session: &crate::daemon_client::DaemonSession) {
    app.set_chat_run_id(session.chat_run_id().await);
    app.selected_target = app.session_chat_target();
}

fn reconcile_session_chat_follow(app: &mut App, attachment: &mut Attachment, previous: &Target) {
    if app.session_chat_target() != *previous
        && attachment
            .target
            .as_ref()
            .is_some_and(|target| app.is_session_chat(target))
    {
        attachment.invalidate(app);
    }
}

fn reset_eligibility(app: &App) -> Result<(), &'static str> {
    if !app.is_session_chat(&app.selected_target) {
        Err("select the session chat in Watch before resetting it")
    } else if app.session_recreating {
        Err("session reset already in progress")
    } else {
        Ok(())
    }
}

fn initiate_session_reset<B: ratatui::backend::Backend>(
    app: &mut App,
    live: &mut LiveArea<B>,
    attachment: &mut Attachment,
) -> bool {
    if let Err(reason) = reset_eligibility(app) {
        live.push_transcript_line(reason.into());
        return false;
    }
    if attachment
        .target
        .as_ref()
        .is_some_and(|target| app.is_session_chat(target))
    {
        attachment.invalidate(app);
    }
    live.clear_current_turn();
    live.clear_transcript();
    for line in motif::banner() {
        live.push_styled_line(line);
    }
    app.set_conversation_status(app.session_chat_target(), ConversationStatus::Idle);
    app.conversations.retire_session_chat_session();
    app.active_request = false;
    app.session_recreating = true;
    app.background.reset();
    app.clear_input();
    app.input_cursor = 0;
    app.clear_completion();
    app.pending_skills.clear();
    live.reset_input_scroll();
    true
}

fn install_reset_reply<B: ratatui::backend::Backend>(
    app: &mut App,
    live: &mut LiveArea<B>,
    new_chat_id: String,
    result: Result<(), String>,
) -> bool {
    app.session_recreating = false;
    let previous = app.session_chat_target();
    match result {
        Ok(()) => {
            let selected = app.selected_target == previous;
            app.set_chat_run_id(new_chat_id);
            live.with_target_transcript(&app.session_chat_target(), |transcript, _| {
                transcript.push_styled_block(motif::banner());
            });
            if selected {
                screen_app::select_conversation(live, app, app.session_chat_target());
                app.chat_model = None;
            }
            true
        }
        Err(error) => {
            live.with_target_transcript(&previous, |transcript, _| {
                transcript.push_transcript_line(format!("error: {error}"));
            });
            false
        }
    }
}

fn route_submission<B: ratatui::backend::Backend>(
    app: &mut App,
    live: &mut LiveArea<B>,
    session: &Arc<DaemonSession>,
    attachment: &mut Attachment,
) -> bool {
    if app.input.is_empty() {
        return true;
    }
    if app.session_recreating {
        live.push_transcript_line("session reset is in progress — wait before sending".to_string());
        return true;
    }
    match app.conversations.submit(&app.selected_target, &app.input) {
        ComposerAction::SessionChatPrompt => false,
        ComposerAction::Blocked(message) => {
            live.push_transcript_line(message.to_string());
            true
        }
        ComposerAction::Correction {
            id,
            execution,
            text,
        } => {
            attachment.track_input(session, &execution);
            app.take_input();
            app.clear_completion();
            live.reset_input_scroll();
            session.request_async(serde_json::json!({"kind":"delivery","id":id}),
                SessionRequest::Input { execution, command: serde_json::json!({"cmd":"message", "req_id":id.to_string(), "text":text}) });
            true
        }
    }
}

fn selected_execution_controllable(app: &App, attachment: &Attachment) -> bool {
    attachment.target.as_ref() == Some(&app.selected_target)
        && attachment.execution.is_some()
        && app.conversation_status(&app.selected_target) != ConversationStatus::ReadOnly
}

fn selected_control<B: ratatui::backend::Backend>(
    app: &mut App,
    live: &mut LiveArea<B>,
    attachment: &mut Attachment,
) -> bool {
    // Unselected session chat leaves /quit to dispatch (local TUI exit).
    if app.is_session_chat(&app.selected_target)
        && attachment.target.as_ref() != Some(&app.selected_target)
    {
        return false;
    }
    let input = app.input.text().trim();
    let (command, reason) = input.split_once(char::is_whitespace).unwrap_or((input, ""));
    let reason = reason.trim();
    if command == "/quit" && reason.is_empty() && !selected_execution_controllable(app, attachment)
    {
        return false;
    }
    let op = match command {
        "/pause" if reason.is_empty() => "pause",
        "/step" | "/continue" if reason.is_empty() => "step",
        "/resume-execution" if reason.is_empty() => "resume",
        // Bare /quit resumes the debugged execution; /quit <reason> bails it.
        // Outside a selected attachment, dispatch handles /quit as TUI exit.
        "/quit" if reason.is_empty() => "resume",
        "/quit" | "/bail" => "bail",
        _ => return false,
    };
    let reason = reason.to_owned();
    app.clear_input();
    if op == "bail" && reason.is_empty() {
        for line in commands::usage_lines("bail") {
            live.push_transcript_line(line);
        }
    } else if app.conversation_status(&app.selected_target) == ConversationStatus::ReadOnly {
        live.push_transcript_line("selected conversation is read-only".to_string());
    } else {
        attachment.control_sequence = attachment.control_sequence.wrapping_add(1);
        let mut request = serde_json::json!({"cmd":op, "req_id":format!("selected-control-{}-{}", attachment.generation, attachment.control_sequence)});
        if op == "bail" {
            request["reason"] = serde_json::json!(reason);
        }
        if let (Some(session), Some(execution)) =
            (attachment.session.clone(), attachment.execution.clone())
        {
            attachment.track_input(&session, &execution);
            session.request_async(serde_json::json!({"kind":"control","target":app.selected_target.to_string(),
                "generation":attachment.generation,"command":op,
                "execution":{"run_id":execution.run_id,"stage_run_id":execution.stage_run_id,"nonce":execution.nonce}}),
                SessionRequest::Input { execution, command: request });
        } else {
            live.push_transcript_line(
                "selected conversation has no live agent execution".to_string(),
            );
        }
    }
    true
}

#[allow(clippy::too_many_arguments)]
async fn watch_enter<B: ratatui::backend::Backend>(
    app: &mut App,
    live: &mut LiveArea<B>,
    session: &Arc<DaemonSession>,
    attachment: &mut Attachment,
    follow: &mut WatchFollow,
) {
    if let Some(target) = app.watch_target() {
        close_watch_follow(app, live, session, follow);
        select_passive_watch(app, live, session, target, attachment).await;
    }
}

/// Only lifecycle-confirmed agent invocations grant an input address.
fn pin_exact_execution(app: &mut App, target: &Target, attachment: &mut Attachment) {
    let execution = app
        .live_executions
        .values()
        .find(|e| e.target() == *target && e.stage_type == "agent")
        .map(|e| crate::daemon_client::Execution {
            run_id: e.run_id.clone(),
            stage_run_id: e.stage_run_id.clone(),
            nonce: 0,
        });
    attachment.execution = execution.clone();
    app.conversations
        .set_execution(target.clone(), execution.clone());
    app.set_conversation_status(
        target.clone(),
        if execution.is_none() {
            ConversationStatus::ReadOnly
        } else if app.conversation_status(target) == ConversationStatus::Paused {
            ConversationStatus::Paused
        } else {
            ConversationStatus::Running
        },
    );
}

#[allow(clippy::too_many_arguments)]
async fn select_passive_watch<B: ratatui::backend::Backend>(
    app: &mut App,
    live: &mut LiveArea<B>,
    session: &Arc<DaemonSession>,
    target: Target,
    attachment: &mut Attachment,
) {
    attachment.invalidate(app);
    attachment.session = Some(Arc::clone(session));
    if !app.is_session_chat(&target) {
        pin_exact_execution(app, &target, attachment);
    }
    app.screen = Screen::Chat;
    live.exit_screen_view();
    screen_app::select_conversation(live, app, target.clone());
    if target.stage_run_id().is_none() && app.is_session_chat(&target) {
        return;
    }
    let corr = match target.invocation_parts() {
        Some(_) => (*target).clone(),
        None => crate::daemon_client::stream::watch_selector(
            target.run().expect("target run"),
            None,
            None,
        ),
    };
    if attachment.execution.is_none() {
        app.set_conversation_status(target.clone(), ConversationStatus::ReadOnly);
        app.conversations.set_execution(target.clone(), None);
    }
    attachment.target = Some(target.clone());
    attachment.subscription = Some(session.open_watch_async_with_replay(
        serde_json::json!({"kind":"attachment"}),
        corr,
        1000,
    ));
}

#[cfg(test)]
/// Raw event identity does not require a start frame, stage type, or nonce.
fn watch_frame_target(value: &serde_json::Value) -> Option<Target> {
    let record = gremlins::log_record::LogRecord::from_value(value).ok()?;
    Target::project(&record.corr_id)
}

fn apply_passive_watch_frame<B: ratatui::backend::Backend>(
    app: &mut App,
    live: &mut LiveArea<B>,
    attachment: &mut Attachment,
    frame: &AttachmentFrame,
) {
    let value = &frame.value;
    let record = match protocol::StreamFrame::classify(value) {
        protocol::StreamFrame::Notice(kind) => {
            live.with_target_transcript(&frame.target, |live, _| {
                live.push_transcript_line(format!(
                    "watch {kind}: {}",
                    value["message"]
                        .as_str()
                        .or(value["reason"].as_str())
                        .unwrap_or("history incomplete")
                ));
            });
            return;
        }
        protocol::StreamFrame::Other => return,
        protocol::StreamFrame::Record(record) => record,
    };
    let payload = &value["event"];
    let kind = payload["type"].as_str().unwrap_or("");
    // Run termination is run-scoped, so it must precede invocation filtering.
    // Descendant runs delivered by a prefix subscription cannot end this watch.
    if record.corr_id.run().is_some()
        && record.corr_id.run() == frame.target.run()
        && matches!(
            &record.event,
            gremlins::events::EventKind::RunCompleted { .. }
                | gremlins::events::EventKind::RunFailed { .. }
                | gremlins::events::EventKind::RunStopped {}
                | gremlins::events::EventKind::RunRemoved {}
        )
    {
        app.live_executions
            .retain(|_, execution| Some(execution.run_id.as_str()) != frame.target.run());
        app.ensure_watch_selection();
        app.observe_lifecycle_frame(value);
        app.conversations.set_execution(frame.target.clone(), None);
        app.set_conversation_status(frame.target.clone(), ConversationStatus::Ended);
        attachment.release_input();
        attachment.execution = None;
        return;
    }
    // Reject sibling content before updating invocation lifecycle or rendering.
    let identity = Target::project(&record.corr_id);
    if identity
        .as_ref()
        .is_some_and(|event| !frame.target.selects(event))
    {
        return;
    }
    app.observe_lifecycle_frame(value);
    if frame.target.stage_run_id().is_some()
        && attachment.execution.is_none()
        && app.conversation_status(&frame.target) != ConversationStatus::Ended
        && kind == "stage_boundary"
        && payload["active"] == true
    {
        pin_exact_execution(app, &frame.target, attachment);
    }
    let Some(identity) = identity else {
        return;
    };
    let mut targets = vec![identity.clone()];
    for selector in [&frame.target, &app.selected_target] {
        if selector.selects(&identity) && !targets.contains(selector) {
            targets.push(selector.clone());
        }
    }
    for target in targets {
        let terminal = matches!(kind, "done" | "ended")
            || (kind == "stage_boundary" && payload["active"] == false);
        if terminal {
            app.conversations.set_execution(target.clone(), None);
            app.set_conversation_status(target.clone(), ConversationStatus::Ended);
            if attachment.target.as_ref() == Some(&target) {
                attachment.release_input();
                attachment.execution = None;
            }
        } else if (attachment.target.as_ref() != Some(&target) || attachment.execution.is_none())
            && app.conversation_status(&target) != ConversationStatus::Ended
        {
            app.set_conversation_status(target.clone(), ConversationStatus::ReadOnly);
        }
        render_execution_frame(live, &target, value);
    }
}

fn apply_attachment_frame<B: ratatui::backend::Backend>(
    app: &mut App,
    live: &mut LiveArea<B>,
    attachment: &mut Attachment,
    frame: AttachmentFrame,
) {
    if frame.value["_control_receipt"] == true {
        let command = frame.value["command"].as_str().unwrap_or("control");
        live.with_target_transcript(&frame.target, |live, _| {
            let message = match frame.value["error"].as_str() {
                Some(reason) => format!("{command} failed: {reason}"),
                None => format!("{command} acknowledged"),
            };
            live.push_transcript_line(message);
        });
        return;
    }
    if !attachment.accepts(&frame) {
        return;
    }
    if frame.value["_passive_watch"] == true {
        apply_passive_watch_frame(app, live, attachment, &frame);
    }
}

fn route_task_event(
    transcript: &mut widgets::TranscriptWidget,
    context: &crate::daemon_client::ChatContext,
    event: &gremlins::events::EventKind,
) -> bool {
    transcript.apply_task_event(&context.corr_id, &context.context, event)
}

fn render_execution_frame<B: ratatui::backend::Backend>(
    live: &mut LiveArea<B>,
    target: &Target,
    value: &serde_json::Value,
) {
    let kind = value["event"]["type"].as_str().unwrap_or("");
    let record = gremlins::log_record::LogRecord::from_value(value).ok();
    let invocation = if value["_passive_watch"] == true {
        record
            .as_ref()
            .and_then(|record| Target::project(&record.corr_id))
            .unwrap_or_else(|| target.clone())
    } else {
        target.clone()
    };
    // A malformed Task record must not become stage response/reasoning output.
    // Recover only its identity; never render its undecodable payload.
    if record.is_none()
        && matches!(kind, "stream_chunk" | "reasoning_chunk" | "turn_complete")
        && value["corr_id"]
            .as_str()
            .and_then(|corr| corr.parse::<gremlins::events::CorrId>().ok())
            .is_some_and(|corr| corr.task().is_some())
    {
        return;
    }
    let value = &value["event"];
    live.with_invocation_transcript(target, &invocation, |live, reasoning| {
        if let Some(record) = &record {
            let context = crate::daemon_client::ChatContext::from_record(record);
            if route_task_event(live, &context, &record.event) {
                return;
            }
        }
        let text = value["text"].as_str().unwrap_or("");
        match kind {
            "log_line" => {
                if let Some(gremlins::events::EventKind::LogLine { level, line }) =
                    record.as_ref().map(|record| &record.event)
                {
                    let label = match level {
                        gremlins::events::LogLevel::Warn => Some("warn"),
                        gremlins::events::LogLevel::Error => Some("error"),
                        _ => None,
                    };
                    if let Some(label) = label {
                        live.push_transcript_line(format!("{label}: {line}"));
                    }
                }
            }
            "exec_output" => {
                live.push_exec_output_record(text, value["is_stderr"] == true);
            }
            "stage_boundary" => live.push_transcript_line(format!(
                "stage {}: {}",
                value["stage"].as_str().unwrap_or(""),
                if value["active"] == true {
                    "started"
                } else {
                    "ended"
                }
            )),
            "stream_chunk" => live.push_response(text),
            "reasoning_chunk" => reasoning.push_text(text),
            "tool_output_chunk" => live.push_tool_output_chunk(
                value["id"].as_str().unwrap_or(""),
                value["call"].as_str().unwrap_or(""),
                text,
            ),
            "tool_result" => {
                if let Some(gremlins::events::EventKind::ToolResult {
                    id, call, status, ..
                }) = record.as_ref().map(|record| &record.event)
                {
                    live.commit_tool_result(id, call, *status);
                }
            }
            "stream_reset" => {
                live.clear_current_turn();
                *reasoning = new_reasoning_band();
            }
            "turn_complete" => {
                let calls: Vec<String> = value["tool_calls"]
                    .as_array()
                    .map(|a| {
                        a.iter()
                            .filter_map(|v| v.as_str().map(String::from))
                            .collect()
                    })
                    .unwrap_or_default();
                live.reconcile_tool_calls(&calls);
                live.reconcile_response(text);
                let title = match record.as_ref().map(|r| &r.event) {
                    Some(gremlins::events::EventKind::TurnComplete {
                        invocation_totals: Some(totals),
                        ..
                    }) => reasoning_title(REASONING_PLACEHOLDER_TITLE, totals),
                    _ => REASONING_PLACEHOLDER_TITLE.to_owned(),
                };
                reasoning.set_title(&title);
            }
            "done" | "ended" => {
                if !text.is_empty() {
                    live.reconcile_response(text);
                }
                let summary = value["summary"].as_str().unwrap_or("");
                if !summary.is_empty() && summary != text {
                    if !live.response_is_empty() {
                        live.push_response("\n\n");
                    }
                    live.push_response(summary);
                }
                reasoning.complete();
                live.finish_turn();
                live.clear_tool_output();
                if let Some(reason) = value["reason"].as_str() {
                    live.push_transcript_line(format!("{kind}: {reason}"));
                }
            }
            "operator_message" => {
                live.submit_prompt(text.to_string());
            }
            "system_warning" | "error" | "lagged" => live.push_transcript_line(format!(
                "{}: {}",
                kind,
                value["message"]
                    .as_str()
                    .or(value["reason"].as_str())
                    .unwrap_or(text)
            )),
            _ => {}
        }
    });
}

/// Transport ownership is distinct from the retained persisted tree reads.
#[derive(Default)]
struct WatchFollow {
    live: Option<(u64, Target)>,
    store_id: Option<u64>,
    terminal: bool,
}

impl WatchFollow {
    fn live_id(&self) -> Option<u64> {
        self.live.as_ref().map(|(id, _)| *id)
    }

    fn install(&mut self, id: u64, target: Target) {
        self.live = Some((id, target));
        self.store_id = Some(id);
        self.terminal = false;
    }

    fn complete(&mut self, id: u64) {
        if self.live_id() == Some(id) {
            self.live = None;
        }
    }

    fn close(&mut self, session: &Arc<DaemonSession>) {
        if let Some((id, _)) = self.live.take() {
            let session = Arc::clone(session);
            tokio::spawn(async move {
                session.close_subscription(id).await;
            });
        }
        self.store_id = None;
        self.terminal = false;
    }
}

/// Route Watch navigation without changing run-selection semantics.
fn watch_visible_motion(app: &App, key: &crossterm::event::KeyEvent) -> Option<char> {
    use crossterm::event::KeyModifiers;
    if app.screen != Screen::Runs
        || app.history_search.is_some()
        || !(key.modifiers - KeyModifiers::SHIFT).is_empty()
    {
        return None;
    }
    match key.code {
        KeyCode::Char(ch @ ('H' | 'M' | 'L')) => Some(ch),
        _ => None,
    }
}

/// Synchronous character dispatch shared by the event loop and routing tests.
#[derive(Debug, PartialEq, Eq)]
enum CharacterKeyAction {
    Redraw,
    WatchJump(char),
    WatchLegendToggle,
    InputChanged,
    Ignored,
}

fn dispatch_character_key(app: &mut App, key: &crossterm::event::KeyEvent) -> CharacterKeyAction {
    use crossterm::event::KeyModifiers;
    if key.code == KeyCode::Char('l') && key.modifiers.contains(KeyModifiers::CONTROL) {
        return CharacterKeyAction::Redraw;
    }
    if key.code == KeyCode::Char('?')
        && app.screen == Screen::Runs
        && app.history_search.is_none()
        && (key.modifiers - KeyModifiers::SHIFT).is_empty()
    {
        return CharacterKeyAction::WatchLegendToggle;
    }
    if let Some(motion) = watch_visible_motion(app, key) {
        return CharacterKeyAction::WatchJump(motion);
    }
    let KeyCode::Char(ch) = key.code else {
        return CharacterKeyAction::Ignored;
    };
    if app.history_search.is_some() {
        app.search_push_char(ch);
    } else if app.screen.is_chat() {
        app.insert_char(ch);
        app.dismiss_completion();
        // Typing a fresh character resets history navigation.
        app.history_cursor = None;
    } else {
        return CharacterKeyAction::Ignored;
    }
    CharacterKeyAction::InputChanged
}

fn move_watch_cursor(app: &mut App, delta: i32) {
    app.watch_cursor_move(delta);
}

/// Close the watch stream pane: release the follow socket and clear the log tail.
fn close_watch_follow<B: ratatui::backend::Backend>(
    app: &mut App,
    live_area: &mut LiveArea<B>,
    session: &Arc<DaemonSession>,
    watch_follow: &mut WatchFollow,
) {
    watch_follow.close(session);
    app.watch_following = None;
    app.watch_tree = None;
    app.watch_follow_error = None;
    live_area.clear_watch_stream();
}

// Ownership and selector lifetime belong to the coordinator, not persisted seeding.
fn watch_seed_owners(
    attachment: &Attachment,
    follow: &WatchFollow,
) -> impl Iterator<Item = (u64, Target)> {
    let attached = attachment.subscription.zip(attachment.target.clone());
    [attached, follow.live.clone()].into_iter().flatten()
}

#[allow(clippy::too_many_arguments)]
fn handle_store_result<B: ratatui::backend::Backend>(
    event: store_queries::ResultEvent,
    app: &mut App,
    live_area: &mut LiveArea<B>,
    session: &Arc<DaemonSession>,
    watch_follow: &mut WatchFollow,
    store_tx: &mpsc::UnboundedSender<store_queries::ResultEvent>,
    initial_snapshot_pending: &mut bool,
    status_reads: &mut store_queries::StatusReads,
    watch_seeds: &mut watch_seed::WatchSeeds,
) {
    // Apply results before completing the read: completion may advance the
    // generation for a queued usage refresh, invalidating this accepted result.
    match event {
        store_queries::ResultEvent::Snapshot { generation, runs } => {
            store_queries::prepare_initial_snapshot(
                app,
                initial_snapshot_pending,
                generation,
                status_reads.generation(),
                &runs,
            );
            apply_store_snapshot(
                app,
                live_area,
                session,
                watch_follow,
                generation,
                status_reads.generation(),
                &runs,
            );
            status_reads.complete(generation, store_tx);
        }
        store_queries::ResultEvent::SnapshotError {
            generation,
            message,
        } => {
            if generation == status_reads.generation() {
                live_area.push_transcript_line(message);
            }
            status_reads.complete(generation, store_tx);
        }
        store_queries::ResultEvent::ActiveInvocations {
            request,
            selector,
            executions,
        } => {
            if watch_seeds.apply(&mut app.live_executions, request, &selector, executions) {
                app.ensure_watch_selection();
            }
        }
        store_queries::ResultEvent::WatchDefinition {
            subscription,
            id,
            definition,
            history,
        } => {
            app.apply_watch_definition(
                watch_follow.store_id == Some(subscription),
                &id,
                definition,
                history,
            );
        }
        store_queries::ResultEvent::WatchBoundaries {
            subscription,
            id,
            generation,
            result,
        } => {
            app.apply_watch_boundaries(
                watch_follow.store_id == Some(subscription),
                &id,
                generation,
                result,
            );
        }
        store_queries::ResultEvent::WatchUsage {
            subscription,
            id,
            result,
        } => {
            app.apply_watch_usage(watch_follow.store_id == Some(subscription), &id, result);
        }
        store_queries::ResultEvent::WatchTries {
            subscription,
            id,
            tries,
        } => {
            app.apply_watch_tries(watch_follow.store_id == Some(subscription), &id, tries);
        }
        store_queries::ResultEvent::Output { target, lines } => {
            live_area.with_target_transcript(&target, |transcript, _| {
                transcript.push_transcript_block(lines)
            });
        }
    }
}

/// Persisted reads outlive finite transport replay, but never their subscription owner.
fn dispatch_watch_store_reads(
    app: &mut App,
    follow: &WatchFollow,
    store_tx: &mpsc::UnboundedSender<store_queries::ResultEvent>,
) {
    let (Some(subscription), Some(tree)) = (follow.store_id, app.watch_tree.as_mut()) else {
        return;
    };
    if let Some(generation) = tree.take_refresh() {
        store_queries::fetch_watch_boundaries(
            store_tx,
            subscription,
            tree.run_id.clone(),
            generation,
            tree.boundary_scanner(),
        );
    }
    if let Some(scopes) = tree.take_usage_request() {
        store_queries::fetch_watch_usage(store_tx, subscription, tree.run_id.clone(), scopes);
    }
    // A child run whose parallel group is ambiguous needs fresher persisted tries.
    if tree.take_tries_request() {
        store_queries::fetch_watch_tries(store_tx, subscription, tree.run_id.clone());
    }
}

fn apply_store_snapshot<B: ratatui::backend::Backend>(
    app: &mut App,
    live_area: &mut LiveArea<B>,
    session: &Arc<DaemonSession>,
    watch_follow: &mut WatchFollow,
    generation: u64,
    current: u64,
    runs: &[RunListing],
) {
    let watched = app.watch_following.clone();
    let removed = store_queries::reconcile_store_snapshot(app, generation, current, runs);
    if watched.as_ref().is_some_and(|id| removed.contains(id)) {
        // Removal clears the watch identity; restore it for subscription cleanup.
        app.watch_following = watched;
        close_watch_follow(app, live_area, session, watch_follow);
    }
}

/// Open the pane using a session-owned, identity-scoped watch subscription.
async fn start_watch_follow<B: ratatui::backend::Backend>(
    app: &mut App,
    live_area: &mut LiveArea<B>,
    session: &Arc<DaemonSession>,
    id: String,
    watch_follow: &mut WatchFollow,
    store_tx: &mpsc::UnboundedSender<store_queries::ResultEvent>,
) {
    let Some(id) = app.watch_run_id(&id).map(str::to_owned) else {
        return;
    };
    close_watch_follow(app, live_area, session, watch_follow);
    app.open_watch_follow(id.clone());
    subscribe_watch_follow(app, live_area, session, watch_follow, store_tx);
}

/// Renew transport ownership without replacing the tree or its selection.
fn subscribe_watch_follow<B: ratatui::backend::Backend>(
    app: &mut App,
    live_area: &mut LiveArea<B>,
    session: &Arc<DaemonSession>,
    watch_follow: &mut WatchFollow,
    store_tx: &mpsc::UnboundedSender<store_queries::ResultEvent>,
) {
    let Some(id) = app.watch_following.clone() else {
        return;
    };
    watch_follow.close(session);
    app.watch_follow_error = None;
    if let Some(tree) = &mut app.watch_tree {
        tree.reconnect();
        tree.finish_usage();
        tree.request_usage();
    }
    if let Some(view) = live_area.runs_view_mut() {
        view.watch_pending = true;
    }
    // Follow the aggregate so the tree receives every sibling's lifecycle.
    let selector = Target::from_run(id.clone());
    let subscription = session.open_watch_async_with_replay(
        serde_json::json!({"kind":"inline"}),
        (*selector).clone(),
        1000,
    );
    watch_follow.install(subscription, selector);
    watch_follow.terminal = !app.watch_run_is_running(&id);
    store_queries::fetch_watch_definition(store_tx, subscription, id);
}

fn apply_watch_frame<B: ratatui::backend::Backend>(
    app: &mut App,
    live_area: &mut LiveArea<B>,
    frame: &serde_json::Value,
    subscription: u64,
    follow: &Option<u64>,
) {
    if *follow != Some(subscription) || app.watch_following.is_none() {
        return;
    }
    // Aggregate watches contain child runs and sibling invocations; the
    // run-wide tree consumes all of them, so frames are not invocation-filtered.
    let kind = frame["type"].as_str().unwrap_or("");
    if kind == "reconnected" {
        if let Some(tree) = &mut app.watch_tree {
            tree.reconnect();
        }
    }
    let Some(view) = live_area.runs_view_mut() else {
        return;
    };
    if kind == "watched" {
        view.watch_pending = false;
    } else if matches!(kind, "transport_error" | "error") {
        view.watch_pending = false;
        let reason = stream_pane::connection_error(frame);
        app.watch_follow_error = Some(reason.to_owned());
        live_area.push_watch_notice(reason);
        return;
    } else if view.watch_pending {
        return;
    }
    app.observe_lifecycle_frame(frame);
    if let Some(tree) = &mut app.watch_tree {
        tree.observe(frame);
    }
    // Connection notices are not persisted, so the log reader cannot restore
    // them; forward them so a disconnected tree is never shown as live.
    if matches!(kind, "lagged" | "reconnecting" | "reconnected") {
        live_area.push_watch_line(frame.to_string());
    }
}

/// Handle inline-watch ownership, returning unhandled events for the remaining session routes.
#[allow(clippy::too_many_arguments)]
async fn handle_watch_coordinator_event<B: ratatui::backend::Backend>(
    event: crate::daemon_client::SessionEvent,
    app: &mut App,
    live_area: &mut LiveArea<B>,
    session: &Arc<DaemonSession>,
    follow: &mut WatchFollow,
    store_tx: &mpsc::UnboundedSender<store_queries::ResultEvent>,
    status_reads: &mut store_queries::StatusReads,
    watch_seeds: &mut watch_seed::WatchSeeds,
    watch_log: &mut watch_log::WatchLog,
    watch_log_tx: &mpsc::UnboundedSender<watch_log::ResultEvent>,
) -> Option<crate::daemon_client::SessionEvent> {
    use crate::daemon_client::SessionEvent;
    match event {
        SessionEvent::Bus(record) => {
            let effects = bus_events::apply(app, watch_seeds, record);
            match effects.follow_lifecycle {
                bus_events::FollowLifecycle::Removed => {
                    if let Some(id) = follow.live_id() {
                        watch_seeds.closed(id);
                    }
                    close_watch_follow(app, live_area, session, follow);
                }
                bus_events::FollowLifecycle::Terminal => follow.terminal = true,
                bus_events::FollowLifecycle::Started
                    if follow.live_id().is_none() || follow.terminal =>
                {
                    if let Some(id) = follow.live_id() {
                        watch_seeds.closed(id);
                    }
                    subscribe_watch_follow(app, live_area, session, follow, store_tx);
                    watch_log.reconnected(app, watch_log_tx, live_area);
                }
                bus_events::FollowLifecycle::Started | bus_events::FollowLifecycle::None => {}
            }
            if effects.refresh_status {
                status_reads.refresh(store_tx);
            }
        }
        SessionEvent::SubscriptionCompleted { id } => {
            watch_seeds.closed(id);
            follow.complete(id);
            session.close_subscription(id).await;
        }
        SessionEvent::SubscriptionOpened { id, result, .. } if follow.live_id() == Some(id) => {
            if result.is_ok() {
                watch_seeds.opened(id, store_tx);
            } else {
                watch_seeds.closed(id);
            }
            let raw = match result {
                Ok(()) => serde_json::json!({"type":"watched"}),
                Err(reason) => serde_json::json!({"type":"transport_error", "reason":reason}),
            };
            apply_watch_frame(app, live_area, &raw, id, &follow.live_id());
        }
        SessionEvent::Subscription { id, frames } if follow.live_id() == Some(id) => {
            for raw in frames {
                if raw["type"] == "reconnected" {
                    watch_seeds.reconnected(id, store_tx);
                    watch_log.reconnected(app, watch_log_tx, live_area);
                }
                watch_seeds.on_frame(Some(id), &raw);
                apply_watch_frame(app, live_area, &raw, id, &follow.live_id());
            }
        }
        event => return Some(event),
    }
    None
}

/// What a `Ctrl+W` press should do given the current app state.
///
/// Extracted from the event loop so the key routing can be unit-tested
/// without constructing a terminal, live area, or daemon client.
#[derive(Debug, Clone, PartialEq, Eq)]
enum WatchKeyAction {
    /// The chord is inert (history search or a screen-owned prompt).
    NoOp,
    /// From chat: enter the runs table and refresh its statuses.
    EnterRuns,
    /// From runs with an open pane: close the inline watch pane.
    ClosePane,
    /// From runs with a selection and no pane: open the pane for `id`.
    OpenPane(String),
    /// From runs with nothing to follow: return to chat.
    ExitToChat,
}

/// Classify a `Ctrl+W` press from the current app state.
fn watch_key_action(app: &App) -> WatchKeyAction {
    if app.history_search.is_some() {
        return WatchKeyAction::NoOp;
    }
    match &app.screen {
        Screen::Chat => WatchKeyAction::EnterRuns,
        Screen::Runs => {
            if app.watch_following.is_some() {
                WatchKeyAction::ClosePane
            } else if let Some(selected) = app.watch_selection.clone() {
                WatchKeyAction::OpenPane(selected)
            } else {
                WatchKeyAction::ExitToChat
            }
        }
        #[allow(unreachable_patterns)]
        _ => WatchKeyAction::NoOp,
    }
}

fn selected_session_chat_turn_active(app: &App) -> bool {
    app.is_session_chat(&app.selected_target) && app.conversations.session_chat_turn().is_some()
}

/// Classify a Ctrl+C press at `now` against the pending-quit state.
///
/// Returns `true` when a prior first press is still within
/// `PENDING_QUIT_WINDOW`, in which case this press should quit the TUI.
/// Otherwise the press becomes the new first press — (re-)arming the
/// confirmation window — and `false` is returned.
fn ctrl_c_should_quit(pending_quit: &mut Option<Instant>, now: Instant) -> bool {
    let quit = pending_quit.is_some_and(|first| now.duration_since(first) <= PENDING_QUIT_WINDOW);
    if !quit {
        *pending_quit = Some(now);
    }
    quit
}

/// Exit any non-chat screen and tear down its session-owned aux sockets.
///
/// Returns `true` when a full-screen view was active and is now dropped.
fn exit_current_screen<B: ratatui::backend::Backend>(
    app: &mut App,
    live_area: &mut LiveArea<B>,
    session: &Arc<DaemonSession>,
    watch_follow: &mut WatchFollow,
) -> bool {
    if !app.exit_screen() {
        return false;
    }

    live_area.exit_screen_view();

    close_watch_follow(app, live_area, session, watch_follow);

    true
}

/// Close any non-chat layer (watch pane first, then full-screen view).
///
/// Returns `true` when a layer was consumed. This runs before active-turn and
/// idle routing for both ESC and Ctrl+C.
fn dismiss_non_chat_layer<B: ratatui::backend::Backend>(
    app: &mut App,
    live_area: &mut LiveArea<B>,
    session: &Arc<DaemonSession>,
    watch_follow: &mut WatchFollow,
) -> bool {
    if app.screen == Screen::Runs && app.watch_following.is_some() {
        close_watch_follow(app, live_area, session, watch_follow);
        return true;
    }
    exit_current_screen(app, live_area, session, watch_follow)
}

/// Fire a `cancel_chat` request at the daemon without blocking the event loop.
fn send_cancel_chat(session: &Arc<DaemonSession>, active_turn: Option<&str>, mode: &str) {
    session.request_async(
        serde_json::json!({"kind":"cancel","turn":active_turn,"mode":mode}),
        SessionRequest::CancelChat {
            turn: active_turn.map(str::to_owned),
            mode: mode.to_owned(),
        },
    );
}

/// Retire the interrupted turn without dismissing its addressed draft.
fn clear_active_turn_ui<B: ratatui::backend::Backend>(app: &mut App, live_area: &mut LiveArea<B>) {
    live_area.clear_current_turn();
    finish_session_chat_request(app, live_area);
}

/// Request a soft interrupt for the active turn without tearing down the UI.
fn soft_interrupt_active_turn(session: &Arc<DaemonSession>, app: &App) {
    send_cancel_chat(session, app.conversations.session_chat_turn(), "soft");
}

/// Hard-cancel the active turn and invalidate its pending events.
fn hard_cancel_active_turn<B: ratatui::backend::Backend>(
    app: &mut App,
    live_area: &mut LiveArea<B>,
    session: &Arc<DaemonSession>,
) {
    app.background
        .retire_turn(app.conversations.session_chat_turn());
    send_cancel_chat(session, app.conversations.session_chat_turn(), "hard");
    clear_active_turn_ui(app, live_area);
}

/// Run the shared Esc / first-Ctrl+C reset path.
/// Ordering is deliberate: an open watch stream pane closes first, then any
/// full-screen view returns to chat, then the main input bar is cleared and
/// any in-flight chat turn is cancelled.
///
/// Returns `true` when a screen was exited or a watch pane was closed, in
/// which case the caller should `continue` the event loop immediately; the
/// clear/cancel path returns `false` and falls through, exactly as the
/// original Esc arm did.
fn handle_esc_reset<B: ratatui::backend::Backend>(
    app: &mut App,
    live_area: &mut LiveArea<B>,
    session: &Arc<DaemonSession>,
    watch_follow: &mut WatchFollow,
) -> bool {
    // Note: Esc only clears the ephemeral tool slot when it actually cancels
    // an in-flight turn (via `clear_current_turn` below). Clearing it up
    // front was wrong: Esc on the Runs screen (closing a pane or returning
    // to chat) while a turn streams in the background must not wipe that
    // turn's live tool streams.
    if dismiss_non_chat_layer(app, live_area, session, watch_follow) {
        return true;
    }

    // Idle Esc is now handled by the event-loop-level routing (it is inert
    // when no turn is active). This path is only reached for the idle
    // Ctrl+C first-press fall-through; clear the prompt to match the
    // historical behaviour.
    app.clear_input();
    app.input_cursor = 0;
    app.clear_completion();
    live_area.reset_input_scroll();

    false
}

/// Build the `chat` request payload sent to the daemon. Carries the operator's
/// project root so the chat gremlin anchors against the actual project rather
/// than the daemon's own working directory.
fn build_chat_request(
    text: &str,
    project_root: &str,
    context: &str,
    env: &HashMap<String, String>,
    skills: &[gremlins::skills::SkillInvocation],
) -> serde_json::Value {
    let mut request = serde_json::json!({
        "op": "chat",
        "text": text,
        "project_root": project_root,
        "env": env,
    });
    if !context.is_empty() {
        request["context"] = serde_json::Value::String(context.to_string());
    }
    // Always send the skills array — even when empty — so the daemon knows
    // the full active set and `/clear` resets it.
    request["skills"] = serde_json::json!(skills);
    request
}

async fn enrich_chat_request(
    input: String,
    project_root: String,
    skills: Vec<gremlins::skills::SkillInvocation>,
) -> serde_json::Value {
    const CONTEXT_TIMEOUT: Duration = Duration::from_secs(5);
    let deadline = Instant::now() + CONTEXT_TIMEOUT;
    let prefetch_input = input.clone();
    let prefetch_root = project_root.clone();
    let enriched_input = match tokio::time::timeout(
        CONTEXT_TIMEOUT,
        tokio::task::spawn_blocking(move || {
            chat_prefetch::prefetch_context(&prefetch_input, &prefetch_root, deadline)
        }),
    )
    .await
    {
        Ok(Ok(prefetch)) if !prefetch.is_empty() => format!("{prefetch}\n\n---\n\n{input}"),
        _ => input,
    };
    let remaining = deadline
        .checked_duration_since(Instant::now())
        .unwrap_or(Duration::ZERO);
    let context_root = project_root.clone();
    let context = match tokio::time::timeout(
        remaining,
        tokio::task::spawn_blocking(move || chat_context::build_chat_context(&context_root)),
    )
    .await
    {
        Ok(Ok(context)) => context,
        _ => String::new(),
    };
    let env: HashMap<String, String> = std::env::vars().collect();
    build_chat_request(&enriched_input, &project_root, &context, &env, &skills)
}

/// Submit plain-text chat input to the daemon.
///
/// This is the shared tail of the Enter and `Ctrl+G`-editor paths. Caller
/// is responsible for taking the input, recording history, and stopping any
/// log follow first. Routing has already validated the session chat address and session.
fn send_chat_input<B: ratatui::backend::Backend>(
    live_area: &mut LiveArea<B>,
    app: &mut App,
    session: &Arc<crate::daemon_client::DaemonSession>,
    input: String,
) -> io::Result<()> {
    app.background.operator_prompt();
    send_chat_submission(live_area, app, session, Some(input))
}

fn preflight_named_skill(
    app: &App,
    invocation: gremlins::skills::SkillInvocation,
    skills: &[gremlins::skills::LoadedSkill],
) -> Result<CommandResult, &'static str> {
    if gremlins::skills::find_skill(skills, &invocation.name, false).is_none() {
        return Ok(CommandResult::Lines(vec![format!(
            "unknown command: /{} — type /help for available commands",
            invocation.name
        )]));
    }
    if app.session_recreating
        || !app
            .conversations
            .can_start_session_chat(&app.selected_target)
    {
        return Err("a skill can only be run when the session chat is ready for a message");
    }
    Ok(CommandResult::RunSkill(invocation))
}

fn send_named_skill<B: ratatui::backend::Backend>(
    app: &mut App,
    live: &mut LiveArea<B>,
    session: &Arc<DaemonSession>,
    invocation: gremlins::skills::SkillInvocation,
    display_input: String,
) -> io::Result<()> {
    queue_skill(app, invocation);
    send_chat_input(live, app, session, display_input)
}

/// Queue a validated operator skill without duplicating pending instructions.
fn queue_skill(app: &mut App, invocation: gremlins::skills::SkillInvocation) -> String {
    let name = invocation.name.clone();
    let message =
        format!("> /skill {name}\nskill {name:?} instructions will be sent with the next message");
    if let Some(pending) = app
        .pending_skills
        .iter_mut()
        .find(|skill| skill.name == name)
    {
        *pending = invocation;
    } else {
        app.pending_skills.push(invocation);
    }
    message
}

/// Both operator prompts and completion wakes use the same enriched transport.
fn send_chat_submission<B: ratatui::backend::Backend>(
    live_area: &mut LiveArea<B>,
    app: &mut App,
    session: &Arc<DaemonSession>,
    input: Option<String>,
) -> io::Result<()> {
    let wake = input.is_none();
    let turn = session.reserve_chat_turn();
    app.conversations.begin_session_chat_turn(turn.clone());
    // Start a new turn with the prompt.
    let target = app.session_chat_target();
    if app.is_session_chat(&app.selected_target) {
        live_area.clear_tool_output();
        live_area.submit_prompt(
            input
                .clone()
                .unwrap_or_else(|| "background commands finished".into()),
        );
    } else {
        live_area.with_target_transcript(&target, |transcript, reasoning| {
            *reasoning = screen::new_reasoning_band();
            if let Some(input) = &input {
                transcript.submit_prompt(input.clone());
            } else {
                transcript.submit_wake();
            }
        });
    }
    live_area.with_target_transcript(&target, |_, reasoning| {
        reasoning.set_title(crate::presentation::REASONING_PLACEHOLDER_TITLE);
    });

    if app.is_session_chat(&app.selected_target) {
        app.active_request = true;
    }
    live_area.set_target_active_request(&target, true);
    app.set_conversation_status(target.clone(), ConversationStatus::Running);

    // Force an immediate frame so the pinned prompt appears without waiting
    // for the first daemon event.
    screen_app::compose(live_area, app, None)?;
    // Ownership is established before asynchronous context enrichment.
    let session = Arc::clone(session);
    let project_root = gremlins::config::project_root()
        .to_string_lossy()
        .into_owned();
    let skills = if wake {
        Vec::new()
    } else {
        std::mem::take(&mut app.pending_skills)
    };
    session.request_async(
        serde_json::json!({"kind":"chat","turn":turn.clone(),"target":target.to_string(),"wake":wake}),
        SessionRequest::Chat {
            request: Box::pin(async move {
                let mut request = enrich_chat_request(input.unwrap_or_default(), project_root, skills).await;
                mark_wake_request(&mut request, wake);
                request["turn"] = serde_json::json!(turn);
                request
            }),
        },
    );

    Ok(())
}

fn mark_wake_request(request: &mut serde_json::Value, wake: bool) {
    if wake {
        request["wake"] = serde_json::json!(true);
        request.as_object_mut().unwrap().remove("text");
    }
}

fn handle_chat_reply<B: ratatui::backend::Backend>(
    app: &mut App,
    live: &mut LiveArea<B>,
    interrupt: &mut SessionChatInterrupt,
    turn: Option<String>,
    wake: bool,
    result: Result<serde_json::Value, String>,
) -> io::Result<()> {
    let empty = wake
        && result
            .as_ref()
            .is_ok_and(|v| v["type"] == "ok" && v["started"] == false);
    if empty && !app.session_recreating {
        app.background.resolve_retired_turn(turn.as_deref(), false);
        finish_empty_wake(app, live, turn.as_deref());
    }
    if let Err(error) = result {
        apply_session_chat_event(
            app,
            live,
            interrupt,
            gremlins::events::EventKind::Error {
                message: error,
                turn: None,
            },
            turn,
            None,
            None,
        )?;
    }
    Ok(())
}

/// A wake without receipts creates no daemon turn and leaves no UI turn either.
fn finish_empty_wake<B: ratatui::backend::Backend>(
    app: &mut App,
    live: &mut LiveArea<B>,
    turn: Option<&str>,
) {
    if app.session_recreating || turn.is_none() || app.conversations.session_chat_turn() != turn {
        return;
    }
    let target = app.session_chat_target();
    live.with_target_transcript(&target, |transcript, reasoning| {
        transcript.clear_current_turn();
        *reasoning = screen::new_reasoning_band();
    });
    finish_session_chat_request(app, live);
}

/// Parse the daemon's active chat model response.
///
/// The response has `model` as a string or `null` when the session has no
/// chat gremlin yet. A non-`ok` reply, a missing `model` key, or a
/// non-string/non-null model is treated as an error so a malformed reply can
/// never silently clear the info bar. The TUI never reads `tui.json` or
/// `state.json`; the daemon owns model state.
fn parse_chat_model(resp: &serde_json::Value) -> Result<Option<String>, String> {
    if resp.get("type").and_then(|v| v.as_str()) != Some("ok") {
        return Err(resp
            .get("message")
            .and_then(|v| v.as_str())
            .unwrap_or("chat_model request failed")
            .to_string());
    }

    match resp.get("model") {
        Some(serde_json::Value::Null) => Ok(None),
        Some(serde_json::Value::String(model)) => Ok(Some(model.clone())),
        _ => Err("chat_model response missing 'model' field".to_string()),
    }
}

/// Fatal TUI error, classified by whether it has already been reported on
/// the operator's terminal.
#[derive(Debug)]
pub enum RunError {
    /// The error was written to stdout after the terminal was restored. The
    /// caller must still exit nonzero, but must not print the message again.
    Reported,
    /// The error occurred while stderr was still the operator's terminal.
    /// The caller should print `gremlins: <message>` to stderr and exit
    /// nonzero.
    Unreported(String),
}

/// Initialise the terminal, run the event loop, and restore on exit.
pub async fn run() -> Result<(), RunError> {
    // Refuse to start the TUI when stdout is not a terminal.
    if !std::io::stdout().is_terminal() {
        eprintln!("gremlins: stdout is not a terminal — use `gremlins ls` to list gremlins");
        return Ok(());
    }

    // Load the process-global config before taking over the terminal or
    // redirecting stderr. A malformed settings.yaml is therefore returned
    // to the CLI entry point while stderr is still the operator's terminal.
    gremlins::config::init_global().map_err(|e| RunError::Unreported(e.to_string()))?;

    // Terminal setup also runs before the stderr redirect so setup failures
    // land on the real stderr. `LiveArea::new` leaves raw mode entered, so
    // on exit the `LiveArea` drop guard restores the cursor and raw mode.
    let mut live_area =
        LiveArea::new().map_err(|e| RunError::Unreported(format!("terminal setup failed: {e}")))?;

    // Snapshot the real stderr before redirecting it, so a post-redirect
    // failure can restore it before reporting the error. Use a close-on-exec
    // duplicate so a daemon spawned by `run_app` does not inherit a live
    // copy of the operator's stderr (which would keep a pipe reader waiting
    // for EOF after the TUI exits).
    let saved_stderr = unsafe { libc::fcntl(2, libc::F_DUPFD_CLOEXEC, 0) };

    // Redirect stderr to tui.log so debug logs persist next to executor.log.
    // Config is loaded first so a custom `paths.state-root` is honored for
    // the log path. Track whether the redirect succeeded: if it did not,
    // stderr is still the operator's terminal and the CLI entry point can
    // report post-loop failures there as usual.
    let mut stderr_redirected = false;
    let log_path = gremlins::config::state_root().join("tui.log");
    if let Ok(file) = std::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(&log_path)
    {
        use std::os::fd::IntoRawFd;
        let fd = file.into_raw_fd();
        unsafe { libc::dup2(fd, 2) };
        unsafe { libc::close(fd) };
        stderr_redirected = true;
    }

    if let Err(e) = run_app(&mut live_area).await {
        // Restore the terminal first so the message is printed on a sane
        // terminal rather than into raw mode, then restore the saved stderr
        // (when we were able to snapshot it).
        drop(live_area);
        if saved_stderr >= 0 {
            unsafe { libc::dup2(saved_stderr, 2) };
            unsafe { libc::close(saved_stderr) };
        }

        if stderr_redirected {
            // The operator's stderr may itself have been redirected before
            // launch (for example `gremlins 2>/dev/null`), so restoring fd 2
            // is not enough to make the error visible. Issue #1951 requires
            // these fatal event-loop/daemon errors on stdout after the
            // terminal is restored. The CLI exits nonzero without printing
            // this message again.
            println!("gremlins: {e}");
            return Err(RunError::Reported);
        }

        return Err(RunError::Unreported(e.to_string()));
    }

    if saved_stderr >= 0 {
        unsafe { libc::close(saved_stderr) };
    }
    Ok(())
}

fn discover_current_project_skills(
) -> Result<Vec<gremlins::skills::LoadedSkill>, gremlins::config::ConfigError> {
    use gremlins::config::{self, Config};

    let root = config::project_root();
    let config = Config::load_for_overlay(&config::project_overlay_dir(&root))?;
    Ok(gremlins::skills::discover(&root, &config))
}

fn skill_entries(skills: &[gremlins::skills::LoadedSkill]) -> Vec<completion::SkillEntry> {
    gremlins::skills::operator_visible_skills(skills)
        .map(|loaded| completion::SkillEntry {
            name: loaded.skill.name.clone(),
            argument_hint: (!loaded.skill.argument_hint.is_empty())
                .then(|| loaded.skill.argument_hint.clone()),
            description: loaded.skill.description.clone(),
        })
        .collect()
}

/// Path to the persisted input history file, under `$state_root/tui/`.
fn history_path() -> std::path::PathBuf {
    gremlins::config::state_root()
        .join("tui")
        .join("history.json")
}

/// Maximum byte size of the history file we are willing to read. A larger
/// file is treated as absent (empty history), guarding against a pathological
/// file exhausting memory before the event loop starts.
const HISTORY_MAX_BYTES: u64 = 1 << 20; // 1 MiB

/// Load the persisted input history (a JSON array of strings, newest-last).
///
/// A missing, unreadable, oversized, or malformed file yields an empty
/// history — never a fatal error and never a transcript line. The result is
/// capped to [`App::HISTORY_CAP`] entries so a valid oversized file cannot
/// bypass the bounded-history policy.
fn load_history() -> Vec<String> {
    let path = history_path();
    let data = match std::fs::read(&path) {
        Ok(data) => data,
        Err(_) => return Vec::new(),
    };
    if data.len() as u64 > HISTORY_MAX_BYTES {
        return Vec::new();
    }
    let mut history: Vec<String> = serde_json::from_slice(&data).unwrap_or_default();
    if history.len() > App::HISTORY_CAP {
        history.drain(..history.len() - App::HISTORY_CAP);
    }
    history
}

/// Persist the input history as a JSON array of strings (newest-last).
///
/// Errors are silently ignored (logged at most); history persistence must
/// never fail the TUI. The write is atomic: data goes to a sibling temp file
/// which is then renamed over the target, so a crash mid-write leaves the
/// previous file intact rather than a truncated one.
fn save_history(history: &[String]) {
    let path = history_path();
    if let Some(dir) = path.parent() {
        if std::fs::create_dir_all(dir).is_err() {
            return;
        }
    }
    let data = match serde_json::to_string_pretty(history) {
        Ok(data) => data,
        Err(_) => return,
    };
    let tmp = path.with_extension("json.tmp");
    if std::fs::write(&tmp, data).is_err() {
        log::debug!("tui: failed to write history to {}", tmp.display());
        return;
    }
    if std::fs::rename(&tmp, &path).is_err() {
        log::debug!("tui: failed to rename history into {}", path.display());
        let _ = std::fs::remove_file(&tmp);
    }
}

fn spawn_terminal_reader(reader: ReaderChannels, ct_tx: mpsc::UnboundedSender<Event>) {
    let ReaderChannels {
        mut suspend_rx,
        mut resume_rx,
        parked,
        dead,
    } = reader;
    tokio::spawn(async move {
        loop {
            if suspend_rx.try_recv().is_ok() {
                parked.notify_one();
                if resume_rx.recv().await.is_none() {
                    break;
                }
                continue;
            }
            match crossterm::event::poll(Duration::from_millis(20)) {
                Ok(true) => match crossterm::event::read() {
                    Ok(ev) => {
                        if ct_tx.send(ev).is_err() {
                            break;
                        }
                    }
                    Err(_) => break,
                },
                Ok(false) => tokio::time::sleep(Duration::from_millis(10)).await,
                Err(_) => break,
            }
        }
        dead.notify_one();
    });
}

struct LoopIo {
    session: Arc<crate::daemon_client::DaemonSession>,
    events: mpsc::Receiver<crate::daemon_client::SessionEvent>,
    ct_rx: mpsc::UnboundedReceiver<Event>,
    suspend_handle: SuspendHandle,
}

async fn run_app(live_area: &mut LiveArea) -> io::Result<()> {
    let mut session = crate::daemon_client::DaemonSession::connect(true)
        .await
        .map_err(|e| io::Error::new(io::ErrorKind::NotConnected, e))?;
    let events = session.take_events();
    let session = Arc::new(session);
    let (suspend_handle, reader) = SuspendHandle::new();
    let (ct_tx, ct_rx) = mpsc::unbounded_channel::<Event>();
    spawn_terminal_reader(reader, ct_tx);
    run_app_loop(
        live_area,
        LoopIo {
            session,
            events,
            ct_rx,
            suspend_handle,
        },
        LiveArea::resize,
    )
    .await
}

async fn run_app_loop<B: ratatui::backend::Backend>(
    live_area: &mut LiveArea<B>,
    mut io: LoopIo,
    resize: fn(&mut LiveArea<B>, u16, u16) -> io::Result<()>,
) -> io::Result<()> {
    let result = run_app_loop_inner(live_area, &mut io, resize).await;
    io.session.close().await;
    result
}

async fn run_app_loop_inner<B: ratatui::backend::Backend>(
    live_area: &mut LiveArea<B>,
    io: &mut LoopIo,
    resize: fn(&mut LiveArea<B>, u16, u16) -> io::Result<()>,
) -> io::Result<()> {
    let LoopIo {
        session,
        events: event_rx,
        ct_rx,
        suspend_handle,
    } = io;
    let client = Arc::clone(session);
    let mut app = App::new();

    // Seed the in-memory history from the persisted file before the event
    // loop starts, so Up/Down recall survives a TUI restart.
    app.input_history = load_history();

    // ── Connect to the daemon socket ──────────────────────────────
    install_session_chat(&mut app, session).await;

    // ── Initial state snapshot ────────────────────────────────────
    let (store_tx, mut store_rx) = mpsc::unbounded_channel();
    let mut status_reads = store_queries::StatusReads::default();
    status_reads.start(&store_tx);

    // Query the daemon for the active chat model before the first prompt so
    // the info bar can show a restored session's model immediately.
    request_chat_model(&client, &app.session_chat_target());
    let mut initial_snapshot_pending = true;

    // ── Log follow state ──────────────────────────────────────────
    let mut log_follow: Option<crate::daemon_client::LogFollow> = None;
    let mut watch_log = watch_log::WatchLog::default();
    let (watch_log_tx, mut watch_log_rx) = mpsc::unbounded_channel();
    let mut frame_tick = tokio::time::interval(Duration::from_millis(200));
    frame_tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    // Dedicated follow for the inline watch stream pane.
    let mut watch_follow = WatchFollow::default();
    // A navigation shortcut must not replace the very draft being parked.
    let mut attachment = Attachment::default();
    let mut watch_seeds = watch_seed::WatchSeeds::default();

    // ── Startup banner ────────────────────────────────────────────
    for line in motif::banner() {
        live_area.push_styled_line(line);
    }

    // ── Ctrl+C pending-quit state (event-loop-local input routing) ──
    let mut pending_quit: Option<Instant> = None;
    // ── Active-turn interrupt state (soft -> hard -> no-op) ──
    let mut interrupt = SessionChatInterrupt::default();

    let (skills_tx, mut skills_rx) = mpsc::unbounded_channel();
    #[derive(PartialEq, Eq)]
    enum SkillRead {
        Idle,
        Pending,
        Superseded,
    }
    let mut skill_read = SkillRead::Idle;
    let mut slash_input = false;

    // A batch may read one event past its chat output. Preserve channel order.
    let mut pending_session_event = None;

    // ── Event loop ────────────────────────────────────────────────
    loop {
        let starts_with_slash = app.input.text().trim_start().starts_with('/');
        if !starts_with_slash {
            slash_input = false;
        } else if !slash_input && skill_read == SkillRead::Idle {
            slash_input = true;
            skill_read = SkillRead::Pending;
            let skills_tx = skills_tx.clone();
            tokio::task::spawn_blocking(move || {
                let skills = discover_current_project_skills().unwrap_or_default();
                let _ = skills_tx.send(skill_entries(&skills));
            });
        }
        watch_seeds.reconcile(watch_seed_owners(&attachment, &watch_follow));
        if let Some((tag, request)) = background::take_refresh_request(&mut app) {
            client.request_async(tag, request);
        }
        let (cols, _rows) = live_area.size();
        app.width = cols;
        interrupt.disarm_if_stale(&app, Instant::now());
        dispatch_watch_store_reads(&mut app, &watch_follow, &store_tx);
        // Reconcile before composing so a new selection never renders stale output.
        watch_log.reconcile(&app, &watch_log_tx, live_area);
        let controllable = selected_execution_controllable(&app, &attachment);
        app.refresh_tooltip(controllable);
        screen_app::compose(
            live_area,
            &app,
            log_follow.as_ref().map(crate::daemon_client::LogFollow::id),
        )?;
        // A completed batch must be visible before a wake starts another turn.
        if background::take_wake(&mut app) {
            send_chat_submission(live_area, &mut app, &client, None)?;
        }

        tokio::select! {
            Some(skills) = skills_rx.recv() => {
                if skill_read == SkillRead::Pending {
                    app.skills = skills;
                }
                skill_read = SkillRead::Idle;
            }
            Some(event) = watch_log_rx.recv() => {
                watch_log.apply(event, live_area);
            }
            Some(event) = store_rx.recv() => {
                handle_store_result(event, &mut app, live_area, session,
                    &mut watch_follow, &store_tx, &mut initial_snapshot_pending,
                    &mut status_reads, &mut watch_seeds);
            }
            _ = frame_tick.tick(), if log_follow.is_some() || watch_log.is_active()
                || app.watch_clock_running() => {
                watch_log.tick(live_area);
                if let Some(follow) = log_follow.as_mut() {
                    let crate::daemon_client::Tick { lines, end } = follow.tick();
                    for line in lines {
                        live_area.push_transcript_line(line);
                    }
                    if let Some(end) = end {
                        live_area.push_transcript_line(format_log_end(end));
                        log_follow = None;
                    }
                }
            }
            // ── Crossterm events ──────────────────────────────
            Some(ev) = ct_rx.recv() => {
                match ev {
                    Event::Key(key) if key.kind == KeyEventKind::Press => match key.code {
                        KeyCode::Char('r')
                            if key.modifiers.contains(crossterm::event::KeyModifiers::CONTROL) =>
                        {
                            // Ctrl+R reverse history search — Chat screen only.
                            if !app.screen.is_chat() {
                                continue;
                            }
                            if app.history_search.is_some() {
                                // Already searching: cycle to next (older) match.
                                app.search_next();
                            } else {
                                // Enter search mode.
                                app.enter_search();
                            }
                            live_area.ensure_input_cursor_visible(
                                app.input_cursor,
                                app.input.text(),
                                app.width,
                            );
                        }
                        KeyCode::Char('c')
                            if key.modifiers.contains(crossterm::event::KeyModifiers::CONTROL) =>
                        {
                            // Ctrl+C during search cancels the search and
                            // restores the saved input — it must NEVER
                            // propagate to the interrupt / quit path.
                            if app.history_search.is_some() {
                                app.cancel_search();
                                live_area.ensure_input_cursor_visible(
                                    app.input_cursor,
                                    app.input.text(),
                                    app.width,
                                );
                                continue;
                            }

                            let now = Instant::now();

                            if selected_session_chat_turn_active(&app) {
                                // Non-chat layering runs before the interrupt
                                // routing: on the Runs screen, Ctrl+C closes
                                // the pane / exits to chat rather than
                                // interrupting the background turn.
                                if dismiss_non_chat_layer(
                                    &mut app,
                                    live_area,
                                    session,
                                    &mut watch_follow,
                                ) {
                                    continue;
                                }
                                match interrupt.press(now) {
                                    InterruptAction::SendSoft => {
                                        soft_interrupt_active_turn(&client, &app);
                                    }
                                    InterruptAction::SendHard => {
                                        hard_cancel_active_turn(
                                            &mut app,
                                            live_area,
                                            &client,
                                        );
                                    }
                                    InterruptAction::NoOp => {}
                                }
                                continue;
                            }

                            // After a hard cancel retired the session chat turn,
                            // the interrupt window may still be open.  Treat
                            // any press inside it as a no-op so Ctrl+C never
                            // arms the quit path while the turn is being
                            // torn down.
                            if interrupt.hard_cancel_requested(now)
                            {
                                continue;
                            }

                            if ctrl_c_should_quit(&mut pending_quit, now) {
                                break;
                            }
                            if log_follow.take().is_some() {
                                continue;
                            }
                            // First press (or an expired previous press): reset
                            // exactly like Esc. The one-second quit window is
                            // already armed by `ctrl_c_should_quit`.
                            if handle_esc_reset(
                                &mut app,
                                live_area,
                                session,
                                &mut watch_follow,
                            ) {
                                continue;
                            }
                        }
                        KeyCode::Char('d')
                            if key.modifiers.contains(crossterm::event::KeyModifiers::CONTROL) =>
                        {
                            if app.history_search.is_some() {
                                continue;
                            }
                            if app.input.is_empty() {
                                break;
                            }
                        }
                        KeyCode::Char('o')
                            if key.modifiers.contains(crossterm::event::KeyModifiers::CONTROL) =>
                        {
                            if app.screen != Screen::Runs {
                                continue;
                            }
                            let Some(selected) = app.watch_selection.clone() else {
                                continue;
                            };
                            if app.watch_following.as_deref() == Some(selected.as_str()) {
                                close_watch_follow(&mut app, live_area, session, &mut watch_follow);
                            } else {
                                start_watch_follow(
                                    &mut app,
                                    live_area,
                                    &client,
                                    selected,
                                    &mut watch_follow,
                                    &store_tx,
                                ).await;
                            }
                        }
                        KeyCode::Char('w')
                            if key.modifiers.contains(crossterm::event::KeyModifiers::CONTROL) =>
                        {
                            log_follow = None;
                            // Ctrl+W enters/exits the watch (Runs) screen.
                            match watch_key_action(&app) {
                                WatchKeyAction::NoOp => continue,
                                WatchKeyAction::EnterRuns => {
                                    close_watch_follow(&mut app, live_area, session, &mut watch_follow);
                                    app.show_runs();
                                    live_area.show_runs();
                                    app.ensure_watch_selection();
                                    status_reads.refresh(&store_tx);
                                }
                                WatchKeyAction::ClosePane => {
                                    close_watch_follow(&mut app, live_area, session, &mut watch_follow);
                                }
                                WatchKeyAction::OpenPane(selected) => {
                                    start_watch_follow(
                                        &mut app,
                                        live_area,
                                        &client,
                                        selected,
                                        &mut watch_follow,
                                        &store_tx,
                                    ).await;
                                }
                                WatchKeyAction::ExitToChat => {
                                    app.exit_screen();
                                    live_area.exit_screen_view();
                                }
                            }
                        }
                        KeyCode::Char('g')
                            if key.modifiers.contains(crossterm::event::KeyModifiers::CONTROL) =>
                        {
                            if app.history_search.is_some() {
                                continue;
                            }
                            if !app.screen.is_chat() {
                                continue;
                            }
                            // Session chat's turn must not gate another conversation's correction.
                            if selected_session_chat_turn_active(&app) {
                                live_area.push_transcript_line(
                                    "a request is already in progress — wait for the response"
                                        .to_string(),
                                );
                                continue;
                            }

                            match open_editor(app.input.text(), suspend_handle).await {
                                Ok(outcome) => {
                                    // `open_editor` returns the reader-resume
                                    // guard so we can drain the event channel
                                    // while the reader is still parked. This
                                    // guarantees no handoff keystrokes are
                                    // either replayed afterwards or discarded
                                    // accidentally: the channel cannot change
                                    // during the drain.
                                    let (result, _resume) = outcome.into_parts();
                                    while ct_rx.try_recv().is_ok() {}
                                    match result {
                                        Ok(Some(text)) => {
                                            // Write the composed text back into the
                                            // input bar for review; it is only sent
                                            // to the model when the user presses
                                            // Enter. Reset history navigation so the
                                            // fresh text isn't treated as a history
                                            // position.
                                            // Editor round-trip resets path
                                            // substitutions: the editor edits the
                                            // display form, so completed paths
                                            // revert to their as-typed form.
                                            app.replace_input(&text);
                                            app.reset_cursor_to_end();
                                            app.clear_completion();
                                            app.history_cursor = None;
                                            live_area.ensure_input_cursor_visible(
                                                app.input_cursor,
                                                app.input.text(),
                                                app.width,
                                            );
                                        }
                                        Ok(None) => {
                                            // Editor aborted without changes; leave
                                            // the input bar exactly as it was.
                                        }
                                        Err(e) => {
                                            // The editor never returned composed
                                            // text; preserve what the user already
                                            // typed in the input bar.
                                            live_area.push_transcript_line(format!(
                                                "editor error: {e}"
                                            ));
                                        }
                                    }
                                    // `_resume` drops here and wakes the parked
                                    // reader after the drain completes.
                                    drop(_resume);
                                }
                                Err(e) => {
                                    // Failed to suspend the input reader (it
                                    // had already exited). No terminal state
                                    // was touched, so there is nothing to
                                    // drain or resume.
                                    live_area.push_transcript_line(format!(
                                        "editor error: {e}"
                                    ));
                                }
                            }
                        }

                        KeyCode::Esc => {
                            // Search-mode Esc cancels the search without
                            // clearing the input bar — the saved input is
                            // restored verbatim.
                            if app.history_search.is_some() {
                                app.cancel_search();
                                live_area.ensure_input_cursor_visible(
                                    app.input_cursor,
                                    app.input.text(),
                                    app.width,
                                );
                                continue;
                            }
                            if app.hide_tooltip() {
                                continue;
                            }

                            if log_follow.take().is_some() {
                                continue;
                            }

                            // Non-chat layering first (watch pane close ->
                            // exit to chat); unchanged regardless of turn
                            // state.
                            if dismiss_non_chat_layer(
                                &mut app,
                                live_area,
                                session,
                                &mut watch_follow,
                            ) {
                                continue;
                            }

                            // Dismiss the current conversation's input, regardless of where it was typed.
                            if !app.input.is_empty()
                                && (!app.is_session_chat(&app.selected_target) || selected_session_chat_turn_active(&app))
                            {
                                screen_app::clear_target_input(live_area, &app.selected_target.clone(), &mut app);
                                continue;
                            }
                            // Idle ESC is inert — the input bar is left intact.
                            if selected_session_chat_turn_active(&app) {
                                match interrupt.press(Instant::now()) {
                                    InterruptAction::SendSoft => {
                                        soft_interrupt_active_turn(&client, &app);
                                    }
                                    InterruptAction::SendHard => {
                                        hard_cancel_active_turn(
                                            &mut app,
                                            live_area,
                                            &client,
                                        );
                                    }
                                    InterruptAction::NoOp => {}
                                }
                                continue;
                            }

                            // Post-interrupt escalation: a turn that was
                            // soft-interrupted can still be hard-cancelled
                            // within the double-press window.  Only
                            // `SendHard` is meaningful here — a soft
                            // cancel on an already-interrupted turn is a
                            // no-op (the supervisor ignores it).
                            let now = Instant::now();
                            if interrupt.ended_turn.is_some() && interrupt.in_window(now)
                                && interrupt.press(now) == InterruptAction::SendHard
                            {
                                send_cancel_chat(
                                    &client,
                                    interrupt.ended_turn.as_deref(),
                                    "hard",
                                );
                                clear_active_turn_ui(&mut app, live_area);
                                interrupt.ended_turn = None;
                            }
                        }
                        KeyCode::Tab => {
                            // Completion is for the main input bar only.
                            if app.history_search.is_some() || !app.screen.is_chat() {
                                continue;
                            }

                            let active = app.completion.as_ref().map(|state| {
                                (state.span.clone(), state.contains_current(app.input.text()))
                            });
                            if let Some((span, advance)) = active {
                                // The initial Tab only inserted the common
                                // prefix, so it must not cycle yet. On
                                // subsequent presses, advance to the next
                                // candidate before committing so the input
                                // always matches the state's current index.
                                if advance {
                                    app.completion_advance();
                                }
                                let (next_absolute, next) = {
                                    let state =
                                        app.completion.as_ref().expect("completion is active");
                                    (
                                        state.current_absolute().to_string(),
                                        state.current().to_string(),
                                    )
                                };
                                app.replace_input_span(span.clone(), next.clone());
                                let new_span = span.start..span.start + next.len();
                                app.update_completion_span(new_span.clone());
                                app.add_input_substitution(new_span, next_absolute);
                            } else {
                                let cursor = app.input_cursor.min(app.input.len());
                                let names: Vec<String> = if completion::slash_word(app.input.text(), cursor).is_some() {
                                    let skills = discover_current_project_skills().unwrap_or_default();
                                    app.skills = skill_entries(&skills);
                                    if skill_read == SkillRead::Pending {
                                        skill_read = SkillRead::Superseded;
                                    }
                                    app.skills.iter().map(|skill| skill.name.clone()).collect()
                                } else {
                                    Vec::new()
                                };
                                let Some(mut state) = completion::complete(app.input.text(), cursor, &names) else {
                                    continue;
                                };
                                let span = state.span.clone();
                                if state.candidates.len() == 1 {
                                    let candidate = state.candidates[0].clone();
                                    let absolute = state.absolutes[0].clone();
                                    app.replace_input_span(span.clone(), candidate.clone());
                                    let new_span = span.start..span.start + candidate.len();
                                    app.add_input_substitution(new_span, absolute);
                                } else {
                                    let (prefix, absolute_prefix) = state.common_prefixes();
                                    let new_span = span.start..span.start + prefix.len();
                                    state.index = 0;
                                    state.span = new_span.clone();
                                    app.set_completion(state);
                                    app.replace_input_span(span, prefix);
                                    if !new_span.is_empty() {
                                        app.add_input_substitution(new_span, absolute_prefix);
                                    }
                                }
                            }
                            live_area.ensure_input_cursor_visible(
                                app.input_cursor,
                                app.input.text(),
                                app.width,
                            );
                        }
                        KeyCode::BackTab => {
                            if app.history_search.is_some() || !app.screen.is_chat() {
                                continue;
                            }
                            let Some(span) =
                                app.completion.as_ref().map(|state| state.span.clone())
                            else {
                                continue;
                            };
                            // Rewind first, then commit the previous candidate
                            // so the input always matches the state's current
                            // index.
                            app.completion_rewind();
                            let (candidate, absolute) = {
                                let state = app.completion.as_ref().expect("completion is active");
                                (state.current().to_string(), state.current_absolute().to_string())
                            };
                            app.replace_input_span(span.clone(), candidate.clone());
                            let new_span = span.start..span.start + candidate.len();
                            app.update_completion_span(new_span.clone());
                            app.add_input_substitution(new_span, absolute);
                            live_area.ensure_input_cursor_visible(
                                app.input_cursor,
                                app.input.text(),
                                app.width,
                            );
                        }
                        KeyCode::Enter => {
                            // Search-mode Enter places the matched line into
                            // the input bar but does NOT submit it.
                            if app.history_search.is_some() {
                                app.accept_search();
                                live_area.ensure_input_cursor_visible(
                                    app.input_cursor,
                                    app.input.text(),
                                    app.width,
                                );
                                continue;
                            }

                            // Runs screen: Enter opens the selected gremlin.
                            if app.screen == Screen::Runs {
                                log_follow = None;
                                watch_enter(&mut app, live_area, &client, &mut attachment, &mut watch_follow).await;
                                continue;
                            }

                            // Any other non-chat screen has no input bar; ignore
                            // Enter until the operator returns to chat.
                            if !app.screen.is_chat() {
                                continue;
                            }

                            if selected_control(&mut app, live_area, &mut attachment) {
                                continue;
                            }
                            if handle_clear_command(&mut app, live_area, &mut attachment, &mut interrupt, &client) {
                                continue;
                            }
                            let command = dispatch(app.input.text());
                            let command = match command {
                                Some(CommandResult::RunSkill(invocation)) => {
                                    let skills = match discover_current_project_skills() {
                                        Ok(skills) => skills,
                                        Err(error) => {
                                            live_area.push_transcript_line(format!("error: {error}"));
                                            continue;
                                        }
                                    };
                                    match preflight_named_skill(&app, invocation, &skills) {
                                        Ok(command) => Some(command),
                                        Err(notice) => {
                                            live_area.push_transcript_line(notice.to_string());
                                            continue;
                                        }
                                    }
                                }
                                command => command,
                            };
                            if command.is_none() && route_submission(&mut app, live_area, &client, &mut attachment) {
                                continue;
                            }

                            let input_buf: InputBuffer = app.take_input();
                            let display_input = input_buf.text().to_string();
                            let input = input_buf.resolve();
                            app.input_cursor = 0;
                            app.clear_completion();
                            live_area.reset_input_scroll();
                            if input.is_empty() {
                                continue;
                            }

                            // Record the submission for Up/Down history. The
                            // display form is stored so recall reproduces what
                            // the operator typed (relative paths, not resolved
                            // absolute paths).
                            if app.push_history(display_input.clone()) {
                                save_history(&app.input_history);
                            }

                            // Stop log following on any new command.
                            log_follow = None;

                            if let Some(result) = command {
                                match result {
                                    CommandResult::ShowRuns => {
                                        close_watch_follow(&mut app, live_area, session, &mut watch_follow);
                                        app.show_runs();
                                        live_area.show_runs();
                                        // Trigger a fresh ls so the table reflects the daemon's
                                        // current state, including any gremlins rm'd outside the TUI.
                                        status_reads.refresh(&store_tx);
                                    }
                                    CommandResult::Lines(lines) => {
                                        let mut block = Vec::with_capacity(lines.len() + 1);
                                        block.push(format!("> {display_input}"));
                                        block.extend(lines.iter().cloned());
                                        live_area.push_transcript_block(block);
                                    }
                                    CommandResult::RestartChat => unreachable!("handled before follow cleanup"),
                                    CommandResult::Quit => {
                                        break;
                                    }
                                    CommandResult::RunSkill(invocation) => {
                                        send_named_skill(&mut app, live_area, session, invocation, display_input)?;
                                        interrupt = SessionChatInterrupt::default();
                                    }
                                    CommandResult::ActivateSkill(invocation) => {
                                        let name = &invocation.name;
                                        let skills = match discover_current_project_skills() {
                                            Ok(skills) => skills,
                                            Err(error) => {
                                                live_area.push_transcript_line(format!("error: {error}"));
                                                continue;
                                            }
                                        };
                                        match gremlins::skills::find_skill(&skills, name, false) {
                                            Some(_) => {
                                                live_area.push_transcript_line(queue_skill(&mut app, invocation));
                                            }
                                            None => {
                                                live_area.push_transcript_line(format!(
                                                    "> /skill {name}\nskill {name:?} not found or not user-invocable"
                                                ));
                                            }
                                        }
                                    }
                                    CommandResult::ListSkills => {
                                        let skills = match discover_current_project_skills() {
                                            Ok(skills) => skills,
                                            Err(error) => {
                                                live_area.push_transcript_line(format!("error: {error}"));
                                                continue;
                                            }
                                        };
                                        let index = gremlins::skills::render_operator_index(&skills);
                                        let mut lines: Vec<String> = vec!["> /skills".to_string()];
                                        lines.extend(index.lines().map(String::from));
                                        live_area.push_transcript_block(lines);
                                    }
                                    CommandResult::FollowLog { id } => {
                                        match crate::daemon_client::LogFollow::start(
                                            &id,
                                            Some(200),
                                            crate::daemon_client::Format::Text,
                                            None,
                                        ) {
                                            Ok((follow, lines)) => {
                                                log_follow = Some(follow);
                                                frame_tick.reset();
                                                for line in lines {
                                                    live_area.push_transcript_line(line);
                                                }
                                            }
                                            Err(error) => live_area.push_transcript_line(format!("error: {error}")),
                                        }
                                    }
                                    CommandResult::StoreQuery(query) => {
                                        store_queries::run(&store_tx, app.selected_target.clone(), query);
                                        continue;
                                    }
                                    CommandResult::Background(command) => {
                                        if !app.session_recreating {
                                            background::request(&client, &mut app, command, true);
                                        }
                                    }
                                    CommandResult::SocketOp { op, payload } => {
                                        let operation = match typed_socket_operation(&op, &payload) {
                                            Ok(operation) => operation,
                                            Err(error) => {
                                                live_area.push_transcript_line(format!("error: {error}"));
                                                continue;
                                            }
                                        };
                                        if op == "compact" {
                                            show_compacting(live_area, &display_input);
                                        }
                                        client.request_async(serde_json::json!({"kind":"socket","op":op,
                                            "target":app.selected_target.to_string()}), operation);
                                    }
                                }
                            } else {
                                // Plain text — send to chat agent.
                                interrupt = SessionChatInterrupt::default();
                                send_chat_input(
                                    live_area,
                                    &mut app,
                                    session,
                                    input,
                                )?;
                            }
                        }
                        KeyCode::Left => {
                            if app.history_search.is_some() || !app.screen.is_chat() {
                                continue;
                            }
                            app.cursor_left();
                            app.dismiss_completion();
                            live_area.ensure_input_cursor_visible(
                                app.input_cursor,
                                app.input.text(),
                                app.width,
                            );
                        }
                        KeyCode::Right => {
                            if app.history_search.is_some() || !app.screen.is_chat() {
                                continue;
                            }
                            app.cursor_right();
                            app.dismiss_completion();
                            live_area.ensure_input_cursor_visible(
                                app.input_cursor,
                                app.input.text(),
                                app.width,
                            );
                        }
                        KeyCode::Home => {
                            if app.history_search.is_some() || !app.screen.is_chat() {
                                continue;
                            }
                            app.cursor_home();
                            app.dismiss_completion();
                            live_area.ensure_input_cursor_visible(
                                app.input_cursor,
                                app.input.text(),
                                app.width,
                            );
                        }
                        KeyCode::End => {
                            if app.history_search.is_some() || !app.screen.is_chat() {
                                continue;
                            }
                            app.cursor_end();
                            app.dismiss_completion();
                            live_area.ensure_input_cursor_visible(
                                app.input_cursor,
                                app.input.text(),
                                app.width,
                            );
                        }
                        KeyCode::Backspace => {
                            if app.history_search.is_some() {
                                app.search_backspace();
                                live_area.ensure_input_cursor_visible(
                                    app.input_cursor,
                                    app.input.text(),
                                    app.width,
                                );
                            } else if app.screen.is_chat() {
                                app.delete_before_cursor();
                                app.dismiss_completion();
                                live_area.ensure_input_cursor_visible(
                                    app.input_cursor,
                                    app.input.text(),
                                    app.width,
                                );
                            }
                        }
                        KeyCode::Delete => {
                            // Delete is a no-op during search mode.
                            if app.history_search.is_some() {
                                continue;
                            }
                            if !app.screen.is_chat() {
                                continue;
                            }
                            app.delete_at_cursor();
                            app.dismiss_completion();
                            live_area.ensure_input_cursor_visible(
                                app.input_cursor,
                                app.input.text(),
                                app.width,
                            );
                        }
                        KeyCode::Char('j')
                            if key.modifiers.is_empty()
                                && app.screen == Screen::Runs =>
                        {
                            if let Some(view) = live_area.runs_view_mut() { view.release_jump_window(); }
                            move_watch_cursor(&mut app, 1);
                        }
                        KeyCode::Char('k')
                            if key.modifiers.is_empty()
                                && app.screen == Screen::Runs =>
                        {
                            if let Some(view) = live_area.runs_view_mut() { view.release_jump_window(); }
                            move_watch_cursor(&mut app, -1);
                        }
                        KeyCode::Char('s')
                            if key.modifiers.is_empty()
                                && app.screen == Screen::Runs =>
                        {
                            let Some(selected) = app.watch_selection.clone() else {
                                continue;
                            };
                            if !app.watch_run_is_running(&selected) {
                                live_area.push_transcript_line(
                                    "stop: selected gremlin is not running".to_string(),
                                );
                                continue;
                            }
                            client.request_async(serde_json::json!({"kind":"socket","op":"stop","target":app.selected_target.to_string()}),
                                SessionRequest::Stop { id: selected });
                        }
                        KeyCode::Char('r')
                            if key.modifiers.is_empty()
                                && app.screen == Screen::Runs =>
                        {
                            let Some(selected) = app.watch_selection.clone() else {
                                continue;
                            };
                            // Only send resume for stopped or failed gremlins.
                            let can_resume = app.active_runs.get(&selected)
                                .map(|r| matches!(r.status.as_str(), "stopped" | "failed"))
                                .unwrap_or(false);
                            if !can_resume {
                                live_area.push_transcript_line(
                                    "resume: selected gremlin does not need resuming".to_string(),
                                );
                                continue;
                            }
                            client.request_async(serde_json::json!({"kind":"socket","op":"resume","target":app.selected_target.to_string()}),
                                SessionRequest::Resume { id: selected });
                        }
                        KeyCode::Char(_) => {
                            match dispatch_character_key(&mut app, &key) {
                                CharacterKeyAction::Redraw => live_area.invalidate(),
                                CharacterKeyAction::WatchJump(motion) => {
                                    if let Some(row) = live_area.runs_view_mut().and_then(|view| view.jump_target(motion)) {
                                        app.watch_cursor_jump(row);
                                    }
                                }
                                CharacterKeyAction::WatchLegendToggle => {
                                    if let Some(view) = live_area.runs_view_mut() {
                                        view.legend_open = !view.legend_open;
                                    }
                                    live_area.invalidate();
                                }
                                CharacterKeyAction::InputChanged => {
                                    live_area.ensure_input_cursor_visible(
                                        app.input_cursor,
                                        app.input.text(),
                                        app.width,
                                    );
                                }
                                CharacterKeyAction::Ignored => {}
                            }
                        }
                        KeyCode::Up => {
                            if app.history_search.is_some() {
                                continue;
                            }
                            if app.screen == Screen::Runs {
                                if let Some(view) = live_area.runs_view_mut() { view.release_jump_window(); }
                                move_watch_cursor(&mut app, -1);
                            } else if app.screen.is_chat() {
                                if let Some(entry) = app.history_up().map(|s| s.to_string()) {
                                    app.replace_input(&entry);
                                    app.reset_cursor_to_end();
                                    app.dismiss_completion();
                                    live_area.ensure_input_cursor_visible(
                                        app.input_cursor,
                                        app.input.text(),
                                        app.width,
                                    );
                                }
                            }
                        }
                        KeyCode::Down => {
                            if app.history_search.is_some() {
                                continue;
                            }
                            if app.screen == Screen::Runs {
                                if let Some(view) = live_area.runs_view_mut() { view.release_jump_window(); }
                                move_watch_cursor(&mut app, 1);
                            } else if app.screen.is_chat() && app.history_cursor.is_some() {
                                let entry = app.history_down().unwrap_or("").to_string();
                                app.replace_input(&entry);
                                app.reset_cursor_to_end();
                                app.dismiss_completion();
                                live_area.ensure_input_cursor_visible(
                                    app.input_cursor,
                                    app.input.text(),
                                    app.width,
                                );
                            }
                        }
                        _ => {}
                    },
                    Event::Resize(cols, rows) => {
                        resize(live_area, cols, rows)?;
                    }
                    _ => {}
                }
            }

            // ── Daemon events ─────────────────────────────────
            Some(session_event) = async {
                match pending_session_event.take() {
                    Some(event) => Some(event),
                    None => event_rx.recv().await,
                }
            } => {
                let session_event = match handle_watch_coordinator_event(
                    session_event, &mut app, live_area, session, &mut watch_follow,
                    &store_tx, &mut status_reads, &mut watch_seeds, &mut watch_log, &watch_log_tx,
                ).await {
                    None => continue,
                    Some(event) => event,
                };
                match session_event {
                crate::daemon_client::SessionEvent::Bus(_)
                | crate::daemon_client::SessionEvent::SubscriptionCompleted { .. } => unreachable!(),

                crate::daemon_client::SessionEvent::Raw(raw) => {
                let previous_session = app.session_chat_target();
                apply_session_chat_identity(&mut app, live_area, &raw);
                reconcile_session_chat_follow(&mut app, &mut attachment, &previous_session);
                watch_seeds.on_frame(None, &raw);
                app.observe_lifecycle_frame(&raw);
                if raw.get("type").and_then(|v| v.as_str()) == Some("event_lagged") {
                    // Resync lifecycle status from the store so terminal
                    // events (RunCompleted / RunFailed / RunStopped) that
                    // were dropped are not permanently stuck at "running".
                    status_reads.refresh(&store_tx);
                } else if raw.get("type").and_then(|v| v.as_str()) == Some("error") {
                    let msg = raw
                        .get("message")
                        .and_then(|v| v.as_str())
                        .unwrap_or("unknown error");
                    let full = format!("error: {msg}");
                    live_area.push_transcript_line(full);
                }
            }

                crate::daemon_client::SessionEvent::SubscriptionOpened { id, tag, result } => {
                    let _ = tag;
                    if result.is_ok() {
                        watch_seeds.opened(id, &store_tx);
                    } else {
                        watch_seeds.closed(id);
                    }
                    let raw = match result {
                        Ok(()) => serde_json::json!({"type":"watched"}),
                        Err(reason) => serde_json::json!({"type":"transport_error", "reason":reason}),
                    };
                    if attachment.subscription == Some(id) {
                        if let Some(target) = attachment.target.clone() {
                            let mut value = raw;
                            value["_passive_watch"] = serde_json::json!(true);
                            let frame = AttachmentFrame { generation: attachment.generation,
                                target, execution: attachment.execution.clone(), value };
                            apply_attachment_frame(&mut app, live_area, &mut attachment, frame);
                        }
                    } else {
                        let session = Arc::clone(session);
                        tokio::spawn(async move { session.close_subscription(id).await; });
                    }
                }
                crate::daemon_client::SessionEvent::Subscription { id, frames } => {
                    for mut raw in frames {
                        if attachment.subscription == Some(id) {
                            if raw["type"] == "reconnected" {
                                watch_seeds.reconnected(id, &store_tx);
                            }
                            watch_seeds.on_frame(Some(id), &raw);
                        }
                        if attachment.subscription == Some(id) {
                            raw["_passive_watch"] = serde_json::json!(true);
                            let Some(target) = attachment.target.clone() else {
                                continue;
                            };
                            let frame = AttachmentFrame {
                                generation: attachment.generation,
                                target,
                                execution: attachment.execution.clone(),
                                value: raw,
                            };
                            apply_attachment_frame(&mut app, live_area, &mut attachment, frame);
                            continue;
                        }
                    }
                }
                event @ crate::daemon_client::SessionEvent::Chat(_) => {
                    pending_session_event = apply_chat_batch(
                        &mut app, live_area, &mut interrupt, event, event_rx,
                    )?;
                }
                crate::daemon_client::SessionEvent::Request { tag, result } => {
                match tag["kind"].as_str() {
                Some("background") => background::reply(&mut app, live_area, &tag, result),
                Some("cancel") => {
                    if let Err(error) = result { log::debug!("cancel_chat failed: {error}"); }
                }
                Some("reset") => {
                    let new_chat_id = result.as_ref().ok().and_then(|v| v["chat_run_id"].as_str()).unwrap_or_default().to_owned();
                    if install_reset_reply(&mut app, live_area, new_chat_id, result.map(|_| ())) {
                        request_chat_model(&client, &app.session_chat_target());
                    }
                }
                Some("chat") => {
                    let Some(_) = request_tag_target(&tag) else { continue; };
                    handle_chat_reply(
                        &mut app, live_area, &mut interrupt,
                        tag["turn"].as_str().map(str::to_owned), tag["wake"] == true, result,
                    )?;
                }
                Some("model") => {
                let Some(query_target) = request_tag_target(&tag) else { continue; };
                let result = result.and_then(|resp| parse_chat_model(&resp));
                if query_target != app.session_chat_target() {
                    log::debug!("dropping stale chat_model query");
                    continue;
                }
                match result {
                    Ok(model) => {
                        let target = app.session_chat_target();
                        live_area.set_target_chat_model(&target, model.clone());
                        if app.selected_target == target {
                            app.chat_model = model;
                        }
                    },
                    Err(e) => log::debug!("chat_model query failed: {e}"),
                }
            }


                Some("control") => {
                    let Some(target) = request_tag_target(&tag) else { continue; };
                    let execution = Some(crate::daemon_client::Execution {
                        run_id: tag["execution"]["run_id"].as_str().unwrap_or_default().to_owned(),
                        stage_run_id: tag["execution"]["stage_run_id"].as_str().unwrap_or_default().to_owned(),
                        nonce: tag["execution"]["nonce"].as_u64().unwrap_or_default(),
                    });
                    let error = result.err();
                    let frame = AttachmentFrame {
                        generation: tag["generation"].as_u64().unwrap_or_default(), target, execution,
                        value: serde_json::json!({"_control_receipt":true,"command":tag["command"],"error":error}),
                    };
                    apply_attachment_frame(&mut app, live_area, &mut attachment, frame);
                }
                Some("delivery") => {
                    let Some(id) = tag["id"].as_u64() else { continue; };
                    if let Some(receipt) = app.finish_delivery(id, result.map(|_| ())) {
                        screen_app::show_receipt(live_area, &app, receipt);
                    }
                }
                Some("socket") => {
                    let lines = match result {
                        Ok(resp) => format_socket_response(tag["op"].as_str().unwrap_or_default(), &resp),
                        Err(e) => vec![format!("error: {e}")],
                    };
                    if let Some(target) = request_tag_target(&tag) {
                        live_area.with_target_transcript(&target, |transcript, _| transcript.push_transcript_block(lines));
                    }
                }
                _ => {}
                }
                }
                }
            }
        }
    }

    // ── Exit ──────────────────────────────────────────────────────

    // The daemon owns the conversation; nothing to commit on exit.
    app.active_request = false;

    close_watch_follow(&mut app, live_area, session, &mut watch_follow);

    attachment.invalidate(&mut app);

    Ok(())
}

// ---------------------------------------------------------------------------
// Response formatting (mirrors the CLI output for each op)
// ---------------------------------------------------------------------------

fn format_log_end(end: crate::daemon_client::End) -> String {
    match end {
        crate::daemon_client::End::Finished(code) => {
            let code = code.map_or_else(|| "unknown".into(), |code| code.to_string());
            format!("[run finished (exit {code})]")
        }
        crate::daemon_client::End::Error(error) => format!("error: {error}"),
    }
}

fn show_compacting<B: ratatui::backend::Backend>(live: &mut screen::LiveArea<B>, input: &str) {
    live.push_transcript_block(vec![format!("> {input}"), "compacting…".to_owned()]);
}

fn format_socket_response(op: &str, resp: &serde_json::Value) -> Vec<String> {
    if resp.get("type").and_then(|v| v.as_str()) == Some("error") {
        let msg = resp
            .get("message")
            .and_then(|v| v.as_str())
            .unwrap_or("unknown error");
        return vec![format!("error: {msg}")];
    }

    match op {
        "compact" => {
            if resp["compacted"] == false {
                return vec![resp["reason"]
                    .as_str()
                    .unwrap_or("nothing to compact")
                    .to_owned()];
            }
            let strategy = resp["strategy"]
                .as_str()
                .unwrap_or("unknown")
                .to_lowercase();
            let mut lines = vec![format!(
                "compacted {} messages ({strategy})",
                resp["messages_compacted"]
            )];
            if strategy == "local" {
                let decision = &resp["server_decision"];
                let reason = match decision["kind"].as_str() {
                    Some("applied") => "applied".to_owned(),
                    Some(kind @ ("skipped" | "failed")) => {
                        let reason = decision["reason"].as_str().unwrap_or("unknown");
                        format!("{kind}: {reason}")
                    }
                    _ => "unknown".to_owned(),
                };
                lines.push(format!("server compaction {reason}"));
            }
            lines
        }
        "config" => match resp.get("text").and_then(|v| v.as_str()) {
            Some(text) => text.lines().map(String::from).collect(),
            None => vec!["error: invalid config response: missing text".to_string()],
        },
        "stop" => {
            let id = resp.get("id").and_then(|v| v.as_str()).unwrap_or("");
            let status = resp.get("status").and_then(|v| v.as_str()).unwrap_or("");
            let message = resp.get("message").and_then(|v| v.as_str()).unwrap_or("");
            if !message.is_empty() {
                vec![format!("gremlin {id}: {message}")]
            } else {
                vec![format!("gremlin {id} {status}")]
            }
        }
        "resume" => {
            let id = resp.get("id").and_then(|v| v.as_str()).unwrap_or("");
            vec![id.to_string()]
        }
        "artifact" => {
            if let Some(keys) = resp.get("keys").and_then(|v| v.as_array()) {
                if keys.is_empty() {
                    return vec!["(no artifacts)".to_string()];
                }
                keys.iter()
                    .filter_map(|v| v.as_str().map(String::from))
                    .collect()
            } else if let Some(content) = resp.get("content").and_then(|v| v.as_str()) {
                // Content may contain embedded newlines; split so each vector
                // element is one logical transcript line (preserving a trailing
                // empty line produced by `split`).
                content.split('\n').map(String::from).collect()
            } else {
                vec![serde_json::to_string_pretty(resp).unwrap_or_else(|_| format!("{resp:#?}"))]
            }
        }
        "model" => {
            match (
                resp.get("model").and_then(|v| v.as_str()),
                resp.get("source").and_then(|v| v.as_str()),
            ) {
                (Some(model), Some(source)) => {
                    let mut summary = format!("chat model: {model} (source: {source})");
                    if let Some(profile) = resp.get("profile").and_then(|v| v.as_str()) {
                        summary.push_str(&format!(" profile: {profile}"));
                    }
                    let mut lines = vec![summary];
                    if let Some(task_models) = resp.get("task_models").and_then(|v| v.as_object()) {
                        for (kind, model) in task_models {
                            if let Some(model) = model.as_str() {
                                lines.push(format!("  {kind}: {model}"));
                            }
                        }
                    }
                    lines
                }
                _ => {
                    vec![resp
                        .get("message")
                        .and_then(|v| v.as_str())
                        .unwrap_or("chat model: not configured")
                        .to_string()]
                }
            }
        }
        "launch" => match resp.get("id").and_then(|v| v.as_str()) {
            Some(id) => vec![id.to_string()],
            None => {
                vec![serde_json::to_string_pretty(resp).unwrap_or_else(|_| format!("{resp:#?}"))]
            }
        },
        _ => {
            vec![serde_json::to_string_pretty(resp).unwrap_or_else(|_| format!("{resp:#?}"))]
        }
    }
}

#[cfg(test)]
mod attachment_tests {
    use super::*;

    fn record(invocation: &str, event: serde_json::Value) -> serde_json::Value {
        let frame = serde_json::json!({
            "ts": 1, "seq": 1,
            "corr_id": format!("r:run:s:review:x:{invocation}:y:exec"),
            "event": event,
        });
        gremlins::log_record::LogRecord::from_value(&frame).unwrap();
        frame
    }

    // State/retry, transport reconnects, and widget layout are covered by their owners.
    type TestArea = LiveArea<ratatui::backend::TestBackend>;

    fn passive_fixture() -> (App, TestArea, Attachment, Target) {
        let mut app = App::new();
        let mut live = LiveArea::with_backend(ratatui::backend::TestBackend::new(100, 40), 100, 40);
        let target = Target::from_run("run");
        screen_app::select_conversation(&mut live, &mut app, target.clone());
        let attachment = Attachment {
            target: Some(target.clone()),
            ..Default::default()
        };
        (app, live, attachment, target)
    }

    #[test]
    fn subscription_batch_updates_pending_without_rendering_records() {
        let mut app = App::new();
        let mut live = LiveArea::with_backend(ratatui::backend::TestBackend::new(100, 40), 100, 40);
        app.show_runs();
        live.show_runs();
        app.watch_following = Some("run".to_owned());
        live.runs_view_mut().unwrap().watch_pending = true;
        let mut frames = vec![serde_json::json!({"type":"watched"})];
        const N: usize = 12;
        for index in 0..N {
            frames.push(record(
                "execution",
                serde_json::json!({
                    "type":"stream_chunk", "text":format!("batch line {index:02}\n")
                }),
            ));
        }
        let event = crate::daemon_client::SessionEvent::Subscription { id: 7, frames };
        if let crate::daemon_client::SessionEvent::Subscription { id, frames } = event {
            for frame in frames {
                apply_watch_frame(&mut app, &mut live, &frame, id, &Some(7));
            }
        }
        assert!(!live.runs_view_mut().unwrap().watch_pending);
        screen_app::compose(&mut live, &app, None).unwrap();
        let rendered = live
            .backend()
            .buffer()
            .content
            .iter()
            .map(|cell| cell.symbol())
            .collect::<String>();
        for index in 0..N {
            let line = format!("batch line {index:02}");
            assert!(!rendered.contains(&line), "{rendered}");
        }
    }

    fn active_watch_fixture() -> (App, TestArea) {
        let (mut app, mut live, _, _) = passive_fixture();
        app.show_runs();
        live.show_runs();
        app.watch_following = Some("run".to_owned());
        app.watch_tree = Some(stage_tree::StageTree::new("run".to_owned()));
        live.runs_view_mut().unwrap().watch_pending = true;
        (app, live)
    }

    #[test]
    fn active_watch_subscription_errors_render_readable_notices() {
        for kind in ["error", "transport_error"] {
            for (fields, expected) in [
                (
                    serde_json::json!({"message":"message wins", "reason":"unused reason", "text":"unused text"}),
                    "message wins",
                ),
                (
                    serde_json::json!({"message":" \t", "reason":"reason wins", "text":"unused text"}),
                    "reason wins",
                ),
                (serde_json::json!({"reason":"reason only"}), "reason only"),
                (
                    serde_json::json!({"message":"", "reason":" \n", "text":"text wins"}),
                    "text wins",
                ),
                (serde_json::json!({"text":"text only"}), "text only"),
                (
                    serde_json::json!({"message":" ", "reason":"\t", "text":"\n"}),
                    "Watch connection error.",
                ),
                (serde_json::json!({}), "Watch connection error."),
                (
                    serde_json::json!({"message":null, "reason":42, "text":false}),
                    "Watch connection error.",
                ),
            ] {
                let (mut app, mut live) = active_watch_fixture();
                let mut frame = fields;
                frame["type"] = serde_json::json!(kind);
                frame["raw_marker"] = serde_json::json!("unrendered payload");
                apply_watch_frame(&mut app, &mut live, &frame, 7, &Some(7));
                assert!(!live.runs_view_mut().unwrap().watch_pending, "{frame}");
                assert_eq!(app.watch_follow_error.as_deref(), Some(expected), "{frame}");
                assert_eq!(app.watch_following.as_deref(), Some("run"));
                let rendered = rendered_attachment(&mut live, &app);
                assert!(rendered.contains(expected), "{frame}: {rendered}");
                assert!(rendered.contains("disconnected"), "{rendered}");
                for raw in [
                    "raw_marker",
                    "unrendered payload",
                    "\"type\"",
                    "unused reason",
                    "unused text",
                ] {
                    assert!(!rendered.contains(raw), "{frame}: {rendered}");
                }
                assert!(!rendered.contains(&frame.to_string()), "{rendered}");

                // Remove the status diagnostic so this checks the retained pane
                // notice independently, rather than finding the status text.
                app.watch_follow_error = None;
                let pane = rendered_attachment(&mut live, &app);
                assert!(pane.contains(expected), "{frame}: {pane}");
                assert!(!pane.contains("raw_marker"), "{pane}");
                assert!(!pane.contains(&frame.to_string()), "{pane}");
            }
        }
    }

    #[test]
    fn request_tags_roundtrip_escaped_target_identities() {
        for target in [
            Target::from_run("run:with%escapes/雪"),
            Target::invocation("run:雪", "review:%/雪", "execution:%/雪"),
            Target::invocation("run:%", "", "execution:%"),
            Target::project(&"r:run:s:review".parse().unwrap()).unwrap(),
        ] {
            for kind in ["model", "control", "chat", "socket"] {
                let tag = serde_json::json!({"kind": kind, "target": target.to_string()});
                assert!(tag["target"].is_string());
                let wire = serde_json::to_string(&tag).unwrap();
                let received = serde_json::from_str(&wire).unwrap();
                assert_eq!(request_tag_target(&received), Some(target.clone()));
            }
        }
    }

    #[test]
    fn invalid_request_tag_targets_are_dropped() {
        for value in [
            serde_json::Value::Null,
            serde_json::json!(42),
            serde_json::json!({"run_id": "run"}),
            serde_json::json!(""),
            serde_json::json!("not-a-corr-id"),
            serde_json::json!("r"),
            serde_json::json!("s:review"),
        ] {
            for kind in ["model", "control", "chat", "socket"] {
                let tag = serde_json::json!({"kind": kind, "target": value});
                assert_eq!(request_tag_target(&tag), None, "{tag}");
            }
        }
        assert_eq!(request_tag_target(&serde_json::json!({})), None);
    }

    #[test]
    fn watch_matching_uses_prefixes_for_aggregates_and_exact_invocations() {
        let target = |text: &str| Target::project(&text.parse().unwrap()).unwrap();
        for (selector, event, expected) in [
            ("r:run", "r:run", true),
            ("r:run", "r:run.child:s:review:x:a", true),
            ("r:run", "r:runner:s:review:x:a", false),
            ("r:run:s:review", "r:run.child:s:review:x:a", true),
            ("r:run:s:review:x:a", "r:run:s:review:x:a", true),
            ("r:run:s:review:x:a", "r:run.child:s:review:x:a", false),
            ("r:run:s:review:x:a", "r:run:s:review.child:x:a", false),
            ("r:run:x:a", "r:run:s:review:x:a", false),
            ("r:run:s:review:x:a", "r:run:s:review:x:b", false),
            ("r:run:s:review:x:a", "r:run:s:review:x:a.child", false),
            ("r:run:s:review:x:a", "r:run:s:review", false),
        ] {
            assert_eq!(
                target(selector).selects(&target(event)),
                expected,
                "{selector} vs {event}"
            );
        }
    }

    #[test]
    fn aggregate_sibling_completion_and_reset_are_isolated() {
        let (mut app, mut live, mut attachment, target) = passive_fixture();
        let b = Target::invocation("run", "review", "b");
        for (index, (invocation, kind, text)) in [
            ("a", "stream_chunk", "alpha"),
            ("b", "stream_chunk", "beta"),
            ("a", "done", "alpha"),
            ("a", "stream_reset", ""),
            ("b", "done", "beta"),
        ]
        .into_iter()
        .enumerate()
        {
            passive_frame(
                &mut app,
                &mut live,
                &mut attachment,
                record(
                    invocation,
                    serde_json::json!({
                        "type":kind, "text":text, "summary":""
                    }),
                ),
            );
            if matches!(index, 1 | 2 | 4) {
                for expected in ["alpha", "beta"] {
                    assert_count(&mut live, &app, expected, 1);
                }
            }
            if invocation == "a" && kind != "stream_chunk" {
                live.with_invocation_transcript(&target, &b, |transcript, _| {
                    assert_eq!(transcript.response_accumulator(), "beta");
                });
            }
        }
    }

    #[test]
    fn sequential_aggregate_completion_keeps_only_latest_header() {
        let (mut app, mut live, mut attachment, _) = passive_fixture();
        let a_header = "◈ clawnked · ↑80 · ↓21 · ∴3 · Cached input % 20% · Σ↑100 · ↻2";
        let b_header = "◈ clawnked · ↑270 · ↓42 · ∴6 · Cached input % 10% · Σ↑300 · ↻5";
        for (invocation, answer, turns, prompt, cached, completion, reasoning, calls) in [
            ("a", "alpha answer", 2, 100, 20, 21, 3, vec!["Read(alpha)"]),
            (
                "b",
                "beta answer",
                5,
                300,
                30,
                42,
                6,
                vec!["Read(beta)", "Read(gamma)"],
            ),
        ] {
            passive_frame(
                &mut app,
                &mut live,
                &mut attachment,
                record(
                    invocation,
                    serde_json::json!({"type":"stream_chunk", "text":answer}),
                ),
            );
            if invocation == "b" {
                let streaming = rendered_attachment(&mut live, &app);
                assert!(!streaming.contains("clawnked"), "{streaming}");
                assert!(!streaming.contains("↑80"), "{streaming}");
                for text in ["alpha answer", "beta answer"] {
                    assert_eq!(streaming.matches(text).count(), 1, "{streaming}");
                }
            }
            for event in [
                serde_json::json!({
                    "type":"turn_complete", "turn":turns, "text":answer, "tool_calls":calls,
                    "totals": {"turns":99, "prompt_tokens":9999},
                    "invocation_totals":{"turns":turns, "prompt_tokens":prompt,
                        "cached_input_tokens":cached, "completion_tokens":completion,
                        "reasoning_tokens":reasoning}
                }),
                serde_json::json!({"type":"done", "text":answer, "summary":""}),
            ] {
                passive_frame(
                    &mut app,
                    &mut live,
                    &mut attachment,
                    record(invocation, event),
                );
            }
            let finished = rendered_attachment(&mut live, &app);
            let headers = finished
                .lines()
                .filter(|line| line.contains("clawnked"))
                .map(str::trim)
                .collect::<Vec<_>>();
            assert_eq!(
                headers,
                vec![if invocation == "a" {
                    a_header
                } else {
                    b_header
                }],
                "{finished}"
            );
            if invocation == "b" {
                for text in [
                    "alpha answer",
                    "beta answer",
                    "Read(alpha)",
                    "Read(beta)",
                    "Read(gamma)",
                ] {
                    assert_eq!(finished.matches(text).count(), 1, "{finished}");
                    assert!(
                        finished.find(text).unwrap() < finished.find(b_header).unwrap(),
                        "{finished}"
                    );
                }
                assert!(!finished.contains("↑80"), "{finished}");
            }
        }
        screen_app::select_conversation(
            &mut live,
            &mut app,
            Target::invocation("run", "review", "a"),
        );
        let exact = rendered_attachment(&mut live, &app);
        let headers = exact
            .lines()
            .filter(|line| line.contains("clawnked"))
            .map(str::trim)
            .collect::<Vec<_>>();
        assert_eq!(headers, vec![a_header], "{exact}");
        assert_eq!(exact.matches("alpha answer").count(), 1, "{exact}");
        assert!(!exact.contains("beta answer"), "{exact}");
        assert!(!exact.contains("↑270"), "{exact}");
    }

    #[test]
    fn parallel_aggregate_completion_follows_terminal_event_order() {
        let (mut app, mut live, mut attachment, _) = passive_fixture();
        let a_running = "◈ clanking · ↑80 · ↓21 · ∴3 · Cached input % 20% · Σ↑100 · ↻2";
        let a_header = "◈ clawnked · ↑80 · ↓21 · ∴3 · Cached input % 20% · Σ↑100 · ↻2";
        let b_header = "◈ clawnked · ↑270 · ↓42 · ∴6 · Cached input % 10% · Σ↑300 · ↻5";
        for (invocation, answer, turns, prompt, cached, completion, reasoning) in [
            ("a", "alpha answer", 2, 100, 20, 21, 3),
            ("b", "beta answer", 5, 300, 30, 42, 6),
        ] {
            for event in [
                serde_json::json!({"type":"stream_chunk", "text":answer}),
                serde_json::json!({
                    "type":"turn_complete", "turn":turns, "text":answer, "tool_calls":[],
                    "totals": {"turns":99, "prompt_tokens":9999},
                    "invocation_totals":{"turns":turns, "prompt_tokens":prompt,
                        "cached_input_tokens":cached, "completion_tokens":completion,
                        "reasoning_tokens":reasoning}
                }),
            ] {
                passive_frame(
                    &mut app,
                    &mut live,
                    &mut attachment,
                    record(invocation, event),
                );
            }
        }
        passive_frame(
            &mut app,
            &mut live,
            &mut attachment,
            record(
                "b",
                serde_json::json!({"type":"done", "text":"beta answer", "summary":""}),
            ),
        );
        let mixed = rendered_attachment(&mut live, &app);
        assert!(
            mixed.lines().any(|line| line.trim() == a_running),
            "{mixed}"
        );
        assert!(mixed.lines().any(|line| line.trim() == b_header), "{mixed}");
        for invocation in ["a", "b"] {
            // B's duplicate terminal event must not revive its superseded completion.
            passive_frame(
                &mut app,
                &mut live,
                &mut attachment,
                record(
                    invocation,
                    serde_json::json!({"type":"ended", "reason":"finished"}),
                ),
            );
        }
        let finished = rendered_attachment(&mut live, &app);
        let headers = finished
            .lines()
            .filter(|line| line.contains("clawnked"))
            .map(str::trim)
            .collect::<Vec<_>>();
        assert_eq!(headers, vec![a_header], "{finished}");
        for answer in ["alpha answer", "beta answer"] {
            assert_eq!(finished.matches(answer).count(), 1, "{finished}");
            assert!(
                finished.find(answer).unwrap() < finished.find(a_header).unwrap(),
                "{finished}"
            );
        }
        screen_app::select_conversation(
            &mut live,
            &mut app,
            Target::invocation("run", "review", "b"),
        );
        let exact = rendered_attachment(&mut live, &app);
        let headers = exact
            .lines()
            .filter(|line| line.contains("clawnked"))
            .map(str::trim)
            .collect::<Vec<_>>();
        assert_eq!(headers, vec![b_header], "{exact}");
    }

    #[test]
    fn exec_output_records_restore_newlines_including_empty_records() {
        let (_, mut live, _, target) = passive_fixture();
        for (text, stderr) in [
            ("first", false),
            ("", false),
            ("second", false),
            ("failure", true),
            ("", true),
        ] {
            render_execution_frame(
                &mut live,
                &target,
                &record(
                    "execution",
                    serde_json::json!({"type":"exec_output", "text":text, "is_stderr":stderr, "ts":"now"}),
                ),
            );
        }
        assert_eq!(
            live.response_text(),
            "first\n\nsecond\nstderr: failure\nstderr: \n"
        );
    }

    #[test]
    fn exact_agent_selection_pins_native_address_but_exec_does_not() {
        let mut app = App::new();
        let mut attachment = Attachment::default();
        let mut execution = app::LiveExecution {
            run_id: "run".into(),
            stage: "work".into(),
            stage_type: "agent".into(),
            stage_run_id: "exact".into(),
        };
        let target = execution.target();
        app.live_executions.insert("key".into(), execution.clone());
        pin_exact_execution(&mut app, &target, &mut attachment);
        assert_eq!(attachment.execution.as_ref().unwrap().stage_run_id, "exact");
        assert_eq!(
            app.conversation_status(&target),
            ConversationStatus::Running
        );
        app.set_conversation_status(target.clone(), ConversationStatus::Paused);
        pin_exact_execution(&mut app, &target, &mut attachment);
        assert_eq!(app.conversation_status(&target), ConversationStatus::Paused);
        execution.stage_type = "exec".into();
        app.live_executions.insert("key".into(), execution);
        pin_exact_execution(&mut app, &target, &mut attachment);
        assert!(attachment.execution.is_none());
        assert_eq!(
            app.conversation_status(&target),
            ConversationStatus::ReadOnly
        );
    }

    #[test]
    fn control_receipt_survives_attachment_invalidation() {
        let (mut app, mut live, mut attachment, origin) = passive_fixture();
        let execution = crate::daemon_client::Execution {
            run_id: "run".into(),
            stage_run_id: "execution".into(),
            nonce: 1,
        };
        attachment.execution = Some(execution.clone());
        app.conversations
            .set_execution(origin.clone(), Some(execution.clone()));
        app.replace_input("native correction");
        let ComposerAction::Correction {
            id,
            execution: addressed,
            text,
        } = app.conversations.submit(&origin, &app.input)
        else {
            panic!("expected native correction");
        };
        assert_eq!(addressed, execution);
        assert_eq!(text, "native correction");
        app.replace_input("origin draft");
        attachment.invalidate(&mut app);
        let selected = app.session_chat_target();
        screen_app::select_conversation(&mut live, &mut app, selected.clone());
        app.replace_input("current draft");
        let frame = AttachmentFrame {
            generation: u64::MAX,
            target: origin.clone(),
            execution: None,
            value: serde_json::json!({
                "_control_receipt":true, "command":"continue", "error":"cannot continue"
            }),
        };
        apply_attachment_frame(&mut app, &mut live, &mut attachment, frame);
        assert_eq!(app.selected_target, selected);
        assert_eq!(app.input.text(), "current draft");
        assert!(!rendered_attachment(&mut live, &app).contains("continue failed"));
        let receipt = app
            .finish_delivery(id, Ok(()))
            .expect("control error must not consume the native receipt");
        assert_eq!(receipt.target, origin);
        assert!(receipt.text.contains("native correction"));
        assert_eq!(receipt.result, Ok(()));
        assert!(app.finish_delivery(id, Ok(())).is_none());
        assert_eq!(app.selected_target, selected);
        assert_eq!(app.input.text(), "current draft");
        screen_app::select_conversation(&mut live, &mut app, origin);
        assert_eq!(app.input.text(), "origin draft");
        assert_count(&mut live, &app, "continue failed: cannot continue", 1);
    }

    pub(super) fn rendered_attachment(live: &mut TestArea, app: &App) -> String {
        screen_app::compose(live, app, None).unwrap();
        let buffer = live.backend().buffer();
        buffer
            .content
            .chunks(buffer.area.width as usize)
            .map(|row| row.iter().map(|cell| cell.symbol()).collect::<String>())
            .collect::<Vec<_>>()
            .join("\n")
    }

    fn assert_count(live: &mut TestArea, app: &App, text: &str, count: usize) {
        let rendered = rendered_attachment(live, app);
        assert_eq!(rendered.matches(text).count(), count, "{text}: {rendered}");
    }

    fn passive_frame(
        app: &mut App,
        live: &mut TestArea,
        attachment: &mut Attachment,
        value: serde_json::Value,
    ) {
        let mut value = value;
        value["_passive_watch"] = serde_json::json!(true);
        let frame = AttachmentFrame {
            generation: attachment.generation,
            target: attachment.target.clone().unwrap(),
            execution: None,
            value,
        };
        apply_attachment_frame(app, live, attachment, frame);
    }

    #[test]
    fn passive_siblings_are_rejected_and_selector_routing_is_preserved() {
        let (mut app, mut live, mut attachment, selector) = passive_fixture();
        let event = record(
            "execution",
            serde_json::json!({
                "type":"exec_output", "text":"routed-token ", "is_stderr":false, "ts":"now"
            }),
        );
        let identity = watch_frame_target(&event).unwrap();
        passive_frame(&mut app, &mut live, &mut attachment, event.clone());
        attachment.invalidate(&mut app);
        screen_app::select_conversation(&mut live, &mut app, identity.clone());
        attachment.target = Some(identity.clone());
        passive_frame(&mut app, &mut live, &mut attachment, event.clone());
        assert_count(&mut live, &app, "routed-token", 2);
        passive_frame(&mut app, &mut live, &mut attachment, event.clone());
        assert_count(&mut live, &app, "routed-token", 3);
        let mut sibling = event.clone();
        sibling["corr_id"] = serde_json::json!("r:run:s:review:x:sibling:y:exec");
        passive_frame(&mut app, &mut live, &mut attachment, sibling);
        let mut child_run = event.clone();
        child_run["corr_id"] = serde_json::json!("r:run.child:s:review:x:execution:y:exec");
        passive_frame(&mut app, &mut live, &mut attachment, child_run);
        assert_count(&mut live, &app, "routed-token", 3);
        attachment.invalidate(&mut app);
        attachment.target = Some(selector.clone());
        screen_app::select_conversation(&mut live, &mut app, selector.clone());
        passive_frame(&mut app, &mut live, &mut attachment, event);
        assert_count(&mut live, &app, "routed-token", 2);
        screen_app::select_conversation(&mut live, &mut app, identity);
        assert_count(&mut live, &app, "routed-token", 4);
    }

    #[test]
    fn passive_own_run_terminal_precedes_pinned_content_filter() {
        for kind in ["run_completed", "run_failed", "run_stopped", "run_removed"] {
            let (mut app, mut live, mut attachment, _) = passive_fixture();
            let target = Target::invocation("run", "review", "execution");
            screen_app::select_conversation(&mut live, &mut app, target.clone());
            attachment.target = Some(target.clone());
            passive_frame(
                &mut app,
                &mut live,
                &mut attachment,
                record(
                    "execution",
                    serde_json::json!({
                        "type":"stage_boundary", "stage":"review", "stage_run_id":"execution",
                        "stage_type":"agent", "active":true
                    }),
                ),
            );
            assert!(attachment.execution.is_some());
            assert_eq!(app.live_executions.len(), 1);
            // Sibling content, boundaries, and terminal records cannot retire the pin.
            for event in [
                serde_json::json!({"type":"stream_chunk", "text":"sibling-token"}),
                serde_json::json!({"type":"done", "text":"sibling-token", "summary":""}),
                serde_json::json!({"type":"stage_boundary", "stage":"review",
                    "stage_run_id":"sibling", "stage_type":"agent", "active":true}),
            ] {
                passive_frame(
                    &mut app,
                    &mut live,
                    &mut attachment,
                    record("sibling", event),
                );
            }
            let mut terminal = record("execution", serde_json::json!({"type":kind, "exit_code":1}));
            for corr in ["r:run.child", "r:sibling"] {
                terminal["corr_id"] = serde_json::json!(corr);
                passive_frame(&mut app, &mut live, &mut attachment, terminal.clone());
                assert!(attachment.execution.is_some());
                assert_eq!(app.live_executions.len(), 1);
                assert_eq!(
                    app.conversation_status(&target),
                    ConversationStatus::Running
                );
            }
            assert_count(&mut live, &app, "sibling-token", 0);
            terminal["corr_id"] = serde_json::json!("r:run");
            passive_frame(&mut app, &mut live, &mut attachment, terminal);
            assert!(attachment.execution.is_none());
            assert!(app.live_executions.is_empty());
            assert_eq!(app.conversation_status(&target), ConversationStatus::Ended);
            app.replace_input("correction");
            assert!(matches!(
                app.conversations.submit(&target, &app.input),
                ComposerAction::Blocked("this conversation has no writable execution")
            ));
        }
    }

    #[test]
    fn passive_headless_pin_rejects_stage_collision_in_both_routes() {
        for aggregate in [false, true] {
            let (mut app, mut live, mut attachment, _) = passive_fixture();
            let target = Target::invocation("run", "", "execution");
            screen_app::select_conversation(&mut live, &mut app, target.clone());
            if !aggregate {
                attachment.target = Some(target.clone());
            }
            for event in [
                serde_json::json!({"type":"stream_chunk", "text":"collision-token"}),
                serde_json::json!({"type":"done", "text":"collision-token", "summary":""}),
            ] {
                passive_frame(
                    &mut app,
                    &mut live,
                    &mut attachment,
                    record("execution", event),
                );
            }
            assert_count(&mut live, &app, "collision-token", 0);
            assert_ne!(app.conversation_status(&target), ConversationStatus::Ended);
            let mut own = record(
                "execution",
                serde_json::json!({"type":"stream_chunk", "text":"headless-token"}),
            );
            own["corr_id"] = serde_json::json!("r:run:x:execution:y:agent");
            passive_frame(&mut app, &mut live, &mut attachment, own);
            assert_count(&mut live, &app, "headless-token", 1);
        }
    }

    #[test]
    fn passive_watch_rejects_bare_events_but_preserves_notices() {
        let (mut app, mut live, mut attachment, target) = passive_fixture();
        for payload in [
            serde_json::json!({"type":"stream_chunk", "text":"bare-token"}),
            serde_json::json!({"type":"stage_boundary", "stage":"review",
                "stage_run_id":"execution", "stage_type":"agent", "active":true}),
            serde_json::json!({"type":"done", "text":"bare-token", "summary":""}),
        ] {
            passive_frame(&mut app, &mut live, &mut attachment, payload);
        }
        assert!(app.live_executions.is_empty());
        assert!(attachment.execution.is_none());
        assert_ne!(app.conversation_status(&target), ConversationStatus::Ended);
        assert_count(&mut live, &app, "bare-token", 0);
        for kind in [
            "lagged",
            "reconnecting",
            "reconnected",
            "transport_error",
            "error",
        ] {
            passive_frame(
                &mut app,
                &mut live,
                &mut attachment,
                serde_json::json!({"type":kind, "message":"notice-token"}),
            );
            assert_count(&mut live, &app, &format!("watch {kind}: notice-token"), 1);
        }
    }

    #[test]
    fn passive_boundaries_update_lifecycle_immediately() {
        let (mut app, mut live, mut attachment, target) = passive_fixture();
        let boundary = record(
            "execution",
            serde_json::json!({
                "type":"stage_boundary", "stage":"review",
                "stage_run_id":"execution", "stage_type":"exec", "active":true
            }),
        );
        for _ in 0..2 {
            passive_frame(&mut app, &mut live, &mut attachment, boundary.clone());
            assert_eq!(app.live_executions.len(), 1);
            let mut ended = boundary.clone();
            ended["event"]["active"] = serde_json::json!(false);
            passive_frame(&mut app, &mut live, &mut attachment, ended);
            assert!(app.live_executions.is_empty());
            attachment.invalidate(&mut app);
            attachment.target = Some(target.clone());
        }
        assert_count(&mut live, &app, "stage review: started", 2);
    }

    #[test]
    fn passive_watch_renders_only_warning_and_error_logs_for_owning_invocation() {
        let (mut app, mut live, mut attachment, _) = passive_fixture();
        let target = Target::invocation("run", "review", "execution");
        screen_app::select_conversation(&mut live, &mut app, target.clone());
        attachment.target = Some(target.clone());
        for (level, line) in [
            ("debug", "hidden debug"),
            ("info", "hidden info"),
            ("warn", "warning detail"),
            ("error", "error detail"),
        ] {
            for execution in ["sibling", "execution"] {
                passive_frame(
                    &mut app,
                    &mut live,
                    &mut attachment,
                    record(
                        execution,
                        serde_json::json!({
                            "type":"log_line", "level":level,
                            "line": if execution == "sibling" { "sibling leak" } else { line }
                        }),
                    ),
                );
            }
        }
        assert_count(&mut live, &app, "warn: warning detail", 1);
        assert_count(&mut live, &app, "error: error detail", 1);
        for hidden in ["hidden debug", "hidden info", "sibling leak"] {
            assert_count(&mut live, &app, hidden, 0);
        }
        assert_ne!(app.conversation_status(&target), ConversationStatus::Ended);
    }

    #[test]
    fn malformed_task_records_do_not_fall_through_to_stage_rendering() {
        let (mut app, mut live, _, _) = passive_fixture();
        let target = Target::invocation("run", "review", "execution");
        screen_app::select_conversation(&mut live, &mut app, target.clone());
        for event in [
            serde_json::json!({"type":"stream_chunk", "text":"stage answer"}),
            serde_json::json!({"type":"reasoning_chunk", "text":"stage reasoning"}),
        ] {
            render_execution_frame(&mut live, &target, &record("execution", event));
        }
        let before = rendered_attachment(&mut live, &app);
        let corr = "r:run:s:review:x:execution:y:exec"
            .parse::<gremlins::events::CorrId>()
            .unwrap()
            .with_task("1.abcd");
        for corr in [corr.clone(), corr.with_launch("task-call")] {
            for event in [
                serde_json::json!({"type":"stream_chunk", "text":"task answer leak"}),
                serde_json::json!({"type":"reasoning_chunk", "text":"task reasoning leak"}),
                serde_json::json!({"type":"turn_complete", "text":"task completion leak", "turn":1, "tool_calls":[]}),
            ] {
                let mut frame = record("execution", event);
                frame["corr_id"] = serde_json::json!(corr.to_string());
                // Valid task identity, but an undecodable record envelope.
                frame["ts"] = serde_json::json!({"invalid":true});
                assert!(gremlins::log_record::LogRecord::from_value(&frame).is_err());
                render_execution_frame(&mut live, &target, &frame);
                assert_eq!(rendered_attachment(&mut live, &app), before);
            }
        }
    }

    #[test]
    fn execution_reasoning_totals_stay_in_band_after_completion() {
        for terminal in ["done", "ended"] {
            let (mut app, mut live, _, _) = passive_fixture();
            let target = Target::invocation("run", "review", "execution");
            screen_app::select_conversation(&mut live, &mut app, target.clone());
            for value in [
                serde_json::json!({"type":"operator_message", "text":"prompt"}),
                serde_json::json!({"type":"reasoning_chunk", "text":"private reasoning"}),
                serde_json::json!({
                    "type":"turn_complete", "turn":9, "text":"answer", "tool_calls":[],
                    "stats":{"turn":9, "prompt_tokens":999},
                    "totals": {"turns":99, "prompt_tokens":9999},
                    "invocation_totals":{"turns":2, "prompt_tokens":1000, "cached_input_tokens":600,
                        "completion_tokens":50, "reasoning_tokens":10}
                }),
            ] {
                render_execution_frame(&mut live, &target, &record("execution", value));
            }
            let running = rendered_attachment(&mut live, &app);
            assert!(running.contains("clanking"), "{running}");
            assert!(running.contains("↑400 · ↓50 · ∴10"), "{running}");

            render_execution_frame(
                &mut live,
                &target,
                &record(
                    "execution",
                    serde_json::json!({"type":terminal, "text":"answer", "summary":"", "reason":"interrupted"}),
                ),
            );
            let finished = rendered_attachment(&mut live, &app);
            assert_eq!(finished.matches("clawnked").count(), 1, "{finished}");
            assert!(finished.contains("↑400 · ↓50 · ∴10"), "{finished}");
            assert!(finished.contains("answer"), "{finished}");
        }
    }

    #[test]
    fn execution_frames_dispatch_progress_tools_and_completion() {
        let (mut app, mut live, mut attachment, _) = passive_fixture();
        let target = Target::invocation("run", "review", "execution");
        screen_app::select_conversation(&mut live, &mut app, target.clone());
        attachment.target = Some(target.clone());
        passive_frame(
            &mut app,
            &mut live,
            &mut attachment,
            record(
                "execution",
                serde_json::json!({
                    "type":"stream_chunk", "text":"progress body\n"
                }),
            ),
        );
        let progress = rendered_attachment(&mut live, &app);
        assert!(progress.contains("progress body"), "{progress}");
        for value in [
            serde_json::json!({"type":"tool_output_chunk", "id":"call-1", "name":"Bash", "call":"Bash(echo hello)", "text":"tool tail"}),
            serde_json::json!({"type":"tool_result", "id":"call-1", "name":"Bash", "call":"Bash(echo hello)", "output":"not the title", "status":"succeeded"}),
            serde_json::json!({"type":"stream_chunk", "text":"answer body"}),
            serde_json::json!({"type":"turn_complete", "text":"answer body", "tool_calls":["Bash(echo hello)"], "turn":1}),
            serde_json::json!({"type":"done", "text":"answer body", "summary":"distinct summary"}),
        ] {
            render_execution_frame(&mut live, &target, &record("execution", value));
        }
        for text in [
            "answer body",
            "distinct summary",
            "Bash(echo hello)",
            "tool tail",
        ] {
            assert_count(&mut live, &app, text, 1);
        }
        let finished = rendered_attachment(&mut live, &app);
        assert!(!finished.contains("not the title"));
        let title = finished
            .lines()
            .find(|line| line.contains("clawnked"))
            .unwrap();
        assert_eq!(title.trim(), "◈ clawnked", "{finished}");
    }
}

#[cfg(test)]
mod tests {
    use super::{
        build_chat_request, ctrl_c_should_quit, format_cache_pct, format_socket_response,
        interrupt_press, screen_app, watch_key_action, App, InterruptAction, Screen,
        WatchKeyAction,
    };
    use std::collections::HashMap;
    use std::time::{Duration, Instant};

    #[tokio::test]
    async fn queued_skills_go_with_the_next_operator_message_not_a_wake() {
        use super::{commands, queue_skill, screen::LiveArea, send_chat_submission};
        use crate::daemon_client::DaemonSession;
        use ratatui::backend::TestBackend;
        use std::sync::Arc;

        let (session, mut requests) = DaemonSession::with_captured_chat_requests();
        let session = Arc::new(session);
        let mut app = App::new();
        app.set_chat_run_id(session.chat_run_id().await);
        let mut live = LiveArea::with_backend(TestBackend::new(120, 24), 120, 24);
        let target = app.session_chat_target();
        screen_app::select_conversation(&mut live, &mut app, target);

        for command in [
            "/skill \"code review\" old arguments",
            "/ skill testing",
            "/skill \"code review\" \"quoted  arguments\" --literal 'unfinished  ",
        ] {
            let Some(commands::CommandResult::ActivateSkill(name)) = commands::dispatch(command)
            else {
                panic!("expected a skill command");
            };
            queue_skill(&mut app, name);
        }

        for (input, expected) in [
            (None, serde_json::json!([])),
            (
                Some("review this change".into()),
                serde_json::json!([
                    {"name": "code review", "arguments": "\"quoted  arguments\" --literal 'unfinished  "},
                    {"name": "testing", "arguments": ""}
                ]),
            ),
            (Some("now summarize".into()), serde_json::json!([])),
        ] {
            send_chat_submission(&mut live, &mut app, &session, input).unwrap();
            let request = tokio::time::timeout(Duration::from_secs(5), requests.recv())
                .await
                .expect("chat request timed out")
                .expect("request stream closed");
            assert_eq!(request["skills"], expected);
        }
    }

    #[tokio::test]
    async fn named_skill_submits_in_order_and_rejects_while_busy() {
        use super::{
            commands, preflight_named_skill, queue_skill, screen::LiveArea, send_named_skill,
        };
        use crate::daemon_client::DaemonSession;
        use gremlins::skills::{LoadedSkill, Skill};
        use ratatui::backend::TestBackend;
        use std::sync::Arc;

        let (session, mut requests) = DaemonSession::with_captured_chat_requests();
        let session = Arc::new(session);
        let mut app = App::new();
        app.set_chat_run_id(session.chat_run_id().await);
        let mut live = LiveArea::with_backend(TestBackend::new(120, 24), 120, 24);
        let target = app.session_chat_target();
        screen_app::select_conversation(&mut live, &mut app, target);
        let skills: Vec<_> = ["testing", "code review"]
            .into_iter()
            .map(|name| {
                let mut skill = Skill::default();
                skill.name.push_str(name);
                LoadedSkill {
                    skill,
                    files: Vec::new(),
                }
            })
            .collect();

        let Some(commands::CommandResult::ActivateSkill(invocation)) =
            commands::dispatch("/skill testing first  argument")
        else {
            panic!("expected queued skill")
        };
        queue_skill(&mut app, invocation);
        let line = "/\"code review\" \"quoted  arguments\" /b 1  ";
        app.replace_input(line);
        let Some(commands::CommandResult::RunSkill(invocation)) = commands::dispatch(line) else {
            panic!("expected named skill")
        };
        let commands::CommandResult::RunSkill(invocation) =
            preflight_named_skill(&app, invocation, &skills).unwrap()
        else {
            panic!("expected accepted skill")
        };
        let display_input = app.take_input().text().to_string();
        send_named_skill(&mut app, &mut live, &session, invocation, display_input).unwrap();
        let request = tokio::time::timeout(Duration::from_secs(5), requests.recv())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(request["text"], line);
        assert_eq!(
            request["skills"],
            serde_json::json!([
                {"name": "testing", "arguments": "first  argument"},
                {"name": "code review", "arguments": "\"quoted  arguments\" /b 1  "}
            ])
        );
        let Some(commands::CommandResult::RunSkill(invocation)) = commands::dispatch(line) else {
            panic!("expected named skill")
        };
        assert!(preflight_named_skill(&app, invocation, &skills).is_err());
    }

    #[tokio::test]
    async fn home_submission_paints_clanking_before_daemon_events() {
        use super::{screen::LiveArea, send_chat_input};
        use crate::daemon_client::DaemonSession;
        use ratatui::backend::TestBackend;
        use std::sync::Arc;

        let (session, _withheld_write) = DaemonSession::with_withheld_chat_events();
        let session = Arc::new(session);
        let mut app = App::new();
        app.set_chat_run_id(session.chat_run_id().await);
        let mut live = LiveArea::with_backend(TestBackend::new(120, 24), 120, 24);
        let target = app.session_chat_target();
        screen_app::select_conversation(&mut live, &mut app, target);

        send_chat_input(&mut live, &mut app, &session, "first Home prompt".into()).unwrap();

        // Read the frame painted by submission itself: composing again would
        // hide a regression where only the later Running state adds the title.
        let buffer = live.backend().buffer();
        let frame = (0..24)
            .map(|y| {
                (0..120)
                    .map(|x| buffer[(x, y)].symbol())
                    .collect::<String>()
            })
            .collect::<Vec<_>>()
            .join("\n");
        assert!(frame.contains("first Home prompt"), "{frame}");
        assert_eq!(frame.matches("clanking").count(), 1, "{frame}");
        let header = frame
            .lines()
            .find(|line| line.contains("clanking"))
            .unwrap();
        assert_eq!(header.trim(), "◈ clanking", "{frame}");
        assert!(!frame.contains("clawnked"), "{frame}");
    }

    #[tokio::test]
    async fn home_submission_replaces_completed_counters_before_reasoning() {
        use super::{
            screen::LiveArea, send_chat_input, session_chat_events::apply_session_chat_event,
        };
        use crate::daemon_client::DaemonSession;
        use ratatui::backend::TestBackend;
        use std::sync::Arc;

        use super::attachment_tests::rendered_attachment;

        let (session, _requests) = DaemonSession::with_captured_chat_requests();
        let session = Arc::new(session);
        let mut app = App::new();
        app.set_chat_run_id(session.chat_run_id().await);
        let mut live = LiveArea::with_backend(TestBackend::new(120, 24), 120, 24);
        let target = app.session_chat_target();
        screen_app::select_conversation(&mut live, &mut app, target.clone());
        let completed = "clawnked · ↑80 · ↓21 · ∴3 · Cached input % 20% · Σ↑100 · ↻2";
        live.with_target_transcript(&target, |_, reasoning| reasoning.set_title(completed));
        let previous = rendered_attachment(&mut live, &app);
        assert!(previous.contains(completed), "{previous}");

        send_chat_input(&mut live, &mut app, &session, "next question".into()).unwrap();
        let submitted = rendered_attachment(&mut live, &app);
        assert!(submitted.contains("next question"), "{submitted}");
        let headers = submitted
            .lines()
            .filter(|line| line.contains("clank") || line.contains("clawnk"))
            .map(str::trim)
            .collect::<Vec<_>>();
        assert_eq!(headers, vec!["◈ clanking"], "{submitted}");
        for counter in ["↑", "↓", "∴", "Cached input %", "Σ", "↻"] {
            assert!(!submitted.contains(counter), "{submitted}");
        }

        let turn = app.conversations.session_chat_turn().unwrap().to_owned();
        apply_session_chat_event(
            &mut app,
            &mut live,
            &mut Default::default(),
            gremlins::events::EventKind::ReasoningChunk {
                text: "new turn reasoning".into(),
            },
            Some(turn),
            None,
            None,
        )
        .unwrap();
        let reasoning = rendered_attachment(&mut live, &app);
        let headers = reasoning
            .lines()
            .filter(|line| line.contains("clank") || line.contains("clawnk"))
            .map(str::trim)
            .collect::<Vec<_>>();
        assert_eq!(headers, vec!["◈ clanking"], "{reasoning}");
        assert_eq!(
            reasoning.matches("new turn reasoning").count(),
            1,
            "{reasoning}"
        );
        assert!(
            reasoning.find("◈ clanking").unwrap() < reasoning.find("new turn reasoning").unwrap(),
            "{reasoning}"
        );
        for counter in ["↑", "↓", "∴", "Cached input %", "Σ", "↻"] {
            assert!(!reasoning.contains(counter), "{reasoning}");
        }
    }

    #[test]
    fn watch_seed_owners_tracks_live_owners_and_retains_store_reads() {
        use super::{watch_seed_owners, Attachment, Target, WatchFollow};

        let run = |id: &str| Target::from_run(id);
        let mut attachment = Attachment {
            subscription: Some(1),
            target: Some(run("A")),
            ..Default::default()
        };
        let mut follow = WatchFollow::default();
        follow.install(2, run("B"));
        let owners = watch_seed_owners(&attachment, &follow).collect::<Vec<_>>();
        assert_eq!(owners, vec![(1, run("A")), (2, run("B"))]);
        follow.complete(3);
        assert_eq!(follow.live_id(), Some(2));
        follow.complete(2);
        let owners = watch_seed_owners(&attachment, &follow).collect::<Vec<_>>();
        assert_eq!(owners, vec![(1, run("A"))]);
        assert_eq!(follow.store_id, Some(2));
        follow.install(4, run("C"));
        follow.complete(2);
        assert_eq!(follow.live_id(), Some(4));
        assert_eq!(follow.store_id, Some(4));
        follow.complete(4);

        attachment.subscription = None;
        assert_eq!(watch_seed_owners(&attachment, &follow).count(), 0);
        attachment.subscription = Some(1);
        attachment.target = None;
        assert_eq!(watch_seed_owners(&attachment, &follow).count(), 0);
    }

    #[test]
    fn slash_socket_operations_use_typed_requests() {
        use super::typed_socket_operation;
        use crate::daemon_client::SessionRequest;
        use serde_json::json;
        for op in ["ls", "info", "status"] {
            assert_eq!(
                typed_socket_operation(op, &json!({"id":"run"}))
                    .err()
                    .unwrap(),
                format!("/{op} is not supported by the session API")
            );
        }
        assert!(matches!(
            typed_socket_operation("model", &json!({})),
            Ok(SessionRequest::Model)
        ));
        assert!(
            matches!(typed_socket_operation("model", &json!({"model":"test"})),
            Ok(SessionRequest::SetModel { model, project_root }) if model == "test" && project_root == gremlins::config::project_root().to_string_lossy())
        );
        assert!(
            matches!(typed_socket_operation("stop", &json!({"id":"run"})),
            Ok(SessionRequest::Stop { id }) if id == "run")
        );
        assert!(
            matches!(typed_socket_operation("resume", &json!({"id":"run"})),
            Ok(SessionRequest::Resume { id }) if id == "run")
        );
        assert!(matches!(
            typed_socket_operation("compact", &json!({})),
            Ok(SessionRequest::Compact)
        ));
        assert!(matches!(
            typed_socket_operation("model", &json!({"clear":true})),
            Ok(SessionRequest::ClearModel { project_root }) if project_root == gremlins::config::project_root().to_string_lossy()
        ));
        assert!(
            matches!(typed_socket_operation("rm", &json!({"id":"run", "purge":true})),
            Ok(SessionRequest::Remove { id, purge: true }) if id == "run")
        );
        assert!(
            matches!(typed_socket_operation("artifact", &json!({"id":"run", "list":true})),
            Ok(SessionRequest::Artifact { id, uri: None, json_path: None }) if id == "run")
        );
        assert!(
            matches!(typed_socket_operation("artifact", &json!({"id":"run", "artifact":"artifact://result", "json_path":"$.value"})),
            Ok(SessionRequest::Artifact { id, uri: Some(uri), json_path: Some(path) })
                if id == "run" && uri == "artifact://result" && path == "$.value")
        );
        assert!(matches!(
            typed_socket_operation("config", &json!({})),
            Ok(SessionRequest::Config { project_root }) if project_root == gremlins::config::project_root().to_string_lossy()
        ));
        assert!(matches!(
            typed_socket_operation("launch", &json!({"definition":"demo", "args":[]})),
            Ok(SessionRequest::Launch { project_root, definition, args })
                if project_root == gremlins::config::project_root().to_string_lossy()
                    && definition == "demo" && args.is_empty()
        ));
        assert!(typed_socket_operation("launch", &json!({"id":"run"})).is_err());
        assert!(typed_socket_operation("stop", &json!({})).is_err());
    }

    #[test]
    fn format_artifact_content_splits_embedded_newlines() {
        let resp = serde_json::json!({ "id": "gr-1", "content": "line one\nline two\n" });
        let lines = format_socket_response("artifact", &resp);
        assert_eq!(lines, vec!["line one", "line two", ""]);
    }

    #[test]
    fn format_compact_responses_are_readable() {
        use serde_json::json;
        let mut report = json!({"type":"ok", "compacted":true,
            "strategy":"Server", "server_decision":{"kind":"applied"},
            "messages_compacted":12});
        assert_eq!(
            format_socket_response("compact", &report),
            ["compacted 12 messages (server)"]
        );
        report["strategy"] = json!("Local");
        report["server_decision"] =
            json!({"kind":"skipped", "reason":"backend does not support compaction"});
        assert_eq!(
            format_socket_response("compact", &report),
            [
                "compacted 12 messages (local)",
                "server compaction skipped: backend does not support compaction",
            ]
        );
        report["server_decision"] = json!({"kind":"failed", "reason":"no block"});
        assert_eq!(
            format_socket_response("compact", &report),
            [
                "compacted 12 messages (local)",
                "server compaction failed: no block",
            ]
        );
        assert_eq!(
            format_socket_response(
                "compact",
                &json!({"type":"ok", "compacted":false,
            "reason":"nothing to compact"})
            ),
            ["nothing to compact"]
        );
    }

    #[test]
    fn format_config_response_splits_text_lines() {
        let resp = serde_json::json!({"text": "project: /repo\n  model: model://openai/echo\n"});
        assert_eq!(
            format_socket_response("config", &resp),
            vec!["project: /repo", "  model: model://openai/echo"]
        );
    }

    #[test]
    fn format_model_response_shows_resolved_model_and_source() {
        let resp = serde_json::json!({
            "type": "ok",
            "model": "model://openai/echo",
            "source": "tui.json",
            "profile": null,
            "task_models": null,
        });
        let lines = format_socket_response("model", &resp);
        assert_eq!(
            lines,
            vec!["chat model: model://openai/echo (source: tui.json)".to_string()]
        );
    }

    #[test]
    fn format_model_response_shows_profile_and_task_models() {
        let resp = serde_json::json!({
            "type": "ok",
            "model": "openai/a",
            "source": "tui.json",
            "profile": "fast",
            "task_models": {"Scout": "openai/s", "Implement": "openai/i"},
        });
        let lines = format_socket_response("model", &resp);
        assert_eq!(
            lines[0],
            "chat model: openai/a (source: tui.json) profile: fast"
        );
        assert_eq!(lines.len(), 3);
        assert!(lines.contains(&"  Scout: openai/s".to_string()));
        assert!(lines.contains(&"  Implement: openai/i".to_string()));
    }

    #[test]
    fn format_model_response_renders_not_configured_message() {
        let resp = serde_json::json!({
            "type": "ok",
            "model": null,
            "source": null,
            "message": "chat model: not configured",
        });
        let lines = format_socket_response("model", &resp);
        assert_eq!(lines, vec!["chat model: not configured".to_string()]);
    }

    #[tokio::test]
    async fn enrichment_preserves_prompt_environment_context_and_skills() {
        let project = tempfile::tempdir().unwrap();
        std::fs::write(project.path().join("Cargo.toml"), "").unwrap();
        let root = project.path().to_string_lossy().into_owned();
        let request = super::enrich_chat_request(
            "hello".into(),
            root.clone(),
            vec![gremlins::skills::SkillInvocation {
                name: "pdf".into(),
                arguments: String::new(),
            }],
        )
        .await;
        assert_eq!(request["text"], "hello");
        assert_eq!(request["project_root"], root);
        assert_eq!(
            request["skills"],
            serde_json::json!([{"name": "pdf", "arguments": ""}])
        );
        assert!(request["context"]
            .as_str()
            .unwrap()
            .contains("Rust (Cargo)"));
        let env = request["env"].as_object().unwrap();
        assert_eq!(env["PATH"], std::env::var("PATH").unwrap());
        assert!(request.get("turn").is_none());
    }

    #[test]
    fn chat_request_carries_project_root() {
        let env = HashMap::from([("PATH".to_string(), "/usr/bin".to_string())]);
        let req = build_chat_request("push this branch", "/home/user/proj", "", &env, &[]);
        assert_eq!(req["op"], "chat");
        assert_eq!(req["text"], "push this branch");
        assert!(req.get("turn").is_none());
        assert_eq!(req["project_root"], "/home/user/proj");
        assert_eq!(req["env"]["PATH"], "/usr/bin");
        assert!(req.get("id").is_none());
    }

    #[test]
    fn chat_request_omits_empty_context() {
        let env = HashMap::new();
        let req = build_chat_request("hello", "/p", "", &env, &[]);
        assert!(req.get("context").is_none());
        assert_eq!(req["text"], "hello");
    }

    #[test]
    fn chat_request_always_includes_skills_array() {
        let env = HashMap::new();
        // Skills present.
        let req = build_chat_request(
            "hello",
            "/p",
            "",
            &env,
            &[gremlins::skills::SkillInvocation {
                name: "pdf".to_string(),
                arguments: String::new(),
            }],
        );
        assert_eq!(req["skills"].as_array().unwrap().len(), 1);
        assert_eq!(
            req["skills"][0],
            serde_json::json!({"name": "pdf", "arguments": ""})
        );
        // Skills empty (so /clear resets the daemon).
        let req = build_chat_request("hello", "/p", "", &env, &[]);
        assert_eq!(req["skills"].as_array().unwrap().len(), 0);
    }

    #[test]
    fn ctrl_c_first_press_arms_window_and_does_not_quit() {
        let mut pending = None;
        assert!(!ctrl_c_should_quit(&mut pending, Instant::now()));
        assert!(pending.is_some());
    }

    #[test]
    fn ctrl_c_second_press_within_window_quits() {
        let first = Instant::now();
        let mut pending = Some(first);
        assert!(ctrl_c_should_quit(
            &mut pending,
            first + Duration::from_millis(500)
        ));
    }

    #[test]
    fn ctrl_c_second_press_after_window_rearms_and_does_not_quit() {
        let mut pending = Some(Instant::now() - Duration::from_secs(2));
        assert!(!ctrl_c_should_quit(&mut pending, Instant::now()));
        assert!(pending.is_some());
    }

    // ── interrupt_press ──

    #[test]
    fn session_chat_completion_while_viewing_a_stage_retires_only_session_chat() {
        use super::{finish_session_chat_request, LiveArea, Target};
        use ratatui::backend::TestBackend;

        let mut app = App::new();
        let mut area = LiveArea::with_backend(TestBackend::new(80, 24), 80, 24);
        app.active_request = true;
        let stage = Target::invocation("pipeline", "review", "review-turn");
        screen_app::select_conversation(&mut area, &mut app, stage.clone());
        assert!(!app.active_request);
        app.active_request = true;
        finish_session_chat_request(&mut app, &mut area);
        assert!(app.active_request, "the visible stage is unaffected");
        let target = app.session_chat_target();
        screen_app::select_conversation(&mut area, &mut app, target);
        assert!(
            !app.active_request,
            "session chat must not restore a stale request"
        );
        screen_app::select_conversation(&mut area, &mut app, stage);
        assert!(app.active_request);
    }

    #[test]
    fn switching_away_from_session_chat_disarms_interrupt_escalation() {
        use super::{SessionChatInterrupt, Target};

        let mut interrupt = SessionChatInterrupt::default();
        let now = Instant::now();
        assert_eq!(interrupt.press(now), InterruptAction::SendSoft);
        interrupt.ended_turn = Some("old turn".into());
        let mut app = App::new();
        app.selected_target = Target::from_run("pipeline");
        interrupt.disarm_if_stale(&app, now);
        assert!(interrupt.ended_turn.is_none());
        assert!(!interrupt.in_window(now));
        assert_eq!(interrupt.press(now), InterruptAction::SendSoft);
    }

    #[test]
    fn editor_allows_writable_correction_while_session_chat_is_running() {
        use super::{selected_session_chat_turn_active, ComposerAction, Target};
        use crate::daemon_client::Execution;

        let mut app = App::new();
        app.conversations
            .begin_session_chat_turn("session-chat-turn".into());
        let target = Target::invocation("pipeline", "review", "review-turn");
        let execution = Execution {
            run_id: "pipeline".into(),
            stage_run_id: "review-turn".into(),
            nonce: 1,
        };
        app.conversations
            .set_execution(target.clone(), Some(execution.clone()));
        app.select_composer(target.clone());
        app.replace_input("change course");
        for active in [false, true] {
            app.active_request = active;
            assert!(!selected_session_chat_turn_active(&app));
        }
        assert!(matches!(
            app.conversations.submit(&target, &app.input),
            ComposerAction::Correction { execution: addressed, .. } if addressed == execution
        ));
        assert_eq!(
            app.conversations.session_chat_turn(),
            Some("session-chat-turn")
        );
    }

    #[test]
    fn composer_and_interrupts_use_session_chat_owner_not_display_state() {
        use super::selected_session_chat_turn_active;

        let mut app = App::new();
        app.conversations
            .begin_session_chat_turn("session-chat-turn".into());
        for active in [false, true] {
            app.active_request = active;
            assert!(selected_session_chat_turn_active(&app));
        }
        app.conversations.retire_session_chat_turn();
        assert!(app.active_request);
        assert!(!selected_session_chat_turn_active(&app));
    }

    #[test]
    fn hard_interrupt_retires_session_chat_turn_without_dismissing_its_correction() {
        use super::{clear_active_turn_ui, ComposerAction, LiveArea};
        use crate::daemon_client::Execution;
        use ratatui::backend::TestBackend;

        let mut app = App::new();
        let mut area = LiveArea::with_backend(TestBackend::new(80, 24), 80, 24);
        app.conversations.begin_session_chat_turn("old".into());
        let execution = |turn: &str, nonce| Execution {
            run_id: "session".into(),
            stage_run_id: turn.into(),
            nonce,
        };
        app.active_request = true;
        app.conversations
            .set_execution(app.session_chat_target(), Some(execution("old", 1)));
        app.replace_input("change course");
        app.cursor_end();

        clear_active_turn_ui(&mut app, &mut area);
        assert!(app.conversations.session_chat_turn().is_none());
        assert!(!app.active_request);
        assert_eq!(app.input.text(), "change course");
        assert_eq!(app.input_cursor, app.input.len());
        assert!(matches!(
            app.conversations
                .submit(&app.session_chat_target(), &app.input),
            ComposerAction::SessionChatPrompt
        ));

        app.conversations
            .set_execution(app.session_chat_target(), Some(execution("next", 2)));
        assert!(matches!(
            app.conversations
                .submit(&app.session_chat_target(), &app.input),
            ComposerAction::Correction { .. }
        ));
        screen_app::clear_target_input(&mut area, &app.session_chat_target(), &mut app);
        assert!(app.input.is_empty());
    }

    #[test]
    fn interrupt_first_press_is_soft() {
        let mut count: u8 = 0;
        let mut window = None;
        assert_eq!(
            interrupt_press(&mut count, &mut window, Instant::now()),
            InterruptAction::SendSoft
        );
        assert_eq!(count, 1);
        assert!(window.is_some());
    }

    #[test]
    fn interrupt_second_press_within_window_is_hard() {
        let first = Instant::now();
        let mut count: u8 = 1;
        let mut window = Some(first);
        assert_eq!(
            interrupt_press(&mut count, &mut window, first + Duration::from_millis(500),),
            InterruptAction::SendHard
        );
        assert_eq!(count, 2);
    }

    #[test]
    fn interrupt_third_press_within_window_is_noop() {
        let first = Instant::now();
        let mut count: u8 = 2;
        let mut window = Some(first);
        assert_eq!(
            interrupt_press(&mut count, &mut window, first + Duration::from_millis(700),),
            InterruptAction::NoOp
        );
        assert_eq!(count, 3);
    }

    #[test]
    fn interrupt_after_window_expires_is_soft_again() {
        let mut count: u8 = 2;
        let mut window = Some(Instant::now() - Duration::from_secs(2));
        assert_eq!(
            interrupt_press(&mut count, &mut window, Instant::now()),
            InterruptAction::SendSoft
        );
        assert_eq!(count, 1);
        assert!(window.is_some());
    }

    // ── format_cache_pct ──

    #[test]
    fn format_cache_pct_renders_integer_percentage() {
        assert_eq!(format_cache_pct(Some(100), Some(40)), "40%");
        assert_eq!(format_cache_pct(Some(100), Some(100)), "100%");
        assert_eq!(format_cache_pct(Some(100), Some(0)), "0%");
    }

    // ── watch_key_action ──

    #[test]
    fn watch_key_actions_follow_screen_selection_and_search_state() {
        let mut app = App::new();
        assert_eq!(watch_key_action(&app), WatchKeyAction::EnterRuns);
        app.screen = Screen::Runs;
        assert_eq!(watch_key_action(&app), WatchKeyAction::ExitToChat);
        app.watch_selection = Some("gr-1".to_string());
        assert_eq!(
            watch_key_action(&app),
            WatchKeyAction::OpenPane("gr-1".to_string())
        );
        app.watch_following = Some("gr-1".to_string());
        assert_eq!(watch_key_action(&app), WatchKeyAction::ClosePane);
        for screen in [Screen::Runs, Screen::Chat] {
            app.screen = screen;
            app.enter_search();
            assert_eq!(watch_key_action(&app), WatchKeyAction::NoOp);
        }
    }
}
