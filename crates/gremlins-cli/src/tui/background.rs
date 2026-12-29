use super::{app::App, commands::BackgroundCommand, screen::LiveArea};
use crate::daemon_client::{DaemonSession, SessionRequest};
use serde_json::{json, Value};

pub(super) struct BackgroundState {
    count: usize,
    refresh: bool,
    generation: u64,
    wake_due: bool,
    wake_held: bool,
    retired_turn: Option<String>,
}

impl Default for BackgroundState {
    fn default() -> Self {
        Self {
            count: 0,
            refresh: true,
            generation: 0,
            wake_due: false,
            wake_held: false,
            retired_turn: None,
        }
    }
}

impl BackgroundState {
    pub(super) fn count(&self) -> usize {
        self.count
    }

    pub(super) fn invalidate(&mut self) {
        self.refresh = true;
        self.generation += 1;
    }

    pub(super) fn reset(&mut self) {
        self.count = 0;
        self.wake_due = false;
        self.wake_held = false;
        self.retired_turn = None;
        self.invalidate();
    }

    pub(super) fn hold_wakes(&mut self) {
        self.wake_held = true;
    }

    pub(super) fn retire_turn(&mut self, turn: Option<&str>) {
        if let Some(turn) = turn {
            self.retired_turn = Some(turn.to_owned());
        }
    }

    pub(super) fn resolve_retired_turn(&mut self, turn: Option<&str>, interrupted: bool) {
        if turn.is_some() && self.retired_turn.as_deref() == turn {
            self.retired_turn = None;
            self.wake_held |= interrupted;
        }
    }

    pub(super) fn operator_prompt(&mut self) {
        self.retired_turn = None;
        self.wake_held = false;
        self.wake_due = false;
    }

    fn begin_list(&mut self) {
        self.generation += 1;
        self.refresh = false;
    }

    fn accepts(&self, tag: &Value) -> bool {
        !self.refresh && tag["generation"].as_u64() == Some(self.generation)
    }
}

/// Consume one coalesced wake only when session chat has no turn owner.
pub(super) fn take_wake(app: &mut App) -> bool {
    if app.session_recreating
        || app.chat_run_id.is_none()
        || app.conversations.session_chat_turn().is_some()
        || app.background.wake_held
        || app.background.retired_turn.is_some()
        || !app.background.wake_due
    {
        return false;
    }
    app.background.wake_due = false;
    true
}

pub(super) fn take_refresh_request(app: &mut App) -> Option<(Value, SessionRequest)> {
    if !app.background.refresh || app.session_recreating {
        return None;
    }
    Some(build_request(app, BackgroundCommand::ListRunning, false))
}

pub(super) fn request(
    client: &std::sync::Arc<DaemonSession>,
    app: &mut App,
    command: BackgroundCommand,
    visible: bool,
) {
    let (tag, request) = build_request(app, command, visible);
    client.request_async(tag, request);
}

fn build_request(
    app: &mut App,
    command: BackgroundCommand,
    visible: bool,
) -> (Value, SessionRequest) {
    let (action, id, show_finished) = match command {
        BackgroundCommand::ListRunning => ("list", None, false),
        BackgroundCommand::ListAll => ("list", None, true),
        BackgroundCommand::Output(id) => ("output", Some(id), false),
        BackgroundCommand::Stop(id) => ("stop", Some(id), false),
    };
    if action == "list" {
        app.background.begin_list();
    }
    let tag = json!({"kind":"background", "run_id":app.chat_run_id,
        "generation":app.background.generation, "action":action, "visible":visible,
        "show_finished":show_finished});
    (
        tag,
        SessionRequest::Background {
            action: action.into(),
            id,
        },
    )
}

pub(super) fn reply<B: ratatui::backend::Backend>(
    app: &mut App,
    live: &mut LiveArea<B>,
    tag: &Value,
    result: Result<Value, String>,
) {
    let Some(run_id) = app.chat_run_id.as_deref() else {
        return;
    };
    if app.session_recreating || tag["run_id"].as_str() != Some(run_id) {
        return;
    }
    let list = tag["action"] == "list";
    let current_list = app.background.accepts(tag);
    let visible = tag["visible"] == true;
    let lines = match result {
        Ok(value) => {
            if value["run_id"].as_str() != app.chat_run_id.as_deref() {
                return;
            }
            if list {
                let Some(commands) = value["commands"].as_array() else {
                    return;
                };
                if current_list {
                    app.background.count =
                        commands.iter().filter(|c| c["state"] == "running").count();
                }
                if !visible {
                    return;
                }
                list_lines(commands, tag["show_finished"] == true)
            } else {
                vec![value["output"]
                    .as_str()
                    .or_else(|| value["message"].as_str())
                    .unwrap_or("")
                    .to_owned()]
            }
        }
        Err(error) => {
            if !visible {
                return;
            }
            vec![format!("error: {error}")]
        }
    };
    live.with_target_transcript(&app.session_chat_target(), |transcript, _| {
        for line in lines {
            transcript.push_transcript_line(line);
        }
    });
}

fn list_lines(commands: &[Value], show_finished: bool) -> Vec<String> {
    if commands.is_empty() {
        return vec!["no background commands".to_owned()];
    }
    let mut lines: Vec<_> = commands
        .iter()
        .filter(|c| show_finished || c["state"] == "running")
        .map(|c| {
            format!(
                "{}  {}  {:.1}s  {}",
                c["id"].as_str().unwrap_or("?"),
                c["state"].as_str().unwrap_or("?"),
                c["duration_secs"].as_f64().unwrap_or(0.0),
                c["command"].as_str().unwrap_or("")
            )
        })
        .collect();
    if !show_finished {
        let finished = commands.len() - lines.len();
        if lines.is_empty() {
            lines.push("no running background commands".to_owned());
        }
        if finished > 0 {
            lines.push(format!("{finished} finished; /bg all lists them"));
        }
    }
    lines
}

pub(super) fn event<B: ratatui::backend::Backend>(
    app: &mut App,
    live: &mut LiveArea<B>,
    event: &gremlins::events::EventKind,
    context: Option<&crate::daemon_client::ChatContext>,
) -> bool {
    use gremlins::events::EventKind;
    let line = match event {
        EventKind::BackgroundStarted { id, command, .. } => {
            format!("background: {id} {command}")
        }
        EventKind::BackgroundExited { command, state, .. } => {
            format!("background command finished: {command} ({state})")
        }
        _ => return false,
    };
    if !app.session_recreating
        && app.chat_run_id.is_some()
        && context.and_then(|c| c.corr_id.run()) == app.chat_run_id.as_deref()
    {
        app.background.invalidate();
        if matches!(event, EventKind::BackgroundExited { state, .. } if state != "stopped") {
            app.background.wake_due = true;
        }
        live.with_target_transcript(&app.session_chat_target(), |transcript, _| {
            transcript.push_transcript_line(line)
        });
    }
    true
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::daemon_client::ChatContext;
    use crate::tui::{app::Target, screen_app};
    use gremlins::{events::EventKind, log_record::LogRecord};
    use ratatui::backend::TestBackend;

    fn fixture() -> (App, LiveArea<TestBackend>) {
        let mut app = App::new("test-project".to_owned());
        app.set_chat_run_id("home".into());
        app.selected_target = app.session_chat_target();
        let mut live = LiveArea::with_backend(TestBackend::new(100, 24), 100, 24);
        screen_app::sync_app_state(&mut live, &app);
        (app, live)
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

    fn commands() -> Value {
        json!({"run_id":"home", "commands":[
            {"id":"one", "state":"running", "duration_secs":1.25, "command":"sleep 10"},
            {"id":"two", "state":"exit 0", "duration_secs":2.5, "command":"done"},
            {"id":"three", "state":"running", "duration_secs":3.0, "command":"sleep 20"}
        ]})
    }

    fn notification(run: &str, exited: bool) -> (EventKind, ChatContext) {
        let event = if exited {
            json!({"type":"background_exited", "id":"one", "command":"sleep 10",
                "state":"exit 0", "duration_secs":1.25})
        } else {
            json!({"type":"background_started", "id":"one", "command":"sleep 10"})
        };
        let record = LogRecord::decode(
            &json!({"ts":0, "seq":1,
            "corr_id":format!("r:{run}"), "event":event})
            .to_string(),
        )
        .unwrap();
        let context = ChatContext::from_record(&record);
        (record.event, context)
    }

    #[test]
    fn startup_refresh_is_due_without_a_chat_run_and_deferred_during_recreation() {
        let mut app = App::new("test-project".to_owned());
        app.chat_run_id = None;
        app.session_recreating = true;
        assert!(take_refresh_request(&mut app).is_none());

        app.session_recreating = false;
        let (tag, request) = take_refresh_request(&mut app).unwrap();
        assert!(matches!(
            request,
            SessionRequest::Background { action, id: None } if action == "list"
        ));
        assert_eq!(tag["visible"], false);
        assert!(take_refresh_request(&mut app).is_none());
    }

    #[test]
    fn background_list_counts_only_running_and_silent_refresh_does_not_print() {
        let (mut app, mut live) = fixture();
        let (tag, _) = take_refresh_request(&mut app).unwrap();
        reply(&mut app, &mut live, &tag, Ok(commands()));
        assert_eq!(app.background.count(), 2);
        assert!(!rendered(&app, &mut live).contains("sleep 10"));
        let (tag, _) = build_request(&mut app, BackgroundCommand::ListRunning, true);
        reply(&mut app, &mut live, &tag, Ok(commands()));
        let text = rendered(&app, &mut live);
        assert!(text.contains("one  running  1.2s  sleep 10"), "{text}");
        assert!(text.contains("three  running  3.0s  sleep 20"), "{text}");
        assert!(!text.contains("two  exit 0  2.5s  done"), "{text}");
        assert!(text.contains("1 finished; /bg all lists them"), "{text}");
        assert_eq!(app.background.count(), 2);

        let (mut app, mut live) = fixture();
        let (tag, request) = build_request(&mut app, BackgroundCommand::ListAll, true);
        assert!(matches!(
            request,
            SessionRequest::Background { action, id: None } if action == "list"
        ));
        reply(&mut app, &mut live, &tag, Ok(commands()));
        let text = rendered(&app, &mut live);
        let one = text.find("one  running  1.2s  sleep 10").unwrap();
        let two = text.find("two  exit 0  2.5s  done").unwrap();
        let three = text.find("three  running  3.0s  sleep 20").unwrap();
        assert!(one < two && two < three, "{text}");
        assert!(!text.contains("finished; /bg all lists them"), "{text}");
        assert_eq!(app.background.count(), 2);

        let (mut app, mut live) = fixture();
        let (tag, _) = build_request(&mut app, BackgroundCommand::ListRunning, true);
        let mut finished = commands();
        for command in finished["commands"].as_array_mut().unwrap() {
            command["state"] = json!("exit 0");
        }
        reply(&mut app, &mut live, &tag, Ok(finished));
        let text = rendered(&app, &mut live);
        assert!(text.contains("no running background commands"), "{text}");
        assert!(text.contains("3 finished; /bg all lists them"), "{text}");
        assert!(!text.contains("no background commands"), "{text}");
        assert!(
            !text.contains("sleep 10") && !text.contains("done"),
            "{text}"
        );
        assert_eq!(app.background.count(), 0);

        let (tag, _) = build_request(&mut app, BackgroundCommand::ListRunning, true);
        reply(
            &mut app,
            &mut live,
            &tag,
            Ok(json!({"run_id":"home", "commands":[]})),
        );
        assert_eq!(app.background.count(), 0);
        assert!(rendered(&app, &mut live).contains("no background commands"));
    }

    #[test]
    fn background_older_list_cannot_overwrite_newer_count() {
        let (mut app, mut live) = fixture();
        let (older, _) = build_request(&mut app, BackgroundCommand::ListRunning, true);
        app.background.invalidate();
        let (newer, _) = take_refresh_request(&mut app).unwrap();
        reply(&mut app, &mut live, &newer, Ok(commands()));
        reply(
            &mut app,
            &mut live,
            &older,
            Ok(json!({"run_id":"home", "commands":[]})),
        );
        assert_eq!(app.background.count(), 2);
        assert!(rendered(&app, &mut live).contains("no background commands"));
    }

    #[test]
    fn background_output_errors_stop_and_events_belong_to_session_not_selection() {
        let (mut app, mut live) = fixture();
        let home = app.session_chat_target();
        let other = Target::from_run("other");
        live.select_conversation(&mut app, other.clone());
        let initial = take_refresh_request(&mut app).unwrap().0;
        reply(&mut app, &mut live, &initial, Ok(commands()));
        let (output, _) = build_request(&mut app, BackgroundCommand::Output("one".into()), true);
        reply(
            &mut app,
            &mut live,
            &output,
            Ok(json!({"run_id":"home", "output":"session-output"})),
        );
        reply(&mut app, &mut live, &output, Err("session-failure".into()));
        app.background.invalidate();
        let (silent, _) = take_refresh_request(&mut app).unwrap();
        reply(&mut app, &mut live, &silent, Err("silent-failure".into()));
        let (stop, _) = build_request(&mut app, BackgroundCommand::Stop("one".into()), true);
        reply(
            &mut app,
            &mut live,
            &stop,
            Ok(json!({"run_id":"home", "message":"session-stopped"})),
        );
        assert_eq!(app.background.count(), 2);
        let (kind, context) = notification("home", true);
        event(&mut app, &mut live, &kind, Some(&context));
        assert_eq!(app.selected_target, other);
        let text = rendered(&app, &mut live);
        assert!(
            !text.contains("session-output")
                && !text.contains("session-failure")
                && !text.contains("session-stopped")
                && !text.contains("background command finished:"),
            "{text}"
        );
        live.select_conversation(&mut app, home);
        let text = rendered(&app, &mut live);
        for expected in [
            "session-output",
            "error: session-failure",
            "session-stopped",
            "background command finished: sleep 10 (exit 0)",
        ] {
            assert!(text.contains(expected), "missing {expected}: {text}");
        }
        assert!(!text.contains("silent-failure"), "{text}");
    }
}
