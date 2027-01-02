use gremlins::skills::SkillInvocation;

#[derive(Clone, Copy, PartialEq, Eq)]
enum Applicability {
    Always,
    OutsideSelectedExecution,
    SelectedExecution,
}

pub(super) struct CommandForm {
    arguments: &'static str,
    pub(super) summary: &'static str,
    applicability: Applicability,
}

struct CommandDescription {
    name: &'static str,
    forms: &'static [CommandForm],
}

// Metadata only: parsing and operations remain in dispatch and the event loop.
macro_rules! command {
    ($name:literal, $(($arguments:literal, $summary:literal, $applicability:ident)),+ $(,)?) => {
        CommandDescription {
            name: $name,
            forms: &[$(CommandForm {
                arguments: $arguments,
                summary: $summary,
                applicability: Applicability::$applicability,
            }),+],
        }
    };
}

static COMMAND_DESCRIPTIONS: &[CommandDescription] = &[
    command!("ls", ("", "list gremlins", Always)),
    command!(
        "launch",
        ("<definition> [--key value ...]", "start a gremlin", Always)
    ),
    command!("info", ("<id>", "show gremlin info", Always)),
    command!(
        "artifact",
        ("<id> --list", "list a gremlin's artifact keys", Always),
        (
            "<id> <artifact://uri> [--json-path <path>]",
            "show artifact content",
            Always
        )
    ),
    command!(
        "bg",
        ("", "list this session's running background jobs", Always),
        ("all", "list finished background jobs too", Always),
        (
            "<id>",
            "show captured output (full ID or unique prefix)",
            Always
        ),
        ("stop <id>", "stop a background job", Always)
    ),
    command!("stop", ("<id>", "stop a gremlin", Always)),
    command!("resume", ("<id>", "resume a gremlin", Always)),
    command!(
        "log",
        (
            "<id>",
            "tail and follow unfiltered until the run ends (CLI: gremlins log ID --corr PREFIX)",
            Always
        )
    ),
    command!(
        "watch",
        (
            "",
            "one row per run; ↑/↓ move, Enter opens aggregate, Ctrl+W/Ctrl+O toggles tree/log",
            Always
        )
    ),
    command!(
        "model",
        ("", "show the TUI chat model", Always),
        ("<spec>", "set the TUI chat model", Always),
        ("clear", "clear the TUI chat model", Always)
    ),
    command!(
        "oneshot",
        ("<model> <message...>", "ask a model outside chat", Always)
    ),
    command!(
        "config",
        (
            "",
            "show this project's effective settings and the files read",
            Always
        )
    ),
    command!("skills", ("", "list available operator skills", Always)),
    command!(
        "skill",
        (
            "<name> [arguments]",
            "queue skill instructions and raw arguments for the next message",
            Always
        )
    ),
    command!(
        "compact",
        (
            "",
            "compact conversation history to reduce context usage",
            Always
        )
    ),
    command!(
        "chat",
        ("", "chat is always active (type directly)", Always)
    ),
    command!(
        "clear",
        ("", "restart only the selected session chat", Always)
    ),
    command!(
        "new",
        ("", "restart only the selected session chat", Always)
    ),
    command!("help", ("", "show this help", Always)),
    command!(
        "quit",
        (
            "",
            "outside a selected execution, exit the TUI",
            OutsideSelectedExecution
        ),
        (
            "",
            "resume the selected execution autonomously.",
            SelectedExecution
        ),
        (
            "<reason>",
            "bail the selected execution with a reason.",
            SelectedExecution
        )
    ),
    command!(
        "continue",
        (
            "",
            "single-step the selected execution (one turn).",
            SelectedExecution
        )
    ),
    command!(
        "pause",
        ("", "pause the selected execution.", SelectedExecution)
    ),
    command!(
        "step",
        (
            "",
            "single-step the selected execution (one turn).",
            SelectedExecution
        )
    ),
    command!(
        "resume-execution",
        (
            "",
            "resume the selected execution autonomously (bare command only).",
            SelectedExecution
        )
    ),
    command!(
        "bail",
        ("<reason>", "alias for /quit <reason>.", SelectedExecution)
    ),
];

/// Reserved builtin names, without a leading slash, including selected controls.
pub(super) fn builtin_names<'a>() -> impl Iterator<Item = &'a str> {
    COMMAND_DESCRIPTIONS.iter().map(|command| command.name)
}

impl CommandForm {
    pub(super) fn applies(&self, controllable: bool) -> bool {
        match self.applicability {
            Applicability::Always => true,
            Applicability::OutsideSelectedExecution => !controllable,
            Applicability::SelectedExecution => controllable,
        }
    }

    pub(super) fn invocation_text(&self, name: &str) -> String {
        if self.arguments.is_empty() {
            format!("/{name}")
        } else {
            format!("/{name} {}", self.arguments)
        }
    }
}

pub(super) fn command_forms(name: &str) -> Option<&'static [CommandForm]> {
    COMMAND_DESCRIPTIONS
        .iter()
        .find(|command| command.name == name)
        .map(|command| command.forms)
}

/// All documented forms, without an input echo (including context-specific forms).
pub(super) fn usage_lines(name: &str) -> Vec<String> {
    command_forms(name)
        .into_iter()
        .flatten()
        .map(|form| format!("usage: {}", form.invocation_text(name)))
        .collect()
}

fn usage_error(name: &str) -> CommandResult {
    let mut lines = vec![format!("> /{name}")];
    lines.extend(usage_lines(name));
    CommandResult::Lines(lines)
}

#[derive(Debug)]
pub enum StoreQuery {
    List,
    Info { id: String },
}

#[derive(Debug)]
pub enum BackgroundCommand {
    ListRunning,
    ListAll,
    Output(String),
    Stop(String),
}

/// Result of executing a slash command.
#[derive(Debug)]
pub enum CommandResult {
    /// Lines to append to the output buffer.
    Lines(Vec<String>),
    /// Clear output + input and restart the chat agent (a fresh session).
    RestartChat,
    /// Exit the TUI.
    Quit,
    /// Send a JSON op over the socket (handled by the event loop).
    SocketOp {
        op: String,
        payload: serde_json::Value,
    },
    /// Query local persisted state (handled by the event loop).
    StoreQuery(StoreQuery),
    /// Follow a run log directly from its persisted state.
    FollowLog { id: String },
    /// Enter the full-screen gremlins watch table.
    ShowRuns,
    /// Send a named skill's instructions with the next operator message.
    ActivateSkill(SkillInvocation),
    /// Immediately submit a named skill with its raw arguments.
    RunSkill(SkillInvocation),
    /// List discovered skills grouped by source.
    ListSkills,
    /// Manage Bash and Task background jobs in the current chat session.
    Background(BackgroundCommand),
}

pub(super) fn skill_invocation(rest: &str) -> Option<SkillInvocation> {
    let rest = rest.trim_start();
    let mut quote = None;
    let mut escaped = false;
    let mut end = rest.len();
    for (index, ch) in rest.char_indices() {
        if escaped {
            escaped = false;
        } else if ch == '\\' && quote != Some('\'') {
            escaped = true;
        } else if quote == Some(ch) {
            quote = None;
        } else if quote.is_none() {
            if ch == '\'' || ch == '"' {
                quote = Some(ch);
            } else if ch.is_whitespace() {
                end = index;
                break;
            }
        }
    }
    if let Some(parts) = shlex::split(&rest[..end]) {
        if let [name] = parts.as_slice() {
            if !name.is_empty() {
                return Some(SkillInvocation {
                    name: name.clone(),
                    arguments: rest[end..].trim_start().to_string(),
                });
            }
        }
    }
    None
}

fn skill_command(rest: &str) -> CommandResult {
    if let Some(invocation) = skill_invocation(rest) {
        return CommandResult::ActivateSkill(invocation);
    }
    usage_error("skill")
}

fn oneshot_command(arguments: &str) -> CommandResult {
    let Some((model, message)) = arguments.split_once(char::is_whitespace) else {
        return usage_error("oneshot");
    };
    let message = message.trim();
    if message.is_empty() {
        return usage_error("oneshot");
    }
    CommandResult::SocketOp {
        op: "oneshot".to_owned(),
        payload: serde_json::json!({"model": model, "message": message}),
    }
}

/// Parse slash-command `input` and dispatch.
///
/// Returns `None` when the input is not a slash command (plain text).
pub fn dispatch(input: &str) -> Option<CommandResult> {
    let trimmed = input.trim();
    if !trimmed.starts_with('/') {
        return None;
    }

    let raw_body = &input.trim_start()[1..];
    let invocation = skill_invocation(raw_body);
    if let Some(invocation) = invocation.as_ref() {
        if invocation.name == "oneshot" {
            return Some(oneshot_command(&invocation.arguments));
        }
        if !builtin_names().any(|name| name == invocation.name) {
            return Some(CommandResult::RunSkill(invocation.clone()));
        }
    }

    let body = &trimmed[1..]; // strip the leading '/'
                              // Split with shlex to preserve quoted arguments containing spaces.
    let parts =
        shlex::split(body).unwrap_or_else(|| body.split_whitespace().map(String::from).collect());
    let cmd = invocation
        .as_ref()
        .map(|invocation| invocation.name.as_str())
        .unwrap_or("");
    let args: Vec<&str> = parts.iter().skip(1).map(|s| s.as_str()).collect();

    match cmd {
        "chat" => Some(CommandResult::Lines(vec![
            "chat is always active — type your message directly".to_string(),
        ])),
        "clear" => Some(CommandResult::RestartChat),
        "new" => Some(CommandResult::RestartChat),
        "quit" => Some(CommandResult::Quit),
        "help" => Some(CommandResult::Lines(help_text())),
        "ls" => Some(CommandResult::StoreQuery(StoreQuery::List)),
        "bg" => Some(match args.as_slice() {
            [] => CommandResult::Background(BackgroundCommand::ListRunning),
            ["all"] => CommandResult::Background(BackgroundCommand::ListAll),
            [id] if !id.trim().is_empty() && !matches!(*id, "stop" | "all") => {
                CommandResult::Background(BackgroundCommand::Output((*id).to_string()))
            }
            ["stop", id] if !id.trim().is_empty() => {
                CommandResult::Background(BackgroundCommand::Stop((*id).to_string()))
            }
            _ => usage_error("bg"),
        }),
        "launch" => {
            let definition = args.first().copied().unwrap_or("");
            if definition.is_empty() {
                return Some(usage_error("launch"));
            }

            let raw_args: Vec<String> = args[1..].iter().map(|s| s.to_string()).collect();
            if let Err(e) = validate_launch_args(&raw_args) {
                let CommandResult::Lines(mut lines) = usage_error("launch") else {
                    unreachable!()
                };
                lines.push(e);
                return Some(CommandResult::Lines(lines));
            }

            Some(CommandResult::SocketOp {
                op: "launch".to_string(),
                payload: serde_json::json!({
                    "op": "launch",
                    "definition": definition,
                    "args": raw_args,
                }),
            })
        }
        "info" => {
            let id = args.first().copied().unwrap_or("");
            if id.is_empty() {
                return Some(usage_error("info"));
            }
            Some(CommandResult::StoreQuery(StoreQuery::Info {
                id: id.to_string(),
            }))
        }
        "artifact" => {
            let id = args.first().copied().unwrap_or("");
            if id.is_empty() {
                return Some(usage_error("artifact"));
            }

            let rest = &args[1..];
            if rest.first().copied() == Some("--list") {
                if rest.len() > 1 {
                    return Some(usage_error("artifact"));
                }
                return Some(CommandResult::SocketOp {
                    op: "artifact".to_string(),
                    payload: serde_json::json!({"op": "artifact", "id": id, "list": true}),
                });
            }

            let Some(artifact) = rest.first().copied() else {
                return Some(usage_error("artifact"));
            };

            // Parse an optional --json-path <path> tail.
            let mut json_path: Option<String> = None;
            let mut tail = &rest[1..];
            while let Some((flag, rest_after)) = tail.split_first() {
                match *flag {
                    "--json-path" => {
                        let Some(value) = rest_after.first() else {
                            return Some(usage_error("artifact"));
                        };
                        json_path = Some((*value).to_string());
                        tail = &rest_after[1..];
                    }
                    _ => {
                        return Some(usage_error("artifact"));
                    }
                }
            }

            let mut payload = serde_json::json!({"op": "artifact", "id": id, "artifact": artifact});
            if let Some(jp) = json_path {
                payload["json_path"] = serde_json::Value::String(jp);
            }
            Some(CommandResult::SocketOp {
                op: "artifact".to_string(),
                payload,
            })
        }
        "stop" => {
            let id = args.first().copied().unwrap_or("");
            if id.is_empty() {
                return Some(usage_error("stop"));
            }
            Some(CommandResult::SocketOp {
                op: "stop".to_string(),
                payload: serde_json::json!({"op": "stop", "id": id}),
            })
        }
        "resume" => {
            let id = args.first().copied().unwrap_or("");
            if id.is_empty() {
                return Some(usage_error("resume"));
            }
            Some(CommandResult::SocketOp {
                op: "resume".to_string(),
                payload: serde_json::json!({"op": "resume", "id": id}),
            })
        }
        "log" => {
            let id = args.first().copied().unwrap_or("");
            if id.is_empty() {
                return Some(usage_error("log"));
            }
            Some(CommandResult::FollowLog { id: id.to_owned() })
        }
        "watch" => {
            if args.is_empty() {
                Some(CommandResult::ShowRuns)
            } else {
                Some(usage_error("watch"))
            }
        }
        "config" => Some(CommandResult::SocketOp {
            op: "config".to_string(),
            payload: serde_json::json!({"op": "config"}),
        }),
        "model" => {
            if args.is_empty() {
                return Some(CommandResult::SocketOp {
                    op: "model".to_string(),
                    payload: serde_json::json!({"op": "model"}),
                });
            }
            if args.len() == 1 && args[0] == "clear" {
                return Some(CommandResult::SocketOp {
                    op: "model".to_string(),
                    payload: serde_json::json!({"op": "model", "clear": true}),
                });
            }
            let spec = args.join(" ");
            Some(CommandResult::SocketOp {
                op: "model".to_string(),
                payload: serde_json::json!({"op": "model", "model": spec}),
            })
        }
        "skill" => Some(skill_command(&invocation.as_ref().unwrap().arguments)),
        "skills" => Some(CommandResult::ListSkills),
        "compact" => Some(CommandResult::SocketOp {
            op: "compact".to_string(),
            payload: serde_json::json!({"op": "compact"}),
        }),
        _ => Some(CommandResult::Lines(vec![format!(
            "unknown command: /{cmd} — type /help for available commands"
        )])),
    }
}

/// Validate `--key value` pairs using the same syntax as the CLI `launch`
/// subcommand. The daemon performs full validation against the definition's
/// bootstrap sources; this only catches malformed argument syntax locally.
fn validate_launch_args(raw: &[String]) -> Result<(), String> {
    let mut i = 0;
    while i < raw.len() {
        let key = raw[i]
            .strip_prefix("--")
            .ok_or_else(|| format!("expected --key value, got {}", raw[i]))?;
        if key.is_empty() {
            return Err("-- with no key name".to_string());
        }
        i += 1;
        if i < raw.len() && !raw[i].starts_with("--") {
            i += 1;
        } else {
            return Err(format!(
                "--{key} requires a value (found {})",
                if i < raw.len() {
                    &raw[i]
                } else {
                    "end of arguments"
                }
            ));
        }
    }
    Ok(())
}

fn append_command_help(lines: &mut Vec<String>, applicability: Applicability) {
    for command in COMMAND_DESCRIPTIONS {
        for form in command.forms {
            if form.applicability == applicability {
                lines.push(format!(
                    "  {} — {}",
                    form.invocation_text(command.name),
                    form.summary
                ));
            }
        }
    }
}

fn help_text() -> Vec<String> {
    let mut lines = vec!["available commands:".to_string()];
    append_command_help(&mut lines, Applicability::Always);
    append_command_help(&mut lines, Applicability::OutsideSelectedExecution);
    lines.extend([
        "  /<skill> [arguments] — send a message and run a skill right away; builtins always win".to_string(),
        "selected conversation:".to_string(),
        "  Watch Enter is the only selection path: overview opens a run aggregate; tree selects exact invocations without pausing.".to_string(),
        "  Bus selection does not pause or open input; an exact agent invocation enables the composer.".to_string(),
        "  Native input binds lazily on submission; receipts report delivery separately from bus output.".to_string(),
        "  Ordinary text corrects the exact agent execution; exec stages are read-only.".to_string(),
    ]);
    append_command_help(&mut lines, Applicability::SelectedExecution);
    lines.extend([
        "  Explicit run controls: /stop <id>, /resume <id> (watch: s/r).".to_string(),
        "".to_string(),
        "compaction.chat-threshold-tokens controls chat and all its subagents (default: 150000).".to_string(),
        "  compaction.threshold-tokens controls pipelines (default: 150000); the two keys are independent.".to_string(),
        "  project settings override user settings per key; omit to inherit, set either key to 0 to disable that scope.".to_string(),
        "  GREMLINS_COMPACTION_THRESHOLD_TOKENS overrides either scope; 0 disables automatic compaction.".to_string(),
        "  /config shows the chat file setting with its default, not an environment override.".to_string(),
        "keybindings:".to_string(),
        "  Ctrl+C           — active session chat: soft interrupt, repeat within 1s hard cancels; otherwise repeat to exit".to_string(),
        "  Ctrl+D (empty)   — exit".to_string(),
        "  Ctrl+L           — redraw screen".to_string(),
        "  Ctrl+W           — enter the watch screen; in /watch: toggle the selected gremlin's live log"
            .to_string(),
        "  Ctrl+O           — in /watch: open or close the selected gremlin's live log"
            .to_string(),
        "  j/k/Up/Down      — in /watch: move the gremlin selection".to_string(),
        "  H/M/L            — Watch only: highlight the first/upper-middle/last visible run or tree row".to_string(),
        "  ?                — Watch only: toggle the legend (closed on each entry)".to_string(),
        "  Enter            — start an idle session chat turn, or send a correction to the selected execution".to_string(),
        "  Esc              — dismiss a correction draft without interrupting its turn".to_string(),
        "  Enter             — in /watch: observe the selected gremlin's chat without pausing"
            .to_string(),
        "  s                 — in /watch: stop the selected gremlin".to_string(),
        "  r                 — in /watch: resume the selected gremlin".to_string(),
        "  Esc              — in /watch: close the live log first, then return to chat; otherwise dismiss draft"
            .to_string(),
        "  Ctrl+G           — open external editor".to_string(),
        "  Tab              — complete command and skill names or filepaths (Shift+Tab cycles back)".to_string(),
        "  /                — show matching commands and skills with arguments and descriptions".to_string(),
        "  Selected command hints remain visible while typing arguments; unavailable forms are dimmed.".to_string(),
        "  Esc              — hide hints without changing the draft or interrupting; hidden until the first word changes".to_string(),
        "".to_string(),
        "scrolling: use terminal scrollback / tmux copy mode".to_string(),
    ]);
    lines
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn log_starts_local_follow() {
        assert!(matches!(
            dispatch("/log run-123"),
            Some(CommandResult::FollowLog { id }) if id == "run-123"
        ));
    }

    #[test]
    fn background_dispatches_only_planned_forms() {
        assert!(matches!(
            dispatch("/bg"),
            Some(CommandResult::Background(BackgroundCommand::ListRunning))
        ));
        assert!(matches!(
            dispatch("/bg all"),
            Some(CommandResult::Background(BackgroundCommand::ListAll))
        ));
        assert!(matches!(
            dispatch("/bg abc-12"),
            Some(CommandResult::Background(BackgroundCommand::Output(id))) if id == "abc-12"
        ));
        assert!(matches!(
            dispatch("/bg stop abc-12"),
            Some(CommandResult::Background(BackgroundCommand::Stop(id))) if id == "abc-12"
        ));
        assert!(!matches!(
            dispatch("/bg stop"),
            Some(CommandResult::Background(_))
        ));
    }

    #[test]
    fn oneshot_dispatch_preserves_raw_message_and_requires_both_arguments() {
        for (input, expected) in [
            (
                " /oneshot\txai/grok-4.7   what's  \"going on\"? \\path\nnext line  ",
                Some("what's  \"going on\"? \\path\nnext line"),
            ),
            ("/oneshot", None),
            ("/oneshot xai/grok-4.7  \n", None),
        ] {
            match (dispatch(input), expected) {
                (Some(CommandResult::SocketOp { op, payload }), Some(message)) => {
                    assert_eq!(op, "oneshot");
                    assert_eq!(
                        payload,
                        serde_json::json!({"model": "xai/grok-4.7", "message": message})
                    );
                }
                (Some(CommandResult::Lines(lines)), None) => {
                    assert_eq!(
                        lines,
                        ["> /oneshot", "usage: /oneshot <model> <message...>"]
                    );
                }
                (actual, _) => panic!("unexpected result for {input:?}: {actual:?}"),
            }
        }
    }

    #[test]
    fn config_dispatches_and_ignores_arguments() {
        for input in ["/config", "/config ignored --args"] {
            assert!(matches!(
                dispatch(input),
                Some(CommandResult::SocketOp { op, .. }) if op == "config"
            ));
        }
    }

    #[test]
    fn ls_builds_local_store_query() {
        assert!(matches!(
            dispatch("/ls"),
            Some(CommandResult::StoreQuery(StoreQuery::List))
        ));
    }

    #[test]
    fn info_with_id_builds_local_store_query() {
        assert!(matches!(
            dispatch("/info gr-x"),
            Some(CommandResult::StoreQuery(StoreQuery::Info { id })) if id == "gr-x"
        ));
    }

    #[test]
    fn info_without_id_prints_usage() {
        match dispatch("/info") {
            Some(CommandResult::Lines(lines)) => {
                assert_eq!(lines, vec!["> /info", "usage: /info <id>"]);
            }
            other => panic!("expected usage lines, got {other:?}"),
        }
    }

    #[test]
    fn help_places_quit_forms_in_their_applicable_sections() {
        let text = help_text().join("\n");
        let (general, selected) = text.split_once("selected conversation:").unwrap();
        let quit_lines = |section: &str| -> Vec<String> {
            section
                .lines()
                .filter(|line| line.trim_start().starts_with("/quit"))
                .map(|line| line.split_whitespace().collect::<Vec<_>>().join(" "))
                .collect()
        };
        assert_eq!(
            quit_lines(general),
            vec!["/quit — outside a selected execution, exit the TUI",]
        );
        assert_eq!(
            quit_lines(selected),
            vec![
                "/quit — resume the selected execution autonomously.",
                "/quit <reason> — bail the selected execution with a reason.",
            ]
        );
    }

    #[test]
    fn help_text_editor_hint_describes_real_external_editor() {
        let text = help_text().join("\n");
        assert!(text.contains("Ctrl+G") && text.contains("external editor"));
    }

    #[test]
    fn help_describes_bus_selection_and_lazy_input() {
        let text = help_text().join("\n");
        for expected in [
            "exact agent invocation enables the composer",
            "binds lazily",
            "receipts",
            "Watch Enter is the only selection path",
        ] {
            assert!(text.contains(expected), "missing {expected}");
        }
    }

    fn artifact_socket_op(input: &str) -> Option<(String, serde_json::Value)> {
        match dispatch(input) {
            Some(CommandResult::SocketOp { op, payload }) => Some((op, payload)),
            _ => None,
        }
    }

    fn artifact_usage_lines(input: &str) -> Vec<String> {
        match dispatch(input) {
            Some(CommandResult::Lines(lines)) => lines,
            _ => Vec::new(),
        }
    }

    #[test]
    fn artifact_requires_an_id() {
        let lines = artifact_usage_lines("/artifact");
        assert!(lines
            .iter()
            .any(|l| l.contains("usage: /artifact <id> --list")));
    }

    #[test]
    fn artifact_list_rejects_trailing_arguments() {
        let lines = artifact_usage_lines("/artifact gr-1 --list extra");
        assert!(lines
            .iter()
            .any(|l| l.contains("usage: /artifact <id> --list")));
        assert!(artifact_socket_op("/artifact gr-1 --list extra").is_none());
    }

    #[test]
    fn artifact_list_builds_list_payload() {
        let (op, payload) = artifact_socket_op("/artifact gr-1 --list").expect("socket op");
        assert_eq!(op, "artifact");
        assert_eq!(
            payload,
            serde_json::json!({ "op": "artifact", "id": "gr-1", "list": true })
        );
    }

    #[test]
    fn artifact_requires_a_uri() {
        let lines = artifact_usage_lines("/artifact gr-1");
        assert!(lines
            .iter()
            .any(|l| l.contains("usage: /artifact <id> <artifact://uri>")));
    }

    #[test]
    fn artifact_content_builds_payload() {
        let (op, payload) = artifact_socket_op("/artifact gr-1 artifact://out").expect("socket op");
        assert_eq!(op, "artifact");
        assert_eq!(
            payload,
            serde_json::json!({ "op": "artifact", "id": "gr-1", "artifact": "artifact://out" })
        );
    }

    #[test]
    fn artifact_content_accepts_json_path() {
        let (_, payload) =
            artifact_socket_op("/artifact gr-1 artifact://out --json-path a.b").expect("socket op");
        assert_eq!(
            payload,
            serde_json::json!({ "op": "artifact", "id": "gr-1", "artifact": "artifact://out", "json_path": "a.b" })
        );
    }

    #[test]
    fn artifact_json_path_requires_a_value() {
        let lines = artifact_usage_lines("/artifact gr-1 artifact://out --json-path");
        assert!(lines
            .iter()
            .any(|l| l.contains("usage: /artifact <id> <artifact://uri> [--json-path <path>]")));
    }

    #[test]
    fn artifact_rejects_unknown_tail_flags() {
        let lines = artifact_usage_lines("/artifact gr-1 artifact://out --bogus");
        assert!(lines
            .iter()
            .any(|l| l.contains("usage: /artifact <id> <artifact://uri> [--json-path <path>]")));
    }

    #[test]
    fn watch_without_id_enters_runs_screen() {
        assert!(matches!(dispatch("/watch"), Some(CommandResult::ShowRuns)));
    }

    #[test]
    fn watch_with_id_prints_usage_instead_of_opening_a_viewer() {
        let lines = match dispatch("/watch gr-1") {
            Some(CommandResult::Lines(lines)) => lines,
            _ => panic!("expected usage lines"),
        };
        assert_eq!(lines, vec!["> /watch", "usage: /watch"]);
    }

    #[test]
    fn model_without_args_builds_show_socket_op() {
        match dispatch("/model") {
            Some(CommandResult::SocketOp { op, payload }) => {
                assert_eq!(op, "model");
                assert_eq!(payload, serde_json::json!({ "op": "model" }));
            }
            other => panic!("expected a model socket op, got {other:?}"),
        }
    }

    #[test]
    fn model_with_spec_builds_set_socket_op() {
        match dispatch("/model openai/gpt-4o") {
            Some(CommandResult::SocketOp { op, payload }) => {
                assert_eq!(op, "model");
                assert_eq!(
                    payload,
                    serde_json::json!({ "op": "model", "model": "openai/gpt-4o" })
                );
            }
            other => panic!("expected a model socket op, got {other:?}"),
        }
    }

    #[test]
    fn model_clear_builds_clear_socket_op() {
        match dispatch("/model clear") {
            Some(CommandResult::SocketOp { op, payload }) => {
                assert_eq!(op, "model");
                assert_eq!(payload, serde_json::json!({ "op": "model", "clear": true }));
            }
            other => panic!("expected a model socket op, got {other:?}"),
        }
    }
}
