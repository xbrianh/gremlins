use std::collections::HashMap;
use std::path::PathBuf;
use std::process::Stdio;
use std::sync::{Arc, Mutex, OnceLock};
use std::time::Duration;

use async_trait::async_trait;
use regex::Regex;
use tokio::io::{AsyncBufRead, AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::process::{Child, Command};

use rig_core::driver::DynModel;
use rig_core::operation::Completion;

use crate::clients::backend::{Backend, ClientError, RunParams};
use crate::clients::interactive::InteractiveSession;
use crate::clients::params::ResolvedParams;
use crate::clients::protocol::CompletedRun;
use crate::clients::stream_json::{self, StreamState};
use crate::events::{EventContext, EventKind, EventRoute, LogLevel};

#[cfg(all(test, unix))]
mod stdin_tests {
    use super::*;

    #[tokio::test]
    async fn closed_stdin_preserves_command_exit_status() {
        let backend = CmdBackend::new("sh").unwrap();
        // Exceed the pipe capacity so an early exit reliably interrupts the write.
        let prompt = "x".repeat(1024 * 1024);
        for code in [0, 7] {
            let argv = vec!["sh".into(), "-c".into(), format!("exit {code}")];
            let mut child = backend.spawn(&argv, &prompt, None, None).await.unwrap();
            assert_eq!(child.wait().await.unwrap().code(), Some(code));
        }
    }
}

#[cfg(test)]
mod attribution_tests {
    use super::*;
    #[cfg(unix)]
    use crate::events::{CorrId, ReceiverHalf, Recv};

    #[cfg(unix)]
    fn scripted_backend(script: &str) -> (tempfile::TempDir, CmdBackend) {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("agent.sh");
        std::fs::write(&path, script).unwrap();
        let backend = CmdBackend::new(&format!(
            "sh -c 'sh \"$0\"' '{}' --output-format stream-json",
            path.display()
        ))
        .unwrap();
        (dir, backend)
    }

    #[cfg(unix)]
    async fn next_log(events: &mut ReceiverHalf<EventKind>, route: &EventRoute) -> String {
        let event = match tokio::time::timeout(Duration::from_secs(5), events.recv())
            .await
            .expect("cmd log was not emitted")
        {
            Recv::Event(event) => event,
            other => panic!("expected event, got {other:?}"),
        };
        assert_eq!(event.corr_id(), &route.corr_id);
        assert_eq!(event.context(), &route.context);
        match event.kind() {
            EventKind::LogLine { line, .. } => line.clone(),
            other => panic!("expected cmd log, got {other:?}"),
        }
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn nonpipeline_logs_keep_supplied_route_in_actual_envelopes() {
        use crate::clients::interactive::InteractiveSessionFactory;

        let run_id = "cmd.nonpipeline-route";
        let (_subscription, mut events) = crate::events::subscribe_run(run_id);
        let (dir, backend) = scripted_backend(
            r#"cat >/dev/null
printf '%s\n' '{"type":"system","subtype":"init","session_id":"unused-session","model":"fake","cwd":"/tmp"}'
printf '%s\n' '{"type":"result","subtype":"success","result":"done","cost_usd":0.5}'
"#,
        );
        let (mut factory, _handle) = InteractiveSessionFactory::for_chat();
        let session = factory.next_session_with_commands(false, None).unwrap();
        let route = CorrId::new()
            .with_run(run_id)
            .with_stage("implement")
            .with_stage_run_id("cmd-invocation")
            .with_attempt(2);
        assert_ne!(route.stage_run_id(), session.snapshot().stage_run_id());
        let mut params = RunParams::empty(route.clone());
        params.gremlin_id = Some(run_id.into());
        // Attribution must use the command name, not a requested API model.
        params.model = Some("requested-model".into());
        let artifacts = dir.path().join("artifacts");
        std::fs::create_dir(&artifacts).unwrap();
        params.cwd = Some(dir.path().to_path_buf());
        params.artifact_dir = Some(artifacts.clone());
        let route = EventRoute::new(
            route,
            EventContext {
                model: Some("sh".into()),
                task_kind: None,
            },
        );
        let completed = backend.run(params, session).await.unwrap();
        assert_eq!(completed.cost_usd, Some(0.5));
        assert!(next_log(&mut events, &route).await.contains("using client"));
        assert!(next_log(&mut events, &route).await.contains("cost=0.5"));
        fn assert_no_stream_dumps(directory: &std::path::Path) {
            for entry in std::fs::read_dir(directory).unwrap() {
                let path = entry.unwrap().path();
                if path.is_dir() {
                    assert_no_stream_dumps(&path);
                } else {
                    let name = path.file_name().unwrap().to_string_lossy();
                    assert!(
                        !(name.ends_with(".jsonl")
                            && (name.starts_with("stream-") || name.contains(".task."))),
                        "unexpected stream dump: {}",
                        path.display()
                    );
                }
            }
        }
        assert_no_stream_dumps(dir.path());
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn stream_logs_preserve_severity_and_emit_once() {
        use crate::clients::interactive::InteractiveSessionFactory;

        let run_id = "cmd.stream-severity";
        let (_subscription, mut events) = crate::events::subscribe_run(run_id);
        let (_dir, backend) = scripted_backend(
            r#"cat >/dev/null
printf '%s\n' '{"type":"user","message":{"content":[{"type":"tool_result","is_error":true,"content":"failed"},{"type":"tool_result","content":"ok"}]}}'
"#,
        );
        let (mut factory, _handle) = InteractiveSessionFactory::for_chat();
        let session = factory.next_session_with_commands(false, None).unwrap();
        let mut params = RunParams::empty(CorrId::new().with_run(run_id));
        params.gremlin_id = Some(run_id.into());

        backend.run(params, session).await.unwrap();

        for (expected_level, expected_line) in [
            (LogLevel::Warn, "result ERROR: failed"),
            (LogLevel::Info, "result: ok"),
        ] {
            let event = match tokio::time::timeout(Duration::from_secs(5), events.recv())
                .await
                .unwrap()
            {
                Recv::Event(event) => event,
                other => panic!("expected event, got {other:?}"),
            };
            match event.kind() {
                EventKind::LogLine { level, line } => {
                    assert_eq!(*level, expected_level);
                    assert_eq!(line, expected_line);
                }
                other => panic!("expected cmd log, got {other:?}"),
            }
        }
        assert!(
            tokio::time::timeout(Duration::from_millis(50), events.recv())
                .await
                .is_err(),
            "each formatted stream line must produce only one run event"
        );
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn stage_label_is_not_prefixed_to_cmd_logs() {
        use crate::clients::interactive::InteractiveSessionFactory;

        let run_id = "cmd.no-label-prefix";
        let (_subscription, mut events) = crate::events::subscribe_run(run_id);
        let (_dir, backend) = scripted_backend(
            r#"cat >/dev/null
printf '%s\n' '{"type":"assistant","message":{"content":[{"type":"text","text":"hello"}]}}'
"#,
        );
        let (mut factory, _handle) = InteractiveSessionFactory::for_chat();
        let session = factory.next_session_with_commands(false, None).unwrap();
        let corr_id = CorrId::new()
            .with_run(run_id)
            .with_stage("implement")
            .with_stage_run_id("cmd-labeled-invocation")
            .with_attempt(1);
        let mut params = RunParams::empty(corr_id.clone());
        params.gremlin_id = Some(run_id.into());
        params.label = "implement".into();
        let route = EventRoute::new(
            corr_id,
            EventContext {
                model: Some("sh".into()),
                task_kind: None,
            },
        );

        backend.run(params, session).await.unwrap();

        assert_eq!(next_log(&mut events, &route).await, "text: hello");
    }
}

#[cfg(test)]
mod line_reader_tests {
    use super::*;

    #[tokio::test]
    async fn lines_and_eof() {
        for (input, expected) in [
            ("", vec![]),
            ("first\r\n\nlast", vec!["first", "", "last"]),
            ("terminated\n", vec!["terminated"]),
        ] {
            let mut lines = Vec::new();
            let timed_out =
                read_lines_with_idle_timeout(BufReader::new(input.as_bytes()), 1.0, |line| {
                    lines.push(line);
                })
                .await
                .unwrap();
            assert!(!timed_out);
            assert_eq!(lines, expected);
        }
    }

    #[tokio::test]
    async fn idle_timeout_keeps_completed_callbacks_only() {
        let (mut writer, reader) = tokio::io::duplex(64);
        writer.write_all(b"complete\npartial").await.unwrap();
        let mut lines = Vec::new();
        let timed_out = read_lines_with_idle_timeout(BufReader::new(reader), 0.02, |line| {
            lines.push(line);
        })
        .await
        .unwrap();
        assert!(timed_out);
        assert_eq!(lines, ["complete"]);
        drop(writer);
    }

    #[tokio::test(start_paused = true)]
    async fn timeout_resets_after_each_line() {
        let (mut writer, reader) = tokio::io::duplex(64);
        let writing = tokio::spawn(async move {
            for _ in 0..10 {
                tokio::time::sleep(Duration::from_millis(30)).await;
                writer.write_all(b"line\n").await.unwrap();
            }
        });
        let mut count = 0;
        let timed_out = read_lines_with_idle_timeout(BufReader::new(reader), 0.2, |line| {
            assert_eq!(line, "line");
            count += 1;
        })
        .await
        .unwrap();
        writing.await.unwrap();
        assert!(!timed_out);
        assert_eq!(count, 10);
    }

    #[tokio::test]
    async fn read_error_preserves_prior_callbacks() {
        let mut lines = Vec::new();
        let error =
            read_lines_with_idle_timeout(BufReader::new(&b"valid\n\xff\n"[..]), 1.0, |line| {
                lines.push(line);
            })
            .await
            .unwrap_err();
        assert_eq!(lines, ["valid"]);
        match error {
            ClientError::Runtime { message } => assert!(message.starts_with("read error: ")),
            other => panic!("expected read error, got {other:?}"),
        }
    }
}

/// Read complete lines until EOF or an idle timeout, resetting the timeout per line.
async fn read_lines_with_idle_timeout(
    reader: impl AsyncBufRead + Unpin,
    idle_timeout: f64,
    mut on_line: impl FnMut(String),
) -> Result<bool, ClientError> {
    let mut lines = reader.lines();
    loop {
        match tokio::time::timeout(Duration::from_secs_f64(idle_timeout), lines.next_line()).await {
            Ok(Ok(Some(line))) => on_line(line),
            Ok(Ok(None)) => return Ok(false),
            Ok(Err(e)) => {
                return Err(ClientError::Runtime {
                    message: format!("read error: {e}"),
                });
            }
            Err(_) => return Ok(true),
        }
    }
}

fn footer_re() -> &'static Regex {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| Regex::new(r"\n*⏺ Cost:.*$").expect("invalid footer regex"))
}

pub struct CmdBackend {
    command: Vec<String>,
    stream_json: bool,
    footer_re: Option<Regex>,
    pids: Mutex<HashMap<String, Vec<u32>>>,
}

#[derive(Debug, Clone)]
struct CmdContext {
    model: Option<String>,
    cwd: Option<PathBuf>,
    idle_timeout: f64,
    extra_env: Option<HashMap<String, String>>,
    artifact_dir: Option<PathBuf>,
    gremlin_id: String,
    route: EventRoute,
}

impl CmdBackend {
    /// Registry-compatible builder. `native_block` and `extra_params` are
    /// ignored — a command backend's model *is* the shell command.
    pub fn build(
        model: &str,
        _native_block: &HashMap<String, Vec<String>>,
        _extra_params: &indexmap::IndexMap<String, String>,
    ) -> Result<Arc<dyn Backend>, String> {
        Ok(Arc::new(Self::new(model)?))
    }

    pub fn new(command: &str) -> Result<Self, String> {
        let args =
            shlex::split(command).ok_or_else(|| format!("failed to parse command: {command}"))?;
        if args.is_empty() {
            return Err("empty command".into());
        }

        let stream_json = args
            .windows(2)
            .any(|pair| pair[0] == "--output-format" && pair[1] == "stream-json")
            || args.iter().any(|a| a == "--output-format=stream-json");

        let footer_re = if args.first().is_some_and(|a| a.contains("copilot")) {
            Some(footer_re().clone())
        } else {
            None
        };

        Ok(CmdBackend {
            command: args,
            stream_json,
            footer_re,
            pids: Mutex::new(HashMap::new()),
        })
    }

    fn track_pid(&self, gremlin_id: &str, pid: u32) {
        if let Ok(mut pids) = self.pids.lock() {
            pids.entry(gremlin_id.to_string()).or_default().push(pid);
        }
    }

    fn untrack_pid(&self, gremlin_id: &str, pid: u32) {
        if let Ok(mut pids) = self.pids.lock() {
            if let Some(vec) = pids.get_mut(gremlin_id) {
                vec.retain(|p| *p != pid);
                if vec.is_empty() {
                    pids.remove(gremlin_id);
                }
            }
        }
    }

    fn build_argv(&self, model: Option<&str>, artifact_dir: Option<&PathBuf>) -> Vec<String> {
        let mut argv = self.command.clone();
        if let Some(m) = model {
            if !argv.iter().any(|a| a == "--model") {
                argv.push("--model".into());
                argv.push(m.into());
            }
        }
        if let Some(dir) = artifact_dir {
            argv.push("--add-dir".into());
            argv.push(dir.to_string_lossy().into_owned());
        }
        argv
    }

    async fn spawn(
        &self,
        argv: &[String],
        prompt: &str,
        cwd: Option<&PathBuf>,
        extra_env: Option<&HashMap<String, String>>,
    ) -> Result<Child, ClientError> {
        let mut cmd = Command::new(&argv[0]);
        cmd.args(&argv[1..]);
        cmd.stdin(Stdio::piped());
        cmd.stdout(Stdio::piped());
        cmd.stderr(Stdio::inherit());
        cmd.kill_on_drop(true);

        #[cfg(unix)]
        {
            unsafe {
                cmd.pre_exec(|| {
                    libc::setpgid(0, 0);
                    Ok(())
                });
            }
        }

        if let Some(dir) = cwd {
            cmd.current_dir(dir);
        }

        let mut env_vars: HashMap<String, String> = HashMap::new();
        env_vars.insert("GREMLIN_SKIP_SUMMARY".into(), "1".into());
        if let Some(extra) = extra_env {
            env_vars.extend(extra.iter().map(|(k, v)| (k.clone(), v.clone())));
        }
        for (k, v) in &env_vars {
            cmd.env(k, v);
        }

        let mut child = cmd.spawn().map_err(|e| ClientError::Runtime {
            message: format!("failed to spawn {}: {e}", argv[0]),
        })?;

        // Commands may close stdin without consuming the prompt; their exit status wins.
        if let Some(mut stdin) = child.stdin.take() {
            if let Err(error) = stdin.write_all(prompt.as_bytes()).await {
                if error.kind() != std::io::ErrorKind::BrokenPipe {
                    return Err(ClientError::Runtime {
                        message: format!("failed to write prompt to stdin: {error}"),
                    });
                }
            }
        }

        Ok(child)
    }

    async fn read_stream_json(
        child: &mut Child,
        idle_timeout: f64,
        on_log: Option<&(dyn Fn(LogLevel, String) + Send + Sync)>,
    ) -> Result<(StreamState, bool), ClientError> {
        let stdout = child.stdout.take().ok_or_else(|| ClientError::Runtime {
            message: "no stdout".into(),
        })?;

        let mut state = StreamState::default();
        let mut timed_out = false;
        let idle_timed_out =
            read_lines_with_idle_timeout(BufReader::new(stdout), idle_timeout, |line| {
                let line_bytes = line.as_bytes();
                if line.contains("Stream idle timeout") {
                    let evt = stream_json::decode_line(line_bytes);
                    if evt.is_none() {
                        timed_out = true;
                    }
                }

                if let Some(evt) = stream_json::decode_line(line_bytes) {
                    stream_json::extract_state(&evt, &mut state);
                    stream_json::emit_event(&evt, on_log);
                }
            })
            .await?;

        Ok((state, timed_out || idle_timed_out))
    }

    async fn read_plain(
        child: &mut Child,
        footer_re: Option<&Regex>,
        idle_timeout: f64,
    ) -> Result<(String, bool), ClientError> {
        let stdout = child.stdout.take().ok_or_else(|| ClientError::Runtime {
            message: "no stdout".into(),
        })?;

        let mut output = Vec::new();
        let timed_out =
            read_lines_with_idle_timeout(BufReader::new(stdout), idle_timeout, |line| {
                output.extend_from_slice(line.as_bytes());
                output.push(b'\n');
            })
            .await?;

        let text = String::from_utf8_lossy(&output).into_owned();
        let text = if let Some(re) = footer_re {
            re.replace(&text, "").trim_end().to_string()
        } else {
            text.trim_end().to_string()
        };

        Ok((text, timed_out))
    }

    async fn attempt(&self, prompt: &str, ctx: &CmdContext) -> Result<CompletedRun, ClientError> {
        let argv = self.build_argv(ctx.model.as_deref(), ctx.artifact_dir.as_ref());
        let mut child = self
            .spawn(&argv, prompt, ctx.cwd.as_ref(), ctx.extra_env.as_ref())
            .await?;
        let pid = child.id();
        if let Some(pid) = pid {
            self.track_pid(&ctx.gremlin_id, pid);
        }

        let result = if self.stream_json {
            let on_log: &(dyn Fn(LogLevel, String) + Send + Sync) = &|level, line| {
                ctx.route.emit(EventKind::log_line(level, line));
            };
            let (state, timed_out) =
                Self::read_stream_json(&mut child, ctx.idle_timeout, Some(on_log)).await?;

            let status = child.wait().await.map_err(|e| ClientError::Runtime {
                message: format!("wait error: {e}"),
            })?;

            if let Some(pid) = pid {
                self.untrack_pid(&ctx.gremlin_id, pid);
            }

            if timed_out {
                return Err(ClientError::Timeout {
                    message: "stream idle timeout".into(),
                });
            }

            if state.is_error {
                if let Some(status_code) = state.api_error_status {
                    if (500..=599).contains(&status_code) {
                        return Err(ClientError::ApiServerError {
                            message: format!("api server error {status_code}"),
                        });
                    }
                }
            }

            CompletedRun {
                exit_code: status.code().unwrap_or(1),
                text_result: state.result_text,
                summary: None,
                cost_usd: state.cost_usd,
                token_usage: None,
                conversation: None,
            }
        } else {
            let (text, timed_out) =
                Self::read_plain(&mut child, self.footer_re.as_ref(), ctx.idle_timeout).await?;

            let status = child.wait().await.map_err(|e| ClientError::Runtime {
                message: format!("wait error: {e}"),
            })?;

            if let Some(pid) = pid {
                self.untrack_pid(&ctx.gremlin_id, pid);
            }

            if timed_out {
                return Err(ClientError::Timeout {
                    message: "stream idle timeout".into(),
                });
            }

            CompletedRun {
                exit_code: status.code().unwrap_or(1),
                text_result: Some(text),
                summary: None,
                cost_usd: None,
                token_usage: None,
                conversation: None,
            }
        };

        Ok(result)
    }
}

#[async_trait]
impl Backend for CmdBackend {
    async fn run(
        &self,
        params: RunParams,
        _interactive: InteractiveSession,
    ) -> Result<CompletedRun, ClientError> {
        // Concatenation of harness system prompt and definition user content —
        // this is the single string bound for the child process's stdin.
        let effective_prompt = match &params.system_prompt {
            Some(sys) => format!("{}\n\n{}", sys, params.prompt),
            None => params.prompt.clone(),
        };

        let idle_timeout = params
            .idle_timeout
            .unwrap_or_else(crate::config::stream_idle_timeout);

        let context = CmdContext {
            model: params.model.clone(),
            cwd: params.cwd.clone(),
            idle_timeout,
            extra_env: params.extra_env.clone(),
            artifact_dir: params.artifact_dir.clone(),
            gremlin_id: params.gremlin_id.clone().unwrap_or_default(),
            route: EventRoute::new(
                params.output_corr_id.clone(),
                EventContext {
                    model: self.command.first().cloned(),
                    task_kind: None,
                },
            ),
        };
        let result = self.attempt(&effective_prompt, &context).await;

        match result {
            Ok(r) => {
                if r.exit_code != 0 {
                    return Err(ClientError::Runtime {
                        message: format!(
                            "{} (model={:?}, label={}) exited {}",
                            self.command[0], params.model, params.label, r.exit_code
                        ),
                    });
                }
                Ok(r)
            }
            Err(e) => Err(e),
        }
    }

    fn accepts_commands(&self) -> bool {
        false
    }

    fn reap_all(&self, gremlin_id: &str) {
        let pids: Vec<u32> = {
            let mut pids = self.pids.lock().unwrap();
            pids.remove(gremlin_id).unwrap_or_default()
        };
        #[cfg(unix)]
        for &pid in &pids {
            unsafe {
                libc::killpg(pid as i32, libc::SIGTERM);
            }
        }
        std::thread::sleep(Duration::from_millis(100));
        #[cfg(unix)]
        for &pid in &pids {
            unsafe {
                libc::killpg(pid as i32, libc::SIGKILL);
            }
        }
    }

    /// Returns the empty string — the [`CmdBackend`] has no single model;
    /// the shell command itself varies per run. See also
    /// [`make_model`](Backend::make_model), which returns `None` for every
    /// spec, ensuring local compaction never reaches this backend.
    fn model(&self) -> &str {
        ""
    }

    fn name(&self) -> &'static str {
        "cmd"
    }

    fn build_model(&self, _spec: &str) -> Option<DynModel<Completion>> {
        None
    }

    fn total_cost_usd(&self) -> Option<f64> {
        None
    }

    fn resolve_params(_raw: &indexmap::IndexMap<String, String>) -> Result<ResolvedParams, String> {
        // A command backend never receives extra params — its model *is* the
        // shell command, so the resolver returns the empty default.
        Ok(ResolvedParams::default())
    }
}
