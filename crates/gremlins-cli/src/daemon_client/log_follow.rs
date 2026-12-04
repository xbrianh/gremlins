use super::{LineFollower, ReadNew};
use gremlins::executor::{gremlin::Gremlin, state::StateError};
use gremlins::{log_record::LogRecord, GremlinBlobReader};
use std::{collections::VecDeque, io};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Format {
    Text,
    Json,
}

impl Format {
    pub fn render(self, record: &LogRecord, mut emit: impl FnMut(String)) {
        match self {
            Self::Text => record.render_text_lines().for_each(emit),
            Self::Json => {
                emit(serde_json::to_string(record).expect("decoded log record must serialize"));
            }
        }
    }
}

fn render(lines: Vec<String>, format: Format) -> Vec<String> {
    let mut rendered = Vec::new();
    for line in lines {
        if let Ok(record) = LogRecord::decode(&line) {
            format.render(&record, |line| rendered.push(line));
        }
    }
    rendered
}

#[derive(Debug, PartialEq, Eq)]
pub enum End {
    Finished(Option<i32>),
    Error(String),
}

#[derive(Debug, Default, PartialEq, Eq)]
pub struct Tick {
    pub lines: Vec<String>,
    pub end: Option<End>,
}

/// Owns one attempt's log reader. Consumers render lines and terminal status.
pub struct LogFollow {
    gremlin: Gremlin,
    follower: Option<LineFollower<GremlinBlobReader>>,
    ended: bool,
    tail: Option<usize>,
    format: Format,
}

impl LogFollow {
    pub fn start(
        id: &str,
        tail: Option<usize>,
        format: Format,
    ) -> Result<(Self, Vec<String>), String> {
        let gremlin = Gremlin::from(id)
            .map_err(|_| format!("unknown gremlin {id:?} — use `gremlins ls` to list gremlins"))?;
        let mut follow = Self {
            gremlin,
            follower: None,
            ended: false,
            tail,
            format,
        };
        let lines = follow.open()?;
        Ok((follow, lines))
    }

    fn open(&mut self) -> Result<Vec<String>, String> {
        match self.gremlin.open_log() {
            Ok(blob) if self.tail.is_none() => {
                let (follower, lines) =
                    LineFollower::tail(blob, usize::MAX).map_err(|error| error.to_string())?;
                self.follower = Some(follower);
                Ok(render(lines, self.format))
            }
            Ok(blob) => {
                // Rendered tails cannot use raw-record counts: one record can
                // produce many lines or none. Scan once, retaining only the tail.
                let tail = self.tail.expect("unbounded tail handled above");
                let mut lines = VecDeque::new();
                let follower = LineFollower::scan(blob, |record| {
                    // Still scan to EOF so subsequent ticks see only new records.
                    if tail == 0 {
                        return;
                    }
                    let Ok(record) = LogRecord::decode(&record) else {
                        return;
                    };
                    self.format.render(&record, |line| {
                        if lines.len() == tail {
                            lines.pop_front();
                        }
                        lines.push_back(line);
                    });
                })
                .map_err(|error| error.to_string())?;
                self.follower = Some(follower);
                Ok(lines.into_iter().collect())
            }
            Err(StateError::Io(error)) if error.kind() == io::ErrorKind::NotFound => Ok(Vec::new()),
            Err(error) => Err(error.to_string()),
        }
    }

    pub fn id(&self) -> &str {
        self.gremlin.id.as_str()
    }

    pub fn tick(&mut self) -> Tick {
        if self.ended {
            return Tick::default();
        }
        let done = self.gremlin.is_finished();
        let result = if let Some(follower) = &mut self.follower {
            follower
                .read_new()
                .map(|read| match read {
                    ReadNew::Lines(lines) => render(lines, self.format),
                    ReadNew::Truncated if self.format == Format::Json => {
                        eprintln!("[log truncated; restarting]");
                        Vec::new()
                    }
                    ReadNew::Truncated => vec!["[log truncated; restarting]".into()],
                })
                .map_err(|error| error.to_string())
        } else {
            self.open()
        };
        let lines = match result {
            Ok(lines) => lines,
            Err(error) => {
                self.ended = true;
                return Tick {
                    lines: Vec::new(),
                    end: Some(End::Error(error)),
                };
            }
        };
        let end = if done {
            self.ended = true;
            Some(End::Finished(self.gremlin.exit_code()))
        } else {
            None
        };
        Tick { lines, end }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use gremlins::events::EventKind;
    use std::{fs, io::Write, process::Command};

    fn record(event: EventKind) -> String {
        serde_json::to_string(&LogRecord {
            ts: 1234,
            seq: 1,
            corr_id: gremlins::events::CorrId::new(),
            model: None,
            task_kind: None,
            event,
        })
        .unwrap()
    }

    fn log(line: &str) -> String {
        record(EventKind::LogLine {
            id: "gr-follow-test".into(),
            line: line.into(),
        })
    }

    fn text(line: &str) -> String {
        LogRecord::decode(&log(line))
            .unwrap()
            .render_text()
            .remove(0)
    }

    #[test]
    fn multiline_stream_invalid_and_rendered_tail() {
        in_sandbox("multiline_stream_invalid_and_rendered_tail", || {
            let dir = gremlins::config::state_root().join("gr-render-test-0001");
            fs::create_dir_all(&dir).unwrap();
            fs::write(dir.join("state.json"), r#"{"id":"gr-render-test"}"#).unwrap();
            let multiline = log("one\ntwo");
            let stream = record(EventKind::StreamChunk {
                text: "hidden".into(),
            });
            fs::write(dir.join("log"), format!("{multiline}\n{stream}\ninvalid\n")).unwrap();
            let (_, all) = LogFollow::start("gr-render-test", None, Format::Text).unwrap();
            assert_eq!(all, vec![text("one"), text("two")]);
            let (mut follow, initial) =
                LogFollow::start("gr-render-test", Some(1), Format::Text).unwrap();
            assert_eq!(initial, vec![text("two")]);
            let (_, json) = LogFollow::start("gr-render-test", None, Format::Json).unwrap();
            assert_eq!(json, vec![multiline, stream.clone()]);
            let (mut json_follow, json_tail) =
                LogFollow::start("gr-render-test", Some(1), Format::Json).unwrap();
            assert_eq!(json_tail, vec![stream]);
            let (mut zero_text, empty) =
                LogFollow::start("gr-render-test", Some(0), Format::Text).unwrap();
            assert!(empty.is_empty());
            let (mut zero_json, empty) =
                LogFollow::start("gr-render-test", Some(0), Format::Json).unwrap();
            assert!(empty.is_empty());
            let mut writer = fs::OpenOptions::new()
                .append(true)
                .open(dir.join("log"))
                .unwrap();
            let next = log("three\nfour");
            writeln!(writer, "{next}").unwrap();
            assert_eq!(zero_json.tick().lines, vec![next]);
            assert_eq!(zero_text.tick().lines, vec![text("three"), text("four")]);
            assert_eq!(follow.tick().lines, vec![text("three"), text("four")]);
            let appended = json_follow.tick().lines;
            assert_eq!(appended.len(), 1);
            assert!(LogRecord::decode(&appended[0]).is_ok());
            fs::write(dir.join("log"), "").unwrap();
            assert_eq!(follow.tick().lines, vec!["[log truncated; restarting]"]);
            assert!(json_follow.tick().lines.is_empty());
            writeln!(writer, "{}", log("five")).unwrap();
            assert_eq!(follow.tick().lines, vec![text("five")]);
            let resumed = json_follow.tick().lines;
            assert_eq!(resumed.len(), 1);
            assert!(LogRecord::decode(&resumed[0]).is_ok());
        });
    }

    #[test]
    fn large_multiline_record_keeps_only_rendered_tail() {
        in_sandbox("large_multiline_record_keeps_only_rendered_tail", || {
            let dir = gremlins::config::state_root().join("gr-large-tail-0001");
            fs::create_dir_all(&dir).unwrap();
            fs::write(dir.join("state.json"), r#"{"id":"gr-large-tail"}"#).unwrap();
            let body = (0..10_000)
                .map(|index| index.to_string())
                .collect::<Vec<_>>()
                .join("\n");
            let hidden = record(EventKind::StreamChunk {
                text: "hidden".into(),
            });
            fs::write(
                dir.join("log"),
                format!("{}\n{hidden}\ninvalid\n", log(&body)),
            )
            .unwrap();
            let (mut follow, initial) =
                LogFollow::start("gr-large-tail", Some(2), Format::Text).unwrap();
            assert_eq!(initial, vec![text("9998"), text("9999")]);
            assert!(follow.tick().lines.is_empty());
        });
    }

    // The library's env/sandbox helpers are cfg(test)-private, so isolate its
    // process-global state-root cache in a child test process.
    fn in_sandbox(name: &str, test: impl FnOnce()) {
        const CHILD: &str = "GREMLINS_LOG_FOLLOW_TEST_CHILD";
        if std::env::var_os(CHILD).is_none() {
            let sandbox = tempfile::tempdir().unwrap();
            let completed = sandbox.path().join("completed");
            let output = Command::new(std::env::current_exe().unwrap())
                .args([
                    "--exact",
                    &format!("daemon_client::log_follow::tests::{name}"),
                    "--nocapture",
                ])
                .env(CHILD, &completed)
                .env("GREMLINS_SANDBOX_ROOT", sandbox.path())
                .output()
                .unwrap();
            assert!(
                output.status.success() && completed.is_file(),
                "{}\n{}",
                String::from_utf8_lossy(&output.stdout),
                String::from_utf8_lossy(&output.stderr)
            );
            return;
        }
        test();
        fs::write(std::env::var_os(CHILD).unwrap(), b"completed").unwrap();
    }

    #[test]
    fn follows_live_and_finished_runs_without_daemon() {
        in_sandbox("follows_live_and_finished_runs_without_daemon", follows_run);
    }

    fn follows_run() {
        assert!(LogFollow::start("gr-missing", None, Format::Text).is_err());
        let root = gremlins::config::state_root();
        let dir = root.join("gr-follow-test-0001");
        fs::create_dir_all(&dir).unwrap();
        fs::write(
            dir.join("state.json"),
            r#"{"id":"gr-follow-test","exit_code":null,"definition_path":"definition.json"}"#,
        )
        .unwrap();
        fs::write(
            dir.join("definition.json"),
            r#"{"default_model":"cmd/true","stages":[{"name":"fail","type":"exec","options":{"cmds":["exit 7"]}}]}"#,
        )
        .unwrap();
        let (mut follow, initial) = LogFollow::start("gr-follow-test", None, Format::Text).unwrap();
        assert!(initial.is_empty());
        assert_eq!(follow.id(), "gr-follow-test");
        assert_eq!(
            follow.tick(),
            Tick::default(),
            "missing log retries without errors"
        );
        let path = dir.join("log");
        let mut writer = fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(&path)
            .unwrap();
        let first = format!("{}\n", log("one\ntwo"));
        write!(writer, "{first}").unwrap();
        assert_eq!(
            follow.tick(),
            Tick {
                lines: vec![text("one"), text("two")],
                end: None
            }
        );
        assert_eq!(follow.tick(), Tick::default());
        let last = log("last");
        writeln!(writer, "{last}").unwrap();
        drop(writer);
        let mut gremlin = Gremlin::from("gr-follow-test").unwrap();
        let runtime = tokio::runtime::Runtime::new().unwrap();
        let result = runtime.block_on(gremlin.run(None));
        assert!(result.is_err());
        assert!(gremlin.is_finished(), "run did not finish: {result:?}");
        // Exec failures finish the run with code 1 and may append diagnostics.
        let log = fs::read_to_string(&path).unwrap();
        let remaining = log.strip_prefix(&first).unwrap();
        assert!(remaining.starts_with(&last));
        assert_eq!(
            follow.tick(),
            Tick {
                lines: render(remaining.lines().map(str::to_owned).collect(), Format::Text),
                end: Some(End::Finished(Some(1)))
            }
        );
        assert_eq!(follow.tick(), Tick::default(), "completed follow must stop");
        let (mut finished, initial) =
            LogFollow::start("gr-follow-test", None, Format::Text).unwrap();
        assert_eq!(
            initial,
            render(log.lines().map(str::to_owned).collect(), Format::Text)
        );
        assert_eq!(
            finished.tick(),
            Tick {
                lines: vec![],
                end: Some(End::Finished(Some(1)))
            }
        );
        assert_eq!(finished.tick(), Tick::default());
    }

    #[test]
    fn rendering_preserves_empty_parts_and_carriage_returns() {
        assert_eq!(render(vec![log("")], Format::Text), vec![text("")]);
        assert_eq!(
            render(vec![log("first\r\n\n")], Format::Text),
            vec![text("first\r"), text(""), text("")]
        );
    }

    fn render_record(format: Format, record: &LogRecord) -> Vec<String> {
        let mut lines = Vec::new();
        format.render(record, |line| lines.push(line));
        lines
    }

    #[test]
    fn formats_delegate_and_skip_invalid_records() {
        let message = LogRecord::decode(&log("one\ntwo")).unwrap();
        let structured = LogRecord::decode(&record(EventKind::StreamChunk {
            text: "hidden".into(),
        }))
        .unwrap();
        assert_eq!(render_record(Format::Text, &message), message.render_text());
        assert!(render_record(Format::Text, &structured).is_empty());
        for record in [&message, &structured] {
            assert_eq!(
                render_record(Format::Json, record),
                vec![serde_json::to_string(record).unwrap()]
            );
        }
        for format in [Format::Text, Format::Json] {
            let valid = serde_json::to_string(&message).unwrap();
            assert_eq!(
                render(vec!["invalid".into(), valid, String::new()], format),
                render_record(format, &message)
            );
        }
    }

    #[test]
    fn read_error_ends_follow_once() {
        in_sandbox("read_error_ends_follow_once", || {
            let error_dir = gremlins::config::state_root().join("gr-follow-error-0001");
            fs::create_dir_all(&error_dir).unwrap();
            fs::write(error_dir.join("state.json"), r#"{"id":"gr-follow-error"}"#).unwrap();
            let (mut failed, _) =
                LogFollow::start("gr-follow-error", Some(200), Format::Text).unwrap();
            fs::create_dir(error_dir.join("log")).unwrap();
            let errors = failed.tick();
            assert!(errors.lines.is_empty());
            assert!(matches!(errors.end, Some(End::Error(_))));
            assert_eq!(failed.tick(), Tick::default());
        });
    }
}
