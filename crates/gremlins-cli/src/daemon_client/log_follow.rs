use super::{LineFollower, ReadNew};
use gremlins::executor::{gremlin::Gremlin, state::StateError};
use gremlins::GremlinBlobReader;
use std::io;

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
}

impl LogFollow {
    pub fn start(id: &str, tail: Option<usize>) -> Result<(Self, Vec<String>), String> {
        let gremlin = Gremlin::from(id)
            .map_err(|_| format!("unknown gremlin {id:?} — use `gremlins ls` to list gremlins"))?;
        let mut follow = Self {
            gremlin,
            follower: None,
            ended: false,
            tail,
        };
        let lines = follow.open()?;
        Ok((follow, lines))
    }

    fn open(&mut self) -> Result<Vec<String>, String> {
        match self.gremlin.open_log() {
            Ok(blob) => {
                let (follower, lines) = LineFollower::tail(blob, self.tail.unwrap_or(usize::MAX))
                    .map_err(|error| error.to_string())?;
                self.follower = Some(follower);
                Ok(lines)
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
                    ReadNew::Lines(lines) => lines,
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
    use std::{fs, io::Write, process::Command};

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
        assert!(LogFollow::start("gr-missing", None).is_err());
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
        let (mut follow, initial) = LogFollow::start("gr-follow-test", None).unwrap();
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
        writeln!(writer, "one\ntwo").unwrap();
        assert_eq!(
            follow.tick(),
            Tick {
                lines: vec!["one".into(), "two".into()],
                end: None
            }
        );
        assert_eq!(follow.tick(), Tick::default());
        writeln!(writer, "last").unwrap();
        drop(writer);
        let mut gremlin = Gremlin::from("gr-follow-test").unwrap();
        let runtime = tokio::runtime::Runtime::new().unwrap();
        let result = runtime.block_on(gremlin.run(None));
        assert!(result.is_err());
        assert!(gremlin.is_finished(), "run did not finish: {result:?}");
        // Exec failures finish the run with code 1 and may append diagnostics.
        let log = fs::read_to_string(&path).unwrap();
        let remaining = log.strip_prefix("one\ntwo\n").unwrap();
        assert!(remaining.starts_with("last\n"));
        assert_eq!(
            follow.tick(),
            Tick {
                lines: remaining.lines().map(str::to_owned).collect(),
                end: Some(End::Finished(Some(1)))
            }
        );
        assert_eq!(follow.tick(), Tick::default(), "completed follow must stop");
        let (mut finished, initial) = LogFollow::start("gr-follow-test", None).unwrap();
        assert_eq!(
            format!("{}\n", initial.join("\n")).as_bytes(),
            fs::read(path).unwrap()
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
    fn read_error_ends_follow_once() {
        in_sandbox("read_error_ends_follow_once", || {
            let error_dir = gremlins::config::state_root().join("gr-follow-error-0001");
            fs::create_dir_all(&error_dir).unwrap();
            fs::write(error_dir.join("state.json"), r#"{"id":"gr-follow-error"}"#).unwrap();
            let (mut failed, _) = LogFollow::start("gr-follow-error", Some(200)).unwrap();
            fs::create_dir(error_dir.join("log")).unwrap();
            let errors = failed.tick();
            assert!(errors.lines.is_empty());
            assert!(matches!(errors.end, Some(End::Error(_))));
            assert_eq!(failed.tick(), Tick::default());
        });
    }
}
