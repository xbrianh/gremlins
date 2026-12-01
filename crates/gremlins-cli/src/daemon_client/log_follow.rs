use super::{LineFollower, ReadNew};
use gremlins::executor::{gremlin::Gremlin, state::StateError};
use gremlins::GremlinBlobReader;
use std::io;

/// Owns one attempt's log reader. The UI consumes only the returned lines.
pub struct LogFollow {
    gremlin: Gremlin,
    follower: Option<LineFollower<GremlinBlobReader>>,
    ended: bool,
}

impl LogFollow {
    pub fn start(id: &str) -> Result<(Self, Vec<String>), String> {
        let gremlin = Gremlin::from(id).map_err(|error| error.to_string())?;
        let mut follow = Self {
            gremlin,
            follower: None,
            ended: false,
        };
        let lines = follow.open()?;
        Ok((follow, lines))
    }

    fn open(&mut self) -> Result<Vec<String>, String> {
        match self.gremlin.open_log() {
            Ok(blob) => {
                let (follower, lines) =
                    LineFollower::tail(blob, 200).map_err(|error| error.to_string())?;
                self.follower = Some(follower);
                Ok(lines)
            }
            Err(StateError::Io(error)) if error.kind() == io::ErrorKind::NotFound => Ok(Vec::new()),
            Err(error) => Err(error.to_string()),
        }
    }

    pub(crate) fn is_ended(&self) -> bool {
        self.ended
    }

    pub fn tick(&mut self) -> Vec<String> {
        if self.ended {
            return Vec::new();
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
        let mut lines = match result {
            Ok(lines) => lines,
            Err(error) => {
                self.ended = true;
                return vec![format!("error: {error}")];
            }
        };
        if done {
            self.ended = true;
            let code = match self.gremlin.exit_code() {
                Some(code) => code.to_string(),
                None => "unknown".into(),
            };
            lines.push(format!("[run finished (exit {code})]"));
        }
        lines
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{fs, io::Write, process::Command};

    #[test]
    fn follows_live_and_finished_runs_without_daemon() {
        const CHILD: &str = "GREMLINS_LOG_FOLLOW_TEST_CHILD";
        if std::env::var_os(CHILD).is_none() {
            let sandbox = tempfile::tempdir().unwrap();
            let output = Command::new(std::env::current_exe().unwrap())
                .args(["--exact", "daemon_client::log_follow::tests::follows_live_and_finished_runs_without_daemon", "--nocapture"])
                .env(CHILD, "1")
                .env("GREMLINS_SANDBOX_ROOT", sandbox.path())
                .output().unwrap();
            assert!(
                output.status.success(),
                "{}\n{}",
                String::from_utf8_lossy(&output.stdout),
                String::from_utf8_lossy(&output.stderr)
            );
            return;
        }
        let root = gremlins::config::state_root();
        let dir = root.join("gr-follow-test-0001");
        fs::create_dir_all(&dir).unwrap();
        fs::write(
            dir.join("state.json"),
            r#"{"id":"gr-follow-test","exit_code":null}"#,
        )
        .unwrap();
        let (mut follow, initial) = LogFollow::start("gr-follow-test").unwrap();
        assert!(initial.is_empty());
        assert!(!follow.is_ended());
        assert!(
            follow.tick().is_empty(),
            "missing log retries without errors"
        );
        let path = dir.join("log");
        let mut writer = fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(&path)
            .unwrap();
        writeln!(writer, "one\ntwo").unwrap();
        assert_eq!(follow.tick(), ["one", "two"]);
        assert!(follow.tick().is_empty());
        writer.write_all(b"last fragment").unwrap();
        assert!(follow.tick().is_empty());
        writer.write_all(b" done\n").unwrap();
        drop(writer);
        let run = Gremlin::from("gr-follow-test").unwrap();
        run.state.write_terminal_state(7);
        assert_eq!(
            follow.tick(),
            ["last fragment done", "[run finished (exit 7)]"]
        );
        assert!(follow.is_ended());
        assert!(follow.tick().is_empty(), "completed follow must stop");
        let (mut finished, initial) = LogFollow::start("gr-follow-test").unwrap();
        assert_eq!(
            format!("{}\n", initial.join("\n")).as_bytes(),
            fs::read(path).unwrap()
        );
        assert_eq!(finished.tick(), ["[run finished (exit 7)]"]);
        assert!(finished.is_ended());
        assert!(finished.tick().is_empty());

        let error_dir = root.join("gr-follow-error-0001");
        fs::create_dir_all(&error_dir).unwrap();
        fs::write(error_dir.join("state.json"), r#"{"id":"gr-follow-error"}"#).unwrap();
        let (mut failed, _) = LogFollow::start("gr-follow-error").unwrap();
        fs::create_dir(error_dir.join("log")).unwrap();
        let errors = failed.tick();
        assert_eq!(errors.len(), 1);
        assert!(errors[0].starts_with("error: "));
        assert!(failed.is_ended());
        assert!(failed.tick().is_empty());
    }
}
