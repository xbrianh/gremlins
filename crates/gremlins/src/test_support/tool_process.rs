use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::time::Duration;

/// A real Bash process for testing cancellation of an in-flight tool.
pub(crate) struct ToolProcess {
    marker: PathBuf,
    pidfile: PathBuf,
}

impl ToolProcess {
    pub(crate) fn new(root: impl AsRef<Path>) -> Self {
        Self {
            marker: root.as_ref().join("started"),
            pidfile: root.as_ref().join("pid"),
        }
    }

    pub(crate) fn command(&self) -> String {
        // Builtins only: subprocesses could leak GNU Make jobserver pipes.
        format!(
            "echo $$ > {} && : > {} && while true; do :; done",
            shell_quote(&self.pidfile),
            shell_quote(&self.marker),
        )
    }

    pub(crate) async fn started(&self) -> u32 {
        tokio::time::timeout(Duration::from_secs(5), async {
            while !self.marker.exists() {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("Bash tool should start");
        self.pid()
    }

    pub(crate) async fn assert_reaped(&self, pid: u32) {
        let reaped = tokio::time::timeout(Duration::from_secs(5), async {
            while process_alive(pid) {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await;
        if reaped.is_err() {
            // Best-effort cleanup on failure.
            let _ = Command::new("kill").arg(pid.to_string()).status();
            panic!(
                "Bash child pid {pid} was not reaped within 5 seconds of dropping the tool future"
            );
        }
    }

    fn pid(&self) -> u32 {
        std::fs::read_to_string(&self.pidfile)
            .expect("pidfile should exist")
            .trim()
            .parse::<u32>()
            .expect("pidfile should hold a valid pid")
    }
}

fn shell_quote(path: &Path) -> String {
    let path = path.to_str().expect("tool process paths must be UTF-8");
    format!("'{}'", path.replace('\'', "'\\''"))
}

fn process_alive(pid: u32) -> bool {
    Command::new("kill")
        .arg("-0")
        .arg(pid.to_string())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .status()
        .map(|status| status.success())
        .unwrap_or(false)
}
