//! Raw daemon startup and version handshake, below the session boundary.
use std::{
    os::fd::{FromRawFd, IntoRawFd},
    path::Path,
};

use gremlins::{
    config,
    executor::socket::{self, GremlinsDaemonLock},
};
use tokio::{
    io::{AsyncBufReadExt, AsyncReadExt, BufReader},
    net::UnixStream,
};

pub(super) async fn connect(ensure: bool) -> Result<UnixStream, String> {
    config::init_global().map_err(|e| e.to_string())?;
    connect_at(&config::state_root(), ensure).await
}

async fn connect_at(state_root: &Path, ensure: bool) -> Result<UnixStream, String> {
    match socket::connect_socket(state_root).await {
        Ok(stream) => return Ok(stream),
        Err(error) if ensure && socket_unavailable(&error) => {}
        Err(error) => return Err(error),
    }
    loop {
        match GremlinsDaemonLock::try_acquire(state_root)? {
            Some(lock) => return spawn_and_wait(lock, state_root).await,
            None => {
                tokio::time::sleep(std::time::Duration::from_millis(20)).await;
                match socket::connect_socket(state_root).await {
                    Ok(stream) => return Ok(stream),
                    Err(error) if socket_unavailable(&error) => continue,
                    Err(error) => return Err(error),
                }
            }
        }
    }
}

fn socket_unavailable(error: &str) -> bool {
    [
        "Connection refused",
        "connection refused",
        "ECONNREFUSED",
        "No such file",
        "ENOENT",
        "not found",
    ]
    .iter()
    .any(|text| error.contains(text))
}

async fn spawn_and_wait(lock: GremlinsDaemonLock, state_root: &Path) -> Result<UnixStream, String> {
    let mut child = lock.spawn_daemon()?;
    let stdout = child
        .stdout
        .take()
        .ok_or("failed to capture daemon stdout")?;
    let stderr = child
        .stderr
        .take()
        .ok_or("failed to capture daemon stderr")?;
    let mut stdout = BufReader::new(tokio::fs::File::from_std(unsafe {
        std::fs::File::from_raw_fd(stdout.into_raw_fd())
    }));
    let mut line = String::new();
    let result = tokio::time::timeout(
        std::time::Duration::from_secs(10),
        stdout.read_line(&mut line),
    )
    .await;
    let error = match result {
        Ok(Ok(0)) => "executor daemon exited before binding".to_owned(),
        Ok(Ok(_)) if line.trim() == "ready" => {
            drop(lock);
            return socket::connect_socket(state_root).await;
        }
        Ok(Ok(_)) => format!(
            "unexpected daemon stdout: {:?} (expected \"ready\")",
            line.trim()
        ),
        Ok(Err(error)) => format!("failed to read daemon stdout: {error}"),
        Err(_) => "executor daemon timed out waiting for readiness".to_owned(),
    };
    // Close a live child before draining its pipe, which would otherwise hang.
    let _ = child.kill();
    let _ = child.wait();
    let mut stderr =
        tokio::fs::File::from_std(unsafe { std::fs::File::from_raw_fd(stderr.into_raw_fd()) });
    let mut detail = String::new();
    let _ = stderr.read_to_string(&mut detail).await;
    if detail.trim().is_empty() {
        Err(error)
    } else {
        Err(format!("{error}; stderr: {}", detail.trim()))
    }
}

pub(super) async fn check_version(stream: &mut UnixStream) -> Result<(), String> {
    socket::write_json_line(stream, &serde_json::json!({"op":"version"})).await?;
    let response = socket::read_json_line(&mut BufReader::new(stream))
        .await?
        .ok_or("executor closed connection")?;
    if response["type"] == "error" {
        let message = response["message"].as_str().unwrap_or("");
        return Err(if message.contains("unknown op") {
            format!(
                "version mismatch: CLI is {}, daemon is too old to report its version",
                gremlins::VERSION
            )
        } else {
            format!("version check failed: {message}")
        });
    }
    let version = response["version"].as_str().ok_or(
        "version check failed: daemon returned an unrecognized response (no version field)",
    )?;
    if version != gremlins::VERSION {
        return Err(format!(
            "version mismatch: CLI is {}, daemon is {}",
            gremlins::VERSION,
            version
        ));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn connect_only_does_not_create_state_or_lock() {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path().join("missing");
        assert!(connect_at(&root, false).await.is_err());
        assert!(!root.exists());
    }

    #[tokio::test]
    async fn existing_socket_does_not_claim_startup_lock() {
        let temp = tempfile::tempdir().unwrap();
        let listener = socket::bind_socket(temp.path()).unwrap();
        for ensure in [false, true] {
            let stream = connect_at(temp.path(), ensure).await.unwrap();
            let (accepted, _) = listener.accept().await.unwrap();
            drop((stream, accepted));
            assert!(!GremlinsDaemonLock::lock_path(temp.path()).exists());
        }
    }

    #[tokio::test]
    async fn ensure_preserves_non_startup_connection_errors() {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path().join("not-a-directory");
        std::fs::write(&root, "").unwrap();
        let expected = socket::connect_socket(&root).await.unwrap_err();
        assert!(!socket_unavailable(&expected));
        assert_eq!(connect_at(&root, true).await.unwrap_err(), expected);
    }
}
