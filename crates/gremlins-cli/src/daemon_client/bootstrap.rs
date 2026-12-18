//! Raw daemon startup and version handshake, below the session boundary.
use std::{
    os::fd::{FromRawFd, IntoRawFd},
    path::Path,
    time::Duration,
};

use gremlins::{
    config,
    executor::socket::{self, GremlinsDaemonLock},
};
use tokio::{
    io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader},
    net::UnixStream,
};

pub(super) async fn connect(ensure: bool) -> Result<UnixStream, String> {
    config::init_global().map_err(|e| e.to_string())?;
    connect_versioned_at(&config::state_root(), ensure).await
}

const VERSION_ATTEMPTS: usize = 3;

async fn connect_versioned_at(state_root: &Path, ensure: bool) -> Result<UnixStream, String> {
    for attempt in 1..=VERSION_ATTEMPTS {
        let mut stream = connect_at(state_root, ensure).await?;
        match check_version(&mut stream).await {
            Ok(()) => return Ok(stream),
            Err(VersionError::Closed(_)) if attempt < VERSION_ATTEMPTS => {
                // Only the read-only handshake may be replayed, never a session or operation.
                drop(stream);
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
            Err(error) => return Err(error.message()),
        }
    }
    unreachable!()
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

enum VersionError {
    Closed(String),
    Invalid(String),
}

impl VersionError {
    fn message(self) -> String {
        match self {
            Self::Closed(message) | Self::Invalid(message) => message,
        }
    }
}

impl From<std::io::Error> for VersionError {
    fn from(error: std::io::Error) -> Self {
        use std::io::ErrorKind;
        let message = format!("version handshake: {error}");
        match error.kind() {
            ErrorKind::BrokenPipe
            | ErrorKind::ConnectionReset
            | ErrorKind::UnexpectedEof
            | ErrorKind::ConnectionAborted
            | ErrorKind::NotConnected => Self::Closed(message),
            _ => Self::Invalid(message),
        }
    }
}

async fn version_response(stream: &mut UnixStream) -> Result<serde_json::Value, VersionError> {
    stream.write_all(b"{\"op\":\"version\"}\n").await?;
    let mut reader = BufReader::new(stream);
    let mut line = String::new();
    loop {
        line.clear();
        if reader.read_line(&mut line).await? == 0 {
            return Err(VersionError::Closed("executor closed connection".into()));
        }
        if !line.trim().is_empty() {
            return serde_json::from_str(line.trim())
                .map_err(|error| VersionError::Invalid(format!("invalid JSON: {error}")));
        }
    }
}

async fn check_version(stream: &mut UnixStream) -> Result<(), VersionError> {
    let response = version_response(stream).await?;
    if response["type"] == "error" {
        let message = response["message"].as_str().unwrap_or("");
        return Err(VersionError::Invalid(if message.contains("unknown op") {
            format!(
                "version mismatch: CLI is {}, daemon is too old to report its version",
                gremlins::VERSION
            )
        } else {
            format!("version check failed: {message}")
        }));
    }
    let version = response["version"].as_str().ok_or_else(|| {
        VersionError::Invalid(
            "version check failed: daemon returned an unrecognized response (no version field)"
                .into(),
        )
    })?;
    if version != gremlins::VERSION {
        return Err(VersionError::Invalid(format!(
            "version mismatch: CLI is {}, daemon is {}",
            gremlins::VERSION,
            version
        )));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    async fn version_request(listener: &tokio::net::UnixListener) -> UnixStream {
        let (mut stream, _) = listener.accept().await.unwrap();
        let request = socket::read_json_line(&mut BufReader::new(&mut stream))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(request, serde_json::json!({"op":"version"}));
        stream
    }

    #[tokio::test]
    async fn retiring_peer_is_retried_before_any_operation() {
        let temp = tempfile::tempdir().unwrap();
        let listener = tokio::net::UnixListener::bind(socket::socket_path(temp.path())).unwrap();
        let peer = tokio::spawn(async move {
            drop(version_request(&listener).await);
            let mut stream = version_request(&listener).await;
            socket::write_json_line(
                &mut stream,
                &serde_json::json!({"version": gremlins::VERSION}),
            )
            .await
            .unwrap();
            let request = socket::read_json_line(&mut BufReader::new(stream))
                .await
                .unwrap();
            assert_eq!(request.unwrap()["op"], "test_operation");
        });
        let mut stream = tokio::time::timeout(
            Duration::from_secs(2),
            connect_versioned_at(temp.path(), false),
        )
        .await
        .unwrap()
        .unwrap();
        socket::write_json_line(&mut stream, &serde_json::json!({"op":"test_operation"}))
            .await
            .unwrap();
        peer.await.unwrap();
        assert!(!socket::lock_path(temp.path()).exists());
    }

    #[tokio::test]
    async fn handshake_closure_retries_are_bounded() {
        let temp = tempfile::tempdir().unwrap();
        let listener = tokio::net::UnixListener::bind(socket::socket_path(temp.path())).unwrap();
        let peer = tokio::spawn(async move {
            for _ in 0..VERSION_ATTEMPTS {
                drop(version_request(&listener).await);
            }
            listener
        });
        let error = tokio::time::timeout(
            Duration::from_secs(2),
            connect_versioned_at(temp.path(), false),
        )
        .await
        .unwrap()
        .unwrap_err();
        assert_eq!(error, "executor closed connection");
        let listener = peer.await.unwrap();
        assert!(
            tokio::time::timeout(Duration::from_millis(50), listener.accept())
                .await
                .is_err()
        );
    }

    #[tokio::test]
    async fn invalid_version_responses_are_not_retried() {
        for response in [
            serde_json::json!({"version":"not-the-cli-version"}),
            serde_json::json!({"type":"error", "message":"unknown op: version"}),
            serde_json::json!({"type":"unexpected"}),
        ] {
            let temp = tempfile::tempdir().unwrap();
            let listener =
                tokio::net::UnixListener::bind(socket::socket_path(temp.path())).unwrap();
            let peer = tokio::spawn(async move {
                let mut stream = version_request(&listener).await;
                socket::write_json_line(&mut stream, &response)
                    .await
                    .unwrap();
                listener
            });
            let error = connect_versioned_at(temp.path(), false).await.unwrap_err();
            assert!(
                error.starts_with("version mismatch:")
                    || error.starts_with("version check failed:"),
                "{error}"
            );
            let listener = peer.await.unwrap();
            assert!(
                tokio::time::timeout(Duration::from_millis(50), listener.accept())
                    .await
                    .is_err()
            );
        }
    }

    #[tokio::test]
    async fn connect_only_does_not_spawn_after_handshake_closure() {
        let temp = tempfile::tempdir().unwrap();
        let path = socket::socket_path(temp.path());
        let listener = tokio::net::UnixListener::bind(&path).unwrap();
        let peer = tokio::spawn(async move {
            let stream = version_request(&listener).await;
            drop(listener);
            std::fs::remove_file(path).unwrap();
            drop(stream);
        });
        let error = connect_versioned_at(temp.path(), false).await.unwrap_err();
        peer.await.unwrap();
        assert!(socket_unavailable(&error), "{error}");
        assert!(!socket::lock_path(temp.path()).exists());
    }

    #[tokio::test]
    async fn connect_only_does_not_create_state_or_lock() {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path().join("missing");
        let error = connect_versioned_at(&root, false).await.unwrap_err();
        assert!(socket_unavailable(&error), "{error}");
        assert!(!root.exists());
    }
}
