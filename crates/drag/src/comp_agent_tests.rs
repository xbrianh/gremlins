use super::*;
use serde_json::{json, Value};
use std::io::Read;
use std::net::{TcpListener, TcpStream};
use std::process::Command;
use std::thread;

const CHILD: &str = "DRAG_COMP_REGRESSION_CHILD";
const TEST: &str = "comp_agent::tests::source_placeholders_survive_scoring";
const SOURCE: &str = r#"fn message(name: &str, src: &str) -> String { format!("{name} {src}") }"#;

#[test]
fn source_placeholders_survive_scoring() {
    if std::env::var_os(CHILD).is_some() {
        tokio::runtime::Runtime::new()
            .unwrap()
            .block_on(score_source());
        return;
    }
    let root = tempfile::tempdir().unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let url = format!("http://{}/v1", listener.local_addr().unwrap());
    listener.set_nonblocking(true).unwrap();
    let mut command = Command::new(std::env::current_exe().unwrap());
    command
        .args(["--exact", TEST, "--nocapture"])
        .env(CHILD, "1")
        .env("OPENAI_BASE_URL", url)
        .env("OPENAI_API_KEY", "offline-test-key")
        .env("GREMLINS_SANDBOX_ROOT", root.path())
        .env("HOME", root.path())
        .env("TMPDIR", root.path())
        .env("XDG_CONFIG_HOME", root.path().join("config"))
        .current_dir(root.path());
    #[cfg(windows)]
    command.env("TEMP", root.path()).env("TMP", root.path());
    let mut child = command.spawn().unwrap();
    let server = thread::spawn(move || capture_request(listener));
    let capture = server.join();
    let _ = child.kill();
    child.wait().unwrap();
    let request = capture.unwrap();
    let expected = format!("SOURCE FILE (fixture):\n\n```rust\n{SOURCE}\n```");
    assert_eq!(request["model"], "offline-comp-test");
    assert!(
        contains_text(&request["input"], &expected),
        "source changed in actual model request: {request}"
    );
}

async fn score_source() {
    let root = tempfile::tempdir().unwrap();
    let file = root.path().join("fixture.rs");
    std::fs::write(&file, SOURCE).unwrap();
    let config = serde_json::from_value(json!({"dimensions": [{"key": "clarity"}]})).unwrap();
    let mut scores = [fixture_score()];
    score_comprehensibility(
        "openai/offline-comp-test",
        false,
        1,
        &[("fixture".into(), file, "fixture".into())],
        &mut scores,
        root.path().join("cache.jsonl"),
        HashMap::new(),
        &config,
        "test",
        Arc::new(Semaphore::new(1)),
        Arc::new(gremlins::config::Config::default()),
    )
    .await
    .unwrap();
}

fn fixture_score() -> ModuleDrag {
    ModuleDrag {
        module: "fixture".into(),
        file: "fixture.rs".into(),
        token_count: 1,
        footprint: 1,
        comprehensibility: None,
        ci_lower: None,
        ci_upper: None,
        drag: 0.0,
    }
}

fn contains_text(value: &Value, expected: &str) -> bool {
    match value {
        Value::String(text) => text.contains(expected),
        Value::Array(values) => values.iter().any(|v| contains_text(v, expected)),
        Value::Object(values) => values.values().any(|v| contains_text(v, expected)),
        _ => false,
    }
}

fn capture_request(listener: TcpListener) -> Value {
    let deadline = std::time::Instant::now() + Duration::from_secs(20);
    loop {
        assert!(
            std::time::Instant::now() < deadline,
            "scoring never requested a completion"
        );
        match listener.accept() {
            Ok((mut stream, _)) => {
                stream.set_nonblocking(false).unwrap();
                stream
                    .set_read_timeout(Some(Duration::from_secs(20)))
                    .unwrap();
                return read_request(&mut stream);
            }
            Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                thread::sleep(Duration::from_millis(10))
            }
            Err(e) => panic!("accept: {e}"),
        }
    }
}

fn read_request(stream: &mut TcpStream) -> Value {
    let mut headers = Vec::new();
    let mut byte = [0];
    while !headers.ends_with(b"\r\n\r\n") {
        stream.read_exact(&mut byte).unwrap();
        headers.push(byte[0]);
    }
    let headers = String::from_utf8(headers).unwrap();
    assert!(headers.starts_with("POST /v1/responses "), "{headers}");
    let length = headers
        .lines()
        .find_map(|line| {
            let (key, value) = line.split_once(':')?;
            key.eq_ignore_ascii_case("content-length")
                .then(|| value.trim().parse::<usize>().unwrap())
        })
        .unwrap();
    let mut body = vec![0; length];
    stream.read_exact(&mut body).unwrap();
    serde_json::from_slice(&body).unwrap()
}
