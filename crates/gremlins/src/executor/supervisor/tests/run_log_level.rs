//! Control-plane log policies exercised against live, blocked exec runs.
#![allow(clippy::await_holding_lock)]

use super::{spawn_test_actor, TestRegistry};
use crate::events::{self, CorrId, EventKind, LogLevel, ReceiverHalf, RunLogLevel};
use crate::executor::{gremlin::Gremlin, state, supervisor};
use crate::test_support::Sandbox;
use serde_json::{json, Value};
use std::{fs, path::PathBuf, time::Duration};

struct Gate {
    release_file: PathBuf,
    source: PathBuf,
}

impl Gate {
    fn new(sandbox: &Sandbox) -> Self {
        let release_file = sandbox.join("gate-release");
        let source = sandbox.join("project/.gremlins/log-policy.json");
        fs::create_dir_all(source.parent().unwrap()).unwrap();
        fs::write(&source, json!({
            "default_model": "openai/true",
            "stages": [{"name": "gate", "type": "exec", "options": {
                "cmds": [format!(
                    "printf 'log-policy-ready\\n'; attempts=0; while [ ! -f '{0}' ]; do attempts=$((attempts + 1)); [ \"$attempts\" -lt 600 ] || exit 1; sleep 0.05; done; rm '{0}'",
                    release_file.display()
                )]
            }}]
        }).to_string()).unwrap();
        Self {
            release_file,
            source,
        }
    }

    async fn release(&self) {
        tokio::time::timeout(
            Duration::from_secs(10),
            tokio::fs::write(&self.release_file, b"release\n"),
        )
        .await
        .unwrap()
        .unwrap();
    }

    async fn launch(&self, registry: &TestRegistry, level: Option<&str>) -> String {
        let (_sub, mut rx) = events::subscribe_all();
        let mut request = json!({"definition": self.source,
            "project_root": self.source.parent().unwrap().parent().unwrap()});
        if let Some(level) = level {
            request["log_level"] = json!(level);
        }
        let response = supervisor::handle_launch(&request, registry).await;
        assert_eq!(response["type"], "ok", "{response}");
        let id = response["id"].as_str().unwrap().to_owned();
        ready(&mut rx, &id).await;
        assert!(registry.contains_run(&id).await);
        id
    }
}

async fn ready(rx: &mut ReceiverHalf<EventKind>, id: &str) {
    let mut seen = Vec::new();
    let result = tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let events::Recv::Event(event) = rx.recv().await else {
                panic!("event stream closed")
            };
            if event.corr_id().run() == Some(id) {
                seen.push(format!("{:?}", event.kind()));
            }
            if event.corr_id().run() == Some(id)
                && matches!(event.kind(),
                EventKind::ExecOutput { text, .. } if text.contains("log-policy-ready"))
            {
                break;
            }
        }
    })
    .await;
    assert!(
        result.is_ok(),
        "exec {id} did not reach the blocking gate: {seen:#?}"
    );
}

fn state_json(id: &str) -> Value {
    let dir = Gremlin::from(id).unwrap().state.state_dir();
    serde_json::from_slice(&fs::read(dir.join("state.json")).unwrap()).unwrap()
}

fn probe(id: &str, info: bool, debug: bool) -> Vec<String> {
    let (_sub, mut rx) = events::subscribe_run(id);
    for (level, line) in [
        (LogLevel::Debug, "policy-debug"),
        (LogLevel::Info, "policy-info"),
        (LogLevel::Warn, "policy-warn"),
    ] {
        events::emit_corr_event(
            &CorrId::new().with_run(id),
            EventKind::log_line(level, line),
        );
    }
    let mut seen = Vec::new();
    while let Ok(event) = rx.try_recv() {
        if let EventKind::LogLine { line, .. } = event.kind() {
            seen.push(line.clone());
        }
    }
    let mut expected = Vec::new();
    if debug {
        expected.push("policy-debug".to_owned());
    }
    if info {
        expected.push("policy-info".to_owned());
    }
    expected.push("policy-warn".to_owned());
    assert_eq!(seen, expected);
    expected
}

fn persisted(id: &str, expected: &[String]) {
    use crate::executor::state::contracts::StateStore;
    let store = state::FileSystemStateStore::open(id).unwrap();
    let text = String::from_utf8(
        store
            .read_stream(state::contracts::RUN_LOG_BLOB, 0..u64::MAX)
            .unwrap()
            .bytes,
    )
    .unwrap();
    let seen: Vec<_> = text
        .lines()
        .filter_map(
            |line| match crate::log_record::LogRecord::decode(line).unwrap().event {
                EventKind::LogLine { line, .. } if line.starts_with("policy-") => Some(line),
                _ => None,
            },
        )
        .collect();
    assert_eq!(seen, expected);
}

async fn completed(rx: &mut ReceiverHalf<EventKind>) {
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let events::Recv::Event(event) = rx.recv().await else {
                panic!("event stream closed")
            };
            if matches!(event.kind(), EventKind::RunCompleted { exit_code: 0 }) {
                break;
            }
        }
    })
    .await
    .expect("run did not complete");
}

#[tokio::test]
async fn launch_default_info_and_explicit_warn_filter_bus_and_persisted_log() {
    let sandbox = Sandbox::new();
    let gate = Gate::new(&sandbox);
    let (registry, _shutdown) = spawn_test_actor().await;
    for level in [None, Some("warn")] {
        let id = gate.launch(&registry, level).await;
        let data = state_json(&id);
        assert_eq!(data.get("log_level"), level.map(|_| json!("warn")).as_ref());
        assert_eq!(
            events::run_log_level(&id),
            if level.is_some() {
                RunLogLevel::Warn
            } else {
                RunLogLevel::Info
            }
        );
        let expected = probe(&id, level.is_none(), false);
        let (_sub, mut rx) = events::subscribe_run(&id);
        gate.release().await;
        completed(&mut rx).await;
        assert!(!registry.contains_run(&id).await);
        assert_eq!(events::run_log_level(&id), RunLogLevel::Info);
        persisted(&id, &expected);
    }
}

fn snapshot(dir: &std::path::Path) -> std::collections::BTreeMap<PathBuf, Option<Vec<u8>>> {
    let mut entries = std::collections::BTreeMap::new();
    for entry in fs::read_dir(dir).unwrap() {
        let path = entry.unwrap().path();
        if path.is_dir() {
            entries.insert(path.clone(), None);
            entries.extend(snapshot(&path));
        } else if path.is_file() {
            entries.insert(path.clone(), Some(fs::read(path).unwrap()));
        }
    }
    entries
}

#[tokio::test]
async fn invalid_launch_log_level_has_no_side_effects() {
    let sandbox = Sandbox::new();
    let gate = Gate::new(&sandbox);
    let (registry, _shutdown) = spawn_test_actor().await;
    let before = snapshot(&sandbox.join(""));
    for level in [
        json!("trace"),
        json!("INFO"),
        json!(""),
        json!(" info"),
        json!(null),
        json!(false),
        json!(1),
        json!([]),
        json!({}),
    ] {
        let response = supervisor::handle_launch(
            &json!({
                "definition": gate.source,
                "project_root": gate.source.parent().unwrap().parent().unwrap(),
                "log_level": level,
            }),
            &registry,
        )
        .await;
        assert_eq!(response["type"], "error", "{response}");
        assert!(
            response["message"].as_str().unwrap().contains("log_level"),
            "{response}"
        );
        assert!(registry.lock_runs_for_test().await.is_empty());
        assert_eq!(snapshot(&sandbox.join("")), before, "level: {level}");
    }
}

#[tokio::test]
async fn stop_waits_for_resume_launch_and_stops_the_resumed_run() {
    use crate::definition::StaticDefinition;
    use crate::executor::gremlin::GremlinConfig;

    let sandbox = Sandbox::new();
    let source = sandbox.join("sleep.json");
    fs::write(
        &source,
        json!({
            "default_model": "openai/true",
            "stages": [{"name": "wait", "type": "exec", "options": {
                "cmds": ["sleep 60"]
            }}]
        })
        .to_string(),
    )
    .unwrap();
    let definition =
        StaticDefinition::from_source_file(&source, None, &crate::config::Config::default())
            .unwrap();
    let gremlin = Gremlin::init(
        "sleep",
        &source,
        &definition,
        &Default::default(),
        None,
        &GremlinConfig::default(),
        std::sync::Arc::new(crate::config::Config::default()),
    )
    .unwrap();
    let id = gremlin.id.to_string();
    gremlin
        .state
        .patch(&[], json!({"status": "running"}).as_object().unwrap());
    let (registry, _shutdown) = spawn_test_actor().await;
    let resume_guard = registry.acquire_id_lock(&id).await;
    let request = json!({"id": id});
    let mut stop = std::pin::pin!(supervisor::handle_stop(&request, &registry));
    let first_poll = futures::poll!(&mut stop);

    registry
        .launch_run(gremlin, "wait".into(), None, "sleep".into(), false)
        .await;
    drop(resume_guard);

    let response = match first_poll {
        std::task::Poll::Ready(response) => response,
        std::task::Poll::Pending => stop.await,
    };
    assert_eq!(response["status"], "stopping", "{response}");
    assert!(!registry.contains_run(&id).await);
}

#[tokio::test]
async fn resumed_run_is_running_with_active_stage_from_persisted_state() {
    let sandbox = Sandbox::new();
    let gate = Gate::new(&sandbox);
    let mut child = std::process::Command::new("sh")
        .args(["-c", "exit 0"])
        .spawn()
        .unwrap();
    let dead_pid = child.id();
    child.wait().unwrap();

    for rewind in [false, true] {
        let (registry, _shutdown) = spawn_test_actor().await;
        let id = gate.launch(&registry, None).await;
        let response = supervisor::handle_stop(&json!({"id": id}), &registry).await;
        assert_eq!(response["type"], "ok", "{response}");
        let dir = Gremlin::from(id.as_str()).unwrap().state.state_dir();
        let mut data = state_json(&id);
        data["pid"] = json!(dead_pid);
        data["started_at"] = json!("1970-01-01T00:00:00Z");
        data["pid_recorded_at"] = json!("1970-01-01T00:00:00Z");
        state::write_state(&dir, data.as_object().unwrap()).unwrap();

        let (_sub, mut rx) = events::subscribe_run(&id);
        let mut request = json!({"id": id});
        if rewind {
            request["stage"] = json!("gate");
        }
        let response = supervisor::handle_resume(&request, &registry).await;
        assert_eq!(response["type"], "ok", "{response}");
        ready(&mut rx, &id).await;

        let persisted = crate::executor::gremlin::GremlinView::from(id.as_str()).unwrap();
        assert!(persisted
            .active_invocations()
            .iter()
            .any(|invocation| invocation.stage == "gate"));
        assert_eq!(persisted.status_view().status, "running");
        let data = state_json(&id);
        assert_eq!(data["pid"], std::process::id());
        assert_eq!(data["started_at"], "1970-01-01T00:00:00Z");
        let response = supervisor::handle_stop(&json!({"id": id}), &registry).await;
        assert_eq!(response["type"], "ok", "{response}");
    }
}

#[tokio::test]
async fn resume_restores_policy_and_finish_and_stop_remove_only_exact_entry() {
    let sandbox = Sandbox::new();
    let gate = Gate::new(&sandbox);
    let (registry, _shutdown) = spawn_test_actor().await;
    let original = gate.launch(&registry, Some("warn")).await;
    let response = supervisor::handle_stop(&json!({"id": original}), &registry).await;
    assert_eq!(response["type"], "ok", "{response}");
    let parent = format!("gr-policy-{}", state::token_hex(8));
    let child = format!("{parent}.child");
    let dir = sandbox.join(format!("state/{child}-0001"));
    let old_dir = Gremlin::from(original.as_str()).unwrap().state.state_dir();
    // Keep committed definition revisions and registry blobs with the stopped run.
    fs::rename(&old_dir, &dir).unwrap();
    let mut data: Value =
        serde_json::from_slice(&fs::read(dir.join("state.json")).unwrap()).unwrap();
    data["id"] = json!(child);
    data["status"] = json!("stopped");
    state::write_state(&dir, data.as_object().unwrap()).unwrap();
    events::set_run_log_level(&parent, RunLogLevel::Debug);
    for stop in [true, false] {
        assert_eq!(events::run_log_level(&child), RunLogLevel::Debug);
        let (_sub, mut ready_rx) = events::subscribe_run(&child);
        let response = supervisor::handle_resume(&json!({"id": child}), &registry).await;
        assert_eq!(response["type"], "ok", "{response}");
        ready(&mut ready_rx, &child).await;
        assert_eq!(events::run_log_level(&child), RunLogLevel::Warn);
        let expected = probe(&child, false, false);
        if stop {
            let response = supervisor::handle_stop(&json!({"id": child}), &registry).await;
            assert_eq!(response["type"], "ok", "{response}");
        } else {
            gate.release().await;
            completed(&mut ready_rx).await;
        }
        assert_eq!(events::run_log_level(&child), RunLogLevel::Debug);
        assert_eq!(events::run_log_level(&parent), RunLogLevel::Debug);
        assert!(!registry.contains_run(&child).await);
        // The log is append-only across attempts.
        persisted(
            &child,
            &expected
                .iter()
                .cloned()
                .cycle()
                .take(if stop { 1 } else { 2 })
                .collect::<Vec<_>>(),
        );
    }
    events::remove_run_log_level(&parent);
}

#[tokio::test]
async fn chat_finish_closes_log_and_removes_exact_policy() {
    use std::collections::HashMap;
    let sandbox = Sandbox::new();
    let (registry, _shutdown) = spawn_test_actor().await;
    let parent = format!("chat-policy-{}", state::token_hex(8));
    let id = format!("{parent}.child");
    let gremlin = supervisor::create_chat_gremlin(
        &id,
        &super::model("openai/true"),
        "helpful",
        &sandbox.join("project"),
        &HashMap::new(),
        std::sync::Arc::new(crate::config::Config::default()),
    )
    .unwrap();
    let mut fields = serde_json::Map::new();
    fields.insert("log_level".into(), json!("warn"));
    gremlin.state.patch(&[], &fields);
    events::set_run_log_level(&parent, RunLogLevel::Debug);
    let gremlin = registry
        .register_chat_gremlin(
            id.clone(),
            gremlin,
            crate::clients::cancel::CancelToken::new(),
        )
        .await;
    assert_eq!(events::run_log_level(&id), RunLogLevel::Warn);
    let expected = probe(&id, false, false);
    registry
        .handle_run_finished(
            id.clone(),
            crate::executor::run::RunCompletion::Exit(0),
            false,
        )
        .await;
    persisted(&id, &expected);
    assert!(!registry.contains_run(&id).await);
    assert_eq!(events::run_log_level(&id), RunLogLevel::Debug);
    assert_eq!(events::run_log_level(&parent), RunLogLevel::Debug);
    events::remove_run_log_level(&parent);
    drop(gremlin);
}

#[tokio::test]
async fn dispatch_changes_live_policy_and_persists_it() {
    use std::collections::HashMap;
    use std::sync::{Arc, Mutex};
    use tokio::io::BufReader;
    let sandbox = Sandbox::new();
    let gate = Gate::new(&sandbox);
    let (registry, _shutdown) = spawn_test_actor().await;
    let id = gate.launch(&registry, None).await;
    let sessions = Arc::new(Mutex::new(HashMap::new()));
    let (client, server) = tokio::net::UnixStream::pair().unwrap();
    let (_read, write) = server.into_split();
    let writer = supervisor::SharedWriter::new(write);
    let mut reader = BufReader::new(client);
    for (request, expected) in [
        (
            json!({"id": id}),
            json!({"type": "ok", "id": id, "level": "info"}),
        ),
        (
            json!({"id": id, "level": "warn"}),
            json!({"type": "ok", "id": id, "level": "warn", "previous": "info"}),
        ),
        (
            json!({"id": id}),
            json!({"type": "ok", "id": id, "level": "warn"}),
        ),
    ] {
        supervisor::dispatch_op("log_level", &request, &registry, &writer, &sessions).await;
        let response = tokio::time::timeout(
            Duration::from_secs(5),
            crate::executor::socket::read_json_line(&mut reader),
        )
        .await
        .unwrap()
        .unwrap()
        .unwrap();
        assert_eq!(response, expected);
    }
    assert_eq!(state_json(&id)["log_level"], "warn");
    let expected = probe(&id, false, false);
    let response = supervisor::handle_stop(&json!({"id": id}), &registry).await;
    assert_eq!(response["type"], "ok", "{response}");
    persisted(&id, &expected);
    assert_eq!(events::run_log_level(&id), RunLogLevel::Info);
}

#[tokio::test]
async fn failed_level_write_preserves_live_and_saved_policy() {
    let sandbox = Sandbox::new();
    let gate = Gate::new(&sandbox);
    let (registry, _shutdown) = spawn_test_actor().await;
    let id = gate.launch(&registry, Some("warn")).await;
    let lock = Gremlin::from(id.as_str())
        .unwrap()
        .state
        .state_dir()
        .join("state.json.lock");
    fs::remove_file(&lock).unwrap();
    fs::create_dir(&lock).unwrap();
    let response =
        supervisor::ops::handle_log_level(&json!({"id": id, "level": "debug"}), &registry).await;
    fs::remove_dir(lock).unwrap();
    assert_eq!(response["type"], "error", "{response}");
    assert!(response["message"]
        .as_str()
        .unwrap()
        .contains("persist log level"));
    assert_eq!(events::run_log_level(&id), RunLogLevel::Warn);
    assert_eq!(state_json(&id)["log_level"], "warn");
    let response = supervisor::handle_stop(&json!({"id": id}), &registry).await;
    assert_eq!(response["type"], "ok", "{response}");
}
