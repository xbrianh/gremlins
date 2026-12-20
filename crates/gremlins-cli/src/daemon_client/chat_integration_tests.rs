//! Chat policy exercised through the real session and an in-memory transport.
use super::replay_tests::scenario;
use super::{
    test_transport::{bounded, FakeTransport, Opening, Operation, Request},
    transport::ReplyEnvelope,
    DaemonSession, Execution, SessionEvent, SessionRequest,
};
use gremlins::events::EventKind;
use serde_json::{json, Value};
use std::io::Write;
use std::{
    future::Future,
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc, Mutex,
    },
};
use tokio::sync::{mpsc, oneshot};

struct Fixture {
    transport: Arc<FakeTransport>,
    session: Arc<DaemonSession>,
    requests: mpsc::UnboundedReceiver<Request>,
    opens: mpsc::UnboundedReceiver<Opening>,
    operations: mpsc::UnboundedReceiver<Operation>,
    events: mpsc::Receiver<SessionEvent>,
}
impl Fixture {
    fn new() -> Self {
        let (requests_tx, requests) = mpsc::unbounded_channel();
        let (opens_tx, opens) = mpsc::unbounded_channel();
        let (operations_tx, operations) = mpsc::unbounded_channel();
        let transport = Arc::new(FakeTransport {
            session_id: "owner",
            requests: requests_tx,
            opens: opens_tx,
            operations: operations_tx,
            closed: AtomicBool::new(false),
            before_write: Mutex::new(None),
            write_entered: tokio::sync::Notify::new(),
        });
        let mut session = DaemonSession::from_transport(transport.clone(), "reserved".into());
        let events = session.take_events();
        Self {
            transport,
            session: Arc::new(session),
            requests,
            opens,
            operations,
            events,
        }
    }
    fn submit(&self, turn: &str) -> impl Future<Output = Result<Value, String>> + Send + 'static {
        let request = json!({"op":"chat", "message":"hello", "turn":turn});
        self.session.submit_chat_request(async move { request })
    }
    async fn request(&mut self, turn: &str) -> oneshot::Sender<Result<ReplyEnvelope, String>> {
        let (request, reply) = bounded(self.requests.recv()).await.unwrap();
        assert_eq!(
            request,
            json!({"op":"chat", "message":"hello", "turn":turn, "session_id":"owner"})
        );
        reply
    }
    async fn event(&mut self) -> SessionEvent {
        bounded(self.events.recv()).await.unwrap()
    }
    async fn raw(&mut self) -> Value {
        let SessionEvent::Raw(frame) = self.event().await else {
            unreachable!()
        };
        frame
    }
    fn no_events(&mut self) {
        assert!(self.events.try_recv().is_err());
    }
    async fn chunk(&mut self, run: &str, turn: &str) {
        append(
            run,
            &[record(
                run,
                turn,
                json!({"type":"stream_chunk", "text":"early"}),
            )],
        );
        let SessionEvent::Chat((event, actual_turn, execution, context)) = self.event().await
        else {
            panic!("expected chat output")
        };
        assert!(matches!(event, EventKind::StreamChunk { text } if text == "early"));
        assert_eq!(actual_turn.as_deref(), Some(turn));
        assert_eq!(
            context.unwrap().corr_id.to_string(),
            format!("r:{run}:x:execution:q:{turn}:y:agent")
        );
        let execution = execution.unwrap();
        assert_eq!(execution.run_id, run);
        assert_eq!(execution.stage_run_id, "execution");
        assert_eq!(execution.nonce, 0);
    }
    async fn clear(&mut self) {
        let session = self.session.clone();
        let clear = tokio::spawn(async move { session.clear().await });
        let Operation::Request {
            control,
            request,
            reply,
        } = bounded(self.operations.recv()).await.unwrap()
        else {
            panic!("expected replace_chat")
        };
        assert!(!control);
        assert_eq!(request, json!({"op":"replace_chat"}));
        reply
            .send(Ok(json!({"type":"ok", "chat_run_id":"next"})))
            .unwrap();
        bounded(clear).await.unwrap().unwrap();
    }
}
fn record(run: &str, turn: &str, event: Value) -> Value {
    json!({"ts":1,"seq":1,"corr_id":format!("r:{run}:x:execution:q:{turn}:y:agent"),"event":event})
}
fn append_bytes(run: &str, bytes: &[u8]) {
    let dir = gremlins::config::state_root().join(format!("{run}-0001"));
    std::fs::create_dir_all(&dir).unwrap();
    std::fs::write(dir.join("state.json"), json!({"id":run}).to_string()).unwrap();
    std::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(dir.join("log"))
        .unwrap()
        .write_all(bytes)
        .unwrap();
}
fn append(run: &str, records: &[Value]) {
    append_bytes(
        run,
        records
            .iter()
            .map(|record| format!("{record}\n"))
            .collect::<String>()
            .as_bytes(),
    );
}
fn ack(reply: oneshot::Sender<Result<ReplyEnvelope, String>>, run: &str) {
    reply.send(Ok(ReplyEnvelope {
        value: json!({"type":"ok", "enqueued":true, "session_id":"owner", "chat_run_id":run, "__client_reply_order":99}),
        order: 1,
    })).unwrap();
}

#[tokio::test]
async fn empty_wake_skips_enqueue_confirmation_only_for_wake_requests() {
    let mut f = Fixture::new();
    let wake = tokio::spawn(
        f.session
            .submit_chat_request(async { json!({"wake":true, "turn":"wake-one"}) }),
    );
    let (request, reply) = bounded(f.requests.recv()).await.unwrap();
    assert_eq!(request["wake"], true);
    let empty = || ReplyEnvelope {
        value: json!({"type":"ok", "started":false, "__client_reply_order":99}),
        order: 1,
    };
    reply.send(Ok(empty())).unwrap();
    assert_eq!(
        bounded(wake).await.unwrap().unwrap(),
        json!({"type":"ok", "started":false})
    );
    f.no_events();

    let prompt = tokio::spawn(f.submit("ordinary"));
    f.request("ordinary").await.send(Ok(empty())).unwrap();
    assert_eq!(
        bounded(prompt).await.unwrap().unwrap_err(),
        "unexpected session_chat enqueue acknowledgment"
    );
    f.session.close().await;
}

scenario!(
    stalled_home_delivers_every_record_and_reuses_its_reader,
    async {
        let mut f = Fixture::new();
        let first = tokio::spawn(f.submit("one"));
        let reply = f.request("one").await;
        f.chunk("reserved", "one").await;
        let capacity = f.events.max_capacity();
        for _ in 0..capacity {
            f.session
                .sender
                .try_send(SessionEvent::Raw(json!({"type":"filler"})))
                .unwrap();
        }
        let mut expected = Vec::new();
        let mut records = Vec::new();
        for number in 0..1100 {
            let event = json!({"type":"stream_chunk", "text":number.to_string()});
            expected.push(event.clone());
            records.push(record("reserved", "one", event));
        }
        for _ in 0..2 {
            let event = json!({"type":"stream_chunk", "text":"identical"});
            expected.push(event.clone());
            records.push(record("reserved", "one", event));
        }
        let tool = json!({"type":"tool_result", "id":"call-1", "name":"bash", "call":"echo finished", "output":"finished", "status":"succeeded"});
        // Use the event's public representation to keep this fixture realistic.
        let tool: EventKind = serde_json::from_value(tool).unwrap();
        let tool = serde_json::to_value(tool).unwrap();
        expected.push(tool.clone());
        records.push(record("reserved", "one", tool));
        records.push(record(
            "child",
            "one",
            json!({"type":"stream_chunk", "text":"not HOME"}),
        ));
        append("reserved", &records);
        append_bytes("reserved", b"!\n");
        let done = json!({"type":"done", "text":"finished é", "summary":"complete"});
        let done: EventKind = serde_json::from_value(done).unwrap();
        let done = serde_json::to_value(done).unwrap();
        expected.push(done.clone());
        let final_line = format!("{}\n", record("reserved", "one", done));
        let split = final_line.find('é').unwrap() + 1;
        append_bytes("reserved", &final_line.as_bytes()[..split]);
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        append_bytes("reserved", &final_line.as_bytes()[split..]);
        assert_eq!(f.events.len(), capacity);
        assert!(!first.is_finished());
        for _ in 0..capacity {
            assert_eq!(f.raw().await["type"], "filler");
        }
        for expected in expected {
            let SessionEvent::Chat((event, turn, _, _)) = f.event().await else {
                panic!("expected transcript record")
            };
            assert_eq!(serde_json::to_value(event).unwrap(), expected);
            assert_eq!(turn.as_deref(), Some("one"));
        }
        ack(reply, "reserved");
        assert!(bounded(first)
            .await
            .unwrap()
            .unwrap()
            .get("__client_reply_order")
            .is_none());
        assert_eq!(f.raw().await["id"], "reserved");
        let second = tokio::spawn(
            f.session
                .submit_chat_request(async { json!({"message":"hello"}) }),
        );
        let (request, reply) = bounded(f.requests.recv()).await.unwrap();
        let turn = request["turn"].as_str().unwrap();
        assert!(!turn.is_empty());
        f.chunk("reserved", turn).await;
        ack(reply, "reserved");
        bounded(second).await.unwrap().unwrap();
        assert!(f.opens.try_recv().is_err());
        f.session.close().await;
        assert!(f.transport.closed.load(Ordering::SeqCst));
    }
);

scenario!(
    turnless_background_events_follow_current_run_across_retirement,
    async {
        let mut f = Fixture::new();
        let prompt = tokio::spawn(f.submit("one"));
        let reply = f.request("one").await;
        let started =
            json!({"type":"background_started", "id":"bg-1", "command":"sleep 30", "pgid":123});
        let exited = json!({"type":"background_exited", "id":"bg-1", "command":"sleep 30", "state":"stopped", "duration_secs":2.5});
        for payload in [&started, &exited] {
            append(
                "reserved",
                &[json!({"ts":1,"seq":1,"corr_id":"r:reserved","event":payload})],
            );
            let SessionEvent::Chat((event, turn, execution, context)) = f.event().await else {
                panic!("expected background event")
            };
            assert_eq!(serde_json::to_value(event).unwrap(), *payload);
            assert!(turn.is_none());
            assert!(execution.is_none());
            assert_eq!(context.unwrap().corr_id.to_string(), "r:reserved");
        }
        ack(reply, "confirmed");
        assert_eq!(f.raw().await["id"], "confirmed");
        bounded(prompt).await.unwrap().unwrap();
        for payload in [&started, &exited] {
            append(
                "confirmed",
                &[
                    json!({"ts":1,"seq":3,"corr_id":"r:reserved","event":payload}),
                    json!({"ts":1,"seq":4,"corr_id":"r:confirmed","event":payload}),
                ],
            );
            let SessionEvent::Chat((event, turn, execution, context)) = f.event().await else {
                panic!("expected current background event")
            };
            assert_eq!(serde_json::to_value(event).unwrap(), *payload);
            assert!(turn.is_none());
            assert!(execution.is_none());
            assert_eq!(context.unwrap().corr_id.to_string(), "r:confirmed");
        }
        f.no_events();
        f.session.close().await;
    }
);

scenario!(
    changed_identity_cancels_old_output_before_waiting_for_queue_capacity,
    async {
        let mut f = Fixture::new();
        let prompt = tokio::spawn(f.submit("one"));
        let reply = f.request("one").await;
        for _ in 0..f.events.max_capacity() {
            f.session
                .sender
                .try_send(SessionEvent::Raw(json!({"type":"filler"})))
                .unwrap();
        }
        append(
            "reserved",
            &[record(
                "reserved",
                "one",
                json!({"type":"stream_chunk","text":"obsolete"}),
            )],
        );
        append(
            "confirmed",
            &[record(
                "confirmed",
                "one",
                json!({"type":"stream_chunk","text":"already here"}),
            )],
        );
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        ack(reply, "confirmed");
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        loop {
            let event = f.event().await;
            assert!(
                matches!(event, SessionEvent::Raw(_)),
                "old output escaped cancellation"
            );
            if matches!(event, SessionEvent::Raw(ref frame) if frame["type"] == "session_chat_run_identity")
            {
                break;
            }
        }
        bounded(prompt).await.unwrap().unwrap();
        let SessionEvent::Chat((EventKind::StreamChunk { text }, _, _, _)) = f.event().await else {
            panic!("expected replacement output")
        };
        assert_eq!(text, "already here");
        let second = tokio::spawn(f.submit("two"));
        let reply = f.request("two").await;
        f.chunk("confirmed", "two").await;
        ack(reply, "confirmed");
        bounded(second).await.unwrap().unwrap();
        assert_eq!(f.raw().await["id"], "confirmed");
        for _ in 0..f.events.max_capacity() {
            f.session
                .sender
                .try_send(SessionEvent::Raw(json!({"type":"filler"})))
                .unwrap();
        }
        append(
            "confirmed",
            &[record(
                "confirmed",
                "two",
                json!({"type":"stream_chunk","text":"discard on clear"}),
            )],
        );
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        bounded(f.clear()).await;
        f.session.close().await;
    }
);

#[tokio::test]
async fn clear_retires_pending_and_unpolled_submits_and_failed_replacement_can_retry() {
    let mut f = Fixture::new();
    let held = f.submit("held");
    let prompt = tokio::spawn(f.submit("pending"));
    let pending_reply = f.request("pending").await;
    let session = f.session.clone();
    let clearing = tokio::spawn(async move { session.clear().await });
    pending_reply.send(Err("retired".into())).unwrap();
    let Operation::Request { request, reply, .. } = bounded(f.operations.recv()).await.unwrap()
    else {
        panic!("expected replacement")
    };
    assert_eq!(request["op"], "replace_chat");
    reply.send(Err("replacement failed".into())).unwrap();
    assert_eq!(
        bounded(clearing).await.unwrap().unwrap_err(),
        "replacement failed"
    );
    assert!(bounded(prompt).await.unwrap().is_err());
    assert!(f.session.retired.load(Ordering::SeqCst));
    assert!(bounded(f.submit("retired")).await.is_err());
    f.clear().await;
    assert!(!f.session.retired.load(Ordering::SeqCst));
    assert_eq!(f.session.chat_run_id().await, "next");
    assert!(bounded(held).await.is_err());
    assert!(f.requests.try_recv().is_err());
    assert!(f.opens.try_recv().is_err());
    f.no_events();
    let fresh = tokio::spawn(f.submit("fresh"));
    ack(f.request("fresh").await, "next");
    bounded(fresh).await.unwrap().unwrap();
    // The failed replacement and successful retry each retire an epoch.
    assert_eq!(f.raw().await["epoch"], 2);
    f.session.close().await;
}

#[tokio::test]
async fn release_input_follows_enqueue_without_waiting_for_final_receipt() {
    let mut f = Fixture::new();
    let execution = Execution {
        run_id: "run".into(),
        stage_run_id: "stage".into(),
        nonce: 42,
    };
    let command = json!({"type":"text", "text":"hello"});
    f.session.request_async(
        json!("input"),
        SessionRequest::Input {
            execution: execution.clone(),
            command: command.clone(),
        },
    );
    f.session.release_input(execution.clone());
    let Operation::Input {
        execution: actual,
        command: actual_command,
        reply,
    } = bounded(f.operations.recv()).await.unwrap()
    else {
        panic!("expected input")
    };
    assert_eq!(actual, execution);
    assert_eq!(actual_command, command);
    let Some(Operation::Release(released)) = bounded(f.operations.recv()).await else {
        panic!("expected release")
    };
    assert_eq!(released, execution);
    reply.send(Err("stale execution".into())).unwrap();
    let SessionEvent::Request { tag, result } = f.event().await else {
        unreachable!()
    };
    assert_eq!(tag, json!("input"));
    assert_eq!(result, Err("stale execution".into()));
    f.session.close().await;
}

#[tokio::test]
async fn per_run_log_level_control_requests_preserve_json_and_report_errors() {
    let mut f = Fixture::new();
    for (id, level, response, expected) in [
        (
            Some("run-123"),
            None,
            Ok(json!({"type":"ok", "id":"run-123", "level":"info"})),
            json!({"op":"log_level", "id":"run-123"}),
        ),
        (
            Some("run-123"),
            Some("debug"),
            Ok(json!({"type":"ok", "id":"run-123", "level":"debug", "previous":"info"})),
            json!({"op":"log_level", "id":"run-123", "level":"debug"}),
        ),
        (
            Some("run-123"),
            Some("invalid"),
            Ok(json!({"type":"error", "message":"invalid log level"})),
            json!({"op":"log_level", "id":"run-123", "level":"invalid"}),
        ),
    ] {
        let session = f.session.clone();
        let task = tokio::spawn(async move {
            session
                .execute(SessionRequest::LogLevel {
                    id: id.map(str::to_owned),
                    level: level.map(str::to_owned),
                })
                .await
        });
        let Operation::Request {
            control,
            request,
            reply,
        } = bounded(f.operations.recv()).await.unwrap()
        else {
            panic!("expected control request")
        };
        assert!(control);
        assert_eq!(request, expected);
        let result = match &response {
            Ok(value) if value["type"] == "error" => {
                Err(value["message"].as_str().unwrap().to_owned())
            }
            _ => response.clone(),
        };
        reply.send(response).unwrap();
        assert_eq!(bounded(task).await.unwrap(), result);
    }
    f.session.close().await;
}

#[tokio::test]
async fn bounded_events_preserve_request_results_across_a_full_queue() {
    let mut f = Fixture::new();
    let capacity = f.events.max_capacity();
    assert!(
        capacity > 0 && capacity <= 4096,
        "unexpected event capacity: {capacity}"
    );
    let count = capacity + 1;
    // Leave the consumer idle while completing more requests than the queue holds.
    for tag in 0..count {
        let (operation, control, expected) = match tag {
            0 => (
                SessionRequest::Snapshot { id: "agent".into() },
                true,
                json!({"op":"snapshot", "id":"agent"}),
            ),
            1 => (
                SessionRequest::CancelChat {
                    turn: Some("turn".into()),
                    mode: "interrupt".into(),
                },
                false,
                json!({"op":"cancel_chat", "turn":"turn", "mode":"interrupt"}),
            ),
            2 => (
                SessionRequest::SetModel {
                    model: "model".into(),
                    project_root: "/project".into(),
                },
                true,
                json!({"op":"model", "model":"model", "project_root":"/project"}),
            ),
            3 => (
                SessionRequest::Config {
                    project_root: "/project".into(),
                },
                true,
                json!({"op":"config", "project_root":"/project"}),
            ),
            4 => (
                SessionRequest::ClearModel {
                    project_root: "/project".into(),
                },
                true,
                json!({"op":"model", "clear":true, "project_root":"/project"}),
            ),
            5 => (
                SessionRequest::Launch {
                    definition: "demo".into(),
                    args: vec![],
                    project_root: "/project".into(),
                },
                true,
                json!({"op":"launch", "definition":"demo", "args":[], "project_root":"/project"}),
            ),
            _ => (SessionRequest::Model, false, json!({"op":"chat_model"})),
        };
        f.session.request_async(json!(tag), operation);
        let Operation::Request {
            control: actual,
            request,
            reply,
        } = bounded(f.operations.recv()).await.unwrap()
        else {
            panic!("expected request")
        };
        assert_eq!(actual, control);
        assert_eq!(request, expected);
        reply.send(Ok(json!({"type":"ok"}))).unwrap();
    }
    let mut seen = vec![false; count];
    for _ in 0..count {
        let SessionEvent::Request { tag, result } = bounded(f.events.recv()).await.unwrap() else {
            panic!("expected request result")
        };
        assert_eq!(result.unwrap(), json!({"type":"ok"}));
        let tag = tag.as_u64().unwrap() as usize;
        assert!(!seen[tag], "duplicate result");
        seen[tag] = true;
    }
    assert!(seen.into_iter().all(|seen| seen));
    f.session.close().await;
}

#[tokio::test]
async fn retirement_waits_for_a_held_wire_write_before_replacing_chat() {
    let mut f = Fixture::new();
    let (release, held) = oneshot::channel();
    *f.transport.before_write.lock().unwrap() = Some(held);
    let prompt = tokio::spawn(f.submit("held-write"));
    bounded(f.transport.write_entered.notified()).await;
    let session = f.session.clone();
    let clearing = tokio::spawn(async move { session.clear().await });
    bounded(async {
        while !f.session.retired.load(Ordering::SeqCst) {
            tokio::task::yield_now().await;
        }
    })
    .await;
    assert!(
        f.operations.try_recv().is_err(),
        "replacement overtook a pending write"
    );
    assert!(f.requests.try_recv().is_err());
    release.send(()).unwrap();
    let reply = f.request("held-write").await;
    assert!(
        f.operations.try_recv().is_err(),
        "replacement overtook the old request"
    );
    ack(reply, "obsolete");
    assert!(bounded(prompt).await.unwrap().is_err());
    let Operation::Request { request, reply, .. } = bounded(f.operations.recv()).await.unwrap()
    else {
        panic!("expected replacement")
    };
    assert_eq!(request["op"], "replace_chat");
    reply
        .send(Ok(json!({"type":"ok", "chat_run_id":"next"})))
        .unwrap();
    bounded(clearing).await.unwrap().unwrap();
    assert_eq!(f.session.chat_run_id().await, "next");
    f.no_events();
    assert!(f.opens.try_recv().is_err());
    assert!(
        f.requests.try_recv().is_err(),
        "stale prompt reached replacement chat"
    );
    f.session.close().await;
}
