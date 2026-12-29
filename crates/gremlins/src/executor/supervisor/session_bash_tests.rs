use super::*;
use crate::clients::tools::{invoke_with_conversation, AgentLoopRuntime, SandboxMode};
use crate::events::{CorrId, EventContext, EventRoute};
use crate::model_uri::ModelURI;
use crate::test_support::Sandbox;
use serde_json::json;

async fn request(value: Value, registry: &Arc<RunRegistry>, session: &SessionTaskHandle) -> Value {
    let (client, server) = tokio::net::UnixStream::pair().unwrap();
    let (_read, write) = server.into_split();
    let writer = ReplyWriter::new(write);
    handle_session_op(
        "background",
        &value,
        &writer,
        &SessionRegistry::default(),
        registry,
        session,
    )
    .await;
    drop(writer);
    let mut reader = BufReader::new(client);
    let response = socket::read_json_line(&mut reader).await.unwrap().unwrap();
    let run_id = match session.get_chat_handle().await {
        Some(handle) => Some(handle.id),
        None => session.get_chat_run_id().await,
    };
    assert_eq!(response["run_id"], json!(run_id));
    let expected_type = value
        .get("expected_type")
        .and_then(Value::as_str)
        .unwrap_or("ok");
    assert_eq!(response["type"], expected_type, "{response}");
    response
}

#[tokio::test]
async fn session_background_lifecycle() {
    tokio::time::timeout(std::time::Duration::from_secs(20), async {
        let sandbox = Sandbox::new();
        let (shutdown, _) = watch::channel(false);
        let registry = Arc::new(RunRegistry::new(shutdown));
        let session = super::super::session_task::spawn_session_task(
            sandbox.path().to_path_buf(),
            "sess-background".into(),
            registry.clone(),
            None,
        );
        let list = request(
            json!({"action":"list", "req_id":"empty"}),
            &registry,
            &session,
        )
        .await;
        assert_eq!(list["commands"], json!([]));
        let id = registry.reserve_chat_id().await.unwrap();
        assert!(session.reserve_chat_run_id(id.clone()).await);
        let reserved = request(json!({"action":"list", "req_id":"reserved"}), &registry, &session).await;
        assert_eq!(reserved["run_id"], id);
        assert_eq!(reserved["commands"], json!([]));
        for action in ["output", "stop"] {
            let error = request(json!({"action":action,"id":"bash://missing","req_id":action,"expected_type":"error"}), &registry, &session).await;
            assert_eq!(error["message"], "unknown command: bash://missing");
        }
        let lock = registry.lock_inactive(&id).await.unwrap();
        let gremlin = crate::executor::gremlin::Gremlin::init_chat(
            &id,
            &ModelURI::parse("openai/true").unwrap(),
            "helpful",
            sandbox.path(),
            &Default::default(),
         std::sync::Arc::new(crate::config::Config::default()))
        .unwrap();
        let commands = gremlin.command_context(None).background_commands.unwrap();
        let streams = gremlin.command_context(None).command_streams;
        let handle = super::super::chat::spawn_chat_gremlin(
            gremlin,
            lock,
            registry.clone(),
            session.clone(),
        )
        .await
        .unwrap();
        assert_eq!(session.get_chat_handle().await.unwrap().id, handle.id);
        // During a turn the driver owns the gremlin, outside the parked map.
        let gremlin = session.take_gremlin(&id).await.unwrap();
        let runtime = AgentLoopRuntime {
            max_read_tokens: crate::config::RunLimits::default().max_read_tokens,
            max_landscape_tool_tokens: None,
            route: EventRoute::new(CorrId::new().with_run(&id), EventContext::default()),
            command_context: crate::clients::tools::CommandContext {
                cwd: Some(sandbox.path().to_path_buf()),
                command_streams: streams,
                background_commands: Some(commands.clone()),
                extra_env: None,
                base_env: None,
                max_tool_output_bytes: crate::config::RunLimits::default().max_tool_output_bytes,
            },
            tool_hooks: None,
            sandbox: SandboxMode::AllowAll,
            policy: crate::clients::tools::ToolPolicy { allowed_tools: None, ..Default::default() },
            task_fn: None,
            turn: 0,
            id_prefix: String::new(),
            event_payload_id: String::new(),
            path_context: Default::default(),
        };
        let (_subscription, mut events) = crate::events::subscribe_run(&id);
        let natural_command =
            "while [ ! -e finish-background ]; do sleep 0.01; done; printf natural-output; exit 7";
        let command = "printf session-background-output; exec sleep 300";
        let mut ids = Vec::new();
        for (call, text) in [
            ("natural-background", natural_command),
            ("session-background", command),
        ] {
            let conversation = crate::conversation::new_blank_conversation("", false, None);
            let args = &json!({"command":text,"timeout":1}).to_string();
            let outcome = invoke_with_conversation(
                call,
                "Bash",
                &runtime,
                args,
                conversation.as_ref(),
            ).await.unwrap();
            assert_eq!(outcome.status, crate::events::ToolStatus::Running);
            ids.push(
                outcome.text
                    .split("bash://")
                    .nth(1)
                    .unwrap()
                    .lines()
                    .next()
                    .unwrap()
                    .to_owned(),
            );
        }
        let natural_id = &ids[0];
        let command_id = &ids[1];
        let list = request(json!({"action":"list", "req_id":1}), &registry, &session).await;
        assert_eq!(list["commands"].as_array().unwrap().len(), 2);
        assert_eq!(list["commands"][0]["id"], *command_id);
        assert_eq!(list["commands"][1]["id"], *natural_id);
        for row in list["commands"].as_array().unwrap() {
            assert_eq!(row["state"], "running");
            assert!(row["duration_secs"].as_f64().unwrap().is_finite());
        }
        for action in ["output", "stop"] {
            let error = request(json!({"action":action,"id":"bash://missing","req_id":action,"expected_type":"error"}), &registry, &session).await;
            assert_eq!(error["message"], "unknown command: bash://missing");
        }
        let prefix = &command_id[..command_id.len() - 1];
        let output = request(
            json!({"action":"output", "id":prefix, "req_id":2}),
            &registry,
            &session,
        )
        .await;
        assert!(output["output"]
            .as_str()
            .unwrap()
            .contains("session-background-output"));
        std::fs::write(sandbox.path().join("finish-background"), "").unwrap();
        loop {
            let list = request(json!({"action":"list", "req_id":3}), &registry, &session).await;
            assert_eq!(list["commands"][0]["id"], *command_id);
            assert_eq!(list["commands"][0]["state"], "running");
            if list["commands"][1]["state"] == "exit 7" {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
        let stopped = request(
            json!({"action":"stop", "id":prefix, "req_id":4}),
            &registry,
            &session,
        )
        .await;
        assert!(stopped["message"].as_str().unwrap().contains("stopped"));
        let list = request(json!({"action":"list", "req_id":5}), &registry, &session).await;
        assert_eq!(list["commands"][0]["state"], "stopped");
        assert_eq!(list["commands"][1]["state"], "exit 7");
        let again = request(json!({"action":"list", "req_id":6}), &registry, &session).await;
        assert_eq!(list["commands"], again["commands"]);
        let output = request(
            json!({"action":"output", "id":natural_id, "req_id":7}),
            &registry,
            &session,
        )
        .await;
        assert!(output["output"]
            .as_str()
            .unwrap()
            .contains("natural-output"));
        let notices = commands.notices().0;
        assert!(notices.contains("background finished: stopped"));
        let mut lifecycle = Vec::new();
        while lifecycle.len() < 4 {
            let crate::events::Recv::Event(event) = events.recv().await else {
                panic!("event stream closed");
            };
            match event.kind() {
                crate::events::EventKind::BackgroundStarted {
                    id: event_id,
                    command: text,
                    pgid,
                } => {
                    assert_eq!(event.corr_id(), &CorrId::new().with_run(&id));
                    assert_eq!(
                        text,
                        if event_id == natural_id {
                            natural_command
                        } else {
                            command
                        }
                    );
                    assert!(pgid.is_some());
                    lifecycle.push((event_id.clone(), "started".to_owned()));
                }
                crate::events::EventKind::BackgroundExited {
                    id: event_id,
                    command: text,
                    state,
                    duration_secs,
                } => {
                    assert_eq!(event.corr_id(), &CorrId::new().with_run(&id));
                    assert_eq!(
                        text,
                        if event_id == natural_id {
                            natural_command
                        } else {
                            command
                        }
                    );
                    assert!(duration_secs.is_finite() && *duration_secs >= 1.0);
                    lifecycle.push((event_id.clone(), state.clone()));
                }
                _ => {}
            }
        }
        assert_eq!(
            lifecycle,
            vec![
                (natural_id.clone(), "started".into()),
                (command_id.clone(), "started".into()),
                (natural_id.clone(), "exit 7".into()),
                (command_id.clone(), "stopped".into())
            ]
        );
        assert!(session.reinsert_gremlin(&id, gremlin).await);
        registry.stop_run(&id).await;
        session.teardown(true).await;
    })
    .await
    .expect("session background operations must finish without waiting for a chat turn");
}
