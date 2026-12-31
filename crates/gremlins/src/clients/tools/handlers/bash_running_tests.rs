use super::*;
use crate::clients::tools::dispatch::{invoke, invoke_with_conversation};
use crate::clients::tools::jobs::JobTable;
use crate::clients::tools::runtime::SandboxMode;
use crate::clients::tools::{CommandContext, Invocation};
use crate::events::{CorrId, EventContext, EventRoute};
use crate::executor::tool_streams::temporary_tool_streams;

fn runtime(jobs: Option<JobTable>) -> AgentLoopRuntime {
    AgentLoopRuntime {
        max_read_tokens: crate::config::RunLimits::default().max_read_tokens,
        max_landscape_tool_tokens: crate::config::RunLimits::default().max_landscape_tool_tokens,
        route: EventRoute::new(
            CorrId::new().with_run("bash-running-test"),
            EventContext::default(),
        ),
        tool_hooks: None,
        command_context: CommandContext {
            cwd: Some(std::env::temp_dir()),
            base_env: None,
            extra_env: None,
            command_streams: Some(CommandStreams::new(temporary_tool_streams())),
            jobs,
            max_tool_output_bytes: crate::config::RunLimits::default().max_tool_output_bytes,
        },
        sandbox: SandboxMode::AllowAll,
        policy: crate::clients::tools::runtime::ToolPolicy {
            allowed_tools: None,
            ..Default::default()
        },
        task_fn: None,
        task_jobs: None,
        turn: 0,
        id_prefix: String::new(),
        event_payload_id: String::new(),
        path_context: Default::default(),
    }
}

const GATED_COMMAND: &str =
    "printf 'before\\n'; while [ ! -f release ]; do sleep 0.01; done; printf 'after\\n'";

fn stream_uri(output: &str) -> &str {
    output
        .lines()
        .find(|line| line.starts_with("bash://"))
        .expect("Bash should return a stream URI")
}

async fn read_stream(ctx: &AgentLoopRuntime, uri: &str) -> String {
    invoke(
        "read-output",
        "Read",
        ctx,
        &serde_json::json!({"file_path": uri}).to_string(),
    )
    .await
}

async fn wait_for_output(ctx: &AgentLoopRuntime, uri: &str, expected: &str) {
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            if read_stream(ctx, uri).await == expected {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("expected command output should become readable");
}

#[tokio::test]
async fn background_survives_dropping_turn_future() {
    let dir = tempfile::tempdir().unwrap();
    let commands = JobTable::new();
    let mut ctx = runtime(Some(commands.clone()));
    ctx.command_context.cwd = Some(dir.path().to_path_buf());
    let turn_ctx = ctx.clone();
    let (sender, receiver) = oneshot::channel();
    let mut turn = Box::pin(async move {
        let conv = crate::conversation::new_blank_conversation("", false, None);
        let result = invoke_with_conversation(
            "turn-bash",
            "Bash",
            &turn_ctx,
            &serde_json::json!({"command": GATED_COMMAND, "run_in_background": true}).to_string(),
            &Invocation::new(&*conv, &crate::clients::cancel::CancelToken::new()),
        )
        .await
        .unwrap();
        assert!(result.text.starts_with("[running in background]\n"));
        assert_eq!(result.status, ToolStatus::Running);
        sender.send(result.text).unwrap();
        std::future::pending::<()>().await;
    });
    let output = tokio::time::timeout(Duration::from_secs(10), async {
        tokio::select! {
            result = receiver => result.unwrap(),
            _ = &mut turn => panic!("turn should remain pending"),
        }
    })
    .await
    .expect("turn should hand off the command");
    let uri = stream_uri(&output);
    wait_for_output(&ctx, uri, "1|before\n").await;
    drop(turn);
    std::fs::write(dir.path().join("release"), "").unwrap();
    wait_for_output(&ctx, uri, "1|before\n2|after\n").await;
    commands.stop_all().await;
}

#[tokio::test]
async fn background_output_is_readable_after_pipe_closure_before_exit() {
    let dir = tempfile::tempdir().unwrap();
    let commands = JobTable::new();
    let mut ctx = runtime(Some(commands.clone()));
    ctx.command_context.cwd = Some(dir.path().to_path_buf());
    ctx.command_context.command_streams = Some(CommandStreams::new(
        crate::executor::tool_streams::running_bash_tool_streams(&dir),
    ));
    let outcome = bash_invoke(
        &ctx,
        &serde_json::json!({
            "command": "printf 'marker\\n'; exec 1>&- 2>&-; while [ ! -f release ]; do sleep 0.01; done",
            "run_in_background": true,
        })
        .to_string(),
        "closed-output",
    )
    .await;
    assert_eq!(outcome.status, ToolStatus::Running);
    let output = outcome.text;
    let uri = stream_uri(&output);
    wait_for_output(&ctx, uri, "1|marker\n").await;
    assert_eq!(commands.list()[0]["state"], "running");
    std::fs::write(dir.path().join("release"), "").unwrap();
    commands.stop_all().await;
    assert_eq!(read_stream(&ctx, uri).await, "1|marker\n");
}

#[tokio::test]
async fn explicit_background_metadata_honors_five_byte_budget() {
    let commands = JobTable::new();
    let mut ctx = runtime(Some(commands.clone()));
    ctx.command_context.max_tool_output_bytes = 5;
    let outcome = bash_invoke(
        &ctx,
        r#"{"command":"sleep 10","run_in_background":true}"#,
        "tiny-cap",
    )
    .await;
    assert!(outcome.text.len() <= 5, "{:?}", outcome.text);
    assert_eq!(outcome.status, ToolStatus::Running);
    let id = commands.list()[0]["id"].as_str().unwrap().to_owned();
    let output = commands.output(&id).await.unwrap();
    assert!(
        output.len() <= 5,
        "background output must fit its byte cap: {output:?}"
    );
    commands.stop_all().await;
}

#[tokio::test]
async fn chat_timeout_includes_first_output_and_stream_contains_all_output_once() {
    let dir = tempfile::tempdir().unwrap();
    let commands = JobTable::new();
    let mut ctx = runtime(Some(commands.clone()));
    ctx.command_context.cwd = Some(dir.path().to_path_buf());
    let conv = crate::conversation::new_blank_conversation("", false, None);
    let args = serde_json::json!({"command": GATED_COMMAND, "timeout": 1}).to_string();
    let result = tokio::time::timeout(
        Duration::from_secs(10),
        invoke_with_conversation(
            "chat-timeout",
            "Bash",
            &ctx,
            &args,
            &Invocation::new(&*conv, &crate::clients::cancel::CancelToken::new()),
        ),
    )
    .await
    .expect("chat timeout should hand off without waiting for release")
    .unwrap();
    assert!(result.text.starts_with("[still running in background]\n"));
    assert!(result.text.ends_with("]\nbefore\n"), "{}", result.text);
    assert_eq!(result.status, ToolStatus::Running);
    let uri = stream_uri(&result.text);
    assert_eq!(read_stream(&ctx, uri).await, "1|before\n");
    std::fs::write(dir.path().join("release"), "").unwrap();
    wait_for_output(&ctx, uri, "1|before\n2|after\n").await;
    commands.stop_all().await;
}

#[tokio::test]
async fn bash_display_table() {
    use crate::events::DisplayEnd;

    let cases = [
        (
            "success",
            "printf 'first\nlast\n'",
            false,
            "first\nlast\n".to_owned(),
            None,
        ),
        (
            "failure",
            "printf 'failed\n'; exit 2",
            false,
            "failed\n".to_owned(),
            Some("exit 2"),
        ),
        (
            "timeout",
            "printf 'waiting\n'; sleep 60",
            false,
            "waiting\n".to_owned(),
            Some("timeout"),
        ),
        (
            "object",
            "printf '{\"a\":1,\"b\":2}'",
            false,
            "JSON object, 2 keys".to_owned(),
            None,
        ),
        (
            "array",
            "printf '[1,2,3]'",
            false,
            "JSON array, 3 items".to_owned(),
            None,
        ),
        (
            "embedded JSON",
            "printf 'result: {\"a\":1}'",
            false,
            "result: {\"a\":1}".to_owned(),
            None,
        ),
        (
            "long tail",
            "printf '%05000d\\nend\\n' 0",
            false,
            format!("{}\nend\n", "0".repeat(4091)),
            None,
        ),
        ("background", "true", true, String::new(), None),
    ];
    for (name, command, background, expected, note) in cases {
        let ctx = runtime(background.then(JobTable::new));
        let result = bash_invoke(
            &ctx,
            &serde_json::json!({"command": command, "timeout": 1, "run_in_background": background})
                .to_string(),
            name,
        )
        .await;
        let expected = if background {
            stream_uri(&result.text).to_owned()
        } else {
            expected
        };
        assert_eq!(result.display.text, expected, "{name}");
        assert_eq!(result.display.note.as_deref(), note, "{name}");
        assert_eq!(
            result.display.keep,
            if background {
                DisplayEnd::Start
            } else {
                DisplayEnd::End
            },
            "{name}"
        );
    }
}
