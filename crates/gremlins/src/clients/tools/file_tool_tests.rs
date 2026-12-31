use std::path::Path;

use super::command_streams::CommandStreams;
use super::dispatch::invoke;
use super::{invoke_with_conversation, AgentLoopRuntime, CommandContext, SandboxMode};
use crate::config::RunLimits;
use crate::events::{CorrId, EventContext, EventRoute, ToolStatus};
use crate::executor::tool_streams::temporary_tool_streams;

fn runtime(cwd: &Path) -> AgentLoopRuntime {
    let limits = RunLimits::default();
    AgentLoopRuntime {
        tool_hooks: None,
        max_landscape_tool_tokens: limits.max_landscape_tool_tokens,
        max_read_tokens: limits.max_read_tokens,
        route: EventRoute::new(
            CorrId::new().with_run("tools-test"),
            EventContext::default(),
        ),
        command_context: CommandContext {
            cwd: Some(cwd.to_path_buf()),
            base_env: None,
            extra_env: None,
            command_streams: Some(CommandStreams::new(temporary_tool_streams())),
            jobs: None,
            max_tool_output_bytes: limits.max_tool_output_bytes,
        },
        sandbox: SandboxMode::Roots(vec![cwd.to_path_buf()]),
        policy: Default::default(),
        task_fn: None,
        task_jobs: None,
        turn: 0,
        id_prefix: String::new(),
        event_payload_id: "test.".to_string(),
        path_context: Default::default(),
    }
}

#[tokio::test]
async fn file_tools_decode_invalid_utf8_lossily() {
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("log.txt");
    std::fs::write(&file, b"hit \xff\n").unwrap();
    let ctx = runtime(dir.path());
    for (tool, args, expected) in [
        (
            "Grep",
            serde_json::json!({"path": dir.path(), "pattern": "hit"}),
            format!("{}:1:hit \u{fffd}", file.display()),
        ),
        (
            "Grep",
            serde_json::json!({"path": file, "pattern": "hit"}),
            format!("{}:1:hit \u{fffd}", file.display()),
        ),
        (
            "Read",
            serde_json::json!({"file_path": file}),
            "1|hit \u{fffd}\n".to_string(),
        ),
    ] {
        let text = invoke("lossy-file", tool, &ctx, &args.to_string()).await;
        assert_eq!(text, expected, "{tool}: {args}");
    }
}

#[tokio::test]
async fn continuation_hint_stays_inside_byte_budget() {
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("log.txt");
    let first = "x".repeat(77);
    std::fs::write(&file, format!("{first}\nsecond\n")).unwrap();
    let cap = format!("1|{first}\n").len() as u64;
    let mut ctx = runtime(dir.path());
    ctx.command_context.max_tool_output_bytes = cap;
    let conversation = crate::conversation::new_blank_conversation("", false, None);
    let outcome = invoke_with_conversation(
        "bounded-page",
        "Read",
        &ctx,
        &serde_json::json!({"file_path": file, "limit": 1}).to_string(),
        &crate::clients::tools::Invocation::new(
            &*conversation,
            &crate::clients::cancel::CancelToken::new(),
        ),
    )
    .await
    .unwrap();
    assert_eq!(outcome.status, ToolStatus::Failed);
    assert!(
        outcome.text.contains(&format!("Read limit of {cap} bytes")),
        "{}",
        outcome.text
    );
    assert!(outcome.text.len() as u64 <= cap, "{}", outcome.text);
}
