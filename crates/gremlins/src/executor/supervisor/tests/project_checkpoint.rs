//! Launch assigns the project identity before publishing a run's first key.
#![allow(clippy::await_holding_lock)]

use std::{fs, sync::Arc};

use serde_json::{json, Value};
use tokio::io::{AsyncBufReadExt, BufReader};

use super::{create_session, teardown_session, test_registry};
use crate::clients::agent::scripted::{named_mock, reply_turn, ScriptedBackend};
use crate::clients::client::install_test_backend;
use crate::executor::gremlin::Attempt;
use crate::executor::supervisor::{chat::handle_chat, handle_launch, rpc::ReplyWriter};
use crate::test_support::Sandbox;

#[tokio::test]
async fn pipeline_and_chat_launch_persist_default_project() {
    let spec = format!(
        "openai/project-checkpoint-{}",
        crate::core::entropy::token_hex(8)
    );
    let sandbox = Sandbox::with_config(Some(&format!("tui-model: {spec}\n")));
    let script = named_mock(&spec, [reply_turn("ready", "done")]);
    install_test_backend(
        &crate::model_uri::ModelURI::parse(&spec)
            .unwrap()
            .to_string(),
        Arc::new(ScriptedBackend(script)),
    );
    let (registry, _shutdown) = test_registry().await;

    let project = sandbox.join("Pipeline.Project");
    let overlay = project.join(".gremlins");
    fs::create_dir_all(&overlay).unwrap();
    let definition = overlay.join("project.gremlin.md");
    fs::write(
        &definition,
        "---\ndescription: Record a launched run project\nmodel: openai/true\n---\n# @parallel fanout\n## @exec branch\n```run\ntrue\n```\n",
    )
    .unwrap();
    let settings = overlay.join("settings.yaml");
    let request_root = sandbox.join("Request.Project");
    fs::create_dir_all(&request_root).unwrap();
    let request_settings = request_root.join(".gremlins/settings.yaml");
    assert!(!settings.exists());
    let response = handle_launch(
        &json!({"definition": definition, "project_root": request_root}),
        &registry,
    )
    .await;
    assert_eq!(response["type"], "ok", "{response}");
    let id = response["id"].as_str().unwrap();
    super::resume_context::drained(&registry, id).await;
    assert_eq!(
        fs::read_to_string(settings).unwrap(),
        "project: pipeline-project\n"
    );
    Attempt::select(id)
        .await
        .assert_project("pipeline-project")
        .await;
    Attempt::select(&format!("{id}.fanout.1.branch"))
        .await
        .assert_project("pipeline-project")
        .await;
    assert!(!request_settings.exists());

    let project = sandbox.join("Chat.Project");
    fs::create_dir_all(&project).unwrap();
    let settings = project.join(".gremlins/settings.yaml");
    assert!(!settings.exists());
    let (_, session) = create_session(&registry).await;
    let (server, client) = tokio::net::UnixStream::pair().unwrap();
    let (_, output) = server.into_split();
    let writer = ReplyWriter::new(output);
    handle_chat(
        &json!({"text": "hello", "project_root": project}),
        &writer,
        &registry,
        &session,
    )
    .await;
    let response: Value = serde_json::from_str(
        &BufReader::new(client)
            .lines()
            .next_line()
            .await
            .unwrap()
            .unwrap(),
    )
    .unwrap();
    assert_eq!(response["type"], "ok", "{response}");
    let id = response["chat_run_id"].as_str().unwrap();
    assert_eq!(
        fs::read_to_string(settings).unwrap(),
        "project: chat-project\n"
    );
    Attempt::select(id)
        .await
        .assert_project("chat-project")
        .await;
    teardown_session(&session).await;
}
