//! Markdown source paths use the normal launch and snapshot lifecycle.
#![allow(clippy::await_holding_lock)]

use super::resume_context::{drained, read_json};
use super::spawn_test_actor;
use crate::executor::gremlin::Gremlin;
use crate::executor::supervisor::{handle_launch, handle_snapshot};
use crate::test_support::Sandbox;
use serde_json::json;
use std::fs;

#[tokio::test]
async fn markdown_directory_launch_and_snapshot_refresh() {
    let sandbox = Sandbox::new();
    let project = sandbox.join("project");
    let directory = project.join(".gremlins/markdown-launch");
    fs::create_dir_all(&directory).unwrap();
    let output = sandbox.join("executed.txt");
    fs::write(
        directory.join("execute.sh"),
        format!("#!/bin/sh\nprintf 'executed' > '{}'\n", output.display()),
    )
    .unwrap();
    let source = "---\ndescription: Launch a Markdown gremlin\nmodel: cmd/true\n---\n# @exec execute\n```run\nsh '${GREMLIN_DIR}/execute.sh'\n```\n";
    let definition = directory.join("GREMLIN.md");
    fs::write(&definition, source).unwrap();
    let (registry, _shutdown) = spawn_test_actor().await;
    let response = handle_launch(
        &json!({"definition":directory,"project_root":project}),
        &registry,
    )
    .await;
    assert_eq!(response["type"], "ok", "{response}");
    let id = response["id"].as_str().unwrap();
    assert!(id.starts_with("markdown-launch-"), "{id}");
    drained(&registry, id).await;
    assert_eq!(fs::read_to_string(&output).unwrap(), "executed");
    let run = Gremlin::from(id).unwrap();
    let state_dir = run.state.state_dir();
    let state = read_json(state_dir.join("state.json"));
    assert_eq!(state["status"], "done", "{state}");
    let status = crate::executor::gremlin::GremlinStatus::from_tree(
        id,
        state.as_object().unwrap(),
        state_dir.clone(),
    );
    assert_eq!(status.definition, "markdown-launch");
    let snapshot = read_json(state_dir.join("definition.json"));
    assert_eq!(snapshot["default_model"], "cmd/true");
    assert_eq!(snapshot["stages"][0]["name"], "execute");
    fs::write(
        &definition,
        source.replace("@exec execute", "@exec refreshed"),
    )
    .unwrap();
    let response = handle_snapshot(&json!({"id":id}), &registry).await;
    assert_eq!(response["type"], "ok", "{response}");
    let snapshot = read_json(state_dir.join("definition.json"));
    assert_eq!(snapshot["stages"][0]["name"], "refreshed");
}
