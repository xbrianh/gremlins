//! Markdown source paths use the normal launch and snapshot lifecycle.
#![allow(clippy::await_holding_lock)]

use super::resume_context::drained;
use super::spawn_test_actor;
use crate::executor::gremlin::GremlinView;
use crate::executor::supervisor::{handle_launch, handle_snapshot};
use crate::test_support::Sandbox;
use serde_json::{json, Value};
use std::fs;

#[tokio::test]
async fn markdown_file_launch_and_snapshot_refresh() {
    let sandbox = Sandbox::new();
    let project = sandbox.join("project");
    let directory = project.join(".gremlins");
    fs::create_dir_all(&directory).unwrap();
    let output = sandbox.join("executed.txt");
    let source = format!(
        "---\ndescription: Launch a Markdown gremlin\nmodel: openai/true\n---\n# @exec execute\n```run\nprintf 'executed' > '{}'\n```\n",
        output.display()
    );
    let definition = directory.join("markdown-launch.gremlin.md");
    fs::write(&definition, &source).unwrap();
    let (registry, _shutdown) = spawn_test_actor().await;
    let response = handle_launch(
        &json!({"definition":definition,"project_root":project}),
        &registry,
    )
    .await;
    assert_eq!(response["type"], "ok", "{response}");
    let id = response["id"].as_str().unwrap();
    assert!(id.starts_with("markdown-launch-"), "{id}");
    drained(&registry, id).await;
    assert_eq!(fs::read_to_string(&output).unwrap(), "executed");
    let run = GremlinView::from(id).unwrap();
    let snapshot: Value = serde_json::from_slice(&run.definition_bytes().unwrap()).unwrap();
    let status = run.status_view();
    assert_eq!(status.status, "done");
    assert_eq!(status.definition, "markdown-launch");
    assert_eq!(snapshot["default_model"], "model://openai/true");
    assert_eq!(snapshot["stages"][0]["name"], "execute");
    fs::write(
        &definition,
        source.replace("@exec execute", "@exec refreshed"),
    )
    .unwrap();
    let response = handle_snapshot(&json!({"id":id}), &registry).await;
    assert_eq!(response["type"], "ok", "{response}");
    let run = GremlinView::from(id).unwrap();
    let snapshot: Value = serde_json::from_slice(&run.definition_bytes().unwrap()).unwrap();
    assert_eq!(snapshot["default_model"], "model://openai/true");
    assert_eq!(snapshot["stages"][0]["name"], "refreshed");
}
