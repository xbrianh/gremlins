//! Markdown hooks exercise the real executor, agent loop, and Task workers.
#![allow(clippy::await_holding_lock)]

use crate::clients::agent::scripted::{
    bash_call, reply_turn, request_tool_results, scripted_turn, task_call, Scripted,
    ScriptedBackend, ScriptedModel, Step,
};
use crate::clients::client::install_test_backend;
use crate::definition::StaticDefinition;
use crate::executor::gremlin::{Gremlin, GremlinView};
use crate::executor::test_harness::GremlinBuilder;
use crate::model_uri::ModelURI;
use crate::test_support::Sandbox;
use std::{fs, sync::Arc, time::Duration};
use tokio::sync::Notify;

fn markdown_run(sandbox: &Sandbox, run: &mut Gremlin, spec: &str, hook: &str) {
    run.cancel_token = Some(crate::clients::cancel::CancelToken::new());
    let path = sandbox.join(".gremlins/hook-run.gremlin.md");
    fs::create_dir_all(path.parent().unwrap()).unwrap();
    fs::write(
        &path,
        format!(
            "---\ndescription: Exercise run hooks\nmodel: {spec}\n---\n# @agent work\n```config\nhooks.pre-tool-use.Bash[]: {hook}\n```\nUse tools and finish.\n"
        ),
    )
    .unwrap();
    run.set_fixture_definition(Box::new(
        StaticDefinition::from_source_file(&path, None, &Default::default()).unwrap(),
    ));
}

fn install(script: &ScriptedModel) -> String {
    let spec = format!(
        "openai/markdown-hooks-{}",
        crate::core::entropy::token_hex(8)
    );
    install_test_backend(
        &ModelURI::parse(&spec).unwrap().to_string(),
        Arc::new(ScriptedBackend(script.clone())),
    );
    spec
}

#[tokio::test]
async fn markdown_pre_tool_use_exit_two_blocks_bash_but_run_can_finish() {
    let (sandbox, mut run) = GremlinBuilder::new([]).random_id().build().await;
    let id = run.id().to_string();
    let side_effect = sandbox.join("must-not-exist");
    let script = ScriptedModel::from_turns(
        "markdown-blocked-bash",
        [
            scripted_turn([bash_call(
                "blocked-bash",
                &format!("printf forbidden > '{}'", side_effect.display()),
            )]),
            reply_turn("The hook rejected Bash; finish without it.", "done"),
        ],
    );
    let spec = install(&script);
    markdown_run(
        &sandbox,
        &mut run,
        &spec,
        "cat >/dev/null; echo 'policy says no side effects' >&2; exit 2",
    );

    let result = tokio::time::timeout(Duration::from_secs(15), run.run(None))
        .await
        .expect("blocked tool must not stall the run");
    assert_eq!(result.into_outcome().unwrap(), 0);
    assert!(!side_effect.exists(), "rejected Bash must never execute");
    let requests = script.requests();
    assert_eq!(requests.len(), 2);
    assert!(
        request_tool_results(&requests[1])
            .iter()
            .any(|result| result.contains("policy says no side effects")),
        "hook rejection reason must reach the next model request"
    );
    let view = GremlinView::from(&id).await.unwrap();
    assert!(view.is_finished().await.unwrap());
    assert_eq!(view.exit_code().await.unwrap(), Some(0));
}

#[tokio::test]
async fn markdown_broken_hook_in_task_fails_run_without_retry_and_cancels_sibling() {
    let (sandbox, mut run) = GremlinBuilder::new([]).random_id().build().await;
    let id = run.id().to_string();
    let side_effect = sandbox.join("worker-must-not-exist");
    let worker_started = Arc::new(Notify::new());
    let sibling_started = Arc::new(Notify::new());
    let fail_worker = Arc::new(Notify::new());
    let release_sibling = Arc::new(Notify::new());
    let mut script = ScriptedModel::from_turns("markdown-fatal-worker", []);
    script.transport = Scripted::steps([
        vec![Step::Events(scripted_turn([
            task_call("worker", "Implement", "Run Bash."),
            task_call("sibling", "Implement", "Wait for more instructions."),
        ]))],
        vec![
            Step::Wait {
                started: worker_started.clone(),
                release: fail_worker.clone(),
            },
            Step::Events(scripted_turn([bash_call(
                "worker-bash",
                &format!("printf forbidden > '{}'", side_effect.display()),
            )])),
        ],
        vec![Step::Wait {
            started: sibling_started.clone(),
            release: release_sibling.clone(),
        }],
    ]);
    let spec = install(&script);
    markdown_run(
        &sandbox,
        &mut run,
        &spec,
        "cat >/dev/null; echo 'broken worker guard' >&2; exit 1",
    );

    let (result, ()) = tokio::time::timeout(Duration::from_secs(15), async {
        tokio::join!(run.run(None), async {
            worker_started.notified().await;
            sibling_started.notified().await;
            fail_worker.notify_one();
        })
    })
    .await
    .expect("fatal worker hook must cancel the unreleased sibling");
    let error = result
        .into_outcome()
        .expect_err("a broken run hook must be terminal")
        .to_string();
    assert!(error.contains("broken worker guard"), "{error}");
    assert!(error.contains("exited 1"), "{error}");
    assert!(!side_effect.exists(), "broken pre-hook must prevent Bash");
    assert_eq!(
        script.requests().len(),
        3,
        "only parent and two workers: no retry or parent follow-up request"
    );
    let view = GremlinView::from(&id).await.unwrap();
    assert!(view.is_finished().await.unwrap());
    assert_eq!(view.exit_code().await.unwrap(), Some(1));
    assert_eq!(view.status_view().status, "stopped");
}
