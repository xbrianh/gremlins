//! Saved script execution across launch, resume, parallel children, and cleanup.
#![allow(clippy::await_holding_lock)]

use crate::executor::{
    gremlin::{list_runs, Gremlin, GremlinConfig, GremlinView, LandPreparation},
    state::AttemptPin,
    supervisor::{
        handle_artifact, handle_resume, handle_rm, handle_snapshot, handle_stop,
        run_registry::RunRegistry,
    },
};
use crate::{config, definition::StaticDefinition, test_support::GitSandbox};
use serde_json::{json, Value};
use std::{
    collections::HashMap, fs, os::unix::fs::PermissionsExt, path::Path, sync::Arc, time::Duration,
};

fn exec(name: &str, command: &str) -> Value {
    json!({"name": name, "type": "exec", "options": {"cmds": [command]}})
}

fn fixture(stages: Vec<Value>, clean: bool) -> GitSandbox {
    let mut program = json!({"default_model": "openai/true", "stages": stages});
    if clean {
        program["land"] = json!({"clean_cmds": [
            "\"$GREMLINS_BIN/report\" > \"$GREMLINS_PROJECT_ROOT/clean-$GREMLINS_GREMLIN_ID\""
        ]});
    }
    GitSandbox::with_definition(&program.to_string())
}

fn scripts(fixture: &GitSandbox, value: &str) {
    let bin = StaticDefinition::overlay_for(fixture.definition_path()).join("bin");
    fs::create_dir_all(bin.join("lib")).unwrap();
    fs::write(bin.join("lib/common.sh"), format!("VALUE='{value}'\n")).unwrap();
    fs::write(
        bin.join("report"),
        "#!/bin/sh\n. \"$(dirname \"$0\")/lib/common.sh\"\nprintf '%s\\n' \"$VALUE\"\n",
    )
    .unwrap();
    fs::set_permissions(bin.join("report"), fs::Permissions::from_mode(0o644)).unwrap();
}

fn init(fixture: &GitSandbox) -> Gremlin {
    let settings = Arc::new(config::Config::default());
    let definition =
        StaticDefinition::from_source_file(fixture.definition_path(), None, &settings).unwrap();
    Gremlin::init(
        "saved-scripts",
        fixture.definition_path(),
        &definition,
        &HashMap::new(),
        None,
        &GremlinConfig::default(),
        settings,
    )
    .unwrap()
}

fn registry() -> (Arc<RunRegistry>, tokio::sync::watch::Receiver<bool>) {
    let (shutdown, receiver) = tokio::sync::watch::channel(false);
    (Arc::new(RunRegistry::new(shutdown)), receiver)
}

async fn resume(registry: &Arc<RunRegistry>, id: &str, stage: Option<&str>) -> GremlinView {
    let mut request = json!({"id": id});
    if let Some(stage) = stage {
        request["stage"] = json!(stage);
    }
    let response = handle_resume(&request, registry).await;
    assert_eq!(response["type"], "ok", "{response}");
    tokio::time::timeout(Duration::from_secs(20), async {
        while registry.contains_run(id).await {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("resumed run did not finish");
    let run = GremlinView::from(id).unwrap();
    assert!(run.is_finished());
    assert_eq!(run.exit_code(), Some(0));
    run
}

fn assert_output(path: impl AsRef<Path>, expected: &str) {
    let path = path.as_ref();
    assert_eq!(
        fs::read_to_string(path).unwrap_or_else(|error| panic!("{}: {error}", path.display())),
        format!("{expected}\n")
    );
}

#[tokio::test]
async fn saved_scripts_init_to_completion_uses_snapshot_and_makes_nonexec_runnable() {
    let fixture = fixture(
        vec![exec(
            "report",
            "\"$GREMLINS_BIN/report\" > \"$GREMLINS_PROJECT_ROOT/result\"",
        )],
        false,
    );
    if fixture.is_skipped() {
        return;
    }
    scripts(&fixture, "original");
    let run = init(&fixture);
    let id = run.id().to_string();
    scripts(&fixture, "project-edited");
    let result = run.run(None).await.into_outcome();
    assert_eq!(result.unwrap(), 0);
    assert!(GremlinView::from(&id).unwrap().is_finished());
    assert_output(fixture.repo_path().join("result"), "original");
}

#[tokio::test]
async fn saved_scripts_failed_run_plain_resume_and_stage_fork_use_edited_blob() {
    let fixture = fixture(vec![exec("report", "\"$GREMLINS_BIN/report\" > \"$GREMLINS_PROJECT_ROOT/result\"; test -f \"$GREMLINS_PROJECT_ROOT/release\"")], false);
    if fixture.is_skipped() {
        return;
    }
    scripts(&fixture, "original");
    let run = init(&fixture);
    let id = run.id().to_string();
    let result = run.run(None).await.into_outcome();
    assert!(result.is_err());
    assert!(GremlinView::from(&id).unwrap().is_finished());
    assert_output(fixture.repo_path().join("result"), "original");
    let (registry, _shutdown) = registry();
    let claim = registry.claim_inactive_run(&id).await.unwrap();
    let original = AttemptPin::select(claim.id());
    original.edit_saved_script_helper();
    drop(claim);
    scripts(&fixture, "project-edited");
    fs::write(fixture.repo_path().join("release"), "").unwrap();
    resume(&registry, &id, None).await;
    assert_eq!(AttemptPin::select(&id), original);
    assert_output(fixture.repo_path().join("result"), "saved-edited");
    fs::remove_file(fixture.repo_path().join("result")).unwrap();
    resume(&registry, &id, Some("report")).await;
    assert_ne!(
        AttemptPin::select(&id),
        original,
        "stage resume must fork an attempt"
    );
    assert_output(fixture.repo_path().join("result"), "saved-edited");
}

#[tokio::test]
async fn saved_scripts_parallel_child_own_id_resume_and_cleanup_use_parent_scripts() {
    let command = "\"$GREMLINS_BIN/report\" > \"$GREMLINS_PROJECT_ROOT/run-branch\"; \
                   test -f \"$GREMLINS_PROJECT_ROOT/release\"";
    let fixture = fixture(
        vec![
            json!({"name": "group", "type": "parallel", "cancel_on_error": false, "body": [
                exec("branch", command),
            ]}),
        ],
        true,
    );
    if fixture.is_skipped() {
        return;
    }
    scripts(&fixture, "parent-saved");
    let mut parent = init(&fixture);
    let id = parent.id().to_string();
    let (registry, _shutdown) = registry();
    parent.runtime_config.registry = Some(registry.clone());
    scripts(&fixture, "project-edited");
    let result = parent.run(None).await.into_outcome();
    assert!(result.is_err());
    let parent = AttemptPin::select(&id);
    let child_id = parent.recorded_root_branch_child_id();
    let child = GremlinView::from(&child_id).unwrap();
    let output = fixture.repo_path().join("run-branch");
    assert!(child.is_finished());
    assert_eq!(child.exit_code(), Some(1));
    assert_output(&output, "parent-saved");
    drop(child);
    let land = LandPreparation::open(&child_id).unwrap();
    let saved_scripts = land.materialize_scripts().unwrap();
    let scripts_path = saved_scripts.path().to_path_buf();
    let result = std::process::Command::new(scripts_path.join("report"))
        .output()
        .unwrap();
    assert!(result.status.success(), "{:?}", result.stderr);
    assert_eq!(result.stdout, b"parent-saved\n");
    drop(saved_scripts);
    assert!(!scripts_path.exists());
    fs::remove_file(&output).unwrap();
    fs::write(fixture.repo_path().join("release"), "").unwrap();
    resume(&registry, &child_id, None).await;
    assert_output(&output, "parent-saved");
    registry.remove_run(&child_id, true).await.unwrap();
    assert_output(
        fixture.repo_path().join(format!("clean-{child_id}")),
        "parent-saved",
    );
}

struct WorkspaceBarrier(tokio::net::TcpListener);

impl WorkspaceBarrier {
    async fn new() -> Self {
        Self(tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap())
    }

    fn command(&self) -> String {
        let port = self.0.local_addr().unwrap().port();
        format!("bash -c 'exec 3<>/dev/tcp/127.0.0.1/{port}; IFS= read -r -t 30 line <&3'")
    }

    async fn entered(&self) -> tokio::net::TcpStream {
        tokio::time::timeout(Duration::from_secs(20), self.0.accept())
            .await
            .expect("workspace command did not enter barrier")
            .unwrap()
            .0
    }
}

async fn release_workspace_command(mut stream: tokio::net::TcpStream) {
    use tokio::io::AsyncWriteExt;
    stream.write_all(b"go\n").await.unwrap();
}

async fn assert_workspace_busy<const N: usize>(
    id: &str,
    requests: impl std::future::Future<Output = [Value; N]>,
) {
    let responses = tokio::time::timeout(Duration::from_secs(20), requests)
        .await
        .expect("daemon mutation waited for the held workspace command");
    for response in responses {
        assert_eq!(response["type"], "error", "{response}");
        assert_eq!(
            response["message"],
            format!("gremlin {id} is busy with child workspace commands"),
            "{response}"
        );
    }
}

async fn finished_workspace_resume(registry: &Arc<RunRegistry>, id: &str) {
    tokio::time::timeout(Duration::from_secs(20), async {
        while registry.contains_run(id).await {
            tokio::task::yield_now().await;
        }
        let claim = registry.claim_inactive_run(id).await.unwrap();
        let view = GremlinView::from(claim.id()).unwrap();
        assert!(view.is_finished());
        assert_eq!(view.exit_code(), Some(0));
    })
    .await
    .expect("independent workspace resume did not finish");
}

fn workspace_branch_id(parent: &str, name: &str) -> String {
    GremlinView::from(parent).unwrap().saved_cursor()["branches"][name]["cursor_run_id"]
        .as_str()
        .expect("parallel child must be recorded before next sibling starts")
        .to_owned()
}

async fn resume_retained_workspace(between_joins: bool) {
    let execution = WorkspaceBarrier::new().await;
    let joining = WorkspaceBarrier::new().await;
    let cleaning = WorkspaceBarrier::new().await;
    let resumed = WorkspaceBarrier::new().await;
    let a = format!(
        "if test -f payload; then \
         printf 'resumed-A\\n' > payload; {}; \
         else printf 'failed-A\\n' > payload; exit 1; fi",
        if between_joins {
            resumed.command()
        } else {
            "true".into()
        }
    );
    let join = format!(
        "payload=$(cat \"$GREMLIN_FORK_WORKDIR/payload\") || exit; \
         printf '%s\\n' \"$payload\" >> \"$GREMLINS_PROJECT_ROOT/joined\"; \
         if test \"$payload\" = B; then {}; fi",
        if between_joins {
            joining.command()
        } else {
            "true".into()
        }
    );
    let fixture = fixture(
        vec![
            json!({"name": "group", "type": "parallel", "max_concurrent": 1,
            "cancel_on_error": false, "error_policy": "all", "fork": {"cmds": []},
            "join": {"cmds": [join]}, "body": [
                exec("A", &a),
                exec("B", "printf 'B\\n' > payload"),
                exec("C", &format!("printf 'C\\n' > payload; {}", execution.command())),
            ]}),
        ],
        true,
    );
    if fixture.is_skipped() {
        return;
    }
    if between_joins {
        let mut program: Value =
            serde_json::from_str(&fs::read_to_string(fixture.definition_path()).unwrap()).unwrap();
        program["land"]["clean_cmds"]
            .as_array_mut()
            .unwrap()
            .push(json!(format!(
                "if test \"$(cat \"$GREMLIN_WORKDIR/payload\" 2>/dev/null)\" = B; then {}; fi",
                cleaning.command()
            )));
        fs::write(fixture.definition_path(), program.to_string()).unwrap();
    }
    scripts(&fixture, "cleaned");
    let mut parent = init(&fixture);
    let parent_id = parent.id().to_string();
    let (registry, _shutdown) = registry();
    parent.runtime_config.registry = Some(registry.clone());
    let (parent_done, completed) = tokio::sync::oneshot::channel();
    let driving = async {
        let result = parent.run(None).await.into_outcome();
        let _ = parent_done.send(());
        result
    };
    let coordinating = async {
        // Concurrency one makes this handshake evidence that A's failed result
        // and B's successful result have already been retained by the parent.
        let c_execution = execution.entered().await;
        let a_id = workspace_branch_id(&parent_id, "A");
        let b_id = workspace_branch_id(&parent_id, "B");
        let c_id = workspace_branch_id(&parent_id, "C");
        let a_view = GremlinView::from(&a_id).unwrap().status_view();
        let b_view = GremlinView::from(&b_id).unwrap().status_view();
        let c_view = GremlinView::from(&c_id).unwrap().status_view();
        assert_eq!(GremlinView::from(&a_id).unwrap().exit_code(), Some(1));
        assert_output(a_view.workdir.join("payload"), "failed-A");
        drop(registry.claim_inactive_run(&b_id).await.unwrap());

        if between_joins {
            release_workspace_command(c_execution).await;
            let b_join = joining.entered().await;
            assert_output(fixture.repo_path().join("joined"), "failed-A\nB");
            assert_workspace_busy(&b_id, async {
                let request = json!({"id": b_id});
                [
                    handle_snapshot(&request, &registry).await,
                    handle_stop(&request, &registry).await,
                    handle_resume(&request, &registry).await,
                    handle_rm(&request, &registry).await,
                    handle_artifact(
                        &json!({"id": b_id, "artifact": "artifact://busy.txt", "put": "blocked"}),
                        &registry,
                    )
                    .await,
                ]
            })
            .await;
            let response = handle_resume(&json!({"id": a_id}), &registry).await;
            assert_eq!(response["type"], "ok", "{response}");
            let a_execution = resumed.entered().await;
            assert!(registry.contains_run(&a_id).await);
            assert_eq!(
                GremlinView::from(&a_id).unwrap().status_view().workdir,
                a_view.workdir
            );
            assert_output(a_view.workdir.join("payload"), "resumed-A");

            let waiting = registry.claim_inactive_run(&b_id);
            tokio::pin!(waiting);
            assert!(futures::poll!(&mut waiting).is_pending());
            release_workspace_command(b_join).await;
            drop(waiting.await.unwrap());
            let b_clean = cleaning.entered().await;
            assert_output(fixture.repo_path().join(format!("clean-{b_id}")), "cleaned");
            assert_workspace_busy(&b_id, async {
                let request = json!({"id": b_id});
                [
                    handle_snapshot(&request, &registry).await,
                    handle_stop(&request, &registry).await,
                ]
            })
            .await;
            release_workspace_command(b_clean).await;
            completed.await.unwrap();
            assert!(registry.contains_run(&a_id).await);
            assert_output(a_view.workdir.join("payload"), "resumed-A");
            release_workspace_command(a_execution).await;
            finished_workspace_resume(&registry, &a_id).await;
        } else {
            let response = handle_resume(&json!({"id": a_id}), &registry).await;
            assert_eq!(response["type"], "ok", "{response}");
            finished_workspace_resume(&registry, &a_id).await;
            assert_output(a_view.workdir.join("payload"), "resumed-A");
            release_workspace_command(c_execution).await;
            completed.await.unwrap();
        }

        let claim = registry.claim_inactive_run(&a_id).await.unwrap();
        let guarded = GremlinView::from(claim.id()).unwrap().status_view();
        assert_output(guarded.workdir.join("payload"), "resumed-A");
        assert!(!fixture.repo_path().join(format!("clean-{a_id}")).exists());
        let runs = list_runs();
        assert!(runs.iter().any(|run| run.view.id == a_id));
        for (id, view) in [(&b_id, b_view), (&c_id, c_view)] {
            assert!(!view.workdir.exists());
            assert!(!runs.iter().any(|run| run.view.id == *id));
            assert_output(fixture.repo_path().join(format!("clean-{id}")), "cleaned");
        }
        assert_output(
            fixture.repo_path().join("joined"),
            if between_joins {
                "failed-A\nB\nC"
            } else {
                "B\nC"
            },
        );
    };
    let (result, ()) = tokio::time::timeout(Duration::from_secs(60), async {
        tokio::join!(driving, coordinating)
    })
    .await
    .expect("coordinated workspace scenario stalled");
    assert_eq!(result.unwrap(), 0);
}

#[tokio::test]
async fn finished_independent_resume_preserves_retained_child_workspace() {
    resume_retained_workspace(false).await;
}

#[tokio::test]
async fn independent_resume_after_join_revalidates_cleanup_and_excludes_claims() {
    resume_retained_workspace(true).await;
}
