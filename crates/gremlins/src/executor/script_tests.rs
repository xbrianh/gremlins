//! Saved script execution across launch, resume, parallel children, and cleanup.
#![allow(clippy::await_holding_lock)]

use crate::executor::{
    gremlin::Attempt,
    gremlin::{Gremlin, GremlinConfig, GremlinView, LandPreparation},
    supervisor::{handle_resume, run_registry::RunRegistry},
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

async fn init(fixture: &GitSandbox) -> Gremlin {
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
        "test",
    )
    .await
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
    let run = GremlinView::from(id).await.unwrap();
    assert!(run.is_finished().await.unwrap());
    assert_eq!(run.exit_code().await.unwrap(), Some(0));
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
    let run = init(&fixture).await;
    let id = run.id().to_string();
    scripts(&fixture, "project-edited");
    let result = run.run(None).await.into_outcome();
    assert_eq!(result.unwrap(), 0);
    assert!(GremlinView::from(&id)
        .await
        .unwrap()
        .is_finished()
        .await
        .unwrap());
    assert_output(fixture.repo_path().join("result"), "original");
}

#[tokio::test]
async fn saved_scripts_failed_run_plain_resume_and_stage_fork_use_edited_blob() {
    let fixture = fixture(vec![exec("report", "\"$GREMLINS_BIN/report\" > \"$GREMLINS_PROJECT_ROOT/result\"; test -f \"$GREMLINS_PROJECT_ROOT/release\"")], false);
    if fixture.is_skipped() {
        return;
    }
    scripts(&fixture, "original");
    let run = init(&fixture).await;
    let id = run.id().to_string();
    let result = run.run(None).await.into_outcome();
    assert!(result.is_err());
    assert!(GremlinView::from(&id)
        .await
        .unwrap()
        .is_finished()
        .await
        .unwrap());
    assert_output(fixture.repo_path().join("result"), "original");
    let (registry, _shutdown) = registry();
    let lock = registry.lock_inactive(&id).await.unwrap();
    let original = Attempt::select(&id).await;
    original.edit_saved_script_helper().await;
    drop(lock);
    scripts(&fixture, "project-edited");
    fs::write(fixture.repo_path().join("release"), "").unwrap();
    resume(&registry, &id, None).await;
    assert_eq!(Attempt::select(&id).await, original);
    assert_output(fixture.repo_path().join("result"), "saved-edited");
    fs::remove_file(fixture.repo_path().join("result")).unwrap();
    resume(&registry, &id, Some("report")).await;
    assert_ne!(
        Attempt::select(&id).await,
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
    let mut parent = init(&fixture).await;
    let id = parent.id().to_string();
    let (registry, _shutdown) = registry();
    parent.runtime_config.registry = Some(registry.clone());
    scripts(&fixture, "project-edited");
    let result = parent.run(None).await.into_outcome();
    assert!(result.is_err());
    let parent = Attempt::select(&id).await;
    let child_id = parent.recorded_root_branch_child_id().await;
    let child = GremlinView::from(&child_id).await.unwrap();
    let output = fixture.repo_path().join("run-branch");
    assert!(child.is_finished().await.unwrap());
    assert_eq!(child.exit_code().await.unwrap(), Some(1));
    assert_output(&output, "parent-saved");
    drop(child);
    let land = LandPreparation::open(&child_id).await.unwrap();
    let saved_scripts = land.materialize_scripts().await.unwrap();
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
