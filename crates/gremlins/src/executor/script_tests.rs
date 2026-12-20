//! Saved script execution across launch, resume, parallel children, and cleanup.
#![allow(clippy::await_holding_lock)]

use crate::executor::{
    gremlin::{Gremlin, GremlinConfig, LandPreparation},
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

async fn resume(registry: &Arc<RunRegistry>, id: &str, stage: Option<&str>) {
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
    let run = Gremlin::from(id).unwrap();
    assert!(run.is_finished());
    assert_eq!(run.exit_code(), Some(0));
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
    let mut run = init(&fixture);
    scripts(&fixture, "project-edited");
    assert_eq!(run.run(None).await.unwrap(), 0);
    assert!(run.is_finished());
    assert_output(fixture.repo_path().join("result"), "original");
}

#[tokio::test]
async fn saved_scripts_failed_run_plain_resume_and_stage_fork_use_edited_blob() {
    let fixture = fixture(vec![exec("report", "\"$GREMLINS_BIN/report\" > \"$GREMLINS_PROJECT_ROOT/result\"; test -f \"$GREMLINS_PROJECT_ROOT/release\"")], false);
    if fixture.is_skipped() {
        return;
    }
    scripts(&fixture, "original");
    let mut run = init(&fixture);
    let id = run.id.to_string();
    assert!(run.run(None).await.is_err());
    assert!(run.is_finished());
    assert_output(fixture.repo_path().join("result"), "original");
    // These are deliberately operator edits to the saved, editable script blobs.
    let dir = run.state.state_dir();
    run.state
        .store_ref()
        .delete_blob("bin/lib/common.sh")
        .unwrap();
    run.state
        .store_ref()
        .publish_blob_if_absent("bin/lib/common.sh", b"VALUE='saved-edited'\n")
        .unwrap();
    drop(run);
    scripts(&fixture, "project-edited");
    fs::write(fixture.repo_path().join("release"), "").unwrap();
    let (registry, _shutdown) = registry();
    resume(&registry, &id, None).await;
    assert_eq!(Gremlin::from(&id).unwrap().state.state_dir(), dir);
    assert_output(fixture.repo_path().join("result"), "saved-edited");
    fs::remove_file(fixture.repo_path().join("result")).unwrap();
    resume(&registry, &id, Some("report")).await;
    assert_ne!(
        Gremlin::from(&id).unwrap().state.state_dir(),
        dir,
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
    let (registry, _shutdown) = registry();
    parent.runtime_config.registry = Some(registry.clone());
    scripts(&fixture, "project-edited");
    assert!(parent.run(None).await.is_err());
    let cursor = parent.state.read_field("cursor").unwrap();
    let child_id = cursor["branches"]["branch"]["cursor_run_id"]
        .as_str()
        .unwrap()
        .to_owned();
    let child = Gremlin::from(&child_id).unwrap();
    let output = fixture.repo_path().join("run-branch");
    assert!(child.is_finished());
    assert_eq!(child.exit_code(), Some(1));
    assert_output(&output, "parent-saved");
    drop(child);
    drop(parent);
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
    let mut child = Gremlin::from(&child_id).unwrap();
    child.attach_clean_cmds().unwrap();
    child.clean(true).await;
    assert_output(
        fixture.repo_path().join(format!("clean-{child_id}")),
        "parent-saved",
    );
}
