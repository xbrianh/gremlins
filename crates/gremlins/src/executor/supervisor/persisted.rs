//! Shared persisted definition and raw-tail reads.

use std::sync::Arc;

use gremlins_magic_bus::CorrId;
use serde_json::{json, Value};

use crate::definition::{ExecutorStage, GremlinDefinition, StaticDefinition};
use crate::executor::{blob_io, gremlin::definition_bytes_from_store};

use super::error_response;
use super::run_registry::RunRegistry;
use super::store::resolve_store_for_id;

pub(super) async fn read_blob_tail(
    id: &str,
    blob: &str,
    tail: usize,
    registry: &Arc<RunRegistry>,
) -> Result<Vec<String>, Value> {
    if blob.is_empty()
        || blob.contains("..")
        || blob.starts_with('/')
        || !(blob == "log"
            || blob.starts_with("artifacts/stream-")
            || blob.starts_with("command_logs/exec-"))
    {
        return Err(error_response("invalid blob path"));
    }
    let store = resolve_store_for_id(id, registry).await?;
    Ok(if blob == "log" {
        match registry.get_run_log_tail_snapshot(id, tail).await {
            Some(snapshot) => snapshot.tail(tail),
            None => blob_io::read_store_blob_tail(&store, blob, tail).await,
        }
    } else if blob.starts_with("command_logs/exec-") {
        blob_io::read_exec_tail(&store, blob, tail).await.0
    } else {
        blob_io::read_store_blob_tail(&store, blob, tail).await
    })
}

pub(super) async fn read_definition(
    id: &str,
    registry: &Arc<RunRegistry>,
) -> Result<StaticDefinition, Value> {
    let store = resolve_store_for_id(id, registry).await?;
    // A committed revision is authoritative; only legacy runs use the alias.
    tokio::task::spawn_blocking(move || -> Result<StaticDefinition, String> {
        let bytes =
            definition_bytes_from_store(store.as_ref()).map_err(|error| error.to_string())?;
        StaticDefinition::from_expanded_bytes(&bytes, None, None)
            .map_err(|e| format!("failed to parse definition: {e}"))
    })
    .await
    .map_err(|e| format!("task join error: {e}"))
    .and_then(|result| result)
    .map_err(|message| error_response(&message))
}

pub(super) async fn watch_tails(filter: &CorrId, registry: &Arc<RunRegistry>) -> Vec<Value> {
    if filter.stage_run_id().is_some() {
        return Vec::new();
    }
    let Some(id) = filter.run() else {
        return Vec::new();
    };
    let mut blobs = Vec::new();
    if filter.stage().is_none() {
        blobs.push(("log".to_string(), None));
    }
    if let Ok(mut definition) = read_definition(id, registry).await {
        let mut stages = Vec::new();
        definition_tails(&mut definition, &mut stages).await;
        blobs.extend(stages.into_iter().filter_map(|(name, kind)| {
            if filter.stage().is_some_and(|selected| selected != name) {
                return None;
            }
            let safe = crate::core::proc::sanitize_log_filename(&name);
            let blob = match kind {
                "agent" => format!("artifacts/stream-{safe}.jsonl"),
                "exec" => format!("command_logs/exec-{safe}.log"),
                _ => return None,
            };
            Some((blob, Some((name, kind))))
        }));
    }
    let mut frames = Vec::new();
    for (blob, stage) in blobs {
        let Ok(lines) = read_blob_tail(id, &blob, 500, registry).await else {
            continue;
        };
        if lines.is_empty() {
            continue;
        }
        let mut frame = json!({
            "type": "persisted_tail", "id": id, "run_id": id,
            "blob": blob, "lines": lines,
            "through_sequence": null, "covered_sequences": null,
        });
        if let Some((name, kind)) = stage {
            frame["stage"] = json!(name);
            frame["stage_type"] = json!(kind);
        }
        frames.push(frame);
    }
    frames
}

async fn definition_tails(
    definition: &mut dyn GremlinDefinition,
    stages: &mut Vec<(String, &'static str)>,
) {
    while let Ok(stage) = definition.next_stage().await {
        if matches!(stage, ExecutorStage::Done) {
            break;
        }
        stage_tails(stage, stages).await;
    }
}

fn stage_tails<'a>(
    stage: ExecutorStage,
    stages: &'a mut Vec<(String, &'static str)>,
) -> std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send + 'a>> {
    Box::pin(async move {
        match stage {
            ExecutorStage::Agent { stage, .. } => stages.push((stage.name, "agent")),
            ExecutorStage::Exec { stage, .. } => stages.push((stage.name, "exec")),
            ExecutorStage::Sequence(sequence) => {
                for stage in sequence.stages {
                    stage_tails(stage, stages).await;
                }
            }
            ExecutorStage::Parallel { children, .. } => {
                for mut child in children {
                    definition_tails(child.as_mut(), stages).await;
                }
            }
            ExecutorStage::Done => {}
        }
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::executor::state::{BlobMode, FileSystemStateStore, StateStore};
    use crate::test_support::Sandbox;
    use std::io::Write;

    fn fixture() -> (FileSystemStateStore, Arc<RunRegistry>) {
        let initial = json!({"id": "gr-persisted-tail"});
        let store =
            FileSystemStateStore::create("gr-persisted-tail", initial.as_object().unwrap(), false)
                .unwrap();
        let definition = json!({"default_model": "cmd/true", "stages": [
            {"name": "build/a", "type": "exec", "options": {"cmds": ["true"]}},
            {"name": "build/ab", "type": "exec", "options": {"cmds": ["true"]}},
            {"name": "review", "type": "agent", "prompt": ["Review."]}
        ]});
        store
            .initialize_definition(&serde_json::to_vec(&definition).unwrap())
            .unwrap();
        let (shutdown, _) = tokio::sync::watch::channel(false);
        (store, Arc::new(RunRegistry::new(shutdown)))
    }

    fn write(store: &dyn StateStore, blob: &str, text: &str) {
        store
            .open(blob, BlobMode::Write)
            .unwrap()
            .write_all(text.as_bytes())
            .unwrap();
    }

    #[tokio::test]
    async fn committed_definition_errors_do_not_fall_back_to_alias() {
        let _sandbox = Sandbox::new();
        let (store, registry) = fixture();
        for revision in [Value::Null, json!(123), json!("missing")] {
            store.patch(
                &[],
                json!({"definition_revision": revision})
                    .as_object()
                    .unwrap(),
            );
            let error = match read_definition("gr-persisted-tail", &registry).await {
                Ok(_) => panic!("invalid committed revision used the legacy alias"),
                Err(error) => error,
            };
            let message = error.to_string();
            assert!(
                message.contains("invalid definition_revision")
                    || message.contains("failed to read definition revision"),
                "{message}"
            );
        }
    }

    #[tokio::test]
    async fn tails_use_canonical_paths_exact_stage_and_no_coverage() {
        let _sandbox = Sandbox::new();
        let (store, registry) = fixture();
        write(&store, "log", "operational\n");
        let safe = crate::core::proc::sanitize_log_filename("build/a");
        let blob = format!("command_logs/exec-{safe}.log");
        let content: String = (0..501).map(|n| format!("{n}\n")).collect();
        write(&store, &blob, &content);
        let other = crate::core::proc::sanitize_log_filename("build/ab");
        write(&store, &format!("command_logs/exec-{other}.log"), "other\n");
        write(
            &store,
            "artifacts/stream-review.jsonl",
            "{\"type\":\"done\"}\n",
        );
        let filter = CorrId::new().with_run("gr-persisted-tail");
        let agent = watch_tails(&filter.clone().with_stage("review"), &registry).await;
        assert_eq!(agent.len(), 1);
        assert_eq!(agent[0]["stage_type"], "agent");
        assert_eq!(agent[0]["blob"], "artifacts/stream-review.jsonl");
        assert_eq!(agent[0]["lines"], json!(["{\"type\":\"done\"}"]));
        let all = watch_tails(&filter, &registry).await;
        assert_eq!(all.len(), 4);
        assert_eq!(all[0]["blob"], "log");
        assert!(all[0].get("stage").is_none());
        let selected = watch_tails(&filter.with_stage("build/a"), &registry).await;
        assert_eq!(selected.len(), 1);
        let frame = &selected[0];
        assert_eq!(frame["type"], "persisted_tail");
        assert_eq!(frame["id"], "gr-persisted-tail");
        assert_eq!(frame["run_id"], "gr-persisted-tail");
        assert_eq!(frame["stage"], "build/a");
        assert_eq!(frame["stage_type"], "exec");
        assert_eq!(frame["blob"], blob);
        assert_eq!(frame["lines"].as_array().unwrap().len(), 500);
        assert_eq!(frame["lines"][0], "1");
        assert_eq!(frame["through_sequence"], Value::Null);
        assert_eq!(frame["covered_sequences"], Value::Null);
    }

    #[tokio::test]
    async fn exact_execution_missing_and_unmatched_filters_have_no_tails() {
        let _sandbox = Sandbox::new();
        let (store, registry) = fixture();
        write(&store, "log", "operational\n");
        let filter = CorrId::new().with_run("gr-persisted-tail");
        assert!(
            watch_tails(&filter.clone().with_stage_run_id("execution"), &registry)
                .await
                .is_empty()
        );
        assert!(watch_tails(&filter.with_stage("build"), &registry)
            .await
            .is_empty());
        assert!(
            watch_tails(&CorrId::new().with_run("gr-missing"), &registry)
                .await
                .is_empty()
        );
        assert!(watch_tails(&CorrId::new(), &registry).await.is_empty());
    }
}
