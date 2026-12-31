//! Worker-owned metadata and stage attempt transitions on exact backing.

use serde_json::{Map, Value};

use super::checkpoint_edit::{edit_checkpoint, Change};
use super::{stage_errors, Gremlin};
use crate::events::RunLogLevel;
use crate::executor::state::contracts::StateError;

fn owns_attempt(stage: &str, attempt: &str) -> bool {
    let Some(suffix) = attempt
        .strip_prefix(stage)
        .and_then(|rest| rest.strip_prefix('-'))
    else {
        return false;
    };
    let mut parts = suffix.split("-resume-");
    let is_hex = |part: &str, len| part.len() == len && part.bytes().all(|b| b.is_ascii_hexdigit());
    parts.next().is_some_and(|part| is_hex(part, 8)) && parts.all(|part| is_hex(part, 4))
}

fn object_entry<'a>(
    object: &'a mut Map<String, Value>,
    key: &str,
) -> Result<&'a mut Map<String, Value>, StateError> {
    object
        .entry(key)
        .or_insert_with(|| Value::Object(Map::new()))
        .as_object_mut()
        .ok_or_else(|| StateError::Other(format!("worker edit: {key} must be an object")))
}

impl Gremlin {
    pub(in crate::executor) async fn prepare_stage_attempt(
        &self,
        stage: &str,
    ) -> Result<(), StateError> {
        let selected = edit_checkpoint(self.state.as_ref(), |tree| {
            let reused = tree
                .get("attempt")
                .and_then(Value::as_str)
                .filter(|attempt| owns_attempt(stage, attempt))
                .map(str::to_owned);
            let attempt = reused
                .clone()
                .unwrap_or_else(|| format!("{stage}-{}", crate::core::entropy::token_hex(4)));
            tree.insert("attempt".into(), attempt.into());
            Ok::<_, StateError>(Change::Write(reused))
        })
        .await?;
        // Only a confirmed reuse authorizes clearing that exact attempt's bail.
        if let Some(reused) = selected {
            stage_errors::clear(self.state.as_ref(), &reused).await?;
        }
        Ok(())
    }

    pub(in crate::executor) async fn save_launch_options(
        &self,
        command: &str,
        level: Option<RunLogLevel>,
    ) -> Result<(), StateError> {
        edit_checkpoint(self.state.as_ref(), |tree| {
            let metadata = object_entry(tree, "metadata")?;
            object_entry(metadata, "cli")?.insert("launch_cmd".into(), command.into());
            if let Some(level) = level {
                tree.insert("log_level".into(), level.to_string().into());
            }
            Ok(Change::Write(()))
        })
        .await
    }

    pub(in crate::executor) async fn save_model_label(
        &self,
        label: String,
    ) -> Result<(), StateError> {
        edit_checkpoint(self.state.as_ref(), |tree| {
            tree.insert("model".into(), label.as_str().into());
            Ok::<_, StateError>(Change::Write(()))
        })
        .await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::executor::test_harness::GremlinBuilder;
    use serde_json::json;

    async fn saved(worker: &Gremlin) -> Map<String, Value> {
        worker
            .state
            .read_checkpoint()
            .await
            .unwrap()
            .decode_object()
            .unwrap()
    }

    #[tokio::test]
    async fn reusing_a_stage_attempt_clears_only_its_bail() {
        let (_sandbox, worker) = GremlinBuilder::new([]).build().await;
        let store = worker.state.as_ref();
        worker.prepare_stage_attempt("build").await.unwrap();
        let build = saved(&worker).await["attempt"].as_str().unwrap().to_owned();
        assert!(build.starts_with("build-"));
        worker
            .record_stage_error("other", "build failure")
            .await
            .unwrap();

        worker.prepare_stage_attempt("build").await.unwrap();
        assert_eq!(saved(&worker).await["attempt"], build);
        assert!(stage_errors::read(store, &build).await.unwrap().is_none());

        worker
            .record_stage_error("other", "build failure")
            .await
            .unwrap();
        worker.prepare_stage_attempt("review").await.unwrap();
        assert!(saved(&worker).await["attempt"]
            .as_str()
            .unwrap()
            .starts_with("review-"));
        assert!(stage_errors::read(store, &build).await.unwrap().is_some());

        worker.prepare_stage_attempt("review-code").await.unwrap();
        let review_code = saved(&worker).await["attempt"].as_str().unwrap().to_owned();
        worker
            .record_stage_error("other", "review-code failure")
            .await
            .unwrap();
        worker.prepare_stage_attempt("review").await.unwrap();
        let review = saved(&worker).await["attempt"].as_str().unwrap().to_owned();
        let suffix = review.strip_prefix("review-").unwrap();
        assert_eq!(suffix.len(), 8);
        assert!(suffix.bytes().all(|b| b.is_ascii_hexdigit()));
        assert!(stage_errors::read(store, &review_code)
            .await
            .unwrap()
            .is_some());

        let resumed_build = format!("{build}-resume-1a2b");
        worker
            .edit_fixture_checkpoint(&[("attempt", json!(resumed_build))], &[])
            .await;
        worker
            .record_stage_error("other", "resumed build failure")
            .await
            .unwrap();
        worker.prepare_stage_attempt("build").await.unwrap();
        assert_eq!(saved(&worker).await["attempt"], resumed_build);
        assert!(stage_errors::read(store, &resumed_build)
            .await
            .unwrap()
            .is_none());
    }

    #[tokio::test]
    async fn launch_options_merge_into_existing_metadata() {
        let (_sandbox, worker) = GremlinBuilder::new([]).build().await;
        worker
            .edit_fixture_checkpoint(
                &[(
                    "metadata",
                    json!({"owner": "sibling", "cli": {"trace": true}}),
                )],
                &[],
            )
            .await;
        let command = "gremlins launch 'two words'";
        worker
            .save_launch_options(command, Some(RunLogLevel::Warn))
            .await
            .unwrap();
        worker
            .save_model_label("openai/fresh".into())
            .await
            .unwrap();
        let saved = saved(&worker).await;
        assert_eq!(
            saved["metadata"],
            json!({"owner": "sibling", "cli": {"trace": true, "launch_cmd": command}})
        );
        assert_eq!(saved["log_level"], "warn");
        assert_eq!(saved["model"], "openai/fresh");
    }
}
