use super::*;
use crate::builders::agent::AgentBuilder;
use crate::builders::composite::SequenceBuilder;
use crate::clients::agent::agent_loop::{loop_opts, run_agent_loop, test_ctx};
use crate::clients::agent::scripted::{done, Scripted, Step};
use crate::clients::backend::Backend;
use crate::clients::client::install_test_backend;
use crate::clients::protocol::{CompletedRun, UsageStats};
use crate::clients::InteractiveSession;
use crate::events::Recv;
use crate::executor::gremlin::list_runs;
use crate::executor::test_harness::GremlinBuilder;
use serde_json::Value;
use std::sync::Arc;
use tokio::sync::Notify;

#[test]
fn stage_aggregate_sanitizes_cost_without_inventing_tokens() {
    let usage: UsageStats = serde_json::from_value(serde_json::json!({"turns": 0})).unwrap();
    for cost in [
        None,
        Some(-0.5),
        Some(f64::NAN),
        Some(f64::INFINITY),
        Some(f64::NEG_INFINITY),
    ] {
        assert!(crate::events::ModelCallUsage::stage_aggregate(
            "stage", "cmd", "model", "agent", true, &usage, cost,
        )
        .is_none());
        let with_tokens = command_usage(1, 1);
        let aggregate = crate::events::ModelCallUsage::stage_aggregate(
            "stage",
            "cmd",
            "model",
            "agent",
            true,
            &with_tokens,
            cost,
        )
        .unwrap();
        assert_eq!(aggregate.cost_usd, None);
        assert!(aggregate.reported);
    }
    for cost in [0.0, 0.5] {
        let aggregate = crate::events::ModelCallUsage::stage_aggregate(
            "stage",
            "cmd",
            "model",
            "agent",
            true,
            &usage,
            Some(cost),
        )
        .unwrap();
        assert_eq!(aggregate.cost_usd, Some(cost));
        assert!(!aggregate.reported);
        assert_eq!(
            serde_json::to_value(&aggregate.usage).unwrap(),
            serde_json::json!({"turns": 0})
        );
    }
}

fn command_usage(tokens: u64, turns: usize) -> UsageStats {
    serde_json::from_value(serde_json::json!({
        "prompt_tokens": tokens,
        "completion_tokens": tokens / 10,
        "cached_input_tokens": 3,
        "cache_creation_input_tokens": 2,
        "reasoning_tokens": 1,
        "turns": turns
    }))
    .unwrap()
}

struct PipelineBackend {
    scripted: Scripted,
    committed: Arc<Notify>,
    finish: Arc<Notify>,
}

#[async_trait::async_trait]
impl Backend for PipelineBackend {
    async fn run(
        &self,
        params: RunParams,
        interactive: InteractiveSession,
    ) -> Result<CompletedRun, ClientError> {
        let prompt = params.prompt.clone();
        let mut ctx = test_ctx(params.cwd.clone());
        ctx.params = params;
        let result = run_agent_loop(
            self.scripted.clone().erase("pipeline-accounting"),
            &prompt,
            ctx,
            crate::clients::CancelToken::new(),
            loop_opts(None),
            interactive,
        )
        .await;
        // Usage commits on stream drop; hold B after that, before backend return.
        if self.scripted.requests().len() == 2 {
            self.committed.notify_one();
            self.finish.notified().await;
        }
        result
    }

    fn model(&self) -> &str {
        "pipeline-accounting"
    }
}

fn assert_totals(path: &std::path::Path, id: &str, tokens: u64) {
    let state: Value =
        serde_json::from_slice(&std::fs::read(path.join("state.json")).unwrap()).unwrap();
    assert_eq!(state["token_usage"]["prompt_tokens"], tokens);
    let listing = list_runs()
        .into_iter()
        .find(|run| run.view.id == id)
        .unwrap();
    assert_eq!(listing.view.usage.prompt_tokens, Some(tokens));
}

#[tokio::test]
async fn two_native_stages_persist_additive_totals_while_second_is_running() {
    let spec = "anthropic/two-native-stage-accounting";
    let stages = ["A", "B"].map(|name| {
        AgentBuilder::new(name)
            .prompt("finish")
            .model(ModelURI::parse(spec).unwrap())
            .build()
            .unwrap()
    });
    let sequence = stages
        .into_iter()
        .fold(SequenceBuilder::new("pipeline"), |builder, stage| {
            builder.stage(stage)
        })
        .build()
        .unwrap();
    let (_sandbox, mut gremlin) = GremlinBuilder::new([sequence]).model(spec).build();
    let started = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    let committed = Arc::new(Notify::new());
    let finish = Arc::new(Notify::new());
    let run_finished = std::cell::Cell::new(false);
    let backend = Arc::new(PipelineBackend {
        scripted: Scripted::steps([
            vec![Step::Events(done(12000))],
            vec![
                Step::Wait {
                    started: started.clone(),
                    release: release.clone(),
                },
                Step::Events(done(800)),
            ],
        ]),
        committed: committed.clone(),
        finish: finish.clone(),
    });
    install_test_backend(&ModelURI::parse(spec).unwrap().to_string(), backend.clone());
    let path = gremlin.state.state_dir();
    let id = gremlin.id.to_string();
    let (_guard, mut rx) = crate::events::subscribe_run(&id);
    let observe = async {
        started.notified().await;
        assert_eq!(
            backend.scripted.requests().len(),
            2,
            "B has started its real native request"
        );
        assert_totals(&path, &id, 12000);
        release.notify_one();
        loop {
            let Recv::Event(event) = rx.recv().await else {
                panic!("subscription lost");
            };
            if matches!(event.kind(), EventKind::UsageCommitted { .. }) {
                let state: Value =
                    serde_json::from_slice(&std::fs::read(path.join("state.json")).unwrap())
                        .unwrap();
                if state["token_usage"]["prompt_tokens"] == 12800 {
                    committed.notified().await;
                    assert!(
                        !run_finished.get(),
                        "B must still be running after usage commits"
                    );
                    assert_totals(&path, &id, 12800);
                    finish.notify_one();
                    break;
                }
            }
        }
    };
    let (result, ()) = tokio::time::timeout(std::time::Duration::from_secs(15), async {
        let run = async {
            let result = gremlin.run(None).await;
            run_finished.set(true);
            result
        };
        tokio::join!(run, observe)
    })
    .await
    .expect("native pipeline stalled");
    result.unwrap();
    use crate::executor::state::{contracts::StateStore, FileSystemStateStore};
    let store = FileSystemStateStore::from_path(path.clone());
    let writer = store.append_stream("log").await.unwrap();
    writer.close().await.unwrap();
    assert_totals(&path, &id, 12800);
    let records = crate::executor::accounting_test_support::records(&path);
    assert_eq!(records.len(), 2);
    assert_eq!(
        records
            .iter()
            .map(|record| record.usage.usage.prompt_tokens.unwrap())
            .collect::<Vec<_>>(),
        vec![12000, 800]
    );
    let state = crate::executor::accounting_test_support::read_json(&path, "state.json");
    assert_eq!(state["token_usage"]["turns"], 2);
    let rows = crate::executor::accounting_test_support::usage_rows(&path);
    assert_eq!(rows.len(), 2);
    for (stage, tokens) in [("pipeline.A", 12000), ("pipeline.B", 800)] {
        let row = rows.iter().find(|row| row["stage"] == stage).unwrap();
        assert_eq!(row["prompt_tokens"], tokens);
        assert_eq!(row["turns"], 1);
    }
}
