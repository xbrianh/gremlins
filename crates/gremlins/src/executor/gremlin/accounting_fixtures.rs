//! Worker-bound accounting evidence and durable projection arrangements.

use super::Gremlin;
use crate::executor::accounting::UsageRecord;
use crate::executor::state::contracts::StateStore;
use serde_json::Value;

async fn checkpoint_token_usage(store: &dyn StateStore) -> serde_json::Map<String, Value> {
    let mut checkpoint = store
        .read_checkpoint()
        .await
        .expect("read accounting checkpoint")
        .decode_object()
        .expect("decode accounting checkpoint");
    match checkpoint.remove("token_usage") {
        Some(Value::Object(usage)) => usage,
        _ => panic!("accounting checkpoint must contain a token_usage object"),
    }
}

impl Gremlin {
    pub(in crate::executor) async fn assert_persisted_tokens(
        &self,
        prompt_tokens: u64,
        completion_tokens: u64,
    ) {
        let usage = checkpoint_token_usage(self.state.as_ref()).await;
        let prompt = usage
            .get("prompt_tokens")
            .expect("accounting checkpoint must contain prompt tokens");
        let completion = usage
            .get("completion_tokens")
            .expect("accounting checkpoint must contain completion tokens");
        assert_eq!(
            prompt,
            &Value::from(prompt_tokens),
            "persisted prompt tokens"
        );
        assert_eq!(
            completion,
            &Value::from(completion_tokens),
            "persisted completion tokens"
        );
    }

    pub(in crate::executor) fn bind_prompt_tokens_assertion(
        &self,
    ) -> impl FnOnce(u64) -> std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send>> + 'static
    {
        let store = self.state.clone();
        move |expected| {
            Box::pin(async move {
                let usage = checkpoint_token_usage(store.as_ref()).await;
                let actual = usage
                    .get("prompt_tokens")
                    .expect("accounting checkpoint must contain prompt tokens");
                assert_eq!(actual, &Value::from(expected), "persisted prompt tokens");
            })
        }
    }

    pub(in crate::executor) async fn arrange_durable_accounting_projection(
        &mut self,
        record: &UsageRecord,
    ) {
        self.ensure_accounting().unwrap();
        crate::events::emit_corr_event(
            &record.corr_id,
            crate::events::EventKind::ModelCallUsage {
                usage: record.usage.clone(),
            },
        );
        self.flush_accounting().await.unwrap();
    }

    pub(in crate::executor) async fn initialize_parallel_accounting_snapshot(
        &self,
        snapshot: &Value,
    ) {
        super::snapshot::save(self.state.as_ref(), &serde_json::to_vec(snapshot).unwrap())
            .await
            .unwrap();
    }
}
