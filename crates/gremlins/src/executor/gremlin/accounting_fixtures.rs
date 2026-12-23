//! Worker-bound accounting evidence and durable projection arrangements.

use super::Gremlin;
use crate::executor::accounting::{journal::NativeJournal, UsageRecord};
use crate::executor::run_log::RunLog;
use crate::executor::state::contracts::StateStore;
use serde_json::Value;

fn checkpoint_token_usage(store: &dyn StateStore) -> serde_json::Map<String, Value> {
    let mut checkpoint = store
        .read_checkpoint()
        .expect("read accounting checkpoint")
        .decode_object()
        .expect("decode accounting checkpoint");
    match checkpoint.remove("token_usage") {
        Some(Value::Object(usage)) => usage,
        _ => panic!("accounting checkpoint must contain a token_usage object"),
    }
}

impl Gremlin {
    pub(in crate::executor) fn assert_no_chat_balances(&self) {
        let checkpoint = self
            .state
            .as_ref()
            .read_checkpoint()
            .expect("read worker accounting checkpoint")
            .decode_object()
            .expect("decode worker accounting checkpoint");
        for field in [
            "session_chat_starting_usage",
            "session_chat_cmd_usage",
            "session_chat_outer_usage",
        ] {
            assert!(
                checkpoint.get(field).is_none_or(Value::is_null),
                "unexpected {field}"
            );
        }
    }

    pub(in crate::executor) fn assert_persisted_tokens(
        &self,
        prompt_tokens: u64,
        completion_tokens: u64,
    ) {
        let usage = checkpoint_token_usage(self.state.as_ref());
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

    pub(in crate::executor) fn bind_prompt_tokens_assertion(&self) -> impl FnOnce(u64) + 'static {
        let store = self.state.clone();
        move |expected| {
            let usage = checkpoint_token_usage(store.as_ref());
            let actual = usage
                .get("prompt_tokens")
                .expect("accounting checkpoint must contain prompt tokens");
            assert_eq!(actual, &Value::from(expected), "persisted prompt tokens");
        }
    }

    pub(in crate::executor) async fn arrange_durable_accounting_projection(
        &self,
        record: &UsageRecord,
        line: String,
    ) {
        let store = self.state.clone();
        let log = RunLog::start(store.clone(), self.id().to_string(), None);
        let mut journal = NativeJournal::load(store.clone()).await.unwrap();
        assert!(journal
            .prepare(store.clone(), record, line.as_bytes())
            .await
            .unwrap());
        log.durable_append(line.into_bytes()).await.unwrap();
        journal
            .project(store, false, Some(&record.usage.request_id))
            .await
            .unwrap();
        log.close().await.unwrap();
    }

    pub(in crate::executor) fn initialize_parallel_accounting_snapshot(&self, snapshot: &Value) {
        super::publication::initialize(self.state.as_ref(), &serde_json::to_vec(snapshot).unwrap())
            .unwrap();
    }
}
