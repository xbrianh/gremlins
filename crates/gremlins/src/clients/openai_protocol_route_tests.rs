use std::collections::HashMap;
use std::time::Duration;

use indexmap::IndexMap;
use rig_core::http_client::DynHttpClient;
use rig_core::test_utils::{MockHttpResponse, SequencedHttpClient};
use serde_json::Value;

use crate::clients::backend::RunParams;
use crate::clients::backends;
use crate::clients::interactive::InteractiveSession;
use crate::events::CorrId;
use crate::test_support::EnvGuard;

pub(crate) async fn assert_registered_cache_key_routes() {
    let root = tempfile::tempdir().unwrap();
    let mut env = EnvGuard::lock();
    env.set("GREMLINS_SANDBOX_ROOT", root.path());
    for (provider, key_env, base_env, base) in [
        (
            "openai",
            "OPENAI_API_KEY",
            "OPENAI_BASE_URL",
            "https://api.openai.com/v1",
        ),
        ("xai", "XAI_API_KEY", "XAI_BASE_URL", "https://api.x.ai"),
    ] {
        // Keep the real production base URL and dialect selection; replace only transport.
        env.set(base_env, base);
        for explicit in [false, true] {
            let key = format!("offline-route-{provider}-{explicit}");
            env.set(key_env, &key);
            let http = SequencedHttpClient::new([MockHttpResponse::success_typed(
                include_str!("backends/chatgpt/done.sse"),
                "text/event-stream",
            )]);
            let raw = IndexMap::from_iter(
                [
                    ("reasoning".into(), "low".into()),
                    ("parallel_tool_calls".into(), "false".into()),
                ]
                .into_iter()
                .chain(explicit.then(|| ("prompt_cache_key".into(), "explicit-key".into()))),
            );
            let entry = backends::registry()
                .into_iter()
                .find(|e| e.name == provider)
                .unwrap();
            let backend =
                super::with_test_http_client(&key, base, DynHttpClient::new(http.clone()), || {
                    (entry.build)("test-model", &HashMap::new(), &raw).unwrap()
                });
            let prompt = "Finish this offline test";
            let conversation = crate::conversation::new_blank_conversation(prompt, false, None);
            let conversation_key = conversation.prompt_cache_key().to_owned();
            let params = RunParams {
                prompt: prompt.into(),
                prepopulated_conversation: conversation,
                cwd: Some(root.path().to_owned()),
                ..RunParams::empty(CorrId::new().with_run("registered-cache-route"))
            };
            let completed = tokio::time::timeout(
                Duration::from_secs(10),
                backend.run(params, InteractiveSession::unattached()),
            )
            .await
            .expect("offline backend run timed out")
            .unwrap();
            assert_eq!(completed.exit_code, 0, "{provider}");
            let requests = http.requests();
            assert_eq!(requests.len(), 1, "{provider}");
            let expected_uri = match provider {
                "openai" => "https://api.openai.com/v1/responses",
                "xai" => "https://api.x.ai/v1/responses",
                _ => unreachable!(),
            };
            assert_eq!(requests[0].uri, expected_uri, "{provider}");
            let body: Value = serde_json::from_slice(&requests[0].body).unwrap();
            let expected_key = if explicit {
                "explicit-key"
            } else {
                &conversation_key
            };
            assert_eq!(body["prompt_cache_key"], expected_key, "{provider}");
            assert_eq!(body["model"], "test-model", "{provider}");
            assert_eq!(body["stream"], true, "{provider}");
            assert_eq!(body["parallel_tool_calls"], false, "{provider}");
        }
    }
}
