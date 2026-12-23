//! Dispatch configured deployments to their wire protocol backend.

use std::collections::HashMap;
use std::sync::Arc;

use futures::future::BoxFuture;
use indexmap::IndexMap;

use crate::clients::backend::Backend;
use crate::clients::foundry::{Connection, Protocol};

pub(super) fn build(
    model: &str,
    native_block: &HashMap<String, Vec<String>>,
    extra_params: &IndexMap<String, String>,
) -> Result<Arc<dyn Backend>, String> {
    if model.is_empty() {
        return Err("a deployment name is required, as in foundry/<deployment>".into());
    }
    dispatch(&Connection::load()?, model, native_block, extra_params)
}

pub(crate) fn dispatch(
    connection: &Connection,
    model: &str,
    native_block: &HashMap<String, Vec<String>>,
    extra_params: &IndexMap<String, String>,
) -> Result<Arc<dyn Backend>, String> {
    let route = connection.route(model)?;
    match route.protocol {
        Protocol::AnthropicMessages => super::anthropic::AnthropicBackend::with_transport(
            "foundry", &route.base_url, route.transport, model, native_block, extra_params,
        ),
        Protocol::OpenaiResponses => super::openai_responses::OpenAiResponsesBackend::with_transport(
            "foundry", &route.base_url, route.transport, model, native_block, extra_params,
        ),
    }
}

pub(super) fn list_models() -> BoxFuture<'static, Result<Vec<String>, String>> {
    Box::pin(async { crate::clients::foundry::deployment_names() })
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeMap;
    use std::io::{BufRead, Read, Write};
    use std::sync::Mutex;

    use futures::StreamExt;
    use rig_core::completion::{CompletionRequest, Message};

    use crate::clients::compaction::ResolvedRequestContext;
    use crate::clients::token_provider::{TokenProvider, TokenProviderError};

    #[derive(Default)]
    struct RecordingTokenProvider(Mutex<Vec<String>>);

    #[async_trait::async_trait]
    impl TokenProvider for RecordingTokenProvider {
        async fn get_token(&self, scope: &str) -> Result<String, TokenProviderError> {
            self.0.lock().unwrap().push(scope.to_string());
            Ok("recorded-token".into())
        }
    }

    fn capture(listener: std::net::TcpListener) -> (String, serde_json::Value) {
        let (stream, _) = listener.accept().unwrap();
        stream.set_read_timeout(Some(std::time::Duration::from_secs(10))).unwrap();
        let mut reader = std::io::BufReader::new(stream);
        let mut headers = String::new();
        let mut length = 0;
        loop {
            let mut line = String::new();
            reader.read_line(&mut line).unwrap();
            if line == "\r\n" { break; }
            if let Some(value) = line.to_lowercase().strip_prefix("content-length:") {
                length = value.trim().parse::<usize>().unwrap();
            }
            headers.push_str(&line);
        }
        let mut body = vec![0; length];
        reader.read_exact(&mut body).unwrap();
        write!(reader.get_mut(), "HTTP/1.1 400 Bad Request\r\nContent-Type: application/json\r\nContent-Length: 2\r\nConnection: close\r\n\r\n{{}}").unwrap();
        (headers, serde_json::from_slice(&body).unwrap())
    }

    #[tokio::test]
    async fn deployments_use_their_routes_and_one_bearer_credential() {
        for (deployment, compact, path) in [
            ("arbitrary-a", false, "/anthropic/v1/messages"),
            ("arbitrary-a", true, "/anthropic/v1/messages"),
            ("arbitrary-b", false, "/openai/v1/responses"),
        ] {
            let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
            let endpoint = format!("http://{}", listener.local_addr().unwrap());
            let server = std::thread::spawn(move || capture(listener));
            let provider = Arc::new(RecordingTokenProvider::default());
            let connection = Connection::new(endpoint, BTreeMap::from([
                ("arbitrary-a".into(), Protocol::AnthropicMessages),
                ("arbitrary-b".into(), Protocol::OpenaiResponses),
            ]), provider.clone());
            let backend = dispatch(&connection, deployment, &HashMap::new(), &IndexMap::new()).unwrap();
            assert_eq!(backend.name(), "foundry");
            let messages = vec![Message::user("hello")];
            tokio::time::timeout(std::time::Duration::from_secs(10), async {
                if compact {
                    let context = ResolvedRequestContext {
                        provider: "foundry".into(), usage_attribution: None,
                        prompt_cache_key: None, model: deployment.into(), system: None,
                        tools: vec![], extra: None, temperature: None, max_tokens: Some(128),
                    };
                    let _ = backend.compact(&messages, &context).await;
                } else {
                    let model = backend.build_model(&format!("foundry/{deployment}")).unwrap();
                    let request = CompletionRequest::from(messages).max_tokens(128);
                    if let Ok(mut stream) = model.stream(request) {
                        while stream.next().await.is_some() {}
                    }
                }
            }).await.expect("request timed out");
            let (headers, body) = server.join().unwrap();
            assert_eq!(headers.lines().next().unwrap(), format!("POST {path} HTTP/1.1"));
            assert_eq!(body["model"], deployment);
            let headers: Vec<_> = headers.lines().skip(1).map(str::to_ascii_lowercase).collect();
            let credentials: Vec<_> = headers.iter().filter(|line| {
                line.starts_with("authorization:") || line.starts_with("x-api-key:") || line.starts_with("api-key:")
            }).collect();
            assert_eq!(credentials, vec![&"authorization: bearer recorded-token".to_string()]);
            assert_eq!(*provider.0.lock().unwrap(), vec!["https://cognitiveservices.azure.com/.default"]);
        }
    }

    #[tokio::test]
    async fn configured_deployments_are_listed_in_order_without_login() {
        let root = tempfile::tempdir().unwrap();
        let mut env = crate::test_support::EnvGuard::lock();
        env.set("GREMLINS_SANDBOX_ROOT", root.path());
        let path = crate::clients::config::providers_path();
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(path, "foundry:\n  resource: my-resource\n  auth: client-secret\n  deployments:\n    z-deployment: anthropic-messages\n    a-deployment: openai-responses\n").unwrap();
        assert_eq!(list_models().await.unwrap(), vec!["a-deployment", "z-deployment"]);
    }
}
