use super::*;

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use serde_json::{json, Value};
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::TcpListener;

use crate::clients::foundry::Protocol;
use crate::clients::token_provider::{TokenProvider, TokenProviderError};
use crate::test_support::EnvGuard;

struct MockTokenProvider {
    fail: bool,
}

#[async_trait::async_trait]
impl TokenProvider for MockTokenProvider {
    async fn get_token(&self, _scope: &str) -> Result<String, TokenProviderError> {
        if self.fail {
            Err(TokenProviderError::Other(
                "mock credential unavailable".into(),
            ))
        } else {
            Ok("mock-token".into())
        }
    }
}

fn connection(endpoint: String, protocol: Protocol, fail: bool) -> Connection {
    Connection::new(
        endpoint,
        BTreeMap::from([("probe-deployment".into(), protocol)]),
        Arc::new(MockTokenProvider { fail }),
    )
}

fn success_sse(protocol: Protocol) -> String {
    let events = match protocol {
        Protocol::AnthropicMessages => vec![
            json!({"type":"message_start","message":{"id":"msg_probe","type":"message",
                "role":"assistant","model":"probe-deployment","content":[],
                "usage":{"input_tokens":1,"output_tokens":0}}}),
            json!({"type":"content_block_start","index":0,"content_block":{"type":"text","text":""}}),
            json!({"type":"content_block_delta","index":0,"delta":{"type":"text_delta","text":"OK"}}),
            json!({"type":"content_block_stop","index":0}),
            json!({"type":"message_delta","delta":{"stop_reason":"end_turn"},"usage":{"output_tokens":1}}),
            json!({"type":"message_stop"}),
        ],
        Protocol::OpenaiResponses => vec![json!({"type":"response.completed","response":{
            "id":"resp_probe","object":"response","status":"completed","model":"probe-deployment",
            "output":[{"id":"msg_probe","type":"message","role":"assistant","status":"completed",
                "content":[{"type":"output_text","text":"OK","annotations":[]}]}],
            "usage":{"input_tokens":1,"output_tokens":1,"total_tokens":2}
        }})],
    };
    events
        .into_iter()
        .map(|event| {
            format!(
                "event: {}\ndata: {event}\n\n",
                event["type"].as_str().unwrap()
            )
        })
        .collect()
}

async fn serve_once(listener: TcpListener, status: u16, response: String) -> (TcpListener, Value) {
    let (stream, _) = listener.accept().await.unwrap();
    let mut reader = BufReader::new(stream);
    let mut length = None;
    loop {
        let mut line = String::new();
        assert_ne!(reader.read_line(&mut line).await.unwrap(), 0);
        if line == "\r\n" {
            break;
        }
        if let Some(value) = line.to_ascii_lowercase().strip_prefix("content-length:") {
            length = Some(value.trim().parse::<usize>().unwrap());
        }
    }
    let mut body = vec![0; length.expect("request content length")];
    reader.read_exact(&mut body).await.unwrap();
    let content_type = if status == 200 {
        "text/event-stream"
    } else {
        "application/json"
    };
    let headers = format!(
        "HTTP/1.1 {status} Test\r\nContent-Type: {content_type}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
        response.len()
    );
    reader
        .get_mut()
        .write_all(headers.as_bytes())
        .await
        .unwrap();
    reader
        .get_mut()
        .write_all(response.as_bytes())
        .await
        .unwrap();
    reader.get_mut().shutdown().await.unwrap();
    (listener, serde_json::from_slice(&body).unwrap())
}

#[tokio::test]
async fn probe_classifies_live_responses_and_sends_one_request() {
    let bare_jwt = "eyJhbGciOiJub25lIn0.eyJzdWIiOiJzeW50aGV0aWMifQ.c2lnbmF0dXJl";
    let cases = [
        (200, json!({}), None),
        (
            401,
            json!({"code":"Unauthorized","message":format!(
                "probe rejected; Authorization: Bearer mock-token; credential {bare_jwt}; sign in again"
            )}),
            Some(FailureKind::SignIn),
        ),
        (
            403,
            json!({"code":"Forbidden","message":"probe rejected"}),
            Some(FailureKind::Permission),
        ),
        (
            404,
            json!({"code":"DeploymentNotFound"}),
            Some(FailureKind::UnknownDeployment),
        ),
        (
            404,
            json!({"type":"DeploymentNotFound"}),
            Some(FailureKind::UnsupportedApi),
        ),
        (
            429,
            json!({"code":"TooManyRequests","message":"probe rejected"}),
            Some(FailureKind::Throttled),
        ),
        (0, json!({}), Some(FailureKind::Connectivity)),
    ];
    for protocol in [Protocol::AnthropicMessages, Protocol::OpenaiResponses] {
        for (status, error, expected) in &cases {
            let (status, expected) = (*status, *expected);
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let endpoint = format!("http://{}", listener.local_addr().unwrap());
            if status == 0 {
                drop(listener);
                let failure = tokio::time::timeout(
                    Duration::from_secs(10),
                    probe_with(&connection(endpoint, protocol, false), "probe-deployment"),
                )
                .await
                .expect("probe timed out")
                .unwrap_err();
                assert_eq!(Some(failure.kind), expected, "{failure:?}");
                continue;
            }
            let response = if status == 200 {
                success_sse(protocol)
            } else {
                json!({"error":error}).to_string()
            };
            let server = tokio::spawn(async move {
                tokio::time::timeout(
                    Duration::from_secs(10),
                    serve_once(listener, status, response),
                )
                .await
                .expect("server timed out")
            });
            let result = tokio::time::timeout(
                Duration::from_secs(10),
                probe_with(&connection(endpoint, protocol, false), "probe-deployment"),
            )
            .await
            .expect("probe timed out");
            assert_eq!(
                result.as_ref().err().map(|failure| failure.kind),
                expected,
                "{protocol:?} HTTP {status}: {result:?}"
            );
            if status == 401 {
                let failure = result.as_ref().unwrap_err();
                assert!(failure.detail.contains("Unauthorized"));
                assert!(failure.detail.contains("probe rejected; Authorization:"));
                assert!(failure.detail.contains("sign in again"));
                assert!(!failure.detail.contains("mock-token"));
                assert!(!failure.detail.contains(bare_jwt));
            }
            if status == 404 {
                assert_eq!(result.as_ref().unwrap_err().detail, "DeploymentNotFound");
            }
            let (listener, body) = server.await.unwrap();
            assert_eq!(body["model"], "probe-deployment");
            let listener = listener.into_std().unwrap();
            assert_eq!(
                listener.accept().unwrap_err().kind(),
                std::io::ErrorKind::WouldBlock,
                "{protocol:?} HTTP {status} sent more than one request"
            );
        }
    }
}

#[tokio::test]
async fn failed_token_acquisition_is_sign_in_failure() {
    let connection = connection(
        "http://127.0.0.1:1".into(),
        Protocol::AnthropicMessages,
        true,
    );
    let failure = check_sign_in_with(&connection).await.unwrap_err();
    assert_eq!(failure.kind, FailureKind::SignIn);
    assert!(failure.detail.contains("mock credential unavailable"));
}

#[test]
fn status_describes_local_configuration_without_exposing_credentials() {
    let root = tempfile::tempdir().unwrap();
    let mut env = EnvGuard::lock();
    env.set("GREMLINS_SANDBOX_ROOT", root.path());
    env.set("AZURE_TENANT_ID", "recognizable-tenant");
    env.set("AZURE_CLIENT_ID", "");
    env.set(
        "AZURE_CLIENT_SECRET",
        "recognizable-client-secret-do-not-display",
    );
    let path = crate::clients::config::providers_path();
    std::fs::create_dir_all(path.parent().unwrap()).unwrap();
    std::fs::write(&path, "foundry:\n  resource: My-Resource\n  auth: client-secret\n  deployments:\n    claude-test: anthropic-messages\n    gpt-test: openai-responses\n").unwrap();

    let status = status().unwrap();
    assert_eq!(status.config_path, path);
    assert_eq!(status.endpoint, "https://my-resource.services.ai.azure.com");
    assert_eq!(status.auth, "client-secret");
    assert_eq!(
        status
            .variables
            .iter()
            .map(|v| (v.name, v.set))
            .collect::<Vec<_>>(),
        vec![
            ("AZURE_TENANT_ID", true),
            ("AZURE_CLIENT_ID", false),
            ("AZURE_CLIENT_SECRET", true),
        ]
    );
    assert_eq!(status.deployments.len(), 2);
    for (deployment, name, protocol, suffix) in [
        (
            &status.deployments[0],
            "claude-test",
            "anthropic-messages",
            "/anthropic/v1/messages",
        ),
        (
            &status.deployments[1],
            "gpt-test",
            "openai-responses",
            "/openai/v1/responses",
        ),
    ] {
        assert_eq!(deployment.name, name);
        assert_eq!(
            deployment.model_reference,
            format!("model://foundry/{name}")
        );
        assert_eq!(deployment.protocol, protocol);
        assert_eq!(
            deployment.inference_url,
            format!("{}{suffix}", status.endpoint)
        );
    }
}
