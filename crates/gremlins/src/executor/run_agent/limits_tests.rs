use super::*;
use crate::builders::agent::AgentBuilder;
use crate::clients::agent::agent_loop::{loop_opts, run_agent_loop, RunContext};
use crate::clients::agent::scripted::{
    bash_call, reply_turn, request_tool_results, scripted_turn, ScriptedModel,
};
use crate::clients::backend::Backend;
use crate::clients::client::install_test_backend;
use crate::clients::protocol::CompletedRun;
use crate::clients::InteractiveSession;
use crate::definition::StaticDefinition;
use crate::executor::gremlin::RuntimeConfig;
use crate::executor::stage_boundary::StageInvocation;
use crate::executor::test_harness::GremlinBuilder;
use std::sync::Arc;
use std::time::Duration;

struct LimitsBackend(ScriptedModel);

#[async_trait::async_trait]
impl Backend for LimitsBackend {
    async fn run(
        &self,
        params: RunParams,
        interactive: InteractiveSession,
    ) -> Result<CompletedRun, ClientError> {
        let prompt = params.prompt.clone();
        run_agent_loop(
            self.0.clone().erase(),
            &prompt,
            RunContext::from_params(params),
            crate::clients::CancelToken::new(),
            loop_opts(None),
            interactive,
        )
        .await
    }

    fn model(&self) -> &str {
        "executor-limits"
    }

    fn resolved_params(&self) -> Option<crate::clients::params::ResolvedParams> {
        Some(Default::default())
    }
}

async fn execute(gremlin: &mut Gremlin, spec: &str) {
    let node = StaticDefinition::stub().convert_stage(
        AgentBuilder::new("read-probe")
            .prompt("Print probe.txt with Bash and finish.")
            .model(crate::model_uri::ModelURI::parse(spec).unwrap())
            .build()
            .unwrap(),
    );
    let invocation = StageInvocation::enter(gremlin.id.as_str(), node.name(), "agent");
    run_agent(&node, gremlin, &invocation, None, None)
        .await
        .unwrap();
}

#[tokio::test]
#[allow(clippy::await_holding_lock)]
async fn concurrent_gremlins_keep_snapshotted_tool_output_caps_after_config_reload() {
    let (sandbox, mut small) = GremlinBuilder::new([]).random_id().build();
    let settings_path = sandbox.join("config/settings.yaml");
    std::fs::create_dir_all(settings_path.parent().unwrap()).unwrap();
    let reload = |cap| {
        std::fs::write(&settings_path, format!("max-tool-output-bytes: {cap}\n")).unwrap();
        Arc::new(config::Config::load().unwrap())
    };
    small.runtime_config = RuntimeConfig::snapshot(reload(256), None);

    let large_dir = sandbox.join("large-state");
    std::fs::create_dir_all(large_dir.join("artifacts")).unwrap();
    crate::executor::state::write_state(
        &large_dir,
        serde_json::json!({"id": "gr-large-limits", "attempt": "test-0001"})
            .as_object()
            .unwrap(),
    )
    .unwrap();
    let large_settings = reload(4096);
    let mut large = GremlinBuilder::new([]).id("gr-large-limits").at(
        large_dir,
        None,
        sandbox.path().to_path_buf(),
    );
    large.runtime_config = RuntimeConfig::snapshot(large_settings, None);

    let payload = format!("cap-probe-{}", "x".repeat(8192));
    let path = sandbox.join("probe.txt");
    std::fs::write(&path, &payload).unwrap();
    let script = |name: &str| {
        ScriptedModel::from_turns(
            name,
            [
                scripted_turn([bash_call(
                    "print-probe",
                    &format!("cat '{}'", path.display()),
                )]),
                reply_turn("read complete", "done"),
            ],
        )
    };
    let small_script = script("small-limits");
    let large_script = script("large-limits");
    let suffix = crate::executor::state::token_hex(8);
    let small_spec = format!("openai/small-limits-{suffix}");
    let large_spec = format!("openai/large-limits-{suffix}");
    for (spec, script) in [(&small_spec, &small_script), (&large_spec, &large_script)] {
        install_test_backend(
            &crate::model_uri::ModelURI::parse(spec).unwrap().to_string(),
            Arc::new(LimitsBackend(script.clone())),
        );
    }

    // A third configuration must affect neither already-created runtime.
    let _ = reload(64);
    config::init_global().unwrap();
    tokio::time::timeout(Duration::from_secs(10), async {
        tokio::join!(
            execute(&mut small, &small_spec),
            execute(&mut large, &large_spec)
        );
    })
    .await
    .expect("both scripted gremlins must finish");

    let result = |script: &ScriptedModel| {
        let requests = script.requests();
        assert_eq!(requests.len(), 2);
        request_tool_results(&requests[1])
            .into_iter()
            .find(|result| result.contains("cap-probe-"))
            .expect("actual Bash result must reach the next model request")
    };
    let small_result = result(&small_script);
    let large_result = result(&large_script);
    assert!(small_result.len() <= 256, "{small_result}");
    assert!(small_result.len() > 64, "must not use reloaded global cap");
    assert!(!small_result.contains(&payload), "small run must truncate");
    assert!(large_result.len() <= 4096, "{large_result}");
    assert!(large_result.len() > 256, "must retain its own larger cap");
    assert!(!large_result.contains(&payload), "large run must truncate");
}
