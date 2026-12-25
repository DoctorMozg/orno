//! Traces of a pool that reports metadata only.

use super::*;

#[tokio::test]
async fn metadata_only_pool_silences_startup_and_requires_host_filter_for_spawned_traces() {
    use std::sync::Mutex;

    use tracing_subscriber::EnvFilter;

    if !tool_available("python3") {
        return;
    }

    let trace = tempfile::NamedTempFile::new().unwrap();
    let subscriber = tracing_subscriber::fmt()
        .with_ansi(false)
        .with_writer(Mutex::new(trace.reopen().unwrap()))
        .with_env_filter("trace")
        .with_filter_reloading();
    let filter = subscriber.reload_handle();
    tracing::subscriber::set_global_default(subscriber.finish()).unwrap();

    call_metadata_only_pool("unfiltered-reply-canary").await;
    let raw = std::fs::read_to_string(trace.path()).unwrap();
    assert!(
        raw.lines()
            .any(|line| line.contains("PeerMessage") && line.contains("unfiltered-reply-canary")),
        "rmcp's spawned service uses the host subscriber"
    );
    assert!(
        !raw.lines()
            .any(|line| line.contains("Service initialized as client")
                && line.contains("metadata-handshake-canary")),
        "rmcp's inline handshake must be quiet"
    );

    filter.reload(EnvFilter::new("trace,rmcp=off")).unwrap();
    call_metadata_only_pool("filtered-reply-canary").await;
    let filtered = std::fs::read_to_string(trace.path()).unwrap();
    assert!(!filtered[raw.len()..].contains("filtered-reply-canary"));
}

async fn call_metadata_only_pool(marker: &str) {
    use std::sync::Arc;

    use orno_core::events::{InMemorySink, Redactor};
    use orno_core::mcp::{McpSessionConfig, McpSessionPool};
    use orno_core::pipeline::{BashEnv, PipelineSpec};
    use orno_core::tool::ToolInvocation;
    use serde_json::json;

    let mut spec = PipelineSpec::from_plan_value(json!({
        "budget":{"max_agent_calls":1,"timeout_secs":20},
        "agents":{"a":{
            "provider":"openai","model":"fixture","allowed_tools":["mcp.fake.*"],
            "policy":{"max_iterations":1,"max_total_tokens":1000,"max_tool_calls":1,
                      "max_subagent_depth":0,"allow_mutations":false,"allow_network":false}
        }},
        "mcp_servers":{"fake":{"transport":"stdio","effect":"read_only","command":[
            "python3","-c",FAKE_MCP_SCRIPT.replace(r#""name":"fake""#, r#""name":"metadata-handshake-canary""#)
        ]}}
    }), &[]).unwrap();
    let mut pool = McpSessionPool::start(
        &mut spec,
        McpSessionConfig {
            run_id: "run_fixture".into(),
            started_at: tokio::time::Instant::now(),
            sink: Arc::new(InMemorySink::new()),
            redactor: Arc::new(Redactor::default()),
            body_excerpt_max_bytes: 128,
            metadata_only: true,
        },
        std::future::pending(),
    )
    .await
    .unwrap();
    let handlers = pool.take_tool_handlers();
    assert_eq!(
        handlers[0]
            .invoke(
                ToolInvocation::new("run_fixture", "a#1", "trace-fixture", &BashEnv::default()),
                json!({"message": marker})
            )
            .await
            .unwrap(),
        marker
    );
    pool.shutdown().await;
}
