mod context_writes;
mod custom_descriptors;
mod domains;
mod gates;
#[cfg(all(feature = "mcp", unix))]
mod mcp;
#[cfg(unix)]
mod privacy;
#[cfg(all(feature = "mcp", unix))]
mod registration;

use crate::agent::Agent;
use crate::agent::loop_agent::LoopAgent;
use crate::events::{Event, InMemorySink};
use crate::llm::dummy::ScriptedTransport;
use crate::pipeline::Root;
#[cfg(all(feature = "mcp", unix))]
use crate::pipeline::schema::DeclaredEffect;
use crate::test_support::agent::{EchoTool, FixedResolver, agent_with_tools, request};
use crate::tool::{ToolEffect, ToolHandler, WebFetchHandler};
use rstest::rstest;
use std::sync::Arc;

/// Python stdio MCP server behind `start_mcp_fixture`: argv[1] records the
/// call arguments, argv[2] is the mode.
#[cfg(all(feature = "mcp", unix))]
const MCP_FIXTURE_SERVER: &str = r#"
import json, sys, time
from pathlib import Path

MODE = sys.argv[2]
for line in sys.stdin:
    msg = json.loads(line)
    method = msg.get("method")
    if method == "initialize":
        result = {"protocolVersion":"2024-11-05","capabilities":{"tools":{}},
                  "serverInfo":{"name":"gate-fixture","version":"1"}}
    elif method == "tools/list":
        schema = {"type":"object","properties":{"message":{"type":"string"}},"required":["message"]}
        result = {"tools":[{"name":"echo","description":"Synthetic fixture","inputSchema":schema}]}
    elif method == "tools/call":
        Path(sys.argv[1]).write_text(json.dumps(msg["params"]["arguments"]))
        if MODE == "exit":
            sys.exit(0)
        if MODE == "slow":
            time.sleep(3)
        result = {"content":[{"type":"text","text":"fixture effect completed"}],"isError":False}
    else:
        continue
    print(json.dumps({"jsonrpc":"2.0","id":msg["id"],"result":result}), flush=True)
"#;

/// Stdio fixture with one `echo` tool; `mode` picks how `tools/call` ends:
/// `echo` answers, `slow` answers after 3s, `exit` drops the connection.
#[cfg(all(feature = "mcp", unix))]
async fn start_mcp_fixture(
    invoked: &std::path::Path,
    mode: &str,
    call_timeout_secs: u64,
) -> (crate::mcp::RmcpClient, crate::mcp::McpTool) {
    use crate::mcp::{McpClient, McpTool, RmcpClient};
    use crate::pipeline::schema::McpStdioConfig;

    let config = McpStdioConfig {
        command: vec![
            "/usr/bin/python3".into(),
            "-c".into(),
            MCP_FIXTURE_SERVER.into(),
            invoked.to_str().unwrap().into(),
            mode.into(),
        ],
        env: Default::default(),
        call_timeout_secs: Some(call_timeout_secs),
        startup_timeout_secs: None,
        effect: DeclaredEffect::default(),
    };
    let client = RmcpClient::new_stdio("gate".into(), &config, None).unwrap();
    let tools = tokio::time::timeout(std::time::Duration::from_secs(5), client.initialize())
        .await
        .unwrap()
        .unwrap();
    let [discovered]: [McpTool; 1] = tools
        .try_into()
        .unwrap_or_else(|_| panic!("fixture advertises one tool"));
    (client, discovered)
}

/// `mcp.gate.echo` bound to the fixture client with the given runtime effect.
#[cfg(all(feature = "mcp", unix))]
fn mcp_fixture_handler(
    client: Arc<crate::mcp::RmcpClient>,
    discovered: &crate::mcp::McpTool,
    sink: Arc<InMemorySink>,
    effect: ToolEffect,
) -> Arc<dyn ToolHandler> {
    use crate::events::Redactor;
    use crate::tool::{McpToolHandler, McpToolHandlerConfig};

    Arc::new(McpToolHandler::new(
        McpToolHandlerConfig {
            tool_name: "mcp.gate.echo".into(),
            server: "gate".into(),
            tool: discovered.name.clone(),
            description: discovered.description.clone(),
            schema: discovered.schema.clone(),
            body_excerpt_max_bytes: 256,
            redactor: Arc::new(Redactor::default()),
            effect,
        },
        client,
        sink,
    ))
}
