//! Types an embedder builds or implements outside the crate.

use super::*;

#[test]
fn resolved_middleware_struct_update_compiles_outside_the_crate() {
    let resolved = ResolvedMiddleware {
        prompt_cache: Some(PromptCacheSettings {
            ttl: Some(CacheTtl::OneHour),
        }),
        ..ResolvedMiddleware::default()
    };

    assert!(!resolved.is_empty());
    assert_eq!(
        resolved.prompt_cache.and_then(|cache| cache.ttl),
        Some(CacheTtl::OneHour)
    );
    assert!(resolved.pii.is_none() && resolved.context_budget.is_none());
}

#[test]
fn builtin_stage_labels_keep_their_order() {
    assert_eq!(
        STAGE_ORDER,
        [
            "tool_privacy",
            "command_filter",
            "tool_selection",
            "compression",
            "request_privacy",
            "context_budget",
            "final_egress",
            "prompt_cache",
            "cache_telemetry",
        ]
    );
}

#[derive(Debug)]
struct EmbeddedMcp;

#[async_trait]
impl orno_core::mcp::McpClient for EmbeddedMcp {
    fn server_name(&self) -> &'static str {
        "embedded"
    }

    async fn initialize(&self) -> Result<Vec<orno_core::mcp::McpTool>, orno_core::McpError> {
        Ok(vec![orno_core::mcp::McpTool {
            name: "describe".into(),
            description: "Describe the frame".into(),
            schema: json!({"type":"object"}),
        }])
    }

    async fn call_tool(
        &self,
        _tool: &str,
        _args: serde_json::Value,
    ) -> Result<orno_core::mcp::McpToolCallResult, orno_core::McpError> {
        Ok(orno_core::mcp::McpToolCallResult {
            ok: true,
            content: "wide shot".into(),
        })
    }

    async fn shutdown(&self) -> Result<(), orno_core::McpError> {
        Ok(())
    }
}

#[tokio::test]
async fn custom_mcp_uses_public_literals_and_shared_lifecycle() {
    use orno_core::mcp::McpClient;
    use orno_core::tool::{McpToolHandler, McpToolHandlerConfig, ToolEffect, ToolHandler};

    let client: Arc<dyn McpClient> = Arc::new(EmbeddedMcp);
    let tool = client.initialize().await.unwrap().pop().unwrap();
    let handler = McpToolHandler::new(
        McpToolHandlerConfig {
            tool_name: format!("mcp.embedded.{}", tool.name),
            server: "embedded".into(),
            tool: tool.name,
            description: tool.description,
            schema: tool.schema,
            body_excerpt_max_bytes: 256,
            redactor: Arc::new(Redactor::default()),
            effect: ToolEffect::ReadOnly,
        },
        client.clone(),
        Arc::new(InMemorySink::new()),
    );
    assert_eq!(handler.name(), "mcp.embedded.describe");
    assert_eq!(handler.effect(), ToolEffect::ReadOnly);
    assert_eq!(
        client
            .call_tool("describe", json!({}))
            .await
            .unwrap()
            .content,
        "wide shot"
    );
    client.shutdown().await.unwrap();
}
