//! Listing tools, calling them, and calls that fail.

use super::*;

#[tokio::test]
async fn rmcp_client_initialize_returns_tools() {
    if !tool_available("python3") {
        eprintln!("skipping mcp_fake: python3 not available");
        return;
    }

    let cfg = fake_server_config();
    let client = RmcpClient::new_stdio("fake".to_string(), &cfg, None).expect("client builds");
    let tools = client
        .initialize()
        .await
        .expect("initialize should succeed");

    assert_eq!(tools.len(), 1, "fake server advertises exactly one tool");
    assert_eq!(tools[0].name, "echo");
    assert!(!tools[0].description.is_empty());

    client.shutdown().await.expect("shutdown should succeed");
}

#[tokio::test]
async fn rmcp_client_call_tool_returns_content() {
    if !tool_available("python3") {
        eprintln!("skipping mcp_fake: python3 not available");
        return;
    }

    let cfg = fake_server_config();
    let client = RmcpClient::new_stdio("fake".to_string(), &cfg, None).expect("client builds");
    client
        .initialize()
        .await
        .expect("initialize should succeed");

    let args = serde_json::json!({"message": "hello from test"});
    let result = client
        .call_tool("echo", args)
        .await
        .expect("call_tool should succeed");

    assert!(result.ok, "echo tool should succeed: {result:?}");
    assert_eq!(result.content, "hello from test");

    client.shutdown().await.expect("shutdown should succeed");
}

#[tokio::test]
async fn rmcp_client_non_object_args_return_error() {
    if !tool_available("python3") {
        eprintln!("skipping mcp_fake: python3 not available");
        return;
    }

    let client = RmcpClient::new_stdio("fake".to_string(), &fake_server_config(), None)
        .expect("client builds");
    client.initialize().await.expect("initialize");

    for bad in [serde_json::json!("hi"), serde_json::json!([1, 2])] {
        let err = client
            .call_tool("echo", bad.clone())
            .await
            .expect_err("non-object args must be rejected");
        let source = std::error::Error::source(&err).expect("source").to_string();
        assert!(
            source.contains("must be a JSON object"),
            "args {bad}: unexpected source: {source}"
        );
    }

    client.shutdown().await.expect("shutdown");
}

#[tokio::test]
async fn rmcp_client_image_only_result_yields_placeholder() {
    if !tool_available("python3") {
        eprintln!("skipping mcp_fake: python3 not available");
        return;
    }

    let client = RmcpClient::new_stdio("fake".to_string(), &extra_tools_config(None), None)
        .expect("client builds");
    client.initialize().await.expect("initialize");

    let result = client
        .call_tool("image", serde_json::json!({}))
        .await
        .expect("call_tool");

    assert!(result.ok);
    assert_eq!(result.content, "[image content omitted]");

    client.shutdown().await.expect("shutdown");
}

#[tokio::test]
async fn rmcp_client_repeated_initialize_returns_cached_tools() {
    if !tool_available("python3") {
        eprintln!("skipping mcp_fake: python3 not available");
        return;
    }

    let client = RmcpClient::new_stdio("fake".to_string(), &fake_server_config(), None)
        .expect("client builds");
    let first = client.initialize().await.expect("first initialize");
    let second = client.initialize().await.expect("second initialize");

    assert_eq!(first.len(), 1);
    assert_eq!(
        second.iter().map(|t| &t.name).collect::<Vec<_>>(),
        first.iter().map(|t| &t.name).collect::<Vec<_>>(),
    );

    client.shutdown().await.expect("shutdown");
}

#[tokio::test]
async fn mcp_server_exiting_mid_call_is_call_failed_not_a_timeout() {
    if !tool_available("python3") {
        eprintln!("skipping mcp_fake: python3 not available");
        return;
    }
    let mut cfg = extra_tools_config(Some(30));
    cfg.env
        .insert("FAKE_MCP_EXIT_ON_CALL".to_string(), "1".to_string().into());
    let client = RmcpClient::new_stdio("fake".to_string(), &cfg, None).expect("client builds");
    client.initialize().await.expect("initialize");

    let err = client
        .call_tool("echo", serde_json::json!({"message": "x"}))
        .await
        .expect_err("server exits instead of answering");

    assert!(
        matches!(&err, McpError::CallFailed { server, tool, .. } if server == "fake" && tool == "echo"),
        "a dropped connection must stay CallFailed: {err:?}"
    );

    client.shutdown().await.expect("shutdown");
}

#[tokio::test]
async fn rmcp_client_call_tool_before_initialize_returns_error() {
    let cfg = fake_server_config();
    let client = RmcpClient::new_stdio("fake".to_string(), &cfg, None).expect("client builds");

    let err = client
        .call_tool("echo", serde_json::json!({"message": "x"}))
        .await
        .unwrap_err();

    let msg = err.to_string();
    assert!(msg.contains("fake"), "error should name the server: {msg}");
}

#[tokio::test]
async fn rmcp_client_empty_command_returns_spawn_error() {
    let cfg = McpStdioConfig::new(vec![]);
    let client = RmcpClient::new_stdio("empty".to_string(), &cfg, None).expect("client builds");
    let err = client.initialize().await.unwrap_err();
    let msg = err.to_string();
    assert!(
        msg.contains("empty") || msg.to_lowercase().contains("spawn") || msg.contains("command"),
        "error should mention the server or spawn failure: {msg}"
    );
}
