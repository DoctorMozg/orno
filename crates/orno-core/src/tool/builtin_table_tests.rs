use std::collections::BTreeMap;

use super::*;

#[test]
fn handlers_match_the_builtin_table() {
    let redactor = Arc::new(Redactor::new(&BTreeMap::new()));
    let handlers = builtin_handlers(&redactor, 1024, None);
    let actual: Vec<(&str, ToolEffect)> = handlers.iter().map(|h| (h.name(), h.effect())).collect();
    assert_eq!(actual, BUILTIN_TOOLS);
    let jailed: Vec<&str> = handlers
        .iter()
        .filter(|h| h.requires_jail())
        .map(|h| h.name())
        .collect();
    assert_eq!(jailed, JAILED_BUILTINS);
}

// U11 grouped repair 1 test region
#[test]
fn repair_u11_static_builtin_descriptors_match_live_dispatch() {
    let handlers = builtin_handlers(&Arc::default(), 1024, None);
    for handler in handlers {
        let actual = builtin_descriptor(handler.name()).expect("registered builtin");
        assert_eq!(actual, &handler.descriptor());
    }
    assert!(builtin_descriptor("not-a-builtin").is_none());
}

#[cfg(target_os = "linux")]
#[test]
fn repair_u11_plan_validation_needs_no_tls_trust_store() {
    const EMPTY_TLS_TEST: &str = "ORNO_REPAIR_U11_EMPTY_TLS_STORE";
    if std::env::var_os(EMPTY_TLS_TEST).is_some() {
        let plan = serde_json::json!({
            "budget": {"max_agent_calls": 1, "timeout_secs": 10},
            "agents": {"offline": {
                "provider": "openai",
                "model": "fixture",
                "allowed_tools": ["SetState"],
                "policy": {
                    "max_iterations": 1,
                    "max_total_tokens": 1000,
                    "max_tool_calls": 1,
                    "max_subagent_depth": 0,
                    "allow_context_writes": true,
                    "allow_mutations": false,
                    "allow_network": false
                }
            }}
        });
        let parsed = crate::pipeline::PipelineSpec::from_plan_value(plan, &[])
            .expect("offline plan validation cannot depend on TLS initialization");
        assert_eq!(parsed.agents["offline"].allowed_tools, ["SetState"]);
        return;
    }

    // A subprocess keeps trust-store configuration and the builtin cache isolated.
    let empty = tempfile::tempdir().expect("empty certificate directory");
    let missing = empty.path().join("missing.pem");
    let out = std::process::Command::new(std::env::current_exe().expect("test executable"))
        .args([
            "--exact",
            "tool::builtin_table_tests::repair_u11_plan_validation_needs_no_tls_trust_store",
            "--nocapture",
        ])
        .env(EMPTY_TLS_TEST, "1")
        .env("SSL_CERT_FILE", &missing)
        .env("SSL_CERT_DIR", empty.path())
        .output()
        .expect("isolated test process");
    assert!(
        out.status.success() && String::from_utf8_lossy(&out.stdout).contains("1 passed"),
        "status: {}\nstdout: {}\nstderr: {}",
        out.status,
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr),
    );
}
// End U11 grouped repair 1 test region
