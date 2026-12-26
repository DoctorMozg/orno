//! Rust custom nodes stay out of the script context.

use super::*;

#[tokio::test]
async fn rust_custom_nodes_have_no_javascript_context_binding() {
    let (_dir, vm) = vm_for(
        r#"
        const missing = async (kind, invoke) => {
            try {
                await invoke();
                return false;
            } catch (error) {
                return error instanceof TypeError && error.message.includes("unknown " + kind);
            }
        };
        return [
            typeof ctx.custom,
            typeof ctx["custom/fixture"],
            Object.hasOwn(globalThis, "__orno_host"),
            await missing("agent", () => ctx.agent["custom/fixture"]("fixture")),
            await missing("cmd", () => ctx.cmd["custom/fixture"]([])),
        ];
        "#,
    );
    let mut run = start(&vm);
    let output = tokio::time::timeout(Duration::from_secs(5), finished(&mut run))
        .await
        .expect("VM finishes without a host call")
        .expect("run succeeds");
    assert_eq!(
        output,
        Some(json!(["undefined", "undefined", false, true, true]))
    );
}

#[test]
fn pipeline_plan_refuses_rust_custom_declarations() {
    let mut plan = json!({"budget": {"max_agent_calls": 1, "timeout_secs": 10}});
    assert!(PipelineSpec::from_plan_value(plan.clone(), &[]).is_ok());
    plan["custom"] = json!({"fixture": {}});
    let error = PipelineSpec::from_plan_value(plan, &[]).expect_err("plan accepted custom field");
    assert!(error.to_string().contains("custom"), "{error}");
}
