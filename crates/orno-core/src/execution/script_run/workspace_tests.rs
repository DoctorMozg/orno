//! `{ workspace }` on agent and command calls, against real git and a
//! scripted model.

mod binding;
mod explicit_provider;
mod rejection;
mod replay;

use std::path::{Path, PathBuf};

use serde_json::{Value, json};

use super::tests::{
    FakeTransport, Finished, Script, TapeSetup, run_script_with, script, text_reply,
    without_kept_worktrees,
};
use super::worktree_tests::Fixture;
use super::*;
use crate::llm::OrnoChatToolCall;
use crate::node::AgentNodeRequest;
use crate::sandbox::probe_test::{Probe, with_heartbeat};

/// A coder that writes `<prompt>` into `note.txt` (a relative path) on its
/// first turn and stops on its second; its declared root is `main`.
fn spec() -> Value {
    json!({
        "budget": { "max_agent_calls": 4, "max_cmd_calls": 8, "timeout_secs": 30 },
        "git": { "repo": ".", "max_worktrees": 4 },
        "agents": { "coder": {
            "model": "m",
            "provider": "openai",
            "allowed_tools": ["Write"],
            "policy": {
                "max_iterations": 3,
                "max_total_tokens": 1000,
                "max_tool_calls": 2,
                "max_subagent_depth": 0,
                "allow_mutations": true,
                "allow_network": false,
                "max_parse_retries": 0,
                "roots": ["."],
            },
        } },
        "commands": {
            "git": { "argv": ["git"] },
            "pwd": { "argv": ["pwd"] },
            "cat": { "argv": ["cat", "note.txt"] },
            "jailed": {
                "argv": ["sh", "-c", "echo jailed > note.txt"],
                "sandbox": { "ro": [], "rw": [std::env::current_dir().expect("cwd")], "network": false },
            },
        },
    })
}

fn writer() -> Arc<FakeTransport> {
    FakeTransport::new(|req| {
        if !req.messages.is_empty() {
            return Ok(text_reply("done"));
        }
        let mut reply = text_reply("");
        reply.finish_reason = Some("tool_calls".to_string());
        reply.tool_calls = vec![OrnoChatToolCall {
            call_id: "c1".to_string(),
            fn_name: "Write".to_string(),
            fn_arguments: json!({ "path": "note.txt", "content": req.prompt.to_string() }),
        }];
        Ok(reply)
    })
}

async fn run(fx: &Fixture, s: &Script) -> Finished {
    let setup = TapeSetup {
        repo: Some(fx.path()),
        builtin_tools: true,
        ..TapeSetup::default()
    };
    run_script_with(s, writer(), 4, setup).await
}

fn output(done: &Finished) -> Value {
    assert!(done.outcome.ok, "{:?}", done.outcome);
    done.outcome.output.clone().expect("output")
}

async fn run_with_registry(
    s: &Script,
    registry: NodeRegistry,
    sink: Arc<crate::events::InMemorySink>,
    tape: ScriptTape,
) -> ScriptRunOutcome {
    let runner = ScriptRunner::new(
        sink,
        Arc::new(registry),
        Arc::default(),
        RunnerConfig::default(),
    );
    let inputs = ScriptRunInputs {
        run_id: "run_test".to_string(),
        spec: Arc::new(s.spec.clone()),
        env: BTreeMap::new(),
        clock_ms: 1_700_000_000_000.0,
        plan_value: s.spec.to_plan_value().expect("plan JSON"),
        tape,
        started_at: Instant::now(),
    };
    runner.run(&s.vm, inputs).await
}
