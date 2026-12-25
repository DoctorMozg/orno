mod bootstrap_isolation;
mod bounded_reads;
mod context;
mod exports;
#[cfg(unix)]
mod jail_isolation;
mod modules;
mod sandbox;
mod schema_helper;
mod spec;

use std::collections::BTreeMap;
use std::path::Path;
use std::time::{Duration, Instant};

use rstest::rstest;
use serde_json::json;
use tempfile::TempDir;

use super::{ScriptLimits, ScriptVm};
use crate::error::ScriptError;
use crate::pipeline::PipelineSpec;

const BUDGET: &str = "budget: { max_agent_calls: 3, timeout_secs: 60 }";

fn write(dir: &Path, name: &str, body: &str) {
    let path = dir.join(name);
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent).expect("mkdir");
    }
    std::fs::write(path, body).expect("write fixture");
}

fn short_limits() -> ScriptLimits {
    ScriptLimits {
        load_deadline: Duration::from_secs(1),
        plan_deadline: Duration::from_secs(1),
        ..ScriptLimits::default()
    }
}

/// A pipeline file with `env = [E1]`, `secrets = [TOKEN]` and `body` as `plan()`.
fn pipeline_js(body: &str) -> String {
    format!(
        "import {{ file, secret }} from \"orno\";\n\
         export const env = [\"E1\"];\n\
         export const secrets = [\"TOKEN\"];\n\
         export function plan(ctx) {{ {body} }}\n"
    )
}

fn load_in(dir: &TempDir, js: &str) -> Result<ScriptVm, ScriptError> {
    write(dir.path(), "pipeline.js", js);
    ScriptVm::load(&dir.path().join("pipeline.js"), &short_limits())
}

fn env() -> BTreeMap<String, String> {
    BTreeMap::from([("E1".to_string(), "one".to_string())])
}

/// Load `js` and return what `plan()` produced, as JSON.
fn plan_json(js: &str) -> Result<serde_json::Value, ScriptError> {
    let dir = TempDir::new().expect("tempdir");
    load_in(&dir, js)?.plan(env())
}

const AGENT: &str = "{ model: \"m\", provider: \"openai\", policy: { max_iterations: 3, \
    max_total_tokens: 1000, max_tool_calls: 0, max_subagent_depth: 0, allow_mutations: false, \
    allow_network: false, max_parse_retries: 0 } }";
