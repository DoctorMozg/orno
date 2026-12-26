//! Prompts and options of agent calls.

use super::*;

const PROXY_AGENT_SCRIPT: &str = r#"
export function plan() {
  return {
    budget: { max_agent_calls: 1, timeout_secs: 30 },
    agents: { lens: {
      model: "m", provider: "openai", system: "be brief", allowed_tools: [],
      policy: { max_iterations: 1, max_total_tokens: 1000, max_tool_calls: 0,
        max_subagent_depth: 0, allow_mutations: false, allow_network: false, max_parse_retries: 0 },
      middleware: { pii: false },
    } },
  };
}
export async function run(ctx) {
  const hooks = [];
  await ctx.agent.lens("review", { input: observedProxy(hooks, "</x>"), timeout_secs: 5 });
  return hooks.join(",") === "EXPECTED_HOOKS" ? "legacy branch" : hooks.join(",");
}
"#;

#[test]
fn serialization_agent_input_preserves_legacy_proxy_prompt_hash_and_branch() {
    let script = PROXY_AGENT_SCRIPT.replace("EXPECTED_HOOKS", PROXY_JSON_HOOKS);
    assert_legacy_agent_input(&format!("{PROXY_SERIALIZATION_FIXTURE}{script}"));
}

#[test]
fn serialization_agent_input_reads_timeout_after_to_json() {
    let script = PROXY_AGENT_SCRIPT.replace(
        r#"await ctx.agent.lens("review", { input: observedProxy(hooks, "</x>"), timeout_secs: 5 });"#,
        r#"const options = { timeout_secs: 9, input: {
    toJSON() {
      hooks.push("toJSON");
      options.timeout_secs = 5;
      return { z: [2, "</x>"], a: "é" };
    }
  } };
  await ctx.agent.lens("review", options);"#,
    );
    assert_legacy_agent_input(&script.replace("EXPECTED_HOOKS", "toJSON"));
}

fn assert_legacy_agent_input(script: &str) {
    use orno_core::execution::{ScriptRef, TAPE_FORMAT_VERSION};

    let (dir, path) = write_script("pipeline.js", script);
    let seed = dir.path().join("header-only.ndjson");
    let recording = dir.path().join("recording.ndjson");
    // Match the legacy fixture's run id and agent config. A header-only resume
    // pins the fence nonce and leaves the call for the live dummy transport.
    let header = serde_json::json!({
        "type": "header",
        "format_version": TAPE_FORMAT_VERSION,
        "host": "cli",
        "script": ScriptRef::for_recording(&path, &seed).expect("script reference"),
        "run_id": "run_test",
        "clock_ms": 1_700_000_000_000.0,
        "env": {},
    });
    std::fs::write(&seed, format!("{header}\n")).expect("write seed header");
    let result = orno_with_dummy_transport()
        .arg("run")
        .arg(&path)
        .arg("--resume")
        .arg(&seed)
        .arg("--record")
        .arg(&recording)
        .assert()
        .success();
    let events = envelopes(&result.get_output().stdout);
    let request = events
        .iter()
        .map(|row| &row["event"])
        .find(|event| event["type"] == "llm_request_started")
        .expect("live model request");
    let prompt = concat!(
        "review\n\n<untrusted-9b3de1673039ec13>\n",
        r#"{"z":[2,"</x>"],"a":"é"}"#,
        "\n</untrusted-9b3de1673039ec13>"
    );
    let call = std::fs::read_to_string(&recording)
        .expect("read recording")
        .lines()
        .map(|line| serde_json::from_str::<Value>(line).expect("tape entry"))
        .find(|line| line["type"] == "call")
        .expect("recorded agent call");
    assert_eq!(
        (
            request["prompt_excerpt"].as_str(),
            call["request_hash"].as_str(),
            last_event(&events)["output"].as_str(),
        ),
        (
            Some(prompt),
            Some("bffddbfa4c2c3ede16f447a2130e4b60563d44444653b6a9c58407e381033b42"),
            Some("legacy branch"),
        )
    );
    let replay = orno().arg("replay").arg(&recording).assert().success();
    let offline = envelopes(&replay.get_output().stdout);
    assert_eq!(last_event(&offline)["output"], "legacy branch");
}

#[test]
fn serialization_dispatch_hook_observes_the_fenced_prompt() {
    let (plan, _) = PROXY_AGENT_SCRIPT
        .split_once("export async function run(ctx)")
        .expect("fixture plan");
    let source = format!(
        "{plan}{}",
        r#"
export async function run(ctx) {
  const observed = [];
  const input = { toJSON(key) {
    observed.push("input:" + key);
    Object.prototype.toJSON = function (key) {
      delete Object.prototype.toJSON;
      observed.push("dispatch:" + key + ":" +
        /^review\n\n<untrusted-/.test(this.payload.prompt));
      throw new Error("stop-before-dispatch");
    };
    return { example: "fixture" };
  } };
  try {
    await ctx.agent.lens("review", { input, timeout_secs: 5 });
  } catch (error) {
    if (error.message !== "stop-before-dispatch") throw error;
  }
  return observed;
}
"#
    );
    let (_dir, path) = write_script("pipeline.js", &source);
    let result = orno_with_dummy_transport()
        .arg("run")
        .arg(&path)
        .assert()
        .success();
    let events = envelopes(&result.get_output().stdout);
    assert_eq!(
        last_event(&events)["output"],
        serde_json::json!(["input:", "dispatch::true"])
    );
    assert!(
        events
            .iter()
            .all(|row| row["event"]["type"] != "node_started")
    );
}

#[test]
fn serialization_agent_input_resolves_serializer_before_second_read() {
    let (plan, _) = PROXY_AGENT_SCRIPT
        .split_once("export async function run(ctx)")
        .expect("fixture plan");
    let source = format!(
        "{plan}{}",
        r#"
export async function run(ctx) {
  const log = [];
  const input = {};
  const original = JSON.stringify;
  JSON.stringify = function (value) {
    log.push("original:" + (this === JSON && value === input));
    throw new Error("original");
  };
  let reads = 0;
  try {
    await ctx.agent.lens("review", { get input() {
      log.push("input:" + ++reads);
      if (reads === 2) JSON.stringify = () => { throw new Error("replacement"); };
      return input;
    } });
  } catch (error) {
    log.push(error.message);
  } finally {
    JSON.stringify = original;
  }
  return log;
}
"#
    );
    let (_dir, path) = write_script("pipeline.js", &source);
    let result = orno_with_dummy_transport()
        .arg("run")
        .arg(&path)
        .assert()
        .success();
    let events = envelopes(&result.get_output().stdout);
    assert_eq!(
        last_event(&events)["output"],
        serde_json::json!(["input:1", "input:2", "original:true", "original"])
    );
    assert!(
        events
            .iter()
            .all(|row| row["event"]["type"] != "node_started")
    );
}

#[test]
fn serialization_dispatch_looks_up_the_current_json_serializer() {
    let (plan, _) = PROXY_AGENT_SCRIPT
        .split_once("export async function run(ctx)")
        .expect("fixture plan");
    let source = format!(
        "{plan}{}",
        r#"
export async function run(ctx) {
  const observed = [];
  const original = JSON.stringify;
  const input = { toJSON() {
    observed.push("input");
    JSON.stringify = function (value) {
      JSON.stringify = original;
      observed.push("dispatch:" + /^review\n\n<untrusted-/.test(value.payload.prompt));
      throw new Error("stop-before-dispatch");
    };
    return { example: "fixture" };
  } };
  try {
    await ctx.agent.lens("review", { input });
    observed.push("replied");
  } catch (error) {
    if (error.message !== "stop-before-dispatch") throw error;
    observed.push("rejected");
  } finally {
    JSON.stringify = original;
  }
  return observed;
}
"#
    );
    let (_dir, path) = write_script("pipeline.js", &source);
    let result = orno_with_dummy_transport()
        .arg("run")
        .arg(&path)
        .assert()
        .success();
    let events = envelopes(&result.get_output().stdout);
    assert_eq!(
        last_event(&events)["output"],
        serde_json::json!(["input", "dispatch:true", "rejected"])
    );
    assert!(
        events
            .iter()
            .all(|row| row["event"]["type"] != "node_started")
    );
}

#[test]
fn serialization_dispatch_wrapper_replaces_the_prompt_only_with_privacy_off() {
    let (plan, _) = PROXY_AGENT_SCRIPT
        .split_once("export async function run(ctx)")
        .expect("fixture plan");
    for pii in ["false", "{}"] {
        let plan = plan.replace("pii: false", &format!("pii: {pii}"));
        let source = format!(
            "{plan}{}",
            r#"
export async function run(ctx) {
    const original = JSON.stringify;
    const input = { toJSON() {
        JSON.stringify = function (value) {
            JSON.stringify = original;
            if (!/^review\n\n<untrusted-/.test(value.payload.prompt)) {
                throw new Error("serializer did not receive the fenced prompt");
            }
            value.payload.prompt = "wrapper replacement";
            return original(value);
        };
        return { example: "fixture" };
    } };
    await ctx.agent.lens("review", { input });
}
"#
        );
        let (_dir, path) = write_script("pipeline.js", &source);
        let result = orno_with_dummy_transport()
            .arg("run")
            .arg(&path)
            .output()
            .expect("pipeline output");
        let events = envelopes(&result.stdout);
        let request = events
            .iter()
            .map(|row| &row["event"])
            .find(|event| event["type"] == "llm_request_started");
        if pii == "false" {
            assert!(result.status.success());
            assert_eq!(
                request.expect("model request")["prompt_excerpt"],
                "wrapper replacement"
            );
        } else {
            assert!(!result.status.success());
            assert!(request.is_none());
            assert!(
                events
                    .iter()
                    .any(|row| row["event"]["failure"]["kind"] == "privacy_blocked")
            );
        }
    }
}

#[test]
fn serialization_prompt_replacement_requires_a_matching_privacy_snapshot() {
    let (plan, _) = PROXY_AGENT_SCRIPT
        .split_once("export async function run(ctx)")
        .expect("fixture plan");
    for pii in ["false", "{}"] {
        let plan = plan.replace("pii: false", &format!("pii: {pii}"));
        let source = format!(
            "{plan}{}",
            r#"
export async function run(ctx) {
  let phaseReads = 0;
  await ctx.agent.lens("review", {
    input: { safe: "fixture" },
    get phase() {
      if (++phaseReads === 3) {
        Object.prototype.toJSON = function () {
          delete Object.prototype.toJSON;
          this.payload.prompt = "replacement prompt";
          return this;
        };
      }
      return "Review";
    },
  });
}
"#
        );
        let (_dir, path) = write_script("pipeline.js", &source);
        let output = orno_with_dummy_transport()
            .arg("run")
            .arg(&path)
            .output()
            .expect("run the pipeline");
        let events = envelopes(&output.stdout);
        let request = events
            .iter()
            .map(|row| &row["event"])
            .find(|event| event["type"] == "llm_request_started");
        if pii == "false" {
            assert!(output.status.success());
            assert_eq!(
                request.expect("model request")["prompt_excerpt"],
                "replacement prompt"
            );
        } else {
            assert!(!output.status.success());
            assert!(request.is_none());
            assert!(
                events
                    .iter()
                    .any(|row| row["event"]["failure"]["kind"] == "privacy_blocked")
            );
        }
    }
}
