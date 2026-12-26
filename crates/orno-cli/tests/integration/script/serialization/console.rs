//! Arguments of `console` calls.

use super::*;

#[test]
fn console_protects_object_shaped_custom_serialization_and_keeps_safe_siblings() {
    let source = r#"
function logObject(log, stage) {
  const value = {
    private_value: `opaque-custom-console-${stage}`,
    toJSON() { return { representation: [this.private_value] }; },
  };
  log(`visible-custom-${stage}`, value, "visible-tail");
}
logObject(console.debug, "load");
export function plan() {
  logObject(console.warn, "plan");
  return { budget: { max_agent_calls: 1, timeout_secs: 60 }, middleware: { pii: CONSOLE_PII } };
}
export async function run() { logObject(console.error, "run"); }
"#;
    for (pii, privacy_active) in [(CONSOLE_FIELD_RULE, true), ("false", false)] {
        let (_dir, path) = write_script("pipeline.js", &source.replace("CONSOLE_PII", pii));
        let result = traced_script("run", &path).assert().success();
        let stderr = String::from_utf8_lossy(&result.get_output().stderr);
        let stdout = String::from_utf8_lossy(&result.get_output().stdout);
        let rows = console_rows(&stderr);
        assert_eq!(rows.len(), 3, "{stderr}");
        assert!(!stdout.contains("opaque-custom-console-"), "{stdout}");
        for (row, (stage, js_level, level)) in rows.iter().zip([
            ("load", "debug", "DEBUG"),
            ("plan", "warn", "WARN"),
            ("run", "error", "ERROR"),
        ]) {
            assert_eq!(row["fields"]["js.level"], js_level);
            assert_eq!(row["level"], level);
            let message = row["fields"]["message"].as_str().expect("console message");
            let canary = format!("opaque-custom-console-{stage}");
            if privacy_active {
                assert!(!stderr.contains(&canary), "{stderr}");
                assert_eq!(
                    message,
                    format!(
                        "visible-custom-{stage} [console argument omitted by privacy policy] visible-tail"
                    )
                );
            } else {
                assert_eq!(
                    message,
                    format!(
                        r#"visible-custom-{stage} {{"representation":["{canary}"]}} visible-tail"#
                    )
                );
                assert_eq!(stderr.matches(canary.as_str()).count(), 1, "{stderr}");
            }
        }
    }
}

const PROXY_CONSOLE_SCRIPT: &str = r#"
function logStage(log, stage) {
  const direct = [];
  const nested = [];
  log(stage, observedProxy(direct, `opaque-proxy-direct-${stage}`),
    { items: [observedProxy(nested, `opaque-proxy-nested-${stage}`)] }, "safe-tail");
  log(`${stage}-hooks`, direct.join(","), nested.join(","));
}
logStage(console.debug, "load");
export function plan() {
  logStage(console.warn, "plan");
  return { budget: { max_agent_calls: 1, timeout_secs: 60 }, middleware: { pii: CONSOLE_PII } };
}
export async function run() { logStage(console.error, "run"); }
"#;

fn assert_proxy_console(pii: &str, privacy_active: bool) {
    let script = PROXY_CONSOLE_SCRIPT.replace("CONSOLE_PII", pii);
    let (_dir, path) = write_script(
        "pipeline.js",
        &format!("{PROXY_SERIALIZATION_FIXTURE}{script}"),
    );
    for (subcommand, stages) in [
        ("plan", &["load", "plan"][..]),
        ("run", &["load", "plan", "run"][..]),
    ] {
        let result = traced_script(subcommand, &path).assert().success();
        let stderr = String::from_utf8_lossy(&result.get_output().stderr);
        let stdout = String::from_utf8_lossy(&result.get_output().stdout);
        let rows = console_rows(&stderr);
        assert_eq!(rows.len(), 2 * stages.len(), "{stderr}");
        assert!(!stdout.contains("opaque-proxy-"), "{stdout}");
        if privacy_active {
            assert!(!stderr.contains("opaque-proxy-"), "{stderr}");
        }
        for (pair, stage) in rows.as_chunks::<2>().0.iter().zip(stages) {
            let rendered = if privacy_active {
                let omission = "[console argument omitted by privacy policy]";
                format!("{stage} {omission} {omission} safe-tail")
            } else {
                format!(
                    r#"{stage} {{"z":[2,"opaque-proxy-direct-{stage}"],"a":"é"}} {{"items":[{{"z":[2,"opaque-proxy-nested-{stage}"],"a":"é"}}]}} safe-tail"#
                )
            };
            assert_eq!(pair[0]["fields"]["message"], rendered, "{stderr}");
            assert_eq!(
                pair[1]["fields"]["message"],
                format!("{stage}-hooks {PROXY_JSON_HOOKS} {PROXY_JSON_HOOKS}"),
                "{stderr}"
            );
        }
    }
}

#[test]
fn serialization_console_preserves_proxy_hooks_at_load_plan_and_run() {
    assert_proxy_console("false", false);
}

#[test]
fn serialization_console_omits_proxies_and_keeps_safe_siblings() {
    assert_proxy_console(CONSOLE_FIELD_RULE, true);
}

#[test]
fn serialization_console_finishes_rendering_before_coercing_arguments() {
    let source = r#"
export function plan() {
  return { budget: { max_agent_calls: 1, timeout_secs: 30 }, middleware: { pii: false } };
}
export async function run() {
  const log = [];
  const original = JSON.stringify;
  JSON.stringify = value => {
    log.push("render:" + value);
    return { toString() {
      log.push("coerce:" + value);
      return "converted-" + value;
    } };
  };
  console.info(1, 2, "safe sibling");
  JSON.stringify = original;
  return log;
}
"#;
    for pii in ["false", "{}"] {
        let (_dir, path) = write_script(
            "pipeline.js",
            &source.replace("pii: false", &format!("pii: {pii}")),
        );
        let result = traced_script("run", &path).assert().success();
        let events = envelopes(&result.get_output().stdout);
        assert_eq!(
            last_event(&events)["output"],
            serde_json::json!(["render:1", "render:2", "coerce:1", "coerce:2"])
        );
        let stderr = String::from_utf8_lossy(&result.get_output().stderr);
        if pii == "false" {
            assert!(stderr.contains("converted-1 converted-2 safe sibling"));
        } else {
            let omitted = "[console argument omitted by privacy policy]";
            assert!(stderr.contains(&format!("{omitted} {omitted} safe sibling")));
            assert!(!stderr.contains("converted-"));
        }
    }
}

#[test]
fn serialization_console_retries_the_legacy_string_fallback() {
    let source = r#"
export function plan() {
    return { budget: { max_agent_calls: 1, timeout_secs: 30 }, middleware: { pii: false } };
}
export async function run() {
    const original = String;
    let attempts = 0;
    let failure;
    try {
        globalThis.String = () => {
            if (++attempts === 1) throw new Error("retry");
            return "fallback recovered";
        };
        console.info("safe sibling", Symbol());
        globalThis.String = () => { throw new Error("fallback failed"); };
        console.info(Symbol());
    } catch (error) {
        failure = error.message;
    } finally {
        globalThis.String = original;
    }
    return { attempts, failure };
}
"#;
    for pii in ["false", "{}"] {
        let (_dir, path) = write_script(
            "pipeline.js",
            &source.replace("pii: false", &format!("pii: {pii}")),
        );
        let result = traced_script("run", &path).assert().success();
        let events = envelopes(&result.get_output().stdout);
        assert_eq!(
            last_event(&events)["output"],
            serde_json::json!({"attempts": 2, "failure": "fallback failed"})
        );
        let stderr = String::from_utf8_lossy(&result.get_output().stderr);
        if pii == "false" {
            assert!(stderr.contains("safe sibling fallback recovered"));
        } else {
            assert!(stderr.contains("safe sibling [console argument omitted by privacy policy]"));
            assert!(!stderr.contains("fallback recovered"));
        }
    }
}

#[test]
fn console_preserves_safe_siblings_of_unpaired_surrogates() {
    let (_dir, path) = write_script(
        "pipeline.js",
        r#"
export function plan() {
    return { budget: { max_agent_calls: 1, timeout_secs: 30 }, middleware: { pii: {} } };
}
export async function run() {
    const original = String;
    let attempts = 0;
    try {
        globalThis.String = () => {
            if (++attempts === 1) throw new Error("retry");
            return "opaque-fallback-canary\uD800";
        };
        console.info("before", Symbol(), "after 🌱");
    } finally {
        globalThis.String = original;
    }
    console.info("before text", "opaque-text-canary\uDC00", "after text");
    return { attempts };
}
"#,
    );
    let result = traced_script("run", &path).assert().success();
    let events = envelopes(&result.get_output().stdout);
    assert_eq!(last_event(&events)["output"]["attempts"], 2);
    let stderr = String::from_utf8_lossy(&result.get_output().stderr);
    let rows = console_rows(&stderr);
    let omitted = "[console argument omitted by privacy policy]";
    let messages: Vec<_> = rows
        .iter()
        .map(|row| row["fields"]["message"].as_str().unwrap())
        .collect();
    assert_eq!(
        messages,
        [
            format!("before {omitted} after 🌱"),
            format!("before text {omitted} after text"),
        ]
    );
    assert!(!stderr.contains("-canary"));
}

#[test]
fn serialization_console_and_primitive_throw_use_the_current_json_serializer() {
    let source = r#"
export function plan() {
    return { budget: { max_agent_calls: 1, timeout_secs: 30 }, middleware: { pii: false } };
}
export async function run() {
    const original = JSON.stringify;
    JSON.stringify = function(value) {
        if (this !== JSON) throw new Error("wrong receiver");
        if (value === 42) return '"custom-console-value"';
        if (value === 43) return '"custom-throw-value"';
        return original(value);
    };
    console.info("safe sibling", 42);
    throw 43;
}
"#;
    let (_dir, path) = write_script("pipeline.js", source);
    traced_script("run", &path)
        .assert()
        .failure()
        .stderr(contains("custom-console-value").count(1))
        .stderr(contains(r#"thrown non-error value: "custom-throw-value""#));

    let (_protected_dir, protected) =
        write_script("pipeline.js", &source.replace("pii: false", "pii: {}"));
    traced_script("run", &protected)
        .assert()
        .failure()
        .stderr(contains(
            "safe sibling [console argument omitted by privacy policy]",
        ))
        .stderr(contains("custom-console-value").not())
        .stderr(contains("custom-throw-value").not())
        .stdout(contains("custom-throw-value").not());
}

#[test]
fn serialization_console_protected_pass_avoids_mutable_javascript_hooks() {
    let source = r#"
export function plan() {
  return { budget: { max_agent_calls: 1, timeout_secs: 60 }, middleware: { pii: CONSOLE_PII } };
}
export async function run() {
  const hooks = [];
  const hasOwn = Object.hasOwn;
  const iterator = Array.prototype[Symbol.iterator];
  const setHas = Set.prototype.has;
  Object.hasOwn = function (...args) {
    hooks.push("hasOwn");
    return Reflect.apply(hasOwn, this, args);
  };
  Array.prototype[Symbol.iterator] = function () {
    hooks.push("iterator");
    return Reflect.apply(iterator, this, []);
  };
  Set.prototype.has = function (value) {
    hooks.push("setHas");
    return Reflect.apply(setHas, this, [value]);
  };
  try {
    console.info({ items: ["safe-item"], private_value: "opaque-ordinary-field" });
  } finally {
    Object.hasOwn = hasOwn;
    Array.prototype[Symbol.iterator] = iterator;
    Set.prototype.has = setHas;
  }
  return hooks;
}
"#;
    for (pii, private_value) in [
        (CONSOLE_FIELD_RULE, "[REDACTED:FIELD]"),
        ("false", "opaque-ordinary-field"),
    ] {
        let (_dir, path) = write_script("pipeline.js", &source.replace("CONSOLE_PII", pii));
        let result = traced_script("run", &path).assert().success();
        let stderr = String::from_utf8_lossy(&result.get_output().stderr);
        let events = envelopes(&result.get_output().stdout);
        assert_eq!(last_event(&events)["output"], serde_json::json!([]));
        let rows = console_rows(&stderr);
        assert_eq!(rows.len(), 1, "{stderr}");
        assert_eq!(
            rows[0]["fields"]["message"],
            format!(r#"{{"items":["safe-item"],"private_value":"{private_value}"}}"#),
            "{stderr}"
        );
    }
}

#[test]
fn serialization_console_protects_nested_function_and_bigint_serializers() {
    let source = r#"
export function plan() {
  return { budget: { max_agent_calls: 1, timeout_secs: 60 }, middleware: { pii: CONSOLE_PII } };
}
export async function run() {
  const hooks = [];
  function callback() {}
  callback.toJSON = () => { hooks.push("function"); return "opaque-function-serializer"; };
  BigInt.prototype.toJSON = () => { hooks.push("bigint"); return "opaque-bigint-serializer"; };
  try {
    console.info("safe-left", { value: 1n }, { value: callback }, "safe-right");
  } finally {
    delete BigInt.prototype.toJSON;
  }
  return hooks;
}
"#;
    let omission = "[console argument omitted by privacy policy]";
    for (pii, message) in [
        (
            CONSOLE_FIELD_RULE,
            format!("safe-left {omission} {omission} safe-right"),
        ),
        (
            "false",
            r#"safe-left {"value":"opaque-bigint-serializer"} {"value":"opaque-function-serializer"} safe-right"#
                .to_owned(),
        ),
    ] {
        let (_dir, path) = write_script("pipeline.js", &source.replace("CONSOLE_PII", pii));
        let result = traced_script("run", &path).assert().success();
        let stderr = String::from_utf8_lossy(&result.get_output().stderr);
        let rows = console_rows(&stderr);
        assert_eq!(rows.len(), 1, "{stderr}");
        assert_eq!(rows[0]["fields"]["message"], message, "{stderr}");
        let events = envelopes(&result.get_output().stdout);
        assert_eq!(
            last_event(&events)["output"],
            serde_json::json!(["bigint", "function"])
        );
    }
}

#[test]
fn serialization_console_preserves_native_indexed_setter_calls() {
    let (_dir, path) = write_script(
        "pipeline.js",
        r#"
export function plan() {
  return { budget: { max_agent_calls: 1, timeout_secs: 60 }, middleware: { pii: false } };
}
export async function run() {
  const value = { field: "descriptor-fixture" };
  let calls = 0;
  Object.defineProperty(Array.prototype, "0", {
    configurable: true,
    set(value) {
      calls++;
      Object.defineProperty(this, "0", { value, writable: true, configurable: true });
    },
  });
  try {
    const json = JSON.stringify(value);
    const legacyCalls = calls;
    calls = 0;
    console.info("compare", value);
    return { json, legacyCalls, consoleCalls: calls };
  } finally {
    delete Array.prototype["0"];
  }
}
"#,
    );
    let result = traced_script("run", &path).assert().success();
    let stderr = String::from_utf8_lossy(&result.get_output().stderr);
    let events = envelopes(&result.get_output().stdout);
    let output = &last_event(&events)["output"];
    let legacy_json = r#"{"field":"descriptor-fixture"}"#;
    assert_eq!(output["json"], legacy_json);
    assert_eq!(output["legacyCalls"], 1, "{output}");
    assert_eq!(output["consoleCalls"], output["legacyCalls"], "{output}");
    let rows = console_rows(&stderr);
    assert_eq!(rows.len(), 1, "{stderr}");
    assert_eq!(
        rows[0]["fields"]["message"],
        format!("compare {legacy_json}")
    );
}
