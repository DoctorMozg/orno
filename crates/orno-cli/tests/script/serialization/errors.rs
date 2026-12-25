//! Thrown errors, and proxies of them.

use super::*;

#[test]
fn serialization_custom_error_stack_is_opaque_under_privacy() {
    let source = r#"
export function plan() {
  return { budget: { max_agent_calls: 1, timeout_secs: 30 }, middleware: { pii: false } };
}
export async function run() {
  const error = new Error("fixture message");
  error.stack = "fixture stack";
  globalThis.String = () => '{"private_value":"opaque-stack-replacement"}';
  throw error;
}
"#;
    for pii in [
        "false",
        r#"{ fields: [{ id: "stack-field", pointer: "/private_value", action: "redact" }] }"#,
    ] {
        let (_dir, path) = write_script(
            "pipeline.js",
            &source.replace("pii: false", &format!("pii: {pii}")),
        );
        let result = traced_script("run", &path).assert().failure();
        let events = envelopes(&result.get_output().stdout);
        let failure = &last_event(&events)["error"];
        let stderr = String::from_utf8_lossy(&result.get_output().stderr);
        if pii == "false" {
            assert_eq!(failure["message"], "fixture message");
            assert!(
                failure["stack_tail"]
                    .as_str()
                    .unwrap()
                    .contains("opaque-stack-replacement")
            );
        } else {
            assert_eq!(
                failure["message"],
                "script exception details omitted by privacy policy"
            );
            assert_eq!(failure["stack_tail"], "");
            assert!(!stderr.contains("opaque-stack-replacement"));
        }
    }
}

#[test]
fn serialization_error_proxy_preserves_legacy_getter_order() {
    let (_dir, path) = write_script(
        "pipeline.js",
        r#"
export function plan() {
  return { budget: { max_agent_calls: 1, timeout_secs: 30 }, middleware: { pii: false } };
}
export async function run() {
  let reads = 0;
  throw new Proxy(new TypeError("fixture"), {
    get(target, key) {
      console.info("exception-get-" + String(key));
      if (key === "name") return "Fixture" + ++reads;
      if (key === "stack") {
        globalThis.String = () => {
          console.info("replacement-stack-converter");
          return "wrong stack";
        };
        return "fixture original stack";
      }
      return Reflect.get(target, key);
    }
  });
}
"#,
    );
    let result = traced_script("run", &path)
        .assert()
        .failure()
        .stderr(contains("Fixture2: fixture"))
        .stderr(contains("replacement-stack-converter").not());
    let events = envelopes(&result.get_output().stdout);
    assert_eq!(
        last_event(&events)["error"]["stack_tail"],
        "fixture original stack"
    );
    let stderr = String::from_utf8_lossy(&result.get_output().stderr);
    let getters: Vec<_> = stderr
        .lines()
        .filter_map(|line| {
            ["name", "message", "stack"]
                .into_iter()
                .find(|key| line.contains(&format!("exception-get-{key}")))
        })
        .collect();
    assert_eq!(getters, ["name", "name", "message", "stack"]);
}

#[test]
fn serialization_default_error_does_not_coerce_message_objects() {
    let (_dir, path) = write_script(
        "pipeline.js",
        r#"
export function plan() {
    return { budget: { max_agent_calls: 1, timeout_secs: 30 }, middleware: { pii: false } };
}
export async function run() {
    const error = new Error();
    error.message = { toString() {
      console.info("unexpected-error-message-conversion");
      return "converted error";
    } };
    Object.defineProperty(error, "stack", { get() {
      console.info("observed-error-stack-read");
      return "fixture stack";
    } });
    throw error;
}
"#,
    );
    traced_script("run", &path)
        .assert()
        .failure()
        .stderr(contains("observed-error-stack-read").count(1))
        .stderr(contains("unexpected-error-message-conversion").not());
}

#[test]
fn serialization_non_error_proxy_throw_preserves_legacy_diagnostic_and_hooks() {
    let script = r#"
export function plan() {
  return { budget: { max_agent_calls: 1, timeout_secs: 60 }, middleware: { pii: false } };
}
export async function run() {
  const hooks = [];
  hooks.push = function (hook) {
    Array.prototype.push.call(this, hook);
    console.info("throw-hook", hook);
  };
  throw observedProxy(hooks, "throw-fixture", true);
}
"#;
    let (_dir, path) = write_script(
        "pipeline.js",
        &format!("{PROXY_SERIALIZATION_FIXTURE}{script}"),
    );
    // The legacy Error check calls getPrototypeOf before running JSON.stringify.
    let hooks = format!("prototype,{PROXY_JSON_HOOKS}");
    let expected = format!(r#"thrown non-error value: {{"z":[2,"throw-fixture"],"a":"{hooks}"}}"#);
    let result = traced_script("run", &path).assert().code(1);
    let stderr = String::from_utf8_lossy(&result.get_output().stderr);
    let rows = console_rows(&stderr);
    let actual_hooks: Vec<_> = rows
        .iter()
        .map(|row| {
            row["fields"]["message"]
                .as_str()
                .and_then(|message| message.strip_prefix("throw-hook "))
                .expect("throw hook trace")
        })
        .collect();
    assert_eq!(
        actual_hooks,
        hooks.split(',').collect::<Vec<_>>(),
        "{stderr}"
    );
    let events = envelopes(&result.get_output().stdout);
    let end = last_event(&events);
    assert_eq!(end["ok"], false);
    assert_eq!(end["error"]["kind"], "exception");
    assert_eq!(end["error"]["message"], expected);
    assert_eq!(end["error"]["stack_tail"], "");
    result.stderr(contains(format!("run failed: run() threw: {expected}")));
}
