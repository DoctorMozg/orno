//! `SetState` tool — write a single top-level key of the agent call's
//! `state`, returned as `AgentResult.state`. Effect class
//! [`ToolEffect::ContextSelf`]; gate in [`LoopAgent`](crate::agent::LoopAgent)
//! pre-clears the call against `allow_context_writes`.
//!
//! Semantics are deliberately minimal: one key per call, single-level
//! only (no dotted paths). `mode` picks how the value meets the prior one:
//! `replace` (default) overwrites wholesale, `append` pushes onto an array,
//! `merge` shallow-merges an object. The whole `state` tree is re-serialized after every write and compared
//! against `max_bytes`; oversize writes are
//! rolled back before the lock is released so the previous state
//! survives intact.

use std::sync::Arc;

use async_trait::async_trait;
use schemars::JsonSchema;
use serde::Deserialize;
use serde_json::{Map, Value};
use tracing::{debug, instrument};

use super::{ToolEffect, ToolHandler, ToolInvocation};
use crate::error::ToolError;
use crate::events::Redactor;
use crate::middleware::privacy::{BlockReason, Decision, Disposition};

const TOOL_NAME: &str = "SetState";

#[derive(Debug, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
struct SetStateArgs {
    #[schemars(
        description = "Top-level identifier under `state`. No dots.",
        regex(pattern = r"^[A-Za-z_][A-Za-z0-9_]*$")
    )]
    key: String,
    #[schemars(
        description = "JSON value to store at `state.<key>`. For `append` it is the element to \
                       push; for `merge` it must be an object."
    )]
    value: Value,
    #[serde(default)]
    #[schemars(
        description = "`replace` (default) overwrites the key; `append` pushes `value` onto the \
                       array at the key (created if absent); `merge` shallow-merges the object \
                       `value` into the object at the key (created if absent)."
    )]
    mode: WriteMode,
}

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
enum WriteMode {
    #[default]
    Replace,
    Append,
    Merge,
}

/// Handler for the `SetState` builtin. Holds the per-run redactor and
/// the size cap so `invoke` has everything it needs without reaching
/// for globals. The cap is normally `RunnerConfig.max_output_bytes`
/// (shared with excerpt caps).
#[derive(Debug, Clone)]
pub struct SetStateHandler {
    redactor: Arc<Redactor>,
    max_bytes: usize,
    // Built once because `ToolHandler::description` returns `&str` and
    // the model has to see the cap this run actually enforces.
    description: String,
}

impl SetStateHandler {
    /// Build a handler bound to this run's redactor and the runner's
    /// byte cap. `Arc<Redactor>` is cloned from the one `LoopAgent`
    /// already holds; there is one redactor per run.
    #[must_use]
    pub fn new(redactor: Arc<Redactor>, max_bytes: usize) -> Self {
        let description = format!(
            "Set a single top-level key under this call's `state` object. \
             `key` must match [A-Za-z_][A-Za-z0-9_]*. `mode` is `replace` \
             (default: `value` replaces the prior value wholesale), `append` \
             (push `value` onto the array at the key) or `merge` (shallow-merge \
             the object `value` into the object at the key). The whole state \
             may serialize to at most {max_bytes} bytes; a write over that is \
             rejected. The script reads it as `state.<key>` on the agent result."
        );
        Self {
            redactor,
            max_bytes,
            description,
        }
    }
}

#[async_trait]
impl ToolHandler for SetStateHandler {
    fn name(&self) -> &str {
        TOOL_NAME
    }

    fn description(&self) -> &str {
        &self.description
    }

    fn schema(&self) -> Value {
        serde_json::to_value(schemars::schema_for!(SetStateArgs)).expect("static schema")
    }

    fn effect(&self) -> ToolEffect {
        ToolEffect::ContextSelf
    }

    #[instrument(
        skip(self, inv, args),
        fields(tool.name = TOOL_NAME, tool.call_id = %inv.call_id, node.id = %inv.node_id),
    )]
    async fn invoke(&self, inv: ToolInvocation<'_>, args: Value) -> Result<String, ToolError> {
        let SetStateArgs { key, value, mode } =
            serde_json::from_value(args).map_err(|e| ToolError::InvalidArgs {
                name: TOOL_NAME.to_string(),
                message: e.to_string(),
            })?;
        if self.redactor.redact(&key) != key {
            return Err(ToolError::PrivacyBlocked {
                decision: Decision {
                    disposition: Disposition::Blocked(BlockReason::Identity),
                    rules: Vec::new(),
                },
            });
        }
        validate_key(&key)?;

        // Redact secret leaves before storage so the returned state
        // never re-materializes a secret that happened to be in
        // the written payload.
        let mut redacted = value;
        self.redactor.redact_json(&mut redacted);

        let handle = inv.state_handle.ok_or_else(|| ToolError::Invocation {
            name: TOOL_NAME.to_string(),
            source: "no state_handle on ToolInvocation — LoopAgent did not plumb the per-node \
                     state buffer (policy gate should have denied first)"
                .into(),
        })?;

        // Lock is synchronous and released before the function returns;
        // it is never held across an `.await`. Poisoning means an earlier
        // SetState panicked mid-write — surface it instead of silently
        // recovering, since the buffer may be in an inconsistent shape.
        let mut guard = handle.buf.lock().map_err(|_| ToolError::Invocation {
            name: TOOL_NAME.to_string(),
            source: "state buffer mutex poisoned".into(),
        })?;

        let map = as_object_mut(&mut guard).ok_or_else(|| ToolError::Invocation {
            name: TOOL_NAME.to_string(),
            source: "state buffer is not a JSON object — LoopAgent initializer invariant violated"
                .into(),
        })?;

        let stored = combine(map.get(&key), redacted, mode, &key)?;

        // Insert first so we can measure the tentative new size, then
        // roll back if it exceeds the cap. Keeping the rollback inline
        // avoids a full clone of the map on the happy path.
        let previous = map.insert(key.clone(), stored.clone());
        let serialized_len = serde_json::to_string(&*guard)
            .map(|s| s.len())
            .map_err(|e| ToolError::Invocation {
                name: TOOL_NAME.to_string(),
                source: Box::new(e),
            })?;

        if serialized_len > self.max_bytes {
            // Re-borrow as object for rollback; we already validated shape.
            if let Some(map) = as_object_mut(&mut guard) {
                match previous {
                    Some(prev) => {
                        map.insert(key.clone(), prev);
                    },
                    None => {
                        map.remove(&key);
                    },
                }
            }
            return Err(ToolError::invalid_input(
                TOOL_NAME,
                format!(
                    "write rejected: state size {serialized_len} exceeds cap {}",
                    self.max_bytes,
                ),
            ));
        }

        drop(guard);

        // Return the written value so the model has immediate feedback
        // without needing a separate Read tool.
        let value_render =
            serde_json::to_string(&stored).unwrap_or_else(|_| "<unrenderable>".to_string());
        debug!(
            state.key = %key,
            state.bytes = serialized_len,
            "wrote node-scoped state key",
        );
        Ok(format!("ok: wrote `{key}` = {value_render}"))
    }
}

/// The value to store at `key` once `incoming` meets the `existing` one.
fn combine(
    existing: Option<&Value>,
    incoming: Value,
    mode: WriteMode,
    key: &str,
) -> Result<Value, ToolError> {
    match (mode, existing) {
        (WriteMode::Replace, _) => Ok(incoming),
        (WriteMode::Append, None) => Ok(Value::Array(vec![incoming])),
        (WriteMode::Append, Some(Value::Array(items))) => {
            let mut items = items.clone();
            items.push(incoming);
            Ok(Value::Array(items))
        },
        (WriteMode::Append, Some(other)) => Err(ToolError::invalid_input(
            TOOL_NAME,
            format!(
                "mode `append` needs an array at `{key}`, found {}",
                json_type(other)
            ),
        )),
        (WriteMode::Merge, existing) => {
            let Value::Object(patch) = incoming else {
                return Err(ToolError::invalid_input(
                    TOOL_NAME,
                    format!(
                        "mode `merge` needs an object value, got {}",
                        json_type(&incoming)
                    ),
                ));
            };
            match existing {
                None => Ok(Value::Object(patch)),
                Some(Value::Object(current)) => {
                    let mut merged = current.clone();
                    merged.extend(patch);
                    Ok(Value::Object(merged))
                },
                Some(other) => Err(ToolError::invalid_input(
                    TOOL_NAME,
                    format!(
                        "mode `merge` needs an object at `{key}`, found {}",
                        json_type(other)
                    ),
                )),
            }
        },
    }
}

fn json_type(v: &Value) -> &'static str {
    match v {
        Value::Null => "null",
        Value::Bool(_) => "a boolean",
        Value::Number(_) => "a number",
        Value::String(_) => "a string",
        Value::Array(_) => "an array",
        Value::Object(_) => "an object",
    }
}

fn validate_key(k: &str) -> Result<(), ToolError> {
    let mut chars = k.chars();
    let Some(first) = chars.next() else {
        return Err(ToolError::invalid_input(TOOL_NAME, "key must be non-empty"));
    };
    if !(first.is_ascii_alphabetic() || first == '_') {
        return Err(ToolError::invalid_input(
            TOOL_NAME,
            format!("key must start with an ASCII letter or underscore, got `{first}`"),
        ));
    }
    for c in chars {
        if !(c.is_ascii_alphanumeric() || c == '_') {
            return Err(ToolError::invalid_input(
                TOOL_NAME,
                format!(
                    "key `{k}` has invalid character `{c}` — only [A-Za-z0-9_] allowed, no dots"
                ),
            ));
        }
    }
    Ok(())
}

fn as_object_mut(v: &mut Value) -> Option<&mut Map<String, Value>> {
    match v {
        Value::Object(m) => Some(m),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;
    use std::sync::Mutex;

    use serde_json::json;

    use super::*;
    use crate::error::RecoverableKind;
    use crate::tool::StateHandle;
    use crate::tool::net_guard::DomainRules;

    fn handler(redactor: Redactor, cap: usize) -> SetStateHandler {
        SetStateHandler::new(Arc::new(redactor), cap)
    }

    fn empty_buffer() -> Mutex<Value> {
        Mutex::new(Value::Object(Map::new()))
    }

    fn invocation_with<'a>(buf: &'a Mutex<Value>, call_id: &'a str) -> ToolInvocation<'a> {
        ToolInvocation {
            run_id: "run_test",
            node_id: "n",
            call_id,
            depth: 0,
            state_handle: Some(StateHandle::new(buf)),
            budget: None,
            roots: &[],
            domains: DomainRules::default(),
            sandbox: None,
            middleware: None,
            redactor: None,
            output_cap: None,
            spill_dir: None,
        }
    }

    #[tokio::test]
    async fn writes_key_and_value() {
        let buf = empty_buffer();
        let h = handler(Redactor::default(), 1024);

        let out = h
            .invoke(
                invocation_with(&buf, "c1"),
                json!({ "key": "plan", "value": { "status": "ready" } }),
            )
            .await
            .expect("happy path must succeed");

        assert!(
            out.starts_with("ok: wrote `plan`"),
            "unexpected output: {out}"
        );
        let guard = buf.lock().unwrap();
        assert_eq!(
            guard.get("plan").expect("plan key present"),
            &json!({ "status": "ready" })
        );
    }

    #[tokio::test]
    async fn accepts_null_value() {
        let buf = empty_buffer();
        let h = handler(Redactor::default(), 1024);
        h.invoke(
            invocation_with(&buf, "c1"),
            json!({ "key": "maybe", "value": null }),
        )
        .await
        .expect("null must be an accepted value");
        assert_eq!(buf.lock().unwrap().get("maybe"), Some(&Value::Null));
    }

    #[tokio::test]
    async fn second_write_to_same_key_replaces_wholesale() {
        let buf = empty_buffer();
        let h = handler(Redactor::default(), 1024);

        h.invoke(
            invocation_with(&buf, "c1"),
            json!({ "key": "plan", "value": { "a": 1, "b": 2 } }),
        )
        .await
        .unwrap();
        h.invoke(
            invocation_with(&buf, "c2"),
            json!({ "key": "plan", "value": { "c": 3 } }),
        )
        .await
        .unwrap();

        assert_eq!(
            buf.lock().unwrap().get("plan").unwrap(),
            &json!({ "c": 3 }),
            "second write must replace, not merge"
        );
    }

    async fn write(
        h: &SetStateHandler,
        buf: &Mutex<Value>,
        args: Value,
    ) -> Result<String, ToolError> {
        h.invoke(invocation_with(buf, "c"), args).await
    }

    fn assert_invalid_input(err: ToolError, needle: &str) {
        match err {
            ToolError::Recoverable { kind, message, .. } => {
                assert_eq!(kind, RecoverableKind::InvalidInput);
                assert!(message.contains(needle), "{message}");
            },
            other => panic!("expected Recoverable, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn append_creates_then_pushes_onto_an_array() {
        let buf = empty_buffer();
        let h = handler(Redactor::default(), 1024);
        write(
            &h,
            &buf,
            json!({ "key": "log", "value": "a", "mode": "append" }),
        )
        .await
        .unwrap();
        let out = write(
            &h,
            &buf,
            json!({ "key": "log", "value": { "n": 2 }, "mode": "append" }),
        )
        .await
        .unwrap();
        assert_eq!(
            buf.lock().unwrap().get("log").unwrap(),
            &json!(["a", { "n": 2 }])
        );
        assert!(
            out.contains(r#"["a",{"n":2}]"#),
            "result shows the stored value: {out}"
        );
    }

    #[tokio::test]
    async fn append_onto_a_non_array_is_invalid_input_and_keeps_state() {
        let buf = empty_buffer();
        let h = handler(Redactor::default(), 1024);
        write(&h, &buf, json!({ "key": "log", "value": "text" }))
            .await
            .unwrap();
        let err = write(
            &h,
            &buf,
            json!({ "key": "log", "value": 1, "mode": "append" }),
        )
        .await
        .unwrap_err();
        assert_invalid_input(err, "needs an array at `log`, found a string");
        assert_eq!(buf.lock().unwrap().get("log").unwrap(), &json!("text"));
    }

    #[tokio::test]
    async fn merge_overlays_top_level_keys_and_is_shallow() {
        let buf = empty_buffer();
        let h = handler(Redactor::default(), 1024);
        let created =
            json!({ "key": "cfg", "value": { "a": 1, "n": { "x": 1 } }, "mode": "merge" });
        write(&h, &buf, created).await.unwrap();
        let patch = json!({ "key": "cfg", "value": { "b": 2, "n": { "y": 2 } }, "mode": "merge" });
        write(&h, &buf, patch).await.unwrap();
        assert_eq!(
            buf.lock().unwrap().get("cfg").unwrap(),
            &json!({ "a": 1, "b": 2, "n": { "y": 2 } }),
            "nested objects are replaced, not merged"
        );
    }

    #[tokio::test]
    async fn merge_with_a_non_object_value_is_invalid_input() {
        let buf = empty_buffer();
        let h = handler(Redactor::default(), 1024);
        let err = write(
            &h,
            &buf,
            json!({ "key": "cfg", "value": [1], "mode": "merge" }),
        )
        .await
        .unwrap_err();
        assert_invalid_input(err, "needs an object value, got an array");
        assert!(buf.lock().unwrap().as_object().unwrap().is_empty());
    }

    #[tokio::test]
    async fn merge_onto_a_non_object_is_invalid_input_and_keeps_state() {
        let buf = empty_buffer();
        let h = handler(Redactor::default(), 1024);
        write(&h, &buf, json!({ "key": "cfg", "value": [1] }))
            .await
            .unwrap();
        let err = write(
            &h,
            &buf,
            json!({ "key": "cfg", "value": { "a": 1 }, "mode": "merge" }),
        )
        .await
        .unwrap_err();
        assert_invalid_input(err, "needs an object at `cfg`, found an array");
        assert_eq!(buf.lock().unwrap().get("cfg").unwrap(), &json!([1]));
    }

    #[tokio::test]
    async fn explicit_replace_matches_the_default() {
        let buf = empty_buffer();
        let h = handler(Redactor::default(), 1024);
        write(&h, &buf, json!({ "key": "k", "value": [1] }))
            .await
            .unwrap();
        write(
            &h,
            &buf,
            json!({ "key": "k", "value": "s", "mode": "replace" }),
        )
        .await
        .unwrap();
        assert_eq!(buf.lock().unwrap().get("k").unwrap(), &json!("s"));
    }

    #[tokio::test]
    async fn unknown_mode_is_invalid_args() {
        let buf = empty_buffer();
        let h = handler(Redactor::default(), 1024);
        let err = write(
            &h,
            &buf,
            json!({ "key": "k", "value": 1, "mode": "upsert" }),
        )
        .await
        .unwrap_err();
        assert!(matches!(err, ToolError::InvalidArgs { .. }), "{err:?}");
    }

    #[tokio::test]
    async fn append_over_the_cap_is_rejected_and_rolled_back() {
        let buf = empty_buffer();
        let h = handler(Redactor::default(), 40);
        write(
            &h,
            &buf,
            json!({ "key": "log", "value": "ok", "mode": "append" }),
        )
        .await
        .unwrap();
        let err = write(
            &h,
            &buf,
            json!({ "key": "log", "value": "y".repeat(100), "mode": "append" }),
        )
        .await
        .unwrap_err();
        assert_invalid_input(err, "exceeds cap 40");
        assert_eq!(buf.lock().unwrap().get("log").unwrap(), &json!(["ok"]));
    }

    #[test]
    fn description_states_the_configured_cap() {
        for cap in [64, 262_144] {
            let h = handler(Redactor::default(), cap);
            assert!(
                h.description().contains(&format!("{cap} bytes")),
                "{}",
                h.description()
            );
        }
    }

    #[rstest::rstest]
    #[case::dotted("plan.status")]
    #[case::empty("")]
    #[case::digit_leading("1plan")]
    #[tokio::test]
    async fn invalid_key_is_recoverable_invalid_input(#[case] key: &str) {
        let buf = empty_buffer();
        let h = handler(Redactor::default(), 1024);

        let err = h
            .invoke(
                invocation_with(&buf, "c1"),
                json!({ "key": key, "value": "ready" }),
            )
            .await
            .unwrap_err();
        match err {
            ToolError::Recoverable {
                name,
                kind,
                message,
            } => {
                assert_eq!(name, TOOL_NAME);
                assert_eq!(kind, RecoverableKind::InvalidInput);
                assert!(message.contains("key"), "{message}");
            },
            other => panic!("expected Recoverable, got {other:?}"),
        }
        assert!(
            buf.lock().unwrap().as_object().unwrap().is_empty(),
            "invalid key must not mutate state"
        );
    }

    #[tokio::test]
    async fn missing_key_is_invalid_args() {
        let buf = empty_buffer();
        let h = handler(Redactor::default(), 1024);
        let err = h
            .invoke(invocation_with(&buf, "c1"), json!({ "value": 1 }))
            .await
            .unwrap_err();
        match err {
            ToolError::InvalidArgs { message, .. } => assert!(message.contains("key")),
            other => panic!("expected InvalidArgs, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn missing_value_is_invalid_args() {
        let buf = empty_buffer();
        let h = handler(Redactor::default(), 1024);
        let err = h
            .invoke(invocation_with(&buf, "c1"), json!({ "key": "plan" }))
            .await
            .unwrap_err();
        match err {
            ToolError::InvalidArgs { message, .. } => assert!(message.contains("value")),
            other => panic!("expected InvalidArgs, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn oversize_payload_is_recoverable_and_rolled_back() {
        let buf = empty_buffer();
        // Seed with an acceptable value so rollback has something to restore.
        let h = handler(Redactor::default(), 64);
        h.invoke(
            invocation_with(&buf, "c1"),
            json!({ "key": "plan", "value": "first" }),
        )
        .await
        .unwrap();

        let big = "x".repeat(200);
        let err = h
            .invoke(
                invocation_with(&buf, "c2"),
                json!({ "key": "plan", "value": big }),
            )
            .await
            .unwrap_err();
        match err {
            ToolError::Recoverable {
                name,
                kind,
                message,
            } => {
                assert_eq!(name, TOOL_NAME);
                assert_eq!(kind, RecoverableKind::InvalidInput);
                assert!(
                    message.contains("exceeds cap 64") && message.contains("state size"),
                    "{message}"
                );
            },
            other => panic!("expected Recoverable, got {other:?}"),
        }

        // Rollback: `plan` still holds the pre-write value.
        assert_eq!(
            buf.lock().unwrap().get("plan").unwrap(),
            &json!("first"),
            "oversize write must leave previous state intact"
        );
    }

    #[tokio::test]
    async fn oversize_on_new_key_removes_it_on_rollback() {
        let buf = empty_buffer();
        let h = handler(Redactor::default(), 32);
        let big = "y".repeat(200);
        let _unused = h
            .invoke(
                invocation_with(&buf, "c1"),
                json!({ "key": "plan", "value": big }),
            )
            .await
            .unwrap_err();
        assert!(
            buf.lock().unwrap().as_object().unwrap().is_empty(),
            "oversize write on a new key must not leave the key behind"
        );
    }

    #[tokio::test]
    async fn secret_in_value_is_redacted_before_storage() {
        let mut secrets = BTreeMap::new();
        secrets.insert("API_KEY".to_string(), "sk-LEAK-12345".to_string());
        let redactor = Redactor::new(&secrets);
        let h = handler(redactor, 1024);

        let buf = empty_buffer();
        h.invoke(
            invocation_with(&buf, "c1"),
            json!({
                "key": "config",
                "value": {
                    "token": "sk-LEAK-12345",
                    "nested": ["prefix sk-LEAK-12345 suffix"]
                }
            }),
        )
        .await
        .unwrap();

        let guard = buf.lock().unwrap();
        let stored = guard.get("config").unwrap();
        assert_eq!(stored.get("token").unwrap(), &json!("***"));
        assert_eq!(
            stored.get("nested").unwrap(),
            &json!(["prefix *** suffix"]),
            "redactor must walk array leaves",
        );
    }

    #[tokio::test]
    async fn missing_state_handle_is_invocation_error() {
        let h = handler(Redactor::default(), 1024);
        let inv = ToolInvocation::for_test("c1");
        let err = h
            .invoke(inv, json!({ "key": "plan", "value": 1 }))
            .await
            .unwrap_err();
        assert!(matches!(err, ToolError::Invocation { .. }));
    }
}
