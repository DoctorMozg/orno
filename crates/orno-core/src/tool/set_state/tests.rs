use std::collections::BTreeMap;
use std::sync::Mutex;

use serde_json::json;

use super::*;
use crate::tool::StateHandle;

fn handler(redactor: Redactor, cap: usize) -> SetStateHandler {
    SetStateHandler::new(Arc::new(redactor), cap)
}

fn empty_buffer() -> Mutex<Value> {
    Mutex::new(Value::Object(Map::new()))
}

fn invocation_with<'a>(buf: &'a Mutex<Value>, call_id: &'a str) -> ToolInvocation<'a> {
    ToolInvocation {
        state_handle: Some(StateHandle::new(buf)),
        ..ToolInvocation::for_test(call_id)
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

#[tokio::test]
async fn dotted_key_is_invalid_args() {
    let buf = empty_buffer();
    let h = handler(Redactor::default(), 1024);

    let err = h
        .invoke(
            invocation_with(&buf, "c1"),
            json!({ "key": "plan.status", "value": "ready" }),
        )
        .await
        .unwrap_err();
    match err {
        ToolError::InvalidArgs { name, message } => {
            assert_eq!(name, TOOL_NAME);
            assert!(message.contains('.') || message.contains("invalid"));
        },
        other => panic!("expected InvalidArgs, got {other:?}"),
    }
    assert!(
        buf.lock().unwrap().as_object().unwrap().is_empty(),
        "invalid key must not mutate state"
    );
}

#[tokio::test]
async fn empty_key_is_invalid_args() {
    let buf = empty_buffer();
    let h = handler(Redactor::default(), 1024);
    let err = h
        .invoke(
            invocation_with(&buf, "c1"),
            json!({ "key": "", "value": 1 }),
        )
        .await
        .unwrap_err();
    assert!(matches!(err, ToolError::InvalidArgs { .. }));
}

#[tokio::test]
async fn digit_leading_key_is_invalid_args() {
    let buf = empty_buffer();
    let h = handler(Redactor::default(), 1024);
    let err = h
        .invoke(
            invocation_with(&buf, "c1"),
            json!({ "key": "1plan", "value": 1 }),
        )
        .await
        .unwrap_err();
    assert!(matches!(err, ToolError::InvalidArgs { .. }));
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
async fn oversize_payload_rejected_and_rolled_back() {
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
        ToolError::StateTooLarge { name, bytes, cap } => {
            assert_eq!(name, TOOL_NAME);
            assert!(bytes > cap, "bytes {bytes} must exceed cap {cap}");
            assert_eq!(cap, 64);
        },
        other => panic!("expected StateTooLarge, got {other:?}"),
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
    let err = h
        .invoke(
            invocation_with(&buf, "c1"),
            json!({ "key": "plan", "value": big }),
        )
        .await
        .unwrap_err();
    assert!(
        matches!(err, ToolError::StateTooLarge { cap: 32, .. }),
        "{err:?}"
    );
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
