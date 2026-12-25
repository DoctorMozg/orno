use super::SdkOut;
use super::in_flight::{InFlight, PendingCall};
use super::tests::{CapturedFrames, drain_captured_frames, fixture_id};
use orno_core::error::ScriptError;
use orno_core::events::Redactor;
use orno_core::script::{ExternalReply, HostKind};
use serde_json::json;
use std::sync::Arc;

#[test]
fn sdk_reply_adapter_refuses_rust_only_custom_kind() {
    let captured = CapturedFrames::default();
    let out = SdkOut::new(captured.clone(), 4096).expect("start FIFO writer");
    let redactor = Redactor::default();
    let mut in_flight = InFlight::default();
    for (id, ok, value) in [
        (41, true, json!({"visible": "value"})),
        (
            42,
            false,
            json!({
                "kind": "executor_error",
                "error": "custom fixture failed",
                "message": "custom fixture failed",
                "node_id": "custom/fixture#1",
            }),
        ),
    ] {
        let id = fixture_id(id);
        in_flight.calls.insert(
            id,
            PendingCall {
                kind: HostKind::Custom,
                node_id: Arc::from("custom/fixture#1"),
                structured_reply: None,
                agent: None,
            },
        );
        let result = in_flight.queue_reply(&out, &redactor, ExternalReply { id, ok, value });
        let Err(ScriptError::Engine(message)) = result else {
            panic!("expected an explicit SDK refusal for the Rust-only reply: {result:?}");
        };
        let reason = message.to_ascii_lowercase();
        assert!(
            reason.contains("custom")
                || (reason.contains("unsupported") && reason.contains("kind")),
            "{message}"
        );
        assert!(in_flight.writing.is_none());
    }
    assert!(drain_captured_frames(&out, &captured).is_empty());
}
