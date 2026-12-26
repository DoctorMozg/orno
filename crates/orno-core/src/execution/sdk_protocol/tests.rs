use serde_json::json;

use super::*;

fn assert_refusal_kinds_round_trip() {
    let kinds = [
        (RefusalKind::InvalidOptions, "invalid_options"),
        (RefusalKind::TapeIo, "tape_io"),
        (RefusalKind::TapeFormat, "tape_format"),
        (RefusalKind::TapeIdentity, "tape_identity"),
        (RefusalKind::TapePrivacy, "tape_privacy"),
        (RefusalKind::PlanInvalid, "plan_invalid"),
        (RefusalKind::PreflightFailed, "preflight_failed"),
    ];
    for (kind, wire) in kinds {
        assert_eq!(kind.to_string(), wire);
        assert_eq!(serde_json::to_value(kind).unwrap(), json!(wire));
        let decoded: RefusalKind = serde_json::from_value(json!(wire)).unwrap();
        assert_eq!(decoded, kind);
    }
}

#[test]
fn engine_frame_refused_and_ready_env_serialize_contract() {
    assert_eq!(CAPABILITIES, ["cancel", "deltas", "hooks", "tape"]);
    assert_refusal_kinds_round_trip();

    let refused = EngineFrame::Refused {
        kind: RefusalKind::PreflightFailed,
        message: "missing credentials",
    };
    assert_eq!(
        serde_json::to_value(refused).unwrap(),
        json!({
            "type": "refused",
            "kind": "preflight_failed",
            "message": "missing credentials",
        })
    );

    let ready_plain = serde_json::to_value(EngineFrame::Ready {
        run_id: "run_1",
        version: "3.0.0",
        protocol: PROTOCOL,
        capabilities: CAPABILITIES,
        env: None,
    })
    .unwrap();
    assert!(!ready_plain.as_object().unwrap().contains_key("env"));
    assert_eq!(ready_plain["capabilities"], json!(CAPABILITIES));

    let env = BTreeMap::from([("TARGET".to_owned(), "alpha".to_owned())]);
    let ready_replay = serde_json::to_value(EngineFrame::Ready {
        run_id: "run_1",
        version: "3.0.0",
        protocol: PROTOCOL,
        capabilities: CAPABILITIES,
        env: Some(&env),
    })
    .unwrap();
    assert_eq!(ready_replay["env"], json!({ "TARGET": "alpha" }));
}

#[rstest::rstest]
#[case::call(json!({"type": "call", "kind": "cmd", "name": "fixture", "payload": {}}))]
#[case::cancel(json!({"type": "cancel"}))]
#[case::tool_result(json!({"type": "tool_result", "ok": true, "content": "fixture"}))]
#[case::hook_result(json!({"type": "hook_result"}))]
fn only_a_positive_integer_correlates_a_frame(#[case] frame: Value) {
    let decode = |id: Value| {
        let mut frame = frame.clone();
        frame["id"] = id;
        ClientFrame::decode(&frame.to_string())
    };
    let decoded = decode(json!(1)).expect("the frame is valid with ID 1");
    let (ClientFrame::Call(Call { id, .. })
    | ClientFrame::Cancel { id }
    | ClientFrame::ToolResult { id, .. }
    | ClientFrame::HookResult { id, .. }) = decoded
    else {
        panic!("decoded into a frame without an ID");
    };
    assert_eq!(id.get(), 1);

    for id in [json!(0), json!(-1), json!(1.5), json!("7"), json!(null)] {
        assert!(decode(id.clone()).is_err(), "accepted {id}");
    }
}
