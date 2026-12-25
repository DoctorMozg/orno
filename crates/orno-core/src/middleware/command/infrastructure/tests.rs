use super::*;

#[test]
fn classifies_only_non_streaming_event_json_and_plan_ui() {
    assert_eq!(
        identify(&["kubectl", "get", "events", "-n", "demo", "-o", "json"]),
        Some(CommandIdentity::KubernetesEvents),
    );
    assert_eq!(
        identify(&["terraform", "plan", "-json", "-detailed-exitcode"]),
        Some(CommandIdentity::TerraformPlan),
    );
    assert!(identify(&["kubectl", "events", "-o=json", "--watch"]).is_none());
    assert!(identify(&["kubectl", "get", "secrets", "-o=json"]).is_none());
    assert!(identify(&["terraform", "show", "-json"]).is_none());
    assert!(identify(&["terraform", "apply", "-json"]).is_none());
    assert!(identify(&["terraform", "plan", "-json", "-out=state.plan"]).is_none());
}

const EVENTS: &str = r#"{
        "kind": "List",
        "apiVersion": "v1",
        "metadata": { "continue": "" },
        "items": [
          {
            "kind": "Event",
            "metadata": {
              "name":"pod.5",
              "namespace":"payments",
              "managedFields":[{"manager":"controller","operation":"Update"}]
            },
            "involvedObject": {"kind":"Pod","name":"order-54","uid":"object-a"},
            "count":3, "reason":"FailedScheduling", "message":"Capacity exhausted"
          },
          {
            "kind": "Event",
            "metadata": {"name":"pod.6","namespace":"payments"},
            "involvedObject": {"kind":"Pod","name":"order-54","uid":"object-a"},
            "count":1, "reason":"FailedMount", "message":"Volume missing"
          }
        ]
    }"#;

#[test]
fn event_projection_keeps_scope_order_counts_and_diagnostics() {
    let result = project_kubernetes(EVENTS).expect("complete event list");
    assert!(!result.contains("managedFields"));
    let compact = result.lines().next().unwrap();
    let json: Value = serde_json::from_str(compact).unwrap();
    assert_eq!(json["items"][0]["metadata"]["namespace"], "payments");
    assert_eq!(json["items"][0]["involvedObject"]["uid"], "object-a");
    assert_eq!(json["items"][0]["count"], 3);
    assert_eq!(json["items"][0]["message"], "Capacity exhausted");
    assert_eq!(json["items"][1]["reason"], "FailedMount");
    assert_eq!(json["items"][1]["message"], "Volume missing");
    assert!(
        project_kubernetes(&EVENTS.replace(r#""continue": """#, r#""continue": "next-page""#))
            .is_none()
    );
    assert!(
        project_kubernetes(&EVENTS.replace(r#""count":3"#, r#""count":2,"count":3"#)).is_none()
    );
    assert!(
        project_kubernetes(&EVENTS.replace(r#""count":3"#, r#""count":9007199254740993.0"#))
            .is_none()
    );
    assert!(project_kubernetes(&EVENTS.replace("involvedObject", "unrelatedObject")).is_none());
}

#[test]
fn terraform_projection_keeps_destructive_changes_but_omits_output_values() {
    let lines = concat!(
        r#"{"type":"version","terraform":"1.10.0","ui":"1.2"}"#,
        "\n",
        r#"{"type":"planned_change","change":{"resource":{"addr":"example.first"},"previous_resource":{"addr":"example.old"},"action":"replace","reason":"cannot_update"}}"#,
        "\n",
        r#"{"type":"planned_change","change":{"resource":{"addr":"example.second"},"action":"delete"}}"#,
        "\n",
        r#"{"type":"change_summary","changes":{"operation":"plan","add":1,"change":0,"remove":2}}"#,
        "\n",
        r#"{"type":"outputs","outputs":{"credential":{"action":"create","sensitive":true,"value":"synthetic-value"}}}"#,
        "\n",
    );
    let result = project_terraform(lines, 2).expect("complete plan");
    assert!(result.contains("replace \"example.first\" from \"example.old\""));
    assert!(result.contains("delete \"example.second\""));
    assert!(result.contains("1 add, 0 change, 2 remove"));
    assert!(result.contains("credential"));
    assert!(!result.contains("synthetic-value"));
    assert!(
        project_terraform(
            &lines.replace(
                r#""action":"replace""#,
                r#""action":"create","action":"replace""#
            ),
            2
        )
        .is_none()
    );
    assert!(project_terraform(&lines.replace("change_summary", "unknown"), 2).is_none());
    assert!(project_terraform(&lines.replace(r#""remove":2"#, r#""remove":3"#), 2).is_none());
    assert!(project_terraform(lines, 1).is_none());
}

#[test]
fn failed_terraform_plan_preserves_complete_diagnostics() {
    let version = r#"{"type":"version","terraform":"1.10.0","ui":"1.2"}"#;
    let diagnostic = r#"{"type":"diagnostic","diagnostic":{"severity":"error","summary":"Invalid input","detail":"Expected complete network identifier","range":{"filename":"main.tf","start":{"line":14}}}}"#;
    let lines = format!("{version}\n{diagnostic}\n");
    let result = project_terraform(&lines, 1).unwrap();
    assert!(result.contains(diagnostic));
    assert!(result.contains("proposed changes may be incomplete"));
    assert!(project_terraform(&lines, 0).is_none());
}
