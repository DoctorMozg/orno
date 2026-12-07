//! Infrastructure projections require recognized JSON envelopes and complete output.

use std::collections::HashSet;
use std::fmt::{self, Write as _};

use serde::Deserialize;
use serde::de::{Error as _, MapAccess, SeqAccess, Visitor};
use serde_json::Value;

use super::{CommandIdentity, write_stderr};

pub(super) fn identify(words: &[&str]) -> Option<CommandIdentity> {
    match words {
        ["kubectl", "get", "events" | "ev", args @ ..] | ["kubectl", "events", args @ ..]
            if kubectl_events_args(args) =>
        {
            Some(CommandIdentity::KubernetesEvents)
        },
        ["terraform", "plan", args @ ..]
            if args.contains(&"-json")
                && args.iter().all(|arg| {
                    matches!(
                        *arg,
                        "-json"
                            | "-input=false"
                            | "-no-color"
                            | "-detailed-exitcode"
                            | "-refresh=false"
                            | "-refresh-only"
                            | "-destroy"
                    )
                }) =>
        {
            Some(CommandIdentity::TerraformPlan)
        },
        _ => None,
    }
}

fn kubectl_events_args(mut args: &[&str]) -> bool {
    let mut json = false;
    while let Some((&arg, rest)) = args.split_first() {
        args = rest;
        match arg {
            "-o=json" | "--output=json" if !json => json = true,
            "-o" | "--output" if !json && args.first() == Some(&"json") => {
                json = true;
                args = &args[1..];
            },
            "-A" | "--all-namespaces" => {},
            "-n" | "--namespace" | "--context" => match args.split_first() {
                Some((&value, rest)) if !value.starts_with('-') => args = rest,
                _ => return false,
            },
            value
                if ["--namespace=", "--context="].iter().any(|prefix| {
                    value
                        .strip_prefix(prefix)
                        .is_some_and(|name| !name.is_empty())
                }) => {},
            _ => return false,
        }
    }
    json
}

pub(super) fn project(
    command: CommandIdentity,
    stdout: &str,
    stderr: &str,
    exit_code: i32,
    out: &mut String,
) -> Option<()> {
    match command {
        CommandIdentity::KubernetesEvents if exit_code == 0 => {
            out.push_str(&project_kubernetes(stdout)?);
        },
        CommandIdentity::TerraformPlan => {
            out.push_str(&project_terraform(stdout, exit_code)?);
        },
        _ => return None,
    }
    write_stderr(out, stderr);
    Some(())
}

fn project_kubernetes(stdout: &str) -> Option<String> {
    let mut document = unique_json(stdout)?;
    let object = document.as_object_mut()?;
    if !matches!(object.get("kind")?.as_str()?, "List" | "EventList")
        || !event_version(object.get("apiVersion")?.as_str()?)
        || !object
            .keys()
            .all(|key| matches!(key.as_str(), "kind" | "apiVersion" | "metadata" | "items"))
    {
        return None;
    }
    if let Some(metadata) = object.get("metadata") {
        let metadata = metadata.as_object()?;
        if metadata
            .get("continue")
            .is_some_and(|token| token.as_str() != Some(""))
            || metadata
                .get("remainingItemCount")
                .is_some_and(|count| count.as_u64() != Some(0))
        {
            return None;
        }
    }
    let events = object.get_mut("items")?.as_array_mut()?;
    if events.is_empty() {
        return None;
    }
    let mut removed = 0;
    for event in events {
        removed += strip_event_bookkeeping(event)?;
    }
    // All event fields beside bookkeeping survive. In particular, warning
    // ordering, repeated observations and the original object IDs are retained.
    if !exact_integers(&document) {
        return None;
    }
    let mut result = serde_json::to_string(&document).ok()?;
    result.push('\n');
    if removed > 0 {
        writeln!(
            result,
            "[{removed} Kubernetes managed-field entries omitted]"
        )
        .ok()?;
    }
    Some(result)
}

fn strip_event_bookkeeping(event: &mut Value) -> Option<usize> {
    let event = event.as_object_mut()?;
    if event
        .get("kind")
        .is_some_and(|kind| kind.as_str() != Some("Event"))
        || event
            .get("apiVersion")
            .is_some_and(|version| !version.as_str().is_some_and(event_version))
        || event.get("reason")?.as_str()?.is_empty()
        || !event.contains_key("involvedObject") && !event.contains_key("regarding")
    {
        return None;
    }
    let metadata = event.get_mut("metadata")?.as_object_mut()?;
    if metadata.get("name")?.as_str()?.is_empty() {
        return None;
    }
    match metadata.remove("managedFields") {
        Some(fields) => Some(fields.as_array()?.len()),
        None => Some(0),
    }
}

fn exact_integers(value: &Value) -> bool {
    match value {
        Value::Number(number) => number.is_i64() || number.is_u64(),
        Value::Array(items) => items.iter().all(exact_integers),
        Value::Object(fields) => fields.values().all(exact_integers),
        _ => true,
    }
}

fn event_version(version: &str) -> bool {
    matches!(version, "v1" | "events.k8s.io/v1")
}

fn project_terraform(stdout: &str, exit_code: i32) -> Option<String> {
    if !matches!(exit_code, 0..=2) {
        return None;
    }
    let mut lines = stdout.lines();
    let version = unique_json(lines.next()?)?;
    if field(&version, "type")? != "version" || field(&version, "ui")?.split_once('.')?.0 != "1" {
        return None;
    }
    let mut plan = format!(
        "Terraform {} plan (UI {})\n",
        quoted(field(&version, "terraform")?)?,
        quoted(field(&version, "ui")?)?,
    );
    let mut summary = false;
    let mut failure_diagnostic = false;
    let mut planned = ChangeCounts::default();
    for line in lines {
        let message = unique_json(line)?;
        match field(&message, "type")? {
            kind @ ("planned_change" | "resource_drift") if !summary => {
                let action = write_change(&mut plan, kind, message.get("change")?)?;
                if kind == "planned_change" {
                    planned.record(action);
                }
            },
            kind @ ("refresh_start" | "refresh_complete" | "read_start" | "read_complete")
                if !summary =>
            {
                let address = field(message.get("hook")?.get("resource")?, "addr")?;
                writeln!(plan, "{kind} {}", quoted(address)?).ok()?;
            },
            "change_summary" if !summary => {
                write_summary(&mut plan, message.get("changes")?, &planned)?;
                summary = true;
            },
            "outputs" => write_outputs(&mut plan, message.get("outputs")?)?,
            "diagnostic" => {
                failure_diagnostic |= field(message.get("diagnostic")?, "severity")? == "error";
                // Keep complete diagnostics, including source ranges, verbatim.
                writeln!(plan, "{line}").ok()?;
            },
            _ => return None,
        }
    }
    if exit_code == 1 && failure_diagnostic {
        plan.push_str("[Terraform plan failed; proposed changes may be incomplete]\n");
    } else if !summary || exit_code == 1 || failure_diagnostic {
        return None;
    }
    Some(plan)
}

fn write_outputs(plan: &mut String, outputs: &Value) -> Option<()> {
    for (name, output) in outputs.as_object()? {
        let action = field(output, "action")?;
        if !matches!(action, "create" | "update" | "delete" | "noop" | "read") {
            return None;
        }
        let sensitivity = if output.get("sensitive")?.as_bool()? {
            "sensitive value omitted"
        } else {
            "value omitted"
        };
        writeln!(plan, "output {action} {} ({sensitivity})", quoted(name)?).ok()?;
    }
    Some(())
}

fn write_change<'a>(plan: &mut String, kind: &str, change: &'a Value) -> Option<&'a str> {
    let action = field(change, "action")?;
    if !matches!(
        action,
        "noop" | "create" | "read" | "update" | "replace" | "delete" | "move" | "import"
    ) || !change.as_object()?.keys().all(|key| {
        matches!(
            key.as_str(),
            "action" | "resource" | "previous_resource" | "reason"
        )
    }) {
        return None;
    }
    let address = field(change.get("resource")?, "addr")?;
    write!(plan, "{kind} {action} {}", quoted(address)?).ok()?;
    if let Some(previous) = change.get("previous_resource") {
        write!(plan, " from {}", quoted(field(previous, "addr")?)?).ok()?;
    }
    if let Some(reason) = change.get("reason")
        && !reason.is_null()
    {
        write!(plan, " ({})", quoted(reason.as_str()?)?).ok()?;
    }
    plan.push('\n');
    Some(action)
}

#[derive(Default)]
struct ChangeCounts {
    add: u64,
    change: u64,
    remove: u64,
    import: u64,
}

impl ChangeCounts {
    fn record(&mut self, action: &str) {
        self.add += u64::from(matches!(action, "create" | "replace"));
        self.change += u64::from(action == "update");
        self.remove += u64::from(matches!(action, "delete" | "replace"));
        self.import += u64::from(action == "import");
    }
}

fn write_summary(plan: &mut String, change: &Value, planned: &ChangeCounts) -> Option<()> {
    if field(change, "operation")? != "plan"
        || !change.as_object()?.keys().all(|key| {
            matches!(
                key.as_str(),
                "operation" | "add" | "change" | "remove" | "import"
            )
        })
    {
        return None;
    }
    let imported = change.get("import").map_or(Some(0), Value::as_u64)?;
    if change.get("add")?.as_u64()? != planned.add
        || change.get("change")?.as_u64()? != planned.change
        || change.get("remove")?.as_u64()? != planned.remove
        || imported != planned.import
    {
        return None;
    }
    write!(
        plan,
        "plan summary: {} add, {} change, {} remove",
        planned.add, planned.change, planned.remove,
    )
    .ok()?;
    if change.get("import").is_some() {
        write!(plan, ", {imported} import").ok()?;
    }
    plan.push('\n');
    Some(())
}

fn field<'a>(value: &'a Value, key: &str) -> Option<&'a str> {
    value.get(key)?.as_str().filter(|value| !value.is_empty())
}

fn quoted(text: &str) -> Option<String> {
    serde_json::to_string(text).ok()
}

fn unique_json(text: &str) -> Option<Value> {
    serde_json::from_str::<UniqueFields>(text).ok()?;
    serde_json::from_str(text).ok()
}

// A lossy duplicate field could conceal a destructive action or event. This
// visitor checks every object before the value is used to produce a projection.
struct UniqueFields;

impl<'de> Deserialize<'de> for UniqueFields {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        deserializer.deserialize_any(Self)
    }
}

impl<'de> Visitor<'de> for UniqueFields {
    type Value = Self;

    fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("JSON with unique member names")
    }

    fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Self, A::Error> {
        let mut names = HashSet::new();
        while let Some((key, _)) = map.next_entry::<String, Self>()? {
            if !names.insert(key) {
                return Err(A::Error::custom("duplicate JSON member name"));
            }
        }
        Ok(self)
    }

    fn visit_seq<A: SeqAccess<'de>>(self, mut array: A) -> Result<Self, A::Error> {
        while array.next_element::<Self>()?.is_some() {}
        Ok(self)
    }

    fn visit_bool<E: serde::de::Error>(self, _: bool) -> Result<Self, E> {
        Ok(self)
    }
    fn visit_i64<E: serde::de::Error>(self, _: i64) -> Result<Self, E> {
        Ok(self)
    }
    fn visit_u64<E: serde::de::Error>(self, _: u64) -> Result<Self, E> {
        Ok(self)
    }
    fn visit_f64<E: serde::de::Error>(self, _: f64) -> Result<Self, E> {
        Ok(self)
    }
    fn visit_str<E: serde::de::Error>(self, _: &str) -> Result<Self, E> {
        Ok(self)
    }
    fn visit_unit<E: serde::de::Error>(self) -> Result<Self, E> {
        Ok(self)
    }
}

#[cfg(test)]
mod tests {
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
}
