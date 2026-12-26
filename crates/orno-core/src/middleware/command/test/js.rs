//! Projection for Jest and Vitest JSON test reports.

use std::collections::BTreeMap;
use std::fmt::Write as _;

use serde::de::{Error as _, MapAccess, Visitor};
use serde::{Deserialize, Deserializer};
use serde_json::value::RawValue;

struct JsonMembers<'a>(BTreeMap<String, &'a RawValue>);

impl<'de> Deserialize<'de> for JsonMembers<'de> {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct MembersVisitor;

        impl<'de> Visitor<'de> for MembersVisitor {
            type Value = JsonMembers<'de>;

            fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                formatter.write_str("an object with unique test report member names")
            }

            fn visit_map<A: MapAccess<'de>>(self, mut access: A) -> Result<Self::Value, A::Error> {
                let mut fields = BTreeMap::new();
                while let Some((key, value)) = access.next_entry::<String, &'de RawValue>()? {
                    if fields.insert(key, value).is_some() {
                        return Err(A::Error::custom("duplicate test report member"));
                    }
                }
                Ok(JsonMembers(fields))
            }
        }

        deserializer.deserialize_map(MembersVisitor)
    }
}

impl<'a> JsonMembers<'a> {
    fn field<T: Deserialize<'a>>(&self, key: &str) -> Option<T> {
        serde_json::from_str(self.0.get(key)?.get()).ok()
    }

    fn replace_array(self, name: &str, items: &[impl serde::Serialize]) -> Option<Box<RawValue>> {
        let array = RawValue::from_string(serde_json::to_string(items).ok()?).ok()?;
        let fields: BTreeMap<_, _> = self
            .0
            .into_iter()
            .map(|(key, raw)| {
                let value = if key == name { array.as_ref() } else { raw };
                (key, value)
            })
            .collect();
        RawValue::from_string(serde_json::to_string(&fields).ok()?).ok()
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct JsLocation {
    line: usize,
    column: usize,
}

fn empty_array(raw: &str) -> bool {
    serde_json::from_str::<Vec<&RawValue>>(raw).is_ok_and(|items| items.is_empty())
}

fn routine_js_assertion(assertion: &JsonMembers<'_>) -> bool {
    assertion.0.iter().all(|(key, value)| {
        let text = value.get();
        match key.as_str() {
            "fullName" | "title" => {
                serde_json::from_str::<String>(text).is_ok_and(|name| !name.is_empty())
            },
            "status" => true,
            "failureMessages" | "failureDetails" | "retryReasons" | "retryReasonsDetailed" => {
                empty_array(text)
            },
            "ancestorTitles" => serde_json::from_str::<Vec<String>>(text).is_ok(),
            "location" => serde_json::from_str::<Option<JsLocation>>(text).is_ok_and(|location| {
                location.is_none_or(|location| location.line > 0 && location.column > 0)
            }),
            "duration" => serde_json::from_str::<Option<f64>>(text).is_ok(),
            "numPassingAsserts" => serde_json::from_str::<usize>(text).is_ok(),
            "invocations" => text == "1",
            "meta" => {
                serde_json::from_str::<JsonMembers<'_>>(text).is_ok_and(|map| map.0.is_empty())
            },
            _ => false,
        }
    })
}

#[derive(Default)]
struct JsCounts {
    total: usize,
    passed: usize,
    failed: usize,
    omitted: usize,
}

fn project_js_suite(suite: &RawValue, counts: &mut JsCounts) -> Option<Box<RawValue>> {
    let suite: JsonMembers<'_> = serde_json::from_str(suite.get()).ok()?;
    let status: &str = suite.field("status")?;
    if suite.field::<String>("name")?.is_empty()
        || !matches!(status, "passed" | "failed" | "pending" | "skipped")
    {
        return None;
    }
    // Parse only fields needed to classify an assertion. Keep the exact raw
    // object for diagnostics and unknown metadata, including nested numbers.
    let assertions: Vec<&RawValue> = suite.field("assertionResults")?;
    let mut kept = Vec::new();
    for original in assertions {
        let assertion: JsonMembers<'_> = serde_json::from_str(original.get()).ok()?;
        let status: &str = assertion.field("status")?;
        assertion.field::<Vec<String>>("failureMessages")?;
        counts.total += 1;
        match status {
            "passed" => counts.passed += 1,
            "failed" => counts.failed += 1,
            "pending" | "skipped" | "todo" | "disabled" => {},
            _ => return None,
        }
        if status == "passed"
            && assertion.0.contains_key("fullName")
            && assertion.0.contains_key("title")
            && routine_js_assertion(&assertion)
        {
            counts.omitted += 1;
        } else {
            kept.push(original);
        }
    }
    suite.replace_array("assertionResults", &kept)
}

pub(super) fn project_js_report(stdout: &str, exit_code: i32, out: &mut String) -> Option<()> {
    let report: JsonMembers<'_> = serde_json::from_str(stdout).ok()?;
    let success: bool = report.field("success")?;
    let interrupted = report
        .0
        .get("wasInterrupted")
        .map_or(Some(false), |raw| serde_json::from_str(raw.get()).ok())?;
    let suites: Vec<&RawValue> = report.field("testResults")?;
    if !matches!(exit_code, 0 | 1)
        || interrupted
        || (exit_code == 0) != success
        || suites.is_empty()
    {
        return None;
    }
    let mut counts = JsCounts::default();
    let suites: Vec<_> = suites
        .into_iter()
        .map(|suite| project_js_suite(suite, &mut counts))
        .collect::<Option<_>>()?;
    if counts.total != report.field::<usize>("numTotalTests")?
        || counts.passed != report.field::<usize>("numPassedTests")?
        || counts.failed != report.field::<usize>("numFailedTests")?
        || (success && counts.failed > 0)
        || counts.omitted == 0
    {
        return None;
    }
    let projected = report.replace_array("testResults", &suites)?;
    writeln!(out, "{}", projected.get()).ok()?;
    writeln!(out, "[{} passing test records omitted]", counts.omitted).ok()?;
    Some(())
}
