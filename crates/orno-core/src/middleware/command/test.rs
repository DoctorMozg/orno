//! Project complete, recognized test-runner output without changing the command.

use std::collections::{BTreeMap, HashMap};
use std::fmt::Write as _;

use serde::de::{Error as _, MapAccess, Visitor};
use serde::{Deserialize, Deserializer};
use serde_json::value::RawValue;

use super::{CommandIdentity, write_stderr};

pub(super) fn identify(words: &[&str]) -> Option<CommandIdentity> {
    use CommandIdentity::{GoTest, Jest, Pytest, TestScript, Vitest};
    match words {
        ["pytest", options @ ..]
        | ["python" | "python3", "-m", "pytest", options @ ..]
        | ["uv", "run", "pytest", options @ ..]
            if pytest_options(options) =>
        {
            Some(Pytest)
        },
        ["vitest", "run", options @ ..] if js_options(options, "--reporter=json") => Some(Vitest),
        ["jest", options @ ..] if js_options(options, "--json") => Some(Jest),
        ["go", "test", options @ ..]
            if options.iter().filter(|arg| **arg == "-json").count() == 1
                && options.iter().all(|arg| {
                    matches!(*arg, "-json" | "-v" | "-race" | "-count=1") || positional(arg)
                }) =>
        {
            Some(GoTest)
        },
        ["npm" | "pnpm" | "make", "test"] => Some(TestScript),
        _ => None,
    }
}

fn positional(word: &str) -> bool {
    !word.is_empty() && !word.starts_with('-') && !word.contains('=')
}

fn pytest_options(options: &[&str]) -> bool {
    options.iter().all(|arg| {
        matches!(
            *arg,
            "-q" | "-qq"
                | "-v"
                | "-vv"
                | "-x"
                | "--exitfirst"
                | "--color=no"
                | "--tb=short"
                | "--tb=long"
                | "--tb=auto"
                | "--disable-warnings"
        ) || positional(arg)
    })
}

fn js_options(options: &[&str], reporter: &str) -> bool {
    options.iter().filter(|arg| **arg == reporter).count() == 1
        && options.iter().all(|arg| {
            *arg == reporter
                || matches!(
                    *arg,
                    "--runInBand" | "--ci" | "--no-color" | "--colors=false"
                )
                || positional(arg)
        })
}

pub(super) fn project(
    command: CommandIdentity,
    stdout: &str,
    stderr: &str,
    exit_code: i32,
    out: &mut String,
) -> Option<()> {
    let (runner, body) = if command == CommandIdentity::TestScript {
        let (runner, body) = wrapped_runner(stdout)?;
        out.push_str(&stdout[..stdout.len().checked_sub(body.len())?]);
        (runner, body)
    } else {
        (command, stdout)
    };
    match runner {
        CommandIdentity::Pytest => project_pytest(body, exit_code, out)?,
        CommandIdentity::Jest | CommandIdentity::Vitest => project_js_report(body, exit_code, out)?,
        CommandIdentity::GoTest => project_go(body, exit_code, out)?,
        _ => return None,
    }
    write_stderr(out, stderr);
    Some(())
}

fn wrapped_runner(stdout: &str) -> Option<(CommandIdentity, &str)> {
    let (first, rest) = stdout.trim_start_matches('\n').split_once('\n')?;
    let (command, body) = if let Some(script) = first.strip_prefix("> ") {
        // npm and non-recursive pnpm print the package script label followed by
        // its literal runner. Keep both lines in the projected transcript.
        let (package, label) = script.split_once(' ')?;
        if !package.contains('@') || (!label.eq("test") && !label.starts_with("test /")) {
            return None;
        }
        let (runner, rest) = rest.split_once('\n')?;
        (runner.strip_prefix("> ")?, rest)
    } else {
        // make echoes one recognized recipe line. Other recipe output may
        // still make the runner's complete-transcript parser decline.
        (first, rest)
    };
    let identity = CommandIdentity::identify(command)?;
    matches!(
        identity,
        CommandIdentity::Pytest
            | CommandIdentity::Vitest
            | CommandIdentity::Jest
            | CommandIdentity::GoTest
    )
    .then_some((identity, body))
}

#[derive(Default)]
struct PytestTotals {
    passed: usize,
    failed: usize,
    errors: usize,
    other: usize,
}

fn pytest_summary(line: &str) -> Option<PytestTotals> {
    let line = line.trim_matches('=').trim();
    let (counts, elapsed) = line.rsplit_once(" in ")?;
    let elapsed = elapsed.strip_suffix('s')?;
    if elapsed.is_empty()
        || !elapsed
            .bytes()
            .all(|byte| byte.is_ascii_digit() || byte == b'.')
    {
        return None;
    }
    let mut totals = PytestTotals::default();
    for entry in counts.split(", ") {
        let (count, label) = entry.split_once(' ')?;
        let count = count.parse::<usize>().ok()?;
        let sum = match label {
            "passed" => &mut totals.passed,
            "failed" => &mut totals.failed,
            "error" | "errors" => &mut totals.errors,
            "skipped" | "xfailed" | "xpassed" | "deselected" | "warning" | "warnings" | "rerun"
            | "reruns" => &mut totals.other,
            _ => return None,
        };
        *sum = sum.checked_add(count)?;
    }
    Some(totals)
}

fn project_pytest(stdout: &str, exit_code: i32, out: &mut String) -> Option<()> {
    let stdout = stdout.trim_start_matches('\n');
    let summary = stdout.lines().next_back()?;
    let totals = pytest_summary(summary)?;
    if !matches!(exit_code, 0 | 1) || (exit_code == 0) != (totals.failed == 0 && totals.errors == 0)
    {
        return None;
    }
    let quiet = !stdout.starts_with("===");
    let mut seen_session = quiet;
    let mut waiting_for_collection = !quiet;
    let mut in_progress = quiet;
    let mut previous_percentage = 0;
    let mut witnessed_passes = 0;
    let mut omitted = 0;
    for line in stdout.lines() {
        if !seen_session {
            if pytest_section(line) != Some("test session starts") {
                return None;
            }
            seen_session = true;
        } else if waiting_for_collection {
            if line
                .strip_prefix("collected ")
                .and_then(|rest| rest.split_once(' '))
                .is_some_and(|(count, suffix)| {
                    count.parse::<usize>().is_ok() && matches!(suffix, "item" | "items")
                })
            {
                waiting_for_collection = false;
                in_progress = true;
            } else if pytest_section(line).is_some() {
                return None;
            }
        } else if in_progress {
            if let Some((percentage, passes, can_omit)) = pytest_progress(line) {
                if percentage < previous_percentage {
                    return None;
                }
                previous_percentage = percentage;
                witnessed_passes += passes;
                if can_omit {
                    omitted += passes;
                    continue;
                }
            } else if !line.is_empty() {
                // Captured failures, warnings and arbitrary plugin output
                // can look like progress. Keep the complete remainder.
                in_progress = false;
            }
        }
        writeln!(out, "{line}").ok()?;
    }
    if omitted == 0 || previous_percentage != 100 || witnessed_passes != totals.passed {
        return None;
    }
    writeln!(out, "[{omitted} passing test outcomes omitted]").ok()?;
    Some(())
}

fn pytest_section(line: &str) -> Option<&str> {
    if line.starts_with("===") && line.ends_with("===") {
        Some(line.trim_matches('=').trim())
    } else {
        None
    }
}

fn pytest_progress(line: &str) -> Option<(u8, usize, bool)> {
    let (result, percentage) = line.rsplit_once('[')?;
    let percentage = percentage.strip_suffix("%]")?.trim().parse::<u8>().ok()?;
    if percentage > 100 {
        return None;
    }
    let result = result.trim_end();
    if let Some((name, outcome)) = result.rsplit_once(' ')
        && name.contains(".py::")
        && !name.contains(char::is_whitespace)
    {
        return match outcome {
            "PASSED" => Some((percentage, 1, true)),
            "FAILED" | "SKIPPED" | "ERROR" | "XFAIL" | "XPASS" => Some((percentage, 0, false)),
            _ => None,
        };
    }
    let symbols = match result.rsplit_once(' ') {
        Some((file, symbols))
            if std::path::Path::new(file)
                .extension()
                .is_some_and(|ext| ext == "py")
                && !file.contains(char::is_whitespace) =>
        {
            symbols
        },
        None => result,
        _ => return None,
    };
    if symbols.is_empty()
        || !symbols
            .bytes()
            .all(|byte| matches!(byte, b'.' | b'F' | b'E' | b's' | b'x' | b'X'))
    {
        return None;
    }
    let passes = symbols.bytes().filter(|byte| *byte == b'.').count();
    Some((percentage, passes, passes == symbols.len()))
}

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

fn project_js_report(stdout: &str, exit_code: i32, out: &mut String) -> Option<()> {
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

#[derive(Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "lowercase")]
enum GoAction {
    Start,
    Run,
    Pause,
    Cont,
    Pass,
    Bench,
    Fail,
    Output,
    Skip,
}

#[derive(Deserialize)]
#[serde(rename_all = "PascalCase", deny_unknown_fields)]
struct GoEvent<'a> {
    #[serde(rename = "Time")]
    _time: Option<&'a str>,
    action: GoAction,
    package: &'a str,
    test: Option<&'a str>,
    #[serde(rename = "Elapsed")]
    _elapsed: Option<f64>,
    output: Option<std::borrow::Cow<'a, str>>,
    output_type: Option<&'a str>,
    failed_build: Option<&'a str>,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum GoState {
    Running,
    Terminal(GoAction),
}

type GoTests<'a> = HashMap<(&'a str, &'a str), GoState>;

fn project_go(stdout: &str, exit_code: i32, out: &mut String) -> Option<()> {
    let mut packages = HashMap::new();
    let mut tests = GoTests::new();
    let mut events = Vec::new();
    for line in stdout.lines() {
        let event: GoEvent<'_> = serde_json::from_str(line).ok()?;
        update_go_state(&event, &mut packages, &mut tests)?;
        events.push((line, event));
    }
    let failures = packages
        .values()
        .any(|state| *state == GoState::Terminal(GoAction::Fail));
    if packages.is_empty()
        || !matches!(exit_code, 0 | 1)
        || (exit_code == 1) != failures
        || packages
            .values()
            .chain(tests.values())
            .any(|state| *state == GoState::Running)
    {
        return None;
    }

    let mut omitted = 0;
    for (line, event) in events {
        // Even passing tests can print evidence. Drop only typed lifecycle
        // events. Output stays byte-exact, including framework-like text.
        if event.test.is_some_and(|test| {
            tests.get(&(event.package, test)) == Some(&GoState::Terminal(GoAction::Pass))
        }) && matches!(
            event.action,
            GoAction::Run | GoAction::Pause | GoAction::Cont | GoAction::Pass
        ) {
            omitted += 1;
        } else {
            writeln!(out, "{line}").ok()?;
        }
    }
    if omitted == 0 {
        return None;
    }
    writeln!(out, "[{omitted} passing test lifecycle events omitted]").ok()?;
    Some(())
}

fn update_go_state<'a>(
    event: &GoEvent<'a>,
    packages: &mut HashMap<&'a str, GoState>,
    tests: &mut GoTests<'a>,
) -> Option<()> {
    use GoAction::{Bench, Cont, Fail, Output, Pass, Pause, Run, Skip, Start};
    if event.package.is_empty()
        || (event.action == Output) != event.output.is_some()
        || (event.action != Output && event.output_type.is_some())
        || event.failed_build.is_some()
    {
        return None;
    }
    if event.action == Start {
        return (event.test.is_none()
            && packages.insert(event.package, GoState::Running).is_none())
        .then_some(());
    }
    let package = packages.get_mut(event.package)?;
    if *package != GoState::Running {
        return None;
    }
    if let Some(test) = event.test {
        if test.is_empty() {
            return None;
        }
        let key = (event.package, test);
        match event.action {
            Run => tests.insert(key, GoState::Running).is_none().then_some(()),
            Pause | Cont => (tests.get(&key) == Some(&GoState::Running)).then_some(()),
            // Output may include cleanup evidence after an individual test
            // ends. Retain it and rely on the enclosing package boundary.
            Output => Some(()),
            Pass | Fail | Skip | Bench => {
                let state = tests.get_mut(&key)?;
                if *state != GoState::Running {
                    return None;
                }
                *state = GoState::Terminal(event.action);
                Some(())
            },
            Start => None,
        }
    } else {
        match event.action {
            Output => Some(()),
            Pass | Fail | Skip => {
                *package = GoState::Terminal(event.action);
                Some(())
            },
            Start | Run | Pause | Cont | Bench => None,
        }
    }
}

#[cfg(test)]
mod tests;
