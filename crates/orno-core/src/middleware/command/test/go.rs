//! Projection for `go test -json` event streams.

use std::collections::HashMap;
use std::fmt::Write as _;

use serde::Deserialize;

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

pub(super) fn project_go(stdout: &str, exit_code: i32, out: &mut String) -> Option<()> {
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
