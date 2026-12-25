use super::{go::project_go, js::project_js_report, pytest::project_pytest, *};
use rstest::rstest;
use serde_json::json;

const PYTEST_FAILURE: &str = "===================== test session starts ======================\nplatform linux -- Python 3.11, pytest-9.0.3\ncollected 13 items\n\ntest_ok.py ............ [ 92%]\ntest_other.py F [100%]\n\n============================ FAILURES ===========================\ntest_other.py:2: AssertionError: expected sentinel\ntest_diagnostic.py ........ [100%]\n=============== 1 failed, 12 passed in 0.03s ====================\n";

#[rstest]
#[case("pytest", CommandIdentity::Pytest)]
#[case("python3 -m pytest -v tests", CommandIdentity::Pytest)]
#[case("uv run pytest --tb=short", CommandIdentity::Pytest)]
#[case("vitest run --reporter=json", CommandIdentity::Vitest)]
#[case("jest --json --runInBand", CommandIdentity::Jest)]
#[case("go test -json ./...", CommandIdentity::GoTest)]
#[case("npm test", CommandIdentity::TestScript)]
#[case("pnpm test", CommandIdentity::TestScript)]
#[case("make test", CommandIdentity::TestScript)]
fn matches_known_programs(#[case] command: &str, #[case] identity: CommandIdentity) {
    assert_eq!(CommandIdentity::identify(command), Some(identity));
}

#[rstest]
#[case("pytest -s")]
#[case("pytest --capture=tee-sys")]
#[case("pytest ; echo hello")]
#[case("vitest --reporter=json")]
#[case("vitest run")]
#[case("jest --watch --json")]
#[case("go test ./...")]
#[case("go test -json -count=2")]
#[case("npm test -- --watch")]
fn declines_ambiguous_invocations(#[case] command: &str) {
    assert_eq!(CommandIdentity::identify(command), None);
}

#[test]
fn pytest_only_drops_routine_rows_from_the_progress_section() {
    let mut result = String::new();
    project(
        CommandIdentity::Pytest,
        PYTEST_FAILURE,
        "stderr evidence\n",
        1,
        &mut result,
    )
    .unwrap();
    assert!(result.contains("test_other.py F [100%]"));
    assert!(result.contains("test_other.py:2: AssertionError: expected sentinel"));
    assert!(result.contains("test_diagnostic.py ........ [100%]"));
    assert!(result.contains("1 failed, 12 passed"));
    assert!(result.contains("[12 passing test outcomes omitted]"));
    assert!(!result.contains("test_ok.py"));
    assert!(result.ends_with("stderr:\nstderr evidence\n"));
}

#[test]
fn pytest_quiet_and_verbose_modes_preserve_the_result_status() {
    let mut result = String::new();
    project_pytest(".... [100%]\n4 passed in 0.01s\n", 0, &mut result).unwrap();
    assert!(result.contains("[4 passing test outcomes omitted]"));
    assert!(!result.contains("...."));

    let verbose = PYTEST_FAILURE
        .replace(
            "test_ok.py ............ [ 92%]",
            "test_ok.py::test_ok PASSED [ 50%]",
        )
        .replace("test_other.py F", "test_other.py::test_evidence FAILED")
        .replace("13 items", "2 items")
        .replace("12 passed", "1 passed");
    let mut result = String::new();
    project_pytest(&verbose, 1, &mut result).unwrap();
    assert!(result.contains("test_other.py::test_evidence FAILED"));
    assert!(result.contains("[1 passing test outcomes omitted]"));
}

#[test]
fn pytest_declines_unknown_progress_or_disagreeing_results() {
    assert_eq!(
        project_pytest(
            &PYTEST_FAILURE.replace("collected 13 items", "collecting tests"),
            1,
            &mut String::new(),
        ),
        None,
    );
    assert_eq!(
        project_pytest(
            &PYTEST_FAILURE.replace("12 passed", "11 passed"),
            1,
            &mut String::new(),
        ),
        None,
    );
    assert_eq!(project_pytest(PYTEST_FAILURE, 0, &mut String::new()), None,);
}

#[test]
fn wrapped_runners_need_one_recognized_invocation_and_a_complete_report() {
    for prefix in [
        "\n> example@1.0.0 test\n> pytest\n\n",
        "\n> example@1.0.0 test /work\n> pytest\n\n",
        "pytest\n",
    ] {
        let mut result = String::new();
        let stdout = format!("{prefix}{PYTEST_FAILURE}");
        project(CommandIdentity::TestScript, &stdout, "", 1, &mut result).unwrap();
        assert!(result.starts_with(prefix.trim_end_matches('\n')));
        assert!(result.contains("test_other.py:2: AssertionError"));
    }
    let unknown = format!("> example@1.0.0 lint\n> pytest\n{PYTEST_FAILURE}");
    assert_eq!(
        project(
            CommandIdentity::TestScript,
            &unknown,
            "",
            1,
            &mut String::new()
        ),
        None,
    );
    let mixed = format!("pytest && echo something\n{PYTEST_FAILURE}");
    assert_eq!(
        project(
            CommandIdentity::TestScript,
            &mixed,
            "",
            1,
            &mut String::new()
        ),
        None,
    );
}

#[test]
fn go_keeps_failure_events_and_passing_test_diagnostics() {
    let events = concat!(
        r#"{"Action":"start","Package":"example.org/fixture"}"#,
        "\n",
        r#"{"Action":"run","Package":"example.org/fixture","Test":"TestPass"}"#,
        "\n",
        r#"{"Action":"output","Package":"example.org/fixture","Test":"TestPass","Output":"still useful\n"}"#,
        "\n",
        r#"{"Action":"pass","Package":"example.org/fixture","Test":"TestPass","Elapsed":0}"#,
        "\n",
        r#"{"Action":"run","Package":"example.org/fixture","Test":"TestFailure"}"#,
        "\n",
        r#"{"Action":"output","Package":"example.org/fixture","Test":"TestFailure","Output":"fixture_test.go:7: failure\n"}"#,
        "\n",
        r#"{"Action":"fail","Package":"example.org/fixture","Test":"TestFailure","Elapsed":0.02}"#,
        "\n",
        r#"{"Action":"fail","Package":"example.org/fixture","Elapsed":0.02}"#,
        "\n",
    );
    let mut result = String::new();
    project_go(events, 1, &mut result).unwrap();
    assert!(result.contains("still useful"));
    assert!(result.contains("fixture_test.go:7: failure"));
    assert!(
        result.contains(r#""Action":"run","Package":"example.org/fixture","Test":"TestFailure""#)
    );
    assert!(
        !result.contains(r#""Action":"run","Package":"example.org/fixture","Test":"TestPass""#)
    );
    assert!(result.contains("[2 passing test lifecycle events omitted]"));
    assert_eq!(project_go(events, 0, &mut String::new()), None);
    assert_eq!(
        project_go(
            events.trim_end().rsplit_once('\n').unwrap().0,
            1,
            &mut String::new()
        ),
        None
    );
}

#[rstest]
#[case(CommandIdentity::Vitest)]
#[case(CommandIdentity::Jest)]
fn js_json_keeps_assertions_sources_and_unknown_passing_metadata(#[case] command: CommandIdentity) {
    let fixture = json!({
        "numTotalTests": 3, "numPassedTests": 2, "numFailedTests": 1,
        "success": false, "testResults": [{
            "name": "example.test.js", "status": "failed", "message": "suite context",
            "assertionResults": [{
                "fullName": "routine test", "title": "routine", "status": "passed",
                "failureMessages": [], "location": {"line": 3, "column": 10}
            }, {
                "fullName": "diagnostic test", "title": "diagnostic", "status": "passed",
                "failureMessages": [], "meta": {"diagnostic": "keep passing side effects"}
            }, {
                "fullName": "failure test", "title": "failure", "status": "failed",
                "failureMessages": ["\u{1b}[31mExpected 12\nReceived 13"],
                "location": {"line": 12, "column": 34},
                "failureDetails": [{"expected": 12, "received": 13}],
            }]
        }]
    })
    .to_string()
    .replace(
        r#""received":13"#,
        r#""received":9007199254740993.0,"note":1,"note":2"#,
    );
    let mut result = String::new();
    project(command, &fixture, "", 1, &mut result).unwrap();
    assert!(result.contains("suite context"));
    assert!(result.contains("keep passing side effects"));
    assert!(result.contains("Expected 12\\nReceived 13"));
    assert!(result.contains(r#""line":12,"column":34"#));
    assert!(result.contains(r#""received":9007199254740993.0,"note":1,"note":2"#));
    assert!(!result.contains('\u{1b}'));
    assert!(!result.contains("routine test"));
    assert!(result.contains("[1 passing test records omitted]"));
    let duplicated = fixture.replace(
        r#""fullName":"failure test""#,
        r#""fullName":"failure test","status":"passed""#,
    );
    assert_ne!(fixture, duplicated);
    assert_eq!(project_js_report(&duplicated, 1, &mut String::new()), None);
}
