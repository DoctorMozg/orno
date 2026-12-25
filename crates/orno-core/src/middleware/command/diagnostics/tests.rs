use super::*;

fn render(command: CommandIdentity, stdout: &str, stderr: &str, code: i32) -> Option<String> {
    let mut out = String::new();
    project(command, stdout, stderr, code, &mut out)?;
    Some(out)
}

#[test]
fn recognizes_literal_diagnostic_commands_without_effectful_modes() {
    assert_eq!(
        identify(&["cargo", "check", "--workspace"]),
        Some(CommandIdentity::CargoCheck)
    );
    assert_eq!(
        identify(&["cargo", "clippy", "--locked", "--", "-D", "warnings"]),
        Some(CommandIdentity::CargoClippy)
    );
    assert_eq!(
        identify(&["tsc", "--noEmit", "--pretty", "false"]),
        Some(CommandIdentity::TypeScript)
    );
    assert_eq!(
        identify(&["ruff", "check", "--output-format=json", "."]),
        Some(CommandIdentity::Ruff)
    );
    assert_eq!(
        identify(&["eslint", "-f", "json", "."]),
        Some(CommandIdentity::Eslint)
    );
    for command in [
        &["cargo", "clippy", "--fix"][..],
        &["cargo", "check", "--message-format=json"],
        &["tsc", "--noEmit", "--watch"],
        &["tsc", "--noEmit", "false"],
        &["tsc", "-b"],
        &["ruff", "check", "--fix"],
        &["eslint", "--fix"],
        &["eslint", "--format", "custom"],
    ] {
        assert_eq!(identify(command), None, "{command:?}");
    }
}

#[test]
fn cargo_removes_only_the_progress_prefix_and_preserves_compiler_evidence() {
    let prefix = "    Checking dependency v1.0.0\n   Compiling another v3.4.5\n";
    let failure = "error[E0382]: borrow of moved value\n --> src/lib.rs:7:15\n  |\nnote: original note\n    Checking later-text v2.0.0\nerror: could not compile `sample` (lib) due to 1 previous error\n";
    let stderr = format!("{prefix}{failure}");
    let projection = render(CommandIdentity::CargoCheck, "", &stderr, 101).unwrap();
    assert_eq!(
        projection,
        format!("stderr:\n[2 compiler progress rows omitted]\n{failure}")
    );
    assert!(render(CommandIdentity::CargoClippy, "", &stderr, 0).is_none());
    assert!(
        render(
            CommandIdentity::CargoCheck,
            "build script output\n",
            &stderr,
            101
        )
        .is_none()
    );
}

#[test]
fn exact_duplicate_record_preserves_source_and_following_distinct_error() {
    let both = [
        (
            CommandIdentity::TypeScript,
            "src/repeat.ts(13,9): error TS2322: Type 'string' is not assignable to type 'number'\n  Details can be useful for a subsequent fix.\n",
            "src/next.ts(2,1): error TS1005: ';' expected.\n",
        ),
        (
            CommandIdentity::Ruff,
            "F401 [*] `os` imported but unused\n --> example.py:1:8\n  |\n1 | import os\n  |        ^^\nhelp: Remove unused import: `os`\n",
            "F821 Undefined name `x`\n --> example.py:3:7\nFound 3 errors.\n",
        ),
    ];
    for (command, repeated, distinct) in both {
        let stdout = format!("{repeated}{repeated}{distinct}");
        let rendered = render(command, &stdout, "side evidence\n", 1).unwrap();
        assert!(rendered.len() < stdout.len() + "stderr:\nside evidence\n".len());
        assert_eq!(
            rendered,
            format!(
                "{repeated}[1 identical diagnostic blocks omitted]\n{distinct}stderr:\nside evidence\n"
            ),
        );
        let near_match = repeated
            .replace("useful", "essential")
            .replace("Remove", "Check");
        let distinct_records = format!("{repeated}{near_match}{distinct}");
        assert!(render(command, &distinct_records, "", 1).is_none());
    }
}

#[test]
fn lint_json_compacts_without_dropping_any_evidence() {
    let fixtures = [
        (
            CommandIdentity::Ruff,
            "[\n  { \"filename\": \"example.py\", \"location\": {\"row\": 1, \"column\": 8}, \"message\": \"use  both spaces\", \"fix\": {\"edits\":[{\"content\": \"a\\nb\"}]} }\n]\n",
            "[{\"filename\":\"example.py\",\"location\":{\"row\":1,\"column\":8},\"message\":\"use  both spaces\",\"fix\":{\"edits\":[{\"content\":\"a\\nb\"}]}}]\n",
        ),
        (
            CommandIdentity::Eslint,
            "[\n  { \"filePath\": \"example.js\", \"messages\": [{ \"line\": 1, \"message\": \"use  both spaces\", \"suggestions\": [] }] }\n]\n",
            "[{\"filePath\":\"example.js\",\"messages\":[{\"line\":1,\"message\":\"use  both spaces\",\"suggestions\":[]}]}]\n",
        ),
    ];
    for (command, input, expected) in fixtures {
        assert_eq!(
            render(command, input, "", 1).unwrap(),
            format!("{expected}stderr:\n")
        );
        assert!(render(command, "[{\"x\":1}]\n", "", 1).is_none());
        assert!(render(command, &format!("{input}extra output\n"), "", 1).is_none());
    }
}

#[test]
fn eslint_clean_files_shrink_but_suppressed_and_unknown_fields_survive() {
    let clean = r#"{"filePath":"clean.js","messages":[],"errorCount":0,"warningCount":0,"fixableErrorCount":0,"fixableWarningCount":0}"#;
    let suppressed = clean.replace(
        r#""filePath":"clean.js""#,
        r#""filePath":"suppressed.js","suppressedMessages":[{"message":"Do not drop"}]"#,
    );
    let extra = clean.replace(
        r#""filePath":"clean.js""#,
        r#""filePath":"with-extra.js","extra":"unknown evidence""#,
    );
    let duplicate = clean.replace(
        r#""filePath":"clean.js""#,
        r#""filePath":"first.js","filePath":"second.js""#,
    );
    let escaped = clean.replace("clean.js", r"cl\u0065an.js");
    let stdout = format!("[{clean},{suppressed},{extra},{duplicate},{escaped}]\n");
    let escaped_path = r#"{"filePath":"cl\u0065an.js","clean":true}"#;
    let expected = format!(
        "[{{\"filePath\":\"clean.js\",\"clean\":true}},{suppressed},{extra},{duplicate},{escaped_path}]\n[2 clean ESLint files omit empty diagnostics and zero counts]\nstderr:\n"
    );
    assert_eq!(
        render(CommandIdentity::Eslint, &stdout, "", 0).unwrap(),
        expected
    );
    assert!(render(CommandIdentity::Eslint, &format!("[{clean},]\n"), "", 0).is_none());
}

#[test]
fn eslint_stylish_preserves_unrecognized_lines_and_diagnostic_text() {
    let stdout = "/src/example.js\n    3:9    warning  Use  both spaces  example-rule\nextra evidence\n✖ 1 problem (0 errors, 1 warning)\n";
    let rendered = render(CommandIdentity::Eslint, stdout, "side evidence\n", 0).unwrap();
    assert!(
        render(
            CommandIdentity::Eslint,
            "    3:9    warning  unrelated output\n",
            "",
            0
        )
        .is_none()
    );
    assert_eq!(
        rendered,
        "/src/example.js\n  3:9 warning  Use  both spaces  example-rule\nextra evidence\n✖ 1 problem (0 errors, 1 warning)\nstderr:\nside evidence\n"
    );
}
