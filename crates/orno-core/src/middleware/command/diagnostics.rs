//! Projections for compiler and linter output in recognized reporting modes.

use std::fmt::Write;

use serde::Deserialize;
use serde_json::{Value, value::RawValue};

use super::{CommandIdentity, write_stderr};

pub(super) fn identify(words: &[&str]) -> Option<CommandIdentity> {
    match words {
        ["cargo", "check", args @ ..] if cargo_args(args, false) => {
            Some(CommandIdentity::CargoCheck)
        },
        ["cargo", "clippy", args @ ..] if cargo_args(args, true) => {
            Some(CommandIdentity::CargoClippy)
        },
        ["tsc", args @ ..] if tsc_args(args) => Some(CommandIdentity::TypeScript),
        ["ruff", "check", args @ ..] if linter_args(args, true) => Some(CommandIdentity::Ruff),
        ["eslint", args @ ..] if linter_args(args, false) => Some(CommandIdentity::Eslint),
        _ => None,
    }
}

fn cargo_args(args: &[&str], clippy: bool) -> bool {
    let mut args = args.iter().copied();
    while let Some(arg) = args.next() {
        match arg {
            "--" if clippy => return lint_levels(args),
            "--locked"
            | "--offline"
            | "--frozen"
            | "--workspace"
            | "--all-targets"
            | "--all-features"
            | "--no-default-features"
            | "--lib"
            | "--bins"
            | "--tests"
            | "--examples"
            | "--benches"
            | "--release"
            | "--color=never"
            | "--message-format=human" => {},
            "-p" | "--package" | "--features" | "--manifest-path" | "--target" | "--bin"
            | "--test" | "--example" | "--bench"
                if args.next().is_some_and(positional) => {},
            "--color" if args.next() == Some("never") => {},
            "--message-format" if args.next() == Some("human") => {},
            _ => return false,
        }
    }
    true
}

fn lint_levels<'a>(mut args: impl Iterator<Item = &'a str>) -> bool {
    while let Some(arg) = args.next() {
        if !matches!(arg, "-A" | "-W" | "-D" | "-F") || !args.next().is_some_and(positional) {
            return false;
        }
    }
    true
}

fn tsc_args(args: &[&str]) -> bool {
    let mut args = args.iter().copied();
    let mut no_emit = false;
    while let Some(arg) = args.next() {
        match arg {
            "--noEmit" => no_emit = true,
            "--pretty" if args.next() == Some("false") => {},
            "-p" | "--project" if args.next().is_some_and(positional) => {},
            "--incremental" | "--strict" | "--skipLibCheck" => {},
            "false" | "true" => return false,
            arg if positional(arg) => {},
            _ => return false,
        }
    }
    no_emit
}

fn linter_args(args: &[&str], ruff: bool) -> bool {
    let mut args = args.iter().copied();
    while let Some(arg) = args.next() {
        match arg {
            "--isolated" | "--no-cache" if ruff => {},
            "--output-format" if ruff && args.next().is_some_and(ruff_format) => {},
            arg if ruff
                && arg
                    .strip_prefix("--output-format=")
                    .is_some_and(ruff_format) => {},
            "--no-color" | "--no-cache" if !ruff => {},
            "-f" | "--format" if !ruff && args.next().is_some_and(eslint_format) => {},
            arg if !ruff && arg.strip_prefix("--format=").is_some_and(eslint_format) => {},
            arg if positional(arg) => {},
            _ => return false,
        }
    }
    true
}

fn positional(word: &str) -> bool {
    !word.is_empty() && !word.starts_with('-') && !word.contains('=')
}

fn ruff_format(value: &str) -> bool {
    matches!(value, "full" | "concise" | "json")
}

fn eslint_format(value: &str) -> bool {
    matches!(value, "stylish" | "json")
}

pub(super) fn project(
    command: CommandIdentity,
    stdout: &str,
    stderr: &str,
    exit_code: i32,
    out: &mut String,
) -> Option<()> {
    match command {
        CommandIdentity::CargoCheck | CommandIdentity::CargoClippy => {
            return project_cargo(stdout, stderr, exit_code, out);
        },
        CommandIdentity::TypeScript if matches!(exit_code, 1 | 2) => {
            project_records(stdout, tsc_header, out)?;
        },
        CommandIdentity::Ruff if exit_code == 1 => {
            if stdout.trim_start().starts_with('[') {
                project_json(stdout, JsonLinter::Ruff, out)?;
            } else {
                project_records(stdout, ruff_header, out)?;
            }
        },
        CommandIdentity::Eslint if matches!(exit_code, 0 | 1) => {
            if stdout.trim_start().starts_with('[') {
                project_json(stdout, JsonLinter::Eslint, out)?;
            } else {
                project_eslint_text(stdout, out)?;
            }
        },
        _ => return None,
    }
    write_stderr(out, stderr);
    Some(())
}

fn project_cargo(stdout: &str, stderr: &str, code: i32, out: &mut String) -> Option<()> {
    if !stdout.is_empty() {
        return None;
    }
    let last = stderr.lines().last()?;
    if !match code {
        0 => last.starts_with("    Finished `") && last.contains("in "),
        101 => last.starts_with("error: could not compile `"),
        _ => false,
    } {
        return None;
    }
    let progress_bytes = stderr
        .split_inclusive('\n')
        .take_while(|row| cargo_progress(row.trim_end_matches('\n')))
        .map(str::len)
        .sum::<usize>();
    if progress_bytes == 0 {
        return None;
    }
    let omitted = stderr[..progress_bytes].lines().count();
    let _ = writeln!(out, "stderr:\n[{omitted} compiler progress rows omitted]");
    out.push_str(&stderr[progress_bytes..]);
    Some(())
}

fn cargo_progress(row: &str) -> bool {
    let Some(package) = row
        .strip_prefix("    Checking ")
        .or_else(|| row.strip_prefix("   Compiling "))
    else {
        return false;
    };
    let identity = match package.split_once(" (") {
        Some((identity, path)) if path.starts_with('/') && path.ends_with(')') => identity,
        Some(_) => return false,
        None => package,
    };
    let Some((name, version)) = identity.split_once(" v") else {
        return false;
    };
    !name.is_empty()
        && name
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'-'))
        && version.starts_with(|ch: char| ch.is_ascii_digit())
        && version
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'.' | b'-' | b'+'))
}

fn tsc_header(line: &str) -> bool {
    if line.starts_with(char::is_whitespace) {
        return false;
    }
    if let Some(message) = line.strip_prefix("error TS") {
        return tsc_code(message);
    }
    let Some((location, message)) = line.rsplit_once("): error TS") else {
        return false;
    };
    let Some((file, coordinates)) = location.rsplit_once('(') else {
        return false;
    };
    let Some((row, column)) = coordinates.split_once(',') else {
        return false;
    };
    !file.trim().is_empty() && decimal(row) && decimal(column) && tsc_code(message)
}

fn tsc_code(message: &str) -> bool {
    message
        .split_once(": ")
        .is_some_and(|(code, text)| decimal(code) && !text.is_empty())
}

fn ruff_header(line: &str) -> bool {
    let code = if let Some((location, message)) = line.split_once(": ") {
        // The concise formatter prefixes the code with a filename and source span.
        match location
            .rsplit_once(':')
            .and_then(|(path, column)| path.rsplit_once(':').map(|(file, row)| (file, row, column)))
        {
            Some((file, row, column)) if !file.is_empty() && decimal(row) && decimal(column) => {
                message
            },
            _ => line,
        }
    } else {
        line
    };
    let Some((code, message)) = code.split_once(' ') else {
        return false;
    };
    let letter_count = code.bytes().take_while(u8::is_ascii_uppercase).count();
    letter_count > 0 && decimal(&code[letter_count..]) && !message.is_empty()
}

fn decimal(value: &str) -> bool {
    !value.is_empty() && value.bytes().all(|byte| byte.is_ascii_digit())
}

fn project_records(text: &str, is_header: impl Fn(&str) -> bool, out: &mut String) -> Option<()> {
    if !is_header(text.lines().next()?) {
        return None;
    }
    let mut offset = 0;
    let mut start = 0;
    let mut previous = "";
    let mut repetitions = 0;
    let mut removed = 0;
    for line in text.split_inclusive('\n') {
        if offset != 0 && is_header(line.trim_end_matches('\n')) {
            push_record(
                &text[start..offset],
                &mut previous,
                &mut repetitions,
                &mut removed,
                out,
            );
            start = offset;
        }
        offset += line.len();
    }
    push_record(
        &text[start..],
        &mut previous,
        &mut repetitions,
        &mut removed,
        out,
    );
    flush_repetitions(repetitions, out);
    (removed > 0).then_some(())
}

fn push_record<'a>(
    record: &'a str,
    previous: &mut &'a str,
    repetitions: &mut usize,
    removed: &mut usize,
    out: &mut String,
) {
    if record == *previous {
        *repetitions += 1;
        *removed += 1;
    } else {
        flush_repetitions(*repetitions, out);
        out.push_str(record);
        *previous = record;
        *repetitions = 0;
    }
}

fn flush_repetitions(repetitions: usize, out: &mut String) {
    if repetitions > 0 {
        let _ = writeln!(out, "[{repetitions} identical diagnostic blocks omitted]");
    }
}

#[derive(Clone, Copy)]
enum JsonLinter {
    Ruff,
    Eslint,
}

fn project_json(text: &str, linter: JsonLinter, out: &mut String) -> Option<()> {
    let entries = serde_json::from_str::<Vec<&RawValue>>(text).ok()?;
    if entries.is_empty() {
        return None;
    }
    let mut clean_files = 0;
    out.push('[');
    for (index, raw) in entries.into_iter().enumerate() {
        if index > 0 {
            out.push(',');
        }
        let raw = raw.get();
        let entry = serde_json::from_str::<Value>(raw).ok()?;
        match linter {
            JsonLinter::Ruff => {
                entry.get("filename")?.as_str()?;
                entry.get("message")?.as_str()?;
                entry.get("location")?.as_object()?;
                write_compact_json(raw, out);
            },
            JsonLinter::Eslint => {
                if entry.get("filePath")?.as_str()?.is_empty() {
                    return None;
                }
                if entry.get("messages")?.as_array()?.is_empty()
                    && let Ok(clean) = serde_json::from_str::<CleanEslintFile<'_>>(raw)
                    && clean.has_no_diagnostics()
                {
                    // Preserve the filename's JSON spelling so previously escaped data is unchanged.
                    let path = clean.file_path.get();
                    let _ = write!(out, "{{\"filePath\":{path},\"clean\":true}}");
                    clean_files += 1;
                } else {
                    write_compact_json(raw, out);
                }
            },
        }
    }
    out.push_str("]\n");
    if clean_files > 0 {
        let _ = writeln!(
            out,
            "[{clean_files} clean ESLint files omit empty diagnostics and zero counts]"
        );
    }
    Some(())
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct CleanEslintFile<'a> {
    #[serde(borrow)]
    file_path: &'a RawValue,
    messages: Vec<Value>,
    error_count: usize,
    warning_count: usize,
    fixable_error_count: usize,
    fixable_warning_count: usize,
    #[serde(default)]
    fatal_error_count: usize,
    #[serde(default)]
    suppressed_messages: Vec<Value>,
    #[serde(default)]
    used_deprecated_rules: Vec<Value>,
}

impl CleanEslintFile<'_> {
    fn has_no_diagnostics(&self) -> bool {
        self.messages.is_empty()
            && self.error_count == 0
            && self.warning_count == 0
            && self.fixable_error_count == 0
            && self.fixable_warning_count == 0
            && self.fatal_error_count == 0
            && self.suppressed_messages.is_empty()
            && self.used_deprecated_rules.is_empty()
    }
}

fn write_compact_json(text: &str, out: &mut String) {
    // Preserve original scalars, string escapes, object order and duplicate keys.
    let mut in_string = false;
    let mut escaped = false;
    for ch in text.chars() {
        if in_string {
            out.push(ch);
            if escaped {
                escaped = false;
            } else if ch == '\\' {
                escaped = true;
            } else if ch == '"' {
                in_string = false;
            }
        } else if !matches!(ch, ' ' | '\n' | '\r' | '\t') {
            out.push(ch);
            in_string = ch == '"';
        }
    }
}

fn project_eslint_text(text: &str, out: &mut String) -> Option<()> {
    if !text.lines().any(eslint_summary) {
        return None;
    }
    let mut aligned_rows = 0;
    for line in text.lines() {
        if let Some((location, message)) = eslint_row(line) {
            let _ = writeln!(out, "  {location} {message}");
            aligned_rows += 1;
        } else {
            let _ = writeln!(out, "{line}");
        }
    }
    (aligned_rows > 0).then_some(())
}

fn eslint_summary(line: &str) -> bool {
    let Some((count, rest)) = line
        .strip_prefix("✖ ")
        .and_then(|summary| summary.split_once(' '))
    else {
        return false;
    };
    decimal(count)
        && (rest.starts_with("problem (") || rest.starts_with("problems ("))
        && rest.ends_with(')')
}

fn eslint_row(line: &str) -> Option<(&str, &str)> {
    let (location, message) = line
        .strip_prefix("  ")?
        .trim_start_matches(' ')
        .split_once("  ")?;
    let (row, column) = location.split_once(':')?;
    let message = message.trim_start_matches(' ');
    if decimal(row)
        && decimal(column)
        && (message.starts_with("error  ") || message.starts_with("warning  "))
    {
        Some((location, message))
    } else {
        None
    }
}

#[cfg(test)]
mod tests {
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
}
