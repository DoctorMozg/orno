//! Projections for compiler and linter output in recognized reporting modes.

mod linter;

use std::fmt::Write;

use super::{CommandIdentity, write_stderr};
use linter::{JsonLinter, project_eslint_text, project_json};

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

#[cfg(test)]
mod tests;
