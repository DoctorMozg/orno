//! Cargo test output and its capture-time progress recognizer.

use std::collections::BTreeSet;
use std::fmt::Write as _;

use super::{CommandIdentity, StreamLines, count, literal_byte, number};

pub(super) fn identify(words: &[&str]) -> Option<CommandIdentity> {
    let ["cargo", "test", args @ ..] = words else {
        return None;
    };
    let mut words = args.iter().copied();
    let mut filter = false;
    while let Some(arg) = words.next() {
        match arg {
            "--locked"
            | "--offline"
            | "--frozen"
            | "--workspace"
            | "--all-features"
            | "--no-default-features"
            | "--lib"
            | "--bins"
            | "--tests"
            | "--doc" => {},
            "-p" | "--package" | "--test" | "--bin" | "--features" => {
                let value = words.next()?;
                if value.starts_with('-') || !value.bytes().all(literal_byte) {
                    return None;
                }
            },
            _ if !filter
                && !arg.starts_with('-')
                && arg
                    .split("::")
                    .all(|part| !part.is_empty() && part.bytes().all(literal_byte)) =>
            {
                filter = true;
            },
            _ => return None,
        }
    }
    Some(CommandIdentity::CargoTest)
}

pub(super) fn project(
    stdout: &StreamLines<'_>,
    stderr: &StreamLines<'_>,
    exit_code: i32,
    out: &mut String,
) -> Option<()> {
    if !matches!(exit_code, 0 | 101) {
        return None;
    }
    project_stdout(stdout, exit_code, stdout.has_gap, out)?;
    out.push_str("stderr:\n");
    project_stderr(stderr, exit_code, stderr.has_gap, out)
}

#[derive(Default)]
struct CargoRun<'a> {
    expected: usize,
    passed: usize,
    ignored: usize,
    failed: BTreeSet<&'a str>,
    locations: BTreeSet<&'a str>,
    in_failures: bool,
}

impl<'a> CargoRun<'a> {
    fn line(&mut self, line: &'a str, out: &mut String) -> Option<()> {
        if line == "failures:" {
            self.in_failures = true;
        }
        if self.in_failures {
            // libtest prints assertion text on the same pipe as panic traces.
            // Even a complete short trace can be part of an assertion.
            if let Some(name) = panic_with_location(line) {
                self.locations.insert(name);
            }
        } else {
            let (test, outcome) = line.strip_prefix("test ")?.rsplit_once(" ... ")?;
            if test.trim().is_empty() {
                return None;
            }
            match outcome {
                "ok" => {
                    self.passed += 1;
                    return Some(());
                },
                "ignored" => self.ignored += 1,
                "FAILED" if self.failed.insert(test) => {},
                _ => return None,
            }
        }
        let _ = writeln!(out, "{line}");
        Some(())
    }

    fn finish(&self, summary: &str, has_gap: bool) -> Option<usize> {
        let (label, counts) = summary.split_once(". ")?;
        let mut fields = counts.split("; ");
        let passed = count(fields.next()?, " passed")?;
        let failed = count(fields.next()?, " failed")?;
        let ignored = count(fields.next()?, " ignored")?;
        let measured = count(fields.next()?, " measured")?;
        count(fields.next()?, " filtered out")?;
        let remaining = fields
            .next()?
            .strip_prefix("finished in ")?
            .strip_suffix('s')?;
        let (seconds, fraction) = remaining.split_once('.')?;
        number(seconds)?;
        number(fraction)?;
        if fields.next().is_some()
            || label != if failed == 0 { "ok" } else { "FAILED" }
            || passed
                .checked_add(failed)?
                .checked_add(ignored)?
                .checked_add(measured)?
                != self.expected
            || failed != self.failed.len()
            || measured != 0
            || ignored != self.ignored
            || if has_gap {
                self.passed > passed
            } else {
                self.passed != passed
            }
            || (has_gap && !self.failed.is_subset(&self.locations))
        {
            return None;
        }
        Some(failed)
    }
}

fn panic_with_location(line: &str) -> Option<&str> {
    let (name, message) = line.strip_prefix("thread '")?.split_once('\'')?;
    let (_, location) = message.split_once(" panicked at ")?;
    let (path_and_line, column) = location.trim_end_matches(':').rsplit_once(':')?;
    let (path, line) = path_and_line.rsplit_once(':')?;
    (!path.is_empty() && number(line)? > 0 && number(column)? > 0).then_some(name)
}

fn project_stdout(
    lines: &StreamLines<'_>,
    exit_code: i32,
    has_gap: bool,
    out: &mut String,
) -> Option<()> {
    let mut run: Option<CargoRun<'_>> = None;
    let mut suites = 0;
    let mut omitted_rows = 0;
    let mut failed = 0;
    let head_lines = if has_gap {
        lines.head.lines().count()
    } else {
        usize::MAX
    };
    if has_gap && lines.tail.is_empty() {
        return None;
    }
    for (index, line) in lines.iter().enumerate() {
        if index == head_lines
            && !run.as_ref().is_some_and(|current| {
                current.passed > 0 && current.failed.is_empty() && !current.in_failures
            })
        {
            return None;
        }
        if line.is_empty() && !run.as_ref().is_some_and(|current| current.in_failures) {
            continue;
        }
        if failed > 0 {
            // Cargo exits after the failing test target in supported modes.
            return None;
        }
        if let Some(summary) = line.strip_prefix("test result: ") {
            let current = run.take()?;
            failed = current.finish(summary, has_gap)?;
            omitted_rows += current.passed;
            suites += 1;
            let _ = writeln!(out, "{line}");
        } else if let Some(current) = &mut run {
            current.line(line, out)?;
        } else {
            let expected = line
                .strip_prefix("running ")?
                .strip_suffix(" test")
                .or_else(|| line.strip_prefix("running ")?.strip_suffix(" tests"))?;
            run = Some(CargoRun {
                expected: number(expected)?,
                ..CargoRun::default()
            });
            let _ = writeln!(out, "{line}");
        }
    }
    if run.is_some()
        || suites == 0
        || (has_gap && suites != 1)
        || (failed > 0) != (exit_code == 101)
    {
        return None;
    }
    if omitted_rows > 0 {
        let _ = writeln!(out, "[{omitted_rows} passing test rows omitted]");
    }
    Some(())
}

fn project_stderr(
    lines: &StreamLines<'_>,
    code: i32,
    has_gap: bool,
    out: &mut String,
) -> Option<()> {
    if has_gap
        && (!lines.head.lines().all(is_compile_progress)
            || !lines.tail.lines().any(|line| {
                if code == 101 {
                    line.starts_with("error: test failed")
                } else {
                    line.starts_with("    Finished ") || line.starts_with("     Running ")
                }
            }))
    {
        return None;
    }
    let mut in_compile_progress = has_gap || code == 0;
    let mut omitted = 0;
    for line in lines.iter() {
        if in_compile_progress && is_compile_progress(line) {
            omitted += 1;
            continue;
        }
        in_compile_progress = false;
        // Cargo and its test runner share stderr. Even the first Finished and
        // Running rows may be test evidence and must count toward the cap.
        let _ = writeln!(out, "{line}");
    }
    if omitted > 0 {
        let _ = writeln!(out, "[{omitted} compilation progress rows omitted]");
    }
    Some(())
}

pub(crate) fn is_compile_progress(line: &str) -> bool {
    line.strip_prefix("   Compiling ")
        .and_then(|row| row.split_once(" v"))
        .is_some_and(|(name, version)| {
            !name.is_empty()
                && name.bytes().all(literal_byte)
                && version.starts_with(|ch: char| ch.is_ascii_digit())
                && version.bytes().all(literal_byte)
        })
}
