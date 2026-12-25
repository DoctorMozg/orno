//! Projection for complete `pytest` test transcripts.

use std::fmt::Write as _;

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

pub(super) fn project_pytest(stdout: &str, exit_code: i32, out: &mut String) -> Option<()> {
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
