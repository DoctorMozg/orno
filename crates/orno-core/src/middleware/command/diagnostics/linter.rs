//! JSON and stylish-text projections for Ruff and `ESLint` diagnostics.

use std::fmt::Write;

use serde::Deserialize;
use serde_json::{Value, value::RawValue};

use super::decimal;

#[derive(Clone, Copy)]
pub(super) enum JsonLinter {
    Ruff,
    Eslint,
}

pub(super) fn project_json(text: &str, linter: JsonLinter, out: &mut String) -> Option<()> {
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

pub(super) fn project_eslint_text(text: &str, out: &mut String) -> Option<()> {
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
