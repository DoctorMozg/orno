//! Git diff and status projections.

use std::fmt::Write as _;
use std::iter::Peekable;

use super::{CommandIdentity, count, literal_byte, number, write_stderr};

pub(super) fn identify(words: &[&str]) -> Option<CommandIdentity> {
    match words {
        ["git", "diff", options @ ..] if diff_options(options) => Some(CommandIdentity::GitDiff),
        ["git", "status"] => Some(CommandIdentity::GitStatus),
        [
            "git",
            "status",
            "--short" | "-s" | "--porcelain" | "--porcelain=v1",
        ] => Some(CommandIdentity::GitStatusShort),
        _ => None,
    }
}

fn diff_options(options: &[&str]) -> bool {
    let options = match options {
        ["--cached" | "--staged" | "--no-color", remaining @ ..] => remaining,
        _ => options,
    };
    match options {
        [] => true,
        ["--", first, rest @ ..] => std::iter::once(first)
            .chain(rest)
            .all(|path| !path.starts_with('-') && path.bytes().all(literal_byte)),
        _ => false,
    }
}

pub(super) fn project(
    command: CommandIdentity,
    stdout: &str,
    stderr: &str,
    exit_code: i32,
    out: &mut String,
) -> Option<()> {
    if exit_code != 0 || !stderr.is_empty() {
        return None;
    }
    match command {
        CommandIdentity::GitDiff => project_diff(stdout.lines(), out)?,
        CommandIdentity::GitStatus => project_status(stdout.lines(), out)?,
        CommandIdentity::GitStatusShort => project_short_status(stdout.lines(), out)?,
        _ => return None,
    }
    write_stderr(out, stderr);
    Some(())
}

fn project_short_status<'a>(lines: impl Iterator<Item = &'a str>, out: &mut String) -> Option<()> {
    let mut previous = "";
    let mut entries = 0;
    for line in lines {
        let status = line.get(..2)?;
        let path = line.get(2..)?.strip_prefix(' ')?;
        let known = status.bytes().all(|b| b" MTADRCU".contains(&b)) && status != "  ";
        if path.is_empty() || (!known && !matches!(status, "??" | "!!")) {
            return None;
        }
        if status != previous {
            let _ = writeln!(out, "XY [{status}]");
            previous = status;
        }
        let _ = writeln!(out, " {path}");
        entries += 1;
    }
    let _ = writeln!(out, "[{entries} status entries]");
    Some(())
}

fn project_status<'a>(mut lines: impl Iterator<Item = &'a str>, out: &mut String) -> Option<()> {
    let branch = lines.next()?;
    if !branch.starts_with("On branch ") && !branch.starts_with("HEAD detached ") {
        return None;
    }
    let _ = writeln!(out, "{branch}");
    let mut omitted = 0;
    let mut recognized = false;
    let mut untracked = false;
    for line in lines {
        match line {
            "Changes to be committed:"
            | "Changes not staged for commit:"
            | "Unmerged paths:"
            | "Untracked files:"
            | "nothing to commit, working tree clean" => {
                recognized = true;
                untracked = line == "Untracked files:";
            },
            "" => continue,
            _ if status_advice(line) => {
                omitted += 1;
                continue;
            },
            _ if line.starts_with("Your branch ")
                || line.starts_with("and have ")
                || line.starts_with("no changes added to commit")
                || line.starts_with("nothing added to commit")
                || (recognized && line.starts_with('\t') && (untracked || line.contains(':'))) => {
            },
            _ => return None,
        }
        let _ = writeln!(out, "{line}");
    }
    if !recognized {
        return None;
    }
    if omitted > 0 {
        let _ = writeln!(out, "[{omitted} status advice lines omitted]");
    }
    Some(())
}

fn status_advice(line: &str) -> bool {
    line.starts_with("  (use \"git ")
        && line.ends_with(')')
        && [
            " to unstage)",
            " to update what will be committed)",
            " to discard changes in working directory)",
            " to include in what will be committed)",
            " to publish your local commits)",
        ]
        .iter()
        .any(|suffix| line.ends_with(suffix))
}

fn project_diff<'a>(lines: impl Iterator<Item = &'a str>, out: &mut String) -> Option<()> {
    let mut lines = lines.peekable();
    while let Some(file) = lines.next() {
        file.strip_prefix("diff --git ")?.split_once(' ')?;
        let _ = writeln!(out, "{file}");
        let complete_without_hunks = project_diff_metadata(&mut lines, out)?;
        if lines.peek().is_some_and(|line| line.starts_with("--- ")) {
            let old = lines.next()?;
            let new = lines.next()?.strip_prefix("+++ ")?;
            if old == "--- "
                || new.is_empty()
                || !lines.peek().is_some_and(|line| line.starts_with("@@ "))
            {
                return None;
            }
            let _ = writeln!(out, "{old}\n+++ {new}");
        } else {
            if !complete_without_hunks {
                return None;
            }
            continue;
        }
        while let Some(hunk) = lines.next_if(|line| line.starts_with("@@ ")) {
            let _ = writeln!(out, "{hunk}");
            project_hunk(hunk, &mut lines, out)?;
        }
    }
    Some(())
}

fn project_diff_metadata<'a>(
    lines: &mut Peekable<impl Iterator<Item = &'a str>>,
    out: &mut String,
) -> Option<bool> {
    let old_mode = diff_header(lines, out, "old mode ");
    let new_mode = diff_header(lines, out, "new mode ");
    let added = diff_header(lines, out, "new file mode ");
    let deleted = diff_header(lines, out, "deleted file mode ");
    if old_mode.is_some() != new_mode.is_some()
        || [old_mode, added, deleted].iter().flatten().count() > 1
        || [old_mode, new_mode, added, deleted]
            .iter()
            .flatten()
            .any(|mode| mode.len() != 6 || !mode.bytes().all(|b| matches!(b, b'0'..=b'7')))
    {
        return None;
    }
    let similarity = if let Some(similarity) = diff_header(lines, out, "similarity index ") {
        let similarity = count(similarity, "%")?;
        let from = diff_header(lines, out, "rename from ")?;
        let to = diff_header(lines, out, "rename to ")?;
        if similarity > 100
            || from.is_empty()
            || to.is_empty()
            || added.is_some()
            || deleted.is_some()
        {
            return None;
        }
        Some(similarity)
    } else {
        None
    };
    let index = if let Some(index) = diff_header(lines, out, "index ") {
        let (old, new) = index.split_ascii_whitespace().next()?.split_once("..")?;
        if [old, new]
            .iter()
            .any(|hash| hash.len() < 4 || !hash.bytes().all(|b| b.is_ascii_hexdigit()))
        {
            return None;
        }
        Some((old, new))
    } else {
        None
    };
    // Without hunks, only mode changes, exact renames and empty
    // additions/deletions describe complete file sections.
    Some(match index {
        None => similarity == Some(100) || (similarity.is_none() && old_mode.is_some()),
        Some((old, new)) if added.is_some() => empty_file_change(old, new),
        Some((old, new)) if deleted.is_some() => empty_file_change(new, old),
        Some(_) => false,
    })
}

fn diff_header<'a>(
    lines: &mut Peekable<impl Iterator<Item = &'a str>>,
    out: &mut String,
    prefix: &str,
) -> Option<&'a str> {
    let line = lines.next_if(|line| line.starts_with(prefix))?;
    let _ = writeln!(out, "{line}");
    line.strip_prefix(prefix)
}

fn empty_file_change(missing: &str, blob: &str) -> bool {
    missing.bytes().all(|b| b == b'0')
        && [
            "e69de29bb2d1d6434b8b29ae775ad8c2e48c5391",
            "473a0f4c3be8a93681a267e3b1e9a7dcda1185436fe141f7749120a303721813",
        ]
        .iter()
        .any(|empty_blob| empty_blob.starts_with(blob))
}

fn project_hunk<'a>(
    hunk: &str,
    lines: &mut Peekable<impl Iterator<Item = &'a str>>,
    out: &mut String,
) -> Option<()> {
    let (mut old, mut new) = hunk_counts(hunk)?;
    let mut context = 0;
    while old > 0 || new > 0 {
        let line = lines.next()?;
        match line.as_bytes().first()? {
            b' ' => {
                old = old.checked_sub(1)?;
                new = new.checked_sub(1)?;
                context += 1;
            },
            b'-' | b'+' => {
                flush_context(out, &mut context);
                if line.starts_with('-') {
                    old = old.checked_sub(1)?;
                } else {
                    new = new.checked_sub(1)?;
                }
                let _ = writeln!(out, "{line}");
            },
            _ => return None,
        }
        if let Some(marker) = lines.next_if_eq(&"\\ No newline at end of file") {
            flush_context(out, &mut context);
            let _ = writeln!(out, "{marker}");
        }
    }
    flush_context(out, &mut context);
    Some(())
}

fn flush_context(out: &mut String, context: &mut usize) {
    if *context > 0 {
        let _ = writeln!(out, "[{context} context lines omitted]");
        *context = 0;
    }
}

fn hunk_counts(header: &str) -> Option<(usize, usize)> {
    let (ranges, context) = header.strip_prefix("@@ -")?.split_once(" @@")?;
    if !context.is_empty() && !context.starts_with(' ') {
        return None;
    }
    let (old, new) = ranges.split_once(" +")?;
    Some((hunk_count(old)?, hunk_count(new)?))
}

fn hunk_count(range: &str) -> Option<usize> {
    if let Some((start, count)) = range.split_once(',') {
        number(start)?;
        number(count)
    } else {
        number(range)?;
        Some(1)
    }
}
