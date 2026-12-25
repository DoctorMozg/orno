//! Conservative projections for complete build transcripts.

use std::collections::HashSet;
use std::fmt::Write as _;

use serde::Deserialize;
use serde::de::IgnoredAny;

use super::{CommandIdentity, write_stderr};

pub(super) fn identify(words: &[&str]) -> Option<CommandIdentity> {
    match words {
        ["docker", "build", args @ ..] | ["docker", "buildx", "build", args @ ..]
            if docker_args(args) =>
        {
            Some(CommandIdentity::DockerBuild)
        },
        ["gradle" | "gradlew" | "./gradlew", args @ ..]
            if build_goals(
                args,
                &["assemble", "build", "check", "clean", "test"],
                &[
                    "--console=plain",
                    "--offline",
                    "--no-daemon",
                    "--stacktrace",
                ],
            ) =>
        {
            Some(CommandIdentity::Gradle)
        },
        ["mvn" | "mvnw" | "./mvnw", args @ ..]
            if build_goals(
                args,
                &[
                    "clean",
                    "compile",
                    "package",
                    "test",
                    "test-compile",
                    "verify",
                ],
                &[
                    "-B",
                    "--batch-mode",
                    "-ntp",
                    "--no-transfer-progress",
                    "-o",
                    "--offline",
                    "-e",
                    "--errors",
                    "-Dstyle.color=never",
                ],
            ) =>
        {
            Some(CommandIdentity::Maven)
        },
        _ => None,
    }
}

fn docker_args(mut args: &[&str]) -> bool {
    let mut progress = false;
    let mut context = false;
    while let Some((&arg, rest)) = args.split_first() {
        args = rest;
        match arg {
            "--progress=plain" | "--progress=rawjson" if !progress => progress = true,
            "--progress" if !progress => match args.split_first() {
                Some((&("plain" | "rawjson"), rest)) => {
                    progress = true;
                    args = rest;
                },
                _ => return false,
            },
            "-f" | "--file" | "-t" | "--tag" => match args.split_first() {
                Some((&value, rest)) if !value.starts_with('-') => args = rest,
                _ => return false,
            },
            "--load" | "--no-cache" | "--pull" => {},
            value if !context && !value.starts_with('-') => context = true,
            _ => return false,
        }
    }
    progress && context
}

fn build_goals(args: &[&str], goals: &[&str], flags: &[&str]) -> bool {
    args.iter().any(|arg| goals.contains(arg))
        && args
            .iter()
            .all(|arg| goals.contains(arg) || flags.contains(arg))
}

pub(super) fn project(
    command: CommandIdentity,
    stdout: &str,
    stderr: &str,
    exit_code: i32,
    out: &mut String,
) -> Option<()> {
    match command {
        CommandIdentity::DockerBuild => {
            let stdout_projection = project_buildkit(stdout);
            let stderr_projection = project_buildkit(stderr);
            if stdout_projection.is_none() && stderr_projection.is_none() {
                return None;
            }
            out.push_str(stdout_projection.as_deref().unwrap_or(stdout));
            write_stderr(out, stderr_projection.as_deref().unwrap_or(stderr));
        },
        CommandIdentity::Gradle => {
            out.push_str(&project_gradle(stdout, stderr, exit_code)?);
            write_stderr(out, stderr);
        },
        CommandIdentity::Maven => {
            out.push_str(&project_maven(stdout, exit_code)?);
            write_stderr(out, stderr);
        },
        _ => return None,
    }
    Some(())
}

fn project_buildkit(text: &str) -> Option<String> {
    project_buildkit_json(text).or_else(|| project_buildkit_plain(text))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct SolveStatus<'a> {
    #[serde(default)]
    vertexes: Vec<IgnoredAny>,
    #[serde(default, borrow)]
    statuses: Vec<Transfer<'a>>,
    #[serde(default)]
    logs: Vec<IgnoredAny>,
    #[serde(default)]
    warnings: Vec<IgnoredAny>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Transfer<'a> {
    id: &'a str,
    vertex: &'a str,
    name: &'a str,
    current: u64,
    #[serde(default)]
    total: u64,
    timestamp: &'a str,
    #[serde(default, rename = "started")]
    _started: Option<&'a str>,
    completed: Option<&'a str>,
}

impl<'a> Transfer<'a> {
    fn key(&self) -> Option<(&'a str, &'a str, &'a str, u64)> {
        if self.id.is_empty()
            || self.vertex.is_empty()
            || self.timestamp.is_empty()
            || self.current > self.total && self.total != 0
            || !matches!(self.name, "downloading" | "extracting" | "transferring")
        {
            return None;
        }
        Some((self.id, self.vertex, self.name, self.total))
    }
}

fn project_buildkit_json(text: &str) -> Option<String> {
    let mut has_vertex = false;
    let mut completed = HashSet::new();
    let mut retained = Vec::new();
    let mut omitted = 0;
    // Each dropped frame must have a later completion for that exact transfer.
    // Frames containing logs or warnings always retain their original JSON bytes.
    for line in text.lines().rev() {
        let frame: SolveStatus<'_> = serde_json::from_str(line).ok()?;
        let is_transfer_only =
            frame.vertexes.is_empty() && frame.logs.is_empty() && frame.warnings.is_empty();
        has_vertex |= !frame.vertexes.is_empty();
        if is_transfer_only
            && let [status] = frame.statuses.as_slice()
            && let Some(key) = status.key()
        {
            if status.completed.is_some_and(|value| !value.is_empty())
                && (status.total == 0 || status.current == status.total)
            {
                completed.insert(key);
            } else if status.completed.is_none() && completed.contains(&key) {
                omitted += 1;
                continue;
            }
        }
        retained.push(line);
    }
    summarize_rows(
        has_vertex,
        retained.into_iter().rev(),
        omitted,
        "BuildKit transfer",
    )
}

fn project_buildkit_plain(text: &str) -> Option<String> {
    let header = text.lines().next()?.strip_prefix("#0 building with ")?;
    if header.is_empty() || !header.contains(" driver") {
        return None;
    }

    let mut completed = HashSet::new();
    let mut retained = Vec::new();
    let mut omitted = 0;
    for line in text.lines().rev() {
        if let Some((key, done)) = plain_transfer(line) {
            if done {
                completed.insert(key);
            } else if completed.contains(&key) {
                omitted += 1;
                continue;
            }
        }
        retained.push(line);
    }
    summarize_rows(
        true,
        retained.into_iter().rev(),
        omitted,
        "BuildKit transfer",
    )
}

fn plain_transfer(line: &str) -> Option<((&str, &str), bool)> {
    let (number, message) = line.strip_prefix('#')?.split_once(' ')?;
    if number.is_empty() || !number.bytes().all(|byte| byte.is_ascii_digit()) {
        return None;
    }
    let (operation, amount) = message.split_once(": ")?;
    if !matches!(
        operation,
        "transferring context" | "transferring dockerfile" | "transferring dockerignore"
    ) {
        return None;
    }
    let (amount, done) = amount
        .strip_suffix(" done")
        .map_or((amount, false), |amount| (amount, true));
    if !["GB", "MB", "kB", "KB", "B"].iter().any(|unit| {
        amount.strip_suffix(unit).is_some_and(|value| {
            let value = value.trim_end_matches(' ');
            !value.is_empty()
                && value.bytes().any(|byte| byte.is_ascii_digit())
                && value
                    .bytes()
                    .all(|byte| byte.is_ascii_digit() || byte == b'.')
        })
    }) {
        return None;
    }
    Some(((number, operation), done))
}

fn project_gradle(stdout: &str, stderr: &str, exit_code: i32) -> Option<String> {
    let summary = if exit_code == 0 {
        "BUILD SUCCESSFUL in "
    } else {
        "BUILD FAILED in "
    };
    let mut footers = stdout
        .lines()
        .chain(stderr.lines())
        .filter(|line| line.starts_with(summary));
    let elapsed = footers.next()?.strip_prefix(summary)?;
    if elapsed.is_empty()
        || !elapsed.split_ascii_whitespace().all(|part| {
            part.strip_suffix("ms")
                .or_else(|| part.strip_suffix('s'))
                .or_else(|| part.strip_suffix('m'))
                .is_some_and(|number| {
                    !number.is_empty() && number.bytes().all(|byte| byte.is_ascii_digit())
                })
        })
        || footers.next().is_some()
    {
        return None;
    }

    let mut omitted = 0;
    let mut retained = Vec::new();
    let mut prologue = true;
    for line in stdout.lines() {
        if prologue && gradle_cached_task(line) {
            omitted += 1;
            continue;
        }
        // Arbitrary task output can look like Gradle progress. Only the
        // initial uninterrupted cache hits qualify, before any active task.
        prologue &= line.is_empty();
        retained.push(line);
    }
    summarize_rows(true, retained, omitted, "cached Gradle task")
}

fn gradle_cached_task(line: &str) -> bool {
    let Some((task, result)) = line
        .strip_prefix("> Task :")
        .and_then(|line| line.split_once(' '))
    else {
        return false;
    };
    !task.is_empty()
        && task
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b':' | b'_' | b'-' | b'.'))
        && matches!(result, "UP-TO-DATE" | "FROM-CACHE")
}

fn project_maven(stdout: &str, exit_code: i32) -> Option<String> {
    let result = if exit_code == 0 {
        "[INFO] BUILD SUCCESS"
    } else {
        "[INFO] BUILD FAILURE"
    };
    let mut lines = stdout.lines();
    let scanning = lines.position(|line| line == "[INFO] Scanning for projects...")?;
    let progress_end = lines.position(|line| {
        line.starts_with("[INFO] --- ")
            || line.starts_with("[ERROR]")
            || line.starts_with("[WARNING]")
            || line.starts_with("[INFO] BUILD ")
    })? + scanning
        + 1;
    if stdout.lines().filter(|line| *line == result).count() != 1 {
        return None;
    }
    let mut retained = Vec::new();
    let mut downloaded = HashSet::new();
    let mut omitted = 0;
    for (index, line) in stdout
        .lines()
        .collect::<Vec<_>>()
        .into_iter()
        .enumerate()
        .rev()
    {
        // After plugins start, build output can contain arbitrary messages,
        // including text identical to Maven's repository progress rows.
        if index <= scanning || index >= progress_end {
            retained.push(line);
            continue;
        }
        if let Some((url, details)) = line
            .strip_prefix("[INFO] Downloaded from central: ")
            .and_then(|line| line.rsplit_once(" ("))
            && details.ends_with(')')
            && central_artifact(url)
        {
            downloaded.insert(url);
        }
        if let Some(url) = line.strip_prefix("[INFO] Downloading from central: ")
            && central_artifact(url)
            && downloaded.remove(url)
        {
            omitted += 1;
            continue;
        }
        retained.push(line);
    }
    summarize_rows(
        true,
        retained.into_iter().rev(),
        omitted,
        "Maven download start",
    )
}

fn central_artifact(url: &str) -> bool {
    url.strip_prefix("https://repo.maven.apache.org/maven2/")
        .is_some_and(|path| !path.is_empty() && !path.chars().any(char::is_whitespace))
}

fn summarize_rows<'a>(
    recognized: bool,
    rows: impl IntoIterator<Item = &'a str>,
    omitted: usize,
    label: &str,
) -> Option<String> {
    if !recognized || omitted == 0 {
        return None;
    }
    let mut output = String::new();
    for row in rows {
        writeln!(output, "{row}").ok()?;
    }
    writeln!(output, "[{omitted} {label} rows omitted]").ok()?;
    Some(output)
}

#[cfg(test)]
mod tests;
