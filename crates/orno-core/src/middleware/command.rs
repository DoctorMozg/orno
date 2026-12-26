//! Model-facing command projection settings.

use std::borrow::Cow;
use std::fmt::Write as _;

use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

mod build;
mod cargo;
mod diagnostics;
mod git;
mod infrastructure;
mod test;

pub(crate) use cargo::is_compile_progress;

/// Opt in to projection for supported commands.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct CommandFilterSettings {}

/// A literal invocation in a supported output mode.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub(crate) enum CommandIdentity {
    CargoTest,
    GitDiff,
    GitStatus,
    GitStatusShort,
    Pytest,
    Vitest,
    Jest,
    GoTest,
    TestScript,
    CargoCheck,
    CargoClippy,
    TypeScript,
    Ruff,
    Eslint,
    DockerBuild,
    Gradle,
    Maven,
    KubernetesEvents,
    TerraformPlan,
}

impl CommandIdentity {
    /// Identify a single unquoted command with an allowlisted argument shape.
    #[must_use]
    pub(crate) fn identify(script: &str) -> Option<Self> {
        // Only space and tab are shell separators here. A newline could
        // terminate one simple command and introduce a second command.
        if !script
            .bytes()
            .all(|b| literal_byte(b) || matches!(b, b' ' | b'\t' | b'=' | b':'))
        {
            return None;
        }
        let words: Vec<_> = script.split_ascii_whitespace().collect();
        cargo::identify(&words)
            .or_else(|| git::identify(&words))
            .or_else(|| test::identify(&words))
            .or_else(|| diagnostics::identify(&words))
            .or_else(|| build::identify(&words))
            .or_else(|| infrastructure::identify(&words))
    }
}

fn literal_byte(b: u8) -> bool {
    b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-' | b'.' | b'/' | b',')
}

/// The process outcome, independently of any text written to either pipe.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub(crate) enum Termination {
    Exit(i32),
    Signal(i32),
    Unknown,
}

/// A byte-exact view of one captured pipe.
#[derive(Debug)]
pub(crate) struct CapturedOutput<'a> {
    pub head: &'a [u8],
    pub tail: &'a [u8],
    /// Byte range of the gap between the retained head and tail.
    pub omitted: std::ops::Range<usize>,
    /// Number of bytes read, including the gap.
    pub observed_bytes: usize,
    /// Whether the reader had a trustworthy end of stream.
    pub reached_eof: bool,
}

impl<'a> CapturedOutput<'a> {
    fn lines(&self) -> Option<StreamLines<'a>> {
        if !self.reached_eof
            || self.omitted.start != self.head.len()
            || self.omitted.start > self.omitted.end
            || self.omitted.end.checked_add(self.tail.len())? != self.observed_bytes
        {
            return None;
        }
        let head = std::str::from_utf8(self.head).ok()?;
        let tail = std::str::from_utf8(self.tail).ok()?;
        if head
            .chars()
            .chain(tail.chars())
            .any(|c| c.is_control() && c != '\n' && c != '\t')
        {
            return None;
        }
        if self.omitted.is_empty() {
            let text = if tail.is_empty() {
                Cow::Borrowed(head)
            } else {
                Cow::Owned([head, tail].concat())
            };
            if !text.is_empty() && !text.ends_with('\n') {
                return None;
            }
            return Some(StreamLines {
                head: text,
                tail: "",
                has_gap: false,
            });
        }
        if !tail.ends_with('\n') {
            return None;
        }
        // The two partial boundary lines cannot establish output structure.
        // The tail can begin mid-line even if the retained prefix ends in LF.
        let (head, _) = head.rsplit_once('\n')?;
        let (_, tail) = tail.split_once('\n')?;
        Some(StreamLines {
            head: Cow::Borrowed(head),
            tail,
            has_gap: true,
        })
    }

    fn write_gap(&self, out: &mut String, stream: &str) {
        if !self.omitted.is_empty() {
            let _ = writeln!(
                out,
                "[{stream} omitted bytes {}..{} of {} (partial boundary lines excluded)]",
                self.omitted.start, self.omitted.end, self.observed_bytes,
            );
        }
    }
}

struct StreamLines<'a> {
    head: Cow<'a, str>,
    tail: &'a str,
    has_gap: bool,
}

impl StreamLines<'_> {
    fn iter(&self) -> impl Iterator<Item = &str> + Clone {
        self.head.lines().chain(self.tail.lines())
    }
}

/// Render compatible output when the recovered evidence fits `model_cap`
/// (in UTF-8 bytes) and saves space over the bounded prefix rendering.
/// A Cargo stderr gap requires evidence from the opt-in pipe reader.
#[cfg(test)]
#[must_use]
fn project(
    command: CommandIdentity,
    stdout: &CapturedOutput<'_>,
    stderr: &CapturedOutput<'_>,
    termination: Termination,
    model_cap: usize,
) -> Option<String> {
    project_with_stderr_progress(
        command,
        stdout,
        ProjectionStderr {
            capture: stderr,
            progress_end: None,
        },
        termination,
        model_cap,
    )
}

#[derive(Clone, Copy)]
pub(crate) struct ProjectionStderr<'a> {
    pub capture: &'a CapturedOutput<'a>,
    pub progress_end: Option<usize>,
}

pub(crate) fn project_with_stderr_progress(
    command: CommandIdentity,
    stdout: &CapturedOutput<'_>,
    stderr: ProjectionStderr<'_>,
    termination: Termination,
    model_cap: usize,
) -> Option<String> {
    let ProjectionStderr {
        capture: stderr,
        progress_end,
    } = stderr;
    let Termination::Exit(code) = termination else {
        return None;
    };
    let stdout_lines = stdout.lines()?;
    let stderr_lines = stderr.lines()?;
    let mut rendered = format!("exit_code: {code}\n");
    let baseline =
        stdout.head.len() + stderr.head.len() + rendered.len() + "stdout:\n\nstderr:\n".len();
    stdout.write_gap(&mut rendered, "stdout");
    stderr.write_gap(&mut rendered, "stderr");
    rendered.push_str("stdout:\n");

    if command == CommandIdentity::CargoTest {
        // The first complete tail row starts after the discarded boundary
        // fragment. The proof must cover that fragment as well as the gap.
        if !stderr.omitted.is_empty()
            && !progress_end.is_some_and(|end| {
                (stderr.observed_bytes - stderr_lines.tail.len()..=stderr.observed_bytes)
                    .contains(&end)
            })
        {
            return None;
        }
        cargo::project(&stdout_lines, &stderr_lines, code, &mut rendered)?;
    } else {
        // The new packs only classify whole transcripts. Missing output can
        // contain diagnostics even if the retained rows look like progress.
        if !stdout.omitted.is_empty() || !stderr.omitted.is_empty() {
            return None;
        }
        project_complete(
            command,
            &stdout_lines.head,
            &stderr_lines.head,
            code,
            &mut rendered,
        )?;
    }
    (rendered.len() <= model_cap && rendered.len() < baseline).then_some(rendered)
}

fn project_complete(
    command: CommandIdentity,
    stdout: &str,
    stderr: &str,
    exit_code: i32,
    out: &mut String,
) -> Option<()> {
    let project = match command {
        CommandIdentity::GitDiff | CommandIdentity::GitStatus | CommandIdentity::GitStatusShort => {
            git::project
        },
        CommandIdentity::Pytest
        | CommandIdentity::Vitest
        | CommandIdentity::Jest
        | CommandIdentity::GoTest
        | CommandIdentity::TestScript => test::project,
        CommandIdentity::CargoCheck
        | CommandIdentity::CargoClippy
        | CommandIdentity::TypeScript
        | CommandIdentity::Ruff
        | CommandIdentity::Eslint => diagnostics::project,
        CommandIdentity::DockerBuild | CommandIdentity::Gradle | CommandIdentity::Maven => {
            build::project
        },
        CommandIdentity::KubernetesEvents | CommandIdentity::TerraformPlan => {
            infrastructure::project
        },
        CommandIdentity::CargoTest => unreachable!(),
    };
    project(command, stdout, stderr, exit_code, out)
}

fn write_stderr(out: &mut String, stderr: &str) {
    out.push_str("stderr:\n");
    out.push_str(stderr);
}

fn number(text: &str) -> Option<usize> {
    if text.is_empty() || !text.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    text.parse().ok()
}

fn count(text: &str, suffix: &str) -> Option<usize> {
    number(text.strip_suffix(suffix)?)
}

#[cfg(test)]
mod tests;
