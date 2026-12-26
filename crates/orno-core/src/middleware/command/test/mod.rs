//! Project complete, recognized test-runner output without changing the command.

mod go;
mod js;
mod pytest;

use super::{CommandIdentity, write_stderr};

pub(super) fn identify(words: &[&str]) -> Option<CommandIdentity> {
    use CommandIdentity::{GoTest, Jest, Pytest, TestScript, Vitest};
    match words {
        ["pytest", options @ ..]
        | ["python" | "python3", "-m", "pytest", options @ ..]
        | ["uv", "run", "pytest", options @ ..]
            if pytest_options(options) =>
        {
            Some(Pytest)
        },
        ["vitest", "run", options @ ..] if js_options(options, "--reporter=json") => Some(Vitest),
        ["jest", options @ ..] if js_options(options, "--json") => Some(Jest),
        ["go", "test", options @ ..]
            if options.iter().filter(|arg| **arg == "-json").count() == 1
                && options.iter().all(|arg| {
                    matches!(*arg, "-json" | "-v" | "-race" | "-count=1") || positional(arg)
                }) =>
        {
            Some(GoTest)
        },
        ["npm" | "pnpm" | "make", "test"] => Some(TestScript),
        _ => None,
    }
}

fn positional(word: &str) -> bool {
    !word.is_empty() && !word.starts_with('-') && !word.contains('=')
}

fn pytest_options(options: &[&str]) -> bool {
    options.iter().all(|arg| {
        matches!(
            *arg,
            "-q" | "-qq"
                | "-v"
                | "-vv"
                | "-x"
                | "--exitfirst"
                | "--color=no"
                | "--tb=short"
                | "--tb=long"
                | "--tb=auto"
                | "--disable-warnings"
        ) || positional(arg)
    })
}

fn js_options(options: &[&str], reporter: &str) -> bool {
    options.iter().filter(|arg| **arg == reporter).count() == 1
        && options.iter().all(|arg| {
            *arg == reporter
                || matches!(
                    *arg,
                    "--runInBand" | "--ci" | "--no-color" | "--colors=false"
                )
                || positional(arg)
        })
}

pub(super) fn project(
    command: CommandIdentity,
    stdout: &str,
    stderr: &str,
    exit_code: i32,
    out: &mut String,
) -> Option<()> {
    let (runner, body) = if command == CommandIdentity::TestScript {
        let (runner, body) = wrapped_runner(stdout)?;
        out.push_str(&stdout[..stdout.len().checked_sub(body.len())?]);
        (runner, body)
    } else {
        (command, stdout)
    };
    match runner {
        CommandIdentity::Pytest => pytest::project_pytest(body, exit_code, out)?,
        CommandIdentity::Jest | CommandIdentity::Vitest => {
            js::project_js_report(body, exit_code, out)?;
        },
        CommandIdentity::GoTest => go::project_go(body, exit_code, out)?,
        _ => return None,
    }
    write_stderr(out, stderr);
    Some(())
}

fn wrapped_runner(stdout: &str) -> Option<(CommandIdentity, &str)> {
    let (first, rest) = stdout.trim_start_matches('\n').split_once('\n')?;
    let (command, body) = if let Some(script) = first.strip_prefix("> ") {
        // npm and non-recursive pnpm print the package script label followed by
        // its literal runner. Keep both lines in the projected transcript.
        let (package, label) = script.split_once(' ')?;
        if !package.contains('@') || (!label.eq("test") && !label.starts_with("test /")) {
            return None;
        }
        let (runner, rest) = rest.split_once('\n')?;
        (runner.strip_prefix("> ")?, rest)
    } else {
        // make echoes one recognized recipe line. Other recipe output may
        // still make the runner's complete-transcript parser decline.
        (first, rest)
    };
    let identity = CommandIdentity::identify(command)?;
    matches!(
        identity,
        CommandIdentity::Pytest
            | CommandIdentity::Vitest
            | CommandIdentity::Jest
            | CommandIdentity::GoTest
    )
    .then_some((identity, body))
}

#[cfg(test)]
mod tests;
