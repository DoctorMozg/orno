//! Runs that own their worktrees, workspaces and recording.

mod recording;
mod settlement;
mod workspaces;

use std::ffi::OsStr;
use std::io;
use std::path::PathBuf;
use std::process::Command;
use std::sync::Mutex;
use std::sync::mpsc;

use orno_core::execution::{
    InterruptStage, OnMiss, PreparedRun, ReplayTape, ScriptRef, TAPE_FORMAT_VERSION, TapeHeader,
    TapeHost, TapeIoHooks, TapePhase, TapeRecorder,
};
use tokio::sync::{Notify, oneshot};
use tokio::time::timeout;

use super::*;

const STEP: Duration = Duration::from_secs(4);

fn isolated_git_command(program: impl AsRef<OsStr>, workspace: &Path) -> Command {
    let mut command = Command::new(program);
    for (key, _) in std::env::vars_os() {
        if key
            .to_string_lossy()
            .to_ascii_uppercase()
            .starts_with("GIT_")
        {
            command.env_remove(key);
        }
    }
    command
        .env("HOME", workspace)
        .env("XDG_CONFIG_HOME", workspace)
        .env("GIT_CONFIG_NOSYSTEM", "1");
    command
}

fn git(repo: &Path, args: &[&str]) {
    let run = isolated_git_command("git", repo)
        .current_dir(repo)
        .args([
            "-c",
            "user.name=Fixture",
            "-c",
            "user.email=fixture@example.test",
            "-c",
            "commit.gpgsign=false",
            "-c",
            "core.hooksPath=/dev/null",
        ])
        .args(args)
        .output()
        .expect("run fixture Git");
    assert!(run.status.success(), "{args:?}: {run:?}");
}
