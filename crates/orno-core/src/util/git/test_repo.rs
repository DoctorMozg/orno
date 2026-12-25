use std::path::Path;

use tempfile::TempDir;

/// `git init` with a local identity and one commit on `main`.
pub(crate) fn init() -> TempDir {
    let dir = TempDir::new().expect("tempdir");
    git(dir.path(), &["init", "-q", "-b", "main"]);
    git(dir.path(), &["config", "user.name", "orno test"]);
    git(
        dir.path(),
        &["config", "user.email", "orno@example.invalid"],
    );
    git(dir.path(), &["config", "commit.gpgsign", "false"]);
    std::fs::write(dir.path().join("a.txt"), "one\n").expect("write");
    git(dir.path(), &["add", "a.txt"]);
    git(dir.path(), &["commit", "-q", "-m", "first"]);
    dir
}

/// Run git in `dir` and return trimmed stdout; panics on failure.
/// Under a git hook, an inherited `GIT_INDEX_FILE` would name the developer's own index.
pub(crate) fn git(dir: &Path, args: &[&str]) -> String {
    let out = super::command()
        .as_std_mut()
        .arg("-C")
        .arg(dir)
        .args(args)
        .output()
        .expect("git runs");
    assert!(
        out.status.success(),
        "git {args:?}: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    String::from_utf8_lossy(&out.stdout).trim().to_string()
}
