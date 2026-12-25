use std::ffi::{OsStr, OsString};
use std::os::unix::ffi::OsStrExt as _;

use tokio::process::Command;

use super::{drop_unlisted, scrub, scrub_in_place};

/// The names `cmd` removes from the environment it would otherwise inherit.
fn removed(host: &[(&str, &[u8])]) -> Vec<String> {
    let mut cmd = Command::new("git");
    drop_unlisted(
        &mut cmd,
        host.iter()
            .map(|(name, value)| (OsString::from(name), OsStr::from_bytes(value).to_owned())),
    );
    cmd.as_std()
        .get_envs()
        .map(|(name, value)| {
            assert_eq!(value, None, "{} was set instead of removed", name.display());
            name.to_string_lossy().into_owned()
        })
        .collect()
}

#[test]
fn credentials_and_git_overrides_are_removed_and_listed_names_stay() {
    let host: &[(&str, &[u8])] = &[
        ("PATH", b"/usr/bin"),
        ("HOME", b"/home/dev"),
        ("GIT_DIR", b"/elsewhere/.git"),
        ("API_TOKEN", b"token"),
    ];

    assert_eq!(removed(host), ["API_TOKEN", "GIT_DIR"]);
}

#[test]
fn a_listed_value_that_is_not_utf8_is_removed() {
    assert_eq!(removed(&[("PATH", b"/opt/\xff"), ("LANG", b"C")]), ["PATH"]);
}

/// Both ways of scrubbing must give a child the same environment.
#[tokio::test]
async fn scrubbing_in_place_gives_a_child_what_scrub_gives_it() {
    let mut cleared = Command::new("env");
    scrub(&mut cleared, false);
    let mut in_place = Command::new("env");
    scrub_in_place(&mut in_place);

    let printed = async |cmd: &mut Command| {
        let out = cmd.output().await.expect("run env");
        let text = String::from_utf8(out.stdout).expect("UTF-8 environment");
        let mut lines: Vec<_> = text.lines().map(str::to_owned).collect();
        lines.sort();
        lines
    };
    assert_eq!(printed(&mut in_place).await, printed(&mut cleared).await);
}
