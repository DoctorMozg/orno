//! Runs a test again in a process of its own, for checks that need a different
//! process environment: `std::env::set_var` is unsafe while other tests run.

use std::ffi::OsStr;
use std::process::{Command, Output};

/// Tells a test that it is the rerun, so it does the checks instead of starting another.
const RERUN: &str = "ORNO_TEST_RERUN";

/// The name libtest gives the test function this is written in.
macro_rules! current_test {
    () => {{
        fn here() {}
        $crate::test_support::rerun::test_name(here)
    }};
}
pub(crate) use current_test;

/// The test around `marker`, an item declared in its body.
pub(crate) fn test_name<TMarker>(_marker: TMarker) -> String {
    let path = std::any::type_name::<TMarker>().replace("::{{closure}}", "");
    let (test, _marker) = path.rsplit_once("::").expect("a marker inside a function");
    let (_crate_name, test) = test.split_once("::").expect("a path inside this crate");
    test.to_owned()
}

/// Whether this process was started by [`with_env`].
pub(crate) fn is_rerun() -> bool {
    std::env::var_os(RERUN).is_some()
}

/// Run `test` alone in a new process with `env` added, and require that it ran and passed.
pub(crate) fn with_env(test: &str, env: &[(&str, &OsStr)]) {
    let out = command(test)
        .envs(env.iter().copied())
        .output()
        .expect("start the test again");
    assert_passed(test, &out);
}

/// The command that runs `test` alone, for callers that need a deadline or their own pipes.
pub(crate) fn command(test: &str) -> Command {
    let mut command = Command::new(std::env::current_exe().expect("test binary"));
    command
        .args(["--exact", test, "--nocapture"])
        .env(RERUN, "1");
    command
}

/// Require that a run of [`command`] found `test` and that it passed.
pub(crate) fn assert_passed(test: &str, out: &Output) {
    let stdout = String::from_utf8_lossy(&out.stdout);
    let stderr = String::from_utf8_lossy(&out.stderr);
    // libtest also succeeds when the name matches no test at all.
    assert!(
        out.status.success() && stdout.contains("test result: ok. 1 passed;"),
        "`{test}` did not pass in its own process\n{stdout}\n{stderr}"
    );
}

mod tests;
