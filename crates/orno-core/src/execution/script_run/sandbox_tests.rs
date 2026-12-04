//! A JS `ctx.cmd.*` call whose command declares a `sandbox`, run through the
//! real script runner and bubblewrap. Requires `bwrap`.

use std::path::Path;

use serde_json::json;

use super::tests::{
    FakeTransport, Finished, Script, TapeSetup, budget, run_script_with, script, spec_json,
};
use super::*;
use crate::sandbox::Bwrap;

fn here() -> std::path::PathBuf {
    std::env::current_dir()
        .and_then(|dir| dir.canonicalize())
        .expect("current dir")
}

/// `spec_json` plus a `write` command that writes its first argument.
fn spec_with_sandboxed_writer(rw: &Path, network: bool) -> Value {
    let mut spec = spec_json(&budget(2, 30));
    spec["commands"]["write"] = json!({
        "argv": ["sh", "-c", "echo sandboxed > \"$0\""],
        "sandbox": { "ro": [here()], "rw": [rw], "network": network },
    });
    spec
}

async fn run_with_bwrap(s: &Script) -> Finished {
    let setup = TapeSetup {
        bwrap: Some(Arc::new(
            Bwrap::locate().expect("bubblewrap is required to run the sandbox tests"),
        )),
        ..TapeSetup::default()
    };
    run_script_with(s, FakeTransport::echo(), 1, setup).await
}

#[tokio::test]
async fn cmd_writes_inside_its_rw_path_only() {
    let rw = tempfile::tempdir().expect("tempdir");
    let outside = tempfile::tempdir().expect("tempdir");
    let inside_file = rw.path().join("in.txt");
    let outside_file = outside.path().join("out.txt");
    let s = script(
        &spec_with_sandboxed_writer(rw.path(), false),
        &format!(
            "const ok = await ctx.cmd.write([{inside:?}]);\n\
             const bad = await ctx.cmd.write([{outside:?}]);\n\
             return [ok.exit_code, bad.exit_code];",
            inside = inside_file.display().to_string(),
            outside = outside_file.display().to_string(),
        ),
    );

    let done = run_with_bwrap(&s).await;

    assert!(
        done.outcome.ok,
        "a caught failed call keeps the run ok: {:?}",
        done.outcome
    );
    assert_eq!(
        done.outcome.failed_nodes.len(),
        1,
        "only the outside write fails"
    );
    let codes = done.outcome.output.expect("output");
    assert_eq!(codes[0], json!(0));
    assert_ne!(codes[1], json!(0));
    assert_eq!(
        std::fs::read_to_string(inside_file).expect("written"),
        "sandboxed\n"
    );
    assert!(!outside_file.exists());
}

#[tokio::test]
async fn cmd_with_a_sandbox_fails_the_call_when_no_bwrap_was_prepared() {
    let rw = tempfile::tempdir().expect("tempdir");
    let target = rw.path().join("ran.txt");
    let s = script(
        &spec_with_sandboxed_writer(rw.path(), false),
        &format!(
            "return await ctx.cmd.write([{:?}]);",
            target.display().to_string()
        ),
    );

    let done = run_script_with(&s, FakeTransport::echo(), 1, TapeSetup::default()).await;

    assert!(!done.outcome.ok, "the call must reject, not run open");
    assert!(!target.exists());
}
