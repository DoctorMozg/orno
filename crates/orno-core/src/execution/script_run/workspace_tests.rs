//! `{ workspace }` on agent and command calls, against real git and a
//! scripted model.

use std::path::{Path, PathBuf};

use serde_json::{Value, json};

use super::tests::{
    FakeTransport, Finished, Script, TapeSetup, run_script_with, script, text_reply,
    without_kept_worktrees,
};
use super::worktree_tests::Fixture;
use super::*;
use crate::llm::OrnoChatToolCall;
use crate::node::AgentNodeRequest;

/// A coder that writes `<prompt>` into `note.txt` (a relative path) on its
/// first turn and stops on its second; its declared root is `main`.
fn spec() -> Value {
    json!({
        "budget": { "max_agent_calls": 4, "max_cmd_calls": 8, "timeout_secs": 30 },
        "git": { "repo": ".", "max_worktrees": 4 },
        "agents": { "coder": {
            "model": "m",
            "provider": "openai",
            "allowed_tools": ["Write"],
            "policy": {
                "max_iterations": 3,
                "max_total_tokens": 1000,
                "max_tool_calls": 2,
                "max_subagent_depth": 0,
                "allow_mutations": true,
                "allow_network": false,
                "on_parse_error": "fail",
                "roots": ["."],
            },
        } },
        "commands": {
            "git": { "argv": ["git"] },
            "pwd": { "argv": ["pwd"] },
            "cat": { "argv": ["cat", "note.txt"] },
            "jailed": {
                "argv": ["sh", "-c", "echo jailed > note.txt"],
                "sandbox": { "ro": [], "rw": [], "network": false },
            },
        },
    })
}

fn writer() -> Arc<FakeTransport> {
    FakeTransport::new(|req| {
        if !req.messages.is_empty() {
            return Ok(text_reply("done"));
        }
        let mut reply = text_reply("");
        reply.finish_reason = Some("tool_calls".to_string());
        reply.tool_calls = vec![OrnoChatToolCall {
            call_id: "c1".to_string(),
            fn_name: "Write".to_string(),
            fn_arguments: json!({ "path": "note.txt", "content": req.prompt.to_string() }),
        }];
        Ok(reply)
    })
}

async fn run(fx: &Fixture, s: &Script) -> Finished {
    let setup = TapeSetup {
        repo: Some(fx.path()),
        builtin_tools: true,
        ..TapeSetup::default()
    };
    run_script_with(s, writer(), 4, setup).await
}

fn output(done: &Finished) -> Value {
    assert!(done.outcome.ok, "{:?}", done.outcome);
    done.outcome.output.clone().expect("output")
}

#[tokio::test]
async fn an_agent_writes_into_its_worktree_and_not_the_main_checkout() {
    let fx = Fixture::new();
    let s = script(
        &spec(),
        "const w = await ctx.worktree.create({ name: \"a\" });\n\
         await ctx.agent.coder(\"inside\", { workspace: w });\n\
         return (await ctx.cmd.cat([], { workspace: w })).stdout;",
    );

    let done = run(&fx, &s).await;

    assert_eq!(output(&done), json!("inside"));
    assert!(!fx.path().join("note.txt").exists());
}

#[tokio::test]
async fn parallel_agents_in_two_worktrees_keep_their_own_files() {
    let fx = Fixture::new();
    let s = script(
        &spec(),
        "const [a, b] = await Promise.all([\n\
           ctx.worktree.create({ name: \"a\" }),\n\
           ctx.worktree.create({ name: \"b\" }),\n\
         ]);\n\
         await Promise.all([\n\
           ctx.agent.coder(\"from a\", { workspace: a }),\n\
           ctx.agent.coder(\"from b\", { workspace: b }),\n\
         ]);\n\
         const read = async (w) => (await ctx.cmd.cat([], { workspace: w })).stdout;\n\
         return [await read(a), await read(b)];",
    );

    let done = run(&fx, &s).await;

    assert_eq!(output(&done), json!(["from a", "from b"]));
}

#[tokio::test]
async fn a_command_runs_with_the_worktree_as_its_directory() {
    let fx = Fixture::new();
    let s = script(
        &spec(),
        "const w = await ctx.worktree.create({ name: \"c\" });\n\
         const top = await ctx.cmd.git([\"rev-parse\", \"--show-toplevel\"], { workspace: w });\n\
         const here = await ctx.cmd.pwd([], { workspace: w });\n\
         return { path: w.path, top: top.stdout.trim(), here: here.stdout.trim() };",
    );

    let done = run(&fx, &s).await;

    let out = output(&done);
    assert_eq!(out["top"], out["path"]);
    assert_eq!(out["here"], out["path"]);
}

/// Each forgery is caught in the script and the call never starts.
#[rstest::rstest]
#[case::moved_path("{ ...w, path: w.path + \"x\" }", "this run keeps it at")]
#[case::never_created(
    "{ ...w, name: \"ghost\", path: w.path.replace(/a$/, \"ghost\") }",
    "does not exist"
)]
#[case::unsafe_name("{ ...w, name: \"../a\" }", "invalid worktree name")]
#[tokio::test]
async fn a_forged_workspace_is_rejected(#[case] forged: &str, #[case] reason: &str) {
    let fx = Fixture::new();
    let s = script(
        &spec(),
        &format!(
            "const w = await ctx.worktree.create({{ name: \"a\" }});\n\
             const bad = {forged};\n\
             const seen = [];\n\
             for (const call of [\n\
               () => ctx.agent.coder(\"x\", {{ workspace: bad }}),\n\
               () => ctx.cmd.pwd([], {{ workspace: bad }}),\n\
             ]) {{\n\
               try {{ await call(); seen.push(\"ran\"); }} catch (e) {{ seen.push(e.message); }}\n\
             }}\n\
             return seen;"
        ),
    );

    let done = run(&fx, &s).await;

    let seen = output(&done);
    for message in seen.as_array().expect("messages") {
        assert!(message.as_str().expect("text").contains(reason), "{seen}");
    }
    assert!(!fx.path().join("note.txt").exists());
}

#[tokio::test]
async fn a_worktree_whose_directory_vanished_is_rejected() {
    let fx = Fixture::new();
    let s = script(
        &spec(),
        "const w = await ctx.worktree.create({ name: \"a\" });\n\
         await ctx.cmd.git([\"-C\", w.path, \"worktree\", \"remove\", \"--force\", w.path]);\n\
         try { await ctx.cmd.pwd([], { workspace: w }); return \"ran\"; }\n\
         catch (e) { return e.message; }",
    );

    let done = run(&fx, &s).await;

    assert!(
        output(&done)
            .as_str()
            .expect("text")
            .contains("already removed")
    );
}

#[tokio::test]
async fn a_workspace_without_a_git_block_is_rejected() {
    let mut plain = spec();
    plain.as_object_mut().expect("object").remove("git");
    let s = script(
        &plain,
        "try { await ctx.cmd.pwd([], { workspace: { name: \"a\", path: \"/tmp/a\" } }); return \"ran\"; }\n\
         catch (e) { return e.message; }",
    );

    let done = run_script_with(&s, writer(), 1, TapeSetup::default()).await;

    assert!(
        output(&done)
            .as_str()
            .expect("text")
            .contains("`git` block")
    );
}

#[tokio::test]
async fn a_malformed_workspace_throws_before_the_call() {
    let fx = Fixture::new();
    let s = script(
        &spec(),
        "try { await ctx.cmd.pwd([], { workspace: \"a\" }); return \"ran\"; }\n\
         catch (e) { return e.message; }",
    );

    let done = run(&fx, &s).await;

    assert!(
        output(&done)
            .as_str()
            .expect("text")
            .contains("ctx.worktree.create returned")
    );
}

const BOUND: &str = "const w = await ctx.worktree.create({ name: \"a\" });\n\
     await ctx.agent.coder(\"hi\", { workspace: w });\n\
     const r = await ctx.cmd.git([\"status\", \"--short\"], { workspace: w });\n\
     return { stdout: r.stdout };";

#[tokio::test]
async fn replay_serves_bound_calls_without_the_repository() {
    let fx = Fixture::new();
    let tape = tempfile::tempdir().expect("tempdir");
    let path = tape.path().join("run.ndjson");
    let recorded = run_script_with(
        &script(&spec(), BOUND),
        writer(),
        4,
        TapeSetup {
            record_to: Some(path.clone()),
            repo: Some(fx.path()),
            builtin_tools: true,
            ..TapeSetup::default()
        },
    )
    .await;
    assert_eq!(output(&recorded)["stdout"], json!("?? note.txt\n"));
    let again = script(&spec(), BOUND);
    let repo = fx.path();
    drop(fx);

    let replayed = run_script_with(
        &again,
        writer(),
        4,
        TapeSetup {
            replay: Some(ReplayTape::load(&path, OnMiss::Fail).expect("recording loads")),
            ..TapeSetup::default()
        },
    )
    .await;

    assert_eq!(replayed.outcome.output, recorded.outcome.output);
    assert_eq!(
        without_kept_worktrees(&replayed.events),
        without_kept_worktrees(&recorded.events)
    );
    assert!(!repo.exists(), "replay recreated nothing");
}

/// A recording made in one checkout answers a run in another: the hash of a
/// bound call holds the worktree's name, not where it lives.
#[tokio::test]
async fn a_recording_matches_a_run_in_a_different_checkout() {
    let first = Fixture::new();
    let tape = tempfile::tempdir().expect("tempdir");
    let path = tape.path().join("run.ndjson");
    let recorded = run_script_with(
        &script(&spec(), BOUND),
        writer(),
        4,
        TapeSetup {
            record_to: Some(path.clone()),
            repo: Some(first.path()),
            builtin_tools: true,
            ..TapeSetup::default()
        },
    )
    .await;
    let second = Fixture::new();
    assert_ne!(first.path(), second.path());

    let resumed = run_script_with(
        &script(&spec(), BOUND),
        writer(),
        4,
        TapeSetup {
            replay: Some(ReplayTape::load(&path, OnMiss::Fail).expect("recording loads")),
            repo: Some(second.path()),
            builtin_tools: true,
            ..TapeSetup::default()
        },
    )
    .await;

    assert_eq!(output(&resumed), output(&recorded));
    assert!(
        !second.path().join(".git/orno-worktrees").exists(),
        "every call came from the recording"
    );
}

#[test]
fn binding_an_agent_replaces_the_first_root_and_mounts_the_worktree() {
    let mut value = spec();
    value["agents"]["coder"]["policy"]["roots"] = json!(["/main", "/extra"]);
    value["agents"]["coder"]["allowed_tools"] = json!(["Write", "Bash"]);
    value["agents"]["coder"]["policy"]["allow_network"] = json!(true);
    value["agents"]["coder"]["policy"]["allowed_domains"] = json!(["example.com"]);
    value["agents"]["coder"]["policy"]["sandbox"] =
        json!({ "ro": [], "rw": ["/main"], "network": false });
    let s = script(&value, "return 1;");
    let mut request =
        AgentNodeRequest::for_call("coder", String::new(), &s.spec.agents["coder"], None)
            .expect("request");

    request.bind_workspace(Path::new("/wt/a"));

    let roots: Vec<_> = request
        .policy
        .roots
        .iter()
        .map(|root| root.path().to_str().expect("utf8"))
        .collect();
    assert_eq!(roots, ["/wt/a", "/extra"]);
    let rw = &request.policy.sandbox.expect("sandbox").rw;
    assert_eq!(
        rw,
        &[PathBuf::from("/wt/a")],
        "the main checkout is no longer writable"
    );
}

#[test]
fn binding_moves_sandbox_mounts_from_the_main_checkout_into_the_worktree() {
    let main = tempfile::tempdir().expect("main");
    let wt = tempfile::tempdir().expect("worktree");
    let other = tempfile::tempdir().expect("other");
    let (main_dir, wt_dir) = (
        main.path().canonicalize().expect("canonical"),
        wt.path().canonicalize().expect("canonical"),
    );
    for dir in [
        main_dir.join("out"),
        main_dir.join("docs"),
        wt_dir.join("out"),
    ] {
        std::fs::create_dir(dir).expect("mkdir");
    }
    let other_dir = other.path().canonicalize().expect("canonical");
    let mut value = spec();
    value["agents"]["coder"]["policy"]["roots"] = json!([main_dir]);
    value["agents"]["coder"]["allowed_tools"] = json!(["Write", "Bash"]);
    value["agents"]["coder"]["policy"]["allow_network"] = json!(true);
    value["agents"]["coder"]["policy"]["allowed_domains"] = json!(["example.com"]);
    value["agents"]["coder"]["policy"]["sandbox"] = json!({
        "ro": [main_dir.join("docs"), other_dir],
        "rw": [main_dir, main_dir.join("out")],
        "network": false,
    });
    let s = script(&value, "return 1;");
    let mut request =
        AgentNodeRequest::for_call("coder", String::new(), &s.spec.agents["coder"], None)
            .expect("request");

    request.bind_workspace(&wt_dir);

    let sandbox = request.policy.sandbox.expect("sandbox");
    assert_eq!(sandbox.rw, [wt_dir.clone(), wt_dir.join("out")]);
    // `docs` is missing from the worktree, so its mount is dropped; the
    // mount outside the main checkout stays as declared.
    assert_eq!(sandbox.ro, [other_dir]);
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn a_sandboxed_command_can_write_in_its_worktree() {
    let fx = Fixture::new();
    let s = script(
        &spec(),
        "const w = await ctx.worktree.create({ name: \"a\" });\n\
         const jailed = await ctx.cmd.jailed([], { workspace: w });\n\
         const seen = await ctx.cmd.cat([], { workspace: w });\n\
         return [jailed.exit_code, seen.stdout];",
    );
    let setup = TapeSetup {
        repo: Some(fx.path()),
        bwrap: Some(Arc::new(
            crate::sandbox::Bwrap::locate().expect("bubblewrap is required for the sandbox tests"),
        )),
        ..TapeSetup::default()
    };

    let done = run_script_with(&s, writer(), 1, setup).await;

    assert_eq!(output(&done), json!([0, "jailed\n"]));
}
