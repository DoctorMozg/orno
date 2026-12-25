//! Workspace values that are refused before the call.

use super::*;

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
