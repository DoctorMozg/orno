//! Dynamic imports a run makes and how a rejected one is reported.

use super::*;

#[tokio::test]
async fn caught_dynamic_import_rejection_does_not_leak_across_runs() {
    let (_dir, vm) = vm_for(
        "if (ctx.run.id === \"run1\") {\n\
           return await import(\"fs\").catch(() => \"caught\");\n\
         }\n\
         while (true) {}",
    );

    let mut run1 = vm
        .run(params_with_id("run1", Duration::from_secs(5)))
        .expect("run1 starts");
    assert_eq!(
        finished_bounded(&mut run1, "run1 finish")
            .await
            .expect("run1 ok"),
        Some(json!("caught"))
    );

    let limit = Duration::from_millis(50);
    let mut run2 = vm.run(params_with_id("run2", limit)).expect("run2 starts");
    match finished_bounded(&mut run2, "run2 timeout")
        .await
        .expect_err("run2 must fail with Timeout")
    {
        ScriptError::Timeout {
            phase,
            limit: actual,
        } => {
            assert_eq!(phase, "run()");
            assert_eq!(actual, limit);
        },
        other => panic!("expected Timeout, got {other:?}"),
    }
}

#[tokio::test]
async fn unhandled_dynamic_orno_import_with_attributes_reports_module_rejected() {
    let (_dir, vm) = vm_for("await import(\"orno\", { with: { type: \"json\" } });");
    let mut run = start(&vm);

    match finished_bounded(&mut run, "unhandled dynamic orno import with attributes")
        .await
        .expect_err("dynamic orno import with attributes must fail")
    {
        ScriptError::ModuleRejected { specifier, .. } => {
            assert_eq!(specifier, "orno");
        },
        other => panic!("expected ModuleRejected, got {other:?}"),
    }
}

#[tokio::test]
async fn unhandled_dynamic_bare_import_reports_module_rejected() {
    let (_dir, vm) = vm_for("await import(\"fs\");");
    let mut run = start(&vm);

    match finished_bounded(&mut run, "unhandled dynamic bare import")
        .await
        .expect_err("dynamic bare import must fail")
    {
        ScriptError::ModuleRejected { specifier, .. } => {
            assert_eq!(specifier, "fs");
        },
        other => panic!("expected ModuleRejected, got {other:?}"),
    }
}

#[tokio::test]
async fn caught_dynamic_import_rejection_followed_by_throw_reports_exception() {
    let (_dir, vm) = vm_for(
        "await import(\"fs\").catch(() => \"handled\");\n\
         throw new Error(\"boom\");",
    );
    let mut run = start(&vm);

    match finished_bounded(&mut run, "caught dynamic import then throw")
        .await
        .expect_err("throw after caught dynamic import must fail")
    {
        ScriptError::Exception { message, .. } => {
            assert!(message.contains("boom"), "expected `boom` in {message}");
        },
        other => panic!("expected Exception, got {other:?}"),
    }
}

#[tokio::test]
async fn caught_dynamic_import_rejection_followed_by_busy_loop_reports_timeout() {
    let (_dir, vm) = vm_for(
        "await import(\"fs\").catch(() => \"handled\");\n\
         while (true) {}",
    );
    let limit = Duration::from_millis(50);
    let mut run = vm.run(params(limit)).expect("starts");

    match finished_bounded(&mut run, "caught dynamic import then busy loop")
        .await
        .expect_err("busy loop after caught dynamic import must time out")
    {
        ScriptError::Timeout {
            phase,
            limit: actual,
        } => {
            assert_eq!(phase, "run()");
            assert_eq!(actual, limit);
        },
        other => panic!("expected Timeout, got {other:?}"),
    }
}

#[tokio::test]
async fn cross_turn_dynamic_import_rejection_across_finally_host_call_reports_module_rejected() {
    let (_dir, vm) = vm_for(
        "try { await import(\"orno\", { with: { type: \"json\" } }); } \
         finally { await ctx.cmd.echo([\"cleanup\"]); }",
    );
    let mut run = vm
        .run(echo_params("run1", Duration::from_secs(5)))
        .expect("run starts");

    let call = next_call_bounded(&mut run, "finally cleanup echo").await;
    assert_eq!(call.kind, HostKind::Cmd);
    assert_eq!(call.node_id(), "echo#1");
    assert_eq!(call.payload["args"], json!(["cleanup"]));
    call.resolve(&json!("ok"));

    match finished_bounded(&mut run, "cross-turn finally import rejection")
        .await
        .expect_err("dynamic orno import rejection across finally must fail")
    {
        ScriptError::ModuleRejected { specifier, .. } => {
            assert_eq!(specifier, "orno");
        },
        other => panic!("expected ModuleRejected, got {other:?}"),
    }
}

#[tokio::test]
async fn cross_turn_deferred_dynamic_import_rejection_across_host_call_reports_module_rejected() {
    let (_dir, vm) =
        vm_for("const p = import(\"fs\"); await ctx.cmd.echo([\"hi\"]); return await p;");
    let mut run = vm
        .run(echo_params("run1", Duration::from_secs(5)))
        .expect("run starts");

    let call = next_call_bounded(&mut run, "deferred import echo").await;
    assert_eq!(call.kind, HostKind::Cmd);
    assert_eq!(call.node_id(), "echo#1");
    assert_eq!(call.payload["args"], json!(["hi"]));
    call.resolve(&json!("ok"));

    match finished_bounded(&mut run, "cross-turn deferred import rejection")
        .await
        .expect_err("deferred dynamic bare import rejection must fail")
    {
        ScriptError::ModuleRejected { specifier, .. } => {
            assert_eq!(specifier, "fs");
        },
        other => panic!("expected ModuleRejected, got {other:?}"),
    }
}

#[tokio::test]
async fn caught_and_wrapped_dynamic_import_rejection_reports_exception_not_module_rejected() {
    let (_dir, vm) = vm_for(
        "try { await import(\"fs\"); } catch (e) { throw new Error(\"wrapped: \" + e.message); }",
    );
    let mut run = start(&vm);

    match finished_bounded(&mut run, "caught and wrapped dynamic import rejection")
        .await
        .expect_err("wrapped import error must fail")
    {
        ScriptError::Exception { message, .. } => {
            assert!(
                message.contains("wrapped:"),
                "expected `wrapped:` in {message}"
            );
        },
        other => panic!("expected Exception, got {other:?}"),
    }
}

#[tokio::test]
async fn caught_import_rejection_rethrown_as_plain_error_is_exception_not_module_rejected() {
    let (_dir, vm) =
        vm_for("try { await import(\"bare-pkg\"); } catch (e) { throw new Error(e.message); }");
    let mut run = start(&vm);

    match finished_bounded(&mut run, "caught import rejection rethrown as plain error")
        .await
        .expect_err("rethrown plain error must fail")
    {
        ScriptError::Exception { message, .. } => {
            assert!(
                message.contains("bare-pkg"),
                "expected `bare-pkg` in {message}"
            );
        },
        other => panic!("expected Exception, got {other:?}"),
    }
}

#[tokio::test]
async fn repeated_caught_import_rejections_do_not_evict_earlier_unsettled_rejection() {
    let (_dir, vm) = vm_for(
        "const first = import(\"first-missing\");\n\
         for (let i = 0; i < 20; i++) {\n\
           try {\n\
             await import(\"repeated-probe\");\n\
           } catch {}\n\
         }\n\
         await first;",
    );
    let mut run = start(&vm);

    match finished_bounded(
        &mut run,
        "earlier unsettled import rejection after repeated caught probes",
    )
    .await
    .expect_err("earlier unsettled import rejection must fail")
    {
        ScriptError::ModuleRejected { specifier, .. } => {
            assert_eq!(specifier, "first-missing");
        },
        other => panic!("expected ModuleRejected, got {other:?}"),
    }
}

fn deep_pipeline_dir(root: &std::path::Path) -> std::path::PathBuf {
    let mut dir = root.to_path_buf();
    for i in 0..10 {
        dir = dir.join(format!("segment_{i:02}_padding_abcdefghij"));
    }
    std::fs::create_dir_all(&dir).expect("mkdir deep dir");
    let canonical = dir.canonicalize().expect("canonicalize deep dir");
    assert!(
        canonical.to_string_lossy().len() > 260,
        "expected canonical path > 260 bytes, got {}",
        canonical.display()
    );
    canonical
}

#[tokio::test]
async fn deep_path_deferred_orno_import_survives_300_caught_rejections_and_host_turn() {
    let dir = TempDir::new().expect("tempdir");
    let work = deep_pipeline_dir(dir.path());
    let source = "export const env = [\"E1\"];\n\
                  export function plan() { return {}; }\n\
                  export async function run(ctx) {\n\
                    const saved = import(\"orno\", { with: { type: \"json\" } });\n\
                    for (let i = 0; i < 300; i++) {\n\
                      try {\n\
                        await import(\"./missing_\" + i + \".txt\");\n\
                      } catch {}\n\
                    }\n\
                    await ctx.agent.triage(\"check\");\n\
                    return await saved;\n\
                  }\n";
    let entry = work.join("pipeline.js");
    std::fs::write(&entry, source).expect("write fixture");
    let vm = ScriptVm::load(&entry, &ScriptLimits::default()).expect("module loads");
    let mut run = start(&vm);

    let call = next_call_bounded(&mut run, "triage turn before awaiting saved import").await;
    assert_eq!(call.kind, HostKind::Agent);
    assert_eq!(call.node_id(), "triage#1");
    assert_eq!(call.payload["prompt"], "check");
    call.resolve(&json!({ "text": "ok" }));

    match finished_bounded(
        &mut run,
        "deep-path deferred orno import after 300 rejections",
    )
    .await
    .expect_err("deferred dynamic orno import rejection must fail")
    {
        ScriptError::ModuleRejected {
            importer,
            specifier,
            reason,
        } => {
            assert!(importer.ends_with("pipeline.js"), "{importer}");
            assert!(importer.len() > 260, "{importer}");
            assert_eq!(specifier, "orno");
            assert!(reason.contains("attributes"), "{reason}");
        },
        other => panic!("expected ModuleRejected, got {other:?}"),
    }
}

#[rstest::rstest]
#[case::outside_relative("await import(\"../outside.js\");", "../outside.js")]
#[case::orno_with_attributes("await import(\"orno\", { with: { type: \"json\" } });", "orno")]
#[tokio::test]
async fn module_rejection_error_exposes_no_own_symbols_and_preserves_classification(
    #[case] import_stmt: &str,
    #[case] expected_specifier: &str,
) {
    let (_dir, vm) = vm_for(&format!(
        "try {{\n\
           {import_stmt}\n\
         }} catch (err) {{\n\
           if (Object.getOwnPropertySymbols(err).length !== 0) {{\n\
             throw new Error(\"leaked own symbol\");\n\
           }}\n\
           throw err;\n\
         }}"
    ));
    let mut run = start(&vm);

    match finished_bounded(&mut run, "module rejection symbol inspection")
        .await
        .expect_err("module rejection must fail")
    {
        ScriptError::ModuleRejected { specifier, .. } => {
            assert_eq!(specifier, expected_specifier);
        },
        other => panic!("expected ModuleRejected, got {other:?}"),
    }
}

#[cfg(unix)]
#[rstest::rstest]
#[case::healthy(false)]
#[case::rebuilt(true)]
#[tokio::test]
async fn dynamic_import_resolves_the_current_in_root_alias(#[case] rebuild: bool) {
    use std::os::unix::fs::symlink;

    let dir = TempDir::new().expect("tempdir");
    let entry = dir.path().join("pipeline.js");
    let alias = dir.path().join("alias.js");
    std::fs::write(dir.path().join("first.js"), "export const tag = 'first';")
        .expect("write first helper");
    std::fs::write(dir.path().join("second.js"), "export const tag = 'second';")
        .expect("write second helper");
    symlink("first.js", &alias).expect("link to first helper");
    std::fs::write(
        &entry,
        r"import { tag as startup } from './alias.js';
          const retained = [];
          let completed = 0;
          export function plan() { return { startup }; }
          export async function run(ctx) {
            if (ctx.run.id === 'exhaust') {
              while (true) retained.push(new ArrayBuffer(16 * 1024));
            }
            const { tag: live } = await import('./alias.js');
            return { startup, live, completed: ++completed };
          }",
    )
    .expect("write pipeline");
    let limits = ScriptLimits {
        memory_bytes: 2 * 1024 * 1024,
        ..ScriptLimits::default()
    };
    let vm = ScriptVm::load(&entry, &limits).expect("module loads");

    let mut initial = start(&vm);
    assert_eq!(
        finished_bounded(&mut initial, "initial import")
            .await
            .expect("initial import succeeds"),
        Some(json!({ "startup": "first", "live": "first", "completed": 1 }))
    );
    std::fs::remove_file(&alias).expect("unlink first helper");
    symlink("second.js", &alias).expect("link to second helper");

    if rebuild {
        exhaust_realm(&vm, limits.memory_bytes).await;
    }

    let mut next = start(&vm);
    let completed = if rebuild { 1 } else { 2 };
    assert_eq!(
        finished_bounded(&mut next, "import after retargeting")
            .await
            .expect("import after retargeting succeeds"),
        Some(json!({ "startup": "first", "live": "second", "completed": completed }))
    );
}
