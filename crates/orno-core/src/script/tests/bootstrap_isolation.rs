//! Host bindings the script must not see, and deferred console output.

use std::sync::{Arc, Mutex};

use rquickjs::loader::Loader;
use rquickjs::{Context, Runtime};

use super::*;
use crate::events::Redactor;
use crate::script::jail::PipelineDir;
use crate::script::modules::{JailLoader, ORNO_SPECIFIER};
use crate::script::run_tests::with_recovery_deadline;
use crate::script::{RunParams, ScriptEvent};
use crate::test_support::scoped_dispatch::scoped_dispatch;
use crate::test_support::trace_capture::{
    BufferWriter, TRACE_CAPTURE_LOCK, capture_drain, install_global_capture,
};

#[test]
fn host_handoff_is_absent_during_top_level_of_entry_without_orno_import() {
    let js = "\
        const hostType = typeof globalThis.__orno_host;\n\
        const hasHost = Object.hasOwn(globalThis, \"__orno_host\");\n\
        export function plan() { return { hostType, hasHost }; }\n";
    let value = plan_json(js).expect("plans");
    assert_eq!(value, json!({ "hostType": "undefined", "hasHost": false }));
}

#[test]
fn host_handoff_is_absent_in_helper_imported_before_orno() {
    let dir = TempDir::new().expect("tempdir");
    write(dir.path(), "note.txt", "hello");
    write(
        dir.path(),
        "probe.js",
        "export const probeHostType = typeof globalThis.__orno_host;\n\
         export const probeHasHost = Object.hasOwn(globalThis, \"__orno_host\");\n",
    );
    let js = "\
        import { probeHostType, probeHasHost } from \"./probe.js\";\n\
        import { file, fence } from \"orno\";\n\
        const entryHostType = typeof globalThis.__orno_host;\n\
        export function plan() {\n\
          return {\n\
            probeHostType,\n\
            probeHasHost,\n\
            entryHostType,\n\
            text: file(\"note.txt\"),\n\
            fenced: fence(\"ok\"),\n\
          };\n\
        }\n";
    let value = load_in(&dir, js)
        .expect("loads")
        .plan(BTreeMap::new())
        .expect("plans");
    assert_eq!(value["probeHostType"], "undefined");
    assert_eq!(value["probeHasHost"], false);
    assert_eq!(value["entryHostType"], "undefined");
    assert_eq!(value["text"], "hello");
    let fenced = value["fenced"].as_str().expect("fenced string");
    assert!(fenced.starts_with("<untrusted-"), "{fenced}");
}

#[test]
fn builtin_orno_can_be_imported_by_both_entry_and_helper() {
    let dir = TempDir::new().expect("tempdir");
    write(dir.path(), "data.txt", "shared-data");
    write(
        dir.path(),
        "helper.js",
        "import { file, fence, secret } from \"orno\";\n\
         export function helperRead() {\n\
           return {\n\
             text: file(\"data.txt\"),\n\
             fenced: fence(\"from-helper\"),\n\
             tok: secret(\"TOKEN\"),\n\
           };\n\
         }\n",
    );
    let js = "\
        import { file, fence, secret } from \"orno\";\n\
        import { helperRead } from \"./helper.js\";\n\
        export const secrets = [\"TOKEN\"];\n\
        export function plan() {\n\
          return {\n\
            entry: { text: file(\"data.txt\"), fenced: fence(\"from-entry\"), tok: secret(\"TOKEN\") },\n\
            helper: helperRead(),\n\
          };\n\
        }\n";
    let value = load_in(&dir, js)
        .expect("loads")
        .plan(BTreeMap::new())
        .expect("plans");
    assert_eq!(value["entry"]["text"], "shared-data");
    assert_eq!(value["helper"]["text"], "shared-data");
    assert_eq!(value["entry"]["tok"], json!({ "$secret": "TOKEN" }));
    assert_eq!(value["helper"]["tok"], json!({ "$secret": "TOKEN" }));
    assert!(
        value["entry"]["fenced"]
            .as_str()
            .expect("entry fence")
            .starts_with("<untrusted-")
    );
    assert!(
        value["helper"]["fenced"]
            .as_str()
            .expect("helper fence")
            .starts_with("<untrusted-")
    );
}

#[test]
fn orno_import_with_non_empty_attributes_is_rejected() {
    let dir = TempDir::new().expect("tempdir");
    let js = "import { file } from \"orno\" with { type: \"json\" };\n\
              export function plan() { return { t: typeof file }; }\n";
    match load_in(&dir, js) {
        Err(ScriptError::ModuleRejected { specifier, .. }) => {
            assert_eq!(specifier, ORNO_SPECIFIER);
        },
        Err(other) => panic!("expected ModuleRejected for `orno`, got {other:?}"),
        Ok(_) => panic!("non-empty import attributes on `orno` must be rejected"),
    }
}

#[test]
fn dynamic_orno_import_with_non_empty_attributes_is_rejected() {
    let dir = TempDir::new().expect("tempdir");
    let js = "await import(\"orno\", { with: { type: \"json\" } });\n\
              export function plan() { return {}; }\n";
    match load_in(&dir, js) {
        Err(ScriptError::ModuleRejected { specifier, .. }) => {
            assert_eq!(specifier, ORNO_SPECIFIER);
        },
        Err(other) => {
            panic!("expected ModuleRejected for dynamic `orno` import, got {other:?}");
        },
        Ok(_) => panic!("dynamic import of `orno` with attributes must be rejected"),
    }
}

#[test]
fn orno_namespace_excludes_internal_dispatch_and_log() {
    let js = "import * as orno from \"orno\";\n\
              export function plan() { return { keys: Object.keys(orno).sort() }; }\n";
    let value = plan_json(js).expect("plans");
    let keys: Vec<&str> = value["keys"]
        .as_array()
        .expect("keys array")
        .iter()
        .map(|v| v.as_str().expect("string key"))
        .collect();
    assert!(
        !keys.contains(&"dispatch"),
        "unexpected `dispatch`: {keys:?}"
    );
    assert!(!keys.contains(&"log"), "unexpected `log`: {keys:?}");
    for expected in ["file", "secret", "fence"] {
        assert!(
            keys.contains(&expected),
            "missing expected `{expected}` export in {keys:?}"
        );
    }
}

#[test]
fn jail_loader_refuses_orno_redeclaration_on_cache_miss() {
    let dir = TempDir::new().expect("tempdir");
    write(dir.path(), "pipeline.js", "export function plan() {}");
    let (jail, _) = PipelineDir::of_file(&dir.path().join("pipeline.js")).expect("jail");
    let runtime = Runtime::new().expect("runtime");
    let context = Context::full(&runtime).expect("context");
    let err = context.with(|ctx| {
        let mut loader = JailLoader { jail };
        match loader.load(&ctx, ORNO_SPECIFIER, None) {
            Ok(_) => panic!("JailLoader::load must refuse `{ORNO_SPECIFIER}` on cache miss"),
            Err(err) => err.to_string(),
        }
    });
    assert!(
        err.contains(ORNO_SPECIFIER),
        "expected `{ORNO_SPECIFIER}` in loader error, got: {err}"
    );
}

#[test]
fn deferred_console_flushes_only_after_admit_console() {
    let dir = TempDir::new().expect("tempdir");
    write(dir.path(), "arg.txt", "ok");
    let js = format!(
        "import {{ file }} from \"orno\";\n\
         console.warn(\"deferred-top-level-sentinel\");\n\
         export function plan() {{\n\
           console.warn(\"deferred-plan-sentinel\");\n\
           return {{ {BUDGET}, commands: {{ c: {{ argv: [file(\"arg.txt\")] }} }} }};\n\
         }}\n"
    );
    let buf = Arc::new(Mutex::new(Vec::new()));
    let subscriber = tracing_subscriber::fmt()
        .with_writer(BufferWriter(Arc::clone(&buf)))
        .with_max_level(tracing::Level::WARN)
        .finish();
    let redactor = Arc::new(Redactor::new(&BTreeMap::new()));

    let captured_before = tracing::dispatcher::with_default(&scoped_dispatch(subscriber), || {
        let vm = load_in(&dir, &js).expect("loads");
        let value = vm.plan(BTreeMap::new()).expect("plans");
        let spec =
            PipelineSpec::from_plan_value(value, &vm.declared().secrets).expect("valid spec");
        let before = String::from_utf8(buf.lock().expect("lock").clone()).expect("utf8");
        vm.admit_console(&spec, &redactor);
        before
    });

    let captured_after = String::from_utf8(buf.lock().expect("lock").clone()).expect("utf8");
    assert!(
        !captured_before.contains("deferred-top-level-sentinel")
            && !captured_before.contains("deferred-plan-sentinel"),
        "console output must stay deferred before admit_console: {captured_before}"
    );
    assert!(
        captured_after.contains("deferred-top-level-sentinel")
            && captured_after.contains("deferred-plan-sentinel"),
        "console output must flush on admit_console: {captured_after}"
    );
}

#[test]
fn dirty_recovery_preserves_deferred_console_beyond_the_new_realms_headroom() {
    with_console_recovery_capture(check_deferred_console_after_recovery);
}

fn check_deferred_console_after_recovery(buffer: &Arc<Mutex<Vec<u8>>>) {
    let dir = TempDir::new().expect("tempdir");
    let entry = dir.path().join("pipeline.js");
    write_console_recovery_pipeline(&entry);
    let limits = ScriptLimits {
        memory_bytes: 2 * 1024 * 1024,
        ..ScriptLimits::default()
    };
    let redactor = Arc::new(Redactor::new(&BTreeMap::from([(
        "TEST_VALUE".to_owned(),
        "fixture-private-value".to_owned(),
    )])));
    let vm = ScriptVm::load(&entry, &limits).expect("startup allocation fits");
    let error = vm
        .plan(BTreeMap::from([("E1".to_owned(), "fail".to_owned())]))
        .expect_err("plan fails after logging");
    assert!(
        matches!(error, ScriptError::Exception { ref message, .. } if message.contains("retry plan failed")),
        "{error:?}"
    );
    let value = vm.plan(env()).expect("rebuilt realm can plan");
    assert_eq!(value["budget"]["timeout_secs"], json!(1784));
    let spec = PipelineSpec::from_plan_value(value, &vm.declared().secrets).expect("valid spec");
    let ambient = capture_drain(buffer);
    assert!(
        !ambient.contains("retry-") && !ambient.contains("fixture-private-value"),
        "script diagnostics reached the ambient subscriber before admission"
    );

    vm.admit_console(&spec, &redactor);
    let captured = capture_drain(buffer);
    assert!(!captured.contains("fixture-private-value"));
    let admitted = console_recovery_messages(&captured);
    assert_recovered_console_history(&admitted);

    vm.admit_console(&spec, &redactor);
    assert!(
        console_recovery_messages(&capture_drain(buffer)) == admitted,
        "a second admission emitted more records"
    );

    assert_console_after_recovered_run(&vm, buffer, &admitted);
}

fn assert_console_after_recovered_run(
    vm: &ScriptVm,
    buffer: &Arc<Mutex<Vec<u8>>>,
    admitted: &[String],
) {
    let mut run = vm
        .run(RunParams {
            env: env(),
            run_id: "run_console_recovery".to_owned(),
            clock_ms: 0.0,
            timeout: Duration::from_secs(5),
            agents: Vec::new(),
            commands: Vec::new(),
            worktrees: false,
        })
        .expect("run starts after admission");
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .build()
        .expect("test runtime");
    let event = runtime.block_on(async {
        tokio::time::timeout(Duration::from_secs(5), run.next())
            .await
            .expect("run finishes within its deadline")
    });
    match event {
        Some(ScriptEvent::Finished(Ok(value))) => assert_eq!(value, Some(json!(1784))),
        other => panic!("expected a successful run on the rebuilt realm: {other:?}"),
    }
    let captured = capture_drain(buffer);
    assert!(!captured.contains("fixture-private-value"));
    let messages = console_recovery_messages(&captured);
    let (last, history) = messages.split_last().expect("run emits a console record");
    assert_eq!(last, "retry-run ***");
    assert!(
        history == admitted,
        "the following run changed or repeated the admitted console history"
    );
}

fn write_console_recovery_pipeline(entry: &Path) {
    std::fs::write(
        entry,
        r"export const env = ['E1'];
              let startup = new ArrayBuffer(1784 * 1024);
              console.warn('retry-startup fixture-private-value');
              export function plan(ctx) {
                if (ctx.env.E1 === 'fail') {
                  startup = null;
                  for (let i = 0; i < 16; i++) {
                    console.warn('retry-history-' + i + ': ' + 'x'.repeat(32 * 1024));
                  }
                  queueMicrotask(() => console.warn('retry-abandoned'));
                  throw new Error('retry plan failed');
                }
                console.warn('retry-plan-ready');
                return { budget: { max_agent_calls: 1, timeout_secs: startup.byteLength / 1024 } };
              }
              export function run() {
                console.warn('retry-run fixture-private-value');
                return startup.byteLength / 1024;
              }",
    )
    .expect("write pipeline");
}

fn console_recovery_messages(captured: &str) -> Vec<String> {
    captured
        .lines()
        .map(|line| serde_json::from_str::<serde_json::Value>(line).expect("tracing JSON"))
        .filter(|event| event["fields"]["js.level"] == "warn")
        .filter_map(|event| {
            let message = event["fields"]["message"].as_str()?;
            message.starts_with("retry-").then(|| message.to_owned())
        })
        .collect()
}

fn assert_recovered_console_history(records: &[String]) {
    assert_eq!(
        records.len(),
        18,
        "startup, 16 original records, and the next plan"
    );
    assert_eq!(records[0], "retry-startup ***");
    let body = "x".repeat(32 * 1024);
    for (i, record) in records[1..17].iter().enumerate() {
        assert!(
            record == &format!("retry-history-{i}: {body}"),
            "deferred record {i} was changed or out of order"
        );
    }
    assert_eq!(records[17], "retry-plan-ready");
}

#[test]
fn deferred_console_bounds_accumulated_records_across_dirty_recoveries() {
    with_console_recovery_capture(check_console_overflow_admission);
}

fn with_console_recovery_capture(scenario: fn(&Arc<Mutex<Vec<u8>>>)) {
    let _capture_lock = TRACE_CAPTURE_LOCK
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let buffer = install_global_capture();
    with_recovery_deadline(move || scenario(&buffer));
}

fn check_console_overflow_admission(buffer: &Arc<Mutex<Vec<u8>>>) {
    let dir = TempDir::new().expect("tempdir");
    write(
        dir.path(),
        "pipeline.js",
        r"export const env = ['E1'];
              let failed = false;
              export function plan(ctx) {
                if (failed) throw new Error('expected a fresh realm');
                if (ctx.env.E1 === 'one') {
                  return { budget: { max_agent_calls: 1, timeout_secs: 60 } };
                }
                const start = Number(ctx.env.E1) * 16;
                const text = 'x'.repeat(32 * 1024);
                for (let i = start; i < start + 16; i++) {
                  console.warn('overflow-record-' + i, 'overflow-private-value', text);
                }
                failed = true;
                queueMicrotask(() => {});
                throw new Error('overflow fixture plan failed');
              }",
    );
    let limits = ScriptLimits {
        memory_bytes: 1024 * 1024,
        ..ScriptLimits::default()
    };
    let redactor = Arc::new(Redactor::new(&BTreeMap::from([(
        "TEST_VALUE".to_owned(),
        "overflow-private-value".to_owned(),
    )])));
    let vm = ScriptVm::load(&dir.path().join("pipeline.js"), &limits).expect("loads");
    for batch in ["0", "1", "2", "3"] {
        let error = vm
            .plan(BTreeMap::from([("E1".to_owned(), batch.to_owned())]))
            .expect_err("plan fails after logging");
        assert!(
            matches!(error, ScriptError::Exception { ref message, .. } if message.contains("overflow fixture plan failed")),
            "{error:?}"
        );
    }
    let value = vm.plan(env()).expect("rebuilt realm can plan");
    let spec = PipelineSpec::from_plan_value(value, &vm.declared().secrets).expect("valid spec");
    assert!(console_overflow_records(&capture_drain(buffer)).is_empty());

    vm.admit_console(&spec, &redactor);
    let records = console_overflow_records(&capture_drain(buffer));
    assert_console_overflow_prefix(&records, limits.memory_bytes);

    vm.admit_console(&spec, &redactor);
    assert!(
        console_overflow_records(&capture_drain(buffer)) == records,
        "a second admission changed the overflow records"
    );
}

fn assert_console_overflow_prefix(records: &[serde_json::Value], byte_limit: usize) {
    let (omission, admitted) = records
        .split_last()
        .expect("admission reports omitted records");
    let text = "x".repeat(32 * 1024);
    assert!(
        (1..64).contains(&admitted.len()),
        "expected a proper prefix"
    );
    assert_eq!(omission["omitted"], json!(64 - admitted.len()));
    let mut admitted_bytes = 0;
    for (i, record) in admitted.iter().enumerate() {
        let prefix = format!("overflow-record-{i}");
        let expected = format!("{prefix} *** {text}");
        assert!(
            record["message"].as_str() == Some(expected.as_str()),
            "deferred record {i} should be redacted and in order"
        );
        admitted_bytes += prefix.len() + " overflow-private-value ".len() + text.len();
    }
    assert!(
        admitted_bytes <= byte_limit,
        "admitted {admitted_bytes} message bytes with a {byte_limit}-byte limit"
    );
}

fn console_overflow_records(captured: &str) -> Vec<serde_json::Value> {
    captured
        .lines()
        .map(|line| serde_json::from_str::<serde_json::Value>(line).expect("tracing JSON"))
        .map(|mut event| event["fields"].take())
        .filter(|fields| {
            fields["message"].as_str().is_some_and(|message| {
                message.starts_with("overflow-record-")
                    || message == "deferred JS console records exceeded their retained bytes limit"
            })
        })
        .collect()
}

#[test]
fn leftover_microtask_console_log_after_plan_failure_is_not_admitted() {
    let dir = TempDir::new().expect("tempdir");
    let js = "\
        export const env = [\"MODE\"];\n\
        console.log(\"valid-load-log\");\n\
        export function plan(ctx) {\n\
          if (ctx.env.MODE === \"fail\") {\n\
            console.log(\"valid-plan-before-throw\");\n\
            Promise.resolve().then(() => {\n\
              console.log(\"post-plan-leak\");\n\
            });\n\
            throw new Error(\"plan failed\");\n\
          }\n\
          console.log(\"valid-plan-ok\");\n\
          return { budget: { max_agent_calls: 1, timeout_secs: 60 } };\n\
        }\n";
    let buf = Arc::new(Mutex::new(Vec::new()));
    let subscriber = tracing_subscriber::fmt()
        .with_writer(BufferWriter(Arc::clone(&buf)))
        .with_max_level(tracing::Level::INFO)
        .finish();
    let redactor = Arc::new(Redactor::new(&BTreeMap::new()));

    let captured_before = tracing::dispatcher::with_default(&scoped_dispatch(subscriber), || {
        let vm = load_in(&dir, js).expect("loads");
        let err = vm
            .plan(BTreeMap::from([("MODE".to_string(), "fail".to_string())]))
            .expect_err("failing plan() must return error");
        assert!(
            matches!(err, ScriptError::Exception { ref message, .. } if message.contains("plan failed")),
            "{err:?}"
        );
        let value = vm
            .plan(BTreeMap::from([("MODE".to_string(), "ok".to_string())]))
            .expect("subsequent valid plan() must succeed");
        let spec =
            PipelineSpec::from_plan_value(value, &vm.declared().secrets).expect("valid spec");
        let before = String::from_utf8(buf.lock().expect("lock").clone()).expect("utf8");
        vm.admit_console(&spec, &redactor);
        before
    });

    let captured_after = String::from_utf8(buf.lock().expect("lock").clone()).expect("utf8");
    assert!(
        !captured_before.contains("valid-load-log")
            && !captured_before.contains("valid-plan-before-throw")
            && !captured_before.contains("valid-plan-ok")
            && !captured_before.contains("post-plan-leak"),
        "console output must stay deferred before admit_console: {captured_before}"
    );
    assert!(
        captured_after.contains("valid-load-log")
            && captured_after.contains("valid-plan-before-throw")
            && captured_after.contains("valid-plan-ok"),
        "valid load() and plan() logs must flush on admit_console: {captured_after}"
    );
    assert!(
        !captured_after.contains("post-plan-leak"),
        "leftover microtask console.log during drain must not be admitted: {captured_after}"
    );
}
