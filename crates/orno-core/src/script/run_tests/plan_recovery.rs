//! Which plan a recovered realm may run with.

use super::*;

#[rstest::rstest]
#[case::plan_before_any_run(false)]
#[case::plan_after_a_run(true)]
#[tokio::test]
async fn dirty_recovery_respects_admitted_plan_setup(#[case] run_before_plan: bool) {
    let limits = ScriptLimits {
        memory_bytes: 2 * 1024 * 1024,
        ..ScriptLimits::default()
    };
    let (_dir, vm) = vm_for_admitted_plan_recovery(&limits);
    let mut runs = 0;
    if run_before_plan {
        let mut warmup = start(&vm);
        assert_eq!(
            finished_bounded(&mut warmup, "warmup before the plan")
                .await
                .expect("warmup succeeds"),
            Some(json!({ "mode": "unconfigured", "runs": 1 }))
        );
        runs = 1;
    }
    let plan_env = BTreeMap::from([("E1".to_owned(), "configured".to_owned())]);
    let plan = vm.plan(plan_env).expect("plan succeeds");
    let spec = PipelineSpec::from_plan_value(plan, &vm.declared().secrets).expect("valid spec");
    vm.admit_console(&spec, &Arc::new(Redactor::new(&BTreeMap::new())));

    for _ in 0..2 {
        runs += 1;
        let mut clean = start(&vm);
        assert_eq!(
            finished_bounded(&mut clean, "clean run")
                .await
                .expect("admitted setup is available"),
            Some(json!({ "mode": "configured", "runs": runs }))
        );
    }

    exhaust_realm(&vm, limits.memory_bytes).await;

    let mut next = start(&vm);
    let recovered = finished_bounded(&mut next, "first run after dirty retirement").await;
    if run_before_plan {
        assert!(
            matches!(recovered, Err(ScriptError::Engine(ref message)) if message.contains("cannot be safely replayed")),
            "{recovered:?}"
        );
    } else {
        assert_eq!(
            recovered.expect("the plan setup is restored"),
            Some(json!({ "mode": "configured", "runs": 1 }))
        );
    }
}

fn vm_for_admitted_plan_recovery(limits: &ScriptLimits) -> (TempDir, ScriptVm) {
    let dir = TempDir::new().expect("tempdir");
    let entry = dir.path().join("pipeline.js");
    std::fs::write(
        &entry,
        r"export const env = ['E1'];
          let mode = 'unconfigured';
          let runs = 0;
          const retained = [];
          export function plan(ctx) {
            mode = ctx.env.E1;
            return { budget: { max_agent_calls: 1, timeout_secs: 60 } };
          }
          export async function run(ctx) {
            if (ctx.run.id === 'exhaust') {
              while (true) retained.push(new ArrayBuffer(16 * 1024));
            }
            return { mode, runs: ++runs };
          }",
    )
    .expect("write pipeline");
    let vm = ScriptVm::load(&entry, limits).expect("module loads");
    (dir, vm)
}

#[test]
fn recovery_admission_allows_replay_or_explicit_replan_for_a_post_run_plan() {
    run_recovery_test(check_post_run_plan_recovery);
}

async fn check_post_run_plan_recovery() {
    let (dir, vm) = vm_for_recovery_admission();
    assert_recovery_admission_run(&vm, "completed", "unconfigured").await;
    let accepted = accept_recovery_plan(&vm, "configured");
    assert_recovery_admission_run(&vm, "before-abort", "configured").await;
    std::fs::write(dir.path().join("startup.txt"), "changed startup")
        .expect("change startup input");

    abort_run1_at_gate(&vm).await;

    let mut next = start(&vm);
    match finished_bounded(&mut next, "first run after cancellation").await {
        Ok(value) => assert_eq!(value, Some(recovery_run_output("configured"))),
        Err(error) => {
            assert_recovery_required(&error);
            assert_eq!(accept_recovery_plan(&vm, "configured"), accepted);
        },
    }
    assert_recovery_admission_run(&vm, "recovered", "configured").await;
    assert_recovery_admission_run(&vm, "reused", "configured").await;
}

#[test]
fn recovery_admission_replays_verified_setup_after_a_completed_run_and_dirty_abort() {
    run_recovery_test(check_verified_setup_replay);
}

#[test]
fn recovery_admission_replays_without_reemitting_admitted_console() {
    let _capture_lock = TRACE_CAPTURE_LOCK
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let buffer = install_global_capture();
    with_recovery_deadline(move || {
        let dir = TempDir::new().expect("tempdir");
        let entry = dir.path().join("pipeline.js");
        std::fs::write(
            &entry,
            r"export const env = ['E1'];
              const retained = [];
              let setup = false;
              console.warn('console-replay-startup', 'startup@console-replay.example.test');
              export function plan() {
                setup = true;
                console.warn('console-replay-plan', 'plan@console-replay.example.test');
                return { budget: { max_agent_calls: 1, timeout_secs: 60 },
                         middleware: { pii: { recognizers: [{ id: 'email', kind: 'email', action: 'block' }] } } };
              }
              export function run(ctx) {
                while (ctx.run.id === 'exhaust') retained.push(new ArrayBuffer(16 * 1024));
                console.error('console-replay-run', 'run@console-replay.example.test');
                return [setup, retained.length];
              }",
        )
        .expect("write pipeline");
        let limits = ScriptLimits {
            memory_bytes: 2 * 1024 * 1024,
            ..ScriptLimits::default()
        };
        let vm = ScriptVm::load(&entry, &limits).expect("module loads");
        let check_messages = |expected: &[&str]| {
            let captured = capture_drain(&buffer);
            assert!(!captured.contains("@console-replay.example.test"));
            let omitted = " [console argument omitted by privacy policy]";
            let actual: Vec<_> = captured
                .lines()
                .map(|line| serde_json::from_str::<Value>(line).expect("tracing JSON"))
                .filter_map(|event| {
                    let message = event["fields"]["message"].as_str()?;
                    let stage = message.strip_prefix("console-replay-")?;
                    let stage = stage.strip_suffix(omitted).expect("blocked argument");
                    Some(stage.to_owned())
                })
                .collect();
            assert_eq!(actual, expected);
        };
        check_messages(&[]);
        accept_recovery_plan(&vm, "one");
        check_messages(&["startup", "plan"]);
        let mut builder = tokio::runtime::Builder::new_current_thread();
        let runtime = builder.enable_time().build().expect("test runtime");
        runtime.block_on(async {
            exhaust_realm(&vm, limits.memory_bytes).await;
            let result = finished_bounded(&mut start(&vm), "recovered").await;
            assert_eq!(result.expect("run ok"), Some(json!([true, 0])));
        });
        check_messages(&["startup", "plan", "run"]);
    });
}

async fn check_verified_setup_replay() {
    let (dir, vm) = vm_for_recovery_admission();
    accept_recovery_plan(&vm, "live");
    assert_recovery_admission_run(&vm, "completed", "accepted setup").await;
    std::fs::write(dir.path().join("startup.txt"), "changed startup")
        .expect("change startup input");

    abort_run1_at_gate(&vm).await;

    assert_recovery_admission_run(&vm, "recovered", "accepted setup").await;
}

#[test]
fn recovery_admission_requires_a_new_plan_when_same_json_hides_prior_run_state() {
    run_recovery_test(check_prior_run_dependent_setup_recovery);
}

async fn check_prior_run_dependent_setup_recovery() {
    let (_dir, vm) = vm_for_recovery_admission();
    let initial = accept_recovery_plan(&vm, "derive");
    assert_recovery_admission_run(&vm, "completed", "startup default").await;
    assert_eq!(accept_recovery_plan(&vm, "derive"), initial);
    assert_recovery_admission_run(&vm, "before-abort", "from completed run").await;

    abort_run1_at_gate(&vm).await;

    for id in ["blocked", "still-blocked"] {
        let mut blocked = vm
            .run(params_with_id(id, Duration::from_secs(5)))
            .expect("blocked run receives a terminal event");
        let error = finished_bounded(&mut blocked, id)
            .await
            .expect_err("the same spec does not restore the setup derived from a retired run");
        assert_recovery_required(&error);
    }
    assert_eq!(accept_recovery_plan(&vm, "replacement"), initial);
    assert_recovery_admission_run(&vm, "recovered", "replacement: unconfigured").await;
    assert_recovery_admission_run(&vm, "reused", "replacement: unconfigured").await;
}

#[test]
fn recovery_admission_discards_setup_from_a_divergent_live_file_replay() {
    let _capture_lock = TRACE_CAPTURE_LOCK
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let buffer = install_global_capture();
    run_recovery_test(move || {
        check_divergent_file_replay_recovery(move || {
            capture_drain(&buffer)
                .matches("replacement plan ready")
                .count()
        })
    });
}

async fn check_divergent_file_replay_recovery(replacement_messages: impl Fn() -> usize) {
    let (dir, vm) = vm_for_recovery_admission();
    let accepted = accept_recovery_plan(&vm, "live");
    std::fs::write(dir.path().join("live.txt"), "changed setup").expect("change plan input");

    abort_run1_at_gate(&vm).await;

    let mut next = start(&vm);
    let error = finished_bounded(&mut next, "run after a divergent replay")
        .await
        .expect_err("the changed plan input invalidates automatic recovery");
    assert_recovery_required(&error);
    let replacement = vm
        .plan(BTreeMap::from([(
            "E1".to_owned(),
            "replacement-logged".to_owned(),
        )]))
        .expect("replacement plan succeeds");
    assert_eq!(replacement, accepted);
    assert_eq!(replacement_messages(), 0, "replacement awaits admission");
    let spec = PipelineSpec::from_plan_value(replacement, &vm.declared().secrets)
        .expect("valid replacement plan");
    let redactor = Arc::new(Redactor::new(&BTreeMap::new()));
    vm.admit_console(&spec, &redactor);
    assert_eq!(
        replacement_messages(),
        1,
        "replacement admission flushes once"
    );
    vm.admit_console(&spec, &redactor);
    assert_eq!(
        replacement_messages(),
        1,
        "later admission does not flush again"
    );
    assert_recovery_admission_run(&vm, "recovered", "replacement: unconfigured").await;
}

fn run_recovery_test<F: Future<Output = ()> + 'static>(
    scenario: impl FnOnce() -> F + Send + 'static,
) {
    with_recovery_deadline(move || {
        tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .build()
            .expect("test runtime")
            .block_on(scenario());
    });
}

fn vm_for_recovery_admission() -> (TempDir, ScriptVm) {
    let dir = TempDir::new().expect("tempdir");
    let entry = dir.path().join("pipeline.js");
    std::fs::write(dir.path().join("startup.txt"), "pinned startup").expect("write startup input");
    std::fs::write(dir.path().join("live.txt"), "accepted setup").expect("write plan input");
    std::fs::write(
        &entry,
        r"import { file } from 'orno';
          export const env = ['E1'];
          const startup = file('startup.txt');
          let previous = 'startup default';
          let setup = 'unconfigured';
          let aborted = false;
          export function plan(ctx) {
            switch (ctx.env.E1) {
              case 'derive': setup = previous; break;
              case 'live': setup = file('live.txt'); break;
              case 'replacement-logged':
                console.warn('replacement plan ready');
                setup = 'replacement: ' + setup;
                break;
              case 'replacement': setup = 'replacement: ' + setup; break;
              default: setup = ctx.env.E1;
            }
            return {
              budget: { max_agent_calls: 1, timeout_secs: 60 },
              agents: {
                triage: {
                  model: 'fixture', provider: 'openai',
                  policy: { max_iterations: 1, max_total_tokens: 100, max_tool_calls: 0,
                            max_subagent_depth: 0, allow_mutations: false, allow_network: false },
                },
              },
            };
          }
          export async function run(ctx) {
            if (ctx.run.id === 'completed') previous = 'from completed run';
            if (ctx.run.id === 'run1') {
              aborted = true;
              for (let i = 0; i < 16_384; i++) queueMicrotask(() => {});
              ctx.agent.triage('gate');
              while (true) {}
            }
            return { setup, startup, aborted };
          }",
    )
    .expect("write pipeline");
    let vm = ScriptVm::load(&entry, &ScriptLimits::default()).expect("module loads");
    (dir, vm)
}

fn accept_recovery_plan(vm: &ScriptVm, input: &str) -> Value {
    let value = vm
        .plan(BTreeMap::from([("E1".to_owned(), input.to_owned())]))
        .expect("explicit plan succeeds");
    let spec =
        PipelineSpec::from_plan_value(value.clone(), &vm.declared().secrets).expect("valid spec");
    vm.admit_console(&spec, &Arc::new(Redactor::new(&BTreeMap::new())));
    value
}

fn assert_recovery_required(error: &ScriptError) {
    assert!(
        matches!(error, ScriptError::Engine(message) if message.contains("rebuild") && message.contains("setup")),
        "expected a recovery setup error, got {error:?}"
    );
}

fn recovery_run_output(setup: &str) -> Value {
    json!({ "setup": setup, "startup": "pinned startup", "aborted": false })
}

async fn assert_recovery_admission_run(vm: &ScriptVm, id: &str, setup: &str) {
    let mut run = vm
        .run(params_with_id(id, Duration::from_secs(5)))
        .expect("run starts");
    assert_eq!(
        finished_bounded(&mut run, id).await.expect("run succeeds"),
        Some(recovery_run_output(setup))
    );
}
