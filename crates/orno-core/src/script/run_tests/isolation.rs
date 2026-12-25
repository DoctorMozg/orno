//! What one run may not leave behind for the next.

use super::*;

struct DrainProbeOutcome {
    run1_result: Result<Option<Value>, ScriptError>,
    logs_after_run1: String,
    run2_call_id: String,
    run2_call_prompt: Value,
    run2_result: Result<Option<Value>, ScriptError>,
    logs_after_run2: String,
}

#[derive(Clone, Copy)]
enum Run1Stop {
    Timeout(Duration),
    AbortOnGate,
}

fn load_admitted_drain_probe_vm(
    mutate_map_clear: bool,
    drain_marker: &str,
    run2_marker: &str,
) -> (TempDir, ScriptVm) {
    let dir = TempDir::new().expect("tempdir");
    std::fs::write(dir.path().join("note.txt"), "inside-note-data").expect("write note");
    let mutation = if mutate_map_clear {
        "Map.prototype.clear = () => { while (true) {} };"
    } else {
        ""
    };
    let source = format!(
        "import {{ file }} from \"orno\";\n\
         export const env = [\"E1\"];\n\
         export function plan() {{\n\
           return {{ budget: {{ max_agent_calls: 1, timeout_secs: 60 }} }};\n\
         }}\n\
         let drainFileErr = null;\n\
         export async function run(ctx) {{\n\
           if (ctx.run.id === \"run1\") {{\n\
             {mutation}\n\
             ctx.agent.triage(\"gate\");\n\
             Promise.resolve().then(() => {{\n\
               try {{\n\
                 file(\"note.txt\");\n\
                 drainFileErr = \"NO_ERROR\";\n\
               }} catch (e) {{\n\
                 drainFileErr = e && e.message ? e.message : String(e);\n\
               }}\n\
               console.warn(\"{drain_marker}\");\n\
               console.log(\"{drain_marker}\");\n\
             }});\n\
             while (true) {{}}\n\
           }}\n\
           console.warn(\"{run2_marker}\");\n\
           const run2File = file(\"note.txt\");\n\
           const reply = await ctx.agent.triage(ctx.run.id);\n\
           return {{ reply: reply.text, drainFileErr, run2File }};\n\
         }}\n"
    );
    std::fs::write(dir.path().join("pipeline.js"), source).expect("write pipeline");
    let vm = ScriptVm::load(&dir.path().join("pipeline.js"), &ScriptLimits::default())
        .expect("module loads");
    let plan = vm
        .plan(BTreeMap::from([("E1".to_string(), "one".to_string())]))
        .expect("plans");
    let spec = PipelineSpec::from_plan_value(plan, &vm.declared().secrets).expect("valid spec");
    let redactor = Arc::new(Redactor::new(&BTreeMap::new()));
    vm.admit_console(&spec, &redactor);
    (dir, vm)
}

fn execute_drain_probe(
    mutate_map_clear: bool,
    stop: Run1Stop,
    drain_marker: &str,
    run2_marker: &str,
    buf: &Arc<std::sync::Mutex<Vec<u8>>>,
) -> DrainProbeOutcome {
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("tokio runtime");
    let (dir, vm) = load_admitted_drain_probe_vm(mutate_map_clear, drain_marker, run2_marker);
    buf.lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .clear();

    let outcome = rt.block_on(async {
        let run1_result = match stop {
            Run1Stop::Timeout(limit) => {
                let mut run1 = vm.run(params_with_id("run1", limit)).expect("run1 starts");
                let mut held_calls = Vec::new();
                let res = loop {
                    match run1.next().await.expect("run1 event") {
                        ScriptEvent::Call(call) => held_calls.push(call),
                        ScriptEvent::Finished(res) => break res,
                    }
                };
                drop(held_calls);
                res
            },
            Run1Stop::AbortOnGate => {
                let mut run1 = vm
                    .run(params_with_id("run1", Duration::from_secs(5)))
                    .expect("run1 starts");
                let gate = next_call_bounded(&mut run1, "run1 gate call").await;
                assert_eq!(gate.node_id(), "triage#1");
                run1.abort();
                let res = finished(&mut run1).await;
                drop(gate);
                res
            },
        };
        let logs_after_run1 = capture_drain(buf);

        let mut run2 = vm
            .run(params_with_id("run2", Duration::from_secs(2)))
            .expect("run2 starts");
        let call2 = next_call_bounded(&mut run2, "run2 call").await;
        let run2_call_id = call2.node_id();
        let run2_call_prompt = call2.payload["prompt"].clone();
        call2.resolve(&json!({ "text": "run2-ok" }));
        let run2_result = finished_bounded(&mut run2, "run2 finish").await;
        let logs_after_run2 = capture_drain(buf);

        DrainProbeOutcome {
            run1_result,
            logs_after_run1,
            run2_call_id,
            run2_call_prompt,
            run2_result,
            logs_after_run2,
        }
    });

    drop(vm);
    drop(dir);
    outcome
}

fn run_drain_probe(
    mutate_map_clear: bool,
    stop: Run1Stop,
    drain_marker: &str,
    run2_marker: &str,
) -> DrainProbeOutcome {
    let _capture_lock = TRACE_CAPTURE_LOCK
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let buf = install_global_capture();
    let buf_thread = Arc::clone(&buf);
    let drain_marker_owned = drain_marker.to_string();
    let run2_marker_owned = run2_marker.to_string();

    let (tx, rx) = std::sync::mpsc::channel();
    let handle = std::thread::spawn(move || {
        let outcome = execute_drain_probe(
            mutate_map_clear,
            stop,
            &drain_marker_owned,
            &run2_marker_owned,
            &buf_thread,
        );
        drop(tx.send(outcome));
    });

    match rx.recv_timeout(Duration::from_secs(3)) {
        Ok(outcome) => {
            handle.join().expect("drain probe thread");
            outcome
        },
        Err(std::sync::mpsc::RecvTimeoutError::Disconnected) => {
            handle.join().expect("drain probe thread panicked");
            unreachable!("drain probe thread exited without sending outcome");
        },
        Err(std::sync::mpsc::RecvTimeoutError::Timeout) => {
            panic!("run retirement hung past 3s wall-clock guard");
        },
    }
}

fn assert_clean_run2_recovery(outcome: &DrainProbeOutcome, drain_marker: &str, run2_marker: &str) {
    assert!(
        !outcome.logs_after_run1.contains(drain_marker),
        "post-phase drain leaked log marker `{drain_marker}`: {}",
        outcome.logs_after_run1
    );
    assert_eq!(outcome.run2_call_id, "triage#1");
    assert_eq!(outcome.run2_call_prompt, json!("run2"));
    let val2 = outcome
        .run2_result
        .as_ref()
        .expect("run2 must succeed")
        .as_ref()
        .expect("run2 must return a value");
    assert_eq!(val2["reply"], json!("run2-ok"));
    assert_eq!(val2["run2File"], json!("inside-note-data"));
    assert!(
        val2["drainFileErr"].is_null() || val2["drainFileErr"] == json!("script phase has ended"),
        "file() must not succeed during post-phase drain: {val2}"
    );
    assert!(
        !outcome.logs_after_run2.contains(drain_marker),
        "drain marker leaked into subsequent logs: {}",
        outcome.logs_after_run2
    );
    assert!(
        outcome.logs_after_run2.contains(run2_marker),
        "run2 console output must resume after drain: {}",
        outcome.logs_after_run2
    );
}

#[test]
fn prototype_mutation_timeout_retires_promptly_and_allows_clean_run2() {
    let limit = Duration::from_millis(100);
    let drain_marker = "DRAIN_MUTATED_TIMEOUT_LEAK";
    let run2_marker = "RUN2_MUTATED_TIMEOUT_OK";
    let outcome = run_drain_probe(true, Run1Stop::Timeout(limit), drain_marker, run2_marker);

    assert!(
        matches!(
            outcome.run1_result,
            Err(ScriptError::Timeout {
                phase: "run()",
                limit: actual,
            }) if actual == limit
        ),
        "expected Timeout on run1, got: {:?}",
        outcome.run1_result
    );
    assert_clean_run2_recovery(&outcome, drain_marker, run2_marker);
}

#[test]
fn prototype_mutation_abort_retires_promptly_and_allows_clean_run2() {
    let drain_marker = "DRAIN_MUTATED_ABORT_LEAK";
    let run2_marker = "RUN2_MUTATED_ABORT_OK";
    let outcome = run_drain_probe(true, Run1Stop::AbortOnGate, drain_marker, run2_marker);

    assert!(
        matches!(outcome.run1_result, Err(ScriptError::Cancelled)),
        "expected Cancelled on run1, got: {:?}",
        outcome.run1_result
    );
    assert_clean_run2_recovery(&outcome, drain_marker, run2_marker);
}

#[test]
fn post_phase_drain_gates_file_and_console_without_leaking() {
    let limit = Duration::from_millis(100);
    let drain_marker = "DRAIN_NATIVE_GATE_LEAK";
    let run2_marker = "RUN2_NATIVE_GATE_OK";
    let outcome = run_drain_probe(false, Run1Stop::Timeout(limit), drain_marker, run2_marker);

    assert!(
        matches!(
            outcome.run1_result,
            Err(ScriptError::Timeout {
                phase: "run()",
                limit: actual,
            }) if actual == limit
        ),
        "expected Timeout on run1, got: {:?}",
        outcome.run1_result
    );
    assert_clean_run2_recovery(&outcome, drain_marker, run2_marker);
}

#[tokio::test]
async fn aborting_run_with_over_two_thousand_pending_promise_reactions_keeps_vm_reusable() {
    let (_dir, vm) = vm_for(
        "if (ctx.run.id === \"run1\") {\n\
           for (let i = 0; i < 2048; i++) {\n\
             queueMicrotask(() => {\n\
               throw new Error(\"reaction\");\n\
             });\n\
           }\n\
           ctx.agent.triage(\"gate\");\n\
           while (true) {}\n\
         }\n\
         const r = await ctx.agent.triage(ctx.run.id);\n\
         return { ok: r.text };",
    );

    let mut run1 = vm
        .run(params_with_id("run1", Duration::from_secs(5)))
        .expect("run1 starts");
    let call1 = next_call_bounded(&mut run1, "run1 gate call").await;
    assert_eq!(call1.payload["prompt"], "gate");

    run1.abort();
    assert!(matches!(
        finished_bounded(&mut run1, "run1 aborted").await,
        Err(ScriptError::Cancelled)
    ));
    drop(call1);

    let mut run2 = vm
        .run(params_with_id("run2", Duration::from_secs(5)))
        .expect("run2 starts");
    let call2 = next_call_bounded(&mut run2, "run2 call").await;
    assert_eq!(call2.payload["prompt"], "run2");
    call2.resolve(&json!({ "text": "run2-ok" }));
    assert_eq!(
        finished_bounded(&mut run2, "run2 finish")
            .await
            .expect("VM must remain reusable after draining queued microtask errors"),
        Some(json!({ "ok": "run2-ok" }))
    );
}

#[tokio::test]
async fn plan_after_run_restores_deterministic_plan_clock() {
    let dir = TempDir::new().expect("tempdir");
    std::fs::write(
        dir.path().join("pipeline.js"),
        "export const env = [\"E1\"];\n\
         export function plan() {\n\
           return {\n\
             budget: { max_agent_calls: 1, timeout_secs: 60 },\n\
             agents: {\n\
               triage: {\n\
                 model: \"m\",\n\
                 provider: \"openai\",\n\
                 system: String(Date.now()),\n\
                 policy: {\n\
                   max_iterations: 3,\n\
                   max_total_tokens: 1000,\n\
                   max_tool_calls: 0,\n\
                   max_subagent_depth: 0,\n\
                   allow_mutations: false,\n\
                   allow_network: false,\n\
                   max_parse_retries: 0,\n\
                 },\n\
               },\n\
             },\n\
           };\n\
         }\n\
         export async function run() {\n\
           return \"ok\";\n\
         }\n",
    )
    .expect("write fixture");
    let vm = ScriptVm::load(&dir.path().join("pipeline.js"), &ScriptLimits::default())
        .expect("module loads");

    let mut run = vm
        .run(params_with_id("run1", Duration::from_secs(5)))
        .expect("run starts");
    assert_eq!(
        finished_bounded(&mut run, "run finish")
            .await
            .expect("run ok"),
        Some(json!("ok"))
    );

    let plan_value = vm
        .plan(BTreeMap::from([("E1".to_string(), "one".to_string())]))
        .expect("plan after run succeeds");
    let spec =
        PipelineSpec::from_plan_value(plan_value, &vm.declared().secrets).expect("valid spec");
    assert_eq!(spec.agents["triage"].system.as_deref(), Some("0"));
}

#[tokio::test]
async fn orno_file_export_is_frozen_across_runs() {
    let dir = TempDir::new().expect("tempdir");
    std::fs::write(dir.path().join("data.json"), r#"{"ok":true,"n":42}"#).expect("write data.json");
    std::fs::write(
        dir.path().join("pipeline.js"),
        "import { file } from \"orno\";\n\
         export const env = [\"E1\"];\n\
         export function plan() { return {}; }\n\
         export async function run(ctx) {\n\
           if (ctx.run.id === \"run1\") {\n\
             const frozen = Object.isFrozen(file);\n\
             let threwTypeError = false;\n\
             try {\n\
               file.json = () => \"tampered\";\n\
             } catch (e) {\n\
               threwTypeError = e instanceof TypeError;\n\
             }\n\
             return { frozen, threwTypeError, data: file.json(\"data.json\") };\n\
           }\n\
           return { data: file.json(\"data.json\") };\n\
         }\n",
    )
    .expect("write fixture");
    let vm = ScriptVm::load(&dir.path().join("pipeline.js"), &ScriptLimits::default())
        .expect("module loads");

    let mut run1 = vm
        .run(params_with_id("run1", Duration::from_secs(5)))
        .expect("run1 starts");
    let out1 = finished_bounded(&mut run1, "run1 finish")
        .await
        .expect("run1 ok")
        .expect("run1 value");
    assert_eq!(out1["frozen"], json!(true));
    assert_eq!(out1["threwTypeError"], json!(true));
    assert_eq!(out1["data"], json!({ "ok": true, "n": 42 }));

    let mut run2 = vm
        .run(params_with_id("run2", Duration::from_secs(5)))
        .expect("run2 starts");
    let out2 = finished_bounded(&mut run2, "run2 finish")
        .await
        .expect("run2 ok")
        .expect("run2 value");
    assert_eq!(out2["data"], json!({ "ok": true, "n": 42 }));
}

#[tokio::test]
async fn plan_run_plan_preserves_plan_prng_progression() {
    let script = "\
        import { fence } from \"orno\";\n\
        export const env = [\"E1\"];\n\
        export function plan() {\n\
          return {\n\
            r: [Math.random(), Math.random()],\n\
            f: fence(\"probe\"),\n\
            now: Date.now(),\n\
          };\n\
        }\n\
        export async function run() {\n\
          return { r: Math.random(), f: fence(\"in-run\") };\n\
        }\n";

    let dir_a = TempDir::new().expect("tempdir a");
    std::fs::write(dir_a.path().join("pipeline.js"), script).expect("write a");
    let vm_a = ScriptVm::load(&dir_a.path().join("pipeline.js"), &ScriptLimits::default())
        .expect("vm_a loads");

    let dir_b = TempDir::new().expect("tempdir b");
    std::fs::write(dir_b.path().join("pipeline.js"), script).expect("write b");
    let vm_b = ScriptVm::load(&dir_b.path().join("pipeline.js"), &ScriptLimits::default())
        .expect("vm_b loads");

    let plan_env = BTreeMap::from([("E1".to_string(), "one".to_string())]);
    let a1 = vm_a.plan(plan_env.clone()).expect("vm_a plan 1");
    let a2 = vm_a.plan(plan_env.clone()).expect("vm_a plan 2");

    let b1 = vm_b.plan(plan_env.clone()).expect("vm_b plan 1");
    let mut run = vm_b
        .run(params_with_id("run1", Duration::from_secs(5)))
        .expect("run starts");
    let run_out = finished_bounded(&mut run, "intervening run")
        .await
        .expect("run ok");
    assert!(run_out.is_some());
    let b2 = vm_b.plan(plan_env).expect("vm_b plan 2 after run");

    assert_eq!(a1, b1, "initial plan() outputs must match across VMs");
    assert_ne!(a2, a1, "consecutive plan() calls must advance PRNG state");
    assert_eq!(
        b2, a2,
        "intervening run() must not rewind or perturb plan() PRNG progression"
    );
}
