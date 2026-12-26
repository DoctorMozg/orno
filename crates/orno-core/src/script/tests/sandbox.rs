//! Globals, clocks and limits a script runs under.

use super::*;

#[test]
fn forbidden_globals_are_absent() {
    let value = plan_json(&pipeline_js(
        "const names = [\"fetch\",\"setTimeout\",\"setInterval\",\"setImmediate\",\
         \"clearTimeout\",\"process\",\"require\",\"module\",\"exports\",\
         \"Buffer\",\"Deno\",\"Bun\",\"fs\",\"std\",\"os\",\"print\",\"XMLHttpRequest\",\
         \"WebSocket\",\"WebAssembly\",\"__orno_host\"]; \
         return Object.fromEntries(names.map((n) => [n, typeof globalThis[n]]));",
    ))
    .expect("plans");
    let present: Vec<_> = value
        .as_object()
        .expect("object")
        .iter()
        .filter(|(_, t)| *t != "undefined")
        .collect();
    assert!(present.is_empty(), "forbidden globals present: {present:?}");
}

#[test]
fn host_handoff_global_is_gone_after_load() {
    let value =
        plan_json(&pipeline_js("return { t: typeof globalThis.__orno_host };")).expect("plans");
    assert_eq!(value["t"], "undefined");
}

#[test]
fn date_is_frozen_and_still_a_date() {
    let value = plan_json(&pipeline_js(
        "const a = new Date(); const b = new Date(); \
         return { now: Date.now(), same: a.getTime() === b.getTime(), \
         iso: new Date().toISOString(), explicit: new Date(\"2020-01-02T03:04:05Z\").getTime(), \
         isDate: a instanceof Date, utc: Date.UTC(2000, 0, 1) };",
    ))
    .expect("plans");
    assert_eq!(value["now"], 0);
    assert_eq!(value["same"], true);
    assert_eq!(value["iso"], "1970-01-01T00:00:00.000Z");
    assert_eq!(value["explicit"], 1_577_934_245_000_i64);
    assert_eq!(value["isDate"], true);
    assert_eq!(value["utc"], 946_684_800_000_i64);
}

#[test]
fn the_real_clock_is_unreachable_through_date() {
    let value = plan_json(&pipeline_js(
        "class Stamp extends Date {} \
         let reads = 0; \
         const target = new Proxy(function Target() {}, { \
           get(obj, prop, receiver) { \
             if (prop === \"prototype\") reads += 1; \
             return Reflect.get(obj, prop, receiver); \
           }, \
         }); \
         const constructed = Reflect.construct(Date, [], target); \
         const protoReads = reads; \
         const clock = (d) => typeof d.now === \"function\" ? d.now() : null; \
         return { parent: clock(Object.getPrototypeOf(Date)), \
         inherited: clock(Object.getPrototypeOf(Date.prototype).constructor), \
         own: clock(Date.prototype.constructor), instance: clock(new Date(5).constructor), \
         subclass: new Stamp().getTime(), isStamp: new Stamp() instanceof Stamp, \
         protoReads, constructedTime: Date.prototype.getTime.call(constructed), \
         constructedProto: Object.getPrototypeOf(constructed) === target.prototype };",
    ))
    .expect("plans");
    assert_eq!(
        value,
        json!({
            "parent": null, "inherited": null, "own": 0, "instance": 0,
            "subclass": 0, "isStamp": true,
            "protoReads": 1, "constructedTime": 0, "constructedProto": true,
        })
    );
}

#[test]
fn performance_reads_the_frozen_clock() {
    let value = plan_json(&pipeline_js(
        "return { now: performance.now(), origin: performance.timeOrigin };",
    ))
    .expect("plans");
    assert_eq!(value, json!({"now": 0, "origin": 0}));
}

#[test]
fn date_called_as_a_function_returns_the_frozen_time_as_text() {
    let value = plan_json(&pipeline_js(
        "Object.prototype.get = () => { throw new Error(\"poisoned\"); }; \
         try { \
           return { called: Date(), withArgs: Date(2020, 1), expected: new Date().toString(), \
             name: Date.name, length: Date.length, nowName: Date.now.name }; \
         } finally { \
           delete Object.prototype.get; \
         }",
    ))
    .expect("plans");
    assert_eq!(value["called"], value["expected"]);
    assert_eq!(value["withArgs"], value["expected"]);
    assert_eq!(value["name"], "Date");
    assert_eq!(value["length"], 7);
    assert_eq!(value["nowName"], "now");
}

#[test]
fn math_random_is_seeded_and_repeatable() {
    let js = pipeline_js("return { r: [Math.random(), Math.random(), Math.random()] };");
    let first = plan_json(&js).expect("plans");
    let second = plan_json(&js).expect("plans");
    assert_eq!(first, second);
    let draws: Vec<f64> = first["r"]
        .as_array()
        .expect("array")
        .iter()
        .map(|v| v.as_f64().expect("number"))
        .collect();
    assert!(draws.iter().all(|r| (0.0..1.0).contains(r)), "{draws:?}");
    assert_ne!(draws[0].to_bits(), draws[1].to_bits());
    assert_ne!(draws[1].to_bits(), draws[2].to_bits());
}

#[test]
fn console_does_not_throw_for_any_value() {
    let value = plan_json(&pipeline_js(
        "const cyc = {}; cyc.self = cyc; \
         console.log(\"a\", 1, {b: 2}, cyc, undefined, null); console.info(\"i\"); \
         console.warn(\"w\"); console.error(\"e\"); console.debug(\"d\"); return { ok: true };",
    ))
    .expect("plans");
    assert_eq!(value["ok"], true);
}

#[test]
fn runaway_loop_in_plan_is_a_typed_timeout() {
    let dir = TempDir::new().expect("tempdir");
    let vm = load_in(&dir, &pipeline_js("while (true) {}")).expect("loads");
    let started = Instant::now();
    let err = vm.plan(env()).expect_err("must time out");
    assert!(
        matches!(
            err,
            ScriptError::Timeout {
                phase: "plan()",
                ..
            }
        ),
        "{err:?}"
    );
    assert!(
        started.elapsed() < Duration::from_secs(5),
        "took {:?}",
        started.elapsed()
    );
}

#[test]
fn plan_runaway_microtask_chain_fails_instead_of_returning_spec() {
    let dir = TempDir::new().expect("tempdir");
    let js = pipeline_js(&format!(
        "const resolved = Promise.resolve();\n\
         let step = 0;\n\
         function spin() {{\n\
           step += 1;\n\
           resolved.then(spin);\n\
           if (step % 2000 === 0) resolved.then(spin);\n\
         }}\n\
         for (let i = 0; i < 10; i++) spin();\n\
         return {{ {BUDGET} }};"
    ));
    let vm = load_in(&dir, &js).expect("loads");
    let err = vm
        .plan(env())
        .expect_err("runaway microtask chain in plan() must fail");
    assert!(
        matches!(
            err,
            ScriptError::Timeout {
                phase: "plan()",
                ..
            }
        ),
        "{err:?}"
    );
}

#[test]
fn plan_self_requeuing_microtask_chain_times_out_under_plan_deadline() {
    let dir = TempDir::new().expect("tempdir");
    let js = pipeline_js(&format!(
        "Promise.resolve().then(function loop() {{\n\
           return Promise.resolve().then(loop);\n\
         }});\n\
         return {{ {BUDGET} }};"
    ));
    write(dir.path(), "pipeline.js", &js);
    let limit = Duration::from_millis(100);
    let limits = ScriptLimits {
        plan_deadline: limit,
        ..short_limits()
    };
    let vm = ScriptVm::load(&dir.path().join("pipeline.js"), &limits).expect("loads");
    let err = vm
        .plan(env())
        .expect_err("self-requeuing microtask chain in plan() must time out");
    assert!(
        matches!(
            err,
            ScriptError::Timeout {
                phase: "plan()",
                limit: actual,
            } if actual == limit
        ),
        "expected plan() timeout, got {err:?}"
    );
}

#[test]
fn plan_microtask_oom_is_classified_as_memory_limit() {
    let dir = TempDir::new().expect("tempdir");
    let js = pipeline_js(&format!(
        "Promise.resolve().then(() => {{\n\
           const a = [];\n\
           while (true) a.push(\"x\".repeat(65536));\n\
         }});\n\
         return {{ {BUDGET} }};"
    ));
    write(dir.path(), "pipeline.js", &js);
    let memory_bytes = 4 * 1024 * 1024;
    let limits = ScriptLimits {
        memory_bytes,
        ..short_limits()
    };
    let vm = ScriptVm::load(&dir.path().join("pipeline.js"), &limits).expect("loads");
    let err = vm
        .plan(env())
        .expect_err("OOM in microtask queued by plan() must report MemoryLimit");
    assert!(
        matches!(
            err,
            ScriptError::MemoryLimit { limit_bytes } if limit_bytes == memory_bytes
        ),
        "expected MemoryLimit({memory_bytes}), got {err:?}"
    );
}

#[test]
fn a_script_cannot_catch_its_way_out_of_the_deadline() {
    let dir = TempDir::new().expect("tempdir");
    let vm = load_in(
        &dir,
        &pipeline_js("try { while (true) {} } catch (e) { return {}; }"),
    )
    .expect("loads");
    assert!(matches!(vm.plan(env()), Err(ScriptError::Timeout { .. })));
}

#[test]
fn runaway_loop_at_module_top_level_times_out_the_load() {
    let dir = TempDir::new().expect("tempdir");
    let err = load_in(&dir, "while (true) {}\nexport function plan() {}")
        .err()
        .expect("load must fail");
    assert!(
        matches!(
            err,
            ScriptError::Timeout {
                phase: "module load",
                ..
            }
        ),
        "{err:?}"
    );
}

fn load_bounded(path: &Path, limits: &ScriptLimits) -> Result<(), ScriptError> {
    let path = path.to_path_buf();
    let limits = limits.clone();
    let (tx, rx) = std::sync::mpsc::channel();
    let handle = std::thread::spawn(move || {
        let result = ScriptVm::load(&path, &limits).map(|_| ());
        drop(tx.send(result));
    });
    match rx.recv_timeout(Duration::from_secs(2)) {
        Ok(result) => {
            handle.join().expect("load thread panicked");
            result
        },
        Err(std::sync::mpsc::RecvTimeoutError::Disconnected) => {
            handle.join().expect("load thread panicked");
            unreachable!("load thread exited without sending result");
        },
        Err(std::sync::mpsc::RecvTimeoutError::Timeout) => {
            panic!("timed out waiting for ScriptVm::load to enforce load_deadline");
        },
    }
}

#[test]
fn nonterminating_env_getter_times_out_under_load_deadline() {
    let dir = TempDir::new().expect("tempdir");
    write(
        dir.path(),
        "pipeline.js",
        "const arr = [\"A\"];\n\
         Object.defineProperty(arr, 0, { get() { while (true) {} } });\n\
         export const env = arr;\n\
         export function plan() { return {}; }\n\
         export async function run() { return \"ok\"; }\n",
    );
    let limit = Duration::from_millis(100);
    let limits = ScriptLimits {
        load_deadline: limit,
        ..short_limits()
    };
    let err = load_bounded(&dir.path().join("pipeline.js"), &limits)
        .expect_err("nonterminating env getter must time out");
    assert!(
        matches!(
            err,
            ScriptError::Timeout {
                phase: "module load",
                limit: actual,
            } if actual == limit
        ),
        "expected module load timeout, got {err:?}"
    );
}

#[test]
fn env_export_getter_rejecting_microtask_fails_load() {
    let dir = TempDir::new().expect("tempdir");
    write(
        dir.path(),
        "pipeline.js",
        "const arr = [\"A\"];\n\
         Object.defineProperty(arr, 0, {\n\
           get() {\n\
             queueMicrotask(() => {\n\
               throw new Error(\"getter microtask boom\");\n\
             });\n\
             return \"A\";\n\
           },\n\
         });\n\
         export const env = arr;\n\
         export function plan() { return {}; }\n\
         export async function run() { return \"ok\"; }\n",
    );
    let err = ScriptVm::load(&dir.path().join("pipeline.js"), &short_limits())
        .err()
        .expect("microtask failure queued by env getter must fail load");
    match err {
        ScriptError::Exception { message, .. } => {
            assert!(message.contains("getter microtask boom"), "{message}");
        },
        other => panic!("expected ScriptError::Exception, got {other:?}"),
    }
}

#[test]
fn memory_blowup_is_a_typed_error() {
    let dir = TempDir::new().expect("tempdir");
    write(
        dir.path(),
        "pipeline.js",
        &pipeline_js("const keep = []; for (;;) keep.push(\"x\".repeat(1 << 20) + keep.length);"),
    );
    // Filling the heap takes most of a second on a busy machine, so the memory
    // limit needs room to fire before the deadline does.
    let limits = ScriptLimits {
        plan_deadline: Duration::from_secs(30),
        ..ScriptLimits::default()
    };
    let vm = ScriptVm::load(&dir.path().join("pipeline.js"), &limits).expect("loads");
    let err = vm.plan(env()).expect_err("must hit the memory limit");
    assert!(matches!(err, ScriptError::MemoryLimit { .. }), "{err:?}");
}

#[test]
fn deep_recursion_is_a_catchable_exception_not_a_crash() {
    let dir = TempDir::new().expect("tempdir");
    let vm = load_in(
        &dir,
        &pipeline_js("const f = (n) => f(n + 1) + 1; f(0); return {};"),
    )
    .expect("loads");
    let Err(ScriptError::Exception { message, .. }) = vm.plan(env()) else {
        panic!("expected a stack overflow exception");
    };
    assert!(message.to_lowercase().contains("stack"), "{message}");
}

#[test]
fn cancel_stops_a_running_plan() {
    let dir = TempDir::new().expect("tempdir");
    write(dir.path(), "pipeline.js", &pipeline_js("while (true) {}"));
    let limits = ScriptLimits {
        plan_deadline: Duration::from_secs(30),
        ..ScriptLimits::default()
    };
    let vm = ScriptVm::load(&dir.path().join("pipeline.js"), &limits).expect("loads");
    let flag = vm.cancel_flag();
    let stopper = std::thread::spawn(move || {
        std::thread::sleep(Duration::from_millis(100));
        flag.store(true, std::sync::atomic::Ordering::Relaxed);
    });
    let err = vm.plan(env()).expect_err("cancelled");
    stopper.join().expect("stopper");
    assert!(matches!(err, ScriptError::Cancelled), "{err:?}");
}
