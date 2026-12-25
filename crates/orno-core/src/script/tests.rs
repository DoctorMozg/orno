use std::collections::BTreeMap;
use std::path::Path;
use std::time::{Duration, Instant};

use rstest::rstest;
use serde_json::json;
use tempfile::TempDir;

use super::{ScriptLimits, ScriptVm};
use crate::error::ScriptError;
use crate::pipeline::PipelineSpec;

const BUDGET: &str = "budget: { max_agent_calls: 3, timeout_secs: 60 }";

fn write(dir: &Path, name: &str, body: &str) {
    let path = dir.join(name);
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent).expect("mkdir");
    }
    std::fs::write(path, body).expect("write fixture");
}

fn short_limits() -> ScriptLimits {
    ScriptLimits {
        load_deadline: Duration::from_secs(1),
        plan_deadline: Duration::from_secs(1),
        ..ScriptLimits::default()
    }
}

/// A pipeline file with `env = [E1]`, `secrets = [TOKEN]` and `body` as `plan()`.
fn pipeline_js(body: &str) -> String {
    format!(
        "import {{ file, secret }} from \"orno\";\n\
         export const env = [\"E1\"];\n\
         export const secrets = [\"TOKEN\"];\n\
         export function plan(ctx) {{ {body} }}\n"
    )
}

fn load_in(dir: &TempDir, js: &str) -> Result<ScriptVm, ScriptError> {
    write(dir.path(), "pipeline.js", js);
    ScriptVm::load(&dir.path().join("pipeline.js"), &short_limits())
}

fn env() -> BTreeMap<String, String> {
    BTreeMap::from([("E1".to_string(), "one".to_string())])
}

/// Load `js` and return what `plan()` produced, as JSON.
fn plan_json(js: &str) -> Result<serde_json::Value, ScriptError> {
    let dir = TempDir::new().expect("tempdir");
    load_in(&dir, js)?.plan(env())
}

fn plan_spec(body: &str) -> Result<PipelineSpec, String> {
    let dir = TempDir::new().expect("tempdir");
    let vm = load_in(&dir, &pipeline_js(body)).map_err(|e| e.to_string())?;
    let value = vm.plan(env()).map_err(|e| e.to_string())?;
    PipelineSpec::from_plan_value(value, &vm.declared().secrets).map_err(|e| e.to_string())
}

const AGENT: &str = "{ model: \"m\", provider: \"openai\", policy: { max_iterations: 3, \
    max_total_tokens: 1000, max_tool_calls: 0, max_subagent_depth: 0, allow_mutations: false, \
    allow_network: false, max_parse_retries: 0 } }";

mod spec {
    use super::*;

    #[test]
    fn full_spec_loads_and_prints_secrets_as_handles() {
        let body = format!(
            "return {{ {BUDGET}, agents: {{ triage: {AGENT} }}, \
             mcp_servers: {{ git: {{ transport: \"stdio\", command: [\"git-mcp\"], \
             env: {{ TOKEN: secret(\"TOKEN\") }} }} }}, \
             commands: {{ build: {{ argv: [\"make\", ctx.env.E1], timeout_secs: 30, \
             env: {{ K: secret(\"TOKEN\") }} }} }} }};"
        );
        let spec = plan_spec(&body).expect("valid spec");
        assert_eq!(spec.commands["build"].argv, ["make", "one"]);
        let printed = spec.to_plan_value().expect("prints");
        assert_eq!(
            printed["commands"]["build"]["env"]["K"],
            json!({ "$secret": "TOKEN" })
        );
        assert_eq!(
            printed["mcp_servers"]["git"]["env"]["TOKEN"],
            json!({ "$secret": "TOKEN" })
        );
        assert!(!printed.to_string().contains("secrets."), "{printed}");
    }

    #[rstest]
    #[case::zero_budget(
        "return { budget: { max_agent_calls: 0, timeout_secs: 60 } };",
        "budget.max_agent_calls"
    )]
    #[case::missing_budget("return {};", "budget")]
    #[case::unknown_field(
        "return { budget: { max_agent_calls: 1, timeout_secs: 1 }, nodes: [] };",
        "nodes"
    )]
    #[case::wrong_type(
        "return { budget: { max_agent_calls: \"1\", timeout_secs: 1 } };",
        "budget.max_agent_calls"
    )]
    #[case::empty_argv(
        "return { budget: { max_agent_calls: 1, timeout_secs: 1 }, commands: { c: { argv: [] } } };",
        "commands.c.argv"
    )]
    #[case::secret_as_argv(
        "return { budget: { max_agent_calls: 1, timeout_secs: 1 }, commands: { c: { argv: [secret(\"TOKEN\")] } } };",
        "commands.c.argv"
    )]
    #[case::secret_in_system_prompt(
        "return { budget: { max_agent_calls: 1, timeout_secs: 1 }, \
         agents: { a: { ...AGENT_BASE, system: secret(\"TOKEN\") } } };",
        "agents.a.system"
    )]
    #[case::subagent_unknown(
        "return { budget: { max_agent_calls: 1, timeout_secs: 1 }, \
         agents: { a: { ...AGENT_BASE, allowed_tools: [\"subagent.ghost\"], \
         policy: { ...AGENT_BASE.policy, max_tool_calls: 1, max_subagent_depth: 1 } } } };",
        "undeclared agent `ghost`"
    )]
    #[case::mcp_name_collision(
        "return { budget: { max_agent_calls: 1, timeout_secs: 1 }, mcp_servers: { \
         foo: { transport: \"stdio\", command: [\"a\"] }, \
         foo_bar: { transport: \"stdio\", command: [\"b\"] } } };",
        "underscore-prefix"
    )]
    #[case::cost_cap_without_price(
        "return { budget: { max_agent_calls: 1, timeout_secs: 1, max_cost_usd: 2 }, \
         agents: { a: AGENT_BASE } };",
        "agents.a has no `price`"
    )]
    #[case::compose_down(
        "return { budget: { max_agent_calls: 1, timeout_secs: 1 }, agents: { \
         parent: { ...AGENT_BASE, allowed_tools: [\"subagent.child\"], \
           policy: { ...AGENT_BASE.policy, max_tool_calls: 1, max_subagent_depth: 2 } }, \
         child: { ...AGENT_BASE, policy: { ...AGENT_BASE.policy, allow_network: true } } } };",
        "cannot delegate to `child`"
    )]
    fn invalid_spec_is_rejected_with_its_location(#[case] body: &str, #[case] needle: &str) {
        let body = format!("const AGENT_BASE = {AGENT}; {body}");
        let err = plan_spec(&body).expect_err("spec must be rejected");
        assert!(err.contains(needle), "expected `{needle}` in:\n{err}");
    }

    #[test]
    fn a_secret_prefix_survives_into_the_spec() {
        let body = format!(
            "return {{ {BUDGET}, commands: {{ c: {{ argv: [\"true\"], \
             env: {{ AUTH: secret(\"TOKEN\", {{ prefix: \"Bearer \" }}) }} }} }} }};"
        );
        let printed = plan_spec(&body)
            .expect("valid")
            .to_plan_value()
            .expect("prints");
        assert_eq!(
            printed["commands"]["c"]["env"]["AUTH"],
            json!({ "$secret": "TOKEN", "prefix": "Bearer " })
        );
    }

    #[rstest]
    #[case::not_a_string("{ prefix: 1 }", "prefix")]
    #[case::unknown_option("{ suffix: \"x\" }", "suffix")]
    fn bad_secret_options_fail_inside_plan(#[case] opts: &str, #[case] needle: &str) {
        let err = plan_spec(&format!("secret(\"TOKEN\", {opts}); return {{}};"))
            .expect_err("bad options");
        assert!(err.contains(needle), "{err}");
    }

    #[test]
    fn undeclared_secret_fails_inside_plan() {
        let err = plan_spec("secret(\"NOPE\"); return {};").expect_err("undeclared");
        assert!(
            err.contains("NOPE") && err.contains("not declared"),
            "{err}"
        );
    }

    #[test]
    fn forged_handle_for_an_undeclared_secret_is_caught_by_the_spec() {
        let err = plan_spec(&format!(
            "return {{ {BUDGET}, commands: {{ c: {{ argv: [\"x\"], env: {{ A: {{ $secret: \"NOPE\" }} }} }} }} }};"
        ))
        .expect_err("forged handle");
        assert!(
            err.contains("commands.c.env.A") && err.contains("NOPE"),
            "{err}"
        );
    }

    #[test]
    fn printed_spec_is_deterministic() {
        let body = format!("return {{ {BUDGET}, agents: {{ b: {AGENT}, a: {AGENT} }} }};");
        let first = plan_spec(&body)
            .expect("valid")
            .to_plan_value()
            .expect("prints");
        let second = plan_spec(&body)
            .expect("valid")
            .to_plan_value()
            .expect("prints");
        assert_eq!(first.to_string(), second.to_string());
        let keys: Vec<&String> = first["agents"]
            .as_object()
            .expect("object")
            .keys()
            .collect();
        assert_eq!(keys, ["a", "b"]);
    }
}

mod modules {
    use super::*;

    fn rejection(dir: &TempDir, js: &str) -> (String, String) {
        match load_in(dir, js) {
            Err(ScriptError::ModuleRejected {
                specifier, reason, ..
            }) => (specifier, reason),
            Err(other) => panic!("expected ModuleRejected, got {other:?}"),
            Ok(_) => panic!("import must be rejected"),
        }
    }

    #[test]
    fn relative_imports_inside_the_directory_work() {
        let dir = TempDir::new().expect("tempdir");
        write(
            dir.path(),
            "lib/prompts.js",
            "import { base } from \"../shared.js\"; export const p = base + \"!\";",
        );
        write(dir.path(), "shared.js", "export const base = \"hi\";");
        let js = format!(
            "import {{ p }} from \"./lib/prompts.js\";\n\
             export function plan() {{ return {{ {BUDGET}, commands: {{ c: {{ argv: [p] }} }} }}; }}"
        );
        let value = load_in(&dir, &js)
            .expect("loads")
            .plan(BTreeMap::new())
            .expect("plans");
        assert_eq!(value["commands"]["c"]["argv"], json!(["hi!"]));
    }

    #[rstest]
    #[case::parent_escape("../outside.js")]
    #[case::absolute("/etc/passwd.js")]
    #[case::bare("lodash")]
    #[case::node_builtin("node:fs")]
    #[case::url("https://example.com/x.js")]
    fn forbidden_specifier_is_rejected(#[case] specifier: &str) {
        let dir = TempDir::new().expect("tempdir");
        let outside = dir.path().join("outside.js");
        let work = dir.path().join("work");
        write(&work, "pipeline.js", "");
        std::fs::write(outside, "export const x = 1;").expect("write");
        let js = format!("import \"{specifier}\";\nexport function plan() {{ return {{}}; }}");
        write(&work, "pipeline.js", &js);
        let err = ScriptVm::load(&work.join("pipeline.js"), &short_limits()).err();
        let Some(ScriptError::ModuleRejected { specifier: got, .. }) = err else {
            panic!("expected ModuleRejected, got {err:?}");
        };
        assert_eq!(got, specifier);
    }

    #[test]
    fn non_js_extension_is_rejected() {
        let dir = TempDir::new().expect("tempdir");
        write(dir.path(), "data.json", "{}");
        let (_, reason) = rejection(&dir, "import \"./data.json\";\nexport function plan() {}");
        assert!(reason.contains(".js"), "{reason}");
    }

    #[test]
    fn builtin_orno_import_with_non_empty_attributes_is_rejected() {
        let dir = TempDir::new().expect("tempdir");
        let js = "import \"orno\" with { type: \"json\" };\n\
                  export function plan() { return {}; }\n";
        let (specifier, reason) = rejection(&dir, js);
        assert_eq!(specifier, "orno");
        assert!(reason.contains("attributes"), "{reason}");
    }

    #[cfg(unix)]
    #[test]
    fn symlink_leaving_the_directory_is_rejected() {
        let dir = TempDir::new().expect("tempdir");
        let outside = TempDir::new().expect("outside");
        write(outside.path(), "evil.js", "export const x = 1;");
        std::os::unix::fs::symlink(outside.path().join("evil.js"), dir.path().join("link.js"))
            .expect("symlink");
        let (specifier, reason) =
            rejection(&dir, "import \"./link.js\";\nexport function plan() {}");
        assert_eq!(specifier, "./link.js");
        assert!(reason.contains("outside"), "{reason}");
    }

    #[test]
    fn file_reads_text_and_json_inside_the_directory() {
        let dir = TempDir::new().expect("tempdir");
        write(dir.path(), "prompts/a.txt", "hello");
        write(dir.path(), "cfg.json", "{\"n\": 2}");
        let value = load_in(
            &dir,
            &pipeline_js("return { text: file(\"prompts/a.txt\"), n: file.json(\"cfg.json\").n };"),
        )
        .expect("loads")
        .plan(env())
        .expect("plans");
        assert_eq!(value, json!({ "text": "hello", "n": 2 }));
    }

    #[test]
    fn bare_import_with_attributes_reports_path_policy_reason() {
        let dir = TempDir::new().expect("tempdir");
        let js = "import \"lodash\" with { type: \"json\" };\n\
                  export function plan() { return {}; }\n";
        let (specifier, reason) = rejection(&dir, js);
        assert_eq!(specifier, "lodash");
        assert!(
            reason.contains("relative paths inside the pipeline directory"),
            "{reason}"
        );
        assert!(!reason.contains("attributes"), "{reason}");
    }

    #[test]
    fn relative_import_with_attributes_loads_while_orno_with_attributes_is_rejected() {
        let dir = TempDir::new().expect("tempdir");
        write(dir.path(), "helper.js", "export const x = 42;");
        let rel_js = "import { x } from \"./helper.js\" with { type: \"js\" };\n\
                      export function plan() { return { x }; }\n";
        let value = load_in(&dir, rel_js)
            .expect("relative .js import with attributes must load")
            .plan(BTreeMap::new())
            .expect("plans");
        assert_eq!(value, json!({ "x": 42 }));

        let orno_js = "import { file } from \"orno\" with { type: \"json\" };\n\
                       export function plan() { return { t: typeof file }; }\n";
        let (specifier, reason) = rejection(&dir, orno_js);
        assert_eq!(specifier, "orno");
        assert!(reason.contains("attributes"), "{reason}");
    }

    fn deep_pipeline_dir(root: &Path) -> std::path::PathBuf {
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

    #[test]
    fn deep_path_parent_escape_import_is_rejected_as_module_rejected() {
        let dir = TempDir::new().expect("tempdir");
        let work = deep_pipeline_dir(dir.path());
        let parent = work.parent().expect("deep parent");
        write(parent, "outside.js", "export const x = 1;");
        write(
            &work,
            "pipeline.js",
            "import \"../outside.js\";\nexport function plan() { return {}; }\n",
        );

        let err = ScriptVm::load(&work.join("pipeline.js"), &short_limits())
            .err()
            .expect("parent escape import in deep directory must be rejected");
        match err {
            ScriptError::ModuleRejected {
                importer,
                specifier,
                reason,
            } => {
                assert!(importer.ends_with("pipeline.js"), "{importer}");
                assert!(importer.len() > 260, "{importer}");
                assert_eq!(specifier, "../outside.js");
                assert!(reason.contains("outside"), "{reason}");
            },
            other => panic!("expected ModuleRejected, got {other:?}"),
        }
    }

    #[test]
    fn deep_path_builtin_orno_import_with_attributes_is_rejected_as_module_rejected() {
        let dir = TempDir::new().expect("tempdir");
        let work = deep_pipeline_dir(dir.path());
        write(
            &work,
            "pipeline.js",
            "import { file } from \"orno\" with { type: \"json\" };\n\
             export function plan() { return { t: typeof file }; }\n",
        );

        let err = ScriptVm::load(&work.join("pipeline.js"), &short_limits())
            .err()
            .expect("orno import with attributes in deep directory must be rejected");
        match err {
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

    #[cfg(unix)]
    #[test]
    fn trailing_slash_on_regular_file_fails_in_file_helper() {
        let dir = TempDir::new().expect("tempdir");
        write(dir.path(), "note.txt", "secret-note");
        let vm = load_in(&dir, &pipeline_js("return { v: file(\"note.txt/\") };")).expect("loads");
        let Err(ScriptError::Exception { message, .. }) = vm.plan(env()) else {
            panic!("file(\"note.txt/\") must throw instead of reading note.txt");
        };
        assert!(message.contains("note.txt/"), "{message}");
        assert!(!message.contains("secret-note"), "{message}");
    }

    #[rstest]
    #[case::parent("file(\"../x\")", "")]
    #[case::absolute("file(\"/etc/hostname\")", "relative")]
    #[case::missing("file(\"nope.txt\")", "nope.txt")]
    #[case::bad_json("file.json(\"bad.json\")", "file.json")]
    fn file_failures_throw(#[case] call: &str, #[case] needle: &str) {
        let dir = TempDir::new().expect("tempdir");
        write(dir.path(), "bad.json", "{oops");
        let vm = load_in(&dir, &pipeline_js(&format!("{call}; return {{}};"))).expect("loads");
        let Err(ScriptError::Exception { message, .. }) = vm.plan(env()) else {
            panic!("expected a JS exception");
        };
        assert!(message.contains(needle), "{message}");
    }
}

mod sandbox {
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
            &pipeline_js(
                "const keep = []; for (;;) keep.push(\"x\".repeat(1 << 20) + keep.length);",
            ),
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
}

mod context {
    use super::*;

    #[test]
    fn ordinary_plan_exception_with_memory_error_text_preserves_healthy_state() {
        let dir = TempDir::new().expect("tempdir");
        let vm = load_in(
            &dir,
            r"export const env = ['E1'];
              let count = 0;
              export function plan(ctx) {
                count++;
                if (ctx.env.E1 === 'fail') throw new Error('provider says out of memory');
                return { count };
              }",
        )
        .expect("pipeline loads");
        assert_eq!(
            vm.plan(env()).expect("first plan ok"),
            json!({ "count": 1 })
        );

        let error = vm
            .plan(BTreeMap::from([("E1".to_owned(), "fail".to_owned())]))
            .expect_err("pipeline throws");
        let after = vm.plan(env()).expect("plan after ordinary exception");
        assert!(
            matches!(error, ScriptError::Exception { ref message, .. } if message.contains("provider says out of memory"))
                && after == json!({ "count": 3 }),
            "expected a JS exception and retained plan state, got {error:?} and {after}"
        );
    }

    #[test]
    fn declared_env_reaches_ctx_and_run_id_is_fixed() {
        let value = plan_json(&pipeline_js(
            "return { e1: ctx.env.E1, keys: Object.keys(ctx.env), run: ctx.run.id, \
             frozen: Object.isFrozen(ctx) };",
        ))
        .expect("plans");
        assert_eq!(
            value,
            json!({ "e1": "one", "keys": ["E1"], "run": "plan", "frozen": true })
        );
    }

    #[test]
    fn undeclared_env_name_throws_naming_it() {
        let dir = TempDir::new().expect("tempdir");
        let vm = load_in(&dir, &pipeline_js("return { x: ctx.env.OTHER };")).expect("loads");
        let Err(ScriptError::Exception { message, .. }) = vm.plan(env()) else {
            panic!("expected a JS exception");
        };
        assert!(
            message.contains("OTHER") && message.contains("not declared"),
            "{message}"
        );
    }

    #[test]
    fn declared_names_are_reported() {
        let dir = TempDir::new().expect("tempdir");
        let vm = load_in(&dir, &pipeline_js("return {};")).expect("loads");
        assert_eq!(vm.declared().env, ["E1"]);
        assert_eq!(vm.declared().secrets, ["TOKEN"]);
    }

    #[test]
    fn secret_cannot_be_called_while_the_module_loads() {
        let dir = TempDir::new().expect("tempdir");
        let err = load_in(
            &dir,
            "import { secret } from \"orno\";\nexport const secrets = [\"T\"];\nsecret(\"T\");\nexport function plan() {}",
        )
        .err()
        .expect("load must fail");
        assert!(err.to_string().contains("inside plan()"), "{err}");
    }
}

mod schema_helper {
    use super::*;

    #[test]
    fn composes_a_valid_output_schema() {
        let js = format!(
            r#"import {{ schema as s }} from "orno";
            const base = {AGENT};
            export function plan() {{
              return {{
                {BUDGET},
                agents: {{
                  review: {{
                    ...base,
                    policy: {{ ...base.policy, max_tool_calls: 1 }},
                    output_schema: s.object({{
                      findings: s.array(s.object({{
                        message: s.string(),
                        line: s.integer(),
                        confidence: s.optional(s.number())
                      }})),
                      verdict: s.enum(["ok", "block"]),
                      verified: s.boolean(),
                      metadata: s.optional({{ type: ["object", "null"] }}),
                      missing: s.null(),
                      ["__proto__"]: s.optional(s.string())
                    }})
                  }}
                }}
              }};
            }}"#
        );
        let value = plan_json(&js).expect("plans");
        let spec = PipelineSpec::from_plan_value(value, &[]).expect("valid spec");
        assert_eq!(
            spec.agents["review"].output_schema,
            Some(json!({
                "type": "object",
                "properties": {
                    "findings": {
                        "type": "array",
                        "items": {
                            "type": "object",
                            "properties": {
                                "message": { "type": "string" },
                                "line": { "type": "integer" },
                                "confidence": { "type": "number" }
                            },
                            "required": ["message", "line"],
                            "additionalProperties": false
                        }
                    },
                    "verdict": { "type": "string", "enum": ["ok", "block"] },
                    "verified": { "type": "boolean" },
                    "metadata": { "type": ["object", "null"] },
                    "missing": { "type": "null" },
                    "__proto__": { "type": "string" }
                },
                "required": ["findings", "verdict", "verified", "missing"],
                "additionalProperties": false
            }))
        );
    }

    #[rstest]
    #[case::invalid_shape("s.object([])", "schema.object")]
    #[case::invalid_property("s.object({ findings: 'string' })", "findings")]
    #[case::optional_item("s.array(s.optional(s.string()))", "object fields")]
    #[case::optional_twice("s.optional(s.optional(s.string()))", "object fields")]
    #[case::empty_enum("s.enum([])", "non-empty")]
    #[case::non_string_enum("s.enum(['ok', 1])", "strings")]
    #[case::sparse_enum("s.enum(['ok', , 'block'])", "strings")]
    #[case::duplicate_enum("s.enum(['ok', 'ok'])", "unique")]
    fn rejects_invalid_builder_arguments(#[case] expression: &str, #[case] expected: &str) {
        let js = format!(
            "import {{ schema as s }} from \"orno\";\n\
             export function plan() {{ return {expression}; }}"
        );
        let Err(ScriptError::Exception { message, .. }) = plan_json(&js) else {
            panic!("expected a JS exception");
        };
        assert!(message.contains(expected), "{message}");
    }
}

mod exports {
    use super::*;

    #[rstest]
    #[case::no_plan("export const env = [];", "plan")]
    #[case::plan_not_a_function("export const plan = 5;", "plan")]
    fn missing_plan_is_reported(#[case] js: &str, #[case] name: &str) {
        let dir = TempDir::new().expect("tempdir");
        let err = load_in(&dir, js).err().expect("load must fail");
        assert!(
            matches!(err, ScriptError::MissingExport { name: n } if n == name),
            "{err:?}"
        );
    }

    #[rstest]
    #[case::not_an_array("export const env = \"A\";", "env", "array")]
    #[case::non_string_item("export const env = [1];", "env", "not a string")]
    #[case::bad_name(
        "export const secrets = [\"A-B\"];",
        "secrets",
        "not a valid variable name"
    )]
    #[case::duplicate("export const env = [\"A\", \"A\"];", "env", "twice")]
    #[case::in_both(
        "export const env = [\"A\"]; export const secrets = [\"A\"];",
        "secrets",
        "also in `env`"
    )]
    fn malformed_declaration_is_rejected(
        #[case] decl: &str,
        #[case] export: &str,
        #[case] needle: &str,
    ) {
        let dir = TempDir::new().expect("tempdir");
        let err = load_in(&dir, &format!("{decl}\nexport function plan() {{}}"))
            .err()
            .expect("load must fail");
        let ScriptError::InvalidExport { name, reason } = &err else {
            panic!("expected InvalidExport, got {err:?}");
        };
        assert_eq!(*name, export);
        assert!(reason.contains(needle), "{reason}");
    }

    #[test]
    fn syntax_error_and_top_level_throw_are_exceptions() {
        let dir = TempDir::new().expect("tempdir");
        let err = load_in(&dir, "export function plan( {")
            .err()
            .expect("syntax");
        assert!(matches!(err, ScriptError::Exception { .. }), "{err:?}");
        let err = load_in(
            &dir,
            "throw new Error(\"boom\");\nexport function plan() {}",
        )
        .err()
        .expect("throw");
        assert!(err.to_string().contains("boom"), "{err}");
    }

    #[test]
    fn plan_throwing_carries_message_and_stack() {
        let dir = TempDir::new().expect("tempdir");
        let vm = load_in(&dir, &pipeline_js("throw new Error(\"bad plan\");")).expect("loads");
        let Err(ScriptError::Exception { message, stack }) = vm.plan(env()) else {
            panic!("expected exception");
        };
        assert_eq!(message, "bad plan");
        assert!(stack.contains("plan"), "{stack}");
    }

    #[rstest]
    #[case::async_plan("export async function plan() { return {}; }", "synchronous")]
    #[case::undefined("export function plan() {}", "undefined")]
    #[case::cyclic("export function plan() { const a = {}; a.a = a; return a; }", "")]
    fn unusable_plan_result_is_typed(#[case] js: &str, #[case] needle: &str) {
        let dir = TempDir::new().expect("tempdir");
        let vm = load_in(&dir, js).expect("loads");
        let err = vm.plan(BTreeMap::new()).expect_err("unusable result");
        let ScriptError::PlanResult { reason } = &err else {
            // A cyclic value makes JSON.stringify throw, which is an exception.
            assert!(matches!(err, ScriptError::Exception { .. }), "{err:?}");
            return;
        };
        assert!(reason.contains(needle), "{reason}");
    }

    #[test]
    fn missing_pipeline_file_is_an_io_error() {
        let err = ScriptVm::load(Path::new("/nonexistent/p.js"), &short_limits())
            .err()
            .expect("must fail");
        assert!(matches!(err, ScriptError::Io { .. }), "{err:?}");
    }

    #[rstest::rstest]
    #[case::yaml("pipeline.yaml")]
    #[case::yml("pipeline.yml")]
    #[case::no_extension("pipeline")]
    fn non_js_pipeline_is_refused_before_reading(#[case] name: &str) {
        let dir = TempDir::new().expect("tempdir");
        write(dir.path(), name, "export function plan() { return {}; }");

        let err = ScriptVm::load(&dir.path().join(name), &short_limits())
            .err()
            .expect("must fail");

        match err {
            ScriptError::NotAScript { path } => assert!(path.ends_with(name), "{path}"),
            other => panic!("expected NotAScript, got {other:?}"),
        }
    }

    #[test]
    fn mjs_pipeline_loads() {
        let dir = TempDir::new().expect("tempdir");
        write(dir.path(), "pipeline.mjs", &pipeline_js("return {};"));
        ScriptVm::load(&dir.path().join("pipeline.mjs"), &short_limits())
            .expect("an .mjs file loads");
    }

    #[test]
    fn vm_can_plan_repeatedly_and_loads_are_independent() {
        let dir = TempDir::new().expect("tempdir");
        let vm = load_in(&dir, &pipeline_js("return { r: Math.random() };")).expect("loads");
        let a = vm.plan(env()).expect("plan 1");
        let b = vm.plan(env()).expect("plan 2");
        assert_ne!(a, b, "the PRNG advances within one VM");
        let other = load_in(&dir, &pipeline_js("return { r: Math.random() };")).expect("loads");
        assert_eq!(
            other.plan(env()).expect("fresh vm"),
            a,
            "a new VM restarts the sequence"
        );
    }
}

mod bootstrap_isolation {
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

        let captured_before =
            tracing::dispatcher::with_default(&scoped_dispatch(subscriber), || {
                let vm = load_in(&dir, &js).expect("loads");
                let value = vm.plan(BTreeMap::new()).expect("plans");
                let spec = PipelineSpec::from_plan_value(value, &vm.declared().secrets)
                    .expect("valid spec");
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
        let spec =
            PipelineSpec::from_plan_value(value, &vm.declared().secrets).expect("valid spec");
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
        let spec =
            PipelineSpec::from_plan_value(value, &vm.declared().secrets).expect("valid spec");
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
                        || message
                            == "deferred JS console records exceeded their retained bytes limit"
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

        let captured_before = tracing::dispatcher::with_default(
            &scoped_dispatch(subscriber),
            || {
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
                let spec = PipelineSpec::from_plan_value(value, &vm.declared().secrets)
                    .expect("valid spec");
                let before = String::from_utf8(buf.lock().expect("lock").clone()).expect("utf8");
                vm.admit_console(&spec, &redactor);
                before
            },
        );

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
}

#[cfg(unix)]
mod jail_isolation {
    use std::os::unix::fs::symlink;

    use super::*;
    use crate::script::jail::PipelineDir;

    #[test]
    fn parent_swap_between_resolve_and_read_module_is_rejected() {
        let outer = TempDir::new().expect("outer");
        let root = outer.path().join("root");
        let outside = outer.path().join("outside");
        write(
            &root,
            "pipeline.js",
            "export function plan() { return {}; }",
        );
        write(&root, "sub/helper.js", "export const v = \"inside\";");
        write(
            &outside,
            "helper.js",
            "export const v = \"OUTSIDE_SENTINEL\";",
        );

        let (jail, main) = PipelineDir::of_file(&root.join("pipeline.js")).expect("jail");
        let from_dir = main.parent().expect("parent");
        let resolved = jail
            .resolve(from_dir, "./sub/helper.js")
            .expect("resolve inside");

        std::fs::rename(root.join("sub"), outer.path().join("sub_old")).expect("rename sub");
        symlink(&outside, root.join("sub")).expect("symlink sub to outside");

        let result = jail.read_module(&resolved);
        assert!(
            result.is_err(),
            "parent swap between resolve and read_module must be rejected, got: {result:?}"
        );
    }

    #[test]
    fn post_resolve_leaf_symlink_swap_is_rejected_by_read_module_while_read_text_allows_alias() {
        let dir = TempDir::new().expect("tempdir");
        write(
            dir.path(),
            "pipeline.js",
            "export function plan() { return {}; }",
        );
        write(dir.path(), "sub/helper.js", "export const v = \"module\";");
        write(dir.path(), "sub/not_a_module.txt", "NON_MODULE_TEXT");
        symlink("sub/not_a_module.txt", dir.path().join("alias.txt")).expect("alias symlink");

        let (jail, main) = PipelineDir::of_file(&dir.path().join("pipeline.js")).expect("jail");
        let from_dir = main.parent().expect("parent");
        let resolved = jail
            .resolve(from_dir, "./sub/helper.js")
            .expect("resolve helper inside root");

        let tmp_link = dir.path().join("sub/helper.tmp");
        symlink("not_a_module.txt", &tmp_link).expect("create inside-root symlink");
        std::fs::rename(&tmp_link, dir.path().join("sub/helper.js"))
            .expect("replace helper with inside-root symlink");

        let module_result = jail.read_module(&resolved);
        assert!(
            module_result.is_err(),
            "read_module must not follow post-resolution symlink: {module_result:?}"
        );
        assert_eq!(
            jail.read_text("alias.txt")
                .expect("read_text must still follow inside-root symlink"),
            "NON_MODULE_TEXT"
        );
    }

    #[test]
    fn root_symlink_swap_after_of_file_stays_anchored_to_original_dir() {
        let outer = TempDir::new().expect("outer");
        let base = outer.path().canonicalize().expect("canon outer");
        let root = base.join("root");
        let outside = base.join("outside");
        write(
            &root,
            "pipeline.js",
            "export function plan() { return {}; }",
        );
        write(&root, "inside.txt", "inside-only");
        write(&root, "helper.js", "export const v = \"inside\";");
        write(&outside, "sentinel.txt", "OUTSIDE_SENTINEL");
        write(
            &outside,
            "helper.js",
            "export const v = \"OUTSIDE_SENTINEL\";",
        );

        let (jail, main) = PipelineDir::of_file(&root.join("pipeline.js")).expect("jail");
        let helper_path = main.parent().expect("parent").join("helper.js");

        std::fs::rename(&root, base.join("root_old")).expect("rename root");
        symlink(&outside, &root).expect("symlink root to outside");

        let sentinel = jail.read_text("sentinel.txt");
        assert!(
            sentinel.is_err(),
            "swapped root symlink must not expose outside sentinel: {sentinel:?}"
        );
        assert_eq!(
            jail.read_text("inside.txt")
                .expect("anchored root read_text"),
            "inside-only"
        );
        let module = jail
            .read_module(&helper_path)
            .expect("anchored root read_module");
        assert!(!module.contains("OUTSIDE_SENTINEL"), "{module}");
        assert_eq!(module, "export const v = \"inside\";");
    }

    #[test]
    fn root_directory_swap_after_of_file_stays_anchored_to_original_dir() {
        let outer = TempDir::new().expect("outer");
        let base = outer.path().canonicalize().expect("canon outer");
        let root = base.join("root");
        let outside = base.join("outside");
        write(
            &root,
            "pipeline.js",
            "export function plan() { return {}; }",
        );
        write(&root, "inside.txt", "inside-only");
        write(&root, "helper.js", "export const v = \"inside\";");
        write(&outside, "sentinel.txt", "OUTSIDE_SENTINEL");
        write(
            &outside,
            "helper.js",
            "export const v = \"OUTSIDE_SENTINEL\";",
        );

        let (jail, main) = PipelineDir::of_file(&root.join("pipeline.js")).expect("jail");
        let helper_path = main.parent().expect("parent").join("helper.js");

        std::fs::rename(&root, base.join("root_old")).expect("rename root");
        std::fs::rename(&outside, &root).expect("replace root with distinct directory");

        let sentinel = jail.read_text("sentinel.txt");
        assert!(
            sentinel.is_err(),
            "swapped root directory must not expose outside sentinel: {sentinel:?}"
        );
        assert_eq!(
            jail.read_text("inside.txt")
                .expect("anchored root read_text"),
            "inside-only"
        );
        let module = jail
            .read_module(&helper_path)
            .expect("anchored root read_module");
        assert!(!module.contains("OUTSIDE_SENTINEL"), "{module}");
        assert_eq!(module, "export const v = \"inside\";");
    }

    #[test]
    fn inside_root_symlink_aliases_work_for_imports_and_file() {
        let dir = TempDir::new().expect("tempdir");
        let canon_root = dir.path().canonicalize().expect("canon");
        write(
            dir.path(),
            "sub/helper.js",
            "export const greeting = \"from-sub\";",
        );
        write(dir.path(), "sub/data.txt", "inside-data");
        symlink("sub/helper.js", dir.path().join("alias.js")).expect("rel js symlink");
        symlink("sub/data.txt", dir.path().join("alias.txt")).expect("rel txt symlink");
        symlink(
            canon_root.join("sub/helper.js"),
            dir.path().join("abs_alias.js"),
        )
        .expect("abs js symlink");
        symlink(
            canon_root.join("sub/data.txt"),
            dir.path().join("abs_alias.txt"),
        )
        .expect("abs txt symlink");

        let js = "\
            import { file } from \"orno\";\n\
            import { greeting as relGreeting } from \"./alias.js\";\n\
            import { greeting as absGreeting } from \"./abs_alias.js\";\n\
            export function plan() {\n\
              return {\n\
                relGreeting,\n\
                absGreeting,\n\
                relText: file(\"alias.txt\"),\n\
                absText: file(\"abs_alias.txt\"),\n\
              };\n\
            }\n";
        let value = load_in(&dir, js)
            .expect("loads")
            .plan(BTreeMap::new())
            .expect("plans");
        assert_eq!(
            value,
            json!({
                "relGreeting": "from-sub",
                "absGreeting": "from-sub",
                "relText": "inside-data",
                "absText": "inside-data",
            })
        );
    }

    #[test]
    fn static_outside_symlink_is_rejected_for_file() {
        let dir = TempDir::new().expect("tempdir");
        let outside = TempDir::new().expect("outside");
        write(outside.path(), "secret.txt", "OUTSIDE_SECRET");
        symlink(
            outside.path().join("secret.txt"),
            dir.path().join("link.txt"),
        )
        .expect("file symlink");
        symlink(outside.path(), dir.path().join("link_dir")).expect("dir symlink");

        for call in ["file(\"link.txt\")", "file(\"link_dir/secret.txt\")"] {
            let vm =
                load_in(&dir, &pipeline_js(&format!("return {{ v: {call} }};"))).expect("loads");
            let Err(ScriptError::Exception { message, .. }) = vm.plan(env()) else {
                panic!("{call} must throw a JS exception");
            };
            assert!(
                !message.contains("OUTSIDE_SECRET"),
                "outside content must not leak in error: {message}"
            );
        }
    }

    #[test]
    fn symlink_cycle_exceeding_hop_limit_is_rejected() {
        let dir = TempDir::new().expect("tempdir");
        write(
            dir.path(),
            "pipeline.js",
            "export function plan() { return {}; }",
        );
        symlink("b.txt", dir.path().join("a.txt")).expect("symlink a -> b");
        symlink("a.txt", dir.path().join("b.txt")).expect("symlink b -> a");

        let (jail, main) = PipelineDir::of_file(&dir.path().join("pipeline.js")).expect("jail");
        let from_dir = main.parent().expect("parent");

        let read_err = jail
            .read_text("a.txt")
            .expect_err("symlink cycle must fail read_text");
        assert!(
            read_err.contains("too many levels of symbolic links"),
            "{read_err}"
        );

        let resolve_err = jail
            .resolve(from_dir, "a.txt")
            .expect_err("symlink cycle must fail resolve");
        assert!(
            resolve_err.contains("too many levels of symbolic links"),
            "{resolve_err}"
        );
    }

    #[cfg(unix)]
    #[test]
    fn canonical_inside_jail_absolute_symlink_survives_root_rename_and_rejects_alias_prefix() {
        let outer = TempDir::new().expect("outer");
        let base = outer.path().canonicalize().expect("canon outer");
        let real_root = base.join("real_root");
        let moved_root = base.join("moved_root");
        let outside = base.join("outside");
        let alias_root = base.join("alias_root");
        write(
            &real_root,
            "pipeline.js",
            "export function plan() { return {}; }",
        );
        write(&real_root, "sub/target.txt", "target-bytes");
        write(&outside, "sub/target.txt", "OUTSIDE-SENTINEL");

        let canon_root = real_root.canonicalize().expect("canon real_root");
        symlink(
            canon_root.join("sub/target.txt"),
            real_root.join("canon_link.txt"),
        )
        .expect("abs canon symlink");
        symlink(&real_root, &alias_root).expect("symlink alias_root -> real_root");
        symlink(
            alias_root.join("sub/target.txt"),
            real_root.join("alias_link.txt"),
        )
        .expect("abs alias symlink");

        let (dir, _) = PipelineDir::of_file(&real_root.join("pipeline.js")).expect("jail");

        let alias_err = dir
            .read_text("alias_link.txt")
            .expect_err("non-canonical external alias prefix must be refused");
        assert!(alias_err.contains("outside"), "{alias_err}");

        std::fs::rename(&real_root, &moved_root).expect("rename real_root");
        symlink(&outside, &real_root).expect("symlink real_root -> outside");

        let canon_text = dir
            .read_text("canon_link.txt")
            .expect("canonical inside-jail absolute symlink must read through anchored root_fd");
        assert_ne!(canon_text, "OUTSIDE-SENTINEL");
        assert_eq!(canon_text, "target-bytes");
    }

    #[test]
    fn trailing_slash_on_regular_file_and_symlink_target_is_rejected() {
        let dir = TempDir::new().expect("tempdir");
        write(
            dir.path(),
            "pipeline.js",
            "export function plan() { return {}; }",
        );
        write(dir.path(), "note.txt", "regular-note");
        symlink("note.txt/", dir.path().join("alias_slash.txt"))
            .expect("symlink with trailing slash");

        let (jail, _) = PipelineDir::of_file(&dir.path().join("pipeline.js")).expect("jail");

        assert!(
            jail.read_text("note.txt/").is_err(),
            "read_text must reject trailing slash on a regular file"
        );
        assert!(
            jail.read_text("alias_slash.txt").is_err(),
            "read_text must reject a symlink whose target ends with `/` on a regular file"
        );
    }
}

mod bounded_reads {
    use super::*;
    use crate::script::jail::PipelineDir;

    const MAX_FILE_BYTES: usize = 4 * 1024 * 1024;

    /// Windows refuses to open a directory at all; Unix opens it and checks the type.
    const DIRECTORY_REFUSAL: &str = if cfg!(windows) {
        "os error 5"
    } else {
        "not a regular file"
    };

    fn assert_load_fails(entry: &Path, reason: &str) {
        let Err(error) = ScriptVm::load(entry, &short_limits()) else {
            panic!("`{}` loaded", entry.display());
        };
        let source = std::error::Error::source(&error).map(ToString::to_string);
        let message = source.unwrap_or_else(|| error.to_string());
        assert!(message.contains(reason), "{message}");
    }

    /// `QuickJS` cuts exception text at 255 bytes, so a long temp path leaves only its start.
    fn assert_import_fails(dir: &Path, module: &str, reason: &str) {
        write(
            dir,
            "pipeline.js",
            &format!("import \"./{module}\";\nexport function plan() {{ return {{}}; }}\n"),
        );
        let entry = dir.join("pipeline.js");
        let (jail, _) = PipelineDir::of_file(&entry).expect("jail");
        let path = dir.canonicalize().expect("canonical dir").join(module);
        let refusal = jail.read_module(&path).expect_err("module must be refused");
        assert!(refusal.contains(reason), "{refusal}");

        let Err(ScriptError::Exception { message, .. }) = ScriptVm::load(&entry, &short_limits())
        else {
            panic!("importing `{module}` must throw");
        };
        let full = format!("Error loading module '{}': {refusal}", path.display());
        assert!(
            message.len() == full.len() || message.len() >= 250,
            "{message}"
        );
        assert!(full.starts_with(&message), "{message}");
    }

    fn padded_js(prefix: &str, total_bytes: usize) -> Vec<u8> {
        let mut bytes = Vec::with_capacity(total_bytes);
        bytes.extend_from_slice(prefix.as_bytes());
        assert!(bytes.len() <= total_bytes);
        bytes.resize(total_bytes, b'a');
        bytes
    }

    #[cfg(unix)]
    fn make_fifo(path: &Path) {
        let status = std::process::Command::new("mkfifo")
            .arg(path)
            .status()
            .expect("spawn mkfifo");
        assert!(status.success(), "mkfifo failed for {}", path.display());
    }

    #[cfg(unix)]
    fn run_bounded_on_fifo<T, F>(fifo_path: &Path, op: F) -> T
    where
        T: Send + 'static,
        F: FnOnce() -> T + Send + 'static,
    {
        let (tx, rx) = std::sync::mpsc::channel();
        let handle = std::thread::spawn(move || {
            let result = op();
            drop(tx.send(result));
        });
        match rx.recv_timeout(Duration::from_secs(1)) {
            Ok(result) => {
                handle.join().expect("fifo test thread panicked");
                result
            },
            Err(std::sync::mpsc::RecvTimeoutError::Disconnected) => {
                handle.join().expect("fifo test thread panicked");
                unreachable!("fifo test thread exited without sending result");
            },
            Err(std::sync::mpsc::RecvTimeoutError::Timeout) => {
                let path = fifo_path.to_path_buf();
                std::thread::spawn(move || {
                    // Best-effort non-blocking open for write on a detached thread so a
                    // stuck reader can unwind without blocking the failing test on join().
                    drop(
                        std::fs::OpenOptions::new()
                            .read(true)
                            .write(true)
                            .open(&path),
                    );
                });
                panic!(
                    "reading writerless FIFO `{}` blocked past 1s deadline",
                    fifo_path.display()
                );
            },
        }
    }

    #[test]
    fn exact_max_file_bytes_succeeds_for_load_import_and_file() {
        let entry_dir = TempDir::new().expect("entry tempdir");
        let entry_path = entry_dir.path().join("pipeline.js");
        std::fs::write(
            &entry_path,
            padded_js(
                "export function plan() { return { ok: true }; }\n// ",
                MAX_FILE_BYTES,
            ),
        )
        .expect("write exact entry");
        let vm = ScriptVm::load(&entry_path, &ScriptLimits::default()).expect("4 MiB entry loads");
        assert_eq!(
            vm.plan(BTreeMap::new()).expect("plans"),
            json!({ "ok": true })
        );

        let import_dir = TempDir::new().expect("import tempdir");
        std::fs::write(
            import_dir.path().join("exact_helper.js"),
            padded_js("export const tag = \"exact\";\n// ", MAX_FILE_BYTES),
        )
        .expect("write exact helper");
        std::fs::write(
            import_dir.path().join("exact.txt"),
            vec![b'x'; MAX_FILE_BYTES],
        )
        .expect("write exact txt");
        write(
            import_dir.path(),
            "pipeline.js",
            "import { file } from \"orno\";\n\
             import { tag } from \"./exact_helper.js\";\n\
             export function plan() { return { tag, len: file(\"exact.txt\").length }; }\n",
        );
        let vm = ScriptVm::load(
            &import_dir.path().join("pipeline.js"),
            &ScriptLimits::default(),
        )
        .expect("4 MiB import loads");
        assert_eq!(
            vm.plan(BTreeMap::new()).expect("plans"),
            json!({ "tag": "exact", "len": MAX_FILE_BYTES })
        );
    }

    #[test]
    fn over_max_file_bytes_fails_for_entry_load() {
        let dir = TempDir::new().expect("tempdir");
        let entry_path = dir.path().join("pipeline.js");
        std::fs::write(
            &entry_path,
            padded_js(
                "export function plan() { return { ok: true }; }\n// ",
                MAX_FILE_BYTES + 1,
            ),
        )
        .expect("write oversize entry");
        assert_load_fails(&entry_path, &format!("{MAX_FILE_BYTES}-byte limit"));
    }

    #[test]
    fn over_max_file_bytes_fails_for_relative_import() {
        let dir = TempDir::new().expect("tempdir");
        std::fs::write(
            dir.path().join("oversize.js"),
            padded_js("export const x = 1;\n// ", MAX_FILE_BYTES + 1),
        )
        .expect("write oversize helper");
        assert_import_fails(
            dir.path(),
            "oversize.js",
            &format!("{MAX_FILE_BYTES}-byte limit"),
        );
    }

    #[test]
    fn over_max_file_bytes_fails_for_file_helper() {
        let dir = TempDir::new().expect("tempdir");
        let big = std::fs::File::create(dir.path().join("oversize.txt")).expect("create");
        big.set_len((MAX_FILE_BYTES + 1) as u64).expect("set_len");
        let vm =
            load_in(&dir, &pipeline_js("return { s: file(\"oversize.txt\") };")).expect("loads");
        assert!(matches!(vm.plan(env()), Err(ScriptError::Exception { .. })));
    }

    #[test]
    fn directories_fail_for_load_import_and_file() {
        let dir = TempDir::new().expect("tempdir");
        let dir_js = dir.path().join("dir.js");
        std::fs::create_dir(&dir_js).expect("mkdir dir.js");
        assert_load_fails(&dir_js, DIRECTORY_REFUSAL);
        assert_import_fails(dir.path(), "dir.js", DIRECTORY_REFUSAL);

        let vm = load_in(&dir, &pipeline_js("return { s: file(\"dir.js\") };")).expect("loads");
        assert!(matches!(vm.plan(env()), Err(ScriptError::Exception { .. })));
    }

    #[cfg(unix)]
    #[test]
    fn writerless_fifo_fails_promptly_for_entry_load() {
        let dir = TempDir::new().expect("tempdir");
        let fifo = dir.path().join("fifo.js");
        make_fifo(&fifo);
        let fifo_arg = fifo.clone();
        run_bounded_on_fifo(&fifo, move || {
            assert_load_fails(&fifo_arg, "not a regular file");
        });
    }

    #[cfg(unix)]
    #[test]
    fn writerless_fifo_fails_promptly_for_relative_import() {
        let dir = TempDir::new().expect("tempdir");
        let fifo = dir.path().join("fifo.js");
        make_fifo(&fifo);
        let root = dir.path().to_path_buf();
        run_bounded_on_fifo(&fifo, move || {
            assert_import_fails(&root, "fifo.js", "not a regular file");
        });
    }

    #[cfg(unix)]
    #[test]
    fn writerless_fifo_fails_promptly_for_file_helper() {
        let dir = TempDir::new().expect("tempdir");
        let fifo = dir.path().join("fifo.txt");
        make_fifo(&fifo);
        let vm = load_in(&dir, &pipeline_js("return { s: file(\"fifo.txt\") };")).expect("loads");
        let outcome = run_bounded_on_fifo(&fifo, move || {
            matches!(vm.plan(env()), Err(ScriptError::Exception { .. }))
        });
        assert!(
            outcome,
            "file() on a writerless FIFO must fail promptly with a JS exception"
        );
    }

    #[test]
    fn invalid_utf8_fails_for_load_import_and_file() {
        let dir = TempDir::new().expect("tempdir");
        let bad_bytes = [0xff, 0xfe, b'x'];

        let bad_entry = dir.path().join("bad_entry.js");
        std::fs::write(&bad_entry, bad_bytes).expect("write bad entry");
        let entry_err = ScriptVm::load(&bad_entry, &short_limits())
            .err()
            .expect("invalid UTF-8 entry must fail")
            .to_string()
            .to_lowercase();
        assert!(
            entry_err.contains("utf-8")
                || entry_err.contains("utf8")
                || entry_err.contains("read")
                || entry_err.contains("invalid"),
            "{entry_err}"
        );

        std::fs::write(dir.path().join("bad_mod.js"), bad_bytes).expect("write bad mod");
        let mod_err = load_in(
            &dir,
            "import \"./bad_mod.js\";\nexport function plan() { return {}; }\n",
        )
        .err()
        .expect("invalid UTF-8 import must fail")
        .to_string()
        .to_lowercase();
        assert!(
            mod_err.contains("utf-8")
                || mod_err.contains("utf8")
                || mod_err.contains("read")
                || mod_err.contains("invalid")
                || mod_err.contains("loading"),
            "{mod_err}"
        );

        std::fs::write(dir.path().join("bad.txt"), bad_bytes).expect("write bad txt");
        let vm = load_in(&dir, &pipeline_js("return { s: file(\"bad.txt\") };")).expect("loads");
        let Err(ScriptError::Exception { message, .. }) = vm.plan(env()) else {
            panic!("invalid UTF-8 in file() must throw a JS exception");
        };
        let lower = message.to_lowercase();
        assert!(
            lower.contains("utf-8")
                || lower.contains("utf8")
                || lower.contains("read")
                || lower.contains("invalid"),
            "{message}"
        );
    }
}
