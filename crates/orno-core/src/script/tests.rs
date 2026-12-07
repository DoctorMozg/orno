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
    allow_network: false, on_parse_error: \"fail\" } }";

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

    #[test]
    fn memory_blowup_is_a_typed_error() {
        let dir = TempDir::new().expect("tempdir");
        let vm = load_in(
            &dir,
            &pipeline_js(
                "const keep = []; for (;;) keep.push(\"x\".repeat(1 << 20) + keep.length);",
            ),
        )
        .expect("loads");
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
