//! Prototypes and globals a run tampers with.

use super::*;

fn intrinsic_isolation_vm() -> (TempDir, ScriptVm) {
    let dir = TempDir::new().expect("tempdir");
    std::fs::write(
        dir.path().join("pipeline.js"),
        "export const env = [\"MODE\"];\n\
         export function plan(ctx) {\n\
           if (ctx.env.MODE === \"check_missing\") {\n\
             return { missing: ctx.env.MISSING };\n\
           }\n\
           return [];\n\
         }\n\
         let calls = 0;\n\
         export async function run(ctx) {\n\
           calls += 1;\n\
           if (calls === 1) {\n\
             globalThis.Proxy = (target) => target;\n\
             Object.defineProperty(Promise, Symbol.species, {\n\
               configurable: true,\n\
               get() { throw new Error(\"species trap\"); },\n\
             });\n\
             return \"mutated\";\n\
           }\n\
           return await ctx.cmd.missing([\"arg\"]);\n\
         }\n",
    )
    .expect("write fixture");
    let vm = ScriptVm::load(&dir.path().join("pipeline.js"), &ScriptLimits::default())
        .expect("module loads");
    (dir, vm)
}

#[tokio::test]
async fn bootstrap_intrinsics_and_promise_species_are_isolated_across_runs() {
    let (_dir, vm) = intrinsic_isolation_vm();
    assert_eq!(
        vm.plan(BTreeMap::from([("MODE".to_string(), "ok".to_string())]))
            .expect("baseline plan ok"),
        json!([])
    );

    let run_params = |run_id: &str| {
        let mut p = params_with_id(run_id, Duration::from_secs(5));
        p.env = BTreeMap::from([("MODE".to_string(), "run".to_string())]);
        p
    };

    let mut run1 = vm.run(run_params("run1")).expect("run1 starts");
    assert_eq!(
        finished_bounded(&mut run1, "run1 mutating globals")
            .await
            .expect("run1 ok"),
        Some(json!("mutated"))
    );

    let ScriptError::Exception {
        message: plan_msg, ..
    } = vm
        .plan(BTreeMap::from([(
            "MODE".to_string(),
            "check_missing".to_string(),
        )]))
        .expect_err("undeclared ctx.env.MISSING must fail after Proxy mutation")
    else {
        panic!("expected ScriptError::Exception from plan()");
    };
    assert!(
        plan_msg.contains("MISSING") && plan_msg.contains("not declared"),
        "expected undeclared MISSING ReferenceError message, got: {plan_msg}"
    );

    let mut run2 = vm.run(run_params("run2")).expect("run2 starts");
    let ScriptError::Exception {
        message: run2_msg, ..
    } = finished_bounded(&mut run2, "run2 after global intrinsic mutation")
        .await
        .expect_err("unknown ctx.cmd.missing must fail with TypeError")
    else {
        panic!("expected ScriptError::Exception from run2");
    };
    assert!(
        !run2_msg.contains("species trap"),
        "startRun must not consult Promise[Symbol.species]: {run2_msg}"
    );
    assert!(
        run2_msg.contains("TypeError")
            && run2_msg.contains("unknown cmd")
            && run2_msg.contains("missing"),
        "expected TypeError for unknown cmd `missing`, got: {run2_msg}"
    );
}

const POISONED_PROTOTYPE_SCRIPT: &str = "\
import { fence, schema, secret } from \"orno\";\n\
export const env = [\"E1\"];\n\
export function plan() { return {}; }\n\
export async function run(ctx) {\n\
  if (ctx.run.id === \"run1\") {\n\
    Object.defineProperty(Promise, Symbol.species, {\n\
      configurable: true,\n\
      get() { throw new Error(\"tampered\"); },\n\
    });\n\
    Promise.prototype.then = () => { throw new Error(\"tampered\"); };\n\
    Number.prototype.toString = () => { throw new Error(\"tampered\"); };\n\
    String.prototype.padStart = () => { throw new Error(\"tampered\"); };\n\
    Array.prototype[Symbol.iterator] = () => { throw new Error(\"tampered\"); };\n\
    return \"poisoned\";\n\
  }\n\
  const reply = await ctx.agent.triage(\"hello\");\n\
  const cmdReply = await ctx.cmd.build([\"--version\"]);\n\
  const wt = await ctx.worktree.create({ name: \"wt\" });\n\
  const mergeReply = await ctx.merge({ into: \"main\", branches: [wt] });\n\
  // Call bad invocations outside try/catch to verify none throw synchronously.\n\
  const pAgent = ctx.agent.triage(123);\n\
  const pCmd = ctx.cmd.build(\"bad\");\n\
  const pWt = ctx.worktree.create(123);\n\
  const pMerge = ctx.merge(123);\n\
  const pAgentGhost = ctx.agent.ghost(\"hi\");\n\
  const pCmdGhost = ctx.cmd.ghost();\n\
  const badSpecs = [\n\
    [\"agent\", pAgent, \"prompt must be a string\"],\n\
    [\"cmd\", pCmd, \"args must be an array of strings\"],\n\
    [\"worktree\", pWt, \"options must be an object\"],\n\
    [\"merge\", pMerge, \"options must be an object\"],\n\
    [\"agentGhost\", pAgentGhost, \"unknown agent\"],\n\
    [\"cmdGhost\", pCmdGhost, \"unknown cmd\"],\n\
  ];\n\
  const badChecks = {};\n\
  for (let i = 0; i < badSpecs.length; i++) {\n\
    const key = badSpecs[i][0];\n\
    const promise = badSpecs[i][1];\n\
    const needle = badSpecs[i][2];\n\
    const isPromise = promise instanceof Promise;\n\
    let rejected = false;\n\
    let isTypeError = false;\n\
    let name = null;\n\
    let message = \"\";\n\
    try {\n\
      await promise;\n\
    } catch (e) {\n\
      rejected = true;\n\
      isTypeError = e instanceof TypeError;\n\
      name = e?.name ?? null;\n\
      message = e?.message ?? \"\";\n\
    }\n\
    badChecks[key] = {\n\
      isPromise,\n\
      rejected,\n\
      isTypeError,\n\
      name,\n\
      hasNeedle: message.includes(needle),\n\
      message,\n\
    };\n\
  }\n\
  const fenced = fence(\"body\");\n\
  const enumSchema = schema.enum([\"alpha\", \"beta\"]);\n\
  const protoKeyEnum = schema.enum([\"toString\", \"constructor\", \"__proto__\"]);\n\
  let dupEnumRejected = false;\n\
  try {\n\
    schema.enum([\"toString\", \"toString\"]);\n\
  } catch (e) {\n\
    dupEnumRejected = e instanceof TypeError && e.message.includes(\"unique\");\n\
  }\n\
  const schemaMethods = [\n\
    \"string\", \"number\", \"integer\", \"boolean\", \"null\",\n\
    \"enum\", \"array\", \"optional\", \"object\",\n\
  ];\n\
  const schemaMethodsFrozen = {};\n\
  for (let i = 0; i < schemaMethods.length; i++) {\n\
    const name = schemaMethods[i];\n\
    schemaMethodsFrozen[name] = Object.isFrozen(schema[name]);\n\
  }\n\
  return {\n\
    reply: reply.text,\n\
    cmdStdout: cmdReply.stdout,\n\
    wtName: wt.name,\n\
    merged: mergeReply.merged,\n\
    badChecks,\n\
    fenced,\n\
    enumSchema,\n\
    protoKeyEnum,\n\
    dupEnumRejected,\n\
    secretFrozen: Object.isFrozen(secret),\n\
    fenceFrozen: Object.isFrozen(fence),\n\
    schemaFrozen: Object.isFrozen(schema),\n\
    schemaMethodsFrozen,\n\
  };\n\
}\n";

fn poisoned_prototype_vm() -> (TempDir, ScriptVm) {
    let dir = TempDir::new().expect("tempdir");
    std::fs::write(dir.path().join("pipeline.js"), POISONED_PROTOTYPE_SCRIPT)
        .expect("write fixture");
    let vm = ScriptVm::load(&dir.path().join("pipeline.js"), &ScriptLimits::default())
        .expect("module loads");
    (dir, vm)
}

fn assert_frozen_orno_exports_and_fence(out: &Value) {
    let fenced = out["fenced"].as_str().expect("fenced string");
    let (open_nonce, close_nonce) = fenced
        .strip_prefix("<untrusted-")
        .and_then(|rest| rest.split_once(">\nbody\n</untrusted-"))
        .and_then(|(open, tail)| tail.strip_suffix('>').map(|close| (open, close)))
        .expect("valid fence wrapper");
    assert_eq!(open_nonce.len(), 16, "{fenced}");
    assert_eq!(open_nonce, close_nonce, "{fenced}");
    assert!(
        open_nonce.chars().all(|c| c.is_ascii_hexdigit()),
        "{fenced}"
    );
    assert_eq!(
        out["enumSchema"],
        json!({ "type": "string", "enum": ["alpha", "beta"] })
    );
    assert_eq!(
        out["protoKeyEnum"],
        json!({ "type": "string", "enum": ["toString", "constructor", "__proto__"] })
    );
    assert_eq!(out["dupEnumRejected"], json!(true), "{out}");
    assert_eq!(out["secretFrozen"], json!(true));
    assert_eq!(out["fenceFrozen"], json!(true));
    assert_eq!(out["schemaFrozen"], json!(true));
    for method in [
        "string", "number", "integer", "boolean", "null", "enum", "array", "optional", "object",
    ] {
        assert_eq!(
            out["schemaMethodsFrozen"][method],
            json!(true),
            "schema.{method} must be frozen: {out}"
        );
    }
}

fn assert_host_wrapper_rejections(out: &Value) {
    for key in [
        "agent",
        "cmd",
        "worktree",
        "merge",
        "agentGhost",
        "cmdGhost",
    ] {
        let check = &out["badChecks"][key];
        assert_eq!(
            check["isPromise"],
            json!(true),
            "{key} must return a Promise without throwing synchronously: {check}"
        );
        assert_eq!(
            check["rejected"],
            json!(true),
            "{key} promise must reject: {check}"
        );
        assert_eq!(
            check["isTypeError"],
            json!(true),
            "{key} must reject with TypeError: {check}"
        );
        assert_eq!(
            check["name"],
            json!("TypeError"),
            "{key} error name must be TypeError: {check}"
        );
        assert_eq!(
            check["hasNeedle"],
            json!(true),
            "{key} rejection message mismatch: {check}"
        );
    }
    let agent_ghost_msg = out["badChecks"]["agentGhost"]["message"]
        .as_str()
        .expect("agentGhost message");
    assert!(
        agent_ghost_msg.contains("ghost") && agent_ghost_msg.contains("triage"),
        "{agent_ghost_msg}"
    );
    let cmd_ghost_msg = out["badChecks"]["cmdGhost"]["message"]
        .as_str()
        .expect("cmdGhost message");
    assert!(
        cmd_ghost_msg.contains("ghost") && cmd_ghost_msg.contains("build"),
        "{cmd_ghost_msg}"
    );
}

#[tokio::test]
async fn poisoned_prototypes_and_frozen_orno_exports_stay_isolated_across_runs() {
    let (_dir, vm) = poisoned_prototype_vm();

    let mut run1 = vm
        .run(params_with_id("run1", Duration::from_secs(5)))
        .expect("run1 starts");
    assert_eq!(
        finished_bounded(&mut run1, "run1 finish")
            .await
            .expect("run1 ok"),
        Some(json!("poisoned"))
    );

    let mut run2_params = params_with_id("run2", Duration::from_secs(5));
    run2_params.worktrees = true;
    let mut run2 = vm.run(run2_params).expect("run2 starts");

    let agent_call = next_call_bounded(&mut run2, "run2 agent call").await;
    assert_eq!(agent_call.kind, HostKind::Agent);
    assert_eq!(agent_call.node_id(), "triage#1");
    assert_eq!(agent_call.payload["prompt"], "hello");
    agent_call.resolve(&json!({ "text": "agent-ok" }));

    let cmd_call = next_call_bounded(&mut run2, "run2 cmd call").await;
    assert_eq!(cmd_call.kind, HostKind::Cmd);
    assert_eq!(cmd_call.node_id(), "build#1");
    assert_eq!(cmd_call.payload["args"], json!(["--version"]));
    cmd_call.resolve(&json!({ "exit_code": 0, "stdout": "cmd-ok" }));

    let wt_call = next_call_bounded(&mut run2, "run2 worktree call").await;
    assert_eq!(wt_call.kind, HostKind::Worktree);
    assert_eq!(wt_call.node_id(), "worktree#1");
    assert_eq!(wt_call.payload["name"], "wt");
    wt_call.resolve(&json!({
        "name": "wt",
        "path": "/tmp/wt",
        "base_sha": "0123456789abcdef"
    }));

    let merge_call = next_call_bounded(&mut run2, "run2 merge call").await;
    assert_eq!(merge_call.kind, HostKind::Merge);
    assert_eq!(merge_call.node_id(), "merge#1");
    assert_eq!(merge_call.payload["into"], "main");
    assert_eq!(
        merge_call.payload["branches"],
        json!([{
            "name": "wt",
            "path": "/tmp/wt",
            "base_sha": "0123456789abcdef"
        }])
    );
    merge_call.resolve(&json!({ "merged": true }));

    let out = finished_bounded(&mut run2, "run2 finish")
        .await
        .expect("run2 must resist poisoned prototypes")
        .expect("run2 value");
    assert_eq!(out["reply"], json!("agent-ok"));
    assert_eq!(out["cmdStdout"], json!("cmd-ok"));
    assert_eq!(out["wtName"], json!("wt"));
    assert_eq!(out["merged"], json!(true));
    assert_host_wrapper_rejections(&out);
    assert_frozen_orno_exports_and_fence(&out);
}

#[rstest::rstest]
#[case::bogus_ctor("Promise.prototype.constructor = function BogusPromise() {};")]
#[case::throwing_ctor_getter(
    "Object.defineProperty(Promise.prototype, \"constructor\", {\n\
       configurable: true,\n\
       get() { throw new Error(\"tampered constructor\"); },\n\
     });"
)]
#[tokio::test]
async fn frozen_promise_settles_without_mutation_after_promise_prototype_tampering(
    #[case] ctor_poison: &str,
) {
    let dir = TempDir::new().expect("tempdir");
    let source = format!(
        "export const env = [\"E1\"];\n\
         export function plan() {{ return {{}}; }}\n\
         let stashed;\n\
         export function run(ctx) {{\n\
           if (ctx.run.id === \"run1\") {{\n\
             Promise.prototype.then = () => {{ throw new Error(\"tampered then\"); }};\n\
             {ctor_poison}\n\
             return \"poisoned\";\n\
           }}\n\
           if (ctx.run.id === \"run2\") {{\n\
             const p = Object.freeze(Promise.resolve({{ ok: true }}));\n\
             stashed = p;\n\
             return p;\n\
           }}\n\
           return {{\n\
             isFrozen: Object.isFrozen(stashed),\n\
             hasOwnCtor: Object.hasOwn(stashed, \"constructor\"),\n\
             hasOwnThen: Object.hasOwn(stashed, \"then\"),\n\
           }};\n\
         }}\n"
    );
    std::fs::write(dir.path().join("pipeline.js"), source).expect("write fixture");
    let vm = ScriptVm::load(&dir.path().join("pipeline.js"), &ScriptLimits::default())
        .expect("module loads");

    let mut run1 = vm
        .run(params_with_id("run1", Duration::from_secs(5)))
        .expect("run1 starts");
    assert_eq!(
        finished_bounded(&mut run1, "run1 poison")
            .await
            .expect("run1 ok"),
        Some(json!("poisoned"))
    );

    let mut run2 = vm
        .run(params_with_id("run2", Duration::from_secs(5)))
        .expect("run2 starts");
    assert_eq!(
        finished_bounded(&mut run2, "run2 frozen promise")
            .await
            .expect("frozen promise must settle cleanly after Promise.prototype tampering"),
        Some(json!({ "ok": true }))
    );

    let mut run3 = vm
        .run(params_with_id("run3", Duration::from_secs(5)))
        .expect("run3 starts");
    assert_eq!(
        finished_bounded(&mut run3, "run3 inspect stashed promise")
            .await
            .expect("run3 ok"),
        Some(json!({
            "isFrozen": true,
            "hasOwnCtor": false,
            "hasOwnThen": false,
        }))
    );
}
