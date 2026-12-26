//! What `ctx` and the declared names give a plan.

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
