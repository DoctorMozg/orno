//! Pipelines that fail to load or plan, and repeated plans.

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
    ScriptVm::load(&dir.path().join("pipeline.mjs"), &short_limits()).expect("an .mjs file loads");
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
