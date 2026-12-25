//! Imports and `file` reads inside the pipeline directory.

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
    let (specifier, reason) = rejection(&dir, "import \"./link.js\";\nexport function plan() {}");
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
