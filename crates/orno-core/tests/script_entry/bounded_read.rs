//! Reading an entry file: its size, type and extension.

use super::*;

/// Windows refuses to open a directory at all; Unix opens it and checks the type.
const DIRECTORY_REFUSAL: &str = if cfg!(windows) {
    "os error 5"
} else {
    "not a regular file"
};

fn assert_read_fails(entry: &Path, reason: &str) {
    let error = ScriptEntry::read(entry).expect_err("the entry must be refused");
    let source = std::error::Error::source(&error).expect("the reason for the refusal");
    assert!(source.to_string().contains(reason), "{source}");
}

#[test]
fn read_bounded_regular_file_accepts_max_and_rejects_over_max() {
    let dir = TempDir::new().expect("tempdir");
    let exact = dir.path().join("exact.bin");
    std::fs::write(&exact, vec![b'a'; MAX_FILE_BYTES]).expect("write exact");
    let bytes = read_bounded_regular_file(&exact).expect("exact MAX_FILE_BYTES succeeds");
    assert_eq!(bytes.len(), MAX_FILE_BYTES);

    let over = dir.path().join("over.bin");
    std::fs::write(&over, vec![b'a'; MAX_FILE_BYTES + 1]).expect("write over");
    let error = read_bounded_regular_file(&over).expect_err("one byte over the limit");
    assert_eq!(error.kind(), std::io::ErrorKind::InvalidData, "{error}");
}

#[test]
fn script_entry_read_accepts_max_and_rejects_over_max() {
    let dir = TempDir::new().expect("tempdir");
    let prefix = "export function plan() { return { ok: true }; }\n// ";

    let exact = dir.path().join("exact.js");
    std::fs::write(&exact, padded_js(prefix, MAX_FILE_BYTES)).expect("write exact");
    let entry = ScriptEntry::read(&exact).expect("exact MAX_FILE_BYTES entry succeeds");
    let vm = ScriptVm::load_entry(entry, &ScriptLimits::default()).expect("loads exact entry");
    assert_eq!(
        vm.plan(BTreeMap::new()).expect("plans"),
        json!({ "ok": true })
    );

    let over = dir.path().join("over.js");
    std::fs::write(&over, padded_js(prefix, MAX_FILE_BYTES + 1)).expect("write over");
    assert_read_fails(&over, &format!("{MAX_FILE_BYTES}-byte limit"));
}

#[test]
fn directories_fail_for_bounded_reader_and_entry_read() {
    let dir = TempDir::new().expect("tempdir");
    let sub = dir.path().join("subdir");
    std::fs::create_dir(&sub).expect("mkdir subdir");
    let error = read_bounded_regular_file(&sub).expect_err("a directory");
    assert!(error.to_string().contains(DIRECTORY_REFUSAL), "{error}");

    let dir_js = dir.path().join("dir.js");
    std::fs::create_dir(&dir_js).expect("mkdir dir.js");
    assert_read_fails(&dir_js, DIRECTORY_REFUSAL);
}

#[cfg(unix)]
#[test]
fn writerless_fifo_fails_promptly_for_bounded_reader_and_entry_read() {
    let dir = TempDir::new().expect("tempdir");
    let raw_fifo = dir.path().join("raw.fifo");
    make_fifo(&raw_fifo);
    let raw_arg = raw_fifo.clone();
    let error = run_bounded_on_fifo(&raw_fifo, move || read_bounded_regular_file(&raw_arg))
        .expect_err("a FIFO");
    assert_eq!(error.to_string(), "not a regular file");

    let js_fifo = dir.path().join("entry.js");
    make_fifo(&js_fifo);
    let js_arg = js_fifo.clone();
    run_bounded_on_fifo(&js_fifo, move || {
        assert_read_fails(&js_arg, "not a regular file");
    });
}

#[rstest]
#[case::yaml("pipeline.yaml")]
#[case::yml("pipeline.yml")]
#[case::txt("pipeline.txt")]
#[case::no_extension("pipeline")]
fn non_script_extensions_return_not_a_script(#[case] name: &str) {
    let dir = TempDir::new().expect("tempdir");
    write_bytes(dir.path(), name, b"export function plan() { return {}; }");
    let err =
        ScriptEntry::read(&dir.path().join(name)).expect_err("non-script extension must fail");
    match err {
        ScriptError::NotAScript { path } => assert!(path.ends_with(name), "{path}"),
        other => panic!("expected NotAScript, got {other:?}"),
    }
}

#[test]
fn mjs_extension_is_accepted_by_script_entry_read() {
    let dir = TempDir::new().expect("tempdir");
    write_bytes(
        dir.path(),
        "pipeline.mjs",
        b"export function plan() { return { mjs: true }; }\n",
    );
    let entry = ScriptEntry::read(&dir.path().join("pipeline.mjs")).expect("read .mjs entry");
    let vm = ScriptVm::load_entry(entry, &ScriptLimits::default()).expect("load .mjs entry");
    assert_eq!(
        vm.plan(BTreeMap::new()).expect("plans"),
        json!({ "mjs": true })
    );
}
