//! File size, type and encoding limits for every read.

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
    let vm = load_in(&dir, &pipeline_js("return { s: file(\"oversize.txt\") };")).expect("loads");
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
