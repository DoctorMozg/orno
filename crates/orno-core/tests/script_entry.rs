#![cfg(feature = "script")]

use std::collections::BTreeMap;
use std::path::Path;

use orno_core::error::ScriptError;
use orno_core::script::{ScriptEntry, ScriptLimits, ScriptVm, read_bounded_regular_file};
use rstest::rstest;
use serde_json::json;
use tempfile::TempDir;

const MAX_FILE_BYTES: usize = 4 * 1024 * 1024;

fn write_bytes(dir: &Path, name: &str, bytes: &[u8]) {
    let path = dir.join(name);
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent).expect("mkdir");
    }
    std::fs::write(path, bytes).expect("write fixture");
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
    match rx.recv_timeout(std::time::Duration::from_secs(1)) {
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
fn read_bounded_regular_file_accepts_max_and_rejects_over_max() {
    let dir = TempDir::new().expect("tempdir");
    let exact = dir.path().join("exact.bin");
    std::fs::write(&exact, vec![b'a'; MAX_FILE_BYTES]).expect("write exact");
    let bytes = read_bounded_regular_file(&exact).expect("exact MAX_FILE_BYTES succeeds");
    assert_eq!(bytes.len(), MAX_FILE_BYTES);

    let over = dir.path().join("over.bin");
    std::fs::write(&over, vec![b'a'; MAX_FILE_BYTES + 1]).expect("write over");
    assert!(
        read_bounded_regular_file(&over).is_err(),
        "MAX_FILE_BYTES + 1 must fail"
    );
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
    assert!(
        ScriptEntry::read(&over).is_err(),
        "entry larger than MAX_FILE_BYTES must fail"
    );
}

#[test]
fn directories_fail_for_bounded_reader_and_entry_read() {
    let dir = TempDir::new().expect("tempdir");
    let sub = dir.path().join("subdir");
    std::fs::create_dir(&sub).expect("mkdir subdir");
    assert!(
        read_bounded_regular_file(&sub).is_err(),
        "read_bounded_regular_file must reject directories"
    );

    let dir_js = dir.path().join("dir.js");
    std::fs::create_dir(&dir_js).expect("mkdir dir.js");
    assert!(
        ScriptEntry::read(&dir_js).is_err(),
        "ScriptEntry::read must reject a directory named dir.js"
    );
}

#[cfg(unix)]
#[test]
fn writerless_fifo_fails_promptly_for_bounded_reader_and_entry_read() {
    let dir = TempDir::new().expect("tempdir");
    let raw_fifo = dir.path().join("raw.fifo");
    make_fifo(&raw_fifo);
    let raw_arg = raw_fifo.clone();
    assert!(
        run_bounded_on_fifo(&raw_fifo, move || read_bounded_regular_file(&raw_arg)
            .is_err()),
        "read_bounded_regular_file must reject writerless FIFO promptly"
    );

    let js_fifo = dir.path().join("entry.js");
    make_fifo(&js_fifo);
    let js_arg = js_fifo.clone();
    assert!(
        run_bounded_on_fifo(&js_fifo, move || ScriptEntry::read(&js_arg).is_err()),
        "ScriptEntry::read must reject writerless FIFO promptly"
    );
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

#[cfg(unix)]
#[test]
fn pre_root_open_symlink_swap_to_outside_is_rejected() {
    let outer = TempDir::new().expect("outer");
    let root = outer.path().join("root");
    let outside = outer.path().join("outside");
    let js = b"import { file } from \"orno\";\n\
               export function plan() { return { text: file(\"sentinel.txt\") }; }\n";
    write_bytes(&root, "pipeline.js", js);
    write_bytes(&root, "sentinel.txt", b"inside");
    write_bytes(&outside, "pipeline.js", js);
    write_bytes(&outside, "sentinel.txt", b"OUTSIDE_SENTINEL");

    let entry_path = root.join("pipeline.js");
    let root_moved = outer.path().join("root_moved");
    let result = ScriptEntry::read_with_pre_root_open_hook(&entry_path, || {
        std::fs::rename(&root, &root_moved).expect("rename root");
        std::os::unix::fs::symlink(&outside, &root).expect("symlink root to outside");
    });
    assert!(
        result.is_err(),
        "replacing root with symlink to outside before root open must be rejected"
    );
}

#[cfg(unix)]
#[test]
fn pre_root_open_distinct_directory_swap_is_rejected() {
    use std::os::unix::fs::MetadataExt;

    let outer = TempDir::new().expect("outer");
    let root = outer.path().join("root");
    let impostor = outer.path().join("impostor");
    let js = b"import { file } from \"orno\";\n\
               export function plan() { return { text: file(\"sentinel.txt\") }; }\n";
    write_bytes(&root, "pipeline.js", js);
    write_bytes(&root, "sentinel.txt", b"inside");
    std::fs::create_dir_all(&impostor).expect("mkdir impostor");
    std::fs::hard_link(root.join("pipeline.js"), impostor.join("pipeline.js"))
        .expect("hard-link pipeline.js into impostor");
    write_bytes(&impostor, "sentinel.txt", b"IMPOSTOR_SENTINEL");

    let root_meta = std::fs::metadata(&root).expect("root metadata");
    let impostor_meta = std::fs::metadata(&impostor).expect("impostor metadata");
    assert_ne!(
        (root_meta.dev(), root_meta.ino()),
        (impostor_meta.dev(), impostor_meta.ino()),
        "root and impostor must be distinct directories"
    );
    let root_entry_meta = std::fs::metadata(root.join("pipeline.js")).expect("root entry metadata");
    let impostor_entry_meta =
        std::fs::metadata(impostor.join("pipeline.js")).expect("impostor entry metadata");
    assert_eq!(
        (root_entry_meta.dev(), root_entry_meta.ino()),
        (impostor_entry_meta.dev(), impostor_entry_meta.ino()),
        "hard-linked entry must share (dev, ino) across both directories"
    );

    let entry_path = root.join("pipeline.js");
    let root_moved = outer.path().join("root_moved");
    let result = ScriptEntry::read_with_pre_root_open_hook(&entry_path, || {
        std::fs::rename(&root, &root_moved).expect("rename root");
        std::fs::rename(&impostor, &root).expect("swap impostor directory into root");
    });
    let err = result.expect_err(
        "replacing root with distinct directory (different dev/ino) before root open must be rejected even with hard-linked entry",
    );
    match &err {
        ScriptError::Io { source, .. } => {
            assert_eq!(source.kind(), std::io::ErrorKind::InvalidData);
            assert!(
                source.to_string().contains("pipeline directory identity"),
                "expected root directory identity rejection, got: {source}"
            );
        },
        other => panic!("expected ScriptError::Io, got {other:?}"),
    }
    assert!(
        !err.to_string().contains("IMPOSTOR_SENTINEL"),
        "impostor sentinel must remain unread: {err}"
    );
}

#[cfg(unix)]
#[test]
fn parent_swap_between_parent_inspect_and_entry_open_is_rejected() {
    let outer = TempDir::new().expect("outer");
    let dir_a = outer.path().join("dir_a");
    let dir_b = outer.path().join("dir_b");
    let raw_parent = outer.path().join("raw_parent");
    let js = b"import { file } from \"orno\";\n\
               export function plan() { return { text: file(\"sentinel.txt\") }; }\n";
    write_bytes(&dir_a, "pipeline.js", js);
    write_bytes(&dir_a, "sentinel.txt", b"from-a");
    std::fs::create_dir_all(&dir_b).expect("mkdir dir_b");
    std::os::unix::fs::symlink(&dir_a, &raw_parent).expect("initial parent symlink");

    let entry_path = raw_parent.join("pipeline.js");
    let tmp_link = outer.path().join("swap_link");
    let result = ScriptEntry::read_with_acquisition_hooks(
        &entry_path,
        || {
            std::fs::hard_link(dir_a.join("pipeline.js"), dir_b.join("pipeline.js"))
                .expect("hardlink pipeline.js to dir_b");
            write_bytes(&dir_b, "sentinel.txt", b"FROM_B");
            std::os::unix::fs::symlink(&dir_b, &tmp_link).expect("temp symlink to dir_b");
            std::fs::rename(&tmp_link, &raw_parent).expect("atomically swap raw_parent");
        },
        || {},
    );
    assert!(
        result.is_err(),
        "swapping parent symlink between parent inspection and entry open must be rejected"
    );
}

#[cfg(unix)]
#[test]
fn unswapped_entry_with_inside_root_symlink_aliases_succeeds() {
    let dir = TempDir::new().expect("tempdir");
    write_bytes(
        dir.path(),
        "sub/helper.js",
        b"export const helperVal = \"from-sub\";\n",
    );
    write_bytes(dir.path(), "sub/data.txt", b"inside-alias-data");
    std::os::unix::fs::symlink("sub/helper.js", dir.path().join("alias.js")).expect("js symlink");
    std::os::unix::fs::symlink("sub/data.txt", dir.path().join("alias.txt")).expect("txt symlink");
    write_bytes(
        dir.path(),
        "pipeline.js",
        b"import { file } from \"orno\";\n\
          import { helperVal } from \"./alias.js\";\n\
          export function plan() { return { helperVal, text: file(\"alias.txt\") }; }\n",
    );

    let entry = ScriptEntry::read(&dir.path().join("pipeline.js")).expect("entry reads");
    let vm = ScriptVm::load_entry(entry, &ScriptLimits::default()).expect("entry loads");
    let value = vm.plan(BTreeMap::new()).expect("plans");
    assert_eq!(
        value,
        json!({ "helperVal": "from-sub", "text": "inside-alias-data" })
    );
}

#[test]
fn blake3_matches_exact_raw_bytes_including_non_ascii_and_crlf() {
    let dir = TempDir::new().expect("tempdir");
    let raw = "export function plan() {\r\n  return { greeting: \"café 🚀\" };\r\n}\r\n".as_bytes();
    let expected = blake3::hash(raw).to_hex().to_string();
    assert_eq!(expected.len(), 64);
    assert!(
        expected
            .chars()
            .all(|c| c.is_ascii_hexdigit() && !c.is_ascii_uppercase()),
        "expected lowercase hex BLAKE3 digest: {expected}"
    );

    let path = dir.path().join("pipeline.js");
    std::fs::write(&path, raw).expect("write raw bytes");

    let entry = ScriptEntry::read(&path).expect("read entry");
    assert_eq!(entry.blake3(), expected);

    let vm = ScriptVm::load_entry(entry, &ScriptLimits::default()).expect("load entry");
    assert_eq!(vm.entry_blake3(), expected);
    assert_eq!(
        vm.plan(BTreeMap::new()).expect("plans"),
        json!({ "greeting": "café 🚀" })
    );

    let direct_vm = ScriptVm::load(&path, &ScriptLimits::default()).expect("load directly");
    assert_eq!(direct_vm.entry_blake3(), expected);
}

#[test]
fn load_entry_evaluates_pre_read_bytes_after_disk_overwrite() {
    let dir = TempDir::new().expect("tempdir");
    let original = b"export function plan() { return { version: \"original\" }; }\n";
    let expected = blake3::hash(original).to_hex().to_string();
    let path = dir.path().join("pipeline.js");
    std::fs::write(&path, original).expect("write original");

    let entry = ScriptEntry::read(&path).expect("read original entry");
    assert_eq!(entry.blake3(), expected);

    std::fs::write(
        &path,
        b"export function plan() { return { version: \"OVERWRITTEN_ON_DISK\" }; }\n",
    )
    .expect("overwrite on disk");

    let vm = ScriptVm::load_entry(entry, &ScriptLimits::default()).expect("load pre-read entry");
    assert_eq!(vm.entry_blake3(), expected);
    assert_eq!(
        vm.plan(BTreeMap::new()).expect("plans"),
        json!({ "version": "original" })
    );
}

#[test]
fn script_entry_implements_debug_with_digest_and_source_len() {
    let dir = TempDir::new().expect("tempdir");
    let script = dir.path().join("pipeline.js");
    write_bytes(
        dir.path(),
        "pipeline.js",
        b"export function plan() { return { ok: true }; }\n",
    );
    let entry = ScriptEntry::read(&script).expect("read valid script entry");
    let debug_text = format!("{entry:?}");
    assert!(
        debug_text.contains("ScriptEntry"),
        "expected type name in Debug output: {debug_text}"
    );
    assert!(
        debug_text.contains(entry.blake3()),
        "expected blake3 digest in Debug output: {debug_text}"
    );
    assert!(
        debug_text.contains("source_len"),
        "expected source_len field in Debug output: {debug_text}"
    );

    let non_script = dir.path().join("pipeline.txt");
    write_bytes(
        dir.path(),
        "pipeline.txt",
        b"export function plan() { return {}; }\n",
    );
    let err = ScriptEntry::read(&non_script).expect_err("non-script must fail");
    assert!(
        matches!(err, ScriptError::NotAScript { .. }),
        "expected NotAScript, got {err:?}"
    );
}
