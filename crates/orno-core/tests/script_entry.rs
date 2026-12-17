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

#[cfg(unix)]
mod symlinked_entry {
    use std::os::unix::fs::symlink;
    use std::path::PathBuf;

    use super::*;

    const REAL_JS: &[u8] = b"import { file } from \"orno\";\n\
        import { helperVal } from \"./lib/helper.js\";\n\
        export function plan() { return { helperVal, text: file(\"data.txt\") }; }\n";

    /// Same-named import and data files a jail wrongly anchored on `dir` would read.
    fn write_decoys(dir: &Path) {
        write_bytes(
            dir,
            "lib/helper.js",
            b"export const helperVal = \"DECOY\";\n",
        );
        write_bytes(dir, "data.txt", b"DECOY");
    }

    /// Lays out `real/` with the entry, its import and a data file, plus
    /// decoys in `decoy_dir`.
    fn real_pipeline(root: &Path, decoy_dir: &Path) -> PathBuf {
        let real = root.join("real");
        write_bytes(&real, "pipeline.js", REAL_JS);
        write_bytes(
            &real,
            "lib/helper.js",
            b"export const helperVal = \"real-helper\";\n",
        );
        write_bytes(&real, "data.txt", b"real-data");
        write_decoys(decoy_dir);
        real.join("pipeline.js")
    }

    fn assert_loads_like_real(link: &Path) {
        let expected = blake3::hash(REAL_JS).to_hex().to_string();
        let expected_plan = json!({ "helperVal": "real-helper", "text": "real-data" });
        let entry = ScriptEntry::read(link).expect("a symlinked entry reads");
        assert_eq!(entry.blake3(), expected);
        let vm = ScriptVm::load_entry(entry, &ScriptLimits::default()).expect("entry loads");
        assert_eq!(vm.plan(BTreeMap::new()).expect("plans"), expected_plan);

        let direct = ScriptVm::load(link, &ScriptLimits::default()).expect("link loads");
        assert_eq!(direct.entry_blake3(), expected);
        assert_eq!(direct.plan(BTreeMap::new()).expect("plans"), expected_plan);
    }

    fn assert_io_names(err: &ScriptError, link: &Path) {
        match err {
            ScriptError::Io { path, .. } => assert_eq!(path, &link.display().to_string()),
            other => panic!(
                "expected ScriptError::Io naming {}, got {other:?}",
                link.display()
            ),
        }
    }

    #[test]
    fn absolute_link_in_another_directory_loads_the_real_file() {
        let dir = TempDir::new().expect("tempdir");
        let links = dir.path().join("links");
        let real = real_pipeline(dir.path(), &links);
        let link = links.join("pipeline.js");
        symlink(&real, &link).expect("absolute entry link");

        assert_loads_like_real(&link);
    }

    #[test]
    fn relative_link_from_a_subdirectory_resolves_against_the_link_directory() {
        let dir = TempDir::new().expect("tempdir");
        let sub = dir.path().join("sub");
        real_pipeline(dir.path(), &sub);
        let link = sub.join("pipeline.js");
        // Resolving `../real/...` against the process cwd (the crate dir) would dangle.
        symlink("../real/pipeline.js", &link).expect("relative entry link");

        assert_loads_like_real(&link);
    }

    #[tokio::test]
    async fn read_async_follows_the_link_to_the_real_file() {
        let dir = TempDir::new().expect("tempdir");
        let links = dir.path().join("links");
        let real = real_pipeline(dir.path(), &links);
        let link = links.join("pipeline.js");
        symlink(&real, &link).expect("absolute entry link");

        let entry = ScriptEntry::read_async(&link)
            .await
            .expect("a symlinked entry reads asynchronously");
        assert_eq!(entry.blake3(), blake3::hash(REAL_JS).to_hex().to_string());
    }

    #[test]
    fn chained_links_across_directories_load_the_real_file() {
        let dir = TempDir::new().expect("tempdir");
        let outer = dir.path().join("links").join("outer");
        let hop = dir.path().join("hop");
        let hop2 = dir.path().join("hop2");
        real_pipeline(dir.path(), &outer);
        write_decoys(&hop);
        write_decoys(&hop2);
        // Each relative target only exists when resolved against its own link's
        // directory; against `outer/` or the cwd it would dangle.
        symlink("../real/pipeline.js", hop2.join("c.js")).expect("hop2/c.js -> ../real");
        symlink("../hop2/c.js", hop.join("b.js")).expect("hop/b.js -> ../hop2/c.js");
        let link = outer.join("pipeline.js");
        symlink(hop.join("b.js"), &link).expect("outer link -> absolute hop/b.js");

        assert_loads_like_real(&link);
    }

    /// `link0.js -> link1.js -> ... -> link{n-1}.js -> real/pipeline.js`.
    fn link_chain(root: &Path, n: usize) -> PathBuf {
        let real = real_pipeline(root, root);
        symlink(&real, root.join(format!("link{}.js", n - 1))).expect("last link");
        for i in (0..n - 1).rev() {
            symlink(
                format!("link{}.js", i + 1),
                root.join(format!("link{i}.js")),
            )
            .expect("chain link");
        }
        root.join("link0.js")
    }

    #[test]
    fn a_chain_of_exactly_forty_links_loads_the_real_file() {
        let dir = TempDir::new().expect("tempdir");
        let link = link_chain(dir.path(), 40);

        assert_loads_like_real(&link);
    }

    #[test]
    fn a_chain_of_forty_one_links_is_refused_naming_the_link() {
        let dir = TempDir::new().expect("tempdir");
        let link = link_chain(dir.path(), 41);

        let err = ScriptEntry::read(&link).expect_err("41 hops exceed MAX_SYMLINK_HOPS");
        assert_io_names(&err, &link);
    }

    #[test]
    fn link_to_a_directory_is_refused_naming_the_link() {
        let dir = TempDir::new().expect("tempdir");
        let target = dir.path().join("target.js");
        std::fs::create_dir(&target).expect("mkdir target.js");
        let link = dir.path().join("pipeline.js");
        symlink(&target, &link).expect("link to directory");

        let err = ScriptEntry::read(&link).expect_err("a link to a directory must be refused");
        assert_io_names(&err, &link);
    }

    #[test]
    fn dangling_link_is_refused_naming_the_link() {
        let dir = TempDir::new().expect("tempdir");
        let link = dir.path().join("pipeline.js");
        symlink(dir.path().join("missing.js"), &link).expect("dangling link");

        let err = ScriptEntry::read(&link).expect_err("a dangling link must be refused");
        assert_io_names(&err, &link);
    }

    #[test]
    fn link_loop_is_refused_naming_the_link() {
        let dir = TempDir::new().expect("tempdir");
        let a = dir.path().join("a.js");
        let b = dir.path().join("b.js");
        symlink(&b, &a).expect("a -> b");
        symlink(&a, &b).expect("b -> a");

        let err = ScriptEntry::read(&a).expect_err("a link loop must be refused");
        assert_io_names(&err, &a);
    }

    #[test]
    fn import_escaping_the_real_directory_is_refused_even_beside_the_link() {
        let dir = TempDir::new().expect("tempdir");
        let real = dir.path().join("real");
        write_bytes(
            &real,
            "pipeline.js",
            b"import { x } from \"../outside.js\";\n\
              export function plan() { return { x }; }\n",
        );
        // `../outside.js` from the real file lands next to the link, i.e. inside
        // a jail wrongly anchored on the link's directory.
        write_bytes(dir.path(), "outside.js", b"export const x = \"ESCAPED\";\n");
        let link = dir.path().join("pipeline.js");
        symlink(real.join("pipeline.js"), &link).expect("entry link");

        let err = ScriptVm::load(&link, &ScriptLimits::default())
            .err()
            .expect("an import escaping the real file's directory must be refused");
        match &err {
            ScriptError::ModuleRejected { specifier, .. } => {
                assert_eq!(specifier, "../outside.js");
            },
            other => panic!("expected ModuleRejected for `../outside.js`, got {other:?}"),
        }
        assert!(!err.to_string().contains("ESCAPED"), "{err}");
    }

    #[test]
    fn link_to_a_writerless_fifo_is_refused_promptly() {
        let dir = TempDir::new().expect("tempdir");
        let fifo = dir.path().join("target.fifo");
        make_fifo(&fifo);
        let link = dir.path().join("pipeline.js");
        symlink(&fifo, &link).expect("link to fifo");

        let arg = link.clone();
        let err = run_bounded_on_fifo(&fifo, move || ScriptEntry::read(&arg).err())
            .expect("a link to a FIFO must be refused promptly");
        assert_io_names(&err, &link);
    }

    #[test]
    fn link_to_an_oversized_file_is_refused() {
        let dir = TempDir::new().expect("tempdir");
        let prefix = "export function plan() { return { ok: true }; }\n// ";
        let target = dir.path().join("real").join("big.js");
        write_bytes(
            &dir.path().join("real"),
            "big.js",
            &padded_js(prefix, MAX_FILE_BYTES + 1),
        );
        let link = dir.path().join("pipeline.js");
        symlink(&target, &link).expect("link to big file");

        let err = ScriptEntry::read(&link)
            .expect_err("a link to a file over MAX_FILE_BYTES must be refused");
        assert_io_names(&err, &link);
    }

    #[test]
    fn read_bounded_regular_file_does_not_follow_a_final_link() {
        let dir = TempDir::new().expect("tempdir");
        write_bytes(dir.path(), "real.txt", b"real");
        let link = dir.path().join("link.txt");
        symlink(dir.path().join("real.txt"), &link).expect("link to regular file");

        assert!(
            read_bounded_regular_file(&link).is_err(),
            "read_bounded_regular_file must not follow a final symlink"
        );
    }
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

mod async_lifecycle {
    use std::cell::Cell;
    use std::collections::BTreeMap;
    use std::future::Future;
    use std::io::{self, Write};
    use std::path::Path;
    use std::pin::Pin;
    use std::sync::{Arc, Mutex, mpsc};
    use std::time::{Duration, Instant};

    use orno_core::error::ScriptError;
    use orno_core::events::Redactor;
    use orno_core::pipeline::PipelineSpec;
    use orno_core::script::{ScriptEntry, ScriptLimits, ScriptVm};
    use rstest::rstest;
    use serde_json::json;
    use tempfile::TempDir;
    use tokio::sync::{Notify, oneshot};
    use tracing::instrument::WithSubscriber;

    use super::write_bytes;

    const FIXTURE_TIMEOUT: Duration = Duration::from_secs(5);
    const SCHEDULER_TICK: Duration = Duration::from_millis(10);
    const MAX_SCHEDULER_GAP: Duration = Duration::from_millis(200);
    const WATCHDOG_COMPLETION_TOLERANCE: Duration = Duration::from_millis(350);

    struct SchedulerHeartbeat {
        done: oneshot::Sender<Instant>,
        monitor: tokio::task::JoinHandle<(Duration, u32)>,
    }

    impl SchedulerHeartbeat {
        fn start() -> Self {
            Self::start_with_blocking_probe(false)
        }

        fn start_with_blocking_probe(probe_blocking_pool: bool) -> Self {
            let mut last_tick = Instant::now();
            let (done, mut finished) = oneshot::channel();
            let monitor = tokio::spawn(async move {
                let mut max_gap = Duration::ZERO;
                let mut ticks = 0u32;
                loop {
                    tokio::select! {
                        biased;
                        finished = &mut finished => {
                            let final_gap = finished.map_or(max_gap, |at: Instant| {
                                max_gap.max(at.duration_since(last_tick))
                            });
                            return (final_gap, ticks);
                        }
                        () = async {
                            tokio::time::sleep(SCHEDULER_TICK).await;
                            if probe_blocking_pool {
                                tokio::task::spawn_blocking(|| ())
                                    .await
                                    .expect("blocking probe finished");
                            }
                        } => {
                            let now = Instant::now();
                            max_gap = max_gap.max(now.duration_since(last_tick));
                            last_tick = now;
                            ticks += 1;
                        }
                    }
                }
            });
            Self { done, monitor }
        }

        async fn assert_responsive(self) {
            self.assert_responsive_with_ticks(0).await;
        }

        async fn assert_responsive_with_ticks(self, min_ticks: u32) {
            self.done.send(Instant::now()).expect("heartbeat running");
            let (max_gap, ticks) = bounded(self.monitor).await.expect("heartbeat finished");
            assert!(
                ticks >= min_ticks,
                "only {ticks} scheduler ticks observed, expected at least {min_ticks}"
            );
            assert!(
                max_gap < MAX_SCHEDULER_GAP,
                "scheduler paused for {max_gap:?}"
            );
        }
    }

    async fn observe_scheduler_progress(operation: Pin<&mut impl Future>) {
        tokio::select! {
            biased;
            _ = operation => panic!("operation completed before the fixture released it"),
            () = scheduler_ticks() => {}
        }
    }

    async fn scheduler_ticks() {
        for _ in 0..3 {
            tokio::time::sleep(SCHEDULER_TICK).await;
        }
    }

    async fn bounded<F: Future>(operation: F) -> F::Output {
        tokio::time::timeout(FIXTURE_TIMEOUT, operation)
            .await
            .expect("fixture made no progress before its deadline")
    }

    fn assert_watchdog_window(phase: &str, elapsed: Duration, deadline: Duration) {
        let minimum = deadline
            .checked_sub(Duration::from_millis(50))
            .expect("watchdog deadline exceeds its early tolerance");
        let maximum = deadline + WATCHDOG_COMPLETION_TOLERANCE;
        assert!(
            (minimum..=maximum).contains(&elapsed),
            "{phase} timeout arrived after {elapsed:?}, expected {minimum:?} to {maximum:?}"
        );
    }

    async fn load_async(
        path: &Path,
        entry: Option<ScriptEntry>,
        limits: &ScriptLimits,
    ) -> Result<ScriptVm, ScriptError> {
        if let Some(entry) = entry {
            ScriptVm::load_entry_async(entry, limits).await
        } else {
            ScriptVm::load_async(path, limits).await
        }
    }

    fn single_blocking_slot_runtime() -> tokio::runtime::Runtime {
        tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .max_blocking_threads(1)
            .build()
            .expect("current-thread runtime")
    }

    async fn occupy_blocking_slot() -> (mpsc::Sender<()>, tokio::task::JoinHandle<()>) {
        let (occupied, started) = oneshot::channel();
        let (release, wait) = mpsc::channel();
        let blocker = tokio::task::spawn_blocking(move || {
            occupied.send(()).expect("test is waiting");
            wait.recv_timeout(FIXTURE_TIMEOUT)
                .expect("release blocking slot");
        });
        bounded(started).await.expect("blocking slot occupied");
        (release, blocker)
    }

    #[test]
    fn read_async_waits_for_blocking_capacity_without_stalling_tokio() {
        let dir = TempDir::new().expect("tempdir");
        let source = b"export function plan() { return { ok: true }; }\r\n";
        let path = dir.path().join("pipeline.js");
        single_blocking_slot_runtime().block_on(async {
            let (release, blocker) = occupy_blocking_slot().await;

            let read = ScriptEntry::read_async(&path);
            tokio::pin!(read);
            let heartbeat = SchedulerHeartbeat::start();
            observe_scheduler_progress(read.as_mut()).await;
            write_bytes(dir.path(), "pipeline.js", source);
            release.send(()).expect("blocking slot still occupied");
            let entry = bounded(read).await;
            heartbeat.assert_responsive().await;
            let entry = entry.expect("async read");
            assert_eq!(entry.blake3(), blake3::hash(source).to_hex().as_str());
            bounded(blocker).await.expect("blocking fixture finished");
        });
    }

    #[rstest]
    #[case::from_path(false)]
    #[case::from_entry(true)]
    fn async_load_waits_for_blocking_capacity_without_stalling_tokio(#[case] pre_read: bool) {
        let dir = TempDir::new().expect("tempdir");
        let source = b"export function plan() { return { ok: true }; }\n";
        let path = dir.path().join("pipeline.js");
        let entry = pre_read.then(|| {
            write_bytes(dir.path(), "pipeline.js", source);
            ScriptEntry::read(&path).expect("pre-read entry")
        });
        single_blocking_slot_runtime().block_on(async {
            let limits = ScriptLimits::default();
            let (release, blocker) = occupy_blocking_slot().await;
            let load = load_async(&path, entry, &limits);
            tokio::pin!(load);
            let heartbeat = SchedulerHeartbeat::start();
            observe_scheduler_progress(load.as_mut()).await;
            if !pre_read {
                write_bytes(dir.path(), "pipeline.js", source);
            }
            release.send(()).expect("blocking slot still occupied");
            let vm = bounded(load).await;
            heartbeat.assert_responsive().await;
            let vm = vm.expect("load after setup is released");
            assert_eq!(vm.entry_blake3(), blake3::hash(source).to_hex().as_str());
            assert_eq!(
                bounded(vm.plan_async(BTreeMap::new())).await.expect("plan"),
                json!({ "ok": true })
            );
            bounded(blocker).await.expect("blocking fixture finished");
        });
    }

    #[rstest]
    #[case::from_path(false)]
    #[case::from_entry(true)]
    fn async_load_leaves_tokio_responsive_during_module_evaluation(#[case] pre_read: bool) {
        let dir = TempDir::new().expect("tempdir");
        write_bytes(
            dir.path(),
            "pipeline.js",
            br"
            let total = 0;
            for (let i = 0; i < 1_000_000_000; i++) { total += i % 7; }
            export function plan() { return { total }; }
        ",
        );
        let path = dir.path().join("pipeline.js");
        let entry = pre_read.then(|| ScriptEntry::read(&path).expect("pre-read entry"));
        let limits = ScriptLimits {
            load_deadline: Duration::from_millis(400),
            ..ScriptLimits::default()
        };
        let runtime = single_blocking_slot_runtime();
        runtime.block_on(async {
            let heartbeat = SchedulerHeartbeat::start();
            // The sole blocking worker should be free while the VM thread bootstraps.
            let blocking_pool_heartbeat = SchedulerHeartbeat::start_with_blocking_probe(true);
            let started = Instant::now();
            let result = bounded(load_async(&path, entry, &limits)).await;
            let elapsed = started.elapsed();
            heartbeat.assert_responsive_with_ticks(5).await;
            blocking_pool_heartbeat.assert_responsive_with_ticks(5).await;

            assert_watchdog_window("module", elapsed, limits.load_deadline);
            let error = result.err().expect("module watchdog interrupts the arithmetic loop");
            assert!(
                matches!(error, ScriptError::Timeout { phase: "module load", limit } if limit == limits.load_deadline),
                "expected configured module load timeout, got {error:?}"
            );
        });
        let shutdown_started = Instant::now();
        runtime.shutdown_timeout(FIXTURE_TIMEOUT);
        let shutdown_elapsed = shutdown_started.elapsed();
        assert!(
            shutdown_elapsed < Duration::from_secs(1),
            "VM thread did not exit promptly after module watchdog timeout ({shutdown_elapsed:?})"
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn load_entry_async_preserves_pre_read_bytes_and_digest() {
        let dir = TempDir::new().expect("tempdir");
        let source = b"export function plan() { return { version: 'original' }; }\r\n";
        let path = dir.path().join("pipeline.js");
        write_bytes(dir.path(), "pipeline.js", source);
        let entry = bounded(ScriptEntry::read_async(&path))
            .await
            .expect("read entry");
        write_bytes(
            dir.path(),
            "pipeline.js",
            b"throw new Error('changed entry');",
        );

        let vm = bounded(ScriptVm::load_entry_async(entry, &ScriptLimits::default()))
            .await
            .expect("load pre-read bytes");
        assert_eq!(vm.entry_blake3(), blake3::hash(source).to_hex().as_str());
        assert_eq!(
            bounded(vm.plan_async(BTreeMap::new())).await.expect("plan"),
            json!({ "version": "original" })
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn plan_async_leaves_tokio_responsive_during_plan_evaluation() {
        let dir = TempDir::new().expect("tempdir");
        write_bytes(
            dir.path(),
            "pipeline.js",
            br#"
            import { file } from "orno";
            export const env = ["ITEM"];
            export function plan(ctx) {
                for (let attempts = 0; attempts < 100_000; attempts++) {
                    if (file("release.txt") === "ready") return { item: ctx.env.ITEM };
                }
                throw new Error("plan fixture was never released");
            }
        "#,
        );
        write_bytes(dir.path(), "release.txt", b"wait");
        let path = dir.path().join("pipeline.js");
        let vm = bounded(ScriptVm::load_async(&path, &ScriptLimits::default()))
            .await
            .expect("load module");
        let plan = vm.plan_async(BTreeMap::from([("ITEM".into(), "fixture".into())]));
        tokio::pin!(plan);
        let heartbeat = SchedulerHeartbeat::start();
        observe_scheduler_progress(plan.as_mut()).await;
        write_bytes(dir.path(), "release.txt", b"ready");
        let plan = bounded(plan).await;
        heartbeat.assert_responsive().await;
        assert_eq!(plan.expect("plan"), json!({ "item": "fixture" }));
    }

    #[tokio::test(flavor = "current_thread")]
    async fn plan_async_leaves_tokio_responsive_through_plan_watchdog_timeout() {
        let dir = TempDir::new().expect("tempdir");
        write_bytes(
            dir.path(),
            "pipeline.js",
            br#"
            export const env = ["MODE"];
            export function plan(ctx) {
                if (ctx.env.MODE === "quick") {
                    return { recovered: true };
                }
                let total = 0;
                for (let i = 0; i < 1_000_000_000; i++) { total += i % 7; }
                return { total };
            }
        "#,
        );
        let path = dir.path().join("pipeline.js");
        let limits = ScriptLimits {
            plan_deadline: Duration::from_millis(400),
            ..ScriptLimits::default()
        };
        let vm = bounded(ScriptVm::load_async(&path, &limits))
            .await
            .expect("load module");

        let plan = vm.plan_async(BTreeMap::from([("MODE".into(), "slow".into())]));
        tokio::pin!(plan);
        let heartbeat = SchedulerHeartbeat::start();
        let started = Instant::now();
        observe_scheduler_progress(plan.as_mut()).await;
        let result = bounded(plan).await;
        let elapsed = started.elapsed();

        assert_watchdog_window("plan", elapsed, limits.plan_deadline);
        let error = result.expect_err("plan watchdog interrupts the arithmetic loop");
        assert!(
            matches!(error, ScriptError::Timeout { phase: "plan()", limit } if limit == limits.plan_deadline),
            "expected configured plan() timeout, got {error:?}"
        );

        let recovery_started = Instant::now();
        let recovered = tokio::time::timeout(
            limits.plan_deadline,
            vm.plan_async(BTreeMap::from([("MODE".into(), "quick".into())])),
        )
        .await
        .expect("follow-up plan finished promptly after watchdog interruption")
        .expect("VM evaluates follow-up plan after watchdog interruption");
        assert_eq!(recovered, json!({ "recovered": true }));
        let recovery_elapsed = recovery_started.elapsed();
        assert!(
            recovery_elapsed < limits.plan_deadline,
            "follow-up plan took {recovery_elapsed:?} after watchdog interruption"
        );
        heartbeat.assert_responsive_with_ticks(5).await;
    }

    struct ConsoleGate {
        started: oneshot::Receiver<()>,
        release: mpsc::Sender<()>,
        plan_written: Arc<Notify>,
        output: Arc<Mutex<Vec<u8>>>,
    }

    struct ConsoleRelease {
        started: oneshot::Sender<()>,
        release: mpsc::Receiver<()>,
        vm_exit: Option<oneshot::Sender<()>>,
    }

    thread_local! {
        static VM_EXIT: Cell<Option<oneshot::Sender<()>>> = const { Cell::new(None) };
    }

    #[derive(Clone, Copy)]
    enum ConsoleGatePoint {
        FirstRecord,
        FinalPlanRecord,
        AdmissionDiagnostic,
    }

    struct GatedConsoleWriter {
        gate: Arc<Mutex<Option<ConsoleRelease>>>,
        pause_at: ConsoleGatePoint,
        plan_written: Arc<Notify>,
        output: Arc<Mutex<Vec<u8>>>,
    }

    impl Write for GatedConsoleWriter {
        fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
            // The formatter writes each complete record to this full-write sink.
            let plan_record = bytes.ends_with(b"\n")
                && bytes
                    .windows(b"plan fixture".len())
                    .any(|part| part == b"plan fixture");
            let pause = match self.pause_at {
                ConsoleGatePoint::FirstRecord => true,
                ConsoleGatePoint::FinalPlanRecord => plan_record,
                ConsoleGatePoint::AdmissionDiagnostic => {
                    let message = b"pipeline module loaded";
                    bytes.ends_with(b"\n")
                        && bytes.windows(message.len()).any(|part| part == message)
                },
            };
            if pause {
                let gate = self.gate.lock().expect("gate lock").take();
                if let Some(gate) = gate {
                    if let Some(exit) = gate.vm_exit {
                        // The VM's thread-local sender survives the console write and closes on exit.
                        VM_EXIT.with(|slot| assert!(slot.replace(Some(exit)).is_none()));
                    }
                    gate.started
                        .send(())
                        .expect("awaiting gated console record");
                    gate.release
                        .recv_timeout(FIXTURE_TIMEOUT)
                        .expect("Tokio scheduler did not release console output");
                }
            }
            self.output
                .lock()
                .expect("output lock")
                .extend_from_slice(bytes);
            if plan_record {
                self.plan_written.notify_one();
            }
            Ok(bytes.len())
        }

        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }

    fn gated_console(
        pause_at: ConsoleGatePoint,
        vm_exit: Option<oneshot::Sender<()>>,
    ) -> (tracing::Dispatch, ConsoleGate) {
        let (entered, started) = oneshot::channel();
        let (release, wait) = mpsc::channel();
        let gate = Arc::new(Mutex::new(Some(ConsoleRelease {
            started: entered,
            release: wait,
            vm_exit,
        })));
        let plan_written = Arc::new(Notify::new());
        let output = Arc::new(Mutex::new(Vec::new()));
        let level = if matches!(pause_at, ConsoleGatePoint::AdmissionDiagnostic) {
            tracing::Level::DEBUG
        } else {
            tracing::Level::WARN
        };
        let subscriber = tracing_subscriber::fmt()
            .with_ansi(false)
            .with_max_level(level)
            .with_writer({
                let plan_written = Arc::clone(&plan_written);
                let output = Arc::clone(&output);
                move || GatedConsoleWriter {
                    gate: Arc::clone(&gate),
                    pause_at,
                    plan_written: Arc::clone(&plan_written),
                    output: Arc::clone(&output),
                }
            })
            .finish();
        (
            tracing::Dispatch::new(subscriber),
            ConsoleGate {
                started,
                release,
                plan_written,
                output,
            },
        )
    }

    async fn planned_console_vm(path: &Path) -> (ScriptVm, PipelineSpec, Arc<Redactor>) {
        std::fs::write(
            path,
            br#"
        console.warn("startup fixture credential-value");
        export function plan() {
            console.warn("plan fixture");
            return {
                budget: { max_agent_calls: 1, timeout_secs: 5 },
                commands: { fixture: { argv: ["fixture"], env: { TOKEN: "credential-value" } } },
            };
        }
    "#,
        )
        .expect("write console fixture");
        let vm = bounded(ScriptVm::load_async(path, &ScriptLimits::default()))
            .await
            .expect("load console fixture");
        let plan = bounded(vm.plan_async(BTreeMap::new())).await.expect("plan");
        let spec = PipelineSpec::from_plan_value(plan, &vm.declared().secrets).expect("valid spec");
        let redactor = Arc::new(Redactor::new(&spec.literal_credentials()));
        (vm, spec, redactor)
    }

    #[tokio::test(flavor = "current_thread")]
    async fn admit_console_async_leaves_tokio_responsive_until_ordered_flush() {
        let dir = TempDir::new().expect("tempdir");
        let (dispatch, mut gate) = gated_console(ConsoleGatePoint::FinalPlanRecord, None);
        let (vm, spec, redactor) = planned_console_vm(&dir.path().join("pipeline.js"))
            .with_subscriber(dispatch.clone())
            .await;
        assert!(gate.output.lock().expect("output lock").is_empty());

        let admit = vm
            .admit_console_async(&spec, &redactor)
            .with_subscriber(dispatch);
        tokio::pin!(admit);
        let heartbeat = SchedulerHeartbeat::start();
        tokio::select! {
            biased;
            () = admit.as_mut() => panic!("admission returned before flushing the deferred console"),
            result = bounded(&mut gate.started) => result.expect("admission reached final console write"),
        }
        {
            let bytes = gate.output.lock().expect("output lock");
            let logs = std::str::from_utf8(&bytes).expect("UTF-8 console output");
            assert_eq!(logs.matches("startup fixture ***").count(), 1, "{logs}");
            assert!(!logs.contains("plan fixture"), "{logs}");
        }
        observe_scheduler_progress(admit.as_mut()).await;
        gate.release.send(()).expect("console flush still waiting");
        bounded(admit).await;
        {
            let bytes = gate.output.lock().expect("output lock");
            let logs = std::str::from_utf8(&bytes).expect("UTF-8 console output");
            assert!(!logs.contains("credential-value"), "{logs}");
            assert_eq!(logs.matches("startup fixture ***").count(), 1, "{logs}");
            assert_eq!(logs.matches("plan fixture").count(), 1, "{logs}");
            let startup = logs
                .find("startup fixture ***")
                .expect("startup log admitted with redacted credential");
            let plan = logs.find("plan fixture").expect("plan log admitted");
            assert!(startup < plan, "{logs}");
        }
        heartbeat.assert_responsive_with_ticks(2).await;
    }

    #[tokio::test(flavor = "current_thread")]
    async fn admit_console_async_leaves_tokio_responsive_during_admission_diagnostic() {
        let dir = TempDir::new().expect("tempdir");
        let (dispatch, mut gate) = gated_console(ConsoleGatePoint::AdmissionDiagnostic, None);
        let (vm, spec, redactor) = planned_console_vm(&dir.path().join("credential-value.js"))
            .with_subscriber(dispatch.clone())
            .await;

        let admit = vm
            .admit_console_async(&spec, &redactor)
            .with_subscriber(dispatch);
        tokio::pin!(admit);
        tokio::select! {
            biased;
            () = admit.as_mut() => panic!("admission returned before writing its diagnostic"),
            result = bounded(&mut gate.started) => result.expect("admission reached its diagnostic"),
        }
        bounded(gate.plan_written.notified()).await;
        observe_scheduler_progress(admit.as_mut()).await;
        gate.release.send(()).expect("diagnostic still waiting");
        bounded(admit).await;

        let bytes = gate.output.lock().expect("output lock");
        let logs = std::str::from_utf8(&bytes).expect("UTF-8 console output");
        let mut diagnostics = logs
            .lines()
            .filter(|line| line.contains("pipeline module loaded"));
        let diagnostic = diagnostics.next().expect("admission diagnostic written");
        assert!(diagnostics.next().is_none(), "{logs}");
        assert!(diagnostic.contains("***.js"), "{diagnostic}");
        assert!(!diagnostic.contains("credential-value"), "{diagnostic}");
    }

    #[test]
    fn dropping_vm_leaves_tokio_responsive_while_console_is_still_flushing() {
        let (running, stopped) = mpsc::channel::<()>();
        let worker = std::thread::spawn(move || {
            let _running = running;
            let dir = TempDir::new().expect("tempdir");
            single_blocking_slot_runtime().block_on(assert_responsive_vm_shutdown(dir.path()));
        });
        // The wall-clock deadline keeps advancing even if Drop stalls Tokio.
        assert_eq!(
            stopped.recv_timeout(4 * FIXTURE_TIMEOUT),
            Err(mpsc::RecvTimeoutError::Disconnected),
            "VM shutdown fixture exceeded its wall-clock deadline"
        );
        worker.join().expect("VM shutdown fixture failed");
    }

    async fn assert_responsive_vm_shutdown(dir: &Path) {
        let (vm_exit, exited) = oneshot::channel();
        let (dispatch, mut gate) = gated_console(ConsoleGatePoint::FirstRecord, Some(vm_exit));
        let (vm, spec, redactor) = planned_console_vm(&dir.join("pipeline.js")).await;
        {
            let admit = vm
                .admit_console_async(&spec, &redactor)
                .with_subscriber(dispatch);
            tokio::pin!(admit);
            tokio::select! {
                biased;
                () = admit => panic!("admission returned before flushing the deferred console"),
                result = bounded(&mut gate.started) => result.expect("admission started console flush"),
            }
        }

        let heartbeat = SchedulerHeartbeat::start();
        drop(vm);
        scheduler_ticks().await;
        gate.release
            .send(())
            .expect("VM drop stalled the scheduler until the writer timed out");
        bounded(gate.plan_written.notified()).await;
        bounded(exited)
            .await
            .expect_err("the VM thread drops the sender on exit");
        heartbeat.assert_responsive().await;
    }
}
