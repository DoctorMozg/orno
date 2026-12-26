//! Entry files reached through a symlink.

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

    let err =
        ScriptEntry::read(&link).expect_err("a link to a file over MAX_FILE_BYTES must be refused");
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
