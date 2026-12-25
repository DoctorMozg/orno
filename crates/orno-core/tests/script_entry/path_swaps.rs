//! Paths swapped while the entry is being opened.

use super::*;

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
