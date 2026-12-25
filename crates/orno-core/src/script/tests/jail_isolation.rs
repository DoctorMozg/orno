//! Symlinks and directories swapped while a file is read.

use std::os::unix::fs::symlink;

use super::*;
use crate::script::jail::PipelineDir;

#[test]
fn parent_swap_between_resolve_and_read_module_is_rejected() {
    let outer = TempDir::new().expect("outer");
    let root = outer.path().join("root");
    let outside = outer.path().join("outside");
    write(
        &root,
        "pipeline.js",
        "export function plan() { return {}; }",
    );
    write(&root, "sub/helper.js", "export const v = \"inside\";");
    write(
        &outside,
        "helper.js",
        "export const v = \"OUTSIDE_SENTINEL\";",
    );

    let (jail, main) = PipelineDir::of_file(&root.join("pipeline.js")).expect("jail");
    let from_dir = main.parent().expect("parent");
    let resolved = jail
        .resolve(from_dir, "./sub/helper.js")
        .expect("resolve inside");

    std::fs::rename(root.join("sub"), outer.path().join("sub_old")).expect("rename sub");
    symlink(&outside, root.join("sub")).expect("symlink sub to outside");

    let result = jail.read_module(&resolved);
    assert!(
        result.is_err(),
        "parent swap between resolve and read_module must be rejected, got: {result:?}"
    );
}

#[test]
fn post_resolve_leaf_symlink_swap_is_rejected_by_read_module_while_read_text_allows_alias() {
    let dir = TempDir::new().expect("tempdir");
    write(
        dir.path(),
        "pipeline.js",
        "export function plan() { return {}; }",
    );
    write(dir.path(), "sub/helper.js", "export const v = \"module\";");
    write(dir.path(), "sub/not_a_module.txt", "NON_MODULE_TEXT");
    symlink("sub/not_a_module.txt", dir.path().join("alias.txt")).expect("alias symlink");

    let (jail, main) = PipelineDir::of_file(&dir.path().join("pipeline.js")).expect("jail");
    let from_dir = main.parent().expect("parent");
    let resolved = jail
        .resolve(from_dir, "./sub/helper.js")
        .expect("resolve helper inside root");

    let tmp_link = dir.path().join("sub/helper.tmp");
    symlink("not_a_module.txt", &tmp_link).expect("create inside-root symlink");
    std::fs::rename(&tmp_link, dir.path().join("sub/helper.js"))
        .expect("replace helper with inside-root symlink");

    let module_result = jail.read_module(&resolved);
    assert!(
        module_result.is_err(),
        "read_module must not follow post-resolution symlink: {module_result:?}"
    );
    assert_eq!(
        jail.read_text("alias.txt")
            .expect("read_text must still follow inside-root symlink"),
        "NON_MODULE_TEXT"
    );
}

#[test]
fn root_symlink_swap_after_of_file_stays_anchored_to_original_dir() {
    let outer = TempDir::new().expect("outer");
    let base = outer.path().canonicalize().expect("canon outer");
    let root = base.join("root");
    let outside = base.join("outside");
    write(
        &root,
        "pipeline.js",
        "export function plan() { return {}; }",
    );
    write(&root, "inside.txt", "inside-only");
    write(&root, "helper.js", "export const v = \"inside\";");
    write(&outside, "sentinel.txt", "OUTSIDE_SENTINEL");
    write(
        &outside,
        "helper.js",
        "export const v = \"OUTSIDE_SENTINEL\";",
    );

    let (jail, main) = PipelineDir::of_file(&root.join("pipeline.js")).expect("jail");
    let helper_path = main.parent().expect("parent").join("helper.js");

    std::fs::rename(&root, base.join("root_old")).expect("rename root");
    symlink(&outside, &root).expect("symlink root to outside");

    let sentinel = jail.read_text("sentinel.txt");
    assert!(
        sentinel.is_err(),
        "swapped root symlink must not expose outside sentinel: {sentinel:?}"
    );
    assert_eq!(
        jail.read_text("inside.txt")
            .expect("anchored root read_text"),
        "inside-only"
    );
    let module = jail
        .read_module(&helper_path)
        .expect("anchored root read_module");
    assert!(!module.contains("OUTSIDE_SENTINEL"), "{module}");
    assert_eq!(module, "export const v = \"inside\";");
}

#[test]
fn root_directory_swap_after_of_file_stays_anchored_to_original_dir() {
    let outer = TempDir::new().expect("outer");
    let base = outer.path().canonicalize().expect("canon outer");
    let root = base.join("root");
    let outside = base.join("outside");
    write(
        &root,
        "pipeline.js",
        "export function plan() { return {}; }",
    );
    write(&root, "inside.txt", "inside-only");
    write(&root, "helper.js", "export const v = \"inside\";");
    write(&outside, "sentinel.txt", "OUTSIDE_SENTINEL");
    write(
        &outside,
        "helper.js",
        "export const v = \"OUTSIDE_SENTINEL\";",
    );

    let (jail, main) = PipelineDir::of_file(&root.join("pipeline.js")).expect("jail");
    let helper_path = main.parent().expect("parent").join("helper.js");

    std::fs::rename(&root, base.join("root_old")).expect("rename root");
    std::fs::rename(&outside, &root).expect("replace root with distinct directory");

    let sentinel = jail.read_text("sentinel.txt");
    assert!(
        sentinel.is_err(),
        "swapped root directory must not expose outside sentinel: {sentinel:?}"
    );
    assert_eq!(
        jail.read_text("inside.txt")
            .expect("anchored root read_text"),
        "inside-only"
    );
    let module = jail
        .read_module(&helper_path)
        .expect("anchored root read_module");
    assert!(!module.contains("OUTSIDE_SENTINEL"), "{module}");
    assert_eq!(module, "export const v = \"inside\";");
}

#[test]
fn inside_root_symlink_aliases_work_for_imports_and_file() {
    let dir = TempDir::new().expect("tempdir");
    let canon_root = dir.path().canonicalize().expect("canon");
    write(
        dir.path(),
        "sub/helper.js",
        "export const greeting = \"from-sub\";",
    );
    write(dir.path(), "sub/data.txt", "inside-data");
    symlink("sub/helper.js", dir.path().join("alias.js")).expect("rel js symlink");
    symlink("sub/data.txt", dir.path().join("alias.txt")).expect("rel txt symlink");
    symlink(
        canon_root.join("sub/helper.js"),
        dir.path().join("abs_alias.js"),
    )
    .expect("abs js symlink");
    symlink(
        canon_root.join("sub/data.txt"),
        dir.path().join("abs_alias.txt"),
    )
    .expect("abs txt symlink");

    let js = "\
        import { file } from \"orno\";\n\
        import { greeting as relGreeting } from \"./alias.js\";\n\
        import { greeting as absGreeting } from \"./abs_alias.js\";\n\
        export function plan() {\n\
          return {\n\
            relGreeting,\n\
            absGreeting,\n\
            relText: file(\"alias.txt\"),\n\
            absText: file(\"abs_alias.txt\"),\n\
          };\n\
        }\n";
    let value = load_in(&dir, js)
        .expect("loads")
        .plan(BTreeMap::new())
        .expect("plans");
    assert_eq!(
        value,
        json!({
            "relGreeting": "from-sub",
            "absGreeting": "from-sub",
            "relText": "inside-data",
            "absText": "inside-data",
        })
    );
}

#[test]
fn static_outside_symlink_is_rejected_for_file() {
    let dir = TempDir::new().expect("tempdir");
    let outside = TempDir::new().expect("outside");
    write(outside.path(), "secret.txt", "OUTSIDE_SECRET");
    symlink(
        outside.path().join("secret.txt"),
        dir.path().join("link.txt"),
    )
    .expect("file symlink");
    symlink(outside.path(), dir.path().join("link_dir")).expect("dir symlink");

    for call in ["file(\"link.txt\")", "file(\"link_dir/secret.txt\")"] {
        let vm = load_in(&dir, &pipeline_js(&format!("return {{ v: {call} }};"))).expect("loads");
        let Err(ScriptError::Exception { message, .. }) = vm.plan(env()) else {
            panic!("{call} must throw a JS exception");
        };
        assert!(
            !message.contains("OUTSIDE_SECRET"),
            "outside content must not leak in error: {message}"
        );
    }
}

#[test]
fn symlink_cycle_exceeding_hop_limit_is_rejected() {
    let dir = TempDir::new().expect("tempdir");
    write(
        dir.path(),
        "pipeline.js",
        "export function plan() { return {}; }",
    );
    symlink("b.txt", dir.path().join("a.txt")).expect("symlink a -> b");
    symlink("a.txt", dir.path().join("b.txt")).expect("symlink b -> a");

    let (jail, main) = PipelineDir::of_file(&dir.path().join("pipeline.js")).expect("jail");
    let from_dir = main.parent().expect("parent");

    let read_err = jail
        .read_text("a.txt")
        .expect_err("symlink cycle must fail read_text");
    assert!(
        read_err.contains("too many levels of symbolic links"),
        "{read_err}"
    );

    let resolve_err = jail
        .resolve(from_dir, "a.txt")
        .expect_err("symlink cycle must fail resolve");
    assert!(
        resolve_err.contains("too many levels of symbolic links"),
        "{resolve_err}"
    );
}

#[cfg(unix)]
#[test]
fn canonical_inside_jail_absolute_symlink_survives_root_rename_and_rejects_alias_prefix() {
    let outer = TempDir::new().expect("outer");
    let base = outer.path().canonicalize().expect("canon outer");
    let real_root = base.join("real_root");
    let moved_root = base.join("moved_root");
    let outside = base.join("outside");
    let alias_root = base.join("alias_root");
    write(
        &real_root,
        "pipeline.js",
        "export function plan() { return {}; }",
    );
    write(&real_root, "sub/target.txt", "target-bytes");
    write(&outside, "sub/target.txt", "OUTSIDE-SENTINEL");

    let canon_root = real_root.canonicalize().expect("canon real_root");
    symlink(
        canon_root.join("sub/target.txt"),
        real_root.join("canon_link.txt"),
    )
    .expect("abs canon symlink");
    symlink(&real_root, &alias_root).expect("symlink alias_root -> real_root");
    symlink(
        alias_root.join("sub/target.txt"),
        real_root.join("alias_link.txt"),
    )
    .expect("abs alias symlink");

    let (dir, _) = PipelineDir::of_file(&real_root.join("pipeline.js")).expect("jail");

    let alias_err = dir
        .read_text("alias_link.txt")
        .expect_err("non-canonical external alias prefix must be refused");
    assert!(alias_err.contains("outside"), "{alias_err}");

    std::fs::rename(&real_root, &moved_root).expect("rename real_root");
    symlink(&outside, &real_root).expect("symlink real_root -> outside");

    let canon_text = dir
        .read_text("canon_link.txt")
        .expect("canonical inside-jail absolute symlink must read through anchored root_fd");
    assert_ne!(canon_text, "OUTSIDE-SENTINEL");
    assert_eq!(canon_text, "target-bytes");
}

#[test]
fn trailing_slash_on_regular_file_and_symlink_target_is_rejected() {
    let dir = TempDir::new().expect("tempdir");
    write(
        dir.path(),
        "pipeline.js",
        "export function plan() { return {}; }",
    );
    write(dir.path(), "note.txt", "regular-note");
    symlink("note.txt/", dir.path().join("alias_slash.txt")).expect("symlink with trailing slash");

    let (jail, _) = PipelineDir::of_file(&dir.path().join("pipeline.js")).expect("jail");

    assert!(
        jail.read_text("note.txt/").is_err(),
        "read_text must reject trailing slash on a regular file"
    );
    assert!(
        jail.read_text("alias_slash.txt").is_err(),
        "read_text must reject a symlink whose target ends with `/` on a regular file"
    );
}
