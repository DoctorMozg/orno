use tempfile::TempDir;

use crate::pipeline::Root;

/// Tree shared by the `Grep` and `Glob` tests:
/// `a.rs`, `sub/b.rs`, `sub/c.txt` are visible; `ignored/`, `.hidden/`
/// and `bin.dat` must be skipped.
pub(crate) fn sample_tree() -> TempDir {
    let tmp = TempDir::new().expect("create tempdir");
    let write = |rel: &str, body: &[u8]| {
        let path = tmp.path().join(rel);
        std::fs::create_dir_all(path.parent().unwrap()).expect("mkdir");
        std::fs::write(path, body).expect("seed file");
    };
    write("a.rs", b"fn main() {}\nlet needle = 1;\n");
    write("sub/b.rs", b"Needle here\n");
    write("sub/c.txt", b"nothing\n");
    write(".gitignore", b"ignored/\n");
    write("ignored/x.rs", b"needle ignored\n");
    write(".hidden/h.rs", b"needle hidden\n");
    write("bin.dat", b"needle\0\x01\n");
    tmp
}

pub(crate) fn skipped_footer_tree(capped: bool) -> TempDir {
    let tmp = TempDir::new().expect("create footer fixture");
    std::fs::write(tmp.path().join("kept.rs"), "needle\n").unwrap();
    std::fs::write(tmp.path().join(".gitignore"), "ignored/\n").unwrap();
    let dir = tmp.path().join("ignored");
    std::fs::create_dir(&dir).unwrap();
    std::fs::write(dir.join("nonmatch.txt"), "needle\n").unwrap();
    if capped {
        // The probe exhausts its budget reading the parent before opening any child.
        for index in 0..super::IGNORED_ENTRY_LIMIT {
            std::fs::write(dir.join(format!("{index}.txt")), "").unwrap();
        }
        let child = dir.join("later");
        std::fs::create_dir(&child).unwrap();
        std::fs::write(child.join("sentinel.rs"), "needle\n").unwrap();
    }
    tmp
}

pub(crate) fn roots_of(dirs: &[&TempDir]) -> Vec<Root> {
    dirs.iter().map(|d| Root::rw(d.path())).collect()
}

/// The parent `*` must no longer hide `plain.rs`; `.secret/` is hidden and ignored so the
/// skipped count shows whether it honors the hidden setting.
pub(crate) struct ParentIgnoreTree {
    _tmp: TempDir,
    pub(crate) root: std::path::PathBuf,
}

impl ParentIgnoreTree {
    pub(crate) fn roots(&self) -> Vec<Root> {
        vec![Root::rw(&self.root)]
    }
}

pub(crate) fn parent_ignore_tree(parent_ignore_file: &str) -> ParentIgnoreTree {
    let tmp = TempDir::new().expect("create tempdir");
    let write = |rel: &str, body: &str| {
        let path = tmp.path().join(rel);
        std::fs::create_dir_all(path.parent().unwrap()).expect("mkdir");
        std::fs::write(path, body).expect("seed file");
    };
    write(parent_ignore_file, "*\n");
    write("root/.gitignore", "ignored.rs\nbuild/\n.secret/\n");
    write("root/plain.rs", "needle plain\n");
    write("root/ignored.rs", "needle ignored\n");
    write("root/build/out1.rs", "needle build one\n");
    write("root/build/out2.rs", "needle build two\n");
    write("root/.hidden/h.rs", "needle hidden\n");
    write("root/.secret/s.rs", "needle secret\n");
    let root = tmp.path().join("root");
    ParentIgnoreTree { _tmp: tmp, root }
}

#[test]
fn parent_ignore_tree_puts_the_star_rule_above_the_walk_root() {
    for name in [".gitignore", ".ignore"] {
        let tree = parent_ignore_tree(name);
        let parent = tree.root.parent().expect("root has a parent");
        assert_eq!(std::fs::read_to_string(parent.join(name)).unwrap(), "*\n");
        assert!(!tree.root.join(".ignore").exists());
        for rel in [
            "plain.rs",
            "ignored.rs",
            "build/out1.rs",
            ".hidden/h.rs",
            ".secret/s.rs",
        ] {
            let body = std::fs::read_to_string(tree.root.join(rel)).unwrap();
            assert!(body.contains("needle"), "{rel}: {body}");
        }
    }
}
