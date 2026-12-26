//! Agent roots added to a listed sandbox.

use super::*;

fn all_at(w: &Path, rels: &[&str]) -> Vec<PathBuf> {
    rels.iter().map(|rel| at(w, rel)).collect()
}

// Paths are relative to a canonical temp dir `w` holding `sub`, `sub/.git`, `.git` and `target`.
#[rstest]
#[case::rw_root_unlisted(&[("", RootMode::Rw)], &[], &[], &[], &[""])]
#[case::ro_root_unlisted(&[("", RootMode::Rw), ("sub", RootMode::Ro)], &[], &[], &["sub"], &[""])]
#[case::rw_root_equal_to_a_listed_ro_path(&[("", RootMode::Rw)], &[""], &[], &[], &[])]
#[case::ro_root_equal_to_a_listed_ro_path_is_not_duplicated(&[("sub", RootMode::Ro)], &["sub"], &[], &[], &[])]
#[case::rw_root_holding_listed_paths_is_read_only(&[("", RootMode::Rw)], &[".git"], &["target"], &[""], &[])]
#[case::rw_root_inside_a_listed_ro_path_gets_no_bind(&[("sub", RootMode::Rw)], &[""], &[], &[], &[])]
#[case::rw_root_inside_a_listed_rw_path_gets_no_bind(&[("target", RootMode::Rw)], &[], &[""], &[], &[])]
#[case::ro_root_inside_a_listed_rw_path_is_still_bound(&[("sub", RootMode::Ro)], &[], &[""], &["sub"], &[])]
#[case::ro_root_equal_to_a_listed_rw_path_is_still_bound_read_only(&[("", RootMode::Rw), ("sub", RootMode::Ro)], &[], &["sub"], &["", "sub"], &[])]
#[case::rw_root_inside_a_listed_rw_path_holding_a_listed_ro_path_gets_no_bind(&[("", RootMode::Rw), ("sub", RootMode::Rw)], &["sub/.git"], &[""], &[], &[])]
fn with_root_binds_never_widens_the_listed_sandbox(
    #[case] roots: &[(&str, RootMode)],
    #[case] listed_ro: &[&str],
    #[case] listed_rw: &[&str],
    #[case] added_ro: &[&str],
    #[case] added_rw: &[&str],
) {
    let dir = tmp();
    let w = dir.path().canonicalize().expect("canonical");
    for sub in ["sub", "sub/.git", ".git", "target"] {
        std::fs::create_dir(w.join(sub)).expect("mkdir");
    }
    let roots: Vec<Root> = roots
        .iter()
        .map(|&(rel, mode)| match mode {
            RootMode::Rw => Root::rw(at(&w, rel)),
            RootMode::Ro => Root::ro(at(&w, rel)),
        })
        .collect();
    let listed = SandboxSpec {
        ro: all_at(&w, listed_ro),
        rw: all_at(&w, listed_rw),
        network: false,
    };

    let got = listed.with_root_binds(&roots, None).expect("roots resolve");

    assert_eq!(got.ro, all_at(&w, &[listed_ro, added_ro].concat()), "ro");
    assert_eq!(got.rw, all_at(&w, &[listed_rw, added_rw].concat()), "rw");
}

/// A canonical temp dir holding the `dirs` and the `(link, target)` symlinks, relative to it.
#[cfg(unix)]
fn linked_tree(dirs: &[&str], links: &[(&str, &str)]) -> (TempDir, PathBuf) {
    let dir = tmp();
    let w = dir.path().canonicalize().expect("canonical");
    for sub in dirs {
        std::fs::create_dir_all(w.join(sub)).expect("mkdir");
    }
    for (link, target) in links {
        std::os::unix::fs::symlink(target, w.join(link)).expect("symlink");
    }
    (dir, w)
}

#[cfg(unix)]
#[rstest]
#[case::root_is_the_link("real_vendor", ("vendor", "real_vendor"), "vendor", "vendor")]
#[case::ancestor_is_the_link("real/vendor", ("lnk", "real"), "lnk/vendor", "lnk")]
fn with_root_binds_refuses_an_ro_root_behind_a_link_in_a_writable_mount(
    #[case] dir: &str,
    #[case] link: (&str, &str),
    #[case] ro_root: &str,
    #[case] named_link: &str,
) {
    let (_dir, w) = linked_tree(&[dir], &[link]);
    let roots = vec![Root::rw(&w), Root::ro(w.join(ro_root))];

    let err = spec(&[], &[], false)
        .with_root_binds(&roots, None)
        .expect_err("Bash could replace the link");

    let SandboxError::InvalidPath { field, reason, .. } = err else {
        panic!("expected InvalidPath, got {err:?}");
    };
    assert_eq!(field, "roots");
    let link = w.join(named_link).display().to_string();
    assert!(reason.contains(&link), "{reason}");
}

#[cfg(unix)]
#[test]
fn with_root_binds_keeps_an_ro_root_behind_a_link_outside_every_writable_mount() {
    let (_dir, w) = linked_tree(&["work", "ro_dir"], &[("link_to_ro", "ro_dir")]);
    let roots = vec![Root::rw(w.join("work")), Root::ro(w.join("link_to_ro"))];

    let got = spec(&[], &[], false)
        .with_root_binds(&roots, None)
        .expect("the link is not mounted writable");

    assert_eq!(got.ro, vec![w.join("ro_dir")]);
    assert_eq!(got.rw, vec![w.join("work")]);
}

#[cfg(unix)]
#[test]
fn with_root_binds_keeps_an_ro_root_behind_a_link_under_a_read_only_mount() {
    let (_dir, w) = linked_tree(&["sealed/real", "target"], &[("sealed/lnk", "real")]);
    let roots = vec![Root::rw(&w), Root::ro(w.join("sealed/lnk"))];
    let listed = spec(&[&w.join("sealed")], &[&w.join("target")], false);

    let got = listed
        .with_root_binds(&roots, None)
        .expect("a read-only mount sits over the link");

    assert!(got.ro.contains(&w.join("sealed/real")), "{got:?}");
}
