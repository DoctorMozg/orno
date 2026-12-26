use std::path::Path;

use super::paths_collide;

#[test]
fn paths_collide_handles_relative_bare_filename_and_file_symlink() {
    assert!(paths_collide(
        Path::new("out.ndjson"),
        Path::new("./out.ndjson")
    ));
    assert!(!paths_collide(
        Path::new("out.ndjson"),
        Path::new("other.ndjson")
    ));

    let dir = tempfile::tempdir().expect("tempdir");
    let sub = dir.path().join("sub");
    std::fs::create_dir(&sub).expect("create subdir");
    let direct = dir.path().join("tape.ndjson");
    let normalized = sub.join("../tape.ndjson");
    let distinct = dir.path().join("distinct.ndjson");
    assert!(paths_collide(&direct, &normalized));
    assert!(!paths_collide(&direct, &distinct));

    #[cfg(unix)]
    {
        let target = dir.path().join("record.ndjson");
        std::fs::write(&target, b"{}\n").expect("create target file");
        let link = dir.path().join("resume-link.ndjson");
        std::os::unix::fs::symlink(&target, &link).expect("create file symlink");
        assert!(paths_collide(&target, &link));
        assert!(paths_collide(&link, &target));
        assert!(!paths_collide(&link, &distinct));
    }
}
