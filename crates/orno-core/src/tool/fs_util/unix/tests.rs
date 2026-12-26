use super::super::super::ToolInvocation;
use super::*;
use crate::error::RecoverableKind;

#[test]
fn directory_revalidation_retains_timeout_context() {
    let path = Path::new("/fixture/ordinary-directory");
    let err = verify_dir_with(Mutation::Write, path, || {
        Err(io::Error::new(
            io::ErrorKind::TimedOut,
            "directory check timed out",
        ))
    })
    .unwrap_err();

    match err {
        ToolError::Recoverable {
            name,
            kind: RecoverableKind::Timeout,
            message,
        } => {
            assert_eq!(name, "Write");
            assert!(
                message.contains("/fixture/ordinary-directory"),
                "got {message:?}"
            );
            assert!(
                message.contains("directory check timed out"),
                "got {message:?}"
            );
        },
        other => panic!("expected a recoverable timeout, got {other:?}"),
    }
}

#[rstest::rstest]
#[case::plain(false, false)]
#[case::credentials(false, true)]
#[case::pii(true, false)]
#[test]
fn directory_revalidation_preserves_io_kind_with_safe_diagnostic(
    #[case] pii: bool,
    #[case] credentials: bool,
) {
    const PRIVATE_LABEL: &str = "synthetic-directory-label";
    let path = Path::new("/fixture").join(PRIVATE_LABEL);
    let config: crate::middleware::MiddlewareConfig = serde_json::from_value(serde_json::json!({
        "pii": {"recognizers": [{
            "id": "directory_fixture",
            "kind": "regex",
            "pattern": PRIVATE_LABEL,
            "action": "redact"
        }]}
    }))
    .unwrap();
    let middleware = config.resolve(None);
    let redactor = crate::events::Redactor::new(&std::collections::BTreeMap::from([(
        "SYNTHETIC_LABEL".to_owned(),
        PRIVATE_LABEL.to_owned(),
    )]));
    let inv = ToolInvocation {
        middleware: pii.then_some(&middleware),
        redactor: credentials.then_some(&redactor),
        ..ToolInvocation::for_test("call-1")
    };

    let err = verify_dir_with(Mutation::Edit, &path, || {
        Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            format!(
                "directory check refused by the filesystem at {}",
                path.display()
            ),
        ))
    })
    .unwrap_err();
    let err = inv.privacy().protect_jail_diagnostic(err);

    match err {
        ToolError::Invocation { name, source } => {
            assert_eq!(name, "Edit");
            assert_eq!(
                source.downcast_ref::<io::Error>().unwrap().kind(),
                io::ErrorKind::PermissionDenied
            );
            let diagnostic = crate::util::render_error_chain(source.as_ref());
            assert_eq!(diagnostic.contains(PRIVATE_LABEL), !pii && !credentials);
        },
        other => panic!("expected an I/O invocation failure, got {other:?}"),
    }
}

#[test]
fn directory_revalidation_refuses_mismatch_and_accepts_matching_identity() {
    let path = Path::new("/fixture/ordinary-directory");
    let err = verify_dir_with(Mutation::Write, path, || Ok(false)).unwrap_err();
    assert!(matches!(
        err,
        ToolError::Denied {
            code: ToolDenialCode::InvalidPath,
            ..
        }
    ));
    verify_dir_with(Mutation::Write, path, || Ok(true)).unwrap();
}

#[test]
fn open_absolute_dir_and_require_regular_enforce_unix_path_rules() {
    let relative = open_absolute_dir(Path::new("relative/dir")).unwrap_err();
    assert_eq!(relative.kind(), io::ErrorKind::InvalidInput);

    let dotdot = open_absolute_dir(Path::new("/tmp/../tmp")).unwrap_err();
    assert_eq!(dotdot.kind(), io::ErrorKind::InvalidInput);

    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().canonicalize().expect("canonical tempdir");
    let sub = root.join("sub");
    std::fs::create_dir(&sub).expect("mkdir");
    let link = root.join("link");
    std::os::unix::fs::symlink(&sub, &link).expect("symlink");

    let root_fd = open_absolute_dir(&root).expect("open root");
    let dir_stat = stat_leaf(&root_fd, OsStr::new("sub"))
        .expect("stat")
        .expect("exists");
    assert!(matches!(
        require_regular(&sub, &dir_stat),
        Err(ToolError::Denied {
            code: ToolDenialCode::InvalidPath,
            ..
        })
    ));

    let link_stat = stat_leaf(&root_fd, OsStr::new("link"))
        .expect("stat")
        .expect("exists");
    assert!(matches!(
        require_regular(&link, &link_stat),
        Err(ToolError::Denied {
            code: ToolDenialCode::Symlink,
            ..
        })
    ));
    assert!(matches!(
        open_dir(&root_fd, OsStr::new("link")),
        Err(Errno::LOOP)
    ));
}

#[test]
fn staged_file_cleans_up_on_drop_and_detects_stale_replacement() {
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().canonicalize().expect("canonical tempdir");
    let root_fd = open_absolute_dir(&root).expect("open root");

    // Dropping an unpersisted Staged removes its temporary file.
    let staged = Staged::new(&root_fd).expect("staged");
    let staged_path = root.join(&staged.name);
    assert!(staged_path.exists());
    drop(staged);
    assert!(!staged_path.exists());

    // If the staged name is replaced externally, persist refuses with ESTALE and drop leaves the replacement.
    let staged = Staged::new(&root_fd).expect("staged");
    let staged_path = root.join(&staged.name);
    std::fs::remove_file(&staged_path).expect("unlink");
    std::fs::write(&staged_path, b"outsider").expect("replace");
    assert_eq!(staged.persist(OsStr::new("out.txt")), Err(Errno::STALE));
    assert_eq!(std::fs::read(&staged_path).expect("kept"), b"outsider");

    // Target::commit with Mutation::Edit reads the anchored file and atomically updates it.
    let file = root.join("note.txt");
    std::fs::write(&file, b"before").expect("write");
    let target = Target::prepare(&root, &file, Mutation::Edit).expect("prepare edit");
    target
        .commit(
            CommitIdentity::Observed,
            |input, _| {
                let mut text = String::new();
                io::Read::read_to_string(&mut input.expect("edit input"), &mut text).expect("read");
                Ok(format!("{text}+after").into_bytes())
            },
            |_| Ok(()),
        )
        .expect("commit edit");
    assert_eq!(
        std::fs::read_to_string(&file).expect("read"),
        "before+after"
    );
}
