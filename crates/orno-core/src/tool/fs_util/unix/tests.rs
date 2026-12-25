use super::super::super::{ToolInvocation, protect_jail_diagnostic};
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
    let err = protect_jail_diagnostic(&inv, err);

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
