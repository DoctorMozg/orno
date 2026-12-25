//! The environment a command gets.

use std::collections::BTreeMap;

use super::*;
use crate::events::redactor::REDACTION_MARKER;
use crate::pipeline::{BashEnv, SecretString};

const CANARY: &str = "orno-bash-env-canary-7f3a9c2e";

fn env_of(set: &[(&str, SecretString)], pass: &[&str]) -> BashEnv {
    BashEnv {
        set: set
            .iter()
            .map(|(name, value)| ((*name).to_string(), value.clone()))
            .collect(),
        pass: pass.iter().map(ToString::to_string).collect(),
    }
}

async fn run_with_env(env: &BashEnv, command: &str) -> Result<String, ToolError> {
    BashHandler::default()
        .invoke(
            ToolInvocation {
                bash_env: env,
                ..ToolInvocation::for_test("call-1")
            },
            json!({ "command": command }),
        )
        .await
}

/// Cargo exports the package name to the test process; nothing else sets it.
fn host_pkg_name() -> String {
    let value =
        std::env::var("CARGO_PKG_NAME").expect("cargo sets CARGO_PKG_NAME for the test process");
    assert_eq!(value, env!("CARGO_PKG_NAME"));
    value
}

#[tokio::test]
async fn set_value_from_a_secret_is_redacted_in_bash_output() {
    let env = env_of(&[("TOKEN", SecretString::Literal(CANARY.into()))], &[]);
    let redactor = Redactor::new(&BTreeMap::from([("TOKEN".to_string(), CANARY.to_string())]));

    let out = BashHandler::default()
        .invoke(
            ToolInvocation {
                bash_env: &env,
                redactor: Some(&redactor),
                ..ToolInvocation::for_test("call-1")
            },
            json!({ "command": "echo \"len=${#TOKEN}\"; echo $TOKEN" }),
        )
        .await
        .expect("echo must succeed");

    assert!(
        out.contains(&format!("len={}", CANARY.len())),
        "TOKEN did not reach the shell: {out}"
    );
    assert!(out.contains(REDACTION_MARKER), "{out}");
    assert!(!out.contains(CANARY), "secret leaked: {out}");
}

#[tokio::test]
async fn set_extends_the_safe_allowlist() {
    let env = env_of(&[("ORNO_TEST_FOO", "from-set".into())], &[]);
    let host_path = std::env::var("PATH").expect("PATH is set");

    let out = run_with_env(&env, "echo \"foo=$ORNO_TEST_FOO\"; echo \"path=$PATH\"")
        .await
        .unwrap();

    assert!(out.contains("foo=from-set\n"), "{out}");
    assert!(out.contains(&format!("path={host_path}\n")), "{out}");
}

#[rstest::rstest]
#[case::over_the_allowlist(&[], "HOME")]
#[case::over_pass(&["CARGO_PKG_NAME"], "CARGO_PKG_NAME")]
#[tokio::test]
async fn set_wins(#[case] pass: &[&str], #[case] name: &str) {
    let env = env_of(&[(name, "/orno-set-wins".into())], pass);

    let out = run_with_env(&env, &format!("echo \"v=${name}\""))
        .await
        .unwrap();

    assert!(out.contains("v=/orno-set-wins\n"), "{out}");
}

#[tokio::test]
async fn pass_copies_a_host_variable() {
    let expected = host_pkg_name();
    let env = env_of(&[], &["CARGO_PKG_NAME"]);

    let out = run_with_env(&env, "echo \"pkg=[$CARGO_PKG_NAME]\"")
        .await
        .unwrap();

    assert!(out.contains(&format!("pkg=[{expected}]")), "{out}");
}

#[tokio::test]
async fn host_variable_not_passed_stays_invisible() {
    let host_value = host_pkg_name();
    let env = env_of(&[("ORNO_TEST_FOO", "x".into())], &["ORNO_TEST_OTHER"]);

    let out = run_with_env(&env, "echo \"pkg=[$CARGO_PKG_NAME]\"")
        .await
        .unwrap();

    assert!(out.contains("pkg=[]"), "{out}");
    assert!(!out.contains(&host_value), "{out}");
}

#[tokio::test]
async fn passing_a_name_the_host_lacks_leaves_it_unset() {
    let env = env_of(&[], &["ORNO_TEST_SURELY_UNSET_ON_HOST"]);

    let out = run_with_env(&env, "echo \"v=${ORNO_TEST_SURELY_UNSET_ON_HOST-unset}\"")
        .await
        .unwrap();

    assert!(out.contains("v=unset"), "{out}");
}

#[tokio::test]
async fn unresolved_secret_in_set_is_an_error_and_the_command_does_not_run() {
    let dir = TempDir::new().expect("tempdir");
    let marker = dir.path().join("ran");
    let env = env_of(&[("TOKEN", SecretString::secret("API_TOKEN"))], &[]);

    let err = run_with_env(&env, &format!("touch {}", marker.display()))
        .await
        .expect_err("an unresolved secret handle must not run silently");

    let ToolError::Invocation { name, source } = &err else {
        panic!("expected ToolError::Invocation, got {err:?}");
    };
    assert_eq!(name, "Bash");
    // The variable is `TOKEN`; `API_TOKEN` is only the secret it refers to.
    let message = format!("{err}: {source}");
    assert!(
        message.replace("API_TOKEN", "").contains("TOKEN"),
        "{message}"
    );
    assert!(!marker.exists(), "the command ran without TOKEN");
}

#[rstest::rstest]
#[case::literal(SecretString::Literal("v".into()))]
#[case::unresolved(SecretString::secret("API_TOKEN"))]
#[tokio::test]
async fn read_only_root_refusal_comes_before_env_setup(#[case] value: SecretString) {
    let dir = TempDir::new().expect("tempdir");
    let vendor = dir.path().join("vendor");
    std::fs::create_dir(&vendor).expect("mkdir");
    let roots = vec![Root::rw(dir.path()), Root::ro(&vendor)];
    let env = env_of(&[("TOKEN", value)], &["CARGO_PKG_NAME"]);

    let err = BashHandler::default()
        .invoke(
            ToolInvocation {
                bash_env: &env,
                ..ToolInvocation::for_test_with_roots("call-1", &roots)
            },
            json!({ "command": "true" }),
        )
        .await
        .expect_err("an unsandboxed shell next to an ro root must be denied");

    assert!(
        matches!(
            err,
            ToolError::Denied {
                code: ToolDenialCode::ReadOnlyRoot,
                ..
            }
        ),
        "got {err:?}"
    );
}

// The refusal sits in bind derivation, before bwrap runs, so no sandbox is ever entered.
#[cfg(all(target_os = "linux", feature = "sandbox"))]
#[rstest::rstest]
#[case::literal(SecretString::Literal("v".into()))]
#[case::unresolved(SecretString::secret("API_TOKEN"))]
#[tokio::test]
async fn dotdot_root_refusal_comes_before_env_setup(#[case] value: SecretString) {
    let dir = TempDir::new().expect("tempdir");
    for sub in ["a", "b"] {
        std::fs::create_dir(dir.path().join(sub)).expect("mkdir");
    }
    let roots = vec![Root::rw(dir.path()), Root::rw(dir.path().join("a/../b"))];
    let sandbox = SandboxSpec {
        ro: Vec::new(),
        rw: Vec::new(),
        network: false,
    };
    let bwrap = Bwrap::locate().expect("bubblewrap is required to run the sandbox tests");
    let env = env_of(&[("TOKEN", value)], &["CARGO_PKG_NAME"]);
    let marker = dir.path().join("b/ran");

    let err = BashHandler::with_sandbox(Some(Arc::new(bwrap)))
        .invoke(
            ToolInvocation {
                sandbox: Some(&sandbox),
                bash_env: &env,
                ..ToolInvocation::for_test_with_roots("call-1", &roots)
            },
            json!({ "command": format!("touch {}", marker.display()) }),
        )
        .await
        .expect_err("a root with `..` must be refused");

    match err {
        ToolError::Denied {
            code: ToolDenialCode::SandboxUnavailable,
            reason,
        } => assert!(reason.contains("`..`"), "{reason}"),
        other => panic!("expected the `..` refusal, got {other:?}"),
    }
    assert!(!marker.exists(), "the command ran");
}

#[cfg(all(target_os = "linux", feature = "sandbox"))]
#[tokio::test]
async fn set_and_pass_apply_inside_the_sandbox() {
    let root = TempDir::new().expect("create root");
    let roots = vec![Root::rw(root.path())];
    let sandbox = SandboxSpec {
        ro: Vec::new(),
        rw: Vec::new(),
        network: false,
    };
    let bwrap = Bwrap::locate().expect("bubblewrap is required to run the sandbox tests");
    let expected = host_pkg_name();
    let env = env_of(&[("ORNO_TEST_FOO", "from-set".into())], &["CARGO_PKG_NAME"]);

    let out = BashHandler::with_sandbox(Some(Arc::new(bwrap)))
        .invoke(
            ToolInvocation {
                sandbox: Some(&sandbox),
                bash_env: &env,
                ..ToolInvocation::for_test_with_roots("call-1", &roots)
            },
            json!({ "command": "echo \"foo=$ORNO_TEST_FOO pkg=$CARGO_PKG_NAME\"" }),
        )
        .await
        .expect("sandboxed echo must succeed");

    assert!(
        out.contains(&format!("foo=from-set pkg={expected}")),
        "{out}"
    );
}
