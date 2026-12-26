//! Variables read from an env file.

use super::*;
use assert_cmd::assert::Assert;
use std::io::Write;
use std::path::{Path, PathBuf};

const DOTENV_LIMIT: usize = 1024 * 1024;

fn dotenv(body: &str) -> tempfile::NamedTempFile {
    let mut file = tempfile::NamedTempFile::new().expect("create dotenv fixture");
    file.write_all(body.as_bytes())
        .expect("write dotenv fixture");
    file
}

fn dotenv_pipeline() -> (tempfile::TempDir, PathBuf) {
    let dir = tempfile::tempdir().expect("tempdir");
    let script = dir.path().join("dotenv.js");
    std::fs::write(
        &script,
        r#"
export const env = ["ORNO_DOTENV_VALUE"];
export const secrets = ["ORNO_DOTENV_TOKEN"];
export function plan() { return { budget: { max_agent_calls: 1, timeout_secs: 10 } }; }
export async function run(ctx) { return ctx.env.ORNO_DOTENV_VALUE; }
"#,
    )
    .expect("write pipeline");
    (dir, script)
}

fn run_dotenv(script: &Path) -> Command {
    let mut cmd = orno();
    cmd.arg("run")
        .arg(script)
        .env_remove("ORNO_DOTENV_VALUE")
        .env_remove("ORNO_DOTENV_TOKEN");
    cmd
}

fn assert_dotenv_output(file: &Path, expected: &str) {
    let (_dir, script) = dotenv_pipeline();
    let output = run_dotenv(&script)
        .arg("--env-file")
        .arg(file)
        .assert()
        .success();
    assert_run_output(&output, expected);
}

fn assert_run_output(output: &Assert, expected: &str) {
    let events = stdout_events(output);
    let finished = &events.last().expect("run events")["event"];
    assert_eq!(finished["type"], "run_finished");
    assert_eq!(finished["output"], expected);
}

fn warning_for(output: &Assert, field: &str, value: &str) -> Value {
    let stderr = String::from_utf8_lossy(&output.get_output().stderr);
    stderr
        .lines()
        .filter_map(|line| serde_json::from_str::<Value>(line).ok())
        .find(|record| record["level"] == "WARN" && record["fields"][field] == value)
        .unwrap_or_else(|| panic!("expected warning with {field}={value} in stderr: {stderr}"))
}

#[cfg(unix)]
fn set_mode(path: &Path, mode: u32) {
    use std::os::unix::fs::PermissionsExt;

    std::fs::set_permissions(path, std::fs::Permissions::from_mode(mode)).expect("set mode");
}

#[cfg(unix)]
#[test]
fn public_env_file_supplies_declared_env() {
    let file = dotenv("ORNO_DOTENV_VALUE=from-public-env-file\n");
    set_mode(file.path(), 0o644);

    assert_dotenv_output(file.path(), "from-public-env-file");
}

#[cfg(unix)]
#[test]
fn public_env_file_rejects_declared_secret_even_with_private_override() {
    let (_dir, script) = dotenv_pipeline();
    let public_file =
        dotenv("ORNO_DOTENV_VALUE=public-value\nORNO_DOTENV_TOKEN=dummy-public-binding-canary\n");
    let private_file = dotenv("ORNO_DOTENV_TOKEN=dummy-private-override-canary\n");
    set_mode(public_file.path(), 0o644);
    set_mode(private_file.path(), 0o600);

    run_dotenv(&script)
        .arg("--env-file")
        .arg(public_file.path())
        .arg("--secrets-file")
        .arg(private_file.path())
        .assert()
        .failure()
        .stderr(contains(public_file.path().display().to_string()))
        .stderr(contains("ORNO_DOTENV_TOKEN"))
        .stderr(
            contains("0644")
                .or(contains("permissions"))
                .or(contains("readable")),
        )
        .stderr(contains("dummy-public-binding-canary").not())
        .stderr(contains("dummy-private-override-canary").not())
        .stdout(contains("dummy-public-binding-canary").not())
        .stdout(contains("dummy-private-override-canary").not());
}

#[cfg(unix)]
fn assert_private_binding(flag: &str, binding: &str, expected: &str, canary: &str) {
    let expected_file = dotenv(expected);
    let spec = json!({
        "budget": budget(),
        "commands": { "check": {
            "argv": ["sh", "-c", r#"printf %s "$TOKEN" | cmp -s - "$1" && printf match"#,
                     "check", expected_file.path()],
            "env": { "TOKEN": { "$secret": "ORNO_DOTENV_TOKEN" } }
        } }
    });
    let (_dir, script) = write_script(
        &["ORNO_DOTENV_TOKEN"],
        &spec,
        "return (await ctx.cmd.check()).stdout;",
    );
    let file = dotenv(binding);
    set_mode(file.path(), 0o600);

    let output = run_dotenv(Path::new(&script))
        .env_remove("TOKEN")
        .arg(flag)
        .arg(file.path())
        .output()
        .expect("run credential comparison");
    assert!(!String::from_utf8_lossy(&output.stdout).contains(canary));
    assert!(!String::from_utf8_lossy(&output.stderr).contains(canary));
    assert!(
        output.status.success(),
        "{flag} credential byte comparison failed"
    );
    let stdout = std::str::from_utf8(&output.stdout).expect("valid UTF-8 in events");
    let finished: Value =
        serde_json::from_str(stdout.lines().last().expect("run events")).expect("valid event");
    assert_eq!(finished["event"]["type"], "run_finished");
    assert_eq!(finished["event"]["output"], "match");
}

#[cfg(unix)]
#[test]
fn private_env_file_supplies_declared_secret() {
    assert_private_binding(
        "--env-file",
        "ORNO_DOTENV_TOKEN=dummy-private-binding\n",
        "dummy-private-binding",
        "dummy-private-binding",
    );
}

#[cfg(unix)]
#[test]
fn secrets_file_checks_permissions_before_decoding() {
    let (_dir, script) = dotenv_pipeline();
    let mut file = dotenv("ORNO_DOTENV_TOKEN=dummy-invalid-binding-canary");
    file.write_all(b"\xff\n").expect("write invalid UTF-8 byte");

    for mode in [0o644, 0o640, 0o620, 0o610, 0o604, 0o602, 0o601] {
        set_mode(file.path(), mode);
        run_dotenv(&script)
            .arg("--secrets-file")
            .arg(file.path())
            .assert()
            .failure()
            .stderr(contains(file.path().display().to_string()))
            .stderr(contains("0600").or(contains("permission")))
            .stderr(contains("UTF-8").or(contains("utf-8")).not())
            .stderr(contains("dummy-invalid-binding-canary").not())
            .stdout(contains("dummy-invalid-binding-canary").not());
    }

    set_mode(file.path(), 0o600);
    run_dotenv(&script)
        .arg("--secrets-file")
        .arg(file.path())
        .assert()
        .failure()
        .stderr(contains(file.path().display().to_string()))
        .stderr(contains("UTF-8").or(contains("utf-8")))
        .stderr(contains("dummy-invalid-binding-canary").not())
        .stdout(contains("dummy-invalid-binding-canary").not());
}

const DUMMY_PEM: &str = "-----BEGIN TEST KEY-----\nZHVtbXk=\n-----END TEST KEY-----\n";

#[test]
fn dotenv_reads_physical_newlines_in_double_quotes() {
    let file = dotenv(&format!("ORNO_DOTENV_VALUE=\"{DUMMY_PEM}\" # comment\n"));

    assert_dotenv_output(file.path(), DUMMY_PEM);
}

#[test]
fn dotenv_decodes_newline_escapes_in_double_quotes() {
    let escaped = DUMMY_PEM.replace('\n', "\\n");
    let file = dotenv(&format!("ORNO_DOTENV_VALUE=\"{escaped}\"\n"));

    assert_dotenv_output(file.path(), DUMMY_PEM);
}

#[cfg(unix)]
#[test]
fn private_secrets_file_reads_physical_pem_newlines() {
    assert_private_pem(DUMMY_PEM);
}

#[cfg(unix)]
#[test]
fn private_secrets_file_normalizes_physical_pem_crlf() {
    assert_private_pem(&DUMMY_PEM.replace('\n', "\r\n"));
}

#[cfg(unix)]
#[test]
fn private_secrets_file_decodes_escaped_pem_newlines() {
    assert_private_pem(&DUMMY_PEM.replace('\n', "\\n"));
}

#[cfg(unix)]
fn assert_private_pem(pem: &str) {
    assert_private_binding(
        "--secrets-file",
        &format!("ORNO_DOTENV_TOKEN=\"{pem}\"\n"),
        DUMMY_PEM,
        "ZHVtbXk=",
    );
}

#[test]
fn dotenv_keeps_backslash_and_dollar_literal_in_multiline_single_quotes() {
    for line_ending in ["\n", "\r\n"] {
        let literal = format!("first\\n$ORNO_DOTENV_VALUE{line_ending}second");
        let file = dotenv(&format!("ORNO_DOTENV_VALUE='{literal}'\n"));

        assert_dotenv_output(file.path(), &literal);
    }
}

#[test]
fn dotenv_keeps_variable_references_literal_in_double_quotes_and_unquoted_values() {
    let (_dir, script) = dotenv_pipeline();
    let literal = "$ORNO_DOTENV_OTHER/${ORNO_DOTENV_OTHER}";
    for value in [format!("\"{literal}\""), literal.to_string()] {
        let file = dotenv(&format!("ORNO_DOTENV_VALUE={value}\n"));
        let output = run_dotenv(&script)
            .env("ORNO_DOTENV_OTHER", "should-not-expand")
            .arg("--env-file")
            .arg(file.path())
            .assert()
            .success();
        assert_run_output(&output, literal);
    }
}

#[test]
fn dotenv_applies_last_binding_at_each_precedence_level() {
    let (_dir, script) = dotenv_pipeline();
    let first = dotenv("ORNO_DOTENV_VALUE=first-entry\nORNO_DOTENV_VALUE=last-entry\n");
    let second = dotenv("ORNO_DOTENV_VALUE=last-file\n");
    let with_first_file = || {
        let mut cmd = run_dotenv(&script);
        cmd.env("ORNO_DOTENV_VALUE", "from-process")
            .arg("--env-file")
            .arg(first.path());
        cmd
    };

    assert_run_output(&with_first_file().assert().success(), "last-entry");
    assert_run_output(
        &with_first_file()
            .arg("--env-file")
            .arg(second.path())
            .assert()
            .success(),
        "last-file",
    );
    assert_run_output(
        &with_first_file()
            .args([
                "-e",
                "ORNO_DOTENV_VALUE=first-inline",
                "-e",
                "ORNO_DOTENV_VALUE=last-inline",
            ])
            .arg("--env-file")
            .arg(second.path())
            .assert()
            .success(),
        "last-inline",
    );
}

#[test]
fn dotenv_warns_about_unlisted_env_file_keys_without_values() {
    let (_dir, script) = dotenv_pipeline();
    let file = dotenv(
        "ORNO_DOTENV_VALUE=listed-value\nORNO_DOTENV_UNLISTED=dummy-unlisted-value-canary\n",
    );
    let output = run_dotenv(&script)
        .env("RUST_LOG", "warn")
        .arg("--env-file")
        .arg(file.path())
        .assert()
        .success()
        .stderr(contains("dummy-unlisted-value-canary").not())
        .stdout(contains("dummy-unlisted-value-canary").not());

    assert_run_output(&output, "listed-value");
    let warning = warning_for(&output, "env.name", "ORNO_DOTENV_UNLISTED");
    assert_eq!(
        warning["fields"]["env.file"],
        file.path().display().to_string()
    );
    let message = warning["fields"]["message"].as_str().expect("message");
    assert!(message.contains("not declared"), "{warning}");
}

#[test]
fn dotenv_warns_about_an_empty_inline_value_with_a_structured_key() {
    let (_dir, script) = dotenv_pipeline();
    let output = run_dotenv(&script)
        .env("RUST_LOG", "warn")
        .args(["-e", "ORNO_DOTENV_VALUE="])
        .assert()
        .success();

    assert_run_output(&output, "");
    let warning = warning_for(&output, "key", "ORNO_DOTENV_VALUE");
    let message = warning["fields"]["message"].as_str().expect("message");
    assert!(message.contains("empty value"), "{warning}");
    assert!(!message.contains("ORNO_DOTENV_VALUE"), "{warning}");
}

fn dotenv_at_size(size: usize) -> tempfile::NamedTempFile {
    let mut body = String::from("#dotenv-content-canary ");
    let binding = "\nORNO_DOTENV_VALUE=at-limit";
    body.extend(std::iter::repeat_n(' ', size - body.len() - binding.len()));
    body.push_str(binding);
    dotenv(&body)
}

#[test]
fn dotenv_accepts_exact_byte_limit() {
    let file = dotenv_at_size(DOTENV_LIMIT);

    assert_dotenv_output(file.path(), "at-limit");
}

#[test]
fn dotenv_rejects_one_byte_over_limit() {
    let (_dir, script) = dotenv_pipeline();
    let file = dotenv_at_size(DOTENV_LIMIT + 1);

    run_dotenv(&script)
        .arg("--env-file")
        .arg(file.path())
        .assert()
        .failure()
        .stderr(contains(file.path().display().to_string()))
        .stderr(
            contains("limit")
                .or(contains("too large"))
                .or(contains("exceeds")),
        )
        .stderr(contains("dotenv-content-canary").not())
        .stdout(contains("dotenv-content-canary").not());
}

#[test]
fn dotenv_reports_physical_line_without_values_after_multiline_binding() {
    let (_dir, script) = dotenv_pipeline();
    let file = dotenv(
        "# a comment\nORNO_DOTENV_VALUE=\"dummy-multiline-canary\ncontinued\n\"\n\
         ORNO_DOTENV_VALUE=\"dummy-quoted-canary\" dummy-trailing-canary\n",
    );

    run_dotenv(&script)
        .arg("--env-file")
        .arg(file.path())
        .assert()
        .failure()
        .stderr(contains(file.path().display().to_string()))
        .stderr(contains("line 5"))
        .stderr(contains("ORNO_DOTENV_VALUE"))
        .stderr(contains("dummy-multiline-canary").not())
        .stderr(contains("dummy-quoted-canary").not())
        .stderr(contains("dummy-trailing-canary").not())
        .stdout(contains("dummy-multiline-canary").not())
        .stdout(contains("dummy-quoted-canary").not())
        .stdout(contains("dummy-trailing-canary").not());
}
