//! Environment variables a script declares.

use super::*;

#[test]
fn env_can_come_from_the_process_or_an_env_file() {
    orno()
        .args(["validate", &fixture("valid/pipeline.js")])
        .env("TICKET", "from-process")
        .assert()
        .success();

    let mut file = tempfile::NamedTempFile::new().expect("tempfile");
    std::io::Write::write_all(&mut file, b"TICKET=from-file\n").expect("write");
    orno()
        .args(["plan", &fixture("valid/pipeline.js"), "--env-file"])
        .arg(file.path())
        .assert()
        .success()
        .stdout(contains("TICKET=from-file"));
}

#[test]
fn inline_env_for_an_undeclared_name_is_refused() {
    orno()
        .args(["validate", &fixture("valid/pipeline.js"), "-e", "TICKET=1"])
        .args(["-e", "TIKCET=1"])
        .assert()
        .failure()
        .stderr(contains("TIKCET").and(contains("export const env")));
}

#[test]
fn env_file_keys_the_script_does_not_declare_are_named_in_a_warning() {
    let mut file = tempfile::NamedTempFile::new().expect("tempfile");
    std::io::Write::write_all(&mut file, b"TICKET=1\nUNUSED_KEY=x\n").expect("write");
    orno()
        .args(["validate", &fixture("valid/pipeline.js"), "--env-file"])
        .arg(file.path())
        .assert()
        .success()
        .stderr(contains("UNUSED_KEY"));
}

#[test]
fn missing_declared_env_names_the_variable() {
    orno()
        .args(["validate", &fixture("valid/pipeline.js")])
        .assert()
        .failure()
        .stderr(contains("env var `TICKET`").and(contains("no value")));
}

#[test]
fn undeclared_env_access_fails_without_naming_the_variable() {
    orno()
        .args([
            "validate",
            &fixture("invalid/undeclared_env.js"),
            "-e",
            "DECLARED=1",
        ])
        .assert()
        .failure()
        .stderr(contains("pipeline plan() failed (JavaScript exception)"))
        .stderr(contains("OTHER").not());
}
