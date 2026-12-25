use super::*;

#[test]
fn selects_only_supported_build_invocations() {
    for command in [
        &["docker", "buildx", "build", "--progress=rawjson", "."][..],
        &[
            "docker",
            "build",
            "--progress",
            "plain",
            "-t",
            "demo:latest",
            ".",
        ],
        &["./gradlew", "--console=plain", "test"],
        &["./mvnw", "-B", "verify"],
    ] {
        assert!(identify(command).is_some(), "{command:?}");
    }
    for command in [
        &["docker", "build", "."][..],
        &["docker", "build", "--progress=plain", ".", ".."],
        &["gradle", "deploy"],
        &["mvn", "test", "exec:exec"],
    ] {
        assert!(identify(command).is_none(), "{command:?}");
    }
}

#[test]
fn buildkit_plain_keeps_failure_and_unconfirmed_transfer() {
    let input = concat!(
        "#0 building with \"default\" instance using docker driver\n",
        "#1 transferring dockerfile: 1kB\n",
        "#1 transferring dockerfile: 2kB done\n",
        "#2 transferring context: 1MB\n",
        "#3 ERROR: package install failed\n",
        "ERROR: Dockerfile:17: dependency install failed\n",
    );
    let result = project_buildkit(input).expect("recognized plain BuildKit output");
    assert!(!result.contains("dockerfile: 1kB"));
    assert!(result.contains("dockerfile: 2kB done"));
    assert!(result.contains("#2 transferring context: 1MB"));
    assert!(result.contains("ERROR: Dockerfile:17: dependency install failed"));
    assert!(result.contains("[1 BuildKit transfer rows omitted]"));
    assert!(
        project_buildkit_plain(
            input
                .lines()
                .skip(1)
                .collect::<Vec<_>>()
                .join("\n")
                .as_str()
        )
        .is_none()
    );
}

#[test]
fn buildkit_json_retains_warning_log_and_completed_transfer() {
    let input = concat!(
        r#"{"vertexes":[{"digest":"sha256:abc"}]}"#,
        "\n",
        r#"{"statuses":[{"id":"x","vertex":"sha256:abc","name":"downloading","total":8,"current":1,"timestamp":"t0"}]}"#,
        "\n",
        r#"{"warnings":[{"short":"d2FybmluZw=="}],"logs":[{"data":"bG9n"}]}"#,
        "\n",
        r#"{"statuses":[{"id":"x","vertex":"sha256:abc","name":"downloading","total":8,"current":8,"timestamp":"t1","completed":"t1"}]}"#,
        "\n",
    );
    let result = project_buildkit_json(input).expect("recognized JSON BuildKit output");
    assert!(!result.contains(r#""current":1"#));
    assert!(result.contains(r#""current":8"#));
    assert!(result.contains(r#""short":"d2FybmluZw==""#));
    assert!(result.contains(r#""data":"bG9n""#));
    assert!(project_buildkit_json(&format!("{input}unexpected stderr\n")).is_none());
    assert!(
        project_buildkit_json(&input.replace(r#""current":1"#, r#""current":2,"current":1"#))
            .is_none()
    );
}

#[test]
fn gradle_only_omits_cache_prologue_with_actual_footer() {
    let stdout = concat!(
        "> Task :compileJava UP-TO-DATE\n",
        "> Task :compileTestJava FROM-CACHE\n",
        "> Task :test FAILED\n",
        "Expected failure test at ExampleTest.java:42\n",
        "> Task :doNotRemove UP-TO-DATE\n",
    );
    let result = project_gradle(stdout, "BUILD FAILED in 1s\n", 1).unwrap();
    assert!(result.contains("Expected failure test at ExampleTest.java:42"));
    assert!(result.contains("> Task :doNotRemove UP-TO-DATE"));
    assert!(!result.contains("compileJava"));
    assert!(project_gradle(stdout, "", 1).is_none());
}

#[test]
fn maven_keeps_final_diagnostics_and_unmatched_download() {
    let stdout = concat!(
        "[INFO] Scanning for projects...\n",
        "[INFO] Downloading from central: https://repo.maven.apache.org/maven2/a/pom.xml\n",
        "[INFO] Downloaded from central: https://repo.maven.apache.org/maven2/a/pom.xml (1 kB at 5 kB/s)\n",
        "[INFO] Downloading from central: https://repo.maven.apache.org/maven2/b/pom.xml\n",
        "[INFO] --- surefire:3.0:test (default-test) @ sample ---\n",
        "[INFO] Downloading from central: https://repo.maven.apache.org/maven2/c/pom.xml\n",
        "[INFO] Downloaded from central: https://repo.maven.apache.org/maven2/c/pom.xml (1 kB at 5 kB/s)\n",
        "[INFO] BUILD FAILURE\n",
        "[ERROR] ExampleTest.java:[88,3] file not found\n",
    );
    let result = project_maven(stdout, 1).unwrap();
    assert!(!result.contains(
        "[INFO] Downloading from central: https://repo.maven.apache.org/maven2/a/pom.xml"
    ));
    assert!(result.contains("/maven2/b/pom.xml"));
    assert!(result.contains(
        "[INFO] Downloading from central: https://repo.maven.apache.org/maven2/c/pom.xml"
    ));
    assert!(result.contains("[ERROR] ExampleTest.java:[88,3]"));
    assert!(project_maven(stdout, 0).is_none());
}
