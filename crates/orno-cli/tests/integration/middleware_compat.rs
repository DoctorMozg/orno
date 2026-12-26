//! Credential-free contract for the standalone middleware comparator driver.

use std::process::Command;

use serde_json::Value;
use serde_json::json;

#[test]
fn comparator_rejects_incomplete_evidence() {
    let output = Command::new("python3")
        .args([
            "-I",
            concat!(
                env!("CARGO_MANIFEST_DIR"),
                "/tests/fixtures/middleware/compat/driver_test.py"
            ),
        ])
        .output()
        .expect("start the Python 3 fixture tests");
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
}

#[test]
fn loopback_comparator_contract() {
    let output = Command::new("python3")
        .args([
            "-I",
            concat!(
                env!("CARGO_MANIFEST_DIR"),
                "/tests/fixtures/middleware/compat/driver.py"
            ),
            "--orno",
            env!("CARGO_BIN_EXE_orno"),
        ])
        .output()
        .expect("start the Python 3 fixture driver");
    let stdout = String::from_utf8(output.stdout).expect("fixture evidence is UTF-8");
    assert!(
        output.status.success(),
        "fixture driver failed: {}\n{stdout}",
        String::from_utf8_lossy(&output.stderr)
    );

    let rows: Vec<Value> = stdout
        .lines()
        .map(|line| serde_json::from_str(line).expect("one evidence object per line"))
        .collect();
    assert_eq!(rows.len(), 10, "every comparator/dialect has evidence");
    assert_direct_contract(&rows);
    assert_comparator_statuses(&rows);
}

fn assert_direct_contract(rows: &[Value]) {
    for dialect in ["openai", "anthropic"] {
        let row = rows
            .iter()
            .find(|row| row["tool"] == "orno" && row["dialect"] == dialect)
            .expect("direct Orno loopback baseline");
        assert_eq!(row["status"], "pass");
        assert_eq!(row["requests"], 2);
        assert_eq!(row["tool_round_trip"], true);
        assert_eq!(
            row["usage"],
            json!({"input_tokens": 40, "output_tokens": 11, "total_tokens": 51})
        );
        assert_eq!(row["retrieval"], "absent_on_wire");
        assert_eq!(row["pii"]["synthetic_email"], "visible");
        assert_eq!(row["pii"]["non_pii_control"], "visible");
        assert_eq!(
            row["negative_controls"],
            json!([
                "wrong_call_id",
                "missing_evidence",
                "retrieval_marker_or_callback",
                "evidence_in_metadata",
                "wrong_source_line"
            ])
        );
    }
}

fn assert_comparator_statuses(rows: &[Value]) {
    for (tool, dialects, version) in [
        ("rtk", &["command"][..], "1.3.0"),
        ("headroom", &["openai", "anthropic"][..], "0.45.0"),
        ("tamp", &["openai", "anthropic"][..], "0.9.1"),
        ("presidio", &["local"][..], "2.2.366"),
    ] {
        for dialect in dialects {
            let row = rows
                .iter()
                .find(|row| row["tool"] == tool && row["dialect"] == *dialect)
                .expect("named comparator/dialect has evidence");
            assert_eq!(row["version"], version);
            assert_eq!(row["status"], "skipped");
            assert_eq!(row["reason"], "opt_in_required");
            assert_eq!(row["retention"], "unverified");
        }
    }
    let paritok: Vec<&Value> = rows.iter().filter(|row| row["tool"] == "paritok").collect();
    assert_eq!(paritok.len(), 2);
    for dialect in ["openai", "anthropic"] {
        let row = paritok
            .iter()
            .find(|row| row["dialect"] == dialect)
            .unwrap();
        assert_eq!(row["version"], "1.3.16");
        assert_eq!(row["status"], "unsupported");
        assert_eq!(row["reason"], "retrieval_disabled_mode_unavailable");
        assert_eq!(row["retention"], "unverified");
    }
}
