#![cfg(feature = "script")]
//! Which recordings a CLI target may play, decided before any call.

use orno_core::error::TapeError;
use orno_core::execution::{OnMiss, ReplayTape, TAPE_FORMAT_VERSION, TapeHost};
use serde_json::json;

fn load(dir: &tempfile::TempDir, host: &str, workflow: Option<&str>) -> (ReplayTape, String) {
    let mut header = json!({
        "type": "header", "format_version": TAPE_FORMAT_VERSION, "host": host,
        "run_id": "run_identity", "clock_ms": 1.0, "env": {},
    });
    if host == "cli" {
        header["script"] = json!({ "path": "pipeline.js", "blake3": "0".repeat(64) });
    }
    if let Some(workflow) = workflow {
        header["workflow"] = json!(workflow);
    }
    // The file name stays free of workflow text, so the message check below is meaningful.
    let count = std::fs::read_dir(dir.path())
        .expect("list recordings")
        .count();
    let path = dir.path().join(format!("rec{count}.ndjson"));
    std::fs::write(&path, format!("{header}\n")).expect("write recording");
    let tape = ReplayTape::load(&path, OnMiss::Fail).expect("format 2 header loads");
    (tape, path.display().to_string())
}

#[test]
fn check_playback_rules() {
    let dir = tempfile::tempdir().expect("tempdir");
    let plays = [
        ("cli", None, None),
        ("cli", Some("w"), Some("w")),
        ("python", Some("w"), Some("w")),
    ];
    for (host, recorded, plan) in plays {
        let (tape, _) = load(&dir, host, recorded);
        tape.check_playback(TapeHost::Cli, plan)
            .unwrap_or_else(|err| panic!("({host},{recorded:?},{plan:?}) must play: {err}"));
    }

    let refusals = [
        (
            "python",
            None,
            None,
            "cross-host playback needs the same plan workflow on both sides",
        ),
        (
            "python",
            Some("w"),
            None,
            "workflow identity must match: only the recording names a workflow",
        ),
        (
            "cli",
            None,
            Some("w"),
            "workflow identity must match: only the plan names a workflow",
        ),
        (
            "cli",
            Some("alpha-flow"),
            Some("beta-flow"),
            "the recording's workflow differs from the plan's",
        ),
    ];
    for (host, recorded, plan, expected) in refusals {
        let (tape, shown) = load(&dir, host, recorded);
        let err = tape
            .check_playback(TapeHost::Cli, plan)
            .expect_err("identity mismatch is refused");
        let TapeError::Identity { path, reason } = &err else {
            panic!("expected an identity refusal, got {err:?}");
        };
        assert_eq!(path, &shown);
        assert_eq!(*reason, expected);
        let text = err.to_string();
        assert!(!text.contains("alpha") && !text.contains("beta"), "{text}");
    }
}
