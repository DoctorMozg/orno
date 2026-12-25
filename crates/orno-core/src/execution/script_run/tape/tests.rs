use std::path::{Path, PathBuf};

use super::script_ref::relative_to;

#[test]
fn script_path_is_written_from_the_recording_directory() {
    let cases = [
        ("/repo/pipeline.js", "/repo", "pipeline.js"),
        (
            "/repo/examples/a/pipeline.js",
            "/repo/runs",
            "../examples/a/pipeline.js",
        ),
        ("/a/pipeline.js", "/b/c", "../../a/pipeline.js"),
    ];
    for (script, dir, want) in cases {
        let got = relative_to(Path::new(script), Path::new(dir)).expect("same root");
        assert_eq!(got, PathBuf::from(want), "{script} from {dir}");
    }
}
