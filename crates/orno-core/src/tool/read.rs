//! `Read` tool — read a file, or a window of its lines. Read-only effect.

use std::fmt::Write as _;
use std::io::{BufRead as _, BufReader, Read as _};
use std::path::{Path, PathBuf};

use async_trait::async_trait;
use schemars::JsonSchema;
use serde::Deserialize;
use serde_json::Value;
use tracing::{debug, instrument};

use super::fs_util::{MAX_FILE_BYTES, open_nofollow, run_blocking};
use super::path_guard::{Access, jail_file};
use super::{ToolEffect, ToolHandler, ToolInvocation};
use crate::error::ToolError;

/// Room kept free under the loop's output cap for the continuation marker.
const MARKER_RESERVE_BYTES: usize = 256;

#[derive(Debug, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
struct ReadArgs {
    #[schemars(description = "File path to read.")]
    path: String,
    #[schemars(
        description = "1-based line number to start reading from. Defaults to 1.",
        range(min = 1)
    )]
    #[serde(default)]
    offset: Option<u64>,
    #[schemars(
        description = "Maximum number of lines to return. Defaults to as many as fit in the output cap.",
        range(min = 1)
    )]
    #[serde(default)]
    limit: Option<u64>,
}

/// Which lines to return and how many bytes they may take.
#[derive(Debug, Clone, Copy)]
struct Window {
    first_line: u64,
    max_lines: Option<u64>,
    max_bytes: usize,
}

#[derive(Debug, Default, Clone)]
pub struct ReadHandler;

#[async_trait]
impl ToolHandler for ReadHandler {
    fn name(&self) -> &str {
        "Read"
    }
    fn description(&self) -> &str {
        "Read a text file at the given path. Use `offset` and `limit` to read a window of lines; \
         when more of the file remains, the output ends with a marker naming the next `offset`."
    }
    fn schema(&self) -> Value {
        serde_json::to_value(schemars::schema_for!(ReadArgs)).expect("static schema")
    }
    fn effect(&self) -> ToolEffect {
        ToolEffect::ReadOnly
    }

    fn requires_jail(&self) -> bool {
        true
    }

    fn protected_argument_pointers(&self, _args: &Value) -> Vec<String> {
        vec!["/path".into()]
    }

    fn skip_output_compression(&self) -> bool {
        true
    }

    #[instrument(skip(self, args), fields(tool.name = "Read", tool.call_id = %inv.call_id))]
    async fn invoke(&self, inv: ToolInvocation<'_>, args: Value) -> Result<String, ToolError> {
        let ReadArgs {
            path,
            offset,
            limit,
        } = serde_json::from_value(args).map_err(|e| invalid_args(e.to_string()))?;
        if offset == Some(0) {
            return Err(invalid_args(
                "`offset` is 1-based and must be at least 1".to_string(),
            ));
        }
        if limit == Some(0) {
            return Err(invalid_args("`limit` must be at least 1".to_string()));
        }
        let window = Window {
            first_line: offset.unwrap_or(1),
            max_lines: limit,
            max_bytes: byte_budget(inv.output_cap),
        };

        let resolved: PathBuf = jail_file(inv.roots, &path, Access::Read).await?;

        run_blocking("Read", move || read_window(&resolved, window)).await
    }
}

fn invalid_args(message: String) -> ToolError {
    ToolError::InvalidArgs {
        name: "Read".to_string(),
        message,
    }
}

/// Bytes of file content one call may return: whatever fits under the
/// loop's output cap beside the marker, and never more than `MAX_FILE_BYTES`.
fn byte_budget(output_cap: Option<usize>) -> usize {
    let file_cap = usize::try_from(MAX_FILE_BYTES).unwrap_or(usize::MAX);
    output_cap.map_or(file_cap, |cap| {
        cap.saturating_sub(MARKER_RESERVE_BYTES).clamp(1, file_cap)
    })
}

/// How a window read ended, which decides the continuation marker.
#[derive(Debug, PartialEq, Eq)]
enum WindowEnd {
    /// Nothing of the file remains after the returned lines.
    Eof,
    /// More lines follow the returned ones.
    More,
    /// The window's only line was cut to the byte budget.
    LineTruncated,
}

/// Stream the file to the requested window, holding at most one window of
/// content in memory, and decode it lossily so invalid UTF-8 never fails.
fn read_window(path: &Path, window: Window) -> Result<String, ToolError> {
    let io_failure = |e: std::io::Error| ToolError::from_io("Read", &path.display().to_string(), e);
    let mut reader = BufReader::new(open_nofollow("Read", path)?);

    for skipped in 1..window.first_line {
        if reader.skip_until(b'\n').map_err(io_failure)? == 0 {
            let lines = skipped - 1;
            debug!(file.path = %path.display(), read.offset = window.first_line, file.lines = lines, "offset past end of file");
            return Ok(format!(
                "[offset {} is past the end of the file, which has {lines} lines]",
                window.first_line,
            ));
        }
    }

    let mut buf = Vec::new();
    let (taken, end) = collect_lines(&mut reader, window, &mut buf).map_err(io_failure)?;
    Ok(render(&buf, window, taken, &end))
}

/// Append whole lines to `buf` until the window's line or byte limit, and
/// report how many lines were taken and why the read stopped.
fn collect_lines(
    reader: &mut BufReader<std::fs::File>,
    window: Window,
    buf: &mut Vec<u8>,
) -> std::io::Result<(u64, WindowEnd)> {
    let mut taken = 0u64;
    while window.max_lines.is_none_or(|max| taken < max) {
        let room = window.max_bytes - buf.len();
        let before = buf.len();
        // `take(room + 1)` tells a line that fits exactly from one that overflows.
        let read = reader.take(room as u64 + 1).read_until(b'\n', buf)?;
        if read == 0 {
            return Ok((taken, WindowEnd::Eof));
        }
        if read <= room {
            taken += 1;
            continue;
        }
        if taken > 0 {
            buf.truncate(before);
            return Ok((taken, WindowEnd::More));
        }
        // A single line larger than the budget: return its head rather
        // than nothing, and move on past it next time.
        if buf.last() != Some(&b'\n') {
            reader.skip_until(b'\n')?;
        }
        buf.truncate(window.max_bytes);
        return Ok((1, WindowEnd::LineTruncated));
    }
    let end = if reader.fill_buf()?.is_empty() {
        WindowEnd::Eof
    } else {
        WindowEnd::More
    };
    Ok((taken, end))
}

fn render(buf: &[u8], window: Window, taken: u64, end: &WindowEnd) -> String {
    let mut content = String::from_utf8_lossy(buf).into_owned();
    if *end == WindowEnd::Eof {
        return content;
    }
    if !content.ends_with('\n') {
        content.push('\n');
    }
    let first = window.first_line;
    let next = first + taken;
    let _ = if *end == WindowEnd::LineTruncated {
        write!(
            content,
            "[line {first} truncated to its first {} bytes; read on with offset={next}]",
            window.max_bytes,
        )
    } else {
        write!(
            content,
            "[showing lines {first}-{}; the file continues, read on with offset={next}]",
            next - 1,
        )
    };
    content
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::error::RecoverableKind;
    use crate::pipeline::Root;
    use serde_json::json;

    #[tokio::test]
    async fn reads_existing_file() {
        let tmp = tempfile::TempDir::new().unwrap();
        let path = tmp.path().join("file.txt");
        let contents = "line one\nline two\n";
        std::fs::write(&path, contents).unwrap();

        let roots = vec![Root::rw(tmp.path())];
        let handler = ReadHandler;
        let args = json!({ "path": path.to_str().unwrap() });
        let out = handler
            .invoke(ToolInvocation::for_test_with_roots("call-1", &roots), args)
            .await
            .unwrap();
        assert_eq!(out, contents);
    }

    #[tokio::test]
    async fn missing_path_arg_returns_invalid_args() {
        let handler = ReadHandler;
        let err = handler
            .invoke(ToolInvocation::for_test("call-1"), json!({}))
            .await
            .unwrap_err();
        match err {
            ToolError::InvalidArgs { name, message } => {
                assert_eq!(name, "Read");
                assert!(message.contains("path"), "unexpected message: {message}");
            },
            other => panic!("expected InvalidArgs, got {other:?}"),
        }
    }

    #[test]
    fn schema_contains_expected_fields() {
        let schema = ReadHandler.schema();

        assert_eq!(
            schema["type"].as_str(),
            Some("object"),
            "schema root must be an object: {schema}"
        );

        let properties = schema["properties"]
            .as_object()
            .expect("schema must expose a properties object");
        for field in ["path", "offset", "limit"] {
            assert!(
                properties.contains_key(field),
                "properties missing {field}: {schema}"
            );
        }

        let required: Vec<&str> = schema["required"]
            .as_array()
            .expect("schema must expose a required array")
            .iter()
            .map(|v| v.as_str().expect("required entries are strings"))
            .collect();
        assert!(
            required.contains(&"path"),
            "`path` must be required: {required:?}"
        );
    }

    #[tokio::test]
    async fn nonexistent_file_returns_recoverable_not_found() {
        let tmp = tempfile::TempDir::new().unwrap();
        let path = tmp.path().join("does-not-exist.txt");
        let roots = vec![Root::rw(tmp.path())];
        let handler = ReadHandler;
        let args = json!({ "path": path.to_str().unwrap() });
        let err = handler
            .invoke(ToolInvocation::for_test_with_roots("call-1", &roots), args)
            .await
            .unwrap_err();
        match err {
            ToolError::Recoverable { name, kind, .. } => {
                assert_eq!(name, "Read");
                assert_eq!(kind, RecoverableKind::NotFound);
            },
            other => panic!("expected Recoverable, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn empty_roots_returns_denied() {
        let handler = ReadHandler;
        let args = json!({ "path": "/etc/passwd" });
        let err = handler
            .invoke(ToolInvocation::for_test("call-1"), args)
            .await
            .unwrap_err();
        assert!(
            matches!(err, ToolError::Denied { .. }),
            "expected Denied when roots is empty, got {err:?}"
        );
    }

    #[tokio::test]
    async fn relative_path_reads_root_copy_not_cwd_copy() {
        // The test cwd (the crate dir) also contains a Cargo.toml.
        let tmp = tempfile::TempDir::new().unwrap();
        std::fs::write(tmp.path().join("Cargo.toml"), "root copy").unwrap();
        let roots = vec![Root::rw(tmp.path())];
        let out = ReadHandler
            .invoke(
                ToolInvocation::for_test_with_roots("call-1", &roots),
                json!({ "path": "Cargo.toml" }),
            )
            .await
            .unwrap();
        assert_eq!(out, "root copy");
    }

    #[tokio::test]
    async fn invalid_utf8_is_decoded_lossily() {
        let tmp = tempfile::TempDir::new().unwrap();
        std::fs::write(tmp.path().join("bin.txt"), b"ok\xff\xfeend").unwrap();
        let roots = vec![Root::rw(tmp.path())];
        let out = ReadHandler
            .invoke(
                ToolInvocation::for_test_with_roots("call-1", &roots),
                json!({ "path": "bin.txt" }),
            )
            .await
            .unwrap();
        assert_eq!(out, "ok\u{fffd}\u{fffd}end");
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn fifo_is_rejected_instead_of_hanging() {
        let tmp = tempfile::TempDir::new().unwrap();
        let fifo = tmp.path().join("pipe");
        assert!(
            std::process::Command::new("mkfifo")
                .arg(&fifo)
                .status()
                .unwrap()
                .success()
        );
        let roots = vec![Root::rw(tmp.path())];
        let call = ReadHandler.invoke(
            ToolInvocation::for_test_with_roots("call-1", &roots),
            json!({ "path": "pipe" }),
        );
        let err = tokio::time::timeout(std::time::Duration::from_secs(5), call)
            .await
            .expect("Read must not block on a FIFO")
            .unwrap_err();
        assert!(matches!(err, ToolError::Denied { .. }), "got {err:?}");
    }

    #[cfg(unix)]
    #[test]
    fn read_refuses_symlink_swapped_after_jail() {
        // Simulates a swap between jail_file and the open: the jailed path
        // is now a symlink pointing outside the root.
        let tmp = tempfile::TempDir::new().unwrap();
        let root = tmp.path().join("root");
        std::fs::create_dir(&root).unwrap();
        let outside = tmp.path().join("outside.txt");
        std::fs::write(&outside, "outside secret").unwrap();
        std::os::unix::fs::symlink(&outside, root.join("link")).unwrap();

        let window = Window {
            first_line: 1,
            max_lines: None,
            max_bytes: byte_budget(None),
        };
        let err =
            read_window(&root.join("link"), window).expect_err("symlink must not be followed");

        match err {
            ToolError::Denied { reason, .. } => {
                assert!(reason.contains("symlink"), "unexpected reason: {reason}");
            },
            other => panic!("expected Denied, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn reads_a_file_inside_a_later_root() {
        let first = tempfile::TempDir::new().unwrap();
        let second = tempfile::TempDir::new().unwrap();
        let path = second.path().join("doc.txt");
        std::fs::write(&path, "from second root").unwrap();
        let roots = vec![Root::rw(first.path()), Root::rw(second.path())];

        let out = ReadHandler
            .invoke(
                ToolInvocation::for_test_with_roots("call-1", &roots),
                json!({ "path": path.to_str().unwrap() }),
            )
            .await
            .unwrap();

        assert_eq!(out, "from second root");
    }

    #[tokio::test]
    async fn reads_a_file_inside_a_read_only_root() {
        let rw = tempfile::TempDir::new().unwrap();
        let ro = tempfile::TempDir::new().unwrap();
        let path = ro.path().join("doc.txt");
        std::fs::write(&path, "from ro root").unwrap();
        let roots = vec![Root::rw(rw.path()), Root::ro(ro.path())];

        let out = ReadHandler
            .invoke(
                ToolInvocation::for_test_with_roots("call-1", &roots),
                json!({ "path": path.to_str().unwrap() }),
            )
            .await
            .expect("an ro root is readable");

        assert_eq!(out, "from ro root");
    }

    mod paging {
        use super::*;

        const TEN_LINES: &str = "l1\nl2\nl3\nl4\nl5\nl6\nl7\nl8\nl9\nl10\n";

        fn numbered_lines(count: u32, prefix: &str) -> String {
            (1..=count).fold(String::new(), |mut out, i| {
                let _ = writeln!(out, "{prefix}{i}");
                out
            })
        }

        struct Fixture {
            _tmp: tempfile::TempDir,
            roots: Vec<Root>,
        }

        fn fixture(contents: &str) -> Fixture {
            let tmp = tempfile::TempDir::new().unwrap();
            std::fs::write(tmp.path().join("f.txt"), contents).unwrap();
            let roots = vec![Root::rw(tmp.path())];
            Fixture { _tmp: tmp, roots }
        }

        async fn read(
            fx: &Fixture,
            output_cap: Option<usize>,
            args: Value,
        ) -> Result<String, ToolError> {
            let mut args = args;
            args["path"] = json!("f.txt");
            let inv = ToolInvocation {
                output_cap,
                ..ToolInvocation::for_test_with_roots("call-1", &fx.roots)
            };
            ReadHandler.invoke(inv, args).await
        }

        /// Follow continuation markers from line 1, returning the pages.
        async fn read_all_pages(
            fx: &Fixture,
            output_cap: usize,
            limit: Option<u64>,
        ) -> Vec<String> {
            let marker = regex::Regex::new(r"\[.*read on with offset=(\d+)\]$").unwrap();
            let mut pages = Vec::new();
            let mut offset = 1;
            loop {
                let mut args = json!({ "offset": offset });
                if let Some(limit) = limit {
                    args["limit"] = json!(limit);
                }
                let out = read(fx, Some(output_cap), args).await.unwrap();
                let Some(caps) = marker.captures(&out) else {
                    pages.push(out);
                    return pages;
                };
                offset = caps[1].parse().unwrap();
                let marker_start = caps.get(0).unwrap().start();
                pages.push(out[..marker_start].to_string());
                assert!(pages.len() < 100, "paging did not terminate");
            }
        }

        #[tokio::test]
        async fn window_returns_requested_lines_and_names_next_offset() {
            let fx = fixture(TEN_LINES);
            let out = read(&fx, None, json!({ "offset": 3, "limit": 2 }))
                .await
                .unwrap();
            assert_eq!(
                out,
                "l3\nl4\n[showing lines 3-4; the file continues, read on with offset=5]"
            );
        }

        #[rstest::rstest]
        #[case::limit_ends_at_eof(json!({ "offset": 9, "limit": 2 }), "l9\nl10\n")]
        #[case::limit_past_eof(json!({ "offset": 9, "limit": 50 }), "l9\nl10\n")]
        #[case::offset_only(json!({ "offset": 10 }), "l10\n")]
        #[tokio::test]
        async fn window_reaching_eof_has_no_marker(#[case] args: Value, #[case] expected: &str) {
            let fx = fixture(TEN_LINES);
            assert_eq!(read(&fx, None, args).await.unwrap(), expected);
        }

        #[tokio::test]
        async fn last_line_without_newline_is_returned() {
            let fx = fixture("a\nb");
            let out = read(&fx, None, json!({ "offset": 2 })).await.unwrap();
            assert_eq!(out, "b");
        }

        #[rstest::rstest]
        #[case::past_end(json!({ "offset": 12 }), "[offset 12 is past the end of the file, which has 10 lines]")]
        #[case::just_past_end(json!({ "offset": 11 }), "")]
        #[tokio::test]
        async fn offset_beyond_last_line(#[case] args: Value, #[case] expected: &str) {
            let fx = fixture(TEN_LINES);
            assert_eq!(read(&fx, None, args).await.unwrap(), expected);
        }

        #[rstest::rstest]
        #[case::zero_offset(json!({ "offset": 0 }), "offset")]
        #[case::zero_limit(json!({ "limit": 0 }), "limit")]
        #[case::negative_offset(json!({ "offset": -1 }), "invalid value")]
        #[tokio::test]
        async fn invalid_window_is_rejected(#[case] args: Value, #[case] needle: &str) {
            let fx = fixture(TEN_LINES);
            match read(&fx, None, args).await.unwrap_err() {
                ToolError::InvalidArgs { message, .. } => {
                    assert!(message.contains(needle), "unexpected message: {message}");
                },
                other => panic!("expected InvalidArgs, got {other:?}"),
            }
        }

        #[tokio::test]
        async fn output_cap_splits_at_line_boundaries_and_pages_rebuild_the_file() {
            let contents = numbered_lines(200, "line number ");
            let fx = fixture(&contents);
            let cap = MARKER_RESERVE_BYTES + 300;

            let pages = read_all_pages(&fx, cap, None).await;

            assert!(
                pages.len() > 5,
                "expected several pages, got {}",
                pages.len()
            );
            for page in &pages {
                assert!(page.len() <= 300, "page over budget: {} bytes", page.len());
                assert!(
                    page.ends_with('\n'),
                    "page must end on a line boundary: {page:?}"
                );
            }
            assert_eq!(pages.concat(), contents);
        }

        #[tokio::test]
        async fn limit_and_output_cap_together_rebuild_the_file() {
            let contents = numbered_lines(50, "");
            let fx = fixture(&contents);
            let pages = read_all_pages(&fx, MARKER_RESERVE_BYTES + 1000, Some(7)).await;
            assert_eq!(pages.len(), 8);
            assert_eq!(pages.concat(), contents);
        }

        #[tokio::test]
        async fn line_longer_than_budget_returns_its_head_and_skips_past_it() {
            let fx = fixture(&format!("{}\nnext\n", "x".repeat(50)));
            let cap = MARKER_RESERVE_BYTES + 10;

            let first = read(&fx, Some(cap), json!({})).await.unwrap();
            assert_eq!(
                first,
                "xxxxxxxxxx\n[line 1 truncated to its first 10 bytes; read on with offset=2]"
            );
            let second = read(&fx, Some(cap), json!({ "offset": 2 })).await.unwrap();
            assert_eq!(second, "next\n");
        }

        #[tokio::test]
        async fn line_overflowing_only_by_its_newline_does_not_skip_the_next_line() {
            let fx = fixture("0123456789\nnext\n");
            let cap = MARKER_RESERVE_BYTES + 10;

            let first = read(&fx, Some(cap), json!({})).await.unwrap();
            assert!(
                first.starts_with("0123456789\n[line 1 truncated"),
                "got {first:?}"
            );
            let second = read(&fx, Some(cap), json!({ "offset": 2 })).await.unwrap();
            assert_eq!(second, "next\n");
        }

        #[tokio::test]
        async fn dropped_final_line_still_gets_a_marker() {
            let fx = fixture("short\na-much-longer-final-line\n");
            let out = read(&fx, Some(MARKER_RESERVE_BYTES + 10), json!({}))
                .await
                .unwrap();
            assert_eq!(
                out,
                "short\n[showing lines 1-1; the file continues, read on with offset=2]"
            );
        }

        #[tokio::test]
        async fn no_cap_and_no_window_returns_whole_file() {
            let fx = fixture(TEN_LINES);
            assert_eq!(read(&fx, None, json!({})).await.unwrap(), TEN_LINES);
        }
    }
}
