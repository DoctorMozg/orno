//! Line ranges and continuation markers.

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

async fn read(fx: &Fixture, output_cap: Option<usize>, args: Value) -> Result<String, ToolError> {
    let mut args = args;
    args["path"] = json!("f.txt");
    let inv = ToolInvocation {
        output_cap,
        ..ToolInvocation::for_test_with_roots("call-1", &fx.roots)
    };
    ReadHandler.invoke(inv, args).await
}

/// Follow continuation markers from line 1, returning the pages.
async fn read_all_pages(fx: &Fixture, output_cap: usize, limit: Option<u64>) -> Vec<String> {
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
