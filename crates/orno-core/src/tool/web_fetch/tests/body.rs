//! The body: size cap, decoding and framing errors.

use super::*;

#[tokio::test]
async fn u14_body_cap_keeps_the_exact_complete_utf8_prefix() {
    let mut first_chunk = vec![b'a'; MAX_BODY_BYTES - 5];
    first_chunk.push(0xe2);
    let remainder = vec![0x82, 0xac, 0xf0, 0x9f, 0x98, 0x80];
    let (url, _, _, task) = u14_body_fixture(
        vec![first_chunk, remainder],
        Duration::ZERO,
        Some(b"0\r\n\r\n"),
    )
    .await;
    let result = loopback_handler()
        .invoke(ToolInvocation::for_test("utf8-cap"), json!({"url": url}))
        .await
        .unwrap();

    task.await.unwrap().unwrap();
    let expected = format!(
        "status: 200\ncontent-type: text/plain\n\n{}€\n[truncated at 1 MiB]",
        "a".repeat(MAX_BODY_BYTES - 5)
    );
    assert_eq!(result.len(), expected.len());
    assert!(
        result == expected,
        "truncation must preserve the exact complete characters"
    );
}

#[tokio::test]
async fn u14_body_uses_lossy_decoding_only_for_malformed_bytes() {
    let (url, _, _, task) = u14_body_fixture(
        vec![vec![b'a', 0xff, 0xe2], vec![0x82, 0xac, 0xf0]],
        Duration::ZERO,
        Some(b"0\r\n\r\n"),
    )
    .await;
    let result = loopback_handler()
        .invoke(
            ToolInvocation::for_test("malformed-body"),
            json!({"url": url}),
        )
        .await
        .unwrap();

    task.await.unwrap().unwrap();
    assert_eq!(result, "status: 200\ncontent-type: text/plain\n\na�€�");
}

#[rstest]
#[case::valid_scalar(&[b"\x9f".as_slice(), b"\x98\x80\xff".as_slice()], "\n[truncated at 1 MiB]")]
#[case::invalid_first_overflow_byte(&[b"a".as_slice()], "�\n[truncated at 1 MiB]")]
#[case::invalid_later_overflow_byte(&[b"\x9f".as_slice(), b"a".as_slice()], "�\n[truncated at 1 MiB]")]
#[case::incomplete_at_eof(&[b"\x9f".as_slice()], "�\n[truncated at 1 MiB]")]
#[case::exact_cap_at_eof(&[], "�")]
#[tokio::test]
async fn u14_repair_body_cap_distinguishes_incomplete_and_malformed_scalars(
    #[case] overflow: &[&[u8]],
    #[case] ending: &str,
) {
    let mut prefix = vec![b'a'; MAX_BODY_BYTES - 2];
    prefix.extend_from_slice(b"\xff\xf0");
    let mut chunks = vec![prefix];
    chunks.extend(overflow.iter().map(|part| part.to_vec()));
    let (url, _, _, task) = u14_body_fixture(chunks, Duration::ZERO, Some(b"0\r\n\r\n")).await;
    let result = loopback_handler()
        .invoke(ToolInvocation::for_test("utf8-cap"), json!({"url": url}))
        .await
        .unwrap();

    task.await.unwrap().unwrap();
    let expected = format!(
        "status: 200\ncontent-type: text/plain\n\n{}�{ending}",
        "a".repeat(MAX_BODY_BYTES - 2)
    );
    assert_eq!(result.len(), expected.len());
    assert!(result == expected, "unexpected bytes at the response cap");
}

#[tokio::test]
async fn u14_body_framing_error_after_cap_keeps_truncated_prefix() {
    let mut chunk = vec![b'a'; MAX_BODY_BYTES - 1];
    chunk.extend_from_slice(b"\xf0\x9f");
    let (url, _, _, task) = u14_body_fixture(vec![chunk], Duration::ZERO, Some(b"")).await;
    let result = loopback_handler()
        .invoke(
            ToolInvocation::for_test("interrupted-lookahead"),
            json!({"url": url}),
        )
        .await;
    task.await.unwrap().unwrap();

    let result = result.expect("the capped body must survive a lookahead error");
    let expected = format!(
        "status: 200\ncontent-type: text/plain\n\n{}�\n[truncated at 1 MiB]",
        "a".repeat(MAX_BODY_BYTES - 1)
    );
    assert_eq!(result.len(), expected.len());
    assert!(
        result == expected,
        "unexpected bytes in the capped response"
    );
}

#[tokio::test]
async fn u14_body_framing_error_before_cap_fails_the_fetch() {
    let (url, _, _, task) =
        u14_body_fixture(vec![b"partial".to_vec()], Duration::ZERO, Some(b"")).await;
    let result = loopback_handler()
        .invoke(
            ToolInvocation::for_test("interrupted-body"),
            json!({"url": url}),
        )
        .await;
    task.await.unwrap().unwrap();

    let error = result.expect_err("a pre-cap body read must propagate framing errors");
    assert!(matches!(error, ToolError::Invocation { ref name, .. } if name == "WebFetch"));
}
