use super::*;

use std::io::ErrorKind;

/// Writer that fails every `write_all`. Stand-in for a closed
/// downstream pipe so the test does not depend on `dup2`/EPIPE
/// plumbing.
struct FailingWriter;

impl Write for FailingWriter {
    fn write(&mut self, _buf: &[u8]) -> std::io::Result<usize> {
        Err(std::io::Error::new(ErrorKind::BrokenPipe, "test EPIPE"))
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

#[tokio::test]
async fn is_broken_starts_false_and_latches_after_write_failure() {
    // The CLI relies on this latch to convert a swallowed EPIPE
    // (record returns `()`) into a non-zero exit. Without the
    // latch, a downstream `head -n1` would silently succeed even
    // though the bulk of the run never reached the consumer.
    let sink = StreamingSink::new(Box::new(FailingWriter));
    assert!(!sink.is_broken(), "fresh sink should not report broken");

    sink.record(Event::RunStarted {
        run_id: "run_test".to_string(),
        orno_version: "3.0.0".to_string(),
    })
    .await;

    assert!(
        sink.is_broken(),
        "is_broken must latch after a failed write"
    );
}

/// Writer that always succeeds. Confirms the broken flag stays
/// false on a clean run — guards against a regression where the
/// flag is set unconditionally.
struct OkWriter;

impl Write for OkWriter {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        Ok(buf.len())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

#[tokio::test]
async fn is_broken_stays_false_when_writes_succeed() {
    let sink = StreamingSink::new(Box::new(OkWriter));
    sink.record(Event::RunStarted {
        run_id: "run_test".to_string(),
        orno_version: "3.0.0".to_string(),
    })
    .await;
    assert!(
        !sink.is_broken(),
        "clean writes must not latch the broken flag"
    );
}
