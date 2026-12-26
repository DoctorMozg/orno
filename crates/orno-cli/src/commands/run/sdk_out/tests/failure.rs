//! What happens after stdout fails.

use super::*;

/// A downstream that closed: every write (or, with `flush_fails`, every flush) fails; writes are counted.
struct FailingWriter {
    writes: Arc<AtomicUsize>,
    flush_fails: bool,
}

impl Write for FailingWriter {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        self.writes.fetch_add(1, Ordering::SeqCst);
        if self.flush_fails {
            Ok(bytes.len())
        } else {
            Err(io::Error::from(io::ErrorKind::BrokenPipe))
        }
    }

    fn flush(&mut self) -> io::Result<()> {
        if self.flush_fails {
            Err(io::Error::from(io::ErrorKind::BrokenPipe))
        } else {
            Ok(())
        }
    }
}

struct PanickingWriter;

impl Write for PanickingWriter {
    fn write(&mut self, _bytes: &[u8]) -> io::Result<usize> {
        panic!("writer panicked");
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

#[tokio::test]
async fn a_writer_panic_is_a_broken_drain() {
    let out = SdkOut::new(PanickingWriter, BIG_CAP).expect("start the writer");
    out.enqueue(b"lost frame".to_vec());

    tokio::time::timeout(Duration::from_secs(2), out.broken())
        .await
        .expect("the writer panic must wake broken() before shutdown");
    assert_eq!(shutdown_within(&out, Duration::from_secs(1)), Drain::Broken);
}

#[tokio::test]
async fn broken_stays_pending_while_the_writer_is_healthy() {
    let buf = SharedBuf::default();
    let out = SdkOut::new(buf.clone(), BIG_CAP).expect("start the writer");
    out.enqueue(b"fine".to_vec());
    buf.wait_for_lines(1);

    let woke = tokio::time::timeout(Duration::from_millis(100), out.broken()).await;

    assert!(woke.is_err(), "broken() resolved on a healthy writer");
    assert_eq!(shutdown_within(&out, Duration::from_secs(5)), Drain::Clean);
}

async fn assert_failure_latches_broken_and_drops_later_lines(flush_fails: bool) {
    let attempts = Arc::new(AtomicUsize::new(0));
    let writer = FailingWriter {
        writes: Arc::clone(&attempts),
        flush_fails,
    };
    let out = SdkOut::new(writer, BIG_CAP).expect("start the writer");

    out.enqueue(b"first".to_vec());
    tokio::time::timeout(Duration::from_secs(5), out.broken())
        .await
        .expect("a failed write must wake broken()");

    assert!(out.is_broken());
    let attempted = attempts.load(Ordering::SeqCst);
    assert!(attempted > 0, "the writer never tried to write");
    for i in 0..5 {
        out.enqueue(format!("after-{i}").into_bytes());
    }
    assert_eq!(shutdown_within(&out, Duration::from_secs(5)), Drain::Broken);
    assert_eq!(
        attempts.load(Ordering::SeqCst),
        attempted,
        "lines enqueued after the latch reached the writer"
    );
}

#[tokio::test]
async fn a_write_error_latches_broken_and_later_lines_are_dropped() {
    assert_failure_latches_broken_and_drops_later_lines(false).await;
}

#[tokio::test]
async fn a_flush_error_latches_broken_and_later_lines_are_dropped() {
    assert_failure_latches_broken_and_drops_later_lines(true).await;
}
