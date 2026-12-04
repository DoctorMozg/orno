//! Process-wide WARN+ tracing capture shared by tests that assert on log output.
//!
//! One global subscriber captures WARN+ into a shared buffer and a mutex
//! serializes the tests reading it. A per-test thread-local default came
//! back empty under CI load when sibling tests scheduled their own
//! subscribers across tokio workers.

use std::io::Write;
use std::sync::{Arc, Mutex, OnceLock};
use tracing_subscriber::fmt::MakeWriter;

pub(crate) static TRACE_CAPTURE_LOCK: Mutex<()> = Mutex::new(());
static TRACE_BUFFER: OnceLock<Arc<Mutex<Vec<u8>>>> = OnceLock::new();
static TRACE_INIT: OnceLock<()> = OnceLock::new();

#[derive(Clone)]
struct BufferWriter(Arc<Mutex<Vec<u8>>>);

impl<'a> MakeWriter<'a> for BufferWriter {
    type Writer = BufferGuard;
    fn make_writer(&'a self) -> Self::Writer {
        BufferGuard(self.0.clone())
    }
}

struct BufferGuard(Arc<Mutex<Vec<u8>>>);

impl Write for BufferGuard {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        self.0.lock().expect("buffer mutex").write(buf)
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

/// Install the global JSON-capturing tracing subscriber on first
/// call, return the shared buffer on every call. Caller MUST hold
/// `TRACE_CAPTURE_LOCK` for the duration of its capture window —
/// otherwise concurrent capture tests will see each other's events.
/// The buffer is cleared on every entry so each test starts clean.
pub(crate) fn install_global_capture() -> Arc<Mutex<Vec<u8>>> {
    let buf = TRACE_BUFFER
        .get_or_init(|| Arc::new(Mutex::new(Vec::new())))
        .clone();
    TRACE_INIT.get_or_init(|| {
        let subscriber = tracing_subscriber::fmt()
            .with_writer(BufferWriter(buf.clone()))
            .with_max_level(tracing::Level::WARN)
            .json()
            .finish();
        // `set_global_default` is the only sound way to share one
        // subscriber across every test thread without per-thread
        // races. It can only be called once per process, hence the
        // `OnceLock`.
        tracing::subscriber::set_global_default(subscriber)
            .expect("global tracing subscriber installed exactly once");
    });
    buf.lock().expect("buffer mutex").clear();
    buf
}

pub(crate) fn capture_drain(buf: &Arc<Mutex<Vec<u8>>>) -> String {
    String::from_utf8(buf.lock().expect("buffer mutex").clone())
        .expect("captured tracing output is valid UTF-8")
}
