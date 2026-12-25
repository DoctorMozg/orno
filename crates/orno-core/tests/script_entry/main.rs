#![cfg(feature = "script")]

mod async_lifecycle;
mod bounded_read;
#[cfg(unix)]
mod path_swaps;
#[path = "../../src/test_support/scoped_dispatch.rs"]
mod scoped_dispatch;
mod source;
#[cfg(unix)]
mod symlinked_entry;

use std::collections::BTreeMap;
use std::path::Path;

use orno_core::error::ScriptError;
use orno_core::script::{ScriptEntry, ScriptLimits, ScriptVm, read_bounded_regular_file};
use rstest::rstest;
use serde_json::json;
use tempfile::TempDir;

const MAX_FILE_BYTES: usize = 4 * 1024 * 1024;

fn write_bytes(dir: &Path, name: &str, bytes: &[u8]) {
    let path = dir.join(name);
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent).expect("mkdir");
    }
    std::fs::write(path, bytes).expect("write fixture");
}

fn padded_js(prefix: &str, total_bytes: usize) -> Vec<u8> {
    let mut bytes = Vec::with_capacity(total_bytes);
    bytes.extend_from_slice(prefix.as_bytes());
    assert!(bytes.len() <= total_bytes);
    bytes.resize(total_bytes, b'a');
    bytes
}

#[cfg(unix)]
fn make_fifo(path: &Path) {
    let status = std::process::Command::new("mkfifo")
        .arg(path)
        .status()
        .expect("spawn mkfifo");
    assert!(status.success(), "mkfifo failed for {}", path.display());
}

#[cfg(unix)]
fn run_bounded_on_fifo<T, F>(fifo_path: &Path, op: F) -> T
where
    T: Send + 'static,
    F: FnOnce() -> T + Send + 'static,
{
    let (tx, rx) = std::sync::mpsc::channel();
    let handle = std::thread::spawn(move || {
        let result = op();
        drop(tx.send(result));
    });
    match rx.recv_timeout(std::time::Duration::from_secs(1)) {
        Ok(result) => {
            handle.join().expect("fifo test thread panicked");
            result
        },
        Err(std::sync::mpsc::RecvTimeoutError::Disconnected) => {
            handle.join().expect("fifo test thread panicked");
            unreachable!("fifo test thread exited without sending result");
        },
        Err(std::sync::mpsc::RecvTimeoutError::Timeout) => {
            let path = fifo_path.to_path_buf();
            std::thread::spawn(move || {
                // Best-effort non-blocking open for write on a detached thread so a
                // stuck reader can unwind without blocking the failing test on join().
                drop(
                    std::fs::OpenOptions::new()
                        .read(true)
                        .write(true)
                        .open(&path),
                );
            });
            panic!(
                "reading writerless FIFO `{}` blocked past 1s deadline",
                fifo_path.display()
            );
        },
    }
}
