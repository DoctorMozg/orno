//! Dedicated tape I/O thread for ordered appends and durable header flushes.

use std::io;
use std::path::Path;
use std::sync::mpsc;

use tokio::sync::oneshot;

use crate::error::TapeError;
use crate::util::TapeFile;
use crate::util::tape::{TapeIoHooks, copy_io_error};

use super::super::{TapeHeader, TapeLine};

pub(super) enum WriteRequest {
    Append(Box<TapeLine>),
    Sync(oneshot::Sender<io::Result<()>>),
}

pub(super) async fn write_refused_header_file(
    path: &Path,
    header: TapeHeader,
    hooks: TapeIoHooks,
) -> Result<(), TapeError> {
    let worker_path = path.to_path_buf();
    let (tx, rx) = oneshot::channel();
    let (ack_tx, ack_rx) = oneshot::channel::<()>();
    std::thread::Builder::new()
        .name("orno-tape-io".into())
        .spawn(move || {
            let result = TapeFile::create_with_hooks(worker_path.clone(), hooks).and_then(|file| {
                let written = file
                    .append(&TapeLine::Header(header))
                    .and_then(|()| file.flush());
                drop(file);
                if let Err(error) = written {
                    drop(std::fs::remove_file(&worker_path));
                    return Err(error);
                }
                Ok(())
            });
            let ok = result.is_ok();
            if (tx.send(result).is_err() || ack_rx.blocking_recv().is_err()) && ok {
                drop(std::fs::remove_file(&worker_path));
            }
        })
        .map_err(|source| tape_io(path, source))?;
    rx.await
        .unwrap_or_else(|_| Err(writer_stopped()))
        .map_err(|source| tape_io(path, source))?;
    let _ = ack_tx.send(());
    Ok(())
}

pub(super) async fn spawn_writer(
    path: &Path,
    header: TapeHeader,
    hooks: TapeIoHooks,
) -> Result<(mpsc::Sender<WriteRequest>, oneshot::Sender<()>), TapeError> {
    let (writer, requests) = mpsc::channel();
    let (ready, opened) = oneshot::channel();
    let (ack_tx, ack_rx) = oneshot::channel::<()>();
    let worker_path = path.to_path_buf();
    std::thread::Builder::new()
        .name("orno-tape".into())
        .spawn(move || {
            let file = TapeFile::create_with_hooks(worker_path.clone(), hooks).and_then(|file| {
                if let Err(error) = file.append(&TapeLine::Header(header)) {
                    drop(file);
                    drop(std::fs::remove_file(&worker_path));
                    return Err(error);
                }
                Ok(file)
            });
            match file {
                Ok(file) => {
                    if ready.send(Ok(())).is_ok() && ack_rx.blocking_recv().is_ok() {
                        write_tape(&file, &requests);
                    } else {
                        drop(file);
                        drop(std::fs::remove_file(&worker_path));
                    }
                },
                Err(error) => drop(ready.send(Err(error))),
            }
        })
        .map_err(|source| tape_io(path, source))?;
    opened
        .await
        .unwrap_or_else(|_| Err(writer_stopped()))
        .map_err(|source| tape_io(path, source))?;
    Ok((writer, ack_tx))
}

fn write_tape(file: &TapeFile, requests: &mpsc::Receiver<WriteRequest>) {
    let mut failed = None;
    for request in requests {
        match request {
            WriteRequest::Append(line) if failed.is_none() => {
                failed = file.append(&*line).err();
            },
            WriteRequest::Append(_) => {},
            WriteRequest::Sync(reply) => {
                let result = failed
                    .as_ref()
                    .map_or_else(|| file.flush(), |error| Err(copy_io_error(error)));
                drop(reply.send(result));
            },
        }
    }
}

pub(super) fn writer_stopped() -> io::Error {
    io::Error::other("recording writer stopped")
}

pub(super) fn tape_io(path: &Path, source: io::Error) -> TapeError {
    TapeError::Io {
        path: path.display().to_string(),
        source,
    }
}
