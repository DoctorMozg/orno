//! Serialized JSON length without building the serialized bytes.

use std::io::{self, Write};

use serde::Serialize;

/// Counts what `serde_json::to_vec(value)` would produce, without allocating it.
pub(crate) fn byte_len<T: Serialize + ?Sized>(value: &T) -> usize {
    let mut counter = ByteCount(0);
    serde_json::to_writer(&mut counter, value)
        .expect("serializing into a byte counter cannot fail for plain data");
    counter.0
}

struct ByteCount(usize);

impl Write for ByteCount {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        self.0 += bytes.len();
        Ok(bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}
