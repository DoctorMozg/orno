//! Lines come out whole and in order.

use super::*;

/// A writer that keeps up, just slowly.
struct SlowWriter(SharedBuf);

impl Write for SlowWriter {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        thread::sleep(Duration::from_millis(1));
        self.0.write(bytes)
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

/// A nearly full pipe: each write takes at most three bytes, so only `write_all` keeps lines whole.
struct ShortWriter(SharedBuf);

impl Write for ShortWriter {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        let taken = bytes.len().min(3);
        self.0.write(&bytes[..taken])
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

#[test]
fn lines_from_many_producers_come_out_whole_and_in_producer_order() {
    const PRODUCERS: usize = 4;
    const LINES: usize = 200;
    let buf = SharedBuf::default();
    let out = SdkOut::new(buf.clone(), BIG_CAP).expect("start the writer");

    let producers: Vec<_> = (0..PRODUCERS)
        .map(|t| {
            let out = out.clone();
            thread::spawn(move || {
                for i in 0..LINES {
                    out.enqueue(format!("p{t}-{i}").into_bytes());
                }
            })
        })
        .collect();
    for producer in producers {
        producer.join().expect("producer thread");
    }

    assert_eq!(shutdown_within(&out, Duration::from_secs(5)), Drain::Clean);
    let lines = buf.lines();
    assert_eq!(lines.len(), PRODUCERS * LINES, "{lines:?}");
    let mut next = [0usize; PRODUCERS];
    for line in &lines {
        let (producer, index) = line
            .strip_prefix('p')
            .and_then(|rest| rest.split_once('-'))
            .unwrap_or_else(|| panic!("torn or foreign line {line:?}"));
        let producer: usize = producer.parse().expect("producer number");
        let index: usize = index.parse().expect("line number");
        assert_eq!(index, next[producer], "producer {producer} out of order");
        next[producer] += 1;
    }
    assert_eq!(next, [LINES; PRODUCERS]);
}

#[test]
fn a_slow_writer_drains_every_line_before_shutdown_returns() {
    const LINES: usize = 200;
    let buf = SharedBuf::default();
    let out = SdkOut::new(SlowWriter(buf.clone()), BIG_CAP).expect("start the writer");

    for i in 0..LINES {
        out.enqueue(format!("line-{i}").into_bytes());
    }

    assert_eq!(shutdown_within(&out, Duration::from_secs(5)), Drain::Clean);
    let expected: Vec<String> = (0..LINES).map(|i| format!("line-{i}")).collect();
    assert_eq!(buf.lines(), expected);
    assert!(!out.is_broken());
}

#[test]
fn short_writes_still_produce_whole_lines() {
    let buf = SharedBuf::default();
    let out = SdkOut::new(ShortWriter(buf.clone()), BIG_CAP).expect("start the writer");
    let expected: Vec<String> = (0..50)
        .map(|i| format!("{{\"type\":\"event\",\"n\":{i}}}"))
        .collect();

    for line in &expected {
        out.enqueue(line.clone().into_bytes());
    }

    assert_eq!(shutdown_within(&out, Duration::from_secs(5)), Drain::Clean);
    assert_eq!(buf.lines(), expected);
}

#[test]
fn written_lines_release_their_bytes_so_a_long_run_never_hits_a_small_cap() {
    // 60 lines of 40 bytes each is 2400 bytes in total, 24 times the cap; at most two are queued at once.
    const CAP: usize = 100;
    const LINES: usize = 60;
    let buf = SharedBuf::default();
    let out = SdkOut::new(buf.clone(), CAP).expect("start the writer");

    for i in 0..LINES {
        out.enqueue(format!("line-{i:034}").into_bytes());
        buf.wait_for_lines(i + 1);
        assert!(!out.is_broken(), "latched broken after {} lines", i + 1);
    }

    assert_eq!(shutdown_within(&out, Duration::from_secs(5)), Drain::Clean);
    let expected: Vec<String> = (0..LINES).map(|i| format!("line-{i:034}")).collect();
    assert_eq!(buf.lines(), expected);
}
