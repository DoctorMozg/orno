//! Output that the run deadline cuts off.

use super::*;

#[test]
fn expired_run_drains_only_immediately_writable_output() {
    let frame = StdoutFrame::json(&json!({"type": "finished", "ok": false}), FrameGate::None)
        .expect("finished frame");
    let deadline = OnceLock::from(tokio::time::Instant::now());
    let bytes = frame.line.clone();
    let mut writable = ControlledStdout {
        available: bytes.len(),
        ..ControlledStdout::default()
    };
    assert!(
        frame
            .write_to(&mut writable, &deadline, |_| panic!(
                "writable frame waited"
            ))
            .expect("writable stdout")
    );
    assert_eq!(writable.bytes, bytes);

    let mut blocked = ControlledStdout::default();
    let error = frame
        .write_to(&mut blocked, &deadline, |_| panic!("wait past deadline"))
        .expect_err("blocked stdout");
    assert_eq!(error.kind(), io::ErrorKind::TimedOut);
    assert_eq!(blocked.attempts, 1);
    assert!(blocked.bytes.is_empty());
}

#[test]
fn partial_frame_cannot_continue_past_the_run_deadline() {
    struct DeadlineWriter<'a> {
        deadline: &'a OnceLock<tokio::time::Instant>,
        bytes: Vec<u8>,
    }

    impl Write for DeadlineWriter<'_> {
        fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
            if self.bytes.is_empty() {
                self.bytes.push(bytes[0]);
                self.deadline
                    .set(tokio::time::Instant::now())
                    .expect("run reached its deadline after one byte");
                return Ok(1);
            }
            self.bytes.extend_from_slice(bytes);
            Ok(bytes.len())
        }

        fn flush(&mut self) -> io::Result<()> {
            panic!("SDK writes must reach stdout without a buffered flush")
        }
    }

    let deadline = OnceLock::new();
    let mut stdout = DeadlineWriter {
        deadline: &deadline,
        bytes: Vec::new(),
    };
    let frame = StdoutFrame::json(&json!({"type": "finished", "ok": false}), FrameGate::None)
        .expect("finished frame");
    let error = frame
        .write_to(&mut stdout, &deadline, |_| panic!("capacity was available"))
        .expect_err("deadline passed with an incomplete frame");
    assert_eq!(error.kind(), io::ErrorKind::TimedOut);
    assert_eq!(stdout.bytes, b"{");
}

#[test]
fn capacity_wait_cannot_resume_at_the_run_deadline() {
    struct CapacityWriter<'a> {
        writable: &'a std::cell::Cell<bool>,
        stdout: ControlledStdout,
    }

    impl Write for CapacityWriter<'_> {
        fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
            if self.writable.get() {
                self.stdout.available = bytes.len();
            }
            self.stdout.write(bytes)
        }

        fn flush(&mut self) -> io::Result<()> {
            self.stdout.flush()
        }
    }

    for available in [0, 1] {
        let deadline = OnceLock::new();
        let writable = std::cell::Cell::new(false);
        let mut writer = CapacityWriter {
            writable: &writable,
            stdout: ControlledStdout {
                available,
                ..ControlledStdout::default()
            },
        };
        let frame = StdoutFrame::json(&json!({"type": "finished", "ok": false}), FrameGate::None)
            .expect("finished frame");
        let error = frame
            .write_to(&mut writer, &deadline, |_| {
                deadline
                    .set(tokio::time::Instant::now())
                    .expect("one capacity wait");
                writable.set(true);
            })
            .expect_err("capacity arrived too late");
        assert_eq!(error.kind(), io::ErrorKind::TimedOut);
        assert_eq!(writer.stdout.bytes.len(), available);
        assert_eq!(writer.stdout.attempts, available + 1);
    }
}
