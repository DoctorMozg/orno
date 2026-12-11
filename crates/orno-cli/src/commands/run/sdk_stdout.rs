//! Direct SDK stdout writes keep the first accepted byte visible to the bridge.

use std::io;

#[cfg(unix)]
pub(super) fn open() -> io::Result<impl io::Write> {
    use rustix::fs::{OFlags, fcntl_getfl, fcntl_setfl};

    struct Stdout(io::Stdout);

    impl io::Write for Stdout {
        fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
            Ok(rustix::io::write(&self.0, bytes)?)
        }

        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }

    let stdout = io::stdout();
    fcntl_setfl(&stdout, fcntl_getfl(&stdout)? | OFlags::NONBLOCK)?;
    Ok(Stdout(stdout))
}

#[cfg(windows)]
pub(super) fn open() -> io::Result<impl io::Write> {
    use std::fs::File;
    use std::os::windows::io::AsHandle;

    use win_pipes_sys::{PipeMode, PipeStateUpdate, set_named_pipe_handle_state};

    let stdout = io::stdout().as_handle().try_clone_to_owned()?;
    set_named_pipe_handle_state(
        &stdout,
        &PipeStateUpdate {
            mode: Some(PipeMode::NOWAIT),
            ..PipeStateUpdate::default()
        },
    )
    .map_err(|error| {
        io::Error::new(
            error.kind(),
            format!("could not enable nonblocking mode on the SDK stdout pipe: {error}"),
        )
    })?;
    Ok(File::from(stdout))
}
