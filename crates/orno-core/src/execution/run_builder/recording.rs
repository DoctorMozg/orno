//! Bounded recording synchronization during normal and interrupted teardown.

use std::future::Future;
use std::time::Duration;

use crate::agent::CancelSignal;
use crate::events::Redactor;

use super::super::TapeRecorder;
use super::super::script_run::TerminalRecord;
use super::RunRecordingError;

/// Best-effort sync grace when finalizing a recording during signal interruption.
const TAPE_SIGNAL_SYNC_GRACE: Duration = Duration::from_secs(2);

pub(super) enum SyncBound<'a> {
    Unbounded,
    Bounded,
    Cancel(&'a CancelSignal),
}

pub(super) async fn finish_recording(
    recorder: Option<&TapeRecorder>,
    redactor: &Redactor,
    terminal: TerminalRecord,
    bound: SyncBound<'_>,
) -> Result<(), RunRecordingError> {
    let Some(recorder) = recorder else {
        return Ok(());
    };
    recorder.record_terminal(terminal);
    match bound {
        SyncBound::Unbounded => redact_sync_result(recorder.finish().await, redactor),
        SyncBound::Bounded => sync_recorder_bounded(recorder, redactor).await,
        SyncBound::Cancel(cancel) if cancel.is_cancelled() => {
            sync_recorder_bounded(recorder, redactor).await
        },
        SyncBound::Cancel(cancel) => {
            sync_recorder_with_cancel(recorder, redactor, cancel.cancelled()).await
        },
    }
}

async fn sync_recorder_bounded(
    recorder: &TapeRecorder,
    redactor: &Redactor,
) -> Result<(), RunRecordingError> {
    let Ok(result) = tokio::time::timeout(TAPE_SIGNAL_SYNC_GRACE, recorder.finish()).await else {
        return Err(sync_timeout_error());
    };
    redact_sync_result(result, redactor)
}

pub(super) async fn sync_recorder_with_cancel(
    recorder: &TapeRecorder,
    redactor: &Redactor,
    cancelled: impl Future<Output = ()>,
) -> Result<(), RunRecordingError> {
    let mut finish = std::pin::pin!(recorder.finish());
    let result = tokio::select! {
        biased;
        result = &mut finish => result,
        () = cancelled => {
            let Ok(result) = tokio::time::timeout(TAPE_SIGNAL_SYNC_GRACE, &mut finish).await else {
                return Err(sync_timeout_error());
            };
            result
        },
    };
    redact_sync_result(result, redactor)
}

fn sync_timeout_error() -> RunRecordingError {
    let secs = TAPE_SIGNAL_SYNC_GRACE.as_secs();
    tracing::event!(
        target: "orno_core::execution::run_builder",
        tracing::Level::ERROR,
        timeout_secs = secs,
        "recording sync timed out during interruption teardown"
    );
    RunRecordingError {
        message: format!("recording sync timed out after {secs}s during interruption teardown"),
    }
}

fn redact_sync_result(
    result: Result<(), crate::error::TapeError>,
    redactor: &Redactor,
) -> Result<(), RunRecordingError> {
    result.map_err(|error| RunRecordingError {
        message: redactor
            .redact(&crate::util::render_error_chain(&error))
            .into_owned(),
    })
}
