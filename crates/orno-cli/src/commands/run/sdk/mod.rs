//! SDK bridge, settlement engine, reply privacy, and wire repair.

mod bridge;
mod calls;
mod channels;
mod common;
mod deltas;
mod in_flight;
mod session;
mod settlement;
mod sink;

#[cfg(test)]
use orno_core::execution::ScriptRunOutcome;

#[cfg(test)]
use super::sdk_out::SdkOut;
#[cfg(test)]
use super::stdout_frame::{FrameGate, StdoutFrame, open_stdout};
pub(super) use bridge::BridgeHandle;
#[cfg(test)]
use common::{CANCEL_SETTLE_GRACE, STDOUT_STOPPED, wait_for_flush};
pub(super) use common::{run_flags, send, send_finished};
pub(super) use session::{Session, SessionOpen, SessionOpenError};
pub(super) use sink::SdkEventSink;

#[cfg(test)]
pub(in crate::commands::run) mod tests;

#[cfg(test)]
mod rust_custom_tests;
