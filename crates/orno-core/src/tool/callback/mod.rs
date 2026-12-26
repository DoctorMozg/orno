//! `callback.<name>` tools: functions of the SDK host that runs the pipeline. A call
//! goes out as a [`CallbackCall`] through a [`CallbackHub`] and waits for the host's
//! [`CallbackReply`]; the SDK session carries both over its stdio protocol.

mod cutoff;
mod handler;
mod hub;

pub(crate) use cutoff::CutOffCause;
#[cfg(feature = "script")]
pub(crate) use cutoff::CutoffPublication;
pub use cutoff::DispatchCutoff;
pub use handler::{CallbackToolHandler, callback_tool_handlers};
pub(crate) use hub::CallbackFailure;
pub use hub::{CallbackCall, CallbackHub, CallbackReply};

#[cfg(test)]
mod tests;
