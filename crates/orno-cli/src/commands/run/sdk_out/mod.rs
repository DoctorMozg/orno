//! SDK stdout: one ordered, byte-capped queue of frames drained by the `orno-sdk-stdout` thread.

mod admission;
mod drain;
mod queue;
mod writer;

pub(super) use drain::DrainGuard;
pub(super) use queue::SdkOut;
#[cfg(test)]
pub(super) use writer::{Drain, SDK_OUT_MAX_QUEUED_BYTES};
pub(super) use writer::{SettlementAdmission, SettlementFrames};

#[cfg(test)]
pub(in crate::commands::run) mod tests;
