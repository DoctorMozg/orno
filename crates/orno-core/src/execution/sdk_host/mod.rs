//! Internal SDK-host policy shared with `orno-cli`: wire-line redaction repair,
//! reply privacy protection, `StartRequest` limit decoding, and tape admission.

mod flags;
mod reply_privacy;
mod tape_policy;
mod wire_repair;

pub use flags::{max_parallel_calls, runner_config_from_start};
pub use reply_privacy::{
    DiagnosticPolicy, EncodedSettlement, EncodedWireReply, ReplyTarget, StructuredReply,
    encode_original_reply, encode_privacy_failure, encode_settlement_reply,
    protect_protocol_failure,
};
pub use tape_policy::{
    admit_workflow, check_playback_identity, check_policy_digest, check_replay_admission,
    check_tape_env, map_stage1_tape_error, scrub_preflight_message,
};
pub use wire_repair::encode_frame;

#[cfg(test)]
mod tests;
