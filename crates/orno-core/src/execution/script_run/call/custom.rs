//! Custom Rust-node size bounding, input admission, resume checking, and execution.

use std::io::{self, Write};
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::Arc;

use serde_json::Value;

use crate::events::NodeFailure;
use crate::middleware::ResolvedMiddleware;
use crate::middleware::privacy::Boundary;
use crate::node::{CustomNodeRequest, NodeExecutor, NodeRequest};
use crate::script::HostCall;
use crate::util::render_error_chain;

use super::super::tape::{CallEntry, CallResult, CallUsage};
use super::{CallEnv, CallOutput, ResultGuard};

impl ResultGuard {
    pub(in crate::execution::script_run) fn check_custom_replay_size(
        &self,
        call: &HostCall,
        entry: &CallEntry,
    ) -> Result<(), NodeFailure> {
        // A recorded rejection can already be the refusal for an oversized input.
        if let CallResult::Resolved(value) = &entry.result {
            self.check_custom_size("input", &call.payload)?;
            self.check_custom_size("result", value)?;
        }
        Ok(())
    }

    pub(in crate::execution::script_run) fn resume_custom(
        &self,
        call: &HostCall,
        entry: &CallEntry,
        policy: &ResolvedMiddleware,
    ) -> Option<(CallOutput, bool)> {
        let output = CallOutput::from_entry(entry)?;
        if let Ok(value) = &output.js
            && let Err(failure) = self.check_custom_size("result", value)
        {
            let output = self.protect_settlement(call, CallOutput::rejected(failure), policy);
            return Some((output, false));
        }

        let output = self.protect_settlement(call, output, policy);
        let unchanged = match (&entry.result, &output.js) {
            (CallResult::Resolved(saved), Ok(value))
            | (CallResult::Rejected(saved), Err(value)) => saved == value,
            _ => false,
        };
        Some((output, unchanged))
    }

    pub(in crate::execution::script_run) fn admit_custom_input(
        &self,
        call: &HostCall,
        policy: &ResolvedMiddleware,
    ) -> Result<Value, NodeFailure> {
        self.check_custom_size("input", &call.payload)?;
        let mut payload = call.payload.clone();
        if !self
            .redactor
            .protect_json(&mut payload, policy, Boundary::Content)
        {
            return Err(NodeFailure::PrivacyBlocked);
        }
        self.check_custom_size("input", &payload)?;
        Ok(payload)
    }

    pub(super) fn check_custom_size(&self, side: &str, value: &Value) -> Result<(), NodeFailure> {
        struct ByteLimit(usize);

        impl Write for ByteLimit {
            fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
                self.0 = self
                    .0
                    .checked_sub(bytes.len())
                    .ok_or(io::ErrorKind::FileTooLarge)?;
                Ok(bytes.len())
            }

            fn flush(&mut self) -> io::Result<()> {
                Ok(())
            }
        }

        serde_json::to_writer(ByteLimit(self.max_node_output_bytes), value).map_err(|_| {
            NodeFailure::ExecutorError {
                error: format!("custom {side} exceeds {} bytes", self.max_node_output_bytes),
            }
        })
    }
}

impl CallEnv {
    pub(super) async fn run_custom(
        &self,
        call: &HostCall,
        exec: &Arc<dyn NodeExecutor>,
        policy: &ResolvedMiddleware,
        input_hash: &mut Option<blake3::Hash>,
    ) -> CallOutput {
        let payload = match self.guard.admit_custom_input(call, policy) {
            Ok(payload) => payload,
            Err(failure) => return CallOutput::rejected(failure),
        };
        *input_hash = self
            .recorder
            .is_recording()
            .then(|| custom_input_hash_of(&payload));
        let result = async {
            let request = NodeRequest::Custom(CustomNodeRequest {
                name: call.name.clone(),
                payload,
            });
            let response = match exec.execute(&self.run_id, &call.node_id(), request).await {
                Ok(response) => response,
                Err(error) => {
                    // Rendering can panic too, so release the source after the unwind is caught.
                    let diagnostic = catch_custom_unwind(|| render_error_chain(&error));
                    drop(error);
                    return Err(NodeFailure::ExecutorError { error: diagnostic? });
                },
            };
            self.guard.check_custom_size("result", &response.output)?;
            Ok(response.output)
        }
        .await;
        match result {
            Ok(value) => CallOutput {
                failure: None,
                js: Ok(value),
                usage: CallUsage::default(),
                cutoff_publication: None,
            },
            Err(failure) => CallOutput::rejected(failure),
        }
    }
}

pub(in crate::execution::script_run) fn catch_custom_unwind<T>(
    execute: impl FnOnce() -> T,
) -> Result<T, NodeFailure> {
    catch_unwind(AssertUnwindSafe(execute)).map_err(|_| custom_panic_failure())
}

pub(in crate::execution::script_run) fn custom_panic_failure() -> NodeFailure {
    NodeFailure::ExecutorError {
        error: "custom executor panicked".into(),
    }
}

pub(in crate::execution::script_run) fn custom_input_hash_of(payload: &Value) -> blake3::Hash {
    let mut hasher = blake3::Hasher::new_derive_key("orno Rust custom admitted input v1");
    serde_json::to_writer(&mut hasher, payload).expect("JSON payload serialization is infallible");
    hasher.finalize()
}
