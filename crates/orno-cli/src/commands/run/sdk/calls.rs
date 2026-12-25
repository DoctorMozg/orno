//! Incoming SDK call validation and host-call/agent-control preparation.

use std::collections::HashMap;
use std::num::NonZeroU64;
use std::sync::Arc;

use anyhow::{Context, Result, ensure};
use orno_core::agent::cancel_pair;
use orno_core::events::{CallMetadata, Redactor};
use orno_core::execution::sdk_protocol::Call;
use orno_core::llm::StreamObserver;
use orno_core::node::CallControls;
use orno_core::script::{CallRequest, HostCall, HostKind};

use super::super::sdk_out::SdkOut;
use super::channels::ReplySender;
use super::deltas::SdkDeltas;
use super::in_flight::{AgentCall, PendingCall};
use super::session::Session;

pub(super) fn prepare_call(
    call: Call,
    seq: &mut HashMap<String, u32>,
    replies: ReplySender,
    session: &Session,
    redactor: &Arc<Redactor>,
) -> Result<(HostCall, PendingCall)> {
    let kind = HostKind::from(call.kind);
    ensure!(
        kind == HostKind::Agent || !call.stream,
        "only agent calls stream"
    );
    ensure!(
        kind == HostKind::Cmd || call.payload.is_object(),
        "SDK call payload must be an object"
    );
    if matches!(kind, HostKind::Worktree | HostKind::Merge) {
        ensure!(call.name == kind.as_str(), "invalid SDK operation name");
    }
    let ordinal = seq.entry(call.name.clone()).or_default();
    *ordinal = ordinal
        .checked_add(1)
        .context("SDK call sequence exhausted")?;
    let request = CallRequest {
        kind,
        name: call.name,
        seq: *ordinal,
        payload: call.payload,
        metadata: CallMetadata {
            phase: call.phase,
            label: call.label,
        },
    };
    let host_call = replies
        .host_call(call.id, request)
        .context("preparing SDK host call")?;
    let mut pending = PendingCall {
        kind,
        node_id: Arc::from(host_call.node_id()),
        structured_reply: (kind == HostKind::Agent)
            .then(|| session.agent_structured_reply(&host_call.name))
            .flatten(),
        agent: None,
    };
    if kind != HostKind::Agent {
        return Ok((host_call, pending));
    }
    let (controls, agent) = build_agent_controls(
        call.id,
        &pending.node_id,
        call.stream,
        &session.out,
        redactor,
    );
    pending.agent = Some(agent);
    Ok((host_call.with_controls(controls), pending))
}

fn build_agent_controls(
    id: NonZeroU64,
    node_id: &Arc<str>,
    stream: bool,
    out: &SdkOut,
    redactor: &Arc<Redactor>,
) -> (CallControls, AgentCall) {
    let (handle, signal) = cancel_pair();
    let deltas = stream.then(|| {
        Arc::new(SdkDeltas::new(
            id,
            Arc::clone(node_id),
            out.clone(),
            Arc::clone(redactor),
        ))
    });
    let controls = CallControls {
        cancel: Some(signal),
        stream: deltas
            .clone()
            .map(|deltas| -> Arc<dyn StreamObserver> { deltas }),
    };
    (
        controls,
        AgentCall {
            cancel: handle,
            deltas,
        },
    )
}
