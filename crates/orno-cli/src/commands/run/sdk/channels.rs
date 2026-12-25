//! Reply channels connecting driver completions and settlements back to the SDK bridge.

use std::num::NonZeroU64;

use orno_core::error::ScriptError;
use orno_core::script::{CallRequest, ExternalReply, ExternalSettlement, HostCall};
use tokio::sync::mpsc;

use super::sink::SdkEventSink;

/// The paths a finished call's reply can take back to the bridge.
pub(super) struct ReplyChannels {
    pub(super) sender: ReplySender,
    pub(super) candidates: mpsc::UnboundedReceiver<ExternalSettlement>,
    pub(super) immediate: mpsc::UnboundedReceiver<ExternalReply>,
}

impl Default for ReplyChannels {
    fn default() -> Self {
        let (candidates_tx, candidates) = mpsc::unbounded_channel();
        let (immediate_tx, immediate) = mpsc::unbounded_channel();
        Self {
            sender: ReplySender {
                candidates: candidates_tx,
                immediate: immediate_tx,
            },
            candidates,
            immediate,
        }
    }
}

pub(super) struct ReplySender {
    pub(super) candidates: mpsc::UnboundedSender<ExternalSettlement>,
    pub(super) immediate: mpsc::UnboundedSender<ExternalReply>,
}

impl ReplySender {
    pub(super) fn for_call(&self, id: NonZeroU64) -> Self {
        #[cfg(not(feature = "test-transport"))]
        let _ = id;
        let candidates = self.candidates.clone();
        #[cfg(feature = "test-transport")]
        let candidates = test_reply_gate(id, candidates);
        Self {
            candidates,
            immediate: self.immediate.clone(),
        }
    }

    pub(super) fn host_call(
        self,
        id: NonZeroU64,
        request: CallRequest,
    ) -> Result<HostCall, ScriptError> {
        Ok(
            HostCall::external_with_settlement(id, request, self.candidates)?
                .with_immediate_replies(self.immediate),
        )
    }
}

pub(super) struct ReplyReceiver<'a> {
    pub(super) sink: &'a SdkEventSink,
    pub(super) candidates: &'a mut mpsc::UnboundedReceiver<ExternalSettlement>,
    pub(super) immediate: &'a mut mpsc::UnboundedReceiver<ExternalReply>,
}

pub(super) enum BridgeReply {
    Settlement(ExternalSettlement),
    Immediate(ExternalReply),
}

impl ReplyReceiver<'_> {
    pub(super) async fn recv(&mut self) -> Option<BridgeReply> {
        tokio::select! {
            biased;
            Some(reply) = self.immediate.recv() => Some(BridgeReply::Immediate(reply)),
            Some(candidate) = self.candidates.recv() => Some(BridgeReply::Settlement(candidate)),
            else => None,
        }
    }

    pub(super) fn try_recv(&mut self) -> Option<BridgeReply> {
        self.immediate
            .try_recv()
            .ok()
            .map(BridgeReply::Immediate)
            .or_else(|| self.candidates.try_recv().ok().map(BridgeReply::Settlement))
    }

    pub(super) fn try_recv_immediate(&mut self) -> Option<ExternalReply> {
        self.immediate.try_recv().ok()
    }

    pub(super) fn len(&self) -> usize {
        self.immediate.len() + self.candidates.len()
    }

    pub(super) fn retire_candidates(&mut self) {
        self.candidates.close();
        while self.candidates.try_recv().is_ok() {}
    }
}

// Native regression hosts hold only the second call's real reply.
#[cfg(feature = "test-transport")]
fn test_reply_gate<T: Send + 'static>(
    id: NonZeroU64,
    replies: mpsc::UnboundedSender<T>,
) -> mpsc::UnboundedSender<T> {
    use std::io::{self, Read};
    use std::net::{Ipv4Addr, SocketAddr, TcpStream};
    use std::time::Duration;

    if id.get() != 2 {
        return replies;
    }
    let Some(port) = std::env::var("ORNO_TEST_SDK_REPLY_GATE")
        .ok()
        .and_then(|port| port.parse::<u16>().ok())
    else {
        return replies;
    };
    let (held, mut incoming) = mpsc::unbounded_channel();
    tokio::spawn(async move {
        let Some(reply) = incoming.recv().await else {
            return;
        };
        let released = tokio::task::spawn_blocking(move || -> io::Result<()> {
            let bound = Duration::from_secs(4);
            let address = SocketAddr::from((Ipv4Addr::LOCALHOST, port));
            let mut stream = TcpStream::connect_timeout(&address, bound)?;
            stream.set_read_timeout(Some(bound))?;
            tracing::debug!(target: "orno_sdk_test", "SDK fixture holds reply");
            stream.read_exact(&mut [0])
        })
        .await;
        match released {
            Ok(Ok(())) => drop(replies.send(reply)),
            error => tracing::warn!(
                target: "orno::commands::run::sdk",
                ?error,
                "SDK fixture failed to release its gated reply"
            ),
        }
    });
    held
}
