//! Message, tool-call, image, and raw-block privacy protection for [`PrivacyGuard`].

use crate::error::AgentError;
use crate::llm::{ImagePart, OrnoChatMessage, OrnoChatToolCall, RawBlock, ReasoningPart};
use crate::middleware::ResolvedMiddleware;
use crate::middleware::privacy::{BlockReason, Boundary, Decision, Disposition};

use super::super::turns;
use super::PrivacyGuard;

/// An assistant turn's text, reasoning and raw blocks.
type AssistantParts = (String, Vec<ReasoningPart>, Vec<RawBlock>);

impl PrivacyGuard {
    /// The protected form of `message`, or `None` when the policy leaves it unchanged.
    pub(in crate::agent::loop_agent) fn protected_message(
        &self,
        middleware: &ResolvedMiddleware,
        message: &OrnoChatMessage,
    ) -> Result<Option<OrnoChatMessage>, AgentError> {
        let content = |text: &str| self.protected_text(middleware, text, Boundary::Content);
        Ok(match message {
            OrnoChatMessage::User {
                content: text,
                images,
            } => {
                Self::refuse_images(images)?;
                content(text)?.map(|content| OrnoChatMessage::User {
                    content,
                    images: images.clone(),
                })
            },
            OrnoChatMessage::Assistant {
                content: text,
                reasoning,
                raw,
            } => self
                .protected_turn(middleware, (text, reasoning, raw))?
                .map(|(content, reasoning, raw)| OrnoChatMessage::Assistant {
                    content,
                    reasoning,
                    raw,
                }),
            OrnoChatMessage::ToolResult {
                call_id,
                content: text,
                images,
            } => {
                Self::refuse_images(images)?;
                self.protected_text(middleware, call_id, Boundary::Identity)?;
                content(text)?.map(|content| OrnoChatMessage::ToolResult {
                    call_id: call_id.clone(),
                    content,
                    images: images.clone(),
                })
            },
            OrnoChatMessage::ToolCalls {
                calls,
                content: text,
                reasoning,
                raw,
            } => {
                let turn = self.protected_turn(middleware, (text, reasoning, raw))?;
                let calls_out = self.protected_calls(middleware, calls)?;
                (turn.is_some() || calls_out.is_some()).then(|| {
                    let (content, reasoning, raw) =
                        turn.unwrap_or_else(|| (text.clone(), reasoning.clone(), raw.clone()));
                    OrnoChatMessage::ToolCalls {
                        calls: calls_out.unwrap_or_else(|| calls.clone()),
                        content,
                        reasoning,
                        raw,
                    }
                })
            },
        })
    }

    /// Protects assistant text and raw blocks, keeping its reasoning verbatim.
    fn protected_turn(
        &self,
        middleware: &ResolvedMiddleware,
        (text, reasoning, raw): (&String, &Vec<ReasoningPart>, &Vec<RawBlock>),
    ) -> Result<Option<AssistantParts>, AgentError> {
        let text_out = self.protected_text(middleware, text, Boundary::Content)?;
        let raw_out = self.protected_raw_blocks(middleware, raw)?;
        Ok((text_out.is_some() || raw_out.is_some()).then(|| {
            (
                text_out.unwrap_or_else(|| text.clone()),
                reasoning.clone(),
                raw_out.unwrap_or_else(|| raw.clone()),
            )
        }))
    }

    /// Call names and ids are identities; only arguments can be rewritten.
    fn protected_calls(
        &self,
        middleware: &ResolvedMiddleware,
        calls: &[OrnoChatToolCall],
    ) -> Result<Option<Vec<OrnoChatToolCall>>, AgentError> {
        let mut rewritten: Option<Vec<OrnoChatToolCall>> = None;
        for (index, call) in calls.iter().enumerate() {
            for text in [&call.call_id, &call.fn_name] {
                self.protected_text(middleware, text, Boundary::Identity)?;
            }
            if let Some(arguments) =
                self.protected_json(middleware, &call.fn_arguments, Boundary::Content)?
            {
                rewritten.get_or_insert_with(|| calls.to_vec())[index].fn_arguments = arguments;
            }
        }
        Ok(rewritten)
    }

    /// Images cannot be scanned for PII, so a request carrying any is blocked
    /// as a payload type the policy cannot inspect.
    fn refuse_images(images: &[ImagePart]) -> Result<(), AgentError> {
        if images.is_empty() {
            return Ok(());
        }
        Self::check_privacy_decision(Decision {
            disposition: Disposition::Blocked(BlockReason::RequiredType),
            rules: Vec::new(),
        })?;
        Ok(())
    }

    /// Scans a raw block's readable strings under `raw_block`, opaque keys skipped at any depth,
    /// and writes redactions back in place; non-object data is scanned whole.
    pub(super) fn protect_raw_blocks(
        &self,
        middleware: &ResolvedMiddleware,
        raw: &mut Vec<RawBlock>,
    ) -> Result<(), AgentError> {
        if let Some(protected) = self.protected_raw_blocks(middleware, raw)? {
            *raw = protected;
        }
        Ok(())
    }

    /// The blocks with redactions written in, or `None` when no block changed.
    fn protected_raw_blocks(
        &self,
        middleware: &ResolvedMiddleware,
        raw: &[RawBlock],
    ) -> Result<Option<Vec<RawBlock>>, AgentError> {
        let mut rewritten: Option<Vec<RawBlock>> = None;
        for (index, block) in raw.iter().enumerate() {
            let Some(projection) = turns::raw_block_text(&block.data) else {
                continue;
            };
            if let Some(projection) =
                self.protected_json(middleware, &projection, Boundary::Content)?
            {
                let blocks = rewritten.get_or_insert_with(|| raw.to_vec());
                turns::write_raw_block_text(&mut blocks[index].data, projection);
            }
        }
        Ok(rewritten)
    }
}
