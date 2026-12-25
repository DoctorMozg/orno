use std::sync::Mutex;

use async_trait::async_trait;

use crate::agent::loop_agent::{HookAbort, HookContext, LoopHooks};
use crate::llm::{OrnoChatMessage, OrnoChatToolCall};

/// Keeps the call id and the result of every `after_result` call.
#[derive(Default)]
pub(crate) struct ResultLog(Mutex<Vec<(String, OrnoChatMessage)>>);

impl ResultLog {
    pub(crate) fn results(&self) -> Vec<OrnoChatMessage> {
        self.entries()
            .into_iter()
            .map(|(_, result)| result)
            .collect()
    }

    pub(crate) fn call_ids(&self) -> Vec<String> {
        self.entries().into_iter().map(|(id, _)| id).collect()
    }

    fn entries(&self) -> Vec<(String, OrnoChatMessage)> {
        self.0.lock().expect("ResultLog mutex poisoned").clone()
    }
}

#[async_trait]
impl LoopHooks for ResultLog {
    async fn after_result(
        &self,
        _ctx: &HookContext<'_>,
        call: &OrnoChatToolCall,
        result: &OrnoChatMessage,
    ) -> Result<(), HookAbort> {
        self.0
            .lock()
            .expect("ResultLog mutex poisoned")
            .push((call.call_id.clone(), result.clone()));
        Ok(())
    }
}
