//! Tunables of a script run.

use crate::node::DEFAULT_MAX_NODE_OUTPUT_BYTES;
use crate::util::DEFAULT_MAX_OUTPUT_BYTES;

/// Default for [`RunnerConfig::max_parallel_calls`]: enough to fan out a
/// handful of lenses without opening a flood of provider connections.
pub const DEFAULT_MAX_PARALLEL_CALLS: usize = 4;

/// Tunables for a run, held by `ScriptRunner` and consulted at every call.
#[derive(Debug, Clone)]
pub struct RunnerConfig {
    /// Cap on diagnostic excerpts in failure logs and event-stream excerpt
    /// fields (`LlmRequestStarted.prompt_excerpt`, `McpToolCallSent.input_excerpt`,
    /// etc.). Default 2 KB, small because excerpts are meant to fit in a log
    /// line.
    pub max_output_bytes: usize,
    /// Cap on a command's captured `stdout` or `stderr`, per stream. The
    /// shell executor streams its child's pipes and stops appending once a
    /// stream reaches this cap, then keeps draining so the child does not
    /// block on a full pipe. A truncated stream emits an
    /// [`crate::events::Event::NodeOutputTruncated`] envelope with the total
    /// byte count. Default 8 MiB.
    pub max_node_output_bytes: usize,
    /// Most host calls in flight at once; the rest queue in call order.
    pub max_parallel_calls: usize,
}

impl Default for RunnerConfig {
    fn default() -> Self {
        Self {
            max_output_bytes: DEFAULT_MAX_OUTPUT_BYTES,
            max_node_output_bytes: DEFAULT_MAX_NODE_OUTPUT_BYTES,
            max_parallel_calls: DEFAULT_MAX_PARALLEL_CALLS,
        }
    }
}
