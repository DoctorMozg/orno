//! Retry, timeout and deadline plumbing shared by `complete` and `stream`.

use std::future::Future;
use std::time::{Duration, Instant};

use crate::error::LlmError;
use crate::llm::LlmRequest;
use crate::pipeline::RetryPolicy;

use super::convert::retry_after;

/// Ceiling on one non-streamed attempt and on a stream's connect plus first event.
/// Reasoning models can think for minutes before the first byte, so this is
/// generous; it exists to cut a connection that hangs forever, not to bound normal latency.
pub(super) const LLM_REQUEST_TIMEOUT: Duration = Duration::from_mins(5);

/// Wait out the backoff after failed attempt number `attempt` (1-based) when
/// `req` allows another one: `Ok` once the wait is over, or `err` back when no
/// attempts are left, the failure is not `transient`, or the wait would reach
/// `req.deadline`. The error is dropped before the wait, not held across it.
pub(super) async fn backoff(
    req: &LlmRequest,
    attempt: u32,
    err: genai::Error,
    transient: bool,
) -> Result<(), genai::Error> {
    if attempt >= req.retry.max_attempts || !transient {
        return Err(err);
    }
    let status = err.status().map(|status| status.as_u16());
    let delay = retry_delay(&req.retry, attempt, retry_after(&err));
    if retry_wait_reaches_deadline(req, delay, status) {
        return Err(err);
    }
    drop(err);
    tracing::warn!(
        llm.provider = %req.provider,
        llm.model = %req.model,
        attempt,
        max_attempts = req.retry.max_attempts,
        delay_ms = u64::try_from(delay.as_millis()).unwrap_or(u64::MAX),
        http.status_code = status,
        "LLM transient error; retrying after backoff",
    );
    tokio::time::sleep(delay).await;
    Ok(())
}

/// Wait after failed attempt number `attempt` (1-based): the provider's
/// `retry-after` when it sent one, else the base delay doubled per earlier
/// retry and jittered. Either way at most `max_delay_ms`.
fn retry_delay(policy: &RetryPolicy, attempt: u32, retry_after: Option<Duration>) -> Duration {
    let cap = Duration::from_millis(policy.max_delay_ms);
    if let Some(wait) = retry_after {
        return wait.min(cap);
    }
    let doubling = 1u64
        .checked_shl(attempt.saturating_sub(1))
        .unwrap_or(u64::MAX);
    let nominal = policy
        .base_delay_ms
        .saturating_mul(doubling)
        .min(policy.max_delay_ms);
    #[expect(
        clippy::cast_possible_truncation,
        reason = "the low 64 random bits are the intended jitter source"
    )]
    let random = ulid::Ulid::generate().random() as u64;
    Duration::from_millis(jittered_delay_ms(nominal, random))
}

/// Whether waiting `delay` would reach `req.deadline`, leaving no time for the retry.
/// The caller then returns the attempt's error instead of a timeout that hides it.
fn retry_wait_reaches_deadline(req: &LlmRequest, delay: Duration, status: Option<u16>) -> bool {
    let Some(deadline) = req.deadline else {
        return false;
    };
    let remaining = deadline.saturating_duration_since(Instant::now());
    if remaining > delay {
        return false;
    }
    tracing::warn!(
        llm.provider = %req.provider,
        llm.model = %req.model,
        delay_ms = u64::try_from(delay.as_millis()).unwrap_or(u64::MAX),
        remaining_ms = u64::try_from(remaining.as_millis()).unwrap_or(u64::MAX),
        http.status_code = status,
        "LLM retry wait would reach the deadline; returning the provider error",
    );
    true
}

/// Spread a nominal backoff `base_ms` over `[base_ms/2, base_ms]` using
/// `random` as the entropy source.
pub(super) fn jittered_delay_ms(base_ms: u64, random: u64) -> u64 {
    let half = base_ms / 2;
    half + random % (half + 1)
}

/// Await `call`, turning a miss of `limit` into a transport failure.
pub(super) async fn within<T>(
    limit: Duration,
    call: impl Future<Output = T>,
) -> Result<T, LlmError> {
    tokio::time::timeout(limit, call).await.map_err(|_| {
        tracing::warn!(timeout_secs = limit.as_secs(), "LLM request timed out");
        LlmError::Transport(Box::new(std::io::Error::new(
            std::io::ErrorKind::TimedOut,
            format!("no response within {}s", limit.as_secs()),
        )))
    })
}
