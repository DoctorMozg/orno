//! Redirect target resolution, bounded response streaming, and transport failure mapping.

use crate::error::ToolError;
use crate::events::ToolDenialCode;
use crate::util::child_guard::utf8_safe_len;

use super::super::net_guard::BlockedResolution;
use super::super::request_timed_out;
use super::RequestDeadline;

// Response bodies above this cap are truncated before being returned to
// the agent. Keeps a runaway page from blowing out the LLM context
// window on the next turn.
pub(super) const MAX_BODY_BYTES: usize = 1_048_576;

pub(super) fn redirect_target(
    current_url: &reqwest::Url,
    response: &reqwest::Response,
) -> Result<reqwest::Url, ToolError> {
    let location = response
        .headers()
        .get(reqwest::header::LOCATION)
        .and_then(|v| v.to_str().ok())
        .ok_or_else(|| ToolError::Invocation {
            name: "WebFetch".to_string(),
            source: Box::new(std::io::Error::other(
                "redirect response missing Location header",
            )),
        })?
        .to_string();

    current_url
        .join(&location)
        .map_err(|e| ToolError::Invocation {
            name: "WebFetch".to_string(),
            source: Box::new(std::io::Error::other(format!(
                "invalid redirect Location header: {e}"
            ))),
        })
}

pub(super) async fn read_response(
    mut response: reqwest::Response,
    deadline: RequestDeadline,
) -> Result<String, ToolError> {
    let status = response.status().as_u16();
    let content_type = response
        .headers()
        .get("content-type")
        .and_then(|v| v.to_str().ok())
        .unwrap_or("unknown")
        .to_string();

    // Stream the capped prefix and inspect only enough overflow to classify a cut-off scalar.
    let mut buf = Vec::with_capacity(MAX_BODY_BYTES.min(65_536));
    let mut truncated = false;
    while let Some(chunk) = deadline
        .wait(response.chunk())
        .await
        .map_err(|_| request_timed_out("WebFetch"))?
        .map_err(request_failure)?
    {
        let take = chunk.len().min(MAX_BODY_BYTES - buf.len());
        buf.extend_from_slice(&chunk[..take]);
        if take < chunk.len() {
            truncated = true;
            drop_valid_cutoff_scalar(&mut response, &mut buf, &chunk[take..], deadline).await;
            break;
        }
    }
    let body = String::from_utf8_lossy(&buf);

    let mut out = format!("status: {status}\ncontent-type: {content_type}\n\n{body}");
    if truncated {
        out.push_str("\n[truncated at 1 MiB]");
    }
    Ok(out)
}

async fn drop_valid_cutoff_scalar(
    response: &mut reqwest::Response,
    buf: &mut Vec<u8>,
    overflow: &[u8],
    deadline: RequestDeadline,
) {
    let cut = utf8_safe_len(buf);
    let suffix = &buf[cut..];
    if !std::str::from_utf8(suffix).is_err_and(|error| error.error_len().is_none()) {
        return;
    }

    let mut scalar = Vec::with_capacity(4);
    scalar.extend_from_slice(suffix);
    let mut remaining = overflow;
    let mut next_chunk;
    loop {
        for &byte in remaining {
            scalar.push(byte);
            match std::str::from_utf8(&scalar) {
                Ok(_) => {
                    buf.truncate(cut);
                    return;
                },
                Err(error) if error.error_len().is_some() => return,
                Err(_) => {},
            }
        }
        // The captured prefix is usable even if optional lookahead fails.
        let Ok(Ok(Some(chunk))) = deadline.wait(response.chunk()).await else {
            return;
        };
        next_chunk = chunk;
        remaining = &next_chunk;
    }
}

/// A request timeout is something the model can retry with a longer
/// `timeout_secs`; a connect-time DNS refusal is a policy denial, and
/// every other transport failure stays terminal.
pub(super) fn request_failure(err: reqwest::Error) -> ToolError {
    if err.is_timeout() {
        return request_timed_out("WebFetch");
    }
    let blocked = std::iter::successors(std::error::Error::source(&err), |e| e.source())
        .find_map(|e| e.downcast_ref::<BlockedResolution>());
    if let Some(blocked) = blocked {
        return ToolError::Denied {
            code: ToolDenialCode::BlockedAddress,
            reason: blocked.to_string(),
        };
    }
    ToolError::Invocation {
        name: "WebFetch".to_string(),
        source: Box::new(err.without_url()),
    }
}
