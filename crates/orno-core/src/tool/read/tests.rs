mod basics;
mod credential_pages;
mod jail;
mod paging;
mod protected_paging;

use std::fmt::Write as _;

use super::render::render_credentials;
use super::*;
use crate::error::RecoverableKind;
use crate::middleware::privacy;
use crate::pipeline::Root;
use crate::test_support::scoped_dispatch::scoped_dispatch;
use serde_json::json;

fn read_privacy_for(pattern: &str) -> crate::middleware::ResolvedMiddleware {
    let config: crate::middleware::MiddlewareConfig = serde_json::from_value(json!({
        "pii": {"recognizers": [{
            "id": "read_fixture",
            "kind": "regex",
            "pattern": pattern,
            "action": "redact"
        }]}
    }))
    .unwrap();
    config.resolve(None)
}

fn read_redactor_for(value: &str) -> crate::events::Redactor {
    crate::events::Redactor::new(&std::collections::BTreeMap::from([(
        "SYNTHETIC_VALUE".to_owned(),
        value.to_owned(),
    )]))
}

async fn protected_read_page(
    invocation: ToolInvocation<'_>,
    offset: u64,
    limit: u64,
) -> Result<String, ToolError> {
    ReadHandler
        .invoke(
            invocation,
            json!({ "path": "ordinary.txt", "offset": offset, "limit": limit }),
        )
        .await
}
