//! Outbound destination identity checks for LLM transports.

use reqwest::Url;

use crate::error::AgentError;
use crate::events::Redactor;
use crate::privacy::{self, PiiSettings};
use crate::vocab::{BlockReason, Boundary, Decision, Disposition, Payload};

/// What a transport may reach for one call: destination identity checks
/// (scheme, userinfo, host and the privacy policy's identity rules) and
/// whether an unprepared capability probe may run.
#[derive(Debug, Clone, Default)]
pub struct DestinationPolicy {
    pii: Option<PiiSettings>,
}

impl DestinationPolicy {
    /// No privacy rules: every well-formed http(s) destination passes and unprepared probes may run.
    #[must_use]
    pub fn unrestricted() -> Self {
        Self::default()
    }

    pub(crate) fn from_pii(pii: Option<PiiSettings>) -> Self {
        Self { pii }
    }

    /// Whether a transport may probe an endpoint it did not prepare through `prepare_protected`.
    #[must_use]
    pub fn allows_unprepared_probe(&self) -> bool {
        self.pii.is_none()
    }

    /// Refuse a destination that is not http(s), carries userinfo, has no host,
    /// or whose URL or host the privacy policy blocks.
    ///
    /// # Errors
    ///
    /// Returns [`AgentError::PrivacyBlocked`], with [`BlockReason::Malformed`]
    /// for a shape problem.
    pub fn check_destination(&self, url: &str) -> Result<(), AgentError> {
        let url = Url::parse(url).map_err(|_| malformed_destination())?;
        self.check_url(&url, None)
    }

    /// [`Self::check_destination`] for a parsed URL, with `secrets` scrubbed
    /// before the identity check so a URL carrying one is refused.
    pub(crate) fn check_url(
        &self,
        url: &Url,
        secrets: Option<&Redactor>,
    ) -> Result<(), AgentError> {
        check_url_shape(url)?;
        let host = url.host_str().ok_or_else(malformed_destination)?;
        self.check(Payload::Text(&mut url.to_string()), secrets)?;
        self.check(Payload::Text(&mut host.to_owned()), secrets)
    }

    /// Run `payload` through the privacy identity boundary.
    pub(crate) fn check(
        &self,
        payload: Payload<'_>,
        secrets: Option<&Redactor>,
    ) -> Result<(), AgentError> {
        let decision = privacy::apply_pii(payload, Boundary::Identity, self.pii.as_ref(), secrets);
        if let Disposition::Blocked(reason) = decision.disposition {
            tracing::warn!(privacy.reason = ?reason, privacy.rule_count = decision.rules.len(), "privacy policy blocked provider destination");
            return Err(AgentError::PrivacyBlocked { decision });
        }
        Ok(())
    }
}

/// Refuse a URL that is not http(s), carries userinfo or has no host.
pub(crate) fn check_url_shape(url: &Url) -> Result<(), AgentError> {
    if !matches!(url.scheme(), "http" | "https")
        || !url.username().is_empty()
        || url.password().is_some()
        || url.host_str().is_none_or(str::is_empty)
    {
        return Err(malformed_destination());
    }
    Ok(())
}

/// The refusal of a destination that cannot be safely checked.
pub(crate) fn malformed_destination() -> AgentError {
    tracing::warn!("provider destination could not be safely prepared");
    AgentError::PrivacyBlocked {
        decision: Decision {
            disposition: Disposition::Blocked(BlockReason::Malformed),
            rules: Vec::new(),
        },
    }
}
