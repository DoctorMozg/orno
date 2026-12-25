//! Outbound-network guard shared by the agent policy gate and the
//! `WebFetch` redirect loop: IP classification, domain matching and the
//! DNS resolution path.

use std::fmt::Debug;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use reqwest::dns::{Addrs, Name, Resolve, Resolving};

/// Whether an outbound request must never reach `ip`. Delegates to the
/// per-family predicates so callers holding an `IpAddr` need no `match`.
#[must_use]
pub fn is_blocked_ip(ip: IpAddr) -> bool {
    match ip {
        IpAddr::V4(v4) => is_blocked_ipv4(v4),
        IpAddr::V6(v6) => is_blocked_ipv6(v6),
    }
}

/// Blocks every `IPv4` range that is not a routable public unicast
/// address: `0.0.0.0/8`, loopback, RFC 1918, link-local (cloud metadata
/// `169.254.169.254`), CGNAT `100.64.0.0/10`, `192.0.0.0/24`,
/// documentation, benchmarking `198.18.0.0/15`, multicast and the
/// reserved `240.0.0.0/4` block (which includes broadcast).
#[must_use]
pub fn is_blocked_ipv4(v4: Ipv4Addr) -> bool {
    let [a, b, c, _] = v4.octets();
    a == 0
        || v4.is_loopback()
        || v4.is_private()
        || v4.is_link_local()
        || (a == 100 && (b & 0xc0) == 64)
        || (a == 192 && b == 0 && c == 0)
        || v4.is_documentation()
        || (a == 198 && (b & 0xfe) == 18)
        || v4.is_multicast()
        || a >= 240
}

/// Blocks every `IPv6` address that is non-public or that embeds a
/// blocked `IPv4` address: unspecified, loopback, multicast, link-local,
/// unique-local, documentation, NAT64 (`64:ff9b::/96`, `64:ff9b:1::/48`)
/// and IPv4-mapped, IPv4-compatible, 6to4 and Teredo forms. Also covers
/// discard-only, benchmarking and deprecated site-local addresses.
#[must_use]
pub fn is_blocked_ipv6(v6: Ipv6Addr) -> bool {
    let s = v6.segments();
    let embedded_v4 =
        |hi: u16, lo: u16| is_blocked_ipv4(Ipv4Addr::from((u32::from(hi) << 16) | u32::from(lo)));
    v6.is_unspecified()
        || v6.is_loopback()
        || v6.is_multicast()
        || (s[0] & 0xffc0) == 0xfe80
        || (s[0] & 0xfe00) == 0xfc00
        // 2001:db8::/32 documentation.
        || (s[0] == 0x2001 && s[1] == 0x0db8)
        // 64:ff9b::/96 and 64:ff9b:1::/48 translate onto arbitrary v4 hosts.
        || (s[0] == 0x64 && s[1] == 0xff9b && (s[2] == 0 || s[2] == 1))
        || v6.to_ipv4_mapped().is_some()
        || s[..4] == [0x100, 0, 0, 0] // 100::/64 discard-only.
        || s[..3] == [0x2001, 2, 0] // 2001:2::/48 benchmarking.
        || (s[0] & 0xffc0) == 0xfec0 // fec0::/10 deprecated site-local.
        || (s[0] == 0x3fff && s[1] & 0xf000 == 0) // 3fff::/20 documentation.
        || v6.to_ipv4().is_some_and(is_blocked_ipv4)
        // 6to4 2002::/16 carries the v4 address in bits 16..48.
        || (s[0] == 0x2002 && embedded_v4(s[1], s[2]))
        // Teredo 2001::/32: server v4 in the clear, client v4 bit-inverted.
        || (s[0] == 0x2001 && s[1] == 0 && (embedded_v4(s[2], s[3]) || embedded_v4(!s[6], !s[7])))
}

/// The IP address a URL's host literally spells, if any. Uses
/// `Url::domain` to tell names from IPs because `host_str` keeps the
/// brackets around an `IPv6` literal and would not parse.
#[must_use]
pub fn literal_ip(url: &reqwest::Url) -> Option<IpAddr> {
    if url.domain().is_some() {
        return None;
    }
    url.host_str()?.trim_matches(['[', ']']).parse().ok()
}

/// Whether `host` equals `domain` or is a subdomain of it, ignoring
/// ASCII case and one trailing root dot on either side. Matching is on a
/// label boundary, so `notevil.com` does not match `evil.com`.
#[must_use]
pub fn host_matches_domain(host: &str, domain: &str) -> bool {
    let host = host.trim_end_matches('.');
    let domain = domain.trim_end_matches('.');
    if host.eq_ignore_ascii_case(domain) {
        return true;
    }
    host.len() > domain.len()
        && host.as_bytes()[host.len() - domain.len() - 1] == b'.'
        && host
            .get(host.len() - domain.len()..)
            .is_some_and(|tail| tail.eq_ignore_ascii_case(domain))
}

/// Verdict of [`DomainRules::check`] for one host.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum DomainVerdict {
    /// No allowlist is configured and the host is not blocked.
    Unrestricted,
    /// The host matched an entry of a non-empty allowlist.
    Allowlisted,
    /// The host matches `blocked_domains`.
    Blocked,
    /// An allowlist exists and the host matches none of it.
    NotAllowed,
}

/// Borrowed allow/block domain lists of the calling agent's policy.
/// `blocked` always wins over `allowed`; an empty `allowed` list means
/// no restriction.
#[derive(Debug, Clone, Copy, Default)]
pub struct DomainRules<'a> {
    /// Allowlist; empty means every non-blocked host is permitted.
    pub allowed: &'a [String],
    /// Blocklist, matched on subdomains too.
    pub blocked: &'a [String],
}

impl DomainRules<'_> {
    /// Classify `host` against both lists.
    #[must_use]
    pub fn check(&self, host: &str) -> DomainVerdict {
        if self.blocked.iter().any(|d| host_matches_domain(host, d)) {
            DomainVerdict::Blocked
        } else if self.allowed.is_empty() {
            DomainVerdict::Unrestricted
        } else if self.allowed.iter().any(|d| host_matches_domain(host, d)) {
            DomainVerdict::Allowlisted
        } else {
            DomainVerdict::NotAllowed
        }
    }
}

/// Upper bound on one DNS lookup. The blocking resolver thread cannot be
/// cancelled, but the caller stops waiting on it.
const DNS_TIMEOUT: Duration = Duration::from_secs(5);

/// Name-to-address lookup, abstracted so tests can map hostnames to a
/// local server without real DNS.
#[async_trait]
pub trait HostResolver: Send + Sync + Debug {
    /// Resolve `host` to all of its A/AAAA records.
    async fn resolve(&self, host: &str) -> std::io::Result<Vec<IpAddr>>;
}

/// Resolver backed by the operating system, run on a blocking thread
/// because `tokio/net` is not enabled.
#[derive(Debug, Clone, Copy, Default)]
pub struct SystemResolver;

impl SystemResolver {
    fn resolve_with(
        host: &str,
        lookup: impl FnOnce(&str) -> std::io::Result<Vec<IpAddr>>,
    ) -> std::io::Result<Vec<IpAddr>> {
        let literal = host
            .strip_prefix('[')
            .and_then(|host| host.strip_suffix(']'))
            .unwrap_or(host);
        if let Ok(ip) = literal.parse::<IpAddr>() {
            return Ok(vec![ip]);
        }
        lookup(host)
    }
}

#[async_trait]
impl HostResolver for SystemResolver {
    async fn resolve(&self, host: &str) -> std::io::Result<Vec<IpAddr>> {
        use std::net::ToSocketAddrs;
        let host = host.to_owned();
        let join = tokio::task::spawn_blocking(move || {
            Self::resolve_with(&host, |host| {
                (host, 0)
                    .to_socket_addrs()
                    .map(|addrs| addrs.map(|sa| sa.ip()).collect())
            })
        });
        match tokio::time::timeout(DNS_TIMEOUT, join).await {
            Ok(Ok(res)) => res,
            Ok(Err(join_err)) => Err(std::io::Error::other(join_err)),
            Err(_elapsed) => Err(std::io::Error::new(
                std::io::ErrorKind::TimedOut,
                format!("DNS resolution timed out after {DNS_TIMEOUT:?}"),
            )),
        }
    }
}

/// Find the first blocked address without reordering the DNS answers.
pub(crate) fn first_blocked_ip(addrs: &[IpAddr], is_blocked: fn(IpAddr) -> bool) -> Option<IpAddr> {
    addrs.iter().copied().find(|ip| is_blocked(*ip))
}

/// Connect-time DNS hook that accepts a hostname only if every answer is permitted.
#[derive(Debug, Clone)]
pub struct GuardedDns {
    inner: Arc<dyn HostResolver>,
    is_blocked: fn(IpAddr) -> bool,
}

impl GuardedDns {
    /// Guard `inner` with the standard block list.
    #[must_use]
    pub fn new(inner: Arc<dyn HostResolver>) -> Self {
        Self {
            inner,
            is_blocked: is_blocked_ip,
        }
    }

    /// Guard `inner` with a custom predicate; lets tests dial loopback.
    #[cfg(test)]
    pub(crate) fn with_filter(
        inner: Arc<dyn HostResolver>,
        is_blocked: fn(IpAddr) -> bool,
    ) -> Self {
        Self { inner, is_blocked }
    }
}

/// Connect-time refusal of a host with a resolved address that is
/// blocked; `WebFetch` finds it in the error chain to report a denial.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("host `{host}` resolved to blocked IP `{ip}`")]
pub struct BlockedResolution {
    /// The hostname that was looked up.
    pub host: String,
    /// The first blocked address the lookup returned.
    pub ip: IpAddr,
}

impl Resolve for GuardedDns {
    fn resolve(&self, name: Name) -> Resolving {
        let inner = Arc::clone(&self.inner);
        let is_blocked = self.is_blocked;
        Box::pin(async move {
            let host = name.as_str();
            let addrs = inner.resolve(host).await?;
            if let Some(ip) = first_blocked_ip(&addrs, is_blocked) {
                tracing::warn!(net.outcome = "blocked_address", "DNS answer denied");
                return Err(BlockedResolution {
                    host: host.to_string(),
                    ip,
                }
                .into());
            }
            if addrs.is_empty() {
                tracing::warn!(
                    net.outcome = "no_addresses",
                    "resolver returned no addresses"
                );
                return Err(std::io::Error::other(format!(
                    "host `{host}` resolved to no addresses"
                ))
                .into());
            }
            let permitted = addrs.into_iter().map(|ip| SocketAddr::new(ip, 0));
            Ok(Box::new(permitted) as Addrs)
        })
    }
}

#[cfg(test)]
mod tests;
