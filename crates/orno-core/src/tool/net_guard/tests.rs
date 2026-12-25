use super::*;
use rstest::rstest;

#[rstest]
#[case("0.0.0.0")]
#[case("0.1.2.3")]
#[case("127.0.0.1")]
#[case("127.255.255.254")]
#[case("10.0.0.1")]
#[case("172.31.255.255")]
#[case("192.168.0.1")]
#[case("100.64.0.1")]
#[case("100.127.255.255")]
#[case("169.254.169.254")]
#[case("192.0.0.1")]
#[case("192.0.2.1")]
#[case("198.51.100.1")]
#[case("203.0.113.1")]
#[case("198.18.0.1")]
#[case("198.19.255.255")]
#[case("224.0.0.1")]
#[case("239.255.255.255")]
#[case("240.0.0.1")]
#[case("255.255.255.255")]
#[case("::")]
#[case("::1")]
#[case("fe80::1")]
#[case("fd00::1")]
#[case("ff02::1")]
#[case("2001:db8::1")]
#[case("64:ff9b::7f00:1")]
#[case("64:ff9b::808:808")]
#[case("64:ff9b:1::1")]
#[case("::ffff:127.0.0.1")]
#[case("::ffff:192.168.1.1")]
#[case("2002:7f00:1::")]
#[case("2002:a9fe:a9fe::1")]
#[case("2001:0:7f00:1::1")]
#[case("2001:0:4136:e378:8000:63bf:80ff:fffe")]
fn blocked_addresses(#[case] ip: &str) {
    let ip: IpAddr = ip.parse().expect("test literal must parse");
    assert!(is_blocked_ip(ip), "{ip} must be blocked");
}

#[rstest]
#[case("8.8.8.8")]
#[case("1.1.1.1")]
#[case("93.184.216.34")]
#[case("100.63.255.255")]
#[case("100.128.0.1")]
#[case("198.17.255.255")]
#[case("198.20.0.1")]
#[case("223.255.255.255")]
#[case("2001:4860:4860::8888")]
#[case("2606:4700:4700::1111")]
#[case("2002:808:808::1")]
#[case("2001:0:808:808::f7f7:f7f7")]
fn public_addresses(#[case] ip: &str) {
    let ip: IpAddr = ip.parse().expect("test literal must parse");
    assert!(!is_blocked_ip(ip), "{ip} must stay reachable");
}

#[rstest]
#[case("http://[::1]/", Some("::1"))]
#[case("http://127.0.0.1:8080/", Some("127.0.0.1"))]
#[case("http://0x7f.1/", Some("127.0.0.1"))]
#[case("http://example.com/", None)]
fn literal_ip_reads_bracketed_and_numeric_hosts(#[case] url: &str, #[case] expected: Option<&str>) {
    let url = reqwest::Url::parse(url).expect("test URL must parse");
    assert_eq!(literal_ip(&url), expected.map(|s| s.parse().unwrap()));
}

#[rstest]
#[case("evil.com", true)]
#[case("evil.com.", true)]
#[case("EVIL.com", true)]
#[case("sub.Evil.COM.", true)]
#[case("a.b.evil.com", true)]
#[case("notevil.com", false)]
#[case("evil.com.au", false)]
#[case("com", false)]
fn domain_matching(#[case] host: &str, #[case] expected: bool) {
    assert_eq!(host_matches_domain(host, "evil.com"), expected, "{host}");
}

#[test]
fn blocklist_wins_over_allowlist() {
    let both = vec!["evil.com".to_string()];
    let rules = DomainRules {
        allowed: &both,
        blocked: &both,
    };
    assert_eq!(rules.check("evil.com"), DomainVerdict::Blocked);
}

#[test]
fn empty_allowlist_is_unrestricted_and_non_empty_one_confines() {
    let allowed = vec!["good.com".to_string()];
    assert_eq!(
        DomainRules::default().check("anything.test"),
        DomainVerdict::Unrestricted
    );
    let rules = DomainRules {
        allowed: &allowed,
        blocked: &[],
    };
    assert_eq!(rules.check("api.good.com"), DomainVerdict::Allowlisted);
    assert_eq!(rules.check("bad.com"), DomainVerdict::NotAllowed);
}

/// Answers every lookup with a fixed result.
#[derive(Debug)]
struct FixedResolver(Result<Vec<IpAddr>, std::io::ErrorKind>);

#[async_trait]
impl HostResolver for FixedResolver {
    async fn resolve(&self, host: &str) -> std::io::Result<Vec<IpAddr>> {
        self.0
            .clone()
            .map_err(|kind| std::io::Error::new(kind, host.to_string()))
    }
}

async fn guarded_lookup_error(
    resolver: FixedResolver,
    host: &str,
) -> Box<dyn std::error::Error + Send + Sync> {
    let dns = GuardedDns::new(Arc::new(resolver));
    let name: Name = host.parse().expect("test host must parse");
    let Err(err) = dns.resolve(name).await else {
        panic!("lookup of `{host}` must fail");
    };
    err
}

#[tokio::test]
async fn guarded_dns_reports_blocked_resolution_with_host_and_ip() {
    let loopback = IpAddr::from([127, 0, 0, 1]);
    let err = guarded_lookup_error(FixedResolver(Ok(vec![loopback])), "internal.test").await;
    let blocked = err
        .downcast_ref::<BlockedResolution>()
        .unwrap_or_else(|| panic!("expected BlockedResolution, got {err:?}"));
    assert_eq!(blocked.host, "internal.test");
    assert_eq!(blocked.ip, loopback);
}

#[tokio::test]
async fn guarded_dns_passes_inner_resolver_errors_through() {
    let err = guarded_lookup_error(
        FixedResolver(Err(std::io::ErrorKind::NotFound)),
        "missing.test",
    )
    .await;
    assert!(err.downcast_ref::<BlockedResolution>().is_none());
    let io = err
        .downcast_ref::<std::io::Error>()
        .unwrap_or_else(|| panic!("expected the resolver's io::Error, got {err:?}"));
    assert_eq!(io.kind(), std::io::ErrorKind::NotFound);
}

#[tokio::test]
async fn guarded_dns_reports_empty_answer_as_plain_lookup_failure() {
    let err = guarded_lookup_error(FixedResolver(Ok(vec![])), "empty.test").await;
    assert!(
        err.downcast_ref::<BlockedResolution>().is_none(),
        "an empty answer blocks nothing, got {err:?}"
    );
    assert_eq!(
        err.to_string(),
        "host `empty.test` resolved to no addresses"
    );
}

// U14 net guard regression tests begin
#[rstest]
#[case::blocked_first(&["127.0.0.1", "192.0.2.1", "1.1.1.1"])]
#[case::blocked_last(&["1.1.1.1", "2606:4700:4700::1111", "127.0.0.1"])]
#[tokio::test]
async fn u14_guarded_dns_denies_any_blocked_answer(#[case] answers: &[&str]) {
    let answers = answers.iter().map(|ip| ip.parse().unwrap()).collect();
    let error = guarded_lookup_error(FixedResolver(Ok(answers)), "answers.test").await;
    assert_eq!(
        error.downcast_ref::<BlockedResolution>(),
        Some(&BlockedResolution {
            host: "answers.test".into(),
            ip: "127.0.0.1".parse().unwrap(),
        })
    );
}

#[tokio::test]
async fn u14_guarded_dns_preserves_safe_answers_in_order() {
    let ips: Vec<IpAddr> = ["2606:4700:4700::1111", "1.1.1.1"]
        .into_iter()
        .map(|ip| ip.parse().unwrap())
        .collect();
    let dns = GuardedDns::new(Arc::new(FixedResolver(Ok(ips.clone()))));

    let answer = dns.resolve("answers.test".parse().unwrap()).await.unwrap();

    assert_eq!(
        answer.collect::<Vec<_>>(),
        ips.into_iter()
            .map(|ip| SocketAddr::new(ip, 0))
            .collect::<Vec<_>>()
    );
}

#[rstest]
#[case::mapped_start("::ffff:0:0", true)]
#[case::mapped_end("::ffff:ffff:ffff", true)]
#[case::mapped_public("::ffff:101:101", true)]
#[case::mapped_below("::fffe:ffff:ffff", false)]
#[case::mapped_above("::1:0:0:0", false)]
#[case::discard_start("100::", true)]
#[case::discard_end("100::ffff:ffff:ffff:ffff", true)]
#[case::discard_below("ff:ffff:ffff:ffff:ffff:ffff:ffff:ffff", false)]
#[case::discard_above("100:0:0:1::", false)]
#[case::benchmark_start("2001:2::", true)]
#[case::benchmark_end("2001:2:0:ffff:ffff:ffff:ffff:ffff", true)]
#[case::benchmark_below("2001:1:ffff:ffff:ffff:ffff:ffff:ffff", false)]
#[case::benchmark_above("2001:2:1::", false)]
#[case::site_local_start("fec0::", true)]
#[case::site_local_end("feff:ffff:ffff:ffff:ffff:ffff:ffff:ffff", true)]
#[case::site_local_below("febf:ffff:ffff:ffff:ffff:ffff:ffff:ffff", true)]
#[case::site_local_above("ff00::", true)]
#[case::documentation_start("3fff::", true)]
#[case::documentation_end("3fff:fff:ffff:ffff:ffff:ffff:ffff:ffff", true)]
#[case::documentation_below("3ffe:ffff:ffff:ffff:ffff:ffff:ffff:ffff", false)]
#[case::documentation_above("3fff:1000::", false)]
#[tokio::test]
async fn u14_guarded_dns_agrees_with_literal_boundaries(#[case] ip: &str, #[case] blocked: bool) {
    let url = reqwest::Url::parse(&format!("http://[{ip}]/")).unwrap();
    let ip: IpAddr = ip.parse().unwrap();
    assert_eq!(literal_ip(&url), Some(ip));
    let dns = GuardedDns::new(Arc::new(FixedResolver(Ok(vec![ip]))));
    let answer = dns.resolve("boundary.test".parse().unwrap()).await;
    if blocked {
        let Err(error) = answer else {
            panic!("{ip} must be blocked");
        };
        assert_eq!(error.downcast_ref::<BlockedResolution>().unwrap().ip, ip);
    } else {
        assert_eq!(
            answer.unwrap().collect::<Vec<_>>(),
            [SocketAddr::new(ip, 0)]
        );
    }
    assert_eq!(is_blocked_ip(ip), blocked, "{ip}");
}
// U14 literal resolver seam tests begin
#[rstest]
#[case::bare_ipv6("2001:db8::1", "2001:db8::1")]
#[case::bracketed_ipv6("[2001:db8::1]", "2001:db8::1")]
#[case::bare_ipv4("192.0.2.1", "192.0.2.1")]
fn u14_system_resolver_parses_literals_before_lookup(#[case] host: &str, #[case] ip: &str) {
    let expected: IpAddr = ip.parse().unwrap();
    let result = SystemResolver::resolve_with(host, |_| {
        panic!("the hostname lookup must not receive an IP literal");
    });
    assert_eq!(result.unwrap(), [expected]);
}

#[test]
fn u14_system_resolver_delegates_hostnames() {
    let expected = IpAddr::from([192, 0, 2, 1]);
    let result = SystemResolver::resolve_with("answers.test", |host| {
        assert_eq!(host, "answers.test");
        Ok(vec![expected])
    });
    assert_eq!(result.unwrap(), [expected]);
}
// U14 literal resolver seam tests end
// U14 net guard regression tests end
