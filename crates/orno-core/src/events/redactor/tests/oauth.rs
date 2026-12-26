//! Bearer tokens registered while a run is going.

use super::*;

#[test]
fn oauth_capacity_preserves_live_tokens_static_patterns_and_open_delta() {
    let static_token = "fixture-static-credential";
    let redactor = Arc::new(redactor_with(&[("static", static_token)]));
    let static_lease = redactor
        .register_oauth(static_token)
        .expect("an OAuth credential can overlap a static value");
    drop(static_lease);
    let mut live = Vec::new();
    let rejected = (0..256).find_map(|index| {
        let token = format!("test-credential-{index:06}-oauth");
        if let Some(lease) = redactor.register_oauth(&token) {
            live.push((token, lease));
            None
        } else {
            Some(token)
        }
    });
    let rejected = rejected.expect("a finite set of live registrations fills the redactor");
    assert_eq!(
        redactor.redact(&rejected),
        rejected,
        "a refused token is not registered"
    );
    assert!(!live.is_empty(), "there is room for live OAuth credentials");
    for (token, _) in &live {
        assert_eq!(redactor.redact(token), "***");
    }

    let (old, released) = live.pop().expect("a live OAuth registration");
    let (prefix, suffix) = old.split_at(old.len() / 2);
    let mut stream = DeltaRedactor::new(Arc::clone(&redactor));
    let mut output = stream.push(&format!("before {prefix}"));
    drop(released);
    let rotation = redactor.register_oauth(&rejected);
    output.push_str(&stream.push(&format!("{suffix} after")));
    output.push_str(&stream.finish());
    assert_eq!(output, "before *** after");
    drop(stream);
    drop(rotation);

    for index in 0..256 {
        let token = format!("rotated-credential-{index:06}-oauth");
        let lease = redactor
            .register_oauth(&token)
            .expect("retired slots can be reused");
        assert_eq!(redactor.redact(&token), "***");
        drop(lease);
    }
    for (token, _) in &live {
        assert_eq!(redactor.redact(token), "***");
    }
    assert_eq!(redactor.redact(static_token), "***");
}

#[test]
fn oauth_reuses_live_and_retired_bearers_at_capacity() {
    let permanent = "permanent-bearer-fixture";
    let redactor = redactor_with(&[("static", permanent)]);
    let bearer = "shared-bearer-fixture";
    let original = redactor.register_oauth(bearer).expect("first lease");
    let _other_leases: Vec<_> = (1..MAX_OAUTH_REGISTRATIONS)
        .map(|index| {
            redactor
                .register_oauth(&format!("different-bearer-{index:06}"))
                .expect("distinct bearer fits")
        })
        .collect();
    let _history = redactor.protect_oauth_history();

    let shared = redactor.register_oauth(bearer).expect("reuse live slot");
    assert!(Arc::ptr_eq(&original, &shared));
    drop((original, shared));
    let _reissued = redactor.register_oauth(bearer).expect("reuse retired slot");
    let _static = redactor.register_oauth(permanent).expect("no slot needed");
    assert_eq!(
        redactor
            .oauth_matcher()
            .snapshot()
            .redact_read_output(permanent),
        "***"
    );
    assert!(redactor.register_oauth("extra-bearer-fixture").is_none());
}

#[test]
fn oauth_registration_updates_the_generation_seen_by_an_open_delta() {
    let redactor = Arc::new(Redactor::default());
    let mut stream = DeltaRedactor::new(Arc::clone(&redactor));
    let old = redactor
        .register_oauth("fixture-old-token")
        .expect("old token registered");
    let mut output = stream.push("before fixture-old-");
    drop(old);
    let _new = redactor
        .register_oauth("fixture-new-token")
        .expect("new token registered");
    output.push_str(&stream.push("token and fixture-new-token after"));
    output.push_str(&stream.finish());
    assert_eq!(output, "before *** and *** after");
}
