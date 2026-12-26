use std::sync::Arc;
use std::time::Duration;

use super::{InstalledCredentials, InstalledToken};
use crate::events::Redactor;

const SECRET_TOKEN: &str = "oauth-driver-unit-token-9988";

#[tokio::test]
async fn installed_credentials_enforces_presence_and_expiry() {
    let creds = InstalledCredentials::default();
    assert!(creds.current().is_err());

    let redactor = Redactor::default();
    let lease = redactor
        .register_oauth_bounded(SECRET_TOKEN)
        .await
        .expect("token registers");
    creds.install(InstalledToken {
        bearer: SECRET_TOKEN.into(),
        received_at: tokio::time::Instant::now(),
        lifetime: Some(Duration::from_secs(60)),
        lease: Arc::clone(&lease),
    });
    let (tok, _) = creds.current().expect("valid token");
    assert_eq!(tok, SECRET_TOKEN);

    creds.install(InstalledToken {
        bearer: SECRET_TOKEN.into(),
        received_at: tokio::time::Instant::now()
            .checked_sub(Duration::from_secs(10))
            .unwrap_or_else(tokio::time::Instant::now),
        lifetime: Some(Duration::from_secs(1)),
        lease,
    });
    assert!(creds.current().is_err());
}
