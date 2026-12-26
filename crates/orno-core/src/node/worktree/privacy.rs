//! Identity privacy guard for worktree creation and cleanup.

use std::collections::HashSet;
#[cfg(feature = "script")]
use std::future::Future;
use std::io::ErrorKind;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use serde_json::{Value, json};

use crate::error::WorktreeError;
use crate::events::Redactor;
use crate::middleware::ResolvedMiddleware;
use crate::middleware::privacy::Boundary;

tokio::task_local! {
    static IDENTITY_POLICY: IdentityPolicy;
}

#[derive(Clone)]
pub(super) struct IdentityRule {
    redactor: Arc<Redactor>,
    middleware: ResolvedMiddleware,
}

impl IdentityRule {
    #[cfg(feature = "script")]
    pub(super) fn new(redactor: Arc<Redactor>, middleware: ResolvedMiddleware) -> Self {
        Self {
            redactor,
            middleware,
        }
    }

    pub(super) fn is_active(&self) -> bool {
        self.middleware.pii.is_some() || !self.redactor.is_noop()
    }

    fn check(
        &self,
        path: &Path,
        target: &Path,
        canonical: &str,
        identity: &impl Fn() -> Value,
    ) -> Result<(), CreateError> {
        let mut value = identity();
        let allowed = |val: &mut Value| {
            self.redactor
                .protect_json(val, &self.middleware, Boundary::Identity)
        };
        if !allowed(&mut value) {
            return Err(CreateError::PrivacyBlocked);
        }
        if target != path {
            value["path"] = json!(canonical);
            if !allowed(&mut value) {
                return Err(CreateError::PrivacyBlocked);
            }
        }
        Ok(())
    }
}

struct IdentityPolicy {
    rule: IdentityRule,
    refused_names: HashSet<String>,
}

/// Bind the host's policy and pre-dispatch refused names to this executor call
/// without serializing them into the request. Parallel calls poll independently.
#[cfg(feature = "script")]
pub(crate) async fn with_worktree_privacy<T>(
    redactor: &Arc<Redactor>,
    policy: &ResolvedMiddleware,
    refused_names: HashSet<String>,
    operation: impl Future<Output = T>,
) -> T {
    let rule = IdentityRule::new(Arc::clone(redactor), policy.clone());
    if rule.is_active() || !refused_names.is_empty() {
        IDENTITY_POLICY
            .scope(
                IdentityPolicy {
                    rule,
                    refused_names,
                },
                operation,
            )
            .await
    } else {
        operation.await
    }
}

/// Resolve `path` once and require every active rule (bound and task-local) to
/// approve the same canonical target. Standalone `WorktreeExecutor::new` has no
/// bound rule; `RunBuilder` binds one so a missed wrapper cannot disable checks.
pub(super) fn admit_path(
    bound: Option<&IdentityRule>,
    path: &Path,
    identity: impl Fn() -> Value,
) -> Result<PathBuf, CreateError> {
    let bound = bound.filter(|rule| rule.is_active());
    let scoped = IDENTITY_POLICY
        .try_with(|scope| scope.rule.is_active().then(|| scope.rule.clone()))
        .ok()
        .flatten();
    if bound.is_none() && scoped.is_none() {
        return Ok(path.to_path_buf());
    }
    let target = canonical_target(path).map_err(|_| CreateError::PrivacyBlocked)?;
    let canonical = target.to_str().ok_or(CreateError::PrivacyBlocked)?;
    path.to_str().ok_or(CreateError::PrivacyBlocked)?;
    for rule in bound.into_iter().chain(scoped.as_ref()) {
        rule.check(path, &target, canonical, &identity)?;
    }
    Ok(target)
}

pub(super) fn scoped_refused(name: &str) -> bool {
    IDENTITY_POLICY
        .try_with(|scope| scope.refused_names.contains(name))
        .unwrap_or(false)
}

#[derive(Debug, thiserror::Error)]
pub(crate) enum CreateError {
    #[error(transparent)]
    Git(#[from] WorktreeError),
    #[error("worktree identity blocked by privacy policy")]
    PrivacyBlocked,
}

fn canonical_target(path: &Path) -> std::io::Result<PathBuf> {
    for ancestor in path.ancestors() {
        match ancestor.symlink_metadata() {
            Ok(_) => {
                let rest = path.strip_prefix(ancestor).expect("ancestor is a prefix");
                let resolved = ancestor.canonicalize()?;
                return Ok(if rest.as_os_str().is_empty() {
                    resolved
                } else {
                    resolved.join(rest)
                });
            },
            Err(error) if error.kind() == ErrorKind::NotFound => {},
            Err(error) => return Err(error),
        }
    }
    Err(ErrorKind::NotFound.into())
}
