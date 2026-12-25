//! `Bash` command assembly, sandbox wrapping, workdir resolution, and child environment setup.

use std::path::{Path, PathBuf};
use std::sync::Arc;

use tokio::process::Command;
use tracing::subscriber::{NoSubscriber, with_default};

use crate::error::{SandboxError, ToolError};
use crate::events::ToolDenialCode;
use crate::pipeline::{BashEnv, RootMode};
#[cfg(test)]
use crate::sandbox::probe_test::Probe;
use crate::sandbox::{SandboxBackend, SandboxSpec, probe_fs, require_prepared};
use crate::util::child_env;

use super::super::ToolInvocation;
use super::super::fs_util::run_blocking;
use super::super::path_guard::{Access, resolve_in_roots};
use super::BashHandler;

impl BashHandler {
    pub(super) async fn command(
        &self,
        inv: &ToolInvocation<'_>,
        script: &str,
        cwd: Option<&str>,
    ) -> Result<Command, ToolError> {
        let workdir = bash_workdir(inv, cwd).await?;
        if let Some(path) = &workdir {
            check_workdir_identity(inv, cwd, path)?;
        }
        if let Some(spec) = inv.sandbox {
            return self.sandboxed_command(spec, inv, script, workdir).await;
        }
        // Validation already demands a sandbox here; a code-built policy must not bypass it.
        if let Some(ro) = inv.roots.iter().find(|root| root.mode() == RootMode::Ro) {
            tracing::warn!(
                target: "orno_core::tool::bash",
                "refusing unsandboxed Bash next to a read-only root"
            );
            return Err(ToolError::Denied {
                code: ToolDenialCode::ReadOnlyRoot,
                reason: format!(
                    "Bash needs a `sandbox` to keep the read-only root `{}` read-only",
                    ro.path().display(),
                ),
            });
        }
        let mut cmd = Command::new("/bin/sh");
        cmd.arg("-c").arg(script);
        if let Some(dir) = workdir {
            cmd.current_dir(dir);
        }
        Ok(cmd)
    }

    async fn sandboxed_command(
        &self,
        spec: &SandboxSpec,
        inv: &ToolInvocation<'_>,
        script: &str,
        workdir: Option<PathBuf>,
    ) -> Result<Command, ToolError> {
        let backend = require_prepared(self.backend.as_ref()).map_err(|e| sandbox_denied(&e))?;
        let spec = spec.clone();
        let roots = inv.roots.to_vec();
        let bound = read_only_workspace(inv, &spec);
        let privacy = inv.privacy();
        let check_paths = privacy.has_identity_protection();
        let args = ["-c".to_string(), script.to_string()];
        let prepared = run_blocking("Bash", move || {
            with_default(NoSubscriber::default(), || {
                let start = match workdir.or_else(|| roots.first().map(|root| root.path().into())) {
                    Some(dir) => dir,
                    None => {
                        probe_fs!(Probe::BashCwdFallback, in Some(&spec), std::env::current_dir())
                            .map_err(|e| ToolError::from_io("Bash", "cwd", e))?
                    },
                };
                let spec = spec
                    .with_root_binds(&roots, bound.as_deref())
                    .map_err(|e| sandbox_denied(&e))?;
                if !check_paths {
                    return backend
                        .wrap(&spec, &start, "/bin/sh", &args)
                        .map(PreparedBash::Command)
                        .map_err(|e| sandbox_denied(&e));
                }
                let resolved = canonical_mounts(&spec)?;
                Ok(PreparedBash::CheckMounts {
                    spec,
                    start,
                    resolved,
                    backend,
                    args,
                })
            })
        })
        .await?;

        match prepared {
            PreparedBash::Command(cmd) => Ok(cmd),
            PreparedBash::CheckMounts {
                spec,
                start,
                resolved,
                backend,
                args,
            } => {
                for path in spec.ro.iter().chain(&spec.rw).chain(&resolved) {
                    privacy.check_identity(&path.to_string_lossy())?;
                }
                // Only the handler borrows the live redactor, so check resolved paths before wrapping.
                run_blocking("Bash", move || {
                    with_default(NoSubscriber::default(), || {
                        backend.wrap(&spec, &start, "/bin/sh", &args)
                    })
                    .map_err(|e| sandbox_denied(&e))
                })
                .await
            },
        }
    }
}

enum PreparedBash {
    Command(Command),
    CheckMounts {
        spec: SandboxSpec,
        start: PathBuf,
        resolved: Vec<PathBuf>,
        backend: Arc<dyn SandboxBackend>,
        args: [String; 2],
    },
}

/// A read-only sandbox keeps the bound worktree read-only wherever it resolves.
fn read_only_workspace(inv: &ToolInvocation<'_>, spec: &SandboxSpec) -> Option<PathBuf> {
    inv.workspace
        .filter(|_| spec.rw.is_empty())
        .map(Path::to_path_buf)
}

fn canonical_mounts(spec: &SandboxSpec) -> Result<Vec<PathBuf>, ToolError> {
    spec.ro
        .iter()
        .chain(&spec.rw)
        .map(|path| {
            path.canonicalize().map_err(|source| {
                sandbox_denied(&SandboxError::InvalidPath {
                    path: path.display().to_string(),
                    field: "mount",
                    reason: format!("cannot be resolved ({source})"),
                })
            })
        })
        .collect()
}

fn sandbox_denied(e: &SandboxError) -> ToolError {
    ToolError::Denied {
        code: ToolDenialCode::SandboxUnavailable,
        reason: format!("sandboxed Bash cannot start: {e}"),
    }
}

/// The child sees the safe allowlist, then `bash_env.pass` copied from the host, then
/// `bash_env.set`, so `set` wins. Nothing else of the host environment reaches it.
pub(super) fn apply_child_env(
    cmd: &mut Command,
    env: &BashEnv,
    sandboxed: bool,
) -> Result<(), ToolError> {
    child_env::scrub(cmd, sandboxed);
    child_env::inherit(cmd, env.pass.iter().map(String::as_str));
    for (name, value) in &env.set {
        let value = value.expose().map_err(|e| ToolError::Invocation {
            name: "Bash".to_string(),
            source: Box::new(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                format!("`bash_env.set.{name}`: {e}"),
            )),
        })?;
        cmd.env(name, value);
    }
    tracing::event!(
        target: "orno_core::tool::bash",
        tracing::Level::DEBUG,
        bash_env.pass = env.pass.len(),
        bash_env.set = env.set.len(),
        "bash child environment prepared"
    );
    Ok(())
}

fn check_workdir_identity(
    inv: &ToolInvocation<'_>,
    requested: Option<&str>,
    resolved: &Path,
) -> Result<(), ToolError> {
    let privacy = inv.privacy();
    let resolved_text = resolved.to_string_lossy();
    if privacy.pii_policy().is_none()
        && inv.sandbox.is_none()
        && let (Some(requested), Some(root), Some(redactor)) =
            (requested, inv.roots.first(), inv.redactor)
    {
        // A literal cwd can carry credentials in legacy unconfined calls. A resolution must
        // keep the supplied path and may not introduce any additional redacted content.
        let redacted = redactor.redact(requested);
        if root.path().join(requested) == resolved
            && root.path().join(redacted.as_ref()).to_string_lossy()
                == redactor.redact(&resolved_text)
        {
            return Ok(());
        }
    }
    privacy.check_identity(&resolved_text)
}

async fn bash_workdir(
    inv: &ToolInvocation<'_>,
    cwd: Option<&str>,
) -> Result<Option<PathBuf>, ToolError> {
    // A worktree-bound call starts in the first root by default. Explicit
    // overrides must stay within that root, which serves as the path jail.
    let root = inv.roots.first();
    let Some(dir) = cwd else {
        if inv.privacy().has_identity_protection() {
            // Check the same resolved directory the child will receive.
            let resolved = if let Some(root) = root {
                tokio::fs::canonicalize(root.path())
                    .await
                    .map_err(|e| ToolError::from_io("Bash", "cwd", e))?
            } else {
                #[cfg(test)]
                let sandbox = inv.sandbox.cloned();
                run_blocking("Bash", move || {
                    probe_fs!(
                        Probe::BashPrivateCwdFallback,
                        in sandbox.as_ref(),
                        std::env::current_dir(),
                    )
                    .map_err(|e| ToolError::from_io("Bash", "cwd", e))
                })
                .await?
            };
            return Ok(Some(resolved));
        }
        return Ok(root.map(|root| root.path().to_path_buf()));
    };
    let root = root.ok_or_else(|| ToolError::Denied {
        code: ToolDenialCode::NoRoots,
        reason: "Bash `cwd` requires a non-empty `roots` list; \
                 no jail boundary is configured for this agent"
            .to_string(),
    })?;
    let (root, dir) = (root.clone(), dir.to_string());
    run_blocking("path_guard", move || {
        with_default(NoSubscriber::default(), || {
            resolve_in_roots(&[root], &dir, Access::Read).map(Some)
        })
    })
    .await
}
