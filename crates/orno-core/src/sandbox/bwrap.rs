//! The bubblewrap backend: locating `bwrap` and building its command line.

use std::ffi::{OsStr, OsString};
use std::path::{Path, PathBuf};

use tokio::process::Command;
use tracing::debug;

#[cfg(test)]
use super::probe_test::Probe;
use super::{SandboxBackend, SandboxSpec, probe_fs};
use crate::error::SandboxError;

/// Host paths that make up the read-only system view. A symlink on the host
/// (merged `/usr`: `/bin -> usr/bin`) is recreated as a symlink so the
/// layout inside matches the host without mounting the target twice.
#[cfg(feature = "sandbox")]
const SYSTEM_DIRS: &[&str] = &[
    "/usr", "/bin", "/sbin", "/lib", "/lib32", "/lib64", "/libx32", "/etc",
];

#[cfg(all(test, feature = "sandbox", target_os = "linux"))]
pub(super) fn has_system_symlink() -> bool {
    SYSTEM_DIRS.iter().any(|dir| Path::new(dir).is_symlink())
}

/// Where `resolv.conf` points on systemd-resolved hosts; without it a
/// networked sandbox has a dangling `/etc/resolv.conf`.
#[cfg(feature = "sandbox")]
const RESOLVED_DIR: &str = "/run/systemd/resolve";

/// A located `bwrap` executable.
#[derive(Debug, Clone)]
pub struct Bwrap {
    program: PathBuf,
}

impl Bwrap {
    /// Find `bwrap` in the directories of the `PATH` variable of this process.
    ///
    /// Errors: `SandboxError::FeatureDisabled` in a build without the `sandbox`
    /// feature, `SandboxError::UnsupportedPlatform` off Linux,
    /// `SandboxError::BwrapNotFound` when `PATH` holds no `bwrap`.
    pub fn locate() -> Result<Self, SandboxError> {
        Self::locate_in(std::env::var_os("PATH").as_deref())
    }

    /// Like [`Bwrap::locate`], over an explicit `PATH` value.
    ///
    /// Errors: as [`Bwrap::locate`], including `SandboxError::FeatureDisabled`
    /// in a build without the `sandbox` feature.
    pub(super) fn locate_in(path_var: Option<&OsStr>) -> Result<Self, SandboxError> {
        require_backend()?;
        let found = path_var.and_then(|paths| {
            std::env::split_paths(paths)
                .map(|dir| dir.join("bwrap"))
                .find(|candidate| is_executable(candidate))
        });
        found
            .map(|program| Self { program })
            .ok_or_else(|| SandboxError::BwrapNotFound {
                searched: "searched `PATH`".to_string(),
            })
    }

    /// Use the `bwrap` at `program`.
    ///
    /// Errors: as [`Bwrap::locate`], with the path in the message, including
    /// `SandboxError::FeatureDisabled` in a build without the `sandbox` feature.
    pub fn at(program: &Path) -> Result<Self, SandboxError> {
        require_backend()?;
        if is_executable(program) {
            Ok(Self {
                program: program.to_path_buf(),
            })
        } else {
            Err(SandboxError::BwrapNotFound {
                searched: format!("no executable file at `{}`", program.display()),
            })
        }
    }

    /// A handle around `program` that skips the lookup, for refusal tests.
    #[cfg(all(test, unix, not(feature = "sandbox")))]
    pub(crate) fn for_test(program: &Path) -> Self {
        Self {
            program: program.to_path_buf(),
        }
    }

    /// The executable this handle runs.
    #[must_use]
    pub fn program(&self) -> &Path {
        &self.program
    }

    /// The command that runs `program args...` inside `sandbox`, starting in
    /// `cwd`. The caller sets the environment on the returned command: it is
    /// inherited by the child through bubblewrap, so no value ever appears on
    /// the command line.
    ///
    /// Errors: `SandboxError::Workdir` when `cwd` cannot be resolved,
    /// `SandboxError::WorkdirNotMounted` when it lies in no `ro` or `rw` path,
    /// `SandboxError::InvalidPath` for a relative sandbox path,
    /// `SandboxError::FeatureDisabled` in a build without the `sandbox` feature.
    pub fn wrap(
        &self,
        sandbox: &SandboxSpec,
        cwd: &Path,
        program: &str,
        args: &[String],
    ) -> Result<Command, SandboxError> {
        super::require_feature()?;
        let cwd =
            probe_fs!(Probe::BwrapCwd, in Some(sandbox), cwd.canonicalize()).map_err(|source| {
                SandboxError::Workdir {
                    cwd: cwd.display().to_string(),
                    source,
                }
            })?;
        let mut cmd = Command::new(&self.program);
        cmd.args(sandbox_args(sandbox, &cwd)?);
        cmd.arg("--").arg(program).args(args);
        debug!(
            sandbox.network = sandbox.network,
            sandbox.ro = sandbox.ro.len(),
            sandbox.rw = sandbox.rw.len(),
            cwd = %cwd.display(),
            "wrapping command in bwrap",
        );
        Ok(cmd)
    }
}

impl SandboxBackend for Bwrap {
    fn wrap(
        &self,
        sandbox: &SandboxSpec,
        cwd: &Path,
        program: &str,
        args: &[String],
    ) -> Result<Command, SandboxError> {
        Bwrap::wrap(self, sandbox, cwd, program, args)
    }
}

#[cfg(target_os = "linux")]
fn is_executable(path: &Path) -> bool {
    use rustix::fs::{Access, AtFlags, CWD, accessat};

    path.is_file() && accessat(CWD, path, Access::EXEC_OK, AtFlags::EACCESS).is_ok()
}

#[cfg(not(target_os = "linux"))]
fn is_executable(path: &Path) -> bool {
    path.is_file()
}

fn require_backend() -> Result<(), SandboxError> {
    super::require_feature()?;
    if cfg!(target_os = "linux") {
        Ok(())
    } else {
        Err(SandboxError::UnsupportedPlatform {
            os: std::env::consts::OS,
        })
    }
}

/// Everything before the `--` that separates bubblewrap's options from the
/// command. `cwd` must already be canonical.
#[cfg(feature = "sandbox")]
pub(super) fn sandbox_args(
    sandbox: &SandboxSpec,
    cwd: &Path,
) -> Result<Vec<OsString>, SandboxError> {
    sandbox.refuse_dotdot()?;
    for (field, path) in sandbox
        .ro
        .iter()
        .map(|p| ("ro", p))
        .chain(sandbox.rw.iter().map(|p| ("rw", p)))
    {
        if !path.is_absolute() {
            return Err(SandboxError::InvalidPath {
                path: path.display().to_string(),
                field,
                reason: "is not absolute; resolve the sandbox before wrapping".to_string(),
            });
        }
    }
    if !sandbox
        .ro
        .iter()
        .chain(&sandbox.rw)
        .any(|m| cwd.starts_with(m))
    {
        return Err(SandboxError::WorkdirNotMounted {
            cwd: cwd.display().to_string(),
        });
    }

    // `--new-session` keeps the child off the caller's controlling terminal;
    // `--die-with-parent` ties its life to bubblewrap, which the process-group
    // kill reaches.
    let mut args: Vec<OsString> = ["--die-with-parent", "--new-session", "--unshare-all"]
        .map(OsString::from)
        .into();
    if sandbox.network {
        args.push("--share-net".into());
    }
    for dir in SYSTEM_DIRS {
        system_mount(
            Path::new(dir),
            &mut args,
            #[cfg(test)]
            sandbox,
        );
    }
    if sandbox.network
        && probe_fs!(Probe::BwrapNetworkDir, in Some(sandbox), Path::new(RESOLVED_DIR).is_dir())
    {
        bind("--ro-bind", Path::new(RESOLVED_DIR), &mut args);
    }
    args.extend(["--proc", "/proc", "--dev", "/dev", "--tmpfs", "/tmp"].map(OsString::from));
    for (flag, path) in ordered_binds(sandbox) {
        bind(flag, path, &mut args);
    }
    args.extend(["--chdir".into(), cwd.as_os_str().to_os_string()]);
    Ok(args)
}

/// The user binds, shallowest path first; a path listed both `ro` and `rw` is
/// bound read-only only.
#[cfg(feature = "sandbox")]
fn ordered_binds(sandbox: &SandboxSpec) -> Vec<(&'static str, &Path)> {
    let mut binds: Vec<(&'static str, &Path)> = sandbox
        .ro
        .iter()
        .map(|p| ("--ro-bind", p.as_path()))
        .chain(
            sandbox
                .rw
                .iter()
                .filter(|p| !sandbox.ro.contains(p))
                .map(|p| ("--bind", p.as_path())),
        )
        .collect();
    for dir in sandbox.ro.iter().flat_map(|ro| parents_to_pin(sandbox, ro)) {
        if !binds.iter().any(|(_, listed)| *listed == dir) {
            debug!(sandbox.pinned = %dir.display(), "pinning a parent of a read-only bind");
            binds.push(("--bind", dir));
        }
    }
    // bwrap applies binds in argv order, so the deeper mount must come later to
    // land on top; the stable sort keeps `ro` before `rw` at equal depth.
    binds.sort_by_key(|(_, path)| path.components().count());
    binds
}

/// Every unlisted ancestor of `ro` up to the outermost writable mount, across nested ones. Renaming
/// one would move the read-only bind away; bound in place it cannot be renamed (EBUSY).
#[cfg(feature = "sandbox")]
fn parents_to_pin<'a>(sandbox: &SandboxSpec, ro: &'a Path) -> Vec<&'a Path> {
    let listed = sandbox.ro.iter().chain(&sandbox.rw);
    ro.ancestors()
        .skip(1)
        .take_while(|dir| sandbox.writable_mount_holding(dir).is_some())
        .filter(|dir| !listed.clone().any(|mount| mount == dir))
        .collect()
}

#[cfg(not(feature = "sandbox"))]
pub(super) fn sandbox_args(
    _sandbox: &SandboxSpec,
    _cwd: &Path,
) -> Result<Vec<OsString>, SandboxError> {
    Err(SandboxError::FeatureDisabled)
}

#[cfg(feature = "sandbox")]
fn bind(flag: &str, path: &Path, args: &mut Vec<OsString>) {
    args.extend([
        OsString::from(flag),
        path.as_os_str().to_os_string(),
        path.as_os_str().to_os_string(),
    ]);
}

/// Mount one system path read-only, recreate it as a symlink when the host
/// has a symlink, or leave it out when the host lacks it.
#[cfg(feature = "sandbox")]
fn system_mount(path: &Path, args: &mut Vec<OsString>, #[cfg(test)] sandbox: &SandboxSpec) {
    let Ok(meta) = probe_fs!(
        Probe::BwrapSystemMetadata,
        in Some(sandbox),
        std::fs::symlink_metadata(path),
    ) else {
        return;
    };
    if meta.file_type().is_symlink() {
        if let Ok(target) = probe_fs!(
            Probe::BwrapSystemReadLink,
            in Some(sandbox),
            std::fs::read_link(path),
        ) {
            args.extend([
                OsString::from("--symlink"),
                target.into_os_string(),
                path.as_os_str().to_os_string(),
            ]);
        }
    } else {
        bind("--ro-bind", path, args);
    }
}
