//! Root path shape, `Bash` sandbox confinement, and `bash_env` validation.

use std::path::{Component, Path, PathBuf};

use crate::pipeline::schema::{AgentConfig, AgentPolicy, Root, RootMode};
use crate::sandbox::overlaps_ro_root;

// A `..` component survives the lexical `starts_with` compose-down check
// (`/work/../etc` starts with `/work`), so it is refused outright.
pub(super) fn validate_roots_have_no_parent_dir(
    name: &str,
    config: &AgentConfig,
    errors: &mut Vec<String>,
) {
    for root in &config.policy.roots {
        if root.path().components().any(|c| c == Component::ParentDir) {
            errors.push(format!(
                "agent `{name}`: root `{}` contains `..`, which would escape the jail",
                root.path().display()
            ));
        }
    }
}

// Relative paths and the Bash cwd resolve against `roots[0]`, so it must be writable.
pub(super) fn validate_primary_root_is_rw(
    name: &str,
    config: &AgentConfig,
    errors: &mut Vec<String>,
) {
    if let Some(first) = config.policy.roots.first()
        && first.mode() != RootMode::Rw
    {
        errors.push(format!(
            "agent `{name}`: `roots[0]` (`{}`) must be an `rw` root; relative paths resolve against it",
            first.path().display()
        ));
    }
}

pub(super) fn validate_bash_confinement(
    name: &str,
    config: &AgentConfig,
    errors: &mut Vec<String>,
) {
    let policy = &config.policy;
    let lists_bash = config.allowed_tools.iter().any(|t| t == "Bash");
    if let Some(sandbox) = &policy.sandbox {
        sandbox.check(&format!("agent `{name}` sandbox"), errors);
        if !lists_bash {
            errors.push(format!(
                "agent `{name}` sets `sandbox` but does not list `Bash`; the sandbox only applies to it"
            ));
        }
    }
    let rw_roots: Vec<PathBuf> = policy
        .roots
        .iter()
        .filter(|root| root.mode() == RootMode::Rw)
        .map(|root| root.path().to_path_buf())
        .collect();
    let has_ro_root = rw_roots.len() < policy.roots.len();
    if lists_bash && has_ro_root {
        validate_ro_root_bash(name, policy, &rw_roots, errors);
    }
    if policy.unconfined_shell || !lists_bash {
        return;
    }
    // A sandbox keeps writes inside `roots` and the network shut, but not
    // reads (`ro`, system dirs) and not an open network next to domain rules.
    let sandbox = policy.sandbox.as_ref();
    let mut uncovered = Vec::new();
    if !policy.allowed_domains.is_empty() && sandbox.is_none_or(|s| s.network) {
        uncovered.push("`allowed_domains`");
    }
    // With an `ro` root the stricter check above already covers `roots`.
    if !has_ro_root && !rw_roots.is_empty() && sandbox.is_none_or(|s| !s.rw_within(&rw_roots)) {
        uncovered.push("`roots`");
    }
    if uncovered.is_empty() {
        return;
    }
    let hint = if sandbox.is_some() {
        "its `sandbox` covers `allowed_domains` only with `network: false` and `roots` only          when every absolute `rw` path sits inside a root"
    } else {
        "a shell can reach any host and path, so the confinement would not hold"
    };
    errors.push(format!(
        "agent `{name}` lists `Bash` but declares {}; {hint}. Drop `Bash`, \
         {}set `unconfined_shell: true` to accept that",
        uncovered.join(" and "),
        if sandbox.is_some() {
            "fix the `sandbox`, or "
        } else {
            "add a `sandbox`, or "
        },
    ));
}

// A shell writes wherever it can reach, so only a sandbox keeps an `ro` root
// read-only; `unconfined_shell` cannot waive that.
fn validate_ro_root_bash(
    name: &str,
    policy: &AgentPolicy,
    rw_roots: &[PathBuf],
    errors: &mut Vec<String>,
) {
    let Some(sandbox) = &policy.sandbox else {
        errors.push(format!(
            "agent `{name}` has an `ro` root and lists `Bash`, which needs a `sandbox` to keep \
             that root read-only; `unconfined_shell` does not waive this"
        ));
        return;
    };
    for path in &sandbox.rw {
        if !(path.is_absolute() && rw_roots.iter().any(|root| path.starts_with(root))) {
            errors.push(format!(
                "agent `{name}` sandbox: `rw` path `{}` must be absolute and inside an `rw` root, \
                 because the agent has an `ro` root",
                path.display()
            ));
        } else if let Some(ro) = overlapping_ro_root(path, &policy.roots) {
            errors.push(format!(
                "agent `{name}` sandbox: `rw` path `{}` overlaps `ro` root `{}`; \
                 a writable mount there would reopen the root for writing",
                path.display(),
                ro.display()
            ));
        }
    }
}

/// The first `ro` root that equals, contains, or lies under `path`.
pub(super) fn overlapping_ro_root<'a>(path: &Path, roots: &'a [Root]) -> Option<&'a Path> {
    roots
        .iter()
        .filter(|root| root.mode() == RootMode::Ro)
        .map(Root::path)
        .find(|ro| overlaps_ro_root(path, ro))
}

/// `LD_*` / `DYLD_*` let a variable choose the code the dynamic loader injects.
fn is_loader_variable(name: &str) -> bool {
    name.starts_with("LD_") || name.starts_with("DYLD_")
}

// Messages name the variable but never its value, which may be a credential.
pub(super) fn validate_bash_env(name: &str, policy: &AgentPolicy, errors: &mut Vec<String>) {
    let env = &policy.bash_env;
    let names = env
        .set
        .keys()
        .map(|key| ("set", key))
        .chain(env.pass.iter().map(|key| ("pass", key)));
    for (field, key) in names {
        if key.is_empty() || key.contains(['=', '\0']) {
            errors.push(format!(
                "agent `{name}`: `bash_env.{field}` name `{}` is not a valid variable name",
                key.escape_debug()
            ));
        } else if is_loader_variable(key) {
            errors.push(format!(
                "agent `{name}`: `bash_env.{field}` name `{key}` is a dynamic loader variable, \
                 which could inject code into every program the shell starts"
            ));
        }
    }
    for (key, value) in &env.set {
        if value.literal().is_some_and(|text| text.contains('\0')) {
            errors.push(format!(
                "agent `{name}`: `bash_env.set.{}` must not contain NUL bytes",
                key.escape_debug()
            ));
        }
    }
    // Outside a sandbox, a replaced `PATH` decides which host binaries run.
    if env.set.contains_key("PATH") && policy.sandbox.is_none() {
        errors.push(format!(
            "agent `{name}`: `bash_env.set` may set `PATH` only when the agent has a `sandbox`"
        ));
    }
}
