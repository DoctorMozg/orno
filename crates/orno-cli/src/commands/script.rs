//! Loading JS pipeline files for `validate` and `plan`.

use std::borrow::Cow;
use std::collections::BTreeMap;
use std::path::Path;
use std::sync::Arc;

use anyhow::{Context, Result, anyhow, bail, ensure};
use orno_core::error::ScriptError;
use orno_core::events::Redactor;
use orno_core::execution::masked_secrets;
use orno_core::middleware::privacy::{self, Boundary, Disposition, Payload};
use orno_core::pipeline::{PipelineSpec, ValidationOptions, credential_env_key};
use orno_core::script::{ScriptEntry, ScriptLimits, ScriptVm};
use tokio::sync::oneshot;

use super::run::RunFlags;
use super::run::secrets::{host_env, resolve_declared};

/// A script loaded and planned: the VM that still holds `run()`, the spec
/// its `plan()` returned, and the values of its declared names.
pub struct LoadedScript {
    pub vm: ScriptVm,
    pub entry_blake3: String,
    /// Still carries `$secret` handles; see `PipelineSpec::resolve_secrets`.
    pub spec: PipelineSpec,
    /// Exactly the names in `export const env`.
    pub env: BTreeMap<String, String>,
    pub secrets: BTreeMap<String, String>,
}

impl LoadedScript {
    /// The tape must reproduce the exact inputs that selected the plan and
    /// will select its run branch. Check the environment in its header shape.
    pub fn check_tape_env(&self, redactor: &Redactor) -> Result<()> {
        if self.env.is_empty() {
            return Ok(());
        }
        let mut context = serde_json::json!({ "env": self.env });
        let policy = self.spec.default_middleware();
        let decision = privacy::apply(
            Payload::Json(&mut context),
            Boundary::Identity,
            &policy,
            Some(redactor),
        );
        ensure!(
            matches!(decision.disposition, Disposition::Unchanged)
                && self
                    .env
                    .values()
                    .all(|value| matches!(redactor.redact(value), Cow::Borrowed(_))),
            "declared environment ({}) is not safe to store in a recording",
            self.env
                .keys()
                .map(String::as_str)
                .collect::<Vec<_>>()
                .join(", "),
        );
        Ok(())
    }
}

/// Evaluate the script's `plan()` and validate what it returns.
///
/// `flags` supplies the values of the names the script declares in
/// `export const env`: the process environment, then `--env-file`, then `-e`.
pub async fn load_script(path: &Path, flags: &RunFlags) -> Result<LoadedScript> {
    let loaded = load_script_deferred(path, flags).await?;
    let redactor = Arc::new(
        Redactor::for_pipeline(&loaded.spec, &loaded.secrets, host_env).combined_with(
            &loaded
                .spec
                .inspection_redactor(&loaded.secrets, &loaded.vm.declared().secrets),
        ),
    );
    loaded.vm.admit_console_async(&loaded.spec, &redactor).await;
    Ok(loaded)
}

/// Keep load and plan diagnostics pending while run admission is in progress.
pub async fn load_script_deferred(path: &Path, flags: &RunFlags) -> Result<LoadedScript> {
    let vm = load_vm(path).await?;
    let declared = vm.declared();

    let names = declared.clone();
    let bindings = RunFlags {
        inline_env: flags.inline_env.clone(),
        env_files: flags.env_files.clone(),
        secrets_files: flags.secrets_files.clone(),
        ..RunFlags::default()
    };
    let subscriber = tracing::dispatcher::get_default(Clone::clone);
    let (reply, answer) = oneshot::channel();
    // A FIFO may block indefinitely, and Tokio waits for its blocking pool on shutdown.
    drop(
        std::thread::Builder::new()
            .name("orno-bindings".into())
            .spawn(move || {
                let resolved = tracing::dispatcher::with_default(&subscriber, || {
                    resolve_declared(&names.env, &names.secrets, &bindings)
                });
                drop(reply.send(resolved));
            })
            .context("starting the script binding reader")?,
    );
    let resolved = answer.await.context("script binding reader stopped")??;
    let redactor = Redactor::new(&resolved.secrets);
    let env = declared
        .env
        .iter()
        .map(|name| {
            let value = resolved.env.get(name).ok_or_else(|| {
                anyhow!(
                    "env var `{name}` is declared in `export const env` but has no value; \
                     set it in the process environment, with `-e {name}=...`, or in an `--env-file`"
                )
            })?;
            Ok((name.clone(), value.clone()))
        })
        .collect::<Result<BTreeMap<_, _>>>()
        .map_err(|err| super::run::secrets::redacted_error(&redactor, err))?;

    let options = ValidationOptions::default().with_git_only_workspaces();
    plan_loaded(vm, env, resolved.secrets, &options).await
}

/// Validate a model-generated draft without binding any process inputs.
pub(super) async fn load_draft_spec(
    path: &Path,
    known: &BTreeMap<String, String>,
    source_for_repair: &mut String,
) -> Result<PipelineSpec> {
    let preliminary = Redactor::new(known);
    // Without a plan the source has no credential census.
    let source = std::mem::take(source_for_repair);
    let vm = ScriptVm::load_async(path, &ScriptLimits::default())
        .await
        .map_err(|error| draft_startup_failure(path, "module load", &error, &preliminary))?;
    let declared = vm.declared();
    ensure!(
        declared.env.is_empty() && declared.secrets.is_empty(),
        "add environment and secret declarations after reviewing the draft"
    );
    let value = vm
        .plan_async(BTreeMap::new())
        .await
        .map_err(|error| draft_startup_failure(path, "plan()", &error, &preliminary))?;
    let options = ValidationOptions::default()
        .with_git_only_workspaces()
        .with_masked_schema_errors();
    let redactor = super::run::secrets::preliminary_redactor(&value, known, &[]);
    *source_for_repair = match redactor.redact(&source) {
        Cow::Owned(masked) => masked,
        Cow::Borrowed(_) => source,
    };
    let spec = PipelineSpec::from_plan_value_with(value, &[], &options)
        .context("pipeline plan validation failed")
        .map_err(|err| super::run::secrets::redacted_error(&redactor, err))?;
    require_run_export(declared.exports_run)?;
    Ok(spec)
}

fn draft_startup_failure(
    path: &Path,
    phase: &str,
    error: &ScriptError,
    redactor: &Redactor,
) -> anyhow::Error {
    let failure = startup_failure(phase, error);
    let ScriptError::Exception { message, stack } = error else {
        return failure;
    };
    let location = path
        .file_name()
        .and_then(|name| name.to_str())
        .and_then(|name| {
            stack.lines().find_map(|frame| {
                let (_, position) = frame.split_once(name)?;
                let (line, column) = position
                    .strip_prefix(':')?
                    .trim_end_matches(')')
                    .split_once(':')?;
                Some((line.parse::<u32>().ok()?, column.parse::<u32>().ok()?))
            })
        });
    let failure = if let Some((line, column)) = location {
        anyhow!("{failure} at line {line}, column {column}")
    } else {
        failure
    };
    let masked = redactor.redact(message);
    match draft_exception_detail(&masked) {
        Some(detail) => anyhow!("{failure}: {detail}"),
        None => failure,
    }
}

fn draft_exception_detail(message: &str) -> Option<String> {
    const MAX_DETAIL_BYTES: usize = 240;
    let line = message.lines().next()?.trim();
    if line.starts_with(['{', '[', '"']) {
        return None;
    }

    // Before plan() returns, only short prose words are eligible for repair prompts.
    let mut detail = String::new();
    let mut prose_words = 0;
    let mut mask_next = false;
    for word in line.split_whitespace() {
        let value_follows = word.ends_with('=')
            || word.strip_suffix(':').is_some_and(|label| {
                label.is_empty() || credential_env_key(&label.replace('-', "_"))
            })
            || word.eq_ignore_ascii_case("bearer")
            || word == "Basic";
        let bare = word.trim_end_matches([':', '.', ',', '!', '?']);
        let prose = !mask_next
            && !value_follows
            && !bare.is_empty()
            && bare.len() <= 24
            && bare.bytes().all(|byte| byte.is_ascii_alphabetic());
        let fragment = if prose { word } else { "***" };
        mask_next = value_follows;
        if detail.len() + fragment.len() + 1 > MAX_DETAIL_BYTES {
            break;
        }
        if !detail.is_empty() {
            detail.push(' ');
        }
        detail.push_str(fragment);
        prose_words += usize::from(prose);

        let value = word.split_once(['=', ':']).map_or(word, |(_, value)| value);
        if value.starts_with(['"', '\'', '`']) && !value[1..].contains(&value[..1]) {
            // An open quoted value can span words that individually look like prose.
            break;
        }
    }
    let exception_type = detail
        .split_whitespace()
        .next()
        .unwrap_or("")
        .trim_end_matches(':');
    (prose_words >= 3
        || matches!(
            exception_type,
            "ReferenceError" | "SyntaxError" | "TypeError"
        ))
    .then_some(detail)
}

/// `load_script` for a replay: `env` comes from the recording and every
/// secret is a mask, since a replay never reads the process environment.
pub(crate) async fn load_script_recorded(
    entry: ScriptEntry,
    env: &BTreeMap<String, String>,
) -> Result<LoadedScript> {
    let vm = ScriptVm::load_entry_async(entry, &ScriptLimits::default())
        .await
        .map_err(|error| startup_failure("module load", &error))?;
    let declared = vm.declared();
    let env = declared
        .env
        .iter()
        .map(|name| {
            let value = env.get(name).ok_or_else(|| {
                anyhow!("the recording has no value for env var `{name}`; was the script changed?")
            })?;
            Ok((name.clone(), value.clone()))
        })
        .collect::<Result<BTreeMap<_, _>>>()?;
    let secrets = masked_secrets(&declared.secrets);
    // Recorded replies need the same plan admission as the original replay path.
    plan_loaded(vm, env, secrets, &ValidationOptions::default()).await
}

async fn load_vm(path: &Path) -> Result<ScriptVm> {
    ScriptVm::load_async(path, &ScriptLimits::default())
        .await
        .map_err(|error| startup_failure("module load", &error))
}

fn startup_failure(phase: &str, error: &ScriptError) -> anyhow::Error {
    let category = match error {
        ScriptError::Io { .. } => "could not read the pipeline",
        ScriptError::NotAScript { .. } => "expected a .js or .mjs pipeline",
        ScriptError::ModuleRejected { .. } => {
            "module import rejected; check allowed imports and the pipeline directory"
        },
        ScriptError::Exception { .. } => "JavaScript exception",
        ScriptError::Timeout { .. } => "execution deadline exceeded",
        ScriptError::MemoryLimit { .. } => "JavaScript memory limit exceeded",
        ScriptError::MissingExport { .. } => "required export is missing",
        ScriptError::InvalidExport { .. } => "an export has an invalid value",
        ScriptError::PlanResult { .. } => "plan result is not usable JSON",
        ScriptError::Cancelled => "execution cancelled",
        _ => "JavaScript engine failure",
    };
    // The CLI prints the full chain, so the unresolved error must stay here.
    anyhow!("pipeline {phase} failed ({category})")
}

async fn plan_loaded(
    vm: ScriptVm,
    env: BTreeMap<String, String>,
    secrets: BTreeMap<String, String>,
    options: &ValidationOptions,
) -> Result<LoadedScript> {
    let declared = vm.declared().clone();
    let value = vm
        .plan_async(env.clone())
        .await
        .map_err(|error| startup_failure("plan()", &error))?;
    // An invalid plan cannot establish which details may be printed.
    let spec = PipelineSpec::from_plan_value_with(value, &declared.secrets, options).map_err(|_| {
        anyhow!(
            "pipeline plan validation failed. Use `orno schema` to check supported fields and types"
        )
    })?;
    require_run_export(declared.exports_run)?;
    Ok(LoadedScript {
        entry_blake3: vm.entry_blake3().to_owned(),
        vm,
        spec,
        env,
        secrets,
    })
}

fn require_run_export(exports_run: bool) -> Result<()> {
    if !exports_run {
        bail!(
            "pipeline does not export a `run` function. Add `export async function run(ctx) {{ ... }}`"
        );
    }
    Ok(())
}

/// `load_script` for tests that only want the spec.
#[cfg(test)]
pub async fn load_spec(path: &Path, flags: &RunFlags) -> Result<PipelineSpec> {
    Ok(load_script(path, flags).await?.spec)
}

// U11 B3 file loader tests begin
#[cfg(test)]
pub(in crate::commands) mod workspace_loader_tests {
    use std::process::Command;
    use std::time::Duration;

    use serde_json::{Value, json};

    use super::*;

    const LOADER_CHILD: &str = "ORNO_TEST_B3_WORKSPACE_LOADER_CHILD";

    pub(in crate::commands) fn in_loader_child() -> bool {
        std::env::var_os(LOADER_CHILD).is_some()
    }

    pub(in crate::commands) fn loader_child(cwd: &Path) -> assert_cmd::Command {
        let thread = std::thread::current();
        let mut command = Command::new(std::env::current_exe().expect("current test binary"));
        command
            .args(["--exact", thread.name().expect("test name"), "--nocapture"])
            .current_dir(cwd)
            .env(LOADER_CHILD, "1")
            .env("ORNO_TEST_LLM_TRANSPORT", "dummy");
        let mut command = assert_cmd::Command::from_std(command);
        command.timeout(Duration::from_secs(10));
        command
    }

    pub(in crate::commands) fn overlap_plan(workspace: &Path, delegated: bool) -> Value {
        let protected = workspace.join("protected");
        let mount = protected.join("mount");
        let writable = workspace.join("writable");
        std::fs::create_dir_all(&mount).expect("create the fixture mount");
        std::fs::create_dir(&writable).expect("create the separate writable root");
        let agent = |tool: &str, depth: u32| {
            json!({
                "model": "fixture",
                "provider": "openai",
                "allowed_tools": [tool],
                "policy": {
                    "max_iterations": 1,
                    "max_total_tokens": 100,
                    "max_tool_calls": 1,
                    "max_subagent_depth": depth,
                    "allow_mutations": true,
                    "allow_network": false
                }
            })
        };
        let mut agents = if delegated {
            json!({
                "parent": agent("subagent.middle", 2),
                "middle": agent("subagent.leaf", 1),
                "leaf": agent("cmd.local", 0),
            })
        } else {
            json!({"parent": agent("cmd.local", 0)})
        };
        agents["parent"]["policy"]["roots"] = json!([writable, {"path": protected, "mode": "ro"}]);
        json!({
            "budget": {"max_agent_calls": 1, "timeout_secs": 5},
            "agents": agents,
            "commands": {
                "local": {
                    "argv": ["fixture-never-executed"],
                    "sandbox": {"rw": [mount], "network": false},
                    "tool": {"description": "Local fixture", "effect": "mutations"}
                }
            }
        })
    }

    #[tokio::test]
    async fn b3_workspace_loader_file_rejects_fixed_overlap() {
        check_file_loader(false, false).await;
    }

    #[tokio::test]
    async fn b3_workspace_loader_file_rejects_an_ancestors_overlap() {
        check_file_loader(true, false).await;
    }

    #[tokio::test]
    async fn b3_workspace_loader_file_accepts_declared_relocation() {
        check_file_loader(false, true).await;
    }

    async fn check_file_loader(delegated: bool, git: bool) {
        if !in_loader_child() {
            let dir = tempfile::tempdir().expect("create an isolated process workspace");
            loader_child(dir.path()).assert().success();
            return;
        }

        let cwd = std::env::current_dir().expect("fixture process workspace");
        let mut plan = overlap_plan(&cwd, delegated);
        if git {
            plan["git"] = json!({"repo": ".", "max_worktrees": 1});
        }
        let path = cwd.join("pipeline.mjs");
        if !git {
            let mount = &mut plan["commands"]["local"]["sandbox"]["rw"];
            let overlapping_mount = std::mem::replace(mount, json!([cwd.join("writable")]));
            load_fixture_plan(&path, &plan)
                .await
                .expect("the same plan with a disjoint writable mount must load");
            plan["commands"]["local"]["sandbox"]["rw"] = overlapping_mount;
        }

        let loaded = load_fixture_plan(&path, &plan).await;
        if git {
            let spec = loaded.expect("a declared workspace can relocate the mount");
            assert!(spec.git.is_some());
        } else {
            let error = loaded.expect_err("an overlapping mount must fail during plan loading");
            assert!(
                error
                    .to_string()
                    .contains("pipeline plan validation failed"),
                "{error:#}"
            );
        }
    }

    async fn load_fixture_plan(path: &Path, plan: &Value) -> Result<PipelineSpec> {
        let source = format!(
            "export function plan() {{ return {plan}; }}\nexport async function run() {{ return null; }}"
        );
        std::fs::write(path, source).expect("write the fixture pipeline");
        load_spec(path, &RunFlags::default()).await
    }
    // Begin file loader tests for managed Git roots

    fn isolate_fixture_git(command: &mut assert_cmd::Command, workspace: &Path) {
        for (key, _) in std::env::vars_os() {
            if key
                .to_string_lossy()
                .to_ascii_uppercase()
                .starts_with("GIT_")
            {
                command.env_remove(key);
            }
        }
        command
            .env("HOME", workspace)
            .env("XDG_CONFIG_HOME", workspace)
            .env("GIT_CONFIG_NOSYSTEM", "1");
    }

    pub(in crate::commands) fn managed_loader_child(workspace: &Path) -> assert_cmd::Command {
        let mut child = loader_child(workspace);
        isolate_fixture_git(&mut child, workspace);
        child
    }

    pub(in crate::commands) fn managed_overlap_plan(workspace: &Path, delegated: bool) -> Value {
        let mut git = assert_cmd::Command::new("git");
        isolate_fixture_git(&mut git, workspace);
        git.args(["init", "--quiet", "--initial-branch=main", "--template="])
            .current_dir(workspace)
            .timeout(Duration::from_secs(5))
            .assert()
            .success();
        let common = workspace.join(".git");
        let mount = common.join("fixture-mount");
        std::fs::create_dir(&mount).expect("create the overlapping writable mount");

        let mut plan = overlap_plan(workspace, delegated);
        plan["git"] = json!({"repo": ".", "max_worktrees": 1});
        plan["agents"]["parent"]["policy"]["roots"][1]["path"] = json!(common);
        plan["commands"]["local"]["sandbox"]["rw"] = json!([mount]);
        plan
    }

    #[tokio::test]
    async fn repair3_file_loader_rejects_direct_overlap_retained_by_managed_git() {
        check_managed_overlap(false).await;
    }

    #[tokio::test]
    async fn repair3_file_loader_rejects_delegated_overlap_retained_by_managed_git() {
        check_managed_overlap(true).await;
    }

    #[tokio::test]
    async fn repair3_file_loader_accepts_disjoint_mount_beside_retained_git_root() {
        const DELEGATED: &str = "ORNO_TEST_DISJOINT_MOUNT_DELEGATED";

        if !in_loader_child() {
            for delegated in [false, true] {
                let dir = tempfile::tempdir().expect("create an isolated process workspace");
                managed_loader_child(dir.path())
                    .env(DELEGATED, delegated.to_string())
                    .assert()
                    .success();
            }
            return;
        }

        let cwd = std::env::current_dir().expect("fixture process workspace");
        let delegated = std::env::var(DELEGATED).is_ok_and(|value| value == "true");
        let mut plan = managed_overlap_plan(&cwd, delegated);
        plan["commands"]["local"]["sandbox"]["rw"] = json!([cwd.join("writable")]);
        load_fixture_plan(&cwd.join("pipeline.mjs"), &plan)
            .await
            .expect("a mount disjoint from the retained read-only Git root must load");
    }

    async fn check_managed_overlap(delegated: bool) {
        if !in_loader_child() {
            let dir = tempfile::tempdir().expect("create an isolated process workspace");
            managed_loader_child(dir.path()).assert().success();
            return;
        }

        let cwd = std::env::current_dir().expect("fixture process workspace");
        let plan = managed_overlap_plan(&cwd, delegated);
        let path = cwd.join("pipeline.mjs");
        let mut relocatable = plan.clone();
        relocatable["agents"]["parent"]["policy"]["roots"][1]["path"] =
            json!(cwd.join("protected"));
        relocatable["commands"]["local"]["sandbox"]["rw"] = json!([cwd.join("protected/mount")]);
        load_fixture_plan(&path, &relocatable)
            .await
            .expect("a managed worktree can move the mount outside this read-only root");

        let error = load_fixture_plan(&path, &plan)
            .await
            .expect_err("every managed worktree overlaps the retained Git root");
        assert!(
            error
                .to_string()
                .contains("pipeline plan validation failed"),
            "{error:#}"
        );
    }
    // Begin U11 repair 4 file loader regression
    pub(in crate::commands) fn invalid_inner_git_plan(workspace: &Path) -> Value {
        let mut plan = managed_overlap_plan(workspace, false);
        let inner = workspace.join("inner");
        let metadata = inner.join(".git");
        let mount = metadata.join("fixture-mount");
        for directory in [
            mount.as_path(),
            &metadata.join("objects"),
            &metadata.join("refs"),
        ] {
            std::fs::create_dir_all(directory).expect("create the inner fixture directories");
        }
        std::fs::write(metadata.join("HEAD"), "invalid HEAD\n")
            .expect("write the deliberately invalid inner metadata");
        let mut probe = assert_cmd::Command::new("git");
        isolate_fixture_git(&mut probe, workspace);
        let discovered = probe
            .args(["rev-parse", "--path-format=absolute", "--git-common-dir"])
            .current_dir(&inner)
            .timeout(Duration::from_secs(5))
            .assert()
            .success();
        let common = String::from_utf8_lossy(&discovered.get_output().stdout);
        assert_eq!(
            Path::new(common.trim())
                .canonicalize()
                .expect("Git's discovered common directory"),
            workspace
                .join(".git")
                .canonicalize()
                .expect("the enclosing common directory"),
        );

        plan["git"]["repo"] = json!("inner");
        plan["agents"]["parent"]["policy"]["roots"][1]["path"] = json!(metadata);
        plan["commands"]["local"]["sandbox"]["rw"] = json!([mount]);
        plan
    }

    #[tokio::test]
    async fn repair4_file_loader_admits_relocation_with_invalid_inner_git_metadata() {
        if !in_loader_child() {
            let dir = tempfile::tempdir().expect("create an isolated process workspace");
            managed_loader_child(dir.path()).assert().success();
            return;
        }

        let cwd = std::env::current_dir().expect("fixture process workspace");
        let plan = invalid_inner_git_plan(&cwd);
        load_fixture_plan(&cwd.join("pipeline.mjs"), &plan)
            .await
            .unwrap_or_else(|error| panic!("Git selects the enclosing repository: {error:#}"));
    }
    // End U11 repair 4 file loader regression
    // End file loader tests for managed Git roots
}
// U11 B3 file loader tests end
