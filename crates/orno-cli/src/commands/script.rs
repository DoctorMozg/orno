//! Loading JS pipeline files for `validate` and `plan`.

use std::collections::BTreeMap;
use std::path::Path;
use std::sync::Arc;

use anyhow::{Context, Result, anyhow, bail};
use orno_core::error::ScriptError;
use orno_core::events::Redactor;
use orno_core::execution::masked_secrets;
use orno_core::pipeline::{PipelineSpec, ValidationOptions};
use orno_core::script::{ScriptEntry, ScriptLimits, ScriptVm};
use tokio::sync::oneshot;

use super::run::flags::RunFlags;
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
        orno_core::execution::sdk_host::check_tape_env(
            &self.env,
            &self.spec.default_middleware(),
            redactor,
        )
        .map_err(anyhow::Error::msg)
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

pub(super) fn startup_failure(phase: &str, error: &ScriptError) -> anyhow::Error {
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

pub(super) fn require_run_export(exports_run: bool) -> Result<()> {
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

#[cfg(test)]
pub(in crate::commands) mod workspace_loader_tests;
