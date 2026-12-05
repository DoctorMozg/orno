//! Loading JS pipeline files for `validate` and `plan`.

use std::collections::BTreeMap;
use std::path::Path;

use anyhow::{Context, Result, anyhow, bail, ensure};
use orno_core::execution::masked_secrets;
use orno_core::pipeline::PipelineSpec;
use orno_core::script::{ScriptLimits, ScriptVm};

use super::run::RunFlags;
use super::run::secrets::resolve_declared;

/// A script loaded and planned: the VM that still holds `run()`, the spec
/// its `plan()` returned, and the values of its declared names.
pub struct LoadedScript {
    pub vm: ScriptVm,
    /// Still carries `$secret` handles; see `PipelineSpec::resolve_secrets`.
    pub spec: PipelineSpec,
    /// Exactly the names in `export const env`.
    pub env: BTreeMap<String, String>,
    pub secrets: BTreeMap<String, String>,
}

/// Evaluate the script's `plan()` and validate what it returns.
///
/// `flags` supplies the values of the names the script declares in
/// `export const env`: the process environment, then `--env-file`, then `-e`.
pub fn load_script(path: &Path, flags: &RunFlags) -> Result<LoadedScript> {
    let vm = load_vm(path)?;
    let declared = vm.declared();

    let resolved = resolve_declared(&declared.env, &declared.secrets, flags)?;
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
        .collect::<Result<BTreeMap<_, _>>>()?;

    plan_loaded(vm, path, env, resolved.secrets)
}

/// Validate a model-generated draft without binding any process inputs.
pub(super) fn load_draft_spec(path: &Path) -> Result<PipelineSpec> {
    let vm = load_vm(path)?;
    let declared = vm.declared();
    ensure!(
        declared.env.is_empty() && declared.secrets.is_empty(),
        "add environment and secret declarations after reviewing the draft"
    );
    Ok(plan_loaded(vm, path, BTreeMap::new(), BTreeMap::new())?.spec)
}

/// `load_script` for a replay: `env` comes from the recording and every
/// secret is a mask, since a replay never reads the process environment.
pub fn load_script_recorded(path: &Path, env: &BTreeMap<String, String>) -> Result<LoadedScript> {
    let vm = load_vm(path)?;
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
    plan_loaded(vm, path, env, secrets)
}

fn load_vm(path: &Path) -> Result<ScriptVm> {
    ScriptVm::load(path, &ScriptLimits::default())
        .with_context(|| format!("loading pipeline `{}`", path.display()))
}

fn plan_loaded(
    vm: ScriptVm,
    path: &Path,
    env: BTreeMap<String, String>,
    secrets: BTreeMap<String, String>,
) -> Result<LoadedScript> {
    let declared = vm.declared().clone();
    let value = vm
        .plan(env.clone())
        .with_context(|| format!("running plan() of `{}`", path.display()))?;
    let spec = PipelineSpec::from_plan_value(value, &declared.secrets)
        .with_context(|| format!("validating the spec from `{}`", path.display()))?;
    if !declared.exports_run {
        bail!(
            "`{}` does not export a `run` function; add `export async function run(ctx) {{ ... }}`",
            path.display()
        );
    }
    Ok(LoadedScript {
        vm,
        spec,
        env,
        secrets,
    })
}

/// `load_script` for callers that only want the spec.
pub fn load_spec(path: &Path, flags: &RunFlags) -> Result<PipelineSpec> {
    Ok(load_script(path, flags)?.spec)
}
