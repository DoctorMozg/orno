//! Loading JS pipeline files for `validate` and `plan`.

use std::borrow::Cow;
use std::collections::BTreeMap;
use std::path::Path;
use std::sync::Arc;

use anyhow::{Context, Result, anyhow, bail, ensure};
use orno_core::error::ScriptError;
use orno_core::events::Redactor;
use orno_core::execution::masked_secrets;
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
        super::run::check_tape_env(&self.env, &self.spec.default_middleware(), redactor)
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

#[cfg(test)]
pub(in crate::commands) mod workspace_loader_tests;
