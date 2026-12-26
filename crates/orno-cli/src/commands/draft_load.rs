//! Isolated draft-script validation and safe diagnostic extraction for `orno draft`.

use std::borrow::Cow;
use std::collections::BTreeMap;
use std::path::Path;

use anyhow::{Context, Result, anyhow, ensure};
use orno_core::error::ScriptError;
use orno_core::events::Redactor;
use orno_core::pipeline::{PipelineSpec, ValidationOptions, credential_env_key};
use orno_core::script::{ScriptLimits, ScriptVm};

use super::run::secrets;
use super::script::{require_run_export, startup_failure};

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
    let redactor = secrets::preliminary_redactor(&value, known, &[]);
    *source_for_repair = match redactor.redact(&source) {
        Cow::Owned(masked) => masked,
        Cow::Borrowed(_) => source,
    };
    let spec = PipelineSpec::from_plan_value_with(value, &[], &options)
        .context("pipeline plan validation failed")
        .map_err(|err| secrets::redacted_error(&redactor, err))?;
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
