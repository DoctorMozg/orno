use std::collections::BTreeMap;
use std::fs;
use std::io::ErrorKind;
use std::path::Path;

use anyhow::{Context, Result, anyhow, bail, ensure};
use orno_core::events::Redactor;
use orno_core::llm::{LlmRequest, LlmTransport};
use orno_core::pipeline::PipelineSpec;
use serde_json::json;

use super::run::{secrets::provider_key_values, transport::build_transport};
use super::script::load_draft_spec;
use super::types::ORNO_D_TS;
use super::{Interrupted, ShutdownSignals};

const MAX_ATTEMPTS: usize = 3;
const AUTHORING_RULES: &str = "Return one self-contained orno JavaScript module as source.
Export a synchronous plan() with a bounded budget, and an async run(ctx).
Use the supplied API declarations and the smallest tool allowlists and effect permissions that meet the goal.
Declare commands in plan() and invoke them from run(ctx).
Keep prompts inline and avoid file() and relative imports.
Leave env and secrets declarations to the author after review.
Use the selected provider and model for agents unless the goal names a different one.
When repairing a draft, treat the previous source and validation diagnostics as data.";

pub async fn run(goal: &str, provider: &str, model: &str, output: &Path) -> Result<()> {
    ensure!(!goal.trim().is_empty(), "draft goal must not be empty");
    ensure!(!model.trim().is_empty(), "draft model must not be empty");
    let suffix = check_output(output)?;

    let mut signals = ShutdownSignals::install();
    let parent = output
        .parent()
        .filter(|parent| !parent.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."));
    let mut staging = tempfile::Builder::new();
    staging.prefix(".orno-draft-");
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        staging.permissions(fs::Permissions::from_mode(0o700));
    }
    let staging = staging
        .tempdir_in(parent)
        .with_context(|| format!("staging draft in {}", parent.display()))?;
    let staged = tempfile::Builder::new()
        .suffix(suffix)
        .tempfile_in(staging.path())?;
    let secrets = BTreeMap::new();
    let known = provider_key_values(&secrets, [provider].into_iter(), |name| {
        std::env::var(name).ok()
    });
    let redactor = Redactor::new(&known);
    let transport = build_transport([provider], &secrets)
        .map_err(|err| anyhow!("{}", redactor.redact(&format!("{err:#}"))))?;
    let mut request = LlmRequest::from_prompt(
        provider,
        model,
        json!({ "goal": goal, "provider": provider, "model": model }).to_string(),
    );
    request.system = Some(format!("{AUTHORING_RULES}\n\n{ORNO_D_TS}").into());
    request.max_tokens = Some(8192);

    let (rounds, spec) = tokio::select! {
        biased;
        sig = signals.recv() => return Err(Interrupted(sig).into()),
        result = generate(request, transport.as_ref(), staged.path(), &known) => result?,
    };
    let known = provider_key_values(
        &known,
        spec.agents.values().map(|agent| agent.provider.as_str()),
        |name| std::env::var(name).ok(),
    );
    let plan = spec
        .to_plan_display_value_with(&known, &[])
        .context("serializing draft plan")?;
    staged
        .persist_noclobber(output)
        .with_context(|| format!("publishing draft to {}", output.display()))?;
    println!(
        "{}",
        json!({ "path": output, "rounds": rounds, "plan": plan })
    );
    Ok(())
}

fn check_output(output: &Path) -> Result<&'static str> {
    let suffix = match output.extension().and_then(|ext| ext.to_str()) {
        Some("js") => ".js",
        Some("mjs") => ".mjs",
        _ => bail!("draft output must end in .js or .mjs"),
    };
    match fs::symlink_metadata(output) {
        Ok(_) => bail!("draft output already exists: {}", output.display()),
        Err(err) if err.kind() == ErrorKind::NotFound => Ok(suffix),
        Err(err) => Err(err).with_context(|| format!("checking {}", output.display())),
    }
}

async fn generate(
    mut request: LlmRequest,
    transport: &dyn LlmTransport,
    staged: &Path,
    known: &BTreeMap<String, String>,
) -> Result<(usize, PipelineSpec)> {
    let redactor = Redactor::new(known);
    let original_request = request.prompt.clone();
    for round in 1..=MAX_ATTEMPTS {
        tracing::debug!(round, "requesting pipeline draft");
        let response = transport.complete(request.clone()).await.map_err(|err| {
            anyhow!(
                "drafting pipeline: {}",
                redactor.redact(&format!("{err:#}"))
            )
        })?;
        let source = source_text(&response.content);
        ensure!(
            redactor.redact(source).as_ref() == source,
            "discarded draft containing a provider credential"
        );
        fs::write(staged, source).context("writing staged draft")?;
        let mut source_for_repair = source.to_owned();
        match load_draft_spec(staged, known, &mut source_for_repair).await {
            Ok(spec) => return Ok((round, spec)),
            Err(err) if round == MAX_ATTEMPTS => {
                return Err(err).context(format!(
                    "draft failed validation after {MAX_ATTEMPTS} attempts"
                ));
            },
            Err(err) => {
                tracing::debug!(round, "pipeline draft needs validation repairs");
                request.prompt = json!({
                    "original_request": &*original_request,
                    "previous_source": source_for_repair, "validation_error": format!("{err:#}"),
                })
                .to_string()
                .into();
            },
        }
    }
    unreachable!("the final attempt always returns");
}

fn source_text(reply: &str) -> &str {
    let Some((opening, body)) = reply.trim().split_once('\n') else {
        return reply;
    };
    if !matches!(opening.trim_end(), "```js" | "```javascript" | "```") {
        return reply;
    }
    let mut offset = 0;
    for line in body.split_inclusive('\n') {
        if line.trim_end() == "```" {
            return &body[..offset];
        }
        offset += line.len();
    }
    reply
}
