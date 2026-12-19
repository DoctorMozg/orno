use std::path::Path;

use anyhow::Result;
use orno_core::events::Redactor;

use super::run::RunFlags;
use super::script;

/// Evaluates `plan()` and runs the full semantic validation in `orno-core`,
/// so every command that loads a pipeline rejects the same inputs.
pub async fn run(path: &Path, flags: &RunFlags) -> Result<()> {
    let loaded = script::load_script(path, flags).await?;
    let spec = loaded.spec;
    let known = super::run::secrets::redaction_values(&spec, &loaded.secrets);
    let redactor = Redactor::new(&known);
    super::run::js::refuse_callback_tools(&spec)?;
    for w in spec.warnings() {
        eprintln!("warning: {}", redactor.redact(&w));
    }
    println!(
        "ok: agents={} mcp_servers={} commands={}",
        spec.agents.len(),
        spec.mcp_servers.len(),
        spec.commands.len(),
    );
    Ok(())
}
