use std::path::Path;

use anyhow::{Context, Result};

use super::run::{RunFlags, secrets::provider_key_values};
use super::script;

/// Prints the validated plan inspection as sorted, pretty JSON.
pub async fn run(path: &Path, flags: &RunFlags) -> Result<()> {
    let loaded = script::load_script(path, flags).await?;
    let spec = &loaded.spec;
    let mut known = loaded.secrets;
    if !spec.default_middleware().is_empty()
        || spec
            .agents
            .values()
            .any(|agent| !agent.middleware.resolve(None).is_empty())
    {
        known = provider_key_values(
            &known,
            spec.agents.values().map(|agent| agent.provider.as_str()),
            |name| std::env::var(name).ok(),
        );
    }
    let value = spec
        .to_plan_display_value_with(&known, &loaded.vm.declared().secrets)
        .context("serializing the spec")?;
    let pretty = serde_json::to_string_pretty(&value).context("serializing the spec")?;
    println!("{pretty}");
    Ok(())
}
