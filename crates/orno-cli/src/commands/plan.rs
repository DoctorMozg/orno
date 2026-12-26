use std::path::Path;

use anyhow::{Context, Result};

use super::run::{flags::RunFlags, secrets::host_env};
use super::script;

/// Prints the validated plan inspection as sorted, pretty JSON.
pub async fn run(path: &Path, flags: &RunFlags) -> Result<()> {
    let loaded = script::load_script(path, flags).await?;
    let value = loaded
        .spec
        .to_plan_display_value_with_env(&loaded.secrets, &loaded.vm.declared().secrets, host_env)
        .context("serializing the spec")?;
    let pretty = serde_json::to_string_pretty(&value).context("serializing the spec")?;
    println!("{pretty}");
    Ok(())
}
