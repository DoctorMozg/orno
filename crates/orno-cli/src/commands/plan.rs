use std::path::Path;

use anyhow::{Context, Result};

use super::run::{RunFlags, secrets::host_env};
use super::script;

/// Prints the validated plan inspection as sorted, pretty JSON.
pub async fn run(path: &Path, flags: &RunFlags) -> Result<()> {
    let loaded = script::load_script(path, flags).await?;
    let spec = &loaded.spec;
    let configured = !spec.default_middleware().is_empty()
        || spec.agents.keys().any(|name| {
            spec.resolved_middleware(name)
                .is_some_and(|policy| !policy.is_empty())
        });
    let lookup = |name: &str| {
        // Legacy inspection is independent of provider credentials outside the plan.
        let passed_to_bash = spec.agents.values().any(|agent| {
            agent
                .policy
                .bash_env
                .pass
                .iter()
                .any(|passed| passed == name)
        });
        if configured || passed_to_bash {
            host_env(name)
        } else {
            None
        }
    };
    let value = spec
        .to_plan_display_value_with_env(&loaded.secrets, &loaded.vm.declared().secrets, lookup)
        .context("serializing the spec")?;
    let pretty = serde_json::to_string_pretty(&value).context("serializing the spec")?;
    println!("{pretty}");
    Ok(())
}
