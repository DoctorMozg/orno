use std::path::Path;

use anyhow::{Context, Result};
use orno_core::events::Redactor;

use super::run::RunFlags;
use super::run::secrets::redaction_values;
use super::script;

/// Prints the validated spec as pretty JSON; the maps are ordered, so two
/// runs of one pipeline print the same bytes.
pub fn run(path: &Path, flags: &RunFlags) -> Result<()> {
    let loaded = script::load_script(path, flags)?;
    let mut value = loaded
        .spec
        .to_plan_display_value()
        .context("serializing the spec")?;
    Redactor::new(&redaction_values(&loaded.spec, &loaded.secrets)).redact_json(&mut value);
    value.sort_all_objects();
    let pretty = serde_json::to_string_pretty(&value).context("serializing the spec")?;
    println!("{pretty}");
    Ok(())
}
