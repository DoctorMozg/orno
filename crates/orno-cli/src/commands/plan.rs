use std::path::Path;

use anyhow::{Context, Result};

use super::run::RunFlags;
use super::script;

/// Prints the validated spec as pretty JSON; the maps are ordered, so two
/// runs of one pipeline print the same bytes.
pub fn run(path: &Path, flags: &RunFlags) -> Result<()> {
    let spec = script::load_spec(path, flags)?;
    let mut value = spec.to_plan_value().context("serializing the spec")?;
    value.sort_all_objects();
    let pretty = serde_json::to_string_pretty(&value).context("serializing the spec")?;
    println!("{pretty}");
    Ok(())
}
