use anyhow::Result;

/// Declarations for everything a pipeline script can reach: the `orno`
/// module, the `ctx` of `run()` and the shape `plan()` returns.
pub(super) const ORNO_D_TS: &str = include_str!("../orno.d.ts");

pub fn run() -> Result<()> {
    print!("{ORNO_D_TS}");
    Ok(())
}

#[cfg(test)]
mod tests;
