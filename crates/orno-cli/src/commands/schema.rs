use anyhow::Result;

pub fn run(events: bool) -> Result<()> {
    let s = if events {
        orno_core::events_json_schema_string()?
    } else {
        orno_core::pipeline_json_schema_string()?
    };
    println!("{s}");
    Ok(())
}
