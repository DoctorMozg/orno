//! Parsing of provider metadata responses into [`Capabilities`].

use serde_json::Value;

use super::capabilities::{Capabilities, LEVELS, Level, RequestFormat};
use super::documented::anthropic_always_thinks;

fn named_levels(values: &[Value]) -> impl Iterator<Item = Level> {
    values.iter().filter_map(|value| {
        LEVELS
            .iter()
            .find(|(keyword, _)| value.as_str() == Some(keyword))
            .map(|(_, level)| *level)
    })
}

pub(super) fn router_metadata(data: &Value, model: &str) -> Option<Capabilities> {
    let model = data["data"]
        .as_array()?
        .iter()
        .find(|entry| entry["id"].as_str() == Some(model))?;
    let reasoning = model["reasoning"].as_object()?;
    let mandatory = reasoning
        .get("mandatory")
        .and_then(Value::as_bool)
        .unwrap_or(false);
    let mut levels = match reasoning.get("supported_efforts") {
        Some(Value::Null) => LEVELS.iter().map(|(_, level)| *level).collect(),
        Some(values) => named_levels(values.as_array()?).collect::<Vec<_>>(),
        None => Vec::new(),
    };
    if mandatory {
        levels.retain(|&level| level != Level::Off);
    }
    Some(Capabilities {
        levels,
        format: RequestFormat::Completions,
    })
}

pub(super) fn ollama_metadata(data: &Value) -> Option<Capabilities> {
    let values = data["thinking"]["values"].as_array()?;
    let mut levels: Vec<_> = named_levels(values)
        .filter(|level| matches!(level, Level::Low | Level::Medium | Level::High | Level::Max))
        .collect();
    let format = if levels.is_empty() && values.contains(&Value::Bool(true)) {
        levels.push(Level::High);
        RequestFormat::OllamaSwitch
    } else {
        RequestFormat::OllamaLevel
    };
    if !levels.is_empty() && values.contains(&Value::Bool(false)) {
        levels.push(Level::Off);
    }
    Some(Capabilities { levels, format })
}

pub(super) fn anthropic_metadata(data: &Value, model: &str) -> Option<Capabilities> {
    let capabilities = data["capabilities"].as_object()?;
    let effort = capabilities.get("effort")?;
    let thinking = &capabilities.get("thinking")?["types"];
    let resolved_model = data["id"].as_str().unwrap_or(model);
    let mut levels: Vec<_> = LEVELS
        .iter()
        .filter_map(|(name, level)| {
            effort[*name]["supported"]
                .as_bool()
                .unwrap_or(false)
                .then_some(*level)
        })
        .collect();
    let format = if levels.is_empty() && thinking["enabled"]["supported"] == true {
        levels.extend([Level::Low, Level::Medium, Level::High]);
        RequestFormat::AnthropicBudget
    } else {
        RequestFormat::AnthropicEffort {
            adaptive: thinking["adaptive"]["supported"] == true,
        }
    };
    // The metadata schema can advertise the disabled type even for models
    // that reject it. Use the documented restriction for always-on families.
    if thinking["disabled"]["supported"] == true && !anthropic_always_thinks(resolved_model) {
        levels.push(Level::Off);
    }
    Some(Capabilities { levels, format })
}
