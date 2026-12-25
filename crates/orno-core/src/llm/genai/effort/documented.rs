//! Documented reasoning-effort capability tables used when metadata probing is absent or misses.

use crate::llm::{ProviderDescriptor, ProviderProtocol};

use super::capabilities::{Capabilities, Level, RequestFormat};

fn is_family(model: &str, family: &str) -> bool {
    model == family
        || model
            .strip_prefix(family)
            .and_then(|suffix| suffix.strip_prefix('-'))
            .is_some_and(|date| match date.as_bytes() {
                [y @ .., b'-', m1, m2, b'-', d1, d2] if y.len() == 4 => {
                    y.iter().chain([m1, m2, d1, d2]).all(u8::is_ascii_digit)
                },
                digits if digits.len() == 8 => digits.iter().all(u8::is_ascii_digit),
                _ => false,
            })
}

pub(super) fn documented(provider: &str, model: &str) -> Option<Capabilities> {
    let descriptor = ProviderDescriptor::builtin(provider)?;
    if descriptor.is_gateway() {
        let (vendor, model) = model.split_once('/')?;
        // A gateway's Claude controls can differ from the Messages API.
        return ProviderDescriptor::builtin(vendor)
            .filter(|vendor| {
                vendor.protocol() == Some(ProviderProtocol::OpenAi) && !vendor.is_gateway()
            })
            .and_then(|_| documented_for(ProviderProtocol::OpenAi, model));
    }
    documented_for(descriptor.protocol()?, model)
}

fn documented_for(protocol: ProviderProtocol, model: &str) -> Option<Capabilities> {
    match protocol {
        ProviderProtocol::OpenAi => openai_documented(model),
        ProviderProtocol::Anthropic => anthropic_documented(model),
        ProviderProtocol::Ollama => matches!(model.split(':').next(), Some("gpt-oss")).then(|| {
            Capabilities::new(
                RequestFormat::OllamaLevel,
                &[Level::Low, Level::Medium, Level::High],
            )
        }),
    }
}

fn openai_documented(model: &str) -> Option<Capabilities> {
    use Level::{High, Low, Max, Medium, Minimal, Off, XHigh};
    let family = |families: &[&str]| families.iter().any(|name| is_family(model, name));
    let levels: &[Level] =
        if family(&["gpt-6.2-astra", "gpt-6.2-sol", "gpt-6-astra", "gpt-6.1-sol"]) {
            &[Low, Medium, High, XHigh, Max]
        } else if family(&["gpt-6-sol", "gpt-6-luna", "gpt-6.1-terra"]) {
            &[Off, Low, Medium, High, XHigh, Max]
        } else if family(&[
            "gpt-5.2",
            "gpt-5.4",
            "gpt-5.4-mini",
            "gpt-5.4-nano",
            "gpt-5.5",
        ]) {
            &[Off, Low, Medium, High, XHigh]
        } else if family(&["gpt-5.1"]) {
            &[Off, Low, Medium, High]
        } else if family(&["gpt-5", "gpt-5-mini", "gpt-5-nano"]) {
            &[Minimal, Low, Medium, High]
        } else if family(&["o1", "o3", "o3-mini", "o4-mini"]) {
            &[Low, Medium, High]
        } else {
            return None;
        };
    Some(Capabilities::new(RequestFormat::Completions, levels))
}

pub(super) fn anthropic_always_thinks(model: &str) -> bool {
    model.starts_with("claude-fable-")
        || model.starts_with("claude-mythos-")
        || is_family(model, "claude-opus-5-5")
        || is_family(model, "claude-sonnet-5-5")
}

fn anthropic_documented(model: &str) -> Option<Capabilities> {
    use Level::{High, Low, Max, Medium, Off, XHigh};
    let family = |families: &[&str]| families.iter().any(|name| is_family(model, name));
    let (format, levels): (_, &[Level]) = if anthropic_always_thinks(model) {
        (
            RequestFormat::AnthropicEffort { adaptive: true },
            &[Low, Medium, High, XHigh, Max],
        )
    } else if family(&[
        "claude-opus-4-7",
        "claude-opus-4-8",
        "claude-opus-5",
        "claude-haiku-5-5",
        "claude-sonnet-5",
    ]) {
        (
            RequestFormat::AnthropicEffort { adaptive: true },
            &[Off, Low, Medium, High, XHigh, Max],
        )
    } else if family(&["claude-opus-4-6", "claude-sonnet-4-6"]) {
        (
            RequestFormat::AnthropicEffort { adaptive: true },
            &[Off, Low, Medium, High, Max],
        )
    } else if family(&["claude-opus-4-5"]) {
        (
            RequestFormat::AnthropicEffort { adaptive: false },
            &[Off, Low, Medium, High],
        )
    } else if family(&[
        "claude-haiku-4-5",
        "claude-sonnet-4-5",
        "claude-opus-4-1",
        "claude-opus-4",
        "claude-sonnet-4",
        "claude-3-7-sonnet",
    ]) {
        (RequestFormat::AnthropicBudget, &[Off, Low, Medium, High])
    } else {
        return None;
    };
    Some(Capabilities::new(format, levels))
}
