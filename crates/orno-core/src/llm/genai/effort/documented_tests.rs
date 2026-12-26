use super::capabilities::{Level, RequestFormat};
use super::documented::{anthropic_always_thinks, documented};

#[test]
fn openai_ollama_and_gateway_documented_tables_return_exact_levels() {
    use Level::{High, Low, Max, Medium, Minimal, Off, XHigh};

    let openai_cases: &[(&str, &[Level])] = &[
        ("gpt-6.2-sol", &[Low, Medium, High, XHigh, Max]),
        ("gpt-6.2-astra-2026-06-01", &[Low, Medium, High, XHigh, Max]),
        ("gpt-6-sol", &[Off, Low, Medium, High, XHigh, Max]),
        ("gpt-6-luna-20260501", &[Off, Low, Medium, High, XHigh, Max]),
        ("gpt-5.4", &[Off, Low, Medium, High, XHigh]),
        ("gpt-5.1", &[Off, Low, Medium, High]),
        ("gpt-5-mini", &[Minimal, Low, Medium, High]),
        ("o3-mini", &[Low, Medium, High]),
    ];
    for &(model, expected) in openai_cases {
        let caps = documented("openai", model).expect(model);
        assert!(matches!(caps.format, RequestFormat::Completions), "{model}");
        assert_eq!(caps.levels.as_slice(), expected, "{model}");
    }
    assert!(documented("openai", "gpt-5.4-preview").is_none());
    assert!(documented("openai", "gpt-4o").is_none());

    let ollama = documented("ollama", "gpt-oss:20b").expect("gpt-oss");
    assert!(matches!(ollama.format, RequestFormat::OllamaLevel));
    assert_eq!(ollama.levels.as_slice(), &[Low, Medium, High]);
    assert!(documented("ollama", "llama3:8b").is_none());

    let gateway = documented("openrouter", "openai/gpt-5.4").expect("gateway openai");
    assert!(matches!(gateway.format, RequestFormat::Completions));
    assert_eq!(gateway.levels.as_slice(), &[Off, Low, Medium, High, XHigh]);
    assert!(documented("openrouter", "anthropic/claude-opus-4-6").is_none());
    assert!(documented("openrouter", "openrouter/gpt-5.4").is_none());
    assert!(documented("openrouter", "no-vendor-slash").is_none());
    assert!(documented("unknown-provider", "gpt-5.4").is_none());
}

#[test]
fn anthropic_documented_tables_return_exact_formats_and_levels() {
    use Level::{High, Low, Max, Medium, Off, XHigh};

    let cases: &[(&str, bool, bool, &[Level])] = &[
        (
            "claude-fable-1",
            true,
            true,
            &[Low, Medium, High, XHigh, Max],
        ),
        (
            "claude-mythos-2",
            true,
            true,
            &[Low, Medium, High, XHigh, Max],
        ),
        (
            "claude-opus-5-5",
            true,
            true,
            &[Low, Medium, High, XHigh, Max],
        ),
        (
            "claude-sonnet-5-5-20260701",
            true,
            true,
            &[Low, Medium, High, XHigh, Max],
        ),
        (
            "claude-opus-4-7",
            true,
            true,
            &[Off, Low, Medium, High, XHigh, Max],
        ),
        (
            "claude-opus-4-6",
            true,
            true,
            &[Off, Low, Medium, High, Max],
        ),
        ("claude-opus-4-5", true, false, &[Off, Low, Medium, High]),
        (
            "claude-3-7-sonnet-20250219",
            false,
            false,
            &[Off, Low, Medium, High],
        ),
    ];
    for &(model, is_effort, adaptive, expected) in cases {
        let caps = documented("anthropic", model).expect(model);
        let format_ok = if is_effort {
            matches!(caps.format, RequestFormat::AnthropicEffort { adaptive: a } if a == adaptive)
        } else {
            matches!(caps.format, RequestFormat::AnthropicBudget)
        };
        assert!(format_ok, "{model}");
        assert_eq!(caps.levels.as_slice(), expected, "{model}");
    }
    assert!(anthropic_always_thinks("claude-fable-1"));
    assert!(anthropic_always_thinks("claude-opus-5-5"));
    assert!(!anthropic_always_thinks("claude-opus-4-6"));
    assert!(documented("anthropic", "claude-3-haiku").is_none());
}
