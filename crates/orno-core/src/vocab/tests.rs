use super::*;

#[test]
fn vocab_display_markers_effort_and_builtin_effect_cover_all_variants() {
    for (kind, expected) in [
        (BudgetKind::Tokens, "tokens"),
        (BudgetKind::ToolCalls, "tool_calls"),
        (BudgetKind::Cost, "cost"),
        (BudgetKind::AgentCalls, "agent_calls"),
        (BudgetKind::CmdCalls, "cmd_calls"),
        (BudgetKind::WallClock, "wall_clock"),
        (BudgetKind::Worktrees, "worktrees"),
    ] {
        assert_eq!(kind.to_string(), expected);
    }

    for (effort, expected) in [
        (Effort::None, "NONE"),
        (Effort::Low, "LOW"),
        (Effort::Medium, "MEDIUM"),
        (Effort::High, "HIGH"),
        (Effort::XHigh, "XHIGH"),
        (Effort::Max, "MAX"),
    ] {
        assert_eq!(effort.as_str(), expected);
        let parsed: Effort = serde_json::from_str(&format!("\"{}\"", expected.to_lowercase()))
            .expect("case-insensitive effort");
        assert_eq!(parsed, effort);
    }
    let err = serde_json::from_str::<Effort>("\"ultra\"").expect_err("unknown effort");
    assert!(err.to_string().contains("unknown effort `ultra`"), "{err}");

    assert_eq!(EntityType::Field.marker(), "[REDACTED:FIELD]");
    assert_eq!(EntityType::Email.marker(), "[REDACTED:EMAIL]");
    assert_eq!(EntityType::Luhn.marker(), "[REDACTED:LUHN]");
    assert_eq!(EntityType::Regex.marker(), "[REDACTED:REGEX]");

    assert_eq!(builtin_effect("Read"), Some(ToolEffect::ReadOnly));
    assert_eq!(builtin_effect("Write"), Some(ToolEffect::Mutations));
    assert_eq!(builtin_effect("UnknownBuiltin"), None);
}
