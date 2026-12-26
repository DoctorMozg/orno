//! The version, schemas and type declarations the CLI prints.

use super::*;

#[test]
fn prints_version() {
    orno()
        .arg("--version")
        .assert()
        .success()
        .stdout(contains(env!("CARGO_PKG_VERSION")));
}

#[test]
fn schema_matches_the_checked_in_copy() {
    let assert = orno().arg("schema").assert().success();
    let printed: Value = serde_json::from_slice(&assert.get_output().stdout).expect("valid JSON");
    let checked_in =
        std::fs::read_to_string("../../schemas/pipeline.schema.json").expect("checked-in schema");
    assert_eq!(
        printed,
        serde_json::from_str::<Value>(&checked_in).expect("valid JSON")
    );
    assert!(printed["properties"]["budget"].is_object());
}

#[test]
fn events_schema_matches_the_checked_in_copy() {
    let assert = orno().args(["schema", "--events"]).assert().success();
    let printed: Value = serde_json::from_slice(&assert.get_output().stdout).expect("valid JSON");
    let checked_in =
        std::fs::read_to_string("../../schemas/events.schema.json").expect("checked-in schema");
    assert_eq!(
        printed,
        serde_json::from_str::<Value>(&checked_in).expect("valid JSON"),
        "regenerate with `cargo run -p orno -- schema --events > schemas/events.schema.json`"
    );
    assert_eq!(printed["title"], "EventEnvelope");
}

#[test]
fn types_prints_the_orno_module_declarations() {
    orno()
        .arg("types")
        .assert()
        .success()
        .stdout(contains("declare module \"orno\"").and(contains("interface PlanSpec")));
}

#[test]
fn completions_generates_shell_scripts() {
    for shell in ["bash", "zsh"] {
        orno()
            .args(["completions", shell])
            .assert()
            .success()
            .stdout(contains("orno"));
    }
}

#[test]
fn middleware_declarations_are_published_in_schema_and_types() {
    let schema = orno().arg("schema").assert().success();
    let schema: Value = serde_json::from_slice(&schema.get_output().stdout).unwrap();
    assert_eq!(
        schema["properties"]["middleware"]["$ref"],
        schema["$defs"]["AgentConfig"]["properties"]["middleware"]["$ref"]
    );
    assert!(schema["properties"]["middleware"]["$ref"].is_string());
    assert_eq!(schema["$defs"]["DisabledMiddleware"]["const"], false);
    let types = orno().arg("types").assert().success();
    let types = std::str::from_utf8(&types.get_output().stdout).unwrap();
    assert_eq!(types, include_str!("../../../src/orno.d.ts"));
    assert_eq!(types.matches("middleware?: MiddlewareConfig").count(), 2);
    for consumer in ["AgentConfig", "PlanSpec"] {
        assert!(interface_body(types, consumer).contains("middleware?: MiddlewareConfig;"));
    }
    let defs = &schema["$defs"];
    let plugins = defs["MiddlewareConfig"]["properties"].as_object().unwrap();
    let middleware = interface_body(types, "MiddlewareConfig");
    assert_eq!(middleware.matches(';').count(), plugins.len());

    for (plugin, settings) in [
        ("cache_telemetry", "CacheTelemetrySettings"),
        ("command_filter", "CommandFilterSettings"),
        ("compression", "CompressionSettings"),
        ("context_budget", "ContextBudgetSettings"),
        ("pii", "PiiSettings"),
        ("prompt_cache", "PromptCacheSettings"),
    ] {
        let reference = plugins[plugin]["$ref"].as_str().unwrap();
        let name = reference.strip_prefix("#/$defs/").unwrap();
        assert!(middleware.contains(&format!("{plugin}?: {name};")));
        assert_eq!(
            defs[name]["anyOf"],
            json!([
                { "$ref": format!("#/$defs/{settings}") },
                { "$ref": "#/$defs/DisabledMiddleware" }
            ])
        );
        assert_eq!(
            type_alias(types, name),
            format!("{settings} | DisabledMiddleware")
        );
    }
    assert_eq!(plugins.len(), 6);
    assert_eq!(type_alias(types, "DisabledMiddleware"), "false");
    assert_middleware_settings(types);
}

fn interface_body(types: &str, name: &str) -> String {
    let (_, body) = types.split_once(&format!("interface {name} {{\n")).unwrap();
    let (body, _) = body.split_once("\n}").unwrap();
    let mut source = String::new();
    let mut rest = body;
    while let Some((before, comment)) = rest.split_once("/*") {
        source.push_str(before);
        rest = comment.split_once("*/").unwrap().1;
    }
    source.push_str(rest);
    source
        .lines()
        .map(str::trim)
        .filter(|line| !line.is_empty())
        .collect::<Vec<_>>()
        .join(" ")
}

fn type_alias<'a>(types: &'a str, name: &str) -> &'a str {
    let (_, body) = types.split_once(&format!("type {name} = ")).unwrap();
    body.split_once(';').unwrap().0
}

fn assert_middleware_settings(types: &str) {
    for name in [
        "CacheTelemetrySettings",
        "CommandFilterSettings",
        "CompressionSettings",
    ] {
        assert_eq!(type_alias(types, name), "Record<string, never>");
    }
    assert_eq!(
        interface_body(types, "ContextBudgetSettings"),
        "completion_reserve: number; tools?: string[]; window_tokens: number;"
    );
    assert_eq!(
        interface_body(types, "PiiSettings"),
        "fields?: PiiFieldRule[]; recognizers?: PiiRecognizer[];"
    );
    assert_eq!(
        interface_body(types, "PiiFieldRule"),
        "action: PrivacyAction; id: string; pointer: string;"
    );
    assert_eq!(
        type_alias(types, "PiiRecognizer"),
        "BuiltinPiiRecognizer | RegexPiiRecognizer"
    );
    assert_eq!(
        type_alias(types, "BuiltinPiiRecognizer"),
        "EmailPiiRecognizer | LuhnPiiRecognizer"
    );
    for (name, kind) in [
        ("EmailPiiRecognizer", "email"),
        ("LuhnPiiRecognizer", "luhn"),
    ] {
        assert_eq!(
            interface_body(types, name),
            format!("kind: \"{kind}\"; action: PrivacyAction; id: string;")
        );
    }
    assert_eq!(
        interface_body(types, "RegexPiiRecognizer"),
        r#"kind: "regex"; action: PrivacyAction; id: string; pattern: string;"#
    );
    assert_eq!(type_alias(types, "PrivacyAction"), r#""redact" | "block""#);
    assert_eq!(
        interface_body(types, "PromptCacheSettings"),
        "ttl?: CacheTtl;"
    );
    assert_eq!(type_alias(types, "CacheTtl"), r#""5m" | "1h""#);
}
