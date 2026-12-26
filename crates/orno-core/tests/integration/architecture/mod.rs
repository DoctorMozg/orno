//! Fixed structural invariants across `orno-core` and `orno-cli`.
//!
//! Enforces:
//! - Acyclic module layering in both `orno-core` and `orno-cli`.
//! - Fixed 400-line production file limit (sole named exemption: `events/event.rs` <= 444).
//! - Fixed 800-line test file limit across unit and integration tests.
//! - Non-data type guard: no production struct has both > 15 fields and > 30 inherent methods.
//! - No inline `#[cfg(test)]` modules inside production source files.

mod graph;
mod parse;
mod type_shape;

use std::collections::{BTreeMap, BTreeSet};
use std::fmt::Write as _;
use std::fs;
use std::path::PathBuf;

use rstest::rstest;
use tempfile::tempdir;

use graph::{
    build_module_graph, collect_crate_layout, collect_crate_layout_from, find_cycle, imported_paths,
};
use parse::{code_only, production_lines, test_modules};
use type_shape::count_struct_fields_and_methods;

/// Modules of `orno-core`, lowest first. A module may import only those before it.
const CORE_LAYERS: [&str; 17] = [
    "vocab",
    "error",
    "util",
    "control",
    "events",
    "privacy",
    "llm",
    "middleware",
    "sandbox",
    "pipeline",
    "mcp",
    "tool",
    "validate",
    "agent",
    "node",
    "script",
    "execution",
];

/// Top-level modules of `orno-cli`, lowest first.
const CLI_LAYERS: [&str; 3] = ["tracing_setup", "cli", "commands"];

const MAX_PRODUCTION_LINES: usize = 400;
const MAX_TEST_LINES: usize = 800;
const MAX_STRUCT_FIELDS: usize = 15;
const MAX_STRUCT_METHODS: usize = 30;

/// Sole named production file exemption (wire `Event` enum).
const EXEMPT_PRODUCTION_FILES: &[(&str, usize)] = &[("orno-core/src/events/event.rs", 444)];

const CRATES: [(&str, &str); 2] = [("orno-core", "lib.rs"), ("orno-cli", "main.rs")];

fn layer(layers: &[&str], module: &str) -> usize {
    layers
        .iter()
        .position(|name| *name == module)
        .unwrap_or_else(|| panic!("add module `{module}` to layer table"))
}

fn check_top_layers(krate: &str, root_file: &str, layers: &[&str], strip_pub_reexports: bool) {
    let layout = collect_crate_layout(krate, root_file);
    let root_rel = format!("{krate}/src/{root_file}");
    let root_inline: Vec<_> = layout
        .units
        .iter()
        .filter(|u| !u.module_path.is_empty() && u.file_path == root_rel)
        .map(|u| u.module_path.join("::"))
        .collect();
    assert!(
        root_inline.is_empty(),
        "move {root_inline:?} out of {root_file}"
    );
    let mut found: BTreeMap<(String, String), BTreeSet<String>> = BTreeMap::new();
    for unit in &layout.units {
        let Some(from) = unit.module_path.first() else {
            continue;
        };
        let from_layer = layer(layers, from);
        for path in imported_paths(unit, strip_pub_reexports) {
            let Some(to) = path.first() else { continue };
            if layers.contains(&to.as_str()) && to != from && layer(layers, to) > from_layer {
                found
                    .entry((from.clone(), to.clone()))
                    .or_default()
                    .insert(unit.file_path.clone());
            }
        }
    }
    let problems: Vec<_> = found
        .iter()
        .map(|((from, to), files)| {
            format!("{krate}: `{from}` must not import higher layer `{to}`: {files:?}")
        })
        .collect();
    assert!(problems.is_empty(), "{}", problems.join("\n"));
}

#[test]
fn modules_import_only_lower_layers() {
    check_top_layers("orno-core", "lib.rs", &CORE_LAYERS, true);
}

#[test]
fn cli_modules_are_acyclic() {
    check_top_layers("orno-cli", "main.rs", &CLI_LAYERS, false);

    let layout = collect_crate_layout("orno-cli", "main.rs");
    let edges = build_module_graph(&layout.units, false);
    if let Some(cycle) = find_cycle(&edges) {
        panic!(
            "orno-cli production module cycle detected: {}",
            cycle.join(" -> ")
        );
    }
}

#[test]
fn production_files_stay_within_the_line_limit() {
    let exemptions: BTreeMap<_, _> = EXEMPT_PRODUCTION_FILES.iter().copied().collect();
    let sizes: BTreeMap<_, _> = CRATES
        .into_iter()
        .flat_map(|(krate, root)| collect_crate_layout(krate, root).production_files)
        .map(|file| (file.path, file.lines.len()))
        .collect();

    let mut problems = Vec::new();
    for (path, &size) in &sizes {
        let limit = exemptions
            .get(path.as_str())
            .copied()
            .unwrap_or(MAX_PRODUCTION_LINES);
        if size > limit {
            problems.push(format!(
                "{path} has {size} production lines, the limit is {limit}"
            ));
        }
    }
    for (path, limit) in &exemptions {
        let size = sizes.get(*path).copied().unwrap_or(0);
        if size <= MAX_PRODUCTION_LINES {
            problems.push(format!("{path} is within the limit, remove its exemption"));
        } else if size < *limit {
            problems.push(format!("lower the {path} exemption from {limit} to {size}"));
        }
    }
    assert!(problems.is_empty(), "{}", problems.join("\n"));
}

#[test]
fn test_files_stay_within_the_line_limit() {
    let problems: Vec<_> = CRATES
        .into_iter()
        .flat_map(|(krate, root)| collect_crate_layout(krate, root).test_files)
        .filter(|(_, lines)| *lines > MAX_TEST_LINES)
        .map(|(path, lines)| {
            format!("{path} has {lines} lines, the test limit is {MAX_TEST_LINES}")
        })
        .collect();
    assert!(problems.is_empty(), "{}", problems.join("\n"));
}

#[test]
fn no_non_data_type_exceeds_field_and_method_limits() {
    let mut problems = Vec::new();
    for (krate, root) in CRATES {
        let layout = collect_crate_layout(krate, root);
        let counts = count_struct_fields_and_methods(&layout.units);
        for (name, (field_count, path)) in counts.fields {
            let method_count = counts.methods.get(&name).copied().unwrap_or(0);
            if field_count > MAX_STRUCT_FIELDS && method_count > MAX_STRUCT_METHODS {
                problems.push(format!(
                    "{path}: `{name}` has {field_count} fields (>{MAX_STRUCT_FIELDS}) and \
                     {method_count} inherent methods (>{MAX_STRUCT_METHODS})"
                ));
            }
        }
    }
    assert!(problems.is_empty(), "{}", problems.join("\n"));
}

#[test]
fn unit_tests_live_outside_the_source_file() {
    let problems: Vec<_> = CRATES
        .into_iter()
        .flat_map(|(krate, root)| collect_crate_layout(krate, root).production_files)
        .flat_map(|file| {
            file.inline_tests
                .iter()
                .map(|module| {
                    format!(
                        "{}: move test module `{}` to its own file",
                        file.path,
                        module.display()
                    )
                })
                .collect::<Vec<_>>()
        })
        .collect();
    assert!(problems.is_empty(), "{}", problems.join("\n"));
}

#[test]
fn source_graph_catches_scoped_reexport_path_and_inline_cycles() {
    let dir = tempdir().expect("tempdir");
    let src = dir.path().join("synth/src");
    fs::create_dir_all(src.join("support")).expect("mkdir");
    fs::write(src.join("main.rs"), "mod a;\nmod b;\nmod tests;\n").expect("write");
    fs::write(
        src.join("a.rs"),
        "pub(super) use crate::b::sub::B;\n\
         #[cfg(test)]\n#[path = \"support/unit.rs\"]\nmod unit_tests;\n\
         #[cfg(test)]\nuse crate::tests::ONLY_TEST;\n\
         mod inner {\n    use super::X;\n}\n",
    )
    .expect("write");
    fs::write(src.join("b.rs"), "#[path = \"b_real.rs\"]\npub mod sub;\n").expect("write");
    fs::write(
        src.join("b_real.rs"),
        "use crate::a::inner;\npub(in crate::b) struct B;\n",
    )
    .expect("write");
    fs::write(src.join("tests.rs"), "pub const ONLY_TEST: usize = 1;\n").expect("write");
    fs::write(src.join("support/unit.rs"), "fn test_helper() {}\n").expect("write");

    let layout = collect_crate_layout_from(dir.path(), "synth", "main.rs");
    let prod_paths: BTreeSet<_> = layout
        .production_files
        .iter()
        .map(|f| f.path.as_str())
        .collect();
    assert!(prod_paths.contains("synth/src/tests.rs"));
    assert!(!prod_paths.contains("synth/src/support/unit.rs"));
    assert!(
        layout
            .test_files
            .iter()
            .any(|(p, _)| p == "synth/src/support/unit.rs")
    );

    let edges = build_module_graph(&layout.units, false);
    assert!(
        edges["a"].contains("b::sub"),
        "scoped re-export edge: {edges:?}"
    );
    assert!(
        !edges["a"].contains("tests"),
        "cfg(test) import leaked: {edges:?}"
    );
    assert!(
        edges["a::inner"].contains("a"),
        "inline super:: edge: {edges:?}"
    );
    assert!(
        edges["b::sub"].contains("a::inner"),
        "#[path] module edge: {edges:?}"
    );
    assert!(
        !edges["b::sub"].contains("b"),
        "pub(in crate::b) must not add edge: {edges:?}"
    );
    let cycle = find_cycle(&edges).expect("cycle must be detected");
    assert!(cycle.contains(&"a".to_owned()) && cycle.contains(&"b::sub".to_owned()));
}

#[test]
fn source_graph_handles_self_aliases_shared_paths_const_generics_and_unicode() {
    let dir = tempdir().expect("tempdir");
    let src = dir.path().join("edge/src");
    fs::create_dir_all(src.join("parent")).expect("mkdir");
    fs::write(
        src.join("main.rs"),
        "mod parent;\nmod target;\n\
         #[path = \"shared.rs\"]\nmod s1;\n#[path = \"shared.rs\"]\nmod s2;\n\
         #[cfg(test)]\n#[path = \"shared_test.rs\"]\nmod t1;\n\
         #[cfg(test)]\n#[path = \"shared_test.rs\"]\nmod t2;\n",
    )
    .expect("write");
    fs::write(
        src.join("parent/mod.rs"),
        "mod child;\npub use child::State;\n\
         #[cfg(test)]\nfn helper() -> Wrapper<{ 1 }> { crate::target::call(); }\n\
         fn café() {}\n",
    )
    .expect("write");
    fs::write(
        src.join("parent/child.rs"),
        "pub struct State;\nuse self::State as LocalState;\n",
    )
    .expect("write");
    fs::write(src.join("shared.rs"), "use crate::target::call;\n").expect("write");
    fs::write(src.join("shared_test.rs"), "fn shared_test() {}\n").expect("write");
    fs::write(src.join("target.rs"), "pub fn call() {}\n").expect("write");

    let layout = collect_crate_layout_from(dir.path(), "edge", "main.rs");
    assert_eq!(
        layout
            .production_files
            .iter()
            .filter(|f| f.path == "edge/src/shared.rs")
            .count(),
        1
    );
    assert_eq!(
        layout
            .test_files
            .iter()
            .filter(|(p, _)| p == "edge/src/shared_test.rs")
            .count(),
        1
    );
    let edges = build_module_graph(&layout.units, false);
    assert!(!edges["parent::child"].contains("parent"), "{edges:?}");
    assert!(!edges["parent"].contains("target"), "{edges:?}");
    assert!(edges["s1"].contains("target"), "{edges:?}");
    assert!(edges["s2"].contains("target"), "{edges:?}");
    assert!(find_cycle(&edges).is_none(), "false cycle: {edges:?}");
}

#[test]
fn type_shape_detector_handles_tuples_hrtb_scoping_and_macros() {
    let dir = tempdir().expect("tempdir");
    let src = dir.path().join("shape/src");
    fs::create_dir_all(src.join("alpha")).expect("mkdir");
    fs::write(src.join("lib.rs"), "mod alpha;\nmod beta;\n").expect("write");

    let mut alpha = String::from("mod extra;\npub struct TupleGod<F>(");
    for i in 0..16 {
        write!(alpha, "usize, /* f{i} */ ").expect("write");
    }
    alpha.push_str(");\nimpl<F: for<'a> Fn(&'a str) -> &'a str> TupleGod<F> {\n");
    for i in 0..16 {
        writeln!(alpha, "    fn m{i}(&self) {{}}").expect("write");
    }
    alpha.push_str("    #[cfg(test)]\n    fn ignored_test(&self) {}\n");
    alpha.push_str("    discard!(fn fake_macro(&self));\n}\n");
    alpha.push_str("impl<F> Trait for TupleGod<F> { fn trait_m(&self) {} }\n");
    alpha.push_str("pub struct State { a: usize }\nimpl State {\n");
    for i in 0..20 {
        writeln!(alpha, "    fn a{i}(&self) {{}}").expect("write");
    }
    alpha.push_str("}\n");

    let mut extra = String::from(
        "fn r#use () {}\nfn café() {}\n\
         use super::{State, TupleGod};\n\
         fn local_shadow() { use crate::beta::State; let _ = State { a: 0 }; }\n\
         impl State { fn a_extra(&self) {} }\n\
         impl<F> TupleGod<F> where F: for<'a> Fn(&'a str) {\n",
    );
    for i in 16..31 {
        writeln!(extra, "    fn m{i}(&self) {{}}").expect("write");
    }
    extra.push_str("}\n");

    let mut beta = String::from("pub struct State { a: usize }\nimpl State {\n");
    for i in 0..20 {
        writeln!(beta, "    fn b{i}(&self) {{}}").expect("write");
    }
    beta.push_str("}\n");

    fs::write(src.join("alpha/mod.rs"), alpha).expect("write");
    fs::write(src.join("alpha/extra.rs"), extra).expect("write");
    fs::write(src.join("beta.rs"), beta).expect("write");

    let layout = collect_crate_layout_from(dir.path(), "shape", "lib.rs");
    let counts = count_struct_fields_and_methods(&layout.units);
    assert_eq!(counts.fields["alpha::TupleGod"].0, 16);
    assert_eq!(counts.methods["alpha::TupleGod"], 31);
    assert_eq!(counts.methods["alpha::State"], 21);
    assert_eq!(counts.methods["beta::State"], 20);
}

#[rstest]
#[case::plain("#[cfg(test)]\nmod tests {", &["tests"])]
#[case::empty("#[cfg(test)]\nmod tests {}", &["tests"])]
#[case::test_listed_last("#[cfg(all(unix, test))]\nmod tests {", &["tests"])]
#[case::nested("mod unix {\n    #[cfg(test)]\n    mod tests {", &["unix/tests"])]
#[case::comment_between("#[cfg(test)]\n/// Why.\nmod tests {", &["tests"])]
#[case::broken_attribute("#[cfg(test)]\n#[expect(\n    lint\n)]\nmod tests {", &["tests"])]
#[case::bracket_in_string("#[cfg(test)]\n#[doc = \"[\"]\nmod tests {", &["tests"])]
#[case::broken_gate("#[cfg(all(\n    test,\n    any(unix, windows)\n))]\nmod tests {", &["tests"])]
#[case::broken_platform_gate("#[cfg(test)]\n#[cfg(not(all(\n    unix\n)))]\nmod tests;", &["tests"])]
#[case::comment_in_gate("#[cfg(any(\n    unix, // ),test,(\n    windows,\n))]\nmod platform;", &[])]
#[case::open_bracket_in_doc("#[cfg(test)]\n#[doc = \"a [\nb\"]\nmod tests {", &["tests"])]
#[case::closed_bracket_in_doc("#[cfg(test)]\n#[doc = \"a ]\nb\"]\nmod tests {", &["tests"])]
#[case::block_comment_between("#[cfg(test)]\n/* mod a;\n*/\nmod tests {", &["tests"])]
#[case::gate_in_raw_string("const A: &str = r#\"\n#[cfg(test)]\nmod a {}\n\"#;", &[])]
#[case::only_allows_test("#[cfg(any(unix, test))]\nmod support {", &[])]
#[case::without_test("#[cfg(not(test))]\nmod support {", &[])]
#[case::gated_item_before_module("#[cfg(test)]\npub const HELP: &str = \"mod a;\";\nmod a;", &[])]
fn test_modules_are_recognized(#[case] text: &str, #[case] expected: &[&str]) {
    let found: Vec<_> = test_modules(text)
        .into_iter()
        .map(|module| module.path)
        .collect();
    assert_eq!(
        found,
        expected.iter().map(PathBuf::from).collect::<Vec<_>>()
    );
}

#[test]
fn code_after_an_empty_test_module_still_counts() {
    let text = "#[cfg(test)]\nmod tests {}\nfn kept() {\n}";
    assert_eq!(production_lines(text), ["fn kept() {", "}"]);
}

#[test]
fn a_brace_in_a_test_string_does_not_end_the_module() {
    let text = "#[cfg(test)]\nmod tests {\n    const A: &str = r\"\n}\n\";\n}\nfn kept() {}";
    assert_eq!(production_lines(text), ["fn kept() {}"]);
}

#[rstest]
#[case::line_comment("a // b\nc", "a     \nc")]
#[case::nested_block_comment("a /* /* b */ c */ d", "a                 d")]
#[case::escaped_quote(r#"a("\"b") c"#, "a(     ) c")]
#[case::raw_string("a(r#\"b\" c\"#) d", "a(         ) d")]
#[case::raw_identifier("r#mod a", "r#mod a")]
#[case::quote_character("a('\"') b", "a(   ) b")]
#[case::escaped_character(r"a('\'') b", "a(    ) b")]
#[case::lifetime("fn a<'b>(c: &'b str)", "fn a<'b>(c: &'b str)")]
fn comments_and_literals_are_blanked(#[case] text: &str, #[case] expected: &str) {
    assert_eq!(code_only(text), expected);
}
