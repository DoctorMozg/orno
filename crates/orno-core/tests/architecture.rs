//! Keeps the module layering and file sizes from getting worse.
//!
//! Both tables list what still breaks the rules. Lower or remove entries, never raise or add one.

use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::path::{Path, PathBuf};

use rstest::rstest;

/// Modules of `orno-core`, lowest first. A module may import only those before it.
const LAYERS: [&str; 13] = [
    "error",
    "util",
    "pipeline",
    "sandbox",
    "events",
    "llm",
    "middleware",
    "mcp",
    "tool",
    "agent",
    "node",
    "script",
    "execution",
];

/// Imports that point up the layers: importer, imported module, number of files that do it.
const UPWARD_IMPORTS: &[(&str, &str, usize)] = &[
    ("error", "events", 1),
    ("error", "middleware", 1),
    ("events", "execution", 1),
    ("events", "llm", 2),
    ("events", "middleware", 3),
    ("llm", "middleware", 4),
    ("mcp", "execution", 1),
    ("mcp", "tool", 2),
    ("middleware", "agent", 2),
    ("pipeline", "agent", 1),
    ("pipeline", "events", 2),
    ("pipeline", "llm", 3),
    ("pipeline", "middleware", 3),
    ("pipeline", "sandbox", 3),
    ("pipeline", "tool", 3),
    ("script", "execution", 1),
    ("tool", "agent", 2),
    ("tool", "execution", 4),
    ("tool", "node", 1),
];

const MAX_PRODUCTION_LINES: usize = 400;

/// Files over the limit, with the most production lines each may have.
const OVERSIZED_FILES: &[(&str, usize)] = &[
    ("orno-cli/src/commands/run/js.rs", 1_280),
    ("orno-cli/src/commands/run/sdk.rs", 2_543),
    ("orno-cli/src/commands/run/sdk_out.rs", 791),
    ("orno-core/src/agent/loop_agent/compaction.rs", 470),
    ("orno-core/src/agent/loop_agent/mod.rs", 617),
    ("orno-core/src/agent/loop_agent/policy.rs", 729),
    ("orno-core/src/agent/loop_agent/run.rs", 1_798),
    ("orno-core/src/agent/loop_agent/turns.rs", 417),
    ("orno-core/src/agent/mod.rs", 446),
    ("orno-core/src/error.rs", 650),
    ("orno-core/src/events/event.rs", 444),
    ("orno-core/src/events/redactor.rs", 1_574),
    ("orno-core/src/execution/deferred_mcp.rs", 555),
    ("orno-core/src/execution/run_builder.rs", 1_168),
    ("orno-core/src/execution/script_run/call.rs", 1_990),
    ("orno-core/src/execution/script_run/mod.rs", 3_563),
    ("orno-core/src/execution/script_run/tape/mod.rs", 437),
    ("orno-core/src/execution/script_run/tape/recorder.rs", 489),
    ("orno-core/src/execution/script_run/tape/replay.rs", 1_011),
    ("orno-core/src/llm/genai/convert.rs", 1_112),
    ("orno-core/src/llm/genai/effort.rs", 654),
    ("orno-core/src/llm/genai/mod.rs", 639),
    ("orno-core/src/llm/genai/stream.rs", 860),
    ("orno-core/src/llm/mod.rs", 699),
    ("orno-core/src/mcp/rmcp_client.rs", 1_200),
    ("orno-core/src/mcp/rmcp_client/oauth.rs", 636),
    ("orno-core/src/mcp/session_pool.rs", 596),
    ("orno-core/src/middleware/budget.rs", 623),
    ("orno-core/src/middleware/command/diagnostics.rs", 456),
    ("orno-core/src/middleware/command/test.rs", 563),
    ("orno-core/src/middleware/privacy.rs", 1_093),
    ("orno-core/src/node/merge.rs", 905),
    ("orno-core/src/node/shell.rs", 401),
    ("orno-core/src/node/worktree.rs", 659),
    ("orno-core/src/pipeline/checks.rs", 1_198),
    ("orno-core/src/pipeline/mask.rs", 1_065),
    ("orno-core/src/pipeline/schema.rs", 922),
    ("orno-core/src/pipeline/spec.rs", 1_005),
    ("orno-core/src/sandbox/mod.rs", 620),
    ("orno-core/src/script/jail.rs", 768),
    ("orno-core/src/script/mod.rs", 505),
    ("orno-core/src/script/run.rs", 859),
    ("orno-core/src/script/vm.rs", 1_639),
    ("orno-core/src/tool/bash.rs", 767),
    ("orno-core/src/tool/callback.rs", 608),
    ("orno-core/src/tool/command.rs", 456),
    ("orno-core/src/tool/fs_util.rs", 564),
    ("orno-core/src/tool/mcp_handler.rs", 935),
    ("orno-core/src/tool/mod.rs", 657),
    ("orno-core/src/tool/path_guard.rs", 454),
    ("orno-core/src/tool/read.rs", 706),
    ("orno-core/src/tool/search_util.rs", 500),
    ("orno-core/src/tool/subagent.rs", 759),
    ("orno-core/src/tool/web_fetch.rs", 523),
    ("orno-core/src/util/child_guard.rs", 481),
];

#[test]
fn modules_import_only_lower_layers() {
    let allowed: BTreeMap<_, _> = UPWARD_IMPORTS
        .iter()
        .map(|&(from, to, files)| ((from.to_owned(), to.to_owned()), files))
        .collect();
    let mut found: BTreeMap<(String, String), BTreeSet<String>> = BTreeMap::new();
    for source in production_sources("orno-core") {
        let from = source.top_module();
        if from == "lib" {
            let inline = inline_modules(&source);
            assert!(inline.is_empty(), "move {inline:?} out of lib.rs");
            continue;
        }
        let from_layer = layer(&from);
        for to in imported_modules(&source) {
            if layer(&to) > from_layer {
                found
                    .entry((from.clone(), to))
                    .or_default()
                    .insert(source.path.clone());
            }
        }
    }

    let mut problems = Vec::new();
    for ((from, to), files) in &found {
        let limit = allowed
            .get(&(from.clone(), to.clone()))
            .copied()
            .unwrap_or(0);
        if files.len() > limit {
            problems.push(format!(
                "`{from}` may import `{to}` from {limit} files, found {}: {files:?}",
                files.len()
            ));
        }
    }
    for ((from, to), limit) in &allowed {
        let count = found
            .get(&(from.clone(), to.clone()))
            .map_or(0, BTreeSet::len);
        if count < *limit {
            problems.push(format!(
                "lower the `{from}` -> `{to}` entry from {limit} to {count}"
            ));
        }
    }
    assert!(problems.is_empty(), "{}", problems.join("\n"));
}

#[test]
fn production_files_stay_within_the_line_limit() {
    let ceilings: BTreeMap<_, _> = OVERSIZED_FILES.iter().copied().collect();
    let sizes: BTreeMap<_, _> = ["orno-core", "orno-cli"]
        .into_iter()
        .flat_map(production_sources)
        .map(|source| (source.path, source.lines.len()))
        .collect();

    let mut problems = Vec::new();
    for (path, &size) in &sizes {
        let limit = ceilings
            .get(path.as_str())
            .copied()
            .unwrap_or(MAX_PRODUCTION_LINES);
        if size > limit {
            problems.push(format!(
                "{path} has {size} production lines, the limit is {limit}"
            ));
        }
    }
    for (path, ceiling) in &ceilings {
        let size = sizes.get(*path).copied().unwrap_or(0);
        if size <= MAX_PRODUCTION_LINES {
            problems.push(format!("{path} is within the limit, remove its entry"));
        } else if size < *ceiling {
            problems.push(format!("lower the {path} entry from {ceiling} to {size}"));
        }
    }
    assert!(problems.is_empty(), "{}", problems.join("\n"));
}

#[test]
fn unit_tests_live_outside_the_source_file() {
    let problems: Vec<_> = ["orno-core", "orno-cli"]
        .into_iter()
        .flat_map(production_sources)
        .flat_map(|source| {
            source
                .inline_tests
                .iter()
                .map(|module| {
                    let module = module.display();
                    format!(
                        "{}: move test module `{module}` to its own file",
                        source.path
                    )
                })
                .collect::<Vec<_>>()
        })
        .collect();
    assert!(problems.is_empty(), "{}", problems.join("\n"));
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

struct Source {
    /// Path from `crates/`, with forward slashes.
    path: String,
    /// Lines outside top-level test modules.
    lines: Vec<String>,
    /// Test modules at any depth with their body in this file.
    inline_tests: Vec<PathBuf>,
}

impl Source {
    /// Module names from the crate root to this file.
    fn module_path(&self) -> Vec<&str> {
        let (_, inner) = self.path.split_once("/src/").expect("path under src");
        let mut parts: Vec<_> = inner.trim_end_matches(".rs").split('/').collect();
        if parts.last() == Some(&"mod") {
            parts.pop();
        }
        parts
    }

    fn top_module(&self) -> String {
        self.module_path()[0].to_owned()
    }
}

fn layer(module: &str) -> usize {
    LAYERS
        .iter()
        .position(|name| *name == module)
        .unwrap_or_else(|| panic!("add module `{module}` to LAYERS"))
}

fn production_sources(krate: &str) -> Vec<Source> {
    let crates = Path::new(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .expect("crates directory");
    let mut files = Vec::new();
    collect_rust_files(&crates.join(krate).join("src"), &mut files);
    assert!(!files.is_empty(), "no sources found for {krate}");

    let mut sources = Vec::new();
    let mut test_files = Vec::new();
    for file in files {
        let text = fs::read_to_string(&file).expect("readable source");
        let modules = test_modules(&text);
        let children = child_directory(&file);
        test_files.extend(modules.iter().map(|module| children.join(&module.path)));
        let inline_tests: Vec<_> = modules
            .into_iter()
            .filter_map(|module| module.inline.then_some(module.path))
            .collect();
        sources.push((file, production_lines(&text), inline_tests));
    }
    sources
        .into_iter()
        .filter(|(file, ..)| {
            !test_files
                .iter()
                .any(|module| file.with_extension("").starts_with(module))
        })
        .map(|(file, lines, inline_tests)| Source {
            path: file
                .strip_prefix(crates)
                .expect("file under crates")
                .to_string_lossy()
                .replace('\\', "/"),
            lines,
            inline_tests,
        })
        .collect()
}

fn collect_rust_files(dir: &Path, files: &mut Vec<PathBuf>) {
    for entry in fs::read_dir(dir).expect("readable source directory") {
        let path = entry.expect("directory entry").path();
        if path.is_dir() {
            collect_rust_files(&path, files);
        } else if path.extension().is_some_and(|ext| ext == "rs") {
            files.push(path);
        }
    }
}

/// Where the modules declared in `file` live.
fn child_directory(file: &Path) -> PathBuf {
    let stem = file.file_stem().expect("source file name");
    if stem == "mod" || stem == "lib" || stem == "main" {
        file.with_file_name("")
    } else {
        file.with_extension("")
    }
}

/// Lines outside top-level `#[cfg(test)]` modules.
///
/// rustfmt closes a top-level inline module with a brace at column zero.
fn production_lines(text: &str) -> Vec<String> {
    let code = code_only(text);
    let lines: Vec<_> = code.lines().map(str::trim_end).collect();
    let original: Vec<_> = text.lines().collect();
    let mut kept = Vec::new();
    let mut index = 0;
    while index < lines.len() {
        if lines[index].starts_with('#') && is_test_gate(&lines, index) {
            let item = gated_item(&lines, index);
            if let Some((_, inline)) = declared_module(lines[item]) {
                // The gap above a test module comes and goes with it.
                while kept.last().is_some_and(|line: &String| line.is_empty()) {
                    kept.pop();
                }
                index = item + 1;
                if inline && !lines[item].ends_with("{}") {
                    index += lines[index..]
                        .iter()
                        .position(|line| *line == "}")
                        .expect("closed test module")
                        + 1;
                }
                continue;
            }
        }
        kept.push(original[index].to_owned());
        index += 1;
    }
    kept
}

/// `text` with comments and literals blanked, so their contents never read as code.
fn code_only(text: &str) -> String {
    let mut code = String::with_capacity(text.len());
    let mut rest = text;
    while let Some(next) = rest.chars().next() {
        let after_word = code.ends_with(|c: char| c.is_alphanumeric() || c == '_');
        let hidden = comment_or_literal_len(rest, after_word);
        if hidden == 0 {
            code.push(next);
            rest = &rest[next.len_utf8()..];
        } else {
            let blank = |c| if c == '\n' { '\n' } else { ' ' };
            code.extend(rest[..hidden].chars().map(blank));
            rest = &rest[hidden..];
        }
    }
    code
}

/// Length of the comment or literal `text` starts with, or 0.
fn comment_or_literal_len(text: &str, after_word: bool) -> usize {
    if text.starts_with("//") {
        text.find('\n').unwrap_or(text.len())
    } else if text.starts_with("/*") {
        block_comment_len(text)
    } else if text.starts_with('"') {
        quoted_len(text, '"')
    } else if let Some(body) = text.strip_prefix('\'') {
        // Without a closing quote this is a lifetime.
        if body.starts_with('\\') || body.chars().nth(1) == Some('\'') {
            quoted_len(text, '\'')
        } else {
            0
        }
    } else if after_word {
        0
    } else {
        raw_string_len(text)
    }
}

fn block_comment_len(text: &str) -> usize {
    let mut depth = 0;
    let mut at = 0;
    while at < text.len() {
        if text[at..].starts_with("/*") {
            depth += 1;
            at += 2;
        } else if text[at..].starts_with("*/") {
            depth -= 1;
            at += 2;
            if depth == 0 {
                return at;
            }
        } else {
            at += text[at..].chars().next().map_or(1, char::len_utf8);
        }
    }
    text.len()
}

fn quoted_len(text: &str, quote: char) -> usize {
    let mut escaped = false;
    for (at, symbol) in text.char_indices().skip(1) {
        if escaped {
            escaped = false;
        } else if symbol == '\\' {
            escaped = true;
        } else if symbol == quote {
            return at + 1;
        }
    }
    text.len()
}

fn raw_string_len(text: &str) -> usize {
    let Some(body) = ["r", "br", "cr"]
        .iter()
        .find_map(|prefix| text.strip_prefix(prefix))
    else {
        return 0;
    };
    let quoted = body.trim_start_matches('#');
    let Some(content) = quoted.strip_prefix('"') else {
        return 0;
    };
    let close = format!("\"{}", "#".repeat(body.len() - quoted.len()));
    content.find(&close).map_or(text.len(), |end| {
        text.len() - content.len() + end + close.len()
    })
}

/// A `#[cfg(test)]` module declared at any depth of a file.
struct TestModule {
    /// Path below the directory that holds the file's child modules.
    path: PathBuf,
    inline: bool,
}

fn test_modules(text: &str) -> Vec<TestModule> {
    let code = code_only(text);
    let lines: Vec<_> = code.lines().collect();
    let mut enclosing: Vec<(usize, &str)> = Vec::new();
    let mut modules = Vec::new();
    let mut index = 0;
    while index < lines.len() {
        let gated = is_test_gate(&lines, index);
        if gated {
            index = gated_item(&lines, index);
        }
        let item = lines[index];
        index += 1;
        let Some((name, inline)) = declared_module(item.trim_start()) else {
            continue;
        };
        // rustfmt indents a nested module deeper than the one around it.
        let indent = item.len() - item.trim_start().len();
        enclosing.retain(|(outer, _)| *outer < indent);
        if gated {
            let parents = enclosing.iter().map(|(_, name)| *name);
            modules.push(TestModule {
                path: parents.chain([name]).collect(),
                inline,
            });
        }
        if inline {
            enclosing.push((indent, name));
        }
    }
    modules
}

/// Whether a `cfg` needs `test`. A gate that only allows it, such as `any(test, ..)`, does not count.
fn is_test_gate(lines: &[&str], index: usize) -> bool {
    if !lines[index].trim_start().starts_with("#[cfg(") {
        return false;
    }
    let attribute: String = lines[index..=attribute_end(lines, index)]
        .iter()
        .map(|line| line.trim())
        .collect();
    let condition = attribute
        .strip_prefix("#[cfg(")
        .and_then(|rest| rest.strip_suffix(")]"));
    let Some(condition) = condition else {
        return false;
    };
    let required = condition
        .strip_prefix("all(")
        .and_then(|rest| rest.strip_suffix(')'))
        .unwrap_or(condition);
    let mut depth = 0;
    required
        .split(|c| {
            match c {
                '(' => depth += 1,
                ')' => depth -= 1,
                _ => {},
            }
            c == ',' && depth == 0
        })
        .any(|part| part.trim() == "test")
}

/// Index of the last line of the attribute that starts at `start`.
fn attribute_end(lines: &[&str], start: usize) -> usize {
    let mut open = 0;
    for (index, line) in lines.iter().enumerate().skip(start) {
        open += line.matches('[').count();
        open = open.saturating_sub(line.matches(']').count());
        if open == 0 {
            return index;
        }
    }
    panic!("unclosed attribute: {}", lines[start]);
}

/// Index of the item under the gate at `gate`, past comments and other attributes.
fn gated_item(lines: &[&str], gate: usize) -> usize {
    let mut index = gate;
    loop {
        let line = lines[index].trim_start();
        if line.starts_with("#[") {
            index = attribute_end(lines, index) + 1;
        } else if line.is_empty() {
            index += 1;
        } else {
            return index;
        }
    }
}

/// The module a line declares, whatever its visibility, and whether its body follows.
fn declared_module(line: &str) -> Option<(&str, bool)> {
    let item = match line.strip_prefix("pub") {
        Some(rest) if rest.starts_with('(') => rest.split_once(") ")?.1,
        Some(rest) => rest.trim_start(),
        None => line,
    };
    let item = item.strip_prefix("mod ")?;
    let end = item.find(|c: char| !c.is_alphanumeric() && c != '_')?;
    let (name, rest) = item.split_at(end);
    Some((name, rest.trim_start().starts_with('{')))
}

/// Modules with their body in this file. In `lib.rs` they would escape the layer check.
fn inline_modules(source: &Source) -> Vec<&str> {
    source
        .lines
        .iter()
        .filter_map(|line| declared_module(line))
        .filter_map(|(name, inline)| inline.then_some(name))
        .collect()
}

/// Other top-level modules this file names, except in a `pub use` that keeps an old path alive.
fn imported_modules(source: &Source) -> BTreeSet<String> {
    let code = code_only(&source.lines.join("\n"));
    let code = without_reexports(&code);
    let depth = source.module_path().len();
    let mut modules = BTreeSet::new();
    for root in ["crate::", "super::"] {
        for (at, _) in code.match_indices(root) {
            if code[..at].ends_with("super::") {
                continue;
            }
            for path in leaf_paths(&code[at..]) {
                let inner = path.trim_start_matches("super::");
                let climbed = (path.len() - inner.len()) / "super::".len();
                let from_root = match inner.strip_prefix("crate::") {
                    Some(from_root) => from_root,
                    None if climbed >= depth => inner,
                    None => continue,
                };
                modules.extend(from_root.split("::").next().map(str::to_owned));
            }
        }
    }
    modules.retain(|name| LAYERS.contains(&name.as_str()) && *name != source.top_module());
    modules
}

fn without_reexports(code: &str) -> String {
    let mut parts = code.split("pub use ");
    let mut kept = parts.next().unwrap_or_default().to_owned();
    for part in parts {
        kept.push_str(part.split_once(';').map_or("", |(_, rest)| rest));
    }
    kept
}

/// Every path in the import tree `text` starts with: `a::{b, c::D}` gives `a::b` and `a::c::D`.
fn leaf_paths(text: &str) -> Vec<String> {
    let end = text
        .find(|c: char| !c.is_alphanumeric() && c != '_' && c != ':')
        .unwrap_or(text.len());
    let (path, rest) = text.split_at(end);
    let Some(group) = rest.strip_prefix('{') else {
        return vec![path.to_owned()];
    };
    let mut leaves = Vec::new();
    let mut depth = 0_usize;
    let mut start = 0;
    for (at, symbol) in group.char_indices() {
        let closes = symbol == '}' && depth == 0;
        if closes || symbol == ',' && depth == 0 {
            for leaf in leaf_paths(group[start..at].trim_start()) {
                leaves.push(format!("{path}{leaf}"));
            }
            start = at + 1;
        }
        match symbol {
            _ if closes => break,
            '{' => depth += 1,
            '}' => depth -= 1,
            _ => {},
        }
    }
    leaves
}
