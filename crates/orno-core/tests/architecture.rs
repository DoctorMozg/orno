//! Keeps the module layering and file sizes from getting worse.
//!
//! Both tables list what still breaks the rules. Lower or remove entries, never raise or add one.

use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::path::{Path, PathBuf};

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
    ("tool", "execution", 5),
    ("tool", "node", 1),
];

const MAX_PRODUCTION_LINES: usize = 400;

/// Files over the limit, with the most production lines each may have.
const OVERSIZED_FILES: &[(&str, usize)] = &[
    ("orno-cli/src/commands/run/js.rs", 1_283),
    ("orno-cli/src/commands/run/sdk.rs", 2_735),
    ("orno-cli/src/commands/run/sdk_out.rs", 799),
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
    ("orno-core/src/execution/run_builder.rs", 1_170),
    ("orno-core/src/execution/script_run/call.rs", 2_071),
    ("orno-core/src/execution/script_run/mod.rs", 3_571),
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
    ("orno-core/src/node/shell.rs", 403),
    ("orno-core/src/node/worktree.rs", 701),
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
    ("orno-core/src/tool/fs_util.rs", 672),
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

struct Source {
    /// Path from `crates/`, with forward slashes.
    path: String,
    /// Lines outside top-level test modules.
    lines: Vec<String>,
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
    let mut test_modules = Vec::new();
    for file in files {
        let text = fs::read_to_string(&file).expect("readable source");
        let (lines, tests) = split_off_tests(&text);
        let children = child_directory(&file);
        test_modules.extend(tests.iter().map(|name| children.join(name)));
        sources.push((file, lines));
    }
    sources
        .into_iter()
        .filter(|(file, _)| {
            !test_modules
                .iter()
                .any(|module| file.with_extension("").starts_with(module))
        })
        .map(|(file, lines)| Source {
            path: file
                .strip_prefix(crates)
                .expect("file under crates")
                .to_string_lossy()
                .replace('\\', "/"),
            lines,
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

/// Lines outside top-level `#[cfg(test)]` modules, and the names of those modules.
///
/// rustfmt closes a top-level inline module with a brace at column zero.
fn split_off_tests(text: &str) -> (Vec<String>, Vec<String>) {
    let lines: Vec<_> = text.lines().collect();
    let mut kept = Vec::new();
    let mut test_modules = Vec::new();
    let mut index = 0;
    while index < lines.len() {
        if lines[index].starts_with("#[cfg(test") || lines[index].starts_with("#[cfg(all(test") {
            let item = (index + 1..lines.len())
                .find(|&next| !lines[next].starts_with("#["))
                .unwrap_or(index);
            if let Some((name, inline)) = declared_module(lines[item]) {
                test_modules.push(name.to_owned());
                // The gap above a test module comes and goes with it.
                while kept.last().is_some_and(|line: &String| line.is_empty()) {
                    kept.pop();
                }
                index = item + 1;
                if inline {
                    index += module_end(&lines[index..]);
                }
                continue;
            }
        }
        kept.push(lines[index].to_owned());
        index += 1;
    }
    (kept, test_modules)
}

/// How many of `lines`, which start inside an inline module, belong to it.
fn module_end(lines: &[&str]) -> usize {
    // A script in a raw string can also hold a brace at column zero.
    let mut raw_string_end: Option<String> = None;
    for (index, line) in lines.iter().enumerate() {
        if let Some(end) = &raw_string_end {
            if line.contains(end.as_str()) {
                raw_string_end = None;
            }
        } else if *line == "}" {
            return index + 1;
        } else {
            raw_string_end = open_raw_string(line);
        }
    }
    panic!("a test module is never closed");
}

/// The delimiter that ends the raw string `line` leaves open.
fn open_raw_string(line: &str) -> Option<String> {
    let (before, rest) = line.rsplit_once("r#")?;
    if before.ends_with(|c: char| c.is_alphanumeric() || c == '_') {
        return None;
    }
    let hashes = rest.len() - rest.trim_start_matches('#').len();
    let body = rest[hashes..].strip_prefix('"')?;
    let end = format!("\"#{}", "#".repeat(hashes));
    (!body.contains(&end)).then_some(end)
}

/// The module a line declares, whatever its visibility, and whether its body follows.
fn declared_module(line: &str) -> Option<(&str, bool)> {
    let item = match line.strip_prefix("pub") {
        Some(rest) => rest.split_once("mod ")?.1,
        None => line.strip_prefix("mod ")?,
    };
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
    let code = source
        .lines
        .iter()
        .map(|line| match line.find("//") {
            Some(at) if !line[..at].ends_with(':') => &line[..at],
            _ => line.as_str(),
        })
        .collect::<Vec<_>>()
        .join("\n");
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
