//! Rust module-tree loader, import graph construction, and DFS cycle detection.

use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::path::{Component, Path, PathBuf};

use super::parse::{
    code_only, is_ident_char, is_keyword_boundary, next_char_len, parse_leading_attrs,
    production_lines, read_ident, skip_balanced, skip_visibility, skip_ws, strip_cfg_test_items,
};

pub(super) struct ProductionFile {
    /// Path from `crates/`, with forward slashes.
    pub(super) path: String,
    /// Lines outside top-level `#[cfg(test)]` modules.
    pub(super) lines: Vec<String>,
    /// Inline `#[cfg(test)]` modules declared inside this file.
    pub(super) inline_tests: Vec<PathBuf>,
}

/// One production module node (file-backed or inline) with its own direct code.
pub(super) struct ModuleUnit {
    /// Module path from the crate root (`[]` for `lib.rs` / `main.rs`).
    pub(super) module_path: Vec<String>,
    /// File path from `crates/`, with forward slashes.
    pub(super) file_path: String,
    /// Blanked, `#[cfg(test)]`-stripped code of this module (inline child bodies blanked).
    pub(super) direct_code: String,
    /// Direct non-test child module names declared in this unit.
    pub(super) children: BTreeSet<String>,
}

pub(super) struct CrateLayout {
    pub(super) production_files: Vec<ProductionFile>,
    pub(super) units: Vec<ModuleUnit>,
    pub(super) test_files: Vec<(String, usize)>,
}

pub(super) fn crates_dir() -> &'static Path {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .expect("crates directory")
}

pub(super) fn collect_crate_layout(krate: &str, root_file: &str) -> CrateLayout {
    collect_crate_layout_from(crates_dir(), krate, root_file)
}

pub(super) fn collect_crate_layout_from(
    base_dir: &Path,
    krate: &str,
    root_file: &str,
) -> CrateLayout {
    let src_dir = base_dir.join(krate).join("src");
    let root = normalize_path(&src_dir.join(root_file));
    assert!(root.is_file(), "missing crate root {}", root.display());

    let mut walker = TreeWalker::new(base_dir);
    walker.visit_file(&root, &[], false);

    let mut all_src = Vec::new();
    collect_rust_files(&src_dir, &mut all_src);
    let mut unclassified = Vec::new();
    for file in all_src {
        let norm = normalize_path(&file);
        if !walker.visited_prod.contains(&norm) && !walker.visited_test.contains(&norm) {
            unclassified.push(rel_path(base_dir, &norm));
        }
    }
    assert!(
        unclassified.is_empty(),
        "unreferenced .rs files under {krate}/src: {unclassified:?}"
    );

    let mut test_files = walker.test_files;
    let tests_dir = base_dir.join(krate).join("tests");
    if tests_dir.is_dir() {
        let mut integration = Vec::new();
        collect_rust_files(&tests_dir, &mut integration);
        for file in integration {
            let norm = normalize_path(&file);
            if walker.visited_test.insert(norm.clone()) {
                let text = fs::read_to_string(&norm).expect("readable integration test file");
                test_files.push((rel_path(base_dir, &norm), text.lines().count()));
            }
        }
    }

    CrateLayout {
        production_files: walker.production_files,
        units: walker.units,
        test_files,
    }
}

struct TreeWalker<'a> {
    base_dir: &'a Path,
    visited_prod: BTreeSet<PathBuf>,
    visited_test: BTreeSet<PathBuf>,
    visited_units: BTreeSet<(PathBuf, Vec<String>, bool)>,
    active_files: BTreeSet<PathBuf>,
    production_files: Vec<ProductionFile>,
    units: Vec<ModuleUnit>,
    test_files: Vec<(String, usize)>,
}

impl<'a> TreeWalker<'a> {
    fn new(base_dir: &'a Path) -> Self {
        Self {
            base_dir,
            visited_prod: BTreeSet::new(),
            visited_test: BTreeSet::new(),
            visited_units: BTreeSet::new(),
            active_files: BTreeSet::new(),
            production_files: Vec::new(),
            units: Vec::new(),
            test_files: Vec::new(),
        }
    }

    fn visit_file(&mut self, file: &Path, module_path: &[String], in_test: bool) {
        let norm = normalize_path(file);
        if !self
            .visited_units
            .insert((norm.clone(), module_path.to_vec(), in_test))
            || !self.active_files.insert(norm.clone())
        {
            return;
        }
        let raw = fs::read_to_string(&norm)
            .unwrap_or_else(|e| panic!("cannot read {}: {e}", norm.display()));
        let rel = rel_path(self.base_dir, &norm);
        let code = code_only(&raw);

        if in_test {
            if self.visited_test.insert(norm.clone()) {
                self.test_files.push((rel, raw.lines().count()));
            }
            let scope = WalkScope {
                file: &norm,
                inline_dirs: &[],
                module_path,
                in_test: true,
            };
            self.walk_body(&scope, &raw, &code, &mut Vec::new());
            self.active_files.remove(&norm);
            return;
        }

        let first_prod = self.visited_prod.insert(norm.clone());
        let mut inline_tests = Vec::new();
        let scope = WalkScope {
            file: &norm,
            inline_dirs: &[],
            module_path,
            in_test: false,
        };
        self.walk_body(&scope, &raw, &code, &mut inline_tests);
        if first_prod {
            self.production_files.push(ProductionFile {
                path: rel,
                lines: production_lines(&raw),
                inline_tests,
            });
        }
        self.active_files.remove(&norm);
    }

    fn walk_body(
        &mut self,
        scope: &WalkScope<'_>,
        raw: &str,
        code: &str,
        inline_tests: &mut Vec<PathBuf>,
    ) {
        let decls = parse_mod_decls(raw, code);
        let mut children = BTreeSet::new();
        let mut blank_ranges = Vec::new();

        for decl in decls {
            let child_is_test = scope.in_test || decl.is_test;
            let mut child_path = scope.module_path.to_vec();
            child_path.push(decl.name.clone());

            if let Some((body_start, body_end)) = decl.body {
                if !child_is_test {
                    children.insert(decl.name.clone());
                    blank_ranges.push((body_start, body_end));
                } else if !scope.in_test {
                    inline_tests.push(inline_test_rel(scope.module_path, &decl.name));
                }
                let next_dirs = next_inline_dirs(scope.file, scope.inline_dirs, &decl);
                let child_scope = WalkScope {
                    file: scope.file,
                    inline_dirs: &next_dirs,
                    module_path: &child_path,
                    in_test: child_is_test,
                };
                self.walk_body(
                    &child_scope,
                    &raw[body_start..body_end],
                    &code[body_start..body_end],
                    inline_tests,
                );
            } else {
                if !child_is_test {
                    children.insert(decl.name.clone());
                }
                if let Some(target) = resolve_mod_file(scope.file, scope.inline_dirs, &decl) {
                    self.visit_file(&target, &child_path, child_is_test);
                }
            }
        }

        if !scope.in_test {
            let masked = blank_byte_ranges(code, &blank_ranges);
            let direct_code = strip_cfg_test_items(&masked);
            self.units.push(ModuleUnit {
                module_path: scope.module_path.to_vec(),
                file_path: rel_path(self.base_dir, scope.file),
                direct_code,
                children,
            });
        }
    }
}

struct WalkScope<'a> {
    file: &'a Path,
    inline_dirs: &'a [PathBuf],
    module_path: &'a [String],
    in_test: bool,
}

fn inline_test_rel(parent_mod: &[String], name: &str) -> PathBuf {
    let mut path = PathBuf::new();
    for seg in parent_mod {
        path.push(seg);
    }
    path.push(name);
    path
}

fn blank_byte_ranges(code: &str, ranges: &[(usize, usize)]) -> String {
    if ranges.is_empty() {
        return code.to_owned();
    }
    let mut bytes = code.as_bytes().to_vec();
    for &(start, end) in ranges {
        for b in &mut bytes[start..end] {
            if *b != b'\n' {
                *b = b' ';
            }
        }
    }
    String::from_utf8(bytes).expect("ascii spaces preserve utf8")
}

struct ModDecl {
    name: String,
    is_test: bool,
    path_attr: Option<String>,
    /// Byte range inside `{ ... }` for an inline module.
    body: Option<(usize, usize)>,
}

fn parse_mod_decls(raw: &str, code: &str) -> Vec<ModDecl> {
    let mut decls = Vec::new();
    let bytes = code.as_bytes();
    let (mut paren, mut bracket, mut brace) = (0_usize, 0_usize, 0_usize);
    let mut i = 0;
    while i < bytes.len() {
        let at_zero = paren == 0 && bracket == 0 && brace == 0;
        if at_zero
            && code[i..].starts_with("#[")
            && let Some(attrs) = parse_leading_attrs(raw, code, i)
        {
            if let Some((decl, after)) = try_parse_mod_after_attrs(code, attrs.end, &attrs) {
                decls.push(decl);
                i = after;
                continue;
            }
            i = attrs.end;
            continue;
        }
        if at_zero && is_keyword_boundary(code, i) {
            let empty_attrs = super::parse::ItemAttrs {
                is_test: false,
                path: None,
                end: i,
            };
            if let Some((decl, after)) = try_parse_mod_after_attrs(code, i, &empty_attrs) {
                decls.push(decl);
                i = after;
                continue;
            }
        }
        match bytes[i] {
            b'(' => paren += 1,
            b')' => paren = paren.saturating_sub(1),
            b'[' => bracket += 1,
            b']' => bracket = bracket.saturating_sub(1),
            b'{' => brace += 1,
            b'}' => brace = brace.saturating_sub(1),
            _ => {},
        }
        i += next_char_len(code, i);
    }
    decls
}

fn try_parse_mod_after_attrs(
    code: &str,
    start: usize,
    attrs: &super::parse::ItemAttrs,
) -> Option<(ModDecl, usize)> {
    let pos = skip_visibility(code, start);
    let ("mod", after_mod) = read_ident(code, pos)? else {
        return None;
    };
    let name_pos = skip_ws(code, after_mod);
    let (name, after_name) = read_ident(code, name_pos)?;
    let punct_pos = skip_ws(code, after_name);
    let next = code.as_bytes().get(punct_pos).copied()?;
    if next == b';' {
        return Some((
            ModDecl {
                name: name.trim_start_matches("r#").to_owned(),
                is_test: attrs.is_test,
                path_attr: attrs.path.clone(),
                body: None,
            },
            punct_pos + 1,
        ));
    }
    if next == b'{' {
        let len = skip_balanced(&code[punct_pos..], b'{', b'}')?;
        return Some((
            ModDecl {
                name: name.trim_start_matches("r#").to_owned(),
                is_test: attrs.is_test,
                path_attr: attrs.path.clone(),
                body: Some((punct_pos + 1, punct_pos + len - 1)),
            },
            punct_pos + len,
        ));
    }
    None
}

fn default_child_dir(file: &Path) -> PathBuf {
    let stem = file.file_stem().expect("source file name");
    if stem == "mod" || stem == "lib" || stem == "main" {
        file.parent().expect("file parent").to_path_buf()
    } else {
        file.with_extension("")
    }
}

fn next_inline_dirs(file: &Path, inline_dirs: &[PathBuf], decl: &ModDecl) -> Vec<PathBuf> {
    let base = inline_dirs.last().cloned().unwrap_or_else(|| {
        if decl.path_attr.is_some() {
            file.parent().expect("file parent").to_path_buf()
        } else {
            default_child_dir(file)
        }
    });
    let next = match &decl.path_attr {
        Some(p) => normalize_path(&base.join(p)),
        None => normalize_path(&base.join(&decl.name)),
    };
    let mut out = inline_dirs.to_vec();
    out.push(next);
    out
}

fn resolve_mod_file(file: &Path, inline_dirs: &[PathBuf], decl: &ModDecl) -> Option<PathBuf> {
    if let Some(p) = &decl.path_attr {
        let base = inline_dirs
            .last()
            .cloned()
            .unwrap_or_else(|| file.parent().expect("file parent").to_path_buf());
        let candidate = normalize_path(&base.join(p));
        return candidate.is_file().then_some(candidate);
    }
    let dir = inline_dirs
        .last()
        .cloned()
        .unwrap_or_else(|| default_child_dir(file));
    let flat = normalize_path(&dir.join(format!("{}.rs", decl.name)));
    if flat.is_file() {
        return Some(flat);
    }
    let nested = normalize_path(&dir.join(&decl.name).join("mod.rs"));
    nested.is_file().then_some(nested)
}

fn normalize_path(path: &Path) -> PathBuf {
    let mut out = PathBuf::new();
    for comp in path.components() {
        match comp {
            Component::CurDir => {},
            Component::ParentDir => {
                out.pop();
            },
            other => out.push(other),
        }
    }
    out
}

fn rel_path(base: &Path, file: &Path) -> String {
    file.strip_prefix(base)
        .unwrap_or(file)
        .to_string_lossy()
        .replace('\\', "/")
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

/// Extract crate-root-relative imported module paths from `unit`.
///
/// When `strip_pub_reexports` is set, bare `pub use ...;` statements (not scoped
/// `pub(...) use ...;`) are excluded for public compatibility facades.
pub(super) fn imported_paths(unit: &ModuleUnit, strip_pub_reexports: bool) -> Vec<Vec<String>> {
    let code = if strip_pub_reexports {
        without_pub_reexports(&unit.direct_code)
    } else {
        unit.direct_code.clone()
    };
    let code = blank_visibility_scopes(&code);
    let mut paths = Vec::new();
    collect_anchored_paths(&code, &unit.module_path, &mut paths);
    collect_relative_use_child_paths(&code, &unit.module_path, &unit.children, &mut paths);
    collect_qualified_child_paths(&code, &unit.module_path, &unit.children, &mut paths);
    paths
}

/// Blank the `(...)` argument of `pub(...)` visibility specifiers so paths such as
/// `pub(in crate::foo)` are not misread as imports.
fn blank_visibility_scopes(code: &str) -> String {
    let mut out = String::with_capacity(code.len());
    let mut i = 0;
    while i < code.len() {
        if code[i..].starts_with("pub")
            && is_keyword_boundary(code, i)
            && !code[i + 3..].starts_with(is_ident_char)
        {
            let paren = skip_ws(code, i + 3);
            if code.as_bytes().get(paren) == Some(&b'(')
                && let Some(len) = skip_balanced(&code[paren..], b'(', b')')
            {
                out.push_str(&code[i..paren]);
                out.extend(
                    code[paren..paren + len]
                        .bytes()
                        .map(|b| if b == b'\n' { '\n' } else { ' ' }),
                );
                i = paren + len;
                continue;
            }
        }
        let ch = code[i..].chars().next().expect("valid utf8");
        out.push(ch);
        i += ch.len_utf8();
    }
    out
}

fn collect_anchored_paths(code: &str, mod_path: &[String], paths: &mut Vec<Vec<String>>) {
    for root in ["crate::", "super::", "self::"] {
        for (at, _) in code.match_indices(root) {
            if at > 0 {
                let prev = code[..at].chars().next_back().unwrap_or(' ');
                if is_ident_char(prev) || code[..at].ends_with("::") {
                    continue;
                }
            }
            for leaf in leaf_paths(&code[at..]) {
                if let Some(resolved) = resolve_anchored_leaf(mod_path, &leaf) {
                    paths.push(resolved);
                }
            }
        }
    }
}

fn collect_relative_use_child_paths(
    code: &str,
    mod_path: &[String],
    children: &BTreeSet<String>,
    paths: &mut Vec<Vec<String>>,
) {
    if children.is_empty() {
        return;
    }
    for (at, _) in code.match_indices("use") {
        if !is_keyword_boundary(code, at) {
            continue;
        }
        let after = &code[at + 3..];
        if !after.starts_with(char::is_whitespace) {
            continue;
        }
        let tree_start = skip_ws(code, at + 3);
        let Some(semi) = code[tree_start..].find(';') else {
            continue;
        };
        let tree = &code[tree_start..tree_start + semi];
        for leaf in leaf_paths(tree) {
            let clean = leaf.split(" as ").next().unwrap_or(&leaf).trim();
            let parts: Vec<String> = clean
                .split("::")
                .filter(|p| !p.is_empty())
                .map(str::to_owned)
                .collect();
            if let Some(first) = parts.first()
                && children.contains(first)
            {
                let mut full = mod_path.to_vec();
                full.extend(parts);
                paths.push(full);
            }
        }
    }
}

fn collect_qualified_child_paths(
    code: &str,
    mod_path: &[String],
    children: &BTreeSet<String>,
    paths: &mut Vec<Vec<String>>,
) {
    for child in children {
        let needle = format!("{child}::");
        for (at, _) in code.match_indices(&needle) {
            if at > 0 {
                let prev = code[..at].chars().next_back().unwrap_or(' ');
                if is_ident_char(prev) || prev == '.' || code[..at].ends_with("::") {
                    continue;
                }
            }
            let mut full = mod_path.to_vec();
            full.push(child.clone());
            paths.push(full);
        }
    }
}

pub(super) fn resolve_anchored_leaf(mod_path: &[String], leaf: &str) -> Option<Vec<String>> {
    let mut rest = leaf.split(" as ").next().unwrap_or(leaf).trim();
    if let Some(from_root) = rest.strip_prefix("crate::") {
        return split_non_empty(from_root);
    }
    if let Some(from_self) = rest.strip_prefix("self::") {
        let mut full = mod_path.to_vec();
        full.extend(split_non_empty(from_self)?);
        return Some(full);
    }
    let mut climbed = 0_usize;
    while let Some(after) = rest.strip_prefix("super::") {
        climbed += 1;
        rest = after;
    }
    if climbed == 0 || climbed > mod_path.len() {
        return None;
    }
    let mut full = mod_path[..mod_path.len() - climbed].to_vec();
    if let Some(tail) = split_non_empty(rest) {
        full.extend(tail);
    }
    (!full.is_empty()).then_some(full)
}

fn split_non_empty(text: &str) -> Option<Vec<String>> {
    let parts: Vec<String> = text
        .split("::")
        .map(str::trim)
        .filter(|p| !p.is_empty() && *p != "self")
        .map(str::to_owned)
        .collect();
    (!parts.is_empty()).then_some(parts)
}

fn without_pub_reexports(code: &str) -> String {
    let mut out = String::with_capacity(code.len());
    let mut rest = code;
    while let Some(idx) = rest.find("pub") {
        out.push_str(&rest[..idx]);
        let prev_ok = is_keyword_boundary(rest, idx);
        let after_pub = &rest[idx + 3..];
        if prev_ok
            && after_pub.starts_with(char::is_whitespace)
            && let Some(after_use) = after_pub.trim_start().strip_prefix("use ")
            && let Some((_, tail)) = after_use.split_once(';')
        {
            rest = tail;
            continue;
        }
        out.push_str("pub");
        rest = after_pub;
    }
    out.push_str(rest);
    out
}

pub(super) fn leaf_paths(text: &str) -> Vec<String> {
    let trimmed = text.trim_start();
    let end = trimmed
        .find(|c: char| !is_ident_char(c) && c != ':' && c != '*')
        .unwrap_or(trimmed.len());
    let (path, rest) = trimmed.split_at(end);
    let Some(group) = rest.trim_start().strip_prefix('{') else {
        let alias_tail = rest.trim_start();
        if let Some(after_as) = alias_tail.strip_prefix("as ") {
            let alias = after_as
                .trim_start()
                .split(|c: char| !is_ident_char(c))
                .next()
                .unwrap_or("");
            return vec![format!("{path} as {alias}")];
        }
        return vec![path.to_owned()];
    };
    let mut leaves = Vec::new();
    let mut depth = 0_usize;
    let mut start = 0;
    for (at, symbol) in group.char_indices() {
        let closes = symbol == '}' && depth == 0;
        if closes || symbol == ',' && depth == 0 {
            let part = group[start..at].trim();
            if !part.is_empty() {
                for leaf in leaf_paths(part) {
                    leaves.push(format!("{path}{leaf}"));
                }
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

/// Build the directed module dependency graph across all non-root `ModuleUnit`s.
pub(super) fn build_module_graph(
    units: &[ModuleUnit],
    strip_pub_reexports: bool,
) -> BTreeMap<String, BTreeSet<String>> {
    let known: BTreeSet<String> = units
        .iter()
        .filter(|u| !u.module_path.is_empty())
        .map(|u| u.module_path.join("::"))
        .collect();
    let mut edges: BTreeMap<String, BTreeSet<String>> = BTreeMap::new();
    for unit in units {
        if unit.module_path.is_empty() {
            continue;
        }
        let from = unit.module_path.join("::");
        let entry = edges.entry(from.clone()).or_default();
        for path in imported_paths(unit, strip_pub_reexports) {
            for len in (1..=path.len()).rev() {
                let candidate = path[..len].join("::");
                if known.contains(&candidate) {
                    if candidate != from {
                        entry.insert(candidate);
                    }
                    break;
                }
            }
        }
    }
    edges
}

/// Detect any directed cycle in `edges` and return one cycle path if present.
pub(super) fn find_cycle(edges: &BTreeMap<String, BTreeSet<String>>) -> Option<Vec<String>> {
    let mut state: BTreeMap<&str, u8> = BTreeMap::new();
    let mut stack: Vec<&str> = Vec::new();
    for node in edges.keys() {
        if state.get(node.as_str()).copied().unwrap_or(0) == 0
            && let Some(cycle) = dfs_cycle(node, edges, &mut state, &mut stack)
        {
            return Some(cycle);
        }
    }
    None
}

fn dfs_cycle<'a>(
    node: &'a str,
    edges: &'a BTreeMap<String, BTreeSet<String>>,
    state: &mut BTreeMap<&'a str, u8>,
    stack: &mut Vec<&'a str>,
) -> Option<Vec<String>> {
    state.insert(node, 1);
    stack.push(node);
    if let Some(neighbors) = edges.get(node) {
        for next in neighbors {
            match state.get(next.as_str()).copied().unwrap_or(0) {
                1 => {
                    let pos = stack.iter().position(|n| *n == next.as_str()).unwrap_or(0);
                    let mut cycle: Vec<String> =
                        stack[pos..].iter().map(|s| (*s).to_owned()).collect();
                    cycle.push(next.clone());
                    return Some(cycle);
                },
                0 => {
                    if let Some(cycle) = dfs_cycle(next, edges, state, stack) {
                        return Some(cycle);
                    }
                },
                _ => {},
            }
        }
    }
    stack.pop();
    state.insert(node, 2);
    None
}
