//! Module-qualified struct field and inherent method counters.

use std::collections::{BTreeMap, BTreeSet};

use super::graph::{ModuleUnit, leaf_paths, resolve_anchored_leaf};
use super::parse::{
    is_ident_char, is_keyword_boundary, next_char_len, read_ident, skip_balanced,
    skip_balanced_angles, skip_ws,
};

pub(super) struct TypeShapeCounts {
    /// Qualified type path (`mod::Type`) -> `(field_count, declaring_file_path)`.
    pub(super) fields: BTreeMap<String, (usize, String)>,
    /// Qualified type path (`mod::Type`) -> total inherent `fn` count.
    pub(super) methods: BTreeMap<String, usize>,
}

#[derive(Default)]
struct ModuleBindings {
    explicit: BTreeMap<String, Vec<String>>,
    globs: Vec<Vec<String>>,
}

/// Count fields of every production struct (named or tuple) and inherent methods of
/// every inherent `impl` across `units`, keyed by module-qualified type path.
pub(super) fn count_struct_fields_and_methods(units: &[ModuleUnit]) -> TypeShapeCounts {
    let mut fields: BTreeMap<String, (usize, String)> = BTreeMap::new();
    let mut declared: BTreeSet<String> = BTreeSet::new();
    let mut bindings: BTreeMap<Vec<String>, ModuleBindings> = BTreeMap::new();

    for unit in units {
        collect_structs(unit, &mut fields, &mut declared);
        let entry = bindings.entry(unit.module_path.clone()).or_default();
        collect_use_bindings(unit, entry);
    }

    let mut methods: BTreeMap<String, usize> = BTreeMap::new();
    for unit in units {
        collect_inherent_methods(unit, &bindings, &declared, &mut methods);
    }

    TypeShapeCounts { fields, methods }
}

fn qualify(mod_path: &[String], name: &str) -> String {
    if mod_path.is_empty() {
        name.to_owned()
    } else {
        format!("{}::{name}", mod_path.join("::"))
    }
}

fn collect_structs(
    unit: &ModuleUnit,
    out: &mut BTreeMap<String, (usize, String)>,
    declared: &mut BTreeSet<String>,
) {
    let code = &unit.direct_code;
    let bytes = code.as_bytes();
    let (mut paren, mut bracket, mut brace) = (0_usize, 0_usize, 0_usize);
    let mut i = 0;
    while i < bytes.len() {
        let at_zero = paren == 0 && bracket == 0 && brace == 0;
        if at_zero
            && code[i..].starts_with("struct")
            && is_keyword_boundary(code, i)
            && code[i + 6..].starts_with(char::is_whitespace)
            && let Some((name, count, after)) = parse_struct_at(code, i + 6)
        {
            let key = qualify(&unit.module_path, name);
            declared.insert(key.clone());
            out.entry(key)
                .and_modify(|entry| {
                    if count > entry.0 {
                        *entry = (count, unit.file_path.clone());
                    }
                })
                .or_insert_with(|| (count, unit.file_path.clone()));
            i = after;
            continue;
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
}

fn parse_struct_at(code: &str, after_kw: usize) -> Option<(&str, usize, usize)> {
    let name_pos = skip_ws(code, after_kw);
    let (name, mut pos) = read_ident(code, name_pos)?;
    pos = skip_ws(code, pos);
    if code.as_bytes().get(pos) == Some(&b'<') {
        pos += skip_balanced_angles(&code[pos..])?;
        pos = skip_ws(code, pos);
    }
    match code.as_bytes().get(pos).copied()? {
        b'(' => {
            let len = skip_balanced(&code[pos..], b'(', b')')?;
            let count = count_tuple_fields(&code[pos + 1..pos + len - 1]);
            Some((name, count, pos + len))
        },
        b';' => Some((name, 0, pos + 1)),
        _ => {
            let brace_rel = find_body_brace(&code[pos..])?;
            let brace_pos = pos + brace_rel;
            let len = skip_balanced(&code[brace_pos..], b'{', b'}')?;
            let count = count_named_fields(&code[brace_pos + 1..brace_pos + len - 1]);
            Some((name, count, brace_pos + len))
        },
    }
}

fn collect_use_bindings(unit: &ModuleUnit, out: &mut ModuleBindings) {
    let code = &unit.direct_code;
    let bytes = code.as_bytes();
    let (mut paren, mut bracket, mut brace) = (0_usize, 0_usize, 0_usize);
    let mut i = 0;
    while i < bytes.len() {
        let at_zero = paren == 0 && bracket == 0 && brace == 0;
        if at_zero
            && code[i..].starts_with("use")
            && is_keyword_boundary(code, i)
            && code[i + 3..].starts_with(char::is_whitespace)
            && let Some(semi) = code[i + 3..].find(';')
        {
            let tree_start = skip_ws(code, i + 3);
            let tree_end = i + 3 + semi;
            for leaf in leaf_paths(&code[tree_start..tree_end]) {
                let (raw_path, alias) = match leaf.split_once(" as ") {
                    Some((p, a)) => (p.trim(), Some(a.trim())),
                    None => (leaf.trim(), None),
                };
                let Some(resolved) = resolve_use_target(unit, raw_path) else {
                    continue;
                };
                if resolved.last().is_some_and(|s| s == "*") {
                    out.globs.push(resolved[..resolved.len() - 1].to_vec());
                } else if let Some(local) = alias.or_else(|| resolved.last().map(String::as_str)) {
                    out.explicit.insert(local.to_owned(), resolved);
                }
            }
            i = tree_end + 1;
            continue;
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
}

fn resolve_use_target(unit: &ModuleUnit, raw_path: &str) -> Option<Vec<String>> {
    if raw_path.starts_with("crate::")
        || raw_path.starts_with("super::")
        || raw_path.starts_with("self::")
    {
        return resolve_anchored_leaf(&unit.module_path, raw_path);
    }
    let parts: Vec<String> = raw_path
        .split("::")
        .map(str::trim)
        .filter(|p| !p.is_empty())
        .map(str::to_owned)
        .collect();
    let first = parts.first()?;
    if unit.children.contains(first) {
        let mut full = unit.module_path.clone();
        full.extend(parts);
        return Some(full);
    }
    None
}

fn collect_inherent_methods(
    unit: &ModuleUnit,
    bindings: &BTreeMap<Vec<String>, ModuleBindings>,
    declared: &BTreeSet<String>,
    out: &mut BTreeMap<String, usize>,
) {
    let code = &unit.direct_code;
    let bytes = code.as_bytes();
    let (mut paren, mut bracket, mut brace) = (0_usize, 0_usize, 0_usize);
    let mut i = 0;
    while i < bytes.len() {
        let at_zero = paren == 0 && bracket == 0 && brace == 0;
        if at_zero
            && code[i..].starts_with("impl")
            && is_keyword_boundary(code, i)
            && !code[i + 4..].starts_with(is_ident_char)
            && let Some(brace_rel) = find_body_brace(&code[i + 4..])
        {
            let header = &code[i + 4..i + 4 + brace_rel];
            let brace_pos = i + 4 + brace_rel;
            if let Some(len) = skip_balanced(&code[brace_pos..], b'{', b'}') {
                if let Some(type_path) = inherent_impl_type_path(header) {
                    let key = resolve_impl_target(unit, &type_path, bindings, declared);
                    let count = count_top_level_fns(&code[brace_pos + 1..brace_pos + len - 1]);
                    *out.entry(key).or_default() += count;
                }
                i = brace_pos + len;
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
}

fn inherent_impl_type_path(header: &str) -> Option<String> {
    let mut rest = header.trim();
    if rest.starts_with('<') {
        let len = skip_balanced_angles(rest)?;
        rest = rest[len..].trim();
    }
    let before_where = slice_before_top_keyword(rest, "where").trim();
    if contains_top_keyword(before_where, "for") {
        return None;
    }
    let clean = strip_angle_groups(before_where);
    let trimmed = clean.trim();
    if trimmed.is_empty()
        || !trimmed
            .chars()
            .all(|c| is_ident_char(c) || c == ':' || c.is_whitespace())
    {
        return None;
    }
    let compact: String = trimmed.split_whitespace().collect();
    (!compact.is_empty()).then_some(compact)
}

fn resolve_impl_target(
    unit: &ModuleUnit,
    type_path: &str,
    bindings: &BTreeMap<Vec<String>, ModuleBindings>,
    declared: &BTreeSet<String>,
) -> String {
    if (type_path.starts_with("crate::")
        || type_path.starts_with("super::")
        || type_path.starts_with("self::"))
        && let Some(resolved) = resolve_anchored_leaf(&unit.module_path, type_path)
    {
        return follow_reexports(resolved, bindings, declared);
    }
    let segments: Vec<String> = type_path
        .split("::")
        .filter(|s| !s.is_empty())
        .map(str::to_owned)
        .collect();
    if segments.len() == 1 {
        let local = &segments[0];
        let same_mod = qualify(&unit.module_path, local);
        if declared.contains(&same_mod) {
            return same_mod;
        }
        if let Some(mod_binds) = bindings.get(&unit.module_path) {
            if let Some(target) = mod_binds.explicit.get(local) {
                return follow_reexports(target.clone(), bindings, declared);
            }
            for glob_mod in &mod_binds.globs {
                let candidate = qualify(glob_mod, local);
                if declared.contains(&candidate) {
                    return candidate;
                }
            }
        }
        return same_mod;
    }
    if let Some(first) = segments.first() {
        if unit.children.contains(first) {
            let mut full = unit.module_path.clone();
            full.extend(segments);
            return follow_reexports(full, bindings, declared);
        }
        if let Some(mod_binds) = bindings.get(&unit.module_path)
            && let Some(mut base) = mod_binds.explicit.get(first).cloned()
        {
            base.extend(segments.into_iter().skip(1));
            return follow_reexports(base, bindings, declared);
        }
    }
    type_path.to_owned()
}

fn follow_reexports(
    mut path: Vec<String>,
    bindings: &BTreeMap<Vec<String>, ModuleBindings>,
    declared: &BTreeSet<String>,
) -> String {
    for _ in 0..8 {
        let key = path.join("::");
        if declared.contains(&key) || path.is_empty() {
            return key;
        }
        let Some((last, parent)) = path.split_last() else {
            break;
        };
        let Some(parent_binds) = bindings.get(parent) else {
            break;
        };
        if let Some(next) = parent_binds.explicit.get(last) {
            path = next.clone();
            continue;
        }
        if let Some(found) = parent_binds.globs.iter().find_map(|g| {
            let candidate = qualify(g, last);
            declared.contains(&candidate).then_some(candidate)
        }) {
            return found;
        }
        break;
    }
    path.join("::")
}

fn find_body_brace(text: &str) -> Option<usize> {
    let bytes = text.as_bytes();
    let (mut angle, mut paren, mut bracket) = (0_usize, 0_usize, 0_usize);
    for (at, &b) in bytes.iter().enumerate() {
        match b {
            b'<' if paren == 0 && bracket == 0 => angle += 1,
            b'>' if paren == 0
                && bracket == 0
                && !matches!(bytes.get(at.saturating_sub(1)), Some(b'-' | b'=')) =>
            {
                angle = angle.saturating_sub(1);
            },
            b'(' => paren += 1,
            b')' => paren = paren.saturating_sub(1),
            b'[' => bracket += 1,
            b']' => bracket = bracket.saturating_sub(1),
            b';' if angle == 0 && paren == 0 && bracket == 0 => return None,
            b'{' if angle == 0 && paren == 0 && bracket == 0 => return Some(at),
            _ => {},
        }
    }
    None
}

fn count_named_fields(body: &str) -> usize {
    split_top_level_commas(body)
        .into_iter()
        .filter(|seg| {
            let trimmed = strip_leading_attrs(seg);
            !trimmed.is_empty() && trimmed.contains(':')
        })
        .count()
}

fn count_tuple_fields(body: &str) -> usize {
    split_top_level_commas(body)
        .into_iter()
        .filter(|seg| !strip_leading_attrs(seg).is_empty())
        .count()
}

fn split_top_level_commas(body: &str) -> Vec<&str> {
    let bytes = body.as_bytes();
    let mut parts = Vec::new();
    let (mut depth, mut angle) = (0_usize, 0_usize);
    let mut seg_start = 0;
    for (at, &b) in bytes.iter().enumerate() {
        match b {
            b'(' | b'[' | b'{' => depth += 1,
            b')' | b']' | b'}' => depth = depth.saturating_sub(1),
            b'<' if depth == 0 => angle += 1,
            b'>' if depth == 0 && !matches!(bytes.get(at.saturating_sub(1)), Some(b'-' | b'=')) => {
                angle = angle.saturating_sub(1);
            },
            b',' if depth == 0 && angle == 0 => {
                parts.push(&body[seg_start..at]);
                seg_start = at + 1;
            },
            _ => {},
        }
    }
    parts.push(&body[seg_start..]);
    parts
}

fn strip_leading_attrs(mut s: &str) -> &str {
    loop {
        s = s.trim_start();
        if s.starts_with("#[")
            && let Some(len) = skip_balanced(&s[1..], b'[', b']')
        {
            s = &s[1 + len..];
            continue;
        }
        return s;
    }
}

fn count_top_level_fns(body: &str) -> usize {
    let bytes = body.as_bytes();
    let mut count = 0;
    let (mut paren, mut bracket, mut brace) = (0_usize, 0_usize, 0_usize);
    let mut i = 0;
    while i < bytes.len() {
        let at_zero = paren == 0 && bracket == 0 && brace == 0;
        if at_zero
            && is_keyword_boundary(body, i)
            && let Some(("fn", after_fn)) = read_ident(body, i)
            && body[after_fn..].starts_with(char::is_whitespace)
            && read_ident(body, skip_ws(body, after_fn)).is_some()
        {
            count += 1;
            i = after_fn;
            continue;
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
        i += next_char_len(body, i);
    }
    count
}

fn slice_before_top_keyword<'a>(text: &'a str, kw: &str) -> &'a str {
    find_top_keyword(text, kw).map_or(text, |idx| &text[..idx])
}

fn contains_top_keyword(text: &str, kw: &str) -> bool {
    find_top_keyword(text, kw).is_some()
}

fn find_top_keyword(text: &str, kw: &str) -> Option<usize> {
    let bytes = text.as_bytes();
    let (mut angle, mut paren, mut bracket) = (0_usize, 0_usize, 0_usize);
    for (at, ch) in text.char_indices() {
        let at_zero = angle == 0 && paren == 0 && bracket == 0;
        if at_zero && text[at..].starts_with(kw) {
            let prev_ok = is_keyword_boundary(text, at);
            let next_ok = text[at + kw.len()..]
                .chars()
                .next()
                .is_none_or(|c| !is_ident_char(c));
            if prev_ok && next_ok {
                return Some(at);
            }
        }
        match ch {
            '<' if paren == 0 && bracket == 0 => angle += 1,
            '>' if paren == 0
                && bracket == 0
                && !matches!(bytes.get(at.saturating_sub(1)), Some(b'-' | b'=')) =>
            {
                angle = angle.saturating_sub(1);
            },
            '(' => paren += 1,
            ')' => paren = paren.saturating_sub(1),
            '[' => bracket += 1,
            ']' => bracket = bracket.saturating_sub(1),
            _ => {},
        }
    }
    None
}

fn strip_angle_groups(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    let mut i = 0;
    while i < text.len() {
        if text.as_bytes()[i] == b'<'
            && let Some(len) = skip_balanced_angles(&text[i..])
        {
            i += len;
            continue;
        }
        let ch = text[i..].chars().next().expect("valid utf8");
        out.push(ch);
        i += ch.len_utf8();
    }
    out
}
