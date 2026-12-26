//! Rust lexical blanking, attribute parsing, and `#[cfg(test)]` stripping.

use std::path::PathBuf;

/// `text` with comments and literals blanked, preserving exact byte length and offsets.
pub(super) fn code_only(text: &str) -> String {
    let mut code = String::with_capacity(text.len());
    let mut rest = text;
    while let Some(next) = rest.chars().next() {
        let after_word = code.ends_with(|c: char| c.is_alphanumeric() || c == '_');
        let hidden = comment_or_literal_len(rest, after_word);
        if hidden == 0 {
            code.push(next);
            rest = &rest[next.len_utf8()..];
        } else {
            // Preserve exact byte length so offsets in `code` match `text` 1-to-1.
            code.extend(
                rest[..hidden]
                    .bytes()
                    .map(|b| if b == b'\n' { '\n' } else { ' ' }),
            );
            rest = &rest[hidden..];
        }
    }
    code
}

fn comment_or_literal_len(text: &str, after_word: bool) -> usize {
    if text.starts_with("//") {
        text.find('\n').unwrap_or(text.len())
    } else if text.starts_with("/*") {
        block_comment_len(text)
    } else if text.starts_with('"') {
        quoted_len(text, '"')
    } else if let Some(body) = text.strip_prefix('\'') {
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

pub(super) fn is_ident_char(c: char) -> bool {
    c.is_alphanumeric() || c == '_'
}

/// True when `pos` is not immediately preceded by an identifier character or `r#`.
pub(super) fn is_keyword_boundary(text: &str, pos: usize) -> bool {
    if pos == 0 {
        return true;
    }
    let before = &text[..pos];
    !before.ends_with("r#") && !is_ident_char(before.chars().next_back().unwrap_or(' '))
}

pub(super) fn next_char_len(text: &str, pos: usize) -> usize {
    text[pos..].chars().next().map_or(1, char::len_utf8)
}

pub(super) fn skip_ws(text: &str, mut pos: usize) -> usize {
    while pos < text.len() && text.as_bytes()[pos].is_ascii_whitespace() {
        pos += 1;
    }
    pos
}

/// Given `text` starting at `open`, return the byte offset right after its matching `close`.
pub(super) fn skip_balanced(text: &str, open: u8, close: u8) -> Option<usize> {
    let bytes = text.as_bytes();
    if bytes.first() != Some(&open) {
        return None;
    }
    let mut depth = 0_usize;
    for (i, &b) in bytes.iter().enumerate() {
        if b == open {
            depth += 1;
        } else if b == close {
            depth -= 1;
            if depth == 0 {
                return Some(i + 1);
            }
        }
    }
    None
}

/// Given `text` starting at `<`, return the byte offset right after its matching `>`,
/// ignoring `->` / `=>` arrows and angle operators nested inside `(...)` / `[...]`.
pub(super) fn skip_balanced_angles(text: &str) -> Option<usize> {
    let bytes = text.as_bytes();
    if bytes.first() != Some(&b'<') {
        return None;
    }
    let (mut angle, mut paren, mut bracket) = (0_usize, 0_usize, 0_usize);
    for (i, &b) in bytes.iter().enumerate() {
        match b {
            b'(' => paren += 1,
            b')' => paren = paren.saturating_sub(1),
            b'[' => bracket += 1,
            b']' => bracket = bracket.saturating_sub(1),
            b'<' if paren == 0 && bracket == 0 => angle += 1,
            b'>' if paren == 0
                && bracket == 0
                && !matches!(bytes.get(i.saturating_sub(1)), Some(b'-' | b'=')) =>
            {
                angle -= 1;
                if angle == 0 {
                    return Some(i + 1);
                }
            },
            _ => {},
        }
    }
    None
}

/// Attributes immediately preceding an item.
pub(super) struct ItemAttrs {
    pub(super) is_test: bool,
    pub(super) path: Option<String>,
    pub(super) end: usize,
}

/// Parse consecutive outer `#[...]` attributes starting at `start`.
pub(super) fn parse_leading_attrs(raw: &str, code: &str, start: usize) -> Option<ItemAttrs> {
    let mut pos = start;
    let mut is_test = false;
    let mut path = None;
    let mut found = false;
    while code[pos..].starts_with("#[") {
        let len = skip_balanced(&code[pos + 1..], b'[', b']')?;
        let attr_end = pos + 1 + len;
        let attr_code = &code[pos..attr_end];
        let attr_raw = &raw[pos..attr_end];
        is_test |= is_test_cfg_attr(attr_code);
        if let Some(p) = extract_path_attr(attr_raw) {
            path = Some(p);
        }
        found = true;
        pos = skip_ws(code, attr_end);
    }
    found.then_some(ItemAttrs {
        is_test,
        path,
        end: pos,
    })
}

pub(super) fn is_test_cfg_attr(attr_code: &str) -> bool {
    let compact: String = attr_code.split_whitespace().collect();
    let Some(condition) = compact
        .strip_prefix("#[cfg(")
        .and_then(|rest| rest.strip_suffix(")]"))
    else {
        return false;
    };
    let required = condition
        .strip_prefix("all(")
        .and_then(|rest| rest.strip_suffix(')'))
        .unwrap_or(condition);
    let mut depth = 0_usize;
    required
        .split(|c| {
            match c {
                '(' => depth += 1,
                ')' => depth = depth.saturating_sub(1),
                _ => {},
            }
            c == ',' && depth == 0
        })
        .any(|part| part.trim() == "test")
}

pub(super) fn extract_path_attr(raw_attr: &str) -> Option<String> {
    let inner = raw_attr.strip_prefix("#[")?.strip_suffix(']')?.trim();
    let after_key = inner.strip_prefix("path")?.trim_start();
    let value = after_key.strip_prefix('=')?.trim();
    if let Some(rest) = value.strip_prefix('"') {
        let mut out = String::new();
        let mut escaped = false;
        for ch in rest.chars() {
            if escaped {
                out.push(ch);
                escaped = false;
            } else if ch == '\\' {
                escaped = true;
            } else if ch == '"' {
                return Some(out);
            } else {
                out.push(ch);
            }
        }
        return None;
    }
    let body = value.strip_prefix('r')?;
    let hashes = body.bytes().take_while(|&b| b == b'#').count();
    let content = body[hashes..].strip_prefix('"')?;
    let close = format!("\"{}", "#".repeat(hashes));
    let end = content.find(&close)?;
    Some(content[..end].to_owned())
}

/// Blank every `#[cfg(test)]`-gated item (imports, functions, impls, modules, fields)
/// in `code` while preserving exact byte length and line numbers.
pub(super) fn strip_cfg_test_items(code: &str) -> String {
    let mut out = String::with_capacity(code.len());
    let mut i = 0;
    while i < code.len() {
        if code[i..].starts_with("#[")
            && let Some(attrs) = parse_leading_attrs(code, code, i)
        {
            if attrs.is_test {
                let end = item_span_end(code, attrs.end);
                out.extend(
                    code[i..end]
                        .bytes()
                        .map(|b| if b == b'\n' { '\n' } else { ' ' }),
                );
                i = end;
                continue;
            }
            out.push_str(&code[i..attrs.end]);
            i = attrs.end;
            continue;
        }
        let ch = code[i..].chars().next().expect("valid utf8");
        out.push(ch);
        i += ch.len_utf8();
    }
    out
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum ItemKind {
    SemiOnly,
    BlockOrSemi,
    FieldOrStmt,
}

fn classify_item_kind(rest: &str) -> ItemKind {
    let mut pos = skip_ws(rest, 0);
    pos = skip_visibility(rest, pos);
    loop {
        let Some((word, next)) = read_ident(rest, pos) else {
            return ItemKind::FieldOrStmt;
        };
        match word {
            "default" | "unsafe" | "async" | "extern" => pos = skip_ws(rest, next),
            "const" => {
                let after = skip_ws(rest, next);
                return match read_ident(rest, after).map(|(w, _)| w) {
                    Some("fn" | "unsafe" | "extern") => ItemKind::BlockOrSemi,
                    _ => ItemKind::SemiOnly,
                };
            },
            "use" | "type" | "static" => return ItemKind::SemiOnly,
            "fn" | "struct" | "enum" | "union" | "trait" | "impl" | "mod" => {
                return ItemKind::BlockOrSemi;
            },
            _ => return classify_macro_or_field(rest, next),
        }
    }
}

fn classify_macro_or_field(rest: &str, mut pos: usize) -> ItemKind {
    loop {
        pos = skip_ws(rest, pos);
        if rest[pos..].starts_with("::") {
            pos = skip_ws(rest, pos + 2);
            if let Some((_, next)) = read_ident(rest, pos) {
                pos = next;
                continue;
            }
        }
        break;
    }
    if rest.as_bytes().get(pos) == Some(&b'!') {
        ItemKind::BlockOrSemi
    } else {
        ItemKind::FieldOrStmt
    }
}

pub(super) fn skip_visibility(text: &str, mut pos: usize) -> usize {
    let Some(("pub", next)) = read_ident(text, pos) else {
        return pos;
    };
    pos = skip_ws(text, next);
    if text.as_bytes().get(pos) == Some(&b'(')
        && let Some(len) = skip_balanced(&text[pos..], b'(', b')')
    {
        pos = skip_ws(text, pos + len);
    }
    pos
}

pub(super) fn read_ident(text: &str, pos: usize) -> Option<(&str, usize)> {
    let slice = &text[pos..];
    let after_raw = slice.strip_prefix("r#").unwrap_or(slice);
    let prefix_len = slice.len() - after_raw.len();
    let first = after_raw.chars().next()?;
    if !first.is_alphabetic() && first != '_' {
        return None;
    }
    let len = after_raw
        .find(|c: char| !is_ident_char(c))
        .unwrap_or(after_raw.len());
    Some((&slice[..prefix_len + len], pos + prefix_len + len))
}

fn item_span_end(code: &str, start: usize) -> usize {
    let kind = classify_item_kind(&code[start..]);
    let bytes = code.as_bytes();
    let (mut paren, mut bracket, mut brace, mut angle) = (0_usize, 0_usize, 0_usize, 0_usize);
    let mut i = start;
    while i < bytes.len() {
        let b = bytes[i];
        let at_zero = paren == 0 && bracket == 0 && brace == 0;
        match b {
            b'(' => paren += 1,
            b')' if paren == 0 && kind == ItemKind::FieldOrStmt => return i,
            b')' => paren = paren.saturating_sub(1),
            b'[' => bracket += 1,
            b']' if bracket == 0 && kind == ItemKind::FieldOrStmt => return i,
            b']' => bracket = bracket.saturating_sub(1),
            b'{' => brace += 1,
            b'}' if brace == 0 && kind == ItemKind::FieldOrStmt => return i,
            b'}' => {
                brace = brace.saturating_sub(1);
                if kind == ItemKind::BlockOrSemi
                    && paren == 0
                    && bracket == 0
                    && brace == 0
                    && angle == 0
                {
                    return i + 1;
                }
            },
            b'<' if at_zero => angle += 1,
            b'>' if at_zero && !matches!(bytes.get(i.saturating_sub(1)), Some(b'-' | b'=')) => {
                angle = angle.saturating_sub(1);
            },
            b';' if at_zero => return i + 1,
            b',' if kind == ItemKind::FieldOrStmt && at_zero && angle == 0 => return i + 1,
            _ => {},
        }
        i += 1;
    }
    code.len()
}

/// Lines outside top-level `#[cfg(test)]` modules (used for the 400-line file cap).
pub(super) fn production_lines(text: &str) -> Vec<String> {
    let code = code_only(text);
    let lines: Vec<_> = code.lines().map(str::trim_end).collect();
    let original: Vec<_> = text.lines().collect();
    let mut kept = Vec::new();
    let mut index = 0;
    while index < lines.len() {
        if lines[index].starts_with('#') && is_test_gate(&lines, index) {
            let item = gated_item(&lines, index);
            if let Some((_, inline)) = declared_module(lines[item]) {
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

/// A `#[cfg(test)]` module declared at any depth of a file.
pub(super) struct TestModule {
    pub(super) path: PathBuf,
}

pub(super) fn test_modules(text: &str) -> Vec<TestModule> {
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
        let indent = item.len() - item.trim_start().len();
        enclosing.retain(|(outer, _)| *outer < indent);
        if gated {
            let parents = enclosing.iter().map(|(_, name)| *name);
            modules.push(TestModule {
                path: parents.chain([name]).collect(),
            });
        }
        if inline {
            enclosing.push((indent, name));
        }
    }
    modules
}

fn is_test_gate(lines: &[&str], index: usize) -> bool {
    if !lines[index].trim_start().starts_with("#[cfg(") {
        return false;
    }
    let attribute: String = lines[index..=attribute_end(lines, index)]
        .iter()
        .map(|line| line.trim())
        .collect();
    is_test_cfg_attr(&attribute)
}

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

pub(super) fn declared_module(line: &str) -> Option<(&str, bool)> {
    let item = match line.strip_prefix("pub") {
        Some(rest) if rest.starts_with('(') => rest.split_once(") ")?.1,
        Some(rest) => rest.trim_start(),
        None => line,
    };
    let item = item.strip_prefix("mod ")?;
    let end = item.find(|c: char| !is_ident_char(c))?;
    let (name, rest) = item.split_at(end);
    Some((name, rest.trim_start().starts_with('{')))
}
