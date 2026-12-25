//! Permission-checked dotenv file reading and syntax parsing.

use std::collections::HashSet;
use std::fs::File;
use std::io::Read;
use std::path::Path;

use anyhow::{Context, Result, anyhow, bail};

const MAX_DOTENV_BYTES: usize = 1024 * 1024;

#[derive(Clone, Copy)]
pub(super) enum DotenvSource<'a> {
    Env(&'a HashSet<&'a str>),
    Secrets,
}

pub(super) fn read_dotenv(path: &Path, source: DotenvSource<'_>) -> Result<Vec<(String, String)>> {
    let file =
        File::open(path).with_context(|| format!("opening env file `{}`", path.display()))?;

    // Check the opened object so the permission check covers the bytes we read.
    #[cfg(unix)]
    let public_mode = {
        use std::os::unix::fs::PermissionsExt;
        let mode = file
            .metadata()
            .with_context(|| format!("checking permissions of env file `{}`", path.display()))?
            .permissions()
            .mode()
            & 0o777;
        (mode & 0o077 != 0).then_some(mode)
    };
    #[cfg(not(unix))]
    let public_mode = None::<u32>;

    if let (DotenvSource::Secrets, Some(mode)) = (source, public_mode) {
        bail!(
            "`--secrets-file` `{}` has permissions {mode:#05o} — secrets files must be 0600",
            path.display(),
        );
    }

    let mut bytes = Vec::new();
    file.take(MAX_DOTENV_BYTES as u64 + 1)
        .read_to_end(&mut bytes)
        .with_context(|| format!("reading env file `{}`", path.display()))?;
    if bytes.len() > MAX_DOTENV_BYTES {
        bail!(
            "env file `{}` exceeds the {MAX_DOTENV_BYTES}-byte limit",
            path.display(),
        );
    }
    let contents = std::str::from_utf8(&bytes)
        .with_context(|| format!("env file `{}` is not valid UTF-8", path.display()))?;
    let bindings = parse_dotenv(path, contents)?;
    if let (DotenvSource::Env(secret_names), Some(mode)) = (source, public_mode)
        && let Some((key, _)) = bindings
            .iter()
            .find(|(key, _)| secret_names.contains(key.as_str()))
    {
        bail!(
            "`--env-file` `{}` has permissions {mode:#05o} and contains declared secret `{key}`; \
             use a private file with permissions 0600",
            path.display()
        );
    }
    Ok(bindings)
}

fn parse_dotenv(path: &Path, contents: &str) -> Result<Vec<(String, String)>> {
    // Some editors prepend a UTF-8 BOM that would become part of the first key.
    let stripped = contents.strip_prefix('\u{FEFF}').unwrap_or(contents);
    let mut lines = stripped.split_inclusive('\n').enumerate();

    let mut out = Vec::new();
    while let Some((lineno, raw)) = lines.next() {
        let line = raw.trim_start();
        if line.is_empty() || line.starts_with('#') {
            continue;
        }
        let body = line.strip_prefix("export ").unwrap_or(line).trim_start();
        let (k, raw_value) = body.split_once('=').ok_or_else(|| {
            anyhow!(
                "`{}` line {}: expected `KEY=VAL`",
                path.display(),
                lineno + 1,
            )
        })?;
        let key = k.trim();
        if key.is_empty() {
            bail!("`{}` line {}: empty key", path.display(), lineno + 1);
        }
        let value = parse_dotenv_value(raw_value, &mut lines).with_context(|| {
            format!(
                "`{}` line {}: malformed value for `{key}`",
                path.display(),
                lineno + 1,
            )
        })?;
        out.push((key.to_string(), value));
    }
    Ok(out)
}

fn parse_dotenv_value<'a>(
    raw: &'a str,
    lines: &mut impl Iterator<Item = (usize, &'a str)>,
) -> Result<String> {
    let trimmed = raw.trim_start();
    if trimmed.is_empty() || trimmed.starts_with('#') {
        return Ok(String::new());
    }

    if let Some(quote @ ('"' | '\'')) = trimmed.chars().next() {
        return parse_dotenv_quoted(quote, &trimmed[1..], lines);
    }

    // Preserve hashes inside unquoted values unless separated by whitespace.
    let cut = trimmed
        .find(" #")
        .or_else(|| trimmed.find("\t#"))
        .unwrap_or(trimmed.len());
    Ok(trimmed[..cut].trim_end().to_string())
}

fn parse_dotenv_quoted<'a>(
    quote: char,
    rest: &'a str,
    lines: &mut impl Iterator<Item = (usize, &'a str)>,
) -> Result<String> {
    let quote_name = if quote == '"' { "double" } else { "single" };
    let mut value = String::new();
    for line in std::iter::once(rest).chain(lines.map(|(_, line)| line)) {
        if let Some((part, tail)) = line.split_once(quote) {
            let tail = tail.trim_start();
            if !tail.is_empty() && !tail.starts_with('#') {
                bail!("trailing content after closing {quote_name}-quote");
            }
            value.push_str(part);
            return Ok(if quote == '"' {
                value.replace("\\n", "\n")
            } else {
                value
            });
        }
        if quote == '"'
            && let Some(part) = line.strip_suffix("\r\n")
        {
            value.push_str(part);
            value.push('\n');
        } else {
            value.push_str(line);
        }
    }
    bail!("unterminated {quote_name}-quoted value")
}
