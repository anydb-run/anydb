//! PostgreSQL extension `.sql` installation & upgrade script preprocessor and splitter.

use std::{
  fs::{read_dir, read_to_string},
  path::{Path, PathBuf},
};

use ihash::{HashMap, HashMapExt, HashSet, HashSetExt};

use crate::{
  control::PgControl,
  error::{AbiError, Result},
  so_path::resolve_module_so,
};

/// Sorted PostgreSQL reserved SQL keywords that must be double-quoted when used as schema identifiers.
const PG_RESERVED_IDENT_LI: &[&str] = &[
  "all",
  "alter",
  "and",
  "any",
  "as",
  "asc",
  "between",
  "by",
  "case",
  "cast",
  "check",
  "collate",
  "column",
  "constraint",
  "create",
  "cross",
  "current_date",
  "current_time",
  "current_timestamp",
  "current_user",
  "default",
  "deferrable",
  "desc",
  "distinct",
  "do",
  "else",
  "end",
  "except",
  "false",
  "fetch",
  "for",
  "foreign",
  "from",
  "full",
  "grant",
  "group",
  "having",
  "in",
  "initially",
  "inner",
  "intersect",
  "into",
  "is",
  "join",
  "leading",
  "left",
  "like",
  "limit",
  "not",
  "null",
  "offset",
  "on",
  "only",
  "or",
  "order",
  "outer",
  "overlaps",
  "placing",
  "primary",
  "references",
  "returning",
  "right",
  "select",
  "session_user",
  "similar",
  "some",
  "symmetric",
  "table",
  "then",
  "to",
  "trailing",
  "true",
  "union",
  "unique",
  "user",
  "using",
  "variadic",
  "when",
  "where",
  "window",
  "with",
];

/// Rejects version strings that could traverse out of the script directory.
fn validate_version(ver: &str) -> Result<()> {
  if ver.is_empty() || ver.contains('/') || ver.contains('\\') || ver.contains("..") {
    return Err(AbiError::ScriptExec(format!(
      "invalid extension version \"{ver}\""
    )));
  }
  Ok(())
}

/// Rejects empty or control-character PostgreSQL identifiers (including `\0`).
pub(crate) fn validate_pg_ident(raw: &str, label: &str) -> Result<()> {
  if raw.is_empty() || raw.chars().any(char::is_control) {
    return Err(AbiError::ScriptExec(format!(
      "invalid {label} identifier \"{raw}\""
    )));
  }
  Ok(())
}

/// Whether `raw` can be emitted verbatim without PostgreSQL double-quoting.
fn is_simple_pg_ident(raw: &str) -> bool {
  let bytes = raw.as_bytes();
  let Some(&first) = bytes.first() else {
    return false;
  };
  if !(first.is_ascii_lowercase() || first == b'_') {
    return false;
  }
  if !bytes[1..]
    .iter()
    .all(|&b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_')
  {
    return false;
  }
  PG_RESERVED_IDENT_LI.binary_search(&raw).is_err()
}

/// Validates and writes a PostgreSQL schema identifier safely for the surrounding lexical context.
fn push_pg_ident(raw: &str, in_dollar: bool, out: &mut String) -> Result<()> {
  validate_pg_ident(raw, "schema")?;
  if in_dollar && (raw.contains('\'') || raw.contains('$') || raw.contains('\\')) {
    return Err(AbiError::ScriptExec(format!(
      "schema identifier \"{raw}\" contains characters forbidden inside dollar-quoted script body"
    )));
  }
  if is_simple_pg_ident(raw) {
    out.push_str(raw);
    return Ok(());
  }
  out.push('"');
  for ch in raw.chars() {
    if ch == '"' {
      out.push('"');
    }
    out.push(ch);
  }
  out.push('"');
  Ok(())
}

/// Resolves and preprocesses `ext--ver.sql` script contents for `target_version`.
pub fn load_install_script(
  ctrl: &PgControl,
  target_version: Option<&str>,
  target_schema: &str,
  lib_dir_li: &[PathBuf],
  dep_schema_map: &HashMap<String, String>,
) -> Result<(String, Vec<String>)> {
  let ver = target_version.unwrap_or(&ctrl.default_version);
  validate_version(ver)?;
  let script_dir = ctrl.script_dir();
  let direct = script_dir.join(format!("{}--{ver}.sql", ctrl.name));
  if direct.is_file() {
    let raw = read_to_string(&direct)?;
    let stmt_li = prepare_script_stmt_li(&raw, ctrl, target_schema, lib_dir_li, dep_schema_map)?;
    return Ok((ver.to_owned(), stmt_li));
  }

  // Fallback: base install script + shortest upgrade chain (PG `extension_script_filename` chain).
  let chain = find_upgrade_chain(&script_dir, &ctrl.name, None, ver)?;
  let mut stmt_li = Vec::new();
  for step_path in chain {
    let raw = read_to_string(&step_path)?;
    stmt_li.extend(prepare_script_stmt_li(
      &raw,
      ctrl,
      target_schema,
      lib_dir_li,
      dep_schema_map,
    )?);
  }
  Ok((ver.to_owned(), stmt_li))
}

/// Resolves shortest upgrade path from `from_ver` (`None` if installing fresh) to `to_ver`.
pub fn find_upgrade_chain(
  script_dir: &Path,
  ext_name: &str,
  from_ver: Option<&str>,
  to_ver: &str,
) -> Result<Vec<PathBuf>> {
  if let Some(ver) = from_ver
    && ver != to_ver
  {
    validate_version(ver)?;
  }
  validate_version(to_ver)?;
  let prefix = format!("{ext_name}--");
  let mut base_li: Vec<(String, PathBuf)> = Vec::new();
  type UpgradeEdgeMap = HashMap<String, Vec<(String, PathBuf)>>;
  let mut edge_map: UpgradeEdgeMap = HashMap::new();

  let entry_li = read_dir(script_dir).map_err(|err| {
    AbiError::ScriptExec(format!(
      "extension script directory \"{}\" is unreadable: {err}",
      script_dir.display()
    ))
  })?;
  // Sort the directory listing so upgrade chains are deterministic across filesystems.
  let mut path_li = Vec::new();
  for entry in entry_li {
    path_li.push(entry?.path());
  }
  path_li.sort();

  for path in path_li {
    if path.extension().and_then(|s| s.to_str()) != Some("sql") {
      continue;
    }
    let Some(stem) = path.file_stem().and_then(|s| s.to_str()) else {
      continue;
    };
    let Some(rest) = stem.strip_prefix(&prefix) else {
      continue;
    };
    if let Some((src, dst)) = rest.split_once("--") {
      edge_map
        .entry(src.to_owned())
        .or_default()
        .push((dst.to_owned(), path));
    } else {
      base_li.push((rest.to_owned(), path));
    }
  }
  for edge_li in edge_map.values_mut() {
    edge_li.sort_by(|a, b| a.0.cmp(&b.0));
  }

  // Parent backpointers avoid cloning the whole path vector at every BFS edge.
  let mut queue_li: Vec<String> = Vec::new();
  let mut head = 0;
  let mut visited: HashSet<String> = HashSet::new();
  let mut parent: HashMap<String, (String, PathBuf)> = HashMap::new();
  let mut base_parent: HashMap<String, (Option<String>, PathBuf)> = HashMap::new();
  if let Some(start) = from_ver {
    if start == to_ver {
      return Ok(Vec::new());
    }
    visited.insert(start.to_owned());
    queue_li.push(start.to_owned());
  } else {
    base_li.sort_by(|a, b| a.0.cmp(&b.0));
    for (ver, path) in base_li {
      if ver == to_ver {
        return Ok(vec![path]);
      }
      if visited.insert(ver.clone()) {
        base_parent.insert(ver.clone(), (None, path));
        queue_li.push(ver);
      }
    }
  }

  let mut reached: Option<String> = None;
  while head < queue_li.len() {
    let cur_ver = queue_li[head].clone();
    head += 1;
    let Some(next_li) = edge_map.get(&cur_ver) else {
      continue;
    };
    for (next_ver, edge_path) in next_li {
      if next_ver == to_ver {
        parent.insert(next_ver.clone(), (cur_ver.clone(), edge_path.clone()));
        reached = Some(next_ver.clone());
        break;
      }
      if visited.insert(next_ver.clone()) {
        parent.insert(next_ver.clone(), (cur_ver.clone(), edge_path.clone()));
        queue_li.push(next_ver.clone());
      }
    }
    if reached.is_some() {
      break;
    }
  }

  if let Some(mut cur) = reached {
    let mut chain = Vec::new();
    while let Some((prev, path)) = parent.get(&cur).cloned() {
      chain.push(path);
      cur = prev;
    }
    if let Some((_, path)) = base_parent.get(&cur) {
      chain.push(path.clone());
    }
    chain.reverse();
    return Ok(chain);
  }

  Err(AbiError::ScriptExec(format!(
    "no installation/update script path found for \"{ext_name}\" to version \"{to_ver}\""
  )))
}

#[derive(Clone, PartialEq, Eq)]
enum SqlLexState {
  Normal,
  SingleQuote,
  EscapeQuote,
  DoubleQuote,
  LineComment,
  BlockComment(usize),
  DollarQuote(Vec<u8>),
}

enum LexToken {
  Plain(usize),
  Newline(usize),
  SingleQuoteStart,
  SingleQuoteEnd,
  AtSign,
  Semicolon,
}

/// Advances one UTF-8-aligned lexical token and updates `state`.
///
/// Single shared transition kernel backing meta-command stripping, token
/// substitution, and top-level statement splitting.
fn lex_step(sql: &str, i: usize, state: &mut SqlLexState) -> LexToken {
  let bytes = sql.as_bytes();
  match state {
    SqlLexState::Normal => match bytes[i] {
      b'\'' => {
        *state = SqlLexState::SingleQuote;
        LexToken::SingleQuoteStart
      }
      b'e' | b'E'
        if bytes.get(i + 1) == Some(&b'\'')
          && !is_identifier_byte(bytes.get(i.wrapping_sub(1)).copied()) =>
      {
        *state = SqlLexState::EscapeQuote;
        LexToken::Plain(2)
      }
      b'"' => {
        *state = SqlLexState::DoubleQuote;
        LexToken::Plain(1)
      }
      b'-' if bytes.get(i + 1) == Some(&b'-') => {
        *state = SqlLexState::LineComment;
        LexToken::Plain(2)
      }
      b'/' if bytes.get(i + 1) == Some(&b'*') => {
        *state = SqlLexState::BlockComment(1);
        LexToken::Plain(2)
      }
      b'$' if !is_identifier_byte(bytes.get(i.wrapping_sub(1)).copied()) => {
        if let Some(tag_len) = match_dollar_tag(&bytes[i..]) {
          *state = SqlLexState::DollarQuote(bytes[i..i + tag_len].to_vec());
          LexToken::Plain(tag_len)
        } else {
          LexToken::Plain(1)
        }
      }
      b'@' => LexToken::AtSign,
      b';' => LexToken::Semicolon,
      b'\n' => LexToken::Newline(1),
      _ => {
        let len = sql[i..].chars().next().map_or(1, char::len_utf8);
        LexToken::Plain(len)
      }
    },
    SqlLexState::SingleQuote => {
      if bytes[i] == b'\'' {
        if bytes.get(i + 1) == Some(&b'\'') {
          LexToken::Plain(2)
        } else {
          *state = SqlLexState::Normal;
          LexToken::SingleQuoteEnd
        }
      } else {
        let ch = sql[i..].chars().next().unwrap_or_default();
        if ch == '\n' {
          LexToken::Newline(1)
        } else {
          LexToken::Plain(ch.len_utf8())
        }
      }
    }
    SqlLexState::EscapeQuote => {
      if bytes[i] == b'\\' {
        // Advance past both `\` and the escaped UTF-8 character, or 1 at trailing `\`.
        let step = sql[i + 1..]
          .chars()
          .next()
          .map_or(1, |ch| 1 + ch.len_utf8());
        if bytes.get(i + 1) == Some(&b'\n') {
          LexToken::Newline(step)
        } else {
          LexToken::Plain(step)
        }
      } else {
        let ch = sql[i..].chars().next().unwrap_or_default();
        if ch == '\'' {
          *state = SqlLexState::Normal;
        }
        if ch == '\n' {
          LexToken::Newline(1)
        } else {
          LexToken::Plain(ch.len_utf8())
        }
      }
    }
    SqlLexState::DoubleQuote => {
      if bytes[i] == b'"' {
        if bytes.get(i + 1) == Some(&b'"') {
          LexToken::Plain(2)
        } else {
          *state = SqlLexState::Normal;
          LexToken::Plain(1)
        }
      } else {
        let ch = sql[i..].chars().next().unwrap_or_default();
        if ch == '\n' {
          LexToken::Newline(1)
        } else {
          LexToken::Plain(ch.len_utf8())
        }
      }
    }
    SqlLexState::LineComment => {
      let ch = sql[i..].chars().next().unwrap_or_default();
      if ch == '\n' {
        *state = SqlLexState::Normal;
        LexToken::Newline(1)
      } else {
        LexToken::Plain(ch.len_utf8())
      }
    }
    SqlLexState::BlockComment(depth) => {
      if bytes[i] == b'/' && bytes.get(i + 1) == Some(&b'*') {
        *depth += 1;
        LexToken::Plain(2)
      } else if bytes[i] == b'*' && bytes.get(i + 1) == Some(&b'/') {
        *depth -= 1;
        if *depth == 0 {
          *state = SqlLexState::Normal;
        }
        LexToken::Plain(2)
      } else {
        let ch = sql[i..].chars().next().unwrap_or_default();
        if ch == '\n' {
          LexToken::Newline(1)
        } else {
          LexToken::Plain(ch.len_utf8())
        }
      }
    }
    SqlLexState::DollarQuote(tag) => {
      if bytes[i..].starts_with(tag.as_slice()) {
        let len = tag.len();
        *state = SqlLexState::Normal;
        LexToken::Plain(len)
      } else if bytes[i] == b'@' {
        LexToken::AtSign
      } else {
        let ch = sql[i..].chars().next().unwrap_or_default();
        if ch == '\n' {
          LexToken::Newline(1)
        } else {
          LexToken::Plain(ch.len_utf8())
        }
      }
    }
  }
}

/// Applies PostgreSQL extension script substitutions and splits into top-level SQL statements.
pub fn prepare_script_stmt_li(
  raw: &str,
  ctrl: &PgControl,
  target_schema: &str,
  lib_dir_li: &[PathBuf],
  dep_schema_map: &HashMap<String, String>,
) -> Result<Vec<String>> {
  let mod_path = resolve_module_path(ctrl, lib_dir_li)?;
  let raw_mod = ctrl.module_pathname.as_deref().unwrap_or_default();
  let sql = preprocess_script_sql(raw, target_schema, dep_schema_map, &mod_path, raw_mod)?;
  Ok(split_sql_stmt_li(&sql))
}

/// Encodes `raw` as a single-quoted PostgreSQL string literal (`'` -> `''`).
fn escape_sql_literal(raw: &str) -> Result<String> {
  if raw.contains('\0') {
    return Err(AbiError::ScriptExec(String::from(
      "module path must not contain NUL byte",
    )));
  }
  let mut out = String::with_capacity(raw.len() + 2);
  out.push('\'');
  for ch in raw.chars() {
    if ch == '\'' {
      out.push('\'');
    }
    out.push(ch);
  }
  out.push('\'');
  Ok(out)
}

/// Attempts to resolve and consume `@extschema@` or `@extschema:<dep>@` at the start of `rest`.
fn consume_extschema_token<'a>(
  rest: &'a str,
  target_schema: &str,
  dep_schema_map: &HashMap<String, String>,
  in_dollar: bool,
  out: &mut String,
) -> Result<Option<&'a str>> {
  const PREFIX: &str = "@extschema";
  if !rest.starts_with(PREFIX) {
    return Ok(None);
  }
  let after_prefix = &rest[PREFIX.len()..];
  if let Some(tail) = after_prefix.strip_prefix('@') {
    push_pg_ident(target_schema, in_dollar, out)?;
    return Ok(Some(tail));
  }
  let Some(dep_rest) = after_prefix.strip_prefix(':') else {
    return Ok(None);
  };
  let Some(close) = dep_rest.find('@') else {
    return Ok(None);
  };
  let dep = &dep_rest[..close];
  if dep.is_empty() || dep.chars().any(char::is_whitespace) {
    return Ok(None);
  }
  let Some(dep_schema) = dep_schema_map.get(dep) else {
    return Err(AbiError::ScriptExec(format!(
      "missing target schema for dependency extension \"{dep}\""
    )));
  };
  push_pg_ident(dep_schema, in_dollar, out)?;
  Ok(Some(&dep_rest[close + 1..]))
}

/// Unescapes the inner payload of a single-quoted SQL literal (`''` -> `'`).
fn unescape_single_quoted_inner(inner: &str) -> String {
  if !inner.contains("''") {
    return inner.to_owned();
  }
  inner.replace("''", "'")
}

/// Strips psql meta-commands and substitutes `@extschema@`, `@extschema:<dep>@`,
/// and `'MODULE_PATHNAME'` in a single UTF-8-safe lexical pass.
fn preprocess_script_sql(
  raw: &str,
  target_schema: &str,
  dep_schema_map: &HashMap<String, String>,
  mod_path: &str,
  raw_mod: &str,
) -> Result<String> {
  let bytes = raw.as_bytes();
  let mut state = SqlLexState::Normal;
  let mut out = String::with_capacity(raw.len());
  let mut i = 0usize;
  let mut sq_start = 0usize;
  let mut at_line_start = true;

  while i < bytes.len() {
    if at_line_start && state == SqlLexState::Normal {
      let mut probe = i;
      while probe < bytes.len() && matches!(bytes[probe], b' ' | b'\t' | b'\r') {
        probe += 1;
      }
      if bytes.get(probe) == Some(&b'\\') {
        while i < bytes.len() && bytes[i] != b'\n' {
          i += 1;
        }
        if i < bytes.len() {
          i += 1;
        }
        continue;
      }
    }
    at_line_start = false;

    let in_dollar = matches!(state, SqlLexState::DollarQuote(_));
    match lex_step(raw, i, &mut state) {
      LexToken::SingleQuoteStart => {
        sq_start = i;
        i += 1;
      }
      LexToken::SingleQuoteEnd => {
        let literal = &raw[sq_start..=i];
        let inner = unescape_single_quoted_inner(&raw[sq_start + 1..i]);
        if !mod_path.is_empty()
          && (inner == "MODULE_PATHNAME" || (!raw_mod.is_empty() && inner == raw_mod))
        {
          out.push_str(&escape_sql_literal(mod_path)?);
        } else {
          out.push_str(literal);
        }
        i += 1;
      }
      LexToken::AtSign => {
        if let Some(next_rest) = consume_extschema_token(
          &raw[i..],
          target_schema,
          dep_schema_map,
          in_dollar,
          &mut out,
        )? {
          i = raw.len() - next_rest.len();
        } else {
          out.push('@');
          i += 1;
        }
      }
      LexToken::Newline(step) => {
        if state != SqlLexState::SingleQuote {
          out.push_str(&raw[i..i + step]);
        }
        i += step;
        at_line_start = true;
      }
      LexToken::Semicolon => {
        if state != SqlLexState::SingleQuote {
          out.push(';');
        }
        i += 1;
      }
      LexToken::Plain(step) => {
        if state != SqlLexState::SingleQuote {
          out.push_str(&raw[i..i + step]);
        }
        i += step;
      }
    }
  }
  if state == SqlLexState::SingleQuote {
    out.push_str(&raw[sq_start..]);
  }
  Ok(out)
}

/// Resolves `module_pathname` (`$libdir/foo`) to an existing library path when available.
///
/// Propagates safety violations (such as `..` traversal or out-of-root absolute
/// paths) instead of hiding them behind the raw pathname.
pub fn resolve_module_path(ctrl: &PgControl, lib_dir_li: &[PathBuf]) -> Result<String> {
  let Some(raw) = &ctrl.module_pathname else {
    return Ok(ctrl.name.clone());
  };
  match resolve_module_so(raw, lib_dir_li)? {
    Some(path) => Ok(path.to_string_lossy().into_owned()),
    None => Ok(raw.clone()),
  }
}

/// Splits a PostgreSQL script cleanly into top-level SQL statements using the shared lexical step.
#[must_use]
pub fn split_sql_stmt_li(sql: &str) -> Vec<String> {
  let bytes = sql.as_bytes();
  let mut state = SqlLexState::Normal;
  let mut stmt_li = Vec::new();
  let mut start = 0usize;
  let mut i = 0usize;

  while i < bytes.len() {
    match lex_step(sql, i, &mut state) {
      LexToken::Semicolon => {
        let stmt = trim_leading_sql_comments(&sql[start..i]);
        if !stmt.is_empty() {
          stmt_li.push(stmt.to_owned());
        }
        i += 1;
        start = i;
      }
      LexToken::SingleQuoteStart | LexToken::SingleQuoteEnd | LexToken::AtSign => i += 1,
      LexToken::Plain(step) | LexToken::Newline(step) => i += step,
    }
  }

  let tail = trim_leading_sql_comments(&sql[start..]);
  if !tail.is_empty() {
    stmt_li.push(tail.to_owned());
  }
  stmt_li
}

#[inline]
fn is_identifier_byte(byte: Option<u8>) -> bool {
  byte.is_some_and(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'$')
}

fn trim_leading_sql_comments(mut s: &str) -> &str {
  loop {
    s = s.trim_start();
    if let Some(rest) = s.strip_prefix("--") {
      match rest.find('\n') {
        Some(pos) => s = &rest[pos + 1..],
        None => return "",
      }
      continue;
    }
    if s.starts_with("/*") {
      let bytes = s.as_bytes();
      let mut depth = 1usize;
      let mut idx = 2usize;
      while idx < bytes.len() && depth > 0 {
        if bytes[idx] == b'/' && bytes.get(idx + 1) == Some(&b'*') {
          depth += 1;
          idx += 2;
        } else if bytes[idx] == b'*' && bytes.get(idx + 1) == Some(&b'/') {
          depth -= 1;
          idx += 2;
        } else {
          idx += 1;
        }
      }
      s = &s[idx..];
      continue;
    }
    return s.trim();
  }
}

fn match_dollar_tag(bytes: &[u8]) -> Option<usize> {
  if *bytes.first()? != b'$' {
    return None;
  }
  let mut idx = 1usize;
  while idx < bytes.len() {
    let ch = bytes[idx];
    if ch == b'$' {
      return Some(idx + 1);
    }
    if idx == 1 && !ch.is_ascii_alphabetic() && ch != b'_' {
      return None;
    }
    if !ch.is_ascii_alphanumeric() && ch != b'_' {
      return None;
    }
    idx += 1;
  }
  None
}
