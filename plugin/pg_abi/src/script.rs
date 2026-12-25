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

/// Rejects version strings that could traverse out of the script directory.
fn validate_version(ver: &str) -> Result<()> {
  if ver.is_empty() || ver.contains('/') || ver.contains('\\') || ver.contains("..") {
    return Err(AbiError::ScriptExec(format!(
      "invalid extension version \"{ver}\""
    )));
  }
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
  let stripped = strip_meta_commands(raw);
  let sql = substitute_script_tokens(&stripped, target_schema, dep_schema_map, &mod_path, raw_mod)?;
  Ok(split_sql_stmt_li(&sql))
}

/// Advances one line through `state`, resetting line comments at the newline boundary.
fn advance_lex_line(line: &str, state: &mut SqlLexState) {
  let bytes = line.as_bytes();
  let mut idx = 0usize;
  while idx < bytes.len() {
    match state {
      SqlLexState::Normal => match bytes[idx] {
        b'\'' => {
          *state = SqlLexState::SingleQuote;
          idx += 1;
        }
        b'e' | b'E'
          if bytes.get(idx + 1) == Some(&b'\'')
            && !is_identifier_byte(bytes.get(idx.wrapping_sub(1)).copied()) =>
        {
          *state = SqlLexState::EscapeQuote;
          idx += 2;
        }
        b'"' => {
          *state = SqlLexState::DoubleQuote;
          idx += 1;
        }
        b'-' if bytes.get(idx + 1) == Some(&b'-') => {
          *state = SqlLexState::LineComment;
          break;
        }
        b'/' if bytes.get(idx + 1) == Some(&b'*') => {
          *state = SqlLexState::BlockComment(1);
          idx += 2;
        }
        b'$' if !is_identifier_byte(bytes.get(idx.wrapping_sub(1)).copied()) => {
          if let Some(tag_len) = match_dollar_tag(&bytes[idx..]) {
            *state = SqlLexState::DollarQuote(bytes[idx..idx + tag_len].to_vec());
            idx += tag_len;
          } else {
            idx += 1;
          }
        }
        _ => idx += 1,
      },
      SqlLexState::SingleQuote => {
        if bytes[idx] == b'\'' {
          if bytes.get(idx + 1) == Some(&b'\'') {
            idx += 2;
          } else {
            *state = SqlLexState::Normal;
            idx += 1;
          }
        } else {
          idx += 1;
        }
      }
      SqlLexState::EscapeQuote => {
        if bytes[idx] == b'\\' {
          idx += 2;
        } else if bytes[idx] == b'\'' {
          *state = SqlLexState::Normal;
          idx += 1;
        } else {
          idx += 1;
        }
      }
      SqlLexState::DoubleQuote => {
        if bytes[idx] == b'"' {
          if bytes.get(idx + 1) == Some(&b'"') {
            idx += 2;
          } else {
            *state = SqlLexState::Normal;
            idx += 1;
          }
        } else {
          idx += 1;
        }
      }
      SqlLexState::LineComment => break,
      SqlLexState::BlockComment(depth) => {
        if bytes[idx] == b'/' && bytes.get(idx + 1) == Some(&b'*') {
          *depth += 1;
          idx += 2;
        } else if bytes[idx] == b'*' && bytes.get(idx + 1) == Some(&b'/') {
          *depth -= 1;
          if *depth == 0 {
            *state = SqlLexState::Normal;
          }
          idx += 2;
        } else {
          idx += 1;
        }
      }
      SqlLexState::DollarQuote(tag) => {
        if bytes[idx..].starts_with(tag.as_slice()) {
          idx += tag.len();
          *state = SqlLexState::Normal;
        } else {
          idx += 1;
        }
      }
    }
  }
  if matches!(state, SqlLexState::LineComment) {
    *state = SqlLexState::Normal;
  }
}

/// Removes `\`-prefixed psql meta-command lines outside quoted strings, comments, and dollar quotes.
fn strip_meta_commands(raw: &str) -> String {
  let mut out = String::with_capacity(raw.len());
  let mut state = SqlLexState::Normal;
  for line in raw.lines() {
    if state == SqlLexState::Normal && line.trim_start().starts_with('\\') {
      continue;
    }
    out.push_str(line);
    out.push('\n');
    advance_lex_line(line, &mut state);
  }
  out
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
  out: &mut String,
) -> Result<Option<&'a str>> {
  const PREFIX: &str = "@extschema";
  if !rest.starts_with(PREFIX) {
    return Ok(None);
  }
  let after_prefix = &rest[PREFIX.len()..];
  if let Some(tail) = after_prefix.strip_prefix('@') {
    out.push_str(target_schema);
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
  out.push_str(dep_schema);
  Ok(Some(&dep_rest[close + 1..]))
}

/// Unescapes the inner payload of a single-quoted SQL literal (`''` -> `'`).
fn unescape_single_quoted_inner(inner: &str) -> String {
  if !inner.contains("''") {
    return inner.to_owned();
  }
  inner.replace("''", "'")
}

/// Substitutes `@extschema@`, `@extschema:<dep>@`, and `'MODULE_PATHNAME'` in valid lexical positions.
fn substitute_script_tokens(
  sql: &str,
  target_schema: &str,
  dep_schema_map: &HashMap<String, String>,
  mod_path: &str,
  raw_mod: &str,
) -> Result<String> {
  let bytes = sql.as_bytes();
  let mut state = SqlLexState::Normal;
  let mut out = String::with_capacity(sql.len());
  let mut i = 0usize;
  let mut sq_start = 0usize;

  while i < bytes.len() {
    match &mut state {
      SqlLexState::Normal => match bytes[i] {
        b'\'' => {
          sq_start = i;
          state = SqlLexState::SingleQuote;
          i += 1;
        }
        b'e' | b'E'
          if bytes.get(i + 1) == Some(&b'\'')
            && !is_identifier_byte(bytes.get(i.wrapping_sub(1)).copied()) =>
        {
          out.push_str(&sql[i..i + 2]);
          state = SqlLexState::EscapeQuote;
          i += 2;
        }
        b'"' => {
          out.push('"');
          state = SqlLexState::DoubleQuote;
          i += 1;
        }
        b'-' if bytes.get(i + 1) == Some(&b'-') => {
          out.push_str("--");
          state = SqlLexState::LineComment;
          i += 2;
        }
        b'/' if bytes.get(i + 1) == Some(&b'*') => {
          out.push_str("/*");
          state = SqlLexState::BlockComment(1);
          i += 2;
        }
        b'$' if !is_identifier_byte(bytes.get(i.wrapping_sub(1)).copied()) => {
          if let Some(tag_len) = match_dollar_tag(&bytes[i..]) {
            let tag = bytes[i..i + tag_len].to_vec();
            out.push_str(&sql[i..i + tag_len]);
            state = SqlLexState::DollarQuote(tag);
            i += tag_len;
          } else {
            out.push('$');
            i += 1;
          }
        }
        b'@' => {
          if let Some(next_rest) =
            consume_extschema_token(&sql[i..], target_schema, dep_schema_map, &mut out)?
          {
            i = sql.len() - next_rest.len();
          } else {
            out.push('@');
            i += 1;
          }
        }
        _ => {
          let ch = sql[i..].chars().next().unwrap_or_default();
          out.push(ch);
          i += ch.len_utf8();
        }
      },
      SqlLexState::SingleQuote => {
        if bytes[i] == b'\'' {
          if bytes.get(i + 1) == Some(&b'\'') {
            i += 2;
          } else {
            let literal = &sql[sq_start..=i];
            let inner = unescape_single_quoted_inner(&sql[sq_start + 1..i]);
            if !mod_path.is_empty()
              && (inner == "MODULE_PATHNAME" || (!raw_mod.is_empty() && inner == raw_mod))
            {
              out.push_str(&escape_sql_literal(mod_path)?);
            } else {
              out.push_str(literal);
            }
            state = SqlLexState::Normal;
            i += 1;
          }
        } else {
          i += 1;
        }
      }
      SqlLexState::EscapeQuote => {
        if bytes[i] == b'\\' {
          let step = sql[i + 1..]
            .chars()
            .next()
            .map_or(1, |ch| 1 + ch.len_utf8());
          out.push_str(&sql[i..i + step]);
          i += step;
        } else {
          let ch = sql[i..].chars().next().unwrap_or_default();
          out.push(ch);
          if ch == '\'' {
            state = SqlLexState::Normal;
          }
          i += ch.len_utf8();
        }
      }
      SqlLexState::DoubleQuote => {
        if bytes[i] == b'"' {
          if bytes.get(i + 1) == Some(&b'"') {
            out.push_str("\"\"");
            i += 2;
          } else {
            out.push('"');
            state = SqlLexState::Normal;
            i += 1;
          }
        } else {
          let ch = sql[i..].chars().next().unwrap_or_default();
          out.push(ch);
          i += ch.len_utf8();
        }
      }
      SqlLexState::LineComment => {
        let ch = sql[i..].chars().next().unwrap_or_default();
        out.push(ch);
        if ch == '\n' {
          state = SqlLexState::Normal;
        }
        i += ch.len_utf8();
      }
      SqlLexState::BlockComment(depth) => {
        if bytes[i] == b'/' && bytes.get(i + 1) == Some(&b'*') {
          out.push_str("/*");
          *depth += 1;
          i += 2;
        } else if bytes[i] == b'*' && bytes.get(i + 1) == Some(&b'/') {
          out.push_str("*/");
          *depth -= 1;
          if *depth == 0 {
            state = SqlLexState::Normal;
          }
          i += 2;
        } else {
          let ch = sql[i..].chars().next().unwrap_or_default();
          out.push(ch);
          i += ch.len_utf8();
        }
      }
      SqlLexState::DollarQuote(tag) => {
        if bytes[i..].starts_with(tag.as_slice()) {
          out.push_str(&sql[i..i + tag.len()]);
          i += tag.len();
          state = SqlLexState::Normal;
        } else if bytes[i] == b'@' {
          if let Some(next_rest) =
            consume_extschema_token(&sql[i..], target_schema, dep_schema_map, &mut out)?
          {
            i = sql.len() - next_rest.len();
          } else {
            out.push('@');
            i += 1;
          }
        } else {
          let ch = sql[i..].chars().next().unwrap_or_default();
          out.push(ch);
          i += ch.len_utf8();
        }
      }
    }
  }
  if state == SqlLexState::SingleQuote {
    out.push_str(&sql[sq_start..]);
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

/// Splits a PostgreSQL script cleanly into top-level SQL statements using a single-pass state machine.
#[must_use]
pub fn split_sql_stmt_li(sql: &str) -> Vec<String> {
  let bytes = sql.as_bytes();
  let mut state = SqlLexState::Normal;
  let mut stmt_li = Vec::new();
  let mut start = 0usize;
  let mut i = 0usize;

  while i < bytes.len() {
    match &mut state {
      SqlLexState::Normal => match bytes[i] {
        b'\'' => {
          state = SqlLexState::SingleQuote;
          i += 1;
        }
        b'e' | b'E'
          if bytes.get(i + 1) == Some(&b'\'')
            && !is_identifier_byte(bytes.get(i.wrapping_sub(1)).copied()) =>
        {
          state = SqlLexState::EscapeQuote;
          i += 2;
        }
        b'"' => {
          state = SqlLexState::DoubleQuote;
          i += 1;
        }
        b'-' if bytes.get(i + 1) == Some(&b'-') => {
          state = SqlLexState::LineComment;
          i += 2;
        }
        b'/' if bytes.get(i + 1) == Some(&b'*') => {
          state = SqlLexState::BlockComment(1);
          i += 2;
        }
        b'$' if !is_identifier_byte(bytes.get(i.wrapping_sub(1)).copied()) => {
          if let Some(tag_len) = match_dollar_tag(&bytes[i..]) {
            let tag = bytes[i..i + tag_len].to_vec();
            state = SqlLexState::DollarQuote(tag);
            i += tag_len;
          } else {
            i += 1;
          }
        }
        b';' => {
          let stmt = trim_leading_sql_comments(&sql[start..i]);
          if !stmt.is_empty() {
            stmt_li.push(stmt.to_owned());
          }
          i += 1;
          start = i;
        }
        _ => i += 1,
      },
      SqlLexState::SingleQuote => {
        if bytes[i] == b'\'' {
          if bytes.get(i + 1) == Some(&b'\'') {
            i += 2;
          } else {
            state = SqlLexState::Normal;
            i += 1;
          }
        } else {
          i += 1;
        }
      }
      SqlLexState::EscapeQuote => {
        if bytes[i] == b'\\' {
          i += 2;
        } else if bytes[i] == b'\'' {
          state = SqlLexState::Normal;
          i += 1;
        } else {
          i += 1;
        }
      }
      SqlLexState::DoubleQuote => {
        if bytes[i] == b'"' {
          if bytes.get(i + 1) == Some(&b'"') {
            i += 2;
          } else {
            state = SqlLexState::Normal;
            i += 1;
          }
        } else {
          i += 1;
        }
      }
      SqlLexState::LineComment => {
        if bytes[i] == b'\n' {
          state = SqlLexState::Normal;
        }
        i += 1;
      }
      SqlLexState::BlockComment(depth) => {
        if bytes[i] == b'/' && bytes.get(i + 1) == Some(&b'*') {
          *depth += 1;
          i += 2;
        } else if bytes[i] == b'*' && bytes.get(i + 1) == Some(&b'/') {
          *depth -= 1;
          if *depth == 0 {
            state = SqlLexState::Normal;
          }
          i += 2;
        } else {
          i += 1;
        }
      }
      SqlLexState::DollarQuote(tag) => {
        if bytes[i..].starts_with(tag.as_slice()) {
          i += tag.len();
          state = SqlLexState::Normal;
        } else {
          i += 1;
        }
      }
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
