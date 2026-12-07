//! PostgreSQL extension `.sql` installation & upgrade script preprocessor and splitter.

use std::{
  fs::{read_dir, read_to_string},
  path::{Path, PathBuf},
};

use ihash::{HashMap, HashMapExt, HashSet, HashSetExt};

use crate::{
  control::PgControl,
  error::{AbiError, Result},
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
) -> Result<(String, Vec<String>)> {
  let ver = target_version.unwrap_or(&ctrl.default_version);
  validate_version(ver)?;
  let script_dir = ctrl.script_dir();
  let direct = script_dir.join(format!("{}--{ver}.sql", ctrl.name));
  if direct.is_file() {
    let raw = read_to_string(&direct)?;
    let stmt_li = prepare_script_stmt_li(&raw, ctrl, target_schema, lib_dir_li);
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
    ));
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

  let Ok(entry_li) = read_dir(script_dir) else {
    return Err(AbiError::ScriptExec(format!(
      "extension script directory \"{}\" is unreadable",
      script_dir.display()
    )));
  };
  // Sort the directory listing so upgrade chains are deterministic across filesystems.
  let mut path_li: Vec<PathBuf> = entry_li.flatten().map(|entry| entry.path()).collect();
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

/// Applies PostgreSQL extension script substitutions and splits into top-level SQL statements.
#[must_use]
pub fn prepare_script_stmt_li(
  raw: &str,
  ctrl: &PgControl,
  target_schema: &str,
  lib_dir_li: &[PathBuf],
) -> Vec<String> {
  let mod_path = resolve_module_path(ctrl, lib_dir_li);
  // Strip psql meta-command lines, but never inside a `$$...$$` dollar-quoted body.
  let mut sql = strip_meta_commands(raw);
  sql = replace_extschema_tokens(&sql, target_schema);
  if !mod_path.is_empty() {
    let raw_mod = ctrl.module_pathname.as_deref().unwrap_or_default();
    sql = replace_module_tokens(&sql, &mod_path, raw_mod);
  }
  split_sql_stmt_li(&sql)
}

/// Removes `\`-prefixed psql meta-command lines outside dollar-quoted strings.
fn strip_meta_commands(raw: &str) -> String {
  let mut out = String::with_capacity(raw.len());
  let mut dollar_tag: Option<Vec<u8>> = None;
  for line in raw.lines() {
    let trimmed = line.trim_start();
    if dollar_tag.is_none() && trimmed.starts_with('\\') {
      continue;
    }
    out.push_str(line);
    out.push('\n');
    // Track dollar-quote delimiters across lines.
    let bytes = line.as_bytes();
    let mut idx = 0usize;
    while idx < bytes.len() {
      if bytes[idx] == b'$'
        && let Some(len) = match_dollar_tag(&bytes[idx..])
      {
        let tag = bytes[idx..idx + len].to_vec();
        if dollar_tag.as_ref() == Some(&tag) {
          dollar_tag = None;
        } else if dollar_tag.is_none() {
          dollar_tag = Some(tag);
        }
        idx += len;
        continue;
      }
      idx += 1;
    }
  }
  out
}

/// Replaces `@extschema@` and `@extschema:<dep>@` tokens.
fn replace_extschema_tokens(sql: &str, target_schema: &str) -> String {
  let mut out = String::with_capacity(sql.len());
  let mut rest = sql;
  while let Some(pos) = rest.find("@extschema") {
    out.push_str(&rest[..pos]);
    let after = &rest[pos..];
    // The closing `@` is the next `@` after the leading one.
    let Some(close) = after.get(1..).and_then(|tail| tail.find('@')) else {
      out.push_str(after);
      return out;
    };
    out.push_str(target_schema);
    rest = &after[close + 2..];
  }
  out.push_str(rest);
  out
}

/// Replaces `MODULE_PATHNAME` / raw module names only inside single-quoted SQL literals.
///
/// Matching the whole quoted literal (rather than a bare token scan) keeps apostrophes inside
/// comments and identifiers from desynchronizing the replacement.
fn replace_module_tokens(sql: &str, mod_path: &str, raw_mod: &str) -> String {
  let mut out = sql.replace("'MODULE_PATHNAME'", &format!("'{mod_path}'"));
  if !raw_mod.is_empty() {
    out = out.replace(&format!("'{raw_mod}'"), &format!("'{mod_path}'"));
  }
  out
}

/// Resolves `module_pathname` (`$libdir/foo`) to an existing library path when available.
#[must_use]
pub fn resolve_module_path(ctrl: &PgControl, lib_dir_li: &[PathBuf]) -> String {
  let Some(raw) = &ctrl.module_pathname else {
    return ctrl.name.clone();
  };
  let lib_stem = raw.strip_prefix("$libdir/").unwrap_or(raw.as_str());
  if lib_stem.contains("..") || lib_stem.contains('/') || lib_stem.contains('\\') {
    return raw.clone();
  }
  for dir in lib_dir_li {
    for candidate in [
      dir.join(format!("{lib_stem}.so")),
      dir.join(format!("lib{lib_stem}.so")),
      dir.join(lib_stem),
    ] {
      if candidate.is_file() {
        return candidate.to_string_lossy().into_owned();
      }
    }
  }
  raw.clone()
}

/// Splits a PostgreSQL script cleanly into top-level SQL statements using a single-pass state machine.
#[must_use]
pub fn split_sql_stmt_li(sql: &str) -> Vec<String> {
  #[derive(Clone, PartialEq, Eq)]
  enum State {
    Normal,
    SingleQuote,
    EscapeQuote,
    DoubleQuote,
    LineComment,
    BlockComment(usize),
    DollarQuote(Vec<u8>),
  }

  let bytes = sql.as_bytes();
  let mut state = State::Normal;
  let mut stmt_li = Vec::new();
  let mut start = 0usize;
  let mut i = 0usize;

  while i < bytes.len() {
    match &mut state {
      State::Normal => match bytes[i] {
        b'\'' => {
          state = State::SingleQuote;
          i += 1;
        }
        b'e' | b'E'
          if bytes.get(i + 1) == Some(&b'\'')
            && !is_identifier_byte(bytes.get(i.wrapping_sub(1)).copied()) =>
        {
          state = State::EscapeQuote;
          i += 2;
        }
        b'"' => {
          state = State::DoubleQuote;
          i += 1;
        }
        b'-' if bytes.get(i + 1) == Some(&b'-') => {
          state = State::LineComment;
          i += 2;
        }
        b'/' if bytes.get(i + 1) == Some(&b'*') => {
          state = State::BlockComment(1);
          i += 2;
        }
        b'$' if !is_identifier_byte(bytes.get(i.wrapping_sub(1)).copied()) => {
          if let Some(tag_len) = match_dollar_tag(&bytes[i..]) {
            let tag = bytes[i..i + tag_len].to_vec();
            state = State::DollarQuote(tag);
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
      State::SingleQuote => {
        if bytes[i] == b'\'' {
          if bytes.get(i + 1) == Some(&b'\'') {
            i += 2;
          } else {
            state = State::Normal;
            i += 1;
          }
        } else {
          i += 1;
        }
      }
      State::EscapeQuote => {
        if bytes[i] == b'\\' {
          i += 2;
        } else if bytes[i] == b'\'' {
          state = State::Normal;
          i += 1;
        } else {
          i += 1;
        }
      }
      State::DoubleQuote => {
        if bytes[i] == b'"' {
          if bytes.get(i + 1) == Some(&b'"') {
            i += 2;
          } else {
            state = State::Normal;
            i += 1;
          }
        } else {
          i += 1;
        }
      }
      State::LineComment => {
        if bytes[i] == b'\n' {
          state = State::Normal;
        }
        i += 1;
      }
      State::BlockComment(depth) => {
        if bytes[i] == b'/' && bytes.get(i + 1) == Some(&b'*') {
          *depth += 1;
          i += 2;
        } else if bytes[i] == b'*' && bytes.get(i + 1) == Some(&b'/') {
          *depth -= 1;
          if *depth == 0 {
            state = State::Normal;
          }
          i += 2;
        } else {
          i += 1;
        }
      }
      State::DollarQuote(tag) => {
        if bytes[i..].starts_with(tag.as_slice()) {
          i += tag.len();
          state = State::Normal;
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
