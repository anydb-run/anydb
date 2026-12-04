//! PostgreSQL extension `.sql` installation & upgrade script preprocessor and splitter.

use std::{
  collections::VecDeque,
  fs::{read_dir, read_to_string},
  path::{Path, PathBuf},
};

use ihash::{HashMap, HashMapExt, HashSet, HashSetExt};

use crate::{
  control::PgControl,
  error::{AbiError, Result},
};

/// Resolves and preprocesses `ext--ver.sql` script contents for `target_version`.
pub fn load_install_script(
  ctrl: &PgControl,
  target_version: Option<&str>,
  target_schema: &str,
  lib_dir_li: &[PathBuf],
) -> Result<(String, Vec<String>)> {
  let ver = target_version.unwrap_or(&ctrl.default_version);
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

  for entry in entry_li.flatten() {
    let path = entry.path();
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

  let mut queue: VecDeque<(String, Vec<PathBuf>)> = VecDeque::new();
  let mut visited: HashSet<String> = HashSet::new();
  if let Some(start) = from_ver {
    if start == to_ver {
      return Ok(Vec::new());
    }
    visited.insert(start.to_owned());
    queue.push_back((start.to_owned(), Vec::new()));
  } else {
    base_li.sort_by(|a, b| a.0.cmp(&b.0));
    for (ver, path) in base_li {
      if ver == to_ver {
        return Ok(vec![path]);
      }
      if visited.insert(ver.clone()) {
        queue.push_back((ver, vec![path]));
      }
    }
  }

  while let Some((cur_ver, path_li)) = queue.pop_front() {
    let Some(next_li) = edge_map.get(&cur_ver) else {
      continue;
    };
    for (next_ver, edge_path) in next_li {
      let mut next_path_li = path_li.clone();
      next_path_li.push(edge_path.clone());
      if next_ver == to_ver {
        return Ok(next_path_li);
      }
      if visited.insert(next_ver.clone()) {
        queue.push_back((next_ver.clone(), next_path_li));
      }
    }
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
  let filtered_lines: Vec<&str> = raw
    .lines()
    .filter(|line| {
      let trimmed = line.trim_start();
      !trimmed.starts_with('\\')
    })
    .collect();
  let mut sql = filtered_lines.join("\n");
  sql = sql.replace("@extschema@", target_schema);
  sql = sql.replace("@extschema:public@", target_schema);
  if !mod_path.is_empty() {
    sql = sql.replace("MODULE_PATHNAME", &mod_path);
    if let Some(raw_mod) = &ctrl.module_pathname {
      sql = sql.replace(raw_mod, &mod_path);
    }
  }
  split_sql_stmt_li(&sql)
}

/// Resolves `module_pathname` (`$libdir/foo`) to an existing library path when available.
#[must_use]
pub fn resolve_module_path(ctrl: &PgControl, lib_dir_li: &[PathBuf]) -> String {
  let Some(raw) = &ctrl.module_pathname else {
    return ctrl.name.clone();
  };
  let lib_stem = raw.strip_prefix("$libdir/").unwrap_or(raw.as_str());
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
    DoubleQuote,
    LineComment,
    BlockComment(usize),
    DollarQuote(String),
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
        b'$' => {
          if let Some(tag_len) = match_dollar_tag(&bytes[i..]) {
            let tag = String::from_utf8_lossy(&bytes[i..i + tag_len]).into_owned();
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
        let tag_bytes = tag.as_bytes();
        if bytes[i..].starts_with(tag_bytes) {
          i += tag_bytes.len();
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
