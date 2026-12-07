//! Text-level helpers of the MariaDB execution path.
//!
//! The shared parser models the SQL grammar, but MariaDB table options and
//! prepared-statement substitution are wire-level facts. Keeping them here
//! avoids widening the dialect-neutral IR with server-only attributes.

use anydb_base::OwnedDatum;
use anydb_exec::datum_text;
use anydb_plan::Error as PlanError;

use crate::{
  engine::SqlErr,
  error::{Error, Result},
};

/// Keyword prefix of one table option list.
const ENGINE_KEYWORD: &str = "ENGINE";
/// Storage engine used when `CREATE TABLE` omits `ENGINE`.
pub(crate) const DEFAULT_ENGINE: &str = "InnoDB";

/// Byte offsets of every `?` placeholder outside comments and quoted spans.
///
/// Line comments (`-- ...`, `# ...`), block comments (`/* ... */`) and the
/// contents of string or identifier quotes never contribute a placeholder, so
/// preparation and execution agree on the bound parameter count.
#[must_use]
pub(crate) fn placeholder_pos_li(sql: &[u8]) -> Vec<usize> {
  let mut out = Vec::new();
  let mut idx = 0_usize;
  while idx < sql.len() {
    match sql[idx] {
      quote @ (b'\'' | b'"' | b'`') => idx = skip_quoted(sql, idx, quote),
      b'#' => idx = skip_line(sql, idx.saturating_add(1)),
      b'-'
        if sql.get(idx.saturating_add(1)) == Some(&b'-')
          && is_comment_boundary(sql.get(idx.saturating_add(2)).copied()) =>
      {
        idx = skip_line(sql, idx.saturating_add(2));
      }
      b'/' if sql.get(idx.saturating_add(1)) == Some(&b'*') => {
        idx = skip_block(sql, idx.saturating_add(2));
      }
      b'?' => {
        out.push(idx);
        idx += 1;
      }
      _ => idx += 1,
    }
  }
  out
}

/// Substitutes every `?` placeholder with its rendered SQL literal.
///
/// # Errors
///
/// Returns `1210` when the statement and the bound value count disagree.
pub(crate) fn substitute_param_li(sql: &str, literal_li: &[Vec<u8>]) -> Result<String> {
  let raw = sql.as_bytes();
  let pos_li = placeholder_pos_li(raw);
  if pos_li.len() != literal_li.len() {
    return Err(stmt_args_err());
  }
  let mut out = Vec::with_capacity(raw.len().saturating_add(32));
  let mut last = 0_usize;
  for (slot, pos) in pos_li.iter().enumerate() {
    out.extend_from_slice(&raw[last..*pos]);
    if let Some(literal) = literal_li.get(slot) {
      out.extend_from_slice(literal);
    }
    last = pos.saturating_add(1);
  }
  out.extend_from_slice(&raw[last..]);
  Ok(String::from_utf8_lossy(&out).into_owned())
}

/// Native `1210` failure of a malformed execute frame.
fn stmt_args_err() -> Error {
  Error::from(SqlErr::new(
    1210,
    "HY000",
    "Incorrect arguments to mysqld_stmt_execute",
  ))
}

/// Whether a byte can start the comment body of `--`.
fn is_comment_boundary(byte: Option<u8>) -> bool {
  byte.is_none_or(|byte| byte.is_ascii_whitespace())
}

/// Skips one quoted span and returns the offset just past its closing quote.
fn skip_quoted(sql: &[u8], start: usize, quote: u8) -> usize {
  let mut idx = start.saturating_add(1);
  while idx < sql.len() {
    let byte = sql[idx];
    if byte == b'\\' && quote != b'`' {
      idx = idx.saturating_add(2);
      continue;
    }
    if byte == quote {
      if sql.get(idx.saturating_add(1)) == Some(&quote) {
        idx = idx.saturating_add(2);
        continue;
      }
      return idx.saturating_add(1);
    }
    idx += 1;
  }
  idx
}

/// Skips one line comment and returns the offset of its terminating newline.
fn skip_line(sql: &[u8], start: usize) -> usize {
  let mut idx = start;
  while idx < sql.len() && sql[idx] != b'\n' {
    idx += 1;
  }
  idx
}

/// Skips one block comment and returns the offset just past `*/`.
fn skip_block(sql: &[u8], start: usize) -> usize {
  let mut idx = start;
  while idx < sql.len() {
    if sql[idx] == b'*' && sql.get(idx.saturating_add(1)) == Some(&b'/') {
      return idx.saturating_add(2);
    }
    idx += 1;
  }
  idx
}

/// Name of the column declared `AUTO_INCREMENT`, if any.
#[must_use]
pub(crate) fn auto_increment_column(sql: &str) -> Option<String> {
  let body = column_list(sql)?;
  for chunk in split_top_level(body) {
    let trimmed = chunk.trim_start();
    if starts_with_keyword(trimmed, "PRIMARY")
      || starts_with_keyword(trimmed, "UNIQUE")
      || starts_with_keyword(trimmed, "KEY")
      || starts_with_keyword(trimmed, "CONSTRAINT")
      || starts_with_keyword(trimmed, "INDEX")
      || starts_with_keyword(trimmed, "FOREIGN")
      || starts_with_keyword(trimmed, "CHECK")
      || starts_with_keyword(trimmed, "FULLTEXT")
      || starts_with_keyword(trimmed, "SPATIAL")
    {
      continue;
    }
    if contains_keyword(trimmed, "AUTO_INCREMENT") {
      return first_ident(trimmed);
    }
  }
  None
}

/// Storage engine declared by the trailing table option list.
#[must_use]
pub(crate) fn table_engine(sql: &str) -> String {
  let Some(close) = column_list_end(sql) else {
    return DEFAULT_ENGINE.to_owned();
  };
  let tail = &sql[close..];
  let Some(pos) = find_keyword(tail, ENGINE_KEYWORD) else {
    return DEFAULT_ENGINE.to_owned();
  };
  let after = tail[pos + ENGINE_KEYWORD.len()..].trim_start();
  let after = after.strip_prefix('=').unwrap_or(after).trim_start();
  first_ident(after).unwrap_or_else(|| DEFAULT_ENGINE.to_owned())
}

/// Substring between the first parenthesized table definition.
fn column_list(sql: &str) -> Option<&str> {
  let start = sql.find('(')?;
  let end = matching_close(sql, start)?;
  sql.get(start + 1..end)
}

/// Byte offset of the closing parenthesis of the table definition.
fn column_list_end(sql: &str) -> Option<usize> {
  let start = sql.find('(')?;
  matching_close(sql, start)
}

/// Finds the parenthesis balancing the one at `start`.
fn matching_close(sql: &str, start: usize) -> Option<usize> {
  let raw = sql.as_bytes();
  let mut depth = 0_i32;
  let mut quote: Option<u8> = None;
  let mut idx = start;
  while idx < raw.len() {
    let byte = raw[idx];
    match quote {
      Some(current) if byte == current => quote = None,
      Some(_) => {}
      None => match byte {
        b'\'' | b'"' | b'`' => quote = Some(byte),
        b'(' => depth += 1,
        b')' => {
          depth -= 1;
          if depth == 0 {
            return Some(idx);
          }
        }
        _ => {}
      },
    }
    idx += 1;
  }
  None
}

/// Splits one definition list on top-level commas.
fn split_top_level(text: &str) -> Vec<&str> {
  let raw = text.as_bytes();
  let mut out = Vec::new();
  let mut start = 0_usize;
  let mut depth = 0_i32;
  let mut quote: Option<u8> = None;
  let mut idx = 0_usize;
  while idx < raw.len() {
    let byte = raw[idx];
    match quote {
      Some(current) if byte == current => quote = None,
      Some(_) => {}
      None => match byte {
        b'\'' | b'"' | b'`' => quote = Some(byte),
        b'(' => depth += 1,
        b')' => depth -= 1,
        b',' if depth == 0 => {
          out.push(&text[start..idx]);
          start = idx + 1;
        }
        _ => {}
      },
    }
    idx += 1;
  }
  out.push(&text[start..]);
  out
}

/// First identifier token of one definition.
fn first_ident(text: &str) -> Option<String> {
  let trimmed = text.trim_start();
  let bytes = trimmed.as_bytes();
  if let Some(&quote) = bytes.first()
    && (quote == b'`' || quote == b'"')
  {
    let rest = &trimmed[1..];
    let end = rest.find(quote as char)?;
    return Some(rest.get(..end)?.to_owned());
  }
  let end = trimmed
    .find(|ch: char| !(ch.is_ascii_alphanumeric() || ch == '_' || ch == '$'))
    .unwrap_or(trimmed.len());
  let name = trimmed.get(..end)?;
  (!name.is_empty()).then(|| name.to_owned())
}

/// Whether `text` starts with `keyword` on a word boundary.
fn starts_with_keyword(text: &str, keyword: &str) -> bool {
  let head = text.get(..keyword.len());
  head.is_some_and(|head| head.eq_ignore_ascii_case(keyword))
    && text
      .as_bytes()
      .get(keyword.len())
      .is_none_or(|byte| !byte.is_ascii_alphanumeric() && *byte != b'_')
}

/// Whether `text` contains `keyword` as a standalone word.
fn contains_keyword(text: &str, keyword: &str) -> bool {
  find_keyword(text, keyword).is_some()
}

/// Byte offset of one standalone keyword.
fn find_keyword(text: &str, keyword: &str) -> Option<usize> {
  let upper = text.to_ascii_uppercase();
  let mut from = 0_usize;
  while let Some(rel) = upper.get(from..)?.find(keyword) {
    let pos = from + rel;
    let before_ok = pos == 0
      || !text
        .as_bytes()
        .get(pos - 1)
        .is_some_and(|byte| byte.is_ascii_alphanumeric() || *byte == b'_');
    let after = pos + keyword.len();
    let after_ok = text
      .as_bytes()
      .get(after)
      .is_none_or(|byte| !byte.is_ascii_alphanumeric() && *byte != b'_');
    if before_ok && after_ok {
      return Some(pos);
    }
    from = pos + keyword.len();
  }
  None
}

/// Converts one owned datum into its wire text, or `None` for SQL `NULL`.
#[must_use]
pub(crate) fn datum_raw(value: &OwnedDatum) -> Option<Vec<u8>> {
  if value.is_null() {
    return None;
  }
  Some(datum_text(value).into_bytes())
}

/// Maps one binder failure onto its native MariaDB diagnostic.
#[must_use]
pub(crate) fn plan_err(err: &PlanError) -> SqlErr {
  match err {
    PlanError::UndefinedTable { name } => {
      SqlErr::new(1146, "42S02", format!("Table '{name}' doesn't exist"))
    }
    PlanError::UndefinedColumn { name } => SqlErr::new(
      1054,
      "42S22",
      format!("Unknown column '{name}' in 'field list'"),
    ),
    PlanError::UndefinedDatabase { name } => {
      SqlErr::new(1049, "42000", format!("Unknown database '{name}'"))
    }
    PlanError::Unsupported(_) | PlanError::CrossDatabase { .. } => SqlErr::new(
      1235,
      "42000",
      "This version of MariaDB doesn't yet support requested feature",
    ),
    other => SqlErr::internal(format!("bind failed: {other}")),
  }
}
