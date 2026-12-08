//! SQL text helpers, prepared-statement bookkeeping and `SHOW` replies.

use core::slice;

use anydb_base::{Oid, SqlType};
use anydb_pg_net::Conn;
use anydb_pg_proto::{ExecOutput, FieldDescription, FormatCode};
use hipstr::LocalHipStr;

use super::Control;
use crate::{
  encode,
  error::Result,
  query::{PrepEntry, PrepTable},
};

/// Hard cap on named prepared statements per connection.
pub(crate) const PREP_CAP: usize = 1_024;

/// Whether one simple-query fragment may join an implicit batch transaction.
pub(super) fn sql_is_batchable(sql: &str) -> bool {
  let first = sql
    .trim_start()
    .split(|ch: char| ch.is_whitespace() || ch == '(')
    .next()
    .unwrap_or("");
  ![
    "begin",
    "start",
    "commit",
    "end",
    "rollback",
    "savepoint",
    "release",
    "copy",
  ]
  .iter()
  .any(|verb| first.eq_ignore_ascii_case(verb))
}

/// Whether `sql` is a `SET LOCAL` statement.
pub(super) fn is_set_local(sql: &str) -> bool {
  // Keep the common path allocation-free for the zero-alloc execution gate.
  let stripped;
  let text = if sql.contains("--") || sql.contains("/*") {
    stripped = strip_sql_comments(sql);
    stripped.as_str()
  } else {
    sql
  };
  let text = text.trim();
  text
    .get(..9)
    .is_some_and(|head| head.eq_ignore_ascii_case("SET LOCAL"))
    && text.as_bytes().get(9).is_some_and(u8::is_ascii_whitespace)
}

/// Whether one statement changes a session GUC or transaction-local set.
pub(super) fn sql_syncs_guc(sql: &str) -> bool {
  let text = sql.trim_start();
  [
    "SET",
    "RESET",
    "DISCARD",
    "ROLLBACK",
    "COMMIT",
    "RELEASE",
    "SAVEPOINT",
  ]
  .iter()
  .any(|verb| {
    text
      .get(..verb.len())
      .is_some_and(|head| head.eq_ignore_ascii_case(verb))
  })
}

/// Whether one executor output changes a session GUC or transaction-local set.
pub(super) fn output_syncs_guc(out: &ExecOutput<'_>) -> bool {
  let ExecOutput::Command { cmd_tag } = out else {
    return false;
  };
  [
    "SET",
    "RESET",
    "DISCARD",
    "ROLLBACK",
    "COMMIT",
    "RELEASE",
    "SAVEPOINT",
  ]
  .iter()
  .any(|prefix| cmd_tag.starts_with(prefix))
}

/// Inserts or updates one prepared-statement entry.
///
/// The existing entry is probed before the owned key is built, so a client that
/// re-parses the same name performs no heap work even when the statement text
/// is longer than the inline string capacity.
#[doc(hidden)]
pub fn prep_upsert(prep: &mut PrepTable, stmt: &str, sql: &str, param_oid_li: &[Oid]) {
  match prep.get_mut(stmt) {
    Some(entry) => {
      entry.sql.clear();
      entry.sql.push_str(sql);
      entry.param_oid_li.clear();
      entry.param_oid_li.extend_from_slice(param_oid_li);
    }
    None => {
      prep.insert(
        LocalHipStr::from(stmt),
        PrepEntry {
          sql: sql.to_owned(),
          param_oid_li: param_oid_li.to_vec(),
        },
      );
    }
  }
}

/// Sends a row description or `NoData` for one described object.
pub(super) fn send_field_list(
  conn: &mut Conn,
  field_li: &[FieldDescription<'_>],
) -> Result<Control> {
  if field_li.is_empty() {
    encode::send_no_data(conn)?;
  } else {
    encode::send_row_description(conn, field_li)?;
  }
  Ok(Control::Continue)
}

/// Extracts the setting name from a `SHOW name` statement.
///
/// Returns `None` for other statements and for `SHOW ALL`, which returns a
/// two-column row set that the executor still describes itself.
#[must_use]
pub fn show_setting_key(sql: &str) -> Option<String> {
  let text = strip_sql_comments(sql);
  let text = text.trim().trim_end_matches(';').trim();
  let mut word_iter = text.split_whitespace();
  if !word_iter.next()?.eq_ignore_ascii_case("show") {
    return None;
  }
  let setting: Vec<&str> = word_iter.collect();
  if setting.is_empty() || (setting.len() == 1 && setting[0].eq_ignore_ascii_case("all")) {
    return None;
  }
  // PostgreSQL canonicalizes these multi-word names in its column header.
  let joined = setting.join(" ").to_ascii_lowercase();
  Some(match joined.as_str() {
    "time zone" => String::from("timezone"),
    "transaction isolation level" => String::from("transaction_isolation"),
    _ => joined,
  })
}

/// Removes SQL line comments and nested block comments before a word scan.
///
/// Quoted literals, quoted identifiers and dollar-quoted bodies are preserved
/// verbatim, and non-ASCII text is copied by `char` so multi-byte UTF-8 never
/// turns into mojibake (the previous byte-to-`char` cast did).
pub(super) fn strip_sql_comments(sql: &str) -> String {
  let raw = sql.as_bytes();
  if !sql.contains("--") && !sql.contains("/*") {
    return sql.to_owned();
  }
  let mut out = String::with_capacity(sql.len());
  let mut idx = 0;
  let mut block_depth = 0_u32;
  let mut in_single = false;
  let mut in_escape_single = false;
  let mut in_double = false;
  let mut dollar_tag: Option<&str> = None;

  while idx < raw.len() {
    if block_depth > 0 {
      if raw[idx] == b'/' && raw.get(idx + 1) == Some(&b'*') {
        block_depth = block_depth.saturating_add(1);
        idx += 2;
      } else if raw[idx] == b'*' && raw.get(idx + 1) == Some(&b'/') {
        block_depth -= 1;
        idx += 2;
        if block_depth == 0 {
          out.push(' ');
        }
      } else {
        idx += next_char_len(sql, idx);
      }
      continue;
    }

    if let Some(tag) = dollar_tag {
      if sql[idx..].starts_with(tag) {
        out.push_str(tag);
        idx += tag.len();
        dollar_tag = None;
        continue;
      }
      let ch = sql[idx..].chars().next().unwrap_or('\0');
      out.push(ch);
      idx += ch.len_utf8();
      continue;
    }

    if in_single {
      if in_escape_single && raw[idx] == b'\\' {
        out.push('\\');
        idx += 1;
        if idx < raw.len() {
          let ch = sql[idx..].chars().next().unwrap_or('\0');
          out.push(ch);
          idx += ch.len_utf8();
        }
        continue;
      }
      let ch = sql[idx..].chars().next().unwrap_or('\0');
      out.push(ch);
      idx += ch.len_utf8();
      if ch == '\'' {
        if raw.get(idx) == Some(&b'\'') {
          out.push('\'');
          idx += 1;
        } else {
          in_single = false;
          in_escape_single = false;
        }
      }
      continue;
    }

    if in_double {
      let ch = sql[idx..].chars().next().unwrap_or('\0');
      out.push(ch);
      idx += ch.len_utf8();
      if ch == '"' {
        if raw.get(idx) == Some(&b'"') {
          out.push('"');
          idx += 1;
        } else {
          in_double = false;
        }
      }
      continue;
    }

    if raw[idx] == b'-' && raw.get(idx + 1) == Some(&b'-') {
      idx += 2;
      while idx < raw.len() && raw[idx] != b'\n' {
        idx += next_char_len(sql, idx);
      }
      if idx < raw.len() {
        out.push('\n');
        idx += 1;
      }
      continue;
    }

    if raw[idx] == b'/' && raw.get(idx + 1) == Some(&b'*') {
      block_depth = 1;
      idx += 2;
      continue;
    }

    if (raw[idx] == b'e' || raw[idx] == b'E')
      && raw.get(idx + 1) == Some(&b'\'')
      && (idx == 0 || !(raw[idx - 1].is_ascii_alphanumeric() || raw[idx - 1] == b'_'))
    {
      in_single = true;
      in_escape_single = true;
      out.push(raw[idx] as char);
      out.push('\'');
      idx += 2;
      continue;
    }

    if raw[idx] == b'\'' {
      in_single = true;
      in_escape_single = false;
      out.push('\'');
      idx += 1;
      continue;
    }

    if raw[idx] == b'"' {
      in_double = true;
      out.push('"');
      idx += 1;
      continue;
    }

    if raw[idx] == b'$'
      && let Some(tag_len) = dollar_tag_len(&sql[idx..])
    {
      let tag = &sql[idx..idx + tag_len];
      out.push_str(tag);
      idx += tag_len;
      dollar_tag = Some(tag);
      continue;
    }

    let ch = sql[idx..].chars().next().unwrap_or('\0');
    out.push(ch);
    idx += ch.len_utf8();
  }
  out
}

/// Byte length of the next UTF-8 scalar; a malformed byte advances by one.
fn next_char_len(sql: &str, idx: usize) -> usize {
  sql[idx..].chars().next().map_or(1, char::len_utf8)
}

/// Length of a `$tag$` opening delimiter at the start of `text`.
fn dollar_tag_len(text: &str) -> Option<usize> {
  let byte_li = text.as_bytes();
  if byte_li.first() != Some(&b'$') {
    return None;
  }
  for (idx, byte) in byte_li.iter().enumerate().skip(1) {
    if *byte == b'$' {
      return Some(idx + 1);
    }
    if !(byte.is_ascii_alphanumeric() || *byte == b'_') {
      return None;
    }
  }
  None
}

/// Sends the single text column a `SHOW` statement returns.
pub(super) fn send_show_description(conn: &mut Conn, name: &str) -> Result<Control> {
  let field = FieldDescription::new(name, SqlType::Text, FormatCode::Text);
  encode::send_row_description(conn, slice::from_ref(&field))?;
  Ok(Control::Continue)
}

/// Returns true if `sql` contains `;` outside single- or double-quoted strings.
pub(super) fn has_unquoted_semicolon(sql: &str) -> bool {
  let mut quote = 0_u8;
  let raw = sql.as_bytes();
  let mut idx = 0;
  while idx < raw.len() {
    let ch = raw[idx];
    if quote != 0 {
      if ch == quote {
        if raw.get(idx + 1) == Some(&quote) {
          idx += 2;
          continue;
        }
        quote = 0;
      }
    } else if ch == b'\'' || ch == b'"' {
      quote = ch;
    } else if ch == b';' {
      return true;
    }
    idx += 1;
  }
  false
}
