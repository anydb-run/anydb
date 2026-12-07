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

/// Removes SQL line and block comments before a cheap word scan.
pub(super) fn strip_sql_comments(sql: &str) -> String {
  let raw = sql.as_bytes();
  let mut out = String::with_capacity(sql.len());
  let mut pos = 0;
  while pos < raw.len() {
    if raw[pos] == b'-' && raw.get(pos + 1) == Some(&b'-') {
      while pos < raw.len() && raw[pos] != b'\n' {
        pos += 1;
      }
    } else if raw[pos] == b'/' && raw.get(pos + 1) == Some(&b'*') {
      pos += 2;
      while pos + 1 < raw.len() && !(raw[pos] == b'*' && raw[pos + 1] == b'/') {
        pos += 1;
      }
      pos = (pos + 2).min(raw.len());
    } else {
      out.push(raw[pos] as char);
      pos += 1;
    }
  }
  out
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
