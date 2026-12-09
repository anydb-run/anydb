//! SQL text scanning and option parsing shared by database and role DDL.
//!
//! Keyword detection must ignore string literals, quoted identifiers, dollar
//! quotes and comments, so a password literal such as `PASSWORD 'superuser'`
//! can never be mistaken for an attribute keyword.

use crate::sql::util::parse_dollar_tag;

/// Replaces every comment and quoted span with spaces while preserving byte
/// offsets, so keyword searches cannot match literal text.
pub(super) fn mask_sql_literals(sql: &str) -> String {
  let raw = sql.as_bytes();
  let mut out = vec![b' '; raw.len()];
  let mut idx = 0usize;
  while idx < raw.len() {
    match raw[idx] {
      b'-' if raw.get(idx + 1) == Some(&b'-') => {
        idx += 2;
        while idx < raw.len() && raw[idx] != b'\n' {
          idx += 1;
        }
      }
      b'/' if raw.get(idx + 1) == Some(&b'*') => {
        let mut depth = 1_u32;
        idx += 2;
        while idx < raw.len() && depth > 0 {
          if raw[idx] == b'/' && raw.get(idx + 1) == Some(&b'*') {
            depth = depth.saturating_add(1);
            idx += 2;
          } else if raw[idx] == b'*' && raw.get(idx + 1) == Some(&b'/') {
            depth -= 1;
            idx += 2;
          } else {
            idx += 1;
          }
        }
      }
      b'\'' => {
        idx += 1;
        while idx < raw.len() {
          if raw[idx] == b'\'' {
            if raw.get(idx + 1) == Some(&b'\'') {
              idx += 2;
              continue;
            }
            idx += 1;
            break;
          }
          idx += 1;
        }
      }
      b'"' => {
        idx += 1;
        while idx < raw.len() {
          if raw[idx] == b'"' {
            if raw.get(idx + 1) == Some(&b'"') {
              idx += 2;
              continue;
            }
            idx += 1;
            break;
          }
          idx += 1;
        }
      }
      b'$' => match parse_dollar_tag(&sql[idx..]) {
        Some(tag_len) => {
          let tag = &sql[idx..idx + tag_len];
          idx += tag_len;
          match sql[idx..].find(tag) {
            Some(pos) => idx += pos + tag.len(),
            None => idx = raw.len(),
          }
        }
        None => {
          out[idx] = raw[idx];
          idx += 1;
        }
      },
      byte => {
        out[idx] = byte;
        idx += 1;
      }
    }
  }
  String::from_utf8(out).unwrap_or_else(|_| sql.to_owned())
}

/// Whether `word` appears as a standalone identifier token in `text`.
pub(super) fn has_word_ci(text: &str, word: &str) -> bool {
  find_word_ci(text, word).is_some()
}

/// Returns the first byte offset of `word` as a standalone token.
pub(super) fn find_word_ci(text: &str, word: &str) -> Option<usize> {
  let bytes = text.as_bytes();
  let pat = word.as_bytes();
  if pat.is_empty() || bytes.len() < pat.len() {
    return None;
  }
  let last = bytes.len() - pat.len();
  for pos in 0..=last {
    if !bytes[pos..pos + pat.len()].eq_ignore_ascii_case(pat) {
      continue;
    }
    let before_ok = pos == 0 || !is_ident_byte(bytes[pos - 1]);
    let after_ok = bytes
      .get(pos + pat.len())
      .is_none_or(|byte| !is_ident_byte(*byte));
    if before_ok && after_ok {
      return Some(pos);
    }
  }
  None
}

fn is_ident_byte(byte: u8) -> bool {
  byte.is_ascii_alphanumeric() || byte == b'_' || byte == b'$'
}

/// Parses `PASSWORD 'literal'` or `PASSWORD NULL` from the original text.
pub(super) fn parse_password_opt(sql: &str) -> Option<Option<String>> {
  let masked = mask_sql_literals(sql);
  let pos = find_word_ci(&masked, "password")?;
  let rest = sql[pos + "password".len()..].trim_start();
  if let Some(inner) = unquote_single_literal(rest) {
    return Some(Some(inner));
  }
  if rest
    .get(..4)
    .is_some_and(|head| head.eq_ignore_ascii_case("null"))
  {
    return Some(None);
  }
  None
}

/// Parses `IN DATABASE <db>` before `SET` or `RESET` in `ALTER ROLE`.
pub(super) fn parse_role_in_database(sql: &str) -> Option<String> {
  let masked = mask_sql_literals(sql);
  let pos = find_word_ci(&masked, "in")?;
  let after_in = masked.get(pos + 2..)?.trim_start();
  let off = masked.len() - after_in.len();
  if !starts_with_word(after_in, "database") {
    return None;
  }
  let rest = sql.get(off + 8..)?.trim_start();
  let ident = first_ident_token(rest);
  (!ident.is_empty()).then_some(ident)
}

/// Parses `SET role = value` or `RESET role` without depending on whitespace.
pub(super) fn parse_role_set_guc(sql: &str) -> Option<String> {
  let masked = mask_sql_literals(sql);
  if let Some(pos) = find_word_ci(&masked, "set") {
    let after_set = sql[pos + 3..].trim_start();
    let masked_rest = masked[pos + 3..].trim_start();
    if starts_with_word(masked_rest, "role") {
      let mut rest = after_set[4..].trim_start();
      if let Some(after_eq) = rest.strip_prefix('=') {
        rest = after_eq.trim_start();
      } else if rest
        .get(..2)
        .is_some_and(|head| head.eq_ignore_ascii_case("to"))
      {
        rest = rest[2..].trim_start();
      } else {
        return None;
      }
      if let Some(lit) = unquote_single_literal(rest) {
        return Some(lit);
      }
      let tok = first_ident_token(rest);
      return (!tok.is_empty()).then_some(tok);
    }
  }
  if let Some(pos) = find_word_ci(&masked, "reset") {
    let masked_rest = masked[pos + 5..].trim_start();
    if starts_with_word(masked_rest, "role") {
      return Some(String::from("default"));
    }
  }
  None
}

/// Parses a `TEMPLATE` or `OWNER` identifier option from `CREATE DATABASE`.
pub(super) fn parse_db_ident_opt(sql: &str, key: &str) -> Option<String> {
  let masked = mask_sql_literals(sql);
  let pos = find_word_ci(&masked, key)?;
  let mut rest = sql[pos + key.len()..].trim_start();
  if let Some(after_eq) = rest.strip_prefix('=') {
    rest = after_eq.trim_start();
  }
  let ident = first_ident_token(rest);
  (!ident.is_empty()).then_some(ident)
}

/// Parses a boolean `ALTER DATABASE` option such as `ALLOW_CONNECTIONS = false`.
pub(super) fn parse_db_bool_opt(sql: &str, key: &str) -> Option<bool> {
  let masked = mask_sql_literals(sql);
  let pos = find_word_ci(&masked, key)?;
  let mut rest = sql[pos + key.len()..].trim_start();
  if let Some(after_eq) = rest.strip_prefix('=') {
    rest = after_eq.trim_start();
  }
  let val = first_ident_token(rest);
  match val.as_str() {
    "true" | "on" | "yes" | "1" => Some(true),
    "false" | "off" | "no" | "0" => Some(false),
    _ => None,
  }
}

/// Whether the statement carries a `WITH (FORCE)` clause outside literals.
pub(super) fn sql_has_with_force(sql: &str) -> bool {
  let masked = mask_sql_literals(sql);
  has_word_ci(&masked, "with") && has_word_ci(&masked, "force")
}

/// Decodes exactly one single-quoted literal with `''` escapes.
pub(super) fn unquote_single_literal(raw: &str) -> Option<String> {
  let after = raw.strip_prefix('\'')?;
  let mut out = String::new();
  let mut chars = after.chars().peekable();
  while let Some(ch) = chars.next() {
    if ch == '\'' {
      if chars.peek() == Some(&'\'') {
        let _ = chars.next();
        out.push('\'');
      } else {
        return Some(out);
      }
    } else {
      out.push(ch);
    }
  }
  None
}

/// Reads the first unquoted identifier token, folding it to lower case.
pub(super) fn first_ident_token(raw: &str) -> String {
  let trimmed = raw.trim().trim_end_matches(';').trim();
  if let Some(stripped) = trimmed.strip_prefix('"') {
    let mut out = String::new();
    let mut chars = stripped.chars().peekable();
    while let Some(ch) = chars.next() {
      if ch == '"' {
        if chars.peek() == Some(&'"') {
          let _ = chars.next();
          out.push('"');
        } else {
          break;
        }
      } else {
        out.push(ch);
      }
    }
    return out;
  }
  let end = trimmed
    .as_bytes()
    .iter()
    .position(|byte| !is_ident_byte(*byte))
    .unwrap_or(trimmed.len());
  trimmed[..end].to_ascii_lowercase()
}

fn starts_with_word(text: &str, word: &str) -> bool {
  text
    .get(..word.len())
    .is_some_and(|head| head.eq_ignore_ascii_case(word))
    && text
      .as_bytes()
      .get(word.len())
      .is_none_or(|byte| !is_ident_byte(*byte))
}
