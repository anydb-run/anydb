//! SQL comment stripping shared across SQL front ends and text tools.
//!
//! Line comments (`--`) and nested block comments (`/* ... */`) are removed
//! using PostgreSQL lexical rules shared with [`crate::Lexer`] so comments
//! never hide or split tokens differently on any path.
//!
//! Quoted literals, quoted identifiers and dollar-quoted bodies are copied
//! verbatim using slice copies on validated UTF-8 boundaries.

use std::borrow::Cow;

use memchr::{memchr, memchr2, memmem};

use crate::lexer::{dollar_tag_len, is_ident_cont};

/// Removes SQL line comments and nested block comments.
///
/// Returns [`Cow::Borrowed`] when the input contains no comment opener, so the
/// hot path stays allocation-free.
#[must_use]
pub fn strip_sql_comments(sql: &str) -> Cow<'_, str> {
  let raw = sql.as_bytes();
  if !sql.contains("--") && !sql.contains("/*") {
    return Cow::Borrowed(sql);
  }
  let mut out = String::with_capacity(sql.len());
  let mut idx = 0;
  let mut in_single = false;
  let mut in_escape_single = false;
  let mut in_double = false;
  let mut dollar_tag: Option<&str> = None;

  while idx < raw.len() {
    if let Some(tag) = dollar_tag {
      match memmem::find(&raw[idx..], tag.as_bytes()) {
        Some(at) => {
          let end = idx + at + tag.len();
          out.push_str(&sql[idx..end]);
          idx = end;
          dollar_tag = None;
        }
        None => {
          out.push_str(&sql[idx..]);
          break;
        }
      }
      continue;
    }

    if in_single {
      if in_escape_single {
        let Some(at) = memchr2(b'\'', b'\\', &raw[idx..]) else {
          out.push_str(&sql[idx..]);
          break;
        };
        let hit = idx + at;
        out.push_str(&sql[idx..hit]);
        if raw[hit] == b'\\' {
          out.push('\\');
          if let Some(ch) = sql[hit + 1..].chars().next() {
            out.push(ch);
            idx = hit + 1 + ch.len_utf8();
          } else {
            idx = hit + 1;
          }
        } else if raw.get(hit + 1) == Some(&b'\'') {
          out.push_str("''");
          idx = hit + 2;
        } else {
          out.push('\'');
          idx = hit + 1;
          in_single = false;
          in_escape_single = false;
        }
      } else {
        let Some(at) = memchr(b'\'', &raw[idx..]) else {
          out.push_str(&sql[idx..]);
          break;
        };
        let hit = idx + at;
        out.push_str(&sql[idx..hit]);
        if raw.get(hit + 1) == Some(&b'\'') {
          out.push_str("''");
          idx = hit + 2;
        } else {
          out.push('\'');
          idx = hit + 1;
          in_single = false;
        }
      }
      continue;
    }

    if in_double {
      let Some(at) = memchr(b'"', &raw[idx..]) else {
        out.push_str(&sql[idx..]);
        break;
      };
      let hit = idx + at;
      out.push_str(&sql[idx..hit]);
      if raw.get(hit + 1) == Some(&b'"') {
        out.push_str("\"\"");
        idx = hit + 2;
      } else {
        out.push('"');
        idx = hit + 1;
        in_double = false;
      }
      continue;
    }

    let plain_start = idx;
    while idx < raw.len() && !matches!(raw[idx], b'-' | b'/' | b'\'' | b'"' | b'$') {
      idx += 1;
    }
    if idx > plain_start {
      out.push_str(&sql[plain_start..idx]);
    }
    if idx >= raw.len() {
      break;
    }

    match raw[idx] {
      b'-' if raw.get(idx + 1) == Some(&b'-') => {
        idx += 2;
        match memchr2(b'\n', b'\r', &raw[idx..]) {
          Some(at) => {
            idx += at;
            out.push(raw[idx] as char);
            idx += 1;
          }
          None => break,
        }
      }
      b'/' if raw.get(idx + 1) == Some(&b'*') => {
        idx += 2;
        let mut depth = 1_u32;
        while depth > 0 {
          let Some(at) = memchr2(b'*', b'/', &raw[idx..]) else {
            idx = raw.len();
            break;
          };
          let hit = idx + at;
          match (raw[hit], raw.get(hit + 1).copied()) {
            (b'*', Some(b'/')) => {
              depth -= 1;
              idx = hit + 2;
              if depth == 0 {
                out.push(' ');
              }
            }
            (b'/', Some(b'*')) => {
              let Some(next) = depth.checked_add(1) else {
                idx = raw.len();
                break;
              };
              depth = next;
              idx = hit + 2;
            }
            _ => idx = hit + 1,
          }
        }
      }
      b'\'' => {
        let is_escape = idx > 0
          && matches!(raw[idx - 1], b'e' | b'E')
          && (idx == 1 || !is_ident_cont(raw[idx - 2]));
        in_single = true;
        in_escape_single = is_escape;
        out.push('\'');
        idx += 1;
      }
      b'"' => {
        in_double = true;
        out.push('"');
        idx += 1;
      }
      b'$'
        if (idx == 0 || !is_ident_cont(raw[idx - 1]))
          && let Some(tag_len) = dollar_tag_len(&raw[idx..]) =>
      {
        let tag = &sql[idx..idx + tag_len];
        out.push_str(tag);
        idx += tag_len;
        dollar_tag = Some(tag);
      }
      byte => {
        out.push(byte as char);
        idx += 1;
      }
    }
  }
  Cow::Owned(out)
}
