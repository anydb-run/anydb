//! Single-pass hstore text parser and canonical formatter.

use core::cmp::Ordering;
use std::borrow::Cow;

use anydb_plugin_core::{
  array::SqlArrayRef,
  plugin_err,
  sqlstate::{
    SQLSTATE_DATATYPE_MISMATCH, SQLSTATE_INVALID_TEXT_REPRESENTATION, SQLSTATE_SYNTAX_ERROR,
  },
};
use anydb_spi_plugin::{PluginErr, PluginResult};
use anydb_spi_type::{OwnedDatum, SqlType};

/// One borrowed `(key, value)` hstore pair; `None` value means SQL `NULL`.
pub(crate) type Pair<'a> = (Cow<'a, str>, Option<Cow<'a, str>>);

/// Token plus whether it was double-quoted (unquoted `NULL` detection).
type Token<'a> = (Cow<'a, str>, bool);

/// C `isspace()` set; `u8::is_ascii_whitespace` omits vertical tab.
#[inline]
const fn is_hstore_space(byte: u8) -> bool {
  matches!(byte, b' ' | b'\t' | b'\n' | 0x0b | 0x0c | b'\r')
}

#[inline]
const fn is_text_elem(ty: SqlType) -> bool {
  matches!(
    ty,
    SqlType::Text
      | SqlType::Varchar
      | SqlType::Bpchar
      | SqlType::Name
      | SqlType::Char
      | SqlType::Cstring
      | SqlType::Unknown
      | SqlType::VarBit
      | SqlType::Bit
  )
}

/// Single-pass byte parser mirroring PostgreSQL `get_val`/`parse_hstore`.
pub(crate) struct HstoreParser<'a> {
  raw: &'a str,
  pos: usize,
}

impl<'a> HstoreParser<'a> {
  pub(crate) const fn new(raw: &'a str) -> Self {
    Self { raw, pos: 0 }
  }

  /// Parses one `(key, =>, value)` group, returning `None` at the input end.
  pub(crate) fn next_pair(&mut self) -> PluginResult<Option<Pair<'a>>> {
    let Some((key, _)) = self.next_token(false)? else {
      return Ok(None);
    };
    self.skip_space();
    if self.peek() != Some(b'=') {
      return Err(self.syntax_error());
    }
    self.pos += 1;
    self.skip_space();
    if self.peek() != Some(b'>') {
      return Err(self.syntax_error());
    }
    self.pos += 1;
    let Some((value, escaped)) = self.next_token(true)? else {
      return Err(eof_error());
    };
    let value = if !escaped && value.len() == 4 && value.eq_ignore_ascii_case("null") {
      None
    } else {
      Some(value)
    };
    self.skip_space();
    match self.peek() {
      Some(b',') => self.pos += 1,
      None => {}
      Some(_) => return Err(self.syntax_error()),
    }
    Ok(Some((key, value)))
  }

  /// Scans one key or value token, honouring backslash escapes and the
  /// distinct key (`=`) / value (`,`) unquoted delimiters.
  fn next_token(&mut self, is_value: bool) -> PluginResult<Option<Token<'a>>> {
    let raw = self.raw;
    let raw_slice = raw.as_bytes();
    loop {
      match raw_slice.get(self.pos) {
        None => return Ok(None),
        Some(b'"') => return self.scan_quoted(),
        Some(b'\\') => return self.scan_unquoted(is_value, true),
        Some(b'=') if !is_value => return Err(self.syntax_error()),
        Some(&byte) if !is_hstore_space(byte) => return self.scan_unquoted(is_value, false),
        Some(_) => self.pos += 1,
      }
    }
  }

  fn scan_quoted(&mut self) -> PluginResult<Option<Token<'a>>> {
    let raw = self.raw;
    let raw_slice = raw.as_bytes();
    let len = raw_slice.len();
    self.pos += 1;
    let start = self.pos;
    let mut escaped_out: Option<String> = None;
    loop {
      if self.pos >= len {
        return Err(eof_error());
      }
      match raw_slice[self.pos] {
        b'\\' => {
          let buf = escaped_out.get_or_insert_with(|| raw[start..self.pos].to_owned());
          self.pos += 1;
          let Some(ch) = raw[self.pos..].chars().next() else {
            return Err(eof_error());
          };
          buf.push(ch);
          self.pos += ch.len_utf8();
        }
        b'"' => {
          let end = self.pos;
          self.pos += 1;
          let text = escaped_out.map_or_else(|| Cow::Borrowed(&raw[start..end]), Cow::Owned);
          return Ok(Some((text, true)));
        }
        byte => {
          let ch = raw[self.pos..].chars().next().unwrap_or(char::from(byte));
          if let Some(buf) = escaped_out.as_mut() {
            buf.push(ch);
          }
          self.pos += ch.len_utf8();
        }
      }
    }
  }

  fn scan_unquoted(
    &mut self,
    is_value: bool,
    starts_with_escape: bool,
  ) -> PluginResult<Option<Token<'a>>> {
    let raw = self.raw;
    let raw_slice = raw.as_bytes();
    let len = raw_slice.len();
    let start = self.pos;
    let mut escaped_out: Option<String> = if starts_with_escape {
      Some(String::new())
    } else {
      None
    };
    // PostgreSQL `GV_WAITVAL` always consumes the first byte, so a leading
    // delimiter byte is token content rather than an empty delimiter hit.
    let mut first = true;
    loop {
      if self.pos >= len {
        break;
      }
      match raw_slice[self.pos] {
        b'\\' => {
          let buf = escaped_out.get_or_insert_with(|| raw[start..self.pos].to_owned());
          self.pos += 1;
          let Some(ch) = raw[self.pos..].chars().next() else {
            return Err(eof_error());
          };
          buf.push(ch);
          self.pos += ch.len_utf8();
          first = false;
        }
        b'=' if !is_value && !first => break,
        b',' if is_value && !first => break,
        byte if is_hstore_space(byte) && !first => break,
        _ => {
          if let Some(buf) = escaped_out.as_mut() {
            let ch = raw[self.pos..].chars().next().unwrap_or('\0');
            buf.push(ch);
            self.pos += ch.len_utf8();
          } else {
            self.pos += 1;
          }
          first = false;
        }
      }
    }
    let text = escaped_out.map_or_else(|| Cow::Borrowed(&raw[start..self.pos]), Cow::Owned);
    Ok(Some((text, false)))
  }

  fn skip_space(&mut self) {
    let raw_slice = self.raw.as_bytes();
    while raw_slice
      .get(self.pos)
      .is_some_and(|&byte| is_hstore_space(byte))
    {
      self.pos += 1;
    }
  }

  #[inline]
  fn peek(&self) -> Option<u8> {
    self.raw.as_bytes().get(self.pos).copied()
  }

  fn syntax_error(&self) -> PluginErr {
    let near = self
      .raw
      .get(self.pos..)
      .and_then(|tail| tail.chars().next())
      .map_or_else(String::new, String::from);
    plugin_err(
      SQLSTATE_SYNTAX_ERROR,
      format!(
        "syntax error in hstore, near \"{near}\" at position {}",
        self.pos
      ),
    )
  }
}

fn eof_error() -> PluginErr {
  plugin_err(
    SQLSTATE_SYNTAX_ERROR,
    "syntax error in hstore: unexpected end of string",
  )
}

/// Compares keys in PostgreSQL's canonical `(length, byte)` order.
#[inline]
pub(crate) fn key_cmp(left: &str, right: &str) -> Ordering {
  left
    .len()
    .cmp(&right.len())
    .then_with(|| left.as_bytes().cmp(right.as_bytes()))
}

/// Parses every pair, preserving input order and zero-copy borrowed tokens.
fn parse_pair_li(raw: &str) -> PluginResult<Vec<Pair<'_>>> {
  let mut parser = HstoreParser::new(raw);
  let mut pair_li = Vec::new();
  while let Some(pair) = parser.next_pair()? {
    pair_li.push(pair);
  }
  Ok(pair_li)
}

/// Sorts pairs by PostgreSQL key order and keeps the last duplicate key.
pub(crate) fn sort_unique(pair_li: &mut Vec<Pair<'_>>) {
  pair_li.sort_by(|left, right| key_cmp(&left.0, &right.0));
  pair_li.reverse();
  pair_li.dedup_by(|left, right| left.0 == right.0);
  pair_li.reverse();
}

/// Parses and canonicalizes an hstore text value.
pub(crate) fn sorted_pair_li(raw: &str) -> PluginResult<Vec<Pair<'_>>> {
  let mut pair_li = parse_pair_li(raw)?;
  sort_unique(&mut pair_li);
  Ok(pair_li)
}

fn push_quoted(out: &mut String, text: &str) {
  out.push('"');
  let raw_slice = text.as_bytes();
  let mut start = 0;
  for (idx, &byte) in raw_slice.iter().enumerate() {
    if byte == b'"' || byte == b'\\' {
      out.push_str(&text[start..idx]);
      out.push('\\');
      out.push(char::from(byte));
      start = idx + 1;
    }
  }
  out.push_str(&text[start..]);
  out.push('"');
}

pub(crate) fn format_pair_li(pair_li: &[Pair<'_>]) -> String {
  let capacity: usize = pair_li
    .iter()
    .map(|(key, value)| {
      6 + key.len().saturating_mul(2) + value.as_ref().map_or(2, |val| val.len().saturating_mul(2))
    })
    .sum();
  let mut out = String::with_capacity(capacity);
  for (idx, (key, value)) in pair_li.iter().enumerate() {
    if idx > 0 {
      out.push_str(", ");
    }
    push_quoted(&mut out, key);
    out.push_str("=>");
    match value {
      Some(val) => push_quoted(&mut out, val),
      None => out.push_str("NULL"),
    }
  }
  out
}

pub(crate) fn ensure_text_array(array: SqlArrayRef<'_>) -> PluginResult<()> {
  if !array.is_empty() && !is_text_elem(array.elem_type()) {
    return Err(plugin_err(
      SQLSTATE_DATATYPE_MISMATCH,
      "hstore expects a text array argument",
    ));
  }
  Ok(())
}

pub(crate) fn array_text_at(array: SqlArrayRef<'_>, idx: usize) -> PluginResult<Option<&str>> {
  if array.is_null(idx) {
    return Ok(None);
  }
  array.get_str(idx).map(Some).ok_or_else(|| {
    plugin_err(
      SQLSTATE_INVALID_TEXT_REPRESENTATION,
      "invalid UTF-8 array element",
    )
  })
}

pub(crate) fn owned_value(value: Option<Cow<'_, str>>) -> OwnedDatum {
  value.map_or(OwnedDatum::Null, |val| {
    OwnedDatum::Text(val.into_owned().into())
  })
}
