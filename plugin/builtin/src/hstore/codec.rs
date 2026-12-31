//! Single-pass hstore text parser, canonical formatter and key helpers.
//!
//! The parser mirrors `contrib/hstore/hstore_io.c` (`get_val` / `parse_hstore`),
//! and the canonical output matches `hstore_out`: pairs are ordered by
//! `(key length, key bytes)` and every key/value is double-quoted.

use core::cmp::Ordering;
use std::borrow::Cow;

use anydb_plugin_core::{
  SQLSTATE_INVALID_TEXT_REPRESENTATION, SQLSTATE_SYNTAX_ERROR, SqlArrayRef, plugin_err,
};
use anydb_spi_plugin::{PluginErr, PluginResult};
use anydb_spi_type::OwnedDatum;

/// One borrowed `(key, value)` pair; a `None` value means SQL `NULL`.
pub(crate) type Pair<'a> = (Cow<'a, str>, Option<Cow<'a, str>>);

/// Token plus whether it was double-quoted (unquoted `NULL` means SQL `NULL`).
type Token<'a> = (Cow<'a, str>, bool);

/// C `isspace()` set; `u8::is_ascii_whitespace` omits vertical tab.
#[inline]
const fn is_hstore_space(byte: u8) -> bool {
  matches!(byte, b' ' | b'\t' | b'\n' | 0x0b | 0x0c | b'\r')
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
    match self.peek() {
      None => return Err(eof_error()), // `WEQ` end of input
      Some(b'=') => self.pos += 1,
      Some(_) => return Err(self.syntax_error()),
    }
    self.skip_space();
    match self.peek() {
      None => return Err(eof_error()), // `WGT` end of input
      Some(b'>') => self.pos += 1,
      Some(_) => return Err(self.syntax_error()),
    }
    let Some((value, quoted)) = self.next_token(true)? else {
      return Err(eof_error()); // `WVAL` end of input
    };
    let value = if !quoted && value.len() == 4 && value.eq_ignore_ascii_case("null") {
      None
    } else {
      Some(value)
    };
    self.skip_space();
    match self.peek() {
      Some(b',') => self.pos += 1, // `WDEL` continues with the next pair
      None => {}
      Some(_) => return Err(self.syntax_error()),
    }
    Ok(Some((key, value)))
  }

  /// Scans one key or value token, honouring backslash escapes and the
  /// distinct key (`=`) / value (`,`) unquoted delimiters.
  fn next_token(&mut self, is_value: bool) -> PluginResult<Option<Token<'a>>> {
    let bytes = self.raw.as_bytes();
    loop {
      match bytes.get(self.pos) {
        None => return Ok(None),
        Some(b'"') => return self.scan_quoted(),
        Some(b'\\') => return self.scan_unquoted(is_value, true),
        Some(b'=') if !is_value => return Err(self.syntax_error()),
        Some(&byte) if !is_hstore_space(byte) => return self.scan_unquoted(is_value, false),
        Some(_) => self.pos += 1,
      }
    }
  }

  /// Scans a double-quoted token, unfolding `\<char>` escapes.
  fn scan_quoted(&mut self) -> PluginResult<Option<Token<'a>>> {
    let raw = self.raw;
    let bytes = raw.as_bytes();
    self.pos += 1;
    let start = self.pos;
    let mut escaped: Option<String> = None;
    loop {
      let Some(&byte) = bytes.get(self.pos) else {
        return Err(eof_error()); // `GV_INESCVAL` end of input
      };
      match byte {
        b'\\' => {
          let buf = escaped.get_or_insert_with(|| raw[start..self.pos].to_owned());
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
          let text = escaped.map_or_else(|| Cow::Borrowed(&raw[start..end]), Cow::Owned);
          return Ok(Some((text, true)));
        }
        _ => {
          let Some(ch) = raw[self.pos..].chars().next() else {
            return Err(eof_error());
          };
          if let Some(buf) = escaped.as_mut() {
            buf.push(ch);
          }
          self.pos += ch.len_utf8();
        }
      }
    }
  }

  /// Scans an unquoted token; every `\` starts a verbatim `\<char>` escape.
  ///
  /// `GV_WAITVAL` always consumes the first byte, so a leading delimiter byte
  /// is token content rather than an empty token followed by the delimiter.
  fn scan_unquoted(
    &mut self,
    is_value: bool,
    starts_with_escape: bool,
  ) -> PluginResult<Option<Token<'a>>> {
    let raw = self.raw;
    let bytes = raw.as_bytes();
    let start = self.pos;
    let mut escaped: Option<String> = starts_with_escape.then(String::new);
    let mut first = true;
    while let Some(&byte) = bytes.get(self.pos) {
      match byte {
        b'\\' => {
          let buf = escaped.get_or_insert_with(|| raw[start..self.pos].to_owned());
          self.pos += 1;
          let Some(ch) = raw[self.pos..].chars().next() else {
            return Err(eof_error()); // `GV_WAITESCIN` end of input
          };
          buf.push(ch);
          self.pos += ch.len_utf8();
        }
        b'=' if !is_value && !first => break,
        b',' if is_value && !first => break,
        _ if is_hstore_space(byte) && !first => break,
        _ => {
          if let Some(buf) = escaped.as_mut() {
            let Some(ch) = raw[self.pos..].chars().next() else {
              return Err(eof_error());
            };
            buf.push(ch);
            self.pos += ch.len_utf8();
          } else {
            self.pos += 1;
          }
        }
      }
      first = false;
    }
    let text = escaped.map_or_else(|| Cow::Borrowed(&raw[start..self.pos]), Cow::Owned);
    Ok(Some((text, false)))
  }

  fn skip_space(&mut self) {
    let bytes = self.raw.as_bytes();
    while bytes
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

  /// One-character `syntax error in hstore` diagnostic at the current offset.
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

/// Zero-allocation cursor over canonical hstore text in key order.
///
/// Stored values already pass through `hstore_in`, so read paths can scan
/// pairs on demand and stop as soon as the ordered key stream passes the
/// requested key.
pub(crate) struct HstoreView<'a> {
  parser: HstoreParser<'a>,
  pending: Option<Pair<'a>>,
}

impl<'a> HstoreView<'a> {
  pub(crate) const fn new(raw: &'a str) -> Self {
    Self {
      parser: HstoreParser::new(raw),
      pending: None,
    }
  }

  /// Returns the next pair, or `None` at the end of the stored text.
  pub(crate) fn next_pair(&mut self) -> PluginResult<Option<Pair<'a>>> {
    if let Some(pair) = self.pending.take() {
      return Ok(Some(pair));
    }
    self.parser.next_pair()
  }

  /// Looks up `key`; queries must be nondecreasing in canonical key order.
  ///
  /// The outer `None` means the key is absent, while `Some(None)` is a SQL
  /// `NULL` value.
  pub(crate) fn get(&mut self, key: &str) -> PluginResult<Option<Option<Cow<'a, str>>>> {
    loop {
      let Some((found, value)) = self.next_pair()? else {
        return Ok(None);
      };
      match key_cmp(&found, key) {
        Ordering::Less => {}
        Ordering::Equal => return Ok(Some(value)),
        Ordering::Greater => {
          self.pending = Some((found, value));
          return Ok(None);
        }
      }
    }
  }
}

/// Sorts pairs in PostgreSQL key order; the last occurrence of a duplicate key
/// wins, mirroring the right-operand-wins rule of `hs_concat`.
///
/// Upstream `hstoreUniquePairs` keeps whichever duplicate an unstable qsort
/// leaves first, so the winner is undefined there; last-wins is the pinned
/// anydb behavior.
pub(crate) fn sort_unique(pair_li: &mut Vec<Pair<'_>>) {
  pair_li.sort_by(|left, right| key_cmp(&left.0, &right.0));
  pair_li.reverse();
  pair_li.dedup_by(|later, kept| later.0 == kept.0);
  pair_li.reverse();
}

/// Parses every pair without sorting, preserving stored order.
pub(crate) fn parse_pair_li(raw: &str) -> PluginResult<Vec<Pair<'_>>> {
  let mut view = HstoreView::new(raw);
  let mut pair_li = Vec::new();
  while let Some(pair) = view.next_pair()? {
    pair_li.push(pair);
  }
  Ok(pair_li)
}

/// Parses and canonicalizes an hstore text value.
pub(crate) fn sorted_pair_li(raw: &str) -> PluginResult<Vec<Pair<'_>>> {
  let mut pair_li = parse_pair_li(raw)?;
  sort_unique(&mut pair_li);
  Ok(pair_li)
}

/// Byte stream over concatenated pair keys and values for `hstore_cmp`.
struct ByteCursor<'a> {
  parser: HstoreParser<'a>,
  pair: Option<Pair<'a>>,
  stage: u8,
  offset: usize,
  count: usize,
}

impl<'a> ByteCursor<'a> {
  const fn new(raw: &'a str) -> Self {
    Self {
      parser: HstoreParser::new(raw),
      pair: None,
      stage: 0,
      offset: 0,
      count: 0,
    }
  }

  /// Returns the remaining bytes of the current key or value chunk.
  fn next_chunk(&mut self) -> PluginResult<Option<&str>> {
    loop {
      if self.pair.is_none() {
        let Some(pair) = self.parser.next_pair()? else {
          return Ok(None);
        };
        self.pair = Some(pair);
        self.stage = 0;
        self.offset = 0;
        self.count += 1;
      }
      let len = match self.pair.as_ref() {
        Some((key, value)) => match self.stage {
          0 => Some(key.len()),
          1 => value.as_deref().map(str::len),
          _ => None,
        },
        None => None,
      };
      let Some(len) = len else {
        self.pair = None;
        continue;
      };
      if self.offset < len {
        let text = match (self.pair.as_ref(), self.stage) {
          (Some((key, _)), 0) => key.as_ref(),
          (Some((_, Some(value))), 1) => value.as_ref(),
          _ => return Ok(None),
        };
        return Ok(Some(&text[self.offset..]));
      }
      self.stage += 1;
      self.offset = 0;
    }
  }

  fn advance(&mut self, consumed: usize) {
    self.offset += consumed;
  }
}

/// Entry layout stream mirroring PostgreSQL `HEntry` comparisons.
struct EntryCursor<'a> {
  parser: HstoreParser<'a>,
  loaded: bool,
  part: u8,
  base: usize,
  key_end: usize,
  end: usize,
  is_null: bool,
}

impl<'a> EntryCursor<'a> {
  const fn new(raw: &'a str) -> Self {
    Self {
      parser: HstoreParser::new(raw),
      loaded: false,
      part: 0,
      base: 0,
      key_end: 0,
      end: 0,
      is_null: false,
    }
  }

  fn next_entry(&mut self) -> PluginResult<Option<(usize, bool)>> {
    loop {
      if !self.loaded {
        let Some((key, value)) = self.parser.next_pair()? else {
          return Ok(None);
        };
        self.key_end = self.base + key.len();
        self.end = self.key_end + value.as_deref().map_or(0, str::len);
        self.is_null = value.is_none();
        self.loaded = true;
        self.part = 0;
      }
      match self.part {
        0 => {
          self.part = 1;
          return Ok(Some((self.key_end, false)));
        }
        1 => {
          self.part = 2;
          self.base = self.end;
          return Ok(Some((self.end, self.is_null)));
        }
        _ => self.loaded = false,
      }
    }
  }
}

/// Compares two canonical hstore texts using PostgreSQL `hstore_cmp` order.
pub(crate) fn hstore_cmp(left: &str, right: &str) -> PluginResult<Ordering> {
  let mut left_cur = ByteCursor::new(left);
  let mut right_cur = ByteCursor::new(right);
  loop {
    let (ord, consumed) = {
      let left_chunk = left_cur.next_chunk()?;
      let right_chunk = right_cur.next_chunk()?;
      match (left_chunk, right_chunk) {
        (None, None) => (Ordering::Equal, 0),
        (None, Some(_)) => (Ordering::Less, 0),
        (Some(_), None) => (Ordering::Greater, 0),
        (Some(lc), Some(rc)) => {
          let len = lc.len().min(rc.len());
          (lc.as_bytes()[..len].cmp(&rc.as_bytes()[..len]), len)
        }
      }
    };
    if ord != Ordering::Equal {
      return Ok(ord);
    }
    if consumed == 0 {
      break;
    }
    left_cur.advance(consumed);
    right_cur.advance(consumed);
  }
  match left_cur.count.cmp(&right_cur.count) {
    Ordering::Equal => compare_entry(left, right),
    other => Ok(other),
  }
}

fn compare_entry(left: &str, right: &str) -> PluginResult<Ordering> {
  let mut left_cur = EntryCursor::new(left);
  let mut right_cur = EntryCursor::new(right);
  loop {
    match (left_cur.next_entry()?, right_cur.next_entry()?) {
      (None, None) => return Ok(Ordering::Equal),
      (None, Some(_)) => return Ok(Ordering::Less),
      (Some(_), None) => return Ok(Ordering::Greater),
      (Some(left), Some(right)) => {
        let ord = left.cmp(&right);
        if ord != Ordering::Equal {
          return Ok(ord);
        }
      }
    }
  }
}

/// Borrows one text array element; text elements are always valid UTF-8.
pub(crate) fn elem_str<'a>(array: SqlArrayRef<'a>, idx: usize) -> PluginResult<&'a str> {
  array.get_str(idx).ok_or_else(|| {
    plugin_err(
      SQLSTATE_INVALID_TEXT_REPRESENTATION,
      "array element is not valid text",
    )
  })
}

/// Collects non-null elements as a key list in PostgreSQL key order, deduped
/// (`hstoreArrayToPairs`).
pub(crate) fn sorted_key_li(array: SqlArrayRef<'_>) -> PluginResult<Vec<&str>> {
  let mut key_li: Vec<&str> = Vec::with_capacity(array.len());
  for idx in 0..array.len() {
    if !array.is_null(idx) {
      key_li.push(elem_str(array, idx)?);
    }
  }
  key_li.sort_by(|left, right| key_cmp(left, right));
  key_li.dedup();
  Ok(key_li)
}

fn push_quoted(out: &mut String, text: &str) {
  out.push('"');
  let bytes = text.as_bytes();
  let mut start = 0;
  for (idx, &byte) in bytes.iter().enumerate() {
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

/// Renders pairs in the canonical `hstore_out` form.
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

/// Wraps a pair value as an owned datum (`SQL NULL` for `None`).
pub(crate) fn owned_value(value: Option<Cow<'_, str>>) -> OwnedDatum {
  value.map_or(OwnedDatum::Null, |val| {
    OwnedDatum::Text(val.into_owned().into())
  })
}
