//! RFC 5322 header field validation and zero-allocation top-level header unfolding.

use alloc::{format, string::String};
use core::str::from_utf8;

/// Returns `true` when `value` contains CR, LF, or NUL bytes.
#[inline]
pub fn has_ctl_or_nul(value: &str) -> bool {
  value.bytes().any(|b| matches!(b, b'\r' | b'\n' | b'\0'))
}

/// Rejects CR, LF, and NUL bytes in any header-derived string to block header injection.
pub fn reject_ctl_or_nul(field_name: &str, value: &str) -> Result<(), String> {
  if has_ctl_or_nul(value) {
    return Err(format!("header injection control byte in {field_name}"));
  }
  Ok(())
}

/// Returns `true` when `name` is a valid RFC 5322 header field name
/// (printable US-ASCII excluding `:`).
#[inline]
pub fn is_valid_rfc5322_header_name(name: &str) -> bool {
  !name.is_empty() && name.bytes().all(|b| matches!(b, b'!'..=b'~') && b != b':')
}

/// Validates RFC 5322 header field name characters (printable US-ASCII excluding `:`).
pub fn validate_rfc5322_header_name(name: &str) -> Result<(), String> {
  if !is_valid_rfc5322_header_name(name) {
    return Err(format!("invalid RFC 5322 header field name: {name}"));
  }
  Ok(())
}

/// Validates raw RFC 5322 / MIME bytes for NUL bytes, bare line endings, and header syntax.
pub fn validate_raw_mime(raw: &[u8]) -> Result<(), String> {
  if raw.contains(&0) {
    return Err(String::from("NUL byte in raw MIME email"));
  }
  let mut line_start = 0usize;
  let mut in_header = false;
  let mut saw_header = false;
  let mut idx = 0usize;
  while idx < raw.len() {
    if raw[idx] == b'\r' {
      if raw.get(idx + 1) != Some(&b'\n') {
        return Err(String::from("bare CR in raw MIME email headers"));
      }
      let line = &raw[line_start..idx];
      if line.is_empty() {
        break;
      }
      if !matches!(line.first(), Some(b' ' | b'\t')) {
        let Some(colon) = line.iter().position(|&b| b == b':') else {
          return Err(String::from("malformed header line in raw MIME email"));
        };
        let name = from_utf8(&line[..colon])
          .map_err(|_| String::from("non-UTF8 header name in raw MIME"))?;
        validate_rfc5322_header_name(name.trim_end())?;
        in_header = true;
        saw_header = true;
      } else if !in_header {
        return Err(String::from(
          "folded header without preceding field in raw MIME",
        ));
      }
      idx += 2;
      line_start = idx;
      continue;
    }
    if raw[idx] == b'\n' {
      return Err(String::from("bare LF in raw MIME email headers"));
    }
    idx += 1;
  }
  if !saw_header {
    return Err(String::from("raw MIME email requires RFC 5322 headers"));
  }
  Ok(())
}

/// One unfolded top-level RFC 5322 header slice referencing original message bytes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct HeaderField<'a> {
  /// Header field name with surrounding whitespace trimmed.
  pub name: &'a [u8],
  /// Header field value slice following the colon up to the final line ending.
  pub value: &'a [u8],
  /// Raw header bytes including folded continuation lines and line endings.
  pub raw_with_eol: &'a [u8],
}

/// Zero-allocation iterator over unfolded top-level RFC 5322 headers.
#[derive(Debug, Clone, Copy)]
pub struct TopHeaderIter<'a> {
  raw: &'a [u8],
  pos: usize,
  sep_offset: usize,
  body_offset: usize,
}

impl<'a> TopHeaderIter<'a> {
  /// Creates an iterator over the top-level header block of `raw`.
  pub fn new(raw: &'a [u8]) -> Self {
    let (sep_offset, body_offset) = find_header_end(raw);
    Self {
      raw,
      pos: 0,
      sep_offset,
      body_offset,
    }
  }

  /// Byte offset of the blank separator line (`raw.len()` when absent).
  #[inline]
  pub const fn sep_offset(&self) -> usize {
    self.sep_offset
  }

  /// Byte offset of the body right after the separator line (`raw.len()` when absent).
  #[inline]
  pub const fn body_offset(&self) -> usize {
    self.body_offset
  }
}

impl<'a> Iterator for TopHeaderIter<'a> {
  type Item = HeaderField<'a>;

  fn next(&mut self) -> Option<Self::Item> {
    while self.pos < self.sep_offset {
      let start = self.pos;
      let Some(first_line_end) = find_line_end(self.raw, start, self.sep_offset) else {
        self.pos = self.sep_offset;
        return None;
      };
      self.pos = first_line_end;
      let mut end = first_line_end;
      while self.pos < self.sep_offset && matches!(self.raw[self.pos], b' ' | b'\t') {
        let Some(next_end) = find_line_end(self.raw, self.pos, self.sep_offset) else {
          self.pos = self.sep_offset;
          break;
        };
        end = next_end;
        self.pos = next_end;
      }
      if let Some(field) = parse_header_field(&self.raw[start..end]) {
        return Some(field);
      }
    }
    None
  }
}

fn find_header_end(raw: &[u8]) -> (usize, usize) {
  let mut start = 0usize;
  for (idx, &b) in raw.iter().enumerate() {
    if b == b'\n' {
      let line_end = if idx > start && raw[idx - 1] == b'\r' {
        idx - 1
      } else {
        idx
      };
      if line_end == start {
        return (start, idx + 1);
      }
      start = idx + 1;
    }
  }
  (raw.len(), raw.len())
}

fn find_line_end(raw: &[u8], start: usize, limit: usize) -> Option<usize> {
  raw
    .get(start..limit)?
    .iter()
    .position(|&b| b == b'\n')
    .map(|rel| start + rel + 1)
}

fn parse_header_field(slice: &[u8]) -> Option<HeaderField<'_>> {
  let mut trimmed = slice;
  while trimmed.last().is_some_and(|&b| b == b'\r' || b == b'\n') {
    trimmed = &trimmed[..trimmed.len() - 1];
  }
  let colon = trimmed.iter().position(|&b| b == b':')?;
  let mut name = &trimmed[..colon];
  while name.first().is_some_and(u8::is_ascii_whitespace) {
    name = &name[1..];
  }
  while name.last().is_some_and(u8::is_ascii_whitespace) {
    name = &name[..name.len() - 1];
  }
  Some(HeaderField {
    name,
    value: &trimmed[colon + 1..],
    raw_with_eol: slice,
  })
}
