//! Reversible textual form of binary ACL key and channel patterns.
//!
//! Printable ASCII stays literal, a backslash is doubled and every other byte
//! becomes `\xHH`, so a persisted clause can carry any byte sequence without a
//! UTF-8 replacement character and parse back to the exact pattern.

use crate::error::{Error, Result};

/// Renders one key or channel pattern in the reversible ACL escape form.
///
/// Printable ASCII stays literal, a backslash is doubled, and every other byte
/// becomes `\xHH`. The persisted clause can therefore carry any binary pattern
/// without losing a byte to a UTF-8 replacement character.
pub(crate) fn escape_pattern(raw: &[u8]) -> String {
  let mut out = String::with_capacity(raw.len());
  for &byte in raw {
    match byte {
      b'\\' => out.push_str("\\\\"),
      0x21..=0x7e => out.push(byte as char),
      _ => {
        out.push_str("\\x");
        out.push(hex_nibble(byte >> 4));
        out.push(hex_nibble(byte & 0x0f));
      }
    }
  }
  out
}

/// Decodes the escape form produced by [`escape_pattern`].
pub(crate) fn unescape_pattern(raw: &[u8]) -> Result<Vec<u8>> {
  let mut out = Vec::with_capacity(raw.len());
  let mut idx = 0;
  while idx < raw.len() {
    let byte = raw[idx];
    if byte != b'\\' {
      out.push(byte);
      idx += 1;
      continue;
    }
    match raw.get(idx + 1) {
      Some(b'\\') => {
        out.push(b'\\');
        idx += 2;
      }
      Some(b'x') => {
        let hi = raw.get(idx + 2).copied().and_then(hex_value);
        let lo = raw.get(idx + 3).copied().and_then(hex_value);
        let (Some(hi), Some(lo)) = (hi, lo) else {
          return Err(Error::Protocol("invalid ACL escape sequence"));
        };
        out.push((hi << 4) | lo);
        idx += 4;
      }
      _ => return Err(Error::Protocol("invalid ACL escape sequence")),
    }
  }
  Ok(out)
}

/// Lower-case hexadecimal digit of one nibble.
fn hex_nibble(nibble: u8) -> char {
  char::from(if nibble < 10 {
    b'0' + nibble
  } else {
    b'a' + (nibble - 10)
  })
}

/// Value of one hexadecimal digit.
fn hex_value(byte: u8) -> Option<u8> {
  match byte {
    b'0'..=b'9' => Some(byte - b'0'),
    b'a'..=b'f' => Some(byte - b'a' + 10),
    b'A'..=b'F' => Some(byte - b'A' + 10),
    _ => None,
  }
}
