//! PostgreSQL bytea text and hexadecimal conversion.
//! The prefixed form skips ASCII whitespace between complete byte pairs.
//! Raw binary protocol values require no conversion.

pub mod error;

pub use byte_hex::{
  append_hex, encode_hex, encode_hex_into_fixed, hex_digit, write_hex, write_hex_to,
};
use error::Error;
use memchr::memchr;

const PREFIX: &[u8] = br"\x";

/// Append a lowercase hexadecimal bytea field including its backslash-x prefix.
#[inline]
pub fn write(raw: &[u8], out: &mut Vec<u8>) {
  out.reserve(raw.len().saturating_mul(2).saturating_add(2));
  out.extend_from_slice(PREFIX);
  write_hex(raw, out);
}

/// Return a lowercase hexadecimal bytea field including the prefix.
pub fn encode(raw: &[u8]) -> String {
  let mut out = Vec::new();
  write(raw, &mut out);
  // SAFETY: write emits only the ASCII prefix and ASCII digit pairs.
  unsafe { String::from_utf8_unchecked(out) }
}

#[inline]
fn is_hex_space(byte: u8) -> bool {
  matches!(byte, b' ' | b'\t' | b'\r' | b'\n')
}

// Decode hexadecimal pairs, skipping ASCII whitespace before each high digit.
fn spaced_hex_into(raw: &[u8], out: &mut Vec<u8>) -> Result<(), Error> {
  out.clear();
  out.reserve(raw.len() / 2);
  let mut pos = 0;
  while pos < raw.len() {
    while pos < raw.len() && is_hex_space(raw[pos]) {
      pos += 1;
    }
    if pos == raw.len() {
      break;
    }
    let Some(hi) = hex_digit(raw[pos]) else {
      out.clear();
      return Err(Error::Digit);
    };
    pos += 1;
    let Some(&low_byte) = raw.get(pos) else {
      out.clear();
      return Err(Error::OddLength);
    };
    let Some(lo) = hex_digit(low_byte) else {
      out.clear();
      return Err(Error::Digit);
    };
    pos += 1;
    out.push((hi << 4) | lo);
  }
  Ok(())
}

/// Decode a contiguous sequence of hex pairs without a prefix.
pub fn decode_hex(raw: &[u8]) -> Result<Vec<u8>, Error> {
  byte_hex::decode_hex(raw).map_err(Error::from)
}

// Return true if the result occupies the scratch buffer.
fn decode_into(raw: &[u8], out: &mut Vec<u8>) -> Result<bool, Error> {
  out.clear();
  if let [b'\\', b'x' | b'X', body @ ..] = raw {
    spaced_hex_into(body, out)?;
    return Ok(true);
  }
  let Some(pos) = memchr(b'\\', raw) else {
    return Ok(false);
  };
  out.reserve(raw.len());
  out.extend_from_slice(&raw[..pos]);
  let mut tail = &raw[pos..];
  loop {
    tail = match &tail[1..] {
      [b'\\', rest @ ..] => {
        out.push(b'\\');
        rest
      }
      [a @ b'0'..=b'3', b @ b'0'..=b'7', c @ b'0'..=b'7', rest @ ..] => {
        out.push(((a - b'0') << 6) | ((b - b'0') << 3) | (c - b'0'));
        rest
      }
      _ => {
        out.clear();
        return Err(Error::Escape);
      }
    };
    if tail.first() == Some(&b'\\') {
      continue;
    }
    let Some(next) = memchr(b'\\', tail) else {
      break;
    };
    out.extend_from_slice(&tail[..next]);
    tail = &tail[next..];
  }
  out.extend_from_slice(tail);
  Ok(true)
}

/// Decode hex (lowercase or uppercase marker), doubled backslashes and
/// three-digit octal escapes. Plain input is borrowed directly. Scratch is
/// cleared on entry and on error. Its capacity is retained for reuse.
pub fn decode<'a>(raw: &'a [u8], scratch: &'a mut Vec<u8>) -> Result<&'a [u8], Error> {
  Ok(if decode_into(raw, scratch)? {
    scratch
  } else {
    raw
  })
}

/// Decode the same text format into an owned byte vector.
pub fn decode_owned(raw: &[u8]) -> Result<Vec<u8>, Error> {
  let mut out = Vec::new();
  Ok(if decode_into(raw, &mut out)? {
    out
  } else {
    raw.to_vec()
  })
}
