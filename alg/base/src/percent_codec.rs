//! Strict `#![no_std]` RFC 3986 / HTML form percent encoding and decoding primitives.

#![forbid(unsafe_code)]

#[cfg(feature = "alloc")]
use alloc::{string::String, vec::Vec};
use core::{error, fmt, result, str};

const UPPER_HEX: &[u8; 16] = b"0123456789ABCDEF";

/// Controls how literal `'+'` bytes are treated during percent decoding.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum PercentMode {
  /// Keeps `'+'` literal (RFC 3986 / AWS SigV4 URI & query decoding).
  Strict,
  /// Decodes `'+'` as ASCII space `0x20` (`application/x-www-form-urlencoded`).
  PlusAsSpace,
}

/// Error returned when percent decoding or encoding fails.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum PercentError {
  /// A `'%'` escape ended before two hexadecimal digits followed.
  TruncatedEscape,
  /// A `'%'` escape contained a non-hexadecimal byte.
  InvalidHex,
  /// Decoded bytes did not form valid UTF-8.
  InvalidUtf8,
  /// Caller-supplied output slice is too short.
  OutputTooSmall,
}

impl fmt::Display for PercentError {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    match self {
      Self::TruncatedEscape => f.write_str("truncated percent escape"),
      Self::InvalidHex => f.write_str("invalid hex digit in percent escape"),
      Self::InvalidUtf8 => f.write_str("non-UTF-8 percent-decoded bytes"),
      Self::OutputTooSmall => f.write_str("output slice too small for percent codec"),
    }
  }
}

impl error::Error for PercentError {}

/// Result alias carrying [`PercentError`].
pub type Result<T> = result::Result<T, PercentError>;

#[inline]
const fn hex_nibble(byte: u8) -> Option<u8> {
  match byte {
    b'0'..=b'9' => Some(byte - b'0'),
    b'a'..=b'f' => Some(byte - b'a' + 10),
    b'A'..=b'F' => Some(byte - b'A' + 10),
    _ => None,
  }
}

/// Decodes percent-encoded bytes into `out`, returning the initialized byte count.
pub fn decode_bytes_slice(raw: &[u8], out: &mut [u8], mode: PercentMode) -> Result<usize> {
  let mut idx = 0_usize;
  let mut written = 0_usize;
  while let Some(&byte) = raw.get(idx) {
    let decoded = if byte == b'%' {
      let &hi = raw.get(idx + 1).ok_or(PercentError::TruncatedEscape)?;
      let &lo = raw.get(idx + 2).ok_or(PercentError::TruncatedEscape)?;
      let hi_val = hex_nibble(hi).ok_or(PercentError::InvalidHex)?;
      let lo_val = hex_nibble(lo).ok_or(PercentError::InvalidHex)?;
      idx += 3;
      (hi_val << 4) | lo_val
    } else if byte == b'+' && mode == PercentMode::PlusAsSpace {
      idx += 1;
      b' '
    } else {
      idx += 1;
      byte
    };
    let slot = out.get_mut(written).ok_or(PercentError::OutputTooSmall)?;
    *slot = decoded;
    written += 1;
  }
  Ok(written)
}

/// Decodes percent-encoded text into `out`, validating strict UTF-8 without lossy replacement.
pub fn decode_str_slice<'a>(raw: &str, out: &'a mut [u8], mode: PercentMode) -> Result<&'a str> {
  let written = decode_bytes_slice(raw.as_bytes(), out, mode)?;
  str::from_utf8(&out[..written]).map_err(|_| PercentError::InvalidUtf8)
}

/// Percent-encodes `raw` into `out` keeping RFC 3986 unreserved bytes (`A-Z a-z 0-9 - _ . ~`),
/// optionally leaving `'/'` unencoded when `encode_slash` is `false`.
pub fn encode_uri_slice(raw: &[u8], out: &mut [u8], encode_slash: bool) -> Result<usize> {
  let mut written = 0_usize;
  for &byte in raw {
    let keep = byte.is_ascii_alphanumeric()
      || matches!(byte, b'-' | b'_' | b'.' | b'~')
      || (!encode_slash && byte == b'/');
    if keep {
      let slot = out.get_mut(written).ok_or(PercentError::OutputTooSmall)?;
      *slot = byte;
      written += 1;
    } else {
      let dst = out
        .get_mut(written..written + 3)
        .ok_or(PercentError::OutputTooSmall)?;
      dst[0] = b'%';
      dst[1] = UPPER_HEX[usize::from(byte >> 4)];
      dst[2] = UPPER_HEX[usize::from(byte & 0x0f)];
      written += 3;
    }
  }
  Ok(written)
}

/// Decodes percent-encoded bytes into a freshly allocated `Vec<u8>`.
#[cfg(feature = "alloc")]
pub fn decode_bytes(raw: &[u8], mode: PercentMode) -> Result<Vec<u8>> {
  let mut out = Vec::with_capacity(raw.len());
  let mut idx = 0_usize;
  while let Some(&byte) = raw.get(idx) {
    if byte == b'%' {
      let &hi = raw.get(idx + 1).ok_or(PercentError::TruncatedEscape)?;
      let &lo = raw.get(idx + 2).ok_or(PercentError::TruncatedEscape)?;
      let hi_val = hex_nibble(hi).ok_or(PercentError::InvalidHex)?;
      let lo_val = hex_nibble(lo).ok_or(PercentError::InvalidHex)?;
      out.push((hi_val << 4) | lo_val);
      idx += 3;
    } else if byte == b'+' && mode == PercentMode::PlusAsSpace {
      out.push(b' ');
      idx += 1;
    } else {
      out.push(byte);
      idx += 1;
    }
  }
  Ok(out)
}

/// Decodes percent-encoded text into a UTF-8 `String`, rejecting truncated escapes, invalid hex, and invalid UTF-8.
#[cfg(feature = "alloc")]
pub fn decode_str(raw: &str, mode: PercentMode) -> Result<String> {
  if !raw.as_bytes().contains(&b'%')
    && (mode == PercentMode::Strict || !raw.as_bytes().contains(&b'+'))
  {
    return Ok(String::from(raw));
  }
  let bytes = decode_bytes(raw.as_bytes(), mode)?;
  String::from_utf8(bytes).map_err(|_| PercentError::InvalidUtf8)
}

/// Percent-encodes `raw` following RFC 3986 unreserved rules (`A-Z a-z 0-9 - _ . ~`).
#[cfg(feature = "alloc")]
#[must_use]
pub fn encode_uri(raw: &str, encode_slash: bool) -> String {
  let mut out = String::with_capacity(raw.len());
  for &byte in raw.as_bytes() {
    let keep = byte.is_ascii_alphanumeric()
      || matches!(byte, b'-' | b'_' | b'.' | b'~')
      || (!encode_slash && byte == b'/');
    if keep {
      out.push(byte as char);
    } else {
      out.push('%');
      out.push(char::from(UPPER_HEX[usize::from(byte >> 4)]));
      out.push(char::from(UPPER_HEX[usize::from(byte & 0x0f)]));
    }
  }
  out
}
