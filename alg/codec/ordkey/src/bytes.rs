//! Bijective, prefix-free, order-preserving variable-length byte encoding.
//!
//! Ascending format:
//! - Every byte `b != 0x00` is emitted verbatim as `[b]`.
//! - Every `0x00` byte is escaped as `[0x00, 0xFF]`.
//! - The field terminates with `[0x00, 0x00]`.
//!
//! Overhead is exactly 2 bytes for inputs without NUL bytes, and strictly
//! preserves lexicographical byte order while preventing any encoded value
//! from being a prefix of another.
//!
//! Descending format is the exact bitwise complement of the ascending format:
//! - Every byte `b != 0x00` is emitted as `[!b]`.
//! - Every `0x00` byte is escaped as `[0xFF, 0x00]`.
//! - The field terminates with `[0xFF, 0xFF]`.

use alloc::{borrow::Cow, vec::Vec};

use fearless_simd::{Simd, dispatch};

use crate::{
  error::Error,
  simd::{first_byte_with, first_zero, invert_copy_scalar, simd_level},
  sink::KeySink,
};

pub(crate) const ESC_BYTE: u8 = 0x00;
pub(crate) const ESC_DATA: u8 = 0xFF;
pub(crate) const ESC_TERM: u8 = 0x00;

pub(crate) const DESC_ESC_BYTE: u8 = 0xFF;
pub(crate) const DESC_ESC_DATA: u8 = 0x00;
pub(crate) const DESC_ESC_TERM: u8 = 0xFF;

const INV_CHUNK: usize = 256;

#[inline]
fn extend_inverted(mut run: &[u8], buf: &mut [u8; INV_CHUNK], out: &mut impl KeySink) {
  while !run.is_empty() {
    let take = run.len().min(INV_CHUNK);
    // Use the scalar complement directly to avoid Level::new() and dispatch!
    // overhead for every chunk of a descending key.
    invert_copy_scalar(&run[..take], &mut buf[..take]);
    out.extend_from_slice(&buf[..take]);
    run = &run[take..];
  }
}

#[inline]
fn encode_bytes_prefix_with<S: Simd>(simd: S, src: &[u8], out: &mut impl KeySink) {
  out.reserve(src.len());
  let mut rem = src;
  while let Some(pos) = first_byte_with(simd, rem, 0) {
    out.extend_from_slice(&rem[..pos]);
    out.extend_from_slice(&[ESC_BYTE, ESC_DATA]);
    rem = &rem[pos + 1..];
  }
  out.extend_from_slice(rem);
}

/// Appends the unterminated zero-escaped ascending representation of `src`.
///
/// Suitable for constructing prefix lower bounds passed into `prefix_bounds`.
pub fn encode_bytes_prefix(src: &[u8], out: &mut impl KeySink) {
  let level = simd_level();
  dispatch!(level, simd => encode_bytes_prefix_with(simd, src, out));
}

/// Appends the ascending field terminator (`[0x00, 0x00]`).
#[inline]
pub fn encode_bytes_term(out: &mut impl KeySink) {
  out.extend_from_slice(&[ESC_BYTE, ESC_TERM]);
}

/// Returns the exact number of bytes produced by `encode_bytes_prefix(src, ...)`.
pub fn encoded_bytes_prefix_len(src: &[u8]) -> usize {
  let level = simd_level();
  dispatch!(level, simd => {
    let mut len = src.len();
    let mut rem = src;
    while let Some(pos) = first_byte_with(simd, rem, 0) {
      len += 1;
      rem = &rem[pos + 1..];
    }
    len
  })
}

/// Returns the exact number of bytes produced by `encode_bytes(src, ...)`.
#[inline]
pub fn encoded_bytes_len(src: &[u8]) -> usize {
  encoded_bytes_prefix_len(src) + 2
}

/// Appends a terminated, prefix-free, order-preserving encoding of `src`.
pub fn encode_bytes(src: &[u8], out: &mut impl KeySink) {
  out.reserve(src.len() + 2);
  encode_bytes_prefix(src, out);
  encode_bytes_term(out);
}

/// Borrowed view over one validated, terminated ascending `ordkey` byte frame.
///
/// Scanning via `BytesFrame::parse` validates escaping and termination without
/// allocating, records exact decoded and consumed byte lengths, and lets
/// callers compare expected decoded slices incrementally.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct BytesFrame<'a> {
  body: &'a [u8],
  decoded_len: usize,
  consumed: usize,
  no_escapes: bool,
}

impl<'a> BytesFrame<'a> {
  /// Validates one ascending byte frame at the start of `raw` without allocating.
  pub fn parse(raw: &'a [u8]) -> Result<Self, Error> {
    let level = simd_level();
    dispatch!(level, simd => Self::parse_with(simd, raw))
  }

  fn parse_with<S: Simd>(simd: S, raw: &'a [u8]) -> Result<Self, Error> {
    let mut offset = 0usize;
    let mut decoded_len = 0usize;
    let mut no_escapes = true;
    loop {
      let rem = raw.get(offset..).ok_or(Error::Truncated)?;
      let pos = first_byte_with(simd, rem, 0).ok_or(Error::Truncated)?;
      decoded_len = decoded_len.checked_add(pos).ok_or(Error::Truncated)?;
      let esc_pos = offset + pos;
      let next = *raw.get(esc_pos + 1).ok_or(Error::Truncated)?;
      match next {
        ESC_TERM => {
          return Ok(Self {
            body: &raw[..esc_pos],
            decoded_len,
            consumed: esc_pos + 2,
            no_escapes,
          });
        }
        ESC_DATA => {
          no_escapes = false;
          decoded_len = decoded_len.checked_add(1).ok_or(Error::Truncated)?;
          offset = esc_pos + 2;
        }
        _ => return Err(Error::InvalidEscape),
      }
    }
  }

  /// Exact unescaped byte length of this frame's payload.
  #[inline]
  pub const fn decoded_len(&self) -> usize {
    self.decoded_len
  }

  /// Total encoded frame bytes consumed from the input, including terminator.
  #[inline]
  pub const fn consumed(&self) -> usize {
    self.consumed
  }

  /// Returns the unescaped bytes directly when the frame contains no `0x00` escapes.
  #[inline]
  pub const fn as_plain_bytes(&self) -> Option<&'a [u8]> {
    if self.no_escapes {
      Some(self.body)
    } else {
      None
    }
  }

  /// Advances past the encoded form of `expected` if it matches the frame prefix.
  pub fn match_next(&mut self, expected: &[u8]) -> bool {
    if self.no_escapes {
      let Some(prefix) = self.body.get(..expected.len()) else {
        return false;
      };
      if prefix != expected {
        return false;
      }
      self.body = &self.body[expected.len()..];
      return true;
    }

    let mut rest = self.body;
    for &byte in expected {
      let Some((&got, tail)) = rest.split_first() else {
        return false;
      };
      if got != byte {
        return false;
      }
      if byte == ESC_BYTE {
        let Some((&esc, next_tail)) = tail.split_first() else {
          return false;
        };
        if esc != ESC_DATA {
          return false;
        }
        rest = next_tail;
      } else {
        rest = tail;
      }
    }
    self.body = rest;
    true
  }

  /// Returns `true` when all encoded payload bytes have been matched.
  #[inline]
  pub const fn is_finished(&self) -> bool {
    self.body.is_empty()
  }
}

/// Scans one ascending byte frame from the start of `raw` without allocating,
/// returning `(decoded_len, bytes_consumed)`.
pub fn scan_bytes_len(raw: &[u8]) -> Result<(usize, usize), Error> {
  let frame = BytesFrame::parse(raw)?;
  Ok((frame.decoded_len(), frame.consumed()))
}

#[inline]
fn encode_bytes_desc_prefix_with<S: Simd>(simd: S, src: &[u8], out: &mut impl KeySink) {
  out.reserve(src.len());
  let mut rem = src;
  let mut buf = [0u8; INV_CHUNK];
  while let Some(pos) = first_byte_with(simd, rem, 0) {
    extend_inverted(&rem[..pos], &mut buf, out);
    out.extend_from_slice(&[DESC_ESC_BYTE, DESC_ESC_DATA]);
    rem = &rem[pos + 1..];
  }
  extend_inverted(rem, &mut buf, out);
}

/// Appends the unterminated bitwise-complement representation of `src`.
pub fn encode_bytes_desc_prefix(src: &[u8], out: &mut impl KeySink) {
  let level = simd_level();
  dispatch!(level, simd => encode_bytes_desc_prefix_with(simd, src, out));
}

/// Appends a terminated, prefix-free, strictly order-reversing encoding of `src`.
pub fn encode_bytes_desc(src: &[u8], out: &mut impl KeySink) {
  out.reserve(src.len() + 2);
  encode_bytes_desc_prefix(src, out);
  out.extend_from_slice(&[DESC_ESC_BYTE, DESC_ESC_TERM]);
}

fn decode_bytes_tail_with<S: Simd>(
  simd: S,
  raw: &[u8],
  mut offset: usize,
  out: &mut Vec<u8>,
) -> Result<usize, Error> {
  loop {
    let Some(rem) = raw.get(offset..) else {
      out.clear();
      return Err(Error::Truncated);
    };
    let Some(pos) = first_byte_with(simd, rem, 0) else {
      out.clear();
      return Err(Error::Truncated);
    };
    out.extend_from_slice(&rem[..pos]);
    let esc_pos = offset + pos;
    let Some(&next) = raw.get(esc_pos + 1) else {
      out.clear();
      return Err(Error::Truncated);
    };
    match next {
      ESC_TERM => return Ok(esc_pos + 2),
      ESC_DATA => {
        out.push(0x00);
        offset = esc_pos + 2;
      }
      _ => {
        out.clear();
        return Err(Error::InvalidEscape);
      }
    }
  }
}

/// Strictly decodes one ascending byte field from the start of `raw` into `out`,
/// clearing `out` first.
///
/// Returns `bytes_consumed` and clears `out` on error while preserving its capacity.
pub fn decode_bytes_into(raw: &[u8], out: &mut Vec<u8>) -> Result<usize, Error> {
  out.clear();
  let level = simd_level();
  dispatch!(level, simd => decode_bytes_tail_with(simd, raw, 0, out))
}

/// Strictly decodes one ascending byte field from the start of `raw`, borrowing
/// zero-copy when the payload contains no escaped `0x00` bytes.
///
/// Returns `(decoded_bytes, bytes_consumed)`. Rejects truncated sequences and
/// any non-canonical escape byte other than `0x00` or `0xFF`.
pub fn decode_bytes_cow(raw: &[u8]) -> Result<(Cow<'_, [u8]>, usize), Error> {
  let pos = first_zero(raw).ok_or(Error::Truncated)?;
  let next = *raw.get(pos + 1).ok_or(Error::Truncated)?;
  match next {
    ESC_TERM => Ok((Cow::Borrowed(&raw[..pos]), pos + 2)),
    ESC_DATA => {
      let mut out = Vec::with_capacity(pos + 16);
      out.extend_from_slice(&raw[..pos]);
      out.push(0x00);
      let level = simd_level();
      let consumed =
        dispatch!(level, simd => decode_bytes_tail_with(simd, raw, pos + 2, &mut out))?;
      Ok((Cow::Owned(out), consumed))
    }
    _ => Err(Error::InvalidEscape),
  }
}

/// Strictly decodes one ascending byte field from the start of `raw`.
///
/// Returns `(decoded_bytes, bytes_consumed)`. Rejects truncated sequences and
/// any non-canonical escape byte other than `0x00` or `0xFF`.
pub fn decode_bytes(raw: &[u8]) -> Result<(Vec<u8>, usize), Error> {
  let mut out = Vec::new();
  let consumed = decode_bytes_into(raw, &mut out)?;
  Ok((out, consumed))
}

/// Strictly decodes one descending byte field from the start of `raw` into `out`,
/// clearing `out` first.
///
/// Returns `bytes_consumed` and clears `out` on error while preserving its capacity.
pub fn decode_bytes_desc_into(raw: &[u8], out: &mut Vec<u8>) -> Result<usize, Error> {
  out.clear();
  let level = simd_level();
  dispatch!(level, simd => {
    let mut offset = 0usize;
    let mut buf = [0u8; INV_CHUNK];
    loop {
      let Some(rem) = raw.get(offset..) else {
        out.clear();
        return Err(Error::Truncated);
      };
      let Some(pos) = first_byte_with(simd, rem, DESC_ESC_BYTE) else {
        out.clear();
        return Err(Error::Truncated);
      };
      extend_inverted(&rem[..pos], &mut buf, out);
      let esc_pos = offset + pos;
      let Some(&next) = raw.get(esc_pos + 1) else {
        out.clear();
        return Err(Error::Truncated);
      };
      match next {
        DESC_ESC_TERM => return Ok(esc_pos + 2),
        DESC_ESC_DATA => {
          out.push(0x00);
          offset = esc_pos + 2;
        }
        _ => {
          out.clear();
          return Err(Error::InvalidEscape);
        }
      }
    }
  })
}

/// Strictly decodes one descending byte field from the start of `raw`.
///
/// Returns `(decoded_bytes, bytes_consumed)`. Rejects truncated sequences and
/// any non-canonical escape byte other than `0xFF` or `0x00`.
pub fn decode_bytes_desc(raw: &[u8]) -> Result<(Vec<u8>, usize), Error> {
  let mut out = Vec::new();
  let consumed = decode_bytes_desc_into(raw, &mut out)?;
  Ok((out, consumed))
}
