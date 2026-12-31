//! Dependency-free `no_std` canonical LEB128 and zigzag varint primitives.
//!
//! Provides canonical unsigned LEB128 encoding, decoding and length predicates
//! for `u32`, `u64` and `u128` values plus Protobuf zigzag signed helpers for
//! `i32`, `i64` and `i128`. Decoders reject truncated inputs, overflows and
//! non-canonical multi-byte encodings with a redundant zero terminating byte
//! such as `[0x80, 0x00]` or `[0x81, 0x80, 0x00]`.

#![no_std]
#![forbid(unsafe_code)]
#![deny(missing_docs)]

#[cfg(feature = "alloc")]
extern crate alloc;

#[cfg(feature = "alloc")]
use alloc::vec::Vec;
use core::{error, fmt, result};

/// Maximum encoded byte length of a canonical 32-bit LEB128 varint.
pub const MAX_VARINT_U32_LEN: usize = 5;
/// Maximum encoded byte length of a canonical 64-bit LEB128 varint.
pub const MAX_VARINT_LEN: usize = 10;
/// Maximum encoded byte length of a canonical 128-bit LEB128 varint.
pub const MAX_VARINT_U128_LEN: usize = 19;

/// Error returned when a varint cannot be decoded or written.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Error {
  /// The input ended before a terminating byte was found or the output slice is too short.
  Eof,
  /// The encoding carries a redundant zero byte or trailing zero group.
  NonCanonical,
  /// The decoded value does not fit the requested integer width.
  Overflow,
}

impl fmt::Display for Error {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    match self {
      Self::Eof => f.write_str("unexpected end of varint input or output"),
      Self::NonCanonical => f.write_str("non-canonical varint encoding"),
      Self::Overflow => f.write_str("varint value overflows target width"),
    }
  }
}

impl error::Error for Error {}

/// Result alias carrying [`Error`].
pub type Result<T> = result::Result<T, Error>;

/// Returns the canonical LEB128 encoded byte length of `val` (`1..=5`).
#[inline]
pub const fn varint_len_u32(mut val: u32) -> usize {
  let mut len = 1;
  while val >= 0x80 {
    val >>= 7;
    len += 1;
  }
  len
}

/// Returns the canonical LEB128 encoded byte length of `val` (`1..=10`).
#[inline]
pub const fn varint_len(mut val: u64) -> usize {
  let mut len = 1;
  while val >= 0x80 {
    val >>= 7;
    len += 1;
  }
  len
}

/// Returns the canonical LEB128 encoded byte length of `val` (`1..=19`).
#[inline]
pub const fn varint_len_u128(mut val: u128) -> usize {
  let mut len = 1;
  while val >= 0x80 {
    val >>= 7;
    len += 1;
  }
  len
}

/// Maps signed `i32` onto `u32` via Protobuf zigzag encoding.
#[inline]
pub const fn zigzag_encode_i32(v: i32) -> u32 {
  ((v as u32) << 1) ^ ((v >> 31) as u32)
}

/// Reverses [`zigzag_encode_i32`] back to signed `i32`.
#[inline]
pub const fn zigzag_decode_i32(raw: u32) -> i32 {
  ((raw >> 1) as i32) ^ (-((raw & 1) as i32))
}

/// Maps signed `i64` onto `u64` via Protobuf zigzag encoding.
#[inline]
pub const fn zigzag_encode(v: i64) -> u64 {
  ((v as u64) << 1) ^ ((v >> 63) as u64)
}

/// Reverses [`zigzag_encode`] back to signed `i64`.
#[inline]
pub const fn zigzag_decode(raw: u64) -> i64 {
  ((raw >> 1) as i64) ^ (-((raw & 1) as i64))
}

/// Maps signed `i128` onto `u128` via Protobuf zigzag encoding.
#[inline]
pub const fn zigzag_encode_i128(v: i128) -> u128 {
  ((v as u128) << 1) ^ ((v >> 127) as u128)
}

/// Reverses [`zigzag_encode_i128`] back to signed `i128`.
#[inline]
pub const fn zigzag_decode_i128(raw: u128) -> i128 {
  ((raw >> 1) as i128) ^ (-((raw & 1) as i128))
}

/// Encodes `val` as canonical unsigned LEB128 into `buf`, returning the initialized prefix.
#[inline]
pub fn encode_var_u32(mut val: u32, buf: &mut [u8; MAX_VARINT_U32_LEN]) -> &[u8] {
  let mut idx = 0_usize;
  while val >= 0x80 {
    buf[idx] = (val as u8) | 0x80;
    val >>= 7;
    idx += 1;
  }
  buf[idx] = val as u8;
  &buf[..=idx]
}

/// Encodes signed `val` using zigzag plus canonical unsigned LEB128 into `buf`.
#[inline]
pub fn encode_var_i32(val: i32, buf: &mut [u8; MAX_VARINT_U32_LEN]) -> &[u8] {
  encode_var_u32(zigzag_encode_i32(val), buf)
}

/// Encodes `val` as canonical unsigned LEB128 into `buf`, returning the initialized prefix.
#[inline]
pub fn encode_var_u64(mut val: u64, buf: &mut [u8; MAX_VARINT_LEN]) -> &[u8] {
  let mut idx = 0_usize;
  while val >= 0x80 {
    buf[idx] = (val as u8) | 0x80;
    val >>= 7;
    idx += 1;
  }
  buf[idx] = val as u8;
  &buf[..=idx]
}

/// Encodes signed `val` using zigzag plus canonical unsigned LEB128 into `buf`.
#[inline]
pub fn encode_var_i64(val: i64, buf: &mut [u8; MAX_VARINT_LEN]) -> &[u8] {
  encode_var_u64(zigzag_encode(val), buf)
}

/// Encodes `val` as canonical unsigned LEB128 into `buf`, returning the initialized prefix.
#[inline]
pub fn encode_var_u128(mut val: u128, buf: &mut [u8; MAX_VARINT_U128_LEN]) -> &[u8] {
  let mut idx = 0_usize;
  while val >= 0x80 {
    buf[idx] = (val as u8) | 0x80;
    val >>= 7;
    idx += 1;
  }
  buf[idx] = val as u8;
  &buf[..=idx]
}

/// Encodes signed `val` using zigzag plus canonical unsigned LEB128 into `buf`.
#[inline]
pub fn encode_var_i128(val: i128, buf: &mut [u8; MAX_VARINT_U128_LEN]) -> &[u8] {
  encode_var_u128(zigzag_encode_i128(val), buf)
}

/// Writes canonical unsigned LEB128 `val` into `out`, returning bytes written.
#[inline]
pub fn write_var_u32(val: u32, out: &mut [u8]) -> Result<usize> {
  let mut buf = [0_u8; MAX_VARINT_U32_LEN];
  let encoded = encode_var_u32(val, &mut buf);
  let dst = out.get_mut(..encoded.len()).ok_or(Error::Eof)?;
  dst.copy_from_slice(encoded);
  Ok(encoded.len())
}

/// Writes zigzag-encoded signed `val` into `out`, returning bytes written.
#[inline]
pub fn write_var_i32(val: i32, out: &mut [u8]) -> Result<usize> {
  write_var_u32(zigzag_encode_i32(val), out)
}

/// Writes canonical unsigned LEB128 `val` into `out`, returning bytes written.
#[inline]
pub fn write_var_u64(val: u64, out: &mut [u8]) -> Result<usize> {
  let mut buf = [0_u8; MAX_VARINT_LEN];
  let encoded = encode_var_u64(val, &mut buf);
  let dst = out.get_mut(..encoded.len()).ok_or(Error::Eof)?;
  dst.copy_from_slice(encoded);
  Ok(encoded.len())
}

/// Writes zigzag-encoded signed `val` into `out`, returning bytes written.
#[inline]
pub fn write_var_i64(val: i64, out: &mut [u8]) -> Result<usize> {
  write_var_u64(zigzag_encode(val), out)
}

/// Writes canonical unsigned LEB128 `val` into `out`, returning bytes written.
#[inline]
pub fn write_var_u128(val: u128, out: &mut [u8]) -> Result<usize> {
  let mut buf = [0_u8; MAX_VARINT_U128_LEN];
  let encoded = encode_var_u128(val, &mut buf);
  let dst = out.get_mut(..encoded.len()).ok_or(Error::Eof)?;
  dst.copy_from_slice(encoded);
  Ok(encoded.len())
}

/// Writes zigzag-encoded signed `val` into `out`, returning bytes written.
#[inline]
pub fn write_var_i128(val: i128, out: &mut [u8]) -> Result<usize> {
  write_var_u128(zigzag_encode_i128(val), out)
}

/// Appends canonical unsigned LEB128 `val` onto `out`.
#[cfg(feature = "alloc")]
#[inline]
pub fn push_var_u32(out: &mut Vec<u8>, val: u32) {
  let mut buf = [0_u8; MAX_VARINT_U32_LEN];
  out.extend_from_slice(encode_var_u32(val, &mut buf));
}

/// Appends zigzag-encoded signed `val` onto `out`.
#[cfg(feature = "alloc")]
#[inline]
pub fn push_var_i32(out: &mut Vec<u8>, val: i32) {
  push_var_u32(out, zigzag_encode_i32(val));
}

/// Appends canonical unsigned LEB128 `val` onto `out`.
#[cfg(feature = "alloc")]
#[inline]
pub fn push_var_u64(out: &mut Vec<u8>, val: u64) {
  let mut buf = [0_u8; MAX_VARINT_LEN];
  out.extend_from_slice(encode_var_u64(val, &mut buf));
}

/// Appends zigzag-encoded signed `val` onto `out`.
#[cfg(feature = "alloc")]
#[inline]
pub fn push_var_i64(out: &mut Vec<u8>, val: i64) {
  push_var_u64(out, zigzag_encode(val));
}

/// Appends canonical unsigned LEB128 `val` onto `out`.
#[cfg(feature = "alloc")]
#[inline]
pub fn push_var_u128(out: &mut Vec<u8>, val: u128) {
  let mut buf = [0_u8; MAX_VARINT_U128_LEN];
  out.extend_from_slice(encode_var_u128(val, &mut buf));
}

/// Appends zigzag-encoded signed `val` onto `out`.
#[cfg(feature = "alloc")]
#[inline]
pub fn push_var_i128(out: &mut Vec<u8>, val: i128) {
  push_var_u128(out, zigzag_encode_i128(val));
}

/// Decodes one canonical unsigned LEB128 varint from `raw`, returning `(value, bytes_read)`.
#[inline]
pub fn decode_var_u32(raw: &[u8]) -> Result<(u32, usize)> {
  let mut value = 0_u32;
  for (idx, shift) in (0..32).step_by(7).enumerate() {
    let Some(&byte) = raw.get(idx) else {
      return Err(Error::Eof);
    };
    if idx != 0 && byte == 0 {
      return Err(Error::NonCanonical);
    }
    if shift == 28 && byte >= 0x10 {
      return Err(Error::Overflow);
    }
    value |= u32::from(byte & 0x7f) << shift;
    if byte < 0x80 {
      return Ok((value, idx + 1));
    }
  }
  Err(Error::Overflow)
}

/// Decodes one canonical signed zigzag LEB128 varint from `raw`.
#[inline]
pub fn decode_var_i32(raw: &[u8]) -> Result<(i32, usize)> {
  let (raw_u, used) = decode_var_u32(raw)?;
  Ok((zigzag_decode_i32(raw_u), used))
}

/// Decodes one canonical unsigned LEB128 varint from `raw`, returning `(value, bytes_read)`.
#[inline]
pub fn decode_var_u64(raw: &[u8]) -> Result<(u64, usize)> {
  let mut value = 0_u64;
  for (idx, shift) in (0..64).step_by(7).enumerate() {
    let Some(&byte) = raw.get(idx) else {
      return Err(Error::Eof);
    };
    if idx != 0 && byte == 0 {
      return Err(Error::NonCanonical);
    }
    if shift == 63 && byte > 1 {
      return Err(Error::Overflow);
    }
    value |= u64::from(byte & 0x7f) << shift;
    if byte < 0x80 {
      return Ok((value, idx + 1));
    }
  }
  Err(Error::Overflow)
}

/// Decodes one canonical signed zigzag LEB128 varint from `raw`.
#[inline]
pub fn decode_var_i64(raw: &[u8]) -> Result<(i64, usize)> {
  let (raw_u, used) = decode_var_u64(raw)?;
  Ok((zigzag_decode(raw_u), used))
}

/// Decodes one canonical unsigned LEB128 varint from `raw`, returning `(value, bytes_read)`.
#[inline]
pub fn decode_var_u128(raw: &[u8]) -> Result<(u128, usize)> {
  let mut value = 0_u128;
  for (idx, shift) in (0..128).step_by(7).enumerate() {
    let Some(&byte) = raw.get(idx) else {
      return Err(Error::Eof);
    };
    if idx != 0 && byte == 0 {
      return Err(Error::NonCanonical);
    }
    if shift == 126 && byte > 3 {
      return Err(Error::Overflow);
    }
    value |= u128::from(byte & 0x7f) << shift;
    if byte < 0x80 {
      return Ok((value, idx + 1));
    }
  }
  Err(Error::Overflow)
}

/// Decodes one canonical signed zigzag LEB128 varint from `raw`.
#[inline]
pub fn decode_var_i128(raw: &[u8]) -> Result<(i128, usize)> {
  let (raw_u, used) = decode_var_u128(raw)?;
  Ok((zigzag_decode_i128(raw_u), used))
}

/// Decodes a canonical unsigned 64-bit LEB128 varint reading backwards from the end of `raw`.
///
/// This matches icode's reversed frame trailer, returning `(value, bytes_read)`.
#[inline]
pub fn decode_var_u64_rev(raw: &[u8]) -> Result<(u64, usize)> {
  let mut value = 0_u64;
  for (idx, shift) in (0..64).step_by(7).enumerate() {
    let pos = raw.len().checked_sub(idx + 1).ok_or(Error::Eof)?;
    let &byte = raw.get(pos).ok_or(Error::Eof)?;
    if idx != 0 && byte == 0 {
      return Err(Error::NonCanonical);
    }
    if shift == 63 && byte > 1 {
      return Err(Error::Overflow);
    }
    value |= u64::from(byte & 0x7f) << shift;
    if byte < 0x80 {
      return Ok((value, idx + 1));
    }
  }
  Err(Error::Overflow)
}
