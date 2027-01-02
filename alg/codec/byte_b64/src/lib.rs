//! Generic `no_std` RFC 4648 Base64 encoding and strict decoding primitives.

#![no_std]
#![forbid(unsafe_code)]

#[cfg(feature = "alloc")]
extern crate alloc;
#[cfg(feature = "std")]
extern crate std;

#[cfg(feature = "alloc")]
use alloc::{string::String, vec::Vec};
use core::{error, fmt, str};
#[cfg(feature = "std")]
use std::io;

mod ord;

#[cfg(feature = "alloc")]
pub use ord::{decode_ord, decode_ord_into, encode_ord, write_ord};
pub use ord::{
  decode_ord_slice, decode_ord_u64, encode_ord_slice, encode_ord_u64, pull_ord_u64, push_ord_u64,
};

const INVALID: u8 = 0xff;
const STD_ALPHABET: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
const URL_ALPHABET: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_";
/// Order-preserving ASCII-sorted URL-safe 64-symbol alphabet.
///
/// Character order matches byte lexicographic order (`'-' < '0'..='9' <
/// 'A'..='Z' < '_' < 'a'..='z'`) while every symbol stays valid inside an
/// object key.
pub const B64_ORD: &[u8; 64] = b"-0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZ_abcdefghijklmnopqrstuvwxyz";

const _: () = {
  let mut idx = 0_usize;
  while idx < B64_ORD.len() {
    let ch = B64_ORD[idx];
    assert!(ch != b'/' && ch != b'\\' && ch != b'.' && ch != 0);
    if idx > 0 {
      assert!(B64_ORD[idx - 1] < ch);
    }
    idx += 1;
  }
};

pub(crate) const fn build_decode_table(alphabet: &[u8; 64]) -> [u8; 256] {
  let mut table = [INVALID; 256];
  let mut idx = 0;
  while idx < 64 {
    table[alphabet[idx] as usize] = idx as u8;
    idx += 1;
  }
  table
}

const STD_DEC: [u8; 256] = build_decode_table(STD_ALPHABET);
const URL_DEC: [u8; 256] = build_decode_table(URL_ALPHABET);

/// Error returned when Base64 input is malformed or the output buffer is insufficient.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Error {
  /// The input length is invalid for the chosen Base64 format.
  InvalidLength,
  /// The input contains a non-alphabet byte or misplaced padding.
  InvalidByte,
  /// The final quantum has non-zero unused trailing bits.
  NonZeroTrailingBits,
  /// The caller-supplied output slice cannot hold the decoded length or differs from `N`.
  OutputLen,
}

impl fmt::Display for Error {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    match self {
      Self::InvalidLength => f.write_str("invalid base64 length"),
      Self::InvalidByte => f.write_str("invalid base64 character or padding"),
      Self::NonZeroTrailingBits => f.write_str("non-zero trailing bits in base64 quantum"),
      Self::OutputLen => f.write_str("invalid base64 output buffer length"),
    }
  }
}

impl error::Error for Error {}

/// Returns the padded standard Base64 encoded byte length for `raw_len`.
#[inline]
#[must_use]
pub const fn encoded_len(raw_len: usize) -> usize {
  raw_len.div_ceil(3).saturating_mul(4)
}

/// Returns the unpadded URL-safe Base64 encoded byte length for `raw_len`.
#[inline]
#[must_use]
pub const fn encoded_len_url(raw_len: usize) -> usize {
  let full = (raw_len / 3).saturating_mul(4);
  match raw_len % 3 {
    0 => full,
    1 => full.saturating_add(2),
    _ => full.saturating_add(3),
  }
}

/// Returns an upper bound on the decoded byte length for `b64_len` Base64 bytes.
#[inline]
#[must_use]
pub const fn decoded_len_upper(b64_len: usize) -> usize {
  let extra = match b64_len % 4 {
    2 => 1,
    3 => 2,
    _ => 0,
  };
  (b64_len / 4).saturating_mul(3).saturating_add(extra)
}

pub(crate) fn encode_len_checked(raw_len: usize, padded: bool) -> Option<usize> {
  if padded {
    return raw_len.div_ceil(3).checked_mul(4);
  }
  let extra = match raw_len % 3 {
    0 => 0,
    1 => 2,
    _ => 3,
  };
  (raw_len / 3).checked_mul(4)?.checked_add(extra)
}

pub(crate) fn encode_slice_with(
  raw: &[u8],
  out: &mut [u8],
  table: &[u8; 64],
  padded: bool,
) -> Option<usize> {
  let need = encode_len_checked(raw.len(), padded)?;
  let dst = out.get_mut(..need)?;
  let (chunks, rem) = raw.as_chunks::<3>();
  let full_out_len = chunks.len() * 4;
  let (head_dst, tail_dst) = dst.split_at_mut_checked(full_out_len)?;

  for (slot, &[b0, b1, b2]) in head_dst.as_chunks_mut::<4>().0.iter_mut().zip(chunks) {
    let word = (u32::from(b0) << 16) | (u32::from(b1) << 8) | u32::from(b2);
    *slot = [
      table[((word >> 18) & 0x3f) as usize],
      table[((word >> 12) & 0x3f) as usize],
      table[((word >> 6) & 0x3f) as usize],
      table[(word & 0x3f) as usize],
    ];
  }

  match (rem, tail_dst) {
    (&[], []) => {}
    (&[b0], [a, b, c, d]) if padded => {
      *a = table[usize::from(b0 >> 2)];
      *b = table[usize::from((b0 & 0x03) << 4)];
      *c = b'=';
      *d = b'=';
    }
    (&[b0], [a, b]) if !padded => {
      *a = table[usize::from(b0 >> 2)];
      *b = table[usize::from((b0 & 0x03) << 4)];
    }
    (&[b0, b1], [a, b, c, d]) if padded => {
      *a = table[usize::from(b0 >> 2)];
      *b = table[usize::from(((b0 & 0x03) << 4) | (b1 >> 4))];
      *c = table[usize::from((b1 & 0x0f) << 2)];
      *d = b'=';
    }
    (&[b0, b1], [a, b, c]) if !padded => {
      *a = table[usize::from(b0 >> 2)];
      *b = table[usize::from(((b0 & 0x03) << 4) | (b1 >> 4))];
      *c = table[usize::from((b1 & 0x0f) << 2)];
    }
    _ => return None,
  }
  Some(need)
}

/// Writes standard padded RFC 4648 Base64 bytes for `raw` into `out`, returning bytes written.
///
/// Returns `None` if `out` is shorter than [`encoded_len`]`(raw.len())`.
#[inline]
pub fn encode_slice(raw: &[u8], out: &mut [u8]) -> Option<usize> {
  encode_slice_with(raw, out, STD_ALPHABET, true)
}

/// Writes unpadded URL-safe RFC 4648 Base64 bytes for `raw` into `out`, returning bytes written.
///
/// Returns `None` if `out` is shorter than [`encoded_len_url`]`(raw.len())`.
#[inline]
pub fn encode_url_slice(raw: &[u8], out: &mut [u8]) -> Option<usize> {
  encode_slice_with(raw, out, URL_ALPHABET, false)
}

fn write_fmt_with(
  raw: &[u8],
  out: &mut impl fmt::Write,
  table: &[u8; 64],
  padded: bool,
) -> fmt::Result {
  // 48 raw bytes always expand to 64 ASCII bytes without intermediate padding.
  let mut buf = [0_u8; 64];
  for chunk in raw.chunks(48) {
    let written = encode_slice_with(chunk, &mut buf, table, padded).ok_or(fmt::Error)?;
    let ascii = str::from_utf8(&buf[..written]).map_err(|_| fmt::Error)?;
    out.write_str(ascii)?;
  }
  Ok(())
}

/// Writes standard padded Base64 characters into any [`fmt::Write`] sink without heap allocation.
#[inline]
pub fn write_fmt(raw: &[u8], out: &mut impl fmt::Write) -> fmt::Result {
  write_fmt_with(raw, out, STD_ALPHABET, true)
}

/// Writes unpadded URL-safe Base64 characters into any [`fmt::Write`] sink without heap allocation.
#[inline]
pub fn write_url_fmt(raw: &[u8], out: &mut impl fmt::Write) -> fmt::Result {
  write_fmt_with(raw, out, URL_ALPHABET, false)
}

#[cfg(feature = "alloc")]
pub(crate) fn write_vec_with(raw: &[u8], out: &mut Vec<u8>, table: &[u8; 64], padded: bool) {
  let Some(need) = encode_len_checked(raw.len(), padded) else {
    return;
  };
  let start = out.len();
  out.resize(start.saturating_add(need), 0);
  if let Some(dst) = out.get_mut(start..) {
    let written = encode_slice_with(raw, dst, table, padded).unwrap_or(0);
    out.truncate(start.saturating_add(written));
  }
}

#[cfg(feature = "alloc")]
pub(crate) fn append_str_with(raw: &[u8], out: &mut String, table: &[u8; 64], padded: bool) {
  if let Some(need) = encode_len_checked(raw.len(), padded) {
    out.reserve(need);
  }
  let mut buf = [0_u8; 64];
  for chunk in raw.chunks(48) {
    if let Some(written) = encode_slice_with(chunk, &mut buf, table, padded)
      && let Ok(ascii) = str::from_utf8(&buf[..written])
    {
      out.push_str(ascii);
    }
  }
}

/// Appends standard padded RFC 4648 Base64 bytes to `out`.
#[cfg(feature = "alloc")]
#[inline]
pub fn write(raw: &[u8], out: &mut Vec<u8>) {
  write_vec_with(raw, out, STD_ALPHABET, true);
}

/// Appends standard padded RFC 4648 Base64 characters to `out`.
#[cfg(feature = "alloc")]
#[inline]
pub fn append(raw: &[u8], out: &mut String) {
  append_str_with(raw, out, STD_ALPHABET, true);
}

/// Encodes `raw` as a standard padded RFC 4648 Base64 [`String`].
#[cfg(feature = "alloc")]
#[must_use]
pub fn encode(raw: &[u8]) -> String {
  let mut out = String::with_capacity(encoded_len(raw.len()));
  append(raw, &mut out);
  out
}

/// Appends unpadded URL-safe RFC 4648 Base64 bytes to `out`.
#[cfg(feature = "alloc")]
#[inline]
pub fn write_url(raw: &[u8], out: &mut Vec<u8>) {
  write_vec_with(raw, out, URL_ALPHABET, false);
}

/// Appends unpadded URL-safe RFC 4648 Base64 characters to `out`.
#[cfg(feature = "alloc")]
#[inline]
pub fn append_url(raw: &[u8], out: &mut String) {
  append_str_with(raw, out, URL_ALPHABET, false);
}

/// Encodes `raw` as an unpadded URL-safe RFC 4648 Base64 [`String`].
#[cfg(feature = "alloc")]
#[must_use]
pub fn encode_url(raw: &[u8]) -> String {
  let mut out = String::with_capacity(encoded_len_url(raw.len()));
  append_url(raw, &mut out);
  out
}

/// Appends standard Base64 encoded bytes to `out`, folding lines with `sep`.
///
/// The first line accepts up to `first_budget.max(1)` Base64 bytes; each continuation
/// line is prefixed by `sep` and accepts up to `cont_budget.max(1)` Base64 bytes.
#[cfg(feature = "alloc")]
pub fn write_folded(
  raw: &[u8],
  out: &mut Vec<u8>,
  first_budget: usize,
  cont_budget: usize,
  sep: &[u8],
) {
  if raw.is_empty() {
    return;
  }
  let enc_len = encoded_len(raw.len());
  let first_cap = first_budget.max(1);
  let cont_cap = cont_budget.max(1);
  let extra_lines = enc_len.saturating_sub(first_cap).div_ceil(cont_cap);
  out.reserve(enc_len.saturating_add(extra_lines.saturating_mul(sep.len())));

  let mut col_rem = first_cap;
  let mut buf = [0_u8; 64];
  for chunk in raw.chunks(48) {
    let Some(written) = encode_slice(chunk, &mut buf) else {
      continue;
    };
    let mut pos = 0;
    while pos < written {
      if col_rem == 0 {
        out.extend_from_slice(sep);
        col_rem = cont_cap;
      }
      let take = (written - pos).min(col_rem);
      if let Some(slice) = buf.get(pos..pos + take) {
        out.extend_from_slice(slice);
      }
      pos += take;
      col_rem -= take;
    }
  }
}

/// Appends standard Base64 encoded characters to `out`, folding lines with `sep`.
///
/// Suitable for both MIME body wrapping (`first_budget = 76, cont_budget = 76, sep = "\r\n"`)
/// and folded email header values such as DKIM/ARC `b=` signatures (`sep = "\r\n\t"`).
#[cfg(feature = "alloc")]
pub fn append_folded(
  raw: &[u8],
  out: &mut String,
  first_budget: usize,
  cont_budget: usize,
  sep: &str,
) {
  if raw.is_empty() {
    return;
  }
  let enc_len = encoded_len(raw.len());
  let first_cap = first_budget.max(1);
  let cont_cap = cont_budget.max(1);
  let extra_lines = enc_len.saturating_sub(first_cap).div_ceil(cont_cap);
  out.reserve(enc_len.saturating_add(extra_lines.saturating_mul(sep.len())));

  let mut col_rem = first_cap;
  let mut buf = [0_u8; 64];
  for chunk in raw.chunks(48) {
    let Some(written) = encode_slice(chunk, &mut buf) else {
      continue;
    };
    let mut pos = 0;
    while pos < written {
      if col_rem == 0 {
        out.push_str(sep);
        col_rem = cont_cap;
      }
      let take = (written - pos).min(col_rem);
      if let Some(slice) = buf.get(pos..pos + take)
        && let Ok(ascii) = str::from_utf8(slice)
      {
        out.push_str(ascii);
      }
      pos += take;
      col_rem -= take;
    }
  }
}

fn decode_full_chunks(chunks: &[[u8; 4]], dst: &mut [u8], table: &[u8; 256]) -> Result<(), Error> {
  for (slot, &[a, b, c, d]) in dst.as_chunks_mut::<3>().0.iter_mut().zip(chunks) {
    let v0 = table[usize::from(a)];
    let v1 = table[usize::from(b)];
    let v2 = table[usize::from(c)];
    let v3 = table[usize::from(d)];
    if (v0 | v1 | v2 | v3) == INVALID {
      return Err(Error::InvalidByte);
    }
    *slot = [(v0 << 2) | (v1 >> 4), (v1 << 4) | (v2 >> 2), (v2 << 6) | v3];
  }
  Ok(())
}

fn decode_padded_slice(raw: &[u8], out: &mut [u8], table: &[u8; 256]) -> Result<usize, Error> {
  if raw.is_empty() {
    return Ok(0);
  }
  if !raw.len().is_multiple_of(4) {
    return Err(Error::InvalidLength);
  }
  let split = raw.len() - 4;
  let (head_in, tail_in) = raw.split_at_checked(split).ok_or(Error::InvalidLength)?;
  let [a, b, c, d] = *tail_in else {
    return Err(Error::InvalidLength);
  };
  let pad = if d == b'=' {
    if c == b'=' { 2 } else { 1 }
  } else if c == b'=' {
    return Err(Error::InvalidByte);
  } else {
    0
  };
  let head_chunks = head_in.as_chunks::<4>().0;
  let head_out_len = head_chunks.len() * 3;
  let out_len = head_out_len + (3 - pad);
  let dst = out.get_mut(..out_len).ok_or(Error::OutputLen)?;
  let (head_dst, tail_dst) = dst
    .split_at_mut_checked(head_out_len)
    .ok_or(Error::OutputLen)?;
  decode_full_chunks(head_chunks, head_dst, table)?;

  let v0 = table[usize::from(a)];
  let v1 = table[usize::from(b)];
  match (pad, tail_dst) {
    (2, [b0]) => {
      if (v0 | v1) == INVALID {
        return Err(Error::InvalidByte);
      }
      if (v1 & 0x0f) != 0 {
        return Err(Error::NonZeroTrailingBits);
      }
      *b0 = (v0 << 2) | (v1 >> 4);
    }
    (1, [b0, b1]) => {
      let v2 = table[usize::from(c)];
      if (v0 | v1 | v2) == INVALID {
        return Err(Error::InvalidByte);
      }
      if (v2 & 0x03) != 0 {
        return Err(Error::NonZeroTrailingBits);
      }
      *b0 = (v0 << 2) | (v1 >> 4);
      *b1 = (v1 << 4) | (v2 >> 2);
    }
    (0, [b0, b1, b2]) => {
      let v2 = table[usize::from(c)];
      let v3 = table[usize::from(d)];
      if (v0 | v1 | v2 | v3) == INVALID {
        return Err(Error::InvalidByte);
      }
      *b0 = (v0 << 2) | (v1 >> 4);
      *b1 = (v1 << 4) | (v2 >> 2);
      *b2 = (v2 << 6) | v3;
    }
    _ => return Err(Error::OutputLen),
  }
  Ok(out_len)
}

pub(crate) fn decode_unpadded_slice(
  raw: &[u8],
  out: &mut [u8],
  table: &[u8; 256],
) -> Result<usize, Error> {
  if raw.is_empty() {
    return Ok(0);
  }
  let rem_len = raw.len() % 4;
  if rem_len == 1 {
    return Err(Error::InvalidLength);
  }
  let (chunks, rem) = raw.as_chunks::<4>();
  let head_out_len = chunks.len() * 3;
  let tail_out_len = match rem_len {
    2 => 1,
    3 => 2,
    _ => 0,
  };
  let out_len = head_out_len + tail_out_len;
  let dst = out.get_mut(..out_len).ok_or(Error::OutputLen)?;
  let (head_dst, tail_dst) = dst
    .split_at_mut_checked(head_out_len)
    .ok_or(Error::OutputLen)?;
  decode_full_chunks(chunks, head_dst, table)?;

  match (rem, tail_dst) {
    (&[], []) => {}
    (&[a, b], [b0]) => {
      let v0 = table[usize::from(a)];
      let v1 = table[usize::from(b)];
      if (v0 | v1) == INVALID {
        return Err(Error::InvalidByte);
      }
      if (v1 & 0x0f) != 0 {
        return Err(Error::NonZeroTrailingBits);
      }
      *b0 = (v0 << 2) | (v1 >> 4);
    }
    (&[a, b, c], [b0, b1]) => {
      let v0 = table[usize::from(a)];
      let v1 = table[usize::from(b)];
      let v2 = table[usize::from(c)];
      if (v0 | v1 | v2) == INVALID {
        return Err(Error::InvalidByte);
      }
      if (v2 & 0x03) != 0 {
        return Err(Error::NonZeroTrailingBits);
      }
      *b0 = (v0 << 2) | (v1 >> 4);
      *b1 = (v1 << 4) | (v2 >> 2);
    }
    _ => return Err(Error::OutputLen),
  }
  Ok(out_len)
}

/// Strictly decodes standard padded RFC 4648 Base64 bytes into `out`, returning bytes written.
#[inline]
pub fn decode_slice(raw: &[u8], out: &mut [u8]) -> Result<usize, Error> {
  decode_padded_slice(raw, out, &STD_DEC)
}

/// Strictly decodes unpadded URL-safe RFC 4648 Base64 bytes into `out`, returning bytes written.
#[inline]
pub fn decode_url_slice(raw: &[u8], out: &mut [u8]) -> Result<usize, Error> {
  decode_unpadded_slice(raw, out, &URL_DEC)
}

/// Strictly decodes standard padded RFC 4648 Base64 into a fixed-size stack array `[u8; N]`.
#[inline]
pub fn decode_array<const N: usize>(raw: &[u8]) -> Result<[u8; N], Error> {
  let mut buf = [0_u8; N];
  let len = decode_slice(raw, &mut buf)?;
  if len != N {
    return Err(Error::OutputLen);
  }
  Ok(buf)
}

/// Strictly decodes unpadded URL-safe RFC 4648 Base64 into a fixed-size stack array `[u8; N]`.
#[inline]
pub fn decode_url_array<const N: usize>(raw: &[u8]) -> Result<[u8; N], Error> {
  let mut buf = [0_u8; N];
  let len = decode_url_slice(raw, &mut buf)?;
  if len != N {
    return Err(Error::OutputLen);
  }
  Ok(buf)
}

#[inline]
const fn is_fws(byte: u8) -> bool {
  matches!(byte, b' ' | b'\t' | b'\r' | b'\n')
}

fn decode_skip_emit(
  raw: &[u8],
  mut skip: impl FnMut(u8) -> bool,
  mut emit: impl FnMut(&[u8]) -> Result<(), Error>,
) -> Result<(), Error> {
  let mut q = [0_u8; 4];
  let mut q_len = 0_usize;
  let mut seen_pad = false;
  for &byte in raw {
    if skip(byte) {
      continue;
    }
    if seen_pad && q_len == 0 {
      return Err(Error::InvalidByte);
    }
    if byte == b'=' {
      seen_pad = true;
    } else if seen_pad {
      return Err(Error::InvalidByte);
    }
    if let Some(slot) = q.get_mut(q_len) {
      *slot = byte;
      q_len += 1;
    }
    if q_len == 4 {
      q_len = 0;
      let [a, b, c, d] = q;
      if c == b'=' && d == b'=' {
        let v0 = STD_DEC[usize::from(a)];
        let v1 = STD_DEC[usize::from(b)];
        if (v0 | v1) == INVALID {
          return Err(Error::InvalidByte);
        }
        if (v1 & 0x0f) != 0 {
          return Err(Error::NonZeroTrailingBits);
        }
        emit(&[(v0 << 2) | (v1 >> 4)])?;
      } else if d == b'=' {
        let v0 = STD_DEC[usize::from(a)];
        let v1 = STD_DEC[usize::from(b)];
        let v2 = STD_DEC[usize::from(c)];
        if (v0 | v1 | v2) == INVALID {
          return Err(Error::InvalidByte);
        }
        if (v2 & 0x03) != 0 {
          return Err(Error::NonZeroTrailingBits);
        }
        emit(&[(v0 << 2) | (v1 >> 4), (v1 << 4) | (v2 >> 2)])?;
      } else {
        let v0 = STD_DEC[usize::from(a)];
        let v1 = STD_DEC[usize::from(b)];
        let v2 = STD_DEC[usize::from(c)];
        let v3 = STD_DEC[usize::from(d)];
        if (v0 | v1 | v2 | v3) == INVALID {
          return Err(Error::InvalidByte);
        }
        emit(&[(v0 << 2) | (v1 >> 4), (v1 << 4) | (v2 >> 2), (v2 << 6) | v3])?;
      }
    }
  }
  if q_len != 0 {
    return Err(Error::InvalidLength);
  }
  Ok(())
}

/// Decodes standard padded Base64 while ignoring RFC 5322 FWS (` `, `\t`, `\r`, `\n`) into `out`.
pub fn decode_fws_slice(raw: &[u8], out: &mut [u8]) -> Result<usize, Error> {
  if !raw.iter().any(|&b| is_fws(b)) {
    return decode_slice(raw, out);
  }
  let mut pos = 0_usize;
  decode_skip_emit(raw, is_fws, |bytes| {
    let end = pos.checked_add(bytes.len()).ok_or(Error::OutputLen)?;
    let dst = out.get_mut(pos..end).ok_or(Error::OutputLen)?;
    dst.copy_from_slice(bytes);
    pos = end;
    Ok(())
  })?;
  Ok(pos)
}

/// Strictly decodes standard padded RFC 4648 Base64 into `out`, clearing `out` on error.
#[cfg(feature = "alloc")]
pub fn decode_into(raw: &[u8], out: &mut Vec<u8>) -> Result<(), Error> {
  out.clear();
  if raw.is_empty() {
    return Ok(());
  }
  if !raw.len().is_multiple_of(4) {
    return Err(Error::InvalidLength);
  }
  let max = decoded_len_upper(raw.len());
  out.resize(max, 0);
  match decode_slice(raw, out) {
    Ok(len) => {
      out.truncate(len);
      Ok(())
    }
    Err(err) => {
      out.clear();
      Err(err)
    }
  }
}

/// Strictly decodes standard padded RFC 4648 Base64 bytes.
#[cfg(feature = "alloc")]
pub fn decode(raw: &[u8]) -> Result<Vec<u8>, Error> {
  let mut out = Vec::new();
  decode_into(raw, &mut out)?;
  Ok(out)
}

/// Strictly decodes unpadded URL-safe RFC 4648 Base64 into `out`, clearing `out` on error.
#[cfg(feature = "alloc")]
pub fn decode_url_into(raw: &[u8], out: &mut Vec<u8>) -> Result<(), Error> {
  out.clear();
  if raw.is_empty() {
    return Ok(());
  }
  if raw.len() % 4 == 1 {
    return Err(Error::InvalidLength);
  }
  let max = decoded_len_upper(raw.len());
  out.resize(max, 0);
  match decode_url_slice(raw, out) {
    Ok(len) => {
      out.truncate(len);
      Ok(())
    }
    Err(err) => {
      out.clear();
      Err(err)
    }
  }
}

/// Strictly decodes unpadded URL-safe RFC 4648 Base64 bytes.
#[cfg(feature = "alloc")]
pub fn decode_url(raw: &[u8]) -> Result<Vec<u8>, Error> {
  let mut out = Vec::new();
  decode_url_into(raw, &mut out)?;
  Ok(out)
}

/// Decodes standard padded Base64 into `out`, ignoring bytes matched by `skip`.
#[cfg(feature = "alloc")]
pub fn decode_skip_into(
  raw: &[u8],
  out: &mut Vec<u8>,
  skip: impl FnMut(u8) -> bool,
) -> Result<(), Error> {
  out.clear();
  out.reserve(decoded_len_upper(raw.len()).min(4096));
  if let Err(err) = decode_skip_emit(raw, skip, |bytes| {
    out.extend_from_slice(bytes);
    Ok(())
  }) {
    out.clear();
    return Err(err);
  }
  Ok(())
}

/// Decodes standard padded Base64, ignoring bytes matched by `skip`.
#[cfg(feature = "alloc")]
pub fn decode_skip(raw: &[u8], skip: impl FnMut(u8) -> bool) -> Result<Vec<u8>, Error> {
  let mut out = Vec::new();
  decode_skip_into(raw, &mut out, skip)?;
  Ok(out)
}

/// Decodes standard padded Base64 into `out`, ignoring RFC 5322 FWS (` `, `\t`, `\r`, `\n`).
#[cfg(feature = "alloc")]
pub fn decode_fws_into(raw: &[u8], out: &mut Vec<u8>) -> Result<(), Error> {
  if !raw.iter().any(|&b| is_fws(b)) {
    return decode_into(raw, out);
  }
  decode_skip_into(raw, out, is_fws)
}

/// Decodes standard padded Base64 while ignoring RFC 5322 FWS (` `, `\t`, `\r`, `\n`).
#[cfg(feature = "alloc")]
pub fn decode_fws(raw: &[u8]) -> Result<Vec<u8>, Error> {
  let mut out = Vec::new();
  decode_fws_into(raw, &mut out)?;
  Ok(out)
}

/// Decodes standard padded Base64 into `out`, ignoring all ASCII whitespace.
#[cfg(feature = "alloc")]
pub fn decode_ascii_ws_into(raw: &[u8], out: &mut Vec<u8>) -> Result<(), Error> {
  if !raw.iter().any(u8::is_ascii_whitespace) {
    return decode_into(raw, out);
  }
  decode_skip_into(raw, out, |byte| byte.is_ascii_whitespace())
}

/// Decodes standard padded Base64 while ignoring all ASCII whitespace.
#[cfg(feature = "alloc")]
pub fn decode_ascii_ws(raw: &[u8]) -> Result<Vec<u8>, Error> {
  let mut out = Vec::new();
  decode_ascii_ws_into(raw, &mut out)?;
  Ok(out)
}

/// Streams standard padded RFC 4648 Base64 bytes to `out` without heap allocation.
#[cfg(feature = "std")]
pub fn write_to<W: io::Write + ?Sized>(raw: &[u8], out: &mut W) -> io::Result<()> {
  let mut buf = [0_u8; 256];
  for chunk in raw.chunks(192) {
    let written = encode_slice(chunk, &mut buf).unwrap_or(0);
    if let Some(slice) = buf.get(..written) {
      out.write_all(slice)?;
    }
  }
  Ok(())
}
