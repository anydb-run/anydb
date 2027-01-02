//! Order-preserving Base64 (`B64_ORD`) and canonical prefix-free `u64` order-preserving varint.

#[cfg(feature = "alloc")]
use alloc::{string::String, vec::Vec};

use crate::{Error, build_decode_table, decode_unpadded_slice, encode_slice_with};
#[cfg(feature = "alloc")]
use crate::{append_str_with, decoded_len_upper, encode_len_checked, write_vec_with};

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

const ORD_DEC: [u8; 256] = build_decode_table(B64_ORD);

/// Writes unpadded order-preserving [`B64_ORD`] bytes for `raw` into `out`, returning bytes written.
#[inline]
pub fn encode_ord_slice(raw: &[u8], out: &mut [u8]) -> Option<usize> {
  encode_slice_with(raw, out, B64_ORD, false)
}

/// Strictly decodes unpadded order-preserving [`B64_ORD`] bytes into `out`, returning bytes written.
#[inline]
pub fn decode_ord_slice(raw: &[u8], out: &mut [u8]) -> Result<usize, Error> {
  decode_unpadded_slice(raw, out, &ORD_DEC)
}

/// Appends unpadded order-preserving [`B64_ORD`] bytes to `out`.
#[cfg(feature = "alloc")]
#[inline]
pub fn write_ord(raw: &[u8], out: &mut Vec<u8>) {
  write_vec_with(raw, out, B64_ORD, false);
}

/// Encodes `raw` as an unpadded order-preserving [`B64_ORD`] [`String`].
#[cfg(feature = "alloc")]
#[must_use]
pub fn encode_ord(raw: &[u8]) -> String {
  let mut out = String::with_capacity(encode_len_checked(raw.len(), false).unwrap_or(0));
  append_str_with(raw, &mut out, B64_ORD, false);
  out
}

/// Strictly decodes unpadded order-preserving [`B64_ORD`] into `out`, clearing `out` on error.
#[cfg(feature = "alloc")]
pub fn decode_ord_into(raw: &[u8], out: &mut Vec<u8>) -> Result<(), Error> {
  out.clear();
  if raw.is_empty() {
    return Ok(());
  }
  if raw.len() % 4 == 1 {
    return Err(Error::InvalidLength);
  }
  let max = decoded_len_upper(raw.len());
  out.resize(max, 0);
  match decode_ord_slice(raw, out) {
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

/// Strictly decodes unpadded order-preserving [`B64_ORD`] bytes.
#[cfg(feature = "alloc")]
pub fn decode_ord(raw: &[u8]) -> Result<Vec<u8>, Error> {
  let mut out = Vec::new();
  decode_ord_into(raw, &mut out)?;
  Ok(out)
}

/// Encodes `v` into `buf` as a canonical prefix-free order-preserving big-endian varint (`1..=9` bytes).
#[inline]
pub fn encode_ord_u64(v: u64, buf: &mut [u8; 9]) -> &[u8] {
  if v <= 240 {
    buf[0] = v as u8;
    &buf[..1]
  } else if v <= 2288 {
    let d = v - 241;
    buf[0] = 241 + (d >> 8) as u8;
    buf[1] = (d & 0xFF) as u8;
    &buf[..2]
  } else if v <= 67_824 {
    let d = v - 2289;
    buf[0] = 249;
    buf[1] = (d >> 8) as u8;
    buf[2] = (d & 0xFF) as u8;
    &buf[..3]
  } else {
    let len = (64_usize.saturating_sub(v.leading_zeros() as usize)).div_ceil(8);
    buf[0] = 247 + len as u8;
    let be = v.to_be_bytes();
    buf[1..1 + len].copy_from_slice(&be[8 - len..]);
    &buf[..1 + len]
  }
}

/// Writes a canonical prefix-free order-preserving `u64` varint into `dst`, returning bytes written.
#[inline]
pub fn push_ord_u64(v: u64, dst: &mut [u8]) -> Option<usize> {
  let mut buf = [0_u8; 9];
  let enc = encode_ord_u64(v, &mut buf);
  let slot = dst.get_mut(..enc.len())?;
  slot.copy_from_slice(enc);
  Some(enc.len())
}

/// Decodes one canonical prefix-free order-preserving `u64` varint from `raw`, returning `(value, bytes_read)`.
#[inline]
pub fn decode_ord_u64(raw: &[u8]) -> Option<(u64, usize)> {
  let (&tag, rest) = raw.split_first()?;
  if tag <= 240 {
    return Some((u64::from(tag), 1));
  }
  if tag <= 248 {
    let &b1 = rest.first()?;
    return Some(((((u64::from(tag - 241)) << 8) | u64::from(b1)) + 241, 2));
  }
  if tag == 249 {
    let &[b1, b2] = rest.first_chunk::<2>()?;
    return Some((((u64::from(b1) << 8) | u64::from(b2)) + 2289, 3));
  }
  let len = usize::from(tag - 247);
  if !(3..=8).contains(&len) {
    return None;
  }
  let payload = rest.get(..len)?;
  if len > 3 && payload.first() == Some(&0) {
    return None;
  }
  let mut v = 0_u64;
  for &b in payload {
    v = (v << 8) | u64::from(b);
  }
  if v <= 67_824 {
    return None;
  }
  Some((v, 1 + len))
}

/// Decodes and advances `src` past one canonical prefix-free order-preserving `u64` varint.
#[inline]
pub fn pull_ord_u64(src: &mut &[u8]) -> Option<u64> {
  let (v, used) = decode_ord_u64(src)?;
  *src = &src[used..];
  Some(v)
}
