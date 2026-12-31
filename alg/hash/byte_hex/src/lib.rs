//! Generic lowercase hexadecimal encoding and strict decoding primitives.

#![no_std]

#[cfg(feature = "alloc")]
extern crate alloc;
#[cfg(feature = "std")]
extern crate std;

#[cfg(feature = "alloc")]
use alloc::{string::String, vec::Vec};
use core::{error, fmt, str};
#[cfg(feature = "std")]
use std::io;

const INVALID: u8 = 0xff;

const DIGIT: [u8; 256] = {
  let mut table = [INVALID; 256];
  let mut i = 0;
  while i < 16 {
    if i < 10 {
      table[b'0' as usize + i] = i as u8;
    } else {
      table[b'a' as usize + i - 10] = i as u8;
      table[b'A' as usize + i - 10] = i as u8;
    }
    i += 1;
  }
  table
};

const PAIR: [[u8; 2]; 256] = {
  let alphabet = b"0123456789abcdef";
  let mut table = [[0; 2]; 256];
  let mut i = 0;
  while i < 256 {
    table[i] = [alphabet[i >> 4], alphabet[i & 15]];
    i += 1;
  }
  table
};

const PAIR_UPPER: [[u8; 2]; 256] = {
  let alphabet = b"0123456789ABCDEF";
  let mut table = [[0; 2]; 256];
  let mut i = 0;
  while i < 256 {
    table[i] = [alphabet[i >> 4], alphabet[i & 15]];
    i += 1;
  }
  table
};

/// Error returned when hexadecimal input is malformed.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Error {
  /// The input has an odd number of digits.
  OddLength,
  /// The input contains a byte outside the ASCII hexadecimal alphabet.
  Digit,
}

impl fmt::Display for Error {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    match self {
      Self::OddLength => f.write_str("odd number of hexadecimal digits"),
      Self::Digit => f.write_str("invalid ASCII hexadecimal digit"),
    }
  }
}

impl error::Error for Error {}

/// Decodes one ASCII hexadecimal digit, accepting either case.
#[inline]
pub const fn hex_digit(byte: u8) -> Option<u8> {
  match DIGIT[byte as usize] {
    INVALID => None,
    digit => Some(digit),
  }
}

/// Decodes four ASCII hexadecimal digits starting at `*pos`, advancing past them.
#[inline]
pub fn decode_hex4(raw: &[u8], pos: &mut usize) -> Option<u16> {
  let start = *pos;
  let end = start.checked_add(4)?;
  let slice = raw.get(start..end)?;
  let mut value = 0_u16;
  for &byte in slice {
    value = (value << 4) | u16::from(hex_digit(byte)?);
  }
  *pos = end;
  Some(value)
}

/// Combines a UTF-16 high/low surrogate pair into one Unicode scalar value.
#[inline]
pub fn combine_utf16_surrogate(high: u16, low: u16) -> Option<char> {
  if !(0xd800..=0xdbff).contains(&high) || !(0xdc00..=0xdfff).contains(&low) {
    return None;
  }
  let codepoint = 0x1_0000 + ((u32::from(high) - 0xd800) << 10) + (u32::from(low) - 0xdc00);
  char::from_u32(codepoint)
}

/// Returns the two lowercase ASCII hexadecimal bytes for `byte`.
#[inline]
#[must_use]
pub const fn hex_pair(byte: u8) -> [u8; 2] {
  PAIR[byte as usize]
}

/// Returns the two uppercase ASCII hexadecimal bytes for `byte`.
#[inline]
#[must_use]
pub const fn hex_pair_upper(byte: u8) -> [u8; 2] {
  PAIR_UPPER[byte as usize]
}

/// Writes lowercase hexadecimal pairs for `raw` into `out`, returning the bytes written.
///
/// Returns `None` if `out` is shorter than `raw.len() * 2`.
#[inline]
pub fn encode_hex_slice(raw: &[u8], out: &mut [u8]) -> Option<usize> {
  let need = raw.len().checked_mul(2)?;
  let dst = out.get_mut(..need)?;
  for (slot, &byte) in dst.as_chunks_mut::<2>().0.iter_mut().zip(raw) {
    *slot = PAIR[byte as usize];
  }
  Some(need)
}

/// Writes lowercase hexadecimal pairs for `raw` into a fixed-size stack array `out`.
///
/// Returns the number of bytes written (`raw.len() * 2`), or `None` if `N < raw.len() * 2`.
#[inline]
pub fn encode_hex_into_fixed<const N: usize>(raw: &[u8], out: &mut [u8; N]) -> Option<usize> {
  encode_hex_slice(raw, out)
}

/// Writes lowercase hexadecimal digits into any [`fmt::Write`] sink without allocation.
pub fn write_hex_fmt(raw: &[u8], out: &mut impl fmt::Write) -> fmt::Result {
  let mut chunk_buf = [[0_u8; 2]; 32];
  for chunk in raw.chunks(chunk_buf.len()) {
    let dst = &mut chunk_buf[..chunk.len()];
    for (slot, &byte) in dst.iter_mut().zip(chunk) {
      *slot = PAIR[byte as usize];
    }
    let ascii = str::from_utf8(dst.as_flattened()).map_err(|_| fmt::Error)?;
    out.write_str(ascii)?;
  }
  Ok(())
}

/// Formats `raw` as lowercase hexadecimal digits into `f` without allocation.
#[inline]
pub fn fmt_hex(raw: &[u8], f: &mut fmt::Formatter<'_>) -> fmt::Result {
  write_hex_fmt(raw, f)
}

/// Appends lowercase hexadecimal digits without a prefix.
#[cfg(feature = "alloc")]
#[inline]
pub fn write_hex(raw: &[u8], out: &mut Vec<u8>) {
  out.reserve(raw.len() * 2);
  let (block, tail) = raw.as_chunks::<8>();
  for chunk in block {
    out.extend_from_slice(chunk.map(|byte| PAIR[byte as usize]).as_flattened());
  }
  for &byte in tail {
    out.extend_from_slice(&PAIR[byte as usize]);
  }
}

/// Appends lowercase hexadecimal digits to a string without a prefix.
#[cfg(feature = "alloc")]
#[inline]
pub fn append_hex(raw: &[u8], out: &mut String) {
  // SAFETY: write_hex only appends complete ASCII pairs.
  unsafe { write_hex(raw, out.as_mut_vec()) }
}

/// Encodes `raw` into lowercase hexadecimal digits.
#[cfg(feature = "alloc")]
#[must_use]
pub fn encode_hex(raw: &[u8]) -> String {
  let mut out = Vec::new();
  write_hex(raw, &mut out);
  // SAFETY: every encoded pair comes from the ASCII alphabet above.
  unsafe { String::from_utf8_unchecked(out) }
}

/// Encodes a 32-byte digest into 64 lowercase hexadecimal bytes on the stack.
#[must_use]
pub fn encode_hex_32(bytes: &[u8; 32]) -> [u8; 64] {
  let mut out = [0_u8; 64];
  for (dst, &byte) in out.as_chunks_mut::<2>().0.iter_mut().zip(bytes.iter()) {
    *dst = PAIR[byte as usize];
  }
  out
}

/// Decodes contiguous hexadecimal pairs into `out`, clearing it on error.
#[cfg(feature = "alloc")]
pub fn decode_hex_into(raw: &[u8], out: &mut Vec<u8>) -> Result<(), Error> {
  out.clear();
  let (pair_li, tail) = raw.as_chunks::<2>();
  if !tail.is_empty() {
    return Err(Error::OddLength);
  }
  out.reserve(pair_li.len());
  for &[a, b] in pair_li {
    let hi = DIGIT[a as usize];
    let lo = DIGIT[b as usize];
    if hi | lo == INVALID {
      out.clear();
      return Err(Error::Digit);
    }
    out.push((hi << 4) | lo);
  }
  Ok(())
}

/// Decodes a contiguous sequence of hex pairs without a prefix.
#[cfg(feature = "alloc")]
pub fn decode_hex(raw: &[u8]) -> Result<Vec<u8>, Error> {
  let mut out = Vec::new();
  decode_hex_into(raw, &mut out)?;
  Ok(out)
}

/// Decodes a fixed-length hexadecimal slice into `N` bytes on the stack.
#[must_use]
pub fn decode_hex_array<const N: usize>(raw: &[u8]) -> Option<[u8; N]> {
  let (pair_li, tail) = raw.as_chunks::<2>();
  if !tail.is_empty() || pair_li.len() != N {
    return None;
  }
  let mut out = [0_u8; N];
  for (dst, &[a, b]) in out.iter_mut().zip(pair_li) {
    let hi = DIGIT[a as usize];
    let lo = DIGIT[b as usize];
    if hi | lo == INVALID {
      return None;
    }
    *dst = (hi << 4) | lo;
  }
  Some(out)
}

/// Streams lowercase hexadecimal digits without a prefix or heap buffer.
#[cfg(feature = "std")]
pub fn write_hex_to<W: io::Write + ?Sized>(raw: &[u8], out: &mut W) -> io::Result<()> {
  let mut buf = [[0; 2]; 256];
  for chunk in raw.chunks(buf.len()) {
    let block = &mut buf[..chunk.len()];
    for (slot, &byte) in block.iter_mut().zip(chunk) {
      *slot = PAIR[byte as usize];
    }
    out.write_all(block.as_flattened())?;
  }
  Ok(())
}
