//! TiKV-compatible LEB128 varints.
//!
//! Unsigned values use the standard seven-bit groups, and signed values use the
//! zigzag mapping TiKV applies before writing the unsigned form. The decoder
//! enforces the shortest canonical encoding by rejecting a redundant zero
//! terminating byte and requiring the tenth byte to equal one.

use crate::{
  error::{Error, Result},
  key_codec::TupleBuf,
};

/// Writes one unsigned varint exactly as TiKV `encode_var_u64`.
pub fn encode_var_u64<B: TupleBuf>(mut value: u64, out: &mut B) {
  out.reserve(10);
  while value >= 0x80 {
    out.push(0x80 | (value & 0x7F) as u8);
    value >>= 7;
  }
  out.push(value as u8);
}

/// Writes one signed varint exactly as TiKV `encode_var_i64` (zigzag).
pub fn encode_var_i64<B: TupleBuf>(value: i64, out: &mut B) {
  let mut raw = (value as u64) << 1;
  if value < 0 {
    raw = !raw;
  }
  encode_var_u64(raw, out);
}

/// Reads one unsigned varint, returning its value and encoded length.
///
/// Enforces the shortest canonical representation: a multi-byte encoding cannot
/// end with a zero byte, and a tenth byte must equal one so no high bits are
/// redundant or out of range.
pub fn decode_var_u64(raw: &[u8]) -> Result<(u64, usize)> {
  let &first = raw.first().ok_or(Error::VarInt)?;
  if first < 0x80 {
    return Ok((u64::from(first), 1));
  }
  let mut value = u64::from(first & 0x7F);
  let mut shift = 7_u32;
  for (index, byte) in raw.iter().copied().enumerate().take(10).skip(1) {
    if index == 9 {
      if byte != 1 {
        return Err(Error::VarInt);
      }
      value |= u64::from(byte) << shift;
      return Ok((value, 10));
    }
    if byte < 0x80 {
      if byte == 0 {
        return Err(Error::VarInt);
      }
      value |= u64::from(byte) << shift;
      return Ok((value, index + 1));
    }
    value |= u64::from(byte & 0x7F) << shift;
    shift += 7;
  }
  Err(Error::VarInt)
}

/// Reads one signed zigzag varint, returning its value and encoded length.
pub fn decode_var_i64(raw: &[u8]) -> Result<(i64, usize)> {
  let (raw, used) = decode_var_u64(raw)?;
  let value = raw >> 1;
  if raw & 1 == 0 {
    Ok((value as i64, used))
  } else {
    Ok((!(value as i64), used))
  }
}
