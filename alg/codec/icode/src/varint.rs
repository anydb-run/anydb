//! Canonical unsigned LEB128 and zigzag signed varint primitives.
//!
//! Encoding helpers and length predicates are re-exported from the shared
//! `byte_varint` crate; decode and write wrappers map failures onto icode's
//! [`crate::Error`] variants.

use byte_varint::Error as VarintError;
pub use byte_varint::{
  MAX_VARINT_LEN, MAX_VARINT_U32_LEN, MAX_VARINT_U128_LEN, encode_var_i32, encode_var_i64,
  encode_var_i128, encode_var_u32, encode_var_u64, encode_var_u128, push_var_i32, push_var_i64,
  push_var_i128, push_var_u32, push_var_u64, push_var_u128, varint_len, varint_len_u32,
  varint_len_u128, zigzag_decode, zigzag_decode_i32, zigzag_decode_i128, zigzag_encode,
  zigzag_encode_i32, zigzag_encode_i128,
};

use crate::{Error, Result};

#[inline]
fn map_error(err: VarintError) -> Error {
  match err {
    VarintError::Eof => Error::Eof,
    VarintError::NonCanonical | VarintError::Overflow => Error::BitPattern,
  }
}

/// Writes canonical unsigned LEB128 `val` into `out`, returning bytes written or [`Error::Eof`].
#[inline]
pub fn write_var_u32(val: u32, out: &mut [u8]) -> Result<usize> {
  byte_varint::write_var_u32(val, out).map_err(map_error)
}

/// Writes zigzag-encoded signed `val` into `out`, returning bytes written or [`Error::Eof`].
#[inline]
pub fn write_var_i32(val: i32, out: &mut [u8]) -> Result<usize> {
  byte_varint::write_var_i32(val, out).map_err(map_error)
}

/// Writes canonical unsigned LEB128 `val` into `out`, returning bytes written or [`Error::Eof`].
#[inline]
pub fn write_var_u64(val: u64, out: &mut [u8]) -> Result<usize> {
  byte_varint::write_var_u64(val, out).map_err(map_error)
}

/// Writes zigzag-encoded signed `val` into `out`, returning bytes written or [`Error::Eof`].
#[inline]
pub fn write_var_i64(val: i64, out: &mut [u8]) -> Result<usize> {
  byte_varint::write_var_i64(val, out).map_err(map_error)
}

/// Writes canonical unsigned LEB128 `val` into `out`, returning bytes written or [`Error::Eof`].
#[inline]
pub fn write_var_u128(val: u128, out: &mut [u8]) -> Result<usize> {
  byte_varint::write_var_u128(val, out).map_err(map_error)
}

/// Writes zigzag-encoded signed `val` into `out`, returning bytes written or [`Error::Eof`].
#[inline]
pub fn write_var_i128(val: i128, out: &mut [u8]) -> Result<usize> {
  byte_varint::write_var_i128(val, out).map_err(map_error)
}

/// Decodes one canonical unsigned LEB128 varint from `raw`, returning `(value, bytes_read)`.
#[inline]
pub fn decode_var_u32(raw: &[u8]) -> Result<(u32, usize)> {
  byte_varint::decode_var_u32(raw).map_err(map_error)
}

/// Decodes one canonical signed zigzag LEB128 varint from `raw`.
#[inline]
pub fn decode_var_i32(raw: &[u8]) -> Result<(i32, usize)> {
  byte_varint::decode_var_i32(raw).map_err(map_error)
}

/// Decodes one canonical unsigned LEB128 varint from `raw`, returning `(value, bytes_read)`.
#[inline]
pub fn decode_var_u64(raw: &[u8]) -> Result<(u64, usize)> {
  byte_varint::decode_var_u64(raw).map_err(map_error)
}

/// Decodes one canonical signed zigzag LEB128 varint from `raw`.
#[inline]
pub fn decode_var_i64(raw: &[u8]) -> Result<(i64, usize)> {
  byte_varint::decode_var_i64(raw).map_err(map_error)
}

/// Decodes one canonical unsigned LEB128 varint from `raw`, returning `(value, bytes_read)`.
#[inline]
pub fn decode_var_u128(raw: &[u8]) -> Result<(u128, usize)> {
  byte_varint::decode_var_u128(raw).map_err(map_error)
}

/// Decodes one canonical signed zigzag LEB128 varint from `raw`.
#[inline]
pub fn decode_var_i128(raw: &[u8]) -> Result<(i128, usize)> {
  byte_varint::decode_var_i128(raw).map_err(map_error)
}

/// Canonical unsigned LEB128 decoder reading from either end of `inp` with caller-supplied errors.
#[inline]
pub(crate) fn decode_var_u64_dir<const REV: bool>(
  inp: &mut &[u8],
  eof_err: Error,
  bad_err: Error,
) -> Result<(u64, usize)> {
  let decoded = if REV {
    byte_varint::decode_var_u64_rev(inp)
  } else {
    byte_varint::decode_var_u64(inp)
  };
  match decoded {
    Ok((value, used)) => {
      let remaining = if REV {
        inp.len().checked_sub(used).ok_or(bad_err)?
      } else {
        used
      };
      *inp = if REV {
        inp.get(..remaining).ok_or(bad_err)?
      } else {
        inp.get(remaining..).ok_or(bad_err)?
      };
      Ok((value, used))
    }
    Err(VarintError::Eof) => Err(eof_err),
    Err(VarintError::NonCanonical | VarintError::Overflow) => Err(bad_err),
  }
}
