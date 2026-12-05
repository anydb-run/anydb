//! Primitive readers and writers matching the Fory little-endian and LEB128
//! wire rules.

use core::str;

use crate::{
  error::{Error, Result},
  type_id as tid,
};

/// Nanoseconds in one second, the bound of the Xlang unsigned field.
const NANO_PER_SEC: u32 = 1_000_000_000;

/// Encodes an unsigned 64-bit LEB128 value into a caller buffer.
///
/// Returns the number of bytes written, at most nine. Values whose top bit is
/// set use Fory's compact nine-byte form: eight continuation bytes followed by
/// the raw high byte. This lets a caller reserve a fixed prefix, stream a body
/// after it, and backfill the header without an intermediate allocation.
pub(crate) fn encode_var_u64(buf: &mut [u8; 10], value: u64) -> usize {
  if value < (1 << 63) {
    let mut rest = value;
    let mut len = 0;
    loop {
      let byte = (rest & 0x7f) as u8;
      rest >>= 7;
      if rest == 0 {
        buf[len] = byte;
        return len + 1;
      }
      buf[len] = byte | 0x80;
      len += 1;
    }
  }
  for (index, slot) in buf.iter_mut().enumerate().take(8) {
    *slot = ((value >> (index * 7)) as u8 & 0x7f) | 0x80;
  }
  buf[8] = (value >> 56) as u8;
  9
}

/// Appends an unsigned 64-bit LEB128 value.
pub(crate) fn put_var_u64(out: &mut Vec<u8>, value: u64) {
  let mut buf = [0u8; 10];
  let len = encode_var_u64(&mut buf, value);
  out.extend_from_slice(&buf[..len]);
}

/// Appends an unsigned 32-bit LEB128 value.
#[inline]
pub(crate) fn put_var_u32(out: &mut Vec<u8>, value: u32) {
  put_var_u64(out, u64::from(value));
}

/// ZigZag-encodes a signed 32-bit value.
#[inline]
pub(crate) const fn zigzag_i32(value: i32) -> u32 {
  ((value as u32) << 1) ^ ((value >> 31) as u32)
}

/// ZigZag-encodes a signed 64-bit value.
#[inline]
pub(crate) const fn zigzag_i64(value: i64) -> u64 {
  ((value as u64) << 1) ^ ((value >> 63) as u64)
}

/// Appends a ZigZag-encoded signed 32-bit value.
#[inline]
pub(crate) fn put_var_i32(out: &mut Vec<u8>, value: i32) {
  put_var_u32(out, zigzag_i32(value));
}

/// Appends a ZigZag-encoded signed 64-bit value.
#[inline]
pub(crate) fn put_var_i64(out: &mut Vec<u8>, value: i64) {
  put_var_u64(out, zigzag_i64(value));
}

/// Appends a UTF-8 string with Fory's length-and-encoding header.
pub(crate) fn put_str(out: &mut Vec<u8>, value: &str) {
  let len = value.len() as u64;
  put_var_u64(out, (len << 2) | 2);
  out.extend_from_slice(value.as_bytes());
}

/// Appends a byte sequence with a 32-bit byte length.
pub(crate) fn put_bin(out: &mut Vec<u8>, value: &[u8]) -> Result<()> {
  let len = u32::try_from(value.len()).map_err(|_| Error::Value("binary value is too long"))?;
  put_var_u32(out, len);
  out.extend_from_slice(value);
  Ok(())
}

/// Appends a Fory timestamp as seconds and nanoseconds.
pub(crate) fn put_timestamp(out: &mut Vec<u8>, sec: i64, subsec_nanosecond: i32) {
  // Xlang timestamps carry an unsigned nanosecond field. jiff keeps the
  // sub-second component signed for pre-epoch instants, so borrow one second
  // to normalize `-500_000_000` ns into `sec - 1` plus `500_000_000` ns.
  let (sec, nano) = if subsec_nanosecond < 0 {
    (sec - 1, (NANO_PER_SEC as i32 + subsec_nanosecond) as u32)
  } else {
    (sec, subsec_nanosecond as u32)
  };
  out.extend_from_slice(&sec.to_le_bytes());
  out.extend_from_slice(&nano.to_le_bytes());
}

/// A cursor over an encoded Fory payload.
#[derive(Debug, Clone)]
pub struct Reader<'a> {
  buf: &'a [u8],
  pos: usize,
}

impl<'a> Reader<'a> {
  /// Wraps a byte slice at position zero.
  #[inline]
  pub const fn new(buf: &'a [u8]) -> Self {
    Self { buf, pos: 0 }
  }

  /// Current byte offset.
  #[inline]
  pub(crate) const fn position(&self) -> usize {
    self.pos
  }

  /// Number of unread bytes.
  #[inline]
  pub(crate) const fn remaining(&self) -> usize {
    self.buf.len() - self.pos
  }

  /// Whether the cursor reached the end.
  #[inline]
  pub(crate) const fn is_empty(&self) -> bool {
    self.pos == self.buf.len()
  }

  /// Borrows bytes between two absolute offsets.
  #[inline]
  pub(crate) fn range(&self, start: usize, end: usize) -> Result<&'a [u8]> {
    self
      .buf
      .get(start..end)
      .ok_or(Error::Corrupt("slice range is out of bounds"))
  }

  /// Advances by `len` bytes and borrows them.
  #[inline]
  pub(crate) fn take(&mut self, len: usize) -> Result<&'a [u8]> {
    let end = self
      .pos
      .checked_add(len)
      .ok_or(Error::Corrupt("read length overflows"))?;
    let raw = self
      .buf
      .get(self.pos..end)
      .ok_or(Error::Corrupt("payload is truncated"))?;
    self.pos = end;
    Ok(raw)
  }

  /// Skips `len` bytes.
  #[inline]
  pub(crate) fn skip(&mut self, len: usize) -> Result<()> {
    self.take(len).map(|_| ())
  }

  /// Reads one byte.
  #[inline]
  pub(crate) fn read_u8(&mut self) -> Result<u8> {
    let byte = *self
      .buf
      .get(self.pos)
      .ok_or(Error::Corrupt("payload is truncated"))?;
    self.pos += 1;
    Ok(byte)
  }

  /// Reads one signed byte.
  #[inline]
  pub(crate) fn read_i8(&mut self) -> Result<i8> {
    Ok(self.read_u8()? as i8)
  }

  /// Reads a little-endian `u16`.
  #[inline]
  pub(crate) fn read_u16(&mut self) -> Result<u16> {
    Ok(u16::from_le_bytes(self.fixed::<2>()?))
  }

  /// Reads a little-endian `i16`.
  #[inline]
  pub(crate) fn read_i16(&mut self) -> Result<i16> {
    Ok(i16::from_le_bytes(self.fixed::<2>()?))
  }

  /// Reads a little-endian `u32`.
  #[inline]
  pub(crate) fn read_u32(&mut self) -> Result<u32> {
    Ok(u32::from_le_bytes(self.fixed::<4>()?))
  }

  /// Reads a little-endian `i32`.
  #[inline]
  pub(crate) fn read_i32(&mut self) -> Result<i32> {
    Ok(i32::from_le_bytes(self.fixed::<4>()?))
  }

  /// Reads a little-endian `u64`.
  #[inline]
  pub(crate) fn read_u64(&mut self) -> Result<u64> {
    Ok(u64::from_le_bytes(self.fixed::<8>()?))
  }

  /// Reads a little-endian `i64`.
  #[inline]
  pub(crate) fn read_i64(&mut self) -> Result<i64> {
    Ok(i64::from_le_bytes(self.fixed::<8>()?))
  }

  /// Reads a little-endian `u128`.
  #[inline]
  pub(crate) fn read_u128(&mut self) -> Result<u128> {
    Ok(u128::from_le_bytes(self.fixed::<16>()?))
  }

  /// Reads a little-endian `i128`.
  #[inline]
  pub(crate) fn read_i128(&mut self) -> Result<i128> {
    Ok(i128::from_le_bytes(self.fixed::<16>()?))
  }

  /// Reads a little-endian `f32`.
  #[inline]
  pub(crate) fn read_f32(&mut self) -> Result<f32> {
    Ok(f32::from_le_bytes(self.fixed::<4>()?))
  }

  /// Reads a little-endian `f64`.
  #[inline]
  pub(crate) fn read_f64(&mut self) -> Result<f64> {
    Ok(f64::from_le_bytes(self.fixed::<8>()?))
  }

  fn fixed<const N: usize>(&mut self) -> Result<[u8; N]> {
    let raw = self.take(N)?;
    raw
      .try_into()
      .map_err(|_| Error::Corrupt("fixed-width value is truncated"))
  }

  /// Reads an unsigned 32-bit LEB128 value.
  pub fn read_var_u32(&mut self) -> Result<u32> {
    let mut value = 0u32;
    for index in 0..5 {
      let byte = self.read_u8()?;
      if index == 4 && byte > 0x0f {
        return Err(Error::Corrupt("varuint32 overflows"));
      }
      value |= u32::from(byte & 0x7f) << (index * 7);
      if byte & 0x80 == 0 {
        return Ok(value);
      }
    }
    Err(Error::Corrupt("varuint32 is too long"))
  }

  /// Reads an unsigned 64-bit LEB128 value.
  pub(crate) fn read_var_u64(&mut self) -> Result<u64> {
    let mut value = 0u64;
    for index in 0..9 {
      let byte = self.read_u8()?;
      if index == 8 {
        value |= u64::from(byte) << 56;
        return Ok(value);
      }
      value |= u64::from(byte & 0x7f) << (index * 7);
      if byte & 0x80 == 0 {
        return Ok(value);
      }
    }
    Err(Error::Corrupt("varuint64 is too long"))
  }

  /// Reads a ZigZag-encoded 32-bit value.
  #[inline]
  pub(crate) fn read_var_i32(&mut self) -> Result<i32> {
    let encoded = self.read_var_u32()?;
    Ok(((encoded >> 1) as i32) ^ -((encoded & 1) as i32))
  }

  /// Reads a ZigZag-encoded 64-bit value.
  #[inline]
  pub(crate) fn read_var_i64(&mut self) -> Result<i64> {
    let encoded = self.read_var_u64()?;
    Ok(((encoded >> 1) as i64) ^ -((encoded & 1) as i64))
  }

  /// Reads Fory's 36-bit string/collection length header.
  pub(crate) fn read_var_u36(&mut self) -> Result<u64> {
    let mut value = 0u64;
    for index in 0..5 {
      let byte = self.read_u8()?;
      value |= u64::from(byte & 0x7f) << (index * 7);
      if byte & 0x80 == 0 {
        return Ok(value);
      }
    }
    let sixth = self.read_u8()?;
    if sixth > 1 {
      return Err(Error::Corrupt("varuint36 overflows"));
    }
    value |= u64::from(sixth) << 35;
    Ok(value)
  }

  /// Reads a Fory string and borrows its UTF-8 payload.
  ///
  /// Encoding `0` is Latin-1, which the zero-copy reader only accepts when
  /// every byte is ASCII because ASCII is byte-identical to UTF-8. Encoding
  /// `2` is UTF-8 and is validated directly. UTF-16 and non-ASCII Latin-1
  /// require a text conversion that cannot borrow, so they are rejected.
  pub fn read_str(&mut self) -> Result<&'a str> {
    let header = self.read_var_u36()?;
    let len = usize::try_from(header >> 2).map_err(|_| Error::Corrupt("string is too long"))?;
    match header & 0b11 {
      0 => {
        let raw = self.take(len)?;
        if !raw.is_ascii() {
          return Err(Error::Corrupt("Latin-1 string is not ASCII"));
        }
        str::from_utf8(raw).map_err(|_| Error::Corrupt("string is not valid UTF-8"))
      }
      2 => {
        let raw = self.take(len)?;
        str::from_utf8(raw).map_err(|_| Error::Corrupt("string is not valid UTF-8"))
      }
      _ => Err(Error::Corrupt("UTF-16 strings require an owned conversion")),
    }
  }

  /// Reads a Fory binary sequence and borrows it.
  pub(crate) fn read_bin(&mut self) -> Result<&'a [u8]> {
    let len = self.read_var_u32()? as usize;
    self.take(len)
  }

  /// Reads a Fory timestamp as `(seconds, nanoseconds)`.
  pub(crate) fn read_timestamp(&mut self) -> Result<(i64, u32)> {
    let sec = self.read_i64()?;
    let nano = self.read_u32()?;
    if nano >= NANO_PER_SEC {
      return Err(Error::Corrupt("timestamp nanoseconds are out of range"));
    }
    Ok((sec, nano))
  }

  /// Reads Fory's tagged signed 64-bit integer.
  pub(crate) fn read_tagged_i64(&mut self) -> Result<i64> {
    let start = self.pos;
    let low = self.read_u32()?;
    if low & 1 == 0 {
      return Ok(((low as i32) >> 1) as i64);
    }
    self.pos = start;
    self.skip(1)?;
    self.read_i64()
  }

  /// Reads Fory's tagged unsigned 64-bit integer.
  pub(crate) fn read_tagged_u64(&mut self) -> Result<u64> {
    let start = self.pos;
    let low = self.read_u32()?;
    if low & 1 == 0 {
      return Ok(u64::from(low >> 1));
    }
    self.pos = start;
    self.skip(1)?;
    self.read_u64()
  }
}

/// Reads and validates the root payload header shared by every stream.
///
/// The header is one bitmap byte followed by the root reference flag. Only an
/// Xlang, non-out-of-band, non-null root value is accepted.
pub(crate) fn read_root_header(reader: &mut Reader<'_>) -> Result<()> {
  let head = reader.read_u8()?;
  if head & !(tid::HEAD_XLANG | tid::HEAD_OUT_OF_BAND) != 0 {
    return Err(Error::Corrupt("root header bitmap is invalid"));
  }
  if head & tid::HEAD_XLANG == 0 {
    return Err(Error::Corrupt("non-xlang payloads are unsupported"));
  }
  if head & tid::HEAD_OUT_OF_BAND != 0 {
    return Err(Error::Corrupt("out-of-band payloads are unsupported"));
  }
  let flag = reader.read_i8()?;
  if flag == tid::REF_NULL {
    return Err(Error::Corrupt("root value is null"));
  }
  if flag != tid::REF_NOT_NULL && flag != tid::REF_VALUE {
    return Err(Error::Corrupt("root reference flag is invalid"));
  }
  Ok(())
}
