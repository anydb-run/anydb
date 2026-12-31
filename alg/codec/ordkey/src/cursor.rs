//! Zero-copy sequential tuple decoder enforcing strict canonical boundaries.

use alloc::{borrow::Cow, vec::Vec};

use crate::{
  bytes::{
    decode_bytes, decode_bytes_cow, decode_bytes_desc, decode_bytes_desc_into, decode_bytes_into,
  },
  error::Error,
  prim::{
    decode_f32_arr, decode_f32_desc_arr, decode_f64_arr, decode_f64_desc_arr, decode_i8_arr,
    decode_i8_desc_arr, decode_i16_arr, decode_i16_desc_arr, decode_i32_arr, decode_i32_desc_arr,
    decode_i64_arr, decode_i64_desc_arr, decode_i128_arr, decode_i128_desc_arr, decode_u8_arr,
    decode_u8_desc_arr, decode_u16_arr, decode_u16_desc_arr, decode_u32_arr, decode_u32_desc_arr,
    decode_u64_arr, decode_u64_desc_arr, decode_u128_arr, decode_u128_desc_arr,
  },
};

/// Sequential strict decoder over a slice produced by [`crate::KeyEncoder`].
#[derive(Debug, Clone, Copy)]
pub struct KeyCursor<'a> {
  rem: &'a [u8],
}

impl<'a> KeyCursor<'a> {
  /// Starts decoding from the beginning of `raw`.
  #[inline]
  pub fn new(raw: &'a [u8]) -> Self {
    Self { rem: raw }
  }

  /// Returns unconsumed bytes remaining in the cursor.
  #[inline]
  pub fn remaining(&self) -> &'a [u8] {
    self.rem
  }

  /// Returns `true` when all bytes have been consumed.
  #[inline]
  pub fn is_empty(&self) -> bool {
    self.rem.is_empty()
  }

  /// Verifies that no trailing bytes remain.
  #[inline]
  pub fn finish(self) -> Result<(), Error> {
    if self.rem.is_empty() {
      Ok(())
    } else {
      Err(Error::TrailingBytes)
    }
  }

  #[inline]
  fn take_array<const N: usize>(&mut self) -> Result<[u8; N], Error> {
    let (head, tail) = self.rem.split_first_chunk::<N>().ok_or(Error::Truncated)?;
    self.rem = tail;
    Ok(*head)
  }

  /// Decodes an ascending `bool`.
  #[inline]
  pub fn bool(&mut self) -> Result<bool, Error> {
    match self.take_array::<1>()?[0] {
      0 => Ok(false),
      1 => Ok(true),
      _ => Err(Error::InvalidBool),
    }
  }

  /// Decodes a descending `bool`.
  #[inline]
  pub fn bool_desc(&mut self) -> Result<bool, Error> {
    match !self.take_array::<1>()?[0] {
      0 => Ok(false),
      1 => Ok(true),
      _ => Err(Error::InvalidBool),
    }
  }

  /// Decodes an ascending `u8`.
  #[inline]
  pub fn u8(&mut self) -> Result<u8, Error> {
    Ok(decode_u8_arr(self.take_array()?))
  }

  /// Decodes a descending `u8`.
  #[inline]
  pub fn u8_desc(&mut self) -> Result<u8, Error> {
    Ok(decode_u8_desc_arr(self.take_array()?))
  }

  /// Decodes an ascending `u16`.
  #[inline]
  pub fn u16(&mut self) -> Result<u16, Error> {
    Ok(decode_u16_arr(self.take_array()?))
  }

  /// Decodes a descending `u16`.
  #[inline]
  pub fn u16_desc(&mut self) -> Result<u16, Error> {
    Ok(decode_u16_desc_arr(self.take_array()?))
  }

  /// Decodes an ascending `u32`.
  #[inline]
  pub fn u32(&mut self) -> Result<u32, Error> {
    Ok(decode_u32_arr(self.take_array()?))
  }

  /// Decodes a descending `u32`.
  #[inline]
  pub fn u32_desc(&mut self) -> Result<u32, Error> {
    Ok(decode_u32_desc_arr(self.take_array()?))
  }

  /// Decodes an ascending `u64`.
  #[inline]
  pub fn u64(&mut self) -> Result<u64, Error> {
    Ok(decode_u64_arr(self.take_array()?))
  }

  /// Decodes a descending `u64`.
  #[inline]
  pub fn u64_desc(&mut self) -> Result<u64, Error> {
    Ok(decode_u64_desc_arr(self.take_array()?))
  }

  /// Decodes an ascending `u128`.
  #[inline]
  pub fn u128(&mut self) -> Result<u128, Error> {
    Ok(decode_u128_arr(self.take_array()?))
  }

  /// Decodes a descending `u128`.
  #[inline]
  pub fn u128_desc(&mut self) -> Result<u128, Error> {
    Ok(decode_u128_desc_arr(self.take_array()?))
  }

  /// Decodes an ascending `i8`.
  #[inline]
  pub fn i8(&mut self) -> Result<i8, Error> {
    Ok(decode_i8_arr(self.take_array()?))
  }

  /// Decodes a descending `i8`.
  #[inline]
  pub fn i8_desc(&mut self) -> Result<i8, Error> {
    Ok(decode_i8_desc_arr(self.take_array()?))
  }

  /// Decodes an ascending `i16`.
  #[inline]
  pub fn i16(&mut self) -> Result<i16, Error> {
    Ok(decode_i16_arr(self.take_array()?))
  }

  /// Decodes a descending `i16`.
  #[inline]
  pub fn i16_desc(&mut self) -> Result<i16, Error> {
    Ok(decode_i16_desc_arr(self.take_array()?))
  }

  /// Decodes an ascending `i32`.
  #[inline]
  pub fn i32(&mut self) -> Result<i32, Error> {
    Ok(decode_i32_arr(self.take_array()?))
  }

  /// Decodes a descending `i32`.
  #[inline]
  pub fn i32_desc(&mut self) -> Result<i32, Error> {
    Ok(decode_i32_desc_arr(self.take_array()?))
  }

  /// Decodes an ascending `i64`.
  #[inline]
  pub fn i64(&mut self) -> Result<i64, Error> {
    Ok(decode_i64_arr(self.take_array()?))
  }

  /// Decodes a descending `i64`.
  #[inline]
  pub fn i64_desc(&mut self) -> Result<i64, Error> {
    Ok(decode_i64_desc_arr(self.take_array()?))
  }

  /// Decodes an ascending `i128`.
  #[inline]
  pub fn i128(&mut self) -> Result<i128, Error> {
    Ok(decode_i128_arr(self.take_array()?))
  }

  /// Decodes a descending `i128`.
  #[inline]
  pub fn i128_desc(&mut self) -> Result<i128, Error> {
    Ok(decode_i128_desc_arr(self.take_array()?))
  }

  /// Decodes an ascending `f32`.
  #[inline]
  pub fn f32(&mut self) -> Result<f32, Error> {
    Ok(decode_f32_arr(self.take_array()?))
  }

  /// Decodes a descending `f32`.
  #[inline]
  pub fn f32_desc(&mut self) -> Result<f32, Error> {
    Ok(decode_f32_desc_arr(self.take_array()?))
  }

  /// Decodes an ascending `f64`.
  #[inline]
  pub fn f64(&mut self) -> Result<f64, Error> {
    Ok(decode_f64_arr(self.take_array()?))
  }

  /// Decodes a descending `f64`.
  #[inline]
  pub fn f64_desc(&mut self) -> Result<f64, Error> {
    Ok(decode_f64_desc_arr(self.take_array()?))
  }

  /// Decodes an ascending terminated byte field.
  #[inline]
  pub fn bytes(&mut self) -> Result<Vec<u8>, Error> {
    let (val, consumed) = decode_bytes(self.rem)?;
    self.rem = &self.rem[consumed..];
    Ok(val)
  }

  /// Decodes an ascending terminated byte field, borrowing zero-copy when free of `0x00`.
  #[inline]
  pub fn bytes_cow(&mut self) -> Result<Cow<'a, [u8]>, Error> {
    let (val, consumed) = decode_bytes_cow(self.rem)?;
    self.rem = &self.rem[consumed..];
    Ok(val)
  }

  /// Decodes an ascending terminated byte field into a reusable buffer `out`.
  #[inline]
  pub fn bytes_into(&mut self, out: &mut Vec<u8>) -> Result<(), Error> {
    let consumed = decode_bytes_into(self.rem, out)?;
    self.rem = &self.rem[consumed..];
    Ok(())
  }

  /// Decodes a descending terminated byte field.
  #[inline]
  pub fn bytes_desc(&mut self) -> Result<Vec<u8>, Error> {
    let (val, consumed) = decode_bytes_desc(self.rem)?;
    self.rem = &self.rem[consumed..];
    Ok(val)
  }

  /// Decodes a descending terminated byte field into a reusable buffer `out`.
  #[inline]
  pub fn bytes_desc_into(&mut self, out: &mut Vec<u8>) -> Result<(), Error> {
    let consumed = decode_bytes_desc_into(self.rem, out)?;
    self.rem = &self.rem[consumed..];
    Ok(())
  }
}
