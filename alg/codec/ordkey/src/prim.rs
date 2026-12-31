//! Exact bijective order-preserving encodings for fixed-width primitives.

use crate::sink::KeySink;

#[inline]
pub fn encode_bool(val: bool, out: &mut impl KeySink) {
  out.push(u8::from(val));
}

#[inline]
pub fn encode_bool_desc(val: bool, out: &mut impl KeySink) {
  out.push(!u8::from(val));
}

#[inline]
fn f32_to_ord(val: f32) -> u32 {
  let bits = val.to_bits();
  let mask = ((bits as i32) >> 31) as u32 | (1u32 << 31);
  bits ^ mask
}

#[inline]
fn ord_to_f32(ord: u32) -> f32 {
  let mask = if (ord & (1u32 << 31)) != 0 {
    1u32 << 31
  } else {
    u32::MAX
  };
  f32::from_bits(ord ^ mask)
}

#[inline]
fn f64_to_ord(val: f64) -> u64 {
  let bits = val.to_bits();
  let mask = ((bits as i64) >> 63) as u64 | (1u64 << 63);
  bits ^ mask
}

#[inline]
fn ord_to_f64(ord: u64) -> f64 {
  let mask = if (ord & (1u64 << 63)) != 0 {
    1u64 << 63
  } else {
    u64::MAX
  };
  f64::from_bits(ord ^ mask)
}

macro_rules! impl_uint_codec {
  ($ty:ty, $enc:ident, $enc_desc:ident, $enc_arr:ident, $enc_desc_arr:ident, $dec:ident, $dec_desc:ident) => {
    /// Encodes an ascending fixed-width integer into a stack byte array.
    #[inline]
    pub const fn $enc_arr(val: $ty) -> [u8; core::mem::size_of::<$ty>()] {
      val.to_be_bytes()
    }

    /// Encodes a descending fixed-width integer into a stack byte array.
    #[inline]
    pub const fn $enc_desc_arr(val: $ty) -> [u8; core::mem::size_of::<$ty>()] {
      (!val).to_be_bytes()
    }

    #[inline]
    pub fn $enc(val: $ty, out: &mut impl KeySink) {
      out.extend_from_slice(&$enc_arr(val));
    }

    #[inline]
    pub fn $enc_desc(val: $ty, out: &mut impl KeySink) {
      out.extend_from_slice(&$enc_desc_arr(val));
    }

    /// Decodes an ascending fixed-width integer from a stack byte array.
    #[inline]
    pub const fn $dec(raw: [u8; core::mem::size_of::<$ty>()]) -> $ty {
      <$ty>::from_be_bytes(raw)
    }

    /// Decodes a descending fixed-width integer from a stack byte array.
    #[inline]
    pub const fn $dec_desc(raw: [u8; core::mem::size_of::<$ty>()]) -> $ty {
      !<$ty>::from_be_bytes(raw)
    }
  };
}

macro_rules! impl_sint_codec {
  ($ty:ty, $uty:ty, $enc:ident, $enc_desc:ident, $enc_arr:ident, $enc_desc_arr:ident, $dec:ident, $dec_desc:ident) => {
    /// Encodes an ascending signed integer into a stack byte array via sign-bit flip.
    #[inline]
    pub const fn $enc_arr(val: $ty) -> [u8; core::mem::size_of::<$ty>()] {
      let sign = (1 as $uty) << (<$ty>::BITS - 1);
      ((val as $uty) ^ sign).to_be_bytes()
    }

    /// Encodes a descending signed integer into a stack byte array.
    #[inline]
    pub const fn $enc_desc_arr(val: $ty) -> [u8; core::mem::size_of::<$ty>()] {
      let sign = (1 as $uty) << (<$ty>::BITS - 1);
      (!((val as $uty) ^ sign)).to_be_bytes()
    }

    #[inline]
    pub fn $enc(val: $ty, out: &mut impl KeySink) {
      out.extend_from_slice(&$enc_arr(val));
    }

    #[inline]
    pub fn $enc_desc(val: $ty, out: &mut impl KeySink) {
      out.extend_from_slice(&$enc_desc_arr(val));
    }

    /// Decodes an ascending signed integer from a stack byte array.
    #[inline]
    pub const fn $dec(raw: [u8; core::mem::size_of::<$ty>()]) -> $ty {
      let sign = (1 as $uty) << (<$ty>::BITS - 1);
      (<$uty>::from_be_bytes(raw) ^ sign) as $ty
    }

    /// Decodes a descending signed integer from a stack byte array.
    #[inline]
    pub const fn $dec_desc(raw: [u8; core::mem::size_of::<$ty>()]) -> $ty {
      let sign = (1 as $uty) << (<$ty>::BITS - 1);
      ((!<$uty>::from_be_bytes(raw)) ^ sign) as $ty
    }
  };
}

impl_uint_codec!(
  u8,
  encode_u8,
  encode_u8_desc,
  encode_u8_arr,
  encode_u8_desc_arr,
  decode_u8_arr,
  decode_u8_desc_arr
);
impl_uint_codec!(
  u16,
  encode_u16,
  encode_u16_desc,
  encode_u16_arr,
  encode_u16_desc_arr,
  decode_u16_arr,
  decode_u16_desc_arr
);
impl_uint_codec!(
  u32,
  encode_u32,
  encode_u32_desc,
  encode_u32_arr,
  encode_u32_desc_arr,
  decode_u32_arr,
  decode_u32_desc_arr
);
impl_uint_codec!(
  u64,
  encode_u64,
  encode_u64_desc,
  encode_u64_arr,
  encode_u64_desc_arr,
  decode_u64_arr,
  decode_u64_desc_arr
);
impl_uint_codec!(
  u128,
  encode_u128,
  encode_u128_desc,
  encode_u128_arr,
  encode_u128_desc_arr,
  decode_u128_arr,
  decode_u128_desc_arr
);

impl_sint_codec!(
  i8,
  u8,
  encode_i8,
  encode_i8_desc,
  encode_i8_arr,
  encode_i8_desc_arr,
  decode_i8_arr,
  decode_i8_desc_arr
);
impl_sint_codec!(
  i16,
  u16,
  encode_i16,
  encode_i16_desc,
  encode_i16_arr,
  encode_i16_desc_arr,
  decode_i16_arr,
  decode_i16_desc_arr
);
impl_sint_codec!(
  i32,
  u32,
  encode_i32,
  encode_i32_desc,
  encode_i32_arr,
  encode_i32_desc_arr,
  decode_i32_arr,
  decode_i32_desc_arr
);
impl_sint_codec!(
  i64,
  u64,
  encode_i64,
  encode_i64_desc,
  encode_i64_arr,
  encode_i64_desc_arr,
  decode_i64_arr,
  decode_i64_desc_arr
);
impl_sint_codec!(
  i128,
  u128,
  encode_i128,
  encode_i128_desc,
  encode_i128_arr,
  encode_i128_desc_arr,
  decode_i128_arr,
  decode_i128_desc_arr
);

/// Encodes an `f32` preserving IEEE-754 `totalOrder` into a 4-byte stack array.
#[inline]
pub fn encode_f32_arr(val: f32) -> [u8; 4] {
  f32_to_ord(val).to_be_bytes()
}

/// Encodes an `f32` reversing IEEE-754 `totalOrder` into a 4-byte stack array.
#[inline]
pub fn encode_f32_desc_arr(val: f32) -> [u8; 4] {
  (!f32_to_ord(val)).to_be_bytes()
}

/// Encodes an `f32` preserving IEEE-754 `totalOrder` (bijective over all 2^32 bit patterns).
#[inline]
pub fn encode_f32(val: f32, out: &mut impl KeySink) {
  out.extend_from_slice(&encode_f32_arr(val));
}

/// Encodes an `f32` reversing IEEE-754 `totalOrder`.
#[inline]
pub fn encode_f32_desc(val: f32, out: &mut impl KeySink) {
  out.extend_from_slice(&encode_f32_desc_arr(val));
}

/// Decodes an ascending IEEE-754 `totalOrder` `f32` from a 4-byte stack array.
#[inline]
pub fn decode_f32_arr(raw: [u8; 4]) -> f32 {
  ord_to_f32(u32::from_be_bytes(raw))
}

/// Decodes a descending IEEE-754 `totalOrder` `f32` from a 4-byte stack array.
#[inline]
pub fn decode_f32_desc_arr(raw: [u8; 4]) -> f32 {
  ord_to_f32(!u32::from_be_bytes(raw))
}

/// Encodes an `f64` preserving IEEE-754 `totalOrder` into an 8-byte stack array.
#[inline]
pub fn encode_f64_arr(val: f64) -> [u8; 8] {
  f64_to_ord(val).to_be_bytes()
}

/// Encodes an `f64` reversing IEEE-754 `totalOrder` into an 8-byte stack array.
#[inline]
pub fn encode_f64_desc_arr(val: f64) -> [u8; 8] {
  (!f64_to_ord(val)).to_be_bytes()
}

/// Encodes an `f64` preserving IEEE-754 `totalOrder` (bijective over all 2^64 bit patterns).
#[inline]
pub fn encode_f64(val: f64, out: &mut impl KeySink) {
  out.extend_from_slice(&encode_f64_arr(val));
}

/// Encodes an `f64` reversing IEEE-754 `totalOrder`.
#[inline]
pub fn encode_f64_desc(val: f64, out: &mut impl KeySink) {
  out.extend_from_slice(&encode_f64_desc_arr(val));
}

/// Decodes an ascending IEEE-754 `totalOrder` `f64` from an 8-byte stack array.
#[inline]
pub fn decode_f64_arr(raw: [u8; 8]) -> f64 {
  ord_to_f64(u64::from_be_bytes(raw))
}

/// Decodes a descending IEEE-754 `totalOrder` `f64` from an 8-byte stack array.
#[inline]
pub fn decode_f64_desc_arr(raw: [u8; 8]) -> f64 {
  ord_to_f64(!u64::from_be_bytes(raw))
}
