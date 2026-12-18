//! Vector quantization codecs used by the HNSW write path.
//!
//! Adjacency rows store only the neighbor list; the immutable configuration
//! still records the default codec code for compatibility.

use crate::{error::Result, hnsw::metric::validate_vector};

/// Quantization codec of one vector payload.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum QuantKind {
  /// Raw little-endian `f32` elements.
  #[default]
  F32,
  /// IEEE 754 binary16 elements.
  F16,
  /// Symmetric signed 8-bit codes with one `f32` scale.
  Sq8,
  /// One sign bit per element with one `f32` scale.
  Bq,
}

impl QuantKind {
  /// Stable wire code of one codec.
  #[inline]
  pub(crate) const fn code(self) -> u8 {
    match self {
      Self::F32 => 0,
      Self::F16 => 1,
      Self::Sq8 => 2,
      Self::Bq => 3,
    }
  }

  /// Decodes a persisted codec code.
  #[inline]
  pub(crate) const fn from_code(raw: u8) -> Option<Self> {
    match raw {
      0 => Some(Self::F32),
      1 => Some(Self::F16),
      2 => Some(Self::Sq8),
      3 => Some(Self::Bq),
      _ => None,
    }
  }

  /// Compresses one validated vector.
  pub(crate) fn quantize(self, value: &[f32]) -> Result<QuantVector> {
    validate_vector(value)?;
    let data = match self {
      Self::F32 => value
        .iter()
        .flat_map(|item| item.to_le_bytes())
        .collect::<Vec<_>>(),
      Self::F16 => value
        .iter()
        .flat_map(|item| f32_to_f16(*item).to_le_bytes())
        .collect(),
      Self::Sq8 => {
        let scale = scale_of(value);
        let mut out = Vec::with_capacity(4 + value.len());
        out.extend_from_slice(&scale.to_le_bytes());
        for item in value {
          let code = (item / scale).round().clamp(-127.0, 127.0) as i8;
          out.push(code as u8);
        }
        out
      }
      Self::Bq => {
        let scale = scale_of(value);
        let mut out = Vec::with_capacity(4 + value.len().div_ceil(8));
        out.extend_from_slice(&scale.to_le_bytes());
        let mut byte = 0_u8;
        for (index, item) in value.iter().enumerate() {
          if *item < 0.0 {
            byte |= 1 << (index % 8);
          }
          if index % 8 == 7 {
            out.push(byte);
            byte = 0;
          }
        }
        if !value.len().is_multiple_of(8) {
          out.push(byte);
        }
        out
      }
    };
    Ok(QuantVector {
      kind: self,
      dim: value.len(),
      data,
    })
  }
}

/// One compressed vector bound to its codec.
#[derive(Debug, Clone, PartialEq)]
pub struct QuantVector {
  /// Codec that produced `data`.
  pub kind: QuantKind,
  /// Element count of the source vector.
  pub dim: usize,
  /// Codec payload.
  pub data: Vec<u8>,
}

/// Lower bound of one symmetric quantization scale.
///
/// `max / 127.0` underflows to zero for a vector whose largest magnitude is
/// below `f32::MIN_POSITIVE * 127.0`, so the write side clamps instead of
/// storing a zero scale.
const MIN_QUANT_SCALE: f32 = f32::MIN_POSITIVE;

/// Symmetric positive scale that keeps every element inside the codec range.
fn scale_of(value: &[f32]) -> f32 {
  let max = value.iter().fold(0.0_f32, |acc, item| acc.max(item.abs()));
  if max == 0.0 {
    1.0
  } else {
    (max / 127.0).max(MIN_QUANT_SCALE)
  }
}

/// Converts one `f32` to IEEE 754 binary16 with round-to-nearest-even.
fn f32_to_f16(value: f32) -> u16 {
  let bits = value.to_bits();
  let sign = ((bits >> 16) & 0x8000) as u16;
  let exponent = ((bits >> 23) & 0xFF) as i32;
  let mantissa = bits & 0x7F_FFFF;
  if exponent == 0xFF {
    return sign | 0x7C00 | if mantissa != 0 { 0x0200 } else { 0 };
  }
  let exp = exponent - 127 + 15;
  if exp >= 0x1F {
    return sign | 0x7C00;
  }
  if exp <= 0 {
    // Subnormal range: `half = m * 2^(exponent - 126)`.
    let shift = (126 - exponent) as u32;
    if shift > 24 {
      return sign;
    }
    let full = mantissa | 0x80_0000;
    let mut half = (full >> shift) as u16;
    let rem = full & ((1_u32 << shift) - 1);
    let halfway = 1_u32 << (shift - 1);
    if rem > halfway || (rem == halfway && !half.is_multiple_of(2)) {
      half += 1;
    }
    return sign | half;
  }
  let mut half = ((exp as u32) << 10) as u16 | ((mantissa >> 13) as u16);
  let rem = mantissa & 0x1FFF;
  if rem > 0x1000 || (rem == 0x1000 && !half.is_multiple_of(2)) {
    half = half.wrapping_add(1);
  }
  sign | half
}
