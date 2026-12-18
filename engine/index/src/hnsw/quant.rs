//! Quantization codecs co-located with the HNSW node rows.
//!
//! Every node row carries a compressed copy of its vector so a search can
//! filter candidates from the row it already fetched, and only pay a
//! full-precision read for the final rerank. The codec byte travels with the
//! payload, so an index may evolve from `F32` to `F16`, `SQ8` or `BQ` without
//! rewriting the immutable configuration.

use crate::{
  error::{Error, Result},
  hnsw::metric::validate_vector,
};

/// Quantization codec of one node-row vector payload.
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

  /// Expands a persisted payload back into `f32` elements.
  pub(crate) fn dequantize(self, data: &[u8], dim: usize) -> Result<Vec<f32>> {
    match self {
      Self::F32 => {
        if data.len() != dim * 4 {
          return Err(Error::CorruptEntry("f32 quant width"));
        }
        Ok(
          data
            .as_chunks::<4>()
            .0
            .iter()
            .map(|chunk| f32::from_le_bytes(*chunk))
            .collect(),
        )
      }
      Self::F16 => {
        if data.len() != dim * 2 {
          return Err(Error::CorruptEntry("f16 quant width"));
        }
        Ok(
          data
            .as_chunks::<2>()
            .0
            .iter()
            .map(|chunk| f16_to_f32(u16::from_le_bytes(*chunk)))
            .collect(),
        )
      }
      Self::Sq8 => {
        if data.len() != dim + 4 {
          return Err(Error::CorruptEntry("sq8 quant width"));
        }
        let scale = scale_at(data)?;
        Ok(
          data[4..]
            .iter()
            .map(|code| f32::from(*code as i8) * scale)
            .collect(),
        )
      }
      Self::Bq => {
        if data.len() != dim.div_ceil(8) + 4 {
          return Err(Error::CorruptEntry("bq quant width"));
        }
        let scale = scale_at(data)?;
        Ok(
          (0..dim)
            .map(|index| {
              let code = data[4 + index / 8];
              let sign = if code & (1 << (index % 8)) == 0 {
                1.0
              } else {
                -1.0
              };
              sign * scale
            })
            .collect(),
        )
      }
    }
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
/// below `f32::MIN_POSITIVE * 127.0`. A persisted zero scale is rejected
/// forever by [`scale_at`], so the write side clamps instead of storing a
/// payload every later read would call corrupt.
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

/// Reads the leading `f32` scale of an `SQ8` or `BQ` payload.
fn scale_at(data: &[u8]) -> Result<f32> {
  data
    .get(..4)
    .and_then(|chunk| <[u8; 4]>::try_from(chunk).ok())
    .map(f32::from_le_bytes)
    .filter(|scale| scale.is_finite() && *scale > 0.0)
    .ok_or(Error::CorruptEntry("quant scale"))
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

/// Converts one IEEE 754 binary16 back to `f32`.
fn f16_to_f32(bits: u16) -> f32 {
  let sign = (u32::from(bits) & 0x8000) << 16;
  let exponent = (bits >> 10) & 0x1F;
  let mantissa = u32::from(bits & 0x03FF);
  let raw = match exponent {
    0 => {
      if mantissa == 0 {
        sign
      } else {
        let value = (mantissa as f32) / 16_777_216.0;
        return if sign == 0 { value } else { -value };
      }
    }
    0x1F => sign | 0x7F80_0000 | (mantissa << 13),
    _ => sign | ((u32::from(exponent) + 127 - 15) << 23) | (mantissa << 13),
  };
  f32::from_bits(raw)
}
