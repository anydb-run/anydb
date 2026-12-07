//! Dense vector validation and exact distance kernels for `FT.SEARCH` KNN.
//!
//! Every entry point rejects `NaN` and infinite elements, and every distance
//! call requires matching dimensions, mirroring the wire contract of
//! `VectorFloat32` without pulling a second dependency into this crate.

use crate::error::{Error, Result};

/// Vector similarity metric declared by `DISTANCE_METRIC`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum VectorMetric {
  /// Cosine distance `1 - cos(a, b)`.
  #[default]
  Cosine,
  /// Euclidean distance.
  L2,
  /// Inner-product distance `1 - dot(a, b)`; larger dots rank first.
  Ip,
}

impl VectorMetric {
  /// Parses one `DISTANCE_METRIC` argument.
  pub fn from_name(raw: &str) -> Option<Self> {
    if raw.eq_ignore_ascii_case("COSINE") {
      Some(Self::Cosine)
    } else if raw.eq_ignore_ascii_case("L2") {
      Some(Self::L2)
    } else if raw.eq_ignore_ascii_case("IP") {
      Some(Self::Ip)
    } else {
      None
    }
  }

  /// Stable lowercase name.
  #[must_use]
  pub const fn name(self) -> &'static str {
    match self {
      Self::Cosine => "COSINE",
      Self::L2 => "L2",
      Self::Ip => "IP",
    }
  }
}

/// Vector index algorithm declared after the `VECTOR` type.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum VectorAlgo {
  /// Exact flat scan.
  #[default]
  Flat,
  /// Graph candidate scan; searched exactly over the filtered candidates here.
  Hnsw,
}

impl VectorAlgo {
  /// Parses one `VECTOR` algorithm token.
  pub fn from_name(raw: &str) -> Option<Self> {
    if raw.eq_ignore_ascii_case("FLAT") {
      Some(Self::Flat)
    } else if raw.eq_ignore_ascii_case("HNSW") {
      Some(Self::Hnsw)
    } else {
      None
    }
  }

  /// Stable uppercase name.
  #[must_use]
  pub const fn name(self) -> &'static str {
    match self {
      Self::Flat => "FLAT",
      Self::Hnsw => "HNSW",
    }
  }
}

/// Validates cardinality and finiteness of one document vector.
pub fn validate_vector(value: &[f32], dim: usize) -> Result<()> {
  if value.len() != dim {
    return Err(Error::VectorDim {
      expected: dim,
      got: value.len(),
    });
  }
  for (index, element) in value.iter().enumerate() {
    if !element.is_finite() {
      return Err(Error::VectorNotFinite(index));
    }
  }
  Ok(())
}

/// Distance between two equally dimensioned vectors.
///
/// Callers validate both sides first, so the kernel only performs arithmetic.
#[must_use]
pub fn distance(metric: VectorMetric, left: &[f32], right: &[f32]) -> f64 {
  match metric {
    VectorMetric::Cosine => {
      let mut dot = 0.0_f64;
      let mut left_norm = 0.0_f64;
      let mut right_norm = 0.0_f64;
      for (left, right) in left.iter().zip(right) {
        let left = f64::from(*left);
        let right = f64::from(*right);
        dot += left * right;
        left_norm += left * left;
        right_norm += right * right;
      }
      let denom = (left_norm * right_norm).sqrt();
      if denom == 0.0 {
        1.0
      } else {
        1.0 - (dot / denom).clamp(-1.0, 1.0)
      }
    }
    VectorMetric::L2 => {
      let mut square = 0.0_f64;
      for (left, right) in left.iter().zip(right) {
        let diff = f64::from(*left) - f64::from(*right);
        square += diff * diff;
      }
      square.sqrt()
    }
    VectorMetric::Ip => {
      let mut dot = 0.0_f64;
      for (left, right) in left.iter().zip(right) {
        dot += f64::from(*left) * f64::from(*right);
      }
      1.0 - dot
    }
  }
}

/// Decodes a little-endian `f32` blob and enforces the declared dimension.
pub fn decode_vector(raw: &[u8], dim: usize) -> Result<Vec<f32>> {
  if !raw.len().is_multiple_of(4) {
    return Err(Error::InvalidParam(Box::from("vector blob length")));
  }
  let got = raw.len() / 4;
  if got != dim {
    return Err(Error::VectorDim { expected: dim, got });
  }
  let mut value_li = Vec::with_capacity(dim);
  let (chunk_li, _) = raw.as_chunks::<4>();
  for chunk in chunk_li {
    value_li.push(f32::from_le_bytes(*chunk));
  }
  validate_vector(&value_li, dim)?;
  Ok(value_li)
}

/// Decodes a comma or whitespace separated decimal vector.
pub fn parse_vector_text(raw: &str, dim: usize) -> Result<Vec<f32>> {
  let mut value_li = Vec::with_capacity(dim);
  for part in raw.split([',', ' ', '\t', '\n']) {
    let part = part.trim();
    if part.is_empty() {
      continue;
    }
    let Ok(value) = part.parse::<f32>() else {
      return Err(Error::InvalidParam(Box::from("vector text")));
    };
    value_li.push(value);
  }
  validate_vector(&value_li, dim)?;
  Ok(value_li)
}

/// Encodes one validated vector as its little-endian row payload.
#[must_use]
pub fn encode_vector(value: &[f32]) -> Vec<u8> {
  let mut out = Vec::with_capacity(value.len() * 4);
  for element in value {
    out.extend_from_slice(&element.to_le_bytes());
  }
  out
}
