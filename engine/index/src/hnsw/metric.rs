//! Distance kernels and heap ordering for the HNSW graph.

use core::cmp::Ordering;

use crate::error::{Error, Result};

/// Distance kernel used by a vector index.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum VectorMetric {
  /// Squared Euclidean distance.
  L2,
  /// Cosine distance `1 - cos(a, b)`.
  Cosine,
  /// Negative inner product, sorted ascending.
  InnerProduct,
}

impl VectorMetric {
  /// Stable wire code of one metric.
  #[inline]
  pub(crate) const fn code(self) -> u8 {
    match self {
      Self::L2 => 0,
      Self::Cosine => 1,
      Self::InnerProduct => 2,
    }
  }

  /// Decodes a persisted metric code.
  pub(crate) const fn from_code(raw: u8) -> Option<Self> {
    match raw {
      0 => Some(Self::L2),
      1 => Some(Self::Cosine),
      2 => Some(Self::InnerProduct),
      _ => None,
    }
  }

  /// Distance between two already validated vectors.
  pub(crate) fn distance(self, left: &[f32], right: &[f32]) -> f64 {
    match self {
      Self::L2 => l2_squared_distance(left, right),
      Self::InnerProduct => -dot(left, right),
      Self::Cosine => {
        let denom = norm(left) * norm(right);
        if denom == 0.0 {
          // A zero vector has no direction; TiKV reports `NaN` here, which
          // the heap order maps to the worst distance instead of poisoning
          // every comparison.
          f64::NAN
        } else {
          1.0 - dot(left, right) / denom
        }
      }
    }
  }
}

/// Validates a vector before it enters the graph or a query.
pub(crate) fn validate_vector(vector: &[f32]) -> Result<()> {
  if vector.is_empty() {
    return Err(Error::InvalidVector);
  }
  if vector.iter().any(|value| !value.is_finite()) {
    return Err(Error::InvalidVector);
  }
  Ok(())
}

/// Squared Euclidean distance.
fn l2_squared_distance(left: &[f32], right: &[f32]) -> f64 {
  left
    .iter()
    .zip(right)
    .map(|(left, right)| {
      let diff = f64::from(*left) - f64::from(*right);
      diff * diff
    })
    .sum()
}

/// Dot product accumulated in `f64`.
fn dot(left: &[f32], right: &[f32]) -> f64 {
  left
    .iter()
    .zip(right)
    .map(|(left, right)| f64::from(*left) * f64::from(*right))
    .sum()
}

/// Euclidean norm.
fn norm(vector: &[f32]) -> f64 {
  dot(vector, vector).sqrt()
}

/// Ordering key that maps `NaN` to the worst (largest) distance.
#[inline]
pub(crate) fn ord_distance(dist: f64) -> f64 {
  if dist.is_nan() { f64::INFINITY } else { dist }
}

/// One heap entry ordered by distance, then identifier.
#[derive(Debug, Clone, Copy, PartialEq)]
pub(crate) struct Candidate {
  pub(crate) dist: f64,
  pub(crate) id: u64,
}

impl Eq for Candidate {}

impl Ord for Candidate {
  fn cmp(&self, other: &Self) -> Ordering {
    ord_distance(self.dist)
      .total_cmp(&ord_distance(other.dist))
      .then_with(|| self.id.cmp(&other.id))
  }
}

impl PartialOrd for Candidate {
  fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
    Some(self.cmp(other))
  }
}
