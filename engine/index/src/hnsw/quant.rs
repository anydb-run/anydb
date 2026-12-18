//! Persisted vector codec tag of one HNSW index configuration.
//!
//! The immutable configuration row records one codec tag shared by every
//! reader of the index; the tag itself is the only remaining use.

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
}
