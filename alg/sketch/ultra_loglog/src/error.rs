use core::{error, fmt};

/// Errors returned when constructing, merging, or decoding an UltraLogLog sketch.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Error {
  /// Precision parameter `p` is outside the supported range `4..=20`.
  InvalidPrecision,
  /// Two sketches have different precision parameters and cannot be merged directly.
  PrecisionMismatch,
  /// Serialized buffer has an invalid header, version, reserved bytes, length, or register byte.
  InvalidBytes,
}

impl fmt::Display for Error {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    let msg = match self {
      Self::InvalidPrecision => "precision must be in 4..=20",
      Self::PrecisionMismatch => "cannot merge sketches with different precisions",
      Self::InvalidBytes => "invalid serialized UltraLogLog bytes",
    };
    f.write_str(msg)
  }
}

impl error::Error for Error {}
