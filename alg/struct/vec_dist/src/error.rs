use core::{error, fmt};

/// Errors returned by vector distance and quantization operations.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Error {
  /// Left and right vectors have different dimensions.
  DimensionMismatch { left: usize, right: usize },
  /// Raw little-endian byte buffer length is not a multiple of 4.
  InvalidByteLength,
  /// Quantizer was initialized or called with an empty vector.
  EmptyVector,
}

impl fmt::Display for Error {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    match self {
      Self::DimensionMismatch { left, right } => {
        write!(f, "vector dimension mismatch: {left} vs {right}")
      }
      Self::InvalidByteLength => f.write_str("raw f32 byte length is not a multiple of 4"),
      Self::EmptyVector => f.write_str("vector must not be empty"),
    }
  }
}

impl error::Error for Error {}
