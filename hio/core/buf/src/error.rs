//! Buffer construction and slicing errors.

#[cfg(feature = "std")]
use std::io::{Error, ErrorKind};

use hio_trait::{ErrorKind as TraitErrorKind, IoError};
use thiserror::Error as ThisError;

/// Failure of a buffer allocation or of a slice range check.
#[derive(Debug, Clone, Copy, PartialEq, Eq, ThisError)]
pub enum BufError {
  /// Requested capacity cannot be represented by the allocator or by `u32`.
  #[error("buffer capacity overflow: {cap}")]
  CapOverflow {
    /// Rejected capacity.
    cap: usize,
  },
  /// Requested alignment is not a power of two or is smaller than the minimum direct-I/O alignment.
  #[error("invalid buffer alignment {align} (must be power of two >= {min_align})")]
  InvalidAlign {
    /// Rejected alignment.
    align: usize,
    /// Minimum required alignment on this host.
    min_align: usize,
  },
  /// Slice span lies outside the addressable range of the buffer.
  #[error("slice range {start}..{end} exceeds limit {limit}")]
  SliceOutOfBound {
    /// First byte of the rejected span.
    start: usize,
    /// End of the rejected span.
    end: usize,
    /// Largest accepted offset.
    limit: usize,
  },
  /// Adding a byte delta to a 64-bit offset overflows.
  #[error("offset {off} plus {delta} overflows u64")]
  OffsetOverflow {
    /// Base offset.
    off: u64,
    /// Byte delta added to `off`.
    delta: usize,
  },
}

#[cfg(feature = "std")]
impl From<BufError> for Error {
  #[inline]
  fn from(err: BufError) -> Self {
    Error::new(ErrorKind::InvalidInput, err)
  }
}

impl From<BufError> for IoError {
  #[inline]
  fn from(_err: BufError) -> Self {
    IoError::new(TraitErrorKind::InvalidInput)
  }
}
