//! Shared-memory ring and seqlock slab error definitions.

#[cfg(feature = "std")]
use std::io;

use hio_trait::{ErrorKind, IoError};
use thiserror::Error as ThisError;

/// Failure returned by shared-memory ring and slab initialization or attachment.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, ThisError)]
pub enum ShmError {
  /// Header magic constant did not match the expected structure.
  #[error("invalid shared memory magic")]
  BadMagic,
  /// Wire format version is unsupported by this binary.
  #[error("shared memory version mismatch")]
  VersionMismatch,
  /// Ring header describes a different queue flavor (e.g. SPSC vs MPSC).
  #[error("shared memory ring kind mismatch")]
  KindMismatch,
  /// Element size, alignment or capacity fingerprint mismatched.
  #[error("shared memory layout fingerprint mismatch")]
  LayoutMismatch,
  /// Handle names a slot whose generation or live state no longer matches.
  #[error("shared memory handle is stale")]
  HandleStale,
  /// Shared region base pointer failed the 128-byte cache-line alignment check.
  #[error("shared memory region is not 128-byte aligned")]
  Unaligned,
  /// Provided shared region byte slice is smaller than `required_bytes`.
  #[error("shared memory buffer smaller than required layout")]
  BufferTooSmall,
  /// Requested capacity is zero or overflows layout arithmetic.
  #[error("invalid shared memory capacity")]
  InvalidCap,
  /// All slots in the pre-mapped shared slab are occupied or retired.
  #[error("shared memory slab is full")]
  SlabFull,
}

impl From<ShmError> for IoError {
  #[inline]
  fn from(err: ShmError) -> Self {
    let kind = match err {
      ShmError::SlabFull => ErrorKind::OutOfMemory,
      ShmError::BadMagic
      | ShmError::VersionMismatch
      | ShmError::KindMismatch
      | ShmError::LayoutMismatch => ErrorKind::InvalidData,
      ShmError::Unaligned
      | ShmError::BufferTooSmall
      | ShmError::InvalidCap
      | ShmError::HandleStale => ErrorKind::InvalidInput,
    };
    Self::new(kind)
  }
}

#[cfg(feature = "std")]
impl From<ShmError> for io::Error {
  #[inline]
  fn from(err: ShmError) -> Self {
    let kind = match err {
      ShmError::SlabFull => io::ErrorKind::StorageFull,
      ShmError::BadMagic
      | ShmError::VersionMismatch
      | ShmError::KindMismatch
      | ShmError::LayoutMismatch => io::ErrorKind::InvalidData,
      ShmError::Unaligned
      | ShmError::BufferTooSmall
      | ShmError::InvalidCap
      | ShmError::HandleStale => io::ErrorKind::InvalidInput,
    };
    Self::new(kind, err)
  }
}
