//! Error types for SST block, filter, WAL, and Manifest encoding/decoding.

use core::mem::size_of;

use thiserror::Error;

/// Compact format error (`<= 96` bytes).
#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum FormatErr {
  /// Header or footer magic bytes did not match the expected format tag.
  #[error("invalid format magic")]
  BadMagic,
  /// Format version is not supported by this decoder.
  #[error("unsupported format version {0}")]
  UnsupportedVer(u16),
  /// Compression codec tag is not supported by this decoder.
  #[error("unsupported compression codec {0}")]
  UnsupportedCodec(u8),
  /// Payload or metadata length exceeded the configured limit.
  #[error("payload length {len} exceeds limit {limit}")]
  PayloadTooLarge {
    /// Declared or actual byte/item count.
    len: usize,
    /// Maximum allowed byte/item count.
    limit: usize,
  },
  /// Checksum verification failed.
  #[error("checksum mismatch: expected {expected:#x}, actual {actual:#x}")]
  CorruptCrc {
    /// Stored checksum.
    expected: u32,
    /// Recomputed checksum.
    actual: u32,
  },
  /// Payload ended before the declared length.
  #[error("truncated format payload")]
  Truncated,
  /// Structural validation failed while parsing a block, filter, or SST.
  #[error("invalid block: {0}")]
  InvalidBlock(Box<str>),
  /// Unknown WAL operation or a tombstone carrying a value.
  #[error("invalid WAL operation")]
  InvalidWalOp,
  /// A WAL column exceeds the decoder's flattened length limit.
  #[error("WAL batch exceeds the replay limit")]
  WalTooLarge,
  /// Underlying `icode` encoding or decoding error.
  #[error("codec error: {0}")]
  Codec(Box<str>),
}

const _: () = assert!(size_of::<FormatErr>() <= 96);

/// Convenience result alias for format operations.
pub type FormatResult<T> = Result<T, FormatErr>;
