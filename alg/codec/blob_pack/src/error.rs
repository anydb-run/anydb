use core::{error, fmt};

/// Errors returned while building, parsing, or verifying a pack volume.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Error {
  /// Alignment shift is outside the supported range (`6..=16`, i.e. 64B..=64KiB).
  InvalidAlignment,
  /// Two entries in the same pack share an identical `blob_id`.
  DuplicateBlobId,
  /// Refused to build a pack with zero entries.
  EmptyPack,
  /// Input buffer is shorter than required by the header, index, or trailer.
  Truncated,
  /// Trailer magic bytes or reserved fields do not match the canonical format.
  InvalidFormat,
  /// Trailer format version is unsupported by this reader.
  UnsupportedVersion,
  /// CRC32C verification failed on a needle, index section, or trailer.
  ChecksumMismatch,
  /// Needle header `blob_id` or `raw_len` does not match the expected entry.
  BlobIdMismatch,
  /// Internal index counts, offsets, or embedded codec layout are inconsistent.
  InvalidLayout,
  /// Needle count or byte length exceeded the 32-bit/64-bit format boundary.
  LimitExceeded,
}

impl fmt::Display for Error {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    let msg = match self {
      Self::InvalidAlignment => "invalid pack alignment shift",
      Self::DuplicateBlobId => "duplicate blob_id in pack volume",
      Self::EmptyPack => "cannot build an empty pack volume",
      Self::Truncated => "pack buffer is truncated",
      Self::InvalidFormat => "invalid pack volume format or magic",
      Self::UnsupportedVersion => "unsupported pack volume version",
      Self::ChecksumMismatch => "crc32c checksum mismatch",
      Self::BlobIdMismatch => "needle header does not match requested blob_id",
      Self::InvalidLayout => "invalid pack index layout",
      Self::LimitExceeded => "pack volume limit exceeded",
    };
    f.write_str(msg)
  }
}

impl error::Error for Error {}
