//! Error types for `chunk_aead`.

use core::mem::size_of;

use thiserror::Error;

/// Errors returned by chunked AEAD sealing, opening, framing, and key wrapping.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Error)]
#[non_exhaustive]
pub enum Error {
  /// Unsupported AEAD algorithm identifier tag.
  #[error("unknown AEAD algorithm tag: {0}")]
  UnknownAlgorithm(u8),
  /// Chunk plaintext size or coalescer window is zero or exceeds configured bounds.
  #[error("invalid chunk or coalescer size")]
  InvalidChunkSize,
  /// Container magic, reserved flags, or header layout is invalid.
  #[error("invalid container header")]
  InvalidHeader,
  /// Trailer magic, bounds, or header/trailer count does not match.
  #[error("invalid container trailer")]
  InvalidTrailer,
  /// Index length, part ordering, physical span bounds, or CRC32C verification failed.
  #[error("corrupt multipart index")]
  CorruptIndex,
  /// Part count exceeded the caller-supplied maximum limit.
  #[error("part count {count} exceeds limit {max_parts}")]
  TooManyParts {
    /// Part count decoded from the container.
    count: u32,
    /// Caller-configured maximum part limit.
    max_parts: u32,
  },
  /// Input buffer ended before the expected frame boundary.
  #[error("truncated input buffer")]
  Truncated,
  /// Frame payload length does not match expected container length.
  #[error("corrupt or mismatched frame length")]
  CorruptFrame,
  /// Plaintext byte count fed to the stream coalescer does not match `expected_plain_len`.
  #[error("plaintext length mismatch against declared container header")]
  PlainLenMismatch,
  /// Requested plaintext byte range is empty, inverted, or out of bounds.
  #[error("invalid plaintext byte range")]
  InvalidRange,
  /// Arithmetic overflow while computing container offsets or sizes.
  #[error("container size arithmetic overflow")]
  ArithmeticOverflow,
  /// Underlying AEAD authentication or decryption failed.
  #[error("AEAD authentication or decryption failed")]
  AuthFailed,
  /// Underlying AEAD key or sealing operation failed.
  #[error("AEAD cryptographic operation failed")]
  CryptoFailed,
  /// Cryptographic random number generator failed.
  #[error("CSPRNG failure")]
  RngFailed,
  /// Pending input buffer must be drained before pushing another chunk or finishing.
  #[error("pending input buffer is not drained")]
  PendingInputNotDrained,
  /// Coalescer already finished and cannot accept more input.
  #[error("coalescer already finished")]
  AlreadyFinished,
  /// Requested master key version is unknown to the key wrapper.
  #[error("unknown master key version: {0}")]
  UnknownKeyVersion(u32),
  /// Duplicate master key version registered in the local wrapper.
  #[error("duplicate master key version: {0}")]
  DuplicateKeyVersion(u32),
  /// Attempted to retire the currently active master key version.
  #[error("cannot retire active master key version: {0}")]
  ActiveKeyVersion(u32),
  /// Wrapped DEK payload or envelope header is malformed.
  #[error("invalid envelope header or wrapped DEK")]
  InvalidEnvelope,
  /// Identifier tag length exceeds `u16::MAX`.
  #[error("container tag exceeds u16 length")]
  TagTooLong,
}

const _: () = assert!(size_of::<Error>() <= 24);
