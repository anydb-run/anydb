//! Error types for `pg_output`.

use core::{result::Result as StdResult, str::Utf8Error};

use thiserror::Error;

/// Result alias using [`enum@Error`].
pub type Result<T> = StdResult<T, Error>;

/// Failure while decoding or encoding a `CopyBoth` frame or `pgoutput` message.
///
/// Every decoder validates lengths and counts before allocating or slicing, so
/// malformed input produces an error rather than a panic or an oversized
/// allocation.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Error)]
pub enum Error {
  /// The message ended before enough bytes arrived for a fixed-width field or slice.
  #[error("unexpected end of message: need {need} bytes, got {got}")]
  Eof {
    /// Minimum number of bytes required.
    need: usize,
    /// Number of bytes actually remaining.
    got: usize,
  },
  /// A message tag byte is not part of the protocol.
  #[error("unknown message tag {0:#04x}")]
  UnknownTag(u8),
  /// A C string lacks its NUL terminator.
  #[error("unterminated C string")]
  MissingNul,
  /// A text payload is not valid UTF-8.
  #[error("invalid UTF-8: {0}")]
  Utf8(#[from] Utf8Error),
  /// A string supplied for encoding contains an interior NUL byte.
  #[error("{0} contains a NUL byte")]
  EmbeddedNul(&'static str),
  /// A value or protocol version is invalid for the current operation.
  #[error("invalid {0}")]
  BadValue(&'static str),
  /// A numeric field is outside its valid protocol range.
  #[error("invalid {0} value {1}")]
  BadNumber(&'static str, i64),
  /// Unconsumed bytes remain after the last field of a message.
  #[error("{0} trailing bytes in message")]
  Trailing(usize),
  /// A payload or count exceeds the 32-bit wire integer range.
  #[error("message exceeds wire integer limit")]
  TooLarge,
  /// A declared length or count exceeds the configured protocol limit.
  #[error("{what} length {len} exceeds the limit")]
  LengthLimit {
    /// Field or count name.
    what: &'static str,
    /// Declared length or count.
    len: usize,
  },
}
