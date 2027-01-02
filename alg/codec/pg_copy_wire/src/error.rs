//! Error types for `pg_copy_wire`.

use core::result;

use thiserror::Error;

/// Result alias using [`enum@Error`].
pub type Result<T> = result::Result<T, Error>;

/// Errors returned while decoding or encoding PostgreSQL `COPY` wire streams.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Error)]
#[non_exhaustive]
pub enum Error {
  /// Binary `COPY` stream header signature is invalid or not yet read.
  #[error("invalid binary COPY header")]
  InvalidHeader,
  /// Binary `COPY` header carries unrecognized critical flag bits.
  #[error("unrecognized critical flags in binary COPY header: {0:#010x}")]
  UnsupportedCriticalFlags(u32),
  /// Binary `COPY` header extension length overflows `usize`.
  #[error("binary COPY header extension overflow")]
  HeaderExtensionOverflow,
  /// Negative binary `COPY` row column count other than `-1` (`trailer`).
  #[error("negative binary COPY row column count: {0}")]
  NegativeColumnCount(i16),
  /// Binary `COPY` row column count does not match the caller expectation.
  #[error("binary COPY row column count mismatch: expected {expected}, got {actual}")]
  ColumnCountMismatch {
    /// Expected column count.
    expected: usize,
    /// Actual column count decoded from the wire row.
    actual: usize,
  },
  /// Negative binary `COPY` field length other than `-1` (`NULL`).
  #[error("negative binary COPY field length: {0}")]
  NegativeFieldLength(i32),
  /// Binary `COPY` field length overflows `usize`.
  #[error("binary COPY field length overflow")]
  FieldLengthOverflow,
  /// Binary `COPY` row column count exceeds `i16::MAX`.
  #[error("binary COPY column count exceeds i16::MAX: {0}")]
  TooManyColumns(usize),
  /// Binary `COPY` payload or extension length exceeds the wire limit.
  #[error("binary COPY length exceeds wire limit: {0}")]
  LengthOverflow(usize),
  /// Quoted CSV field is still open at end of input.
  #[error("unterminated CSV quoted field")]
  UnterminatedQuote,
  /// Unexpected bytes follow a closing CSV quote before delimiter or newline.
  #[error("CSV field has data after the closing quote")]
  DataAfterClosingQuote,
  /// Quote character appeared inside an unquoted CSV field.
  #[error("unexpected quote character in unquoted CSV field")]
  UnescapedQuote,
  /// Invalid or out-of-range backslash escape in text COPY stream.
  #[error("invalid text COPY escape sequence")]
  InvalidEscape,
}
