//! Structured error types for core type and codec contracts.

use core::mem::size_of;

use thiserror::Error;

/// Structured type/codec error kept within `<= 24` bytes for hot return paths.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
#[non_exhaustive]
pub enum TypeErr {
  /// Identifier failed a domain constraint (for example zero for a non-zero id).
  #[error("invalid identifier: {0}")]
  InvalidId(&'static str),
  /// Dense `SqlType` discriminant did not match any known type.
  #[error("invalid sql type id: {0}")]
  InvalidTypeId(u32),
  /// Encoded datum or value tag is unrecognized.
  #[error("invalid tag: {0}")]
  InvalidTag(u8),
  /// Value payload failed validation (for example network prefix length).
  #[error("invalid value: {0}")]
  InvalidValue(&'static str),
  /// A character value exceeds its declared width.
  #[error("value too long for type character varying({0})")]
  StringTooLong(i32),
  /// Text span is not valid UTF-8.
  #[error("invalid utf-8 sequence")]
  InvalidUtf8,
  /// Byte or element slice length is invalid for the target value.
  #[error("invalid length: {0}")]
  InvalidLen(usize),
  /// Input buffer ended before a complete value could be decoded.
  #[error("unexpected end of input")]
  Truncated,
  /// Offset or length exceeded `u32::MAX` or arithmetic overflowed.
  #[error("integer overflow")]
  Overflow,
  /// Value type did not match the expected dense `SqlType` id.
  #[error("type mismatch: expected {expected}, actual {actual}")]
  TypeMismatch {
    /// Expected dense `SqlType::type_id`.
    expected: u32,
    /// Actual dense `SqlType::type_id`.
    actual: u32,
  },
  /// Requested column or buffer was not found in the schema.
  #[error("column not found: {0}")]
  ColumnNotFound(u32),
  /// Feature or encoding mode is unsupported by the implementation.
  #[error("unsupported: {0}")]
  Unsupported(&'static str),
  /// Implementation-specific codec error message.
  #[error("codec error: {0}")]
  Codec(Box<str>),
}

/// Convenience result alias for `anydb_spi_type` operations.
pub type TypeResult<T> = Result<T, TypeErr>;

const _: () = assert!(size_of::<TypeErr>() <= 24);
