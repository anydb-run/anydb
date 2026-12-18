//! Structured codec errors and their mapping onto the shared engine error.

use core::result;

use thiserror::Error;

/// Result alias carrying [`enum@Error`].
pub type Result<T> = result::Result<T, Error>;

/// A violation of a TiKV wire format or a vector kernel contract.
#[derive(Debug, Error)]
pub enum Error {
  /// The input ended before the announced field was complete.
  #[error("unexpected end of input while decoding {0}")]
  UnexpectedEof(&'static str),

  /// A datum tag is not part of the TiKV comparable datum format.
  #[error("invalid datum tag {0:#04x}")]
  InvalidTag(u8),

  /// A length field does not fit the remaining input.
  #[error("invalid {kind} length {actual}")]
  InvalidLength {
    /// Field being decoded.
    kind: &'static str,
    /// Declared or remaining length.
    actual: usize,
  },

  /// Row column identifiers start at one; zero is reserved.
  #[error("row column id {0} must be at least 1")]
  InvalidColumnId(i64),

  /// A small row carries a column id above 255 or a big row above `u32::MAX`.
  #[error("row column id {0} exceeds the {1}-bit row format")]
  ColumnIdTooLarge(i64, u8),

  /// Row column identifiers must be unique and strictly ascending.
  #[error("row column ids are not strictly ascending at {0}")]
  ColumnOrder(i64),

  /// The first byte of a row payload is not the v2 version marker.
  #[error("row version {0:#04x} is not the v2 marker {1:#04x}")]
  RowVersion(u8, u8),

  /// A row payload sets flag bits this version does not define.
  #[error("unknown row flag bits {0:#04x}")]
  RowFlag(u8),

  /// A checksum trailer is neither five nor nine bytes long.
  #[error("row checksum trailer length {0} is invalid")]
  ChecksumLength(usize),

  /// The checksum header version is outside the supported three-bit range.
  #[error("row checksum header {0:#04x} is invalid")]
  ChecksumHeader(u8),

  /// The stored checksum differs from the checksum of the canonical column values.
  #[error("row checksum mismatch: stored {stored:#010x}, computed {computed:#010x}")]
  ChecksumMismatch {
    /// Checksum trailer value.
    stored: u32,
    /// Recomputed value.
    computed: u32,
  },

  /// A varint does not terminate or overflows its 64-bit container.
  #[error("invalid varint")]
  VarInt,

  /// A compact decimal header or payload is malformed.
  #[error("invalid decimal payload")]
  Decimal,

  /// A packed calendar value is outside the Gregorian domain.
  #[error("invalid temporal value: {0}")]
  Temporal(&'static str),

  /// A binary JSON payload is malformed.
  #[error("invalid json payload")]
  Json,

  /// The memcomparable byte encoding has an invalid padding marker.
  #[error("invalid memcomparable padding marker {0:#04x}")]
  KeyPadding(u8),

  /// A datum carries [`crate::KeyDatum::Min`] before the last position.
  #[error("KeyDatum::Min must be the last datum of a composite key")]
  MinNotLast,

  /// A logical key is too short for the requested field.
  #[error("logical key is too short while decoding {0}")]
  ShortKey(&'static str),

  /// A vector payload length is not a multiple of four bytes.
  #[error("vector byte length {0} is not a multiple of 4")]
  VectorLength(usize),

  /// A vector element count does not fit the wire `u32` dimension header.
  #[error("vector dimension {0} exceeds the u32 wire header")]
  VectorDimTooLarge(usize),

  /// A vector contains `NaN` or infinity at the reported element.
  #[error("vector element {0} is not finite")]
  VectorNotFinite(usize),

  /// Two vectors have different dimensions.
  #[error("vector dimension mismatch: {left} and {right}")]
  VectorDimMismatch {
    /// Left dimension.
    left: usize,
    /// Right dimension.
    right: usize,
  },

  /// The host byte order cannot provide a zero-copy `f32` view.
  #[error("vector encoding requires a little-endian host")]
  LittleEndianOnly,

  /// A row offset does not fit the selected narrow format.
  #[error("row value offset does not fit the selected format")]
  OffsetOverflow,

  /// A `numeric` exponent cannot be represented in an order-preserving key.
  #[error("numeric exponent does not fit the key encoding")]
  NumericKeyExponent,
}

impl Error {
  /// ISO SQLSTATE of this codec failure.
  ///
  /// Mirrors [`From<Error> for anydb_base::Error`] one-to-one so a codec error
  /// keeps its exact class when wrapped by a higher layer.
  pub const fn sqlstate(&self) -> &'static str {
    use anydb_base::{
      SQLSTATE_DATA_EXCEPTION, SQLSTATE_DATATYPE_MISMATCH, SQLSTATE_FEATURE_NOT_SUPPORTED,
      SQLSTATE_INVALID_PARAMETER_VALUE, SQLSTATE_NUMERIC_OUT_OF_RANGE,
    };
    match self {
      Self::VectorNotFinite(_) | Self::OffsetOverflow | Self::NumericKeyExponent => {
        SQLSTATE_NUMERIC_OUT_OF_RANGE
      }
      Self::VectorLength(_) | Self::VectorDimTooLarge(_) | Self::VectorDimMismatch { .. } => {
        SQLSTATE_DATATYPE_MISMATCH
      }
      Self::LittleEndianOnly => SQLSTATE_FEATURE_NOT_SUPPORTED,
      Self::ShortKey(_) | Self::Temporal(_) => SQLSTATE_INVALID_PARAMETER_VALUE,
      Self::UnexpectedEof(_)
      | Self::InvalidTag(_)
      | Self::InvalidLength { .. }
      | Self::InvalidColumnId(_)
      | Self::ColumnIdTooLarge(..)
      | Self::ColumnOrder(_)
      | Self::RowVersion(..)
      | Self::RowFlag(_)
      | Self::ChecksumLength(_)
      | Self::ChecksumHeader(_)
      | Self::ChecksumMismatch { .. }
      | Self::VarInt
      | Self::Decimal
      | Self::Json
      | Self::KeyPadding(_)
      | Self::MinNotLast => SQLSTATE_DATA_EXCEPTION,
    }
  }
}

impl From<Error> for anydb_base::Error {
  fn from(error: Error) -> Self {
    use anydb_base::Error as Base;
    match error {
      Error::VectorNotFinite(_) => Base::NumericNotFinite,
      Error::VectorLength(_) | Error::VectorDimTooLarge(_) | Error::VectorDimMismatch { .. } => {
        Base::DatumType
      }
      Error::LittleEndianOnly => Base::Unsupported("big-endian vector codec"),
      Error::OffsetOverflow => Base::NumericOutOfRange("row value offset"),
      Error::NumericKeyExponent => Base::NumericOutOfRange("numeric key exponent"),
      Error::InvalidColumnId(_) | Error::ColumnIdTooLarge(..) => {
        Base::Codec("invalid row column id")
      }
      Error::ShortKey(_) => Base::KeyRange("logical key"),
      Error::UnexpectedEof(_) | Error::InvalidTag(_) | Error::InvalidLength { .. } => {
        Base::Codec("tuple codec")
      }
      Error::ColumnOrder(_) | Error::RowVersion(..) | Error::RowFlag(_) => {
        Base::Codec("row v2 header")
      }
      Error::ChecksumLength(_) | Error::ChecksumHeader(_) | Error::ChecksumMismatch { .. } => {
        Base::Codec("row v2 checksum")
      }
      Error::VarInt | Error::Decimal | Error::Json | Error::KeyPadding(_) | Error::MinNotLast => {
        Base::Codec("datum codec")
      }
      Error::Temporal(_) => Base::InvalidParameter("temporal value"),
    }
  }
}
