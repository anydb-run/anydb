//! PostgreSQL SQLSTATE codes carried by `ErrorResponse` and `NoticeResponse`.

use core::{
  fmt,
  str::{FromStr, from_utf8_unchecked},
};

use anydb_base::Error as BaseError;

use crate::error::ProtoError;

/// Five byte PostgreSQL SQLSTATE.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct SqlState([u8; 5]);

impl SqlState {
  /// Five byte wire form.
  #[inline]
  pub const fn as_bytes(&self) -> &[u8; 5] {
    &self.0
  }

  /// Text form used by clients and logs.
  #[inline]
  pub fn as_str(&self) -> &str {
    // SAFETY: every constructor either takes a literal with five ASCII bytes
    // or validates the input in `FromStr`/`TryFrom`.
    unsafe { from_utf8_unchecked(&self.0) }
  }

  /// Parses a code, mapping malformed input to a protocol error.
  pub fn parse(code: &str) -> Result<Self, ProtoError> {
    Self::try_from(code)
  }

  /// `successful_completion`.
  pub const SUCCESSFUL_COMPLETION: Self = Self(*b"00000");
  /// `warning`.
  pub const WARNING: Self = Self(*b"01000");
  /// `no_data`.
  pub const NO_DATA: Self = Self(*b"02000");
  /// `connection_exception`.
  pub const CONNECTION_EXCEPTION: Self = Self(*b"08000");
  /// `protocol_violation`.
  pub const PROTOCOL_VIOLATION: Self = Self(*b"08P01");
  /// `feature_not_supported`.
  pub const FEATURE_NOT_SUPPORTED: Self = Self(*b"0A000");
  /// `data_exception`.
  pub const DATA_EXCEPTION: Self = Self(*b"22000");
  /// `numeric_value_out_of_range`.
  pub const NUMERIC_OUT_OF_RANGE: Self = Self(*b"22003");
  /// `division_by_zero`.
  pub const DIVISION_BY_ZERO: Self = Self(*b"22012");
  /// `invalid_text_representation`.
  pub const INVALID_TEXT_REPRESENTATION: Self = Self(*b"22P02");
  /// `invalid_parameter_value`.
  pub const INVALID_PARAMETER_VALUE: Self = Self(*b"22023");
  /// `invalid_datetime_format`.
  pub const INVALID_DATETIME_FORMAT: Self = Self(*b"22007");
  /// `invalid_authorization_specification`.
  pub const INVALID_AUTHORIZATION: Self = Self(*b"28000");
  /// `invalid_password`.
  pub const INVALID_PASSWORD: Self = Self(*b"28P01");
  /// `serialization_failure`.
  pub const SERIALIZATION_FAILURE: Self = Self(*b"40001");
  /// `deadlock_detected`.
  pub const DEADLOCK_DETECTED: Self = Self(*b"40P01");
  /// `active_sql_transaction`.
  pub const ACTIVE_SQL_TXN: Self = Self(*b"25001");
  /// `in_failed_sql_transaction`.
  pub const IN_FAILED_TXN: Self = Self(*b"25P02");
  /// `idle_in_transaction_session_timeout`.
  pub const IDLE_IN_TXN_TIMEOUT: Self = Self(*b"25P03");
  /// `transaction_timeout`.
  pub const TRANSACTION_TIMEOUT: Self = Self(*b"25P04");
  /// `lock_not_available`.
  pub const LOCK_NOT_AVAILABLE: Self = Self(*b"55P03");
  /// `idle_session_timeout`.
  pub const IDLE_SESSION_TIMEOUT: Self = Self(*b"57P05");
  /// `syntax_error`.
  pub const SYNTAX_ERROR: Self = Self(*b"42601");
  /// `insufficient_privilege`.
  pub const INSUFFICIENT_PRIVILEGE: Self = Self(*b"42501");
  /// `undefined_table`.
  pub const UNDEFINED_TABLE: Self = Self(*b"42P01");
  /// `duplicate_table`.
  pub const DUPLICATE_TABLE: Self = Self(*b"42P07");
  /// `datatype_mismatch`.
  pub const DATATYPE_MISMATCH: Self = Self(*b"42804");
  /// `query_canceled`.
  pub const QUERY_CANCELED: Self = Self(*b"57014");
  /// `program_limit_exceeded`.
  pub const PROGRAM_LIMIT_EXCEEDED: Self = Self(*b"54000");
  /// `io_error`.
  pub const IO_ERROR: Self = Self(*b"58030");
  /// `internal_error`.
  pub const INTERNAL_ERROR: Self = Self(*b"XX000");
}

impl FromStr for SqlState {
  type Err = ProtoError;

  fn from_str(code: &str) -> Result<Self, Self::Err> {
    Self::try_from(code)
  }
}

impl TryFrom<&str> for SqlState {
  type Error = ProtoError;

  fn try_from(code: &str) -> Result<Self, Self::Error> {
    Self::try_from(code.as_bytes())
  }
}

impl TryFrom<&[u8]> for SqlState {
  type Error = ProtoError;

  fn try_from(code: &[u8]) -> Result<Self, Self::Error> {
    let raw: [u8; 5] = code
      .try_into()
      .map_err(|_| ProtoError::BadValue("sqlstate"))?;
    if raw.iter().all(u8::is_ascii_alphanumeric) {
      Ok(Self(raw))
    } else {
      Err(ProtoError::BadValue("sqlstate"))
    }
  }
}

impl fmt::Display for SqlState {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.write_str(self.as_str())
  }
}

impl From<&ProtoError> for SqlState {
  fn from(error: &ProtoError) -> Self {
    Self::try_from(error.sqlstate()).unwrap_or(Self::INTERNAL_ERROR)
  }
}

impl From<&BaseError> for SqlState {
  fn from(error: &BaseError) -> Self {
    Self::try_from(error.sqlstate()).unwrap_or(Self::INTERNAL_ERROR)
  }
}
