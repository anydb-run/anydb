//! PostgreSQL SQLSTATE codes carried by `ErrorResponse` and `NoticeResponse`.

use core::{
  fmt,
  str::{FromStr, from_utf8_unchecked},
};

use anydb_base::{
  Error as BaseError, SQLSTATE_INSUFFICIENT_PRIVILEGE, SQLSTATE_INTERNAL_ERROR,
  SQLSTATE_INVALID_PARAMETER_VALUE, SQLSTATE_UNDEFINED_TABLE,
};

use crate::error::ProtoError;

/// Five byte PostgreSQL SQLSTATE.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct SqlState([u8; 5]);

impl SqlState {
  /// Builds a state from one of the `anydb_base::SQLSTATE_*` constants.
  ///
  /// The constant must be exactly five bytes; a mismatch fails const
  /// evaluation.
  const fn from_code(code: &str) -> Self {
    let raw = code.as_bytes();
    Self([raw[0], raw[1], raw[2], raw[3], raw[4]])
  }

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

  /// `invalid_parameter_value`.
  pub const INVALID_PARAMETER_VALUE: Self = Self::from_code(SQLSTATE_INVALID_PARAMETER_VALUE);
  /// `insufficient_privilege`.
  pub const INSUFFICIENT_PRIVILEGE: Self = Self::from_code(SQLSTATE_INSUFFICIENT_PRIVILEGE);
  /// `undefined_table`.
  pub const UNDEFINED_TABLE: Self = Self::from_code(SQLSTATE_UNDEFINED_TABLE);
  /// `internal_error`.
  pub const INTERNAL_ERROR: Self = Self::from_code(SQLSTATE_INTERNAL_ERROR);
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
