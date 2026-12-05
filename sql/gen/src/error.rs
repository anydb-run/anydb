//! `EXPLAIN` diagnostics with PostgreSQL SQLSTATE codes.
//!
//! PostgreSQL reports an unrecognized option as `42601`, an invalid option
//! value as `22023`, and an unimplemented output format as `0A000`. The
//! constants come from `anydb_base` instead of being duplicated here.

use core::result::Result as CoreResult;

use anydb_base::{
  SQLSTATE_FEATURE_NOT_SUPPORTED, SQLSTATE_INVALID_PARAMETER_VALUE, SQLSTATE_SYNTAX_ERROR, SqlDiag,
};
use thiserror::Error;

/// `EXPLAIN` failure.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum Error {
  /// An `EXPLAIN` option combination PostgreSQL rejects.
  #[error("EXPLAIN option {option} {reason}")]
  ExplainOption {
    /// Offending option.
    option: String,
    /// Why the option cannot be used.
    reason: &'static str,
  },
  /// An option name PostgreSQL does not recognize.
  #[error("unrecognized EXPLAIN option \"{0}\"")]
  UnknownOption(String),
  /// A `FORMAT` value outside `TEXT`, `JSON`, `XML` and `YAML`.
  #[error("unrecognized value for EXPLAIN option \"format\": \"{0}\"")]
  ExplainFormat(String),
  /// A recognized `FORMAT` this server cannot render yet.
  #[error("EXPLAIN FORMAT {0} is not supported")]
  UnsupportedFormat(String),
  /// A `SERIALIZE` mode other than `TEXT` or `BINARY`.
  #[error("unrecognized value for EXPLAIN option \"serialize\": \"{0}\"")]
  SerializeMode(String),
}

impl Error {
  /// PostgreSQL SQLSTATE carried on the wire.
  pub const fn sqlstate(&self) -> &'static str {
    match self {
      Self::UnknownOption(_) => SQLSTATE_SYNTAX_ERROR,
      Self::ExplainOption { .. } | Self::ExplainFormat(_) | Self::SerializeMode(_) => {
        SQLSTATE_INVALID_PARAMETER_VALUE
      }
      Self::UnsupportedFormat(_) => SQLSTATE_FEATURE_NOT_SUPPORTED,
    }
  }

  /// Protocol-neutral diagnostic carrying the exact wire fields.
  pub fn to_diag(&self) -> SqlDiag {
    SqlDiag::new(self.sqlstate(), self.to_string())
  }
}

/// `EXPLAIN` result.
pub type Result<T> = CoreResult<T, Error>;
