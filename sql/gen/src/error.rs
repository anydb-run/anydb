//! Deparser and `EXPLAIN` diagnostics.
//!
//! Every rejection carries the PostgreSQL SQLSTATE the server reports on the
//! wire. Unsupported `EXPLAIN` option combinations use `0A000` exactly as
//! PostgreSQL does, so a client never mistakes a silently ignored option for
//! working functionality.

use core::result::Result as CoreResult;

use anydb_base::SqlDiag;

/// SQLSTATE returned for a feature this server does not implement.
pub const SQLSTATE_FEATURE_NOT_SUPPORTED: &str = "0A000";
/// SQLSTATE returned when an `EXPLAIN` option needs a companion option.
pub const SQLSTATE_INVALID_OPTION: &str = "0A000";
/// SQLSTATE returned when an object cannot be resolved to a definition.
pub const SQLSTATE_UNDEFINED_OBJECT: &str = "42704";
/// SQLSTATE returned for malformed stored expression bytes.
pub const SQLSTATE_INVALID_EXPRESSION: &str = "XX000";

/// Deparser failure.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum Error {
  /// An `EXPLAIN` option combination PostgreSQL rejects.
  #[error("EXPLAIN option {option} {reason}")]
  ExplainOption {
    /// Offending option.
    option: String,
    /// Why the option cannot be used.
    reason: &'static str,
  },
  /// A `FORMAT` value outside `TEXT`, `JSON`, `XML` and `YAML`.
  #[error("unrecognized EXPLAIN output format: {0}")]
  ExplainFormat(String),
  /// A recognized `FORMAT` this server cannot render yet.
  #[error("EXPLAIN FORMAT {0} is not supported")]
  UnsupportedFormat(String),
  /// Stored expression bytes are not valid UTF-8 SQL.
  #[error("stored expression is not valid UTF-8")]
  InvalidExpression,
  /// The parser rejected a deparse input.
  #[error("cannot deparse: {0}")]
  Parse(String),
  /// A catalog object cannot produce the requested definition.
  #[error("cannot render definition for {0}")]
  UndefinedObject(String),
  /// A `SERIALIZE` mode other than `TEXT` or `BINARY`.
  #[error("unrecognized SERIALIZE mode: {0}")]
  SerializeMode(String),
}

impl Error {
  /// PostgreSQL SQLSTATE carried on the wire.
  pub const fn sqlstate(&self) -> &'static str {
    match self {
      Self::ExplainOption { .. } | Self::ExplainFormat(_) | Self::SerializeMode(_) => {
        SQLSTATE_INVALID_OPTION
      }
      Self::UnsupportedFormat(_) => SQLSTATE_FEATURE_NOT_SUPPORTED,
      Self::InvalidExpression => SQLSTATE_INVALID_EXPRESSION,
      Self::Parse(_) => SQLSTATE_FEATURE_NOT_SUPPORTED,
      Self::UndefinedObject(_) => SQLSTATE_UNDEFINED_OBJECT,
    }
  }

  /// Protocol-neutral diagnostic carrying the exact wire fields.
  pub fn to_diag(&self) -> SqlDiag {
    match self {
      Self::UndefinedObject(name) => {
        SqlDiag::new(self.sqlstate(), format!("object \"{name}\" does not exist"))
      }
      _ => SqlDiag::new(self.sqlstate(), self.to_string()),
    }
  }
}

/// Deparser result.
pub type Result<T> = CoreResult<T, Error>;
