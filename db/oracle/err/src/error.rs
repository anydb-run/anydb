use core::result;

use anydb_base::Error as BaseError;
use anydb_sql_dialect::{DialectDiag, OracleDialect, SqlDialect};
use thiserror::Error;

/// Failure surfaced to an Oracle client or an internal caller.
#[derive(Debug, Error)]
pub enum Error {
  /// Engine-core failure that has no native Oracle mapping yet.
  #[error(transparent)]
  Base(#[from] BaseError),
  /// Native Oracle diagnostic carrying the `ORA` code and message.
  #[error("{code}: {message}")]
  Native {
    /// `ORA-xxxxx` code returned to the client.
    code: &'static str,
    /// Numeric `ORA` number.
    vendor_errno: u32,
    /// Canonical English message.
    message: &'static str,
  },
}

impl Error {
  /// Maps a shared engine error onto the Oracle diagnostic.
  #[must_use]
  pub fn native(err: &BaseError) -> Self {
    Self::from(OracleDialect::map_error(err))
  }

  /// Native diagnostic carried by this failure.
  #[must_use]
  pub fn diag(&self) -> DialectDiag {
    match self {
      Self::Base(err) => OracleDialect::map_error(err),
      Self::Native {
        code,
        vendor_errno,
        message,
      } => DialectDiag {
        code,
        vendor_errno: *vendor_errno,
        message,
      },
    }
  }
}

impl From<DialectDiag> for Error {
  fn from(diag: DialectDiag) -> Self {
    Self::Native {
      code: diag.code,
      vendor_errno: diag.vendor_errno,
      message: diag.message,
    }
  }
}

/// Result alias carrying [`enum@Error`].
pub type Result<T> = result::Result<T, Error>;
