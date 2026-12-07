use core::result;

use anydb_base::Error as BaseError;
use anydb_sql_dialect::{DialectDiag, MariaDbDialect, SqlDialect};
use thiserror::Error;

use crate::MariaDbDiag;

/// Failure surfaced to a MariaDB client or an internal caller.
#[derive(Debug, Error)]
pub enum Error {
  /// Engine-core failure that has no native MariaDB mapping yet.
  #[error(transparent)]
  Base(#[from] BaseError),
  /// Native MariaDB diagnostic carrying the wire code and message.
  #[error("{code} (errno {vendor_errno}): {message}")]
  Native {
    /// SQLSTATE returned to the client.
    code: &'static str,
    /// Native `errno`.
    vendor_errno: u32,
    /// Canonical English message template.
    message: &'static str,
  },
}

impl Error {
  /// Maps a shared engine error onto the MariaDB wire diagnostic.
  #[must_use]
  pub fn native(err: &BaseError) -> Self {
    Self::from(MariaDbDialect::map_error(err))
  }

  /// Native diagnostic carried by this failure.
  #[must_use]
  pub fn diag(&self) -> MariaDbDiag {
    match self {
      Self::Base(err) => MariaDbDiag::from_error(err),
      Self::Native {
        code,
        vendor_errno,
        message,
      } => MariaDbDiag::new(*vendor_errno, code, *message),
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
