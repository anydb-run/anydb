//! Native MariaDB wire diagnostics.
//!
//! A MariaDB `ERR` packet carries an `errno`, a five-character SQLSTATE and a
//! rendered English message. [`MariaDbDiag`] owns exactly those three fields so
//! protocol drivers can forward them without inventing wording.

use anydb_base::Error as BaseError;
use anydb_sql_dialect::{DialectDiag, MariaDbDialect, SqlDialect};

use crate::{MariaDbArg, MariaDbErr, lookup_errno};

/// One MariaDB `ERR` packet payload.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MariaDbDiag {
  /// Native error number (`errno`).
  pub errno: u32,
  /// Five-character SQLSTATE.
  pub sqlstate: &'static str,
  /// Rendered English message.
  pub message: String,
}

impl MariaDbDiag {
  /// Builds a diagnostic from an already rendered message.
  #[must_use]
  pub fn new(errno: u32, sqlstate: &'static str, message: impl Into<String>) -> Self {
    Self {
      errno,
      sqlstate,
      message: message.into(),
    }
  }

  /// Builds a diagnostic from one catalogue definition.
  #[must_use]
  pub fn from_err(entry: &MariaDbErr, arg_li: &[MariaDbArg<'_>]) -> Self {
    Self::new(entry.errno, entry.sqlstate, entry.render(arg_li))
  }

  /// Builds a diagnostic by native error number when the catalogue has it.
  #[must_use]
  pub fn from_errno(errno: u32, arg_li: &[MariaDbArg<'_>]) -> Option<Self> {
    lookup_errno(errno).map(|entry| Self::from_err(entry, arg_li))
  }

  /// Maps a shared engine failure through the MariaDB dialect policy.
  #[must_use]
  pub fn from_error(err: &BaseError) -> Self {
    MariaDbDialect::map_error(err).into()
  }
}

impl From<DialectDiag> for MariaDbDiag {
  fn from(diag: DialectDiag) -> Self {
    Self::new(diag.vendor_errno, diag.code, diag.message)
  }
}

impl From<&BaseError> for MariaDbDiag {
  fn from(err: &BaseError) -> Self {
    Self::from_error(err)
  }
}

impl From<BaseError> for MariaDbDiag {
  fn from(err: BaseError) -> Self {
    Self::from_error(&err)
  }
}
