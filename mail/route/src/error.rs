//! Typed errors for the mail routing and scheduling crate.

use core::{error::Error as CoreError, fmt, result::Result as CoreResult};

/// Result alias for mail route operations.
pub type Result<T> = CoreResult<T, Error>;

/// Mail route runtime error.
#[derive(Debug)]
pub enum Error {
  /// Mail core error.
  Mail(anydb_mail_core::Error),
  /// System table projection error.
  Table(anydb_spi_tenant::TableError),
  /// Invalid IP configuration or request argument.
  InvalidArgument(&'static str),
  /// Requested record was not found.
  NotFound,
}

impl fmt::Display for Error {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    match self {
      Self::Mail(err) => fmt::Display::fmt(err, f),
      Self::Table(err) => fmt::Display::fmt(err, f),
      Self::InvalidArgument(reason) => write!(f, "invalid mail route argument: {reason}"),
      Self::NotFound => f.write_str("mail route record not found"),
    }
  }
}

impl CoreError for Error {}

impl From<anydb_mail_core::Error> for Error {
  fn from(value: anydb_mail_core::Error) -> Self {
    Self::Mail(value)
  }
}

impl From<anydb_spi_tenant::TableError> for Error {
  fn from(value: anydb_spi_tenant::TableError) -> Self {
    Self::Table(value)
  }
}
