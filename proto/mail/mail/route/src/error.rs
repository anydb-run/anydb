//! Typed errors for the mail routing and scheduling crate.

use core::{error::Error as CoreError, fmt, result::Result as CoreResult};

/// Result alias for mail route operations.
pub type Result<T> = CoreResult<T, Error>;

/// Mail route runtime error.
#[derive(Debug)]
pub enum Error {
  /// Mail core error.
  Mail(anydb_mail_core::Error),
  /// Storage KV error during CAS fencing or index scan.
  Kv(anydb_spi_kv::KvErr),
  /// Invalid IP configuration or request argument.
  InvalidArgument(&'static str),
  /// Lease is stale, unowned, or superseded by a newer fence token.
  StaleLease,
  /// Requested record was not found.
  NotFound,
}

impl fmt::Display for Error {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    match self {
      Self::Mail(err) => fmt::Display::fmt(err, f),
      Self::Kv(err) => fmt::Display::fmt(err, f),
      Self::InvalidArgument(reason) => write!(f, "invalid mail route argument: {reason}"),
      Self::StaleLease => f.write_str("stale outbox lease or fence token mismatch"),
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

impl From<anydb_spi_kv::KvErr> for Error {
  fn from(value: anydb_spi_kv::KvErr) -> Self {
    Self::Kv(value)
  }
}
