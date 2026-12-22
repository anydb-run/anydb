//! Typed errors for the AnyDB mail SMTP service.

use core::{error::Error as CoreError, fmt, result::Result as CoreResult};

/// Result alias for mail server operations.
pub type Result<T> = CoreResult<T, Error>;

/// Mail server error.
#[derive(Debug)]
pub enum Error {
  /// Mail core control-plane error.
  Mail(anydb_mail_core::Error),
  /// Mail routing/scheduling error.
  Route(anydb_mail_route::Error),
  /// Tenant system table projection error.
  Table(anydb_spi_tenant::TableError),
  /// KV storage error.
  Kv(anydb_spi_kv::KvErr),
  /// Object storage error.
  Obj(anydb_spi_obj::ObjErr),
  /// Invalid configuration or request argument.
  Config(&'static str),
  /// Authenticated identity is missing or disabled.
  PermissionDenied,
  /// Requested record was not found.
  NotFound,
  /// Message exceeds configured size limit.
  TooLarge,
  /// Event staging or commit failure.
  Event(String),
}

impl fmt::Display for Error {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    match self {
      Self::Mail(err) => fmt::Display::fmt(err, f),
      Self::Route(err) => fmt::Display::fmt(err, f),
      Self::Table(err) => fmt::Display::fmt(err, f),
      Self::Kv(err) => fmt::Display::fmt(err, f),
      Self::Obj(err) => fmt::Display::fmt(err, f),
      Self::Config(reason) => write!(f, "mail server configuration error: {reason}"),
      Self::PermissionDenied => f.write_str("mail server permission denied"),
      Self::NotFound => f.write_str("mail server record not found"),
      Self::TooLarge => f.write_str("message exceeds configured size limit"),
      Self::Event(reason) => write!(f, "mail event failure: {reason}"),
    }
  }
}

impl CoreError for Error {}

impl From<anydb_mail_core::Error> for Error {
  fn from(value: anydb_mail_core::Error) -> Self {
    Self::Mail(value)
  }
}

impl From<anydb_mail_route::Error> for Error {
  fn from(value: anydb_mail_route::Error) -> Self {
    Self::Route(value)
  }
}

impl From<anydb_spi_tenant::TableError> for Error {
  fn from(value: anydb_spi_tenant::TableError) -> Self {
    Self::Table(value)
  }
}

impl From<anydb_spi_kv::KvErr> for Error {
  fn from(value: anydb_spi_kv::KvErr) -> Self {
    Self::Kv(value)
  }
}

impl From<anydb_spi_obj::ObjErr> for Error {
  fn from(value: anydb_spi_obj::ObjErr) -> Self {
    Self::Obj(value)
  }
}
