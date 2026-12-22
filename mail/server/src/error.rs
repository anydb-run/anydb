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
  Table(anydb_tenant_spi::TableError),
  /// KV storage error.
  Kv(anydb_kv_spi::KvErr),
  /// Object storage error.
  Obj(anydb_obj_api::ObjErr),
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

impl From<anydb_tenant_spi::TableError> for Error {
  fn from(value: anydb_tenant_spi::TableError) -> Self {
    Self::Table(value)
  }
}

impl From<anydb_kv_spi::KvErr> for Error {
  fn from(value: anydb_kv_spi::KvErr) -> Self {
    Self::Kv(value)
  }
}

impl From<anydb_obj_api::ObjErr> for Error {
  fn from(value: anydb_obj_api::ObjErr) -> Self {
    Self::Obj(value)
  }
}
