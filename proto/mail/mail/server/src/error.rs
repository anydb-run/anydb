//! Typed errors for the AnyDB mail SMTP service.

use core::{error::Error as CoreError, fmt, result::Result as CoreResult};

use anydb_spi_proto::ProtoErr;

/// Result alias for mail server operations.
pub type Result<T> = CoreResult<T, Error>;

/// Mail server error.
#[derive(Debug)]
pub enum Error {
  /// Mail core control-plane error.
  Mail(anydb_mail_core::Error),
  /// Mail routing/scheduling error.
  Route(anydb_mail_route::Error),
  /// Protocol SPI error.
  Proto(ProtoErr),
  /// KV storage error.
  Kv(anydb_spi_kv::KvErr),
  /// Relational storage error.
  Rel(anydb_spi_rel::RelErr),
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
  /// Sender or domain exceeded configured quota.
  QuotaExceeded,
  /// Forwarding or Received hop depth exceeded configured limit.
  LoopDepthExceeded,
  /// Message rejected synchronously by a route worker (`550 5.7.1` by default).
  WorkerRejected {
    /// Structured RFC 3463 enhanced status code.
    enhanced_code: hio_smtp::EnhancedCode,
    /// Rejection reason from the worker.
    reason: String,
  },
  /// Message rejected by DMARC policy enforcement.
  DmarcRejected,
  /// Recipient address is suppressed from delivery.
  Suppressed,
  /// Transient authentication or DNS error (`451 4.x.x`).
  TempError(&'static str),
  /// Event staging or commit failure.
  Event(String),
}

impl fmt::Display for Error {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    match self {
      Self::Mail(err) => fmt::Display::fmt(err, f),
      Self::Route(err) => fmt::Display::fmt(err, f),
      Self::Proto(err) => fmt::Display::fmt(err, f),
      Self::Kv(err) => fmt::Display::fmt(err, f),
      Self::Rel(err) => fmt::Display::fmt(err, f),
      Self::Obj(err) => fmt::Display::fmt(err, f),
      Self::Config(reason) => write!(f, "mail server configuration error: {reason}"),
      Self::PermissionDenied => f.write_str("mail server permission denied"),
      Self::NotFound => f.write_str("mail server record not found"),
      Self::TooLarge => f.write_str("message exceeds configured size limit"),
      Self::QuotaExceeded => f.write_str("mail delivery quota exceeded"),
      Self::LoopDepthExceeded => f.write_str("mail forwarding or hop limit exceeded"),
      Self::WorkerRejected {
        enhanced_code,
        reason,
      } => write!(f, "message rejected by worker ({enhanced_code}): {reason}"),
      Self::DmarcRejected => f.write_str("message rejected by DMARC policy"),
      Self::Suppressed => f.write_str("recipient address is suppressed"),
      Self::TempError(reason) => write!(f, "temporary mail error: {reason}"),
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

impl From<ProtoErr> for Error {
  fn from(value: ProtoErr) -> Self {
    Self::Proto(value)
  }
}

impl From<anydb_spi_kv::KvErr> for Error {
  fn from(value: anydb_spi_kv::KvErr) -> Self {
    Self::Kv(value)
  }
}

impl From<anydb_spi_rel::RelErr> for Error {
  fn from(value: anydb_spi_rel::RelErr) -> Self {
    Self::Rel(value)
  }
}

impl From<anydb_spi_obj::ObjErr> for Error {
  fn from(value: anydb_spi_obj::ObjErr) -> Self {
    Self::Obj(value)
  }
}
