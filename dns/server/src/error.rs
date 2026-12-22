//! Typed errors for the authoritative DNS server.

use core::{error::Error as CoreError, fmt, result::Result as CoreResult};

/// Result alias for DNS server operations.
pub type Result<T> = CoreResult<T, Error>;

/// DNS server error.
#[derive(Debug)]
pub enum Error {
  /// DNS control-plane error.
  Dns(anydb_dns_core::Error),
  /// Authoritative socket serving error.
  DnsServer(hio_dns::DnsError),
  /// Mail control-plane error.
  Mail(anydb_mail_core::Error),
  /// KV storage error.
  Kv(anydb_kv_spi::KvErr),
  /// Wire codec error.
  Wire(dns_wire::Error),
  /// Configuration or argument error.
  Config(&'static str),
  /// Socket adoption error.
  Socket(String),
  /// System table error.
  Table(anydb_tenant_spi::TableError),
}

impl fmt::Display for Error {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    match self {
      Self::Dns(err) => fmt::Display::fmt(err, f),
      Self::DnsServer(err) => fmt::Display::fmt(err, f),
      Self::Mail(err) => fmt::Display::fmt(err, f),
      Self::Kv(err) => fmt::Display::fmt(err, f),
      Self::Wire(err) => fmt::Display::fmt(err, f),
      Self::Config(reason) => write!(f, "dns server configuration error: {reason}"),
      Self::Socket(reason) => write!(f, "dns server socket error: {reason}"),
      Self::Table(err) => fmt::Display::fmt(err, f),
    }
  }
}

impl CoreError for Error {}

impl From<hio_dns::DnsError> for Error {
  fn from(value: hio_dns::DnsError) -> Self {
    Self::DnsServer(value)
  }
}

impl From<anydb_dns_core::Error> for Error {
  fn from(value: anydb_dns_core::Error) -> Self {
    Self::Dns(value)
  }
}

impl From<anydb_mail_core::Error> for Error {
  fn from(value: anydb_mail_core::Error) -> Self {
    Self::Mail(value)
  }
}

impl From<anydb_kv_spi::KvErr> for Error {
  fn from(value: anydb_kv_spi::KvErr) -> Self {
    Self::Kv(value)
  }
}

impl From<dns_wire::Error> for Error {
  fn from(value: dns_wire::Error) -> Self {
    Self::Wire(value)
  }
}

impl From<anydb_tenant_spi::TableError> for Error {
  fn from(value: anydb_tenant_spi::TableError) -> Self {
    Self::Table(value)
  }
}
