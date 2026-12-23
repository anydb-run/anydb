//! Typed errors for the authoritative DNS server.

use core::{error::Error as CoreError, fmt, result::Result as CoreResult};

use anydb_spi_rel::RelErr;

/// Result alias for DNS server operations.
pub type Result<T> = CoreResult<T, Error>;

/// DNS server error.
#[derive(Debug)]
pub enum Error {
  /// DNS control-plane error.
  Dns(anydb_dns_core::Error),
  /// Authoritative socket serving error.
  DnsServer(hio_dns::DnsError),
  /// Relational SPI error.
  Rel(RelErr),
  /// KV storage error.
  Kv(anydb_spi_kv::KvErr),
  /// Wire codec error.
  Wire(dns_wire::Error),
  /// Configuration or argument error.
  Config(&'static str),
  /// Socket adoption error.
  Socket(String),
  /// Cryptographic failure while reading DKIM material.
  Crypto,
}

impl fmt::Display for Error {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    match self {
      Self::Dns(err) => fmt::Display::fmt(err, f),
      Self::DnsServer(err) => fmt::Display::fmt(err, f),
      Self::Rel(err) => fmt::Display::fmt(err, f),
      Self::Kv(err) => fmt::Display::fmt(err, f),
      Self::Wire(err) => fmt::Display::fmt(err, f),
      Self::Config(reason) => write!(f, "dns server configuration error: {reason}"),
      Self::Socket(reason) => write!(f, "dns server socket error: {reason}"),
      Self::Crypto => write!(f, "dns server cryptographic error"),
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

impl From<RelErr> for Error {
  fn from(value: RelErr) -> Self {
    Self::Rel(value)
  }
}

impl From<anydb_spi_kv::KvErr> for Error {
  fn from(value: anydb_spi_kv::KvErr) -> Self {
    Self::Kv(value)
  }
}

impl From<dns_wire::Error> for Error {
  fn from(value: dns_wire::Error) -> Self {
    Self::Wire(value)
  }
}
