//! Daemon failures.

use core::result;
use std::io;

use serde_nt::Error as NtError;
use thiserror::Error;

/// Result alias of the daemon.
pub type Result<T> = result::Result<T, Error>;

/// One daemon failure.
#[derive(Debug, Error)]
pub enum Error {
  /// Standard I/O failure.
  #[error(transparent)]
  Io(#[from] io::Error),
  /// hio transport I/O failure.
  #[error(transparent)]
  Hio(#[from] hio::IoError),
  /// NestedText configuration failure.
  #[error(transparent)]
  Config(#[from] NtError),
  /// Embedded engine failure.
  #[error(transparent)]
  Engine(#[from] anydb::Error),
  /// Protocol-independent network failure.
  #[error(transparent)]
  Net(#[from] anydb_net::Error),
  /// PostgreSQL network failure.
  #[cfg(feature = "pg")]
  #[error(transparent)]
  PgNet(#[from] anydb_pg_net::Error),
  /// Session server failure.
  #[error("server: {0}")]
  Server(String),
  /// Invalid command-line or configuration combination.
  #[error("invalid configuration: {0}")]
  Invalid(String),
}
