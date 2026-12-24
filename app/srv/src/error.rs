//! Daemon failures.

use core::result;
use std::io;

use anydb_admin_core::Error as AdminError;
use serde_nt::Error as NtError;
use thiserror::Error;

/// Result alias of the daemon.
pub type Result<T> = result::Result<T, Error>;

/// One daemon failure.
#[derive(Debug, Error)]
pub enum Error {
  /// Invalid or unavailable persisted metering data.
  #[cfg(feature = "role-sql")]
  #[error(transparent)]
  Usage(#[from] anydb_usage::Error),
  /// Control plane or billing snapshot failure.
  #[error(transparent)]
  Admin(#[from] AdminError),
  /// Standard I/O failure.
  #[error(transparent)]
  Io(#[from] io::Error),
  /// hio transport I/O failure.
  #[error(transparent)]
  Hio(#[from] hio::IoError),
  /// NestedText configuration failure.
  #[error(transparent)]
  Config(#[from] NtError),
  /// Embedded PostgreSQL engine failure.
  #[cfg(feature = "role-sql")]
  #[error(transparent)]
  Engine(#[from] anydb_pg_engine::Error),
  /// Shared cluster runtime failure.
  #[error(transparent)]
  Runtime(#[from] anydb_runtime::Error),
  /// Protocol-independent network failure.
  #[error(transparent)]
  Net(#[from] anydb_net::Error),
  /// PostgreSQL network failure.
  #[cfg(feature = "role-sql")]
  #[error(transparent)]
  PgNet(#[from] anydb_pg_net::Error),
  /// Storage KV failure.
  #[error(transparent)]
  Kv(#[from] anydb_spi_kv::KvErr),
  /// Session server failure.
  #[error("server: {0}")]
  Server(String),
  /// Invalid command-line or configuration combination.
  #[error("invalid configuration: {0}")]
  Invalid(String),
}
