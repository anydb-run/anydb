//! Compact structured error types for logical replication SPIs.

use core::mem::size_of;

use thiserror::Error;

/// Structured SQL replication SPI error kept within `<= 24` bytes for hot return paths.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
#[non_exhaustive]
pub enum SqlErr {
  /// Replication anti-loop source tag was outside `1..=15`.
  #[error("invalid replica tag: {0}")]
  InvalidReplicaTag(u8),
  /// Logical replication encode, apply, or DDL step failed.
  #[error("replication error: {0}")]
  ReplFail(Box<str>),
  /// Unexpected internal SQL replication layer failure.
  #[error("internal sql error: {0}")]
  Internal(Box<str>),
}

/// Convenience result alias for `anydb_spi_sql` operations.
pub type SqlResult<T> = Result<T, SqlErr>;

const _: () = assert!(size_of::<SqlErr>() <= 24);
