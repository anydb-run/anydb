//! Structured errors for the DDL executor.

use core::result;

use anydb_autoid::AutoIdErr;
use anydb_base::{
  Error as BaseError, SQLSTATE_DEADLOCK_DETECTED, SQLSTATE_UNDEFINED_TABLE, SqlDiag, TimeoutKind,
};
use anydb_catalog::Error as CatalogError;
use anydb_kv::KvError;
use anydb_store::Error as StoreError;
use anydb_tuple::Error as TupleError;
use thiserror::Error;

/// Result alias carrying [`Error`].
pub type Result<T> = result::Result<T, Error>;

/// Failure raised while planning or running DDL.
#[derive(Debug, Error)]
pub enum Error {
  /// The storage transaction layer failed.
  #[error(transparent)]
  Store(#[from] StoreError),

  /// A raw TiKV operation failed.
  #[error(transparent)]
  Kv(#[from] KvError),

  /// Catalog metadata is malformed or missing.
  #[error(transparent)]
  Catalog(#[from] CatalogError),

  /// Global identifier allocation failed.
  #[error(transparent)]
  AutoId(#[from] AutoIdErr),

  /// A Row v2 or key payload is malformed.
  #[error(transparent)]
  Tuple(#[from] TupleError),

  /// A shared base-layer failure.
  #[error(transparent)]
  Base(#[from] BaseError),

  /// The requested table descriptor does not exist.
  #[error("undefined table {0}")]
  TableNotFound(u64),

  /// The table descriptor cannot be used by this operation.
  #[error("invalid table: {0}")]
  InvalidTable(&'static str),

  /// The DDL job value does not match its declared layout.
  #[error("malformed DDL job: {0}")]
  InvalidJob(&'static str),

  /// A shard count is zero or above the supported maximum.
  #[error("DDL shard count is out of range")]
  BadShardCount,

  /// The GC queue refuses a range that escapes the keyspace or system tables.
  #[error("unsafe GC range rejected: {0}")]
  UnsafeRange(&'static str),

  /// Flashback is not allowed for this table or timestamp.
  #[error("flashback rejected: {0}")]
  FlashbackRejected(&'static str),

  /// A deadline expired while planning or running DDL.
  #[error("{0}")]
  Timeout(TimeoutKind),
}

impl Error {
  /// PostgreSQL SQLSTATE exposed by the server layer.
  pub fn sqlstate(&self) -> &'static str {
    match self {
      Self::Store(err) => err.sqlstate(),
      Self::Kv(KvError::Timeout(kind)) | Self::Timeout(kind) => kind.sqlstate(),
      Self::Kv(KvError::Deadlock) => SQLSTATE_DEADLOCK_DETECTED,
      Self::Kv(_) => "58000",
      Self::Catalog(err) => err.sqlstate(),
      Self::AutoId(err) => err.sqlstate(),
      Self::Tuple(_) | Self::InvalidJob(_) => "XX000",
      Self::Base(err) => err.sqlstate(),
      Self::TableNotFound(_) => SQLSTATE_UNDEFINED_TABLE,
      Self::InvalidTable(_) | Self::BadShardCount => "42P16",
      Self::UnsafeRange(_) | Self::FlashbackRejected(_) => "0A000",
    }
  }

  /// Protocol-neutral diagnostic carrying the exact wire fields.
  pub fn to_diag(&self) -> SqlDiag {
    match self {
      Self::Store(error) => error.to_diag(),
      Self::Catalog(error) => error.to_diag(),
      Self::AutoId(error) => SqlDiag::new(error.sqlstate(), error.to_string()),
      Self::Base(error) => error.to_diag(),
      _ => SqlDiag::new(self.sqlstate(), self.to_string()),
    }
  }
}

#[cfg(test)]
mod tests {
  use anydb_base::{SQLSTATE_DEADLOCK_DETECTED, TimeoutKind};
  use anydb_catalog::Error as CatalogError;
  use anydb_kv::KvError;
  use anydb_store::Error as StoreError;

  use super::Error;

  #[test]
  fn sqlstate_matches_diagnostic_for_wrapped_failure() {
    let error_li = [
      Error::Kv(KvError::Timeout(TimeoutKind::Statement)),
      Error::Kv(KvError::Deadlock),
      Error::Store(StoreError::Kv(KvError::Timeout(TimeoutKind::Transaction))),
      Error::Store(StoreError::Kv(KvError::Deadlock)),
      Error::Store(StoreError::Catalog(CatalogError::Kv(KvError::Deadlock))),
      Error::Catalog(CatalogError::Kv(KvError::Timeout(TimeoutKind::Lock))),
      Error::Catalog(CatalogError::Kv(KvError::Deadlock)),
    ];
    for error in error_li {
      assert_eq!(error.sqlstate(), error.to_diag().sqlstate, "{error}");
    }
    assert_eq!(
      Error::Kv(KvError::Timeout(TimeoutKind::Statement)).sqlstate(),
      TimeoutKind::Statement.sqlstate()
    );
    assert_eq!(
      Error::Store(StoreError::Catalog(CatalogError::Kv(KvError::Deadlock))).sqlstate(),
      SQLSTATE_DEADLOCK_DETECTED
    );
    assert_eq!(
      Error::Catalog(CatalogError::Kv(KvError::Deadlock)).sqlstate(),
      SQLSTATE_DEADLOCK_DETECTED
    );
  }
}
