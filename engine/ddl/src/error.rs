//! Structured errors for the DDL executor.

use core::result;

use anydb_autoid::AutoIdErr;
use anydb_base::{
  SQLSTATE_FEATURE_NOT_SUPPORTED, SQLSTATE_INSUFFICIENT_PRIVILEGE, SQLSTATE_INTERNAL_ERROR,
  SQLSTATE_INVALID_OBJECT_DEFINITION, SQLSTATE_LOCK_NOT_AVAILABLE, SQLSTATE_SERIALIZATION_FAILURE,
  SQLSTATE_UNDEFINED_TABLE, SQLSTATE_UNIQUE_VIOLATION, SqlDiag, TimeoutKind,
};
use anydb_catalog::Error as CatalogError;
use anydb_kv::KvError;
use anydb_store::Error as StoreError;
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

  /// Secondary-index maintenance failed.
  #[error(transparent)]
  Index(#[from] anydb_index::Error),

  /// The requested table descriptor does not exist.
  #[error("undefined table {0}")]
  TableNotFound(u64),

  /// A unique index backfill found duplicate key values.
  #[error("duplicate key value violates unique constraint on index {0}")]
  UniqueViolation(u64),

  /// Flashback requires an administrator that the caller is not.
  #[error("insufficient privilege: administrator authorization required")]
  InsufficientPrivilege,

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

  /// The durable DDL or GC lease is no longer held by this owner.
  #[error("distributed lease lost by owner")]
  LeaseLost,

  /// The cluster did not converge on the published schema version.
  #[error("schema version barrier timed out: need {need}, observed {observed}")]
  SchemaNotConverged {
    /// Version every live node must have applied.
    need: u64,
    /// Oldest version reported by a live node.
    observed: u64,
  },

  /// A caller validated a stale table version against the schema fence.
  #[error("schema fence rejected table {table_id}: expected version {expected}, found {actual}")]
  SchemaFence {
    /// Logical table identifier.
    table_id: u64,
    /// Version the statement was planned against.
    expected: u64,
    /// Version currently published in the catalog.
    actual: u64,
  },

  /// A deadline expired while planning or running DDL.
  #[error("{0}")]
  Timeout(TimeoutKind),
}

impl Error {
  /// PostgreSQL SQLSTATE exposed by the server layer.
  pub fn sqlstate(&self) -> &'static str {
    match self {
      Self::Store(err) => err.sqlstate(),
      Self::Kv(err) => err.sqlstate(),
      Self::Catalog(err) => err.sqlstate(),
      Self::AutoId(err) => err.sqlstate(),
      Self::Index(err) => err.sqlstate(),
      Self::Timeout(kind) => kind.sqlstate(),
      Self::TableNotFound(_) => SQLSTATE_UNDEFINED_TABLE,
      Self::UniqueViolation(_) => SQLSTATE_UNIQUE_VIOLATION,
      Self::InsufficientPrivilege => SQLSTATE_INSUFFICIENT_PRIVILEGE,
      Self::InvalidTable(_) | Self::BadShardCount => SQLSTATE_INVALID_OBJECT_DEFINITION,
      Self::InvalidJob(_) => SQLSTATE_INTERNAL_ERROR,
      Self::UnsafeRange(_) | Self::FlashbackRejected(_) => SQLSTATE_FEATURE_NOT_SUPPORTED,
      Self::LeaseLost => SQLSTATE_LOCK_NOT_AVAILABLE,
      Self::SchemaNotConverged { .. } | Self::SchemaFence { .. } => SQLSTATE_SERIALIZATION_FAILURE,
    }
  }

  /// Protocol-neutral diagnostic carrying the exact wire fields.
  pub fn to_diag(&self) -> SqlDiag {
    match self {
      Self::Store(error) => error.to_diag(),
      Self::Catalog(error) => error.to_diag(),
      Self::Index(error) => error.to_diag(),
      Self::AutoId(error) => SqlDiag::new(error.sqlstate(), error.to_string()),
      _ => SqlDiag::new(self.sqlstate(), self.to_string()),
    }
  }
}
