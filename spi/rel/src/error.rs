//! Structured error types for storage-agnostic relational contracts.

use core::mem::size_of;

use anydb_spi_kv::KvErr;
use anydb_spi_type::{IndexId, TypeErr};
use thiserror::Error;

/// Structured relational error kept within `<= 24` bytes for hot return paths.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
#[non_exhaustive]
pub enum RelErr {
  /// Target database, table, index, row, or job was not found.
  #[error("not found: {0}")]
  NotFound(Box<str>),
  /// Target object or row handle already exists.
  #[error("already exists: {0}")]
  AlreadyExists(Box<str>),
  /// Unique index constraint rejected a conflicting handle.
  #[error("unique constraint violation on index {index}")]
  UniqueViolation {
    /// Violated unique index identifier.
    index: IndexId,
  },
  /// Column value or layout did not match the declared schema type.
  #[error("type mismatch: {0}")]
  TypeMismatch(Box<str>),
  /// DDL job transition violated the online state machine.
  #[error("invalid ddl state: {0}")]
  DdlState(Box<str>),
  /// Caller schema fence lagged behind the authoritative table version.
  #[error("stale schema fence: {0}")]
  SchemaFence(Box<str>),
  /// Caller shard fence could not be established or validated.
  #[error("serialization failure: {0}")]
  Serialization(Box<str>),
  /// Auto-increment range cannot satisfy the requested budget.
  #[error("auto-id range exhausted")]
  AutoIdExhausted,
  /// Partition not found for the supplied key or bound.
  #[error("partition not found")]
  PartitionNotFound,
  /// Target [`crate::RowBatch`] is non-empty and cannot fit another row within `max_byte`.
  #[error("row batch byte budget exhausted")]
  BatchFull,
  /// Single row exceeds the configured `max_byte` budget of [`crate::RowBatch`].
  #[error("row exceeds configured batch byte budget")]
  RowTooLarge,
  /// Transparently forwarded type or codec error.
  #[error(transparent)]
  Type(Box<TypeErr>),
  /// Transparently forwarded KV backend error.
  #[error(transparent)]
  Kv(Box<KvErr>),
  /// Unexpected internal relational engine failure.
  #[error("internal relational error: {0}")]
  Internal(Box<str>),
}

impl From<TypeErr> for RelErr {
  #[inline]
  fn from(err: TypeErr) -> Self {
    Self::Type(Box::new(err))
  }
}

impl From<KvErr> for RelErr {
  #[inline]
  fn from(err: KvErr) -> Self {
    Self::Kv(Box::new(err))
  }
}

/// Convenience result alias for `anydb_spi_rel` operations.
pub type RelResult<T> = Result<T, RelErr>;

const _: () = assert!(size_of::<RelErr>() <= 24);
