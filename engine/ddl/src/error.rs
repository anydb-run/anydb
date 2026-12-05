//! Structured errors for the DDL executor.

use core::result;

use anydb_autoid::AutoIdErr;
use anydb_base::{
  SQLSTATE_DATA_EXCEPTION, SQLSTATE_DEADLOCK_DETECTED, SQLSTATE_FEATURE_NOT_SUPPORTED,
  SQLSTATE_INSUFFICIENT_PRIVILEGE, SQLSTATE_INTERNAL_ERROR, SQLSTATE_INVALID_OBJECT_DEFINITION,
  SQLSTATE_IO_ERROR, SQLSTATE_LOCK_NOT_AVAILABLE, SQLSTATE_PROGRAM_LIMIT_EXCEEDED,
  SQLSTATE_PROTOCOL_VIOLATION, SQLSTATE_QUERY_CANCELED, SQLSTATE_SERIALIZATION_FAILURE,
  SQLSTATE_UNDEFINED_TABLE, SQLSTATE_UNIQUE_VIOLATION, SqlDiag, TimeoutKind,
};
use anydb_catalog::Error as CatalogError;
use anydb_flow::FlowError;
use anydb_grpc::GrpcError;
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
      Self::Kv(err) => kv_sqlstate(err),
      Self::Catalog(err) => err.sqlstate(),
      Self::AutoId(err) => err.sqlstate(),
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
      Self::AutoId(error) => SqlDiag::new(error.sqlstate(), error.to_string()),
      _ => SqlDiag::new(self.sqlstate(), self.to_string()),
    }
  }
}

/// Maps one storage-client failure onto its PostgreSQL SQLSTATE.
///
/// The mapping mirrors `anydb_store::Error::sqlstate`, so a client retries a
/// conflict the same way whether it crossed the DDL or the DML path.
fn kv_sqlstate(err: &KvError) -> &'static str {
  match err {
    KvError::Timeout(kind) => kind.sqlstate(),
    KvError::Conflict | KvError::KeyLocked(_) => SQLSTATE_SERIALIZATION_FAILURE,
    KvError::Deadlock => SQLSTATE_DEADLOCK_DETECTED,
    KvError::Base(error) => error.sqlstate(),
    KvError::Grpc(GrpcError::Timeout(kind)) => kind.sqlstate(),
    KvError::Grpc(_) => SQLSTATE_PROTOCOL_VIOLATION,
    KvError::Flow(error) => flow_sqlstate(error),
    KvError::Tuple(_) => SQLSTATE_DATA_EXCEPTION,
    KvError::UnsafeDestroyRejected(_) => SQLSTATE_FEATURE_NOT_SUPPORTED,
    KvError::RegionError(_) | KvError::DataNotReady => SQLSTATE_PROTOCOL_VIOLATION,
    KvError::InvalidKeyspace(_) => SQLSTATE_INSUFFICIENT_PRIVILEGE,
    KvError::Coprocessor(_) | KvError::Cdc(_) => SQLSTATE_DATA_EXCEPTION,
    KvError::CommitTsExpired
    | KvError::TxnNotFound
    | KvError::TxnLockNotFound
    | KvError::PrimaryMismatch => SQLSTATE_SERIALIZATION_FAILURE,
  }
}

/// Maps one flow-control failure onto its PostgreSQL SQLSTATE.
fn flow_sqlstate(err: &FlowError) -> &'static str {
  match err {
    FlowError::Timeout(kind) => kind.sqlstate(),
    FlowError::Base(base) => base.sqlstate(),
    FlowError::Canceled => SQLSTATE_QUERY_CANCELED,
    FlowError::Closed => SQLSTATE_PROTOCOL_VIOLATION,
    FlowError::RetryExhausted => SQLSTATE_PROGRAM_LIMIT_EXCEEDED,
    FlowError::Fatal(_) => SQLSTATE_INTERNAL_ERROR,
    FlowError::Io(_) => SQLSTATE_IO_ERROR,
  }
}
