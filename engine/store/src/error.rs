//! Structured table-store errors with their PostgreSQL SQLSTATE mapping.

use core::result;

use anydb_base::{
  ColId, Error as BaseError, SQLSTATE_DEADLOCK_DETECTED, SQLSTATE_FEATURE_NOT_SUPPORTED,
  SQLSTATE_IN_FAILED_TXN, SQLSTATE_INSUFFICIENT_PRIVILEGE, SQLSTATE_IO_ERROR,
  SQLSTATE_LOCK_NOT_AVAILABLE, SQLSTATE_PROGRAM_LIMIT_EXCEEDED, SQLSTATE_PROTOCOL_VIOLATION,
  SQLSTATE_QUERY_CANCELED, SQLSTATE_SERIALIZATION_FAILURE, SQLSTATE_UNDEFINED_COLUMN, SqlDiag,
  TimeoutKind,
};
use anydb_catalog::Error as CatalogError;
use anydb_flow::FlowError;
use anydb_grpc::GrpcError;
use anydb_index::Error as IndexError;
use anydb_kv::KvError;
use anydb_tuple::Error as TupleError;
use thiserror::Error;

/// `savepoint_does_not_exist`.
pub const SQLSTATE_UNDEFINED_SAVEPOINT: &str = "3B001";
/// `active_sql_transaction`.
pub const SQLSTATE_ACTIVE_SQL_TXN: &str = "25001";
/// `data_exception`.
pub const SQLSTATE_DATA_EXCEPTION: &str = "22000";
/// `read_only_sql_transaction`.
pub const SQLSTATE_READ_ONLY_TXN: &str = "25006";

/// Result alias carrying [`Error`].
pub type Result<T> = result::Result<T, Error>;

/// Failure raised by the table store or its transaction router.
#[derive(Debug, Error)]
pub enum Error {
  /// The storage layer failed.
  #[error(transparent)]
  Kv(#[from] KvError),

  /// A shared base-layer failure.
  #[error(transparent)]
  Base(#[from] BaseError),

  /// Catalog metadata is inconsistent with the row.
  #[error(transparent)]
  Catalog(#[from] CatalogError),

  /// Secondary-index maintenance failed.
  #[error(transparent)]
  Index(#[from] IndexError),

  /// A Row v2 payload does not match its layout or checksum.
  #[error(transparent)]
  Tuple(#[from] TupleError),

  /// A row value cannot be interpreted under its declared column type.
  #[error("corrupt row: {0}")]
  CorruptRow(&'static str),

  /// The requested column is not part of the table.
  #[error("column {0:?} is not part of the table")]
  MissingColumn(ColId),

  /// A read or write escaped the Mode A scope boundary.
  #[error("operation crosses the tenant scope boundary")]
  CrossTenant,

  /// A read set or predicate changed after the snapshot.
  #[error("serialization failure: {0}")]
  Serialization(&'static str),

  /// A `NOWAIT` lock acquisition found a conflicting holder.
  #[error("lock not available: {0}")]
  LockUnavailable(&'static str),

  /// Every statement except `ROLLBACK` is rejected in this state.
  #[error("current transaction is aborted, commands ignored until end of transaction block")]
  InFailedTransaction,

  /// The transaction already committed or rolled back.
  #[error("transaction is not active")]
  NotActive,

  /// The named savepoint does not exist at the current depth.
  #[error("savepoint does not exist")]
  MissingSavepoint,

  /// The requested feature is not available in the current transaction shape.
  #[error("feature not supported: {0}")]
  Unsupported(&'static str),

  /// The table's tier policy rejects every write.
  #[error("cannot execute write on a read-only tier")]
  ReadOnlyTier,

  /// The blob store refused a cold-segment operation.
  #[error("cold segment failure: {0}")]
  Blob(&'static str),

  /// A bound statement, transaction or lock deadline expired.
  #[error("{0}")]
  Timeout(TimeoutKind),
}

impl Error {
  /// PostgreSQL SQLSTATE exposed by the server layer.
  pub fn sqlstate(&self) -> &'static str {
    match self {
      Self::Kv(error) => kv_sqlstate(error),
      Self::Timeout(kind) => kind.sqlstate(),
      Self::Base(err) => err.sqlstate(),
      Self::Catalog(err) => err.sqlstate(),
      Self::Index(err) => err.sqlstate(),
      Self::Tuple(_) | Self::CorruptRow(_) => SQLSTATE_DATA_EXCEPTION,
      Self::MissingColumn(_) => SQLSTATE_UNDEFINED_COLUMN,
      Self::CrossTenant => SQLSTATE_INSUFFICIENT_PRIVILEGE,
      Self::Serialization(_) => SQLSTATE_SERIALIZATION_FAILURE,
      Self::LockUnavailable(_) => SQLSTATE_LOCK_NOT_AVAILABLE,
      Self::InFailedTransaction => SQLSTATE_IN_FAILED_TXN,
      Self::NotActive => SQLSTATE_ACTIVE_SQL_TXN,
      Self::MissingSavepoint => SQLSTATE_UNDEFINED_SAVEPOINT,
      Self::Unsupported(_) | Self::Blob(_) => SQLSTATE_FEATURE_NOT_SUPPORTED,
      Self::ReadOnlyTier => SQLSTATE_READ_ONLY_TXN,
    }
  }

  /// Protocol-neutral diagnostic carrying the exact wire fields.
  pub fn to_diag(&self) -> SqlDiag {
    match self {
      Self::Base(error) => error.to_diag(),
      Self::Catalog(error) => error.to_diag(),
      Self::Index(error) => error.to_diag(),
      _ => SqlDiag::new(self.sqlstate(), self.to_string()),
    }
  }

  /// Whether the caller may retry the whole transaction.
  pub fn is_retryable(&self) -> bool {
    matches!(
      self,
      Self::Serialization(_)
        | Self::Kv(KvError::Conflict | KvError::KeyLocked(_) | KvError::Deadlock)
        | Self::Index(IndexError::Kv(
          KvError::Conflict | KvError::KeyLocked(_) | KvError::Deadlock
        ))
    )
  }
}

/// Maps one storage failure onto its PostgreSQL SQLSTATE.
fn kv_sqlstate(error: &KvError) -> &'static str {
  match error {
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
fn flow_sqlstate(error: &FlowError) -> &'static str {
  match error {
    FlowError::Timeout(kind) => kind.sqlstate(),
    FlowError::Canceled => SQLSTATE_QUERY_CANCELED,
    FlowError::Closed => SQLSTATE_PROTOCOL_VIOLATION,
    FlowError::RetryExhausted => SQLSTATE_PROGRAM_LIMIT_EXCEEDED,
    FlowError::Fatal(_) => anydb_base::SQLSTATE_INTERNAL_ERROR,
    FlowError::Base(error) => error.sqlstate(),
    FlowError::Io(_) => SQLSTATE_IO_ERROR,
  }
}
