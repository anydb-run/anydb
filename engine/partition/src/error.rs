//! Structured partition and materialized-view failures.
//!
//! Every variant carries the PostgreSQL SQLSTATE the server layer reports, so
//! a routing, DDL or refresh failure surfaces with the same code as a stock
//! PostgreSQL 19 server.

use core::result;

use anydb_base::{
  Error as BaseError, SQLSTATE_DEADLOCK_DETECTED, SQLSTATE_IO_ERROR,
  SQLSTATE_PROGRAM_LIMIT_EXCEEDED, SQLSTATE_PROTOCOL_VIOLATION, SQLSTATE_QUERY_CANCELED,
  TimeoutKind,
};
use anydb_catalog::Error as CatalogError;
use anydb_flow::FlowError;
use anydb_kv::KvError;
use anydb_tuple::Error as TupleError;
use hipstr::LocalHipStr;
use thiserror::Error;

/// `object_not_in_prerequisite_state`.
pub const SQLSTATE_OBJECT_NOT_IN_PREREQ: &str = "55000";
/// `invalid_object_definition`.
pub const SQLSTATE_INVALID_OBJECT_DEF: &str = "42P17";
/// `check_violation`.
pub const SQLSTATE_CHECK_VIOLATION: &str = "23514";
/// `unique_violation`.
pub const SQLSTATE_UNIQUE_VIOLATION: &str = "23505";
/// `cardinality_violation`.
pub const SQLSTATE_CARDINALITY_VIOLATION: &str = "21000";
/// `wrong_object_type`.
pub const SQLSTATE_WRONG_OBJECT_TYPE: &str = "42809";
/// `feature_not_supported`.
pub const SQLSTATE_FEATURE_NOT_SUPPORTED: &str = "0A000";
/// `undefined_object`.
pub const SQLSTATE_UNDEFINED_OBJECT: &str = "42704";
/// `duplicate_object`.
pub const SQLSTATE_DUPLICATE_OBJECT: &str = "42710";
/// `invalid_parameter_value`.
pub const SQLSTATE_INVALID_PARAMETER_VALUE: &str = "22023";
/// `serialization_failure`.
pub const SQLSTATE_SERIALIZATION_FAILURE: &str = "40001";
/// `lock_not_available`.
pub const SQLSTATE_LOCK_NOT_AVAILABLE: &str = "55P03";
/// `connection_failure`.
pub const SQLSTATE_CONNECTION_FAILURE: &str = "08006";
/// `data_exception`.
pub const SQLSTATE_DATA_EXCEPTION: &str = "22000";

/// Result alias carrying [`enum@Error`].
pub type Result<T> = result::Result<T, Error>;

/// Failure raised while routing, moving rows or refreshing a view.
#[derive(Debug, Error)]
pub enum Error {
  /// The storage transaction layer failed.
  #[error(transparent)]
  Kv(#[from] KvError),

  /// Catalog metadata is malformed or missing.
  #[error(transparent)]
  Catalog(#[from] CatalogError),

  /// A Row v2 or key payload is malformed.
  #[error(transparent)]
  Tuple(#[from] TupleError),

  /// A shared base-layer failure.
  #[error(transparent)]
  Base(#[from] BaseError),

  /// The bounded flow layer reported a cancellation or deadline failure.
  #[error(transparent)]
  Flow(#[from] FlowError),

  /// A deadline expired while draining or refreshing.
  #[error("{0}")]
  Timeout(TimeoutKind),

  /// No partition with this name exists in the directory.
  #[error("partition \"{0}\" does not exist")]
  UndefinedPartition(LocalHipStr<'static>),

  /// A partition with this name is already present at the same level.
  #[error("partition \"{0}\" already exists")]
  DuplicatePartition(LocalHipStr<'static>),

  /// A row has no partition for its key and the scheme has no default.
  #[error("no partition of relation \"{0}\" found for row")]
  NoPartitionForRow(LocalHipStr<'static>),

  /// Two bounds of the same scheme accept the same key.
  #[error("partition \"{incoming}\" would overlap partition \"{existing}\"")]
  PartitionOverlap {
    /// Partition already attached.
    existing: LocalHipStr<'static>,
    /// Partition being attached.
    incoming: LocalHipStr<'static>,
  },

  /// A scheme declares more than one default partition.
  #[error("partition \"{0}\" is already the default partition")]
  DuplicateDefault(LocalHipStr<'static>),

  /// Hash partitions of one scheme must share their modulus.
  #[error("hash partition modulus {actual} does not match scheme modulus {expected}")]
  HashModulusMismatch {
    /// Scheme modulus.
    expected: u32,
    /// Bound modulus.
    actual: u32,
  },

  /// A hash remainder is at or above its modulus.
  #[error("hash partition remainder {remainder} is outside modulus {modulus}")]
  HashRemainderOutOfRange {
    /// Hash modulus.
    modulus: u32,
    /// Declared remainder.
    remainder: u32,
  },

  /// A hash-partitioned table cannot use range-driven automatic tiering.
  #[error("hash partition \"{0}\" does not support range-driven automatic tiering")]
  HashAutoTierForbidden(LocalHipStr<'static>),

  /// A partition key value or bound has the wrong SQL type for its column.
  #[error("partition key column {column} expects {expected} but received {actual}")]
  PartitionKeyType {
    /// One-based partition key column position.
    column: usize,
    /// Expected value kind.
    expected: &'static str,
    /// Received value kind.
    actual: &'static str,
  },

  /// A unique or primary key of a partitioned table omits a partition key
  /// column, which PostgreSQL forbids.
  #[error("unique index {0} must include every partition key column")]
  PartitionKeyNotInUnique(i64),

  /// A partition bound has an unsupported shape or width.
  #[error("invalid partition bound: {0}")]
  InvalidBound(&'static str),

  /// A child-index path does not resolve to one partition.
  #[error("partition path does not exist")]
  InvalidPartitionPath,

  /// The partition is not attached, so it cannot accept rows or be detached.
  #[error("partition \"{0}\" is not attached")]
  NotAttached(LocalHipStr<'static>),

  /// The detach state machine was driven in the wrong phase.
  #[error("invalid detach state transition: {0}")]
  DetachState(&'static str),

  /// A unique constraint in the destination partition would be violated.
  #[error("duplicate key value violates unique constraint on index {0}")]
  UniqueViolation(i64),

  /// The source row disappeared before the move could lock it.
  #[error("tuple to be moved was already removed by a concurrent transaction")]
  SourceRowMissing,

  /// The locked source row no longer matches the planner's row image.
  #[error("tuple to be moved was updated by a concurrent transaction")]
  SourceRowChanged,

  /// The storage backend selected one-phase commit where the coordinator
  /// explicitly forbade it.
  #[error("one-phase commit was used for a cross-partition row move")]
  OnePcForbidden,

  /// The host violated its transaction contract.
  #[error("partition host contract violation: {0}")]
  Host(&'static str),

  /// A materialized view cannot be refreshed concurrently before it is
  /// populated.
  #[error("cannot refresh materialized view \"{0}\" concurrently")]
  MatViewNotPopulated(LocalHipStr<'static>),

  /// A concurrent refresh found no non-partial simple-column unique index.
  #[error("cannot refresh materialized view \"{0}\" concurrently: no suitable unique index")]
  NoSuitableUniqueIndex(LocalHipStr<'static>),

  /// A snapshot repeats a unique key, so it cannot be applied as a diff.
  #[error("new data for materialized view contains duplicate rows")]
  DuplicateSnapshotKey,

  /// A refresh target is malformed.
  #[error("invalid materialized view: {0}")]
  InvalidMatView(&'static str),

  /// The materialized-view query is not algebraically maintainable.
  #[error("materialized view is not incrementally maintainable: {0}")]
  IvmIneligible(&'static str),

  /// An acquisition used the unowned sentinel as its writer identity.
  #[error("incremental view lease owner must not be zero")]
  IvmLeaseInvalidOwner,

  /// Another writer holds the incremental-maintenance lease.
  #[error("incremental view {view_id} is owned by another writer")]
  IvmLeaseHeld {
    /// Materialized view identifier.
    view_id: u64,
  },

  /// The lease moved to a newer epoch while this writer was applying a batch.
  #[error("incremental view {view_id} lease was fenced at epoch {epoch}")]
  IvmLeaseFenced {
    /// Materialized view identifier.
    view_id: u64,
    /// Epoch this writer expected to own.
    epoch: u64,
  },
}

/// PostgreSQL SQLSTATE of one storage-client failure.
const fn kv_sqlstate(err: &KvError) -> &'static str {
  match err {
    KvError::Timeout(kind) => kind.sqlstate(),
    KvError::Conflict
    | KvError::KeyLocked(_)
    | KvError::CommitTsExpired
    | KvError::TxnNotFound
    | KvError::TxnLockNotFound
    | KvError::PrimaryMismatch => SQLSTATE_SERIALIZATION_FAILURE,
    KvError::Deadlock => SQLSTATE_DEADLOCK_DETECTED,
    KvError::RegionError(_) | KvError::DataNotReady | KvError::Coprocessor(_) | KvError::Cdc(_) => {
      SQLSTATE_PROTOCOL_VIOLATION
    }
    KvError::InvalidKeyspace(_) | KvError::UnsafeDestroyRejected(_) => {
      SQLSTATE_INVALID_PARAMETER_VALUE
    }
    KvError::Grpc(_) => SQLSTATE_CONNECTION_FAILURE,
    KvError::Flow(inner) => flow_sqlstate(inner),
    KvError::Tuple(_) => SQLSTATE_DATA_EXCEPTION,
    KvError::Base(inner) => inner.sqlstate(),
  }
}

/// PostgreSQL SQLSTATE of one flow-control failure.
const fn flow_sqlstate(err: &FlowError) -> &'static str {
  match err {
    FlowError::Timeout(kind) => kind.sqlstate(),
    FlowError::Base(base) => base.sqlstate(),
    FlowError::Canceled => SQLSTATE_QUERY_CANCELED,
    FlowError::Closed => SQLSTATE_PROTOCOL_VIOLATION,
    FlowError::RetryExhausted => SQLSTATE_PROGRAM_LIMIT_EXCEEDED,
    FlowError::Fatal(_) => "XX000",
    FlowError::Io(_) => SQLSTATE_IO_ERROR,
  }
}

impl Error {
  /// PostgreSQL SQLSTATE exposed by the server layer.
  pub const fn sqlstate(&self) -> &'static str {
    match self {
      Self::Kv(err) => kv_sqlstate(err),
      Self::Timeout(kind) => kind.sqlstate(),
      Self::Catalog(err) => err.sqlstate(),
      Self::Tuple(_) => "XX000",
      Self::Base(err) => err.sqlstate(),
      Self::Flow(err) => flow_sqlstate(err),
      Self::UndefinedPartition(_) | Self::InvalidPartitionPath => SQLSTATE_UNDEFINED_OBJECT,
      Self::DuplicatePartition(_) => SQLSTATE_DUPLICATE_OBJECT,
      Self::NoPartitionForRow(_) => SQLSTATE_CHECK_VIOLATION,
      Self::PartitionOverlap { .. } | Self::DuplicateDefault(_) | Self::InvalidBound(_) => {
        SQLSTATE_INVALID_OBJECT_DEF
      }
      Self::DuplicateSnapshotKey => SQLSTATE_CARDINALITY_VIOLATION,
      Self::HashModulusMismatch { .. }
      | Self::HashRemainderOutOfRange { .. }
      | Self::PartitionKeyType { .. } => SQLSTATE_INVALID_PARAMETER_VALUE,
      Self::HashAutoTierForbidden(_) | Self::OnePcForbidden => SQLSTATE_FEATURE_NOT_SUPPORTED,
      Self::PartitionKeyNotInUnique(_) => SQLSTATE_INVALID_OBJECT_DEF,
      Self::NotAttached(_) | Self::DetachState(_) => SQLSTATE_OBJECT_NOT_IN_PREREQ,
      Self::UniqueViolation(_) => SQLSTATE_UNIQUE_VIOLATION,
      Self::SourceRowMissing | Self::SourceRowChanged => SQLSTATE_SERIALIZATION_FAILURE,
      Self::Host(_) => "XX000",
      Self::MatViewNotPopulated(_) | Self::NoSuitableUniqueIndex(_) => {
        SQLSTATE_OBJECT_NOT_IN_PREREQ
      }
      Self::InvalidMatView(_) => SQLSTATE_WRONG_OBJECT_TYPE,
      Self::IvmIneligible(_) => SQLSTATE_FEATURE_NOT_SUPPORTED,
      Self::IvmLeaseInvalidOwner => SQLSTATE_INVALID_PARAMETER_VALUE,
      Self::IvmLeaseHeld { .. } | Self::IvmLeaseFenced { .. } => SQLSTATE_LOCK_NOT_AVAILABLE,
    }
  }
}
