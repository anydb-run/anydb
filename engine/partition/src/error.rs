//! Structured partition failures.
//!
//! Every variant carries the SQLSTATE the server layer reports, so a routing or
//! DDL failure surfaces with the protocol's standard code. The shared SQLSTATE
//! constants come from `anydb_base`.

use core::result;

use anydb_base::{
  Error as BaseError, FlowError, SQLSTATE_CHECK_VIOLATION, SQLSTATE_DATA_EXCEPTION,
  SQLSTATE_DUPLICATE_OBJECT, SQLSTATE_FEATURE_NOT_SUPPORTED, SQLSTATE_INTERNAL_ERROR,
  SQLSTATE_INVALID_OBJECT_DEFINITION, SQLSTATE_INVALID_PARAMETER_VALUE, SQLSTATE_IO_ERROR,
  SQLSTATE_LOCK_NOT_AVAILABLE, SQLSTATE_OBJECT_NOT_IN_PREREQ, SQLSTATE_SERIALIZATION_FAILURE,
  SQLSTATE_UNDEFINED_OBJECT, SQLSTATE_UNIQUE_VIOLATION, TimeoutKind,
};
use anydb_catalog::Error as CatalogError;
use anydb_spi_kv::KvErr;
use anydb_tuple::Error as TupleError;
use hipstr::LocalHipStr;
use thiserror::Error;

/// Result alias carrying [`enum@Error`].
pub type Result<T> = result::Result<T, Error>;

/// Failure raised while routing, moving rows or refreshing a view.
#[derive(Debug, Error)]
pub enum Error {
  /// The storage transaction layer failed.
  #[error(transparent)]
  Kv(#[from] KvErr),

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

  /// A dropped physical table is still queued for safe-point destruction.
  #[error("physical table {0} is pending destruction and cannot be re-attached")]
  PhysTableDestroyed(i64),

  /// Two partition leaves claim the same physical table.
  #[error("physical table {0} is owned by more than one partition leaf")]
  DuplicatePhysTable(i64),

  /// A partition leaf owns a physical table outside the database extent.
  #[error("physical table {0} lies outside the database physical extent")]
  PhysOutsideExtent(i64),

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
    /// Remainder declared.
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
  /// column, which a partitioned unique index forbids.
  #[error("unique index {0} must include every partition key column")]
  PartitionKeyNotInUnique(i64),

  /// A partition bound has an unsupported shape or width.
  #[error("invalid partition bound: {0}")]
  InvalidBound(&'static str),

  /// A child-index path does not resolve to one partition.
  #[error("partition path does not exist")]
  InvalidPartitionPath,

  /// A child-index path descends past a leaf partition.
  #[error("partition path descends past a leaf")]
  PartitionPathTooDeep,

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

  /// The catalog epoch changed between planning and committing the move.
  #[error("partition catalog epoch moved from {expected} to {actual}")]
  CatalogEpochChanged {
    /// Epoch the move was planned against.
    expected: u64,
    /// Epoch observed inside the move transaction.
    actual: u64,
  },

  /// The storage backend violated the expected index-insert semantics.
  #[error("one-phase commit was used for a cross-partition row move")]
  OnePcForbidden,

  /// The host violated its transaction contract.
  #[error("partition host contract violation: {0}")]
  Host(&'static str),
}

const fn kv_err_sqlstate(err: &KvErr) -> &'static str {
  match err {
    KvErr::Conflict | KvErr::KeyNotFound => SQLSTATE_SERIALIZATION_FAILURE,
    KvErr::KeyLocked => SQLSTATE_LOCK_NOT_AVAILABLE,
    KvErr::LockTimeout => TimeoutKind::Lock.sqlstate(),
    KvErr::AlreadyExists => SQLSTATE_UNIQUE_VIOLATION,
    KvErr::KeyTooLarge | KvErr::InvalidRange => SQLSTATE_INVALID_PARAMETER_VALUE,
    KvErr::StaleEpoch { .. } | KvErr::Unavailable(_) | KvErr::Internal(_) | _ => SQLSTATE_IO_ERROR,
  }
}

impl Error {
  /// Wire SQLSTATE exposed by the server layer.
  pub fn sqlstate(&self) -> &'static str {
    match self {
      Self::Kv(err) => kv_err_sqlstate(err),
      Self::Timeout(kind) => kind.sqlstate(),
      Self::Catalog(err) => err.sqlstate(),
      Self::Tuple(_) => SQLSTATE_DATA_EXCEPTION,
      Self::Base(err) => err.sqlstate(),
      Self::Flow(err) => err.sqlstate(),
      Self::InvalidPartitionPath | Self::PartitionPathTooDeep => SQLSTATE_UNDEFINED_OBJECT,
      Self::DuplicatePartition(_) => SQLSTATE_DUPLICATE_OBJECT,
      Self::NoPartitionForRow(_) => SQLSTATE_CHECK_VIOLATION,
      Self::PartitionOverlap { .. } | Self::DuplicateDefault(_) | Self::InvalidBound(_) => {
        SQLSTATE_INVALID_OBJECT_DEFINITION
      }
      Self::HashModulusMismatch { .. }
      | Self::HashRemainderOutOfRange { .. }
      | Self::PartitionKeyType { .. } => SQLSTATE_INVALID_PARAMETER_VALUE,
      Self::HashAutoTierForbidden(_) | Self::OnePcForbidden => SQLSTATE_FEATURE_NOT_SUPPORTED,
      Self::PartitionKeyNotInUnique(_) => SQLSTATE_INVALID_OBJECT_DEFINITION,
      Self::NotAttached(_) | Self::DetachState(_) | Self::PhysTableDestroyed(_) => {
        SQLSTATE_OBJECT_NOT_IN_PREREQ
      }
      Self::DuplicatePhysTable(_) | Self::PhysOutsideExtent(_) => {
        SQLSTATE_INVALID_OBJECT_DEFINITION
      }
      Self::UniqueViolation(_) => SQLSTATE_UNIQUE_VIOLATION,
      Self::SourceRowMissing | Self::SourceRowChanged | Self::CatalogEpochChanged { .. } => {
        SQLSTATE_SERIALIZATION_FAILURE
      }
      Self::Host(_) => SQLSTATE_INTERNAL_ERROR,
    }
  }
}
